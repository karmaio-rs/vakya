use crate::error::{Error, ErrorDetail, ErrorKind, LimitKind};
use bytes::{Buf, Bytes, BytesMut};
use karmaio::{
    buf::IoBufExt,
    io::AsyncRead,
    runtime::{CancellationToken, FutureExt, operation_canceled},
};
use std::mem;
use std::ops::Range;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReadStatus {
    Data(usize),
    Eof,
}

/// Retained, initialized input for incremental parsing. Payload extraction
/// shares the allocation; subsequent reads cannot overwrite retained payloads.
/// The logical bound applies to input retained here, not application-held data
/// or allocator rounding. Body demand applies the separate delivery bound.
#[derive(Debug)]
pub(crate) struct RecvBuffer {
    bytes: BytesMut,
    preferred_read: usize,
    max_retained: usize,
}

impl RecvBuffer {
    pub(crate) fn new(preferred_read: usize, max_retained: usize) -> Result<Self, Error> {
        if preferred_read == 0 || preferred_read > max_retained {
            return Err(Error::new(
                ErrorKind::Limit,
                "receive limits must be nonzero and ordered",
            ));
        }

        Ok(Self {
            bytes: BytesMut::with_capacity(preferred_read),
            preferred_read,
            max_retained,
        })
    }

    /// Returns the initialized bytes available to a synchronous parser.
    #[inline]
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Returns the initialized byte count.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Removes a parsed control-data prefix while preserving later bytes.
    pub(crate) fn consume(&mut self, count: usize) -> Result<(), Error> {
        if count > self.len() {
            return Err(Error::new(
                ErrorKind::Internal,
                "receive buffer consumed beyond initialized bytes",
            ));
        }

        self.bytes.advance(count);
        self.compact_if_empty();
        Ok(())
    }

    /// Transfers a parsed prefix into shared storage while preserving later
    /// bytes. The prefix keeps the original allocation.
    pub(crate) fn take_shared_prefix(&mut self, count: usize) -> Result<Bytes, Error> {
        if count > self.len() {
            return Err(Error::new(
                ErrorKind::Internal,
                "receive buffer split beyond initialized bytes",
            ));
        }

        let prefix = self.bytes.split_to(count).freeze();
        self.compact_if_empty();
        Ok(prefix)
    }

    /// Transfers a decoded payload range while discarding framing it consumed.
    pub(crate) fn take_payload(&mut self, payload: Range<usize>, consumed: usize) -> Result<Bytes, Error> {
        if payload.start > payload.end || payload.end > consumed || consumed > self.len() {
            return Err(Error::new(
                ErrorKind::Internal,
                "decoder returned an invalid receive-buffer range",
            ));
        }

        let mut consumed = self.bytes.split_to(consumed).freeze();
        consumed.truncate(payload.end);
        consumed.advance(payload.start);
        self.compact_if_empty();
        Ok(consumed)
    }

    /// Transfers all retained read-ahead.
    pub(crate) fn take_all(&mut self) -> Bytes {
        mem::take(&mut self.bytes).freeze()
    }

    /// Append one bounded completion read. Taking `self` prevents accidental
    /// reuse of an emptied receive buffer if this future is dropped while I/O
    /// owns its allocation. Only awaiting completion recovers the buffer.
    pub(crate) async fn read<R: AsyncRead>(
        mut self,
        reader: &mut R,
        cancellation: Option<CancellationToken>,
    ) -> (Result<ReadStatus, Error>, Self) {
        if cancellation.is_some_and(|token| token.is_cancel_requested()) {
            return (Err(Error::from(operation_canceled())), self);
        }

        let available = self.max_retained - self.len();

        if available == 0 {
            return (
                Err(Error::new(ErrorKind::Limit, "receive buffer limit reached")
                    .with_detail(ErrorDetail::IncomingLimit(LimitKind::RetainedInput))),
                self,
            );
        }

        let target = available.min(self.preferred_read);
        let start = self.len();
        // target <= max_retained - start, so this addition cannot overflow.
        let end = start + target;

        let mut bytes = mem::take(&mut self.bytes);
        bytes.reserve(target);
        let slice = bytes.slice(start..end);

        let (result, slice) = match cancellation {
            Some(token) => reader.read(slice).with_cancellation(token).await.into_parts(),
            None => reader.read(slice).await.into_parts(),
        };

        self.bytes = slice.into_inner();

        let status = match result {
            Ok(count) if count > target || self.len() != start + count => Err(Error::new(
                ErrorKind::Io,
                "reader reported an inconsistent initialized length",
            )),
            Ok(0) => Ok(ReadStatus::Eof),
            Ok(count) => {
                crate::trace::progress("read", count);
                Ok(ReadStatus::Data(count))
            }
            Err(error) => Err(Error::from(error)),
        };

        (status, self)
    }

    /// Wait for input without holding a buffer, when the reader has a managed
    /// receive path that selects a runtime pool buffer as data arrives.
    ///
    /// Only an empty buffer waits this way: a partial head or framing boundary
    /// must stay contiguous, so it is extended with an ordinary read, as is
    /// every read from a reader without a managed receive path. A large
    /// receive keeps the pool's allocation, which leaves the pool; a small one
    /// is copied so its buffer returns to the pool and the connection does not
    /// retain a mostly empty allocation.
    pub(crate) async fn read_managed<R: AsyncRead>(
        self,
        reader: &mut R,
        cancellation: Option<CancellationToken>,
    ) -> (Result<ReadStatus, Error>, Self) {
        if cancellation.is_some_and(|token| token.is_cancel_requested()) {
            return (Err(Error::from(operation_canceled())), self);
        }

        if !self.bytes.is_empty() {
            return self.read(reader, cancellation).await;
        }

        #[cfg(target_os = "linux")]
        if let Some(mut managed) = reader.managed_reader() {
            use karmaio::io::AsyncReadManaged;

            let mut this = self;
            // An idle connection holds no receive allocation while it waits.
            this.bytes = BytesMut::new();
            let target = this.preferred_read.min(this.max_retained);
            let result = match cancellation {
                Some(token) => managed.read_managed(target).with_cancellation(token).await,
                None => managed.read_managed(target).await,
            };
            let status = this.accept_managed(result, target);
            return (status, this);
        }

        self.read(reader, cancellation).await
    }

    #[cfg(target_os = "linux")]
    fn accept_managed(
        &mut self,
        result: std::io::Result<Option<karmaio::buf::PooledBuf>>,
        target: usize,
    ) -> Result<ReadStatus, Error> {
        let buffer = match result {
            Ok(Some(buffer)) => buffer,
            Ok(None) => return Ok(ReadStatus::Eof),
            Err(error) => return Err(Error::from(error)),
        };
        let count = buffer.len();
        if count == 0 || count > target {
            return Err(Error::new(
                ErrorKind::Internal,
                "managed stream receive returned a lease outside its requested range",
            ));
        }
        crate::trace::progress("read_managed", count);
        self.bytes = if count <= target / COPY_BREAK_DIVISOR {
            BytesMut::from(&buffer[..])
        } else {
            buffer.into_bytes_mut()
        };
        Ok(ReadStatus::Data(count))
    }

    #[cfg(test)]
    fn portable_mut(&mut self) -> &mut BytesMut {
        &mut self.bytes
    }

    fn compact_if_empty(&mut self) {
        let replacement_threshold = self.preferred_read.saturating_mul(4).min(self.max_retained);
        if self.bytes.is_empty() && self.bytes.capacity() > replacement_threshold {
            self.bytes = BytesMut::with_capacity(self.preferred_read);
        }
    }
}


/// Managed receives of at most `1 / COPY_BREAK_DIVISOR` of the requested
/// length are copied rather than taken out of the pool, like a NIC driver's
/// receive copybreak: a small copy is cheaper than refilling the pool slot and
/// keeps a small message from retaining a whole receive buffer.
#[cfg(target_os = "linux")]
const COPY_BREAK_DIVISOR: usize = 4;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        io::transport::ReceivePolicy,
        test_transport::{Gate, ReadStep, Reader},
    };
    use karmaio::runtime::CancellationSource;
    use std::{
        future::Future,
        pin::pin,
        task::{Context, Poll, Waker},
    };

    #[test]
    fn short_reads_obey_retained_bound_and_eof_preserves_read_ahead() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let mut reader = Reader::new([
                ReadStep::Data(Bytes::from_static(b"ab")),
                ReadStep::Data(Bytes::from_static(b"cdefgh")),
            ]);
            let buffer = RecvBuffer::new(3, 7).unwrap();
            let (result, buffer) = ReceivePolicy::new(false).read(&mut reader, buffer, None).await;
            assert_eq!(result.unwrap(), ReadStatus::Data(2));
            let (result, buffer) = buffer.read(&mut reader, None).await;
            assert_eq!(result.unwrap(), ReadStatus::Data(3));
            let (result, buffer) = buffer.read(&mut reader, None).await;
            assert_eq!(result.unwrap(), ReadStatus::Data(2));
            assert_eq!(buffer.bytes(), b"abcdefg");
            let (result, mut buffer) = buffer.read(&mut reader, None).await;
            assert_eq!(result.unwrap_err().kind(), ErrorKind::Limit);
            assert_eq!(reader.submissions, 3);
            assert_eq!(reader.capacities, [3, 3, 2]);
            buffer.consume(4).unwrap();
            let (result, buffer) = buffer.read(&mut reader, None).await;
            assert_eq!(result.unwrap(), ReadStatus::Data(1));
            let (result, buffer) = buffer.read(&mut reader, None).await;
            assert_eq!(result.unwrap(), ReadStatus::Eof);
            assert_eq!(buffer.bytes(), b"efgh");
        });
    }

    #[test]
    fn payload_extraction_shares_storage_and_preserves_framing_boundaries() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let mut reader = Reader::new([
                ReadStep::Data(Bytes::from_static(b"HEAD4\r\nbody\r\nNEXT")),
                ReadStep::Data(Bytes::from_static(b"later")),
            ]);
            let buffer = RecvBuffer::new(32, 32).unwrap();
            let (result, mut buffer) = buffer.read(&mut reader, None).await;
            result.unwrap();
            buffer.consume(4).unwrap();
            let pointer = buffer.bytes()[3..].as_ptr();
            let body = buffer.take_payload(3..7, 9).unwrap();
            assert_eq!(body.as_ref().as_ptr(), pointer);
            assert_eq!(body.as_ref(), b"body");
            assert_eq!(buffer.bytes(), b"NEXT");
            let (result, mut buffer) = buffer.read(&mut reader, None).await;
            result.unwrap();
            assert_eq!(body.as_ref(), b"body");
            let pointer = buffer.bytes().as_ptr();
            let read_ahead = buffer.take_all();
            assert_eq!(read_ahead, "NEXTlater");
            assert_eq!(read_ahead.as_ptr(), pointer);
        });
    }

    #[test]
    fn shared_prefix_reuses_portable_storage_and_preserves_read_ahead() {
        let mut buffer = RecvBuffer::new(32, 32).unwrap();
        buffer.portable_mut().extend_from_slice(b"HEADread-ahead");
        let pointer = buffer.bytes().as_ptr();
        let prefix = buffer.take_shared_prefix(4).unwrap();

        assert_eq!(prefix, b"HEAD"[..]);
        assert_eq!(prefix.as_ptr(), pointer);
        assert_eq!(buffer.bytes(), b"read-ahead");
    }

    #[test]
    fn invalid_decoder_ranges_do_not_mutate_retained_input() {
        let mut buffer = RecvBuffer::new(8, 16).unwrap();
        buffer.portable_mut().extend_from_slice(b"bytes");
        assert_eq!(buffer.take_payload(1..5, 4).unwrap_err().kind(), ErrorKind::Internal);
        assert_eq!(buffer.consume(6).unwrap_err().kind(), ErrorKind::Internal);
        assert_eq!(buffer.bytes(), b"bytes");
    }

    #[test]
    fn pending_cancellation_recovers_prefix_only_after_actual_completion() {
        karmaio::Runtime::new().unwrap().block_on(async {
            for success in [false, true] {
                let source = CancellationSource::new();
                let observed = Gate::default();
                let complete = Gate::default();
                let mut reader = Reader::new([
                    ReadStep::Data(Bytes::from_static(b"prefix")),
                    ReadStep::AfterCancel {
                        token: source.token(),
                        observed: observed.clone(),
                        complete: complete.clone(),
                    },
                    if success {
                        ReadStep::Data(Bytes::from_static(b"x"))
                    } else {
                        ReadStep::Error(operation_canceled())
                    },
                ]);
                let buffer = RecvBuffer::new(8, 16).unwrap();
                let (_, buffer) = buffer.read(&mut reader, None).await;
                let mut future = pin!(buffer.read(&mut reader, Some(source.token())));
                let mut cx = Context::from_waker(Waker::noop());
                assert!(future.as_mut().poll(&mut cx).is_pending());
                source.cancel();
                assert!(future.as_mut().poll(&mut cx).is_pending());
                assert!(observed.is_open());
                complete.open();
                let Poll::Ready((result, buffer)) = future.as_mut().poll(&mut cx) else {
                    panic!("completion still pending")
                };
                if success {
                    assert_eq!(result.unwrap(), ReadStatus::Data(1));
                    assert_eq!(buffer.bytes(), b"prefixx");
                } else {
                    let error = result.unwrap_err();
                    assert_eq!(error.kind(), ErrorKind::Canceled);
                    assert!(std::error::Error::source(&error).is_some());
                    assert_eq!(buffer.bytes(), b"prefix");
                }
            }
        });
    }

    #[test]
    fn pre_submission_cancel_and_io_error_preserve_existing_input() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let source = CancellationSource::new();
            source.cancel();
            let mut reader = Reader::new([ReadStep::Error(std::io::Error::other("failed"))]);
            let mut buffer = RecvBuffer::new(8, 16).unwrap();
            buffer.portable_mut().extend_from_slice(b"prefix");
            let (result, buffer) = buffer.read(&mut reader, Some(source.token())).await;
            assert_eq!(result.unwrap_err().kind(), ErrorKind::Canceled);
            assert_eq!(reader.submissions, 0);
            assert_eq!(buffer.bytes(), b"prefix");
            let (result, buffer) = buffer.read(&mut reader, None).await;
            assert_eq!(result.unwrap_err().kind(), ErrorKind::Io);
            assert_eq!(buffer.bytes(), b"prefix");
        });
    }
    #[cfg(target_os = "linux")]
    use karmaio::{
        RuntimeBuilder,
        net::{split::OwnedReadHalf, tcp::TcpListener, tcp::TcpStream},
    };
    #[cfg(target_os = "linux")]
    use std::{io::Write, net::SocketAddr, thread};

    #[cfg(target_os = "linux")]
    async fn managed_read(buffer: &mut RecvBuffer, reader: &mut OwnedReadHalf<TcpStream>) -> Result<ReadStatus, Error> {
        let owned = mem::replace(buffer, RecvBuffer::new(1, 1).unwrap());
        let (result, returned) = ReceivePolicy::new(true).read(reader, owned, None).await;
        *buffer = returned;
        result
    }

    #[cfg(target_os = "linux")]
    async fn connected(listener: &TcpListener, payload: &'static [u8]) -> (OwnedReadHalf<TcpStream>, impl Sized) {
        let address = listener.local_addr().unwrap();
        let client = thread::spawn(move || {
            let mut stream = std::net::TcpStream::connect(address).unwrap();
            stream.write_all(payload).unwrap();
        });
        let (stream, _) = listener.accept().await.unwrap();
        client.join().unwrap();
        stream.into_split()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn large_managed_receives_move_without_copy_and_small_ones_are_copied() {
        RuntimeBuilder::new()
            .buffer_pool_size(1)
            .buffer_pool_buffer_len(16)
            .build()
            .unwrap()
            .block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap()).unwrap();
                let (mut reader, writer) = connected(&listener, b"HEADbodyNEXT").await;
                let mut buffer = RecvBuffer::new(16, 16).unwrap();
                assert_eq!(
                    managed_read(&mut buffer, &mut reader).await.unwrap(),
                    ReadStatus::Data(12)
                );
                assert_eq!(buffer.bytes(), b"HEADbodyNEXT");
                assert_eq!(buffer.bytes.capacity(), 16, "the pool allocation is kept");

                let head_pointer = buffer.bytes().as_ptr();
                let head = buffer.take_shared_prefix(4).unwrap();
                assert_eq!(head.as_ptr(), head_pointer, "the head shares the received allocation");
                let payload = buffer.take_payload(0..4, 4).unwrap();
                assert_eq!(payload, b"body"[..]);
                assert_eq!(payload.as_ptr(), head_pointer.wrapping_add(4));
                assert_eq!(buffer.bytes(), b"NEXT");
                buffer.consume(4).unwrap();
                assert_eq!(managed_read(&mut buffer, &mut reader).await.unwrap(), ReadStatus::Eof);
                drop((reader, writer));

                let (mut reader, writer) = connected(&listener, b"ab").await;
                let mut buffer = RecvBuffer::new(16, 16).unwrap();
                assert_eq!(
                    managed_read(&mut buffer, &mut reader).await.unwrap(),
                    ReadStatus::Data(2)
                );
                assert_eq!(buffer.bytes(), b"ab");
                assert_eq!(buffer.bytes.capacity(), 2, "a small receive is copied to its size");
                assert_eq!(buffer.take_all(), b"ab"[..]);
                drop((reader, writer));
            });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn retained_payloads_do_not_exhaust_the_receive_pool() {
        RuntimeBuilder::new()
            .buffer_pool_size(1)
            .buffer_pool_buffer_len(8)
            .build()
            .unwrap()
            .block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap()).unwrap();
                let (mut reader, writer) = connected(&listener, b"abcdefghijklmnopqrstuvwx").await;
                let mut buffer = RecvBuffer::new(8, 8).unwrap();
                let mut retained: Vec<Bytes> = Vec::new();
                while retained.iter().map(Bytes::len).sum::<usize>() < 24 {
                    let ReadStatus::Data(count) = managed_read(&mut buffer, &mut reader).await.unwrap() else {
                        panic!("peer data ended early")
                    };
                    retained.push(buffer.take_payload(0..count, count).unwrap());
                }
                let joined: Vec<u8> = retained.iter().flat_map(|bytes| bytes.iter().copied()).collect();
                assert_eq!(joined, b"abcdefghijklmnopqrstuvwx");
                drop((reader, writer));
            });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn managed_payloads_outlive_the_runtime_and_cross_threads() {
        let data = RuntimeBuilder::new()
            .buffer_pool_size(1)
            .buffer_pool_buffer_len(16)
            .build()
            .unwrap()
            .block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap()).unwrap();
                let (mut reader, _writer) = connected(&listener, b"payload").await;
                let mut buffer = RecvBuffer::new(16, 16).unwrap();
                assert_eq!(
                    managed_read(&mut buffer, &mut reader).await.unwrap(),
                    ReadStatus::Data(7)
                );
                buffer.take_payload(0..7, 7).unwrap()
            });
        let slice = Bytes::slice(&data, 1..4);
        let handle = thread::spawn(move || data);
        assert_eq!(handle.join().unwrap(), b"payload"[..]);
        assert_eq!(slice, b"ayl"[..]);
    }
}
