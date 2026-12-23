use crate::error::{Error, ErrorDetail, ErrorKind, LimitKind};
use bytes::{Buf, Bytes, BytesMut};
use karmaio::buf::{IoBufExt, Slice};
use std::{io, mem, ops::Range};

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
    /// How large the allocation behind `bytes` was when it was made. `bytes` only
    /// knows the part of it that was not handed out.
    allocated: usize,
    kept_when_empty: usize,
    max_retained: usize,
}

impl RecvBuffer {
    pub(crate) fn new(kept_when_empty: usize, max_retained: usize) -> Result<Self, Error> {
        if kept_when_empty == 0 || kept_when_empty > max_retained {
            return Err(Error::new(
                ErrorKind::Limit,
                "receive limits must be nonzero and ordered",
            ));
        }

        Ok(Self {
            bytes: BytesMut::new(),
            allocated: 0,
            kept_when_empty,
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

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Removes a parsed control-data prefix while preserving later bytes. The
    /// storage stays until [`Self::release_if_empty`].
    pub(crate) fn consume(&mut self, count: usize) -> Result<(), Error> {
        if count > self.len() {
            return Err(Error::new(
                ErrorKind::Internal,
                "receive buffer consumed beyond initialized bytes",
            ));
        }

        self.bytes.advance(count);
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
        self.release_if_empty();
        Ok(prefix)
    }

    /// Transfers a decoded payload range while discarding framing it consumed. The
    /// rest of the storage stays until [`Self::release_if_empty`].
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
        Ok(consumed)
    }

    /// Transfers all retained read-ahead.
    pub(crate) fn take_all(&mut self) -> Bytes {
        mem::take(&mut self.bytes).freeze()
    }

    /// Lends out the space for one read of up to `length` bytes behind what is
    /// buffered. Give it back with [`Self::finish_read`]. Until then the buffer is
    /// empty, so a read that is dropped takes the storage with it.
    pub(crate) fn start_read(&mut self, length: usize) -> Result<Slice<BytesMut>, Error> {
        let target = self.permitted(length)?;
        Ok(self.lend(target))
    }

    /// Like [`Self::start_read`], for the next piece of a body. A small piece leaves
    /// most of the storage unused, and the next one goes there if at least half of
    /// `length` is left. With less, a large message would take more reads.
    #[cfg(feature = "client")]
    pub(crate) fn start_piece(&mut self, length: usize) -> Result<Slice<BytesMut>, Error> {
        let target = self.permitted(length)?;
        let left = self.bytes.capacity() - self.len();
        if left >= target / 2 {
            return Ok(self.lend(target.min(left)));
        }
        if self.is_empty() && self.allocated < target {
            self.release();
        }
        Ok(self.lend(target))
    }

    /// How much of `length` may be read behind what is buffered.
    fn permitted(&self, length: usize) -> Result<usize, Error> {
        match length.min(self.max_retained.saturating_sub(self.len())) {
            0 => Err(Error::new(ErrorKind::Limit, "receive buffer limit reached")
                .with_detail(ErrorDetail::IncomingLimit(LimitKind::RetainedInput))),
            permitted => Ok(permitted),
        }
    }

    /// Like [`Self::start_read`], for the missing `length` bytes of a payload that
    /// goes to the application in one piece. The caller bounds them: the limit of
    /// this buffer is for input that the connection has to keep.
    pub(crate) fn start_payload(&mut self, length: usize) -> Slice<BytesMut> {
        debug_assert!(length > 0);
        self.lend(length)
    }

    fn lend(&mut self, length: usize) -> Slice<BytesMut> {
        let start = self.len();
        let mut bytes = mem::take(&mut self.bytes);
        let rest = bytes.capacity();
        bytes.reserve(length);
        if bytes.capacity() > rest {
            self.allocated = bytes.capacity();
        }
        // The reservation succeeded, so this addition cannot overflow.
        bytes.slice(start..start + length)
    }

    /// Takes back the space of [`Self::start_read`] with what was read into it.
    pub(crate) fn finish_read(
        &mut self,
        result: io::Result<usize>,
        space: Slice<BytesMut>,
    ) -> Result<ReadStatus, Error> {
        let start = space.start();
        let end = space.end().expect("the space of a read is bounded");
        self.bytes = space.into_inner();
        match result {
            Ok(count) if count > end - start || self.len() != start + count => Err(Error::new(
                ErrorKind::Io,
                "reader reported an inconsistent initialized length",
            )),
            Ok(0) => Ok(ReadStatus::Eof),
            Ok(count) => {
                crate::trace::progress("read", count);
                Ok(ReadStatus::Data(count))
            }
            Err(error) => Err(Error::from(error)),
        }
    }

    /// Lets go of the storage while a managed receive waits, so that an idle
    /// connection holds none. Only an empty buffer can wait this way.
    #[cfg(target_os = "linux")]
    pub(crate) fn start_managed(&mut self) {
        debug_assert!(self.is_empty());
        self.bytes = BytesMut::new();
    }

    /// Takes the buffer of a managed receive for up to `target` bytes.
    ///
    /// A large receive keeps the pool's allocation, which leaves the pool. A small
    /// one is copied, so that its buffer returns to the pool and the connection
    /// does not retain a mostly empty allocation.
    #[cfg(target_os = "linux")]
    pub(crate) fn accept_managed(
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
        self.allocated = self.bytes.capacity();
        Ok(ReadStatus::Data(count))
    }

    /// Lets go of storage that does not suit the next read of `length` bytes, for a
    /// connection that may wait long for it: too small, or more than twice as large.
    #[cfg(feature = "client")]
    pub(crate) fn release_unsuitable(&mut self, length: usize) {
        if self.is_empty() && (self.allocated < length || self.allocated / 2 > length) {
            self.release();
        }
    }

    /// Lets go of the storage of an empty buffer. Enlarging it instead would keep
    /// the part that was handed out, and add `length` to that.
    #[cfg(feature = "client")]
    fn release(&mut self) {
        debug_assert!(self.is_empty());
        self.bytes = BytesMut::new();
        self.allocated = 0;
    }

    #[cfg(test)]
    pub(crate) fn portable_mut(&mut self) -> &mut BytesMut {
        &mut self.bytes
    }

    /// Lets go of a large allocation that was read out completely.
    pub(crate) fn release_if_empty(&mut self) {
        let threshold = self.kept_when_empty.saturating_mul(4).min(self.max_retained);
        if self.bytes.is_empty() && self.bytes.capacity() > threshold {
            self.bytes = BytesMut::new();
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
    use crate::test_transport::{Gate, ReadStep, Reader};
    use karmaio::{
        io::AsyncRead,
        runtime::{CancellationSource, operation_canceled},
    };
    use std::{
        future::Future,
        pin::pin,
        task::{Context, Poll, Waker},
    };

    /// Reads once, for as much as the buffer was created for.
    async fn read(mut buffer: RecvBuffer, reader: &mut Reader) -> (Result<ReadStatus, Error>, RecvBuffer) {
        let space = match buffer.start_read(buffer.kept_when_empty) {
            Ok(space) => space,
            Err(error) => return (Err(error), buffer),
        };
        let (result, space) = reader.read(space).await.into_parts();
        let result = buffer.finish_read(result, space);
        (result, buffer)
    }

    #[test]
    fn short_reads_obey_retained_bound_and_eof_preserves_read_ahead() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let mut reader = Reader::new([
                ReadStep::Data(Bytes::from_static(b"ab")),
                ReadStep::Data(Bytes::from_static(b"cdefgh")),
            ]);
            let buffer = RecvBuffer::new(3, 7).unwrap();
            let (result, buffer) = read(buffer, &mut reader).await;
            assert_eq!(result.unwrap(), ReadStatus::Data(2));
            let (result, buffer) = read(buffer, &mut reader).await;
            assert_eq!(result.unwrap(), ReadStatus::Data(3));
            let (result, buffer) = read(buffer, &mut reader).await;
            assert_eq!(result.unwrap(), ReadStatus::Data(2));
            assert_eq!(buffer.bytes(), b"abcdefg");
            let (result, mut buffer) = read(buffer, &mut reader).await;
            assert_eq!(result.unwrap_err().kind(), ErrorKind::Limit);
            assert_eq!(reader.submissions, 3);
            assert_eq!(reader.capacities, [3, 3, 2]);
            buffer.consume(4).unwrap();
            let (result, buffer) = read(buffer, &mut reader).await;
            assert_eq!(result.unwrap(), ReadStatus::Data(1));
            let (result, buffer) = read(buffer, &mut reader).await;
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
            let (result, mut buffer) = read(buffer, &mut reader).await;
            result.unwrap();
            buffer.consume(4).unwrap();
            let pointer = buffer.bytes()[3..].as_ptr();
            let body = buffer.take_payload(3..7, 9).unwrap();
            assert_eq!(body.as_ref().as_ptr(), pointer);
            assert_eq!(body.as_ref(), b"body");
            assert_eq!(buffer.bytes(), b"NEXT");
            let (result, mut buffer) = read(buffer, &mut reader).await;
            result.unwrap();
            assert_eq!(body.as_ref(), b"body");
            let pointer = buffer.bytes().as_ptr();
            let read_ahead = buffer.take_all();
            assert_eq!(read_ahead, "NEXTlater");
            assert_eq!(read_ahead.as_ptr(), pointer);
        });
    }

    #[cfg(feature = "client")]
    #[test]
    fn the_next_piece_uses_what_the_last_one_left_of_the_storage() {
        use karmaio::buf::{IoBufMut, SetLen};
        let mut buffer = RecvBuffer::new(8, 1024).unwrap();
        let receive = |buffer: &mut RecvBuffer, length, count| {
            let mut space = buffer.start_piece(length).unwrap();
            let room = space.end().unwrap() - space.start();
            space.as_uninit()[..count].fill(std::mem::MaybeUninit::new(b'x'));
            // SAFETY: exactly this prefix has just been initialized.
            unsafe { space.set_len(count) };
            buffer.finish_read(Ok(count), space).unwrap();
            (room, buffer.take_payload(0..count, count).unwrap())
        };
        let (room, first) = receive(&mut buffer, 256, 100);
        assert_eq!(room, 256);
        // More than half of the room is left, so nothing is allocated.
        let (room, second) = receive(&mut buffer, 256, 100);
        assert_eq!(room, 156);
        assert_eq!(second.as_ptr(), first.as_ptr().wrapping_add(100));
        // Now it is less. The pieces that the application holds keep their bytes.
        let (room, third) = receive(&mut buffer, 256, 10);
        assert_eq!(room, 256);
        assert_ne!(third.as_ptr(), second.as_ptr().wrapping_add(100));
        assert!(first.iter().chain(&second).chain(&third).all(|&byte| byte == b'x'));

        assert!(buffer.portable_mut().capacity() > 0);
        buffer.release_if_empty();
        assert_eq!(buffer.portable_mut().capacity(), 0);
    }

    #[cfg(feature = "client")]
    #[test]
    fn only_storage_that_suits_the_next_read_is_kept_after_all_of_it_was_handed_out() {
        for (needed, kept) in [(511, false), (512, true), (1024, true), (1025, false)] {
            let mut buffer = RecvBuffer::new(1024, 4096).unwrap();
            let space = buffer.start_piece(1024).unwrap();
            buffer.finish_read(Ok(0), space).unwrap();
            buffer.bytes.resize(1024, b'x');
            drop(buffer.take_payload(0..1024, 1024).unwrap());
            buffer.release_if_empty();
            buffer.release_unsuitable(needed);
            // Nothing is left of it either way, but it can come back whole.
            assert_eq!(buffer.bytes.capacity(), 0);
            assert_eq!(buffer.bytes.try_reclaim(1024), kept, "{needed}");
        }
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
                let (_, buffer) = read(buffer, &mut reader).await;
                let mut future = pin!(read(buffer, &mut reader));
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
    fn an_io_error_preserves_existing_input() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let mut reader = Reader::new([ReadStep::Error(std::io::Error::other("failed"))]);
            let mut buffer = RecvBuffer::new(8, 16).unwrap();
            buffer.portable_mut().extend_from_slice(b"prefix");
            let (result, buffer) = read(buffer, &mut reader).await;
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
    use std::{io::Write, thread};

    #[cfg(target_os = "linux")]
    async fn managed_read(buffer: &mut RecvBuffer, reader: &mut OwnedReadHalf<TcpStream>) -> Result<ReadStatus, Error> {
        use karmaio::io::AsyncReadManaged;
        let target = buffer.kept_when_empty;
        buffer.start_managed();
        let received = reader.read_managed(target).await;
        buffer.accept_managed(received, target)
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
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
