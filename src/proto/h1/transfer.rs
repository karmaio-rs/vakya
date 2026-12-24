//! Single operations of a transport, as futures that a driver keeps in a slot.
//!
//! Each owns the half that it uses, what the kernel needs, and nothing else. All
//! of it moves in and out for every message, and every layer around an operation
//! is walked again at each poll, so buffers, deadlines and retries stay with the
//! driver.
use bytes::{Bytes, BytesMut};
use karmaio::{
    buf::{BufResult, IoBuf, IoBufExt, IoVectoredBuf, Slice},
    io::{AsyncRead, AsyncWrite},
    runtime::{CancellationToken, FutureExt},
};
use std::{io, time::Instant};

/// The free part of a receive buffer, on loan to the kernel.
pub(super) type Vacancy = Slice<BytesMut>;

/// Where a receive puts its bytes.
pub(super) enum Target {
    Own(Vacancy),
    /// A buffer of the runtime's pool, of which up to this many bytes are used.
    /// Only for a reader that has a `managed_reader`.
    #[cfg(target_os = "linux")]
    Pool(usize),
}

/// What a receive brings back.
pub(super) enum Filled {
    Own(io::Result<usize>, Vacancy),
    #[cfg(target_os = "linux")]
    Pool(io::Result<Option<karmaio::buf::PooledBuf>>, usize),
}

impl Filled {
    /// How many bytes the receive had room for.
    pub(super) fn room(&self) -> usize {
        match self {
            Self::Own(_, space) => space.end().expect("a vacancy is bounded") - space.start(),
            #[cfg(target_os = "linux")]
            Self::Pool(_, length) => *length,
        }
    }
}

/// Receives once.
pub(super) async fn read<R: AsyncRead>(mut reader: R, target: Target, scope: CancellationToken) -> (R, Filled) {
    let filled = match target {
        Target::Own(space) => {
            let BufResult(result, space) = reader.read(space).with_cancellation(scope).await;
            Filled::Own(result, space)
        }
        #[cfg(target_os = "linux")]
        Target::Pool(length) => {
            use karmaio::io::AsyncReadManaged;
            let mut pool = reader.managed_reader().expect("the driver checked for a pool");
            Filled::Pool(pool.read_managed(length).with_cancellation(scope).await, length)
        }
    };
    (reader, filled)
}

/// Output on its way to the transport.
pub(super) struct Outbound<D> {
    /// Heads, framing and copied payloads.
    pub(super) bytes: Vec<u8>,
    /// A payload that is written from where it is, with the framing behind it.
    pub(super) payload: Option<(D, Bytes)>,
    /// How much of both was written.
    pub(super) written: usize,
    /// Whether nothing follows for now, so that buffering transports have to pass
    /// on what they hold.
    pub(super) flush: bool,
}

impl<D: IoBuf> Outbound<D> {
    /// How much is not written yet.
    pub(super) fn left(&self) -> usize {
        let payload = self.payload.as_ref();
        self.bytes.len() + payload.map_or(0, |(data, tail)| data.as_init().len() + tail.len()) - self.written
    }
}

/// Writes once, and flushes if that was the rest. The caller adds up what was
/// written. Output of which nothing is left is only flushed.
pub(super) async fn write<W: AsyncWrite, D: IoBuf>(
    mut writer: W,
    mut output: Outbound<D>,
    scope: CancellationToken,
) -> (W, io::Result<usize>, Outbound<D>) {
    let left = output.left();
    let mut result = Ok(0);
    if left > 0 {
        let bytes = std::mem::take(&mut output.bytes);
        result = match output.payload.take() {
            None => {
                let end = bytes.len();
                let rest = bytes.slice(output.written..end);
                let BufResult(result, rest) = writer.write(rest).with_cancellation(scope).await;
                output.bytes = rest.into_inner();
                observed("write", result)
            }
            Some((data, tail)) => {
                let rest = IoVectoredBuf::slice((bytes, (data, (tail,))), output.written);
                let BufResult(result, rest) = writer.write_vectored(rest).with_cancellation(scope).await;
                let (bytes, (data, (tail,))) = rest.into_inner();
                output.bytes = bytes;
                output.payload = Some((data, tail));
                observed("write_vectored", result)
            }
        };
    }
    while output.flush && matches!(result, Ok(count) if count == left) {
        match writer.flush().with_cancellation(scope).await {
            Ok(()) => break,
            // The caller repeats what was interrupted, and it may not repeat the
            // write, which is complete.
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => result = Err(error),
        }
    }
    (writer, result, output)
}

fn observed(operation: &'static str, result: io::Result<usize>) -> io::Result<usize> {
    if let Ok(count) = result {
        crate::trace::progress(operation, count);
    }
    result
}

/// Ends the output of the transport.
pub(super) async fn shut_down<W: AsyncWrite>(mut writer: W, scope: CancellationToken) -> (W, io::Result<()>) {
    let result = writer.shutdown().with_cancellation(scope).await;
    (writer, result)
}

/// How long an operation that is in flight may take.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Limit {
    None,
    Until(Instant),
    /// It took too long and was cancelled. It is over when it comes back.
    Passed,
}

impl Limit {
    pub(super) fn starting(deadline: Option<Instant>) -> Self {
        deadline.map_or(Self::None, Self::Until)
    }

    pub(super) fn deadline(self) -> Option<Instant> {
        match self {
            Self::Until(deadline) => Some(deadline),
            Self::None | Self::Passed => None,
        }
    }

    /// Ends the limit together with its operation. Returns whether it had passed.
    pub(super) fn end(&mut self) -> bool {
        std::mem::replace(self, Self::None) == Self::Passed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use karmaio::runtime::CancellationSource;

    /// Takes up to `accepts` bytes at once, and records what it got.
    struct Slow {
        accepts: usize,
        taken: Vec<u8>,
        flushes: usize,
    }

    impl AsyncWrite for Slow {
        async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
            let count = buffer.as_init().len().min(self.accepts);
            self.taken.extend_from_slice(&buffer.as_init()[..count]);
            BufResult(Ok(count), buffer)
        }

        async fn write_vectored<V: IoVectoredBuf>(&mut self, buffers: V) -> BufResult<usize, V> {
            let all: Vec<u8> = buffers.iter_slice().flatten().copied().collect();
            let count = all.len().min(self.accepts);
            self.taken.extend_from_slice(&all[..count]);
            BufResult(Ok(count), buffers)
        }

        async fn flush(&mut self) -> io::Result<()> {
            self.flushes += 1;
            Ok(())
        }

        async fn shutdown(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn output(bytes: &[u8], payload: Option<(&'static [u8], &'static [u8])>, flush: bool) -> Outbound<Bytes> {
        Outbound {
            bytes: bytes.to_vec(),
            payload: payload.map(|(data, tail)| (Bytes::from_static(data), Bytes::from_static(tail))),
            written: 0,
            flush,
        }
    }

    /// Writes until nothing is left. Returns what arrived, and the counts of
    /// writes and flushes.
    fn write_out(accepts: usize, mut output: Outbound<Bytes>) -> (Vec<u8>, usize, usize) {
        karmaio::Runtime::new().unwrap().block_on(async {
            let scope = CancellationSource::new();
            let mut writer = Slow {
                accepts,
                taken: Vec::new(),
                flushes: 0,
            };
            let mut writes = 0;
            loop {
                let (back, result, rest) = write(writer, output, scope.token()).await;
                (writer, output) = (back, rest);
                writes += 1;
                output.written += result.unwrap();
                if output.left() == 0 {
                    return (writer.taken, writes, writer.flushes);
                }
            }
        })
    }

    #[test]
    fn a_partial_write_continues_where_it_stopped_and_flushes_once() {
        for accepts in 1..=12 {
            let writes = 11usize.div_ceil(accepts);
            assert_eq!(
                write_out(accepts, output(b"head", Some((b"payload", b"")), true)),
                (b"headpayload".to_vec(), writes, 1)
            );
            assert_eq!(
                write_out(accepts, output(b"headcopied!", None, true)),
                (b"headcopied!".to_vec(), writes, 1)
            );
            assert_eq!(
                write_out(accepts, output(b"4\r\n", Some((b"data", b"\r\n0\r")), false)),
                (b"4\r\ndata\r\n0\r".to_vec(), writes, 0)
            );
        }
    }

    #[test]
    fn output_without_bytes_is_flushed_and_not_written() {
        assert_eq!(write_out(8, output(b"", None, true)), (Vec::new(), 1, 1));
    }

    #[test]
    fn a_limit_tells_once_that_it_has_passed() {
        let mut limit = Limit::starting(Some(Instant::now()));
        assert!(limit.deadline().is_some());
        assert!(!limit.end());
        limit = Limit::Passed;
        assert_eq!(limit.deadline(), None);
        assert!(limit.end());
        assert!(!limit.end());
        assert_eq!(Limit::starting(None), Limit::None);
    }
}
