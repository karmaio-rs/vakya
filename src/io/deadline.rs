//! Deadline scopes retain submitted operations until their buffers return.
use crate::{
    error::{DeadlineElapsed, TimeoutPhase},
    future::{Race, race},
};
use karmaio::{
    buf::{BufResult, IoBuf, IoVectoredBuf},
    io::AsyncWrite,
    runtime::{CancellationSource, FutureExt, is_operation_canceled},
};
use std::{
    future::Future,
    io,
    pin::pin,
    time::{Duration, Instant},
};

/// Returns the operation's original output even after timeout. Callers replace
/// only successful/cancellation results, preserving independent failures.
pub(crate) async fn settle<F: Future>(deadline: Option<Instant>, future: std::pin::Pin<&mut F>) -> (F::Output, bool) {
    let Some(deadline) = deadline else {
        return (future.await, false);
    };
    settle_unless(pin!(karmaio::time::sleep_until(deadline)), future).await
}

/// Like [`settle`], with any future as the end of the budget.
pub(crate) async fn settle_unless<F: Future, E: Future<Output = ()>>(
    elapsed: std::pin::Pin<&mut E>,
    future: std::pin::Pin<&mut F>,
) -> (F::Output, bool) {
    let source = CancellationSource::new();
    let mut operation = pin!(future.with_cancellation(source.token()));
    // A completed operation wins a simultaneous deadline, retaining real errors.
    match race(operation.as_mut(), elapsed).await {
        Race::First(output) => (output, false),
        Race::Second(()) => {
            source.cancel();
            (operation.await, true)
        }
    }
}

/// Converts a relative timeout into an absolute deadline.
///
/// A duration too large to represent as an `Instant` can never elapse, so it is
/// treated the same as no timeout.
pub(crate) fn after(timeout: Option<Duration>) -> Option<Instant> {
    timeout.and_then(|duration| Instant::now().checked_add(duration))
}

fn timed<T>(result: io::Result<T>, elapsed: bool, phase: TimeoutPhase) -> io::Result<T> {
    if elapsed && (result.is_ok() || result.as_ref().is_err_and(is_operation_canceled)) {
        Err(io::Error::new(io::ErrorKind::TimedOut, DeadlineElapsed(phase)))
    } else {
        result
    }
}

/// Static, private policy over the concrete write half. Each completion resets
/// the progress budget; time spent waiting for application frames is excluded.
pub(crate) struct Write<W> {
    pub(crate) inner: W,
    pub(crate) timeout: Option<Duration>,
}

impl<W: AsyncWrite> AsyncWrite for Write<W> {
    async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
        let (BufResult(result, buffer), elapsed) = settle(after(self.timeout), pin!(self.inner.write(buffer))).await;
        BufResult(timed(result, elapsed, TimeoutPhase::WriteProgress), buffer)
    }
    async fn write_vectored<B: IoVectoredBuf>(&mut self, buffers: B) -> BufResult<usize, B> {
        let (BufResult(result, buffers), elapsed) = settle(after(self.timeout), pin!(self.inner.write_vectored(buffers))).await;
        BufResult(timed(result, elapsed, TimeoutPhase::WriteProgress), buffers)
    }
    async fn flush(&mut self) -> io::Result<()> {
        let (result, elapsed) = settle(after(self.timeout), pin!(self.inner.flush())).await;
        timed(result, elapsed, TimeoutPhase::WriteProgress)
    }
    async fn shutdown(&mut self) -> io::Result<()> {
        let (result, elapsed) = settle(after(self.timeout), pin!(self.inner.shutdown())).await;
        timed(result, elapsed, TimeoutPhase::Shutdown)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_transport::Gate;
    use std::{cell::Cell, future::poll_fn, task::Poll};

    #[test]
    fn unrepresentable_deadlines_never_elapse() {
        assert!(after(None).is_none());
        let before = Instant::now();
        let deadline = after(Some(Duration::ZERO)).unwrap();
        assert!(deadline >= before && deadline <= Instant::now());
        assert!(after(Some(Duration::from_secs(1))).is_some());
        assert!(after(Some(Duration::MAX)).is_none());
    }

    #[test]
    fn elapsed_deadline_waits_for_completion_and_preserves_original_failure() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let complete = Gate::default();
            let returned = Cell::new(false);
            let operation = async {
                complete.wait().await;
                returned.set(true);
                Err::<(), _>(io::Error::new(io::ErrorKind::ConnectionReset, "original"))
            };
            let mut operation = pin!(operation);
            let mut work = pin!(settle(Some(Instant::now()), operation.as_mut()));
            assert!(poll_fn(|cx| Poll::Ready(work.as_mut().poll(cx))).await.is_pending());
            karmaio::time::sleep(Duration::from_millis(2)).await;
            assert!(poll_fn(|cx| Poll::Ready(work.as_mut().poll(cx))).await.is_pending());
            assert!(!returned.get());
            complete.open();
            let (result, elapsed) = work.await;
            assert!(elapsed);
            assert!(returned.get());
            assert_eq!(
                timed(result, elapsed, TimeoutPhase::WriteProgress).unwrap_err().kind(),
                io::ErrorKind::ConnectionReset
            );
        });
    }
}
