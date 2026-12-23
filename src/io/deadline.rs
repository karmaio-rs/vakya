//! Deadlines of a connection, and one timer for all of them.
use crate::error::{DeadlineElapsed, TimeoutPhase};
use karmaio::runtime::is_operation_canceled;
use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll, ready},
    time::{Duration, Instant},
};

/// Converts a relative timeout into an absolute deadline.
///
/// A duration too large to represent as an `Instant` can never elapse, so it is
/// treated the same as no timeout.
pub(crate) fn after(timeout: Option<Duration>) -> Option<Instant> {
    timeout.and_then(|duration| Instant::now().checked_add(duration))
}

/// A timer that a connection keeps for all of its deadlines.
///
/// Each request moves the deadline forward, and the operation it guards nearly
/// always finishes first, so a runtime timer per operation would be registered
/// and removed again every time. This one stays registered at the earliest
/// deadline it was asked to wait for. If that moment passes and the deadline
/// has moved since, it registers again, which costs one wakeup per timeout
/// period instead of two timer updates per request.
#[derive(Default)]
pub(crate) struct DeadlineTimer {
    armed: Option<(Instant, Sleep)>,
}

type Sleep = Pin<Box<dyn Future<Output = ()>>>;

impl DeadlineTimer {
    /// Completes once `deadline` has passed.
    pub(crate) fn poll_elapsed(&mut self, cx: &mut Context<'_>, deadline: Instant) -> Poll<()> {
        loop {
            match &mut self.armed {
                Some((at, sleep)) if *at <= deadline => {
                    ready!(sleep.as_mut().poll(cx));
                    let reached = *at == deadline;
                    self.armed = None;
                    if reached {
                        return Poll::Ready(());
                    }
                }
                // Not registered yet, or only for a later moment.
                _ => self.armed = Some((deadline, Box::pin(karmaio::time::sleep_until(deadline)))),
            }
        }
    }
}

/// Turns the result of an operation that ran out of time into a timeout, unless
/// it failed on its own.
pub(crate) fn timed<T>(result: io::Result<T>, elapsed: bool, phase: TimeoutPhase) -> io::Result<T> {
    if elapsed && (result.is_ok() || result.as_ref().is_err_and(is_operation_canceled)) {
        Err(io::Error::new(io::ErrorKind::TimedOut, DeadlineElapsed(phase)))
    } else {
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::poll_fn;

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
    fn deadline_timer_follows_deadlines_that_move_either_way() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let mut timer = DeadlineTimer::default();
            let start = Instant::now();
            let at = |millis| start + Duration::from_millis(millis);
            let pending = async |timer: &mut DeadlineTimer, deadline| {
                poll_fn(|cx| Poll::Ready(timer.poll_elapsed(cx, deadline).is_pending())).await
            };

            // A later deadline keeps the registration, an earlier one replaces it.
            assert!(pending(&mut timer, at(10_000)).await);
            assert!(pending(&mut timer, at(20_000)).await);
            assert_eq!(timer.armed.as_ref().map(|(armed, _)| *armed), Some(at(10_000)));
            assert!(pending(&mut timer, at(5)).await);
            assert_eq!(timer.armed.as_ref().map(|(armed, _)| *armed), Some(at(5)));

            // Registered at 5 ms, but the deadline has moved to 20 ms.
            poll_fn(|cx| timer.poll_elapsed(cx, at(20))).await;
            assert!(Instant::now() >= at(20));
            // One that has already passed completes at once.
            assert!(!pending(&mut timer, at(20)).await);
        });
    }
}
