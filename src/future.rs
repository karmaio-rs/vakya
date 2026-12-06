#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
use std::{future::poll_fn, task::Poll};

#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Race<A, B> {
    First(A),
    Second(B),
}

/// Polls the first future preferentially without owning or dropping either.
/// Submitted I/O must remain pinned and be driven to completion after a control
/// event wins. A cancellation request alone does not recover its owned buffers.
#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
pub(crate) async fn race<A: std::future::Future, B: std::future::Future>(
    mut first: std::pin::Pin<&mut A>,
    mut second: std::pin::Pin<&mut B>,
) -> Race<A::Output, B::Output> {
    poll_fn(|cx| {
        if let Poll::Ready(output) = first.as_mut().poll(cx) {
            return Poll::Ready(Race::First(output));
        }
        second.as_mut().poll(cx).map(Race::Second)
    })
    .await
}

/// Waits on an internal, drop-safe control future (a rendezvous, demand or
/// permission wait), abandoning it as soon as `token` is cancelled.
///
/// Karmaio I/O submitted while the wait is polled is attached to `token`. Never
/// use this for application futures; see [`abandon_on_cancel`].
#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
pub(crate) async fn cancellable_wait<F: std::future::Future>(
    future: F,
    token: Option<karmaio::runtime::CancellationToken>,
) -> Option<F::Output> {
    use karmaio::runtime::FutureExt;
    match token {
        Some(token) => future.with_cancellation(token).fail_fast().await.ok(),
        None => Some(future.await),
    }
}

/// Waits on an application future (a service call or a body's frame wait),
/// dropping it as soon as `token` is cancelled.
///
/// Unlike [`cancellable_wait`], the future's own Karmaio I/O is not attached to
/// `token`. Application types such as `ReaderBody` retain submitted reads
/// across dropped waits, and the connection's cancellation must not cancel
/// those on their behalf. Never use this helper for submitted I/O: it owns the
/// losing future and drops it.
#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
pub(crate) async fn abandon_on_cancel<F: std::future::Future>(
    future: F,
    token: Option<karmaio::runtime::CancellationToken>,
) -> Option<F::Output> {
    let Some(token) = token else { return Some(future.await) };
    let mut canceled = std::pin::pin!(token.cancelled());
    let mut future = std::pin::pin!(future);
    match race(canceled.as_mut(), future.as_mut()).await {
        Race::First(()) => None,
        Race::Second(output) => Some(output),
    }
}

#[cfg(all(test, all(feature = "http1", any(feature = "client", feature = "server"))))]
mod tests {
    use super::*;
    use crate::test_transport::Gate;
    use karmaio::runtime::CancellationSource;
    use std::{
        cell::Cell,
        future::Future,
        pin::pin,
        task::{Context, Waker},
    };

    /// Both helpers drop the waiter on cancellation, and a cancellation that
    /// is already ready wins over a future that became ready at the same time.
    macro_rules! assert_cancellation_drops_waiter {
        ($helper:ident) => {{
            struct Dropped<'a>(&'a Cell<bool>);
            impl Drop for Dropped<'_> {
                fn drop(&mut self) {
                    self.0.set(true);
                }
            }
            karmaio::Runtime::new().unwrap().block_on(async {
                let source = CancellationSource::new();
                let gate = Gate::default();
                let dropped = Cell::new(false);
                let wait = async {
                    let _guard = Dropped(&dropped);
                    gate.wait().await;
                    42
                };
                let mut future = pin!($helper(wait, Some(source.token())));
                let mut cx = Context::from_waker(Waker::noop());
                assert!(future.as_mut().poll(&mut cx).is_pending());
                assert!(!dropped.get());
                source.cancel();
                gate.open();
                assert_eq!(future.await, None);
                assert!(dropped.get());
                assert_eq!($helper(async { 42 }, None).await, Some(42));
            });
        }};
    }

    #[test]
    fn canceling_control_wait_drops_waiter_and_ready_cancellation_wins() {
        assert_cancellation_drops_waiter!(cancellable_wait);
    }

    #[test]
    fn canceling_application_wait_drops_waiter_and_ready_cancellation_wins() {
        assert_cancellation_drops_waiter!(abandon_on_cancel);
    }
}
