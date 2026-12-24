//! Controls and outcomes of a caller-driven HTTP connection.
use crate::error::Error;
use crate::upgrade::{UpgradeKind, Upgraded};
use std::{fmt, future::Future, pin::Pin};

mod graceful;

pub use graceful::{GracefulShutdown, Watcher};

/// Concrete transport halves and unconsumed read-ahead after HTTP settlement.
/// Recovery avoids local shutdown; it does not promise that the peer kept the
/// transport open. Received bytes from a canceled idle read are preserved.
#[non_exhaustive]
pub struct ConnectionParts<R, W> {
    /// The original settled read half.
    pub reader: R,
    /// The original settled write half.
    pub writer: W,
    /// Unconsumed bytes received beyond the last admitted HTTP message.
    pub read_ahead: bytes::Bytes,
}

impl<R, W> fmt::Debug for ConnectionParts<R, W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionParts")
            .field("read_ahead_bytes", &self.read_ahead.len())
            .finish_non_exhaustive()
    }
}

/// Ownership returned after all retained HTTP operations have settled.
/// The caller continues driving an upgraded transport using its concrete halves.
#[non_exhaustive]
pub enum ConnectionOutcome<R, W> {
    /// HTTP completed and the connection was closed.
    Closed,
    /// HTTP retired cleanly without local shutdown, returning settled transport.
    Recovered(ConnectionParts<R, W>),
    /// HTTP transferred the transport and preserved unread protocol bytes.
    Upgraded(Upgraded<R, W>),
    /// HTTP transferred the transport, boxed, to a claimed [`crate::upgrade::OnUpgrade`].
    UpgradeClaimed(UpgradeKind),
}

impl<R, W> fmt::Debug for ConnectionOutcome<R, W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("Closed"),
            Self::Recovered(parts) => f.debug_tuple("Recovered").field(parts).finish(),
            Self::Upgraded(io) => f.debug_tuple("Upgraded").field(io).finish(),
            Self::UpgradeClaimed(kind) => f.debug_tuple("UpgradeClaimed").field(kind).finish(),
        }
    }
}

/// An unboxed, caller-driven HTTP connection.
///
/// Await it, spawn it, or call [`Self::run`] to drive it; the connection makes
/// progress only while driven. Role builders retain concrete I/O and
/// application futures in this driver.
/// No task is spawned. Bodies and services may borrow local state and need not
/// be `Send`. See [the crate documentation](crate#execution-and-ownership) for
/// what dropping an unfinished connection does and does not guarantee.
#[must_use = "the connection makes progress only while it is awaited or run"]
pub struct Connection<F> {
    future: F,
    control: ConnectionControl,
}

impl<F> fmt::Debug for Connection<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("control", &self.control)
            .finish_non_exhaustive()
    }
}

/// A nameable local connection with one boxed driver future.
/// Concrete transport outcomes and borrowed application lifetimes are retained.
/// No `Send` bound is added; use [`Connection::boxed`] to opt into erasure.
///
/// ```compile_fail
/// use vakya::connection::BoxedConnection;
/// fn require_send<T: Send>() {}
/// require_send::<BoxedConnection<'static, (), ()>>();
/// ```
pub type BoxedConnection<'a, R, W> =
    Connection<Pin<Box<dyn Future<Output = Result<ConnectionOutcome<R, W>, Error>> + 'a>>>;

impl<F> Connection<F> {
    pub(crate) fn new(future: F, control: ConnectionControl) -> Self {
        Self { future, control }
    }
}

impl<R, W, F> Connection<F>
where
    F: Future<Output = Result<ConnectionOutcome<R, W>, Error>>,
{
    /// Box this driver once, retaining its control and concrete transport outcome.
    /// The lifetime permits borrowing local bodies and services. No task is spawned.
    pub fn boxed<'a>(self) -> BoxedConnection<'a, R, W>
    where
        F: 'a,
    {
        Connection {
            future: Box::pin(self.future),
            control: self.control,
        }
    }

    /// Obtain a local handle for graceful shutdown or explicit abort.
    pub fn control(&self) -> ConnectionControl {
        self.control.clone()
    }

    /// Drive HTTP and recover concrete halves at a clean terminal boundary.
    ///
    /// This selects recovery before driving starts and avoids local transport
    /// shutdown on clean closure. Pending reads and flushes still settle, and
    /// unread input is preserved. A client in this mode does not watch an idle
    /// transport for closure by the peer: canceling that read would leave some
    /// transports, such as TLS, unusable after recovery. Upgrade outcomes remain
    /// unchanged. Protocol, body, and I/O failures, explicit abort, and
    /// unfinished body abandonment do not return recovered parts. The peer may
    /// already have closed its side.
    ///
    /// Recovery needs a protocol that can stop at a message boundary, as HTTP/1
    /// does. A connection that cannot stop there closes as [`Self::run`] does,
    /// so always handle [`ConnectionOutcome::Closed`].
    ///
    /// # Errors
    /// Returns the same originating failures and settled cancellation as [`Self::run`].
    pub fn run_without_shutdown(self) -> F {
        self.control.recover_transport();
        self.future
    }

    /// Drive exchanges sequentially, with independent reads and writes in each
    /// direction, until closure or error.
    ///
    /// A validated 101 or successful CONNECT returns settled transport halves
    /// in `ConnectionOutcome::Upgraded`, or `UpgradeClaimed` when a correlated
    /// [`crate::upgrade::OnUpgrade`] owns them. Ordinary closure returns `Closed`.
    ///
    /// # Errors
    /// Explicit abort reports `Canceled`; expired deadlines report `Timeout`.
    /// Retained transport operations settle before either is returned.
    /// Returns protocol, service, body, and transport failures with their sources.
    // Return the already constructed future directly: an extra async wrapper
    // duplicates the entire concrete driver state in unoptimized builds.
    pub fn run(self) -> F {
        self.future
    }
}

/// Awaiting a connection drives it exactly like [`Connection::run`].
impl<R, W, F> std::future::IntoFuture for Connection<F>
where
    F: Future<Output = Result<ConnectionOutcome<R, W>, Error>>,
{
    type Output = F::Output;
    type IntoFuture = F;

    #[inline]
    fn into_future(self) -> F {
        self.future
    }
}

/// A cloneable local control handle for a caller-driven connection.
///
/// Requests take effect while `run()` is driven. Dropping this handle does not
/// stop the connection. Graceful shutdown completes accepted work; abort drops
/// application waits but cancels and awaits retained transport operations.
/// Custom transports must cooperate with Karmaio cancellation to finish.
#[derive(Clone, Debug)]
pub struct ConnectionControl {
    shared: std::rc::Rc<ControlState>,
}

#[derive(Debug, Default)]
struct ControlState {
    trace: crate::trace::Scope,
    shutdown: std::cell::Cell<Shutdown>,
    recover_transport: std::cell::Cell<bool>,
    /// Notified on every shutdown transition. Waiters create `notified()`
    /// before checking `shutdown`, so a transition between the check and the
    /// wait is not lost.
    changed: karmaio::sync::local::Notify,
    /// The driver, while it waits. It checks `shutdown` on every poll.
    driver: std::cell::RefCell<Option<std::task::Waker>>,
}

/// Control handles request monotonic shutdown transitions. The driver escalates
/// an expired graceful deadline to Aborted and stops admission on release.
/// This state requests work; only the retained driver future certifies settlement.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum Shutdown {
    #[default]
    Running,
    Graceful {
        deadline: Option<std::time::Instant>,
    },
    Aborted,
}

impl Shutdown {
    fn graceful(self, requested: Option<std::time::Instant>) -> Self {
        match self {
            Self::Aborted => Self::Aborted,
            Self::Running => Self::Graceful { deadline: requested },
            Self::Graceful { deadline } => Self::Graceful {
                deadline: match (deadline, requested) {
                    (Some(old), Some(new)) => Some(old.min(new)),
                    (old, new) => old.or(new),
                },
            },
        }
    }
}

impl ConnectionControl {
    pub(crate) fn new(role: &'static str) -> Self {
        Self {
            shared: std::rc::Rc::new(ControlState {
                trace: crate::trace::Scope::connection(role),
                ..ControlState::default()
            }),
        }
    }

    // Set only by consuming Connection::run_without_shutdown before driving.
    pub(crate) fn recover_transport(&self) {
        self.shared.recover_transport.set(true);
    }

    #[inline]
    pub(crate) fn recovering(&self) -> bool {
        self.shared.recover_transport.get()
    }

    /// Stop new admission and finish accepted work without an implicit deadline.
    /// This never relaxes an earlier deadline or abort request. An HTTP/1
    /// server whose response head is not written yet announces the closure with
    /// `Connection: close`.
    ///
    /// Completion is local: it does not acknowledge the peer's transport teardown
    /// or guarantee that the peer's driver also returns success. Transport errors
    /// observed while closing are still reported by `run()`.
    pub fn graceful_shutdown(&self) {
        self.shared.trace.lifecycle("graceful shutdown requested");
        self.shared.shutdown.set(self.shared.shutdown.get().graceful(None));
        self.wake();
    }

    /// Request immediate cancellation and settlement of the connection.
    /// `run()` reports `Canceled` unless an originating failure is retained.
    pub fn abort(&self) {
        self.shared.trace.lifecycle("abort requested");
        self.shared.shutdown.set(Shutdown::Aborted);
        self.wake();
    }

    /// Stop admission now and escalate to abort at this absolute deadline.
    /// Repeated requests retain the earliest deadline. Expiration is reported
    /// as `Timeout` after transport operations settle.
    pub fn graceful_shutdown_with_deadline(&self, deadline: std::time::Instant) {
        self.shared.trace.lifecycle("graceful shutdown requested");
        self.shared
            .shutdown
            .set(self.shared.shutdown.get().graceful(Some(deadline)));
        self.wake();
    }

    fn wake(&self) {
        self.shared.changed.notify_waiters();
        let driver = self.shared.driver.borrow_mut().take();
        if let Some(driver) = driver {
            driver.wake();
        }
    }

    /// Marks the connection as driven until the returned guard is dropped.
    pub(crate) fn start(&self) -> Driving<'_> {
        self.shared.trace.lifecycle("driver started");
        Driving(self)
    }

    /// Reports what was asked of the connection, and registers its driver for
    /// the next request.
    #[inline]
    pub(crate) fn poll_shutdown(&self, cx: &mut std::task::Context<'_>) -> Shutdown {
        let mut driver = self.shared.driver.borrow_mut();
        if driver.as_ref().is_none_or(|waker| !waker.will_wake(cx.waker())) {
            *driver = Some(cx.waker().clone());
        }
        self.shared.shutdown.get()
    }

    /// Turns a graceful shutdown whose deadline has passed into an abort.
    #[inline]
    pub(crate) fn aborted(&self) -> bool {
        self.shared.shutdown.get() == Shutdown::Aborted
    }

    pub(crate) fn expire(&self) {
        self.shared.trace.lifecycle("canceling retained operations");
        self.shared.shutdown.set(Shutdown::Aborted);
        self.wake();
    }

    /// Records how the driver ended.
    pub(crate) fn settled<T>(&self, result: &Result<T, Error>) {
        match result {
            Ok(_) => self.shared.trace.lifecycle("driver settled"),
            Err(error) => self.shared.trace.failure(error.kind()),
        }
    }

    #[inline]
    pub(crate) fn stopping(&self) -> bool {
        self.shared.shutdown.get() != Shutdown::Running
    }

    /// Returns a wait for the next shutdown transition. Create it before
    /// checking [`Self::stopping`], then await it if the check was negative.
    /// Once stopping, the connection never runs again.
    #[cfg(feature = "client")]
    pub(crate) fn changed(&self) -> karmaio::sync::local::Notified<'_> {
        self.shared.changed.notified()
    }

    pub(crate) fn instrument<F: std::future::Future>(
        &self,
        future: F,
    ) -> impl std::future::Future<Output = F::Output> + use<F> {
        self.shared.trace.instrument(future)
    }
}

/// Stops admission once the driver is gone, however it ended.
pub(crate) struct Driving<'a>(&'a ConnectionControl);

impl Drop for Driving<'_> {
    fn drop(&mut self) {
        let control = self.0;
        control
            .shared
            .shutdown
            .set(control.shared.shutdown.get().graceful(None));
        control.wake();
        control.shared.trace.lifecycle("driver released");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn shutdown_requests_preserve_the_earliest_deadline_and_abort() {
        let control = ConnectionControl::new("test");
        let early = Instant::now() + Duration::from_secs(1);
        let late = early + Duration::from_secs(1);
        assert!(!control.stopping());
        control.graceful_shutdown();
        assert!(control.stopping());
        assert_eq!(control.shared.shutdown.get(), Shutdown::Graceful { deadline: None });
        control.graceful_shutdown_with_deadline(late);
        control.graceful_shutdown_with_deadline(early);
        control.graceful_shutdown();
        control.graceful_shutdown_with_deadline(late);
        assert_eq!(
            control.shared.shutdown.get(),
            Shutdown::Graceful { deadline: Some(early) }
        );
        control.abort();
        control.graceful_shutdown();
        control.graceful_shutdown_with_deadline(early);
        assert_eq!(control.shared.shutdown.get(), Shutdown::Aborted);
    }
}
