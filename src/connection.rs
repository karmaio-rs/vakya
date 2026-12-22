//! Controls and outcomes of a caller-driven HTTP connection.
use crate::error::{Error, ErrorDetail, ErrorKind, TimeoutPhase};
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
}

/// Control handles request monotonic shutdown transitions. The driver escalates
/// an expired graceful deadline to Aborted and stops admission on release.
/// This state requests work; only the retained driver future certifies settlement.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum Shutdown {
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
    }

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

    #[cfg(feature = "server")]
    pub(crate) async fn stopped(&self) {
        loop {
            let changed = self.shared.changed.notified();
            if self.stopping() {
                return;
            }
            changed.await;
        }
    }

    async fn abort_requested(&self) -> ErrorKind {
        use crate::future::{Race, race};
        loop {
            let changed = std::pin::pin!(self.shared.changed.notified());
            let deadline = match self.shared.shutdown.get() {
                Shutdown::Aborted => return ErrorKind::Canceled,
                Shutdown::Graceful {
                    deadline: Some(deadline),
                } => deadline,
                Shutdown::Running | Shutdown::Graceful { deadline: None } => {
                    changed.await;
                    continue;
                }
            };
            // A transition wins a simultaneous deadline: an abort or an
            // earlier deadline is re-read before escalating.
            let timer = std::pin::pin!(karmaio::time::sleep_until(deadline));
            if let Race::Second(()) = race(changed, timer).await {
                self.shared.shutdown.set(Shutdown::Aborted);
                self.wake();
                return ErrorKind::Timeout;
            }
        }
    }

    pub(crate) fn instrument<F: std::future::Future>(
        &self,
        future: F,
    ) -> impl std::future::Future<Output = F::Output> + use<F> {
        self.shared.trace.instrument(future)
    }

    pub(crate) async fn drive<F, T>(
        &self,
        source: &karmaio::runtime::CancellationSource,
        future: std::pin::Pin<&mut F>,
    ) -> Result<T, Error>
    where
        F: std::future::Future<Output = Result<T, Error>>,
    {
        use crate::future::{Race, race};
        struct Guard<'a>(&'a ConnectionControl);

        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.0.shared.shutdown.set(self.0.shared.shutdown.get().graceful(None));
                self.0.wake();
                self.0.shared.trace.lifecycle("driver released");
            }
        }

        let _guard = Guard(self);

        self.shared.trace.lifecycle("driver started");
        let mut future = std::pin::pin!(future);
        let mut abort = std::pin::pin!(self.abort_requested());

        let result = match race(abort.as_mut(), future.as_mut()).await {
            Race::Second(result) => result,
            Race::First(kind) => {
                self.shared.trace.lifecycle("canceling retained operations");
                source.cancel();
                let result = future.await;
                match result {
                    Err(error) if !error.is_canceled() => Err(error),
                    _ => Err(Error::new(kind, "connection shutdown requested").classified(
                        (kind == ErrorKind::Timeout).then_some(ErrorDetail::Timeout(TimeoutPhase::Shutdown)),
                    )),
                }
            }
        };

        if let Err(error) = &result {
            self.shared.trace.failure(error.kind());
        } else {
            self.shared.trace.lifecycle("driver settled");
        }

        result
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
