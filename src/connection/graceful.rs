use super::{Connection, ConnectionControl, ConnectionOutcome};
use crate::error::Error;
use karmaio::sync::local::Notify;
use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    fmt,
    future::Future,
    rc::Rc,
    time::Instant,
};

/// Coordinates graceful shutdown across many caller-driven connections.
///
/// Wrap each accepted connection with [`Self::watch`], or with
/// [`Watcher::watch`] from a [`Self::watcher`] handle, and drive the returned
/// future, usually on its own local task. [`Self::shutdown`] then asks every
/// watched connection to stop admitting requests and finish accepted work,
/// and waits until all of them have returned. Connections watched after
/// shutdown begins are asked to stop as soon as they are watched.
///
/// The group works with any connection from this crate, independent of
/// protocol or role. It spawns nothing: shutdown completes only while the
/// watched futures are driven.
///
/// ```no_run
/// use std::{convert::Infallible, time::{Duration, Instant}};
/// use vakya::{Response, body::Empty, connection::GracefulShutdown};
/// use vakya::{server::conn::http1::Builder, service::service_fn};
///
/// async fn serve(listener: karmaio::net::tcp::TcpListener) -> std::io::Result<()> {
///     let graceful = GracefulShutdown::new();
///     for _ in 0..100 {
///         let (socket, _) = listener.accept().await?;
///         let service = service_fn(async |_| Ok::<_, Infallible>(Response::new(Empty::new())));
///         let connection = Builder::new().serve_connection(socket, service);
///         karmaio::runtime::spawn_local(graceful.watch(connection));
///     }
///     // Abort connections that are still busy after five seconds.
///     graceful.shutdown_with_deadline(Instant::now() + Duration::from_secs(5)).await;
///     Ok(())
/// }
/// ```
pub struct GracefulShutdown {
    group: Rc<Group>,
}

/// A cloneable handle that adds connections to a [`GracefulShutdown`] group.
///
/// Watchers keep the group's shutdown request alive: connections watched
/// through one after [`GracefulShutdown::shutdown`] begins stop immediately.
#[derive(Clone)]
pub struct Watcher {
    group: Rc<Group>,
}

#[derive(Default)]
struct Group {
    connections: RefCell<HashMap<u64, ConnectionControl>>,
    next_id: Cell<u64>,
    /// `Some` once shutdown began, holding its optional abort deadline.
    shutdown: Cell<Option<Option<Instant>>>,
    /// Notified whenever a connection leaves the group.
    left: Notify,
}

impl Group {
    fn request_stop(control: &ConnectionControl, deadline: Option<Instant>) {
        match deadline {
            Some(deadline) => control.graceful_shutdown_with_deadline(deadline),
            None => control.graceful_shutdown(),
        }
    }

    fn register(self: &Rc<Self>, control: ConnectionControl) -> Registration {
        if let Some(deadline) = self.shutdown.get() {
            Self::request_stop(&control, deadline);
        }
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        self.connections.borrow_mut().insert(id, control);
        Registration {
            group: Rc::clone(self),
            id,
        }
    }

    async fn shutdown(&self, deadline: Option<Instant>) {
        self.shutdown.set(Some(match (self.shutdown.get(), deadline) {
            (Some(Some(old)), Some(new)) => Some(old.min(new)),
            (Some(old), new) => old.or(new),
            (None, new) => new,
        }));
        // Clone the controls first: requesting a stop may wake tasks, but must
        // not hold the registry borrowed while it does.
        let controls: Vec<_> = self.connections.borrow().values().cloned().collect();
        for control in &controls {
            Self::request_stop(control, deadline);
        }
        drop(controls);
        loop {
            // Create the wait before checking, so a departure in between is not lost.
            let left = self.left.notified();
            if self.connections.borrow().is_empty() {
                return;
            }
            left.await;
        }
    }
}

/// Removes a watched connection from its group when its future ends or is dropped.
struct Registration {
    group: Rc<Group>,
    id: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let control = self.group.connections.borrow_mut().remove(&self.id);
        drop(control);
        self.group.left.notify_waiters();
    }
}

impl GracefulShutdown {
    /// Creates an empty group that has not begun shutting down.
    #[inline]
    pub fn new() -> Self {
        Self {
            group: Rc::default(),
        }
    }

    /// Returns a handle that can watch connections from other local tasks.
    #[inline]
    pub fn watcher(&self) -> Watcher {
        Watcher {
            group: Rc::clone(&self.group),
        }
    }

    /// Watches a connection and returns a future that drives it.
    ///
    /// The future does not borrow this group, so it can be spawned. See
    /// [`Watcher::watch`].
    pub fn watch<R, W, F>(&self, connection: Connection<F>) -> impl Future<Output = F::Output> + use<R, W, F>
    where
        F: Future<Output = Result<ConnectionOutcome<R, W>, Error>>,
    {
        self.watcher().watch(connection)
    }

    /// Returns the number of watched connections that have not yet returned.
    #[inline]
    pub fn count(&self) -> usize {
        self.group.connections.borrow().len()
    }

    /// Asks every watched connection to finish accepted work, then waits until all have returned.
    ///
    /// This sets no deadline, so it waits for as long as accepted requests and
    /// their bodies take. Use [`Self::shutdown_with_deadline`] to bound it.
    #[inline]
    pub async fn shutdown(self) {
        self.group.shutdown(None).await;
    }

    /// Asks every watched connection to finish accepted work, aborting
    /// connections still running at `deadline`, then waits until all have returned.
    ///
    /// Aborted connections settle their transport operations before their
    /// futures return `Timeout`, so this can return shortly after `deadline`.
    #[inline]
    pub async fn shutdown_with_deadline(self, deadline: Instant) {
        self.group.shutdown(Some(deadline)).await;
    }
}

impl Default for GracefulShutdown {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for GracefulShutdown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GracefulShutdown")
            .field("count", &self.count())
            .field("shutting_down", &self.group.shutdown.get().is_some())
            .finish()
    }
}

impl Watcher {
    /// Drives a connection as a member of the group until it returns.
    ///
    /// The connection joins the group immediately, so it counts toward
    /// [`GracefulShutdown::count`] and receives a shutdown request even before
    /// the returned future is first polled. It leaves the group when the
    /// future completes or is dropped. The result is that of
    /// [`Connection::run`]: a connection stopped by the group's deadline
    /// reports `Timeout`.
    // Not an `async fn`: registration must happen at the call, not on first poll.
    pub fn watch<R, W, F>(self, connection: Connection<F>) -> impl Future<Output = F::Output> + use<R, W, F>
    where
        F: Future<Output = Result<ConnectionOutcome<R, W>, Error>>,
    {
        let registration = self.group.register(connection.control());
        async move {
            let output = connection.run().await;
            drop(registration);
            output
        }
    }
}

impl fmt::Debug for Watcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Watcher").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorKind;
    use std::time::Duration;

    type Outcome = Result<ConnectionOutcome<(), ()>, Error>;

    /// A connection that finishes `work` after shutdown is requested, unless aborted first.
    fn connection(work: Duration) -> Connection<impl Future<Output = Outcome>> {
        let control = ConnectionControl::new("test");
        let driver = control.clone();
        let future = async move {
            let source = karmaio::runtime::CancellationSource::new();
            let token = source.token();
            let work = async {
                loop {
                    let changed = driver.shared.changed.notified();
                    if driver.stopping() {
                        break;
                    }
                    changed.await;
                }
                // Like transport I/O, the remaining work observes connection cancellation.
                match crate::future::cancellable_wait(karmaio::time::sleep(work), Some(token)).await {
                    Some(()) => Ok(ConnectionOutcome::Closed),
                    None => Err(Error::new(ErrorKind::Canceled, "test work canceled")),
                }
            };
            driver.drive(&source, std::pin::pin!(work)).await
        };
        Connection::new(future, control)
    }

    #[test]
    fn test_shutdown_waits_for_every_watched_connection() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let graceful = GracefulShutdown::new();
            let finished = Rc::new(Cell::new(0));
            let tasks: Vec<_> = (0..3)
                .map(|_| {
                    let finished = Rc::clone(&finished);
                    let connection = connection(Duration::from_millis(5));
                    let control = connection.control();
                    let watched = graceful.watch(connection);
                    karmaio::runtime::spawn_local(async move {
                        let result = watched.await;
                        assert!(control.stopping());
                        finished.set(finished.get() + 1);
                        result
                    })
                })
                .collect();
            assert_eq!(graceful.count(), 3);

            graceful.shutdown().await;
            for task in tasks {
                assert!(task.await.unwrap().is_ok());
            }
            assert_eq!(finished.get(), 3);
        });
    }

    #[test]
    fn test_deadline_aborts_busy_connections() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let graceful = GracefulShutdown::new();
            let watched = graceful.watch(connection(Duration::from_secs(60)));
            let task = karmaio::runtime::spawn_local(watched);

            let started = Instant::now();
            graceful
                .shutdown_with_deadline(Instant::now() + Duration::from_millis(5))
                .await;
            assert!(started.elapsed() < Duration::from_secs(30));
            assert_eq!(task.await.unwrap().unwrap_err().kind(), ErrorKind::Timeout);
        });
    }

    #[test]
    fn test_connections_watched_after_shutdown_stop_immediately() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let graceful = GracefulShutdown::new();
            let watcher = graceful.watcher();
            graceful.shutdown().await;

            let late = connection(Duration::ZERO);
            let control = late.control();
            let watched = watcher.watch(late);
            assert!(control.stopping(), "watching after shutdown requests a stop at once");
            assert!(watched.await.is_ok());
        });
    }

    #[test]
    fn test_dropped_watch_future_leaves_the_group() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let graceful = GracefulShutdown::new();
            let mut watched = Box::pin(graceful.watch(connection(Duration::ZERO)));
            assert_eq!(graceful.count(), 1, "watching registers before the first poll");
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(watched.as_mut().poll(&mut context).is_pending());
            drop(watched);
            assert_eq!(graceful.count(), 0);
            graceful.shutdown().await;
        });
    }
}
