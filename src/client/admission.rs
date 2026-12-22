//! Bounded request admission and ownership transfer to a client connection.
use super::completion::CompletionGuard;
use super::response::{self, ActiveUpload, PendingResponse, ResponseEvent};
use crate::{
    Request, Response,
    body::{Incoming, pipe::Producer},
    error::{BusyReason, Error, ErrorDetail, ErrorKind},
    upgrade::PendingUpgrade,
};
use karmaio::sync::local::Notified;
use std::{
    cell::RefCell,
    collections::VecDeque,
    fmt,
    future::{Future, poll_fn},
    pin::{Pin, pin},
    rc::Rc,
    task::{Context, Poll, Waker},
};

// This state is allocated once per connection. Keeping the queued request
// inline preserves admission's allocation-free success path.
#[allow(clippy::large_enum_variant)]
enum Admission<B> {
    Ready,
    Reserved,
    Queued(Job<B>),
    Active,
    /// The active owner released admission to the front waiter, which has not
    /// yet claimed its permit. New reservations must not overtake it.
    Granted(u64),
    Closed,
}

impl<B> Admission<B> {
    fn is_closed(&self) -> bool {
        matches!(self, Self::Closed)
    }

    fn is_busy(&self) -> bool {
        matches!(self, Self::Reserved | Self::Queued(_) | Self::Active | Self::Granted(_))
    }

    fn take_job(&mut self) -> Option<Job<B>> {
        match std::mem::replace(self, Self::Closed) {
            Self::Queued(job) => {
                *self = Self::Active;
                Some(job)
            }
            current => {
                *self = current;
                None
            }
        }
    }
}

/// A registered reservation, served in arrival order.
struct Waiter {
    id: u64,
    waker: Option<Waker>,
}

struct State<B> {
    control: crate::connection::ConnectionControl,
    admission: Admission<B>,
    waiters: VecDeque<Waiter>,
    next_waiter: u64,
    senders: usize,
    driver: Option<Waker>,
}

impl<B> State<B> {
    fn stopped(&self) -> bool {
        self.admission.is_closed() || self.control.stopping()
    }

    /// Releases admission to the oldest waiter, or reopens it when none waits.
    fn grant_next(&mut self) -> Option<Waker> {
        match self.waiters.front_mut() {
            Some(waiter) => {
                self.admission = Admission::Granted(waiter.id);
                waiter.waker.take()
            }
            None => {
                self.admission = Admission::Ready;
                None
            }
        }
    }

    fn take_waiter_wakers(&mut self) -> Vec<Waker> {
        self.waiters
            .iter_mut()
            .filter_map(|waiter| waiter.waker.take())
            .collect()
    }
}

pub(crate) struct Job<B> {
    pub(crate) request: Request<B>,
    pub(crate) response: Producer<ResponseEvent, SendError<B>>,
    pub(crate) upload: ActiveUpload,
    pub(crate) upgrade: PendingUpgrade,
    pub(crate) completion: CompletionGuard,
}

/// A cloneable, local request sender for one connection and outgoing body type.
///
/// One exchange (or unsubmitted permit) owns admission at a time. Concurrent
/// reservations wait in arrival order; the queue holds waiters, never requests.
/// No `Send` or `'static` bound is imposed; spawning the driver may impose its
/// own lifetime.
pub struct SendRequest<B> {
    shared: Rc<RefCell<State<B>>>,
}

impl<B> fmt::Debug for SendRequest<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SendRequest").finish_non_exhaustive()
    }
}

impl<B> Clone for SendRequest<B> {
    fn clone(&self) -> Self {
        self.shared.borrow_mut().senders += 1;
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<B> Drop for SendRequest<B> {
    fn drop(&mut self) {
        let wake = {
            let mut state = self.shared.borrow_mut();
            state.senders -= 1;
            state.driver.take()
        };
        wake_one(wake);
    }
}

impl<B> SendRequest<B> {
    /// Return whether a request permit can be acquired immediately.
    ///
    /// This is only a snapshot. A cloned sender may acquire admission before a later call to [`Self::try_reserve`].
    /// Registered asynchronous waiters retain priority and report not ready.
    pub fn is_ready(&self) -> bool {
        let state = self.shared.borrow();
        !state.control.stopping() && matches!(state.admission, Admission::Ready)
    }

    /// Return whether the driver has closed or stopped request admission.
    pub fn is_closed(&self) -> bool {
        let state = self.shared.borrow();
        state.control.stopping() || state.admission.is_closed()
    }

    /// Attempt to acquire exclusive admission without waiting.
    ///
    /// This performs the readiness check and reservation atomically with
    /// respect to cloned local senders. A registered asynchronous waiter is
    /// never overtaken.
    ///
    /// # Errors
    /// Returns `Busy` when admission is currently occupied or reserved for a
    /// waiter, and `Closed` after the driver closes or stops admission.
    pub fn try_reserve(&self) -> Result<RequestPermit<B>, Error> {
        let mut state = self.shared.borrow_mut();
        if state.stopped() {
            return Err(closed());
        }
        if !matches!(state.admission, Admission::Ready) {
            return Err(Error::new(ErrorKind::Busy, "request admission is not ready")
                .with_detail(ErrorDetail::Busy(BusyReason::RequestAdmission)));
        }
        state.admission = Admission::Reserved;
        Ok(RequestPermit {
            shared: self.shared.clone(),
            active: true,
        })
    }

    /// Reserve exclusive admission, waiting for the current exchange to settle.
    /// Concurrent reservations are served in arrival order. Dropping this wait
    /// unregisters it; dropping its permit releases admission.
    ///
    /// # Errors
    /// Returns `Closed` when the driver has closed or stopped admission.
    pub async fn reserve(&self) -> Result<RequestPermit<B>, Error> {
        let mut wait = Reservation {
            shared: &self.shared,
            id: None,
        };
        // Every waiter observes shutdown itself; created before the first check.
        let control = self.shared.borrow().control.clone();
        let mut stopping = pin!(control.changed());

        poll_fn(|cx| {
            let mut state = wait.shared.borrow_mut();
            if state.stopped() {
                return Poll::Ready(Err(closed()));
            }

            let granted = match (wait.id, &state.admission) {
                (Some(id), Admission::Granted(granted)) => id == *granted,
                (None, Admission::Ready) => true,
                _ => false,
            };
            if granted {
                if let Some(id) = wait.id.take() {
                    state.waiters.retain(|waiter| waiter.id != id);
                }
                state.admission = Admission::Reserved;
                return Poll::Ready(Ok(RequestPermit {
                    shared: self.shared.clone(),
                    active: true,
                }));
            }

            let id = match wait.id {
                Some(id) => id,
                None => {
                    let id = state.next_waiter;
                    state.next_waiter += 1;
                    state.waiters.push_back(Waiter { id, waker: None });
                    wait.id = Some(id);
                    id
                }
            };
            if let Some(waiter) = state.waiters.iter_mut().find(|waiter| waiter.id == id) {
                waiter.waker = Some(cx.waker().clone());
            }
            drop(state);
            poll_stopping(stopping.as_mut(), cx)
        })
        .await
    }

    /// Reserve and transfer a request into driver ownership.
    ///
    /// The connection can still close before the driver starts the request, or
    /// the driver can find that the request cannot be sent as it is. The
    /// [`PendingResponse`] then returns it as [`SendError::Submission`].
    ///
    /// # Errors
    /// Returns the unchanged request if admission fails before ownership transfer.
    ///
    /// # Panics
    /// Panics when submitting outside an active Karmaio runtime.
    pub async fn start_request(&self, request: Request<B>) -> Result<PendingResponse<B>, SubmitError<B>> {
        match self.reserve().await {
            Ok(permit) => permit.send(request),
            Err(error) => Err(SubmitError::new(request, error)),
        }
    }

    /// Submit a request and wait for its final response. Drive the connection
    /// concurrently. Once started, failures do not imply that retry is safe.
    ///
    /// # Errors
    /// A request that the driver never started, because admission failed, the
    /// connection closed first, or the request cannot be sent as it is, is
    /// returned in [`SendError::Submission`].
    /// Later failures are returned as [`SendError::Exchange`].
    ///
    /// # Panics
    /// Panics when submitting outside an active Karmaio runtime.
    pub async fn send_request(&self, request: Request<B>) -> Result<Response<Incoming>, SendError<B>> {
        self.start_request(request)
            .await
            .map_err(SendError::Submission)?
            .response()
            .await
    }
}

struct Reservation<'a, B> {
    shared: &'a Rc<RefCell<State<B>>>,
    id: Option<u64>,
}

impl<B> Drop for Reservation<'_, B> {
    fn drop(&mut self) {
        let Some(id) = self.id else { return };
        let wake = {
            let mut state = self.shared.borrow_mut();
            state.waiters.retain(|waiter| waiter.id != id);
            // A canceled grantee passes admission on instead of stranding it.
            if matches!(state.admission, Admission::Granted(granted) if granted == id) {
                state.grant_next()
            } else {
                None
            }
        };
        wake_one(wake);
    }
}

/// Exclusive admission that transfers a single request when consumed.
#[must_use = "dropping the permit releases admission"]
pub struct RequestPermit<B> {
    shared: Rc<RefCell<State<B>>>,
    active: bool,
}

impl<B> fmt::Debug for RequestPermit<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestPermit").finish_non_exhaustive()
    }
}

impl<B> RequestPermit<B> {
    /// Transfer the request to the driver and return its response observation.
    /// No bytes are written by this synchronous ownership transfer.
    ///
    /// The connection can still close before the driver starts the request, or
    /// the driver can find that the request cannot be sent as it is. The
    /// [`PendingResponse`] then returns it as [`SendError::Submission`].
    ///
    /// # Errors
    /// Returns the unchanged request if the driver closed before submission.
    ///
    /// # Panics
    /// Panics when submitting outside an active Karmaio runtime.
    pub fn send(mut self, request: Request<B>) -> Result<PendingResponse<B>, SubmitError<B>> {
        let mut state = self.shared.borrow_mut();

        if state.stopped() {
            return Err(SubmitError::new(request, closed()));
        }

        let (response, pending, control, upgrade) = response::channel();
        let completion = CompletionGuard::new(control.clone());
        let job = Job {
            completion,
            request,
            response,
            upload: ActiveUpload::new(control),
            upgrade,
        };
        assert!(
            matches!(state.admission, Admission::Reserved),
            "request permit does not own admission"
        );
        state.admission = Admission::Queued(job);

        self.active = false;

        let wake = state.driver.take();
        drop(state);
        wake_one(wake);

        Ok(pending)
    }
}

impl<B> Drop for RequestPermit<B> {
    fn drop(&mut self) {
        if self.active {
            release(&self.shared);
        }
    }
}

/// A failure before the driver started the request.
/// No part of the contained request was written by this submission attempt.
pub struct SubmitError<B> {
    // Allocate only on rejected admission, keeping success-path futures small
    // even when the application body type is large.
    request: Box<Request<B>>,
    error: Error,
}

impl<B> SubmitError<B> {
    pub(crate) fn new(request: Request<B>, error: Error) -> Self {
        Self {
            request: Box::new(request),
            error,
        }
    }

    /// Inspect the failure.
    pub fn error(&self) -> &Error {
        &self.error
    }
    /// Recover the original request and failure without cloning either.
    pub fn into_parts(self) -> (Request<B>, Error) {
        (*self.request, self.error)
    }
}
impl<B> fmt::Debug for SubmitError<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubmitError")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}
impl<B> fmt::Display for SubmitError<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}
// Display shows the failure itself, so the chain continues with its source.
impl<B> std::error::Error for SubmitError<B> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.error.source()
    }
}

/// Distinguishes a request the driver never started, which is recoverable, from
/// one that failed afterwards. An exchange failure never promises that retry is
/// safe.
///
/// More cases may be added in future releases.
#[non_exhaustive]
pub enum SendError<B> {
    /// The request was never started and can be recovered unchanged.
    ///
    /// Check [`Error::kind`] before sending it again. After `Closed` it is safe
    /// to send on another connection. Any other kind, such as `LocalMessage`,
    /// `Limit`, or `Unsupported`, means that the request cannot be sent as it
    /// is and will fail again until it is corrected; the connection that
    /// returned it stays usable.
    Submission(SubmitError<B>),
    /// The driver started the request; some bytes may have reached the peer.
    Exchange(Error),
}

impl<B> SendError<B> {
    /// Inspect the underlying classification and source chain.
    pub fn error(&self) -> &Error {
        match self {
            Self::Submission(error) => error.error(),
            Self::Exchange(error) => error,
        }
    }

    /// Keep only the underlying error, dropping a recoverable request.
    pub fn into_error(self) -> Error {
        match self {
            Self::Submission(error) => error.error,
            Self::Exchange(error) => error,
        }
    }
}

impl<B> fmt::Debug for SendError<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Submission(error) => f.debug_tuple("Submission").field(error).finish(),
            Self::Exchange(error) => f.debug_tuple("Exchange").field(error).finish(),
        }
    }
}

impl<B> fmt::Display for SendError<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error().fmt(f)
    }
}

// Display shows the failure itself, so the chain continues with its source.
impl<B> std::error::Error for SendError<B> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.error().source()
    }
}

pub(crate) struct Receiver<B> {
    shared: Rc<RefCell<State<B>>>,
}

pub(crate) fn channel<B>(control: crate::connection::ConnectionControl) -> (SendRequest<B>, Receiver<B>) {
    let shared = Rc::new(RefCell::new(State {
        control,
        admission: Admission::Ready,
        waiters: VecDeque::new(),
        next_waiter: 0,
        senders: 1,
        driver: None,
    }));

    (SendRequest { shared: shared.clone() }, Receiver { shared })
}

impl<B> Receiver<B> {
    pub(crate) async fn next(&mut self) -> Option<Job<B>> {
        let control = self.shared.borrow().control.clone();
        let mut stopping = pin!(control.changed());
        poll_fn(|cx| {
            let mut state = self.shared.borrow_mut();
            if let Some(job) = state.admission.take_job() {
                return Poll::Ready(Some(job));
            }

            if state.stopped() || (state.senders == 0 && !state.admission.is_busy()) {
                return Poll::Ready(None);
            }

            state.driver = Some(cx.waker().clone());
            drop(state);
            poll_stopping(stopping.as_mut(), cx)
        })
        .await
    }

    /// Reopen admission after returning a request that was never started. Unlike
    /// [`Self::release`], this leaves stopping to the next call to `next`.
    pub(crate) fn reopen(&mut self) {
        release(&self.shared);
    }

    /// Decide final admission before publishing an exchange's reuse receipt.
    pub(crate) fn release(&mut self) -> bool {
        let state = self.shared.borrow();
        if state.control.stopping() || state.senders == 0 {
            return false;
        }
        drop(state);
        release(&self.shared);
        true
    }
}

impl<B> Drop for Receiver<B> {
    fn drop(&mut self) {
        let (wakers, queued) = {
            let mut state = self.shared.borrow_mut();
            state.driver = None;
            let queued = match std::mem::replace(&mut state.admission, Admission::Closed) {
                Admission::Queued(job) => Some(job),
                _ => None,
            };
            (state.take_waiter_wakers(), queued)
        };
        // The driver never started this request, so its sender gets it back.
        if let Some(job) = queued {
            job.response
                .fail(SendError::Submission(SubmitError::new(job.request, closed())));
        }
        wakers.into_iter().for_each(Waker::wake);
    }
}

fn release<B>(shared: &RefCell<State<B>>) {
    let (waiter, driver) = {
        let mut state = shared.borrow_mut();
        let waiter = match state.admission {
            Admission::Reserved | Admission::Active => state.grant_next(),
            Admission::Closed => None,
            _ => unreachable!("only an admission owner may release it"),
        };
        (waiter, state.driver.take())
    };
    wake_one(waiter);
    wake_one(driver);
}

/// Registers for the next shutdown transition and reports `Pending`. The
/// caller has just seen the connection running, so a completed wait means a
/// transition raced the check: ask to be polled again to observe it.
fn poll_stopping<T>(stopping: Pin<&mut Notified<'_>>, cx: &mut Context<'_>) -> Poll<T> {
    if stopping.poll(cx).is_ready() {
        cx.waker().wake_by_ref();
    }
    Poll::Pending
}

fn wake_one(waker: Option<Waker>) {
    if let Some(waker) = waker {
        waker.wake();
    }
}

fn closed() -> Error {
    Error::new(ErrorKind::Closed, "request driver closed")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::Future,
        pin::pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Wake},
    };

    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn shutdown_wakes_every_queued_reservation() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let control = crate::connection::ConnectionControl::new("test");
            let (sender, _receiver) = channel::<()>(control.clone());
            let _permit = sender.try_reserve().unwrap();
            let counts = [
                Arc::new(Count(AtomicUsize::new(0))),
                Arc::new(Count(AtomicUsize::new(0))),
            ];
            let wakers = counts.clone().map(Waker::from);
            let mut first = pin!(sender.reserve());
            let mut second = pin!(sender.reserve());
            assert!(first.as_mut().poll(&mut Context::from_waker(&wakers[0])).is_pending());
            assert!(second.as_mut().poll(&mut Context::from_waker(&wakers[1])).is_pending());

            // Each reservation observes shutdown itself; none relies on another.
            control.graceful_shutdown();
            assert_eq!(counts[0].0.load(Ordering::Relaxed), 1);
            assert_eq!(counts[1].0.load(Ordering::Relaxed), 1);
            for (future, waker) in [(second.as_mut(), &wakers[1]), (first.as_mut(), &wakers[0])] {
                let Poll::Ready(Err(error)) = future.poll(&mut Context::from_waker(waker)) else {
                    panic!("stopped admission must fail the reservation");
                };
                assert_eq!(error.kind(), ErrorKind::Closed);
            }
        });
    }
}
