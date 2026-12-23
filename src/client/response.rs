//! Response observation and upload control for accepted client requests.
use super::{
    admission::SendError,
    completion::{CompletionState, ExchangeCompletion},
};
use crate::{
    Response,
    body::{
        Incoming,
        pipe::{self, Consumer, Producer, TakeError},
    },
    error::{Error, ErrorDetail, ErrorKind},
    upgrade::{self, OnUpgrade, PendingUpgrade, UpgradeClaim, UpgradeState, UpgradeStorage},
};
use karmaio::sync::local::Notify;
use std::{
    cell::{Cell, RefCell},
    fmt,
    rc::Rc,
    task::{Context, Waker},
};

/// What a request and the driver of its connection tell each other.
pub(crate) struct Control {
    wish: Cell<Wish>,
    /// The driver, while it serves this request.
    driver: RefCell<Option<Waker>>,
    pub(crate) upload_complete: Cell<bool>,
    /// Whether the upload has ended, complete or not.
    upload_over: Cell<bool>,
    upload_ended: Notify,
    upgrade: RefCell<UpgradeState>,
    pub(super) completion: RefCell<CompletionState>,
}

/// What the application wants to become of a request. It only gets shorter.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum Wish {
    #[default]
    Finish,
    /// Do not send the rest of the request.
    StopUpload,
    /// Nobody waits for the response any more.
    Abandon,
}

impl UpgradeStorage for Control {
    fn upgrade_state(&self) -> &RefCell<UpgradeState> {
        &self.upgrade
    }
}

/// The driver's hold on an accepted request. Dropping it reports that the
/// upload is over, which covers requests that fail, or that never start.
pub(crate) struct ActiveUpload(Rc<Control>);

impl ActiveUpload {
    pub(crate) fn new(control: Rc<Control>) -> Self {
        Self(control)
    }

    pub(crate) fn control(&self) -> &Rc<Control> {
        &self.0
    }
}

impl Drop for ActiveUpload {
    fn drop(&mut self) {
        self.0.upload_over.set(true);
        self.0.upload_ended.notify_waiters();
    }
}

/// Explicit control of an accepted request's upload, including after delivery
/// of its final response. Dropping this handle has no effect.
#[derive(Clone)]
pub struct UploadControl {
    pub(crate) inner: Rc<Control>,
}

impl Control {
    /// Reports what the application wants, and registers the driver for the next
    /// change.
    pub(crate) fn poll_wish(&self, cx: &mut Context<'_>) -> Wish {
        let mut driver = self.driver.borrow_mut();
        if driver.as_ref().is_none_or(|waker| !waker.will_wake(cx.waker())) {
            *driver = Some(cx.waker().clone());
        }
        self.wish.get()
    }

    fn wish(&self, wish: Wish) {
        self.wish.set(wish);
        let driver = self.driver.borrow_mut().take();
        if let Some(driver) = driver {
            driver.wake();
        }
    }

    /// Wait until the upload is over.
    async fn upload_ended(&self) {
        loop {
            let ended = self.upload_ended.notified();
            if self.upload_over.get() {
                return;
            }
            ended.await;
        }
    }
}

impl UploadControl {
    /// Cancel an unfinished upload and retire its HTTP/1 connection after the
    /// response is settled. This requests cancellation; the driver must keep
    /// running to recover submitted buffers. Completed uploads are unaffected.
    ///
    /// Many servers respond only to a complete request, so drop the
    /// [`PendingResponse`] as well unless a response is still expected. If not
    /// even the head was sent, the request fails with `Canceled`.
    pub fn abort(&self) {
        if !self.inner.upload_complete.get() && self.inner.wish.get() == Wish::Finish {
            self.inner.wish(Wish::StopUpload);
        }
    }

    /// Wait until the upload is over: the whole request was written and
    /// flushed, or it failed, was aborted, was withheld after the peer refused
    /// it, or never started. Which of these happened is reported by the response and the completion receipt.
    ///
    /// The transport may still hold written data that the peer has not
    /// received. An aborted upload is over once its submitted buffers are
    /// recovered. Drive the connection concurrently. Dropping this wait has no
    /// effect, and it returns at once when the upload is already over.
    pub async fn finished(&self) {
        self.inner.upload_ended().await;
    }
}

impl fmt::Debug for UploadControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UploadControl").finish_non_exhaustive()
    }
}

/// One informational head or the final response of an accepted request.
#[derive(Debug)]
#[non_exhaustive]
pub enum ResponseEvent {
    /// A bodyless informational response, including peer 100 Continue.
    Informational(Response<()>),
    /// The final response transfers body receiving to its `Incoming` value.
    Final(Response<Incoming>),
}

/// A final-response observation for an accepted request.
///
/// Dropping this before final delivery cancels the exchange and retires the
/// connection. After delivery, the returned body's lifetime controls receiving;
/// the upload continues independently. Only [`SendError::Submission`] returns
/// the request, because nothing was sent.
#[must_use = "dropping a pending response abandons the exchange"]
pub struct PendingResponse<B> {
    receiver: Consumer<ResponseEvent, SendError<B>>,
    control: UploadControl,
    delivered: bool,
    finished: bool,
    upgrade: UpgradeClaim,
}

impl<B> fmt::Debug for PendingResponse<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingResponse")
            .field("delivered", &self.delivered)
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

impl<B> PendingResponse<B> {
    /// Take this accepted request's settlement receipt once.
    ///
    /// Dropping the receipt does not cancel work. Drive the connection and
    /// consume or abandon the response body independently before awaiting it.
    /// Returns `None` after the receipt has already been taken.
    pub fn take_completion(&mut self) -> Option<ExchangeCompletion> {
        ExchangeCompletion::take(&self.control.inner)
    }

    /// Obtain an upload-abort handle that may outlive final-response delivery.
    pub fn control(&self) -> UploadControl {
        self.control.clone()
    }

    /// Claim upgraded I/O, delivered after HTTP hands off the transport.
    ///
    /// Claim before handoff. The future resolves only after retained HTTP
    /// operations settle, with the halves erased as a
    /// [`crate::upgrade::BoxedUpgraded`]; recover concrete types with
    /// [`crate::upgrade::BoxedUpgraded::downcast`]. A duplicate claim fails
    /// with `Upgrade`, as do claims after driver retirement or transfer.
    /// Dropping the claim before delivery returns the transport through the
    /// driver's `ConnectionOutcome::Upgraded` instead.
    #[inline]
    pub fn on_upgrade(&mut self) -> OnUpgrade {
        self.upgrade.on_upgrade()
    }

    /// Observe informational heads in wire order, followed by one final response.
    /// Observation is bounded to one offered event and applies backpressure.
    /// After final delivery or failure, later calls return `Ok(None)`.
    /// Dropping this method's future preserves the observation; dropping the
    /// whole pending response before final delivery abandons the exchange.
    ///
    /// # Errors
    /// Returns the unchanged request in [`SendError::Submission`] if the
    /// connection closed before the driver started it, or if the request cannot
    /// be sent as it is. Otherwise returns the
    /// original exchange failure, or `Closed` if its driver is dropped, in
    /// [`SendError::Exchange`].
    pub async fn next_event(&mut self) -> Result<Option<ResponseEvent>, SendError<B>> {
        if self.finished {
            return Ok(None);
        }

        match self.receiver.take().await {
            Ok(Some(event)) => {
                if matches!(event, ResponseEvent::Final(_)) {
                    self.delivered = true;
                    self.finished = true;
                }
                Ok(Some(event))
            }
            Err(TakeError::Failed(error)) => {
                self.finished = true;
                Err(error)
            }
            _ => {
                self.finished = true;
                Err(SendError::Exchange(
                    Error::new(ErrorKind::Closed, "response driver closed").with_detail(ErrorDetail::DriverLost),
                ))
            }
        }
    }

    /// Discard informational observations and wait for the final response while
    /// the connection driver progresses independently.
    ///
    /// # Errors
    /// Fails like [`Self::next_event`], or with `Closed` in
    /// [`SendError::Exchange`] if no final response remains.
    pub async fn response(mut self) -> Result<Response<Incoming>, SendError<B>> {
        while let Some(event) = self.next_event().await? {
            if let ResponseEvent::Final(response) = event {
                return Ok(response);
            }
        }

        Err(SendError::Exchange(Error::new(
            ErrorKind::Closed,
            "final response already consumed",
        )))
    }
}

impl<B> Drop for PendingResponse<B> {
    fn drop(&mut self) {
        if !self.delivered {
            self.control.inner.wish(Wish::Abandon);
        }
    }
}

/// The driver's and the application's ends of one accepted request.
type Channel<B> = (
    Producer<ResponseEvent, SendError<B>>,
    PendingResponse<B>,
    Rc<Control>,
    PendingUpgrade,
);

pub(crate) fn channel<B>() -> Channel<B> {
    let (sender, receiver) = pipe::channel();
    let control = Rc::new(Control {
        wish: Cell::default(),
        driver: RefCell::new(None),
        upload_complete: Cell::new(false),
        upload_over: Cell::new(false),
        upload_ended: Notify::new(),
        upgrade: RefCell::new(UpgradeState::default()),
        completion: RefCell::new(CompletionState::default()),
    });

    let (upgrade, upgrade_slot) = upgrade::channel(control.clone());
    (
        sender,
        PendingResponse {
            receiver,
            control: UploadControl { inner: control.clone() },
            delivered: false,
            finished: false,
            upgrade: upgrade_slot,
        },
        control,
        upgrade,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn upgrade_endpoints_share_the_existing_client_control_allocation() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let (_, mut pending, control, upgrade) = channel::<()>();
            assert!(upgrade.uses_storage(control.as_ref()));
            let claim = pending.on_upgrade();
            assert!(Rc::ptr_eq(&pending.control.inner, &control));
            drop(upgrade);
            assert_eq!(claim.await.unwrap_err().kind(), ErrorKind::Upgrade);
        });
    }
}
