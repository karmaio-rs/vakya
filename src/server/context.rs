//! Request-local coordination between a service and its connection driver.
use crate::{
    Response,
    error::{BusyReason, Error, ErrorDetail, ErrorKind},
    upgrade::{self, OnUpgrade, PendingUpgrade, UpgradeClaim, UpgradeState, UpgradeStorage},
};
use std::{
    cell::{Cell, RefCell},
    future::poll_fn,
    rc::Rc,
    task::{Context, Poll, Waker},
};

/// Request-local controls, separate from the incoming body's lifetime.
///
/// This handle is not cloneable. Dropping it has no effect on body consumption.
/// It may be retained while producing a response; close requests made after a
/// head was sent affect connection reuse rather than rewriting that head.
/// Use [`RequestContext::into_parts`] to hold the upgrade claim apart from
/// the other controls.
pub struct RequestContext {
    control: RequestControl,
    upgrade: UpgradeSlot,
}

impl std::fmt::Debug for RequestContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestContext").finish_non_exhaustive()
    }
}

impl RequestContext {
    /// Finish this exchange and close instead of accepting another request.
    /// See [`RequestControl::close_connection`].
    #[inline]
    pub fn close_connection(&self) {
        self.control.close_connection();
    }

    /// Claim upgraded I/O, delivered after HTTP hands off the transport.
    ///
    /// The future resolves only after retained HTTP operations settle, with
    /// the halves erased as a [`crate::upgrade::BoxedUpgraded`]; recover
    /// concrete types with [`crate::upgrade::BoxedUpgraded::downcast`]. See
    /// [`UpgradeSlot::on_upgrade`] for when a claim fails.
    #[inline]
    pub fn on_upgrade(&mut self) -> OnUpgrade {
        self.upgrade.on_upgrade()
    }

    /// Write an informational response before the final response is selected.
    /// See [`RequestControl::send_informational`].
    ///
    /// # Errors
    /// Fails as [`RequestControl::send_informational`] does.
    #[inline]
    pub async fn send_informational(&mut self, response: Response<()>) -> Result<(), Error> {
        self.control.send_informational(response).await
    }

    /// Separate the connection and informational controls from the upgrade
    /// claim, so each can be handed to different code.
    ///
    /// Both parts keep the guarantees of the whole: neither is cloneable, and
    /// dropping either leaves the request body and the other part unaffected.
    #[inline]
    pub fn into_parts(self) -> (RequestControl, UpgradeSlot) {
        (self.control, self.upgrade)
    }
}

/// The one place a request's upgrade can be claimed from.
///
/// A slot is separated from a [`RequestContext`] with
/// [`RequestContext::into_parts`], so an upgrade can be claimed apart from the
/// other request controls. It is not cloneable and does not require `Send` or
/// `Sync`. Dropping an unclaimed slot leaves the transport to
/// [`crate::connection::ConnectionOutcome::Upgraded`].
pub struct UpgradeSlot {
    claim: UpgradeClaim,
}

impl std::fmt::Debug for UpgradeSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpgradeSlot").finish_non_exhaustive()
    }
}

impl UpgradeSlot {
    /// Claim upgraded I/O, delivered after HTTP hands off the transport.
    ///
    /// Claim before handoff. A duplicate claim fails with `Upgrade`, as do
    /// claims after the driver retires or transfers the transport. Dropping
    /// the claim before delivery returns the transport through
    /// [`crate::connection::ConnectionOutcome::Upgraded`] instead.
    #[inline]
    pub fn on_upgrade(&mut self) -> OnUpgrade {
        self.claim.on_upgrade()
    }
}

/// Connection and informational controls separated from a [`RequestContext`].
///
/// This handle is not cloneable and does not require `Send` or `Sync`.
pub struct RequestControl {
    shared: Rc<Shared>,
}

impl std::fmt::Debug for RequestControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestControl").finish_non_exhaustive()
    }
}

impl RequestControl {
    /// Finish this exchange and close instead of accepting another request.
    /// This does not abort a body or cancel pending I/O. Calls after this
    /// exchange has completed have no effect.
    #[inline]
    pub fn close_connection(&self) {
        self.shared.close.set(true);
    }

    /// Write an informational response before the final response is selected.
    /// Completes after the head is written and the transport is flushed.
    /// Automatic 100 Continue and 101 handoff use their own protocol paths.
    ///
    /// Dropping a pending send withdraws a queued head. If writing has started,
    /// the driver settles that write; cancellation cannot retract wire bytes.
    ///
    /// # Errors
    /// Rejects non-informational statuses, 100, 101, late sends, invalid heads,
    /// count/size limits, and transport failures. A canceled in-flight send
    /// occupies the command slot until its write completes (`Busy` meanwhile).
    pub async fn send_informational(&mut self, response: Response<()>) -> Result<(), Error> {
        let status = response.status();
        if !status.is_informational() || status == 100 || status == 101 {
            return Err(Error::new(
                ErrorKind::LocalMessage,
                "application informational status must exclude 100 and 101",
            ));
        }
        if self.shared.admission.get() == Admission::Closed {
            return Err(closed());
        }
        if self.shared.admission.get() == Admission::FinalSelected {
            return Err(late());
        }
        {
            let mut state = self.shared.command.borrow_mut();
            if !matches!(*state, CommandState::Idle) {
                return Err(Error::new(ErrorKind::Busy, "informational write is still settling")
                    .with_detail(ErrorDetail::Busy(BusyReason::InformationalWrite)));
            }
            *state = CommandState::Queued(response);
        }
        let _guard = SendGuard(&self.shared);
        wake(&self.shared.writer);
        poll_fn(|cx| {
            let mut state = self.shared.command.borrow_mut();
            if matches!(*state, CommandState::Complete(_)) {
                let CommandState::Complete(result) = std::mem::replace(&mut *state, CommandState::Idle) else {
                    unreachable!()
                };
                return Poll::Ready(result);
            }
            if self.shared.admission.get() == Admission::Closed {
                return Poll::Ready(Err(closed()));
            }
            self.shared.application.borrow_mut().replace(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

#[derive(Debug, Default)]
struct Shared {
    close: Cell<bool>,
    admission: Cell<Admission>,
    command: RefCell<CommandState>,
    application: RefCell<Option<Waker>>,
    writer: RefCell<Option<Waker>>,
    upgrade: RefCell<UpgradeState>,
}

impl UpgradeStorage for Shared {
    fn upgrade_state(&self) -> &RefCell<UpgradeState> {
        &self.upgrade
    }
}

// The service may queue commands while Open. The service-call coordinator
// selects FinalSelected; only dropping the driver endpoint enters Closed.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum Admission {
    #[default]
    Open,
    FinalSelected,
    Closed,
}

#[derive(Debug, Default)]
enum CommandState {
    #[default]
    Idle,
    Queued(Response<()>),
    Writing,
    WritingAbandoned,
    Complete(Result<(), Error>),
}

struct SendGuard<'a>(&'a Shared);
impl Drop for SendGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.0.command.borrow_mut();
        *state = match std::mem::replace(&mut *state, CommandState::Idle) {
            CommandState::Writing | CommandState::WritingAbandoned => CommandState::WritingAbandoned,
            _ => CommandState::Idle,
        };
        self.0.application.borrow_mut().take();
    }
}

/// One driver-owned command endpoint shares the existing request-control
/// allocation. Neither queued heads nor acknowledgments allocate another pipe.
pub(crate) struct InformationalReceiver {
    shared: Rc<Shared>,
}
/// The storage behind the controls of a request, which a connection uses again
/// for its next request unless the application still holds a control.
#[derive(Default)]
pub(crate) struct ControlStorage(Rc<Shared>);

pub(crate) fn channel(storage: &mut ControlStorage) -> (RequestContext, InformationalReceiver, PendingUpgrade) {
    match Rc::get_mut(&mut storage.0) {
        Some(shared) => *shared = Shared::default(),
        None => *storage = ControlStorage::default(),
    }
    let shared = Rc::clone(&storage.0);
    let (upgrade, upgrade_slot) = upgrade::channel(shared.clone());
    (
        RequestContext {
            control: RequestControl { shared: shared.clone() },
            upgrade: UpgradeSlot { claim: upgrade_slot },
        },
        InformationalReceiver { shared },
        upgrade,
    )
}

impl InformationalReceiver {
    #[inline]
    pub(crate) fn close_flag(&self) -> &Cell<bool> {
        &self.shared.close
    }

    /// Stop admission of new heads and reject any unstarted command. A head
    /// already being written must still be settled.
    #[inline]
    pub(crate) fn select_final(&self) {
        if self.shared.admission.get() == Admission::Open {
            self.shared.admission.set(Admission::FinalSelected);
        }
        {
            let mut state = self.shared.command.borrow_mut();
            if matches!(*state, CommandState::Queued(_)) {
                *state = CommandState::Complete(Err(late()));
            }
        }
        wake(&self.shared.application);
    }

    /// Takes a head that the application wants to send, and registers `cx` for
    /// the next one. Acknowledge it with [`Self::complete`].
    #[inline]
    pub(crate) fn poll_command(&self, cx: &mut Context<'_>) -> Option<Response<()>> {
        let mut state = self.shared.command.borrow_mut();
        if matches!(*state, CommandState::Queued(_)) {
            let CommandState::Queued(response) = std::mem::replace(&mut *state, CommandState::Writing) else {
                unreachable!()
            };
            return Some(response);
        }
        let mut writer = self.shared.writer.borrow_mut();
        if writer.as_ref().is_none_or(|waker| !waker.will_wake(cx.waker())) {
            *writer = Some(cx.waker().clone());
        }
        None
    }

    pub(crate) fn complete(&self, result: Result<(), Error>) {
        {
            let mut state = self.shared.command.borrow_mut();
            *state = match &*state {
                CommandState::Writing => CommandState::Complete(result),
                CommandState::WritingAbandoned => CommandState::Idle,
                _ => unreachable!("only the active writer acknowledges a head"),
            };
        }
        wake(&self.shared.application);
    }
}

impl Drop for InformationalReceiver {
    fn drop(&mut self) {
        self.shared.admission.set(Admission::Closed);
        wake(&self.shared.application);
    }
}
fn wake(slot: &RefCell<Option<Waker>>) {
    let waker = slot.borrow_mut().take();
    if let Some(waker) = waker {
        waker.wake();
    }
}
fn closed() -> Error {
    Error::new(ErrorKind::Closed, "informational writer closed")
}
fn late() -> Error {
    Error::new(ErrorKind::LocalMessage, "final response already selected")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::Future,
        pin::{Pin, pin},
        task::Context,
    };
    fn poll<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }
    fn head() -> Response<()> {
        Response::builder().status(103).body(()).unwrap()
    }

    #[test]
    fn upgrade_endpoints_share_the_existing_server_context_allocation() {
        let (context, receiver, upgrade) = channel(&mut ControlStorage::default());
        assert!(upgrade.uses_storage(context.control.shared.as_ref()));
        assert!(Rc::ptr_eq(&context.control.shared, &receiver.shared));
    }

    #[test]
    fn storage_is_used_again_unless_a_control_is_still_held() {
        let mut storage = ControlStorage::default();
        let (context, receiver, upgrade) = channel(&mut storage);
        let first = Rc::as_ptr(&receiver.shared);
        context.close_connection();
        drop((receiver, upgrade));
        let held = context;

        let (context, receiver, upgrade) = channel(&mut storage);
        let second = Rc::as_ptr(&receiver.shared);
        assert_ne!(first, second);
        assert!(!receiver.close_flag().get());
        assert!(held.control.shared.close.get());
        context.close_connection();
        drop((context, receiver, upgrade));

        let (_context, receiver, _upgrade) = channel(&mut storage);
        assert_eq!(second, Rc::as_ptr(&receiver.shared));
        assert!(!receiver.close_flag().get());
        assert_eq!(receiver.shared.admission.get(), Admission::Open);
    }

    fn next(receiver: &InformationalReceiver) -> Option<Response<()>> {
        receiver.poll_command(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn sends_after_the_final_response_or_the_driver_fail() {
        let (mut context, receiver, _upgrade) = channel(&mut ControlStorage::default());
        receiver.select_final();
        receiver.select_final();
        {
            let mut send = pin!(context.send_informational(head()));
            assert!(matches!(poll(send.as_mut()), Poll::Ready(Err(error)) if error.kind() == ErrorKind::LocalMessage));
        }
        assert!(next(&receiver).is_none());
        drop(receiver);
        assert_eq!(context.control.shared.admission.get(), Admission::Closed);
        let mut send = pin!(context.send_informational(head()));
        assert!(matches!(poll(send.as_mut()), Poll::Ready(Err(error)) if error.kind() == ErrorKind::Closed));
    }

    #[test]
    fn canceled_commands_release_queue_but_retain_in_flight_writes() {
        let (mut context, receiver, _upgrade) = channel(&mut ControlStorage::default());
        {
            let mut send = pin!(context.send_informational(head()));
            assert!(poll(send.as_mut()).is_pending());
        }
        assert!(next(&receiver).is_none());
        {
            let mut send = pin!(context.send_informational(head()));
            assert!(poll(send.as_mut()).is_pending());
            assert_eq!(next(&receiver).unwrap().status(), 103);
        }
        {
            let mut send = pin!(context.send_informational(head()));
            assert!(
                matches!(poll(send.as_mut()), Poll::Ready(Err(error)) if error.kind()==ErrorKind::Busy && error.detail()==Some(ErrorDetail::Busy(BusyReason::InformationalWrite)))
            );
        }
        receiver.complete(Ok(()));
        {
            let mut send = pin!(context.send_informational(head()));
            assert!(poll(send.as_mut()).is_pending());
            receiver.select_final();
            assert!(matches!(poll(send.as_mut()), Poll::Ready(Err(error)) if error.kind()==ErrorKind::LocalMessage));
        }
        let (mut context, receiver, _upgrade) = channel(&mut ControlStorage::default());
        let mut send = pin!(context.send_informational(head()));
        assert!(poll(send.as_mut()).is_pending());
        drop(receiver);
        assert!(matches!(poll(send.as_mut()), Poll::Ready(Err(error)) if error.kind()==ErrorKind::Closed));
    }
}
