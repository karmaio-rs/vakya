//! The driver of a connection, which is the same for both roles.
//!
//! A connection is one sequence of steps, and the module of each role spells it
//! out. Whatever else can happen, such as an upload that goes on, a deadline or a
//! shutdown, is looked after while a step has to wait. A step that is ready at
//! once costs nothing beyond itself.
//!
//! The driver keeps its operations in slots: pinned options that live as long as
//! the connection. An operation owns the transport half and the buffer that it
//! uses, and gives both back when it completes. Emptying a slot in any other way
//! would lose them, so a driver that wants an operation to end cancels its scope
//! and keeps polling.
use super::{
    core::Output,
    link::{Arrival, Link, Reception, Transmission},
    transfer::{Filled, Outbound, Target, shut_down},
};
use crate::{
    body::{Body, Frame},
    connection::{ConnectionControl, ConnectionOutcome, ConnectionParts, Shutdown},
    error::{Error, ErrorDetail, ErrorKind, TimeoutPhase},
    io::deadline::after,
    trace,
    upgrade::{PendingUpgrade, UpgradeKind, Upgraded},
};
use karmaio::{
    buf::IoBuf,
    io::{AsyncRead, AsyncWrite},
    runtime::CancellationToken,
};
use std::{
    future::poll_fn,
    io,
    pin::{Pin, pin},
    task::{Context, Poll, ready},
    time::{Duration, Instant},
};

/// How often one poll of a driver starts over before it lets other tasks run.
const TURNS: usize = 16;

/// How long a connection that ends before its peer finished sending keeps
/// discarding input. Closing a socket with unread input can reset it and destroy
/// the response before the peer reads it (RFC 9112, section 9.6).
const LINGER: Duration = Duration::from_secs(1);

/// The link of a connection with its types spelled out.
type LinkOf<C> = Link<<C as Role>::Reader, <C as Role>::Writer, <C as Role>::Data>;

/// The state of a connection in one of the roles.
///
/// It takes every decision, and nothing in it waits. The [`Driver`] asks, carries
/// out what it is told, and brings back what came of it.
pub(super) trait Role: Sized {
    type Reader: AsyncRead + 'static;
    type Writer: AsyncWrite + 'static;
    /// The payloads of the bodies that this side sends.
    type Data: IoBuf;

    /// What is said about a body that fails while it is sent.
    const BODY_FAILED: &'static str;

    fn control(&self) -> &ConnectionControl;

    /// The link, and the message that goes out through it.
    fn sending(&mut self) -> (&mut LinkOf<Self>, &mut Output);

    /// The span of the current exchange.
    fn span(&self) -> &trace::Scope;

    /// Whether an exchange has started and is not over.
    fn in_exchange(&self) -> bool;

    /// Takes a receive back.
    fn received(&mut self, reader: Self::Reader, filled: Filled) -> Result<(), Stopped>;

    /// Takes a write back.
    fn wrote(
        &mut self,
        writer: Self::Writer,
        result: io::Result<usize>,
        output: Outbound<Self::Data>,
    ) -> Result<(), Stopped>;

    /// Takes a write back after the last exchange.
    fn wrote_last(
        &mut self,
        writer: Self::Writer,
        result: io::Result<usize>,
        output: Outbound<Self::Data>,
    ) -> Result<(), Error>;

    /// Passes on what arrived, before the current step looks again.
    fn collected(&mut self, cx: &mut Context<'_>) -> Result<(), Stopped>;

    /// Looks after the application, which the current step may just have run.
    /// Returns whether it got something.
    fn attend(&mut self, cx: &mut Context<'_>) -> Result<bool, Stopped>;

    /// The next receive, if input is wanted. `unsettled` tells that the
    /// application has something new to look at.
    fn reception(&mut self, unsettled: bool) -> Result<Option<Reception<Self::Reader>>, Stopped>;

    /// Whether the current step only waits for a receive to be in flight.
    fn awaits_reception(&self) -> bool;

    /// Whether the body that is being sent is still wanted.
    fn sends_body(&self) -> bool;

    /// The connection is about to wait.
    fn rest(&mut self, cx: &mut Context<'_>);

    /// Until when the connection may wait.
    fn deadline(&self) -> Option<Instant>;

    /// Applies the [`Self::deadline`] that has passed.
    fn expired(&mut self, deadline: Instant) -> Result<(), Stopped>;

    /// Ends what the application still waits for, before the operations in flight
    /// are awaited.
    fn close(&mut self);

    #[inline]
    fn link(&mut self) -> &mut LinkOf<Self> {
        self.sending().0
    }

    /// Queues one frame. It is submitted when the sequence has to wait.
    fn offer<B: Body<Data = Self::Data>>(&mut self, frame: Frame<Self::Data>, body: &mut B) -> Result<(), Stopped> {
        let (link, message) = self.sending();
        link.offer(frame, body, message).map_err(|error| self.fail(error))
    }

    /// Follows a body that has ended, if its last frame did not say so.
    fn end_body(&mut self) -> Result<(), Stopped> {
        let (link, message) = self.sending();
        link.end_body(message).map_err(|error| self.fail(error))
    }

    /// Ends the connection at once, without telling the peer.
    #[cold]
    fn fail(&self, error: Error) -> Stopped {
        if self.in_exchange() {
            self.span().failure(error.kind());
        }
        Box::new(Stop::Settle {
            result: Err(error),
            cause: Cause::Ended,
        })
    }

    /// Ends the connection at once because it was asked to, or ran out of time.
    #[cold]
    fn abort(&self, kind: ErrorKind) -> Stopped {
        if self.in_exchange() {
            self.span().failure(kind);
        }
        Box::new(Stop::Settle {
            result: Err(abort_error(kind)),
            cause: Cause::Aborted,
        })
    }
}

/// Why the sequence of exchanges is over.
pub(super) enum Stop {
    /// The connection ends in good order.
    Finish(Farewell),
    /// What is in flight is cancelled and awaited.
    Settle { result: Result<End, Error>, cause: Cause },
    /// Both messages are complete, and the transport goes to a new owner.
    HandOff(UpgradeKind),
}

/// Boxed, because it happens once and the result of every step carries it.
pub(super) type Stopped = Box<Stop>;

/// What one step of the sequence has come to.
pub(super) type Step<T> = Poll<Result<T, Stopped>>;

/// The end of a connection in good order: remaining output is sent, and the
/// writer is shut down.
pub(super) struct Farewell {
    /// What the connection comes to if nothing else goes wrong.
    pub(super) result: Result<(), Error>,
    /// Whether to discard input afterwards, until the peer closes.
    pub(super) linger: bool,
    /// Whether the peer closed its side before. Then there may be nothing left to
    /// shut down, and a failure to do so means nothing.
    pub(super) peer_closed: bool,
}

/// How a connection ended.
pub(super) enum End {
    Closed,
    Recovered,
    HandedOff(UpgradeKind),
}

/// Why operations were cancelled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Cause {
    /// The connection had ended by itself.
    Ended,
    /// It was aborted. An operation that failed on its own explains more.
    Aborted,
}

/// Why a connection could not end in good order.
enum Interruption {
    Failed(Error),
    Aborted(ErrorKind),
}

/// Which time has run out.
enum Elapsed {
    /// That of an operation, which is cancelled now.
    Operation,
    /// The one that the caller asked for.
    Deadline,
}

fn abort_error(kind: ErrorKind) -> Error {
    Error::new(kind, "connection shutdown requested")
        .classified((kind == ErrorKind::Timeout).then_some(ErrorDetail::Timeout(TimeoutPhase::Shutdown)))
}

/// Polls the operation in a slot, and empties the slot when it completes. An
/// empty slot is pending.
#[inline(always)]
fn poll_slot<F: Future>(slot: Pin<&mut Option<F>>, cx: &mut Context<'_>) -> Poll<F::Output> {
    // Most slots are empty at most polls. The call is worth avoiding then.
    if slot.is_none() {
        Poll::Pending
    } else {
        poll_operation(slot, cx)
    }
}

fn poll_operation<F: Future>(mut slot: Pin<&mut Option<F>>, cx: &mut Context<'_>) -> Poll<F::Output> {
    let Some(operation) = slot.as_mut().as_pin_mut() else {
        return Poll::Pending;
    };
    let output = ready!(operation.poll(cx));
    slot.set(None);
    Poll::Ready(output)
}

/// A connection with the operations that it has in flight.
///
/// `read` and `write` start one. They are fields because the types of their
/// futures have no names.
pub(super) struct Driver<'s, C, FR, FW, SR, SW> {
    pub(super) connection: C,
    pub(super) reading: Pin<&'s mut Option<FR>>,
    pub(super) writing: Pin<&'s mut Option<FW>>,
    pub(super) read: SR,
    pub(super) write: SW,
    /// How often the current poll started over, or took a new exchange.
    pub(super) turns: usize,
}

impl<C, FR, FW, SR, SW> Driver<'_, C, FR, FW, SR, SW>
where
    C: Role,
    FR: Future<Output = (C::Reader, Filled)>,
    FW: Future<Output = (C::Writer, io::Result<usize>, Outbound<C::Data>)>,
    SR: Fn(C::Reader, Target, CancellationToken) -> FR,
    SW: Fn(C::Writer, Outbound<C::Data>, CancellationToken) -> FW,
{
    /// Runs the connection until `step` is ready.
    #[inline]
    pub(super) fn until<T>(
        &mut self,
        mut step: impl FnMut(&mut C, &mut Context<'_>) -> Step<T>,
    ) -> impl Future<Output = Result<T, Stopped>> {
        // Nothing has happened since the last step, so this one goes first.
        let mut fresh = true;
        poll_fn(move |cx| {
            loop {
                if !std::mem::take(&mut fresh) {
                    self.collect(cx)?;
                }
                if let Poll::Ready(done) = step(&mut self.connection, cx) {
                    return Poll::Ready(done);
                }
                ready!(self.advance(cx))?;
            }
        })
    }

    /// Produces a body until it ends or is no longer wanted. It has all of its
    /// payloads back then.
    pub(super) async fn send_body<B>(&mut self, body: &mut B) -> Result<(), Stopped>
    where
        B: Body<Data = C::Data>,
        B::Error: std::error::Error + 'static,
    {
        loop {
            let wanted = self.until(|connection, _| {
                if !connection.sends_body() {
                    return Poll::Ready(Ok(false));
                }
                let (link, message) = connection.sending();
                if link.has_room(body, message) {
                    Poll::Ready(Ok(true))
                } else {
                    Poll::Pending
                }
            });
            if !wanted.await? {
                break;
            }
            // Application futures are pinned where they are made. They can be large,
            // and are dropped as soon as they are done.
            let frame = {
                let mut frame = pin!(self.connection.span().instrument(body.next_frame()));
                self.until(|connection, cx| {
                    if connection.sends_body() {
                        frame.as_mut().poll(cx).map(|frame| Ok(Some(frame)))
                    } else {
                        Poll::Ready(Ok(None))
                    }
                })
                .await?
            };
            match frame {
                Some(Ok(Some(frame))) => self.connection.offer(frame, body)?,
                Some(Ok(None)) => {
                    self.connection.end_body()?;
                    break;
                }
                Some(Err(error)) => {
                    let error = Error::with_source(ErrorKind::Body, C::BODY_FAILED, error);
                    return Err(self.connection.fail(error));
                }
                None => break,
            }
        }
        self.until(|connection, _| {
            if connection.link().returns_payloads(body) {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        })
        .await
    }

    /// Takes what was completed, and passes on what arrived.
    fn collect(&mut self, cx: &mut Context<'_>) -> Result<(), Stopped> {
        if self.connection.control().aborted() {
            return Err(self.connection.abort(ErrorKind::Canceled));
        }
        self.collect_read(cx)?;
        self.collect_write(cx)?;
        self.connection.collected(cx)
    }

    /// Does what the current step does not wait for by itself. It is pending when
    /// nothing is left to do, and ready when the step should look again.
    fn advance(&mut self, cx: &mut Context<'_>) -> Step<()> {
        let mut again = self.connection.attend(cx)?;
        let (link, message) = self.connection.sending();
        if let Some(transmission) = link.transmission(message.sent_all()) {
            // The outbox is empty now, so a waiting body can go on.
            again |= link.holds_body_back();
            self.start_write(transmission);
            again |= self.collect_write(cx)?;
        }
        if let Some(reception) = self.connection.reception(again)? {
            again |= self.connection.awaits_reception();
            self.start_read(reception);
            again |= self.collect_read(cx)?;
        }
        // Deadlines are looked at once, right before waiting.
        if !again {
            let Poll::Ready(expired) = self.wait(cx) else {
                self.turns = 0;
                return Poll::Pending;
            };
            expired?;
        }
        self.turns += 1;
        if self.turns >= TURNS {
            self.turns = 0;
            // Input that never pauses must not hide that time has run out.
            if let Poll::Ready(expired) = self.wait(cx) {
                expired?;
            }
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(Ok(()))
    }

    fn start_read(&mut self, (reader, target, scope): Reception<C::Reader>) {
        self.reading.set(Some((self.read)(reader, target, scope)));
    }

    fn start_write(&mut self, (writer, output, scope): Transmission<C::Writer, C::Data>) {
        self.writing.set(Some((self.write)(writer, output, scope)));
    }

    /// Takes a finished receive. Returns whether there was one.
    #[inline]
    fn collect_read(&mut self, cx: &mut Context<'_>) -> Result<bool, Stopped> {
        match poll_slot(self.reading.as_mut(), cx) {
            Poll::Ready((reader, filled)) => self.connection.received(reader, filled).map(|()| true),
            Poll::Pending => Ok(false),
        }
    }

    /// Takes a finished write. Returns whether there was one.
    #[inline]
    fn collect_write(&mut self, cx: &mut Context<'_>) -> Result<bool, Stopped> {
        match poll_slot(self.writing.as_mut(), cx) {
            Poll::Ready((writer, result, output)) => self.connection.wrote(writer, result, output).map(|()| true),
            Poll::Pending => Ok(false),
        }
    }

    // Time.

    /// Applies the earliest deadline once it has passed. Pending means that
    /// nothing is left to do but to wait.
    fn wait(&mut self, cx: &mut Context<'_>) -> Step<()> {
        self.connection.rest(cx);
        let deadline = self.connection.deadline();
        Poll::Ready(match (ready!(self.poll_time(cx, deadline)), deadline) {
            (Err(kind), _) => Err(self.connection.abort(kind)),
            (Ok(Elapsed::Deadline), Some(deadline)) => self.connection.expired(deadline),
            (Ok(Elapsed::Deadline | Elapsed::Operation), _) => Ok(()),
        })
    }

    /// Looks at the shutdown, at the time that operations may take, and at
    /// `deadline`. An error tells why the connection has to be aborted.
    fn poll_time(&mut self, cx: &mut Context<'_>, deadline: Option<Instant>) -> Poll<Result<Elapsed, ErrorKind>> {
        let shutdown = match self.connection.control().poll_shutdown(cx) {
            Shutdown::Running => None,
            Shutdown::Graceful { deadline } => deadline,
            Shutdown::Aborted => return Poll::Ready(Err(ErrorKind::Canceled)),
        };
        let link = self.connection.link();
        if link.cancel_overdue(cx) {
            return Poll::Ready(Ok(Elapsed::Operation));
        }
        let Some(first) = [deadline, shutdown].into_iter().flatten().min() else {
            return Poll::Pending;
        };
        ready!(link.poll_elapsed(cx, first));
        if shutdown != Some(first) {
            return Poll::Ready(Ok(Elapsed::Deadline));
        }
        self.connection.control().expire();
        Poll::Ready(Err(ErrorKind::Timeout))
    }

    // Ending.

    /// Ends the connection after its sequence, and waits until nothing is in
    /// flight.
    pub(super) async fn end(&mut self, stop: Stopped) -> Result<End, Error> {
        let (result, cause) = match *stop {
            Stop::Finish(farewell) => self.finish(farewell).await,
            Stop::Settle { result, cause } => (result, cause),
            Stop::HandOff(kind) => (Ok(End::HandedOff(kind)), Cause::Ended),
        };
        self.connection.close();
        self.settle(result, cause).await
    }

    /// Sends what is left, shuts the writer down, and lets the peer finish.
    async fn finish(&mut self, farewell: Farewell) -> (Result<End, Error>, Cause) {
        let Farewell {
            result,
            mut linger,
            peer_closed,
        } = farewell;
        let mut shutting_down = pin!(None);
        // Set once the writer is shut down.
        let mut lingering = None;
        let ended = poll_fn(|cx| {
            let mut turns = 0;
            loop {
                if let Poll::Ready((reader, filled)) = poll_slot(self.reading.as_mut(), cx)
                    && !matches!(
                        self.connection.link().received(reader, filled),
                        Ok(Arrival::Data | Arrival::Nothing)
                    )
                {
                    // Nothing more arrives, so there is nothing to discard.
                    linger = false;
                    if lingering.is_some() {
                        return Poll::Ready(Ok(()));
                    }
                }
                if let Poll::Ready((writer, result, output)) = poll_slot(self.writing.as_mut(), cx) {
                    self.connection
                        .wrote_last(writer, result, output)
                        .map_err(Interruption::Failed)?;
                }
                if let Poll::Ready((writer, result)) = poll_slot(shutting_down.as_mut(), cx) {
                    let result = self.connection.link().shut_down(writer, result);
                    if !peer_closed {
                        result.map_err(Interruption::Failed)?;
                    }
                    if !linger {
                        return Poll::Ready(Ok(()));
                    }
                    lingering = Some(after(Some(LINGER)));
                }

                let link = self.connection.link();
                let started = if lingering.is_some() {
                    link.discard().map(|reception| self.start_read(reception)).is_some()
                } else if let Some(transmission) = link.last_transmission() {
                    self.start_write(transmission);
                    true
                } else if let Some((writer, scope)) = link.start_shutdown() {
                    shutting_down.set(Some(shut_down(writer, scope)));
                    true
                } else {
                    false
                };
                turns += 1;
                // Input that never pauses must not hide that time has run out.
                if started && turns < TURNS {
                    continue;
                }
                match self.poll_time(cx, lingering.flatten()) {
                    Poll::Ready(Ok(Elapsed::Operation)) => {}
                    Poll::Ready(Ok(Elapsed::Deadline)) => return Poll::Ready(Ok(())),
                    Poll::Ready(Err(kind)) => return Poll::Ready(Err(Interruption::Aborted(kind))),
                    Poll::Pending => {
                        if started {
                            cx.waker().wake_by_ref();
                        }
                        return Poll::Pending;
                    }
                }
            }
        })
        .await;
        // Interrupted in the middle of it, the writer still has to come back.
        let shut = match shutting_down.as_mut().as_pin_mut() {
            None => Ok(()),
            Some(shutting_down) => {
                self.connection.link().cancel_write();
                let (writer, result) = shutting_down.await;
                self.connection.link().shut_down(writer, result)
            }
        };
        // The first failure is the one that explains the ending.
        match (result, ended) {
            (Err(error), _) | (Ok(()), Err(Interruption::Failed(error))) => (Err(error), Cause::Ended),
            (Ok(()), Ok(())) => (Ok(End::Closed), Cause::Ended),
            (Ok(()), Err(Interruption::Aborted(kind))) => {
                let failed = shut.err().filter(|error| !error.is_canceled());
                (Err(failed.unwrap_or_else(|| abort_error(kind))), Cause::Aborted)
            }
        }
    }

    /// Cancels what is in flight, and waits until all of it is back.
    async fn settle(&mut self, mut result: Result<End, Error>, mut cause: Cause) -> Result<End, Error> {
        self.connection.link().cancel();
        poll_fn(|cx| {
            if self.connection.control().poll_shutdown(cx) == Shutdown::Aborted && result.is_ok() {
                result = Err(abort_error(ErrorKind::Canceled));
                cause = Cause::Aborted;
            }
            let link = self.connection.link();
            let mut failed = None;
            if let Poll::Ready((reader, filled)) = poll_slot(self.reading.as_mut(), cx) {
                failed = link.received(reader, filled).err();
            }
            if let Poll::Ready((writer, written, output)) = poll_slot(self.writing.as_mut(), cx) {
                failed = link.wrote(writer, written, output).err().or(failed);
            }
            if cause == Cause::Aborted
                && let Some(error) = failed.filter(|error| !error.is_canceled())
            {
                result = Err(error);
            }
            if self.reading.is_none() && self.writing.is_none() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        self.connection.link().give_up_output();
        result
    }
}

/// What the caller of a connection gets, once no operation is left.
pub(super) fn outcome<R, W, D>(
    link: Link<R, W, D>,
    end: End,
    upgrade: Option<PendingUpgrade>,
) -> ConnectionOutcome<R, W>
where
    R: AsyncRead + 'static,
    W: AsyncWrite + 'static,
    D: IoBuf,
{
    let (reader, writer, read_ahead) = link.into_parts();
    match end {
        End::Closed => ConnectionOutcome::Closed,
        End::Recovered => ConnectionOutcome::Recovered(ConnectionParts {
            reader,
            writer,
            read_ahead,
        }),
        End::HandedOff(kind) => {
            let upgrade = upgrade.expect("a handoff ends an exchange");
            match upgrade.fulfill(Upgraded::new(reader, writer, read_ahead, kind)) {
                Ok(kind) => ConnectionOutcome::UpgradeClaimed(kind),
                Err(upgraded) => ConnectionOutcome::Upgraded(upgraded),
            }
        }
    }
}
