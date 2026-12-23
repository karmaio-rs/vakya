//! The client's connection driver.
//!
//! Like the server's, a connection is one sequence: take a request, send it, and
//! wait until both messages are complete. [`Driver::exchanges`] reads like that.
//! The response arrives whenever the peer sends it, so it is looked after while a
//! step of the sequence has to wait, like deadlines, a shutdown and what the
//! application wants to become of its request.
//!
//! [`Connection`] knows the state and takes every decision. The driver holds the
//! operations in flight and carries out what the connection asks for.
mod connection;

use self::connection::{Connection, Receipt};
use super::{
    driver::{Cause, End, Interruption, Operations, Production, abort_error, poll_slot},
    link::Arrival,
    transfer::{Filled, Outbound, Target, read, shut_down, write},
};
use crate::{
    body::Body,
    client::{admission::Receiver, conn::http1::config::Config},
    connection::{ConnectionControl, ConnectionOutcome, Shutdown},
    error::{Error, ErrorKind, TimeoutPhase},
    io::deadline::timed,
    upgrade::UpgradeKind,
};
use karmaio::{
    io::{AsyncRead, AsyncWrite, IntoOwnedSplit},
    runtime::CancellationToken,
};
use std::{
    convert::Infallible,
    future::poll_fn,
    io,
    pin::pin,
    task::{Context, Poll, ready},
};

pub(crate) async fn run<I, B>(
    io: I,
    requests: Receiver<B>,
    config: Config,
    control: ConnectionControl,
) -> Result<ConnectionOutcome<I::ReadHalf, I::WriteHalf>, Error>
where
    I: IntoOwnedSplit,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    let _driving = control.start();
    let (result, last) = control.instrument(serve(io, requests, &config, &control)).await;
    control.settled(&result);
    let Some((completion, outcome)) = last else {
        return result;
    };
    // The receipt of the last exchange waits for the end of its connection.
    match result {
        Ok(result) => {
            completion.finish(Ok(outcome));
            Ok(result)
        }
        Err(error) => {
            let (own, theirs) = error.split();
            completion.finish(Err(theirs));
            Err(own)
        }
    }
}

type Ended<R, W> = Result<ConnectionOutcome<R, W>, Error>;

async fn serve<I, B>(
    io: I,
    requests: Receiver<B>,
    config: &Config,
    control: &ConnectionControl,
) -> (Ended<I::ReadHalf, I::WriteHalf>, Option<Receipt>)
where
    I: IntoOwnedSplit,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    let (reader, writer) = io.into_split();
    let connection = match Connection::new(reader, writer, requests, config, control) {
        Ok(connection) => connection,
        Err(error) => return (Err(error), None),
    };
    let mut driver = Driver {
        connection,
        operations: Operations {
            reading: pin!(None),
            writing: pin!(None),
            read,
            write,
        },
    };
    // Outlives its exchange if a payload is still being written.
    let mut uploading = None;
    let Err(stop) = driver.exchanges(&mut uploading).await;
    let (result, cause) = match *stop {
        Stop::Finish { peer_closed } => driver.finish(peer_closed).await,
        Stop::Settle { result, cause } => (result, cause),
        Stop::HandOff(kind) => (Ok(End::HandedOff(kind)), Cause::Ended),
    };
    let Driver {
        mut connection,
        mut operations,
    } = driver;
    connection.close();
    let result = operations.settle(&mut connection.link, control, result, cause).await;
    if let Some(body) = &mut uploading {
        connection.link.reclaim(body);
    }
    // The body goes before the extensions of its request.
    drop(uploading);
    connection.into_outcome(result)
}

/// Why the sequence of exchanges is over.
enum Stop {
    /// The writer is shut down. A peer that closed before has nothing left to shut
    /// down.
    Finish { peer_closed: bool },
    /// What is in flight is cancelled and awaited.
    Settle { result: Result<End, Error>, cause: Cause },
    /// Both messages are complete, and the transport goes to a new owner.
    HandOff(UpgradeKind),
}

/// Boxed, because it happens once and the result of every step carries it.
type Stopped = Box<Stop>;

/// What one step of the sequence has come to.
type Step<T> = Poll<Result<T, Stopped>>;

/// A connection with the operations that it has in flight.
struct Driver<'a, 's, R, W, B: Body, FR, FW, SR, SW> {
    connection: Connection<'a, R, W, B>,
    operations: Operations<'s, FR, FW, SR, SW>,
}

impl<R, W, B, FR, FW, SR, SW> Driver<'_, '_, R, W, B, FR, FW, SR, SW>
where
    R: AsyncRead + 'static,
    W: AsyncWrite + 'static,
    B: Body,
    B::Error: std::error::Error + 'static,
    FR: Future<Output = (R, Filled)>,
    FW: Future<Output = (W, io::Result<usize>, Outbound<B::Data>)>,
    SR: Fn(R, Target, CancellationToken) -> FR,
    SW: Fn(W, Outbound<B::Data>, CancellationToken) -> FW,
{
    /// Sends one request after the other until the connection stops.
    async fn exchanges(&mut self, uploading: &mut Option<B>) -> Result<Infallible, Stopped> {
        loop {
            self.until(|connection, cx| connection.admit(cx)).await?;
            if self.until(|connection, _| connection.starts_upload()).await? {
                let body = uploading.insert(self.connection.take_body());
                self.upload(body).await?;
                self.connection.keep_body(uploading.take());
            }
            self.until(|connection, _| connection.conclude()).await?;
        }
    }

    /// Produces the request body, until it ends or something ends the upload. It
    /// has all of its payloads back then.
    async fn upload(&mut self, body: &mut B) -> Result<(), Stopped> {
        while self.until(|connection, _| connection.wants_frame(body)).await? {
            let frame = {
                let mut frame = pin!(self.connection.span().instrument(body.next_frame()));
                self.until(|connection, cx| match connection.uploads() {
                    true => frame.as_mut().poll(cx).map(|frame| Ok(Some(frame))),
                    false => Poll::Ready(Ok(None)),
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
                    let error = Error::with_source(ErrorKind::Body, "request body failed", error);
                    return Err(self.connection.fail(error));
                }
                // It is no longer wanted.
                None => break,
            }
        }
        self.until(|connection, _| connection.returns_payloads(body)).await
    }

    /// Runs the connection until `step` is ready.
    #[inline]
    fn until<T>(
        &mut self,
        mut step: impl FnMut(&mut Connection<'_, R, W, B>, &mut Context<'_>) -> Step<T>,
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

    /// Takes what was completed, and passes on what arrived of a response.
    fn collect(&mut self, cx: &mut Context<'_>) -> Result<(), Stopped> {
        if self.connection.control.aborted() {
            return Err(self.connection.abort(ErrorKind::Canceled));
        }
        self.collect_read(cx)?;
        self.collect_write(cx)?;
        self.connection.respond(cx)?;
        Ok(())
    }

    /// Does what the current step does not wait for by itself. It is pending when
    /// nothing is left to do, and ready when the step should look again.
    fn advance(&mut self, cx: &mut Context<'_>) -> Step<()> {
        // The step can have started an exchange that nothing has looked at yet.
        let mut again = match self.connection.is_unattended() {
            true => self.connection.respond(cx)?,
            false => false,
        };
        if let Some(transmission) = self.connection.transmission() {
            // The outbox is empty now, so a waiting body can go on.
            again |= self.connection.link.outgoing.production == Production::Waiting;
            self.operations.start_write(&self.connection.link, transmission);
            again |= self.collect_write(cx)?;
        }
        if let Some(reception) = self.connection.reception()? {
            // A connection that has closed never starts a request.
            again |= self.connection.is_idle();
            self.operations.start_read(&self.connection.link, reception);
            again |= self.collect_read(cx)?;
        }
        // Deadlines are looked at once, right before waiting.
        if !again && self.connection.wait(cx)?.is_pending() {
            self.connection.turns = 0;
            return Poll::Pending;
        }
        if self.connection.exhausted() {
            // Input that never pauses must not hide that time has run out.
            let _ = self.connection.wait(cx)?;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(Ok(()))
    }

    /// Takes a finished receive. Returns whether there was one.
    #[inline]
    fn collect_read(&mut self, cx: &mut Context<'_>) -> Result<bool, Stopped> {
        match poll_slot(self.operations.reading.as_mut(), cx) {
            Poll::Ready((reader, filled)) => self.connection.received(reader, filled).map(|()| true),
            Poll::Pending => Ok(false),
        }
    }

    /// Takes a finished write. Returns whether there was one.
    #[inline]
    fn collect_write(&mut self, cx: &mut Context<'_>) -> Result<bool, Stopped> {
        match poll_slot(self.operations.writing.as_mut(), cx) {
            Poll::Ready((writer, result, output)) => self.connection.wrote(writer, result, output).map(|()| true),
            Poll::Pending => Ok(false),
        }
    }

    /// Shuts the writer down once it is back.
    async fn finish(&mut self, peer_closed: bool) -> (Result<End, Error>, Cause) {
        let Self { connection, operations } = self;
        let mut shutting_down = pin!(None);
        let ended = poll_fn(|cx| {
            loop {
                if let Poll::Ready((reader, filled)) = poll_slot(operations.reading.as_mut(), cx) {
                    // Nobody waits for it any more.
                    let _: Result<Arrival, Error> = connection.link.received(reader, filled);
                }
                if let Poll::Ready((writer, result, output)) = poll_slot(operations.writing.as_mut(), cx) {
                    match connection.link.wrote(writer, result, output) {
                        // It was cancelled, or the peer took no more of it.
                        Err(error) if !error.is_canceled() && !connection::is_peer_closure(&error) => {
                            return Poll::Ready(Err(Interruption::Failed(error)));
                        }
                        Ok(_) | Err(_) => {}
                    }
                }
                if let Poll::Ready((writer, result)) = poll_slot(shutting_down.as_mut(), cx) {
                    connection.link.writer = Some(writer);
                    let passed = connection.link.write_limit.end();
                    return Poll::Ready(match timed(result, passed, TimeoutPhase::Shutdown) {
                        Err(error) if !peer_closed => Err(Interruption::Failed(error.into())),
                        Ok(()) | Err(_) => Ok(()),
                    });
                }
                if let Some(writer) = connection.link.writer.take() {
                    connection.link.limit_write();
                    shutting_down.set(Some(shut_down(writer, connection.link.writing.token())));
                    continue;
                }
                let deadline = match connection.control.poll_shutdown(cx) {
                    Shutdown::Aborted => return Poll::Ready(Err(Interruption::Aborted(ErrorKind::Canceled))),
                    Shutdown::Graceful { deadline } => deadline,
                    Shutdown::Running => None,
                };
                if connection.link.cancel_overdue(cx) {
                    continue;
                }
                let Some(deadline) = deadline else {
                    return Poll::Pending;
                };
                ready!(connection.link.timer.poll_elapsed(cx, deadline));
                connection.control.expire();
                return Poll::Ready(Err(Interruption::Aborted(ErrorKind::Timeout)));
            }
        })
        .await;
        // Interrupted in the middle of it, the writer still has to come back.
        let shut = match shutting_down.as_mut().as_pin_mut() {
            None => Ok(()),
            Some(shutting_down) => {
                connection.link.writing.cancel();
                let (writer, result) = shutting_down.await;
                connection.link.writer = Some(writer);
                result
            }
        };
        match ended {
            Ok(()) => (Ok(End::Closed), Cause::Ended),
            Err(Interruption::Failed(error)) => (Err(error), Cause::Ended),
            Err(Interruption::Aborted(kind)) => {
                let failed = shut.map_err(Error::from).err().filter(|error| !error.is_canceled());
                (Err(failed.unwrap_or_else(|| abort_error(kind))), Cause::Aborted)
            }
        }
    }
}
