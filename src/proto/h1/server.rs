//! The server's connection driver.
//!
//! A connection is one sequence: a request, the service call, the response, and
//! again. [`Driver::exchanges`] reads like that. Whatever else can happen, such as
//! an upload that goes on, a deadline or a shutdown, is looked after while a step
//! of the sequence has to wait. A step that is ready at once costs nothing beyond
//! itself.
//!
//! [`Connection`] knows the state and takes every decision. The driver holds the
//! operations in flight and carries out what the connection asks for.
mod connection;

use self::connection::{Connection, aborted};
use super::{
    driver::{Cause, End, Interruption, Operations, Production, abort_error, poll_slot},
    link::Arrival,
    transfer::{Filled, Outbound, Target, read, shut_down, write},
};
use crate::{
    body::{Body, Incoming},
    connection::{ConnectionControl, ConnectionOutcome, Shutdown},
    error::{Error, ErrorKind, TimeoutPhase},
    io::deadline::{after, timed},
    server::{HttpService, conn::http1::config::Config},
    upgrade::UpgradeKind,
};
use http::Request;
use karmaio::{
    buf::IoBuf,
    io::{AsyncRead, AsyncWrite, IntoOwnedSplit},
    runtime::{CancellationToken, operation_canceled},
};
use std::{
    convert::Infallible,
    future::poll_fn,
    io,
    pin::{Pin, pin},
    task::{Context, Poll, ready},
    time::{Duration, Instant},
};

/// How long a connection that ends before its peer finished sending keeps
/// discarding input. Closing a socket with unread input can reset it and destroy
/// the response before the peer reads it (RFC 9112, section 9.6).
const LINGER: Duration = Duration::from_secs(1);

pub(crate) async fn run<I, S, B>(
    io: I,
    service: S,
    config: Config,
    control: ConnectionControl,
) -> Result<ConnectionOutcome<I::ReadHalf, I::WriteHalf>, Error>
where
    I: IntoOwnedSplit,
    S: HttpService<ResBody = B>,
    S::Error: Into<Box<dyn std::error::Error + 'static>>,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    let _driving = control.start();
    let result = control.instrument(serve(io, &service, &config, &control)).await;
    control.settled(&result);
    result
}

async fn serve<I, S, B>(
    io: I,
    service: &S,
    config: &Config,
    control: &ConnectionControl,
) -> Result<ConnectionOutcome<I::ReadHalf, I::WriteHalf>, Error>
where
    I: IntoOwnedSplit,
    S: HttpService<ResBody = B>,
    S::Error: Into<Box<dyn std::error::Error + 'static>>,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    let (reader, writer) = io.into_split();
    let mut driver = Driver {
        connection: Connection::new(reader, writer, config, control)?,
        operations: Operations {
            reading: pin!(None),
            writing: pin!(None),
            read,
            write,
        },
    };
    // Outlives its exchange if a payload is still being written.
    let mut responding = None;
    let Err(stop) = driver.exchanges(service, &mut responding).await;
    let (result, cause) = match *stop {
        Stop::Finish { result, linger } => driver.finish(result, linger).await,
        Stop::Settle { result, cause } => (result, cause),
        Stop::HandOff(kind) => (Ok(End::HandedOff(kind)), Cause::Ended),
    };
    let Driver {
        mut connection,
        mut operations,
    } = driver;
    if let Some(producer) = connection.take_producer() {
        producer.fail(Error::from(operation_canceled()));
    }
    let result = operations.settle(&mut connection.link, control, result, cause).await;
    if let Some(body) = &mut responding {
        connection.link.reclaim(body);
    }
    Ok(connection.into_outcome(result?))
}

/// Why the sequence of exchanges is over.
enum Stop {
    /// Remaining output is sent and the writer shut down. With `linger`, input is
    /// discarded afterwards until the peer closes.
    Finish { result: Result<(), Error>, linger: bool },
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
struct Driver<'a, 's, R, W, D, FR, FW, SR, SW> {
    connection: Connection<'a, R, W, D>,
    operations: Operations<'s, FR, FW, SR, SW>,
}

impl<R, W, D, FR, FW, SR, SW> Driver<'_, '_, R, W, D, FR, FW, SR, SW>
where
    R: AsyncRead + 'static,
    W: AsyncWrite + 'static,
    D: IoBuf,
    FR: Future<Output = (R, Filled)>,
    FW: Future<Output = (W, io::Result<usize>, Outbound<D>)>,
    SR: Fn(R, Target, CancellationToken) -> FR,
    SW: Fn(W, Outbound<D>, CancellationToken) -> FW,
{
    /// Serves one request after the other until the connection stops.
    async fn exchanges<S, B>(&mut self, service: &S, responding: &mut Option<B>) -> Result<Infallible, Stopped>
    where
        S: HttpService<ResBody = B>,
        S::Error: Into<Box<dyn std::error::Error + 'static>>,
        B: Body<Data = D>,
        B::Error: std::error::Error + 'static,
    {
        loop {
            let mut request = Request::new(Incoming::empty());
            let context = self.until(|connection, _| connection.accept(&mut request)).await?;

            // Application futures are pinned where they are made. They can be large,
            // and are dropped as soon as they are done.
            let response = {
                let call = HttpService::call(service, request, context);
                let mut call = pin!(self.connection.span().instrument(call));
                self.during(call.as_mut()).await?
            };
            if let Some(body) = self.connection.answer(response)? {
                self.send_body(responding.insert(body)).await?;
                *responding = None;
            }
            self.until(|connection, _| connection.conclude()).await?;
        }
    }

    /// Produces a body, until it has all of its payloads back.
    async fn send_body<B>(&mut self, body: &mut B) -> Result<(), Stopped>
    where
        B: Body<Data = D>,
        B::Error: std::error::Error + 'static,
    {
        loop {
            self.until(|connection, _| connection.wants_frame(body)).await?;
            let frame = {
                let mut frame = pin!(self.connection.span().instrument(body.next_frame()));
                self.during(frame.as_mut()).await?
            };
            match frame {
                Ok(Some(frame)) => self.connection.offer(frame, body)?,
                Ok(None) => break self.connection.end_body()?,
                Err(error) => {
                    let error = Error::with_source(ErrorKind::Body, "response body failed", error);
                    return Err(self.connection.fail(error));
                }
            }
        }
        self.until(|connection, _| connection.returns_payloads(body)).await
    }

    // Waiting.

    /// Runs the connection until `step` is ready.
    #[inline]
    fn until<T>(
        &mut self,
        mut step: impl FnMut(&mut Connection<'_, R, W, D>, &mut Context<'_>) -> Step<T>,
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

    /// Runs the connection while the application works on `future`.
    #[inline]
    fn during<F: Future>(&mut self, mut future: Pin<&mut F>) -> impl Future<Output = Result<F::Output, Stopped>> {
        self.until(move |_, cx| future.as_mut().poll(cx).map(Ok))
    }

    /// Takes what was completed. What arrived of a request body is passed on at
    /// once, so that the application finds it.
    fn collect(&mut self, cx: &mut Context<'_>) -> Result<(), Stopped> {
        if self.connection.control.aborted() {
            return Err(aborted(ErrorKind::Canceled));
        }
        self.collect_read(cx)?;
        self.collect_write(cx)?;
        if self.connection.receives_body() {
            self.connection.feed(None)?;
        }
        Ok(())
    }

    /// Does what the current step does not wait for by itself. It is pending when
    /// nothing is left to do, and ready when the step should look again.
    fn advance(&mut self, cx: &mut Context<'_>) -> Step<()> {
        let mut again = false;
        // What the application just did can ask for more of the body.
        if self.connection.receives_body() {
            again |= self.connection.feed(Some(cx))?;
        }
        self.connection.inform(cx)?;
        if let Some(transmission) = self.connection.transmission() {
            // The outbox is empty now, so a waiting body can go on.
            again |= self.connection.link.outgoing.production == Production::Waiting;
            self.operations.start_write(&self.connection.link, transmission);
            again |= self.collect_write(cx)?;
        }
        if let Some(reception) = self.connection.reception(again)? {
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
            Poll::Ready((writer, result, output)) => match self.connection.wrote(writer, result, output) {
                Ok(()) => Ok(true),
                Err(error) => Err(self.connection.fail(error)),
            },
            Poll::Pending => Ok(false),
        }
    }

    // Ending.

    /// Sends what is left, shuts the writer down, and lets the peer finish.
    async fn finish(&mut self, result: Result<(), Error>, linger: bool) -> (Result<End, Error>, Cause) {
        let mut shutting_down = pin!(None);
        let mut farewell = Farewell::Sending;
        let ended = poll_fn(|cx| {
            loop {
                if let Poll::Ready((reader, filled)) = poll_slot(self.operations.reading.as_mut(), cx)
                    && !matches!(
                        self.connection.link.received(reader, filled),
                        Ok(Arrival::Data | Arrival::Nothing)
                    )
                {
                    self.connection.core.end_of_input();
                    if matches!(farewell, Farewell::Lingering(_)) {
                        return Poll::Ready(Ok(()));
                    }
                }
                if let Poll::Ready((writer, result, output)) = poll_slot(self.operations.writing.as_mut(), cx) {
                    self.connection
                        .wrote(writer, result, output)
                        .map_err(Interruption::Failed)?;
                }
                if let Poll::Ready((writer, result)) = poll_slot(shutting_down.as_mut(), cx) {
                    self.connection.link.writer = Some(writer);
                    timed(result, self.connection.link.write_limit.end(), TimeoutPhase::Shutdown)
                        .map_err(|error| Interruption::Failed(error.into()))?;
                    if !linger {
                        return Poll::Ready(Ok(()));
                    }
                    farewell = Farewell::Lingering(after(Some(LINGER)));
                }
                match farewell {
                    Farewell::Sending => {
                        if let Some(transmission) = self.connection.link.last_transmission() {
                            self.operations.start_write(&self.connection.link, transmission);
                            continue;
                        }
                        if let Some(writer) = self.connection.link.writer.take() {
                            self.connection.link.limit_write();
                            shutting_down.set(Some(shut_down(writer, self.connection.link.writing.token())));
                            continue;
                        }
                    }
                    Farewell::Lingering(_) => {
                        if let Some(reception) = self.connection.discarding() {
                            self.operations.start_read(&self.connection.link, reception);
                            continue;
                        }
                    }
                }
                let until = match farewell {
                    Farewell::Sending => None,
                    Farewell::Lingering(until) => until,
                };
                let deadline = match self.connection.control.poll_shutdown(cx) {
                    Shutdown::Aborted => return Poll::Ready(Err(Interruption::Aborted(ErrorKind::Canceled))),
                    Shutdown::Graceful { deadline } => deadline,
                    Shutdown::Running => None,
                };
                if self.connection.link.cancel_overdue(cx) {
                    continue;
                }
                let Some(first) = [until, deadline].into_iter().flatten().min() else {
                    return Poll::Pending;
                };
                ready!(self.connection.link.timer.poll_elapsed(cx, first));
                if deadline != Some(first) {
                    return Poll::Ready(Ok(()));
                }
                self.connection.control.expire();
                return Poll::Ready(Err(Interruption::Aborted(ErrorKind::Timeout)));
            }
        })
        .await;
        // Interrupted in the middle of it, the writer still has to come back.
        let shut = match shutting_down.as_mut().as_pin_mut() {
            None => Ok(()),
            Some(shutting_down) => {
                self.connection.link.writing.cancel();
                let (writer, result) = shutting_down.await;
                self.connection.link.writer = Some(writer);
                result
            }
        };
        // The first failure is the one that explains the ending.
        match (result, ended) {
            (Err(error), _) | (Ok(()), Err(Interruption::Failed(error))) => (Err(error), Cause::Ended),
            (Ok(()), Ok(())) => (Ok(End::Closed), Cause::Ended),
            (Ok(()), Err(Interruption::Aborted(kind))) => {
                let failed = shut.map_err(Error::from).err().filter(|error| !error.is_canceled());
                (Err(failed.unwrap_or_else(|| abort_error(kind))), Cause::Aborted)
            }
        }
    }
}

/// How far a connection is with ending in good order.
#[derive(Clone, Copy)]
enum Farewell {
    /// Output is left, or the writer has to be shut down.
    Sending,
    /// Input is discarded until the peer closes, or until this time.
    Lingering(Option<Instant>),
}
