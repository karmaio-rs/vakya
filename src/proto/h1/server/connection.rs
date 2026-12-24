//! What a server connection knows, and what it does next.
use crate::{
    body::{Body, Incoming, incoming::IncomingProducer},
    connection::{ConnectionControl, ConnectionOutcome},
    error::{Error, ErrorDetail, ErrorKind, LimitKind, TimeoutPhase},
    io::deadline::after,
    proto::h1::{
        core::{
            Output, ReceiveBody, Want,
            server::{Closing, Core, Failure, Head},
        },
        driver::{Cause, End, Farewell, Role, Step, Stop, Stopped, outcome},
        encode::BodyMetadata,
        exchange::Outcome,
        feed::{Fed, feed_body, incoming, missing},
        link::{Arrival, Link, Progress, Reception, Space},
        transfer::{Filled, Outbound},
    },
    server::{
        conn::http1::config::Config,
        context::{self, ControlStorage, InformationalReceiver, RequestContext},
    },
    trace,
    upgrade::PendingUpgrade,
};
use http::{HeaderValue, Request, Response, StatusCode, header::DATE};
use karmaio::{
    buf::IoBuf,
    io::{AsyncRead, AsyncWrite},
    runtime::operation_canceled,
};
use std::{
    cell::RefCell,
    io,
    task::{Context, Poll},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// How long the rest of an unwanted request body may take after the response.
const DISCARD: Duration = Duration::from_secs(1);

/// The largest read for a request head. The size grows with earlier bodies, so
/// that the next one can arrive with its head, but a connection waits for its next
/// request with a buffer of this size.
const MAX_HEAD_READ: usize = 32 * 1024;

/// The state of a connection. It lives in one place and is changed there.
pub(super) struct Connection<'a, R, W, D> {
    config: &'a Config,
    control: &'a ConnectionControl,
    core: Core,
    link: Link<R, W, D>,
    exchange: Option<Exchange>,
    controls: ControlStorage,
    in_flight: InFlight,
    /// Whether the application waits for body data that has not arrived.
    demanded: bool,
    /// Why receiving ended, if not by a clean closure.
    input_error: Option<Error>,
    patience: Patience,
    exchanges: trace::Exchanges,
    span: trace::Scope,
}

/// The driver's side of what a service call was given.
struct Exchange {
    /// Feeds the request body. `None` once nothing more can be delivered.
    body: Option<IncomingProducer>,
    control: InformationalReceiver,
    upgrade: PendingUpgrade,
}

/// What the current write carries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InFlight {
    /// Bytes that nobody waits for.
    Response,
    /// An informational response whose sender waits for it.
    Informational,
}

/// A limit on waiting for the client while the connection runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Patience {
    None,
    /// For the first byte of a head.
    Idle(Option<Instant>),
    /// For the rest of a head that has started.
    Head(Option<Instant>),
    /// For the rest of a body that nobody wants.
    Discard(Option<Instant>),
}

impl Patience {
    fn deadline(self) -> Option<Instant> {
        match self {
            Self::None => None,
            Self::Idle(deadline) | Self::Head(deadline) | Self::Discard(deadline) => deadline,
        }
    }
}

impl<'a, R, W, D> Connection<'a, R, W, D>
where
    R: AsyncRead + 'static,
    W: AsyncWrite + 'static,
    D: IoBuf,
{
    pub(super) fn new(reader: R, writer: W, config: &'a Config, control: &'a ConnectionControl) -> Self {
        Self {
            config,
            control,
            core: Core::new(&config.h1, config.unread_body_limit),
            link: Link::new(reader, writer, &config.h1, MAX_HEAD_READ),
            exchange: None,
            controls: ControlStorage::default(),
            in_flight: InFlight::Response,
            demanded: false,
            input_error: None,
            patience: Patience::None,
            exchanges: trace::Exchanges::default(),
            span: trace::Scope::default(),
        }
    }

    // Receiving.

    /// Takes the next request out of the buffer. All of `request` is filled in,
    /// where it is, before the service gets it.
    pub(super) fn accept(&mut self, request: &mut Request<Incoming>) -> Step<RequestContext> {
        if self.control.stopping() {
            return Poll::Ready(Err(self.finish(Ok(()))));
        }
        let Some(buffer) = self.link.buffered() else {
            return Poll::Pending;
        };
        let head = self.core.poll_head(buffer, request);
        let started = !buffer.is_empty();
        match head {
            Ok(Head::Received(body)) => {
                self.patience = Patience::None;
                self.span = self.exchanges.next();
                let config = &self.config.h1;
                let (producer, body) = incoming(body);
                *request.body_mut() = body.with_drain_config(config.drain);
                #[cfg(feature = "tls")]
                if let Some(info) = &config.tls_info {
                    request.extensions_mut().insert(info.clone());
                }
                let (context, control, upgrade) = context::channel(&mut self.controls);
                self.exchange = Some(Exchange {
                    body: producer,
                    control,
                    upgrade,
                });
                Poll::Ready(Ok(context))
            }
            Ok(Head::Closed) => Poll::Ready(Err(match self.input_error.take() {
                None => self.finish(Ok(())),
                Some(error) => self.fail(error),
            })),
            Ok(Head::Incomplete) => {
                // Either limit begins with the first wait it covers, so a head
                // that arrives at once needs none, and the clock is not read.
                self.patience = match self.patience {
                    Patience::Head(deadline) => Patience::Head(deadline),
                    _ if started => Patience::Head(after(self.config.h1.head_timeout)),
                    Patience::Idle(deadline) => Patience::Idle(deadline),
                    _ => Patience::Idle(after(self.config.idle_timeout)),
                };
                Poll::Pending
            }
            Err(failure) => {
                let failure = match self.input_error.take() {
                    Some(error) => Failure::from(error),
                    None => failure,
                };
                Poll::Ready(Err(self.refuse(failure)))
            }
        }
    }

    /// Whether a request body is on its way, or its end is.
    #[inline]
    pub(super) fn receives_body(&self) -> bool {
        match &self.exchange {
            Some(exchange) => exchange.body.is_some() || !self.core.received_all(),
            None => false,
        }
    }

    /// Moves the request body along: gives the application what it asked for, or
    /// discards what it does not want. Returns whether the application got
    /// something.
    #[inline]
    pub(super) fn feed(&mut self, cx: Option<&mut Context<'_>>) -> Result<bool, Stopped> {
        self.demanded = false;
        let Some(exchange) = &mut self.exchange else {
            return Ok(false);
        };
        match feed_body(&mut exchange.body, &mut self.core, self.link.buffered(), cx) {
            Fed::Something => return Ok(true),
            Fed::Hungry => self.demanded = true,
            Fed::Abandoned => self.core.abandon_body(self.link.buffered()),
            Fed::Failed(error) => return Err(self.fail_body(error)),
            Fed::Nothing => {
                if self.core.wants() == Want::Discard
                    && let Some(buffer) = self.link.buffered()
                {
                    // Discarding never fails: it gives up instead.
                    let _ = self.core.poll_event(buffer);
                }
            }
        }
        Ok(false)
    }

    /// Input does not fit into the receive buffer.
    fn outgrown(&mut self, error: Error) -> Stopped {
        let limited = error.detail() == Some(ErrorDetail::IncomingLimit(LimitKind::RetainedInput));
        if self.core.in_exchange() {
            self.fail_body(error)
        } else {
            // The head outgrew an explicitly smaller receive buffer.
            self.refuse(Failure {
                error,
                status: limited.then_some(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE),
            })
        }
    }

    // Answering.

    /// Encodes the head of a response, and returns its body if that has to be
    /// sent.
    pub(super) fn answer<B, E>(&mut self, result: Result<Response<B>, E>) -> Result<Option<B>, Stopped>
    where
        B: Body<Data = D>,
        E: Into<Box<dyn std::error::Error + 'static>>,
    {
        let response = match result {
            Ok(response) => response,
            Err(error) => {
                return Err(self.fail(Error::with_boxed_source(
                    ErrorKind::Service,
                    "HTTP service failed",
                    error.into(),
                )));
            }
        };
        let (mut parts, body) = response.into_parts();
        let metadata = BodyMetadata {
            size: body.size_hint(),
            trailers: body.trailer_hint(),
        };
        let date = (self.config.auto_date && !parts.headers.contains_key(DATE)).then(http_date);
        let exchange = self.exchange.as_mut().expect("a response follows its request");
        exchange.control.select_final();
        let closing = Closing {
            requested: exchange.control.close_flag().get(),
            // Recovery keeps the transport open, so nothing is announced.
            stopping: self.control.stopping() && !self.control.recovering(),
        };
        // The service often drops the request body just before it returns. If
        // that costs the connection, the head has to say so.
        if exchange.body.take_if(|body| body.is_abandoned()).is_some() && self.core.receives_body() {
            self.core.abandon_body(self.link.buffered());
        }
        match self
            .core
            .respond(&mut parts, metadata, closing, date, self.link.spare())
        {
            Ok(bytes) => {
                self.link.queue(bytes);
                Ok(self.core.output.sends_body().then_some(body))
            }
            Err(error) => Err(self.fail(error)),
        }
    }

    /// Queues an informational response, if one is due. Each is written alone,
    /// so that its sender learns when it was.
    #[inline]
    pub(super) fn inform(&mut self, cx: &mut Context<'_>) -> Result<(), Stopped> {
        // Only the final response ends the time for these.
        if !self.core.awaits_response() || !self.link.written() {
            return Ok(());
        }
        let Some(exchange) = &mut self.exchange else {
            return Ok(());
        };
        if self.demanded && self.core.owes_permission() {
            match self.core.permit_body() {
                Ok(bytes) => self.link.queue(bytes),
                Err(error) => return Err(self.fail_body(error)),
            }
            return Ok(());
        }
        while let Some(response) = exchange.control.poll_command(cx) {
            match self.core.informational(response) {
                Ok(bytes) => {
                    self.link.queue(bytes);
                    self.in_flight = InFlight::Informational;
                    return Ok(());
                }
                Err(error) => exchange.control.complete(Err(error)),
            }
        }
        Ok(())
    }

    // Moving on.

    /// Looks at both messages once everything has been sent.
    pub(super) fn conclude(&mut self) -> Step<()> {
        let exchange = self.exchange.as_ref().expect("an exchange is concluded once");
        // The last frame of the request body may still wait to be taken.
        if !self.link.flushed() || exchange.body.is_some() {
            return Poll::Pending;
        }
        if exchange.control.close_flag().get() {
            self.core.close_after_exchange();
        }
        Poll::Ready(match self.core.outcome() {
            None => {
                if self.core.wants() == Want::Discard && !matches!(self.patience, Patience::Discard(_)) {
                    self.patience = Patience::Discard(after(Some(DISCARD)));
                }
                return Poll::Pending;
            }
            Some(Outcome::Reusable) => {
                self.span.outcome("reusable");
                self.core.start_next();
                self.exchange = None;
                self.patience = Patience::None;
                Ok(())
            }
            Some(Outcome::Handoff(kind)) => {
                self.span.outcome("handoff");
                Err(Box::new(Stop::HandOff(kind)))
            }
            Some(Outcome::Close) => {
                self.span.outcome("close");
                Err(self.finish(Ok(())))
            }
        })
    }

    // Ending.

    /// Takes the feeding end of the request body, if the application still has the
    /// other one.
    fn take_producer(&mut self) -> Option<IncomingProducer> {
        self.exchange.as_mut()?.body.take()
    }

    /// Ends the connection in good order after its last exchange.
    fn finish(&mut self, result: Result<(), Error>) -> Stopped {
        let at_boundary = self.core.received_all();
        if result.is_ok() && at_boundary && self.control.recovering() {
            Box::new(Stop::Settle {
                result: Ok(End::Recovered),
                cause: Cause::Ended,
            })
        } else {
            Box::new(Stop::Finish(Farewell {
                result,
                linger: !at_boundary,
                peer_closed: false,
            }))
        }
    }

    /// Answers a request that could not be received, and ends the connection.
    fn refuse(&mut self, failure: Failure) -> Stopped {
        let Failure { error, status } = failure;
        if self.config.auto_error_response
            && let Some(status) = status
        {
            let date = self.config.auto_date.then(http_date);
            if let Ok(bytes) = self.core.refuse(status, date) {
                self.link.queue(bytes);
                return Box::new(Stop::Finish(Farewell {
                    result: Err(error),
                    linger: true,
                    peer_closed: false,
                }));
            }
        }
        self.fail(error)
    }

    /// Fails the connection together with the request body.
    fn fail_body(&mut self, error: Error) -> Stopped {
        let Some(producer) = self.take_producer() else {
            return self.fail(error);
        };
        let (theirs, own) = error.split();
        producer.fail(theirs);
        self.fail(own)
    }

    /// What the caller gets, once no operation is left.
    pub(super) fn into_outcome(self, end: End) -> ConnectionOutcome<R, W> {
        outcome(self.link, end, self.exchange.map(|exchange| exchange.upgrade))
    }
}

impl<R, W, D> Role for Connection<'_, R, W, D>
where
    R: AsyncRead + 'static,
    W: AsyncWrite + 'static,
    D: IoBuf,
{
    type Reader = R;
    type Writer = W;
    type Data = D;

    const BODY_FAILED: &'static str = "response body failed";

    #[inline]
    fn control(&self) -> &ConnectionControl {
        self.control
    }

    #[inline]
    fn sending(&mut self) -> (&mut Link<R, W, D>, &mut Output) {
        (&mut self.link, &mut self.core.output)
    }

    #[inline]
    fn span(&self) -> &trace::Scope {
        &self.span
    }

    #[inline]
    fn in_exchange(&self) -> bool {
        self.exchange.is_some()
    }

    fn received(&mut self, reader: R, filled: Filled) -> Result<(), Stopped> {
        let error = match self.link.received(reader, filled) {
            Ok(Arrival::Data | Arrival::Nothing) => return Ok(()),
            Ok(Arrival::End) => None,
            Err(error) => Some(error),
        };
        self.core.end_of_input();
        if self.core.in_exchange() && self.core.receives_body() {
            return match error {
                Some(error) => Err(self.fail_body(error)),
                None => Ok(()),
            };
        }
        if self.core.in_exchange() && self.core.received_all() && !self.core.output.sent_all() {
            // The client left, and the response is not complete.
            if error.is_none() && self.config.half_close {
                return Ok(());
            }
            return Err(self.fail(
                error.unwrap_or_else(|| Error::new(ErrorKind::Closed, "client closed the connection during a request")),
            ));
        }
        self.input_error = error;
        Ok(())
    }

    fn wrote(&mut self, writer: W, result: io::Result<usize>, output: Outbound<D>) -> Result<(), Stopped> {
        self.wrote_last(writer, result, output)
            .map_err(|error| self.fail(error))
    }

    fn wrote_last(&mut self, writer: W, result: io::Result<usize>, output: Outbound<D>) -> Result<(), Error> {
        let result = match self.link.wrote(writer, result, output) {
            Ok(Progress::Partly) => return Ok(()),
            Ok(Progress::All) => Ok(()),
            Err(error) => Err(error),
        };
        if std::mem::replace(&mut self.in_flight, InFlight::Response) == InFlight::Informational
            && let Some(exchange) = &self.exchange
        {
            let (own, theirs) = match result {
                Ok(()) => (Ok(()), Ok(())),
                Err(error) => {
                    let (own, theirs) = error.split();
                    (Err(own), Err(theirs))
                }
            };
            exchange.control.complete(theirs);
            return own;
        }
        result
    }

    /// What arrived of a request body is passed on at once, so that the
    /// application finds it.
    fn collected(&mut self, _: &mut Context<'_>) -> Result<(), Stopped> {
        if self.receives_body() {
            self.feed(None)?;
        }
        Ok(())
    }

    fn attend(&mut self, cx: &mut Context<'_>) -> Result<bool, Stopped> {
        // What the application just did can ask for more of the body.
        let fed = self.receives_body() && self.feed(Some(cx))?;
        self.inform(cx)?;
        Ok(fed)
    }

    /// The application has to get the chance to finish before anything can tell
    /// that the client left.
    fn reception(&mut self, unsettled: bool) -> Result<Option<Reception<R>>, Stopped> {
        if self.link.receives() {
            return Ok(None);
        }
        let unread = self.link.unread();
        let head = self.link.size().head();
        let mut timeout = None;
        let (space, length) = match self.core.wants() {
            Want::Head if unread == 0 => (Space::Pool, head),
            Want::Head => (Space::Own, head),
            Want::Body { remaining } if self.demanded && !self.core.owes_permission() => {
                timeout = self.config.h1.body_progress_timeout;
                let body = self.exchange.as_ref().and_then(|exchange| exchange.body.as_ref());
                match body.and_then(|body| missing(body, &self.core, unread)) {
                    Some(missing) => (Space::Whole, missing),
                    None => (Space::Own, self.link.size().body(remaining)),
                }
            }
            Want::Discard => (Space::Own, self.link.size().body(None)),
            // Early, to notice a client that leaves while the application works.
            // Not during a write, which notices that by itself: the client
            // seldom sends more before it has the response, and a receive
            // that finds nothing costs the kernel an attempt and a wait.
            // The transport has to stay usable if it will be returned, which
            // rules out cancelling this.
            Want::Next if unread == 0 && !unsettled && self.link.can_write() && !self.control.recovering() => {
                (Space::Pool, head)
            }
            Want::Body { .. } | Want::Next | Want::Nothing => return Ok(None),
        };
        self.link
            .reception(space, length, timeout)
            .map_err(|error| self.outgrown(error))
    }

    #[inline]
    fn awaits_reception(&self) -> bool {
        false
    }

    #[inline]
    fn sends_body(&self) -> bool {
        true
    }

    #[inline]
    fn rest(&mut self, _: &mut Context<'_>) {}

    #[inline]
    fn deadline(&self) -> Option<Instant> {
        self.patience.deadline()
    }

    fn expired(&mut self, _: Instant) -> Result<(), Stopped> {
        match self.patience {
            Patience::None => Ok(()),
            Patience::Idle(_) => Err(self.finish(Ok(()))),
            Patience::Head(_) => Err(self.refuse(Failure {
                error: Error::new(ErrorKind::Timeout, "HTTP head deadline exceeded")
                    .with_detail(ErrorDetail::Timeout(TimeoutPhase::Head)),
                status: Some(StatusCode::REQUEST_TIMEOUT),
            })),
            Patience::Discard(_) => {
                self.core.give_up_discarding();
                self.patience = Patience::None;
                Ok(())
            }
        }
    }

    fn close(&mut self) {
        if let Some(producer) = self.take_producer() {
            producer.fail(Error::from(operation_canceled()));
        }
    }
}

thread_local! {
    /// Connections on one runtime thread share a formatted Date per second.
    static DATE_CACHE: RefCell<Option<(u64, HeaderValue)>> = const { RefCell::new(None) };
}

fn http_date() -> HeaderValue {
    let now = SystemTime::now();
    let second = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    DATE_CACHE.with_borrow_mut(|cache| match cache {
        Some((cached, value)) if *cached == second => value.clone(),
        _ => {
            let value =
                HeaderValue::from_str(&httpdate::fmt_http_date(now)).expect("HTTP date is a valid header value");
            *cache = Some((second, value.clone()));
            value
        }
    })
}
