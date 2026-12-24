//! What a client connection knows, and what it does next.
use super::Ended;
use crate::{
    Response,
    body::{
        Body,
        incoming::IncomingProducer,
        pipe::{ConsumerState, Producer},
    },
    client::{
        CloseReason, ExchangeOutcome, SendError, SubmitError,
        admission::{Job, Receiver},
        completion::CompletionGuard,
        conn::http1::config::Config,
        response::{ActiveUpload, Control, ResponseEvent, Wish},
    },
    connection::ConnectionControl,
    error::{Error, ErrorDetail, ErrorKind, TimeoutPhase},
    io::deadline::after,
    proto::h1::{
        self,
        core::{
            Output, ReceiveBody, Want,
            client::{Answer, Core, Permission, Prepared},
        },
        driver::{Cause, End, Farewell, Role, Step, Stop, Stopped, outcome},
        exchange::Outcome,
        feed::{Fed, arrived, feed_body, incoming, missing},
        link::{Arrival, Link, Progress, Reception, Space},
        transfer::{Filled, Outbound},
    },
    trace,
    upgrade::PendingUpgrade,
};
use http::Extensions;
use karmaio::{
    io::{AsyncRead, AsyncWrite},
    runtime::operation_canceled,
};
use std::{
    io,
    rc::Rc,
    task::{Context, Poll},
    time::{Duration, Instant},
};

/// How long a response may take to arrive after the peer closed its side during
/// the upload. A response sent before that is normally buffered already.
const REJECTION_GRACE: Duration = Duration::from_secs(1);

/// The receipt of an exchange, and what it will report if the connection ends
/// well.
pub(super) type Receipt = (CompletionGuard, ExchangeOutcome);

/// The state of a connection. It lives in one place and is changed there.
pub(super) struct Connection<'a, R, W, B: Body> {
    config: &'a Config,
    control: &'a ConnectionControl,
    core: Core,
    link: Link<R, W, B::Data>,
    /// Dropping this closes admission.
    requests: Option<Receiver<B>>,
    exchange: Option<Exchange<B>>,
    receipt: Option<Receipt>,
    /// Whether the exchange waits for bytes that have not arrived.
    hungry: bool,
    idle: Idle,
    exchanges: trace::Exchanges,
    span: trace::Scope,
}

/// A request that is being served.
struct Exchange<B> {
    /// Reports the response. `None` once the final one was handed over.
    response: Option<Producer<ResponseEvent, SendError<B>>>,
    /// Feeds the response body. `None` once nothing more can be delivered.
    incoming: Option<IncomingProducer>,
    reading: Reading,
    /// Why no more of the body will arrive, while the application still has to take
    /// what arrived before.
    failure: Option<Error>,
    upload: Upload,
    /// How long the final response head may take after the upload, and until when
    /// that is once the upload is over.
    head_timeout: Option<Duration>,
    head_deadline: Option<Instant>,
    /// Whether the peer got the head, without which it cannot answer.
    announced: bool,
    /// The body before it is sent and after. The application's resources live as
    /// long as the exchange does, the body before its extensions.
    body: Option<B>,
    _extensions: Extensions,
    /// Reports the end of the upload when dropped.
    active: Option<ActiveUpload>,
    control: Rc<Control>,
    upgrade: PendingUpgrade,
    attention: Attention,
}

/// How the application takes the response body.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Reading {
    /// It has not got anything yet. It may never want the body, or want it whole.
    Undecided,
    /// It got a piece, and most likely wants the next one too.
    InPieces,
}

/// Whether the application can wake the driver for an exchange.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Attention {
    /// It has just started, and nothing has looked at it.
    Due,
    Given,
}

/// How far the upload is.
enum Upload {
    /// The head goes first. The body waits for permission, from the time the
    /// head was sent for as long as configured.
    Held(Option<Instant>),
    Sending,
    Complete,
    /// The application stopped it, and a transmission has to settle.
    Stopping,
    /// The peer closed its side. A response it sent before is still welcome.
    Refused {
        error: Error,
        until: Option<Instant>,
    },
    /// It ended without the whole request, which costs the connection.
    Over(CloseReason),
}

/// How a connection without an exchange waits for the next one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Idle {
    /// An exchange has just ended. The application often sends its next request
    /// at once, so it gets a turn before the driver watches the peer.
    Fresh,
    /// Other tasks have their turn.
    Yielded,
    /// The driver watches the peer, which can close the connection.
    Settled,
}

impl<'a, R, W, B> Connection<'a, R, W, B>
where
    R: AsyncRead + 'static,
    W: AsyncWrite + 'static,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    pub(super) fn new(
        reader: R,
        writer: W,
        requests: Receiver<B>,
        config: &'a Config,
        control: &'a ConnectionControl,
    ) -> Self {
        Self {
            config,
            control,
            core: Core::new(&config.h1),
            link: Link::new(reader, writer, &config.h1, config.h1.max_read),
            requests: Some(requests),
            exchange: None,
            receipt: None,
            hungry: false,
            idle: Idle::Settled,
            exchanges: trace::Exchanges::default(),
            span: trace::Scope::default(),
        }
    }

    /// Whether no exchange is running.
    fn is_idle(&self) -> bool {
        self.exchange.is_none()
    }

    // Requests.

    /// Takes the next request.
    pub(super) fn admit(&mut self, cx: &mut Context<'_>) -> Step<()> {
        // A connection that has already closed never starts one, which goes back to
        // its sender. So the driver watches the peer first.
        if self.watches() && !self.link.receives() {
            return Poll::Pending;
        }
        loop {
            let requests = self.requests.as_mut().expect("admission is open between exchanges");
            let Job {
                request,
                response,
                upload,
                upgrade,
                completion,
            } = match requests.poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(Err(self.finish(true, false))),
                Poll::Ready(Some(job)) => job,
            };
            let Prepared {
                bytes,
                body,
                extensions,
            } = match self.core.start(request) {
                Ok(prepared) => prepared,
                Err(failure) => {
                    // Nothing was sent, so the connection is still idle.
                    let (request, error) = *failure;
                    let (receipt, error) = error.split();
                    completion.finish(Err(receipt));
                    response.fail(SendError::Submission(SubmitError::new(request, error)));
                    requests.reopen();
                    continue;
                }
            };
            if self.config.continue_wait.is_none() {
                self.core.permit();
            }
            self.link.queue(bytes);
            self.idle = Idle::Settled;
            self.span = self.exchanges.next();
            self.receipt = Some((completion, ExchangeOutcome::Closed(CloseReason::MessagePolicy)));
            let control = Rc::clone(upload.control());
            self.exchange = Some(Exchange {
                response: Some(response),
                incoming: None,
                reading: Reading::Undecided,
                failure: None,
                upload: match self.core.permission() {
                    Permission::Awaited => Upload::Held(None),
                    _ => Upload::Sending,
                },
                head_timeout: self.config.h1.head_timeout,
                head_deadline: None,
                announced: false,
                body: Some(body),
                _extensions: extensions,
                active: Some(upload),
                control,
                upgrade,
                attention: Attention::Due,
            });
            return Poll::Ready(Ok(()));
        }
    }

    /// Whether an idle connection watches its peer. A transport that will be
    /// returned is left alone, because cancelling a receive could make it unusable.
    fn watches(&self) -> bool {
        self.idle == Idle::Settled && !self.control.recovering()
    }

    /// Is ready when it is known whether the request body will be sent.
    pub(super) fn starts_upload(&mut self) -> Step<bool> {
        let exchange = self.exchange.as_mut().expect("a request was admitted");
        if let Upload::Held(_) = exchange.upload {
            match self.core.permission() {
                Permission::Awaited => return Poll::Pending,
                Permission::Refused => exchange.end_upload(Upload::Over(CloseReason::UploadRejected)),
                Permission::NotNeeded | Permission::Granted => exchange.upload = Upload::Sending,
            }
        }
        // A body that is not part of the message only waits for the end.
        Poll::Ready(Ok(self.uploads() && self.core.output.sends_body()))
    }

    /// Whether the request body may still produce.
    fn uploads(&self) -> bool {
        matches!(&self.exchange, Some(exchange) if matches!(exchange.upload, Upload::Sending))
    }

    /// Takes the request body to send it.
    pub(super) fn take_body(&mut self) -> B {
        let exchange = self.exchange.as_mut().expect("an upload belongs to an exchange");
        exchange.body.take().expect("a body is sent once")
    }

    /// Keeps the request body until its exchange is over.
    pub(super) fn keep_body(&mut self, body: Option<B>) {
        if let Some(exchange) = &mut self.exchange {
            exchange.body = body;
        }
    }

    /// Stops the upload for the application. The response can still arrive, if the
    /// peer knows of the request.
    fn stop_upload(&mut self) -> Result<(), Stopped> {
        let writes = self.link.writes();
        let exchange = self.exchange.as_mut().expect("an upload belongs to an exchange");
        if writes {
            exchange.upload = Upload::Stopping;
            self.link.cancel_write();
        } else if exchange.announced {
            exchange.end_upload(Upload::Over(CloseReason::UploadAbort));
        } else {
            return Err(self.fail(Error::new(
                ErrorKind::Canceled,
                "upload aborted before the request head was sent",
            )));
        }
        self.link.stop_body();
        Ok(())
    }

    // Responses.

    /// Looks after the response, and after what the application wants to become of
    /// its request. Returns whether the application got something.
    fn respond(&mut self, cx: &mut Context<'_>) -> Result<bool, Stopped> {
        self.hungry = false;
        let Some(exchange) = &mut self.exchange else {
            return Ok(false);
        };
        exchange.attention = Attention::Given;
        match exchange.control.poll_wish(cx) {
            Wish::Finish => {}
            Wish::StopUpload if matches!(exchange.upload, Upload::Held(_) | Upload::Sending) => self.stop_upload()?,
            Wish::StopUpload => {}
            Wish::Abandon => return Err(self.fail(abandoned())),
        }
        let observed = self.observe(cx)?;
        Ok(self.feed(cx)? || observed)
    }

    /// Looks for response heads and reports them, one at a time.
    fn observe(&mut self, cx: &mut Context<'_>) -> Result<bool, Stopped> {
        let Some(exchange) = &mut self.exchange else {
            return Ok(false);
        };
        let Some(response) = &mut exchange.response else {
            return Ok(false);
        };
        match response.poll_consumer(Some(cx)) {
            ConsumerState::Offered => return Ok(false),
            ConsumerState::Gone => return Err(self.fail(abandoned())),
            ConsumerState::Idle | ConsumerState::Waiting => {}
        }
        let Some(buffer) = self.link.buffered() else {
            return Ok(false);
        };
        let config = &self.config.h1;
        let head = match self.core.poll_head(buffer) {
            Ok(Some(Answer::Final(head, mode))) => {
                // Dropping the body ends an upload that is still going on, so the
                // driver has to hear of that. After it, a body that is all here
                // leaves nothing to do.
                let body = match exchange.upload {
                    Upload::Complete => arrived(mode, &mut self.core, buffer),
                    _ => Ok(incoming(mode)),
                };
                body.map(|(producer, body)| {
                    exchange.incoming = producer;
                    head.map(|()| body.with_drain_config(config.drain))
                })
            }
            Ok(Some(Answer::Informational(head))) => {
                response.deliver(ResponseEvent::Informational(with_tls_info(head, config)));
                return Ok(true);
            }
            Ok(None) => {
                self.hungry = true;
                return Ok(false);
            }
            Err(error) => Err(error),
        };
        match head {
            Ok(head) => {
                let response = exchange.response.take().expect("matched above");
                response.complete(ResponseEvent::Final(with_tls_info(head, config)));
                Ok(true)
            }
            Err(error) => Err(self.fail_receiving(error)),
        }
    }

    /// Gives the application what it asked for of the response body.
    fn feed(&mut self, cx: &mut Context<'_>) -> Result<bool, Stopped> {
        let Some(exchange) = &mut self.exchange else {
            return Ok(false);
        };
        if let Some(incoming) = &mut exchange.incoming
            && let Some(failure) = exchange.failure.take()
        {
            // What arrived before goes first.
            if incoming.poll_consumer(Some(cx)) == ConsumerState::Offered {
                exchange.failure = Some(failure);
                return Ok(false);
            }
            return Err(self.fail_receiving(failure));
        }
        match feed_body(&mut exchange.incoming, &mut self.core, self.link.buffered(), Some(cx)) {
            Fed::Nothing => Ok(false),
            Fed::Something => {
                exchange.reading = Reading::InPieces;
                Ok(true)
            }
            Fed::Hungry => {
                self.hungry = true;
                Ok(false)
            }
            Fed::Abandoned => Err(self.abandon_body()),
            Fed::Failed(error) => Err(self.fail_receiving(error)),
        }
    }

    // Receiving.

    /// Whether to receive the next piece of a body while the application works on
    /// the last one. It is never more than one: what waits in the buffer has to be
    /// taken first.
    fn reads_ahead(&self) -> bool {
        self.link.unread() == 0
            && matches!(&self.exchange, Some(exchange) if exchange.reading == Reading::InPieces && exchange.incoming.is_some())
    }

    /// Adjusts the receive that is in flight to an application that wants more of
    /// the body, or may want it later.
    fn attend_receive(&mut self) {
        let Some(incoming) = self.exchange.as_ref().and_then(|exchange| exchange.incoming.as_ref()) else {
            return;
        };
        match self.config.h1.body_progress_timeout {
            // The receive wakes the driver, and nothing can be done before.
            None => incoming.anticipate(),
            // The time starts when the application begins to wait.
            timeout if self.hungry => self.link.limit_read(timeout),
            Some(_) => {}
        }
    }

    /// Whether the peer may have something to answer. It has nothing while the
    /// head is being written alone, and a receive that finds nothing costs the
    /// kernel an attempt and a wait. A payload that goes with the head can take
    /// long, and the peer can object to it before it has all of it.
    fn can_be_answered(&self) -> bool {
        self.link.can_write() || matches!(&self.exchange, Some(exchange) if exchange.announced) || self.link.has_lent()
    }

    // Moving on.

    /// Looks at both messages once the request body produces nothing more.
    pub(super) fn conclude(&mut self) -> Step<()> {
        if !self.link.can_write() {
            return Poll::Pending;
        }
        let exchange = self.exchange.as_mut().expect("an exchange is concluded once");
        if matches!(exchange.upload, Upload::Sending) && self.core.output.sent_all() && self.link.flushed() {
            exchange.control.upload_complete.set(true);
            exchange.end_upload(Upload::Complete);
        }
        // The last frame of the response body may still wait to be taken.
        let delivered = exchange.response.is_none() && exchange.incoming.is_none();
        let Some(outcome) = self.core.outcome().filter(|_| delivered) else {
            return Poll::Pending;
        };
        Poll::Ready(match (&exchange.upload, outcome) {
            (Upload::Held(_) | Upload::Sending | Upload::Stopping, _) => return Poll::Pending,
            (&Upload::Over(reason), _) => Err(self.retire(reason, false)),
            (Upload::Refused { .. }, _) => Err(self.retire(CloseReason::UploadRejected, true)),
            (Upload::Complete, Outcome::Close) => Err(self.retire(CloseReason::MessagePolicy, false)),
            (Upload::Complete, Outcome::Handoff(kind)) => {
                self.span.outcome("handoff");
                self.requests = None;
                self.report(ExchangeOutcome::Upgraded(kind));
                Err(Box::new(Stop::HandOff(kind)))
            }
            (Upload::Complete, Outcome::Reusable) => self.reuse(),
        })
    }

    /// Prepares for the next request, unless there will be none.
    fn reuse(&mut self) -> Result<(), Stopped> {
        // No other request was sent, so what is here belongs to no response.
        if self.link.unread() > 0 {
            return Err(self.fail(unsolicited()));
        }
        self.core.start_next();
        self.hungry = false;
        if self.requests.as_mut().is_some_and(Receiver::release) {
            self.span.outcome("reusable");
            self.exchange = None;
            self.idle = Idle::Fresh;
            if let Some((completion, _)) = self.receipt.take() {
                completion.finish(Ok(ExchangeOutcome::Reusable));
            }
            Ok(())
        } else if self.control.stopping() {
            Err(self.retire(CloseReason::Shutdown, false))
        } else {
            Err(self.retire(CloseReason::ApplicationClosure, false))
        }
    }

    /// Ends the connection in good order after its last exchange.
    fn retire(&mut self, reason: CloseReason, peer_closed: bool) -> Stopped {
        self.span.outcome("close");
        self.exchange = None;
        self.report(ExchangeOutcome::Closed(reason));
        // After these the transport is not at the boundary of a message.
        let unfinished = matches!(
            reason,
            CloseReason::BodyAbandonment | CloseReason::UploadAbort | CloseReason::UploadRejected
        );
        self.finish(!unfinished, peer_closed)
    }

    fn report(&mut self, outcome: ExchangeOutcome) {
        if let Some((_, reported)) = &mut self.receipt {
            *reported = outcome;
        }
    }

    /// Until when a body waits for the permission to be sent.
    fn permission_deadline(&self) -> Option<Instant> {
        match self.exchange.as_ref()?.upload {
            Upload::Held(until) => until,
            _ => None,
        }
    }

    /// Until when the final response head may take.
    fn answer_deadline(&self) -> Option<Instant> {
        let exchange = self.exchange.as_ref().filter(|_| self.core.awaits_answer())?;
        let grace = match exchange.upload {
            Upload::Refused { until, .. } => until,
            _ => None,
        };
        earliest([exchange.head_deadline, grace])
    }

    // Ending.

    /// Shuts the connection down, or returns the transport as it is if that was
    /// asked for and `at_boundary` allows it.
    fn finish(&mut self, at_boundary: bool, peer_closed: bool) -> Stopped {
        // Settle admission first, so that nobody waits for a connection that ends.
        self.requests = None;
        Box::new(if at_boundary && self.control.recovering() {
            Stop::Settle {
                result: Ok(End::Recovered),
                cause: Cause::Ended,
            }
        } else {
            Stop::Finish(Farewell {
                result: Ok(()),
                linger: false,
                peer_closed,
            })
        })
    }

    /// Ends the connection because the application dropped the response body.
    fn abandon_body(&mut self) -> Stopped {
        self.core.abandon_body();
        self.link.give_up_output();
        self.link.cancel_write();
        let peer_closed = matches!(&self.exchange, Some(exchange) if matches!(exchange.upload, Upload::Refused { .. }));
        self.span.outcome("close");
        self.report(ExchangeOutcome::Closed(CloseReason::BodyAbandonment));
        self.finish(false, peer_closed)
    }

    /// Fails the exchange for a response that cannot be received. If the peer had
    /// closed its side before, that explains more.
    fn fail_receiving(&mut self, error: Error) -> Stopped {
        let Some(exchange) = &mut self.exchange else {
            return self.fail(error);
        };
        if matches!(exchange.upload, Upload::Refused { .. })
            && let Upload::Refused { error: first, .. } =
                std::mem::replace(&mut exchange.upload, Upload::Over(CloseReason::UploadRejected))
        {
            return self.fail(first);
        }
        match exchange.incoming.take() {
            Some(incoming) => {
                let (theirs, own) = error.split();
                incoming.fail(theirs);
                self.fail(own)
            }
            None => self.fail(error),
        }
    }

    /// What the caller gets, once no operation is left. An exchange that failed is
    /// reported to its sender here.
    pub(super) fn into_outcome(self, result: Result<End, Error>) -> (Ended<R, W>, Option<Receipt>) {
        let end = match result {
            Ok(end) => end,
            Err(error) => {
                let response = self.exchange.and_then(|exchange| exchange.response);
                let error = match response {
                    Some(response) => {
                        let (own, theirs) = error.split();
                        response.fail(SendError::Exchange(theirs));
                        own
                    }
                    None => error,
                };
                return (Err(error), self.receipt);
            }
        };
        let outcome = outcome(self.link, end, self.exchange.map(|exchange| exchange.upgrade));
        (Ok(outcome), self.receipt)
    }
}

impl<R, W, B> Role for Connection<'_, R, W, B>
where
    R: AsyncRead + 'static,
    W: AsyncWrite + 'static,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    type Reader = R;
    type Writer = W;
    type Data = B::Data;

    const BODY_FAILED: &'static str = "request body failed";

    #[inline]
    fn control(&self) -> &ConnectionControl {
        self.control
    }

    #[inline]
    fn sending(&mut self) -> (&mut Link<R, W, B::Data>, &mut Output) {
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
        // What arrived has to be looked at before more is asked for: the next
        // receive takes the buffer along.
        self.hungry = false;
        let error = match self.link.received(reader, filled) {
            Ok(Arrival::Data) if self.is_idle() => return Err(self.fail(unsolicited())),
            Ok(Arrival::Data | Arrival::Nothing) => return Ok(()),
            Ok(Arrival::End) => None,
            Err(error) => Some(error),
        };
        self.core.end_of_input();
        match (error, self.is_idle()) {
            (Some(error), false) => match &mut self.exchange {
                Some(Exchange {
                    incoming: Some(incoming),
                    failure,
                    ..
                }) if incoming.is_offering() => {
                    *failure = Some(error);
                    Ok(())
                }
                _ => Err(self.fail_receiving(error)),
            },
            (Some(error), true) => Err(self.fail(error)),
            (None, true) => Err(self.finish(false, false)),
            // The next look at the input tells what this means.
            (None, false) => Ok(()),
        }
    }

    fn wrote(&mut self, writer: W, result: io::Result<usize>, output: Outbound<B::Data>) -> Result<(), Stopped> {
        let result = self.link.wrote(writer, result, output);
        let Some(exchange) = &mut self.exchange else {
            return Ok(());
        };
        exchange.announced |= matches!(result, Ok(Progress::All));
        match (result, &mut exchange.upload) {
            (Ok(Progress::Partly), _) => {}
            (Ok(Progress::All), Upload::Held(until @ None)) => *until = after(self.config.continue_wait),
            (Ok(Progress::All), Upload::Stopping) => {
                exchange.end_upload(Upload::Over(CloseReason::UploadAbort));
            }
            (Ok(Progress::All), _) => {}
            // A peer that rejects a request often responds and closes without
            // reading the rest of it. Prefer that response to this failure.
            (Err(error), _) if is_peer_closure(&error) => {
                let until = after(self.core.awaits_answer().then_some(REJECTION_GRACE));
                exchange.end_upload(Upload::Refused { error, until });
                self.link.stop_body();
            }
            (Err(error), Upload::Stopping) if error.is_canceled() => {
                exchange.end_upload(Upload::Over(CloseReason::UploadAbort));
            }
            (Err(error), _) => return Err(self.fail(error)),
        }
        Ok(())
    }

    fn wrote_last(&mut self, writer: W, result: io::Result<usize>, output: Outbound<B::Data>) -> Result<(), Error> {
        let result = self.link.wrote(writer, result, output);
        // Only an upload that nobody wants any more can have a rest.
        self.link.give_up_output();
        match result {
            // It was cancelled, or the peer took no more of it.
            Err(error) if !error.is_canceled() && !is_peer_closure(&error) => Err(error),
            Ok(_) | Err(_) => Ok(()),
        }
    }

    fn collected(&mut self, cx: &mut Context<'_>) -> Result<(), Stopped> {
        self.respond(cx).map(drop)
    }

    fn attend(&mut self, cx: &mut Context<'_>) -> Result<bool, Stopped> {
        // The step can have started an exchange that nothing has looked at yet.
        // The application could not reach the driver before.
        match &self.exchange {
            Some(exchange) if exchange.attention == Attention::Due => self.respond(cx),
            _ => Ok(false),
        }
    }

    fn reception(&mut self, _: bool) -> Result<Option<Reception<R>>, Stopped> {
        if self.link.receives() {
            self.attend_receive();
            return Ok(None);
        }
        if self.idle == Idle::Yielded {
            self.idle = Idle::Settled;
        }
        let head = self.link.size().head();
        let mut timeout = None;
        let (space, length) = match self.core.wants() {
            // One receive spans the idle wait and the start of the next response, so
            // no input is lost and reuse cancels nothing.
            Want::Head if self.is_idle() && self.watches() => {
                self.link.release_unsuitable(head);
                (Space::Pool, head)
            }
            Want::Head if self.hungry && self.can_be_answered() => match self.link.unread() {
                0 => (Space::Pool, head),
                _ => (Space::Own, head),
            },
            Want::Body { remaining } if self.hungry || self.reads_ahead() => {
                // Nobody waits for a piece that is received ahead.
                timeout = self.config.h1.body_progress_timeout.filter(|_| self.hungry);
                let body = self.exchange.as_ref().and_then(|exchange| exchange.incoming.as_ref());
                match body.and_then(|body| missing(body, &self.core, self.link.unread())) {
                    Some(missing) => (Space::Whole, missing),
                    None => (Space::Piece, self.link.size().body(remaining)),
                }
            }
            _ => return Ok(None),
        };
        let reception = self
            .link
            .reception(space, length, timeout)
            .map_err(|error| self.fail_receiving(error))?;
        self.attend_receive();
        Ok(reception)
    }

    /// A connection that has closed never starts a request, so an idle one has to
    /// watch its peer first.
    #[inline]
    fn awaits_reception(&self) -> bool {
        self.is_idle()
    }

    #[inline]
    fn sends_body(&self) -> bool {
        self.uploads()
    }

    #[inline]
    fn rest(&mut self, cx: &mut Context<'_>) {
        if self.idle == Idle::Fresh {
            self.idle = Idle::Yielded;
            cx.waker().wake_by_ref();
        }
    }

    fn deadline(&self) -> Option<Instant> {
        earliest([self.permission_deadline(), self.answer_deadline()])
    }

    fn expired(&mut self, deadline: Instant) -> Result<(), Stopped> {
        if self.permission_deadline() == Some(deadline) {
            // The peer had its time to object.
            self.core.permit();
            return Ok(());
        }
        Err(self.fail_receiving(
            Error::new(ErrorKind::Timeout, "HTTP head deadline exceeded")
                .with_detail(ErrorDetail::Timeout(TimeoutPhase::Head)),
        ))
    }

    fn close(&mut self) {
        self.requests = None;
        if let Some(incoming) = self.exchange.as_mut().and_then(|exchange| exchange.incoming.take()) {
            incoming.fail(Error::from(operation_canceled()));
        }
    }
}

impl<B> Exchange<B> {
    /// Tells the application that the upload is over, however it ended.
    fn end_upload(&mut self, end: Upload) {
        self.upload = end;
        if self.active.take().is_some() {
            self.head_deadline = after(self.head_timeout);
        }
    }
}

fn earliest(deadlines: [Option<Instant>; 2]) -> Option<Instant> {
    deadlines.into_iter().flatten().min()
}

fn abandoned() -> Error {
    Error::new(ErrorKind::Canceled, "response observation abandoned")
}

#[cfg_attr(not(feature = "tls"), allow(unused_mut, unused_variables))]
fn with_tls_info<T>(mut head: Response<T>, config: &h1::config::Config) -> Response<T> {
    #[cfg(feature = "tls")]
    if let Some(info) = &config.tls_info {
        head.extensions_mut().insert(info.clone());
    }
    head
}

fn unsolicited() -> Error {
    Error::new(ErrorKind::InvalidMessage, "unsolicited data on an idle HTTP connection")
}

/// Whether a send failed because the peer no longer receives, which does not
/// rule out a response that it sent before.
fn is_peer_closure(error: &Error) -> bool {
    use std::io::ErrorKind::{BrokenPipe, ConnectionAborted, ConnectionReset};
    error.kind() == ErrorKind::Io
        && std::error::Error::source(error)
            .and_then(|source| source.downcast_ref::<std::io::Error>())
            .is_some_and(|source| matches!(source.kind(), BrokenPipe | ConnectionAborted | ConnectionReset))
}
