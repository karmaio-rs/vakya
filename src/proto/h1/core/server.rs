//! What a server connection is doing, and what may happen next.
//!
//! What the pair of both message directions means is decided only in
//! [`Core::outcome`].
use super::{
    super::{
        BodyMode, Expectation,
        config::Config,
        decode::{BodyDecoder, DecodeLimits, DecodeOutcome},
        encode::{BodyEncoder, BodyMetadata, EncodeConfig, prepare_response_head},
        exchange::{ExchangePolicy, Outcome},
        head::{HeadError, HeadParser, RequestRole},
    },
    Event, NO_BODY, Output, Peer, ReceiveBody, Want, body_event,
};
use crate::{
    error::{Error, ErrorDetail, ErrorKind, LimitKind},
    io::recv::RecvBuffer,
};
use http::{HeaderValue, Method, Request, Response, StatusCode, Version, header::CONNECTION, response};

/// The protocol state of one server connection, changed in place from request
/// to request.
pub(in crate::proto::h1) struct Core {
    limits: Limits,
    parser: HeadParser<RequestRole>,
    peer: Peer,
    input: Input,
    pub(in crate::proto::h1) output: Output,
    expect: Expect,
    /// `Some` from a request head until the next exchange starts.
    policy: Option<ExchangePolicy>,
    /// The version of the current request, which its responses use as well.
    version: Version,
}

/// The settings that the core needs, copied from the connection's.
#[derive(Clone, Copy)]
struct Limits {
    decode: DecodeLimits,
    encode: EncodeConfig,
    informational: usize,
    unread_body: u64,
}

/// What we are receiving.
#[derive(Debug)]
enum Input {
    /// The next head, or nothing yet.
    Head,
    /// A body that the application may read.
    Body(BodyDecoder),
    /// A body that nobody wants, read only to reach the next request. `left` is
    /// how many more bytes that is worth.
    Discard { decoder: BodyDecoder, left: u64 },
    /// The message was received to its end.
    Done,
    /// The rest of the message will not be read. The connection cannot be reused.
    GivenUp,
}

/// The state of `Expect: 100-continue`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Expect {
    /// Nobody waits for a permission.
    Settled,
    /// The client asked for permission to send its body, and has neither got it
    /// nor started to send.
    Waiting,
}

/// What is known about the next request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::proto::h1) enum Head {
    /// More input is needed.
    Incomplete,
    /// The request was filled in, and has this body.
    Received(BodyMode),
    /// The client closed the connection where a request could have started.
    Closed,
}

/// Input that ends the connection, with the status that answers it.
#[derive(Debug)]
pub(in crate::proto::h1) struct Failure {
    pub(in crate::proto::h1) error: Error,
    pub(in crate::proto::h1) status: Option<StatusCode>,
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self { error, status: None }
    }
}

impl From<HeadError> for Failure {
    fn from(error: HeadError) -> Self {
        let status = match error {
            HeadError::Limit(_) => StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
            _ => StatusCode::BAD_REQUEST,
        };
        Self {
            error: error.into(),
            status: Some(status),
        }
    }
}

/// Why the connection would not outlive a response.
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::proto::h1) struct Closing {
    /// The service asked for it.
    pub(in crate::proto::h1) requested: bool,
    /// The connection is shutting down.
    pub(in crate::proto::h1) stopping: bool,
}

/// How far the rest of an unwanted body could be skipped.
enum Skipped {
    /// The buffer is at the next message.
    ToEnd,
    /// More input is needed.
    Partly {
        consumed: u64,
    },
    Malformed,
}

/// Skips what has arrived of a body.
fn skip(decoder: &mut BodyDecoder, buffer: &mut RecvBuffer) -> Skipped {
    let mut total = 0;
    loop {
        if decoder.is_complete() {
            return Skipped::ToEnd;
        }
        let (consumed, more) = match decoder.decode(buffer.bytes(), false) {
            Ok(DecodeOutcome::NeedMore { consumed }) => (consumed, false),
            Ok(
                DecodeOutcome::Data { consumed, .. }
                | DecodeOutcome::Trailers { consumed, .. }
                | DecodeOutcome::End { consumed },
            ) => (consumed, true),
            Err(_) => return Skipped::Malformed,
        };
        if buffer.consume(consumed).is_err() {
            return Skipped::Malformed;
        }
        buffer.release_if_empty();
        total += consumed as u64;
        if !more {
            return Skipped::Partly { consumed: total };
        }
    }
}

impl ReceiveBody for Core {
    #[inline]
    fn receives_body(&self) -> bool {
        matches!(self.input, Input::Body(_))
    }

    #[inline]
    fn wants(&self) -> Want {
        match &self.input {
            _ if self.peer == Peer::Closed => Want::Nothing,
            Input::Head => Want::Head,
            Input::Body(decoder) => Want::Body {
                remaining: decoder.remaining(),
            },
            Input::Discard { .. } => Want::Discard,
            // Bytes after a transfer belong to its new owner.
            Input::Done if self.offers_transfer() => Want::Nothing,
            Input::Done => Want::Next,
            Input::GivenUp => Want::Nothing,
        }
    }

    fn poll_event(&mut self, buffer: &mut RecvBuffer) -> Result<Option<Event>, Error> {
        match &mut self.input {
            Input::Body(_) => {
                let event = self.poll_body(buffer);
                if event.is_err() {
                    self.input = Input::GivenUp;
                }
                event
            }
            Input::Discard { .. } => {
                self.discard(buffer);
                Ok(None)
            }
            Input::Head | Input::Done | Input::GivenUp => Ok(None),
        }
    }
}

impl Core {
    pub(in crate::proto::h1) fn new(config: &Config, unread_body_limit: u64) -> Self {
        Self {
            limits: Limits {
                decode: config.decode,
                encode: config.encode,
                informational: config.max_informational,
                unread_body: unread_body_limit,
            },
            parser: HeadParser::request(config.head).with_preserved_header_case(config.preserve_header_case),
            peer: Peer::Open,
            input: Input::Head,
            output: Output::Waiting,
            expect: Expect::Settled,
            policy: None,
            version: Version::HTTP_11,
        }
    }

    // Receiving.

    /// Looks for the next request in received bytes, and fills in all of
    /// `request` but its body. Call this only between exchanges.
    pub(in crate::proto::h1) fn poll_head<B>(
        &mut self,
        buffer: &mut RecvBuffer,
        request: &mut Request<B>,
    ) -> Result<Head, Failure> {
        debug_assert!(matches!(self.input, Input::Head));
        let head = self.receive_head(buffer, request);
        if head.is_err() {
            self.input = Input::GivenUp;
        }
        head
    }

    fn receive_head<B>(&mut self, buffer: &mut RecvBuffer, request: &mut Request<B>) -> Result<Head, Failure> {
        let Some(length) = self.parser.head_len(buffer.bytes())? else {
            return match self.peer {
                Peer::Open => Ok(Head::Incomplete),
                Peer::Closed if buffer.is_empty() => Ok(Head::Closed),
                Peer::Closed => {
                    Err(Error::new(ErrorKind::InvalidMessage, "connection ended inside a request head").into())
                }
            };
        };
        let input = buffer.take_shared_prefix(length)?;
        let semantics = self.parser.parse_request(input, request)?;
        self.policy = Some(ExchangePolicy::new(
            request.method(),
            request.headers(),
            &semantics,
            self.limits.informational,
        ));
        self.version = request.version();
        let decoder = BodyDecoder::with_limits(semantics.body, self.limits.decode);
        self.input = if decoder.is_complete() {
            Input::Done
        } else {
            // Expectations of older versions have no meaning (RFC 9110, section 10.1.1).
            if semantics.expectation == Expectation::Continue && self.version == Version::HTTP_11 {
                self.expect = Expect::Waiting;
            }
            Input::Body(decoder)
        };
        Ok(Head::Received(semantics.body))
    }

    fn poll_body(&mut self, buffer: &mut RecvBuffer) -> Result<Option<Event>, Error> {
        let Input::Body(decoder) = &mut self.input else {
            return Ok(None);
        };
        if !buffer.is_empty() {
            self.expect = Expect::Settled;
        }
        let event = body_event(decoder, self.peer, buffer)?;
        buffer.release_if_empty();
        if decoder.is_complete() {
            self.input = Input::Done;
        }
        Ok(event)
    }

    fn discard(&mut self, buffer: &mut RecvBuffer) {
        let Input::Discard { decoder, left } = &mut self.input else {
            return;
        };
        match skip(decoder, buffer) {
            Skipped::ToEnd => self.input = Input::Done,
            Skipped::Partly { consumed } if consumed <= *left && self.peer == Peer::Open => *left -= consumed,
            Skipped::Partly { .. } | Skipped::Malformed => self.input = Input::GivenUp,
        }
    }

    /// The client closed its sending side, or reading failed. What that means is
    /// told by the next look at the input.
    #[inline]
    pub(in crate::proto::h1) fn end_of_input(&mut self) {
        self.peer = Peer::Closed;
        // Whatever arrived was looked at, so the rest never comes.
        self.give_up_discarding();
    }

    /// The application dropped the request body. `buffer` is `None` while a read
    /// has it, and then nothing has arrived that was not looked at.
    ///
    /// A malformed body that nobody reads fails nothing: the response is still
    /// sent, and the connection closes after it.
    pub(in crate::proto::h1) fn abandon_body(&mut self, buffer: Option<&mut RecvBuffer>) {
        let Input::Body(mut decoder) = std::mem::replace(&mut self.input, Input::GivenUp) else {
            unreachable!("only a body that is being received can be abandoned");
        };
        match buffer.map(|buffer| skip(&mut decoder, buffer)) {
            Some(Skipped::ToEnd) => {
                self.input = Input::Done;
                self.expect = Expect::Settled;
                return;
            }
            Some(Skipped::Malformed) => return,
            Some(Skipped::Partly { consumed }) if consumed > 0 => self.expect = Expect::Settled,
            Some(Skipped::Partly { .. }) | None => {}
        }
        let limit = self.limits.unread_body;
        // A client that waits for permission may skip its body after a final
        // response. What it sends then could be the body or the next request.
        let worth_reading = self.expect == Expect::Settled
            && self.peer == Peer::Open
            && limit > 0
            && decoder.remaining().is_none_or(|remaining| remaining <= limit);
        if worth_reading {
            self.input = Input::Discard { decoder, left: limit };
        }
    }

    /// Stops waiting for the rest of an unwanted body.
    #[inline]
    pub(in crate::proto::h1) fn give_up_discarding(&mut self) {
        if matches!(self.input, Input::Discard { .. }) {
            self.input = Input::GivenUp;
        }
    }

    /// Whether the request was received to its end, which leaves the connection
    /// at a message boundary.
    #[inline]
    pub(in crate::proto::h1) fn received_all(&self) -> bool {
        matches!(self.input, Input::Head | Input::Done)
    }

    /// Whether the client waits for a `100 Continue` that can still be sent.
    #[inline]
    pub(in crate::proto::h1) fn owes_permission(&self) -> bool {
        self.expect == Expect::Waiting && matches!(self.output, Output::Waiting)
    }

    // Sending.

    /// Encodes an informational response.
    pub(in crate::proto::h1) fn informational(&mut self, response: Response<()>) -> Result<Vec<u8>, Error> {
        debug_assert!(matches!(self.output, Output::Waiting));
        if self.version != Version::HTTP_11 {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "informational responses require HTTP/1.1",
            ));
        }
        let policy = self.policy.as_mut().expect("a response follows its request");
        if policy.informational_left == 0 {
            return Err(Error::new(ErrorKind::Limit, "too many informational responses")
                .with_detail(ErrorDetail::OutgoingLimit(LimitKind::InformationalResponses)));
        }
        let (mut parts, ()) = response.into_parts();
        let (bytes, _) = prepare_response_head(
            &mut parts,
            self.version,
            None,
            NO_BODY,
            &Method::GET,
            self.limits.encode,
            Vec::new(),
        )?;
        policy.informational_left -= 1;
        Ok(bytes)
    }

    /// Encodes the `100 Continue` that the client waits for.
    pub(in crate::proto::h1) fn permit_body(&mut self) -> Result<Vec<u8>, Error> {
        debug_assert!(self.owes_permission());
        let mut response = Response::new(());
        *response.status_mut() = StatusCode::CONTINUE;
        let bytes = self.informational(response)?;
        self.expect = Expect::Settled;
        Ok(bytes)
    }

    /// Encodes the final head into an empty buffer. It fails before any byte is
    /// returned, so a response that cannot be framed never reaches the wire.
    ///
    /// Afterwards [`Output::sends_body`] tells whether a body follows.
    pub(in crate::proto::h1) fn respond(
        &mut self,
        response: &mut response::Parts,
        metadata: BodyMetadata,
        closing: Closing,
        date: Option<HeaderValue>,
        buffer: Vec<u8>,
    ) -> Result<Vec<u8>, Error> {
        debug_assert!(matches!(self.output, Output::Waiting));
        let policy = self.policy.as_mut().expect("a response follows its request");
        if response.status.is_informational() && response.status != StatusCode::SWITCHING_PROTOCOLS {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "informational responses and transport handoff require their dedicated APIs",
            ));
        }
        // A transferred transport outlives this HTTP connection, so the request's
        // persistence and a graceful shutdown do not apply to it.
        let transfers = response.status == StatusCode::SWITCHING_PROTOCOLS
            || (policy.method() == Method::CONNECT && response.status.is_success());
        let unfinished = matches!(self.input, Input::GivenUp);
        let close = closing.requested || unfinished;
        if close || (!transfers && (closing.stopping || policy.closing())) {
            response.headers.append(CONNECTION, HeaderValue::from_static("close"));
        }
        let (bytes, semantics) = prepare_response_head(
            response,
            // The connection's protocol decides the version. A forwarded response
            // still carries that of the connection it was received on.
            self.version,
            date,
            metadata,
            policy.method(),
            self.limits.encode,
            buffer,
        )?;
        if semantics.upgrade.is_some() && (close || matches!(self.input, Input::Discard { .. })) {
            return Err(Error::new(
                ErrorKind::Upgrade,
                "closing exchange cannot transfer transport ownership",
            ));
        }
        policy.sent_response(&semantics, &response.headers)?;
        crate::trace::response_head(response.status.as_u16());
        self.output = match semantics.body {
            // Metadata of a HEAD or 304 response describes a representation, not
            // a body to produce.
            BodyMode::None => Output::Done,
            mode => Output::Body(BodyEncoder::new(mode, metadata, self.limits.encode)?),
        };
        Ok(bytes)
    }

    /// Encodes the bodyless reply to a request that could not be received.
    pub(in crate::proto::h1) fn refuse(
        &mut self,
        status: StatusCode,
        date: Option<HeaderValue>,
    ) -> Result<Vec<u8>, Error> {
        let (mut parts, ()) = Response::new(()).into_parts();
        parts.status = status;
        parts.headers.insert(CONNECTION, HeaderValue::from_static("close"));
        let (bytes, _) = prepare_response_head(
            &mut parts,
            Version::HTTP_11,
            date,
            NO_BODY,
            &Method::GET,
            self.limits.encode,
            Vec::new(),
        )?;
        self.output = Output::Done;
        Ok(bytes)
    }

    // Between exchanges.

    /// Whether a request head was received and its exchange is not over.
    #[inline]
    pub(in crate::proto::h1) fn in_exchange(&self) -> bool {
        self.policy.is_some()
    }

    /// Whether a request was received that has no final response yet.
    #[inline]
    pub(in crate::proto::h1) fn awaits_response(&self) -> bool {
        self.in_exchange() && matches!(self.output, Output::Waiting)
    }

    /// Whether the current request may turn the connection over to its service.
    fn offers_transfer(&self) -> bool {
        self.policy.as_ref().is_some_and(ExchangePolicy::offers_upgrade)
    }

    /// Rules out reuse of the connection, also after the head was sent.
    #[inline]
    pub(in crate::proto::h1) fn close_after_exchange(&mut self) {
        if let Some(policy) = &mut self.policy {
            policy.close_after_exchange();
        }
    }

    /// What the two messages lead to. `None` while one side is still busy. This is
    /// the only place that judges both directions together. What the application
    /// and the transport still have to do is not known here.
    #[inline]
    pub(in crate::proto::h1) fn outcome(&self) -> Option<Outcome> {
        let policy = self.policy.as_ref().filter(|_| self.output.sent_all())?;
        match &self.input {
            Input::Head | Input::Body(_) | Input::Discard { .. } => None,
            Input::GivenUp => Some(Outcome::Close),
            Input::Done => policy.outcome(),
        }
    }

    /// Starts over for the next request. Allowed only after a reusable exchange.
    pub(in crate::proto::h1) fn start_next(&mut self) {
        debug_assert_eq!(self.outcome(), Some(Outcome::Reusable));
        self.input = Input::Head;
        self.output = Output::Waiting;
        self.expect = Expect::Settled;
        self.policy = None;
    }
}

#[cfg(test)]
mod tests {
    use super::{super::super::encode::EncodeError, *};
    use crate::{
        body::{SizeHint, TrailerHint},
        upgrade::UpgradeKind,
    };

    const LIMIT: u64 = 100;
    const GET: &str = "GET / HTTP/1.1\r\nHost: test\r\n\r\n";

    fn buffer() -> RecvBuffer {
        RecvBuffer::new(4096, 64 * 1024)
    }

    fn core() -> Core {
        Core::new(&Config::default(), LIMIT)
    }

    /// Looks for a request, and returns its path as well.
    fn head_of(core: &mut Core, buffer: &mut RecvBuffer) -> Result<(Head, String), Failure> {
        let mut request = Request::new(());
        core.poll_head(buffer, &mut request)
            .map(|head| (head, request.uri().path().to_owned()))
    }

    /// A core that received `wire`, with its request already taken out.
    fn received(wire: &str) -> (Core, RecvBuffer) {
        let (mut core, mut buffer) = (core(), buffer());
        push(&mut buffer, wire);
        assert!(matches!(head_of(&mut core, &mut buffer), Ok((Head::Received(_), _))));
        (core, buffer)
    }

    fn post(fields: &str, body: &str) -> String {
        format!("POST / HTTP/1.1\r\nHost: test\r\n{fields}\r\n\r\n{body}")
    }

    fn push(buffer: &mut RecvBuffer, wire: &str) {
        buffer.portable_mut().extend_from_slice(wire.as_bytes());
    }

    fn exact(length: u64) -> BodyMetadata {
        BodyMetadata {
            size: SizeHint::with_exact(length),
            trailers: TrailerHint::None,
        }
    }

    fn head(status: u16) -> response::Parts {
        Response::builder().status(status).body(()).unwrap().into_parts().0
    }

    fn respond(core: &mut Core, status: u16, length: u64) -> Result<String, Error> {
        core.respond(&mut head(status), exact(length), Closing::default(), None, Vec::new())
            .map(|bytes| String::from_utf8(bytes).unwrap())
    }

    /// Sends a complete response, and returns whether it announced the end of
    /// the connection.
    fn answer(core: &mut Core) -> bool {
        let head = respond(core, 200, 2).unwrap();
        core.output.data(2, false).unwrap();
        core.output.finish().unwrap();
        head.contains("connection: close")
    }

    #[test]
    fn a_request_without_a_body_is_received_at_once() {
        for fields in ["Accept: */*", "Content-Length: 0"] {
            let (mut core, buffer) = received(&post(fields, ""));
            assert!(core.received_all() && !core.receives_body());
            assert_eq!(core.wants(), Want::Next);
            assert_eq!(core.outcome(), None);
            assert!(!answer(&mut core));
            assert_eq!(core.outcome(), Some(Outcome::Reusable));
            core.start_next();
            assert_eq!(core.wants(), Want::Head);
            assert!(buffer.is_empty() && !core.in_exchange());
        }
    }

    #[test]
    fn responses_may_finish_before_or_after_the_request() {
        for response_first in [false, true] {
            let (mut core, mut buffer) = received(&post("Content-Length: 4", ""));
            assert_eq!(core.wants(), Want::Body { remaining: Some(4) });
            assert!(core.poll_event(&mut buffer).unwrap().is_none());
            if response_first {
                assert!(!answer(&mut core));
                assert_eq!(core.outcome(), None);
            }
            push(&mut buffer, "bodyGET");
            assert!(matches!(core.poll_event(&mut buffer).unwrap(), Some(Event::Data(data)) if data == "body"));
            assert!(core.received_all());
            assert!(core.poll_event(&mut buffer).unwrap().is_none());
            if !response_first {
                assert_eq!(core.outcome(), None);
                assert!(!answer(&mut core));
            }
            assert_eq!(core.outcome(), Some(Outcome::Reusable));
            assert_eq!(buffer.bytes(), b"GET");
        }
    }

    #[test]
    fn chunked_bodies_end_with_trailers_or_an_end_event() {
        let (mut core, mut buffer) = received(&post("Transfer-Encoding: chunked", "4\r\nbody\r\n0\r\nX: 1\r\n\r\n"));
        assert_eq!(core.wants(), Want::Body { remaining: None });
        assert!(matches!(core.poll_event(&mut buffer).unwrap(), Some(Event::Data(data)) if data == "body"));
        assert!(core.receives_body());
        assert!(matches!(core.poll_event(&mut buffer).unwrap(), Some(Event::Trailers(fields)) if fields["x"] == "1"));
        assert!(core.received_all());
    }

    #[test]
    fn heads_that_fail_name_the_status_that_answers_them() {
        let oversized = format!("GET / HTTP/1.1\r\nX: {}\r\n\r\n", "a".repeat(64 * 1024));
        for (wire, status) in [
            ("BAD\r\n\r\n", 400),
            ("GET / HTTP/1.1\r\n\r\n", 400),
            (oversized.as_str(), 431),
        ] {
            let (mut core, mut buffer) = (core(), RecvBuffer::new(4096, 256 * 1024));
            push(&mut buffer, wire);
            let failure = head_of(&mut core, &mut buffer).unwrap_err();
            assert_eq!(failure.status.unwrap(), status);
            assert_eq!(core.wants(), Want::Nothing);
            let reply = String::from_utf8(core.refuse(failure.status.unwrap(), None).unwrap()).unwrap();
            assert!(reply.starts_with(&format!("HTTP/1.1 {status} ")) && reply.contains("connection: close"));
        }
    }

    #[test]
    fn closure_is_clean_only_between_requests() {
        let (mut core, mut buffer) = (core(), buffer());
        core.end_of_input();
        assert_eq!(core.wants(), Want::Nothing);
        assert!(matches!(head_of(&mut core, &mut buffer), Ok((Head::Closed, _))));

        push(&mut buffer, "GET /");
        let failure = head_of(&mut core, &mut buffer).unwrap_err();
        assert_eq!(failure.error.kind(), ErrorKind::InvalidMessage);
        assert_eq!(failure.status, None);

        for body in ["Content-Length: 4", "Transfer-Encoding: chunked"] {
            let (mut core, mut buffer) = received(&post(body, ""));
            core.end_of_input();
            let failure = core.poll_event(&mut buffer).unwrap_err();
            assert_eq!(failure.kind(), ErrorKind::InvalidMessage);
            answer(&mut core);
            assert_eq!(core.outcome(), Some(Outcome::Close));
        }
    }

    #[test]
    fn unwanted_bodies_are_read_only_as_far_as_they_are_worth_it() {
        let long = "x".repeat(101);
        // What arrived with the head, whether the response announces closure, and
        // what the connection does once the response is sent.
        for (fields, arrived, closes, want, next) in [
            ("Content-Length: 4", "body", false, Want::Next, Some(Outcome::Reusable)),
            ("Content-Length: 4", "bo", false, Want::Discard, None),
            ("Content-Length: 100", "", false, Want::Discard, None),
            ("Content-Length: 101", "", true, Want::Nothing, Some(Outcome::Close)),
            // Only the rest counts.
            ("Content-Length: 101", "x", false, Want::Discard, None),
            (
                "Content-Length: 101",
                long.as_str(),
                false,
                Want::Next,
                Some(Outcome::Reusable),
            ),
            ("Transfer-Encoding: chunked", "4\r\nbo", false, Want::Discard, None),
            (
                "Transfer-Encoding: chunked",
                "4\r\nbodyXX",
                true,
                Want::Nothing,
                Some(Outcome::Close),
            ),
            (
                "Transfer-Encoding: chunked",
                "2\r\nbo\r\n2;x=y\r\ndy\r\n0\r\nX-End: 1\r\n\r\n",
                false,
                Want::Next,
                Some(Outcome::Reusable),
            ),
            // Without the permission it waits for, the client may never send it.
            (
                "Expect: 100-continue\r\nContent-Length: 4",
                "",
                true,
                Want::Nothing,
                Some(Outcome::Close),
            ),
            (
                "Expect: 100-continue\r\nContent-Length: 4",
                "bo",
                false,
                Want::Discard,
                None,
            ),
            (
                "Expect: 100-continue\r\nContent-Length: 4",
                "body",
                false,
                Want::Next,
                Some(Outcome::Reusable),
            ),
        ] {
            let (mut core, mut buffer) = received(&post(fields, arrived));
            core.abandon_body(Some(&mut buffer));
            assert_eq!(core.wants(), want, "{fields:?} {arrived:?}");
            assert_eq!(answer(&mut core), closes, "{fields:?} {arrived:?}");
            assert_eq!(core.outcome(), next, "{fields:?} {arrived:?}");
        }
    }

    #[test]
    fn discarding_ends_at_the_next_request_or_gives_up() {
        let discarding = |fields: &str| {
            let (mut core, mut buffer) = received(&post(fields, ""));
            core.abandon_body(Some(&mut buffer));
            answer(&mut core);
            assert_eq!(core.outcome(), None);
            (core, buffer)
        };
        let (mut core, mut buffer) = discarding("Content-Length: 4");
        push(&mut buffer, "bo");
        assert!(core.poll_event(&mut buffer).unwrap().is_none());
        assert_eq!(core.outcome(), None);
        push(&mut buffer, "dyGET");
        assert!(core.poll_event(&mut buffer).unwrap().is_none());
        assert_eq!(
            (core.outcome(), buffer.bytes()),
            (Some(Outcome::Reusable), b"GET".as_slice())
        );

        // More than the limit, malformed framing, closure, and lost patience.
        for case in 0..4 {
            let (mut core, mut buffer) = discarding("Transfer-Encoding: chunked");
            match case {
                0 => push(&mut buffer, &format!("80\r\n{}", "x".repeat(101))),
                1 => push(&mut buffer, "zz\r\n"),
                2 => core.end_of_input(),
                _ => core.give_up_discarding(),
            }
            // Only input needs another look to have an effect.
            if case < 2 {
                assert!(core.poll_event(&mut buffer).unwrap().is_none());
            }
            assert_eq!(core.outcome(), Some(Outcome::Close), "case {case}");
        }

        // A read has the buffer, so nothing more is known to have arrived.
        let (mut core, _) = received(&post("Content-Length: 4", ""));
        core.abandon_body(None);
        assert_eq!(core.wants(), Want::Discard);
    }

    #[test]
    fn a_limit_of_zero_reads_nothing_more() {
        for (fields, arrived) in [("Content-Length: 4", "bod"), ("Transfer-Encoding: chunked", "4\r\nbo")] {
            let mut core = Core::new(&Config::default(), 0);
            let mut buffer = buffer();
            push(&mut buffer, &post(fields, arrived));
            head_of(&mut core, &mut buffer).unwrap();
            core.abandon_body(Some(&mut buffer));
            assert_eq!(core.wants(), Want::Nothing, "{fields}");
            assert!(answer(&mut core), "{fields}");
        }
    }

    #[test]
    fn permission_is_owed_until_the_body_or_the_response_starts() {
        let expecting = post("Expect: 100-continue\r\nContent-Length: 4", "");
        let (mut core, mut buffer) = received(&expecting);
        assert!(core.owes_permission());
        assert!(core.permit_body().unwrap().starts_with(b"HTTP/1.1 100 Continue\r\n"));
        assert!(!core.owes_permission());
        // A body that was permitted is on its way, so it can be discarded.
        core.abandon_body(Some(&mut buffer));
        assert_eq!(core.wants(), Want::Discard);

        let (mut core, mut buffer) = received(&expecting);
        push(&mut buffer, "bo");
        core.poll_event(&mut buffer).unwrap();
        assert!(!core.owes_permission());

        let (mut core, mut buffer) = received(&expecting);
        assert!(!answer(&mut core));
        assert!(!core.owes_permission());
        core.abandon_body(Some(&mut buffer));
        assert_eq!(core.outcome(), Some(Outcome::Close));

        let (core, _) = received(&expecting.replace("HTTP/1.1", "HTTP/1.0"));
        assert!(!core.owes_permission());
    }

    #[test]
    fn informational_responses_are_counted_and_need_http_11() {
        let early_hints = || Response::builder().status(103).body(()).unwrap();
        let (mut core, mut buffer) = received(GET);
        for _ in 0..16 {
            assert!(core.informational(early_hints()).unwrap().starts_with(b"HTTP/1.1 103 "));
        }
        let error = core.informational(early_hints()).unwrap_err();
        assert_eq!(
            error.detail(),
            Some(ErrorDetail::OutgoingLimit(LimitKind::InformationalResponses))
        );
        answer(&mut core);
        core.start_next();
        push(&mut buffer, GET);
        head_of(&mut core, &mut buffer).unwrap();
        assert!(core.informational(early_hints()).is_ok());

        let (mut core, _) = received("GET / HTTP/1.0\r\n\r\n");
        assert_eq!(
            core.informational(early_hints()).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }

    #[test]
    fn a_response_that_cannot_be_sent_leaves_no_trace() {
        let (mut core, _) = received(GET);
        for status in [100, 103, 101] {
            respond(&mut core, status, 0).unwrap_err();
        }
        respond(&mut core, 204, 5).unwrap_err();
        assert!(!core.output.sends_body() && !core.output.sent_all());
        assert!(!answer(&mut core));
        assert_eq!(core.outcome(), Some(Outcome::Reusable));
    }

    #[test]
    fn bodies_that_break_their_promise_fail() {
        let (mut core, _) = received(GET);
        respond(&mut core, 200, 2).unwrap();
        assert_eq!(core.output.data(3, false).map(drop), Err(EncodeError::LengthMismatch));

        let (mut core, _) = received(GET);
        respond(&mut core, 200, 2).unwrap();
        core.output.finish().unwrap_err();
        assert_eq!(core.outcome(), None);

        let (mut core, _) = received(GET);
        answer(&mut core);
        assert_eq!(core.output.data(1, false).map(drop), Err(EncodeError::FrameAfterEnd));
        assert_eq!(core.output.finish(), Err(EncodeError::FrameAfterEnd));
    }

    #[test]
    fn the_last_frame_carries_the_end_of_the_body() {
        let unknown = BodyMetadata {
            size: SizeHint::new(),
            trailers: TrailerHint::None,
        };
        for (metadata, frames) in [
            (exact(6), [("", ""), ("", "")]),
            (unknown, [("3\r\n", "\r\n"), ("3\r\n", "\r\n0\r\n\r\n")]),
        ] {
            let (mut core, _) = received(GET);
            core.respond(&mut head(200), metadata, Closing::default(), None, Vec::new())
                .unwrap();
            for (last, (before, behind)) in [false, true].into_iter().zip(frames) {
                let (prefix, tail) = core.output.data(3, last).unwrap();
                assert_eq!((prefix.as_bytes(), &tail[..]), (before.as_bytes(), behind.as_bytes()));
                assert_eq!(core.output.sent_all(), last);
            }
        }
        // An empty last frame still needs the last chunk.
        let (mut core, _) = received(GET);
        core.respond(&mut head(200), unknown, Closing::default(), None, Vec::new())
            .unwrap();
        assert_eq!(core.output.data(0, true).unwrap().1, "0\r\n\r\n");
    }

    #[test]
    fn heads_without_a_body_complete_the_response() {
        for (request, status, length) in [
            (GET, 204, 0),
            (GET, 304, 0),
            (&GET.replace("GET", "HEAD") as &str, 200, 9),
        ] {
            let (mut core, _) = received(request);
            respond(&mut core, status, length).unwrap();
            assert!(core.output.sent_all());
            assert_eq!(core.outcome(), Some(Outcome::Reusable));
        }
    }

    #[test]
    fn either_message_and_the_service_can_rule_out_reuse() {
        let closing = |requested, stopping| Closing { requested, stopping };
        for (request, closing, announced) in [
            (
                "GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n",
                closing(false, false),
                true,
            ),
            ("GET / HTTP/1.0\r\n\r\n", closing(false, false), true),
            (GET, closing(true, false), true),
            (GET, closing(false, true), true),
            (GET, closing(false, false), false),
        ] {
            let (mut core, _) = received(request);
            let head = core
                .respond(&mut head(204), exact(0), closing, None, Vec::new())
                .unwrap();
            assert_eq!(
                String::from_utf8(head).unwrap().contains("connection: close"),
                announced
            );
            assert_eq!(
                core.outcome(),
                if announced {
                    Some(Outcome::Close)
                } else {
                    Some(Outcome::Reusable)
                }
            );
            // The service can still decide it after the head.
            core.close_after_exchange();
            assert_eq!(core.outcome(), Some(Outcome::Close));
        }
    }

    #[test]
    fn transfers_need_a_complete_request_and_ignore_persistence() {
        let connect = "CONNECT test:80 HTTP/1.1\r\nHost: test:80\r\nConnection: close\r\n\r\n";
        let (mut core, mut buffer) = received(&format!("{connect}tunneled"));
        assert!(core.offers_transfer());
        let stopping = Closing {
            requested: false,
            stopping: true,
        };
        let reply = core
            .respond(&mut head(200), exact(0), stopping, None, Vec::new())
            .unwrap();
        assert!(!String::from_utf8(reply).unwrap().contains("close"));
        assert_eq!(core.outcome(), Some(Outcome::Handoff(UpgradeKind::Tunnel)));
        assert_eq!(core.wants(), Want::Nothing);
        assert_eq!(buffer.take_all(), "tunneled");

        // A refused offer leaves an ordinary connection.
        let (mut core, _) = received("CONNECT test:80 HTTP/1.1\r\nHost: test:80\r\n\r\n");
        respond(&mut core, 405, 0).unwrap();
        core.output.finish().unwrap();
        assert_eq!(core.outcome(), Some(Outcome::Reusable));

        let upgrade = post("Connection: upgrade\r\nUpgrade: test\r\nContent-Length: 4", "");
        let switching = || {
            Response::builder()
                .status(101)
                .header("connection", "upgrade")
                .header("upgrade", "test")
        };
        for abandoned in [false, true] {
            let (mut core, mut buffer) = received(&upgrade);
            if abandoned {
                core.abandon_body(Some(&mut buffer));
            }
            let mut head = switching().body(()).unwrap().into_parts().0;
            let result = core.respond(&mut head, exact(0), Closing::default(), None, Vec::new());
            if abandoned {
                assert_eq!(result.unwrap_err().kind(), ErrorKind::Upgrade);
                continue;
            }
            result.unwrap();
            assert_eq!(core.outcome(), None);
            push(&mut buffer, "bodynext protocol");
            core.poll_event(&mut buffer).unwrap();
            assert_eq!(core.outcome(), Some(Outcome::Handoff(UpgradeKind::Protocol)));
            assert_eq!(buffer.take_all(), "next protocol");
        }
    }

    /// A small generator, so that failures can be repeated from their seed.
    struct Random(u64);

    impl Random {
        fn below(&mut self, bound: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % bound as u64) as usize
        }

        fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
            items[self.below(items.len())]
        }
    }

    /// Requests that carry their own number, and whose bodies look like requests.
    fn requests(random: &mut Random, count: usize) -> String {
        const SMUGGLED: &str = "GET /smuggled HTTP/1.1\r\nHost: test\r\n\r\n";
        (0..count)
            .map(|number| {
                let start = format!("POST /{number} HTTP/1.1\r\nHost: test\r\n");
                let expect = random.pick(&["", "", "Expect: 100-continue\r\n"]);
                match random.below(3) {
                    0 => format!("{start}\r\n"),
                    1 => format!("{start}{expect}Content-Length: {}\r\n\r\n{SMUGGLED}", SMUGGLED.len()),
                    _ => format!(
                        "{start}{expect}Transfer-Encoding: chunked\r\n\r\n{:x}\r\n{SMUGGLED}\r\n0\r\n\r\n",
                        SMUGGLED.len()
                    ),
                }
            })
            .collect()
    }

    fn check_invariants(core: &Core) {
        assert_eq!(core.policy.is_none(), matches!(core.input, Input::Head));
        if core.expect == Expect::Waiting {
            assert!(matches!(core.input, Input::Body(_) | Input::GivenUp));
        }
        if core.outcome() == Some(Outcome::Reusable) {
            assert!(core.received_all() && core.output.sent_all());
        }
        if matches!(core.input, Input::Head) {
            assert!(matches!(core.output, Output::Waiting));
        }
    }

    #[test]
    fn random_exchanges_never_parse_a_body_as_a_request() {
        let mut reused = 0;
        for seed in 1..=4000 {
            let mut random = Random(0x9E37_79B9_7F4A_7C15_u64.wrapping_mul(seed));
            let wire = requests(&mut random, 4);
            let mut wire = wire.as_bytes();
            let (mut core, mut buffer) = (core(), buffer());
            let mut next_request = 0;
            for _ in 0..400 {
                check_invariants(&core);
                match random.below(8) {
                    0 | 1 => {
                        let count = random.below(60).min(wire.len());
                        buffer.portable_mut().extend_from_slice(&wire[..count]);
                        wire = &wire[count..];
                    }
                    2 | 3 if core.in_exchange() => drop(core.poll_event(&mut buffer).unwrap()),
                    2 | 3 => match head_of(&mut core, &mut buffer).unwrap() {
                        (Head::Received(_), path) => {
                            assert_eq!(path, format!("/{next_request}"), "seed {seed}");
                            next_request += 1;
                        }
                        (Head::Incomplete, _) => {}
                        (Head::Closed, _) => panic!("seed {seed}: the peer is open"),
                    },
                    4 if core.receives_body() && random.below(4) == 0 => {
                        let has_buffer = random.below(2) == 0;
                        core.abandon_body(has_buffer.then_some(&mut buffer));
                    }
                    5 if core.owes_permission() => drop(core.permit_body().unwrap()),
                    6 if core.in_exchange() && !core.output.sends_body() && !core.output.sent_all() => {
                        respond(&mut core, 200, 2).unwrap();
                    }
                    6 if core.output.sends_body() => {
                        core.output.data(2, false).unwrap();
                        core.output.finish().unwrap();
                    }
                    7 => match core.outcome() {
                        Some(Outcome::Reusable) => {
                            reused += 1;
                            core.start_next();
                        }
                        Some(Outcome::Close) => break,
                        Some(Outcome::Handoff(_)) => panic!("seed {seed}: nothing was offered"),
                        None => {}
                    },
                    _ => {}
                }
            }
        }
        assert!(reused > 4000, "the walk hardly reuses connections: {reused}");
    }

    #[test]
    fn events_do_not_depend_on_how_input_is_split() {
        /// Runs all exchanges, answering each at once.
        fn events(wire: &[u8], split: usize) -> String {
            let (mut core, mut buffer) = (core(), buffer());
            let mut log = String::new();
            for part in [&wire[..split], &wire[split..]] {
                buffer.portable_mut().extend_from_slice(part);
                loop {
                    if !core.in_exchange() {
                        match head_of(&mut core, &mut buffer).unwrap() {
                            (Head::Received(_), path) => log += &format!("[{path}]"),
                            _ => break,
                        }
                    }
                    match core.poll_event(&mut buffer).unwrap() {
                        Some(Event::Data(data)) => log += std::str::from_utf8(&data).unwrap(),
                        Some(Event::Trailers(fields)) => log += &format!("{{{}}}", fields.len()),
                        Some(Event::End) => {}
                        None if core.outcome() == Some(Outcome::Reusable) => core.start_next(),
                        None if core.received_all() && core.in_exchange() => {
                            answer(&mut core);
                        }
                        None => break,
                    }
                }
            }
            assert!(!core.in_exchange() && buffer.is_empty());
            log
        }
        for seed in 1..=30 {
            let wire = requests(&mut Random(seed), 2);
            let whole = events(wire.as_bytes(), 0);
            assert!(whole.starts_with("[/0]") && whole.contains("[/1]"), "{whole}");
            for split in 1..wire.len() {
                assert_eq!(events(wire.as_bytes(), split), whole, "seed {seed}, split {split}");
            }
        }
    }
}
