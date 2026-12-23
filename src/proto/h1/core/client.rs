//! What a client connection is doing.
use super::{
    super::{
        BodyMode, Expectation,
        config::Config,
        decode::{BodyDecoder, DecodeLimits},
        encode::{BodyEncoder, BodyMetadata, EncodeConfig, prepare_request_head},
        exchange::{ExchangePolicy, HeadAction, Outcome},
        head::{HeadParser, RequestHead, ResponseHead, ResponseRole},
        header_case::HeaderCaseMap,
    },
    Event, Output, Peer, ReceiveBody, Want, body_event,
};
use crate::{
    body::Body,
    error::{Error, ErrorKind},
    io::recv::RecvBuffer,
};
use http::{Extensions, Request, Response, Version};

/// The protocol state of one client connection, changed in place from request
/// to request.
pub(in crate::proto::h1) struct Core {
    decode: DecodeLimits,
    encode: EncodeConfig,
    max_informational: usize,
    parser: HeadParser<ResponseRole>,
    peer: Peer,
    input: Input,
    pub(in crate::proto::h1) output: Output,
    permission: Permission,
    /// `Some` from a request head until the next exchange starts.
    policy: Option<ExchangePolicy>,
}

/// What we are receiving.
#[derive(Debug)]
enum Input {
    /// The next head, or nothing while no request was sent.
    Head,
    Body(BodyDecoder),
    /// The message was received to its end.
    Done,
    /// The rest of the message will not be read.
    GivenUp,
}

/// Whether a request that asked with `Expect: 100-continue` may send its body.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::proto::h1) enum Permission {
    /// The request did not ask.
    NotNeeded,
    Awaited,
    Granted,
    /// The peer answered without wanting the body.
    Refused,
}

/// A received response head.
#[derive(Debug)]
pub(in crate::proto::h1) enum Answer {
    Informational(Response<()>),
    Final(Response<()>, BodyMode),
}

/// A request whose head is encoded.
pub(in crate::proto::h1) struct Prepared<B> {
    pub(in crate::proto::h1) bytes: Vec<u8>,
    pub(in crate::proto::h1) body: B,
    /// Kept until the exchange is over.
    pub(in crate::proto::h1) extensions: Extensions,
}

/// An unsendable request and the reason, boxed because it is the rare case.
type Unsendable<B> = Box<(Request<B>, Error)>;

/// The version to write for a request. A request forwarded from a newer protocol
/// is still sent with the one this connection speaks. HTTP/1.0 stays available.
fn wire_version(version: Version) -> Version {
    match version {
        Version::HTTP_2 | Version::HTTP_3 => Version::HTTP_11,
        version => version,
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
            Input::Done | Input::GivenUp => Want::Nothing,
        }
    }

    fn poll_event(&mut self, buffer: &mut RecvBuffer) -> Result<Option<Event>, Error> {
        let Input::Body(decoder) = &mut self.input else {
            return Ok(None);
        };
        let event = body_event(decoder, self.peer, buffer);
        if event.is_err() {
            self.input = Input::GivenUp;
        } else if decoder.is_complete() {
            self.input = Input::Done;
            // Until here the storage was kept for the next piece. An idle connection
            // does not need a large one.
            buffer.release_if_empty();
        }
        event
    }
}

impl Core {
    pub(in crate::proto::h1) fn new(config: &Config) -> Self {
        Self {
            decode: config.decode,
            encode: config.encode,
            max_informational: config.max_informational,
            parser: HeadParser::response(config.head).with_preserved_header_case(config.preserve_header_case),
            peer: Peer::Open,
            input: Input::Head,
            output: Output::Waiting,
            permission: Permission::NotNeeded,
            policy: None,
        }
    }

    /// Encodes the head of a request. One that cannot be sent comes back as it
    /// was, and leaves the connection as it is.
    pub(in crate::proto::h1) fn start<B: Body>(&mut self, request: Request<B>) -> Result<Prepared<B>, Unsendable<B>> {
        debug_assert!(self.policy.is_none());
        let (mut parts, body) = request.into_parts();
        let metadata = BodyMetadata {
            size: body.size_hint(),
            trailers: body.trailer_hint(),
        };
        let mut head = RequestHead {
            method: parts.method,
            target: parts.uri,
            version: wire_version(parts.version),
            headers: parts.headers,
            header_case: None,
        };
        let original_case = parts.extensions.get::<HeaderCaseMap>();
        let prepared =
            prepare_request_head(&mut head, original_case, metadata, self.encode).and_then(|(bytes, semantics)| {
                let encoder = BodyEncoder::new(semantics.body, metadata, self.encode)?;
                Ok((bytes, semantics, encoder))
            });
        let (bytes, semantics, encoder) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                parts.method = head.method;
                parts.uri = head.target;
                parts.headers = head.headers;
                return Err(Box::new((Request::from_parts(parts, body), error.into())));
            }
        };
        self.policy = Some(ExchangePolicy::new(
            &head.method,
            &head.headers,
            &semantics,
            self.max_informational,
        ));
        self.parser.reuse_headers(head.headers);
        let has_body = !matches!(semantics.body, BodyMode::None | BodyMode::Fixed(0));
        self.permission = if has_body && semantics.expectation == Expectation::Continue {
            Permission::Awaited
        } else {
            Permission::NotNeeded
        };
        self.output = match semantics.body {
            BodyMode::None => Output::Done,
            _ => Output::Body(encoder),
        };
        Ok(Prepared {
            bytes,
            body,
            extensions: parts.extensions,
        })
    }

    pub(in crate::proto::h1) fn permission(&self) -> Permission {
        self.permission
    }

    /// Lets the body go without an answer from the peer. The first decision
    /// stands.
    pub(in crate::proto::h1) fn permit(&mut self) {
        if self.permission == Permission::Awaited {
            self.permission = Permission::Granted;
        }
    }

    /// Takes the next response head out of received bytes. `None` means that more
    /// input is needed.
    pub(in crate::proto::h1) fn poll_head(&mut self, buffer: &mut RecvBuffer) -> Result<Option<Answer>, Error> {
        let answer = self.receive_head(buffer);
        if answer.is_err() {
            self.input = Input::GivenUp;
        }
        answer
    }

    fn receive_head(&mut self, buffer: &mut RecvBuffer) -> Result<Option<Answer>, Error> {
        let Some(policy) = self.policy.as_mut().filter(|_| matches!(self.input, Input::Head)) else {
            return Ok(None);
        };
        let Some(length) = self.parser.head_len(buffer.bytes())? else {
            return match self.peer {
                Peer::Open => Ok(None),
                Peer::Closed => Err(Error::new(
                    if buffer.is_empty() {
                        ErrorKind::Closed
                    } else {
                        ErrorKind::InvalidMessage
                    },
                    "connection ended before a final response head",
                )),
            };
        };
        let input = buffer.take_shared_prefix(length)?;
        let (head, action) = policy.receive_head(self.parser.parse_shared(input)?)?;
        let status = head.head.status;
        crate::trace::response_head(status.as_u16());
        let response = response(head.head);
        if action == HeadAction::Informational {
            if status == 100 {
                self.permit();
            }
            return Ok(Some(Answer::Informational(response)));
        }
        // A success can still want the body: some servers respond before they read
        // it, without a 100. So does a transfer.
        if self.permission == Permission::Awaited {
            self.permission = if status.is_success() || matches!(action, HeadAction::Upgrade(_)) {
                Permission::Granted
            } else {
                Permission::Refused
            };
        }
        let decoder = BodyDecoder::with_limits(head.body, self.decode);
        self.input = if decoder.is_complete() {
            Input::Done
        } else {
            Input::Body(decoder)
        };
        Ok(Some(Answer::Final(response, head.body)))
    }

    /// The peer closed its sending side. What that means is told by the next look
    /// at the input.
    pub(in crate::proto::h1) fn end_of_input(&mut self) {
        self.peer = Peer::Closed;
    }

    /// The application dropped the response body.
    pub(in crate::proto::h1) fn abandon_body(&mut self) {
        self.input = Input::GivenUp;
    }

    /// Whether the final response head is still to come.
    pub(in crate::proto::h1) fn awaits_answer(&self) -> bool {
        self.policy.is_some() && matches!(self.input, Input::Head)
    }

    /// What two complete messages lead to. `None` while the response is not
    /// complete. The driver knows whether the request is.
    pub(in crate::proto::h1) fn outcome(&self) -> Option<Outcome> {
        match &self.input {
            Input::Done => self.policy.as_ref().and_then(ExchangePolicy::outcome),
            Input::Head | Input::Body(_) | Input::GivenUp => None,
        }
    }

    /// Starts over for the next request, after a reusable exchange.
    pub(in crate::proto::h1) fn start_next(&mut self) {
        debug_assert_eq!(self.outcome(), Some(Outcome::Reusable));
        self.input = Input::Head;
        self.output = Output::Waiting;
        self.permission = Permission::NotNeeded;
        self.policy = None;
    }
}

fn response(head: ResponseHead) -> Response<()> {
    let mut response = Response::new(());
    *response.status_mut() = head.status;
    *response.version_mut() = head.version;
    *response.headers_mut() = head.headers;
    if let Some(header_case) = head.header_case {
        response.extensions_mut().insert(header_case);
    }
    if let Some(reason) = head.reason {
        response.extensions_mut().insert(reason);
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{body::Full, upgrade::UpgradeKind};
    use bytes::Bytes;

    type Upload = Full<Bytes>;

    fn buffer(wire: &str) -> RecvBuffer {
        let mut buffer = RecvBuffer::new(1024, 64 * 1024).unwrap();
        push(&mut buffer, wire);
        buffer
    }

    fn push(buffer: &mut RecvBuffer, wire: &str) {
        buffer.portable_mut().extend_from_slice(wire.as_bytes());
    }

    fn request(method: &str, fields: &[(&str, &str)], body: &'static str) -> Request<Upload> {
        let mut request = Request::builder().method(method).uri("/").header("host", "test");
        for (name, value) in fields {
            request = request.header(*name, *value);
        }
        request.body(Full::new(Bytes::from_static(body.as_bytes()))).unwrap()
    }

    /// A core that sent all of `request`.
    fn sent(request: Request<Upload>) -> Core {
        let mut core = Core::new(&Config::default());
        let length = request.body().size_hint().exact().unwrap() as usize;
        core.start(request).unwrap_or_else(|failure| panic!("{}", failure.1));
        if core.output.sends_body() {
            core.output.data(length, true).unwrap();
        }
        core
    }

    #[test]
    fn a_complete_exchange_leaves_a_connection_for_the_next() {
        for (wire, frames) in [
            ("HTTP/1.1 204 No Content\r\n\r\n", 0),
            ("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nbody", 1),
            (
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nbody\r\n0\r\nX: 1\r\n\r\n",
                2,
            ),
        ] {
            let mut core = sent(request("GET", &[], ""));
            let mut buffer = buffer(wire);
            assert!(core.awaits_answer());
            assert!(matches!(core.poll_head(&mut buffer), Ok(Some(Answer::Final(..)))));
            let mut seen = 0;
            while core.poll_event(&mut buffer).unwrap().is_some() {
                seen += 1;
            }
            assert_eq!(seen, frames);
            assert_eq!(core.outcome(), Some(Outcome::Reusable));
            core.start_next();
            assert!(!core.awaits_answer() && buffer.is_empty());
        }
    }

    #[test]
    fn storage_is_kept_between_the_pieces_of_a_body_and_released_after_it() {
        let mut core = sent(request("GET", &[], ""));
        let mut buffer = RecvBuffer::new(4, 64 * 1024).unwrap();
        push(&mut buffer, "HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nbody");
        assert!(core.poll_head(&mut buffer).unwrap().is_some());
        buffer.portable_mut().reserve(1024);
        assert!(core.poll_event(&mut buffer).unwrap().is_some());
        assert!(buffer.is_empty() && buffer.portable_mut().capacity() >= 1024);
        push(&mut buffer, "rest");
        assert!(core.poll_event(&mut buffer).unwrap().is_some());
        assert_eq!(core.outcome(), Some(Outcome::Reusable));
        assert_eq!(buffer.portable_mut().capacity(), 0);
    }

    #[test]
    fn nothing_is_a_response_before_a_request() {
        let mut core = Core::new(&Config::default());
        let mut buffer = buffer("HTTP/1.1 200 OK\r\n\r\n");
        assert!(core.poll_head(&mut buffer).unwrap().is_none());
        assert!(!buffer.is_empty());
    }

    #[test]
    fn a_body_without_a_length_ends_with_the_connection() {
        let mut core = sent(request("GET", &[], ""));
        let mut buffer = buffer("HTTP/1.1 200 OK\r\n\r\nbo");
        core.poll_head(&mut buffer).unwrap();
        assert!(matches!(core.poll_event(&mut buffer), Ok(Some(Event::Data(_)))));
        assert!(core.poll_event(&mut buffer).unwrap().is_none());
        assert_eq!(core.outcome(), None);
        core.end_of_input();
        assert!(matches!(core.poll_event(&mut buffer), Ok(Some(Event::End))));
        assert_eq!(core.outcome(), Some(Outcome::Close));
    }

    #[test]
    fn a_connection_that_ends_early_fails_the_exchange() {
        for (wire, kind) in [("", ErrorKind::Closed), ("HTTP/1.1 2", ErrorKind::InvalidMessage)] {
            let mut core = sent(request("GET", &[], ""));
            let mut buffer = buffer(wire);
            core.end_of_input();
            assert_eq!(core.poll_head(&mut buffer).unwrap_err().kind(), kind);
        }
        let mut core = sent(request("GET", &[], ""));
        let mut buffer = buffer("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n");
        core.poll_head(&mut buffer).unwrap();
        core.end_of_input();
        assert_eq!(
            core.poll_event(&mut buffer).unwrap_err().kind(),
            ErrorKind::InvalidMessage
        );
    }

    #[test]
    fn permission_follows_the_first_answer() {
        let expecting = || request("POST", &[("expect", "100-continue")], "body");
        for (wire, permission) in [
            ("", Permission::Awaited),
            ("HTTP/1.1 103 Early Hints\r\n\r\n", Permission::Awaited),
            ("HTTP/1.1 100 Continue\r\n\r\n", Permission::Granted),
            ("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n", Permission::Granted),
            (
                "HTTP/1.1 417 Expectation Failed\r\nContent-Length: 0\r\n\r\n",
                Permission::Refused,
            ),
        ] {
            let mut core = Core::new(&Config::default());
            assert!(core.start(expecting()).is_ok());
            assert_eq!(core.permission(), Permission::Awaited);
            core.poll_head(&mut buffer(wire)).unwrap();
            assert_eq!(core.permission(), permission, "{wire:?}");
        }
        let mut core = Core::new(&Config::default());
        assert!(core.start(expecting()).is_ok());
        core.permit();
        core.poll_head(&mut buffer("HTTP/1.1 417 No\r\nContent-Length: 0\r\n\r\n"))
            .unwrap();
        assert_eq!(core.permission(), Permission::Granted);
        assert_eq!(
            sent(request("POST", &[("expect", "100-continue")], "")).permission(),
            Permission::NotNeeded
        );
    }

    #[test]
    fn requests_that_cannot_be_sent_come_back_unchanged() {
        let mut core = Core::new(&Config::default());
        let mut unsendable = request("POST", &[("content-length", "3")], "body");
        *unsendable.version_mut() = Version::HTTP_2;
        let Err(failure) = core.start(unsendable) else {
            panic!("the length is wrong")
        };
        let (request, error) = *failure;
        assert_eq!(error.kind(), ErrorKind::LocalMessage);
        assert_eq!(request.version(), Version::HTTP_2);
        assert_eq!(request.headers().len(), 2);
        assert!(!core.awaits_answer());
        assert!(core.start(super::tests::request("GET", &[], "")).is_ok());
    }

    #[test]
    fn a_transfer_leaves_the_bytes_behind_it() {
        let mut core = Core::new(&Config::default());
        let mut connect = request("CONNECT", &[], "");
        *connect.uri_mut() = "test:80".parse().unwrap();
        assert!(core.start(connect).is_ok());
        let mut buffer = buffer("HTTP/1.1 200 OK\r\n\r\ntunneled");
        assert!(matches!(
            core.poll_head(&mut buffer),
            Ok(Some(Answer::Final(_, BodyMode::None)))
        ));
        assert_eq!(core.outcome(), Some(Outcome::Handoff(UpgradeKind::Tunnel)));
        assert_eq!(core.wants(), Want::Nothing);
        assert_eq!(buffer.take_all(), "tunneled");
    }
}
