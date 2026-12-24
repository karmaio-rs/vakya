//! HTTP field and message semantics, independent of parser storage.
//! Locally generated and received requests keep separate validation entry points.
use super::super::syntax::{is_tchar, quoted_string_len, trim_ows};
use super::super::{BodyMode, Expectation, Persistence, TargetForm, UpgradeKind};
#[cfg(test)]
use super::ValidatedRequestHead;
use super::{HeadError, RequestHead, ResponseHead, ValidatedResponseHead};
use http::{
    HeaderMap, HeaderValue, Method, StatusCode, Uri, Version,
    header::{CONNECTION, CONTENT_LENGTH, EXPECT, HOST, TRANSFER_ENCODING, UPGRADE},
    uri::Authority,
};

impl RequestHead {
    #[cfg(test)]
    pub(in crate::proto::h1) fn validate(self) -> Result<ValidatedRequestHead, HeadError> {
        self.validate_for(false)
    }

    /// Apply recipient semantics without weakening locally generated requests.
    #[cfg(test)]
    pub(in crate::proto::h1) fn validate_received(self) -> Result<ValidatedRequestHead, HeadError> {
        self.validate_for(true)
    }

    #[cfg(test)]
    fn validate_for(mut self, received: bool) -> Result<ValidatedRequestHead, HeadError> {
        let semantics = self.interpret(received)?;
        Ok(semantics.attach(self))
    }

    /// Validates this head in place, so a caller can keep a head that fails.
    /// The only field it changes is the Host of an absolute-form target.
    pub(in crate::proto::h1) fn interpret(&mut self, received: bool) -> Result<RequestSemantics, HeadError> {
        let semantics = RequestSemantics::of(&self.method, &self.target, self.version, &self.headers, received)?;
        if let Some(host) = semantics.replaced_host(&self.target)? {
            self.headers.insert(HOST, host);
        }
        Ok(semantics)
    }
}

/// The Host field of a request.
#[derive(Clone, Copy, Debug, Default)]
enum Host<'a> {
    #[default]
    Missing,
    Once(&'a HeaderValue),
    Repeated,
}

/// What a message has of the fields that decide how it is received.
///
/// Most messages have one or none of them. Going through the fields once costs
/// less than looking each of them up.
#[derive(Clone, Copy, Debug, Default)]
struct Present<'a> {
    host: Host<'a>,
    content_length: bool,
    transfer_encoding: bool,
    connection: bool,
    expect: bool,
    upgrade: bool,
}

impl<'a> Present<'a> {
    fn among(headers: &'a HeaderMap) -> Self {
        let mut present = Self::default();
        // A repeated field comes up once for each of its values.
        for (name, value) in headers {
            if name == HOST {
                present.host = match present.host {
                    Host::Missing => Host::Once(value),
                    Host::Once(_) | Host::Repeated => Host::Repeated,
                };
            } else if name == CONTENT_LENGTH {
                present.content_length = true;
            } else if name == TRANSFER_ENCODING {
                present.transfer_encoding = true;
            } else if name == CONNECTION {
                present.connection = true;
            } else if name == EXPECT {
                present.expect = true;
            } else if name == UPGRADE {
                present.upgrade = true;
            }
        }
        present
    }
}

/// What a validated request head means, apart from the head itself.
#[derive(Clone, Copy, Debug)]
pub(in crate::proto::h1) struct RequestSemantics {
    pub(in crate::proto::h1) body: BodyMode,
    pub(in crate::proto::h1) persistence: Persistence,
    target_form: TargetForm,
    pub(in crate::proto::h1) expectation: Expectation,
    pub(in crate::proto::h1) upgrade: Option<UpgradeKind>,
}

impl RequestSemantics {
    /// Validates a request and tells what it means. An absolute-form target
    /// also replaces the Host; see [`Self::replaced_host`].
    pub(in crate::proto::h1) fn of(
        method: &Method,
        target: &Uri,
        version: Version,
        headers: &HeaderMap,
        received: bool,
    ) -> Result<Self, HeadError> {
        let target_form = validate_request_target(method, target)?;
        let present = Present::among(headers);
        validate_host(present.host, version)?;
        if target_form == TargetForm::Absolute {
            absolute_host(target)?;
        }

        let content_length = match present.content_length {
            true => parse_content_length(headers)?,
            false => None,
        };
        let transfer_encoding = match present.transfer_encoding {
            true => parse_transfer_encoding(headers)?,
            false => None,
        };
        if content_length.is_some() && transfer_encoding.is_some() {
            return Err(HeadError::AmbiguousMessageLength);
        }
        if transfer_encoding.is_some() && version != Version::HTTP_11 {
            return Err(HeadError::InvalidTransferEncoding);
        }

        let connection = match present.connection {
            true => connection_options(headers)?,
            false => ConnectionOptions::default(),
        };
        let persistence = persistence(version, connection);
        let expectation = match present.expect {
            true => expectation(headers, version, received)?,
            false => Expectation::None,
        };
        // CONNECT tunneling is independent of protocol upgrade.
        let upgrade = if target_form == TargetForm::Authority {
            Some(UpgradeKind::Tunnel)
        } else if received {
            received_upgrade_intent(headers, connection, version)
        } else if present.upgrade || connection.upgrade {
            upgrade_intent(headers, connection)?
        } else {
            None
        };
        if upgrade == Some(UpgradeKind::Protocol) && version != Version::HTTP_11 {
            return Err(HeadError::InvalidUpgrade);
        }
        let body = match (transfer_encoding, content_length) {
            (Some(TransferFraming::Chunked), None) => BodyMode::Chunked,
            (None, Some(length)) => BodyMode::Fixed(length),
            (None, None) => BodyMode::None,
            (Some(TransferFraming::Chunked), Some(_)) => unreachable!("conflict checked above"),
        };

        Ok(RequestSemantics {
            body,
            persistence,
            target_form,
            expectation,
            upgrade,
        })
    }

    /// The Host field to put in place of the received one: the target decides
    /// which host an absolute-form request is for (RFC 9112, section 3.2.2).
    pub(in crate::proto::h1) fn replaced_host(&self, target: &Uri) -> Result<Option<HeaderValue>, HeadError> {
        match self.target_form {
            TargetForm::Absolute => absolute_host(target).map(Some),
            _ => Ok(None),
        }
    }

    /// Joins these semantics with the head they were read from.
    #[cfg(test)]
    pub(in crate::proto::h1) fn attach(self, head: RequestHead) -> ValidatedRequestHead {
        ValidatedRequestHead {
            head,
            body: self.body,
            persistence: self.persistence,
            target_form: self.target_form,
            expectation: self.expectation,
            upgrade: self.upgrade,
        }
    }
}

/// What a validated response head means, apart from the head itself.
#[derive(Clone, Copy, Debug)]
pub(in crate::proto::h1) struct ResponseSemantics {
    pub(in crate::proto::h1) body: BodyMode,
    pub(in crate::proto::h1) persistence: Persistence,
    pub(in crate::proto::h1) upgrade: Option<UpgradeKind>,
}

impl ResponseSemantics {
    /// Validates a response that this side sends with framing it has already
    /// chosen. The framing field may still be missing from `headers`.
    #[cfg(any(feature = "server", test))]
    pub(in crate::proto::h1) fn of_framed(
        status: StatusCode,
        version: Version,
        headers: &HeaderMap,
        request_method: &Method,
        body: BodyMode,
    ) -> Result<Self, HeadError> {
        let connection = connection_options(headers)?;
        let (persistence, upgrade) = response_connection(status, version, headers, connection, request_method)?;
        Ok(Self {
            body,
            persistence: if body == BodyMode::UntilEof {
                Persistence::Close
            } else {
                persistence
            },
            upgrade,
        })
    }
}

/// What a response means for its connection.
fn response_connection(
    status: StatusCode,
    version: Version,
    headers: &HeaderMap,
    connection: ConnectionOptions,
    request_method: &Method,
) -> Result<(Persistence, Option<UpgradeKind>), HeadError> {
    let persistence = persistence(version, connection);
    let upgrade = if status == StatusCode::SWITCHING_PROTOCOLS {
        if version != Version::HTTP_11 {
            return Err(HeadError::InvalidUpgrade);
        }
        validate_protocol_upgrade(headers, connection)?;
        Some(UpgradeKind::Protocol)
    } else if request_method == Method::CONNECT && status.is_success() {
        Some(UpgradeKind::Tunnel)
    } else {
        None
    };
    Ok((persistence, upgrade))
}

impl ResponseHead {
    pub(in crate::proto::h1) fn validate(self, request_method: &Method) -> Result<ValidatedResponseHead, HeadError> {
        let present = Present::among(&self.headers);
        let connection = match present.connection {
            true => connection_options(&self.headers)?,
            false => ConnectionOptions::default(),
        };
        let (mut persistence, upgrade) =
            response_connection(self.status, self.version, &self.headers, connection, request_method)?;
        let body = if upgrade.is_some()
            || request_method == Method::HEAD
            || self.status.is_informational()
            || self.status == StatusCode::NO_CONTENT
            || self.status == StatusCode::RESET_CONTENT
            || self.status == StatusCode::NOT_MODIFIED
        {
            BodyMode::None
        } else {
            let content_length = match present.content_length {
                true => parse_content_length(&self.headers)?,
                false => None,
            };
            let transfer_encoding = match present.transfer_encoding {
                true => parse_transfer_encoding(&self.headers)?,
                false => None,
            };
            if content_length.is_some() && transfer_encoding.is_some() {
                return Err(HeadError::AmbiguousMessageLength);
            }
            if transfer_encoding.is_some() && self.version != Version::HTTP_11 {
                return Err(HeadError::InvalidTransferEncoding);
            }
            match (transfer_encoding, content_length) {
                (Some(TransferFraming::Chunked), None) => BodyMode::Chunked,
                (None, Some(length)) => BodyMode::Fixed(length),
                (None, None) => BodyMode::UntilEof,
                (Some(TransferFraming::Chunked), Some(_)) => {
                    unreachable!("conflict checked above")
                }
            }
        };

        if matches!(body, BodyMode::UntilEof) {
            persistence = Persistence::Close;
        }

        Ok(ValidatedResponseHead {
            upgrade,
            head: self,
            body,
            persistence,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::proto::h1) enum TransferFraming {
    Chunked,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct ConnectionOptions {
    close: bool,
    keep_alive: bool,
    upgrade: bool,
}

fn validate_request_target(method: &Method, target: &Uri) -> Result<TargetForm, HeadError> {
    // The most common form comes first. No target has more than one.
    let form = if target.scheme().is_none() && target.authority().is_none() && target.path().starts_with('/') {
        TargetForm::Origin
    } else if target.path() == "*" && target.scheme().is_none() && target.authority().is_none() {
        TargetForm::Asterisk
    } else if target.scheme().is_some() && target.authority().is_some() {
        TargetForm::Absolute
    } else if target.scheme().is_none() && target.authority().is_some() && target.path_and_query().is_none() {
        TargetForm::Authority
    } else {
        return Err(HeadError::InvalidTargetForm);
    };

    match (method, form) {
        (&Method::CONNECT, TargetForm::Authority) if target.authority().is_some_and(|a| a.port().is_some()) => Ok(form),
        (&Method::CONNECT, _) => Err(HeadError::InvalidTargetForm),
        (&Method::OPTIONS, TargetForm::Asterisk) => Ok(form),
        (_, TargetForm::Asterisk | TargetForm::Authority) => Err(HeadError::InvalidTargetForm),
        _ => Ok(form),
    }
}

/// The Host that an absolute-form target stands for.
fn absolute_host(target: &Uri) -> Result<HeaderValue, HeadError> {
    let authority = target.authority().ok_or(HeadError::InvalidTargetForm)?;
    if authority.as_str().contains('@') {
        return Err(HeadError::InvalidTarget);
    }
    HeaderValue::from_str(authority.as_str()).map_err(|_| HeadError::InvalidHost)
}

fn validate_host(host: Host<'_>, version: Version) -> Result<(), HeadError> {
    let value = match host {
        Host::Once(value) => value,
        Host::Missing if version == Version::HTTP_11 => return Err(HeadError::MissingHost),
        Host::Missing => return Ok(()),
        Host::Repeated => return Err(HeadError::InvalidHost),
    };
    let bytes = trim_ows(value.as_bytes());
    if is_plain_host(bytes) {
        return Ok(());
    }
    if bytes.is_empty() || bytes.contains(&b',') || bytes.contains(&b'@') {
        return Err(HeadError::InvalidHost);
    }
    let text = std::str::from_utf8(bytes).map_err(|_| HeadError::InvalidHost)?;
    text.parse::<Authority>()
        .map(|_| ())
        .map_err(|_| HeadError::InvalidHost)
}

/// Whether a Host value is a plain name or IPv4 address with an optional port.
///
/// Nearly every request has one, and parsing an [`Authority`] allocates. This
/// accepts only values that parse as one; anything else takes the full parser.
fn is_plain_host(host: &[u8]) -> bool {
    let name = host
        .iter()
        .take_while(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
        .count();
    match &host[name..] {
        _ if name == 0 => false,
        [] => true,
        [b':', port @ ..] => (1..=4).contains(&port.len()) && port.iter().all(u8::is_ascii_digit),
        _ => false,
    }
}

pub(in crate::proto::h1) fn parse_content_length(headers: &HeaderMap) -> Result<Option<u64>, HeadError> {
    let mut parsed = None;
    let mut present = false;
    for value in headers.get_all(CONTENT_LENGTH) {
        present = true;
        for_each_list_member(value.as_bytes(), HeadError::InvalidContentLength, |member| {
            let member = trim_ows(member);
            if member.is_empty() || !member.iter().all(u8::is_ascii_digit) {
                return Err(HeadError::InvalidContentLength);
            }
            let value = member.iter().try_fold(0_u64, |value, digit| {
                value
                    .checked_mul(10)
                    .and_then(|value| value.checked_add(u64::from(digit - b'0')))
                    .ok_or(HeadError::InvalidContentLength)
            })?;
            if parsed.is_some_and(|parsed| parsed != value) {
                return Err(HeadError::AmbiguousMessageLength);
            }
            parsed = Some(value);
            Ok(())
        })?;
    }
    if present && parsed.is_none() {
        Err(HeadError::InvalidContentLength)
    } else {
        Ok(parsed)
    }
}

pub(in crate::proto::h1) fn parse_transfer_encoding(headers: &HeaderMap) -> Result<Option<TransferFraming>, HeadError> {
    let mut codings = 0_usize;
    let mut chunked_at = None;
    let mut unsupported = false;

    for value in headers.get_all(TRANSFER_ENCODING) {
        for_each_list_member(value.as_bytes(), HeadError::InvalidTransferEncoding, |member| {
            let member = trim_ows(member);
            let (coding, parameters) = split_coding(member)?;
            if !is_token(coding) {
                return Err(HeadError::InvalidTransferEncoding);
            }
            validate_transfer_parameters(parameters)?;

            codings = codings.checked_add(1).ok_or(HeadError::InvalidTransferEncoding)?;
            if coding.eq_ignore_ascii_case(b"chunked") {
                if chunked_at.is_some() || !parameters.is_empty() {
                    return Err(HeadError::InvalidTransferEncoding);
                }
                chunked_at = Some(codings);
            } else {
                unsupported = true;
            }
            Ok(())
        })?;
    }

    if codings == 0 {
        return Ok(None);
    }
    if chunked_at != Some(codings) {
        return Err(HeadError::InvalidTransferEncoding);
    }
    if unsupported {
        return Err(HeadError::UnsupportedTransferCoding);
    }
    Ok(Some(TransferFraming::Chunked))
}

fn split_coding(member: &[u8]) -> Result<(&[u8], &[u8]), HeadError> {
    let split = member.iter().position(|byte| *byte == b';').unwrap_or(member.len());
    let coding = trim_ows(&member[..split]);
    let parameters = &member[split..];
    if coding.is_empty() {
        Err(HeadError::InvalidTransferEncoding)
    } else {
        Ok((coding, parameters))
    }
}

fn validate_transfer_parameters(mut input: &[u8]) -> Result<(), HeadError> {
    while !input.is_empty() {
        if input[0] != b';' {
            return Err(HeadError::InvalidTransferEncoding);
        }
        input = trim_ows(&input[1..]);
        let name_len = input.iter().take_while(|byte| is_tchar(**byte)).count();
        if name_len == 0 {
            return Err(HeadError::InvalidTransferEncoding);
        }
        input = trim_ows(&input[name_len..]);
        if input.first() != Some(&b'=') {
            return Err(HeadError::InvalidTransferEncoding);
        }
        input = trim_ows(&input[1..]);

        let value_len = if input.first() == Some(&b'"') {
            quoted_string_len(input).ok_or(HeadError::InvalidTransferEncoding)?
        } else {
            let length = input.iter().take_while(|byte| is_tchar(**byte)).count();
            if length == 0 {
                return Err(HeadError::InvalidTransferEncoding);
            }
            length
        };
        input = trim_ows(&input[value_len..]);
        if !input.is_empty() && input[0] != b';' {
            return Err(HeadError::InvalidTransferEncoding);
        }
    }
    Ok(())
}

fn connection_options(headers: &HeaderMap) -> Result<ConnectionOptions, HeadError> {
    let mut options = ConnectionOptions::default();
    for value in headers.get_all(CONNECTION) {
        // Options are plain tokens, so a comma always separates members.
        // Recipients must ignore empty ones (RFC 9110, section 5.6.1.2).
        for token in value.as_bytes().split(|byte| *byte == b',').map(trim_ows) {
            if token.is_empty() {
                continue;
            }
            if !is_token(token) {
                return Err(HeadError::InvalidConnection);
            }
            if token.eq_ignore_ascii_case(b"close") {
                options.close = true;
            } else if token.eq_ignore_ascii_case(b"keep-alive") {
                options.keep_alive = true;
            } else if token.eq_ignore_ascii_case(b"upgrade") {
                options.upgrade = true;
            }
        }
    }
    Ok(options)
}

fn persistence(version: Version, options: ConnectionOptions) -> Persistence {
    if options.close || (version == Version::HTTP_10 && !options.keep_alive) {
        Persistence::Close
    } else {
        Persistence::Reusable
    }
}

fn expectation(headers: &HeaderMap, version: Version, received: bool) -> Result<Expectation, HeadError> {
    let mut continue_count = 0_usize;
    for value in headers.get_all(EXPECT) {
        for_each_list_member(value.as_bytes(), HeadError::InvalidExpectation, |member| {
            let token = trim_ows(member);
            if !token.eq_ignore_ascii_case(b"100-continue") {
                return Err(HeadError::InvalidExpectation);
            }
            continue_count = continue_count.checked_add(1).ok_or(HeadError::InvalidExpectation)?;
            Ok(())
        })?;
    }
    match (continue_count, version) {
        (0, _) => Ok(Expectation::None),
        (_, Version::HTTP_11) => Ok(Expectation::Continue),
        (_, Version::HTTP_10) if received => Ok(Expectation::None),
        _ => Err(HeadError::InvalidExpectation),
    }
}

/// A server may ignore Upgrade (RFC 9110, section 7.8), and must for HTTP/1.0.
/// Proxies often forward only one of Upgrade and its Connection option, so an
/// incomplete or malformed offer is an ordinary request, not an illegal one.
fn received_upgrade_intent(
    headers: &HeaderMap,
    connection: ConnectionOptions,
    version: Version,
) -> Option<UpgradeKind> {
    let offered = version == Version::HTTP_11
        && connection.upgrade
        && !connection.close
        && validate_upgrade_values(headers) == Ok(true);
    offered.then_some(UpgradeKind::Protocol)
}

fn upgrade_intent(headers: &HeaderMap, connection: ConnectionOptions) -> Result<Option<UpgradeKind>, HeadError> {
    let has_upgrade = validate_upgrade_values(headers)?;
    match (connection.upgrade, connection.close, has_upgrade) {
        (true, false, true) => Ok(Some(UpgradeKind::Protocol)),
        (false, _, false) => Ok(None),
        _ => Err(HeadError::InvalidUpgrade),
    }
}

fn validate_protocol_upgrade(headers: &HeaderMap, connection: ConnectionOptions) -> Result<(), HeadError> {
    if connection.upgrade && !connection.close && validate_upgrade_values(headers)? {
        Ok(())
    } else {
        Err(HeadError::InvalidUpgrade)
    }
}

fn validate_upgrade_values(headers: &HeaderMap) -> Result<bool, HeadError> {
    let mut protocols = 0_usize;
    for value in headers.get_all(UPGRADE) {
        for_each_list_member(value.as_bytes(), HeadError::InvalidUpgrade, |member| {
            let member = trim_ows(member);
            let mut parts = member.split(|byte| *byte == b'/');
            let protocol = parts.next().unwrap_or_default();
            let version = parts.next();
            if !is_token(protocol) || version.is_some_and(|version| !is_token(version)) || parts.next().is_some() {
                return Err(HeadError::InvalidUpgrade);
            }
            protocols = protocols.checked_add(1).ok_or(HeadError::InvalidUpgrade)?;
            Ok(())
        })?;
    }
    Ok(protocols != 0)
}

fn for_each_list_member(
    input: &[u8],
    error: HeadError,
    mut handle: impl FnMut(&[u8]) -> Result<(), HeadError>,
) -> Result<(), HeadError> {
    if input.is_empty() {
        return Err(error);
    }
    let mut start = 0;
    let mut quoted = false;
    let mut escaped = false;
    for (index, byte) in input.iter().copied().enumerate() {
        if escaped {
            escaped = false;
        } else if quoted && byte == b'\\' {
            escaped = true;
        } else if byte == b'"' {
            quoted = !quoted;
        } else if byte == b',' && !quoted {
            if index == start {
                return Err(error);
            }
            handle(&input[start..index])?;
            start = index + 1;
        }
    }
    if quoted || escaped || start == input.len() {
        return Err(error);
    }
    handle(&input[start..])
}

fn is_token(value: &[u8]) -> bool {
    !value.is_empty() && value.iter().all(|byte| is_tchar(*byte))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_needs_exactly_one_valid_host_wherever_it_is() {
        let check = |hosts: &[&'static str], version| {
            let mut results = Vec::new();
            // Before, between and behind other fields.
            for position in 0..3 {
                let mut headers = HeaderMap::new();
                for index in 0..3 {
                    if index == position {
                        for host in hosts {
                            headers.append(HOST, HeaderValue::from_static(host));
                        }
                    }
                    let other = [CONNECTION, CONTENT_LENGTH, http::header::ACCEPT][index].clone();
                    headers.append(other, HeaderValue::from_static(["close", "0", "*/*"][index]));
                }
                let target = Uri::from_static("/");
                let semantics = RequestSemantics::of(&Method::GET, &target, version, &headers, true);
                results.push(semantics.map(|semantics| {
                    assert_eq!(semantics.body, BodyMode::Fixed(0));
                    assert_eq!(semantics.persistence, Persistence::Close);
                }));
            }
            results.dedup();
            assert_eq!(results.len(), 1, "the position of {hosts:?} matters");
            results.remove(0)
        };
        for version in [Version::HTTP_10, Version::HTTP_11] {
            for valid in ["a.test", " a.test:80 ", "[::1]:80", "a_b"] {
                assert_eq!(check(&[valid], version), Ok(()), "{valid}");
            }
            for invalid in ["", " ", "a,b", "user@a.test", "a b", "a/b"] {
                assert_eq!(check(&[invalid], version), Err(HeadError::InvalidHost), "{invalid}");
            }
            for repeated in [&["a.test", "a.test"][..], &["a.test", "b.test", "a.test"]] {
                assert_eq!(check(repeated, version), Err(HeadError::InvalidHost));
            }
        }
        assert_eq!(check(&[], Version::HTTP_11), Err(HeadError::MissingHost));
        assert_eq!(check(&[], Version::HTTP_10), Ok(()));
    }

    #[test]
    fn every_target_has_one_form_and_only_its_methods() {
        let form =
            |method: &Method, target: &'static str| validate_request_target(method, &Uri::from_static(target)).ok();
        for (target, get, options, connect) in [
            ("/", Some(TargetForm::Origin), Some(TargetForm::Origin), None),
            ("/*?a=b", Some(TargetForm::Origin), Some(TargetForm::Origin), None),
            ("*", None, Some(TargetForm::Asterisk), None),
            (
                "http://a.test",
                Some(TargetForm::Absolute),
                Some(TargetForm::Absolute),
                None,
            ),
            (
                "http://a.test/b",
                Some(TargetForm::Absolute),
                Some(TargetForm::Absolute),
                None,
            ),
            ("a.test:80", None, None, Some(TargetForm::Authority)),
            ("a.test", None, None, None),
        ] {
            assert_eq!(form(&Method::GET, target), get, "GET {target}");
            assert_eq!(form(&Method::OPTIONS, target), options, "OPTIONS {target}");
            assert_eq!(form(&Method::CONNECT, target), connect, "CONNECT {target}");
        }
    }

    #[test]
    fn plain_hosts_are_a_subset_of_valid_authorities() {
        let parses = |host: &str| host.parse::<Authority>().is_ok();
        for plain in ["localhost", "example.test", "a-b.example:8080", "127.0.0.1:1", "X.Y"] {
            assert!(is_plain_host(plain.as_bytes()) && parses(plain), "{plain}");
        }
        for other in [
            "", ":80", "a:", "a:12345", "a:8o", "[::1]:80", "a_b", "a b", "a@b", "a/b", "a:1:2",
        ] {
            assert!(!is_plain_host(other.as_bytes()), "{other}");
        }
        // Every short value over the characters that matter.
        for number in 0..5_usize.pow(5) {
            let host: String = (0..5)
                .map(|digit| ['a', '1', '.', '-', ':'][number / 5_usize.pow(digit) % 5])
                .collect();
            assert!(!is_plain_host(host.as_bytes()) || parses(&host), "{host}");
        }
    }
}
