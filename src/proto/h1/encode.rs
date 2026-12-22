use super::inline::InlineBuf;
use super::{
    decode::validate_trailers,
    head::{HeadError, ResponseHead, parse_content_length, parse_transfer_encoding},
    header_case::HeaderCaseMap,
};
#[cfg(any(feature = "client", test))]
use super::head::{RequestHead, RequestSemantics};
use crate::body::{SizeHint, TrailerHint};
use crate::ext::ReasonPhrase;
use crate::error::{Error, ErrorDetail, ErrorKind, LimitKind};
use bytes::Bytes;
use http::{
    HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Version,
    header::{CONTENT_LENGTH, TRANSFER_ENCODING},
};
#[cfg(test)]
use http::Uri;
#[cfg(any(feature = "client", test))]
use http::header::HOST;
use std::fmt;
#[cfg(any(feature = "client", test))]
use std::fmt::Write as _;

/// Snapshot taken before polling the producer. Payload bounds and trailer
/// capability are independent of the selected wire framing.
#[derive(Clone, Copy, Debug)]
pub(super) struct BodyMetadata {
    pub(super) size: SizeHint,
    pub(super) trailers: TrailerHint,
}

#[cfg(test)]
impl BodyMetadata {
    fn exact(length: u64) -> Self {
        Self {
            size: SizeHint::with_exact(length),
            trailers: TrailerHint::None,
        }
    }

    fn unknown() -> Self {
        Self {
            size: SizeHint::new(),
            trailers: TrailerHint::MayHave,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct EncodeConfig {
    pub(super) max_head_bytes: usize,
    pub(super) max_trailer_bytes: usize,
    pub(super) title_case_headers: bool,
}

impl EncodeConfig {
    pub(super) const fn new(max_head_bytes: usize, max_trailer_bytes: usize) -> Self {
        assert!(
            max_head_bytes > 0 && max_trailer_bytes > 0,
            "encoder limits must be nonzero"
        );
        Self {
            max_head_bytes,
            max_trailer_bytes,
            title_case_headers: false,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum EncodeError {
    InvalidHead,
    InvalidFraming,
    LengthMismatch,
    BodyForbidden,
    TrailersForbidden,
    FrameAfterEnd,
    Unsupported,
    Limit(LimitKind),
    Allocation,
}

impl std::fmt::Display for EncodeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{self:?}")
    }
}

impl std::error::Error for EncodeError {}

impl From<EncodeError> for Error {
    fn from(error: EncodeError) -> Self {
        let kind = match error {
            EncodeError::Limit(_) | EncodeError::Allocation => ErrorKind::Limit,
            EncodeError::Unsupported => ErrorKind::Unsupported,
            _ => ErrorKind::LocalMessage,
        };
        Self::with_source(kind, "outgoing HTTP message cannot be encoded safely", error).classified(match error {
            EncodeError::Limit(limit) => Some(ErrorDetail::OutgoingLimit(limit)),
            EncodeError::Allocation => Some(ErrorDetail::Allocation),
            _ => None,
        })
    }
}

use super::BodyMode;

#[derive(Debug)]
pub(super) struct MessagePlan<H> {
    pub(super) bytes: Bytes,
    pub(super) head: H,
}

#[cfg(test)]
pub(super) fn encode_request_head(
    method: Method,
    target: Uri,
    version: Version,
    headers: HeaderMap,
    metadata: BodyMetadata,
    config: EncodeConfig,
) -> Result<MessagePlan<super::head::ValidatedRequestHead>, EncodeError> {
    let mut head = RequestHead {
        method,
        target,
        version,
        headers,
        header_case: None,
    };
    let (bytes, semantics) = prepare_request_head(&mut head, None, metadata, config)?;
    Ok(MessagePlan {
        bytes,
        head: semantics.attach(head),
    })
}

/// Encodes a request head, adding the fields that its framing needs. A head
/// that cannot be sent is left as the caller supplied it, so the request can be
/// returned.
#[cfg(any(feature = "client", test))]
pub(super) fn prepare_request_head(
    head: &mut RequestHead,
    original_case: Option<&HeaderCaseMap>,
    metadata: BodyMetadata,
    config: EncodeConfig,
) -> Result<(Bytes, RequestSemantics), EncodeError> {
    let declared_length = head.headers.contains_key(CONTENT_LENGTH);
    let declared_encoding = head.headers.contains_key(TRANSFER_ENCODING);
    let host = head.headers.get(HOST).cloned();
    let result = encode_request(head, original_case, metadata, config);
    if result.is_err() {
        if !declared_length {
            head.headers.remove(CONTENT_LENGTH);
        }
        if !declared_encoding {
            head.headers.remove(TRANSFER_ENCODING);
        }
        // An absolute-form target replaced a single Host value; repeated
        // values fail before that and are still in place.
        if let Some(host) = host
            && head.headers.get(HOST) != Some(&host)
        {
            head.headers.insert(HOST, host);
        }
    }
    result
}

#[cfg(any(feature = "client", test))]
fn encode_request(
    head: &mut RequestHead,
    original_case: Option<&HeaderCaseMap>,
    metadata: BodyMetadata,
    config: EncodeConfig,
) -> Result<(Bytes, RequestSemantics), EncodeError> {
    let mode = plan_request_framing(&head.method, &mut head.headers, head.version, metadata)?;
    let semantics = head.interpret(false).map_err(map_head_error)?;
    if semantics.body != mode {
        return Err(EncodeError::InvalidFraming);
    }

    // The start line's target is not measured up front; a URI rarely needs
    // more than one growth step beyond this estimate.
    let start_line = head.method.as_str().len() + 64;
    let mut writer = BoundedWriter::with_estimate(config.max_head_bytes, start_line + fields_len(&head.headers));
    writer.push(head.method.as_str().as_bytes())?;
    writer.push(b" ")?;
    write!(&mut writer, "{}", head.target)
        .map_err(|_| writer.failure.unwrap_or(EncodeError::Limit(LimitKind::HeadBytes)))?;
    writer.push(b" ")?;
    writer.push(version_bytes(head.version)?)?;
    writer.push(b"\r\n")?;
    write_headers(&mut writer, &head.headers, original_case, config.title_case_headers)?;
    writer.push(b"\r\n")?;
    Ok((writer.finish(), semantics))
}

#[cfg(test)]
pub(super) fn encode_response_head(
    status: StatusCode,
    version: Version,
    headers: HeaderMap,
    metadata: BodyMetadata,
    request_method: &Method,
    config: EncodeConfig,
) -> Result<MessagePlan<super::head::ValidatedResponseHead>, EncodeError> {
    prepare_response_head(status, version, headers, None, metadata, request_method, config)
}

/// Encodes a response head. `extensions` supplies the optional
/// [`HeaderCaseMap`] and [`ReasonPhrase`] of the outgoing response.
pub(super) fn prepare_response_head(
    status: StatusCode,
    version: Version,
    mut headers: HeaderMap,
    extensions: Option<&http::Extensions>,
    metadata: BodyMetadata,
    request_method: &Method,
    config: EncodeConfig,
) -> Result<MessagePlan<super::head::ValidatedResponseHead>, EncodeError> {
    // Tolerated from a peer, never sent.
    if status.as_u16() > 599 {
        return Err(EncodeError::InvalidHead);
    }
    let mode = plan_response_framing(&mut headers, version, status, metadata, request_method)?;
    let validated = ResponseHead {
        version,
        status,
        reason: None,
        headers,
        header_case: None,
    }
    .validate(request_method)
    .map_err(map_head_error)?;
    if validated.body != mode {
        return Err(EncodeError::InvalidFraming);
    }

    let original_case = extensions.and_then(|extensions| extensions.get::<HeaderCaseMap>());
    let reason = extensions.and_then(|extensions| extensions.get::<ReasonPhrase>());
    let reason = reason.map_or_else(
        || status.canonical_reason().unwrap_or("").as_bytes(),
        ReasonPhrase::as_bytes,
    );
    // "HTTP/1.1 " + status + " " + reason + CRLF.
    let start_line = 15 + reason.len();
    let mut writer = BoundedWriter::with_estimate(
        config.max_head_bytes,
        start_line + fields_len(&validated.head.headers),
    );
    writer.push(version_bytes(version)?)?;
    writer.push(b" ")?;
    writer.push(status.as_str().as_bytes())?;
    writer.push(b" ")?;
    writer.push(reason)?;
    writer.push(b"\r\n")?;
    write_headers(
        &mut writer,
        &validated.head.headers,
        original_case,
        config.title_case_headers,
    )?;
    writer.push(b"\r\n")?;

    Ok(MessagePlan {
        bytes: writer.finish(),
        head: validated,
    })
}

/// Whether requests with this method normally carry content. An unknown method
/// may, so it counts as one that does.
fn anticipates_content(method: &Method) -> bool {
    !matches!(
        *method,
        Method::GET | Method::HEAD | Method::DELETE | Method::OPTIONS | Method::TRACE | Method::CONNECT
    )
}

fn plan_request_framing(
    method: &Method,
    headers: &mut HeaderMap,
    version: Version,
    metadata: BodyMetadata,
) -> Result<BodyMode, EncodeError> {
    if metadata.trailers == TrailerHint::None
        && let Some(length) = metadata.size.exact()
    {
        // A zero length tells the peer nothing when no content is expected
        // (RFC 9110, section 8.6). A length the caller supplied is kept.
        let declared = headers.contains_key(CONTENT_LENGTH) || headers.contains_key(TRANSFER_ENCODING);
        if length == 0 && !declared && !anticipates_content(method) {
            return Ok(BodyMode::None);
        }
        set_exact_length(headers, length)?;
        return Ok(BodyMode::Fixed(length));
    }
    if let Some(length) = declared_length(headers, metadata)? {
        return Ok(BodyMode::Fixed(length));
    }
    if version != Version::HTTP_11 {
        return Err(EncodeError::Unsupported);
    }
    set_chunked(headers)?;
    Ok(BodyMode::Chunked)
}

fn plan_response_framing(
    headers: &mut HeaderMap,
    version: Version,
    status: StatusCode,
    metadata: BodyMetadata,
    request_method: &Method,
) -> Result<BodyMode, EncodeError> {
    let tunnel = request_method == Method::CONNECT && status.is_success();
    let strictly_forbidden = status.is_informational() || status == StatusCode::NO_CONTENT;

    if tunnel || strictly_forbidden {
        if metadata.size.exact() != Some(0) || metadata.trailers != TrailerHint::None {
            return Err(EncodeError::BodyForbidden);
        }
        if headers.contains_key(CONTENT_LENGTH) || headers.contains_key(TRANSFER_ENCODING) {
            return Err(EncodeError::BodyForbidden);
        }
        return Ok(BodyMode::None);
    }

    if status == StatusCode::NOT_MODIFIED {
        // A 304 has no content. Never synthesize Content-Length: a caller may
        // supply one only when it equals the corresponding 200 representation
        // length, which this layer cannot know.
        if headers.contains_key(TRANSFER_ENCODING) {
            return Err(EncodeError::InvalidFraming);
        }
        parse_content_length(headers).map_err(map_head_error)?;
        return Ok(BodyMode::None);
    }

    if request_method == Method::HEAD {
        // HEAD describes the corresponding representation, but no producer
        // frames are sent and its payload bounds are not consumed.
        plan_head_framing(headers, version, metadata)?;
        return Ok(BodyMode::None);
    }

    if status == StatusCode::RESET_CONTENT {
        // 205 carries no message body. Unlike 204, RFC 9112 does not treat it
        // as terminated by the header block, so a zero Content-Length stops a
        // peer from reading until the connection closes.
        if metadata.size.exact() != Some(0)
            || metadata.trailers != TrailerHint::None
            || headers.contains_key(TRANSFER_ENCODING)
        {
            return Err(EncodeError::BodyForbidden);
        }
        set_exact_length(headers, 0)?;
        return Ok(BodyMode::None);
    }

    plan_representation_framing(headers, version, metadata)
}

/// Framing fields of a HEAD response. An empty body says nothing about the
/// representation: a gateway only has the origin's fields, and a handler may
/// skip producing one. Fields supplied with it are sent as they are, and none
/// are invented.
fn plan_head_framing(headers: &mut HeaderMap, version: Version, metadata: BodyMetadata) -> Result<(), EncodeError> {
    if metadata.size.exact() != Some(0) || metadata.trailers != TrailerHint::None {
        return plan_representation_framing(headers, version, metadata).map(drop);
    }
    let length = parse_content_length(headers).map_err(map_head_error)?;
    if parse_transfer_encoding(headers).map_err(map_head_error)?.is_some() {
        if length.is_some() {
            return Err(EncodeError::InvalidFraming);
        }
        if version != Version::HTTP_11 {
            headers.remove(TRANSFER_ENCODING);
        }
    }
    Ok(())
}

fn plan_representation_framing(
    headers: &mut HeaderMap,
    version: Version,
    metadata: BodyMetadata,
) -> Result<BodyMode, EncodeError> {
    if metadata.trailers == TrailerHint::None
        && let Some(length) = metadata.size.exact()
    {
        set_exact_length(headers, length)?;
        return Ok(BodyMode::Fixed(length));
    }
    if let Some(length) = declared_length(headers, metadata)? {
        return Ok(BodyMode::Fixed(length));
    }
    if version == Version::HTTP_11 {
        set_chunked(headers)?;
        return Ok(BodyMode::Chunked);
    }
    // HTTP/1.0 has no chunked coding, so closing the connection ends the body.
    // A forwarded response can still name the coding it was received with.
    if parse_transfer_encoding(headers).map_err(map_head_error)?.is_some() {
        headers.remove(TRANSFER_ENCODING);
    }
    Ok(BodyMode::UntilEof)
}

fn set_exact_length(headers: &mut HeaderMap, length: u64) -> Result<(), EncodeError> {
    if parse_transfer_encoding(headers).map_err(map_head_error)?.is_some() {
        return Err(EncodeError::InvalidFraming);
    }
    if let Some(declared) = parse_content_length(headers).map_err(map_head_error)? {
        return if declared == length {
            Ok(())
        } else {
            Err(EncodeError::LengthMismatch)
        };
    }
    headers.insert(CONTENT_LENGTH, HeaderValue::from(length));
    Ok(())
}

/// The Content-Length supplied with a body that does not know its own size, as
/// after a data mapping. It is a promise by the caller, which [`BodyEncoder`]
/// enforces: a body that breaks it fails the exchange.
fn declared_length(headers: &HeaderMap, metadata: BodyMetadata) -> Result<Option<u64>, EncodeError> {
    let Some(length) = parse_content_length(headers).map_err(map_head_error)? else {
        return Ok(None);
    };
    if headers.contains_key(TRANSFER_ENCODING) {
        return Err(EncodeError::InvalidFraming);
    }
    if length < metadata.size.lower() || metadata.size.upper().is_some_and(|upper| length > upper) {
        return Err(EncodeError::LengthMismatch);
    }
    Ok(Some(length))
}

/// The caller has already ruled out a supplied Content-Length.
fn set_chunked(headers: &mut HeaderMap) -> Result<(), EncodeError> {
    if parse_transfer_encoding(headers).map_err(map_head_error)?.is_none() {
        headers.insert(TRANSFER_ENCODING, HeaderValue::from_static("chunked"));
    }
    Ok(())
}

fn map_head_error(error: HeadError) -> EncodeError {
    match error {
        HeadError::Limit(limit) => EncodeError::Limit(match limit {
            super::head::HeadLimit::Bytes => LimitKind::HeadBytes,
            super::head::HeadLimit::Headers => LimitKind::HeaderCount,
            super::head::HeadLimit::HeaderMap => LimitKind::HeadMapCapacity,
        }),
        HeadError::UnsupportedTransferCoding | HeadError::UnsupportedVersion => EncodeError::Unsupported,
        HeadError::AmbiguousMessageLength | HeadError::InvalidContentLength | HeadError::InvalidTransferEncoding => {
            EncodeError::InvalidFraming
        }
        _ => EncodeError::InvalidHead,
    }
}

fn version_bytes(version: Version) -> Result<&'static [u8], EncodeError> {
    match version {
        Version::HTTP_10 => Ok(b"HTTP/1.0"),
        Version::HTTP_11 => Ok(b"HTTP/1.1"),
        _ => Err(EncodeError::Unsupported),
    }
}

fn write_headers(
    writer: &mut BoundedWriter,
    headers: &HeaderMap,
    original_case: Option<&HeaderCaseMap>,
    title_case: bool,
) -> Result<(), EncodeError> {
    if let Some(original) = original_case {
        for name in headers.keys() {
            let mut spellings = original.get_all(name);
            for value in headers.get_all(name) {
                write_header_name(writer, name, spellings.next().map(Bytes::as_ref), title_case)?;
                writer.push(b": ")?;
                writer.push(value.as_bytes())?;
                writer.push(b"\r\n")?;
            }
        }
    } else {
        for (name, value) in headers {
            write_header_name(writer, name, None, title_case)?;
            writer.push(b": ")?;
            writer.push(value.as_bytes())?;
            writer.push(b"\r\n")?;
        }
    }
    Ok(())
}

fn write_header_name(
    writer: &mut BoundedWriter,
    name: &HeaderName,
    original: Option<&[u8]>,
    title_case: bool,
) -> Result<(), EncodeError> {
    if let Some(original) = original {
        writer.push(original)
    } else if title_case {
        writer.push_title_case(name.as_str().as_bytes())
    } else {
        writer.push(name.as_str().as_bytes())
    }
}

#[derive(Debug)]
struct BoundedWriter {
    kind: LimitKind,
    failure: Option<EncodeError>,
    bytes: Vec<u8>,
    limit: usize,
}

/// Encoded size of a field block, including each field's separator and CRLF
/// and the terminating blank line.
fn fields_len(headers: &HeaderMap) -> usize {
    headers
        .iter()
        .map(|(name, value)| name.as_str().len() + value.len() + 4)
        .fold(2, usize::saturating_add)
}

impl BoundedWriter {
    /// Preallocates for the expected output, never beyond the encoding limit,
    /// so a typical head is encoded into a single allocation.
    fn with_estimate(limit: usize, estimate: usize) -> Self {
        let mut writer = Self::new(limit);
        // An allocation failure here is reported by the first push instead.
        let _ = writer.bytes.try_reserve_exact(estimate.min(limit));
        writer
    }

    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
            kind: LimitKind::HeadBytes,
            failure: None,
        }
    }

    fn push(&mut self, value: &[u8]) -> Result<(), EncodeError> {
        let length = self
            .bytes
            .len()
            .checked_add(value.len())
            .ok_or(EncodeError::Limit(self.kind))?;
        if length > self.limit {
            return Err(EncodeError::Limit(self.kind));
        }
        self.bytes
            .try_reserve(value.len())
            .map_err(|_| EncodeError::Allocation)?;
        self.bytes.extend_from_slice(value);
        Ok(())
    }

    fn push_title_case(&mut self, value: &[u8]) -> Result<(), EncodeError> {
        let length = self
            .bytes
            .len()
            .checked_add(value.len())
            .ok_or(EncodeError::Limit(self.kind))?;
        if length > self.limit {
            return Err(EncodeError::Limit(self.kind));
        }
        self.bytes
            .try_reserve(value.len())
            .map_err(|_| EncodeError::Allocation)?;
        let mut capitalize = true;
        for &byte in value {
            self.bytes
                .push(if capitalize { byte.to_ascii_uppercase() } else { byte });
            capitalize = byte == b'-';
        }
        Ok(())
    }

    fn finish(self) -> Bytes {
        Bytes::from(self.bytes)
    }
}

impl fmt::Write for BoundedWriter {
    #[inline]
    fn write_str(&mut self, value: &str) -> fmt::Result {
        self.push(value.as_bytes()).map_err(|error| {
            self.failure = Some(error);
            fmt::Error
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct DataFraming {
    pub(super) prefix: InlineBuf<CHUNK_PREFIX_CAPACITY>,
    pub(super) suffix: Bytes,
}

const CHUNK_PREFIX_CAPACITY: usize = usize::BITS as usize / 4 + 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BodyState {
    None,
    Fixed,
    Chunked,
    CloseDelimited,
    Done,
    Failed(EncodeError),
}

#[derive(Debug)]
pub(super) struct BodyEncoder {
    state: BodyState,
    max_trailer_bytes: usize,
    title_case_headers: bool,
    remaining_lower: u64,
    remaining_upper: Option<u64>,
    trailers: TrailerHint,
}

impl BodyEncoder {
    pub(super) fn new(mode: BodyMode, metadata: BodyMetadata, config: EncodeConfig) -> Result<Self, EncodeError> {
        let size = match mode {
            BodyMode::Fixed(length) => {
                if length < metadata.size.lower() || metadata.size.upper().is_some_and(|upper| length > upper) {
                    return Err(EncodeError::InvalidFraming);
                }
                // The length on the wire binds even a body with looser bounds.
                SizeHint::with_exact(length)
            }
            _ => metadata.size,
        };
        let state = match mode {
            BodyMode::None => BodyState::None,
            BodyMode::Fixed(_) => BodyState::Fixed,
            BodyMode::Chunked => BodyState::Chunked,
            BodyMode::UntilEof => BodyState::CloseDelimited,
        };
        Ok(Self {
            state,
            max_trailer_bytes: config.max_trailer_bytes,
            title_case_headers: config.title_case_headers,
            remaining_lower: size.lower(),
            remaining_upper: size.upper(),
            trailers: metadata.trailers,
        })
    }

    pub(super) fn data(&mut self, length: usize) -> Result<DataFraming, EncodeError> {
        // Validate before returning framing: no bytes from a violating frame
        // may be submitted to I/O. Terminal errors remain sticky.
        match self.state {
            BodyState::Failed(error) => return Err(error),
            BodyState::Done => return self.fail(EncodeError::FrameAfterEnd),
            BodyState::None => return self.fail(EncodeError::BodyForbidden),
            _ => {}
        }
        let Ok(length64) = u64::try_from(length) else {
            return self.fail(EncodeError::LengthMismatch);
        };
        if self.remaining_upper.is_some_and(|upper| length64 > upper) {
            return self.fail(EncodeError::LengthMismatch);
        }
        self.remaining_lower = self.remaining_lower.saturating_sub(length64);
        self.remaining_upper = self.remaining_upper.map(|upper| upper - length64);
        match self.state {
            BodyState::None => self.fail(EncodeError::BodyForbidden),
            BodyState::Fixed => Ok(DataFraming {
                prefix: InlineBuf::empty(),
                suffix: Bytes::new(),
            }),
            BodyState::Chunked if length == 0 => Ok(DataFraming {
                prefix: InlineBuf::empty(),
                suffix: Bytes::new(),
            }),
            BodyState::Chunked => Ok(DataFraming {
                prefix: chunk_prefix(length),
                suffix: Bytes::from_static(b"\r\n"),
            }),
            BodyState::CloseDelimited => Ok(DataFraming {
                prefix: InlineBuf::empty(),
                suffix: Bytes::new(),
            }),
            BodyState::Done => self.fail(EncodeError::FrameAfterEnd),
            BodyState::Failed(error) => Err(error),
        }
    }

    /// Finish wire framing with trailers. The driver must still check that the
    /// producer ends successfully before marking its direction reusable; a late
    /// error or another frame invalidates the exchange even after this output.
    pub(super) fn trailers(&mut self, trailers: &HeaderMap) -> Result<Bytes, EncodeError> {
        match self.state {
            BodyState::Failed(error) => return Err(error),
            BodyState::Done => return self.fail(EncodeError::FrameAfterEnd),
            BodyState::Chunked | BodyState::Fixed | BodyState::CloseDelimited => {}
            _ => return self.fail(EncodeError::TrailersForbidden),
        }
        if self.remaining_lower != 0 {
            return self.fail(EncodeError::LengthMismatch);
        }
        if self.trailers == TrailerHint::None || validate_trailers(trailers).is_err() {
            return self.fail(EncodeError::TrailersForbidden);
        }
        // Only the chunked coding has a place for trailers. They are optional
        // metadata that a sender may discard (RFC 9110, section 6.5.1).
        if self.state != BodyState::Chunked {
            self.state = BodyState::Done;
            return Ok(Bytes::new());
        }
        let mut writer = BoundedWriter::with_estimate(self.max_trailer_bytes, 3 + fields_len(trailers));
        writer.kind = LimitKind::TrailerBytes;
        if let Err(error) = writer
            .push(b"0\r\n")
            .and_then(|()| write_headers(&mut writer, trailers, None, self.title_case_headers))
            .and_then(|()| writer.push(b"\r\n"))
        {
            return self.fail(error);
        }
        self.state = BodyState::Done;
        Ok(writer.finish())
    }

    pub(super) fn finish(&mut self) -> Result<Bytes, EncodeError> {
        match self.state {
            BodyState::Failed(error) => return Err(error),
            BodyState::Done => return self.fail(EncodeError::FrameAfterEnd),
            BodyState::None => {}
            _ if self.remaining_lower != 0 => return self.fail(EncodeError::LengthMismatch),
            _ => {}
        }
        match self.state {
            BodyState::None | BodyState::Fixed | BodyState::CloseDelimited => {
                self.state = BodyState::Done;
                Ok(Bytes::new())
            }
            BodyState::Chunked => {
                self.state = BodyState::Done;
                Ok(Bytes::from_static(b"0\r\n\r\n"))
            }
            BodyState::Done => self.fail(EncodeError::FrameAfterEnd),
            BodyState::Failed(error) => Err(error),
        }
    }

    fn fail<T>(&mut self, error: EncodeError) -> Result<T, EncodeError> {
        self.state = BodyState::Failed(error);
        Err(error)
    }
}

fn chunk_prefix(mut length: usize) -> InlineBuf<CHUNK_PREFIX_CAPACITY> {
    const HEX: &[u8; 16] = b"0123456789abcdef";

    let digits = (usize::BITS - length.leading_zeros()).div_ceil(4) as usize;
    let mut bytes = [0; CHUNK_PREFIX_CAPACITY];
    let mut cursor = digits;
    while cursor > 0 {
        cursor -= 1;
        bytes[cursor] = HEX[length & 0x0f];
        length >>= 4;
    }
    bytes[digits] = b'\r';
    bytes[digits + 1] = b'\n';
    InlineBuf::from_parts(bytes, digits + 2)
}

#[cfg(test)]
mod tests {
    use super::super::UpgradeKind;
    use super::*;
    use crate::proto::h1::{
        decode::{BodyDecoder, DecodeOutcome},
        head::{HeadLimits, HeadParser, RequestRole, ResponseRole},
    };
    use http::{
        HeaderValue,
        header::{CONNECTION, HOST, UPGRADE},
    };
    use karmaio::buf::IoBuf;

    const LIMITS: EncodeConfig = EncodeConfig::new(4096, 4096);

    #[test]
    fn public_encoding_details_keep_direction_and_allocation_failure() {
        for kind in [
            LimitKind::HeadBytes,
            LimitKind::HeaderCount,
            LimitKind::HeadMapCapacity,
            LimitKind::TrailerBytes,
        ] {
            assert_eq!(
                Error::from(EncodeError::Limit(kind)).detail(),
                Some(ErrorDetail::OutgoingLimit(kind))
            );
        }
        assert_eq!(
            Error::from(EncodeError::Allocation).detail(),
            Some(ErrorDetail::Allocation)
        );
        let mut encoder =
            BodyEncoder::new(BodyMode::Chunked, BodyMetadata::unknown(), EncodeConfig::new(4096, 1)).unwrap();
        let mut trailers = HeaderMap::new();
        trailers.insert("x-end", HeaderValue::from_static("yes"));
        assert_eq!(
            Error::from(encoder.trailers(&trailers).unwrap_err()).detail(),
            Some(ErrorDetail::OutgoingLimit(LimitKind::TrailerBytes))
        );
    }

    #[test]
    fn request_and_response_heads_round_trip() {
        let mut request_headers = HeaderMap::new();
        request_headers.insert(HOST, HeaderValue::from_static("example.test"));
        let request = encode_request_head(
            Method::POST,
            "/items".parse().unwrap(),
            Version::HTTP_11,
            request_headers,
            BodyMetadata::exact(4),
            LIMITS,
        )
        .unwrap();
        assert_eq!(request.head.body, BodyMode::Fixed(4));
        let mut parser = HeadParser::<RequestRole>::request(HeadLimits::new(4096, 16));
        let consumed = parser
            .head_len(&request.bytes)
            .unwrap()
            .expect("complete encoded request");
        let head = parser
            .parse_shared(Bytes::copy_from_slice(&request.bytes[..consumed]))
            .unwrap();
        assert_eq!(head.validate().unwrap().body, BodyMode::Fixed(4));

        let response = encode_response_head(
            StatusCode::OK,
            Version::HTTP_11,
            HeaderMap::new(),
            BodyMetadata::unknown(),
            &Method::GET,
            LIMITS,
        )
        .unwrap();
        assert_eq!(response.head.body, BodyMode::Chunked);
        let mut parser = HeadParser::<ResponseRole>::response(HeadLimits::new(4096, 16));
        let consumed = parser
            .head_len(&response.bytes)
            .unwrap()
            .expect("complete encoded response");
        let head = parser
            .parse_shared(Bytes::copy_from_slice(&response.bytes[..consumed]))
            .unwrap();
        assert_eq!(head.validate(&Method::GET).unwrap().body, BodyMode::Chunked);
    }

    #[test]
    fn empty_requests_declare_a_length_only_when_the_method_expects_content() {
        let encode = |method: &str, declared: Option<&'static str>, length| {
            let mut headers = HeaderMap::new();
            headers.insert(HOST, HeaderValue::from_static("example.test"));
            if let Some(declared) = declared {
                headers.insert(CONTENT_LENGTH, HeaderValue::from_static(declared));
            }
            let target = if method == "CONNECT" { "example.test:80" } else { "/" };
            encode_request_head(
                method.parse().unwrap(),
                target.parse().unwrap(),
                Version::HTTP_11,
                headers,
                BodyMetadata::exact(length),
                LIMITS,
            )
        };
        for method in ["GET", "HEAD", "DELETE", "OPTIONS", "TRACE", "CONNECT"] {
            let plan = encode(method, None, 0).unwrap();
            assert_eq!(plan.head.body, BodyMode::None, "{method}");
            assert!(!plan.head.head.headers.contains_key(CONTENT_LENGTH), "{method}");
        }
        for method in ["POST", "PUT", "PATCH", "QUERY"] {
            let plan = encode(method, None, 0).unwrap();
            assert_eq!(plan.head.body, BodyMode::Fixed(0), "{method}");
            assert_eq!(plan.head.head.headers[CONTENT_LENGTH], "0", "{method}");
        }
        // Content and lengths the caller declares are framed for every method.
        assert_eq!(encode("DELETE", None, 3).unwrap().head.body, BodyMode::Fixed(3));
        assert_eq!(encode("GET", Some("0"), 0).unwrap().head.body, BodyMode::Fixed(0));
        assert_eq!(encode("GET", Some("3"), 0).unwrap_err(), EncodeError::LengthMismatch);
    }

    #[test]
    fn exact_headers_must_match_body_length() {
        let mut headers = HeaderMap::new();
        headers.insert(HOST, HeaderValue::from_static("example.test"));
        headers.insert(CONTENT_LENGTH, HeaderValue::from_static("3"));
        assert_eq!(
            encode_request_head(
                Method::POST,
                "/".parse().unwrap(),
                Version::HTTP_11,
                headers,
                BodyMetadata::exact(4),
                LIMITS
            )
            .unwrap_err(),
            EncodeError::LengthMismatch
        );
    }

    #[test]
    fn response_statuses_outside_the_valid_range_are_not_sent() {
        let encode = |status: u16| {
            encode_response_head(
                StatusCode::from_u16(status).unwrap(),
                Version::HTTP_11,
                HeaderMap::new(),
                BodyMetadata::exact(0),
                &Method::GET,
                LIMITS,
            )
        };
        assert!(encode(599).is_ok());
        assert_eq!(encode(600).unwrap_err(), EncodeError::InvalidHead);
    }

    #[test]
    fn forbidden_responses_and_upgrades_are_validated() {
        for status in [StatusCode::NO_CONTENT, StatusCode::RESET_CONTENT] {
            assert_eq!(
                encode_response_head(
                    status,
                    Version::HTTP_11,
                    HeaderMap::new(),
                    BodyMetadata::exact(1),
                    &Method::GET,
                    LIMITS
                )
                .unwrap_err(),
                EncodeError::BodyForbidden
            );
        }
        assert_eq!(
            encode_response_head(
                StatusCode::NO_CONTENT,
                Version::HTTP_11,
                HeaderMap::new(),
                BodyMetadata::exact(0),
                &Method::GET,
                LIMITS
            )
            .unwrap()
            .head
            .body,
            BodyMode::None
        );
        let reset = encode_response_head(
            StatusCode::RESET_CONTENT,
            Version::HTTP_11,
            HeaderMap::new(),
            BodyMetadata::exact(0),
            &Method::GET,
            LIMITS,
        )
        .unwrap();
        assert_eq!(reset.head.body, BodyMode::None);
        assert!(reset.bytes.windows(19).any(|bytes| bytes == b"content-length: 0\r\n"));
        let mut upgrade = HeaderMap::new();
        upgrade.insert(CONNECTION, HeaderValue::from_static("upgrade"));
        upgrade.insert(UPGRADE, HeaderValue::from_static("websocket"));
        assert_eq!(
            encode_response_head(
                StatusCode::SWITCHING_PROTOCOLS,
                Version::HTTP_11,
                upgrade,
                BodyMetadata::exact(0),
                &Method::GET,
                LIMITS
            )
            .unwrap()
            .head
            .upgrade,
            Some(UpgradeKind::Protocol)
        );
    }

    #[test]
    fn title_case_capitalizes_each_field_name_word_without_growing_it() {
        let mut writer = BoundedWriter::new(11);
        writer.push_title_case(b"x-http-etag").unwrap();
        assert_eq!(writer.finish(), "X-Http-Etag");

        let mut limited = BoundedWriter::new(10);
        assert_eq!(
            limited.push_title_case(b"x-http-etag").unwrap_err(),
            EncodeError::Limit(LimitKind::HeadBytes)
        );
    }

    #[test]
    fn public_error_preserves_encoding_category_and_source() {
        let error: Error = EncodeError::Unsupported.into();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
        assert!(std::error::Error::source(&error).is_some_and(|source| source.is::<EncodeError>()));
    }

    #[test]
    fn body_encoder_frames_fixed_chunked_and_trailers() {
        let mut fixed = BodyEncoder::new(BodyMode::Fixed(4), BodyMetadata::exact(4), LIMITS).unwrap();
        assert_eq!(
            fixed.data(4).unwrap(),
            DataFraming {
                prefix: InlineBuf::empty(),
                suffix: Bytes::new()
            }
        );
        assert!(fixed.finish().unwrap().is_empty());

        let mut chunked = BodyEncoder::new(BodyMode::Chunked, BodyMetadata::unknown(), LIMITS).unwrap();
        let frame = chunked.data(10).unwrap();
        assert_eq!(frame.prefix.as_init(), b"a\r\n");
        assert_eq!(frame.suffix, b"\r\n"[..]);
        let mut trailers = HeaderMap::new();
        trailers.insert("x-checksum", HeaderValue::from_static("good"));
        let ending = chunked.trailers(&trailers).unwrap();
        assert_eq!(ending, "0\r\nx-checksum: good\r\n\r\n");

        let mut decoder = BodyDecoder::new(BodyMode::Chunked);
        let wire = [b"a\r\n".as_slice(), b"0123456789\r\n", ending.as_ref()].concat();
        assert!(matches!(
            decoder.decode(&wire, false).unwrap(),
            DecodeOutcome::Data { .. }
        ));
    }

    #[test]
    fn chunk_prefix_encodes_platform_length_boundaries() {
        assert_eq!(chunk_prefix(1).as_init(), b"1\r\n");
        assert_eq!(chunk_prefix(0x1234_abcd).as_init(), b"1234abcd\r\n");
        assert_eq!(
            chunk_prefix(usize::MAX).as_init(),
            format!("{:x}\r\n", usize::MAX).as_bytes()
        );
    }

    #[test]
    fn body_encoder_rejects_length_and_frame_order_violations() {
        let mut too_many = BodyEncoder::new(BodyMode::Fixed(1), BodyMetadata::exact(1), LIMITS).unwrap();
        assert_eq!(too_many.data(2).unwrap_err(), EncodeError::LengthMismatch);
        let mut too_few = BodyEncoder::new(BodyMode::Fixed(2), BodyMetadata::exact(2), LIMITS).unwrap();
        too_few.data(1).unwrap();
        assert_eq!(too_few.finish().unwrap_err(), EncodeError::LengthMismatch);
        let mut none = BodyEncoder::new(BodyMode::None, BodyMetadata::exact(0), LIMITS).unwrap();
        assert_eq!(none.data(0).unwrap_err(), EncodeError::BodyForbidden);
        let mut chunked = BodyEncoder::new(BodyMode::Chunked, BodyMetadata::unknown(), LIMITS).unwrap();
        chunked.finish().unwrap();
        assert_eq!(chunked.data(1).unwrap_err(), EncodeError::FrameAfterEnd);
    }

    #[test]
    fn exact_length_trailers_select_chunked_and_preserve_payload_bounds() {
        let metadata = BodyMetadata {
            size: SizeHint::with_exact(4),
            trailers: TrailerHint::MayHave,
        };
        let mut headers = HeaderMap::new();
        headers.insert(HOST, HeaderValue::from_static("example.test"));
        let request = encode_request_head(
            Method::POST,
            "/".parse().unwrap(),
            Version::HTTP_11,
            headers.clone(),
            metadata,
            LIMITS,
        )
        .unwrap();
        let response = encode_response_head(
            StatusCode::OK,
            Version::HTTP_11,
            HeaderMap::new(),
            metadata,
            &Method::GET,
            LIMITS,
        )
        .unwrap();
        for (bytes, mode) in [(request.bytes, request.head.body), (response.bytes, response.head.body)] {
            assert_eq!(mode, BodyMode::Chunked);
            assert!(bytes.windows(28).any(|b| b == b"transfer-encoding: chunked\r\n"));
            let mut encoder = BodyEncoder::new(mode, metadata, LIMITS).unwrap();
            encoder.data(4).unwrap();
            let mut trailers = HeaderMap::new();
            trailers.insert("x-checksum", HeaderValue::from_static("good"));
            assert_eq!(encoder.trailers(&trailers).unwrap(), "0\r\nx-checksum: good\r\n\r\n");
            assert_eq!(encoder.data(0).unwrap_err(), EncodeError::FrameAfterEnd);
        }
        // A length and the coding that carries trailers exclude each other.
        headers.insert(CONTENT_LENGTH, HeaderValue::from_static("4"));
        headers.insert(TRANSFER_ENCODING, HeaderValue::from_static("chunked"));
        assert_eq!(
            encode_request_head(
                Method::POST,
                "/".parse().unwrap(),
                Version::HTTP_11,
                headers,
                metadata,
                LIMITS
            )
            .unwrap_err(),
            EncodeError::InvalidFraming
        );
        let mut short = BodyEncoder::new(BodyMode::Chunked, metadata, LIMITS).unwrap();
        short.data(3).unwrap();
        assert_eq!(
            short.trailers(&HeaderMap::new()).unwrap_err(),
            EncodeError::LengthMismatch
        );
        assert_eq!(short.data(1).unwrap_err(), EncodeError::LengthMismatch);
        let mut long = BodyEncoder::new(BodyMode::Chunked, metadata, LIMITS).unwrap();
        assert_eq!(long.data(5).unwrap_err(), EncodeError::LengthMismatch);
        let mut unfinished = BodyEncoder::new(BodyMode::Chunked, metadata, LIMITS).unwrap();
        assert_eq!(unfinished.finish().unwrap_err(), EncodeError::LengthMismatch);
        let mut no_trailers = BodyEncoder::new(BodyMode::Chunked, metadata, LIMITS).unwrap();
        no_trailers.data(4).unwrap();
        assert_eq!(no_trailers.finish().unwrap(), "0\r\n\r\n");
    }

    #[test]
    fn bounded_unknown_payloads_and_trailer_promises_are_enforced() {
        let metadata = BodyMetadata {
            size: SizeHint::with_bounds(2, Some(4)).unwrap(),
            trailers: TrailerHint::None,
        };
        for mode in [BodyMode::Chunked, BodyMode::UntilEof] {
            let mut short = BodyEncoder::new(mode, metadata, LIMITS).unwrap();
            short.data(1).unwrap();
            assert_eq!(short.finish().unwrap_err(), EncodeError::LengthMismatch);
            let mut long = BodyEncoder::new(mode, metadata, LIMITS).unwrap();
            long.data(3).unwrap();
            assert_eq!(long.data(2).unwrap_err(), EncodeError::LengthMismatch);
            let mut valid = BodyEncoder::new(mode, metadata, LIMITS).unwrap();
            valid.data(3).unwrap();
            valid.finish().unwrap();
        }
        let mut encoder = BodyEncoder::new(BodyMode::Chunked, metadata, LIMITS).unwrap();
        encoder.data(2).unwrap();
        assert_eq!(
            encoder.trailers(&HeaderMap::new()).unwrap_err(),
            EncodeError::TrailersForbidden
        );
    }

    #[test]
    fn head_preserves_representation_length_and_304_never_synthesizes_one() {
        let metadata = BodyMetadata::exact(123);
        let head = encode_response_head(
            StatusCode::OK,
            Version::HTTP_11,
            HeaderMap::new(),
            metadata,
            &Method::HEAD,
            LIMITS,
        )
        .unwrap();
        assert_eq!(head.head.body, BodyMode::None);
        assert!(head.bytes.windows(21).any(|b| b == b"content-length: 123\r\n"));
        let mut encoder = BodyEncoder::new(head.head.body, metadata, LIMITS).unwrap();
        assert!(encoder.finish().unwrap().is_empty());

        let metadata = BodyMetadata::exact(0);
        let not_modified = encode_response_head(
            StatusCode::NOT_MODIFIED,
            Version::HTTP_11,
            HeaderMap::new(),
            metadata,
            &Method::GET,
            LIMITS,
        )
        .unwrap();
        assert_eq!(not_modified.head.body, BodyMode::None);
        assert!(!not_modified.bytes.windows(14).any(|b| b == b"content-length"));
        let mut encoder = BodyEncoder::new(not_modified.head.body, metadata, LIMITS).unwrap();
        assert!(encoder.finish().unwrap().is_empty());

        let metadata = BodyMetadata::exact(123);
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_LENGTH, HeaderValue::from_static("123"));
        let supplied = encode_response_head(
            StatusCode::NOT_MODIFIED,
            Version::HTTP_11,
            headers,
            metadata,
            &Method::GET,
            LIMITS,
        )
        .unwrap();
        assert_eq!(supplied.head.body, BodyMode::None);
        assert!(supplied.bytes.windows(21).any(|b| b == b"content-length: 123\r\n"));

        let mut headers = HeaderMap::new();
        headers.insert(TRANSFER_ENCODING, HeaderValue::from_static("chunked"));
        assert_eq!(
            encode_response_head(
                StatusCode::NOT_MODIFIED,
                Version::HTTP_11,
                headers,
                BodyMetadata::exact(0),
                &Method::GET,
                LIMITS
            )
            .unwrap_err(),
            EncodeError::InvalidFraming
        );

    }

    #[test]
    fn declared_lengths_frame_bodies_of_unknown_size_and_are_enforced() {
        let bounded = |lower, upper| BodyMetadata {
            size: SizeHint::with_bounds(lower, upper).unwrap(),
            trailers: TrailerHint::MayHave,
        };
        for version in [Version::HTTP_10, Version::HTTP_11] {
            for (metadata, expected) in [
                (BodyMetadata::unknown(), Ok(BodyMode::Fixed(3))),
                (bounded(1, Some(3)), Ok(BodyMode::Fixed(3))),
                (bounded(4, None), Err(EncodeError::LengthMismatch)),
                (bounded(0, Some(2)), Err(EncodeError::LengthMismatch)),
            ] {
                let mut headers = HeaderMap::new();
                headers.insert(CONTENT_LENGTH, HeaderValue::from_static("3"));
                let request = {
                    let mut headers = headers.clone();
                    headers.insert(HOST, HeaderValue::from_static("example.test"));
                    encode_request_head(
                        Method::POST,
                        "/".parse().unwrap(),
                        version,
                        headers,
                        metadata,
                        LIMITS,
                    )
                };
                assert_eq!(request.map(|plan| plan.head.body), expected);
                for method in [Method::GET, Method::HEAD] {
                    let plan =
                        encode_response_head(StatusCode::OK, version, headers.clone(), metadata, &method, LIMITS);
                    let expected = if method == Method::HEAD {
                        expected.map(|_| BodyMode::None)
                    } else {
                        expected
                    };
                    assert_eq!(plan.map(|plan| plan.head.body), expected);
                }
            }
        }

        let encoder = || BodyEncoder::new(BodyMode::Fixed(3), BodyMetadata::unknown(), LIMITS).unwrap();
        let mut exact = encoder();
        exact.data(1).unwrap();
        assert!(exact.data(2).unwrap().suffix.is_empty());
        // The declared length leaves no place for trailers.
        assert!(exact.trailers(&HeaderMap::new()).unwrap().is_empty());
        let mut short = encoder();
        short.data(2).unwrap();
        assert_eq!(short.finish().unwrap_err(), EncodeError::LengthMismatch);
        let mut long = encoder();
        long.data(2).unwrap();
        assert_eq!(long.data(2).unwrap_err(), EncodeError::LengthMismatch);
    }

    #[test]
    fn head_responses_without_a_body_keep_supplied_framing_and_invent_none() {
        let encode = |version, fields: &[(HeaderName, &'static str)], length| {
            let mut headers = HeaderMap::new();
            for (name, value) in fields {
                headers.insert(name, HeaderValue::from_static(value));
            }
            let metadata = BodyMetadata::exact(length);
            encode_response_head(StatusCode::OK, version, headers, metadata, &Method::HEAD, LIMITS)
        };
        let headers = |version, fields: &[(HeaderName, &'static str)]| {
            let plan = encode(version, fields, 0).unwrap();
            assert_eq!(plan.head.body, BodyMode::None);
            plan.head.head.headers
        };
        let length = (CONTENT_LENGTH, "1234");
        let chunked = (TRANSFER_ENCODING, "chunked");
        assert_eq!(
            headers(Version::HTTP_11, std::slice::from_ref(&length))[CONTENT_LENGTH],
            "1234"
        );
        assert_eq!(
            headers(Version::HTTP_11, std::slice::from_ref(&chunked))[TRANSFER_ENCODING],
            "chunked"
        );
        assert!(headers(Version::HTTP_10, std::slice::from_ref(&chunked)).is_empty());
        assert!(headers(Version::HTTP_11, &[]).is_empty());

        assert_eq!(
            encode(Version::HTTP_11, &[length.clone(), chunked], 0).unwrap_err(),
            EncodeError::InvalidFraming
        );
        // A body that does describe the representation must agree with the field.
        assert_eq!(
            encode(Version::HTTP_11, &[length], 5).unwrap_err(),
            EncodeError::LengthMismatch
        );
    }

    #[test]
    fn requests_that_cannot_be_encoded_are_left_unchanged() {
        for (target, version, fields, metadata, expected) in [
            // Framing was added before the missing Host is noticed.
            (
                "/",
                Version::HTTP_11,
                vec![],
                BodyMetadata::exact(3),
                EncodeError::InvalidHead,
            ),
            (
                "/",
                Version::HTTP_11,
                vec![],
                BodyMetadata::unknown(),
                EncodeError::InvalidHead,
            ),
            (
                "/",
                Version::HTTP_11,
                vec![("host", "a"), ("host", "b")],
                BodyMetadata::exact(3),
                EncodeError::InvalidHead,
            ),
            // The absolute target replaced Host before the limit is exceeded.
            (
                "http://example.test/",
                Version::HTTP_11,
                vec![("host", "other"), ("x-long", LONG)],
                BodyMetadata::unknown(),
                EncodeError::Limit(LimitKind::HeadBytes),
            ),
            (
                "/",
                Version::HTTP_2,
                vec![("host", "a")],
                BodyMetadata::exact(3),
                EncodeError::Unsupported,
            ),
        ] {
            let mut headers = HeaderMap::new();
            for (name, value) in fields {
                headers.append(name, HeaderValue::from_static(value));
            }
            let mut head = RequestHead {
                method: Method::POST,
                target: target.parse().unwrap(),
                version,
                headers,
                header_case: None,
            };
            let original = head.clone();
            let config = EncodeConfig::new(100, 100);
            let error = prepare_request_head(&mut head, None, metadata, config).unwrap_err();
            assert_eq!(error, expected);
            assert_eq!(head, original);
        }
    }

    const LONG: &str = "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789";

    #[test]
    fn forbidden_trailers_are_rejected() {
        let mut encoder = BodyEncoder::new(BodyMode::Chunked, BodyMetadata::unknown(), LIMITS).unwrap();
        let mut trailers = HeaderMap::new();
        trailers.insert(CONTENT_LENGTH, HeaderValue::from_static("1"));
        assert_eq!(encoder.trailers(&trailers).unwrap_err(), EncodeError::TrailersForbidden);
    }
}
