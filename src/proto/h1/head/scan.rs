//! Incremental head scanning, syntax parsing, and owned materialization.
//! All lifetime-erased httparse workspace slots remain in this module.
use super::super::header_case::HeaderCaseMap;
#[cfg(test)]
use super::RequestHead;
#[cfg(feature = "server")]
use super::RequestSemantics;
use super::{HeadError, HeadLimit, HeadLimits, ResponseHead};
use crate::ext::ReasonPhrase;
use bytes::Bytes;
#[cfg(feature = "server")]
use http::header::HOST;
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, Version};
use std::{marker::PhantomData, mem::MaybeUninit, slice};

#[derive(Debug)]
pub(in crate::proto::h1) enum RequestRole {}

#[derive(Debug)]
pub(in crate::proto::h1) enum ResponseRole {}

/// Incremental parser over a retained input prefix. After an incomplete scan,
/// the next call must retain the same bytes and append new input. Once
/// `head_len` returns a prefix length, the caller transfers exactly that prefix
/// to `parse_shared`, leaving body or upgraded-protocol bytes untouched.
#[derive(Debug)]
pub(in crate::proto::h1) struct HeadParser<R> {
    limits: HeadLimits,
    workspace: HeaderWorkspace,
    role: PhantomData<fn() -> R>,
    scan: HeadScan,
    preserve_header_case: bool,
    /// An empty map whose storage the next response head takes over.
    spare: HeaderMap,
}

#[derive(Debug)]
enum HeadScan {
    Scanning {
        /// Input already searched for line ends.
        scanned: usize,
        /// Where the line that is still incomplete starts.
        line: usize,
        /// Whether a line with content came before it. Blank lines ahead of
        /// the start line are skipped, and the first one after it ends the head.
        started: bool,
    },
    Complete {
        length: usize,
    },
}

impl Default for HeadScan {
    fn default() -> Self {
        Self::Scanning {
            scanned: 0,
            line: 0,
            started: false,
        }
    }
}

impl HeadScan {
    /// Finds only the head terminator; httparse remains the syntax authority.
    fn complete(&mut self, input: &[u8]) -> Option<usize> {
        let reset = match self {
            Self::Scanning { scanned, .. } => input.len() < *scanned,
            Self::Complete { length } if input.len() >= *length => return Some(*length),
            Self::Complete { .. } => true,
        };
        if reset {
            *self = Self::default();
        }

        let Self::Scanning { scanned, line, started } = self else {
            unreachable!("complete scan returned above")
        };
        while let Some(offset) = find_newline(&input[*scanned..]) {
            let end = *scanned + offset;
            let content = &input[*line..end];
            *scanned = end + 1;
            *line = end + 1;
            if !*started {
                *started = content.iter().any(|&byte| byte != b'\r');
            } else if matches!(content, b"" | b"\r") {
                *self = Self::Complete { length: end + 1 };
                return Some(end + 1);
            }
        }
        *scanned = input.len();
        None
    }
}

/// The index of the first `\n`, searching eight bytes at a time.
///
/// Every byte of every head passes through here before httparse sees it.
fn find_newline(input: &[u8]) -> Option<usize> {
    const ONES: u64 = u64::from_ne_bytes([0x01; 8]);
    const HIGH_BITS: u64 = u64::from_ne_bytes([0x80; 8]);
    const NEWLINES: u64 = u64::from_ne_bytes([b'\n'; 8]);

    let (words, rest) = input.as_chunks::<8>();
    for (index, word) in words.iter().enumerate() {
        // A newline becomes a zero byte. Subtracting one borrows into the high
        // bit of the lowest zero byte. Bytes above it can be marked by mistake,
        // but the lowest mark is always right, and it is the first in memory.
        let difference = u64::from_le_bytes(*word) ^ NEWLINES;
        let zeros = difference.wrapping_sub(ONES) & !difference & HIGH_BITS;
        if zeros != 0 {
            return Some(index * 8 + zeros.trailing_zeros() as usize / 8);
        }
    }
    let searched = words.len() * 8;
    rest.iter()
        .position(|&byte| byte == b'\n')
        .map(|offset| searched + offset)
}

impl<R> HeadParser<R> {
    fn with_limits(limits: HeadLimits) -> Self {
        Self {
            limits,
            workspace: HeaderWorkspace::new(limits.max_headers),
            role: PhantomData,
            scan: HeadScan::default(),
            preserve_header_case: false,
            spare: HeaderMap::new(),
        }
    }

    pub(in crate::proto::h1) fn with_preserved_header_case(mut self, enabled: bool) -> Self {
        self.preserve_header_case = enabled;
        self
    }

    fn parse_input_len(&self, input: &[u8]) -> usize {
        input.len().min(self.limits.max_bytes)
    }

    /// Find a complete retained head before transferring its backing storage.
    /// Repeated calls return the same length until the caller passes that exact
    /// prefix to the role's `parse_shared`.
    pub(in crate::proto::h1) fn head_len(&mut self, input: &[u8]) -> Result<Option<usize>, HeadError> {
        let parse_len = self.parse_input_len(input);
        let complete = self.scan.complete(&input[..parse_len]);
        if complete.is_some() {
            Ok(complete)
        } else if input.len() > self.limits.max_bytes {
            self.scan = HeadScan::default();
            Err(HeadError::Limit(HeadLimit::Bytes))
        } else {
            Ok(None)
        }
    }
}

impl HeadParser<RequestRole> {
    pub(in crate::proto::h1) fn request(limits: HeadLimits) -> Self {
        Self::with_limits(limits)
    }

    #[cfg(test)]
    pub(in crate::proto::h1) fn parse_shared(&mut self, input: Bytes) -> Result<RequestHead, HeadError> {
        self.parse_with(input, |parsed, input, preserve_header_case| {
            let method = method(&parsed)?;
            let target = target(&parsed, input)?;
            let version = version(parsed.version.ok_or(HeadError::InvalidStartLine)?)?;
            let (headers, header_case) = shared_headers(HeaderMap::new(), parsed.headers, input, preserve_header_case)?;
            Ok(RequestHead {
                method,
                target,
                version,
                headers,
                header_case,
            })
        })
    }

    /// Parses and validates a complete head into all of `request` but its body.
    ///
    /// The parts are written once, where the request already is: a head is large,
    /// and handing it from function to function costs more than parsing it.
    #[cfg(feature = "server")]
    pub(in crate::proto::h1) fn parse_request<B>(
        &mut self,
        input: Bytes,
        request: &mut http::Request<B>,
    ) -> Result<RequestSemantics, HeadError> {
        let header_case = self.parse_with(input, |parsed, input, preserve_header_case| {
            *request.method_mut() = method(&parsed)?;
            *request.uri_mut() = target(&parsed, input)?;
            *request.version_mut() = version(parsed.version.ok_or(HeadError::InvalidStartLine)?)?;
            let (headers, header_case) = shared_headers(HeaderMap::new(), parsed.headers, input, preserve_header_case)?;
            *request.headers_mut() = headers;
            Ok(header_case)
        })?;
        if let Some(header_case) = header_case {
            request.extensions_mut().insert(header_case);
        }
        let semantics = RequestSemantics::of(
            request.method(),
            request.uri(),
            request.version(),
            request.headers(),
            true,
        )?;
        if let Some(host) = semantics.replaced_host(request.uri())? {
            request.headers_mut().insert(HOST, host);
        }
        Ok(semantics)
    }

    fn parse_with<T>(
        &mut self,
        input: Bytes,
        own: impl FnOnce(httparse::Request<'_, '_>, &Bytes, bool) -> Result<T, HeadError>,
    ) -> Result<T, HeadError> {
        if input.len() > self.limits.max_bytes {
            self.scan = HeadScan::default();
            return Err(HeadError::Limit(HeadLimit::Bytes));
        }
        let parsed = {
            let mut request = httparse::Request::new(&mut []);
            let workspace = self.workspace.for_input();
            match httparse::ParserConfig::default()
                .parse_request_with_uninit_headers(&mut request, &input, workspace)
                .map_err(map_request_error)
            {
                Ok(httparse::Status::Complete(consumed)) if consumed == input.len() => {
                    own(request, &input, self.preserve_header_case)
                }
                Ok(httparse::Status::Complete(_)) | Ok(httparse::Status::Partial) => Err(HeadError::InvalidStartLine),
                Err(error) => Err(error),
            }
        };
        self.workspace.clear();
        self.scan = HeadScan::default();
        parsed
    }
}

impl HeadParser<ResponseRole> {
    pub(in crate::proto::h1) fn response(limits: HeadLimits) -> Self {
        Self::with_limits(limits)
    }

    /// Lets the next response use the storage of a map that is no longer needed,
    /// usually that of its request.
    #[cfg(feature = "client")]
    pub(in crate::proto::h1) fn reuse_headers(&mut self, mut headers: HeaderMap) {
        headers.clear();
        self.spare = headers;
    }

    pub(in crate::proto::h1) fn parse_shared(&mut self, input: Bytes) -> Result<ResponseHead, HeadError> {
        if input.len() > self.limits.max_bytes {
            self.scan = HeadScan::default();
            return Err(HeadError::Limit(HeadLimit::Bytes));
        }
        let parsed = {
            let mut response = httparse::Response::new(&mut []);
            let workspace = self.workspace.for_input();
            match httparse::ParserConfig::default()
                .parse_response_with_uninit_headers(&mut response, &input, workspace)
                .map_err(map_response_error)
            {
                Ok(httparse::Status::Complete(consumed)) if consumed == input.len() => {
                    let headers = std::mem::take(&mut self.spare);
                    build_shared_response_head(response, &input, self.preserve_header_case, headers)
                }
                Ok(httparse::Status::Complete(_)) | Ok(httparse::Status::Partial) => Err(HeadError::InvalidStartLine),
                Err(error) => Err(error),
            }
        };
        self.workspace.clear();
        self.scan = HeadScan::default();
        parsed
    }
}

#[derive(Debug)]
pub(in crate::proto::h1) struct HeaderWorkspace {
    // The fixed allocation is reused, but no parsed reference is retained
    // after the parsing call that initialized it.
    slots: Box<[MaybeUninit<httparse::Header<'static>>]>,
}

impl HeaderWorkspace {
    pub(in crate::proto::h1) fn new(capacity: usize) -> Self {
        Self {
            slots: vec![MaybeUninit::uninit(); capacity].into_boxed_slice(),
        }
    }

    fn for_input(&mut self) -> &mut [MaybeUninit<httparse::Header<'_>>] {
        let pointer = self.slots.as_mut_ptr().cast();
        let length = self.slots.len();

        // SAFETY: changing only a reference lifetime cannot change the layout
        // of `httparse::Header`. The caller borrows this workspace exclusively
        // for the parse, converts every returned header to owned `http` values,
        // and calls `clear` before the input can be released. `Header` contains
        // no value that needs to be dropped.
        unsafe { slice::from_raw_parts_mut(pointer, length) }
    }

    pub(in crate::proto::h1) fn for_headers(&mut self) -> &mut [httparse::Header<'_>] {
        self.slots.fill(MaybeUninit::new(httparse::EMPTY_HEADER));
        let pointer = self.slots.as_mut_ptr().cast();
        let length = self.slots.len();

        // SAFETY: every slot was initialized to `EMPTY_HEADER`, and changing
        // only its reference lifetime preserves layout. The returned slice is
        // exclusively borrowed, parsed references are converted to owned
        // `http` values, and `clear` runs before the input can be released.
        unsafe { slice::from_raw_parts_mut(pointer, length) }
    }

    pub(in crate::proto::h1) fn clear(&mut self) {
        self.slots.fill(MaybeUninit::uninit());
    }
}

fn method(request: &httparse::Request<'_, '_>) -> Result<Method, HeadError> {
    Method::from_bytes(request.method.ok_or(HeadError::InvalidStartLine)?.as_bytes())
        .map_err(|_| HeadError::InvalidMethod)
}

fn target(request: &httparse::Request<'_, '_>, input: &Bytes) -> Result<Uri, HeadError> {
    let target = request.path.ok_or(HeadError::InvalidStartLine)?;
    Uri::from_maybe_shared(input.slice_ref(target.as_bytes())).map_err(|_| HeadError::InvalidTarget)
}

fn build_shared_response_head(
    response: httparse::Response<'_, '_>,
    input: &Bytes,
    preserve_header_case: bool,
    headers: HeaderMap,
) -> Result<ResponseHead, HeadError> {
    let version = version(response.version.ok_or(HeadError::InvalidStartLine)?)?;
    let code = response.code.ok_or(HeadError::InvalidStartLine)?;
    // Codes from 600 to 999 are not valid, but some servers use them, and RFC
    // 9110, section 15 asks clients to process them like a 5xx.
    let status = StatusCode::from_u16(code).map_err(|_| HeadError::InvalidStatus)?;
    // httparse reports a missing or non-ASCII phrase as empty; neither is recorded.
    let reason = response
        .reason
        .filter(|reason| !reason.is_empty() && Some(*reason) != status.canonical_reason())
        .map(|reason| ReasonPhrase::from_parsed(input.slice_ref(reason.as_bytes())));
    let (headers, header_case) = shared_headers(headers, response.headers, input, preserve_header_case)?;

    Ok(ResponseHead {
        version,
        status,
        reason,
        headers,
        header_case,
    })
}

pub(in crate::proto::h1) fn own_headers(headers: &[httparse::Header<'_>]) -> Result<HeaderMap, HeadError> {
    let mut owned = HeaderMap::try_with_capacity(headers.len()).map_err(|_| HeadError::Limit(HeadLimit::HeaderMap))?;
    for header in headers {
        let name = HeaderName::from_bytes(header.name.as_bytes()).map_err(|_| HeadError::InvalidHeader)?;
        let value = HeaderValue::from_bytes(header.value).map_err(|_| HeadError::InvalidHeader)?;
        owned.append(name, value);
    }
    Ok(owned)
}

/// Converts parsed headers to `owned`, which is empty but may bring storage.
fn shared_headers(
    mut owned: HeaderMap,
    headers: &[httparse::Header<'_>],
    input: &Bytes,
    preserve_header_case: bool,
) -> Result<(HeaderMap, Option<HeaderCaseMap>), HeadError> {
    debug_assert!(owned.is_empty());
    owned
        .try_reserve(headers.len())
        .map_err(|_| HeadError::Limit(HeadLimit::HeaderMap))?;
    let mut original = preserve_header_case.then(HeaderCaseMap::default);
    for header in headers {
        let name = HeaderName::from_bytes(header.name.as_bytes()).map_err(|_| HeadError::InvalidHeader)?;
        let value =
            HeaderValue::from_maybe_shared(input.slice_ref(header.value)).map_err(|_| HeadError::InvalidHeader)?;
        if let Some(original) = &mut original {
            original.append(name.clone(), input.slice_ref(header.name.as_bytes()));
        }
        owned.append(name, value);
    }
    Ok((owned, original))
}

fn version(minor: u8) -> Result<Version, HeadError> {
    match minor {
        0 => Ok(Version::HTTP_10),
        1 => Ok(Version::HTTP_11),
        _ => Err(HeadError::UnsupportedVersion),
    }
}

fn map_request_error(error: httparse::Error) -> HeadError {
    match error {
        httparse::Error::TooManyHeaders => HeadError::Limit(HeadLimit::Headers),
        httparse::Error::HeaderName | httparse::Error::HeaderValue => HeadError::InvalidHeader,
        httparse::Error::Version => HeadError::UnsupportedVersion,
        httparse::Error::NewLine | httparse::Error::Token | httparse::Error::Status => HeadError::InvalidStartLine,
    }
}

fn map_response_error(error: httparse::Error) -> HeadError {
    match error {
        httparse::Error::TooManyHeaders => HeadError::Limit(HeadLimit::Headers),
        httparse::Error::HeaderName | httparse::Error::HeaderValue => HeadError::InvalidHeader,
        httparse::Error::Version => HeadError::UnsupportedVersion,
        httparse::Error::NewLine | httparse::Error::Status | httparse::Error::Token => HeadError::InvalidStartLine,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The terminator rule, one byte at a time.
    fn reference(input: &[u8]) -> Option<usize> {
        #[derive(Clone, Copy)]
        enum Line {
            Leading,
            Content,
            End,
            EndCr,
        }
        let mut line = Line::Leading;
        for (index, &byte) in input.iter().enumerate() {
            line = match (line, byte) {
                (Line::End | Line::EndCr, b'\n') => return Some(index + 1),
                (Line::Leading, b'\r' | b'\n') => Line::Leading,
                (Line::End, b'\r') => Line::EndCr,
                (_, b'\n') => Line::End,
                _ => Line::Content,
            };
        }
        None
    }

    #[cfg(feature = "client")]
    #[test]
    fn a_reused_header_map_brings_storage_and_no_fields() {
        let mut parser = HeadParser::response(HeadLimits::new(1024, 8));
        let mut request = HeaderMap::with_capacity(48);
        request.insert(http::header::AUTHORIZATION, HeaderValue::from_static("secret"));
        let capacity = request.capacity();
        parser.reuse_headers(request);
        for expected in [capacity, 0] {
            let head = Bytes::from_static(b"HTTP/1.1 200 OK\r\nserver: test\r\n\r\n");
            let headers = parser.parse_shared(head).unwrap().headers;
            assert_eq!(headers.len(), 1);
            assert_eq!(headers[http::header::SERVER], "test");
            assert!(headers.capacity() >= expected);
            assert!(
                expected != 0 || headers.capacity() < capacity,
                "the storage was used once"
            );
        }
    }

    #[test]
    fn terminator_is_found_in_every_short_input_at_every_split() {
        for length in 0..=9_u32 {
            for number in 0..3_usize.pow(length) {
                let input: Vec<u8> = (0..length)
                    .map(|digit| b"\r\na"[number / 3_usize.pow(digit) % 3])
                    .collect();
                let expected = reference(&input);
                assert_eq!(HeadScan::default().complete(&input), expected, "{input:?}");
                for split in 0..=input.len() {
                    let mut scan = HeadScan::default();
                    if scan.complete(&input[..split]).is_none() {
                        assert_eq!(scan.complete(&input), expected, "{input:?} split at {split}");
                    }
                }
            }
        }
    }

    #[test]
    fn newline_search_finds_the_first_one_among_similar_bytes() {
        // 0x0b directly after a newline is what the borrow marks by mistake.
        for filler in [0x00, 0x09, 0x0b, 0x7f, 0x8a, 0xff] {
            for length in 0..40 {
                let mut input = vec![filler; length];
                assert_eq!(find_newline(&input), None);
                for index in (0..length).rev() {
                    input[index] = b'\n';
                    assert_eq!(find_newline(&input), Some(index), "{filler:#x} {length}");
                }
            }
        }
    }
}
