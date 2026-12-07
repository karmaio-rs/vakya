//! Protocol-specific message metadata carried in [`http::Extensions`].
//!
//! Types in this module describe details that the standard [`http`] message
//! types do not model. Protocols that have no equivalent ignore them.

use bytes::Bytes;
use std::{error::Error as StdError, fmt};

/// The reason phrase of an HTTP/1 response status line.
///
/// HTTP/1 clients insert this into the extensions of a received response,
/// informational or final, when the peer sent a non-empty phrase that differs
/// from the status code's canonical phrase. Reason phrases that contain
/// non-ASCII bytes are not recorded.
///
/// HTTP/1 servers write a `ReasonPhrase` found in a response's extensions in
/// place of the canonical phrase, so a gateway that forwards a received
/// response preserves its status line. Responses without one use the
/// canonical phrase, or an empty phrase for unregistered status codes.
///
/// Reason phrases carry no protocol meaning and HTTP/2 and HTTP/3 have none.
///
/// ```
/// use vakya::{Response, StatusCode, ext::ReasonPhrase};
///
/// let mut response = Response::new(());
/// *response.status_mut() = StatusCode::from_u16(299).unwrap();
/// response.extensions_mut().insert(ReasonPhrase::from_static(b"Custom Status"));
/// ```
#[derive(Clone, Eq, Hash, PartialEq)]
pub struct ReasonPhrase(Bytes);

impl ReasonPhrase {
    /// Creates a reason phrase from static bytes.
    ///
    /// # Panics
    ///
    /// Panics if `phrase` contains a byte other than horizontal tab, space,
    /// visible ASCII, or obs-text (`0x80..=0xFF`).
    pub const fn from_static(phrase: &'static [u8]) -> Self {
        let mut index = 0;
        while index < phrase.len() {
            assert!(is_valid_byte(phrase[index]), "invalid reason phrase byte");
            index += 1;
        }
        Self(Bytes::from_static(phrase))
    }

    /// Returns the phrase bytes.
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Wraps bytes that the HTTP/1 parser has already validated.
    #[cfg(any(feature = "client", feature = "server"))]
    pub(crate) fn from_parsed(phrase: Bytes) -> Self {
        debug_assert!(phrase.iter().copied().all(is_valid_byte));
        Self(phrase)
    }

    fn try_from_bytes(phrase: Bytes) -> Result<Self, InvalidReasonPhrase> {
        match phrase.iter().position(|&byte| !is_valid_byte(byte)) {
            Some(index) => Err(InvalidReasonPhrase { byte: phrase[index] }),
            None => Ok(Self(phrase)),
        }
    }
}

/// Allows `HTAB / SP / VCHAR / obs-text` (RFC 9112, section 4).
const fn is_valid_byte(byte: u8) -> bool {
    byte == b'\t' || byte == b' ' || (byte >= 0x21 && byte <= 0x7E) || byte >= 0x80
}

impl AsRef<[u8]> for ReasonPhrase {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for ReasonPhrase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ReasonPhrase").field(&self.0).finish()
    }
}

impl TryFrom<Bytes> for ReasonPhrase {
    type Error = InvalidReasonPhrase;

    #[inline]
    fn try_from(phrase: Bytes) -> Result<Self, Self::Error> {
        Self::try_from_bytes(phrase)
    }
}

impl TryFrom<Vec<u8>> for ReasonPhrase {
    type Error = InvalidReasonPhrase;

    #[inline]
    fn try_from(phrase: Vec<u8>) -> Result<Self, Self::Error> {
        Self::try_from_bytes(Bytes::from(phrase))
    }
}

impl TryFrom<String> for ReasonPhrase {
    type Error = InvalidReasonPhrase;

    #[inline]
    fn try_from(phrase: String) -> Result<Self, Self::Error> {
        Self::try_from_bytes(Bytes::from(phrase))
    }
}

impl TryFrom<&[u8]> for ReasonPhrase {
    type Error = InvalidReasonPhrase;

    #[inline]
    fn try_from(phrase: &[u8]) -> Result<Self, Self::Error> {
        Self::try_from_bytes(Bytes::copy_from_slice(phrase))
    }
}

impl TryFrom<&str> for ReasonPhrase {
    type Error = InvalidReasonPhrase;

    #[inline]
    fn try_from(phrase: &str) -> Result<Self, Self::Error> {
        Self::try_from(phrase.as_bytes())
    }
}

/// A reason phrase contained a byte that cannot appear in an HTTP/1 status line.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidReasonPhrase {
    byte: u8,
}

impl InvalidReasonPhrase {
    /// Returns the first rejected byte.
    #[inline]
    pub const fn byte(&self) -> u8 {
        self.byte
    }
}

impl fmt::Display for InvalidReasonPhrase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid reason phrase byte 0x{:02x}", self.byte)
    }
}

impl StdError for InvalidReasonPhrase {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_reason_phrase_accepts_visible_text_tabs_and_obs_text() {
        let phrase = ReasonPhrase::try_from(&b"Very\tOk \xff"[..]).unwrap();
        assert_eq!(phrase.as_bytes(), b"Very\tOk \xff");
        assert_eq!(ReasonPhrase::from_static(b"").as_bytes(), b"");
    }

    #[test]
    fn test_reason_phrase_rejects_control_bytes() {
        for invalid in [&b"line\r\nbreak"[..], b"nul\0", b"del\x7f"] {
            let error = ReasonPhrase::try_from(invalid).unwrap_err();
            assert!(matches!(error.byte(), b'\r' | 0 | 0x7f));
        }
        assert!(ReasonPhrase::try_from(String::from("ok")).is_ok());
    }

    #[test]
    #[should_panic(expected = "invalid reason phrase byte")]
    fn test_static_reason_phrase_panics_on_invalid_byte() {
        let _ = ReasonPhrase::from_static(b"bad\n");
    }
}
