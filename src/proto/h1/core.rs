//! The protocol state of a connection, for each role.
//!
//! A core has no I/O, clock, wakers or body type. It takes events out of the
//! bytes that the driver received and returns bytes for the driver to send. It
//! holds state and calls the parser, decoder, encoder and
//! [`ExchangePolicy`](super::exchange::ExchangePolicy).
#[cfg(feature = "client")]
pub(super) mod client;
#[cfg(feature = "server")]
pub(super) mod server;

use super::{
    decode::{BodyDecoder, DecodeOutcome},
    encode::{BodyEncoder, ChunkPrefix, DataFraming, EncodeError},
};
use crate::{error::Error, io::recv::RecvBuffer};
use bytes::Bytes;
use http::HeaderMap;

/// Whether the peer can still send.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Peer {
    Open,
    Closed,
}

/// Something that arrived of a body.
#[derive(Debug)]
pub(super) enum Event {
    Data(Bytes),
    Trailers(HeaderMap),
    /// The body is complete. It does not follow the last frame of a body whose
    /// end was already known then.
    End,
}

/// Which bytes would be useful.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Want {
    Head,
    /// The rest of a body, with its length where the head declared it.
    Body {
        remaining: Option<u64>,
    },
    /// The rest of a body that nobody wants.
    #[cfg(feature = "server")]
    Discard,
    /// Nothing for this exchange. The start of the next one is welcome, and the
    /// end of input tells that the peer left.
    #[cfg(feature = "server")]
    Next,
    Nothing,
}

/// The side of a core that receives a body.
pub(super) trait ReceiveBody {
    /// Whether more of the body can be delivered.
    fn receives_body(&self) -> bool;

    /// Which bytes would be useful.
    fn wants(&self) -> Want;

    /// Takes the next event of the body out of received bytes. `None` means that
    /// more input is needed.
    fn poll_event(&mut self, buffer: &mut RecvBuffer) -> Result<Option<Event>, Error>;
}

/// Takes the next event of a body out of received bytes. `None` means that more
/// input is needed. The caller decides when the buffer lets go of its storage.
fn body_event(decoder: &mut BodyDecoder, peer: Peer, buffer: &mut RecvBuffer) -> Result<Option<Event>, Error> {
    Ok(match decoder.decode(buffer.bytes(), peer == Peer::Closed)? {
        DecodeOutcome::NeedMore { consumed } => {
            buffer.consume(consumed)?;
            None
        }
        DecodeOutcome::Data { payload, consumed } => Some(Event::Data(buffer.take_payload(payload, consumed)?)),
        DecodeOutcome::Trailers { trailers, consumed } => {
            buffer.consume(consumed)?;
            Some(Event::Trailers(trailers))
        }
        DecodeOutcome::End { consumed } => {
            buffer.consume(consumed)?;
            Some(Event::End)
        }
    })
}

#[cfg(feature = "server")]
const NO_BODY: super::encode::BodyMetadata = super::encode::BodyMetadata {
    size: crate::body::SizeHint::with_exact(0),
    trailers: crate::body::TrailerHint::None,
};

/// What we are sending.
#[derive(Debug)]
pub(super) enum Output {
    /// No final head yet. A server can still send informational responses.
    Waiting,
    /// The head is encoded and the body is in progress.
    Body(BodyEncoder),
    /// The last byte has been handed to the driver.
    Done,
}

impl Output {
    /// Frames `length` bytes of the body: what goes before them and what goes
    /// behind. The framing of the last frame also ends the body.
    pub(super) fn data(&mut self, length: usize, last: bool) -> Result<(ChunkPrefix, Bytes), EncodeError> {
        let Self::Body(encoder) = self else {
            return Err(EncodeError::FrameAfterEnd);
        };
        let DataFraming { prefix, suffix } = encoder.data(length)?;
        if !last {
            return Ok((prefix, suffix));
        }
        let end = self.finish()?;
        let tail = match (suffix.is_empty(), end.is_empty()) {
            (_, true) => suffix,
            (true, false) => end,
            // The only framing with both: a chunk and then the last chunk.
            (false, false) => Bytes::from_static(b"\r\n0\r\n\r\n"),
        };
        Ok((prefix, tail))
    }

    /// Ends the body with trailers.
    pub(super) fn trailers(&mut self, trailers: &HeaderMap) -> Result<Bytes, EncodeError> {
        self.end(|encoder| encoder.trailers(trailers))
    }

    /// Ends the body.
    pub(super) fn finish(&mut self) -> Result<Bytes, EncodeError> {
        self.end(BodyEncoder::finish)
    }

    fn end(
        &mut self,
        encode: impl FnOnce(&mut BodyEncoder) -> Result<Bytes, EncodeError>,
    ) -> Result<Bytes, EncodeError> {
        let Self::Body(encoder) = self else {
            return Err(EncodeError::FrameAfterEnd);
        };
        let bytes = encode(encoder)?;
        *self = Self::Done;
        Ok(bytes)
    }

    #[inline]
    pub(super) fn sends_body(&self) -> bool {
        matches!(self, Self::Body(_))
    }

    /// Whether the driver has every byte of the message.
    #[inline]
    pub(super) fn sent_all(&self) -> bool {
        matches!(self, Self::Done)
    }
}
