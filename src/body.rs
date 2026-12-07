//! Completion-native streaming bodies and payload metadata.

mod boxed;
mod channel;
mod collect;
mod combinator;
mod exact_length;
#[cfg(feature = "fs")]
mod file;
mod frame;
#[allow(dead_code)] // Bodies are available without a connection role.
pub(crate) mod incoming;
mod limited;
mod map_data;
mod reader;
mod simple;
mod size_hint;
mod stream;

use karmaio::buf::IoBuf;

pub use boxed::BoxBody;
pub use channel::{ChannelBody, ChannelError, SendError, Sender, TrySendError, channel};
pub use collect::{CollectError, Collected, collect};
pub use combinator::{Either, InspectError, InspectFrame, MapError, MapFrame, WithComputedTrailers, WithTrailers};
pub use exact_length::{ExactLength, ExactLengthError};
#[cfg(feature = "fs")]
#[cfg_attr(docsrs, doc(cfg(feature = "fs")))]
pub use file::{FileBody, FileParts};
pub use frame::Frame;
pub use incoming::Incoming;
pub use limited::{LimitError, Limited};
pub use map_data::MapData;
pub use reader::{ReaderBody, ReaderParts};
pub use simple::{Empty, Full};
pub use size_hint::SizeHint;
pub use stream::{BodyDataStream, BodyStream, StreamBody};

/// A completion-native producer of owned data and trailing headers.
///
/// A yielded data frame transfers its buffer to the consumer. The consumer
/// retains it while any completion operation may reference it. Recovering the
/// buffer permits recycling; requesting cancellation alone does not.
///
/// Neither the body nor its generated future must be `Send`, `Sync`, or
/// `'static`. Owned payloads satisfy Karmaio's [`IoBuf`] contract.
///
/// # Implementor contract
///
/// - Trailers occur at most once and follow all data.
/// - After `Ok(None)`, later calls also return `Ok(None)`.
/// - An error is terminal: no later data or trailers may be produced.
/// - Size bounds describe remaining payload bytes, excluding trailers. Update
///   them when yielding data, not when recycling it. Equal bounds promise an
///   exact length; consumers must validate untrusted producers' promises.
/// - [`TrailerHint::None`] promises that no trailers will be produced.
/// - A true [`Body::is_end_stream`] promises that no further frame will appear.
///
/// Dropping a pending `next_frame` future does not transfer a partially produced
/// frame. Implementations must keep resources safe on cancellation; this does
/// not require a canceled call to be resumable without losing progress.
#[allow(async_fn_in_trait)]
pub trait Body {
    /// The owned data buffer yielded by this body.
    type Data: IoBuf;
    /// The error produced by this body, without additional trait bounds.
    type Error;

    /// Produces the next frame, or permanently ends the body with `Ok(None)`.
    ///
    /// Empty data is a frame, not termination. An error terminates production.
    async fn next_frame(&mut self) -> Result<Option<Frame<Self::Data>>, Self::Error>;

    /// Returns bounds on remaining payload bytes, excluding trailers.
    #[inline]
    fn size_hint(&self) -> SizeHint {
        SizeHint::new()
    }

    /// Returns whether trailers may still be produced.
    #[inline]
    fn trailer_hint(&self) -> TrailerHint {
        TrailerHint::MayHave
    }

    /// Returns true only when no further frame can be produced.
    ///
    /// False is conservative. Exact zero payload length alone does not imply
    /// termination because trailers or an empty data frame may remain.
    #[inline]
    fn is_end_stream(&self) -> bool {
        false
    }

    /// Receives a recovered data buffer for optional reuse.
    ///
    /// A consumer that continues driving completion returns each recovered
    /// buffer once while the producer remains available. Dropping the consumer,
    /// producer, or driving future does not guarantee this callback. Buffer
    /// safety must not depend on it. The default drops the buffer.
    #[inline]
    fn recycle(&mut self, data: Self::Data) {
        drop(data);
    }
}

impl<B: Body + ?Sized> Body for &mut B {
    type Data = B::Data;
    type Error = B::Error;

    #[inline]
    async fn next_frame(&mut self) -> Result<Option<Frame<Self::Data>>, Self::Error> {
        (**self).next_frame().await
    }

    #[inline]
    fn size_hint(&self) -> SizeHint {
        (**self).size_hint()
    }

    #[inline]
    fn trailer_hint(&self) -> TrailerHint {
        (**self).trailer_hint()
    }

    #[inline]
    fn is_end_stream(&self) -> bool {
        (**self).is_end_stream()
    }

    #[inline]
    fn recycle(&mut self, data: Self::Data) {
        (**self).recycle(data);
    }
}

/// Native conveniences for composing and consuming bodies.
///
/// Composition retains concrete types and futures unless [`BodyExt::boxed`]
/// explicitly erases them. Borrow with `&mut body` when the underlying producer
/// should remain available after a consuming operation.
#[allow(async_fn_in_trait)]
pub trait BodyExt: Body {
    /// Transforms data buffers while preserving trailers and source errors.
    /// Payload length becomes unknown and transformed recycling drops the output.
    #[inline]
    fn map_data<F, D>(self, map: F) -> MapData<Self, F>
    where
        Self: Sized,
        F: FnMut(Self::Data) -> D,
        D: IoBuf,
    {
        MapData::new(self, map)
    }

    /// Bounds streaming payload bytes, rejecting overflowing frames in full.
    /// Trailers are free; overflow reclaims the frame and drops the owned source.
    #[inline]
    fn limit(self, max_bytes: u64) -> Limited<Self>
    where
        Self: Sized,
    {
        Limited::new(self, max_bytes)
    }

    /// Validates an exact payload length and independently supplied trailer policy.
    /// Violations reclaim the offending frame and drop the owned source.
    #[inline]
    fn with_exact_length(self, bytes: u64, trailer_hint: TrailerHint) -> ExactLength<Self>
    where
        Self: Sized,
    {
        ExactLength::new(self, bytes, trailer_hint)
    }

    /// Erases this body locally, preserving metadata and recycling.
    ///
    /// This boxes the producer and each driven frame future. Payload and error
    /// types remain fixed. No `Send`, `Sync`, or `'static` bound is added.
    #[inline]
    fn boxed<'a>(self) -> BoxBody<'a, Self::Data, Self::Error>
    where
        Self: Sized + 'a,
    {
        BoxBody::new(self)
    }

    /// Collects this body within an explicit payload-byte limit.
    ///
    /// See [`collect()`] for errors, trailer preservation, and cancellation.
    async fn collect(mut self, max_bytes: usize) -> Result<Collected, CollectError<Self::Error>>
    where
        Self: Sized,
    {
        collect(&mut self, max_bytes).await
    }

    /// Maps errors while preserving frame ownership, metadata, and recycling.
    #[inline]
    fn map_err<F, E>(self, map: F) -> MapError<Self, F>
    where
        Self: Sized,
        F: FnMut(Self::Error) -> E,
    {
        MapError::new(self, map)
    }

    /// Observes errors without changing them, frames, metadata, or recycling.
    #[inline]
    fn inspect_err<F>(self, inspect: F) -> InspectError<Self, F>
    where
        Self: Sized,
        F: FnMut(&Self::Error),
    {
        InspectError::new(self, inspect)
    }

    /// Observes frames without changing metadata or recycling.
    #[inline]
    fn inspect_frame<F>(self, inspect: F) -> InspectFrame<Self, F>
    where
        Self: Sized,
        F: FnMut(&Frame<Self::Data>),
    {
        InspectFrame::new(self, inspect)
    }

    /// Transforms frames, resetting size/trailer hints and dropping recycled output.
    ///
    /// The transformation must preserve valid data/trailer ordering.
    #[inline]
    fn map_frame<F, D>(self, map: F) -> MapFrame<Self, F>
    where
        Self: Sized,
        F: FnMut(Frame<Self::Data>) -> Frame<D>,
        D: IoBuf,
    {
        MapFrame::new(self, map)
    }

    /// Appends fields to existing trailers or emits them after successful EOF.
    #[inline]
    fn with_trailers(self, trailers: http::HeaderMap) -> WithTrailers<Self>
    where
        Self: Sized,
    {
        WithTrailers::new(self, trailers)
    }

    /// Appends fields computed by `trailers` after the payload ends.
    ///
    /// The future runs only once the source body has ended, so it can read
    /// state gathered while the payload streamed. It returns `Ok(None)` to add
    /// nothing, or an error to fail the body in place of trailers. The future
    /// is boxed once. See [`WithComputedTrailers`].
    ///
    /// ```
    /// use std::{cell::Cell, rc::Rc};
    /// use vakya::{HeaderMap, body::{BodyExt, Full}};
    ///
    /// async fn example() -> Result<(), Box<dyn std::error::Error>> {
    ///     let length = Rc::new(Cell::new(0));
    ///     let observed = Rc::clone(&length);
    ///     let body = Full::new(b"payload".to_vec())
    ///         .inspect_frame(move |frame| {
    ///             if let Some(data) = frame.data_ref() {
    ///                 observed.set(observed.get() + data.len());
    ///             }
    ///         })
    ///         .with_computed_trailers(async move {
    ///             let mut trailers = HeaderMap::new();
    ///             trailers.insert("x-length", length.get().into());
    ///             Ok(Some(trailers))
    ///         });
    ///
    ///     let collected = body.collect(64).await?;
    ///     assert_eq!(collected.trailers().unwrap()["x-length"], "7");
    ///     Ok(())
    /// }
    /// ```
    #[inline]
    fn with_computed_trailers<F>(self, trailers: F) -> WithComputedTrailers<Self, F>
    where
        Self: Sized,
        F: std::future::Future<Output = Result<Option<http::HeaderMap>, Self::Error>>,
    {
        WithComputedTrailers::new(self, trailers)
    }

    /// Converts to a Karmaio frame stream, preserving trailers and errors.
    ///
    /// Stream consumption has no automatic body-recycling callback.
    #[inline]
    fn into_frame_stream(self) -> BodyStream<Self>
    where
        Self: Sized,
    {
        BodyStream::new(self)
    }

    /// Converts to a Karmaio data stream, explicitly discarding trailers.
    ///
    /// Stream consumption has no automatic body-recycling callback.
    ///
    /// Wrap the stream in Karmaio's `StreamReader` (with Karmaio's `stream`
    /// feature) to read a body through `AsyncRead` and `AsyncBufRead`, for
    /// example line by line. Each read copies out of the current payload, so
    /// prefer consuming frames directly on hot paths.
    ///
    /// ```
    /// use karmaio::{io::{AsyncBufReadExt, StreamReader}, stream::StreamExt};
    /// use vakya::body::{Body, BodyExt};
    ///
    /// async fn first_line<B>(body: B) -> std::io::Result<String>
    /// where
    ///     B: Body<Data = bytes::Bytes>,
    ///     B::Error: std::fmt::Display,
    /// {
    ///     let data = body.into_data_stream().map(|data| data.map_err(|e| std::io::Error::other(e.to_string())));
    ///     let mut reader = StreamReader::new(data);
    ///     let mut line = String::new();
    ///     reader.read_line(&mut line).await?;
    ///     Ok(line)
    /// }
    ///
    /// # karmaio::Runtime::new().unwrap().block_on(async {
    /// let body = vakya::body::Full::new(bytes::Bytes::from_static(b"one\ntwo\n"));
    /// assert_eq!(first_line(body).await.unwrap(), "one\n");
    /// # });
    /// ```
    #[inline]
    fn into_data_stream(self) -> BodyDataStream<Self>
    where
        Self: Sized,
    {
        BodyDataStream::new(self)
    }
}

impl<B: Body + ?Sized> BodyExt for B {}

/// Whether a body may produce trailing header fields.
///
/// Trailer capability is independent of payload size. Even an exact zero-byte
/// payload can have trailers, so it does not establish end of stream.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum TrailerHint {
    /// The body promises never to produce a trailers frame.
    None,
    /// The body may produce trailers after its data.
    #[default]
    MayHave,
}

// Connection endpoints remain private; body-only builds do not drive them.
#[allow(dead_code)]
pub(crate) mod pipe;
