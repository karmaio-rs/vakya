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
pub use channel::{ChannelBody, ChannelError, ChannelSendError, ChannelSender, ChannelTrySendError, channel};
pub(crate) use collect::collect;
pub use collect::{CollectError, Collected};
pub use combinator::{Either, InspectFrame, MapError, WithTrailers};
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

    /// Tells the body that its consumer needs all of the remaining content, up to
    /// `max_bytes`, before it can use any.
    ///
    /// A body that receives its content can then wait for all of it and yield a
    /// single frame, which saves the consumer from joining many. This is only
    /// advice: the consumer has to accept any number of frames, and it still
    /// enforces its own limit. The advice holds until the body ends.
    /// [`BodyExt::collect`] gives it. Bodies that wrap another one pass it on.
    #[inline]
    fn prefer_whole(&mut self, max_bytes: usize) {
        let _ = max_bytes;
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

    #[inline]
    fn prefer_whole(&mut self, max_bytes: usize) {
        (**self).prefer_whole(max_bytes);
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
    /// Supply `Content-Length` with the message if you know the mapped length.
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

    /// Collects remaining body data up to an explicit payload-byte limit.
    ///
    /// A body that produces a single data frame is collected without copying when
    /// its buffer converts to [`Bytes`](bytes::Bytes) without copying: `Bytes`, `BytesMut`,
    /// `Vec<u8>`, `Box<[u8]>`, `String`, or a `'static` byte or string slice. The
    /// result then shares that buffer, and it is not returned through
    /// [`Body::recycle`]. Otherwise data is copied into contiguous storage and each
    /// buffer is recycled as soon as it is copied.
    ///
    /// To find out whether a frame is the only one, the first such frame is held
    /// while the next frame is awaited, unless the body's size bounds already
    /// show that more data follows. If more data arrives, the held frame is
    /// copied and recycled, and collection continues by copying. At most that one
    /// frame is held across an await, so memory beyond the payload stays within
    /// one producer buffer.
    ///
    /// Trailers are retained separately. The byte limit covers payload only, not
    /// the producer's storage or trailer metadata; HTTP receivers enforce their
    /// own trailer limits. Allocation requests stay within the payload limit,
    /// although allocator bookkeeping and rounding are external.
    ///
    /// Initial size bounds and trailer capability are validated against produced
    /// frames. A lower bound above the limit rejects the body without polling it.
    /// Collection yields cooperatively between bounded groups of ready frames.
    ///
    /// # Errors
    ///
    /// Returns a typed error for producer failure, invalid metadata/ordering,
    /// excess payload, overflow, or allocation failure. No further frames are
    /// requested after an error. Any data frame already obtained is recycled.
    ///
    /// Dropping the collection future discards the partial result, including a
    /// held frame, and may cancel a pending producer call. It does not promise
    /// that collection can be retried without losing data.
    ///
    /// ```
    /// use vakya::body::{BodyExt, Full};
    ///
    /// async fn example() -> Result<(), Box<dyn std::error::Error>> {
    ///     let mut body = Full::new(b"hello".to_vec());
    ///     // Borrow with `&mut` to keep the producer available afterwards.
    ///     let collected = (&mut body).collect(5).await?;
    ///     assert_eq!(collected.as_ref(), b"hello");
    ///     Ok(())
    /// }
    /// ```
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

    /// Observes frames without changing metadata or recycling.
    #[inline]
    fn inspect_frame<F>(self, inspect: F) -> InspectFrame<Self, F>
    where
        Self: Sized,
        F: FnMut(&Frame<Self::Data>),
    {
        InspectFrame::new(self, inspect)
    }

    /// Appends fields to existing trailers or emits them after successful EOF.
    ///
    /// Field values are not copied, though merging into existing trailers can
    /// grow that map. HTTP execution is responsible for validating trailer
    /// fields and wire-size limits.
    #[inline]
    fn with_trailers(self, trailers: http::HeaderMap) -> WithTrailers<Self>
    where
        Self: Sized,
    {
        WithTrailers::new(self, trailers)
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
