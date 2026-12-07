use super::{Body, SizeHint, TrailerHint, frame::Kind};
use bytes::{Bytes, BytesMut};
use http::HeaderMap;
use karmaio::buf::IoBuf;
use std::{
    any::{Any, TypeId},
    collections::TryReserveError,
    error::Error as StdError,
    fmt,
};

/// Collects remaining body data up to an explicit payload-byte limit.
///
/// A body that produces a single data frame is collected without copying when
/// its buffer converts to [`Bytes`] without copying: `Bytes`, `BytesMut`,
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
/// use vakya::body::{Full, collect};
///
/// async fn example() -> Result<(), Box<dyn std::error::Error>> {
///     let mut body = Full::new(b"hello".to_vec());
///     let collected = collect(&mut body, 5).await?;
///     assert_eq!(collected.as_ref(), b"hello");
///     Ok(())
/// }
/// ```
pub async fn collect<B: Body + ?Sized>(body: &mut B, max_bytes: usize) -> Result<Collected, CollectError<B::Error>> {
    let mut held = None;
    let result = collect_into(body, max_bytes, &mut held).await;
    // Success consumes the held frame; an error returns it to the producer.
    if let Some(frame) = held.take() {
        body.recycle(frame);
    }
    result
}

async fn collect_into<B: Body + ?Sized>(
    body: &mut B,
    max_bytes: usize,
    held: &mut Option<B::Data>,
) -> Result<Collected, CollectError<B::Error>> {
    let hint = body.size_hint();
    let trailer_hint = body.trailer_hint();
    let max_length = u64::try_from(max_bytes).unwrap_or(u64::MAX);
    if hint.lower() > max_length {
        return Err(CollectError::LimitExceeded { limit: max_bytes });
    }
    let shareable = shares_without_copy::<B::Data>();
    let mut data: Option<Vec<u8>> = None;
    let mut len = 0;
    let mut trailers = None;

    loop {
        karmaio::runtime::coop::consume_budget().await;
        let Some(frame) = body.next_frame().await.map_err(CollectError::Body)? else {
            if (len as u64) < hint.lower() {
                return Err(CollectError::LengthMismatch);
            }
            let data = match (held.take(), data) {
                (Some(frame), _) => match into_shared(frame) {
                    Ok(bytes) => bytes,
                    Err(frame) => {
                        let bytes = Bytes::copy_from_slice(frame.as_init());
                        body.recycle(frame);
                        bytes
                    }
                },
                (None, Some(data)) => Bytes::from(data),
                (None, None) => Bytes::new(),
            };
            return Ok(Collected { data, trailers });
        };
        match frame.kind {
            Kind::Data(frame) => {
                // Finish processing and reclaim or hold the owned frame before any await.
                let new_len = match checked_append(len, frame.as_init().len(), max_bytes, hint, trailers.is_some()) {
                    Ok(new_len) => new_len,
                    Err(error) => {
                        body.recycle(frame);
                        return Err(error);
                    }
                };
                if frame.as_init().is_empty() {
                    body.recycle(frame);
                    continue;
                }
                // Hold the first frame while it may be the only one; a lower
                // bound beyond it proves that more data follows.
                if shareable && held.is_none() && data.is_none() && hint.lower() <= new_len as u64 {
                    *held = Some(frame);
                    len = new_len;
                    continue;
                }
                let storage = match &mut data {
                    Some(storage) => storage,
                    None => data.insert(contiguous(hint)?),
                };
                if let Some(first) = held.take() {
                    let result = append(storage, first.as_init(), max_bytes);
                    body.recycle(first);
                    if let Err(error) = result {
                        body.recycle(frame);
                        return Err(error);
                    }
                }
                let result = append(storage, frame.as_init(), max_bytes);
                body.recycle(frame);
                result?;
                len = new_len;
            }
            Kind::Trailers(fields) => {
                if trailers.is_some() {
                    return Err(CollectError::InvalidSequence);
                }
                if trailer_hint == TrailerHint::None {
                    return Err(CollectError::UnexpectedTrailers);
                }
                trailers = Some(fields);
            }
        }
    }
}

/// Allocates contiguous storage for the body's exact length, when it has one.
fn contiguous<E>(hint: SizeHint) -> Result<Vec<u8>, CollectError<E>> {
    let capacity = hint.exact().map_or(Ok(0), |length| {
        usize::try_from(length).map_err(|_| CollectError::LengthOverflow)
    })?;
    let mut data = Vec::new();
    data.try_reserve_exact(capacity).map_err(CollectError::Allocation)?;
    Ok(data)
}

/// Returns whether [`into_shared`] converts `D` without copying.
fn shares_without_copy<D: 'static>() -> bool {
    let id = TypeId::of::<D>();
    [
        TypeId::of::<Bytes>(),
        TypeId::of::<BytesMut>(),
        TypeId::of::<Vec<u8>>(),
        TypeId::of::<Box<[u8]>>(),
        TypeId::of::<String>(),
        TypeId::of::<&'static [u8]>(),
        TypeId::of::<&'static str>(),
    ]
    .contains(&id)
}

/// Converts an owned buffer to `Bytes` without copying, or returns it unchanged.
///
/// `IoBuf` requires `'static`, so every body data type can be inspected here.
fn into_shared<D: 'static>(data: D) -> Result<Bytes, D> {
    fn take<T: 'static>(slot: &mut dyn Any) -> Option<T> {
        slot.downcast_mut::<Option<T>>().and_then(Option::take)
    }

    let mut slot = Some(data);
    let any: &mut dyn Any = &mut slot;
    let shared = None
        .or_else(|| take::<Bytes>(any))
        .or_else(|| take::<BytesMut>(any).map(BytesMut::freeze))
        .or_else(|| take::<Vec<u8>>(any).map(Bytes::from))
        .or_else(|| take::<Box<[u8]>>(any).map(Bytes::from))
        .or_else(|| take::<String>(any).map(Bytes::from))
        .or_else(|| take::<&'static [u8]>(any).map(Bytes::from_static))
        .or_else(|| take::<&'static str>(any).map(|text| Bytes::from_static(text.as_bytes())));
    match shared {
        Some(bytes) => Ok(bytes),
        None => Err(slot.expect("unconverted data remains in its slot")),
    }
}

/// Validates ordering, the limit, and declared bounds for one more data frame.
fn checked_append<E>(
    len: usize,
    frame: usize,
    limit: usize,
    hint: SizeHint,
    after_trailers: bool,
) -> Result<usize, CollectError<E>> {
    if after_trailers {
        return Err(CollectError::InvalidSequence);
    }
    let new_len = checked_total(len, frame, limit)?;
    if hint.upper().is_some_and(|upper| (new_len as u64) > upper) {
        return Err(CollectError::LengthMismatch);
    }
    Ok(new_len)
}

/// Copies an already validated frame into contiguous storage.
fn append<E>(data: &mut Vec<u8>, frame: &[u8], limit: usize) -> Result<(), CollectError<E>> {
    reserve_for_append(data, data.len() + frame.len(), limit).map_err(CollectError::Allocation)?;
    data.extend_from_slice(frame);
    Ok(())
}

fn reserve_for_append(data: &mut Vec<u8>, new_len: usize, limit: usize) -> Result<(), TryReserveError> {
    if new_len <= data.capacity() {
        return Ok(());
    }

    let target = data.capacity().saturating_mul(2).max(new_len).min(limit);
    data.try_reserve_exact(target - data.len())
}

/// A bounded body collected into contiguous bytes and optional trailers.
#[derive(Debug)]
pub struct Collected {
    data: Bytes,
    trailers: Option<HeaderMap>,
}

impl Collected {
    /// Returns the collected body bytes.
    #[inline]
    pub const fn bytes(&self) -> &Bytes {
        &self.data
    }

    /// Returns the received trailers, when the body supplied them.
    #[inline]
    pub const fn trailers(&self) -> Option<&HeaderMap> {
        self.trailers.as_ref()
    }

    /// Separates the collected bytes and trailers without copying.
    #[inline]
    pub fn into_parts(self) -> (Bytes, Option<HeaderMap>) {
        (self.data, self.trailers)
    }
}

impl AsRef<[u8]> for Collected {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

/// An error produced while collecting a bounded body.
#[derive(Debug)]
pub enum CollectError<E> {
    /// The source body failed while producing its next frame.
    Body(E),
    /// The collected data would exceed the caller's byte limit.
    LimitExceeded {
        /// The maximum number of bytes accepted by the operation.
        limit: usize,
    },
    /// Aggregate frame lengths overflowed the platform's address space.
    LengthOverflow,
    /// Reserving bounded output storage failed.
    Allocation(TryReserveError),
    /// The body emitted data outside its declared remaining-size bounds.
    LengthMismatch,
    /// The body produced trailers despite promising none.
    UnexpectedTrailers,
    /// The body emitted frames in an invalid order.
    InvalidSequence,
}

impl<E> fmt::Display for CollectError<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Body(_) => formatter.write_str("body failed while being collected"),
            Self::LimitExceeded { limit } => write!(formatter, "body exceeds collection limit of {limit} bytes"),
            Self::LengthOverflow => formatter.write_str("collected body length overflowed"),
            Self::Allocation(_) => formatter.write_str("could not allocate bounded body storage"),
            Self::LengthMismatch => formatter.write_str("body length did not match its size hint"),
            Self::UnexpectedTrailers => formatter.write_str("body produced unexpected trailers"),
            Self::InvalidSequence => formatter.write_str("body emitted an invalid frame sequence"),
        }
    }
}

impl<E> StdError for CollectError<E>
where
    E: StdError + 'static,
{
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Body(error) => Some(error),
            Self::Allocation(error) => Some(error),
            Self::LimitExceeded { .. }
            | Self::LengthOverflow
            | Self::InvalidSequence
            | Self::LengthMismatch
            | Self::UnexpectedTrailers => None,
        }
    }
}

#[derive(Debug)]
enum AggregateError {
    Overflow,
    Limit { limit: usize },
}

fn checked_total(current: usize, additional: usize, limit: usize) -> Result<usize, AggregateError> {
    let total = current.checked_add(additional).ok_or(AggregateError::Overflow)?;
    if total > limit {
        return Err(AggregateError::Limit { limit });
    }
    Ok(total)
}

impl<E> From<AggregateError> for CollectError<E> {
    fn from(error: AggregateError) -> Self {
        match error {
            AggregateError::Overflow => Self::LengthOverflow,
            AggregateError::Limit { limit } => Self::LimitExceeded { limit },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{AggregateError, CollectError, checked_total, collect};
    use crate::body::{Body, Frame, SizeHint, TrailerHint};
    use http::HeaderMap;
    use karmaio::buf::IoBuf;
    use std::{cell::Cell, collections::VecDeque, rc::Rc};

    struct TestData {
        bytes: &'static [u8],
        recycled: Rc<Cell<usize>>,
    }

    impl IoBuf for TestData {
        fn as_init(&self) -> &[u8] {
            self.bytes
        }
    }

    struct TestBody {
        frames: VecDeque<Result<Frame<TestData>, &'static str>>,
        length: SizeHint,
        trailers: TrailerHint,
        recycled: Rc<Cell<usize>>,
        polls: Rc<Cell<usize>>,
    }

    impl TestBody {
        fn new(length: SizeHint, frames: impl IntoIterator<Item = Result<Frame<TestData>, &'static str>>) -> Self {
            Self {
                frames: frames.into_iter().collect(),
                length,
                trailers: TrailerHint::MayHave,
                recycled: Rc::new(Cell::new(0)),
                polls: Rc::new(Cell::new(0)),
            }
        }

        fn data(&self, bytes: &'static [u8]) -> TestData {
            TestData {
                bytes,
                recycled: Rc::clone(&self.recycled),
            }
        }
    }

    impl Body for TestBody {
        type Data = TestData;
        type Error = &'static str;

        async fn next_frame(&mut self) -> Result<Option<Frame<Self::Data>>, Self::Error> {
            self.polls.set(self.polls.get() + 1);
            self.frames.pop_front().transpose()
        }

        fn size_hint(&self) -> SizeHint {
            self.length
        }

        fn trailer_hint(&self) -> TrailerHint {
            self.trailers
        }

        fn recycle(&mut self, data: Self::Data) {
            data.recycled.set(data.recycled.get() + 1);
        }
    }

    #[test]
    fn empty_exact_and_multi_frame_bodies_respect_limits() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let mut empty = TestBody::new(SizeHint::with_exact(0), []);
            let collected = collect(&mut empty, 0).await.unwrap();
            assert!(collected.as_ref().is_empty());

            let mut body = TestBody::new(SizeHint::with_exact(5), []);
            body.frames.push_back(Ok(Frame::data(body.data(b"ab"))));
            body.frames.push_back(Ok(Frame::data(body.data(b"cde"))));
            let recycled = Rc::clone(&body.recycled);
            let collected = collect(&mut body, 5).await.unwrap();

            assert_eq!(collected.as_ref(), b"abcde");
            assert_eq!(recycled.get(), 2);
        });
    }

    #[test]
    fn over_limit_frame_is_recycled_and_stops_polling() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let mut body = TestBody::new(SizeHint::new(), []);
            body.frames.push_back(Ok(Frame::data(body.data(b"too big"))));
            body.frames.push_back(Err("must not poll"));
            let recycled = Rc::clone(&body.recycled);
            let polls = Rc::clone(&body.polls);

            let error = collect(&mut body, 3).await.unwrap_err();

            assert!(matches!(error, CollectError::LimitExceeded { limit: 3 }));
            assert_eq!(recycled.get(), 1);
            assert_eq!(polls.get(), 1);
        });
    }

    #[test]
    fn declared_over_limit_body_is_not_polled() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let mut body = TestBody::new(SizeHint::with_exact(8), [Err("must not poll")]);

            assert!(matches!(
                collect(&mut body, 7).await,
                Err(CollectError::LimitExceeded { limit: 7 })
            ));
            assert_eq!(body.polls.get(), 0);
        });
    }

    #[test]
    fn body_error_and_invalid_sequence_are_terminal() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let mut failed = TestBody::new(SizeHint::new(), [Err("broken")]);
            assert!(matches!(
                collect(&mut failed, 8).await,
                Err(CollectError::Body("broken"))
            ));

            let mut invalid = TestBody::new(SizeHint::new(), []);
            invalid.frames.push_back(Ok(Frame::trailers(HeaderMap::new())));
            invalid.frames.push_back(Ok(Frame::data(invalid.data(b"late"))));
            let recycled = Rc::clone(&invalid.recycled);
            assert!(matches!(
                collect(&mut invalid, 8).await,
                Err(CollectError::InvalidSequence)
            ));
            assert_eq!(recycled.get(), 1);
        });
    }

    #[test]
    fn aggregate_length_checks_overflow_before_the_limit() {
        assert!(matches!(
            checked_total(usize::MAX, 1, usize::MAX),
            Err(AggregateError::Overflow)
        ));
        assert!(matches!(
            checked_total(3, 2, 4),
            Err(AggregateError::Limit { limit: 4 })
        ));
        assert_eq!(checked_total(3, 2, 5).unwrap(), 5);
    }

    #[test]
    fn declared_bounds_are_checked_against_data_and_reclaimed_on_error() {
        karmaio::Runtime::new().unwrap().block_on(async {
            for (hint, expected_polls) in [
                (SizeHint::with_exact(3), 2),
                (SizeHint::with_exact(1), 1),
                (SizeHint::with_bounds(0, Some(1)).unwrap(), 1),
                (SizeHint::with_bounds(3, None).unwrap(), 2),
            ] {
                let mut body = TestBody::new(hint, []);
                body.frames.push_back(Ok(Frame::data(body.data(b"ab"))));
                assert!(matches!(collect(&mut body, 8).await, Err(CollectError::LengthMismatch)));
                assert_eq!(body.recycled.get(), 1);
                assert_eq!(body.polls.get(), expected_polls);
            }
        });
    }

    #[test]
    fn forbidden_and_duplicate_trailers_stop_collection() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let mut body = TestBody::new(SizeHint::new(), [Ok(Frame::trailers(HeaderMap::new()))]);
            body.trailers = TrailerHint::None;
            assert!(matches!(
                collect(&mut body, 0).await,
                Err(CollectError::UnexpectedTrailers)
            ));
            assert_eq!(body.polls.get(), 1);

            let mut body = TestBody::new(
                SizeHint::new(),
                [
                    Ok(Frame::trailers(HeaderMap::new())),
                    Ok(Frame::trailers(HeaderMap::new())),
                    Err("must not poll"),
                ],
            );
            assert!(matches!(
                collect(&mut body, 0).await,
                Err(CollectError::InvalidSequence)
            ));
            assert_eq!(body.polls.get(), 2);
        });
    }

    #[test]
    fn ready_empty_frames_yield_and_are_reclaimed_before_cancellation() {
        use std::{
            future::Future,
            pin::pin,
            sync::{
                Arc,
                atomic::{AtomicUsize, Ordering},
            },
            task::{Context, Wake, Waker},
        };

        #[derive(Default)]
        struct WakeCount(AtomicUsize);
        impl Wake for WakeCount {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        // More ready frames than one task poll's cooperative budget.
        const FRAMES: usize = 300;
        // The runtime gives the root future a budget; outside one it is unlimited.
        karmaio::Runtime::new().unwrap().block_on(async {
            let mut body = TestBody::new(SizeHint::with_exact(0), []);
            for _ in 0..FRAMES {
                body.frames.push_back(Ok(Frame::data(body.data(b""))));
            }
            let polls = Rc::clone(&body.polls);
            let recycled = Rc::clone(&body.recycled);
            let wakes = Arc::new(WakeCount::default());
            let waker = Waker::from(Arc::clone(&wakes));
            let mut context = Context::from_waker(&waker);
            {
                let mut collecting = pin!(collect(&mut body, 0));
                assert!(collecting.as_mut().poll(&mut context).is_pending());
                assert!(polls.get() > 0 && polls.get() < FRAMES);
                assert_eq!(recycled.get(), polls.get());
                assert!(wakes.0.load(Ordering::Relaxed) > 0);
            }
            assert_eq!(body.frames.len(), FRAMES - polls.get());
            assert_eq!(recycled.get(), polls.get());
        });
    }

    /// A body of `Bytes` frames that counts polls and recycled buffers.
    struct SharedBody {
        frames: VecDeque<Result<Frame<bytes::Bytes>, &'static str>>,
        length: SizeHint,
        recycled: Rc<Cell<usize>>,
        /// Recycle counts observed at each poll after the first.
        recycled_at_poll: Vec<usize>,
        polled: bool,
    }

    impl Body for SharedBody {
        type Data = bytes::Bytes;
        type Error = &'static str;

        async fn next_frame(&mut self) -> Result<Option<Frame<bytes::Bytes>>, Self::Error> {
            if std::mem::replace(&mut self.polled, true) {
                self.recycled_at_poll.push(self.recycled.get());
            }
            self.frames.pop_front().transpose()
        }

        fn size_hint(&self) -> SizeHint {
            self.length
        }

        fn recycle(&mut self, _: bytes::Bytes) {
            self.recycled.set(self.recycled.get() + 1);
        }
    }

    fn shared(length: SizeHint, frames: &[&'static [u8]]) -> (SharedBody, Vec<bytes::Bytes>) {
        let data: Vec<_> = frames.iter().map(|frame| bytes::Bytes::from_static(frame)).collect();
        let body = SharedBody {
            frames: data.iter().cloned().map(|data| Ok(Frame::data(data))).collect(),
            length,
            recycled: Rc::new(Cell::new(0)),
            recycled_at_poll: Vec::new(),
            polled: false,
        };
        (body, data)
    }

    #[test]
    fn test_single_shareable_frame_is_collected_without_copying() {
        karmaio::Runtime::new().unwrap().block_on(async {
            for length in [SizeHint::new(), SizeHint::with_exact(5)] {
                let (mut body, frames) = shared(length, &[b"hello"]);
                let mut trailers = HeaderMap::new();
                trailers.insert("x-done", "1".parse().unwrap());
                body.frames.push_back(Ok(Frame::trailers(trailers)));

                let collected = collect(&mut body, 5).await.unwrap();
                assert_eq!(collected.bytes().as_ptr(), frames[0].as_ptr());
                assert_eq!(collected.trailers().unwrap()["x-done"], "1");
                assert_eq!(body.recycled.get(), 0, "the shared frame is not recycled");
            }

            let vec = b"owned".to_vec();
            let pointer = vec.as_ptr();
            let collected = collect(&mut crate::body::Full::new(vec), 5).await.unwrap();
            assert_eq!(collected.bytes().as_ptr(), pointer);
        });
    }

    #[test]
    fn test_second_frame_copies_and_recycles_the_held_frame() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let (mut body, frames) = shared(SizeHint::new(), &[b"ab", b"", b"cde", b"f"]);
            let collected = collect(&mut body, 6).await.unwrap();
            assert_eq!(collected.as_ref(), b"abcdef");
            assert_ne!(collected.bytes().as_ptr(), frames[0].as_ptr());
            assert_eq!(body.recycled.get(), 4, "every frame is recycled once copying starts");
            // The first frame is held across one poll, the empty frame is
            // recycled at once, and the held frame is recycled with the third.
            assert_eq!(body.recycled_at_poll, [0, 1, 3, 4]);
        });
    }

    #[test]
    fn test_known_longer_body_copies_the_first_frame_without_holding_it() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let (mut body, _) = shared(SizeHint::with_exact(5), &[b"ab", b"cde"]);
            let collected = collect(&mut body, 5).await.unwrap();
            assert_eq!(collected.as_ref(), b"abcde");
            assert_eq!(
                body.recycled_at_poll,
                [1, 2],
                "each frame is recycled before the next poll"
            );
        });
    }

    #[test]
    fn test_held_frame_is_recycled_when_collection_fails() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let (mut body, _) = shared(SizeHint::new(), &[b"ab"]);
            body.frames.push_back(Err("broken"));
            assert!(matches!(collect(&mut body, 5).await, Err(CollectError::Body("broken"))));
            assert_eq!(body.recycled.get(), 1);

            let (mut body, _) = shared(SizeHint::new(), &[b"ab", b"cdef"]);
            let error = collect(&mut body, 3).await.unwrap_err();
            assert!(matches!(error, CollectError::LimitExceeded { limit: 3 }));
            assert_eq!(body.recycled.get(), 2, "the held and the rejected frames are recycled");
        });
    }
}
