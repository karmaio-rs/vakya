use super::{Body, Frame, SizeHint, TrailerHint};
use karmaio::buf::IoBuf;
use std::{fmt, future::Future, pin::Pin};

/// One of two statically dispatched body types.
///
/// The variants may have different data and error types; their outputs use
/// `Either` too. This adds no allocation or dynamic dispatch. Recovered data
/// returns to its originating variant, or is dropped if that variant has been
/// replaced while the frame was outstanding.
#[derive(Clone, Copy, Debug)]
pub enum Either<A, B> {
    /// The first body variant.
    Left(A),
    /// The second body variant.
    Right(B),
}

impl<A> Either<A, A> {
    /// Removes the `Either` wrapper when both variants have the same type.
    #[inline]
    pub fn into_inner(self) -> A {
        match self {
            Self::Left(body) | Self::Right(body) => body,
        }
    }
}

impl<A, B> Body for Either<A, B>
where
    A: Body,
    B: Body,
{
    type Data = Either<A::Data, B::Data>;
    type Error = Either<A::Error, B::Error>;

    async fn next_frame(&mut self) -> Result<Option<Frame<Self::Data>>, Self::Error> {
        match self {
            Self::Left(body) => body
                .next_frame()
                .await
                .map(|frame| map_frame(frame, Either::Left))
                .map_err(Either::Left),
            Self::Right(body) => body
                .next_frame()
                .await
                .map(|frame| map_frame(frame, Either::Right))
                .map_err(Either::Right),
        }
    }

    #[inline]
    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Left(body) => body.size_hint(),
            Self::Right(body) => body.size_hint(),
        }
    }

    #[inline]
    fn trailer_hint(&self) -> TrailerHint {
        match self {
            Self::Left(body) => body.trailer_hint(),
            Self::Right(body) => body.trailer_hint(),
        }
    }

    #[inline]
    fn is_end_stream(&self) -> bool {
        match self {
            Self::Left(body) => body.is_end_stream(),
            Self::Right(body) => body.is_end_stream(),
        }
    }

    #[inline]
    fn recycle(&mut self, data: Self::Data) {
        match (self, data) {
            (Self::Left(body), Either::Left(data)) => body.recycle(data),
            (Self::Right(body), Either::Right(data)) => body.recycle(data),
            (_, data) => drop(data),
        }
    }
}

fn map_frame<A, B>(frame: Option<Frame<A>>, map: impl FnOnce(A) -> B) -> Option<Frame<B>> {
    frame.map(|frame| frame.map_data(map))
}

impl<A: IoBuf, B: IoBuf> IoBuf for Either<A, B> {
    #[inline]
    fn as_init(&self) -> &[u8] {
        match self {
            Self::Left(data) => data.as_init(),
            Self::Right(data) => data.as_init(),
        }
    }
}

impl<A: std::fmt::Display, B: std::fmt::Display> std::fmt::Display for Either<A, B> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Left(error) => error.fmt(formatter),
            Self::Right(error) => error.fmt(formatter),
        }
    }
}

impl<A: std::error::Error + 'static, B: std::error::Error + 'static> std::error::Error for Either<A, B> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Left(error) => error,
            Self::Right(error) => error,
        })
    }
}

/// A body that transforms errors from an inner body.
///
/// Frames and recovered data pass through unchanged. The mapping function runs
/// only when the inner body returns an error.
#[derive(Clone, Copy, Debug)]
pub struct MapError<B, F> {
    body: B,
    map: F,
}

impl<B, F> MapError<B, F> {
    /// Creates an error-mapping body wrapper.
    #[inline]
    pub const fn new(body: B, map: F) -> Self {
        Self { body, map }
    }

    /// Returns a shared reference to the inner body.
    #[inline]
    pub const fn get_ref(&self) -> &B {
        &self.body
    }

    /// Returns an exclusive reference to the inner body.
    #[inline]
    pub const fn get_mut(&mut self) -> &mut B {
        &mut self.body
    }

    /// Removes this wrapper and returns the inner body.
    #[inline]
    pub fn into_inner(self) -> B {
        self.body
    }
}

impl<B, F, E> Body for MapError<B, F>
where
    B: Body,
    F: FnMut(B::Error) -> E,
{
    type Data = B::Data;
    type Error = E;

    async fn next_frame(&mut self) -> Result<Option<Frame<Self::Data>>, Self::Error> {
        self.body.next_frame().await.map_err(&mut self.map)
    }

    #[inline]
    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }

    #[inline]
    fn trailer_hint(&self) -> TrailerHint {
        self.body.trailer_hint()
    }

    #[inline]
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    #[inline]
    fn recycle(&mut self, data: Self::Data) {
        self.body.recycle(data);
    }
}

/// A body that observes frames without changing payloads or metadata.
///
/// The observer is called once for each yielded frame. Recycling is forwarded
/// to the original producer. Errors pass through without calling the observer.
#[derive(Debug)]
pub struct InspectFrame<B, F> {
    body: B,
    inspect: F,
}

impl<B, F> InspectFrame<B, F> {
    /// Wraps a body with a synchronous frame observer.
    #[inline]
    pub const fn new(body: B, inspect: F) -> Self {
        Self { body, inspect }
    }
}

impl<B: Body, F: FnMut(&Frame<B::Data>)> Body for InspectFrame<B, F> {
    type Data = B::Data;
    type Error = B::Error;

    async fn next_frame(&mut self) -> Result<Option<Frame<Self::Data>>, Self::Error> {
        let frame = self.body.next_frame().await?;
        if let Some(frame) = &frame {
            (self.inspect)(frame);
        }
        Ok(frame)
    }

    #[inline]
    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
    #[inline]
    fn trailer_hint(&self) -> TrailerHint {
        self.body.trailer_hint()
    }
    #[inline]
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
    #[inline]
    fn recycle(&mut self, data: Self::Data) {
        self.body.recycle(data);
    }
}

/// A body that observes errors without changing them.
///
/// The observer is called once with each error the inner body returns, for
/// example to log or count failures. Frames, metadata, and recycling pass
/// through unchanged.
#[derive(Clone, Copy, Debug)]
pub struct InspectError<B, F> {
    body: B,
    inspect: F,
}

impl<B, F> InspectError<B, F> {
    /// Wraps a body with a synchronous error observer.
    #[inline]
    pub const fn new(body: B, inspect: F) -> Self {
        Self { body, inspect }
    }

    /// Removes this wrapper and returns the inner body.
    #[inline]
    pub fn into_inner(self) -> B {
        self.body
    }
}

impl<B: Body, F: FnMut(&B::Error)> Body for InspectError<B, F> {
    type Data = B::Data;
    type Error = B::Error;

    async fn next_frame(&mut self) -> Result<Option<Frame<Self::Data>>, Self::Error> {
        self.body.next_frame().await.inspect_err(&mut self.inspect)
    }

    #[inline]
    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
    #[inline]
    fn trailer_hint(&self) -> TrailerHint {
        self.body.trailer_hint()
    }
    #[inline]
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
    #[inline]
    fn recycle(&mut self, data: Self::Data) {
        self.body.recycle(data);
    }
}

/// A body that transforms each frame and invalidates its original metadata.
///
/// The mapping function must preserve valid data/trailer ordering. Size is
/// unknown and trailers are possible until termination. Recovered output is
/// dropped: arbitrary transformations do not retain a route to the original
/// producer's buffer. Use error mapping or inspection to preserve recycling.
#[derive(Debug)]
pub struct MapFrame<B, F> {
    body: B,
    map: F,
    done: bool,
}

impl<B, F> MapFrame<B, F> {
    /// Wraps a body with a synchronous frame transformation.
    #[inline]
    pub const fn new(body: B, map: F) -> Self {
        Self { body, map, done: false }
    }
}

impl<B, F, D> Body for MapFrame<B, F>
where
    B: Body,
    F: FnMut(Frame<B::Data>) -> Frame<D>,
    D: IoBuf,
{
    type Data = D;
    type Error = B::Error;

    async fn next_frame(&mut self) -> Result<Option<Frame<D>>, Self::Error> {
        if self.done {
            return Ok(None);
        }
        match self.body.next_frame().await {
            Ok(Some(frame)) => Ok(Some((self.map)(frame))),
            result => {
                self.done = true;
                result.map(|_| None)
            }
        }
    }

    #[inline]
    fn size_hint(&self) -> SizeHint {
        if self.done {
            SizeHint::with_exact(0)
        } else {
            SizeHint::new()
        }
    }
    #[inline]
    fn trailer_hint(&self) -> TrailerHint {
        if self.done {
            TrailerHint::None
        } else {
            TrailerHint::MayHave
        }
    }
    #[inline]
    fn is_end_stream(&self) -> bool {
        self.done
    }
}

/// A body that appends supplied fields to its trailing headers.
///
/// Existing trailer values are preserved, including duplicate names. If the
/// source has no trailers, one frame is emitted after successful completion.
/// Producer errors are preserved, even after an existing trailers frame. On
/// error, fields not yet attached are discarded. Payload metadata and recycling
/// are forwarded; pending trailers prevent an early end-of-stream hint.
#[derive(Debug)]
pub struct WithTrailers<B> {
    body: B,
    pending: Option<http::HeaderMap>,
    done: bool,
}

impl<B> WithTrailers<B> {
    /// Attaches fields without copying their values or allocating another map.
    ///
    /// Merging into existing trailers can grow that map. HTTP execution is
    /// responsible for validating trailer fields and wire-size limits.
    #[inline]
    pub fn new(body: B, trailers: http::HeaderMap) -> Self {
        Self {
            body,
            pending: Some(trailers),
            done: false,
        }
    }
}

impl<B: Body> Body for WithTrailers<B> {
    type Data = B::Data;
    type Error = B::Error;

    async fn next_frame(&mut self) -> Result<Option<Frame<Self::Data>>, Self::Error> {
        if self.done {
            return Ok(None);
        }
        match self.body.next_frame().await {
            Ok(Some(mut frame)) => {
                if let super::frame::Kind::Trailers(fields) = &mut frame.kind
                    && let Some(pending) = self.pending.take()
                {
                    append_fields(fields, pending);
                }
                Ok(Some(frame))
            }
            Ok(None) => {
                self.done = true;
                Ok(self.pending.take().map(Frame::trailers))
            }
            Err(error) => {
                self.done = true;
                self.pending = None;
                Err(error)
            }
        }
    }

    #[inline]
    fn size_hint(&self) -> SizeHint {
        if self.done {
            SizeHint::with_exact(0)
        } else {
            self.body.size_hint()
        }
    }
    #[inline]
    fn trailer_hint(&self) -> TrailerHint {
        if self.done {
            TrailerHint::None
        } else if self.pending.is_some() {
            TrailerHint::MayHave
        } else {
            self.body.trailer_hint()
        }
    }
    #[inline]
    fn is_end_stream(&self) -> bool {
        self.done
    }
    #[inline]
    fn recycle(&mut self, data: Self::Data) {
        self.body.recycle(data);
    }
}

/// Appends every value of `extra` to `fields`, preserving duplicates.
fn append_fields(fields: &mut http::HeaderMap, extra: http::HeaderMap) {
    let mut name = None;
    for (next_name, value) in extra {
        if next_name.is_some() {
            name = next_name;
        }
        // HeaderMap's owned iterator uses None only for subsequent values of
        // the preceding field name.
        fields.append(name.as_ref().expect("trailer value has a field name"), value);
    }
}

/// A body that appends trailing fields computed after its payload ends.
///
/// The future is polled only after the source body ends, so it can read state
/// gathered while the payload streamed, such as a checksum recorded through
/// [`super::BodyExt::inspect_frame`]. Its fields are appended to the source's
/// trailers, or emitted as a trailers frame if the source had none. `Ok(None)`
/// adds nothing.
///
/// The future is boxed once, at construction, and kept across dropped
/// [`Body::next_frame`] calls, so canceling a frame wait loses no progress.
/// A source error discards the future without polling it. Payload metadata and
/// recycling are forwarded.
pub struct WithComputedTrailers<B, F> {
    body: B,
    trailers: Option<Pin<Box<F>>>,
    /// Source trailers held until the computed fields are merged in.
    held: Option<http::HeaderMap>,
    source_done: bool,
    done: bool,
}

impl<B, F> WithComputedTrailers<B, F> {
    /// Attaches a future that computes trailing fields after the payload.
    pub fn new(body: B, trailers: F) -> Self {
        Self {
            body,
            trailers: Some(Box::pin(trailers)),
            held: None,
            source_done: false,
            done: false,
        }
    }
}

impl<B: fmt::Debug, F> fmt::Debug for WithComputedTrailers<B, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WithComputedTrailers")
            .field("body", &self.body)
            .field("pending", &self.trailers.is_some())
            .field("done", &self.done)
            .finish()
    }
}

impl<B, F> Body for WithComputedTrailers<B, F>
where
    B: Body,
    F: Future<Output = Result<Option<http::HeaderMap>, B::Error>>,
{
    type Data = B::Data;
    type Error = B::Error;

    async fn next_frame(&mut self) -> Result<Option<Frame<Self::Data>>, Self::Error> {
        if self.done {
            return Ok(None);
        }
        if !self.source_done {
            match self.body.next_frame().await {
                Ok(Some(frame)) => match frame.kind {
                    super::frame::Kind::Trailers(fields) => {
                        self.held = Some(fields);
                        self.source_done = true;
                    }
                    super::frame::Kind::Data(_) => return Ok(Some(frame)),
                },
                Ok(None) => self.source_done = true,
                Err(error) => {
                    self.done = true;
                    self.trailers = None;
                    self.held = None;
                    return Err(error);
                }
            }
        }

        let computed = match self.trailers.as_mut() {
            Some(trailers) => trailers.as_mut().await,
            None => Ok(None),
        };
        self.trailers = None;
        self.done = true;
        let held = self.held.take();
        let fields = match (held, computed?) {
            (Some(mut fields), Some(extra)) => {
                append_fields(&mut fields, extra);
                Some(fields)
            }
            (held, extra) => held.or(extra),
        };
        Ok(fields.map(Frame::trailers))
    }

    #[inline]
    fn size_hint(&self) -> SizeHint {
        if self.source_done {
            SizeHint::with_exact(0)
        } else {
            self.body.size_hint()
        }
    }
    #[inline]
    fn trailer_hint(&self) -> TrailerHint {
        if self.done {
            TrailerHint::None
        } else if self.trailers.is_some() || self.held.is_some() {
            TrailerHint::MayHave
        } else {
            self.body.trailer_hint()
        }
    }
    #[inline]
    fn is_end_stream(&self) -> bool {
        self.done
    }
    #[inline]
    fn recycle(&mut self, data: Self::Data) {
        self.body.recycle(data);
    }
}

#[cfg(test)]
mod tests {
    use super::{Body, Either, Frame, MapError, SizeHint};
    use crate::body::{Empty, Full};
    use karmaio::buf::IoBuf;
    use std::{
        cell::Cell,
        future::Future,
        pin::pin,
        rc::Rc,
        task::{Context, Poll, Waker},
    };

    fn complete<F>(future: F) -> F::Output
    where
        F: Future,
    {
        let mut future = pin!(future);
        let mut context = Context::from_waker(Waker::noop());

        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("test body unexpectedly returned pending"),
        }
    }

    struct TestBody {
        state: TestState,
        length: SizeHint,
        recycled: Rc<Cell<usize>>,
    }

    enum TestState {
        Data(Vec<u8>),
        Error(&'static str),
        Done,
    }

    impl TestBody {
        fn data(data: &'static [u8], recycled: Rc<Cell<usize>>) -> Self {
            Self {
                state: TestState::Data(data.to_vec()),
                length: SizeHint::with_exact(data.len() as u64),
                recycled,
            }
        }

        fn error(error: &'static str) -> Self {
            Self {
                state: TestState::Error(error),
                length: SizeHint::new(),
                recycled: Rc::new(Cell::new(0)),
            }
        }
    }

    impl Body for TestBody {
        type Data = Vec<u8>;
        type Error = &'static str;

        async fn next_frame(&mut self) -> Result<Option<Frame<Self::Data>>, Self::Error> {
            self.length = SizeHint::with_exact(0);
            match std::mem::replace(&mut self.state, TestState::Done) {
                TestState::Data(data) => Ok(Some(Frame::data(data))),
                TestState::Error(error) => Err(error),
                TestState::Done => Ok(None),
            }
        }

        fn size_hint(&self) -> SizeHint {
            self.length
        }

        fn recycle(&mut self, data: Self::Data) {
            assert!(!data.as_init().is_empty());
            self.recycled.set(self.recycled.get() + 1);
        }
    }

    struct OtherBody(TestBody);

    impl Body for OtherBody {
        type Data = Vec<u8>;
        type Error = &'static str;

        async fn next_frame(&mut self) -> Result<Option<Frame<Self::Data>>, Self::Error> {
            self.0.next_frame().await
        }

        fn size_hint(&self) -> SizeHint {
            self.0.size_hint()
        }

        fn recycle(&mut self, data: Self::Data) {
            self.0.recycle(data);
        }
    }

    #[test]
    fn either_supports_different_buffer_and_error_types() {
        let recycled = Rc::new(Cell::new(0));
        let mut left: Either<TestBody, Full<bytes::Bytes>> =
            Either::Left(TestBody::data(b"left", Rc::clone(&recycled)));
        assert_eq!(left.size_hint(), SizeHint::with_exact(4));
        let data = complete(left.next_frame())
            .unwrap()
            .expect("missing frame")
            .into_data()
            .expect("missing data");
        assert_eq!(data.as_init(), b"left");
        left.recycle(data);
        assert_eq!(recycled.get(), 1);
        let mut right: Either<TestBody, Full<bytes::Bytes>> =
            Either::Right(Full::new(bytes::Bytes::from_static(b"right")));
        let data = complete(right.next_frame())
            .unwrap()
            .expect("missing frame")
            .into_data()
            .expect("missing data");
        assert_eq!(data.as_init(), b"right");
        right.recycle(data);
        // A frame can outlive the enum variant that produced it. Recycling it
        // after replacement must not call either producer's recycling callback.
        left = Either::Left(TestBody::data(b"old", Rc::clone(&recycled)));
        let old = complete(left.next_frame()).unwrap().unwrap().into_data().unwrap();
        left = Either::Right(Full::new(bytes::Bytes::from_static(b"new")));
        left.recycle(old);
        assert_eq!(recycled.get(), 1);
        assert_eq!(
            complete(left.next_frame())
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap()
                .as_init(),
            b"new"
        );
        let mut failed: Either<TestBody, Empty> = Either::Left(TestBody::error("failure"));
        assert!(matches!(complete(failed.next_frame()), Err(Either::Left("failure"))));
    }

    #[test]
    fn either_right_forwards_frames_length_and_recycling() {
        let recycled = Rc::new(Cell::new(0));
        let mut body: Either<TestBody, OtherBody> =
            Either::Right(OtherBody(TestBody::data(b"right", Rc::clone(&recycled))));

        assert_eq!(body.size_hint(), SizeHint::with_exact(5));
        let data = complete(body.next_frame())
            .unwrap()
            .expect("missing frame")
            .into_data()
            .expect("missing data");
        body.recycle(data);
        assert_eq!(recycled.get(), 1);
    }

    #[test]
    fn composition_preserves_metadata_and_empty_data_is_not_end_of_stream() {
        use crate::body::{Empty, Full, TrailerHint};

        let body: Either<Full<Vec<u8>>, Empty> = Either::Left(Full::new(Vec::new()));
        let mut mapped = MapError::new(body, |error| error);
        let mut borrowed = &mut mapped;
        assert_eq!(borrowed.size_hint().exact(), Some(0));
        assert_eq!(borrowed.trailer_hint(), TrailerHint::None);
        assert!(!borrowed.is_end_stream());
        let frame = complete(Body::next_frame(&mut borrowed)).unwrap().unwrap();
        let data = frame.into_data().unwrap();
        assert!(data.as_init().is_empty());
        borrowed.recycle(data);
        assert!(borrowed.is_end_stream());
        assert!(complete(borrowed.next_frame()).unwrap().is_none());
    }

    fn fields(name: &'static str, value: &'static str) -> http::HeaderMap {
        let mut fields = http::HeaderMap::new();
        fields.insert(name, http::HeaderValue::from_static(value));
        fields
    }

    #[test]
    fn test_computed_trailers_run_after_payload_and_follow_the_data() {
        use super::WithComputedTrailers;

        let recycled = Rc::new(Cell::new(0));
        let seen = Rc::new(Cell::new(0));
        let observed = Rc::clone(&seen);
        let mut body = WithComputedTrailers::new(TestBody::data(b"abc", Rc::clone(&recycled)), async move {
            Ok(Some(fields(
                "x-seen",
                if observed.get() == 3 { "all" } else { "partial" },
            )))
        });
        assert_eq!(body.size_hint(), SizeHint::with_exact(3));
        assert_eq!(body.trailer_hint(), crate::body::TrailerHint::MayHave);

        let data = complete(body.next_frame()).unwrap().unwrap().into_data().unwrap();
        seen.set(data.len());
        body.recycle(data);
        assert_eq!(recycled.get(), 1);

        let trailers = complete(body.next_frame()).unwrap().unwrap().into_trailers().unwrap();
        assert_eq!(trailers["x-seen"], "all");
        assert!(body.is_end_stream());
        assert_eq!(body.trailer_hint(), crate::body::TrailerHint::None);
        assert!(complete(body.next_frame()).unwrap().is_none());
    }

    #[test]
    fn test_computed_trailers_merge_into_source_trailers() {
        use super::{WithComputedTrailers, WithTrailers};

        let source = WithTrailers::new(Empty::new(), fields("x-source", "1"));
        let mut body = WithComputedTrailers::new(source, async { Ok(Some(fields("x-computed", "2"))) });
        let trailers = complete(body.next_frame()).unwrap().unwrap().into_trailers().unwrap();
        assert_eq!(trailers["x-source"], "1");
        assert_eq!(trailers["x-computed"], "2");
        assert!(complete(body.next_frame()).unwrap().is_none());

        let mut body = WithComputedTrailers::new(Empty::new(), async { Ok(None) });
        assert!(complete(body.next_frame()).unwrap().is_none());
        assert!(body.is_end_stream());
    }

    #[test]
    fn test_computed_trailers_error_replaces_trailers_and_source_error_skips_future() {
        use super::WithComputedTrailers;

        let empty = TestBody {
            state: TestState::Done,
            length: SizeHint::with_exact(0),
            recycled: Rc::new(Cell::new(0)),
        };
        let mut body = WithComputedTrailers::new(empty, async { Err("checksum failed") });
        assert_eq!(complete(body.next_frame()).unwrap_err(), "checksum failed");
        assert!(complete(body.next_frame()).unwrap().is_none());

        let polled = Rc::new(Cell::new(false));
        let flag = Rc::clone(&polled);
        let mut body = WithComputedTrailers::new(TestBody::error("source failed"), async move {
            flag.set(true);
            Ok(None)
        });
        assert_eq!(complete(body.next_frame()).unwrap_err(), "source failed");
        assert!(complete(body.next_frame()).unwrap().is_none());
        assert!(!polled.get());
    }

    #[test]
    fn test_canceled_trailer_wait_resumes_the_same_future() {
        use super::WithComputedTrailers;

        let gate = Rc::new(Cell::new(false));
        let polls = Rc::new(Cell::new(0));
        let (open, count) = (Rc::clone(&gate), Rc::clone(&polls));
        let trailers = std::future::poll_fn(move |_| {
            count.set(count.get() + 1);
            if open.get() {
                Poll::Ready(Ok(Some(fields("x-late", "yes"))))
            } else {
                Poll::Pending
            }
        });
        let mut body = WithComputedTrailers::new(Empty::new(), trailers);
        {
            let mut wait = pin!(body.next_frame());
            assert!(wait.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
        }
        gate.set(true);
        let trailers = complete(body.next_frame()).unwrap().unwrap().into_trailers().unwrap();
        assert_eq!(trailers["x-late"], "yes");
        assert_eq!(polls.get(), 2);
    }

    #[test]
    fn test_inspect_error_observes_errors_and_forwards_recycling() {
        use super::InspectError;

        let recycled = Rc::new(Cell::new(0));
        let errors = Cell::new(0);
        let mut body = InspectError::new(TestBody::data(b"ok", Rc::clone(&recycled)), |_: &&str| {
            errors.set(errors.get() + 1)
        });
        assert_eq!(body.size_hint(), SizeHint::with_exact(2));
        let data = complete(body.next_frame()).unwrap().unwrap().into_data().unwrap();
        body.recycle(data);
        assert_eq!(recycled.get(), 1);
        assert_eq!(errors.get(), 0);

        let mut body = InspectError::new(TestBody::error("broken"), |error: &&str| {
            assert_eq!(*error, "broken");
            errors.set(errors.get() + 1);
        });
        assert_eq!(complete(body.next_frame()).unwrap_err(), "broken");
        assert_eq!(errors.get(), 1);
    }
}
