use super::{Body, Frame, SizeHint, TrailerHint, frame::Kind, pipe};
use crate::error::{Error, ErrorDetail, ErrorKind, LimitKind, TimeoutPhase};
use bytes::Bytes;
use std::{cell::Cell, fmt};

/// What the application wants of the whole body, stored inline in the rendezvous
/// allocation.
#[derive(Default)]
pub(crate) struct Policy {
    /// What draining may still take: wire bytes and payload.
    drain: Cell<Option<(u64, u64)>>,
    delivery: Cell<Delivery>,
}

/// In which pieces the application gets a body.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum Delivery {
    #[default]
    AsItArrives,
    /// All that is left at once. Its length is known.
    Whole,
}

/// The longest rest of a body that is delivered in one piece. Its memory is
/// reserved before it arrives, only because the peer announced it.
const MAX_WHOLE: u64 = 16 * 1024 * 1024;

pub(crate) type IncomingProducer = pipe::Producer<Frame<Bytes>, Error, Policy>;
type IncomingConsumer = pipe::Consumer<Frame<Bytes>, Error, Policy>;

impl IncomingProducer {
    /// Charge consumed framing bytes only after a consumer opts into draining.
    #[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
    pub(crate) fn charge_drain(&self, bytes: usize, payload: usize) -> Result<(), crate::error::LimitKind> {
        let Some((wire, data)) = self.policy().drain.get() else {
            return Ok(());
        };
        let data = data
            .checked_sub(payload as u64)
            .ok_or(crate::error::LimitKind::DrainPayload)?;
        let wire = wire
            .checked_sub(bytes as u64)
            .ok_or(crate::error::LimitKind::DrainWire)?;
        self.policy().drain.set(Some((wire, data)));
        Ok(())
    }

    #[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
    pub(crate) fn delivery(&self) -> Delivery {
        self.policy().delivery.get()
    }
}

impl IncomingConsumer {
    pub(crate) fn drain_budget(&self, bytes: u64, wire_allowance: u64) {
        self.policy()
            .drain
            .set(Some((bytes.saturating_add(wire_allowance), bytes)));
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct DrainConfig {
    pub(crate) timeout: std::time::Duration,
    pub(crate) wire_allowance: u64,
}
impl Default for DrainConfig {
    fn default() -> Self {
        Self {
            timeout: std::time::Duration::from_secs(5),
            wire_allowance: 64 * 1024,
        }
    }
}

/// A streaming body received from an HTTP connection.
///
/// Vakya constructs this after validating a message head. The body owns a local
/// receive endpoint, not a task or transport. The caller must keep driving the
/// connection while consuming it. Dropping an unfinished body abandons that
/// direction; dropping a pending frame wait leaves its bounded demand intact.
/// At most one frame awaits delivery. Yielded data is ordinary [`Bytes`]: it
/// can be retained, sent to other threads, or kept past the connection and
/// runtime without holding the body endpoint or any receive pool.
pub struct Incoming {
    source: Source,
    size: SizeHint,
    trailers: TrailerHint,
    trailers_seen: bool,
    drain: DrainConfig,
}

/// Where the rest of a body comes from.
enum Source {
    /// Nothing is left.
    End,
    /// All of the content is here. The driver is done with it.
    Whole(Bytes),
    /// The driver delivers one frame at a time.
    Driver(IncomingConsumer),
}

impl Incoming {
    /// Consume and discard the remaining body within an explicit payload limit.
    /// By default, wire bytes are bounded to the payload limit plus 64 KiB and
    /// a five-second total deadline covers demand, transport, and framing work.
    /// The originating HTTP/1 builder can configure these additional budgets.
    /// Successful draining permits connection reuse when the other direction
    /// also settles. Trailers are discarded. Keep driving the connection.
    ///
    /// # Errors
    /// Returns `Limit`, `Timeout`, or the original receive failure. Failure or
    /// dropping this future abandons the body; the driver cancels and settles
    /// pending reads. This operation itself does not wait for driver completion.
    pub async fn drain(mut self, max_payload_bytes: u64) -> Result<(), Error> {
        if let Source::Driver(consumer) = &self.source {
            consumer.drain_budget(max_payload_bytes, self.drain.wire_allowance);
        }
        // A timeout too large to represent as a deadline never elapses.
        let deadline = std::time::Instant::now().checked_add(self.drain.timeout);
        let drain = async {
            let mut remaining = max_payload_bytes;
            while let Some(frame) = self.next_frame().await? {
                karmaio::runtime::coop::consume_budget().await;
                if let Ok(data) = frame.into_data() {
                    remaining = remaining.checked_sub(data.len() as u64).ok_or_else(|| {
                        Error::new(ErrorKind::Limit, "body drain payload limit exceeded")
                            .with_detail(ErrorDetail::IncomingLimit(LimitKind::DrainPayload))
                    })?;
                }
            }
            Ok(())
        };
        let Some(deadline) = deadline else {
            return drain.await;
        };
        karmaio::time::timeout_at(deadline, drain).await.map_err(|_| {
            Error::new(ErrorKind::Timeout, "body drain deadline exceeded")
                .with_detail(ErrorDetail::Timeout(TimeoutPhase::Drain))
        })?
    }

    /// Used only when protocol semantics establish that no body frames remain.
    pub(crate) fn empty() -> Self {
        Self {
            source: Source::End,
            size: SizeHint::with_exact(0),
            trailers: TrailerHint::None,
            trailers_seen: false,
            drain: DrainConfig::default(),
        }
    }

    /// A body whose whole content has arrived. It needs nothing from the driver,
    /// and the driver learns nothing from it.
    #[cfg(all(feature = "http1", feature = "client"))]
    pub(crate) fn whole(content: Bytes) -> Self {
        Self {
            size: SizeHint::with_exact(content.len() as u64),
            source: Source::Whole(content),
            ..Self::empty()
        }
    }

    /// Even exact zero retains its endpoint: metadata alone is not completion.
    pub(crate) fn channel(size: SizeHint, trailers: TrailerHint) -> (IncomingProducer, Self) {
        let (producer, consumer) = pipe::channel_with_policy(Policy::default());
        (
            producer,
            Self {
                source: Source::Driver(consumer),
                size,
                trailers,
                trailers_seen: false,
                drain: DrainConfig::default(),
            },
        )
    }

    #[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
    pub(crate) fn with_drain_config(mut self, config: DrainConfig) -> Self {
        self.drain = config;
        self
    }

    fn finish(&mut self) {
        self.source = Source::End;
        self.size = SizeHint::with_exact(0);
        self.trailers = TrailerHint::None;
    }

    fn observe(&mut self, frame: &Frame<Bytes>) -> Result<(), Error> {
        match &frame.kind {
            Kind::Data(data) => {
                let length = data.len() as u64;
                if self.trailers_seen || self.size.upper().is_some_and(|upper| length > upper) {
                    return Err(Error::new(
                        ErrorKind::InvalidMessage,
                        "received body violated its framing metadata",
                    ));
                }
                self.size = SizeHint::with_bounds(
                    self.size.lower().saturating_sub(length),
                    self.size.upper().map(|upper| upper - length),
                )
                .expect("consuming payload preserves ordered bounds");
            }
            Kind::Trailers(_) => {
                if self.trailers == TrailerHint::None || self.trailers_seen || self.size.lower() != 0 {
                    return Err(Error::new(
                        ErrorKind::InvalidMessage,
                        "received trailers violated body framing",
                    ));
                }
                self.trailers_seen = true;
                self.trailers = TrailerHint::None;
                self.size = SizeHint::with_exact(0);
            }
        }
        Ok(())
    }
}

impl Body for Incoming {
    type Data = Bytes;
    type Error = Error;

    async fn next_frame(&mut self) -> Result<Option<Frame<Bytes>>, Error> {
        let consumer = match &mut self.source {
            Source::End => return Ok(None),
            Source::Whole(content) => {
                let content = std::mem::take(content);
                self.finish();
                return Ok(Some(Frame::data(content)));
            }
            Source::Driver(consumer) => consumer,
        };
        let result = match consumer.take().await {
            Ok(Some(frame)) => self.observe(&frame).map(|()| Some(frame)),
            Ok(None) if self.size.lower() != 0 => Err(Error::new(
                ErrorKind::InvalidMessage,
                "received body ended before its declared length",
            )),
            Ok(None) => Ok(None),
            Err(pipe::TakeError::Failed(error)) => Err(error),
            Err(pipe::TakeError::Disconnected) => Err(Error::new(
                ErrorKind::Closed,
                "incoming body driver ended without framing completion",
            )
            .with_detail(ErrorDetail::DriverLost)),
        };
        if !matches!(result, Ok(Some(_))) {
            self.finish();
        }
        result
    }

    #[inline]
    fn size_hint(&self) -> SizeHint {
        self.size
    }

    #[inline]
    fn trailer_hint(&self) -> TrailerHint {
        self.trailers
    }

    #[inline]
    fn is_end_stream(&self) -> bool {
        matches!(self.source, Source::End)
    }

    #[inline]
    fn prefer_whole(&mut self, max_bytes: usize) {
        let limit = MAX_WHOLE.min(max_bytes as u64);
        if let Source::Driver(consumer) = &self.source
            && self.size.exact().is_some_and(|length| length <= limit)
        {
            consumer.policy().delivery.set(Delivery::Whole);
        }
    }
}

impl fmt::Debug for Incoming {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Incoming").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::Future,
        pin::{Pin, pin},
        task::{Context, Poll, Waker},
    };

    #[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
    #[test]
    fn drain_limits_distinguish_payload_and_wire_without_partial_charging() {
        use crate::error::LimitKind;
        let (producer, consumer) = pipe::channel_with_policy::<Frame<Bytes>, Error, _>(Policy::default());
        assert!(std::ptr::eq(producer.policy(), consumer.policy()));
        assert_eq!(producer.charge_drain(usize::MAX, usize::MAX), Ok(()));
        consumer.drain_budget(2, 1);
        assert_eq!(producer.charge_drain(3, 3), Err(LimitKind::DrainPayload));
        assert_eq!(producer.charge_drain(4, 2), Err(LimitKind::DrainWire));
        assert_eq!(producer.charge_drain(3, 2), Ok(()));
        assert_eq!(producer.charge_drain(1, 0), Err(LimitKind::DrainWire));
    }

    fn poll<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    #[cfg(all(feature = "http1", feature = "client"))]
    #[test]
    fn whole_content_is_one_frame_and_respects_drain_limits() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let mut body = Incoming::whole(Bytes::from_static(b"abc"));
            assert_eq!(body.size_hint().exact(), Some(3));
            assert!(!body.is_end_stream());
            let frame = body.next_frame().await.unwrap().unwrap();
            assert_eq!(frame.into_data().unwrap().as_ref(), b"abc");
            assert_eq!(body.size_hint().exact(), Some(0));
            assert!(body.is_end_stream());
            assert!(body.next_frame().await.unwrap().is_none());

            Incoming::whole(Bytes::from_static(b"abc")).drain(3).await.unwrap();
            let error = Incoming::whole(Bytes::from_static(b"abc")).drain(2).await.unwrap_err();
            assert_eq!(
                error.detail(),
                Some(ErrorDetail::IncomingLimit(LimitKind::DrainPayload))
            );
        });
    }

    #[test]
    fn exact_zero_does_not_hide_trailers_or_disconnect() {
        let (mut producer, mut incoming) = Incoming::channel(SizeHint::with_exact(0), TrailerHint::MayHave);
        assert!(!incoming.is_end_stream());
        {
            let mut next = pin!(incoming.next_frame());
            assert!(poll(next.as_mut()).is_pending());
        }
        let mut trailers = http::HeaderMap::new();
        trailers.insert("x-end", http::HeaderValue::from_static("yes"));
        {
            producer.deliver(Frame::trailers(trailers));
            let mut next = pin!(incoming.next_frame());
            let Poll::Ready(Ok(Some(frame))) = poll(next.as_mut()) else {
                panic!("missing trailers")
            };
            assert_eq!(frame.trailers_ref().unwrap()["x-end"], "yes");
        }
        assert_eq!(incoming.trailer_hint(), TrailerHint::None);
        assert!(!incoming.is_end_stream());
        drop(producer);
        {
            let mut next = pin!(incoming.next_frame());
            let Poll::Ready(Err(error)) = poll(next.as_mut()) else {
                panic!("disconnect hidden")
            };
            assert_eq!(error.kind(), ErrorKind::Closed);
            assert_eq!(error.detail(), Some(ErrorDetail::DriverLost));
        }
        assert!(incoming.is_end_stream());
        assert!(matches!(poll(pin!(incoming.next_frame())), Poll::Ready(Ok(None))));
    }

    #[test]
    fn terminal_failure_preserves_original_local_source_and_fuses() {
        use std::rc::Rc;
        #[derive(Debug)]
        struct Local(Rc<()>);
        impl fmt::Display for Local {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("local error")
            }
        }
        impl std::error::Error for Local {}
        let identity = Rc::new(());
        let (producer, mut incoming) = Incoming::channel(SizeHint::new(), TrailerHint::MayHave);
        producer.fail(Error::with_source(
            ErrorKind::Io,
            "receive failed",
            Local(identity.clone()),
        ));
        let Poll::Ready(Err(error)) = poll(pin!(incoming.next_frame())) else {
            panic!("missing error")
        };
        let source = std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<Local>()
            .unwrap();
        assert!(Rc::ptr_eq(&identity, &source.0));
        assert!(matches!(poll(pin!(incoming.next_frame())), Poll::Ready(Ok(None))));
    }

    #[test]
    fn payloads_move_through_the_body_without_copying_and_outlive_endpoints() {
        let (mut producer, mut incoming) = Incoming::channel(SizeHint::with_exact(7), TrailerHint::None);
        let bytes = Bytes::from(b"payload".to_vec());
        let pointer = bytes.as_ptr();
        let data = {
            producer.deliver(Frame::data(bytes));
            let Poll::Ready(Ok(Some(frame))) = poll(pin!(incoming.next_frame())) else {
                panic!("missing payload")
            };
            frame.into_data().unwrap()
        };
        assert_eq!(incoming.size_hint().exact(), Some(0));
        producer.close();
        drop(incoming);
        assert_eq!(data.as_ptr(), pointer);
        assert_eq!(data, b"payload"[..]);
    }

    #[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
    #[test]
    fn a_body_comes_whole_if_its_length_is_known_and_allowed() {
        let exact = SizeHint::with_exact;
        for (size, limit, expected) in [
            (exact(10), 10, Delivery::Whole),
            (exact(10), 9, Delivery::AsItArrives),
            (exact(MAX_WHOLE), usize::MAX, Delivery::Whole),
            (exact(MAX_WHOLE + 1), usize::MAX, Delivery::AsItArrives),
            (exact(u64::MAX), usize::MAX, Delivery::AsItArrives),
            (SizeHint::new(), usize::MAX, Delivery::AsItArrives),
        ] {
            let (producer, mut body) = Incoming::channel(size, TrailerHint::None);
            assert_eq!(producer.delivery(), Delivery::AsItArrives);
            body.prefer_whole(limit);
            assert_eq!(producer.delivery(), expected, "{size:?} {limit}");
        }
    }

    #[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
    #[test]
    fn wrappers_pass_on_that_the_body_is_wanted_whole() {
        use crate::body::{BodyExt, BoxBody, Either};
        type Wrap = fn(Incoming) -> BoxBody<'static, Bytes, String>;
        fn boxed<B: Body<Data = Bytes, Error: fmt::Debug> + 'static>(body: B) -> BoxBody<'static, Bytes, String> {
            body.map_err(|error| format!("{error:?}")).boxed()
        }
        fn ask(mut body: impl Body) {
            body.prefer_whole(10);
        }
        let wraps: [(Wrap, Delivery); 8] = [
            (|body| boxed(body), Delivery::Whole),
            (|body| boxed(body.map_data(|data| data)), Delivery::Whole),
            (|body| boxed(body.inspect_frame(|_| {})), Delivery::Whole),
            (
                |body| boxed(body.with_trailers(http::HeaderMap::new())),
                Delivery::Whole,
            ),
            (
                |body| boxed(body.with_exact_length(10, TrailerHint::None)),
                Delivery::Whole,
            ),
            (|body| boxed(body.limit(10)), Delivery::Whole),
            // The limit fails such a body, so there is no use in waiting for it.
            (|body| boxed(body.limit(9)), Delivery::AsItArrives),
            (|body| boxed(body.boxed()), Delivery::Whole),
        ];
        for (index, (wrap, expected)) in wraps.into_iter().enumerate() {
            let (producer, body) = Incoming::channel(SizeHint::with_exact(10), TrailerHint::None);
            let mut body = wrap(body);
            ask(&mut body);
            assert_eq!(producer.delivery(), expected, "wrapper {index}");
        }
        for left in [false, true] {
            let (producer, body) = Incoming::channel(SizeHint::with_exact(10), TrailerHint::None);
            let mut body = if left { Either::Left(body) } else { Either::Right(body) };
            body.prefer_whole(10);
            assert_eq!(producer.delivery(), Delivery::Whole);
        }
    }
}
