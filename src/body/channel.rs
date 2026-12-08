use super::{Body, Frame, SizeHint, TrailerHint, frame::Kind};
use http::HeaderMap;
use karmaio::buf::IoBuf;
use std::{
    cell::RefCell,
    collections::VecDeque,
    error::Error as StdError,
    fmt,
    future::poll_fn,
    rc::Rc,
    task::{Context, Poll, Waker},
};

/// Creates a bounded body channel for producing a body from other local code.
///
/// The [`ChannelSender`] queues up to `capacity` frames before
/// [`ChannelSender::send_data`] waits for the [`ChannelBody`] to consume one, so a
/// slow consumer applies backpressure to the producer. Both halves are local to
/// the runtime thread; neither requires or provides `Send`.
///
/// A body ends successfully only through [`ChannelSender::finish`] or
/// [`ChannelSender::send_trailers`]. Dropping the sender without either delivers the
/// frames already queued and then fails with [`ChannelError::SenderDropped`],
/// so truncated output is never mistaken for a complete body.
/// [`ChannelSender::abort`] fails the body immediately, discarding queued frames.
///
/// Buffers that the consumer recycles are returned to the sender, which can
/// reuse them through [`ChannelSender::take_recycled`].
///
/// # Panics
///
/// Panics if `capacity` is zero.
///
/// ```
/// use bytes::Bytes;
/// use vakya::body::{BodyExt, channel};
///
/// async fn example() -> Result<(), Box<dyn std::error::Error>> {
///     let (mut sender, body) = channel::<Bytes, std::io::Error>(4);
///     sender.send_data(Bytes::from_static(b"hello ")).await?;
///     sender.send_data(Bytes::from_static(b"world")).await?;
///     sender.finish();
///
///     let collected = body.collect(64).await?;
///     assert_eq!(collected.bytes().as_ref(), b"hello world");
///     Ok(())
/// }
/// ```
pub fn channel<D, E>(capacity: usize) -> (ChannelSender<D, E>, ChannelBody<D, E>)
where
    D: IoBuf,
{
    assert!(capacity > 0, "body channel capacity must be nonzero");
    let shared = Rc::new(RefCell::new(State {
        queue: VecDeque::with_capacity(capacity),
        capacity,
        end: End::Open,
        receiver_alive: true,
        recycled: VecDeque::new(),
        receiver_waker: None,
        sender_waker: None,
    }));
    (
        ChannelSender {
            shared: Rc::clone(&shared),
            ended: false,
        },
        ChannelBody { shared },
    )
}

struct State<D, E> {
    queue: VecDeque<Frame<D>>,
    capacity: usize,
    end: End<E>,
    receiver_alive: bool,
    recycled: VecDeque<D>,
    receiver_waker: Option<Waker>,
    sender_waker: Option<Waker>,
}

enum End<E> {
    /// The sender may still queue frames.
    Open,
    /// The sender finished; queued frames end with `Ok(None)`.
    Finished,
    /// The sender aborted; the next poll reports this error.
    Aborted(E),
    /// The sender was dropped; queued frames end with an error.
    Dropped,
    /// A terminal error was delivered; later polls return `Ok(None)`.
    Delivered,
}

impl<D, E> State<D, E> {
    fn wake_receiver(&mut self) {
        if let Some(waker) = self.receiver_waker.take() {
            waker.wake();
        }
    }

    fn wake_sender(&mut self) {
        if let Some(waker) = self.sender_waker.take() {
            waker.wake();
        }
    }

    /// Reports whether one more frame fits, registering the sender otherwise.
    fn poll_capacity(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        if !self.receiver_alive {
            return Poll::Ready(false);
        }
        if self.queue.len() < self.capacity {
            return Poll::Ready(true);
        }
        self.sender_waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// The producing half of a [`channel`].
///
/// Sends take `&mut self`, so at most one send is pending at a time and frame
/// order is the call order. Dropping a pending send drops its owned data.
pub struct ChannelSender<D, E> {
    shared: Rc<RefCell<State<D, E>>>,
    ended: bool,
}

impl<D, E> ChannelSender<D, E>
where
    D: IoBuf,
{
    /// Queues a data frame, waiting while the channel is at capacity.
    ///
    /// # Errors
    ///
    /// Returns the data in [`ChannelSendError`] if the body has been dropped.
    pub async fn send_data(&mut self, data: D) -> Result<(), ChannelSendError<D>> {
        if !poll_fn(|cx| self.shared.borrow_mut().poll_capacity(cx)).await {
            return Err(ChannelSendError(data));
        }
        self.push(Frame::data(data));
        Ok(())
    }

    /// Queues a data frame without waiting.
    ///
    /// # Errors
    ///
    /// Returns the data in [`ChannelTrySendError::Full`] when the channel is at
    /// capacity, or in [`ChannelTrySendError::Closed`] if the body has been dropped.
    pub fn try_send_data(&mut self, data: D) -> Result<(), ChannelTrySendError<D>> {
        let state = self.shared.borrow();
        if !state.receiver_alive {
            return Err(ChannelTrySendError::Closed(data));
        }
        if state.queue.len() >= state.capacity {
            return Err(ChannelTrySendError::Full(data));
        }
        drop(state);
        self.push(Frame::data(data));
        Ok(())
    }

    /// Queues trailers after all data and successfully ends the body.
    ///
    /// # Errors
    ///
    /// Returns the trailers in [`ChannelSendError`] if the body has been dropped.
    pub async fn send_trailers(mut self, trailers: HeaderMap) -> Result<(), ChannelSendError<HeaderMap>> {
        if !poll_fn(|cx| self.shared.borrow_mut().poll_capacity(cx)).await {
            return Err(ChannelSendError(trailers));
        }
        self.push(Frame::trailers(trailers));
        self.end(End::Finished);
        Ok(())
    }

    /// Successfully ends the body after the frames already queued.
    #[inline]
    pub fn finish(mut self) {
        self.end(End::Finished);
    }

    /// Fails the body with `error`, discarding frames that are still queued.
    ///
    /// The consumer's next [`Body::next_frame`] returns
    /// [`ChannelError::Aborted`].
    pub fn abort(mut self, error: E) {
        self.shared.borrow_mut().queue.clear();
        self.end(End::Aborted(error));
    }

    /// Returns a buffer that the consumer recycled, if one is available.
    ///
    /// At most `capacity` recycled buffers are retained; further buffers are
    /// dropped until some are taken.
    #[inline]
    pub fn take_recycled(&mut self) -> Option<D> {
        self.shared.borrow_mut().recycled.pop_front()
    }

    /// Returns true once the body has been dropped and frames can no longer be delivered.
    #[inline]
    pub fn is_closed(&self) -> bool {
        !self.shared.borrow().receiver_alive
    }

    /// Waits until the body has been dropped.
    ///
    /// A producer can race this against expensive work to stop early when the
    /// consumer goes away, for example when a peer disconnects.
    pub async fn closed(&mut self) {
        poll_fn(|cx| {
            let mut state = self.shared.borrow_mut();
            if state.receiver_alive {
                state.sender_waker = Some(cx.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }

    fn push(&mut self, frame: Frame<D>) {
        let mut state = self.shared.borrow_mut();
        state.queue.push_back(frame);
        state.wake_receiver();
    }
}

impl<D, E> ChannelSender<D, E> {
    fn end(&mut self, end: End<E>) {
        self.ended = true;
        let mut state = self.shared.borrow_mut();
        state.end = end;
        state.wake_receiver();
    }
}

impl<D, E> Drop for ChannelSender<D, E> {
    fn drop(&mut self) {
        if !self.ended {
            self.end(End::Dropped);
        }
    }
}

impl<D, E> fmt::Debug for ChannelSender<D, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.shared.borrow();
        f.debug_struct("ChannelSender")
            .field("queued", &state.queue.len())
            .field("capacity", &state.capacity)
            .field("closed", &!state.receiver_alive)
            .finish()
    }
}

/// The consuming half of a [`channel`], usable as a request or response body.
///
/// Dropping the body closes the channel: pending and later sends fail, and
/// queued frames are dropped.
pub struct ChannelBody<D, E> {
    shared: Rc<RefCell<State<D, E>>>,
}

impl<D, E> Body for ChannelBody<D, E>
where
    D: IoBuf,
{
    type Data = D;
    type Error = ChannelError<E>;

    async fn next_frame(&mut self) -> Result<Option<Frame<D>>, Self::Error> {
        poll_fn(|cx| {
            let mut state = self.shared.borrow_mut();
            if matches!(state.end, End::Aborted(_)) {
                let End::Aborted(error) = std::mem::replace(&mut state.end, End::Delivered) else {
                    unreachable!("checked aborted end");
                };
                return Poll::Ready(Err(ChannelError::Aborted(error)));
            }
            if let Some(frame) = state.queue.pop_front() {
                state.wake_sender();
                return Poll::Ready(Ok(Some(frame)));
            }
            match state.end {
                End::Open => {
                    state.receiver_waker = Some(cx.waker().clone());
                    Poll::Pending
                }
                End::Dropped => {
                    state.end = End::Delivered;
                    Poll::Ready(Err(ChannelError::SenderDropped))
                }
                End::Finished | End::Delivered | End::Aborted(_) => Poll::Ready(Ok(None)),
            }
        })
        .await
    }

    fn size_hint(&self) -> SizeHint {
        let state = self.shared.borrow();
        let queued: u64 = state
            .queue
            .iter()
            .filter_map(|frame| frame.data_ref())
            .map(|data| data.as_init().len() as u64)
            .sum();
        match state.end {
            End::Open => SizeHint::with_bounds(queued, None).unwrap_or_default(),
            End::Finished => SizeHint::with_exact(queued),
            End::Aborted(_) | End::Dropped | End::Delivered => SizeHint::new(),
        }
    }

    fn trailer_hint(&self) -> TrailerHint {
        let state = self.shared.borrow();
        let queued_trailers = state.queue.iter().any(|frame| matches!(frame.kind, Kind::Trailers(_)));
        if matches!(state.end, End::Open) || queued_trailers {
            TrailerHint::MayHave
        } else {
            TrailerHint::None
        }
    }

    fn is_end_stream(&self) -> bool {
        let state = self.shared.borrow();
        state.queue.is_empty() && matches!(state.end, End::Finished | End::Delivered)
    }

    fn recycle(&mut self, data: D) {
        let mut state = self.shared.borrow_mut();
        if matches!(state.end, End::Open) && state.recycled.len() < state.capacity {
            state.recycled.push_back(data);
        }
    }
}

impl<D, E> Drop for ChannelBody<D, E> {
    fn drop(&mut self) {
        let mut state = self.shared.borrow_mut();
        state.receiver_alive = false;
        let queue = std::mem::take(&mut state.queue);
        let recycled = std::mem::take(&mut state.recycled);
        state.wake_sender();
        // Drop buffers after releasing the borrow, in case their destructors
        // reach the sender.
        drop(state);
        drop((queue, recycled));
    }
}

impl<D, E> fmt::Debug for ChannelBody<D, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.shared.borrow();
        f.debug_struct("ChannelBody")
            .field("queued", &state.queue.len())
            .field("capacity", &state.capacity)
            .finish()
    }
}

/// A terminal failure of a [`ChannelBody`].
#[derive(Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChannelError<E> {
    /// The sender failed the body through [`ChannelSender::abort`].
    Aborted(E),
    /// The sender was dropped without finishing the body.
    SenderDropped,
}

impl<E> fmt::Display for ChannelError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Aborted(_) => f.write_str("body channel sender aborted the body"),
            Self::SenderDropped => f.write_str("body channel sender was dropped before finishing the body"),
        }
    }
}

impl<E: StdError + 'static> StdError for ChannelError<E> {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Aborted(error) => Some(error),
            Self::SenderDropped => None,
        }
    }
}

/// A send failed because the [`ChannelBody`] was dropped.
///
/// The unsent value is returned through [`ChannelSendError::into_inner`].
#[derive(Eq, PartialEq)]
pub struct ChannelSendError<T>(T);

impl<T> ChannelSendError<T> {
    /// Returns the value that could not be sent.
    #[inline]
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> fmt::Debug for ChannelSendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChannelSendError").finish_non_exhaustive()
    }
}

impl<T> fmt::Display for ChannelSendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("body channel is closed")
    }
}

impl<T> StdError for ChannelSendError<T> {}

/// A non-waiting send failed; the unsent value is returned.
#[derive(Eq, PartialEq)]
pub enum ChannelTrySendError<T> {
    /// The channel is at capacity.
    Full(T),
    /// The [`ChannelBody`] was dropped.
    Closed(T),
}

impl<T> ChannelTrySendError<T> {
    /// Returns the value that could not be sent.
    #[inline]
    pub fn into_inner(self) -> T {
        match self {
            Self::Full(value) | Self::Closed(value) => value,
        }
    }
}

impl<T> fmt::Debug for ChannelTrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("Full(..)"),
            Self::Closed(_) => f.write_str("Closed(..)"),
        }
    }
}

impl<T> fmt::Display for ChannelTrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("body channel is full"),
            Self::Closed(_) => f.write_str("body channel is closed"),
        }
    }
}

impl<T> StdError for ChannelTrySendError<T> {}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::{
        future::Future,
        pin::pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::Wake,
    };

    #[derive(Default)]
    struct CountingWaker(AtomicUsize);

    impl Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn poll_once<F: Future>(future: std::pin::Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(waker))
    }

    fn ready<F: Future>(future: F) -> F::Output {
        match poll_once(pin!(future), Waker::noop()) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("future unexpectedly pending"),
        }
    }

    fn bytes(value: &'static str) -> Bytes {
        Bytes::from_static(value.as_bytes())
    }

    #[test]
    fn test_channel_delivers_data_then_trailers_in_order() {
        let (mut sender, mut body) = channel::<Bytes, ()>(4);
        ready(sender.send_data(bytes("a"))).unwrap();
        ready(sender.send_data(bytes("bc"))).unwrap();
        assert_eq!(body.size_hint().lower(), 3);
        assert_eq!(body.size_hint().upper(), None);
        let mut trailers = HeaderMap::new();
        trailers.insert("x-sum", "3".parse().unwrap());
        ready(sender.send_trailers(trailers.clone())).unwrap();

        assert_eq!(ready(body.next_frame()).unwrap().unwrap().into_data().unwrap(), "a");
        assert_eq!(body.size_hint(), SizeHint::with_exact(2));
        assert_eq!(ready(body.next_frame()).unwrap().unwrap().into_data().unwrap(), "bc");
        assert_eq!(body.trailer_hint(), TrailerHint::MayHave);
        assert_eq!(
            ready(body.next_frame()).unwrap().unwrap().into_trailers().unwrap(),
            trailers
        );
        assert_eq!(body.trailer_hint(), TrailerHint::None);
        assert!(body.is_end_stream());
        assert!(ready(body.next_frame()).unwrap().is_none());
    }

    #[test]
    fn test_full_channel_applies_backpressure_until_a_frame_is_consumed() {
        let (mut sender, mut body) = channel::<Bytes, ()>(1);
        ready(sender.send_data(bytes("first"))).unwrap();
        assert!(matches!(
            sender.try_send_data(bytes("x")),
            Err(ChannelTrySendError::Full(_))
        ));

        let counter = Arc::new(CountingWaker::default());
        let waker = Waker::from(Arc::clone(&counter));
        {
            let mut send = pin!(sender.send_data(bytes("second")));
            assert!(poll_once(send.as_mut(), &waker).is_pending());

            assert_eq!(ready(body.next_frame()).unwrap().unwrap().into_data().unwrap(), "first");
            assert_eq!(counter.0.load(Ordering::Relaxed), 1);
            assert!(matches!(poll_once(send.as_mut(), &waker), Poll::Ready(Ok(()))));
        }
        sender.finish();
        assert_eq!(
            ready(body.next_frame()).unwrap().unwrap().into_data().unwrap(),
            "second"
        );
        assert!(ready(body.next_frame()).unwrap().is_none());
    }

    #[test]
    fn test_waiting_body_wakes_when_data_arrives() {
        let (mut sender, mut body) = channel::<Bytes, ()>(2);
        let counter = Arc::new(CountingWaker::default());
        let waker = Waker::from(Arc::clone(&counter));
        let mut next = pin!(body.next_frame());
        assert!(poll_once(next.as_mut(), &waker).is_pending());

        ready(sender.send_data(bytes("late"))).unwrap();
        assert_eq!(counter.0.load(Ordering::Relaxed), 1);
        let Poll::Ready(frame) = poll_once(next.as_mut(), &waker) else {
            panic!("data did not complete the wait");
        };
        assert_eq!(frame.unwrap().unwrap().into_data().unwrap(), "late");
    }

    #[test]
    fn test_dropped_sender_delivers_queued_frames_then_fails() {
        let (mut sender, mut body) = channel::<Bytes, ()>(2);
        ready(sender.send_data(bytes("partial"))).unwrap();
        drop(sender);

        assert_eq!(
            ready(body.next_frame()).unwrap().unwrap().into_data().unwrap(),
            "partial"
        );
        assert_eq!(ready(body.next_frame()).unwrap_err(), ChannelError::SenderDropped);
        assert!(ready(body.next_frame()).unwrap().is_none());
    }

    #[test]
    fn test_abort_discards_queued_frames_and_reports_error() {
        let (mut sender, mut body) = channel::<Bytes, &'static str>(2);
        ready(sender.send_data(bytes("discarded"))).unwrap();
        sender.abort("upstream failed");

        assert_eq!(
            ready(body.next_frame()).unwrap_err(),
            ChannelError::Aborted("upstream failed")
        );
        assert!(ready(body.next_frame()).unwrap().is_none());
    }

    #[test]
    fn test_dropped_body_closes_sender_and_returns_data() {
        let (mut sender, body) = channel::<Bytes, ()>(1);
        ready(sender.send_data(bytes("queued"))).unwrap();

        let counter = Arc::new(CountingWaker::default());
        let waker = Waker::from(Arc::clone(&counter));
        {
            let mut send = pin!(sender.send_data(bytes("blocked")));
            assert!(poll_once(send.as_mut(), &waker).is_pending());
            drop(body);
            assert_eq!(counter.0.load(Ordering::Relaxed), 1);
            let Poll::Ready(Err(error)) = poll_once(send.as_mut(), &waker) else {
                panic!("send did not fail after the body dropped");
            };
            assert_eq!(error.into_inner(), "blocked");
        }
        assert!(sender.is_closed());
        ready(sender.closed());
        assert!(matches!(
            sender.try_send_data(bytes("x")),
            Err(ChannelTrySendError::Closed(_))
        ));
    }

    #[test]
    fn test_recycled_buffers_return_to_the_sender() {
        let (mut sender, mut body) = channel::<Vec<u8>, ()>(1);
        ready(sender.send_data(b"buffer".to_vec())).unwrap();
        let data = ready(body.next_frame()).unwrap().unwrap().into_data().unwrap();
        body.recycle(data);
        body.recycle(Vec::new());

        assert_eq!(sender.take_recycled().as_deref(), Some(&b"buffer"[..]));
        assert_eq!(sender.take_recycled(), None, "retention is bounded by capacity");
    }

    #[test]
    #[should_panic(expected = "capacity must be nonzero")]
    fn test_zero_capacity_panics() {
        let _ = channel::<Bytes, ()>(0);
    }
}
