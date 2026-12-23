use std::{
    cell::RefCell,
    future::Future,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

/// Creates the connection-local, capacity-one body rendezvous.
pub(crate) fn channel<T, E>() -> (Producer<T, E>, Consumer<T, E>) {
    channel_with_policy(())
}

/// Stores protocol-specific policy in the existing shared allocation.
pub(crate) fn channel_with_policy<T, E, P>(policy: P) -> (Producer<T, E, P>, Consumer<T, E, P>) {
    let shared = Rc::new(Shared {
        inner: RefCell::new(Inner {
            state: State::Idle,
            producer_waker: None,
            consumer_waker: None,
            demand: Demand::Wakes,
        }),
        policy,
    });

    (
        Producer {
            shared: Rc::clone(&shared),
            lifecycle: EndpointLifecycle::Active,
        },
        Consumer {
            shared,
            lifecycle: EndpointLifecycle::Active,
        },
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum EndpointLifecycle {
    Active,
    Complete,
}

struct Shared<T, E, P> {
    inner: RefCell<Inner<T, E>>,
    policy: P,
}

/// Rendezvous state and both wakers share one borrow flag. Wakers are always
/// taken out and woken after the borrow is released.
struct Inner<T, E> {
    state: State<T, E>,
    producer_waker: Option<Waker>,
    consumer_waker: Option<Waker>,
    demand: Demand,
}

/// What it means for the producer that the consumer goes on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Demand {
    Wakes,
    /// The producer is busy with the next item, and looks again when it has it.
    /// Only a consumer that is dropped wakes it.
    Waits,
}

impl<T, E> Inner<T, E> {
    /// Whom to wake when the consumer took an item or asked for one.
    fn demanded(&mut self) -> Option<Waker> {
        match self.demand {
            Demand::Wakes => self.producer_waker.take(),
            Demand::Waits => None,
        }
    }
}

enum State<T, E> {
    Idle,
    Demanded,
    Offered(T),
    Closed,
    Disconnected,
    Failed(E),
    Abandoned,
}

/// The connection-owned endpoint of an incoming-body rendezvous.
pub(crate) struct Producer<T, E, P = ()> {
    shared: Rc<Shared<T, E, P>>,
    lifecycle: EndpointLifecycle,
}

impl<T, E, P> Producer<T, E, P> {
    pub(crate) fn policy(&self) -> &P {
        &self.shared.policy
    }

    /// Reports what the consumer is doing, and registers `context` for the next
    /// change. Without a context no change is reported, for a caller that looks
    /// again before it waits. Either ends what [`Self::anticipate`] began.
    pub(crate) fn poll_consumer(&mut self, context: Option<&mut Context<'_>>) -> ConsumerState {
        let mut inner = self.shared.inner.borrow_mut();
        let state = match &inner.state {
            State::Idle => ConsumerState::Idle,
            State::Demanded => ConsumerState::Waiting,
            State::Offered(_) => ConsumerState::Offered,
            State::Abandoned => return ConsumerState::Gone,
            State::Closed | State::Disconnected | State::Failed(_) => {
                unreachable!("the producer ends only by value")
            }
        };
        inner.demand = Demand::Wakes;
        match context {
            Some(context) => replace_waker(&mut inner.producer_waker, context.waker()),
            None => inner.producer_waker = None,
        }
        state
    }

    /// Tells that the next item is on its way already. Until the next
    /// [`Self::poll_consumer`], a consumer that takes an item or asks for one does
    /// not wake the producer. One that is dropped does.
    #[cfg(feature = "client")]
    pub(crate) fn anticipate(&self) {
        self.shared.inner.borrow_mut().demand = Demand::Waits;
    }

    /// Whether the consumer has not taken the last item yet.
    #[cfg(feature = "client")]
    pub(crate) fn is_offering(&self) -> bool {
        matches!(self.shared.inner.borrow().state, State::Offered(_))
    }

    /// Hands one item to a consumer that is [`ConsumerState::Waiting`], or that
    /// will ask for it. An item that it never takes is dropped with the pipe.
    pub(crate) fn deliver(&mut self, item: T) {
        let wake = {
            let mut inner = self.shared.inner.borrow_mut();
            debug_assert!(matches!(inner.state, State::Idle | State::Demanded));
            inner.state = State::Offered(item);
            inner.consumer_waker.take()
        };
        wake_one(wake);
    }

    /// Hands over the last item. The consumer knows from the item that nothing
    /// follows, so neither end has to come back.
    #[cfg(feature = "client")]
    pub(crate) fn complete(mut self, item: T) {
        self.lifecycle = EndpointLifecycle::Complete;
        self.shared.inner.borrow_mut().producer_waker = None;
        self.deliver(item);
    }

    /// Returns whether the consumer was dropped.
    pub(crate) fn is_abandoned(&self) -> bool {
        matches!(self.shared.inner.borrow().state, State::Abandoned)
    }

    /// Closes the body normally and wakes a waiting consumer.
    pub(crate) fn close(mut self) {
        self.finish(State::Closed);
    }

    /// Closes the body with an error and wakes a waiting consumer.
    pub(crate) fn fail(mut self, error: E) {
        self.finish(State::Failed(error));
    }

    fn finish(&mut self, terminal: State<T, E>) {
        if self.lifecycle == EndpointLifecycle::Complete {
            return;
        }

        let (replaced, wake) = {
            let mut inner = self.shared.inner.borrow_mut();
            match &inner.state {
                // An item that was delivered but not taken goes with the ending.
                State::Idle | State::Demanded | State::Offered(_) => {
                    let replaced = std::mem::replace(&mut inner.state, terminal);
                    (Some(replaced), inner.consumer_waker.take())
                }
                State::Abandoned | State::Closed | State::Disconnected | State::Failed(_) => (None, None),
            }
        };
        self.lifecycle = EndpointLifecycle::Complete;
        drop(replaced);
        wake_one(wake);
    }
}

impl<T, E, P> Drop for Producer<T, E, P> {
    fn drop(&mut self) {
        if self.lifecycle == EndpointLifecycle::Active {
            self.finish(State::Disconnected);
        }
    }
}

/// What the consumer of a body is doing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConsumerState {
    /// It has not asked for anything.
    Idle,
    /// It waits for an item.
    Waiting,
    /// It has not taken the last item yet.
    Offered,
    /// It was dropped.
    Gone,
}

/// The body-owned endpoint of an incoming-body rendezvous.
pub(crate) struct Consumer<T, E, P = ()> {
    shared: Rc<Shared<T, E, P>>,
    lifecycle: EndpointLifecycle,
}

impl<T, E, P> Consumer<T, E, P> {
    pub(crate) fn policy(&self) -> &P {
        &self.shared.policy
    }

    /// Waits for the next offered item or producer termination.
    pub(crate) fn take(&mut self) -> Take<'_, T, E, P> {
        Take { consumer: self }
    }
}

impl<T, E, P> Drop for Consumer<T, E, P> {
    fn drop(&mut self) {
        if self.lifecycle == EndpointLifecycle::Complete {
            return;
        }

        let (offered, wake) = {
            let mut inner = self.shared.inner.borrow_mut();
            match &inner.state {
                State::Idle | State::Demanded | State::Offered(_) => {
                    let offered = std::mem::replace(&mut inner.state, State::Abandoned);
                    (Some(offered), inner.producer_waker.take())
                }
                State::Abandoned | State::Closed | State::Disconnected | State::Failed(_) => return,
            }
        };
        // An item may own application data, so it goes after the borrow.
        drop(offered);
        wake_one(wake);
    }
}

/// Explicit failure and unfinished producer Drop are distinct from clean EOF.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum TakeError<E> {
    Failed(E),
    Disconnected,
}

/// A consumer-side wait for the next body item.
pub(crate) struct Take<'a, T, E, P> {
    consumer: &'a mut Consumer<T, E, P>,
}

impl<T, E, P> Future for Take<'_, T, E, P> {
    type Output = Result<Option<T>, TakeError<E>>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let consumer = &mut self.get_mut().consumer;
        let (output, wake) = {
            let mut inner = consumer.shared.inner.borrow_mut();
            match std::mem::replace(&mut inner.state, State::Idle) {
                // The producer learns of a demand once. Waking it for every poll of
                // a consumer that waits would keep a task that drives both busy.
                State::Demanded => {
                    inner.state = State::Demanded;
                    replace_waker(&mut inner.consumer_waker, context.waker());
                    (Poll::Pending, None)
                }
                State::Idle => {
                    inner.state = State::Demanded;
                    replace_waker(&mut inner.consumer_waker, context.waker());
                    (Poll::Pending, inner.demanded())
                }
                State::Offered(item) => (Poll::Ready(Ok(Some(item))), inner.demanded()),
                State::Closed => {
                    inner.state = State::Closed;
                    (Poll::Ready(Ok(None)), None)
                }
                State::Failed(error) => {
                    inner.state = State::Closed;
                    (Poll::Ready(Err(TakeError::Failed(error))), None)
                }
                State::Disconnected => {
                    inner.state = State::Closed;
                    (Poll::Ready(Err(TakeError::Disconnected)), None)
                }
                State::Abandoned => unreachable!("an abandoned consumer cannot be polled"),
            }
        };
        if matches!(output, Poll::Ready(Ok(None) | Err(_))) {
            consumer.lifecycle = EndpointLifecycle::Complete;
        }
        wake_one(wake);
        output
    }
}

impl<T, E, P> Drop for Take<'_, T, E, P> {
    fn drop(&mut self) {
        self.consumer.shared.inner.borrow_mut().consumer_waker.take();
    }
}

fn replace_waker(slot: &mut Option<Waker>, waker: &Waker) {
    if slot.as_ref().is_none_or(|registered| !registered.will_wake(waker)) {
        *slot = Some(waker.clone());
    }
}

fn wake_one(waker: Option<Waker>) {
    if let Some(waker) = waker {
        waker.wake();
    }
}

#[cfg(test)]
mod tests {
    use super::{Consumer, ConsumerState, Producer, TakeError, channel};
    use std::{
        cell::Cell,
        pin::pin,
        rc::Rc,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Poll, Wake, Waker},
    };

    #[derive(Default)]
    struct CounterWake(AtomicUsize);

    impl Wake for CounterWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Counts how often it was woken.
    fn counter() -> (Arc<CounterWake>, Waker) {
        let count = Arc::new(CounterWake::default());
        (count.clone(), Waker::from(count))
    }

    fn woken(count: &CounterWake) -> usize {
        count.0.swap(0, Ordering::Relaxed)
    }

    fn take<T, E>(consumer: &mut Consumer<T, E>, waker: &Waker) -> Poll<Result<Option<T>, TakeError<E>>> {
        use std::future::Future;
        pin!(consumer.take()).poll(&mut Context::from_waker(waker))
    }

    fn state<T, E>(producer: &mut Producer<T, E>, waker: &Waker) -> ConsumerState {
        producer.poll_consumer(Some(&mut Context::from_waker(waker)))
    }

    #[test]
    fn each_side_is_woken_once_for_each_change() {
        let (mut producer, mut consumer) = channel::<_, ()>();
        let ((produces, producing), (consumes, consuming)) = (counter(), counter());
        assert_eq!(state(&mut producer, &producing), ConsumerState::Idle);
        assert!(take(&mut consumer, &consuming).is_pending());
        assert_eq!(woken(&produces), 1);
        assert_eq!(state(&mut producer, &producing), ConsumerState::Waiting);
        producer.deliver(1);
        assert_eq!(woken(&produces), 0);
        assert_eq!(state(&mut producer, &producing), ConsumerState::Offered);
        assert_eq!(take(&mut consumer, &consuming), Poll::Ready(Ok(Some(1))));
        assert_eq!(woken(&produces), 1);
        assert_eq!(state(&mut producer, &producing), ConsumerState::Idle);
        assert_eq!(woken(&consumes), 0);
    }

    #[test]
    fn a_waiting_consumer_wakes_its_producer_only_when_it_starts_to_wait() {
        use std::future::Future;
        let (mut producer, mut consumer) = channel::<(), ()>();
        let (produces, producing) = counter();
        let mut waiting = pin!(consumer.take());
        for poll in 0..3 {
            assert_eq!(
                state(&mut producer, &producing),
                if poll == 0 {
                    ConsumerState::Idle
                } else {
                    ConsumerState::Waiting
                }
            );
            assert!(
                waiting
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            assert_eq!(woken(&produces), usize::from(poll == 0));
        }
    }

    #[cfg(feature = "client")]
    #[test]
    fn a_producer_that_anticipates_is_woken_only_by_the_end_of_its_consumer() {
        let (mut producer, mut consumer) = channel::<_, ()>();
        let (produces, producing) = counter();
        assert_eq!(state(&mut producer, &producing), ConsumerState::Idle);
        producer.deliver(1);
        assert!(producer.is_offering());
        producer.anticipate();
        assert_eq!(take(&mut consumer, Waker::noop()), Poll::Ready(Ok(Some(1))));
        assert!(!producer.is_offering());
        assert!(take(&mut consumer, Waker::noop()).is_pending());
        assert_eq!(woken(&produces), 0);

        // It looks again when it has the item, and then it is as before.
        assert_eq!(state(&mut producer, &producing), ConsumerState::Waiting);
        producer.deliver(2);
        assert_eq!(state(&mut producer, &producing), ConsumerState::Offered);
        assert_eq!(take(&mut consumer, Waker::noop()), Poll::Ready(Ok(Some(2))));
        assert_eq!(woken(&produces), 1);

        assert_eq!(state(&mut producer, &producing), ConsumerState::Idle);
        producer.anticipate();
        drop(consumer);
        assert_eq!(woken(&produces), 1);
    }

    #[test]
    fn a_look_without_a_context_registers_nothing() {
        let (mut producer, consumer) = channel::<(), ()>();
        let (produces, producing) = counter();
        assert_eq!(state(&mut producer, &producing), ConsumerState::Idle);
        assert_eq!(producer.poll_consumer(None), ConsumerState::Idle);
        drop(consumer);
        assert_eq!(woken(&produces), 0);
        assert_eq!(producer.poll_consumer(None), ConsumerState::Gone);
    }

    #[test]
    fn items_can_come_before_anyone_asks() {
        let (mut producer, mut consumer) = channel::<_, ()>();
        producer.deliver("early");
        assert_eq!(take(&mut consumer, Waker::noop()), Poll::Ready(Ok(Some("early"))));
    }

    #[test]
    fn endings_reach_a_waiting_consumer_and_stay() {
        use std::future::Future;
        for ending in 0..3 {
            let (producer, mut consumer) = channel::<(), _>();
            let (consumes, consuming) = counter();
            let mut cx = Context::from_waker(&consuming);
            {
                let mut waiting = pin!(consumer.take());
                assert!(waiting.as_mut().poll(&mut cx).is_pending());
                let expected = match ending {
                    0 => {
                        producer.close();
                        Ok(None)
                    }
                    1 => {
                        producer.fail("failed");
                        Err(TakeError::Failed("failed"))
                    }
                    _ => {
                        drop(producer);
                        Err(TakeError::Disconnected)
                    }
                };
                assert_eq!(woken(&consumes), 1);
                assert_eq!(waiting.as_mut().poll(&mut cx), Poll::Ready(expected));
            }
            assert_eq!(take(&mut consumer, &consuming), Poll::Ready(Ok(None)));
        }
    }

    #[test]
    fn an_item_that_is_never_taken_is_dropped_once() {
        struct Item(Rc<Cell<usize>>);
        impl Drop for Item {
            fn drop(&mut self) {
                self.0.set(self.0.get() + 1);
            }
        }
        for producer_first in [false, true] {
            let drops = Rc::new(Cell::new(0));
            let (mut producer, consumer) = channel::<_, ()>();
            let (produces, producing) = counter();
            producer.deliver(Item(drops.clone()));
            assert_eq!(state(&mut producer, &producing), ConsumerState::Offered);
            if producer_first {
                producer.fail(());
                assert_eq!(drops.get(), 1);
                drop(consumer);
            } else {
                drop(consumer);
                assert_eq!((drops.get(), woken(&produces)), (1, 1));
                assert!(producer.is_abandoned());
                drop(producer);
            }
            assert_eq!(drops.get(), 1);
        }
    }

    #[cfg(feature = "client")]
    #[test]
    fn a_last_item_needs_nothing_more_from_its_producer() {
        let (count, waker) = counter();
        let (mut producer, mut consumer) = channel::<_, ()>();
        let mut cx = Context::from_waker(&waker);
        assert_eq!(producer.poll_consumer(Some(&mut cx)), ConsumerState::Idle);
        producer.complete("last");
        assert_eq!(take(&mut consumer, Waker::noop()), Poll::Ready(Ok(Some("last"))));
        drop(consumer);
        assert_eq!(woken(&count), 0);
    }
}
