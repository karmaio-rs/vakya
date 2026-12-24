//! The parts of a connection driver that do not depend on its role.
//!
//! A driver keeps its operations in slots: pinned options that live as long as
//! the connection. An operation owns the transport half and the buffer that it
//! uses, and gives both back when it completes. Emptying a slot in any other way
//! would lose them, so a driver that wants an operation to end cancels its scope
//! and keeps polling.
use super::{
    BodyMode,
    core::{Event, ReceiveBody, Want},
    link::Link,
    transfer::{Filled, Outbound, Target},
};
use crate::{
    body::{
        Frame, Incoming, SizeHint, TrailerHint,
        incoming::{Delivery, IncomingProducer},
        pipe::ConsumerState,
    },
    connection::{ConnectionControl, Shutdown},
    error::{Error, ErrorDetail, ErrorKind, TimeoutPhase},
    io::recv::RecvBuffer,
    upgrade::UpgradeKind,
};
use bytes::Bytes;
use karmaio::{
    buf::IoBuf,
    io::{AsyncRead, AsyncWrite},
    runtime::CancellationToken,
};
use std::{
    future::poll_fn,
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};

/// How often one poll of a driver starts over before it lets other tasks run.
pub(super) const TURNS: usize = 16;

/// Polls the operation in a slot, and empties the slot when it completes. An
/// empty slot is pending.
#[inline(always)]
pub(super) fn poll_slot<F: Future>(slot: Pin<&mut Option<F>>, cx: &mut Context<'_>) -> Poll<F::Output> {
    // Most slots are empty at most polls. The call is worth avoiding then.
    match slot.is_none() {
        true => Poll::Pending,
        false => poll_operation(slot, cx),
    }
}

fn poll_operation<F: Future>(mut slot: Pin<&mut Option<F>>, cx: &mut Context<'_>) -> Poll<F::Output> {
    let Some(operation) = slot.as_mut().as_pin_mut() else {
        return Poll::Pending;
    };
    let output = ready!(operation.poll(cx));
    slot.set(None);
    Poll::Ready(output)
}

/// Where the bytes of a receive go.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Space {
    /// A buffer of the runtime's pool, chosen when data arrives, if the
    /// application enabled that. A connection
    /// that waits this way holds no memory for it. Transports that cannot do
    /// this, and an empty pool, use a buffer of the connection instead.
    Pool,
    /// The connection's own buffer, behind what it holds already.
    Own,
    /// The same for the next piece of a body, which prefers what the last piece
    /// left of the storage.
    #[cfg(feature = "client")]
    Piece,
    /// The same, with room for all that is missing of a body which the application
    /// wants as a whole.
    Whole,
}

/// The operations that a connection has in flight.
///
/// `read` and `write` start one. They are fields because the types of their
/// futures have no names.
pub(super) struct Operations<'s, FR, FW, SR, SW> {
    pub(super) reading: Pin<&'s mut Option<FR>>,
    pub(super) writing: Pin<&'s mut Option<FW>>,
    pub(super) read: SR,
    pub(super) write: SW,
}

impl<FR, FW, SR, SW> Operations<'_, FR, FW, SR, SW> {
    pub(super) fn start_read<R, W, D>(&mut self, link: &Link<'_, R, W, D>, (reader, target): (R, Target))
    where
        SR: Fn(R, Target, CancellationToken) -> FR,
    {
        self.reading
            .set(Some((self.read)(reader, target, link.reading.token())));
    }

    pub(super) fn start_write<R, W, D>(&mut self, link: &Link<'_, R, W, D>, (writer, output): (W, Outbound<D>))
    where
        SW: Fn(W, Outbound<D>, CancellationToken) -> FW,
    {
        self.writing
            .set(Some((self.write)(writer, output, link.writing.token())));
    }

    /// Cancels what is in flight, and waits until all of it is back.
    pub(super) async fn settle<R, W, D>(
        &mut self,
        link: &mut Link<'_, R, W, D>,
        control: &ConnectionControl,
        mut result: Result<End, Error>,
        mut cause: Cause,
    ) -> Result<End, Error>
    where
        R: AsyncRead + 'static,
        W: AsyncWrite + 'static,
        D: IoBuf,
        FR: Future<Output = (R, Filled)>,
        FW: Future<Output = (W, io::Result<usize>, Outbound<D>)>,
    {
        link.reading.cancel();
        link.writing.cancel();
        poll_fn(|cx| {
            if control.poll_shutdown(cx) == Shutdown::Aborted && result.is_ok() {
                result = Err(abort_error(ErrorKind::Canceled));
                cause = Cause::Aborted;
            }
            let mut failed = None;
            if let Poll::Ready((reader, filled)) = poll_slot(self.reading.as_mut(), cx) {
                failed = link.received(reader, filled).err();
            }
            if let Poll::Ready((writer, written, output)) = poll_slot(self.writing.as_mut(), cx) {
                failed = link.wrote(writer, written, output).err().or(failed);
            }
            if cause == Cause::Aborted
                && let Some(error) = failed.filter(|error| !error.is_canceled())
            {
                result = Err(error);
            }
            match self.reading.is_none() && self.writing.is_none() {
                true => Poll::Ready(()),
                false => Poll::Pending,
            }
        })
        .await;
        link.give_up_output();
        result
    }
}

/// How a connection ended.
pub(super) enum End {
    Closed,
    Recovered,
    HandedOff(UpgradeKind),
}

/// Why operations were cancelled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Cause {
    /// The connection had ended by itself.
    Ended,
    /// It was aborted. An operation that failed on its own explains more.
    Aborted,
}

/// Why a connection could not end in good order.
pub(super) enum Interruption {
    Failed(Error),
    Aborted(ErrorKind),
}

pub(super) fn abort_error(kind: ErrorKind) -> Error {
    Error::new(kind, "connection shutdown requested")
        .classified((kind == ErrorKind::Timeout).then_some(ErrorDetail::Timeout(TimeoutPhase::Shutdown)))
}

/// Output that is encoded and not submitted yet: heads, and at most one frame of
/// a body.
pub(super) struct Outbox<D> {
    /// Heads, chunk framing and payloads small enough to copy.
    bytes: Vec<u8>,
    /// A payload that is written from where it is, with the framing behind it.
    payload: Option<(D, Bytes)>,
    room: Room,
    /// An empty buffer for the next head.
    spare: Vec<u8>,
}

/// The largest buffer that a connection keeps for its next head.
const SPARE_MAX: usize = 1024;

/// Whether a body frame can still join the outbox.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Room {
    Free,
    /// A frame is waiting already.
    Taken,
}

impl<D: IoBuf> Outbox<D> {
    pub(super) const fn new() -> Self {
        Self {
            bytes: Vec::new(),
            payload: None,
            room: Room::Free,
            spare: Vec::new(),
        }
    }

    /// Takes back a buffer that was written.
    pub(super) fn restore(&mut self, mut bytes: Vec<u8>) {
        if bytes.capacity() > self.spare.capacity() && bytes.capacity() <= SPARE_MAX {
            bytes.clear();
            self.spare = bytes;
        }
    }

    /// An empty buffer to encode a head into.
    pub(super) fn spare(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.spare)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.bytes.is_empty() && self.payload.is_none()
    }

    pub(super) fn room(&self) -> Room {
        self.room
    }

    /// Queues encoded bytes behind those that wait already. No payload may wait.
    pub(super) fn push(&mut self, bytes: impl AsRef<[u8]> + Into<Vec<u8>>) {
        debug_assert!(self.payload.is_none());
        if self.bytes.is_empty() {
            self.bytes = bytes.into();
        } else {
            self.bytes.extend_from_slice(bytes.as_ref());
        }
    }

    /// Queues one body frame between its framing. A payload that fits behind the
    /// bytes that wait already is copied there and returned: the copy costs less
    /// than a vectored write does.
    pub(super) fn push_frame(&mut self, prefix: &[u8], data: D, tail: Bytes) -> Option<D> {
        debug_assert_eq!(self.room, Room::Free);
        self.room = Room::Taken;
        let payload = data.as_init();
        let length = prefix.len() + payload.len() + tail.len();
        if !self.bytes.is_empty() && length <= self.bytes.capacity() - self.bytes.len() {
            self.bytes.extend_from_slice(prefix);
            self.bytes.extend_from_slice(payload);
            self.bytes.extend_from_slice(&tail);
            return Some(data);
        }
        self.bytes.extend_from_slice(prefix);
        self.payload = Some((data, tail));
        None
    }

    /// Drops everything that waits, except for a payload.
    fn clear(&mut self) -> Option<D> {
        self.room = Room::Free;
        self.bytes.clear();
        self.payload.take().map(|(payload, _)| payload)
    }

    /// Takes everything that waits.
    pub(super) fn take_parts(&mut self) -> (Vec<u8>, Option<(D, Bytes)>) {
        self.room = Room::Free;
        (std::mem::take(&mut self.bytes), self.payload.take())
    }
}

/// What the body that we send is doing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Production {
    /// It produces a frame, or there is none.
    Working,
    /// It has more, and waits until a frame can join the outbox.
    Waiting,
}

/// What is on its way from the body that we send to the transport.
pub(super) struct Outgoing<D> {
    pub(super) outbox: Outbox<D>,
    /// Payloads that the body has not got back yet.
    pub(super) lent: usize,
    /// Those among them that were written.
    pub(super) returned: Vec<D>,
    pub(super) production: Production,
}

impl<D: IoBuf> Outgoing<D> {
    pub(super) const fn new() -> Self {
        Self {
            outbox: Outbox::new(),
            lent: 0,
            returned: Vec::new(),
            production: Production::Working,
        }
    }

    /// Stops production, and gives back a payload that was not submitted.
    pub(super) fn stop(&mut self) {
        self.production = Production::Working;
        self.returned.extend(self.outbox.clear());
    }
}

/// What the application did with the body that we receive.
pub(super) enum Fed {
    /// Nothing changed.
    Nothing,
    /// It got something, or was told that the body is over.
    Something,
    /// It waits for bytes that have not arrived.
    Hungry,
    /// It dropped a body that is not over.
    Abandoned,
    Failed(Error),
}

/// How much is missing of a body that the application wants as a whole. `None` if
/// it can get what there is: all of it, or any part.
pub(super) fn missing<C: ReceiveBody>(producer: &IncomingProducer, core: &C, buffered: usize) -> Option<usize> {
    match (producer.delivery(), core.wants()) {
        (
            Delivery::Whole,
            Want::Body {
                remaining: Some(remaining),
            },
        ) => usize::try_from(remaining)
            .ok()?
            .checked_sub(buffered)
            .filter(|&missing| missing > 0),
        _ => None,
    }
}

/// Gives the application what it asked for of a body. `buffer` is `None` while a
/// receive has it. Without `cx` the caller looks again before it waits.
pub(super) fn feed_body<C: ReceiveBody>(
    body: &mut Option<IncomingProducer>,
    core: &mut C,
    buffer: Option<&mut RecvBuffer>,
    cx: Option<&mut Context<'_>>,
) -> Fed {
    let Some(producer) = body else {
        return Fed::Nothing;
    };
    match producer.poll_consumer(cx) {
        ConsumerState::Offered => return Fed::Nothing,
        ConsumerState::Gone => {
            *body = None;
            return match core.receives_body() {
                true => Fed::Abandoned,
                false => Fed::Nothing,
            };
        }
        ConsumerState::Idle | ConsumerState::Waiting if !core.receives_body() => {
            body.take().expect("matched above").close();
            return Fed::Something;
        }
        ConsumerState::Idle => return Fed::Nothing,
        ConsumerState::Waiting => {}
    }
    let Some(buffer) = buffer else {
        return Fed::Hungry;
    };
    if missing(producer, core, buffer.len()).is_some() {
        return Fed::Hungry;
    }
    let before = buffer.len();
    let event = match core.poll_event(buffer) {
        Ok(event) => event,
        Err(error) => return Fed::Failed(error),
    };
    let payload = match &event {
        Some(Event::Data(data)) => data.len(),
        _ => 0,
    };
    if let Err(limit) = producer.charge_drain(before - buffer.len(), payload) {
        return Fed::Failed(
            Error::new(ErrorKind::Limit, "body drain payload or wire limit exceeded")
                .with_detail(ErrorDetail::IncomingLimit(limit)),
        );
    }
    match event {
        None => return Fed::Hungry,
        Some(Event::Data(data)) => producer.deliver(Frame::data(data)),
        Some(Event::Trailers(trailers)) => producer.deliver(Frame::trailers(trailers)),
        Some(Event::End) => body.take().expect("matched above").close(),
    }
    Fed::Something
}

/// Both ends of a received body. A body without content needs no rendezvous.
pub(super) fn incoming(mode: BodyMode) -> (Option<IncomingProducer>, Incoming) {
    let (size, trailers) = match mode {
        BodyMode::None | BodyMode::Fixed(0) => return (None, Incoming::empty()),
        BodyMode::Fixed(length) => (SizeHint::with_exact(length), TrailerHint::None),
        BodyMode::Chunked => (SizeHint::new(), TrailerHint::MayHave),
        BodyMode::UntilEof => (SizeHint::new(), TrailerHint::None),
    };
    let (producer, body) = Incoming::channel(size, trailers);
    (Some(producer), body)
}

/// Like [`incoming`], for a body that may have arrived with its head. One that
/// is all here needs no rendezvous either.
#[cfg(feature = "client")]
pub(super) fn arrived<C: ReceiveBody>(
    mode: BodyMode,
    core: &mut C,
    buffer: &mut RecvBuffer,
) -> Result<(Option<IncomingProducer>, Incoming), Error> {
    match mode {
        BodyMode::Fixed(length) if length > 0 && buffer.len() as u64 >= length => {
            let Some(Event::Data(content)) = core.poll_event(buffer)? else {
                unreachable!("buffered content of a known length is taken at once");
            };
            debug_assert!(content.len() as u64 == length && !core.receives_body());
            Ok((None, Incoming::whole(content)))
        }
        _ => Ok(incoming(mode)),
    }
}
