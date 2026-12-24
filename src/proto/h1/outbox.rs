//! What is on its way from the message that we send to the transport.
use bytes::Bytes;
use karmaio::buf::IoBuf;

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
