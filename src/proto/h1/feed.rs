//! How a body that we receive gets to the application.
use super::{
    BodyMode,
    core::{Event, ReceiveBody, Want},
};
use crate::{
    body::{
        Frame, Incoming, SizeHint, TrailerHint,
        incoming::{Delivery, IncomingProducer},
        pipe::ConsumerState,
    },
    error::{Error, ErrorDetail, ErrorKind},
    io::recv::RecvBuffer,
};
use std::task::Context;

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
            return if core.receives_body() {
                Fed::Abandoned
            } else {
                Fed::Nothing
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
