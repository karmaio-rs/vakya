//! The transport of a connection, and everything that is on its way through it.
//!
//! Both roles have one. It keeps buffers, limits and partial writes in one place,
//! and knows nothing about requests or responses. Like the connections that own
//! it, it never waits: it says what to start, and takes back what came of it.
use super::{
    config::Config,
    core::Output,
    outbox::{Outgoing, Production, Room},
    transfer::{Filled, Limit, Outbound, Target},
};
use crate::{
    body::{Body, Frame},
    error::{Error, ErrorDetail, ErrorKind, TimeoutPhase},
    io::{
        deadline::{DeadlineTimer, after, timed},
        read_size::ReadSize,
        recv::{ReadStatus, RecvBuffer},
    },
};
use karmaio::{
    buf::IoBuf,
    io::{AsyncRead, AsyncWrite},
    runtime::{CancellationSource, CancellationToken},
};
use std::{
    io,
    task::{Context, Poll},
    time::{Duration, Instant},
};

/// The most that is taken from a buffer of the runtime's pool. Up to a quarter of
/// it is copied, which covers nearly every head.
#[cfg(target_os = "linux")]
const POOL_READ: usize = 16 * 1024;

/// The largest allocation that is kept when it was read out.
const KEPT_WHEN_EMPTY: usize = 16 * 1024;

/// What a receive needs: the half that it uses, where the bytes go, and the scope
/// that can cancel it.
pub(super) type Reception<R> = (R, Target, CancellationToken);

/// What a write needs, in the same way.
pub(super) type Transmission<W, D> = (W, Outbound<D>, CancellationToken);

pub(super) struct Link<R, W, D> {
    /// Received bytes. A receive that is in flight has the storage.
    buffer: RecvBuffer,
    size: ReadSize,
    /// Where the memory for the next receive that waits comes from.
    #[cfg(target_os = "linux")]
    supply: Supply,
    outgoing: Outgoing<D>,
    /// What a partial write left over.
    rest: Option<Outbound<D>>,
    /// Whether the transport may hold bytes that it was not asked to flush.
    unflushed: bool,
    /// `None` while a receive has it.
    reader: Option<R>,
    /// `None` while a write has it.
    writer: Option<W>,
    /// The scopes of all receives and of all writes.
    reading: CancellationSource,
    writing: CancellationSource,
    write_timeout: Option<Duration>,
    read_limit: Limit,
    write_limit: Limit,
    timer: DeadlineTimer,
}

#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Supply {
    /// The connection's own buffer, always.
    Own,
    /// The runtime's pool, because managed receives are enabled.
    Pool,
    /// Its own buffer, once, because the pool had nothing left.
    OwnOnce,
}

/// Where the bytes of a receive go.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Space {
    /// A buffer of the runtime's pool, chosen when data arrives, if the
    /// application enabled that. A connection that waits this way holds no memory
    /// for it. Transports that cannot do this, and an empty pool, use a buffer of
    /// the connection instead.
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

/// What a receive has come to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Arrival {
    Data,
    /// The peer sends nothing more.
    End,
    /// Nothing was received, and the input is still there.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    Nothing,
}

/// How much of a write is done.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Progress {
    /// The rest is written next.
    Partly,
    All,
}

impl<R, W, D> Link<R, W, D>
where
    R: AsyncRead + 'static,
    W: AsyncWrite + 'static,
    D: IoBuf,
{
    /// `max_head` bounds the receives that wait for a head.
    pub(super) fn new(reader: R, writer: W, config: &Config, max_head: usize) -> Self {
        let retained = config.retained_input();
        Self {
            buffer: RecvBuffer::new(KEPT_WHEN_EMPTY.min(retained), retained),
            size: ReadSize::new(config.max_read, max_head.min(config.max_read)),
            #[cfg(target_os = "linux")]
            supply: if config.managed_receive {
                Supply::Pool
            } else {
                Supply::Own
            },
            outgoing: Outgoing::new(),
            rest: None,
            unflushed: false,
            reader: Some(reader),
            writer: Some(writer),
            reading: CancellationSource::new(),
            writing: CancellationSource::new(),
            write_timeout: config.write_progress_timeout,
            read_limit: Limit::None,
            write_limit: Limit::None,
            timer: DeadlineTimer::default(),
        }
    }

    // Receiving.

    /// Whether a receive is in flight.
    #[inline]
    pub(super) fn receives(&self) -> bool {
        self.reader.is_none()
    }

    /// What has arrived, unless a receive has the storage.
    #[inline]
    pub(super) fn buffered(&mut self) -> Option<&mut RecvBuffer> {
        self.reader.is_some().then_some(&mut self.buffer)
    }

    /// How much has arrived and was not looked at.
    #[inline]
    pub(super) fn unread(&self) -> usize {
        self.buffer.len()
    }

    /// How large reads should be, from what the last ones brought.
    #[inline]
    pub(super) fn size(&self) -> &ReadSize {
        &self.size
    }

    /// The next receive of up to `length` bytes, which may take `timeout`. `None`
    /// while one is in flight. It fails if the buffer may not grow that much.
    pub(super) fn reception(
        &mut self,
        space: Space,
        length: usize,
        timeout: Option<Duration>,
    ) -> Result<Option<Reception<R>>, Error> {
        if self.receives() {
            return Ok(None);
        }
        #[cfg(target_os = "linux")]
        if space == Space::Pool
            && let Some(reception) = self.pooled_reception()
        {
            return Ok(Some(reception));
        }
        let vacancy = match space {
            Space::Whole => self.buffer.start_payload(length),
            Space::Pool | Space::Own => self.buffer.start_read(length)?,
            #[cfg(feature = "client")]
            Space::Piece => self.buffer.start_piece(length)?,
        };
        self.read_limit = Limit::starting(after(timeout));
        Ok(self.start_read(Target::Own(vacancy)))
    }

    /// A receive into the runtime's pool, if the application enabled that and the
    /// transport can do it. A connection that waits this way holds no memory.
    #[cfg(target_os = "linux")]
    fn pooled_reception(&mut self) -> Option<Reception<R>> {
        match self.supply {
            Supply::Pool => {}
            Supply::Own => return None,
            Supply::OwnOnce => {
                self.supply = Supply::Pool;
                return None;
            }
        }
        self.reader.as_mut()?.managed_reader()?;
        self.buffer.release();
        self.start_read(Target::Pool(POOL_READ))
    }

    fn start_read(&mut self, target: Target) -> Option<Reception<R>> {
        let scope = self.reading.token();
        self.reader.take().map(|reader| (reader, target, scope))
    }

    /// A receive of input that nobody looks at. `None` while one is in flight.
    pub(super) fn discard(&mut self) -> Option<Reception<R>> {
        let _ = self.buffered()?.take_all();
        self.reception(Space::Own, self.size.body(None), None).ok()?
    }

    /// Lets go of storage that does not suit a receive of `length` bytes, before one
    /// that may take long.
    #[cfg(feature = "client")]
    pub(super) fn release_unsuitable(&mut self, length: usize) {
        if let Some(buffer) = self.buffered() {
            buffer.release_unsuitable(length);
        }
    }

    /// Takes a receive back.
    pub(super) fn received(&mut self, reader: R, filled: Filled) -> Result<Arrival, Error> {
        self.reader = Some(reader);
        let room = filled.room();
        let result = match filled {
            Filled::Own(result, space) => self.buffer.finish_read(result, space),
            // The pool is shared by every connection of the runtime. More of them
            // can receive at once than it has buffers.
            #[cfg(target_os = "linux")]
            Filled::Pool(Err(error), _) if karmaio::buf::is_buffer_pool_empty(&error) => {
                self.supply = Supply::OwnOnce;
                return Ok(Arrival::Nothing);
            }
            #[cfg(target_os = "linux")]
            Filled::Pool(result, length) => self.buffer.accept_managed(result, length),
        };
        match (self.read_limit.end(), result) {
            // It failed on its own, whatever the time was.
            (_, Err(error)) if !error.is_canceled() => Err(error),
            (true, _) => Err(Error::new(ErrorKind::Timeout, "HTTP receive deadline exceeded")
                .with_detail(ErrorDetail::Timeout(TimeoutPhase::BodyProgress))),
            (false, Err(error)) => Err(error),
            (false, Ok(ReadStatus::Eof)) => Ok(Arrival::End),
            (false, Ok(ReadStatus::Data(count))) => {
                self.size.observe(count, room);
                Ok(Arrival::Data)
            }
        }
    }

    // Sending.

    /// Whether no write is in flight.
    #[inline]
    pub(super) fn can_write(&self) -> bool {
        self.writer.is_some()
    }

    /// Whether the writer is idle and nothing waits for it.
    #[inline]
    pub(super) fn written(&self) -> bool {
        self.writer.is_some() && self.rest.is_none() && self.outgoing.outbox.is_empty()
    }

    /// Whether a write is in flight, or was only partly done.
    #[inline]
    pub(super) fn writes(&self) -> bool {
        self.writer.is_none() || self.rest.is_some()
    }

    /// Whether everything is written, and the transport holds nothing back.
    #[inline]
    pub(super) fn flushed(&self) -> bool {
        self.written() && !self.unflushed
    }

    /// The next write, if there is something to send or to flush. `complete` tells
    /// whether the message ends with what is in the outbox.
    pub(super) fn transmission(&mut self, complete: bool) -> Option<Transmission<W, D>> {
        self.writer.as_ref()?;
        if self.rest.is_some() {
            return self.last_transmission();
        }
        // Whether more of the message is ready to follow at once.
        let continues = self.outgoing.production == Production::Waiting && !complete;
        if self.outgoing.outbox.is_empty() && (!self.unflushed || continues) {
            return None;
        }
        self.unflushed = continues;
        self.transmit(!continues)
    }

    /// Like [`Self::transmission`] for a connection that ends. Its output is
    /// flushed by the shutdown of the writer at the latest.
    pub(super) fn last_transmission(&mut self) -> Option<Transmission<W, D>> {
        self.writer.as_ref()?;
        if let Some(rest) = self.rest.take() {
            return self.start_write(rest);
        }
        if self.outgoing.outbox.is_empty() {
            return None;
        }
        self.transmit(true)
    }

    fn transmit(&mut self, flush: bool) -> Option<Transmission<W, D>> {
        let (bytes, payload) = self.outgoing.outbox.take_parts();
        self.start_write(Outbound {
            bytes,
            payload,
            written: 0,
            flush,
        })
    }

    fn start_write(&mut self, output: Outbound<D>) -> Option<Transmission<W, D>> {
        let (writer, scope) = self.use_writer()?;
        Some((writer, output, scope))
    }

    /// Takes the writer, and starts the time that its next use may take.
    fn use_writer(&mut self) -> Option<(W, CancellationToken)> {
        let writer = self.writer.take()?;
        self.write_limit = Limit::starting(after(self.write_timeout));
        Some((writer, self.writing.token()))
    }

    /// Takes the writer to shut it down. `None` while an operation has it.
    pub(super) fn start_shutdown(&mut self) -> Option<(W, CancellationToken)> {
        if self.can_write() {
            // An upload that was stopped has cancelled the scope of its writes for
            // good. That must not reach the shutdown, and no write is left.
            self.writing = CancellationSource::new();
        }
        self.use_writer()
    }

    /// Takes the writer back from its shutdown.
    pub(super) fn shut_down(&mut self, writer: W, result: io::Result<()>) -> Result<(), Error> {
        self.writer = Some(writer);
        timed(result, self.write_limit.end(), TimeoutPhase::Shutdown).map_err(Error::from)
    }

    /// Takes a write back. What it left over is written next.
    pub(super) fn wrote(
        &mut self,
        writer: W,
        result: io::Result<usize>,
        mut output: Outbound<D>,
    ) -> Result<Progress, Error> {
        self.writer = Some(writer);
        let left = output.left();
        let result = match timed(result, self.write_limit.end(), TimeoutPhase::WriteProgress) {
            Ok(count) if count == left => Ok(Progress::All),
            Ok(0) => Err(io::ErrorKind::WriteZero.into()),
            Ok(count) if count > left => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "writer over-reported completion",
            )),
            // Karmaio reports its own cancellation as a different error.
            Err(error) if error.kind() != io::ErrorKind::Interrupted => Err(error),
            partly => {
                output.written += partly.unwrap_or(0);
                self.rest = Some(output);
                return Ok(Progress::Partly);
            }
        };
        self.outgoing.outbox.restore(output.bytes);
        if let Some((data, _)) = output.payload {
            self.outgoing.returned.push(data);
        }
        result.map_err(Error::from)
    }

    /// Takes the payloads out of output that will not be written any more, so that
    /// [`Self::reclaim`] returns them too.
    pub(super) fn give_up_output(&mut self) {
        self.outgoing.stop();
        if let Some((data, _)) = self.rest.take().and_then(|rest| rest.payload) {
            self.outgoing.returned.push(data);
        }
    }

    /// An empty buffer to encode a head into.
    pub(super) fn spare(&mut self) -> Vec<u8> {
        self.outgoing.outbox.spare()
    }

    /// Queues an encoded head, or a whole message without a body.
    pub(super) fn queue(&mut self, head: Vec<u8>) {
        debug_assert!(!self.holds_body_back());
        self.outgoing.outbox.push(head);
    }

    // Producing a body.

    /// Whether another frame can be produced. Recovered payloads go back to their
    /// body meanwhile.
    pub(super) fn has_room<B: Body<Data = D>>(&mut self, body: &mut B, message: &Output) -> bool {
        self.reclaim(body);
        // After the last frame the body is only asked to confirm its end.
        let room = self.outgoing.outbox.room() == Room::Free || message.sent_all();
        self.outgoing.production = if room { Production::Working } else { Production::Waiting };
        room
    }

    /// Whether a body has more, and waits for room.
    #[inline]
    pub(super) fn holds_body_back(&self) -> bool {
        self.outgoing.production == Production::Waiting
    }

    /// Queues one frame. It is submitted when the sequence has to wait.
    pub(super) fn offer<B: Body<Data = D>>(
        &mut self,
        frame: Frame<D>,
        body: &mut B,
        message: &mut Output,
    ) -> Result<(), Error> {
        let data = match frame.into_data() {
            Ok(data) => data,
            Err(frame) => {
                let trailers = frame.into_trailers().ok().expect("non-data frame contains trailers");
                self.outgoing.outbox.push(message.trailers(&trailers)?);
                return Ok(());
            }
        };
        match message.data(data.as_init().len(), body.is_end_stream()) {
            Ok((prefix, tail)) => {
                match self.outgoing.outbox.push_frame(prefix.as_bytes(), data, tail) {
                    Some(copied) => body.recycle(copied),
                    None => self.outgoing.lent += 1,
                }
                Ok(())
            }
            Err(error) => {
                body.recycle(data);
                Err(error.into())
            }
        }
    }

    /// Follows a body that has ended, if its last frame did not say so.
    pub(super) fn end_body(&mut self, message: &mut Output) -> Result<(), Error> {
        if message.sends_body() {
            self.outgoing.outbox.push(message.finish()?);
        }
        Ok(())
    }

    /// Stops the body that is being sent, and drops its output that was not
    /// submitted.
    #[cfg(feature = "client")]
    pub(super) fn stop_body(&mut self) {
        self.outgoing.stop();
    }

    /// Whether payloads are on their way.
    #[cfg(feature = "client")]
    pub(super) fn has_lent(&self) -> bool {
        self.outgoing.lent > 0
    }

    /// Whether `body` has all of its payloads back. Those that were written are
    /// returned.
    pub(super) fn returns_payloads<B: Body<Data = D>>(&mut self, body: &mut B) -> bool {
        self.reclaim(body);
        self.outgoing.lent == 0
    }

    /// Returns written payloads to their body.
    pub(super) fn reclaim<B: Body<Data = D>>(&mut self, body: &mut B) {
        while let Some(payload) = self.outgoing.returned.pop() {
            self.outgoing.lent -= 1;
            body.recycle(payload);
        }
    }

    // Time.

    /// Limits the receive that is in flight to `timeout` from now, unless it has a
    /// limit already.
    #[cfg(feature = "client")]
    pub(super) fn limit_read(&mut self, timeout: Option<Duration>) {
        if self.receives() && self.read_limit == Limit::None {
            self.read_limit = Limit::starting(after(timeout));
        }
    }

    /// Cancels an operation that took too long. Returns whether there was one.
    pub(super) fn cancel_overdue(&mut self, cx: &mut Context<'_>) -> bool {
        for (limit, scope) in [
            (&mut self.read_limit, &self.reading),
            (&mut self.write_limit, &self.writing),
        ] {
            if let Some(deadline) = limit.deadline()
                && let Poll::Ready(()) = self.timer.poll_elapsed(cx, deadline)
            {
                *limit = Limit::Passed;
                scope.cancel();
                return true;
            }
        }
        false
    }

    /// Completes once `deadline` has passed.
    pub(super) fn poll_elapsed(&mut self, cx: &mut Context<'_>, deadline: Instant) -> Poll<()> {
        self.timer.poll_elapsed(cx, deadline)
    }

    // Ending.

    /// Cancels the write that is in flight, and all later ones.
    pub(super) fn cancel_write(&self) {
        self.writing.cancel();
    }

    /// Cancels everything that is in flight.
    pub(super) fn cancel(&self) {
        self.reading.cancel();
        self.writing.cancel();
    }

    /// The halves and what was read ahead, once no operation is left.
    pub(super) fn into_parts(mut self) -> (R, W, bytes::Bytes) {
        let (Some(reader), Some(writer)) = (self.reader, self.writer) else {
            unreachable!("every operation is back");
        };
        (reader, writer, self.buffer.take_all())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        body::{SizeHint, TrailerHint},
        proto::h1::{
            BodyMode,
            encode::{BodyEncoder, BodyMetadata, EncodeConfig},
            transfer::read,
        },
        test_transport::{Gate, ReadStep, Reader, Writer},
    };
    use bytes::Bytes;
    use std::{collections::VecDeque, future::poll_fn, pin::pin, task::Waker};

    fn link<R: AsyncRead + 'static>(reader: R, config: &Config) -> Link<R, Writer, Vec<u8>> {
        Link::new(reader, Writer::new([]), config, 16)
    }

    /// Receives once, as a driver does.
    async fn receive<R: AsyncRead + 'static>(
        link: &mut Link<R, Writer, Vec<u8>>,
        space: Space,
        timeout: Option<Duration>,
    ) -> Result<Arrival, Error> {
        let (reader, target, scope) = link.reception(space, 16, timeout)?.expect("no receive is in flight");
        assert!(link.receives());
        assert!(link.buffered().is_none());
        let mut reading = pin!(read(reader, target, scope));
        let (reader, filled) = poll_fn(|cx| {
            loop {
                match reading.as_mut().poll(cx) {
                    Poll::Ready(done) => return Poll::Ready(done),
                    Poll::Pending if link.cancel_overdue(cx) => {}
                    Poll::Pending => return Poll::Pending,
                }
            }
        })
        .await;
        link.received(reader, filled)
    }

    enum Step {
        Data(Vec<u8>),
        Trailers,
        Fail,
        Wait,
    }

    /// Follows its script, then ends.
    struct Script {
        steps: VecDeque<Step>,
        /// Whether it tells beforehand that its last data is the last.
        announces_end: bool,
        recycled: usize,
    }

    impl Body for Script {
        type Data = Vec<u8>;
        type Error = io::Error;

        async fn next_frame(&mut self) -> Result<Option<Frame<Vec<u8>>>, io::Error> {
            match self.steps.pop_front() {
                None => Ok(None),
                Some(Step::Data(data)) => Ok(Some(Frame::data(data))),
                Some(Step::Trailers) => Ok(Some(Frame::trailers(http::HeaderMap::new()))),
                Some(Step::Fail) => Err(io::Error::other("body failed")),
                Some(Step::Wait) => std::future::pending().await,
            }
        }

        fn is_end_stream(&self) -> bool {
            self.announces_end
                && self
                    .steps
                    .iter()
                    .all(|step| matches!(step, Step::Fail | Step::Trailers))
        }

        fn recycle(&mut self, _: Vec<u8>) {
            self.recycled += 1;
        }
    }

    /// Produces a body behind a head, and submits as a driver does. Returns each
    /// submission, whether it was flushed, and the outcome if there was one.
    #[allow(clippy::type_complexity)]
    fn send(
        mode: BodyMode,
        announces_end: bool,
        steps: impl IntoIterator<Item = Step>,
    ) -> (Vec<(String, bool)>, Option<(Result<(), Error>, usize)>) {
        let metadata = BodyMetadata {
            size: SizeHint::new(),
            trailers: TrailerHint::MayHave,
        };
        let mut message = Output::Body(BodyEncoder::new(mode, metadata, EncodeConfig::new(1024, 1024)).unwrap());
        let config = Config::default();
        karmaio::Runtime::new().unwrap().block_on(async {
            let mut link = link(Reader::new([]), &config);
            let mut head = Vec::with_capacity(64);
            head.extend_from_slice(b"HEAD ");
            link.outgoing.outbox.push(head);
            let mut body = Script {
                steps: steps.into_iter().collect(),
                announces_end,
                recycled: 0,
            };
            let mut submissions = Vec::new();
            let result = loop {
                if !link.has_room(&mut body, &message) {
                    submissions.extend(submit(&mut link, &message));
                    continue;
                }
                let frame = match pin!(body.next_frame()).poll(&mut Context::from_waker(Waker::noop())) {
                    Poll::Ready(frame) => frame,
                    Poll::Pending => {
                        submissions.extend(submit(&mut link, &message));
                        return (submissions, None);
                    }
                };
                let result = match frame {
                    Ok(Some(frame)) => link.offer(frame, &mut body, &mut message),
                    Ok(None) => break link.end_body(&mut message),
                    Err(error) => Err(Error::with_source(ErrorKind::Body, "failed", error)),
                };
                if result.is_err() {
                    break result;
                }
            };
            submissions.extend(submit(&mut link, &message));
            link.reclaim(&mut body);
            assert_eq!(link.outgoing.lent, 0);
            (submissions, Some((result, body.recycled)))
        })
    }

    /// Submits what waits, and completes it at once.
    fn submit(link: &mut Link<Reader, Writer, Vec<u8>>, message: &Output) -> Option<(String, bool)> {
        let (writer, output, _) = link.transmission(message.sent_all())?;
        let mut text = output.bytes.clone();
        if let Some((data, tail)) = &output.payload {
            text.extend_from_slice(data);
            text.extend_from_slice(tail);
        }
        let flush = output.flush;
        assert_eq!(link.wrote(writer, Ok(text.len()), output).unwrap(), Progress::All);
        Some((String::from_utf8(text).unwrap(), flush))
    }

    fn data(length: usize) -> Step {
        Step::Data(vec![b'.'; length])
    }

    #[test]
    fn a_ready_body_leaves_with_its_head_in_one_write() {
        let dots = ".".repeat(100);
        for (mode, length, expected) in [
            (BodyMode::Fixed(3), 3, "HEAD ...".to_owned()),
            (BodyMode::Chunked, 3, "HEAD 3\r\n...\r\n0\r\n\r\n".to_owned()),
            // Too large to be copied, and still one write.
            (BodyMode::Chunked, 100, format!("HEAD 64\r\n{dots}\r\n0\r\n\r\n")),
        ] {
            let (submissions, outcome) = send(mode, true, [data(length)]);
            assert_eq!(submissions, [(expected, true)]);
            let (result, recycled) = outcome.unwrap();
            result.unwrap();
            assert_eq!(recycled, 1);
        }
    }

    #[test]
    fn output_is_flushed_when_nothing_follows_at_once() {
        let (submissions, outcome) = send(BodyMode::Chunked, false, [Step::Wait]);
        assert!(outcome.is_none());
        assert_eq!(submissions, [("HEAD ".to_owned(), true)]);
        // The second frame is ready while the first is on its way.
        let (submissions, outcome) = send(BodyMode::Fixed(4), true, [data(2), data(2)]);
        assert_eq!(submissions, [("HEAD ..".to_owned(), false), ("..".to_owned(), true)]);
        assert_eq!(outcome.unwrap().1, 2);
    }

    #[test]
    fn a_body_that_does_not_keep_its_word_fails() {
        for (announces_end, steps, kind) in [
            // It fails, before and after the last frame.
            (false, vec![data(2), Step::Fail], ErrorKind::Body),
            (true, vec![data(2), Step::Fail], ErrorKind::Body),
            // It goes on after its end.
            (false, vec![Step::Trailers, data(1)], ErrorKind::LocalMessage),
            (true, vec![data(2), Step::Trailers], ErrorKind::LocalMessage),
        ] {
            let (_, outcome) = send(BodyMode::Chunked, announces_end, steps);
            assert_eq!(outcome.unwrap().0.unwrap_err().kind(), kind);
        }
        let (_, outcome) = send(BodyMode::Fixed(3), false, [data(2)]);
        assert_eq!(outcome.unwrap().0.unwrap_err().kind(), ErrorKind::LocalMessage);
    }

    #[test]
    fn output_that_is_given_up_returns_its_payloads() {
        let config = Config::default();
        karmaio::Runtime::new().unwrap().block_on(async {
            // One was not submitted, and the other only partly written.
            for partly in [false, true] {
                let mut link = link(Reader::new([]), &config);
                link.queue(b"HEAD ".to_vec());
                assert!(
                    link.outgoing
                        .outbox
                        .push_frame(b"", vec![0; 100], Bytes::new())
                        .is_none()
                );
                if partly {
                    let (writer, output, _) = link.transmission(true).unwrap();
                    assert_eq!(link.wrote(writer, Ok(7), output).unwrap(), Progress::Partly);
                    assert!(link.writes());
                    assert!(link.outgoing.returned.is_empty());
                }
                link.give_up_output();
                assert_eq!(link.outgoing.returned.len(), 1);
                assert!(link.written());
            }
        });
    }

    #[test]
    fn a_write_that_fails_returns_its_payload_as_it_was() {
        let config = Config::default();
        karmaio::Runtime::new().unwrap().block_on(async {
            for (result, kind) in [
                (Ok(0), io::ErrorKind::WriteZero),
                (Ok(106), io::ErrorKind::InvalidData),
                (
                    Err(io::ErrorKind::ConnectionReset.into()),
                    io::ErrorKind::ConnectionReset,
                ),
            ] {
                let mut link = link(Reader::new([]), &config);
                let payload = vec![0; 100];
                let address = payload.as_ptr();
                link.queue(b"HEAD ".to_vec());
                assert!(link.outgoing.outbox.push_frame(b"", payload, Bytes::new()).is_none());
                let (writer, output, _) = link.transmission(true).unwrap();
                let error = link.wrote(writer, result, output).unwrap_err();
                let source = std::error::Error::source(&error).unwrap();
                assert_eq!(source.downcast_ref::<io::Error>().unwrap().kind(), kind);
                assert_eq!(link.outgoing.returned.len(), 1);
                assert_eq!(link.outgoing.returned[0].as_ptr(), address);
                assert!(link.written(), "nothing is written again");
            }
        });
    }

    #[test]
    fn a_cancelled_tcp_receive_returns_its_reader_and_earlier_input() {
        use karmaio::net::tcp::TcpListener;
        use std::io::Write;
        let config = Config::default();
        karmaio::Runtime::new().unwrap().block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let (reader, _writer) = stream.into_split();
            peer.write_all(b"prefix").unwrap();
            let mut link = link(reader, &config);
            assert_eq!(receive(&mut link, Space::Pool, None).await.unwrap(), Arrival::Data);

            let (reader, target, scope) = link.reception(Space::Own, 16, None).unwrap().unwrap();
            let mut reading = pin!(read(reader, target, scope));
            assert!(poll_fn(|cx| Poll::Ready(reading.as_mut().poll(cx).is_pending())).await);
            link.reading.cancel();
            let (reader, filled) = reading.await;
            assert_eq!(link.received(reader, filled).unwrap_err().kind(), ErrorKind::Canceled);
            assert_eq!(link.buffered().unwrap().bytes(), b"prefix");
        });
    }

    #[test]
    fn a_receive_that_takes_too_long_reports_missing_body_progress() {
        let config = Config::default();
        karmaio::Runtime::new().unwrap().block_on(async {
            for (step, detail) in [
                (
                    ReadStep::Data(Bytes::from_static(b"late")),
                    Some(ErrorDetail::Timeout(TimeoutPhase::BodyProgress)),
                ),
                // A failure of its own explains more.
                (ReadStep::Error(io::Error::other("failed")), None),
            ] {
                let gate = Gate::default();
                let mut link = link(Reader::new([ReadStep::Wait(gate.clone()), step]), &config);
                let mut receiving = pin!(receive(&mut link, Space::Own, Some(Duration::from_millis(1))));
                assert!(poll_fn(|cx| Poll::Ready(receiving.as_mut().poll(cx).is_pending())).await);
                karmaio::time::sleep(Duration::from_millis(5)).await;
                assert!(poll_fn(|cx| Poll::Ready(receiving.as_mut().poll(cx).is_pending())).await);
                gate.open();
                assert_eq!(receiving.await.unwrap_err().detail(), detail);
            }
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn receives_continue_when_the_runtime_pool_is_empty() {
        use karmaio::{RuntimeBuilder, net::tcp::TcpListener, runtime::spawn_local};
        use std::io::Write;
        let mut runtime = RuntimeBuilder::new().buffer_pool_size(1).build().unwrap();
        runtime.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let mut connections = Vec::new();
            for _ in 0..16 {
                let mut peer = std::net::TcpStream::connect(address).unwrap();
                let (stream, _) = listener.accept().await.unwrap();
                peer.write_all(b"input").unwrap();
                connections.push((peer, stream));
            }
            // Submitted together, so all complete before the buffer comes back.
            let receives: Vec<_> = connections
                .into_iter()
                .map(|(peer, stream)| {
                    spawn_local(async move {
                        let _peer = peer;
                        let (reader, _writer) = stream.into_split();
                        let config = Config {
                            managed_receive: true,
                            ..Config::default()
                        };
                        let mut link = link(reader, &config);
                        let mut attempts = 1;
                        while receive(&mut link, Space::Pool, None).await.unwrap() == Arrival::Nothing {
                            attempts += 1;
                        }
                        assert_eq!(link.buffered().unwrap().bytes(), b"input");
                        attempts
                    })
                })
                .collect();
            let mut most = 0;
            for receive in receives {
                let attempts = receive.await.unwrap();
                // The second one has a buffer of its own.
                assert!(attempts <= 2);
                most = most.max(attempts);
            }
            assert_eq!(most, 2, "the pool never ran dry");
        });
    }
}
