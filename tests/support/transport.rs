//! Deterministic completion transport shared by internal and integration tests.
//! Gates separate operation submission, cancellation observation, and completion.
use bytes::Bytes;
use karmaio::{
    buf::{BufResult, IoBuf, IoBufMut, IoVectoredBuf},
    io::{AsyncRead, AsyncWrite, IntoOwnedSplit},
    runtime::CancellationToken,
};
use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    future::{Future, poll_fn},
    io,
    rc::Rc,
    task::{Poll, Waker},
};

#[derive(Clone, Default)]
pub struct Gate(Rc<RefCell<GateState>>);

#[derive(Default)]
struct GateState {
    open: bool,
    waker: Option<Waker>,
}

impl Gate {
    pub fn open(&self) {
        let waker = {
            let mut state = self.0.borrow_mut();
            state.open = true;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    pub fn is_open(&self) -> bool {
        self.0.borrow().open
    }

    pub async fn wait(&self) {
        poll_fn(|cx| {
            let mut state = self.0.borrow_mut();
            if state.open {
                Poll::Ready(())
            } else {
                state.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

pub enum ReadStep {
    Data(Bytes),
    Error(io::Error),
    Wait(Gate),
    AfterCancel {
        token: CancellationToken,
        observed: Gate,
        complete: Gate,
    },
}

pub struct Reader {
    steps: VecDeque<ReadStep>,
    pub submissions: usize,
    pub capacities: Vec<usize>,
}

impl Reader {
    pub fn new(steps: impl IntoIterator<Item = ReadStep>) -> Self {
        Self {
            steps: steps.into_iter().collect(),
            submissions: 0,
            capacities: Vec::new(),
        }
    }
}

impl AsyncRead for Reader {
    async fn read<B: IoBufMut>(&mut self, mut buffer: B) -> BufResult<usize, B> {
        self.submissions += 1;
        self.capacities.push(buffer.as_uninit().len());
        loop {
            match self.steps.pop_front() {
                Some(ReadStep::Wait(gate)) => gate.wait().await,
                Some(ReadStep::AfterCancel {
                    token,
                    observed,
                    complete,
                }) => {
                    token.cancelled().await;
                    observed.open();
                    complete.wait().await;
                }
                Some(ReadStep::Error(error)) => return BufResult(Err(error), buffer),
                Some(ReadStep::Data(mut bytes)) => {
                    let count = bytes.len().min(buffer.as_uninit().len());
                    for (slot, byte) in buffer.as_uninit()[..count].iter_mut().zip(&bytes[..count]) {
                        slot.write(*byte);
                    }
                    // SAFETY: exactly this prefix has just been initialized.
                    unsafe { buffer.set_len(count) };
                    if count < bytes.len() {
                        let _ = bytes.split_to(count);
                        self.steps.push_front(ReadStep::Data(bytes));
                    }
                    return BufResult(Ok(count), buffer);
                }
                None => return BufResult(Ok(0), buffer),
            }
        }
    }
}

/// Counts the reads that were submitted.
pub struct Counted(pub Reader, pub Rc<Cell<usize>>);

impl AsyncRead for Counted {
    async fn read<B: IoBufMut>(&mut self, buffer: B) -> BufResult<usize, B> {
        self.1.set(self.1.get() + 1);
        self.0.read(buffer).await
    }
}

pub enum WriteStep {
    Limit(usize),
    Error(io::Error),
    Wait(Gate),
    AfterCancel {
        token: CancellationToken,
        observed: Gate,
        complete: Gate,
    },
    /// Deliberately invalid count for contract-validation tests.
    Report(usize),
}

pub struct Writer {
    steps: VecDeque<WriteStep>,
    default_limit: usize,
    pub output: Vec<u8>,
    pub submissions: usize,
    pub pointers: Vec<usize>,
}

impl Writer {
    pub fn new(steps: impl IntoIterator<Item = WriteStep>) -> Self {
        Self {
            steps: steps.into_iter().collect(),
            default_limit: usize::MAX,
            output: Vec::new(),
            submissions: 0,
            pointers: Vec::new(),
        }
    }

    pub fn limited(width: usize) -> Self {
        let mut writer = Self::new([]);
        writer.default_limit = width;
        writer
    }

    async fn next(&mut self) -> io::Result<(usize, bool)> {
        self.submissions += 1;
        loop {
            match self.steps.pop_front() {
                Some(WriteStep::Wait(gate)) => gate.wait().await,
                Some(WriteStep::AfterCancel {
                    token,
                    observed,
                    complete,
                }) => {
                    token.cancelled().await;
                    observed.open();
                    complete.wait().await;
                }
                Some(WriteStep::Limit(count)) => return Ok((count, false)),
                Some(WriteStep::Error(error)) => return Err(error),
                Some(WriteStep::Report(count)) => return Ok((count, true)),
                None => return Ok((self.default_limit, false)),
            }
        }
    }
}

impl AsyncWrite for Writer {
    async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
        let result = match self.next().await {
            Ok((count, true)) => Ok(count),
            Ok((limit, false)) => {
                let bytes = buffer.as_init();
                self.pointers.push(bytes.as_ptr() as usize);
                let count = limit.min(bytes.len());
                self.output.extend_from_slice(&bytes[..count]);
                Ok(count)
            }
            Err(error) => Err(error),
        };
        BufResult(result, buffer)
    }

    async fn write_vectored<V: IoVectoredBuf>(&mut self, buffers: V) -> BufResult<usize, V> {
        let result = match self.next().await {
            Ok((count, true)) => Ok(count),
            Ok((mut limit, false)) => {
                let mut written = 0;
                for bytes in buffers.iter_slice() {
                    self.pointers.push(bytes.as_ptr() as usize);
                    let count = limit.min(bytes.len());
                    self.output.extend_from_slice(&bytes[..count]);
                    limit -= count;
                    written += count;
                    if limit == 0 {
                        break;
                    }
                }
                Ok(written)
            }
            Err(error) => Err(error),
        };
        BufResult(result, buffers)
    }

    async fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
    async fn shutdown(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub struct Transport {
    pub reader: Reader,
    pub writer: Writer,
}

impl IntoOwnedSplit for Transport {
    type ReadHalf = Reader;
    type WriteHalf = Writer;

    fn into_split(self) -> (Reader, Writer) {
        (self.reader, self.writer)
    }
}

pub struct ObservedWriter {
    writer: Writer,
    output: Rc<RefCell<Vec<u8>>>,
}
impl ObservedWriter {
    pub fn new() -> (Self, Rc<RefCell<Vec<u8>>>) {
        Self::limited(3)
    }

    pub fn limited(width: usize) -> (Self, Rc<RefCell<Vec<u8>>>) {
        Self::observe(Writer::limited(width))
    }

    pub fn with_steps(steps: impl IntoIterator<Item = WriteStep>) -> (Self, Rc<RefCell<Vec<u8>>>) {
        Self::observe(Writer::new(steps))
    }

    fn observe(writer: Writer) -> (Self, Rc<RefCell<Vec<u8>>>) {
        let output = Rc::new(RefCell::new(Vec::new()));
        (
            Self {
                writer,
                output: output.clone(),
            },
            output,
        )
    }
    fn record(&self) {
        let mut output = self.output.borrow_mut();
        let start = output.len();
        output.extend_from_slice(&self.writer.output[start..]);
    }
}
impl AsyncWrite for ObservedWriter {
    async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
        let result = self.writer.write(buffer).await;
        self.record();
        result
    }
    async fn write_vectored<V: IoVectoredBuf>(&mut self, buffers: V) -> BufResult<usize, V> {
        let result = self.writer.write_vectored(buffers).await;
        self.record();
        result
    }
    async fn flush(&mut self) -> io::Result<()> {
        self.writer.flush().await
    }
    async fn shutdown(&mut self) -> io::Result<()> {
        self.writer.shutdown().await
    }
}

pub fn output(bytes: &Rc<RefCell<Vec<u8>>>) -> String {
    String::from_utf8(bytes.borrow().clone()).unwrap()
}

/// Join scripted halves so that input arrives as it would from a server: nothing
/// before the first request, and no final response before its own request.
/// Without this, a scripted response is unsolicited data on an idle connection.
pub fn answering<W>(reader: Reader, writer: W) -> (AnsweringReader, RequestWriter<W>) {
    let requests = Rc::new(RefCell::new(Requests::default()));
    (
        AnsweringReader {
            reader,
            requests: requests.clone(),
            answered: 0,
        },
        RequestWriter {
            writer,
            requests,
            output: Vec::new(),
        },
    )
}

#[derive(Default)]
struct Requests {
    written: usize,
    waker: Option<Waker>,
}

pub struct AnsweringReader {
    pub reader: Reader,
    requests: Rc<RefCell<Requests>>,
    answered: usize,
}

impl AnsweringReader {
    /// Wait for the request numbered `needed`. A socket read that never completes
    /// stands in for the idle wait, so canceling it behaves as on a real transport.
    async fn request(&self, needed: usize) -> io::Result<()> {
        let idle = karmaio::net::udp::UdpSocket::bind("127.0.0.1:0").await?;
        let mut idle = std::pin::pin!(idle.recv_from(vec![0; 1]));
        poll_fn(|cx| {
            let mut requests = self.requests.borrow_mut();
            if requests.written >= needed {
                return Poll::Ready(Ok(()));
            }
            requests.waker = Some(cx.waker().clone());
            idle.as_mut().poll(cx).map(|BufResult(result, _)| result.map(drop))
        })
        .await
    }
}

impl AsyncRead for AnsweringReader {
    async fn read<B: IoBufMut>(&mut self, buffer: B) -> BufResult<usize, B> {
        let answer = matches!(
            self.reader.steps.front(),
            Some(ReadStep::Data(bytes)) if bytes.starts_with(b"HTTP/1.") && bytes.get(9) != Some(&b'1')
        );
        self.answered += usize::from(answer);
        if self.requests.borrow().written < self.answered.max(1)
            && let Err(error) = self.request(self.answered.max(1)).await
        {
            return BufResult(Err(error), buffer);
        }
        self.reader.read(buffer).await
    }
}

pub struct RequestWriter<W> {
    pub writer: W,
    requests: Rc<RefCell<Requests>>,
    output: Vec<u8>,
}

impl<W> RequestWriter<W> {
    fn record(&mut self, bytes: &[u8]) {
        self.output.extend_from_slice(bytes);
        let line_end = b" HTTP/1.1\r\n";
        let written = self
            .output
            .windows(line_end.len())
            .filter(|end| end == line_end)
            .count();
        let waker = {
            let mut requests = self.requests.borrow_mut();
            if requests.written == written {
                return;
            }
            requests.written = written;
            requests.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl<W: AsyncWrite> AsyncWrite for RequestWriter<W> {
    async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
        let BufResult(result, buffer) = self.writer.write(buffer).await;
        if let Ok(count) = &result {
            self.record(&buffer.as_init()[..*count]);
        }
        BufResult(result, buffer)
    }

    async fn write_vectored<V: IoVectoredBuf>(&mut self, buffers: V) -> BufResult<usize, V> {
        let BufResult(result, buffers) = self.writer.write_vectored(buffers).await;
        if let Ok(count) = &result {
            let written: Vec<u8> = buffers.iter_slice().flatten().copied().take(*count).collect();
            self.record(&written);
        }
        BufResult(result, buffers)
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.writer.flush().await
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        self.writer.shutdown().await
    }
}
