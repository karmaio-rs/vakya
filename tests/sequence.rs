//! What a server connection does while a step of an exchange has to wait.
#![cfg(all(feature = "http1", feature = "server"))]
mod support;

use bytes::Bytes;
use karmaio::{
    buf::{BufResult, IoBuf, IoBufMut, IoVectoredBuf},
    io::{AsyncRead, AsyncWrite},
    net::tcp::{TcpListener, TcpStream},
};
use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    convert::Infallible,
    io,
    net::SocketAddr,
    pin::pin,
    rc::Rc,
    task::Poll,
    time::Duration,
};
use support::{
    future::{pair, poll},
    transport::{Gate, ObservedWriter, ReadStep, Reader, WriteStep, Writer},
};
use vakya::{
    HeaderMap, Request, Response,
    body::{Body, BodyExt, Empty, Frame, Full, Incoming},
    error::{Error, ErrorDetail, ErrorKind, TimeoutPhase},
    server::conn::http1::Builder,
    service::service_fn,
};

const REQUEST: &[u8] = b"GET / HTTP/1.1\r\nHost: test\r\n\r\n";

fn requests(count: usize) -> Reader {
    Reader::new([ReadStep::Data(REQUEST.repeat(count).into())])
}

/// A connected pair of sockets.
async fn sockets() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap())
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let (client, server) = pair(TcpStream::connect(address), listener.accept()).await;
    (client.unwrap(), server.unwrap().0)
}

#[test]
fn an_interrupted_or_partial_write_continues_where_it_stopped() {
    let interrupted = || WriteStep::Error(io::ErrorKind::Interrupted.into());
    karmaio::Runtime::new().unwrap().block_on(async {
        // One is copied behind its head, and the other is written from where it is.
        for length in [100, 5000] {
            let content = Bytes::from((0..length).map(|index| index as u8).collect::<Vec<_>>());
            let service =
                service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(Full::new(content.clone()))));
            let (writer, output) = ObservedWriter::with_steps([
                interrupted(),
                WriteStep::Limit(7),
                interrupted(),
                WriteStep::Limit(90),
                interrupted(),
            ]);
            Builder::new()
                .auto_date(false)
                .serve_connection((requests(1), writer), service)
                .run()
                .await
                .unwrap();
            let mut expected = format!("HTTP/1.1 200 OK\r\ncontent-length: {length}\r\n\r\n").into_bytes();
            expected.extend_from_slice(&content);
            assert_eq!(*output.borrow(), expected, "{length}");
        }
    });
}

/// A buffering transport whose first flushes are interrupted.
struct Buffering {
    writer: ObservedWriter,
    interruptions: usize,
}

impl AsyncWrite for Buffering {
    async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
        self.writer.write(buffer).await
    }

    async fn write_vectored<V: IoVectoredBuf>(&mut self, buffers: V) -> BufResult<usize, V> {
        self.writer.write_vectored(buffers).await
    }

    async fn flush(&mut self) -> io::Result<()> {
        match self.interruptions.checked_sub(1) {
            Some(left) => {
                self.interruptions = left;
                Err(io::ErrorKind::Interrupted.into())
            }
            None => Ok(()),
        }
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn an_interrupted_flush_does_not_send_the_response_again() {
    karmaio::Runtime::new().unwrap().block_on(async {
        // One is copied behind its head, and the other is written from where it is.
        for length in [100, 5000] {
            let content = Bytes::from(vec![b'x'; length]);
            let service =
                service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(Full::new(content.clone()))));
            let (writer, output) = ObservedWriter::limited(usize::MAX);
            let writer = Buffering {
                writer,
                interruptions: 2,
            };
            Builder::new()
                .auto_date(false)
                .serve_connection((requests(1), writer), service)
                .run()
                .await
                .unwrap();
            let mut expected = format!("HTTP/1.1 200 OK\r\ncontent-length: {length}\r\n\r\n").into_bytes();
            expected.extend_from_slice(&content);
            assert_eq!(*output.borrow(), expected, "{length}");
        }
    });
}

#[test]
fn the_next_frame_is_produced_while_the_last_one_is_written() {
    /// Counts how often it was asked for a frame. It has five.
    struct Frames<'a>(&'a Cell<usize>);

    impl Body for Frames<'_> {
        type Data = Bytes;
        type Error = Infallible;

        async fn next_frame(&mut self) -> Result<Option<Frame<Bytes>>, Infallible> {
            self.0.set(self.0.get() + 1);
            Ok((self.0.get() <= 5).then(|| Frame::data(Bytes::from_static(b"data"))))
        }
    }

    karmaio::Runtime::new().unwrap().block_on(async {
        let asked = Cell::new(0);
        let asked = &asked;
        let service = service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(Frames(asked))));
        let written = Gate::default();
        let writer = Writer::new([WriteStep::Wait(written.clone())]);
        let mut run = pin!(Builder::new().serve_connection((requests(1), writer), service).run());

        // The second one waits, and there is no room for a third.
        assert!(poll(run.as_mut()).is_pending());
        assert_eq!(asked.get(), 2);
        written.open();
        run.await.unwrap();
        assert_eq!(asked.get(), 6);
    });
}

/// Records every write, and marks where output was flushed.
struct Writes(Rc<RefCell<Vec<String>>>);

impl AsyncWrite for Writes {
    async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
        let text = String::from_utf8(buffer.as_init().to_vec()).unwrap();
        self.0.borrow_mut().push(text);
        BufResult(Ok(buffer.as_init().len()), buffer)
    }

    async fn write_vectored<V: IoVectoredBuf>(&mut self, buffers: V) -> BufResult<usize, V> {
        let text = String::from_utf8(buffers.iter_slice().flatten().copied().collect()).unwrap();
        let count = text.len();
        self.0.borrow_mut().push(text);
        BufResult(Ok(count), buffers)
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.0.borrow_mut().last_mut().unwrap().push('|');
        Ok(())
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Yields its frames, and tells beforehand which data is the last. It then ends,
/// or waits forever.
struct Script {
    frames: VecDeque<Frame<Bytes>>,
    waits: bool,
}

impl Body for Script {
    type Data = Bytes;
    type Error = Infallible;

    async fn next_frame(&mut self) -> Result<Option<Frame<Bytes>>, Infallible> {
        if self.frames.is_empty() && self.waits {
            std::future::pending::<()>().await;
        }
        Ok(self.frames.pop_front())
    }

    fn is_end_stream(&self) -> bool {
        !self.waits && self.frames.iter().all(|frame| frame.data_ref().is_none())
    }
}

#[test]
fn frames_leave_with_their_head_and_their_end_as_soon_as_they_can() {
    const HEAD: &str = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n";
    let data = |length| Frame::data(Bytes::from(vec![b'.'; length]));
    let large = ".".repeat(5000);
    for (frames, waits, expected, fails) in [
        (
            vec![data(3)],
            false,
            vec![format!("{HEAD}3\r\n...\r\n0\r\n\r\n|")],
            false,
        ),
        // Too large to be copied, and still one write.
        (
            vec![data(5000)],
            false,
            vec![format!("{HEAD}1388\r\n{large}\r\n0\r\n\r\n|")],
            false,
        ),
        // The second frame is ready while the first is on its way.
        (
            vec![data(5000), data(3)],
            false,
            vec![
                format!("{HEAD}1388\r\n{large}\r\n"),
                "3\r\n...\r\n0\r\n\r\n|".to_owned(),
            ],
            false,
        ),
        // Nothing follows for now, so nothing is held back.
        (vec![], true, vec![format!("{HEAD}|")], false),
        (vec![data(3)], true, vec![format!("{HEAD}3\r\n...\r\n|")], false),
        // It goes on after what it called its end.
        (vec![data(3), Frame::trailers(HeaderMap::new())], false, vec![], true),
    ] {
        let writes = Rc::new(RefCell::new(Vec::new()));
        let body = Cell::new(Some(Script {
            frames: frames.into(),
            waits,
        }));
        karmaio::Runtime::new().unwrap().block_on(async {
            let service =
                service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(body.take().unwrap())));
            let reader = Reader::new([ReadStep::Data(REQUEST.into()), ReadStep::Wait(Gate::default())]);
            let mut builder = Builder::new();
            builder.auto_date(false);
            let mut run = pin!(
                builder
                    .serve_connection((reader, Writes(writes.clone())), service)
                    .run()
            );
            match poll(run.as_mut()) {
                Poll::Ready(result) => {
                    assert!(fails);
                    assert_eq!(result.unwrap_err().kind(), ErrorKind::LocalMessage);
                }
                Poll::Pending => {
                    assert!(!fails);
                    assert_eq!(*writes.borrow(), expected);
                }
            }
        });
    }
}

#[test]
fn a_payload_comes_back_after_an_abort_in_the_middle_of_its_write() {
    /// One large frame, which counts how often it comes back.
    struct Lent<'a>(Option<Bytes>, &'a Cell<usize>);

    impl Body for Lent<'_> {
        type Data = Bytes;
        type Error = Infallible;

        async fn next_frame(&mut self) -> Result<Option<Frame<Bytes>>, Infallible> {
            Ok(self.0.take().map(Frame::data))
        }

        fn recycle(&mut self, data: Bytes) {
            assert_eq!(data.len(), 5000);
            self.1.set(self.1.get() + 1);
        }
    }

    karmaio::Runtime::new().unwrap().block_on(async {
        // The write that is in flight can still transfer some of it, or all.
        for count in [10, usize::MAX] {
            let recycled = Cell::new(0);
            let recycled = &recycled;
            let service = service_fn(async |_: Request<Incoming>| {
                Ok::<_, Infallible>(Response::new(Lent(Some(vec![b'x'; 5000].into()), recycled)))
            });
            let settled = Gate::default();
            let writer = Writer::new([WriteStep::Wait(settled.clone()), WriteStep::Limit(count)]);
            let connection = Builder::new().serve_connection((requests(1), writer), service);
            let control = connection.control();
            let mut run = pin!(connection.run());
            assert!(poll(run.as_mut()).is_pending());
            control.abort();
            assert!(poll(run.as_mut()).is_pending(), "the write has not settled");
            assert_eq!(recycled.get(), 0);
            settled.open();
            assert_eq!(run.await.unwrap_err().kind(), ErrorKind::Canceled);
            assert_eq!(recycled.get(), 1, "{count}");
        }
    });
}

#[test]
fn a_request_that_has_arrived_waits_until_the_last_response_is_written() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let calls = Cell::new(0);
        let service = service_fn(async |_: Request<Incoming>| {
            calls.set(calls.get() + 1);
            Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"done"))))
        });
        let written = Gate::default();
        let writer = Writer::new([WriteStep::Wait(written.clone())]);
        let mut run = pin!(Builder::new().serve_connection((requests(2), writer), service).run());

        // Something else can wake the connection meanwhile.
        for _ in 0..3 {
            assert!(poll(run.as_mut()).is_pending());
            assert_eq!(calls.get(), 1);
        }
        written.open();
        run.await.unwrap();
        assert_eq!(calls.get(), 2);
    });
}

#[test]
fn requests_that_never_pause_leave_time_for_other_tasks() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let calls = Cell::new(0);
        let service = service_fn(async |_: Request<Incoming>| {
            calls.set(calls.get() + 1);
            Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"done"))))
        });
        let mut run = pin!(
            Builder::new()
                .serve_connection((requests(200), Writer::new([])), service)
                .run()
        );
        // Nothing here ever waits, so only the connection itself can stop.
        assert!(poll(run.as_mut()).is_pending());
        assert!((1..50).contains(&calls.get()), "{} in one poll", calls.get());
        run.await.unwrap();
        assert_eq!(calls.get(), 200);
    });
}

/// Input that is malformed, always there, and never ends.
struct Flood<'a>(&'a Cell<usize>);

impl AsyncRead for Flood<'_> {
    async fn read<B: IoBufMut>(&mut self, mut buffer: B) -> BufResult<usize, B> {
        self.0.set(self.0.get() + 1);
        assert!(self.0.get() < 100, "one poll of the connection never ends");
        let space = buffer.as_uninit();
        let length = space.len();
        for (slot, byte) in space.iter_mut().zip(b"BAD\r\n\r\n".iter().cycle()) {
            slot.write(*byte);
        }
        // SAFETY: all of the space has just been initialized.
        unsafe { buffer.set_len(length) };
        BufResult(Ok(length), buffer)
    }
}

#[test]
fn a_flood_after_the_last_response_ends_in_time_and_leaves_time_for_others() {
    // The transport has to live as long as the runtime.
    let reads: &'static Cell<usize> = Box::leak(Box::default());
    karmaio::Runtime::new().unwrap().block_on(async {
        let service = service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(Empty::new())));
        let (writer, output) = ObservedWriter::limited(usize::MAX);
        let run = Builder::new().serve_connection((Flood(reads), writer), service).run();
        let mut run = pin!(run);
        let result = karmaio::time::timeout(Duration::from_secs(5), async {
            loop {
                reads.set(0);
                match poll(run.as_mut()) {
                    Poll::Ready(result) => return result,
                    Poll::Pending => karmaio::time::sleep(Duration::from_millis(10)).await,
                }
            }
        })
        .await
        .expect("the connection outlived its last response by too much");
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidMessage);
        assert!(output.borrow().starts_with(b"HTTP/1.1 400 "));
    });
}

#[test]
fn a_request_body_that_stops_arriving_times_out() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (mut client, server) = sockets().await;
        let seen = RefCell::new(None);
        let service = service_fn(async |request: Request<Incoming>| {
            let collected = request.into_body().collect(1024).await;
            *seen.borrow_mut() = collected.err().map(|error| error.to_string());
            Ok::<_, Infallible>(Response::new(Full::new(Bytes::new())))
        });
        let mut builder = Builder::new();
        builder.body_progress_timeout(Some(Duration::from_millis(20)));
        let run = builder.serve_connection(server, service).run();

        let request = b"POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 10\r\n\r\nhalf".to_vec();
        let (sent, served) = karmaio::time::timeout(Duration::from_secs(5), pair(client.write(request), run))
            .await
            .expect("the body times out");
        sent.0.unwrap();
        let error: Error = served.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Timeout);
        assert_eq!(error.detail(), Some(ErrorDetail::Timeout(TimeoutPhase::BodyProgress)));
    });
}

#[test]
fn an_abort_cancels_a_shutdown_that_does_not_finish() {
    /// Its shutdown waits for a peer that never sends anything, as that of a TLS
    /// stream can.
    struct Stuck(TcpStream);

    impl AsyncWrite for Stuck {
        async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
            self.0.write(buffer).await
        }

        async fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }

        async fn shutdown(&mut self) -> io::Result<()> {
            self.0.read(vec![0; 1]).await.0.map(drop)
        }
    }

    karmaio::Runtime::new().unwrap().block_on(async {
        let (_client, server) = sockets().await;
        let service = service_fn(async |_: Request<Incoming>| {
            Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"done"))))
        });
        let connection = Builder::new().serve_connection((requests(1), Stuck(server)), service);
        let control = connection.control();
        let abort = async {
            karmaio::time::sleep(Duration::from_millis(20)).await;
            control.abort();
        };
        let (_, served) = karmaio::time::timeout(Duration::from_secs(5), pair(abort, connection.run()))
            .await
            .expect("the shutdown is cancelled");
        assert_eq!(served.unwrap_err().kind(), ErrorKind::Canceled);
    });
}
