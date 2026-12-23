//! What a client connection does while a step of an exchange has to wait.
#![cfg(all(feature = "http1", feature = "client"))]
mod support;

use bytes::Bytes;
use karmaio::{
    buf::{BufResult, IoBuf, IoVectoredBuf},
    io::{AsyncRead, AsyncWrite, AsyncWriteExt},
    net::tcp::{TcpListener, TcpStream},
    time::timeout,
};
use std::{
    cell::Cell,
    convert::Infallible,
    future::Future,
    io,
    net::SocketAddr,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Wake, Waker},
    time::Duration,
};
use support::{
    future::{pair, poll},
    transport::{Gate, ReadStep, Reader, WriteStep, Writer, answering},
};
use vakya::{
    Request,
    body::{Body, BodyExt, Empty, Frame, Full},
    client::{CloseReason, ExchangeOutcome, conn::http1::Builder},
    connection::ConnectionOutcome,
    error::ErrorKind,
};

/// Longer than anything here takes unless it hangs.
const PATIENCE: Duration = Duration::from_secs(5);

fn request<B>(body: B) -> Request<B> {
    Request::builder()
        .method("POST")
        .uri("/upload")
        .header("host", "test")
        .body(body)
        .unwrap()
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

/// More than the buffers of two sockets hold, so that writing it gets stuck when
/// nobody reads.
fn endless() -> Full<Bytes> {
    Full::new(vec![b'x'; 64 << 20].into())
}

/// Has as many frames as it is told, which are all ready, and counts them.
struct Frames<'a> {
    left: usize,
    asked: &'a Cell<usize>,
}

impl Body for Frames<'_> {
    type Data = Bytes;
    type Error = Infallible;

    async fn next_frame(&mut self) -> Result<Option<Frame<Bytes>>, Infallible> {
        self.asked.set(self.asked.get() + 1);
        let Some(left) = self.left.checked_sub(1) else {
            return Ok(None);
        };
        self.left = left;
        Ok(Some(Frame::data(Bytes::from_static(b"data"))))
    }
}

#[test]
fn the_next_frame_is_produced_while_the_last_one_is_written() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let asked = Cell::new(0);
        let written = Gate::default();
        let (sender, driver) = Builder::new().handshake(answering(
            Reader::new([ReadStep::Data(Bytes::from_static(
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
            ))]),
            Writer::new([WriteStep::Wait(written.clone())]),
        ));
        let body = Frames { left: 5, asked: &asked };
        let pending = sender.start_request(request(body)).await.unwrap();
        let mut driver = pin!(driver.run());

        // The second one waits, and there is no room for a third.
        assert!(poll(driver.as_mut()).is_pending());
        assert_eq!(asked.get(), 2);
        written.open();
        drop(sender);
        let (driven, response) = pair(driver, pending.response()).await;
        driven.unwrap();
        response.unwrap();
        assert_eq!(asked.get(), 6);
    });
}

#[test]
fn an_upload_that_never_pauses_leaves_time_for_other_tasks() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let asked = Cell::new(0);
        let (sender, driver) =
            Builder::new().handshake((Reader::new([ReadStep::Wait(Gate::default())]), Writer::new([])));
        let body = Frames {
            left: 1000,
            asked: &asked,
        };
        let _pending = sender.start_request(request(body)).await.unwrap();
        let mut driver = pin!(driver.run());
        // Nothing here ever waits, so only the connection itself can stop.
        assert!(poll(driver.as_mut()).is_pending());
        assert!((1..100).contains(&asked.get()), "{} in one poll", asked.get());
    });
}

#[test]
fn an_application_that_gives_up_wakes_a_connection_that_has_just_started() {
    struct Flag(AtomicBool);
    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }

    karmaio::Runtime::new().unwrap().block_on(async {
        let written = Gate::default();
        let (sender, driver) = Builder::new().handshake(answering(
            Reader::new([]),
            Writer::new([WriteStep::Wait(written.clone())]),
        ));
        let pending = sender.start_request(request(Empty::new())).await.unwrap();
        let mut driver = pin!(driver.run());
        let woken = Arc::new(Flag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&woken));
        assert!(driver.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
        assert!(!woken.0.load(Ordering::Acquire));
        // The head is still being written.
        drop(pending);
        assert!(woken.0.load(Ordering::Acquire));
        assert!(poll(driver.as_mut()).is_pending(), "the write has not settled");
        written.open();
        assert_eq!(driver.await.unwrap_err().kind(), ErrorKind::Canceled);
    });
}

#[test]
fn an_aborted_upload_that_is_stuck_still_gets_its_response() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (client, mut server) = sockets().await;
        let (sender, driver) = Builder::new().handshake(client);
        let mut pending = sender.start_request(request(endless())).await.unwrap();
        let completion = pending.take_completion().unwrap();
        let control = pending.control();
        let application = async {
            karmaio::time::sleep(Duration::from_millis(20)).await;
            control.abort();
            // The driver learns of the abort before the peer answers.
            karmaio::time::sleep(Duration::from_millis(20)).await;
            server
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\n\r\nbusy".to_vec())
                .await
                .unwrap();
            let response = pending.response().await.unwrap();
            assert_eq!(response.status(), 503);
            assert_eq!(response.into_body().collect(4).await.unwrap().as_ref(), b"busy");
        };
        let (driven, ()) = timeout(PATIENCE, pair(driver.run(), application))
            .await
            .expect("the write is cancelled");
        assert!(matches!(driven.unwrap(), ConnectionOutcome::Closed));
        assert_eq!(
            completion.await.unwrap(),
            ExchangeOutcome::Closed(CloseReason::UploadAbort)
        );
    });
}

/// Takes a part of the first write. The next one waits until it is cancelled, on a
/// socket whose peer never sends anything.
struct Clogged(TcpStream, Cell<usize>);

impl AsyncWrite for Clogged {
    async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
        let length = buffer.as_init().len();
        BufResult(self.accept(length).await, buffer)
    }

    async fn write_vectored<V: IoVectoredBuf>(&mut self, buffers: V) -> BufResult<usize, V> {
        let length = buffers.iter_slice().map(<[u8]>::len).sum();
        BufResult(self.accept(length).await, buffers)
    }

    async fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Clogged {
    async fn accept(&mut self, length: usize) -> io::Result<usize> {
        match self.1.replace(1) {
            0 => Ok(length.min(64)),
            _ => self.0.read(vec![0; 1]).await.0,
        }
    }
}

#[test]
fn dropping_a_response_ends_an_upload_that_is_stuck() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (client, _server) = sockets().await;
        let (sender, driver) = Builder::new().handshake(answering(
            Reader::new([ReadStep::Data(Bytes::from_static(
                b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\npart",
            ))]),
            Clogged(client, Cell::new(0)),
        ));
        let mut pending = sender.start_request(request(endless())).await.unwrap();
        let completion = pending.take_completion().unwrap();
        let application = async { drop(pending.response().await.unwrap()) };
        let (driven, ()) = timeout(PATIENCE, pair(driver.run(), application))
            .await
            .expect("the write is cancelled");
        // Cancelling its own write is no failure of the connection.
        assert!(matches!(driven.unwrap(), ConnectionOutcome::Closed));
        assert_eq!(
            completion.await.unwrap(),
            ExchangeOutcome::Closed(CloseReason::BodyAbandonment)
        );
    });
}

/// Takes one write, and then behaves like a socket whose peer has gone.
struct Gone(Cell<usize>);

impl Gone {
    fn accept(&self, length: usize) -> io::Result<usize> {
        self.0.set(self.0.get() + 1);
        match self.0.get() {
            1 => Ok(length.min(64)),
            _ => Err(io::ErrorKind::BrokenPipe.into()),
        }
    }
}

impl AsyncWrite for Gone {
    async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
        BufResult(self.accept(buffer.as_init().len()), buffer)
    }

    async fn write_vectored<V: IoVectoredBuf>(&mut self, buffers: V) -> BufResult<usize, V> {
        BufResult(self.accept(buffers.iter_slice().map(<[u8]>::len).sum()), buffers)
    }

    async fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        Err(io::ErrorKind::ConnectionReset.into())
    }
}

#[test]
fn a_response_may_arrive_a_little_after_the_peer_closed_its_side() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let arrived = Gate::default();
        let (sender, driver) = Builder::new().handshake((
            Reader::new([
                ReadStep::Wait(arrived.clone()),
                ReadStep::Data(Bytes::from_static(
                    b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 4\r\n\r\nnope",
                )),
            ]),
            Gone(Cell::new(0)),
        ));
        let mut pending = sender
            .start_request(request(Full::new(Bytes::from(vec![b'x'; 5000]))))
            .await
            .unwrap();
        let completion = pending.take_completion().unwrap();
        let application = async {
            karmaio::time::sleep(Duration::from_millis(30)).await;
            arrived.open();
            let response = pending.response().await.unwrap();
            assert_eq!(response.status(), 413);
            assert_eq!(response.into_body().collect(4).await.unwrap().as_ref(), b"nope");
        };
        let (driven, ()) = timeout(PATIENCE, pair(driver.run(), application)).await.unwrap();
        // There is nothing left to shut down either, which is no failure.
        assert!(matches!(driven.unwrap(), ConnectionOutcome::Closed));
        assert_eq!(
            completion.await.unwrap(),
            ExchangeOutcome::Closed(CloseReason::UploadRejected)
        );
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
        let (reader, _peer) = sockets().await;
        let (writer, _other_peer) = sockets().await;
        let (sender, driver) = Builder::new().handshake::<_, Empty>((reader, Stuck(writer)));
        // Without a sender the connection has nothing left to do.
        drop(sender);
        let control = driver.control();
        let abort = async {
            karmaio::time::sleep(Duration::from_millis(20)).await;
            control.abort();
        };
        let (_, driven) = timeout(PATIENCE, pair(abort, driver.run()))
            .await
            .expect("the shutdown is cancelled");
        assert_eq!(driven.unwrap_err().kind(), ErrorKind::Canceled);
    });
}
