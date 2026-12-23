//! How a client receives the pieces of a response body while the application works
//! on the ones before.
#![cfg(all(feature = "http1", feature = "client"))]
mod support;

use bytes::Bytes;
use karmaio::{
    io::{AsyncRead, AsyncWriteExt},
    net::tcp::{TcpListener, TcpStream},
};
use std::{
    cell::Cell,
    future::Future,
    io,
    pin::{Pin, pin},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};
use support::{
    future::{pair, poll},
    transport::{Counted, Gate, ReadStep, Reader, Writer, answering},
};
use vakya::{
    Request,
    body::{Body, BodyExt, Empty, Incoming},
    client::conn::http1::Builder,
    error::{ErrorDetail, ErrorKind, TimeoutPhase},
};

const HEAD: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 12\r\n\r\n";

fn data(bytes: &'static [u8]) -> ReadStep {
    ReadStep::Data(Bytes::from_static(bytes))
}

fn request() -> Request<Empty> {
    Request::builder()
        .uri("/")
        .header("host", "test")
        .body(Empty::new())
        .unwrap()
}

struct Woken(AtomicUsize);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// Runs a connection by hand, and counts its receives and wake-ups.
struct Driven<F> {
    connection: Pin<Box<F>>,
    woken: Arc<Woken>,
    receives: Rc<Cell<usize>>,
}

impl<F: Future> Driven<F> {
    fn poll(&mut self) -> Poll<F::Output> {
        self.woken.0.store(0, Ordering::Relaxed);
        let waker = Waker::from(Arc::clone(&self.woken));
        self.connection.as_mut().poll(&mut Context::from_waker(&waker))
    }

    /// Polls it for as long as it was woken.
    fn settle(&mut self) {
        assert!(self.poll().is_pending());
        while self.woken.0.load(Ordering::Relaxed) > 0 {
            assert!(self.poll().is_pending());
        }
    }

    fn wakeups(&self) -> usize {
        self.woken.0.load(Ordering::Relaxed)
    }
}

/// Sends a request to a peer that follows `steps`, and returns the connection with
/// the body of the response.
macro_rules! respond {
    ($builder:expr, $steps:expr) => {{
        let receives = Rc::new(Cell::new(0));
        let sent = Gate::default();
        let steps = std::iter::once(ReadStep::Wait(sent.clone())).chain($steps);
        let reader = Counted(Reader::new(steps), Rc::clone(&receives));
        let (sender, connection) = $builder.handshake((reader, Writer::new([])));
        let mut response = Box::pin(sender.start_request(request()).await.unwrap().response());
        let mut driven = Driven {
            connection: Box::pin(connection.run()),
            woken: Arc::new(Woken(AtomicUsize::new(0))),
            receives,
        };
        driven.settle();
        sent.open();
        driven.settle();
        let Poll::Ready(response) = poll(response.as_mut()) else {
            panic!("the head has arrived");
        };
        (sender, driven, response.unwrap().into_body())
    }};
}

fn next(body: &mut Incoming) -> Poll<Result<Bytes, vakya::Error>> {
    poll(pin!(body.next_frame())).map(|frame| frame.map(|frame| frame.unwrap().into_data().unwrap()))
}

#[track_caller]
fn assert_next(body: &mut Incoming, expected: &[u8]) {
    match next(body) {
        Poll::Ready(Ok(piece)) => assert_eq!(piece, expected),
        other => panic!("{other:?} instead of {expected:?}"),
    }
}

#[test]
fn one_piece_is_received_ahead_once_the_application_reads_in_pieces() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let steps = [data(HEAD), data(b"one "), data(b"two "), data(b"tri ")];
        let (_sender, mut driven, mut body) = respond!(Builder::new(), steps);
        // It may never want the body, or want it whole.
        let head = driven.receives.get();
        driven.settle();
        assert_eq!(driven.receives.get(), head);

        assert!(next(&mut body).is_pending());
        driven.settle();
        assert_eq!(driven.receives.get(), head + 2, "the first piece and the one after it");
        // The second waits for the application, so the third is not asked for.
        driven.settle();
        assert_eq!(driven.receives.get(), head + 2);

        assert_next(&mut body, b"one ");
        assert!(next(&mut body).is_pending());
        driven.settle();
        assert_eq!(driven.receives.get(), head + 3);
        assert_next(&mut body, b"two ");
    });
}

#[test]
fn an_application_that_goes_on_does_not_wake_a_connection_that_waits_for_the_peer() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let arrived = Gate::default();
        let steps = [
            data(HEAD),
            data(b"one "),
            ReadStep::Wait(arrived.clone()),
            data(b"two "),
            ReadStep::Wait(Gate::default()),
        ];
        let (_sender, mut driven, mut body) = respond!(Builder::new(), steps);
        assert!(next(&mut body).is_pending());
        driven.settle();

        assert_next(&mut body, b"one ");
        assert!(next(&mut body).is_pending());
        assert_eq!(driven.wakeups(), 0);
        arrived.open();
        assert_eq!(driven.wakeups(), 1);
        driven.settle();
        assert_next(&mut body, b"two ");
        assert_eq!(driven.wakeups(), 0);

        // It still has to hear that nobody wants the rest.
        drop(body);
        assert_eq!(driven.wakeups(), 1);
    });
}

#[test]
fn a_piece_that_arrived_goes_before_the_failure_that_followed_it() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for taken in [false, true] {
            let failed = Gate::default();
            let steps = [
                data(HEAD),
                data(b"one "),
                ReadStep::Wait(failed.clone()),
                ReadStep::Error(io::ErrorKind::ConnectionReset.into()),
            ];
            let (_sender, mut driven, mut body) = respond!(Builder::new(), steps);
            assert!(next(&mut body).is_pending());
            driven.settle();
            if taken {
                assert_next(&mut body, b"one ");
            }
            failed.open();
            let ended = driven.poll();
            assert_eq!(ended.is_ready(), taken, "it ends once nothing is left to take");
            if !taken {
                assert_next(&mut body, b"one ");
                assert_eq!(driven.wakeups(), 1);
                assert!(driven.poll().is_ready());
            }
            let Poll::Ready(Err(error)) = next(&mut body) else {
                panic!("the body is not complete");
            };
            assert_eq!(error.kind(), ErrorKind::Io);
        }
    });
}

#[test]
fn a_peer_that_closes_early_is_noticed_after_the_last_piece() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (_sender, mut driven, mut body) = respond!(Builder::new(), [data(HEAD), data(b"one ")]);
        assert!(next(&mut body).is_pending());
        driven.settle();
        assert_next(&mut body, b"one ");
        assert!(next(&mut body).is_pending());
        assert!(matches!(driven.poll(), Poll::Ready(Err(_))));
        assert!(matches!(next(&mut body), Poll::Ready(Err(_))));
    });
}

#[test]
fn only_an_application_that_waits_can_run_out_of_time() {
    const LIMIT: Duration = Duration::from_millis(30);

    karmaio::Runtime::new().unwrap().block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (client, server) = pair(TcpStream::connect(address), listener.accept()).await;
        let mut server = server.unwrap().0;
        let mut builder = Builder::new();
        builder.body_progress_timeout(Some(LIMIT));
        let (sender, connection) = builder.handshake(client.unwrap());
        let application = async {
            let pending = sender.start_request(request()).await.unwrap();
            assert!(server.read(vec![0; 256]).await.0.unwrap() > 0);
            server.write_all([HEAD, b"one "].concat()).await.unwrap();
            let mut body = pending.response().await.unwrap().into_body();
            assert_eq!(body.next_frame().await.unwrap().unwrap().into_data().unwrap(), "one ");
            // The peer is silent all the while, but nobody waits for it.
            karmaio::time::sleep(LIMIT * 3).await;
            let started = std::time::Instant::now();
            let error = body.next_frame().await.unwrap_err();
            assert_eq!(error.detail(), Some(ErrorDetail::Timeout(TimeoutPhase::BodyProgress)));
            assert!(started.elapsed() >= LIMIT, "it got {:?}", started.elapsed());
        };
        let both = pair(connection.run(), application);
        let (driven, ()) = karmaio::time::timeout(Duration::from_secs(5), both).await.unwrap();
        assert_eq!(driven.unwrap_err().kind(), ErrorKind::Timeout);
    });
}

#[test]
fn a_body_can_still_be_collected_after_its_first_pieces() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let steps = [data(HEAD), data(b"one "), data(b"tw"), data(b"o tr"), data(b"i ")];
        let (sender, connection) = Builder::new().handshake(answering(Reader::new(steps), Writer::new([])));
        let application = async {
            let mut body = sender.send_request(request()).await.unwrap().into_body();
            assert_eq!(body.next_frame().await.unwrap().unwrap().into_data().unwrap(), "one ");
            assert_eq!(body.collect(64).await.unwrap().bytes(), "two tri ");
            drop(sender);
        };
        let (driven, ()) = pair(connection.run(), application).await;
        driven.unwrap();
    });
}
