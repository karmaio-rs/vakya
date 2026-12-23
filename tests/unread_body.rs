//! What a server does with a request body that its service does not read, and
//! with a client that does not wait for its response.
#![cfg(all(feature = "http1", feature = "server"))]
mod support;

use bytes::Bytes;
use karmaio::{
    io::{AsyncRead, AsyncWriteExt},
    net::tcp::{TcpListener, TcpStream},
};
use std::{
    cell::Cell,
    convert::Infallible,
    future::Future,
    net::Shutdown,
    pin::pin,
    rc::Rc,
    time::{Duration, Instant},
};
use support::future::{pair, poll};
use support::transport::{Counted, Gate, ReadStep, Reader, WriteStep, Writer};
use vakya::{
    Request, Response,
    body::{Body, BodyExt, Full, Incoming},
    connection::ConnectionOutcome,
    error::{Error, ErrorKind},
    server::{HttpService, conn::http1::Builder},
    service::service_fn,
};

const NEXT: &str = "GET /next HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n";

fn post(fields: &str) -> String {
    format!("POST / HTTP/1.1\r\nHost: test\r\n{fields}\r\n\r\n")
}

/// Serves one TCP connection while `client` uses its other end.
async fn serve<S, F, T>(builder: &Builder, service: S, client: impl FnOnce(TcpStream) -> F) -> (Result<(), Error>, T)
where
    S: HttpService,
    S::Error: Into<Box<dyn std::error::Error>>,
    <S::ResBody as Body>::Error: std::error::Error + 'static,
    F: Future<Output = T>,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (connected, accepted) = pair(TcpStream::connect(listener.local_addr().unwrap()), listener.accept()).await;
    let connection = builder.serve_connection(accepted.unwrap().0, service);
    let run = async {
        connection.run().await.map(|outcome| {
            assert!(matches!(outcome, ConnectionOutcome::Closed));
        })
    };
    karmaio::time::timeout(Duration::from_secs(5), pair(run, client(connected.unwrap())))
        .await
        .expect("the exchange hangs")
}

async fn write(stream: &mut TcpStream, bytes: impl Into<Vec<u8>>) {
    stream.write_all(bytes.into()).await.into_parts().0.unwrap();
}

/// Reads until `count` responses have arrived, or the server closes.
async fn responses(stream: &mut TcpStream, count: usize) -> String {
    let mut received = String::new();
    while received.matches("\r\n\r\ndone").count() < count {
        let (result, buffer) = stream.read(Vec::with_capacity(4096)).await.into_parts();
        if result.unwrap() == 0 {
            break;
        }
        received += std::str::from_utf8(&buffer).unwrap();
    }
    received
}

fn done() -> Response<Full<Bytes>> {
    Response::new(Full::new(Bytes::from_static(b"done")))
}

#[test]
fn a_body_that_is_not_read_costs_the_connection_only_above_the_limit() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let long = "x".repeat(101);
        // What follows the head once the response has arrived, and whether the
        // connection survives.
        for (fields, rest, survives) in [
            ("Content-Length: 100", &long[..100], true),
            ("Content-Length: 101", &long[..101], false),
            ("Transfer-Encoding: chunked", "4\r\nbody\r\n0\r\nX: 1\r\n\r\n", true),
            ("Transfer-Encoding: chunked", "zz\r\n", false),
            ("Expect: 100-continue\r\nContent-Length: 4", "", false),
        ] {
            let calls = Cell::new(0);
            let service = service_fn(async |request: Request<Incoming>| {
                calls.set(calls.get() + 1);
                assert_eq!(request.uri().path(), if calls.get() == 1 { "/" } else { "/next" });
                Ok::<_, Infallible>(done())
            });
            let (result, received) = serve(Builder::new().unread_body_limit(100), service, async |mut stream| {
                write(&mut stream, post(fields)).await;
                let mut received = responses(&mut stream, 1).await;
                write(&mut stream, format!("{rest}{NEXT}")).await;
                received += &responses(&mut stream, 1).await;
                received
            })
            .await;
            result.unwrap();
            assert_eq!(calls.get(), if survives { 2 } else { 1 }, "{fields:?}");
            assert_eq!(received.matches("200 OK").count(), calls.get(), "{fields:?}");
            assert!(!received.contains("100 Continue"));
        }
    });
}

#[test]
fn a_client_that_stops_sending_an_unwanted_body_is_not_waited_for() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let service = service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(done()));
        let started = Instant::now();
        let (result, received) = serve(&Builder::new(), service, async |mut stream| {
            write(&mut stream, post("Content-Length: 10") + "body").await;
            responses(&mut stream, 2).await
        })
        .await;
        result.unwrap();
        assert_eq!(received.matches("200 OK").count(), 1);
        // One second for the rest of the body. The client closes after that.
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_secs(1) && elapsed < Duration::from_secs(2),
            "{elapsed:?}"
        );
    });
}

#[test]
fn an_unwanted_body_is_discarded_while_the_service_still_works() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let service = service_fn(async |request: Request<Incoming>| {
            if request.method() == "POST" {
                drop(request);
                karmaio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<_, Infallible>(done())
        });
        let (result, received) = serve(&Builder::new(), service, async |mut stream| {
            write(&mut stream, post("Content-Length: 50000")).await;
            write(&mut stream, vec![b'x'; 50_000]).await;
            write(&mut stream, NEXT).await;
            responses(&mut stream, 2).await
        })
        .await;
        result.unwrap();
        assert_eq!(received.matches("200 OK").count(), 2);
    });
}

/// Tells that a service call or body was dropped.
struct Dropped(Rc<Cell<bool>>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

#[test]
fn a_client_that_leaves_ends_the_service_call() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for with_body in [false, true] {
            let dropped = Rc::new(Cell::new(false));
            let service = service_fn(async |request: Request<Incoming>| {
                let _guard = Dropped(dropped.clone());
                request.into_body().collect(16).await.unwrap();
                std::future::pending::<Result<Response<Full<Bytes>>, Infallible>>().await
            });
            let (result, ()) = serve(&Builder::new(), service, async |mut stream| {
                let request = if with_body {
                    post("Content-Length: 4") + "body"
                } else {
                    NEXT.to_owned()
                };
                write(&mut stream, request).await;
                karmaio::time::sleep(Duration::from_millis(5)).await;
            })
            .await;
            assert_eq!(result.unwrap_err().kind(), ErrorKind::Closed);
            assert!(dropped.get());
        }
    });
}

#[test]
fn a_client_that_leaves_ends_the_response_body() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let dropped = Rc::new(Cell::new(false));
        let service = service_fn(async |_: Request<Incoming>| {
            let guard = Dropped(dropped.clone());
            let (mut sender, body) = vakya::body::channel::<Bytes, Infallible>(1);
            karmaio::runtime::spawn_local(async move {
                let _guard = guard;
                // The channel fails once the connection drops its body.
                while sender.send_data(Bytes::from_static(b"tick")).await.is_ok() {
                    karmaio::time::sleep(Duration::from_millis(1)).await;
                }
            });
            Ok::<_, Infallible>(Response::new(body))
        });
        let (result, ()) = serve(&Builder::new(), service, async |mut stream| {
            write(&mut stream, NEXT).await;
            stream.read(Vec::with_capacity(4096)).await.into_parts().0.unwrap();
        })
        .await;
        // Either the closure or a reset of the write is seen first.
        assert!(matches!(result.unwrap_err().kind(), ErrorKind::Closed | ErrorKind::Io));
        karmaio::time::sleep(Duration::from_millis(5)).await;
        assert!(dropped.get());
    });
}

#[test]
fn a_client_that_leaves_ends_a_response_body_that_waits() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let service = service_fn(async |_: Request<Incoming>| {
            let (mut sender, body) = vakya::body::channel::<Bytes, Infallible>(1);
            sender.send_data(Bytes::from_static(b"first")).await.unwrap();
            karmaio::runtime::spawn_local(async move {
                let _sender = sender;
                std::future::pending::<()>().await;
            });
            Ok::<_, Infallible>(Response::new(body))
        });
        // Nothing is left to write, so only a read can tell.
        let (result, ()) = serve(&Builder::new(), service, async |mut stream| {
            write(&mut stream, NEXT).await;
            let mut received = Vec::new();
            while !received.ends_with(b"first\r\n") {
                let (count, bytes) = stream.read(Vec::with_capacity(4096)).await.into_parts();
                assert_ne!(count.unwrap(), 0);
                received.extend(bytes);
            }
        })
        .await;
        assert_eq!(result.unwrap_err().kind(), ErrorKind::Closed);
    });
}

#[test]
fn the_next_request_is_read_while_the_service_works_or_after_its_response() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for service_waits in [false, true] {
            let (answer, sent, arrived) = (Gate::default(), Gate::default(), Gate::default());
            let reads = Rc::new(Cell::new(0));
            let input = Reader::new([
                ReadStep::Data(Bytes::from_static(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n")),
                ReadStep::Wait(arrived.clone()),
                ReadStep::Data(Bytes::from_static(NEXT.as_bytes())),
            ]);
            let service = service_fn(async |request: Request<Incoming>| {
                if service_waits && request.uri().path() == "/" {
                    answer.wait().await;
                }
                Ok::<_, Infallible>(done())
            });
            let transport = (
                Counted(input, reads.clone()),
                Writer::new([WriteStep::Wait(sent.clone())]),
            );
            let mut run = pin!(Builder::new().serve_connection(transport, service).run());
            assert!(poll(run.as_mut()).is_pending());
            if service_waits {
                assert_eq!(reads.get(), 2, "a client that leaves would go unnoticed");
                answer.open();
                assert!(poll(run.as_mut()).is_pending());
            } else {
                assert_eq!(reads.get(), 1, "the response is still being written");
            }
            sent.open();
            assert!(poll(run.as_mut()).is_pending());
            assert_eq!(reads.get(), 2);
            arrived.open();
            assert!(matches!(run.await.unwrap(), ConnectionOutcome::Closed));
        }
    });
}

#[test]
fn half_closed_clients_get_their_response_if_it_is_ready_or_allowed() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for (half_close, wait) in [(false, false), (true, false), (true, true), (false, true)] {
            let service = service_fn(async |_: Request<Incoming>| {
                if wait {
                    karmaio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok::<_, Infallible>(done())
            });
            let request = "GET / HTTP/1.1\r\nHost: test\r\n\r\n";
            let (result, received) = serve(Builder::new().half_close(half_close), service, async |mut stream| {
                write(&mut stream, request).await;
                stream.shutdown(Shutdown::Write).unwrap();
                responses(&mut stream, 2).await
            })
            .await;
            let served = half_close || !wait;
            assert_eq!(received.matches("200 OK").count(), usize::from(served));
            assert_eq!(
                result.map_err(|error| error.kind()),
                if served { Ok(()) } else { Err(ErrorKind::Closed) }
            );
        }
    });
}

#[test]
fn a_pipelined_request_waits_without_hiding_the_first() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let service = service_fn(async |request: Request<Incoming>| {
            if request.uri().path() == "/" {
                karmaio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, Infallible>(done())
        });
        let (result, received) = serve(&Builder::new(), service, async |mut stream| {
            write(&mut stream, "GET / HTTP/1.1\r\nHost: test\r\n\r\n").await;
            karmaio::time::sleep(Duration::from_millis(2)).await;
            write(&mut stream, &NEXT[..10]).await;
            karmaio::time::sleep(Duration::from_millis(2)).await;
            write(&mut stream, &NEXT[10..]).await;
            responses(&mut stream, 2).await
        })
        .await;
        result.unwrap();
        assert_eq!(received.matches("200 OK").count(), 2);
    });
}
