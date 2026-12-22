//! Client connections between exchanges: closure by the peer, unsolicited
//! input, and requests that the driver never started.
#![cfg(feature = "client")]
mod support;
use bytes::Bytes;
use karmaio::{
    io::{AsyncRead, AsyncWriteExt},
    net::tcp::{TcpListener, TcpStream},
    runtime::spawn_local,
};
use std::{pin::pin, time::Duration};
use support::{
    future::{pair, poll},
    transport::{ReadStep, Reader, Writer, answering},
};
use vakya::{
    Request,
    body::{BodyExt, Empty, Full},
    client::{SendError, conn::http1::Builder},
    connection::ConnectionOutcome,
    error::ErrorKind,
};

const OK: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok";

fn request<B>(body: B) -> Request<B> {
    Request::builder()
        .method("POST")
        .uri("/upload")
        .header("host", "test")
        .body(body)
        .unwrap()
}

async fn tcp() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (client, server) = pair(TcpStream::connect(address), listener.accept()).await;
    (client.unwrap(), server.unwrap().0)
}

/// Read one bodyless request, then send a response with a two-byte body.
async fn answer(server: &mut TcpStream) {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        let (count, chunk) = server.read(Vec::with_capacity(256)).await.into_parts();
        assert_ne!(count.unwrap(), 0, "the client closed before its request");
        request.extend(chunk);
    }
    server.write_all(Bytes::from_static(OK)).await.0.unwrap();
}

/// Wait for a state the driver reaches on its own, without sending a request.
async fn until(mut reached: impl FnMut() -> bool) {
    let wait = async {
        while !reached() {
            karmaio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    karmaio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("the driver did not react");
}

#[test]
fn a_peer_closing_an_idle_connection_closes_the_sender() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for exchanges in [0, 1, 3] {
            let (client, mut server) = tcp().await;
            let (sender, connection) = Builder::new().handshake::<_, Empty>(client);
            let driver = spawn_local(connection.run());
            for _ in 0..exchanges {
                let (response, ()) = pair(sender.send_request(request(Empty::new())), answer(&mut server)).await;
                let body = response.unwrap().into_body().collect(2).await.unwrap();
                assert_eq!(body.as_ref(), b"ok");
                until(|| sender.is_ready()).await;
            }
            assert!(!sender.is_closed());
            drop(server);
            until(|| sender.is_closed()).await;
            assert!(!sender.is_ready());
            assert!(matches!(driver.await.unwrap().unwrap(), ConnectionOutcome::Closed));
        }
    });
}

#[test]
fn unsolicited_data_on_an_idle_connection_closes_it() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (client, mut server) = tcp().await;
        let (sender, connection) = Builder::new().handshake::<_, Empty>(client);
        let driver = spawn_local(connection.run());
        let (response, ()) = pair(sender.send_request(request(Empty::new())), answer(&mut server)).await;
        response.unwrap().into_body().collect(2).await.unwrap();
        server.write_all(Bytes::from_static(OK)).await.0.unwrap();
        until(|| sender.is_closed()).await;
        assert_eq!(driver.await.unwrap().unwrap_err().kind(), ErrorKind::InvalidMessage);
    });
}

#[test]
fn a_request_queued_on_a_closed_connection_comes_back_unchanged() {
    #[derive(Clone, Debug, PartialEq)]
    struct Marker(u32);

    karmaio::Runtime::new().unwrap().block_on(async {
        for input in ["closed", "unsolicited", "failed"] {
            let steps = match input {
                "closed" => vec![],
                "unsolicited" => vec![ReadStep::Data(Bytes::from_static(OK))],
                _ => vec![ReadStep::Error(std::io::Error::other("reset"))],
            };
            let (sender, connection) = Builder::new().handshake((Reader::new(steps), Writer::new([])));
            let body = Bytes::from(b"upload".to_vec());
            let pointer = body.as_ptr();
            let mut request = request(Full::new(body));
            request.extensions_mut().insert(Marker(7));

            // The request is queued before the driver sees the closure.
            let mut pending = sender.start_request(request).await.unwrap();
            let completion = pending.take_completion().unwrap();
            let (driven, response) = pair(connection.run(), pending.response()).await;
            assert_eq!(driven.is_ok(), input == "closed");
            let Err(SendError::Submission(error)) = response else {
                panic!("an unstarted request must be recoverable")
            };
            let (request, error) = error.into_parts();
            assert_eq!(error.kind(), ErrorKind::Closed);
            assert_eq!(completion.await.unwrap_err().kind(), ErrorKind::Closed);
            assert_eq!(request.method(), "POST");
            assert_eq!(request.uri(), "/upload");
            assert_eq!(request.headers()["host"], "test");
            assert_eq!(request.extensions().get(), Some(&Marker(7)));
            let body = request.into_body().collect(6).await.unwrap();
            let body = body.bytes();
            assert_eq!(body.as_ref(), b"upload");
            assert_eq!(body.as_ptr(), pointer, "the body was never consumed");
        }
    });
}

#[test]
fn send_request_returns_a_request_the_driver_never_started() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for run in [true, false] {
            let (sender, connection) = Builder::new().handshake((Reader::new([]), Writer::new([])));
            let mut response = pin!(sender.send_request(request(Empty::new())));
            assert!(poll(response.as_mut()).is_pending());
            if run {
                connection.run().await.unwrap();
            } else {
                drop(connection);
            }
            assert!(matches!(response.await, Err(SendError::Submission(_))));
        }
    });
}

#[test]
fn a_started_request_is_never_returned() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (sender, connection) = Builder::new().handshake(answering(Reader::new([]), Writer::new([])));
        let (driven, response) = pair(connection.run(), sender.send_request(request(Empty::new()))).await;
        assert_eq!(driven.err().unwrap().kind(), ErrorKind::Closed);
        assert!(matches!(response, Err(SendError::Exchange(error)) if error.kind() == ErrorKind::Closed));
    });
}

#[test]
fn an_idle_connection_closes_cleanly_when_its_owner_is_done() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for graceful in [true, false] {
            let (client, mut server) = tcp().await;
            let (sender, connection) = Builder::new().handshake::<_, Empty>(client);
            let control = connection.control();
            let driver = spawn_local(connection.run());
            let (response, ()) = pair(sender.send_request(request(Empty::new())), answer(&mut server)).await;
            response.unwrap().into_body().collect(2).await.unwrap();
            until(|| sender.is_ready()).await;
            if graceful {
                control.graceful_shutdown();
            } else {
                drop(sender);
            }
            // The peer keeps its side open, so only the canceled read can end.
            assert!(matches!(driver.await.unwrap().unwrap(), ConnectionOutcome::Closed));
            assert_eq!(server.read(vec![0; 1]).await.0.unwrap(), 0);
        }
    });
}

#[test]
fn abandoning_a_request_settles_the_read_that_began_while_idle() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (client, _server) = tcp().await;
        let (sender, connection) = Builder::new().handshake::<_, Empty>(client);
        let driver = spawn_local(connection.run());
        // Let the idle read reach the kernel before the request starts.
        karmaio::time::sleep(Duration::from_millis(1)).await;
        let pending = sender.start_request(request(Empty::new())).await.unwrap();
        karmaio::time::sleep(Duration::from_millis(1)).await;
        drop(pending);
        assert_eq!(driver.await.unwrap().unwrap_err().kind(), ErrorKind::Canceled);
    });
}

#[test]
fn recovery_mode_leaves_an_idle_transport_untouched() {
    karmaio::Runtime::new().unwrap().block_on(async {
        // This reader is already at its end, which a watched connection notices.
        let (sender, connection) = Builder::new().handshake::<_, Empty>((Reader::new([]), Writer::new([])));
        let mut run = pin!(connection.run_without_shutdown());
        assert!(poll(run.as_mut()).is_pending());
        assert!(!sender.is_closed());
        drop(sender);
        let ConnectionOutcome::Recovered(parts) = run.await.unwrap() else {
            panic!("missing recovered transport")
        };
        assert_eq!(parts.reader.submissions, 0);
        assert!(parts.read_ahead.is_empty());
    });
}
