#![cfg(all(feature = "client", feature = "server"))]
mod support;
use support::future::pair;

use bytes::Bytes;
use std::convert::Infallible;
use support::transport::{ReadStep, Reader, Writer, answering};
use vakya::{
    Request, Response,
    body::{Empty, Incoming},
    client::SendError,
    client::conn::http1::Builder as Client,
    connection::ConnectionOutcome,
    error::{Error, ErrorDetail, ErrorKind, LimitKind},
    server::conn::http1::Builder as Server,
    service::service_fn,
};

fn fragmented(bytes: Vec<u8>) -> Reader {
    Reader::new(
        bytes
            .into_iter()
            .map(|byte| ReadStep::Data(Bytes::copy_from_slice(&[byte]))),
    )
}

fn check<T>(result: Result<T, Error>, allowed: bool) {
    match result {
        Ok(_) => assert!(allowed, "extensions should exceed the configured budget"),
        Err(error) => {
            assert!(!allowed, "{error}");
            assert_eq!(error.kind(), ErrorKind::Limit);
            assert_eq!(
                error.detail(),
                Some(ErrorDetail::IncomingLimit(LimitKind::ChunkExtensionBytes))
            );
        }
    }
}

#[test]
fn both_roles_enforce_total_extension_budgets_after_other_limit_updates() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for (body, budget, allowed) in [
            (&b"1\r\nx\r\n0\r\n\r\n"[..], 0, true),
            (&b"1;a\r\nx\r\n0\r\n\r\n"[..], 0, false),
            (&b"1;a\r\nx\r\n1;b\r\ny\r\n0\r\n\r\n"[..], 4, true),
            (&b"1;a\r\nx\r\n1;b\r\ny\r\n0\r\n\r\n"[..], 3, false),
            (&b"0;a\r\n\r\n"[..], 0, false),
        ] {
            let mut client = Client::new();
            client.incoming_chunk_extension_limit(budget);
            client.incoming_chunk_line_limit(128).incoming_trailer_limits(256, 8);
            client.incoming_head_limits(512, 8);
            client.outgoing_head_limit(256);
            client.outgoing_trailer_limit(256);
            let mut wire = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n".to_vec();
            wire.extend_from_slice(body);
            let (sender, connection) = client.handshake::<_, Empty>(answering(fragmented(wire), Writer::limited(3)));
            let pending = sender
                .start_request(
                    Request::builder()
                        .uri("/")
                        .header("host", "test")
                        .body(Empty::new())
                        .unwrap(),
                )
                .await
                .unwrap();
            drop(sender);
            let (run, drain) = pair(connection.run(), async {
                let response = pending.response().await.map_err(SendError::into_error)?;
                response.into_body().drain(32).await
            })
            .await;
            check(run, allowed);
            check(drain, allowed);

            let mut server = Server::new();
            server.incoming_chunk_extension_limit(budget);
            server.incoming_chunk_line_limit(128).incoming_trailer_limits(256, 8);
            server.incoming_head_limits(512, 8);
            server.outgoing_head_limit(256);
            server.outgoing_trailer_limit(256);
            let mut wire = b"POST / HTTP/1.1\r\nhost: test\r\ntransfer-encoding: chunked\r\n\r\n".to_vec();
            wire.extend_from_slice(body);
            let service = service_fn(async |request: Request<Incoming>| {
                let _ = request.into_body().drain(32).await;
                Ok::<_, Infallible>(Response::new(Empty::new()))
            });
            let run = server
                .serve_connection((fragmented(wire), Writer::limited(3)), service)
                .run()
                .await;
            if allowed {
                assert!(matches!(&run, Ok(ConnectionOutcome::Closed)));
            }
            check(run, allowed);
        }
    });
}

#[test]
#[should_panic(expected = "decoder limits must be nonzero")]
fn zero_chunk_line_limit_panics() {
    Client::new().incoming_chunk_line_limit(0);
}

#[test]
#[should_panic(expected = "decoder limits must be nonzero")]
fn zero_trailer_limit_panics() {
    Server::new().incoming_trailer_limits(900, 0);
}

#[test]
#[should_panic(expected = "receive limits must be nonzero and ordered")]
fn reversed_read_buffer_limits_panic() {
    Server::new().read_buffer_limits(64, 32);
}
