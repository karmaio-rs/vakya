#![cfg(feature = "server")]
mod support;
use bytes::Bytes;
use karmaio::buf::BufResult;
use std::{
    cell::{Cell, RefCell},
    convert::Infallible,
    future::{Future, poll_fn},
    io,
    pin::pin,
    rc::Rc,
    task::Poll,
};
use support::future::{pair, poll};
use support::transport::{ObservedWriter, output};
use support::transport::{ReadStep, Reader, Writer};
use vakya::{
    Request, Response,
    body::{Body, BodyExt, Empty, Frame, Full, Incoming, SizeHint, TrailerHint},
    error::{Error, ErrorKind},
    server::{conn::http1::Builder, with_context},
    service::service_fn,
};

fn reader(bytes: &'static [u8]) -> Reader {
    Reader::new([ReadStep::Data(Bytes::from_static(bytes))])
}

#[test]
fn http10_expectation_and_upgrade_reach_service_without_informational_or_handoff() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for fields in [
            "Expect: 100-continue\r\n",
            "Connection: upgrade\r\nUpgrade: websocket\r\n",
            "Expect: 100-continue\r\nConnection: upgrade\r\nUpgrade: websocket\r\n",
        ] {
            let called = Cell::new(false);
            let service = service_fn(async |request: Request<Incoming>| {
                called.set(true);
                assert_eq!(request.version(), vakya::Version::HTTP_10);
                assert_eq!(request.into_body().collect(1).await.unwrap().bytes().as_ref(), b"x");
                Ok::<_, Infallible>(Response::new(Empty::new()))
            });
            let wire = Bytes::from(format!("POST / HTTP/1.0\r\nContent-Length: 1\r\n{fields}\r\nx"));
            let (writer, bytes) = ObservedWriter::new();
            let result = Builder::new()
                .auto_date(false)
                .serve_connection((Reader::new([ReadStep::Data(wire)]), writer), service)
                .run()
                .await
                .unwrap();
            assert!(matches!(result, vakya::connection::ConnectionOutcome::Closed));
            assert!(called.get());
            let wire = output(&bytes);
            assert!(wire.starts_with("HTTP/1.0 200 OK\r\n"));
            assert_eq!(wire.matches("HTTP/").count(), 1);
        }
    });
}

#[test]
fn response_reason_phrase_extension_replaces_the_canonical_phrase() {
    use vakya::{StatusCode, ext::ReasonPhrase};

    karmaio::Runtime::new().unwrap().block_on(async {
        let service = with_context(async |_request, mut context| {
            let mut hints = Response::new(());
            *hints.status_mut() = StatusCode::EARLY_HINTS;
            hints.extensions_mut().insert(ReasonPhrase::from_static(b"Hints Ahead"));
            context.send_informational(hints).await.unwrap();

            let mut response = Response::new(Empty::new());
            *response.status_mut() = StatusCode::from_u16(299).unwrap();
            response
                .extensions_mut()
                .insert(ReasonPhrase::try_from("All Good").unwrap());
            Ok::<_, Infallible>(response)
        });
        let (writer, bytes) = ObservedWriter::new();
        Builder::new()
            .auto_date(false)
            .serve_connection(
                (
                    reader(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"),
                    writer,
                ),
                service,
            )
            .run()
            .await
            .unwrap();
        let wire = output(&bytes);
        assert!(wire.starts_with("HTTP/1.1 103 Hints Ahead\r\n"), "{wire}");
        assert!(wire.contains("\r\n\r\nHTTP/1.1 299 All Good\r\n"), "{wire}");
    });
}

#[test]
fn keep_alive_preserves_buffered_requests_and_borrowed_local_service() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let calls = Cell::new(0);
        let local = Rc::new(String::from("reply"));
        let service = with_context(async |request, context| {
            calls.set(calls.get() + 1);
            if request.uri().path() == "/two" { context.close_connection(); }
            Ok::<_, Infallible>(Response::new(Full::new(Bytes::copy_from_slice(local.as_bytes()))))
        });
        let (writer, bytes) = ObservedWriter::new();
        Builder::new().auto_date(false).serve_connection((reader(b"GET /one HTTP/1.1\r\nHost: test\r\n\r\nGET /two HTTP/1.1\r\nHost: test\r\n\r\nGET /ignored HTTP/1.1\r\nHost: test\r\n\r\n"), writer), service).await.unwrap();
        assert_eq!(calls.get(), 2);
        let wire = output(&bytes);
        assert_eq!(wire.matches("HTTP/1.1 200 OK").count(), 2);
        assert_eq!(wire.matches("reply").count(), 2);
        assert!(wire.contains("connection: close\r\n"));
        assert!(!wire.contains("date:"));
    });
}

#[test]
fn preserved_request_header_case_is_reused_when_forwarded() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let service = service_fn(async |request: Request<Incoming>| {
            let (parts, _) = request.into_parts();
            let mut response = Response::new(Empty::new());
            *response.headers_mut() = parts.headers;
            *response.extensions_mut() = parts.extensions;
            Ok::<_, Infallible>(response)
        });
        let (writer, bytes) = ObservedWriter::new();
        Builder::new()
            .preserve_header_case(true)
            .title_case_headers(true)
            .auto_date(false)
            .serve_connection(
                (
                    reader(b"GET / HTTP/1.1\r\nhOsT: test\r\nx-WeIrD: one\r\nX-WEIRD: two\r\n\r\n"),
                    writer,
                ),
                service,
            )
            .run()
            .await
            .unwrap();

        let wire = output(&bytes);
        assert!(wire.contains("\r\nhOsT: test\r\n"));
        assert!(wire.contains("\r\nx-WeIrD: one\r\n"));
        assert!(wire.contains("\r\nX-WEIRD: two\r\n"));
        assert!(wire.contains("\r\nContent-Length: 0\r\n"));
    });
}

#[test]
fn streaming_echo_preserves_trailers_and_applies_title_case() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let service = vakya::service::service_fn(async |request: Request<Incoming>| {
            Ok::<_, Infallible>(Response::new(request.into_body()))
        });
        let (writer, bytes) = ObservedWriter::new();
        let input = Reader::new([
            ReadStep::Data(Bytes::from_static(
                b"POST / HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
            )),
            ReadStep::Data(Bytes::from_static(b"4\r\nbody\r\n0\r\nx-end: yes\r\n\r\n")),
        ]);
        Builder::new()
            .title_case_headers(true)
            .auto_date(false)
            .serve_connection((input, writer), service)
            .run()
            .await
            .unwrap();
        let wire = output(&bytes);
        assert!(wire.contains("Transfer-Encoding: chunked\r\n"));
        assert!(wire.ends_with("\r\n\r\n4\r\nbody\r\n0\r\nX-End: yes\r\n\r\n"));
    });
}

#[test]
fn early_final_does_not_cancel_an_externally_retained_upload() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for status in [200, 400] {
            let retained = Rc::new(RefCell::new(None));
            let service = service_fn(async |request: Request<Incoming>| {
                *retained.borrow_mut() = Some(request.into_body());
                Ok::<_, Infallible>(
                    Response::builder()
                        .status(status)
                        .body(Full::new(Bytes::from_static(b"early")))
                        .unwrap(),
                )
            });
            let (writer, bytes) = ObservedWriter::new();
            let input = Reader::new([
                ReadStep::Data(Bytes::from_static(
                    b"POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 6\r\nConnection: close\r\n\r\n",
                )),
                ReadStep::Data(Bytes::from_static(b"upload")),
            ]);
            let connection = Builder::new()
                .auto_date(false)
                .serve_connection((input, writer), service);
            let mut driver = pin!(connection.run());
            // Partial writes may spend a work budget before the final body is sent.
            for _ in 0..10 {
                assert!(poll(driver.as_mut()).is_pending());
                if output(&bytes).ends_with("early") {
                    break;
                }
            }
            assert!(output(&bytes).ends_with("early"));
            let body = retained.borrow_mut().take().unwrap();
            let (result, body) = pair(driver, body.collect(6)).await;
            result.unwrap();
            assert_eq!(body.unwrap().as_ref(), b"upload");
        }
    });
}

#[test]
fn abandoning_an_unfinished_request_body_finishes_response_and_retires_connection() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let calls = Cell::new(0);
        let service = service_fn(async |_request: Request<Incoming>| {
            calls.set(calls.get() + 1);
            Ok::<_, Infallible>(
                Response::builder()
                    .status(400)
                    .body(Full::new(Bytes::from_static(b"rejected")))
                    .unwrap(),
            )
        });
        let (writer, bytes) = ObservedWriter::new();
        let input = reader(b"POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 40\r\n\r\nbody");
        Builder::new()
            .unread_body_limit(0)
            .serve_connection((input, writer), service)
            .run()
            .await
            .unwrap();
        assert_eq!(calls.get(), 1);
        let wire = output(&bytes);
        assert!(wire.contains("400 Bad Request"));
        assert!(wire.contains("connection: close\r\n"));
        assert!(wire.ends_with("rejected"));
    });
}

struct CountedBody {
    polls: Rc<Cell<usize>>,
}
impl Body for CountedBody {
    type Data = Bytes;
    type Error = Infallible;
    async fn next_frame(&mut self) -> Result<Option<Frame<Bytes>>, Infallible> {
        self.polls.set(self.polls.get() + 1);
        Ok(Some(Frame::data(Bytes::from_static(b"body"))))
    }
    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(4)
    }
    fn trailer_hint(&self) -> TrailerHint {
        TrailerHint::None
    }
}

#[test]
fn head_suppresses_body_production_and_preserves_representation_length() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let polls = Rc::new(Cell::new(0));
        let service = service_fn(async |_: Request<Incoming>| {
            Ok::<_, Infallible>(Response::new(CountedBody { polls: polls.clone() }))
        });
        let (writer, bytes) = ObservedWriter::new();
        Builder::new()
            .auto_date(false)
            .serve_connection(
                (
                    reader(b"HEAD / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"),
                    writer,
                ),
                service,
            )
            .run()
            .await
            .unwrap();
        assert_eq!(polls.get(), 0);
        assert!(output(&bytes).contains("content-length: 4\r\n"));
        assert!(output(&bytes).ends_with("\r\n\r\n"));
    });
}

/// Serve one connection and return its outcome and what it wrote.
async fn serve<S>(
    builder: &Builder,
    wire: &'static [u8],
    service: S,
) -> (
    Result<vakya::connection::ConnectionOutcome<Reader, ObservedWriter>, Error>,
    String,
)
where
    S: vakya::server::HttpService,
    S::Error: Into<Box<dyn std::error::Error>>,
    <S::ResBody as Body>::Error: std::error::Error + 'static,
{
    let (writer, bytes) = ObservedWriter::new();
    let result = builder.serve_connection((reader(wire), writer), service).run().await;
    (result, output(&bytes))
}

#[test]
fn unread_request_bodies_that_already_arrived_keep_the_connection() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for (body, expected) in [
            ("Content-Length: 4\r\n\r\nbody", 2),
            ("Transfer-Encoding: chunked\r\n\r\n4\r\nbody\r\n0\r\n\r\n", 2),
            // The client did not wait for the 100 Continue it asked for.
            ("Expect: 100-continue\r\nContent-Length: 4\r\n\r\nbody", 2),
            // Malformed framing gives no safe place for the next request.
            ("Transfer-Encoding: chunked\r\n\r\n4\r\nbodyXX0\r\n\r\n", 1),
        ] {
            for partly_read in [false, true] {
                let calls = Cell::new(0);
                let service = service_fn(async |request: Request<Incoming>| {
                    calls.set(calls.get() + 1);
                    if partly_read && request.method() == "POST" && !request.headers().contains_key("expect") {
                        request.into_body().next_frame().await.unwrap().unwrap();
                    }
                    Ok::<_, Infallible>(Response::new(Empty::new()))
                });
                let wire = format!(
                    "POST / HTTP/1.1\r\nHost: test\r\n{body}GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"
                );
                let (writer, bytes) = ObservedWriter::new();
                let input = Reader::new([ReadStep::Data(Bytes::from(wire))]);
                let result = Builder::new().serve_connection((input, writer), service).run().await;
                result.unwrap();
                assert_eq!(calls.get(), expected, "{body:?}");
                let wire = output(&bytes);
                assert_eq!(wire.matches("200 OK").count(), expected);
                assert_eq!(wire.matches("connection: close").count(), 1);
                assert!(!wire.contains("100 Continue"));
            }
        }
    });
}

#[test]
fn unsent_bodies_awaiting_continue_still_retire_the_connection() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let service = service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(Empty::new())));
        let wire = b"POST / HTTP/1.1\r\nHost: test\r\nExpect: 100-continue\r\nContent-Length: 4\r\n\r\n";
        let (result, wire) = serve(&Builder::new(), wire, service).await;
        result.unwrap();
        assert!(wire.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(wire.contains("connection: close\r\n"));
    });
}

#[test]
fn responses_use_the_version_of_their_connection() {
    use vakya::Version;
    karmaio::Runtime::new().unwrap().block_on(async {
        for version in [Version::HTTP_10, Version::HTTP_11, Version::HTTP_2, Version::HTTP_3] {
            let service = vakya::server::with_context(async |request: Request<Incoming>, mut context| {
                if request.version() == Version::HTTP_11 {
                    let hints = Response::builder().status(103).version(version).body(()).unwrap();
                    context.send_informational(hints).await.unwrap();
                }
                Ok::<_, Infallible>(Response::builder().version(version).body(Empty::new()).unwrap())
            });
            let wire = b"GET / HTTP/1.1\r\nHost: test\r\n\r\nGET / HTTP/1.0\r\n\r\n";
            let (result, wire) = serve(&Builder::new(), wire, service).await;
            result.unwrap();
            assert!(wire.starts_with("HTTP/1.1 103 Early Hints\r\n"), "{version:?}");
            assert!(wire.contains("\r\n\r\nHTTP/1.1 200 OK\r\n"), "{version:?}");
            assert!(wire.contains("\r\n\r\nHTTP/1.0 200 OK\r\n"), "{version:?}");
        }
    });
}

#[test]
fn a_declared_length_frames_a_mapped_body() {
    use vakya::body::BodyExt;
    karmaio::Runtime::new().unwrap().block_on(async {
        for (declared, valid) in [("5", true), ("4", false), ("6", false)] {
            let service = service_fn(async |_: Request<Incoming>| {
                let body = Full::new(Bytes::from_static(b"hello")).map_data(|data| data.to_ascii_uppercase());
                Ok::<_, Infallible>(
                    Response::builder()
                        .header("content-length", declared)
                        .body(body)
                        .unwrap(),
                )
            });
            let wire = b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n";
            let (result, wire) = serve(&Builder::new(), wire, service).await;
            assert_eq!(result.is_ok(), valid, "{declared}");
            assert!(!wire.contains("transfer-encoding"));
            if valid {
                assert!(wire.contains("content-length: 5\r\n"));
                assert!(wire.ends_with("\r\n\r\nHELLO"));
            } else {
                assert_eq!(result.unwrap_err().kind(), ErrorKind::LocalMessage);
            }
        }
    });
}

#[test]
fn heads_beyond_an_explicit_receive_buffer_get_431() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let service = service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(Empty::new())));
        let wire = b"GET / HTTP/1.1\r\nHost: test\r\nX-Long: 0123456789012345678901234567890123456789\r\n\r\n";
        let (result, wire) = serve(Builder::new().read_buffer_limits(16, 32), wire, service).await;
        let error = result.unwrap_err();
        assert_eq!(
            error.detail(),
            Some(vakya::error::ErrorDetail::IncomingLimit(
                vakya::error::LimitKind::RetainedInput
            ))
        );
        assert!(wire.starts_with("HTTP/1.1 431 "), "{wire}");
    });
}

#[test]
fn raised_head_limits_take_effect_over_tcp() {
    use std::io::{Read, Write};
    karmaio::Runtime::new().unwrap().block_on(async {
        for (padding, status) in [(300 * 1024, "200"), (600 * 1024, "431")] {
            let listener = karmaio::net::tcp::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let peer = std::thread::spawn(move || {
                let long = "a".repeat(padding);
                let head = format!("GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\nX-Long: {long}\r\n\r\n");
                let _ = peer.write_all(head.as_bytes());
                let mut response = Vec::new();
                peer.read_to_end(&mut response).map(|_| response)
            });
            let service = service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(Empty::new())));
            let result = Builder::new()
                .incoming_head_limits(512 * 1024, 100)
                .serve_connection(stream, service)
                .run()
                .await;
            assert_eq!(result.is_ok(), status == "200");
            drop(result);
            let response = peer.join().unwrap().expect("the response must not be lost to a reset");
            assert!(response.starts_with(format!("HTTP/1.1 {status} ").as_bytes()));
        }
    });
}

#[test]
fn early_responses_survive_an_upload_that_is_never_read() {
    use std::io::{Read, Write};
    const UPLOAD: usize = 4 * 1024 * 1024;

    karmaio::Runtime::new().unwrap().block_on(async {
        for partly_read in [false, true] {
            let listener = karmaio::net::tcp::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            // This client reads only after it has sent everything.
            let peer = std::thread::spawn(move || {
                let head = format!("POST / HTTP/1.1\r\nHost: test\r\nContent-Length: {UPLOAD}\r\n\r\n");
                peer.write_all(head.as_bytes())?;
                peer.write_all(&vec![b'x'; UPLOAD])?;
                let mut response = String::new();
                peer.read_to_string(&mut response).map(|_| response)
            });
            let service = service_fn(async |request: Request<Incoming>| {
                if partly_read {
                    request.into_body().next_frame().await.unwrap().unwrap();
                }
                Ok::<_, Infallible>(Response::builder().status(413).body(Empty::new()).unwrap())
            });
            let result = Builder::new().serve_connection(stream, service).run().await;
            assert!(matches!(result.unwrap(), vakya::connection::ConnectionOutcome::Closed));
            let response = peer.join().unwrap().expect("the upload must not be reset");
            assert!(response.starts_with("HTTP/1.1 413 "));
            assert!(response.contains("connection: close\r\n"));
        }
    });
}

#[test]
fn a_peer_that_never_finishes_its_upload_cannot_hold_the_connection() {
    use std::{
        io::Write,
        time::{Duration, Instant},
    };
    karmaio::Runtime::new().unwrap().block_on(async {
        let listener = karmaio::net::tcp::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        peer.write_all(b"POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 9\r\n\r\nsome")
            .unwrap();
        let service = service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(Empty::new())));
        let started = Instant::now();
        let connection = Builder::new().serve_connection(stream, service).run();
        let result = karmaio::time::timeout(Duration::from_secs(10), connection).await;
        result.expect("the wait for the peer is bounded").unwrap();
        assert!(started.elapsed() >= Duration::from_millis(900));
        drop(peer);
    });
}

#[test]
fn services_can_return_boxed_errors() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let service = service_fn(async |_: Request<Incoming>| {
            let _: u32 = "not a number".parse()?;
            Ok::<_, Box<dyn std::error::Error>>(Response::new(Empty::new()))
        });
        let wire = b"GET / HTTP/1.1\r\nHost: test\r\n\r\n";
        let (result, _) = serve(&Builder::new(), wire, service).await;
        let error = result.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Service);
        let source = std::error::Error::source(&error).unwrap();
        assert!(source.is::<std::num::ParseIntError>());
    });
}

#[test]
fn http10_clients_receive_streamed_bodies_until_close() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for keep_alive in [false, true] {
            let service = service_fn(async |_: Request<Incoming>| {
                let (mut sender, body) = vakya::body::channel::<Bytes, io::Error>(1);
                karmaio::runtime::spawn_local(async move {
                    sender.send_data(Bytes::from_static(b"hello ")).await.unwrap();
                    sender.send_data(Bytes::from_static(b"world")).await.unwrap();
                    let mut trailers = vakya::HeaderMap::new();
                    trailers.insert("x-check", "1".parse().unwrap());
                    sender.send_trailers(trailers).await.unwrap();
                });
                // A gateway can forward the coding its own response arrived with.
                let mut response = Response::new(body);
                response
                    .headers_mut()
                    .insert("transfer-encoding", "chunked".parse().unwrap());
                Ok::<_, Infallible>(response)
            });
            let wire: &[u8] = if keep_alive {
                b"GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n"
            } else {
                b"GET / HTTP/1.0\r\n\r\n"
            };
            let (result, wire) = serve(Builder::new().half_close(true).auto_date(false), wire, service).await;
            assert!(matches!(result.unwrap(), vakya::connection::ConnectionOutcome::Closed));
            assert!(wire.starts_with("HTTP/1.0 200 OK\r\n"));
            assert!(wire.ends_with("\r\n\r\nhello world"), "{wire}");
            assert!(!wire.contains("transfer-encoding"));
        }
    });
}

#[test]
fn connect_tunnels_ignore_the_persistence_of_their_request() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for wire in [
            &b"CONNECT test:443 HTTP/1.0\r\n\r\nraw"[..],
            b"CONNECT test:443 HTTP/1.1\r\nHost: test:443\r\nConnection: close\r\n\r\nraw",
        ] {
            for status in [200, 403] {
                let service = service_fn(async |_: Request<Incoming>| {
                    Ok::<_, Infallible>(Response::builder().status(status).body(Empty::new()).unwrap())
                });
                let (result, wire) = serve(&Builder::new(), wire, service).await;
                match result.unwrap() {
                    vakya::connection::ConnectionOutcome::Upgraded(tunnel) => {
                        assert_eq!(status, 200);
                        assert_eq!(tunnel.read_ahead(), b"raw");
                        assert!(!wire.contains("connection: close"));
                    }
                    outcome => {
                        assert_eq!(status, 403, "{outcome:?}");
                        assert!(wire.contains("connection: close\r\n"));
                    }
                }
            }
        }
    });
}

#[test]
fn graceful_shutdown_announces_closure_unless_the_transport_is_recovered() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for recover in [false, true] {
            let control = RefCell::new(None::<vakya::connection::ConnectionControl>);
            let service = service_fn(async |_: Request<Incoming>| {
                control.borrow().as_ref().unwrap().graceful_shutdown();
                Ok::<_, Infallible>(Response::new(Empty::new()))
            });
            let (writer, bytes) = ObservedWriter::new();
            let connection = Builder::new()
                .serve_connection((reader(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n"), writer), service)
                .boxed();
            control.replace(Some(connection.control()));
            let outcome = if recover {
                connection.run_without_shutdown().await.unwrap()
            } else {
                connection.run().await.unwrap()
            };
            assert_eq!(
                matches!(outcome, vakya::connection::ConnectionOutcome::Recovered(_)),
                recover
            );
            assert_eq!(output(&bytes).contains("connection: close\r\n"), !recover);
        }
    });
}

#[test]
fn date_insertion_preserves_supplied_values_and_can_be_disabled() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for (automatic, supplied) in [(true, false), (true, true), (false, false)] {
            let service = service_fn(async |_: Request<Incoming>| {
                let mut response = Response::new(Empty::new());
                if supplied {
                    response
                        .headers_mut()
                        .insert("date", "Sun, 06 Nov 1994 08:49:37 GMT".parse().unwrap());
                }
                Ok::<_, Infallible>(response)
            });
            let (writer, bytes) = ObservedWriter::new();
            Builder::new()
                .auto_date(automatic)
                .serve_connection((reader(b"GET / HTTP/1.0\r\n\r\n"), writer), service)
                .run()
                .await
                .unwrap();
            let wire = output(&bytes);
            assert!(wire.starts_with("HTTP/1.0 200 OK"));
            let date = wire.lines().find_map(|line| line.strip_prefix("date: "));
            if supplied {
                assert_eq!(date, Some("Sun, 06 Nov 1994 08:49:37 GMT"));
            } else if automatic {
                assert!(httpdate::parse_http_date(date.unwrap()).is_ok());
            } else {
                assert!(date.is_none());
            }
        }
    });
}

#[derive(Debug)]
struct LocalError(Rc<()>);
impl std::fmt::Display for LocalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("local service failure")
    }
}
impl std::error::Error for LocalError {}

#[test]
fn service_and_body_errors_retain_local_sources() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let identity = Rc::new(());
        let service = service_fn(async |_: Request<Incoming>| -> Result<Response<Empty>, LocalError> {
            Err(LocalError(identity.clone()))
        });
        let error = Builder::new()
            .serve_connection(
                (reader(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n"), Writer::new([])),
                service,
            )
            .run()
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Service);
        let source = std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<LocalError>()
            .unwrap();
        assert!(Rc::ptr_eq(&source.0, &identity));

        struct FailedBody(Rc<()>);
        impl Body for FailedBody {
            type Data = Bytes;
            type Error = LocalError;
            async fn next_frame(&mut self) -> Result<Option<Frame<Bytes>>, LocalError> {
                Err(LocalError(self.0.clone()))
            }
        }
        let service =
            service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(FailedBody(identity.clone()))));
        let error = Builder::new()
            .serve_connection(
                (reader(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n"), Writer::new([])),
                service,
            )
            .run()
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Body);
        let source = std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<LocalError>()
            .unwrap();
        assert!(Rc::ptr_eq(&source.0, &identity));
    });
}

#[test]
fn receive_failure_preserves_source_when_service_is_still_waiting() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let service = service_fn(async |request: Request<Incoming>| -> Result<Response<Empty>, Error> {
            let _ = request.into_body().collect(8).await;
            std::future::pending().await
        });
        let input = Reader::new([
            ReadStep::Data(Bytes::from_static(
                b"POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 4\r\n\r\n",
            )),
            ReadStep::Error(io::Error::other("original read failure")),
        ]);
        let error = Builder::new()
            .serve_connection((input, Writer::new([])), service)
            .run()
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Io);
        let source = std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<io::Error>()
            .unwrap();
        assert_eq!(source.to_string(), "original read failure");
    });
}

#[test]
fn invalid_local_framing_fails_before_response_bytes_are_written() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let service = service_fn(async |_: Request<Incoming>| {
            Ok::<_, Infallible>(
                Response::builder()
                    .header("content-length", "9")
                    .body(Full::new(Bytes::from_static(b"body")))
                    .unwrap(),
            )
        });
        let (writer, bytes) = ObservedWriter::new();
        let error = Builder::new()
            .serve_connection((reader(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n"), writer), service)
            .run()
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::LocalMessage);
        assert!(bytes.borrow().is_empty());
    });
}

#[test]
fn supplied_tcp_connection_serves_a_complete_exchange() {
    use std::io::{Read, Write};
    karmaio::Runtime::new().unwrap().block_on(async {
        let listener = karmaio::net::tcp::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = std::thread::spawn(move || {
            let mut socket = std::net::TcpStream::connect(address).unwrap();
            socket
                .set_read_timeout(Some(std::time::Duration::from_secs(3)))
                .unwrap();
            socket
                .write_all(b"POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbody")
                .unwrap();
            let mut wire = String::new();
            socket.read_to_string(&mut wire).unwrap();
            wire
        });
        let (socket, _) = listener.accept().await.unwrap();
        let service =
            service_fn(async |request: Request<Incoming>| Ok::<_, Infallible>(Response::new(request.into_body())));
        Builder::new()
            .auto_date(false)
            .serve_connection(socket, service)
            .run()
            .await
            .unwrap();
        let wire = peer.join().unwrap();
        assert!(wire.starts_with("HTTP/1.1 200 OK"));
        assert!(wire.ends_with("\r\n\r\nbody"));
    });
}

#[test]
fn response_write_failure_settles_an_already_submitted_request_read() {
    use karmaio::{buf::IoBufMut, io::AsyncRead};
    use support::transport::{Gate, WriteStep};
    struct Counted {
        inner: Reader,
        calls: Rc<Cell<usize>>,
    }
    impl AsyncRead for Counted {
        async fn read<B: IoBufMut>(&mut self, buffer: B) -> BufResult<usize, B> {
            self.calls.set(self.calls.get() + 1);
            self.inner.read(buffer).await
        }
    }
    karmaio::Runtime::new().unwrap().block_on(async {
        let retained = Rc::new(RefCell::new(None));
        let service = service_fn(async |request: Request<Incoming>| -> Result<Response<Empty>, Error> {
            let mut body = request.into_body();
            assert_eq!(body.next_frame().await?.unwrap().into_data().unwrap().as_ref(), b"a");
            assert!(
                poll_fn(|cx| {
                    let mut next = pin!(body.next_frame());
                    Poll::Ready(next.as_mut().poll(cx))
                })
                .await
                .is_pending()
            );
            *retained.borrow_mut() = Some(body);
            Ok(Response::new(Empty::new()))
        });
        let complete = Gate::default();
        let writable = Gate::default();
        let calls = Rc::new(Cell::new(0));
        let input = Counted {
            calls: calls.clone(),
            inner: Reader::new([
                ReadStep::Data(Bytes::from_static(
                    b"POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 2\r\n\r\n",
                )),
                ReadStep::Data(Bytes::from_static(b"a")),
                ReadStep::Wait(complete.clone()),
                ReadStep::Error(karmaio::runtime::operation_canceled()),
            ]),
        };
        let writer = Writer::new([
            WriteStep::Wait(writable.clone()),
            WriteStep::Error(io::Error::other("original write failure")),
        ]);
        let connection = Builder::new().serve_connection((input, writer), service);
        let mut driver = pin!(connection.run());
        for _ in 0..10 {
            assert!(poll(driver.as_mut()).is_pending());
            if calls.get() == 3 {
                break;
            }
        }
        assert_eq!(calls.get(), 3);
        writable.open();
        assert!(poll(driver.as_mut()).is_pending());
        complete.open();
        let error = driver.await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Io);
        assert_eq!(
            std::error::Error::source(&error).unwrap().to_string(),
            "original write failure"
        );
        let mut body = retained.borrow_mut().take().unwrap();
        assert_eq!(body.next_frame().await.unwrap_err().kind(), ErrorKind::Canceled);
    });
}

#[test]
fn illegal_request_heads_reject_admission_and_send_errors_unless_disabled() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for (wire, limit_headers, auto_response, expected, status) in [
            (
                b"POST / HTTP/1.1\r\nHost: test\r\nContent-Length: foo\r\n\r\n".as_slice(),
                false,
                true,
                ErrorKind::InvalidMessage,
                Some("400 Bad Request"),
            ),
            (
                b"POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 3\r\nContent-Length: 4\r\n\r\n",
                false,
                true,
                ErrorKind::InvalidMessage,
                Some("400 Bad Request"),
            ),
            (
                b"GET / HTTP/1.1\r\nHost: test\r\nX: one\r\n\r\n",
                true,
                true,
                ErrorKind::Limit,
                Some("431 Request Header Fields Too Large"),
            ),
            (
                b"POST / HTTP/1.1\r\nHost: test\r\nContent-Length: foo\r\n\r\n",
                false,
                false,
                ErrorKind::InvalidMessage,
                None,
            ),
            (
                b"GET / HTTP/1.1\r\nHost: test",
                false,
                true,
                ErrorKind::InvalidMessage,
                None,
            ),
        ] {
            let calls = Cell::new(0);
            let service = service_fn(async |_: Request<Incoming>| {
                calls.set(calls.get() + 1);
                Ok::<_, Infallible>(Response::new(Empty::new()))
            });
            let (writer, bytes) = ObservedWriter::new();
            let mut builder = Builder::new();
            if limit_headers {
                builder.incoming_head_limits(128, 1);
            }
            let error = builder
                .auto_date(false)
                .auto_error_response(auto_response)
                .serve_connection((reader(wire), writer), service)
                .run()
                .await
                .unwrap_err();
            assert_eq!(error.kind(), expected);
            if limit_headers {
                assert_eq!(
                    error.detail(),
                    Some(vakya::error::ErrorDetail::IncomingLimit(
                        vakya::error::LimitKind::HeaderCount
                    ))
                );
            }
            assert_eq!(calls.get(), 0);
            if let Some(status) = status {
                let wire = output(&bytes);
                assert!(wire.starts_with(&format!("HTTP/1.1 {status}\r\n")));
                assert!(wire.contains("connection: close\r\n"));
                assert!(wire.contains("content-length: 0\r\n"));
            } else {
                assert!(bytes.borrow().is_empty());
            }
        }
    });
}

/// Serves one TCP connection while `peer` drives the client side on a thread.
fn serve_tcp<T: Send + 'static>(
    configure: impl FnOnce(&mut Builder),
    peer: impl FnOnce(std::net::TcpStream) -> T + Send + 'static,
) -> (
    Result<vakya::connection::ConnectionOutcome<impl Sized, impl Sized>, Error>,
    T,
) {
    karmaio::Runtime::new().unwrap().block_on(async move {
        let listener = karmaio::net::tcp::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = std::thread::spawn(move || peer(std::net::TcpStream::connect(address).unwrap()));
        let (stream, _) = listener.accept().await.unwrap();
        let mut builder = Builder::new();
        builder.auto_date(false);
        configure(&mut builder);
        let service = service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(Empty::new())));
        let result = builder.serve_connection(stream, service).run().await;
        (result, peer.join().unwrap())
    })
}

fn read_to_end(mut stream: std::net::TcpStream) -> String {
    use std::io::Read;
    let mut output = String::new();
    stream.read_to_string(&mut output).unwrap();
    output
}

#[test]
fn expired_idle_timeout_closes_the_connection_cleanly() {
    use std::time::{Duration, Instant};
    let started = Instant::now();
    let (result, wire) = serve_tcp(
        |builder| {
            builder.idle_timeout(Some(Duration::from_millis(20)));
        },
        read_to_end,
    );
    assert!(matches!(result.unwrap(), vakya::connection::ConnectionOutcome::Closed));
    assert_eq!(wire, "", "an idle close sends no response");
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[test]
fn every_request_restarts_the_idle_timeout() {
    use std::{
        io::{Read, Write},
        time::Duration,
    };
    const IDLE: Duration = Duration::from_millis(300);
    let (result, wire) = serve_tcp(
        |builder| {
            builder.idle_timeout(Some(IDLE));
        },
        |mut stream| {
            // Each pause is within the timeout, and together they exceed it.
            const RESPONSE: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
            let mut response = [0; RESPONSE.len()];
            for _ in 0..3 {
                std::thread::sleep(IDLE / 2);
                stream.write_all(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n").unwrap();
                stream.read_exact(&mut response).unwrap();
                assert_eq!(response, RESPONSE);
            }
            read_to_end(stream)
        },
    );
    assert!(matches!(result.unwrap(), vakya::connection::ConnectionOutcome::Closed));
    assert_eq!(wire, "", "an idle close sends no response");
}

/// Futures that are passed by value are stored twice in the future that awaits
/// them. This was once 13.8 KB, which every idle connection pays for.
#[test]
fn connections_are_small_enough_to_keep_many() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let listener = karmaio::net::tcp::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let service = service_fn(async |_: Request<Incoming>| {
            Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"hello"))))
        });
        let connection = Builder::new().serve_connection(stream, service);
        let size = std::mem::size_of_val(&connection);
        assert!(size <= 4608, "{size} bytes");
    });
}

#[test]
fn head_timeout_starts_at_the_first_byte_not_during_idle() {
    use std::{io::Write, time::Duration};
    let (result, wire) = serve_tcp(
        |builder| {
            builder
                .idle_timeout(Some(Duration::from_secs(10)))
                .head_timeout(Some(Duration::from_millis(50)));
        },
        |mut stream| {
            // Idle for longer than the head budget before sending a prompt head.
            std::thread::sleep(Duration::from_millis(150));
            stream
                .write_all(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
                .unwrap();
            read_to_end(stream)
        },
    );
    result.unwrap();
    assert!(wire.starts_with("HTTP/1.1 200 OK\r\n"), "{wire}");
}

#[test]
fn trickled_head_gets_408_and_fails_with_a_head_timeout() {
    use std::{io::Write, time::Duration};
    for auto_error_response in [true, false] {
        let (result, wire) = serve_tcp(
            move |builder| {
                builder
                    .idle_timeout(Some(Duration::from_secs(10)))
                    .head_timeout(Some(Duration::from_millis(30)))
                    .auto_error_response(auto_error_response);
            },
            |mut stream| {
                stream.write_all(b"GET / HTTP/1.1\r\n").unwrap();
                read_to_end(stream)
            },
        );
        let error = result.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Timeout);
        assert_eq!(
            error.detail(),
            Some(vakya::error::ErrorDetail::Timeout(vakya::error::TimeoutPhase::Head))
        );
        if auto_error_response {
            assert!(wire.starts_with("HTTP/1.1 408 Request Timeout\r\n"), "{wire}");
            assert!(wire.contains("connection: close\r\n"), "{wire}");
        } else {
            assert_eq!(wire, "");
        }
    }
}
