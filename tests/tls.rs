#![cfg(all(
    feature = "tls",
    feature = "client",
    feature = "server",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod support;
use bytes::Bytes;
use karmaio::{
    buf::{BufResult, IoBuf, IoBufMut, IoVectoredBuf},
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, IntoOwnedSplit},
    net::tcp::{TcpListener, TcpStream},
    runtime::spawn_local,
    tls::{ClientTlsStream, ServerTlsStream, TlsAcceptor, TlsConnector},
};
use std::{
    cell::Cell,
    convert::Infallible,
    future::{Future, poll_fn},
    pin::pin,
    rc::Rc,
    sync::Arc,
    task::Poll,
};
use support::future::pair;
use support::transport::Gate;
use vakya::{
    Request, Response,
    body::{Body, BodyExt, Empty, Frame, Incoming, SizeHint, TrailerHint},
    client::{ResponseEvent, conn::http1::Builder as Client},
    connection::ConnectionOutcome,
    error::ErrorKind,
    server::{conn::http1::Builder as Server, with_context},
    service::service_fn,
    tls::{HTTP_11_ALPN, TlsInfo, rustls},
};

fn decode_hex(input: &str) -> Vec<u8> {
    let mut high = None;
    let mut bytes = Vec::with_capacity(input.len() / 2);
    for byte in input.bytes().filter(|byte| !byte.is_ascii_whitespace()) {
        let value = match byte {
            b'0'..=b'9' => byte - b'0',
            b'a'..=b'f' => byte - b'a' + 10,
            _ => panic!("invalid hexadecimal fixture"),
        };
        match high.take() {
            Some(high) => bytes.push((high << 4) | value),
            None => high = Some(value),
        }
    }
    assert!(high.is_none(), "hexadecimal fixture has an incomplete byte");
    bytes
}

fn configs(alpn: Option<&[u8]>) -> (Arc<rustls::ClientConfig>, Arc<rustls::ServerConfig>) {
    let provider = Arc::new(rustls_graviola::default_provider());
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(decode_hex(include_str!(
            "fixtures/tls/ca.der.hex"
        ))))
        .unwrap();
    let mut client = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(rustls::pki_types::PrivatePkcs8KeyDer::from(decode_hex(
        include_str!("fixtures/tls/localhost-key.der.hex"),
    )));
    let mut server = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![rustls::pki_types::CertificateDer::from(decode_hex(include_str!(
                "fixtures/tls/localhost.der.hex"
            )))],
            key,
        )
        .unwrap();
    client.alpn_protocols = alpn.into_iter().map(<[u8]>::to_vec).collect();
    server.alpn_protocols = client.alpn_protocols.clone();
    (Arc::new(client), Arc::new(server))
}

async fn connected(alpn: Option<&[u8]>) -> (ClientTlsStream<TcpStream>, ServerTlsStream<TcpStream>) {
    connected_with(alpn, |socket| socket).await
}

async fn connected_with<I: AsyncRead + AsyncWrite>(
    alpn: Option<&[u8]>,
    wrap: impl FnOnce(TcpStream) -> I,
) -> (ClientTlsStream<I>, ServerTlsStream<TcpStream>) {
    let (client, server) = configs(alpn);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let accept = spawn_local(async move {
        let (socket, _) = listener.accept().await.unwrap();
        TlsAcceptor::new(server).accept(socket).await.unwrap()
    });
    let socket = TcpStream::connect(address).await.unwrap();
    let client = TlsConnector::new(client)
        .connect("localhost".try_into().unwrap(), wrap(socket))
        .await
        .unwrap();
    (client, accept.await.unwrap())
}

// Send the client's TLS close notification and TCP FIN, but retain the socket
// until the server finishes its reciprocal shutdown. Closing it earlier can
// reset the server's final TLS write on Windows. This synchronization belongs
// to tests that require both peers to report a clean close, not HTTP policy.
struct HoldClose<I> {
    inner: I,
    peer_closed: Gate,
}

impl<I: AsyncRead> AsyncRead for HoldClose<I> {
    async fn read<B: IoBufMut>(&mut self, buffer: B) -> BufResult<usize, B> {
        self.inner.read(buffer).await
    }
}

impl<I: AsyncWrite> AsyncWrite for HoldClose<I> {
    async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
        self.inner.write(buffer).await
    }

    async fn write_vectored<B: IoVectoredBuf>(&mut self, buffers: B) -> BufResult<usize, B> {
        self.inner.write_vectored(buffers).await
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush().await
    }

    async fn shutdown(&mut self) -> std::io::Result<()> {
        self.inner.shutdown().await?;
        self.peer_closed.wait().await;
        Ok(())
    }
}

impl<I: IntoOwnedSplit> IntoOwnedSplit for HoldClose<I> {
    type ReadHalf = I::ReadHalf;
    type WriteHalf = HoldClose<I::WriteHalf>;

    fn into_split(self) -> (Self::ReadHalf, Self::WriteHalf) {
        let (reader, writer) = self.inner.into_split();
        (
            reader,
            HoldClose {
                inner: writer,
                peer_closed: self.peer_closed,
            },
        )
    }
}

fn request<B>(body: B) -> Request<B> {
    Request::builder()
        .uri("/")
        .header("host", "localhost")
        .body(body)
        .unwrap()
}

fn metadata(info: &TlsInfo, alpn: Option<&[u8]>, server: bool) {
    assert_eq!(info.alpn_protocol(), alpn);
    assert!(info.protocol_version().is_some());
    assert!(info.cipher_suite().is_some());
    assert!(info.handshake_kind().is_some());
    assert_eq!(info.server_name(), server.then_some("localhost"));
}

fn assert_closed<R, W>(result: Result<ConnectionOutcome<R, W>, vakya::error::Error>, role: &str, alpn: Option<&[u8]>) {
    match result {
        Ok(ConnectionOutcome::Closed) => {}
        Ok(ConnectionOutcome::Upgraded(_)) => panic!("{role}, ALPN {alpn:?}: unexpected upgrade"),
        Ok(ConnectionOutcome::Recovered(_)) => panic!("ordinary run must shut down"),
        Ok(ConnectionOutcome::UpgradeClaimed(_)) => {
            panic!("{role}, ALPN {alpn:?}: unexpected claimed upgrade")
        }
        Ok(outcome) => panic!("{role}, ALPN {alpn:?}: unexpected outcome {outcome:?}"),
        Err(error) => {
            // Public error formatting deliberately hides external source details.
            // Include them explicitly here to diagnose platform-specific failures.
            let mut details = format!("{role}, ALPN {alpn:?}: {error:?}");
            let mut source = std::error::Error::source(&error);
            while let Some(error) = source {
                details.push_str(&format!("\ncaused by: {error:?}"));
                if let Some(error) = error.downcast_ref::<std::io::Error>() {
                    details.push_str(&format!(
                        " (kind: {:?}, OS code: {:?})",
                        error.kind(),
                        error.raw_os_error()
                    ));
                }
                source = error.source();
            }
            panic!("{details}");
        }
    }
}

#[test]
fn supplied_tls_reuses_http_and_attaches_metadata_to_every_head() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for alpn in [None, Some(HTTP_11_ALPN)] {
            let peer_closed = Gate::default();
            let (client, server) = connected_with(alpn, |inner| HoldClose {
                inner,
                peer_closed: peer_closed.clone(),
            })
            .await;
            let service = with_context(async move |request, mut context| {
                metadata(request.extensions().get::<TlsInfo>().unwrap(), alpn, true);
                context
                    .send_informational(Response::builder().status(103).body(()).unwrap())
                    .await
                    .unwrap();
                Ok::<_, Infallible>(Response::new(Empty::new()))
            });
            let server = Server::new().serve_tls(server, service).unwrap();
            let serving = spawn_local(server.run());
            let (sender, client) = Client::new().handshake_tls::<_, Empty>(client).unwrap();
            let control = client.control();
            let driving = spawn_local(client.run());
            for _ in 0..2 {
                let mut pending = sender.start_request(request(Empty::new())).await.unwrap();
                let Some(ResponseEvent::Informational(head)) = pending.next_event().await.unwrap() else {
                    panic!("missing informational");
                };
                metadata(head.extensions().get::<TlsInfo>().unwrap(), alpn, false);
                let final_head = pending.response().await.unwrap();
                metadata(final_head.extensions().get::<TlsInfo>().unwrap(), alpn, false);
            }
            control.graceful_shutdown();
            drop(sender);
            let server_result = serving.await.unwrap();
            peer_closed.open();
            assert_closed(driving.await.unwrap(), "client", alpn);
            assert_closed(server_result, "server", alpn);
        }
    });
}

#[test]
fn incompatible_alpn_is_rejected_before_http_admission() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (client, server) = connected(Some(b"h2")).await;
        let service = service_fn(async |_: Request<Incoming>| {
            panic!("incompatible TLS stream reached service");
            #[allow(unreachable_code)]
            Ok::<_, Infallible>(Response::new(Empty::new()))
        });
        assert_eq!(
            Client::new().handshake_tls::<_, Empty>(client).err().unwrap().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            Server::new().serve_tls(server, service).err().unwrap().kind(),
            ErrorKind::Unsupported
        );
    });
}

struct Delayed {
    gate: Gate,
    recycled: Rc<Cell<usize>>,
    sent: bool,
}
impl Body for Delayed {
    type Data = Bytes;
    type Error = Infallible;
    async fn next_frame(&mut self) -> Result<Option<Frame<Bytes>>, Infallible> {
        if self.sent {
            return Ok(None);
        }
        self.gate.wait().await;
        self.sent = true;
        Ok(Some(Frame::data(Bytes::from_static(b"duplex"))))
    }
    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(if self.sent { 0 } else { 6 })
    }
    fn trailer_hint(&self) -> TrailerHint {
        TrailerHint::None
    }
    fn recycle(&mut self, _: Bytes) {
        self.recycled.set(self.recycled.get() + 1);
    }
}

#[test]
fn encrypted_echo_keeps_upload_alive_after_early_final_head() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let peer_closed = Gate::default();
        let (client, server) = connected_with(Some(HTTP_11_ALPN), |inner| HoldClose {
            inner,
            peer_closed: peer_closed.clone(),
        })
        .await;
        let calls = Cell::new(0);
        let service = service_fn(async |request: Request<Incoming>| {
            calls.set(calls.get() + 1);
            Ok::<_, Infallible>(Response::new(request.into_body()))
        });
        let server = Server::new().serve_tls(server, service).unwrap();
        let gate = Gate::default();
        let recycled = Rc::new(Cell::new(0));
        let (sender, client) = Client::new().handshake_tls(client).unwrap();
        let control = client.control();
        let app = async {
            let body = Delayed {
                gate: gate.clone(),
                recycled: recycled.clone(),
                sent: false,
            };
            let response = sender.send_request(request(body)).await.unwrap();
            assert_eq!(response.status(), 200);
            assert_eq!(recycled.get(), 0);
            gate.open();
            let collected = response.into_body().collect(16).await.unwrap();
            assert_eq!(collected.bytes().as_ref(), b"duplex");
            control.graceful_shutdown();
            drop(sender);
        };
        let serving = async {
            let result = server.run().await;
            peer_closed.open();
            result
        };
        let ((client, server), ()) = pair(pair(client.run(), serving), app).await;
        assert_closed(client, "client", Some(HTTP_11_ALPN));
        assert_closed(server, "server", Some(HTTP_11_ALPN));
        assert_eq!(recycled.get(), 1);
        assert_eq!(calls.get(), 1);
    });
}

#[test]
fn tls_handoff_preserves_encrypted_io_for_upgrade_and_connect() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for tunnel in [false, true] {
            let (client, server) = connected(Some(HTTP_11_ALPN)).await;
            let service = service_fn(async |_: Request<Incoming>| {
                let response = if tunnel {
                    Response::builder().status(200)
                } else {
                    Response::builder()
                        .status(101)
                        .header("connection", "upgrade")
                        .header("upgrade", "test/1")
                };
                Ok::<_, Infallible>(response.body(Empty::new()).unwrap())
            });
            let server = Server::new().serve_tls(server, service).unwrap();
            let (sender, client) = Client::new().handshake_tls(client).unwrap();
            let request = if tunnel {
                Request::builder()
                    .method("CONNECT")
                    .uri("localhost:443")
                    .header("host", "localhost:443")
            } else {
                Request::builder()
                    .uri("/")
                    .header("host", "localhost")
                    .header("connection", "upgrade")
                    .header("upgrade", "test/1")
            };
            let pending = sender.start_request(request.body(Empty::new()).unwrap()).await.unwrap();
            let ((server, client), response) = pair(pair(server.run(), client.run()), pending.response()).await;
            assert!(response.unwrap().extensions().get::<TlsInfo>().is_some());
            let ConnectionOutcome::Upgraded(mut server) = server.unwrap() else {
                panic!("missing server handoff");
            };
            let ConnectionOutcome::Upgraded(mut client) = client.unwrap() else {
                panic!("missing client handoff");
            };
            let (sent, read) = pair(
                server.write_all(Bytes::from_static(b"ping")),
                client.read_exact(Vec::with_capacity(4)),
            )
            .await;
            sent.0.unwrap();
            assert_eq!(read.1, b"ping");
            read.0.unwrap();
            let (sent, read) = pair(
                client.write_all(Bytes::from_static(b"pong")),
                server.read_exact(Vec::with_capacity(4)),
            )
            .await;
            sent.0.unwrap();
            assert_eq!(read.1, b"pong");
            read.0.unwrap();
            let (a, b) = pair(client.shutdown(), server.shutdown()).await;
            a.unwrap();
            b.unwrap();
        }
    });
}

#[test]
fn abort_settles_a_pending_decrypted_read() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (_client, server) = connected(Some(HTTP_11_ALPN)).await;
        let service = service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(Empty::new())));
        let server = Server::new().serve_tls(server, service).unwrap();
        let control = server.control();
        let mut run = pin!(server.run());
        assert!(poll_fn(|cx| Poll::Ready(run.as_mut().poll(cx))).await.is_pending());
        control.abort();
        assert_eq!(run.await.unwrap_err().kind(), ErrorKind::Canceled);
    });
}

#[test]
fn tls_protocol_failure_retains_the_original_rustls_source() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (client, server) = connected(Some(HTTP_11_ALPN)).await;
        let (mut raw, _) = server.into_parts().unwrap();
        let (sender, client) = Client::new().handshake_tls::<_, Empty>(client).unwrap();
        let pending = sender.start_request(request(Empty::new())).await.unwrap();
        let peer = async {
            assert_ne!(raw.read(Vec::with_capacity(1024)).await.0.unwrap(), 0);
            raw.write_all(Bytes::from_static(b"HTTP/1.1 200 OK\r\n\r\n"))
                .await
                .0
                .unwrap();
        };
        let (driver, (response, ())) = pair(client.run(), pair(pending.response(), peer)).await;
        for error in [driver.err().unwrap(), response.err().unwrap().into_error()] {
            assert_eq!(error.kind(), ErrorKind::Tls);
            let source = std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<std::io::Error>()
                .unwrap();
            assert!(source.get_ref().unwrap().is::<rustls::Error>());
        }
    });
}

#[test]
fn connect_tunnel_supports_tls_and_a_nested_http_connection() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, accepted) = pair(TcpStream::connect(listener.local_addr().unwrap()), listener.accept()).await;
        let server = Server::new().serve_connection(
            accepted.unwrap().0,
            service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(Empty::new()))),
        );
        let (sender, client) = Client::new().handshake(client.unwrap());
        let pending = sender
            .start_request(
                Request::builder()
                    .method("CONNECT")
                    .uri("localhost:443")
                    .header("host", "localhost:443")
                    .body(Empty::new())
                    .unwrap(),
            )
            .await
            .unwrap();
        let ((server, client), response) = pair(pair(server.run(), client.run()), pending.response()).await;
        assert_eq!(response.unwrap().status(), 200);
        let ConnectionOutcome::Upgraded(server) = server.unwrap() else {
            panic!("missing server tunnel")
        };
        let ConnectionOutcome::Upgraded(client) = client.unwrap() else {
            panic!("missing client tunnel")
        };
        let (client_config, server_config) = configs(Some(HTTP_11_ALPN));
        let connector = TlsConnector::new(client_config);
        let acceptor = TlsAcceptor::new(server_config);
        let peer_closed = Gate::default();
        let (client, server) = pair(
            connector.connect(
                "localhost".try_into().unwrap(),
                HoldClose {
                    inner: client,
                    peer_closed: peer_closed.clone(),
                },
            ),
            acceptor.accept(server),
        )
        .await;
        let server = Server::new()
            .serve_tls(
                server.unwrap(),
                with_context(async |request, context| {
                    assert_eq!(request.uri(), "/nested");
                    assert!(request.extensions().get::<TlsInfo>().is_some());
                    context.close_connection();
                    Ok::<_, Infallible>(Response::new(vakya::body::Full::new(Bytes::from_static(
                        b"through the tunnel",
                    ))))
                }),
            )
            .unwrap();
        let serving = spawn_local(async move {
            let result = server.run().await;
            peer_closed.open();
            result
        });
        let (sender, client) = Client::new().handshake_tls::<_, Empty>(client.unwrap()).unwrap();
        let (result, body) = pair(client.run(), async {
            let response = sender
                .send_request(
                    Request::builder()
                        .uri("/nested")
                        .header("host", "localhost")
                        .body(Empty::new())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert!(response.extensions().get::<TlsInfo>().is_some());
            response.into_body().collect(64).await.unwrap()
        })
        .await;
        assert_eq!(body.as_ref(), b"through the tunnel");
        assert!(matches!(result.unwrap(), ConnectionOutcome::Closed));
        assert!(matches!(serving.await.unwrap().unwrap(), ConnectionOutcome::Closed));
    });
}

#[test]
fn graceful_server_completion_sends_tls_close_notification() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (mut client, server) = connected(Some(HTTP_11_ALPN)).await;
        let slot = Rc::new(std::cell::RefCell::new(None::<vakya::connection::ConnectionControl>));
        let service_slot = slot.clone();
        let server = Server::new()
            .serve_tls(
                server,
                service_fn(async move |_: Request<Incoming>| {
                    service_slot.borrow().as_ref().unwrap().graceful_shutdown();
                    Ok::<_, Infallible>(Response::new(Empty::new()))
                }),
            )
            .unwrap();
        *slot.borrow_mut() = Some(server.control());
        let (result, received) = pair(server.run(), async {
            client
                .write_all(Bytes::from_static(b"GET / HTTP/1.1\r\nhost: localhost\r\n\r\n"))
                .await
                .0
                .unwrap();
            let mut received = Vec::new();
            loop {
                let (result, bytes) = client.read(Vec::with_capacity(1024)).await.into_parts();
                // Rustls reports unclean TCP EOF as an error; Ok(0) proves close_notify.
                let count = result.unwrap();
                if count == 0 {
                    break;
                }
                received.extend_from_slice(&bytes[..count]);
            }
            received
        })
        .await;
        assert!(matches!(result.unwrap(), ConnectionOutcome::Closed));
        assert!(received.starts_with(b"HTTP/1.1 200"));
        assert!(received.ends_with(b"\r\n\r\n"));
    });
}

/// Reads until the server says that it is done. Rustls reports a TCP closure
/// without a TLS closing message as an error.
async fn until_close_notify(client: &mut ClientTlsStream<TcpStream>) -> std::io::Result<String> {
    let mut received = String::new();
    loop {
        let (result, bytes) = client.read(Vec::with_capacity(1024)).await.into_parts();
        if result? == 0 {
            return Ok(received);
        }
        received += std::str::from_utf8(&bytes).unwrap();
    }
}

#[test]
fn closing_while_a_read_waits_still_reaches_tls_clients() {
    use std::time::Duration;
    #[derive(Clone, Copy, Debug)]
    enum Cause {
        IdleTimeout,
        HeadTimeout,
        GracefulShutdown,
    }
    karmaio::Runtime::new().unwrap().block_on(async {
        for cause in [Cause::IdleTimeout, Cause::HeadTimeout, Cause::GracefulShutdown] {
            let (mut client, server) = connected(Some(HTTP_11_ALPN)).await;
            let service = service_fn(async |_: Request<Incoming>| Ok::<_, Infallible>(Response::new(Empty::new())));
            let mut builder = Server::new();
            match cause {
                Cause::IdleTimeout => builder.idle_timeout(Some(Duration::from_millis(20))),
                Cause::HeadTimeout => builder.head_timeout(Some(Duration::from_millis(20))),
                Cause::GracefulShutdown => &mut builder,
            };
            let server = builder.serve_tls(server, service).unwrap();
            let control = server.control();
            let (result, received) = pair(server.run(), async {
                if let Cause::HeadTimeout = cause {
                    client.write_all(&b"GET / HTTP/1.1\r\n"[..]).await.0.unwrap();
                }
                if let Cause::GracefulShutdown = cause {
                    karmaio::time::sleep(Duration::from_millis(20)).await;
                    control.graceful_shutdown();
                }
                let received = until_close_notify(&mut client).await;
                drop(client);
                received
            })
            .await;
            let received = received.unwrap_or_else(|error| panic!("{cause:?}: {error}"));
            match cause {
                Cause::HeadTimeout => {
                    assert_eq!(result.unwrap_err().kind(), vakya::error::ErrorKind::Timeout);
                    assert!(received.starts_with("HTTP/1.1 408 "), "{received:?}");
                }
                _ => {
                    assert!(matches!(result.unwrap(), ConnectionOutcome::Closed), "{cause:?}");
                    assert_eq!(received, "");
                }
            }
        }
    });
}

/// Exchange one request, then return the settled pieces of an idle connection.
async fn exchange_once(sender: &vakya::client::SendRequest<Empty>, server: &mut ServerTlsStream<TcpStream>) {
    let peer = async {
        assert_ne!(server.read(Vec::with_capacity(1024)).await.0.unwrap(), 0);
        let response = Bytes::from_static(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n");
        server.write_all(response).await.0.unwrap();
        server.flush().await.unwrap();
    };
    let (response, ()) = pair(sender.send_request(request(Empty::new())), peer).await;
    assert_eq!(response.unwrap().status(), 200);
}

#[test]
fn idle_tls_connections_observe_the_peer_closing_and_close_cleanly_themselves() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for peer_closes in [true, false] {
            let (client, mut server) = connected(Some(HTTP_11_ALPN)).await;
            let (sender, client) = Client::new().handshake_tls::<_, Empty>(client).unwrap();
            let driver = spawn_local(client.run());
            exchange_once(&sender, &mut server).await;
            if peer_closes {
                server.shutdown().await.unwrap();
                let result = driver.await.unwrap();
                assert!(sender.is_closed());
                assert_closed(result, "client", Some(HTTP_11_ALPN));
            } else {
                drop(sender);
                assert_closed(driver.await.unwrap(), "client", Some(HTTP_11_ALPN));
                // A close alert reads as a clean end; without one this fails.
                assert_eq!(server.read(Vec::with_capacity(8)).await.0.unwrap(), 0);
            }
        }
    });
}

#[test]
fn recovery_from_an_idle_tls_connection_returns_a_usable_session() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (client, mut server) = connected(Some(HTTP_11_ALPN)).await;
        let (sender, client) = Client::new().handshake_tls::<_, Empty>(client).unwrap();
        let driver = spawn_local(client.run_without_shutdown());
        exchange_once(&sender, &mut server).await;
        drop(sender);
        let ConnectionOutcome::Recovered(mut parts) = driver.await.unwrap().unwrap() else {
            panic!("missing recovered transport")
        };
        parts.writer.write_all(Bytes::from_static(b"ping")).await.0.unwrap();
        parts.writer.flush().await.unwrap();
        let (count, bytes) = server.read(Vec::with_capacity(8)).await.into_parts();
        assert_eq!((count.unwrap(), bytes.as_slice()), (4, b"ping".as_slice()));
        server.write_all(Bytes::from_static(b"pong")).await.0.unwrap();
        server.flush().await.unwrap();
        let (count, bytes) = parts.reader.read(Vec::with_capacity(8)).await.into_parts();
        assert_eq!((count.unwrap(), bytes.as_slice()), (4, b"pong".as_slice()));
    });
}
