#![cfg(feature = "client")]
mod support;
use bytes::Bytes;
use karmaio::{
    buf::{BufResult, IoBuf, IoVectoredBuf},
    io::AsyncWrite,
};
use std::{cell::Cell, convert::Infallible, io, pin::pin, rc::Rc, task::Poll};
use support::future::{pair, poll};
use support::transport::{Gate, ReadStep, Reader, WriteStep, Writer, answering};
use support::transport::{ObservedWriter, output};
#[cfg(feature = "server")]
use vakya::Response;
use vakya::{
    HeaderMap, Request,
    body::{Body, BodyExt, Empty, Frame, Full, SizeHint, TrailerHint},
    client::{CloseReason, ExchangeOutcome, SendError, conn::http1::Builder},
    error::ErrorKind,
};

fn reader(bytes: &'static [u8]) -> Reader {
    Reader::new([ReadStep::Data(Bytes::from_static(bytes))])
}

fn request<B>(body: B) -> Request<B> {
    Request::builder()
        .method("POST")
        .uri("/upload")
        .header("host", "test")
        .body(body)
        .unwrap()
}

#[test]
fn unsolicited_read_ahead_never_becomes_a_later_response() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for framing in [
            "Content-Length: 0\r\n\r\n",
            "Content-Length: 1\r\n\r\nx",
            "Transfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n",
        ] {
            let wire = Bytes::from(format!(
                "HTTP/1.1 200 OK\r\n{framing}HTTP/1.1 201 Created\r\nContent-Length: 6\r\n\r\nPOISON"
            ));
            let (writer, output) = ObservedWriter::new();
            let (sender, driver) = Builder::new().handshake(answering(Reader::new([ReadStep::Data(wire)]), writer));
            let app = async {
                let mut pending = sender.start_request(request(Empty::new())).await.unwrap();
                let completion = pending.take_completion().unwrap();
                let response = pending.response().await.unwrap();
                assert_eq!(response.status(), 200);
                response.into_body().collect(1).await.unwrap();
                assert_eq!(completion.await.unwrap_err().kind(), ErrorKind::InvalidMessage);
                assert!(sender.send_request(request(Empty::new())).await.is_err());
            };
            let (result, ()) = pair(driver.run(), app).await;
            assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidMessage);
            assert_eq!(
                String::from_utf8(output.borrow().clone())
                    .unwrap()
                    .matches("POST /upload")
                    .count(),
                1
            );
        }
    });
}

#[test]
fn preserved_response_header_case_is_reused_when_forwarded() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let input = Reader::new([
            ReadStep::Data(Bytes::from_static(
                b"HTTP/1.1 200 OK\r\nhOsT: upstream.test\r\nx-WeIrD: one\r\nX-WEIRD: two\r\nContent-Length: 0\r\n\r\n",
            )),
            ReadStep::Data(Bytes::from_static(
                b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n",
            )),
        ]);
        let (writer, bytes) = ObservedWriter::new();
        let (sender, driver) = Builder::new()
            .preserve_header_case(true)
            .handshake(answering(input, writer));
        let app = async {
            let response = sender.send_request(request(Empty::new())).await.unwrap();
            let (parts, body) = response.into_parts();
            body.collect(0).await.unwrap();

            let mut forwarded = Request::builder()
                .method("GET")
                .uri("/forwarded")
                .body(Empty::new())
                .unwrap();
            *forwarded.headers_mut() = parts.headers;
            *forwarded.extensions_mut() = parts.extensions;
            let response = sender.send_request(forwarded).await.unwrap();
            assert_eq!(response.status(), 204);
        };
        let (result, ()) = pair(driver.run(), app).await;
        result.unwrap();

        let wire = output(&bytes);
        assert!(wire.contains("\r\nhOsT: upstream.test\r\n"));
        assert!(wire.contains("\r\nx-WeIrD: one\r\n"));
        assert!(wire.contains("\r\nX-WEIRD: two\r\n"));
        assert!(wire.contains("\r\nContent-Length: 0\r\n"));
    });
}

#[test]
fn non_canonical_reason_phrases_are_recorded_on_responses() {
    use vakya::ext::ReasonPhrase;

    karmaio::Runtime::new().unwrap().block_on(async {
        let input = Reader::new(
            [
                &b"HTTP/1.1 200 Fine By Me\r\nContent-Length: 0\r\n\r\n"[..],
                b"HTTP/1.1 299 Custom\r\nContent-Length: 0\r\n\r\n",
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
                b"HTTP/1.1 204\r\nConnection: close\r\n\r\n",
            ]
            .map(|step| ReadStep::Data(Bytes::from_static(step))),
        );
        let (writer, _) = ObservedWriter::new();
        let (sender, driver) = Builder::new().handshake(answering(input, writer));
        let app = async {
            let mut phrases = Vec::new();
            for _ in 0..4 {
                let response = sender.send_request(request(Empty::new())).await.unwrap();
                phrases.push(
                    response
                        .extensions()
                        .get::<ReasonPhrase>()
                        .map(|phrase| phrase.as_bytes().to_vec()),
                );
                response.into_body().collect(0).await.unwrap();
            }
            phrases
        };
        let (result, phrases) = pair(driver.run(), app).await;
        result.unwrap();
        assert_eq!(
            phrases,
            [Some(b"Fine By Me".to_vec()), Some(b"Custom".to_vec()), None, None]
        );
    });
}

#[cfg(feature = "server")]
#[test]
fn forwarded_reason_phrase_is_written_by_the_server() {
    use vakya::{body::Incoming, server::conn::http1::Builder as ServerBuilder, service::service_fn};

    karmaio::Runtime::new().unwrap().block_on(async {
        let upstream = reader(b"HTTP/1.1 418 Short And Stout\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        let (writer, _) = ObservedWriter::new();
        let (sender, driver) = Builder::new().handshake(answering(upstream, writer));
        let service = service_fn(async |_request: vakya::Request<Incoming>| {
            let (parts, body) = sender.send_request(request(Empty::new())).await.unwrap().into_parts();
            body.collect(0).await.unwrap();
            Ok::<_, Infallible>(Response::from_parts(parts, Empty::new()))
        });
        let (downstream, bytes) = ObservedWriter::new();
        let server = ServerBuilder::new()
            .half_close(true)
            .auto_date(false)
            .serve_connection(
                (
                    reader(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"),
                    downstream,
                ),
                service,
            )
            .run();
        let (client, server) = pair(driver.run(), server).await;
        client.unwrap();
        server.unwrap();
        assert!(output(&bytes).starts_with("HTTP/1.1 418 Short And Stout\r\n"));
    });
}

#[test]
fn title_case_headers_applies_to_generated_fields_and_trailers() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let input = reader(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n");
        let (writer, bytes) = ObservedWriter::new();
        let mut builder = Builder::new();
        builder.title_case_headers(true);
        let (sender, driver) = builder.handshake(answering(input, writer));
        let app = async {
            let mut trailers = HeaderMap::new();
            trailers.insert("x-upload-checksum", "complete".parse().unwrap());
            let request = Request::builder()
                .method("POST")
                .uri("/title-case")
                .header("host", "test")
                .header("x-proxy-field", "yes")
                .header("connection", "close")
                .body(Empty::new().with_trailers(trailers))
                .unwrap();
            let response = sender.send_request(request).await.unwrap();
            assert_eq!(response.status(), 204);
        };
        let (result, ()) = pair(driver.run(), app).await;
        result.unwrap();

        let wire = output(&bytes);
        assert!(wire.contains("\r\nHost: test\r\n"));
        assert!(wire.contains("\r\nX-Proxy-Field: yes\r\n"));
        assert!(wire.contains("\r\nConnection: close\r\n"));
        assert!(wire.contains("\r\nTransfer-Encoding: chunked\r\n"));
        assert!(wire.ends_with("\r\n\r\n0\r\nX-Upload-Checksum: complete\r\n\r\n"));
    });
}

#[test]
fn reservations_are_bounded_cancel_safe_and_recover_unsubmitted_requests() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (sender, driver) = Builder::new().handshake::<_, Full<Bytes>>((reader(b""), Writer::limited(8)));
        assert!(sender.is_ready());
        assert!(!sender.is_closed());
        let permit = sender.try_reserve().unwrap();
        assert!(!sender.is_ready());
        let error = sender.try_reserve().err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Busy);
        assert_eq!(
            error.detail(),
            Some(vakya::error::ErrorDetail::Busy(
                vakya::error::BusyReason::RequestAdmission
            ))
        );
        drop(permit);
        assert!(sender.is_ready());
        let permit = sender.try_reserve().unwrap();
        {
            // A canceled waiter leaves the queue without taking admission.
            let mut canceled = pin!(sender.reserve());
            assert!(poll(canceled.as_mut()).is_pending());
        }
        let mut first = pin!(sender.reserve());
        let mut second = pin!(sender.reserve());
        assert!(poll(first.as_mut()).is_pending());
        assert!(poll(second.as_mut()).is_pending());
        drop(permit);
        // Releasing admission reserves it for the oldest waiter, even before
        // that future is polled again, and later waiters keep waiting.
        assert!(!sender.is_ready());
        assert_eq!(sender.try_reserve().err().unwrap().kind(), ErrorKind::Busy);
        assert!(poll(second.as_mut()).is_pending());
        let permit = first.await.unwrap();
        drop(permit);
        let waiting = second;
        let permit = waiting.await.unwrap();
        drop(driver);
        assert!(sender.is_closed());
        assert!(!sender.is_ready());
        assert_eq!(sender.try_reserve().err().unwrap().kind(), ErrorKind::Closed);
        let error = permit
            .send(request(Full::new(Bytes::from_static(b"still mine"))))
            .err()
            .unwrap();
        assert_eq!(error.error().kind(), ErrorKind::Closed);
        assert_eq!(
            error
                .into_parts()
                .0
                .into_body()
                .collect(20)
                .await
                .unwrap()
                .bytes()
                .as_ref(),
            b"still mine"
        );
        assert_eq!(sender.reserve().await.err().unwrap().kind(), ErrorKind::Closed);
        let error = sender
            .send_request(request(Full::new(Bytes::from_static(b"recover convenience"))))
            .await
            .unwrap_err();
        let vakya::client::SendError::Submission(error) = error else {
            panic!("request ownership was never transferred");
        };
        assert_eq!(
            error
                .into_parts()
                .0
                .into_body()
                .collect(32)
                .await
                .unwrap()
                .bytes()
                .as_ref(),
            b"recover convenience"
        );
    });
}

struct Delayed<'a> {
    gate: Gate,
    produced: &'a Cell<bool>,
    recycled: &'a Cell<usize>,
}
impl Body for Delayed<'_> {
    type Data = Bytes;
    type Error = Infallible;
    async fn next_frame(&mut self) -> Result<Option<Frame<Bytes>>, Infallible> {
        if self.produced.get() {
            return Ok(None);
        }
        self.gate.wait().await;
        self.produced.set(true);
        Ok(Some(Frame::data(Bytes::from_static(b"upload"))))
    }
    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(if self.produced.get() { 0 } else { 6 })
    }
    fn trailer_hint(&self) -> TrailerHint {
        TrailerHint::None
    }
    fn recycle(&mut self, _: Bytes) {
        self.recycled.set(self.recycled.get() + 1);
    }
}

#[test]
fn early_finals_preserve_borrowed_uploads_and_reuse_waits_for_both_directions() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for status in [200, 400] {
            let gate = Gate::default();
            let produced = Cell::new(false);
            let recycled = Cell::new(0);
            let wire = Bytes::from(format!("HTTP/1.1 {status} Response\r\nContent-Length: 2\r\n\r\nok"));
            let next_response = Gate::default();
            let (writer, bytes) = ObservedWriter::new();
            let (sender, driver) = Builder::new().handshake(answering(
                Reader::new([
                    ReadStep::Data(wire),
                    ReadStep::Wait(next_response.clone()),
                    ReadStep::Data(Bytes::from_static(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )),
                ]),
                writer,
            ));
            let mut pending = sender
                .start_request(request(Delayed {
                    gate: gate.clone(),
                    produced: &produced,
                    recycled: &recycled,
                }))
                .await
                .unwrap();
            let mut completion = pin!(pending.take_completion().unwrap());
            let mut driver = pin!(driver.run());
            let mut response = pin!(pending.response());
            assert!(poll(driver.as_mut()).is_pending());
            assert!(poll(driver.as_mut()).is_pending()); // The peer answered.
            let Poll::Ready(Ok(response)) = poll(response.as_mut()) else {
                panic!("early head missing")
            };
            assert_eq!(response.status().as_u16(), status);
            assert!(!produced.get());
            assert!(poll(completion.as_mut()).is_pending());
            let mut reserve = pin!(sender.reserve());
            assert!(poll(reserve.as_mut()).is_pending());
            let mut collect = pin!(response.into_body().collect(8));
            assert!(poll(collect.as_mut()).is_pending());
            assert!(poll(driver.as_mut()).is_pending());
            let mut collected = None;
            for _ in 0..10 {
                assert!(poll(driver.as_mut()).is_pending());
                if let Poll::Ready(result) = poll(collect.as_mut()) {
                    collected = Some(result.unwrap());
                    break;
                }
            }
            assert_eq!(collected.expect("body completed").bytes().as_ref(), b"ok");
            assert!(poll(driver.as_mut()).is_pending());
            assert!(poll(reserve.as_mut()).is_pending());
            assert!(poll(completion.as_mut()).is_pending());
            gate.open();
            assert!(poll(driver.as_mut()).is_pending());
            assert!(produced.get());
            assert_eq!(recycled.get(), 1);
            assert_eq!(completion.await.unwrap(), ExchangeOutcome::Reusable);
            let permit = reserve.await.unwrap();
            let pending = permit
                .send(request(Delayed {
                    gate,
                    produced: &produced,
                    recycled: &recycled,
                }))
                .unwrap();
            assert!(poll(driver.as_mut()).is_pending());
            next_response.open();
            let (result, response) = pair(driver, pending.response()).await;
            result.unwrap();
            response.unwrap();
            assert!(output(&bytes).contains("\r\n\r\nupload"));
        }
    });
}

#[test]
fn request_resources_outlive_completed_upload_until_receive_settles() {
    struct RetainedBody<'a> {
        body: Full<Bytes>,
        finished: &'a Cell<bool>,
        dropped: &'a Cell<bool>,
        extension_dropped: &'a std::sync::atomic::AtomicBool,
    }
    impl Body for RetainedBody<'_> {
        type Data = Bytes;
        type Error = Infallible;
        async fn next_frame(&mut self) -> Result<Option<Frame<Bytes>>, Infallible> {
            let frame = self.body.next_frame().await?;
            self.finished.set(frame.is_none());
            Ok(frame)
        }
        fn size_hint(&self) -> SizeHint {
            self.body.size_hint()
        }
        fn trailer_hint(&self) -> TrailerHint {
            TrailerHint::None
        }
    }
    impl Drop for RetainedBody<'_> {
        fn drop(&mut self) {
            assert!(!self.extension_dropped.load(std::sync::atomic::Ordering::Relaxed));
            self.dropped.set(true);
        }
    }
    #[derive(Clone)]
    struct RetainedExtension(std::sync::Arc<std::sync::atomic::AtomicBool>);
    impl Drop for RetainedExtension {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    karmaio::Runtime::new().unwrap().block_on(async {
        let finished = Cell::new(false);
        let dropped = Cell::new(false);
        let extension_dropped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let gate = Gate::default();
        let (sender, driver) = Builder::new().handshake(answering(
            Reader::new([
                ReadStep::Data(Bytes::from_static(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n")),
                ReadStep::Wait(gate.clone()),
                ReadStep::Data(Bytes::from_static(b"y")),
            ]),
            Writer::new([]),
        ));
        let shutdown = driver.control();
        let mut request = request(RetainedBody {
            body: Full::new(Bytes::from_static(b"x")),
            finished: &finished,
            dropped: &dropped,
            extension_dropped: &extension_dropped,
        });
        request
            .extensions_mut()
            .insert(RetainedExtension(extension_dropped.clone()));
        let mut pending = sender.start_request(request).await.unwrap();
        let mut completion = pin!(pending.take_completion().unwrap());
        let mut driver = pin!(driver.run());
        assert!(poll(driver.as_mut()).is_pending());
        let response = pending.response().await.unwrap();
        let mut collect = pin!(response.into_body().collect(1));
        assert!(poll(collect.as_mut()).is_pending());
        assert!(poll(driver.as_mut()).is_pending());

        assert!(finished.get());
        assert!(!dropped.get());
        assert!(!extension_dropped.load(std::sync::atomic::Ordering::Relaxed));
        assert!(poll(completion.as_mut()).is_pending());
        assert!(!sender.is_ready());

        gate.open();
        let observe = async {
            assert_eq!(collect.await.unwrap().bytes().as_ref(), b"y");
            assert_eq!(completion.await.unwrap(), ExchangeOutcome::Reusable);
            assert!(dropped.get());
            assert!(extension_dropped.load(std::sync::atomic::Ordering::Relaxed));
            shutdown.graceful_shutdown();
        };
        pair(driver, observe).await.0.unwrap();
    });
}

#[test]
fn explicit_upload_abort_after_final_delivery_retires_connection() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let produced = Cell::new(false);
        let recycled = Cell::new(0);
        let (sender, driver) = Builder::new().handshake(answering(
            reader(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n"),
            Writer::limited(128),
        ));
        let mut pending = sender
            .start_request(request(Delayed {
                gate: Gate::default(),
                produced: &produced,
                recycled: &recycled,
            }))
            .await
            .unwrap();
        let completion = pending.take_completion().unwrap();
        let control = pending.control();
        let mut driver = pin!(driver.run());
        let mut response = pin!(pending.response());
        assert!(poll(driver.as_mut()).is_pending());
        assert!(poll(driver.as_mut()).is_pending()); // The peer answered.
        assert!(matches!(poll(response.as_mut()), Poll::Ready(Ok(_))));
        control.abort();
        driver.await.unwrap();
        assert_eq!(
            completion.await.unwrap(),
            ExchangeOutcome::Closed(CloseReason::UploadAbort)
        );
        assert!(!produced.get());
        assert_eq!(sender.reserve().await.err().unwrap().kind(), ErrorKind::Closed);
    });
}

#[test]
fn waiter_and_incoming_abandonment_retire_without_waiting_for_producer() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for before in [true, false] {
            let produced = Cell::new(false);
            let recycled = Cell::new(0);
            let (sender, driver) = Builder::new().handshake(answering(
                reader(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"),
                Writer::limited(128),
            ));
            let mut pending = sender
                .start_request(request(Delayed {
                    gate: Gate::default(),
                    produced: &produced,
                    recycled: &recycled,
                }))
                .await
                .unwrap();
            let completion = pending.take_completion().unwrap();
            let mut driver = pin!(driver.run());
            assert!(poll(driver.as_mut()).is_pending());
            if before {
                drop(pending);
                assert_eq!(driver.await.unwrap_err().kind(), ErrorKind::Canceled);
                assert_eq!(completion.await.unwrap_err().kind(), ErrorKind::Canceled);
            } else {
                assert!(poll(driver.as_mut()).is_pending()); // The peer answered.
                let response = pending.response().await.unwrap();
                drop(response);
                driver.await.unwrap();
                assert_eq!(
                    completion.await.unwrap(),
                    ExchangeOutcome::Closed(CloseReason::BodyAbandonment)
                );
            }
            assert!(!produced.get());
            assert_eq!(sender.reserve().await.err().unwrap().kind(), ErrorKind::Closed);
        }
    });
}

#[test]
fn last_sender_drop_finishes_accepted_work_and_dropped_permits_wake_idle_driver() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (sender, driver) = Builder::new().handshake(answering(
            reader(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"),
            Writer::limited(128),
        ));
        let pending = sender.start_request(request(Empty::new())).await.unwrap();
        drop(sender);
        let (result, response) = pair(driver.run(), pending.response()).await;
        result.unwrap();
        response.unwrap();
        let (sender, driver) = Builder::new().handshake::<_, Empty>(answering(reader(b""), Writer::limited(128)));
        let permit = sender.reserve().await.unwrap();
        drop(sender);
        let mut driver = pin!(driver.run());
        assert!(poll(driver.as_mut()).is_pending());
        drop(permit);
        driver.await.unwrap();
    });
}

#[test]
fn peer_and_transport_failures_reach_driver_and_waiter() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for case in 0..2 {
            let reader = if case == 1 {
                Reader::new([ReadStep::Error(io::Error::other("original read failure"))])
            } else {
                reader(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n")
            };
            let (sender, driver) = Builder::new().handshake(answering(reader, Writer::limited(128)));
            let mut pending = sender.start_request(request(Empty::new())).await.unwrap();
            let completion = pending.take_completion().unwrap();
            let (driver, response) = pair(driver.run(), pending.response()).await;
            let expected = [ErrorKind::InvalidMessage, ErrorKind::Io][case];
            let driver_error = driver.unwrap_err();
            let receipt_error = completion.await.unwrap_err();
            assert_eq!(driver_error.kind(), expected);
            assert_eq!(receipt_error.kind(), expected);
            assert_eq!(receipt_error.detail(), driver_error.detail());
            let error = response.unwrap_err().into_error();
            assert_eq!(error.detail(), driver_error.detail());
            assert_eq!(error.kind(), expected);
            if case == 1 {
                let source = |error: &vakya::error::Error| {
                    std::error::Error::source(error)
                        .unwrap()
                        .downcast_ref::<io::Error>()
                        .unwrap() as *const io::Error
                };
                assert_eq!(source(&driver_error), source(&error));
                assert_eq!(source(&receipt_error), source(&error));
                assert_eq!(
                    std::error::Error::source(&error)
                        .unwrap()
                        .downcast_ref::<io::Error>()
                        .unwrap()
                        .to_string(),
                    "original read failure"
                );
            }
        }
    });
}

#[test]
fn unsendable_requests_come_back_and_leave_the_connection_usable() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let (writer, bytes) = ObservedWriter::new();
        let (sender, driver) = Builder::new().handshake(answering(
            reader(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
            writer,
        ));
        let driver = karmaio::runtime::spawn_local(driver.run());
        for (header, value, kind) in [
            ("host", None, ErrorKind::LocalMessage),
            ("content-length", Some("5"), ErrorKind::LocalMessage),
            ("transfer-encoding", Some("gzip, chunked"), ErrorKind::Unsupported),
        ] {
            let body = Bytes::from(b"mine".to_vec());
            let pointer = body.as_ptr();
            let mut invalid = request(Full::new(body));
            match value {
                Some(value) => invalid.headers_mut().insert(header, value.parse().unwrap()),
                None => invalid.headers_mut().remove(header),
            };
            let (uri, headers) = (invalid.uri().clone(), invalid.headers().clone());
            let mut pending = sender.start_request(invalid).await.unwrap();
            let completion = pending.take_completion().unwrap();
            let upload = pending.control();
            let Err(SendError::Submission(error)) = pending.response().await else {
                panic!("an unsent request must be returned");
            };
            upload.finished().await;
            let (invalid, error) = error.into_parts();
            assert_eq!(error.kind(), kind, "{header}");
            assert_eq!(completion.await.unwrap_err().kind(), kind);
            assert_eq!(invalid.uri(), &uri);
            assert_eq!(invalid.headers(), &headers);
            assert_eq!(invalid.into_body().collect(4).await.unwrap().bytes().as_ptr(), pointer);
            assert!(!sender.is_closed());
            assert!(output(&bytes).is_empty());
        }
        let valid = request(Full::new(Bytes::from_static(b"sent")));
        assert_eq!(sender.send_request(valid).await.unwrap().status(), 200);
        driver.await.unwrap().unwrap();
        assert!(output(&bytes).ends_with("\r\n\r\nsent"));
    });
}

#[test]
fn requests_from_newer_protocols_are_sent_with_the_connections_version() {
    use vakya::Version;
    karmaio::Runtime::new().unwrap().block_on(async {
        for (version, written) in [
            (Version::HTTP_10, "HTTP/1.0"),
            (Version::HTTP_11, "HTTP/1.1"),
            (Version::HTTP_2, "HTTP/1.1"),
            (Version::HTTP_3, "HTTP/1.1"),
        ] {
            let (writer, bytes) = ObservedWriter::new();
            // `answering` recognizes only HTTP/1.1 requests, so gate the response.
            let gate = Gate::default();
            let input = Reader::new([
                ReadStep::Wait(gate.clone()),
                ReadStep::Data(Bytes::from_static(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )),
            ]);
            let (sender, driver) = Builder::new().handshake((input, writer));
            let mut forwarded = request(Empty::new());
            *forwarded.version_mut() = version;
            let pending = sender.start_request(forwarded).await.unwrap();
            let mut driver = pin!(driver.run());
            assert!(poll(driver.as_mut()).is_pending());
            gate.open();
            let (driven, response) = pair(driver, pending.response()).await;
            driven.unwrap();
            assert_eq!(response.unwrap().status(), 200);
            assert!(
                output(&bytes).starts_with(&format!("POST /upload {written}\r\n")),
                "{version:?}"
            );
        }
    });
}

#[test]
fn an_unsendable_last_request_still_lets_the_driver_finish() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for graceful in [false, true] {
            let (sender, driver) = Builder::new().handshake(answering(reader(b""), Writer::limited(128)));
            let control = driver.control();
            let mut invalid = request(Empty::new());
            invalid.headers_mut().clear();
            let pending = sender.start_request(invalid).await.unwrap();
            if graceful {
                control.graceful_shutdown();
            } else {
                drop(sender);
            }
            let (driven, response) = pair(driver.run(), pending.response()).await;
            driven.unwrap();
            assert!(matches!(response, Err(SendError::Submission(_))));
        }
    });
}

#[test]
fn send_errors_show_each_failure_once_in_their_source_chain() {
    use std::error::Error as _;
    karmaio::Runtime::new().unwrap().block_on(async {
        let (sender, driver) = Builder::new().handshake(answering(
            Reader::new([ReadStep::Error(io::Error::other("original read failure"))]),
            Writer::limited(128),
        ));
        let (driven, response) = pair(driver.run(), sender.send_request(request(Empty::new()))).await;
        driven.unwrap_err();
        let error = response.unwrap_err();
        assert_eq!(error.source().unwrap().to_string(), "original read failure");

        let error = sender.send_request(request(Empty::new())).await.unwrap_err();
        assert!(error.source().is_none());
        let SendError::Submission(error) = error else {
            panic!("a closed connection returns the request");
        };
        assert!(error.source().is_none());
    });
}

#[test]
fn a_response_survives_the_peer_closing_during_the_upload() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for kind in [io::ErrorKind::BrokenPipe, io::ErrorKind::ConnectionReset] {
            for abandon in [false, true] {
                let writer = Writer::new([WriteStep::Limit(64), WriteStep::Error(kind.into())]);
                let (sender, driver) = Builder::new().handshake(answering(
                    Reader::new([
                        ReadStep::Data(Bytes::from_static(
                            b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 4\r\n\r\nno",
                        )),
                        ReadStep::Data(Bytes::from_static(b"pe")),
                    ]),
                    writer,
                ));
                let upload = request(Full::new(Bytes::from(vec![b'x'; 256])));
                let mut pending = sender.start_request(upload).await.unwrap();
                let completion = pending.take_completion().unwrap();
                let (driven, ()) = pair(driver.run(), async {
                    let response = pending.response().await.unwrap();
                    assert_eq!(response.status(), 413);
                    if !abandon {
                        let body = response.into_body().collect(4).await.unwrap();
                        assert_eq!(body.as_ref(), b"nope");
                    }
                })
                .await;
                driven.unwrap();
                assert_eq!(
                    completion.await.unwrap(),
                    ExchangeOutcome::Closed(if abandon {
                        CloseReason::BodyAbandonment
                    } else {
                        CloseReason::UploadRejected
                    })
                );
                assert!(sender.is_closed());
            }
        }
    });
}

#[test]
fn head_timeout_starts_when_the_upload_ends() {
    use std::time::Duration;
    // Wide enough that a busy machine still answers in time.
    const TIMEOUT: Duration = Duration::from_millis(150);

    karmaio::Runtime::new().unwrap().block_on(async {
        for answers in [true, false] {
            let gate = Gate::default();
            let answer = Gate::default();
            let produced = Cell::new(false);
            let recycled = Cell::new(0);
            let (sender, driver) = Builder::new().head_timeout(Some(TIMEOUT)).handshake(answering(
                Reader::new([
                    ReadStep::Wait(answer.clone()),
                    ReadStep::Data(Bytes::from_static(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )),
                ]),
                Writer::limited(128),
            ));
            let pending = sender
                .start_request(request(Delayed {
                    gate: gate.clone(),
                    produced: &produced,
                    recycled: &recycled,
                }))
                .await
                .unwrap();
            let upload = pending.control();
            let application = async {
                // The upload alone takes longer than the whole head budget.
                karmaio::time::sleep(TIMEOUT * 2).await;
                gate.open();
                upload.finished().await;
                let ended = std::time::Instant::now();
                if !answers {
                    karmaio::time::sleep(TIMEOUT * 2).await;
                }
                answer.open();
                ended
            };
            let ((driven, response), ended) = pair(pair(driver.run(), pending.response()), application).await;
            assert!(produced.get());
            if answers {
                driven.unwrap();
                assert_eq!(response.unwrap().status(), 200);
            } else {
                assert!(ended.elapsed() >= TIMEOUT);
                assert_eq!(driven.unwrap_err().kind(), ErrorKind::Timeout);
                let error = response.unwrap_err();
                assert_eq!(
                    error.error().detail(),
                    Some(vakya::error::ErrorDetail::Timeout(vakya::error::TimeoutPhase::Head))
                );
            }
        }
    });
}

#[test]
fn send_failure_settles_submitted_read_and_preserves_its_source() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let complete = Gate::default();
        let reader = Reader::new([
            ReadStep::Wait(complete.clone()),
            ReadStep::Error(karmaio::runtime::operation_canceled()),
        ]);
        let writer = Writer::new([support::transport::WriteStep::Error(io::Error::other(
            "original write failure",
        ))]);
        let (sender, driver) = Builder::new().handshake((reader, writer));
        let mut pending = sender.start_request(request(Empty::new())).await.unwrap();
        let mut completion = pin!(pending.take_completion().unwrap());
        let mut driver = pin!(driver.run());
        assert!(poll(driver.as_mut()).is_pending());
        let mut response = pin!(pending.response());
        assert!(poll(response.as_mut()).is_pending());
        assert!(poll(completion.as_mut()).is_pending());
        complete.open();
        let (driver, response) = pair(driver, response).await;
        for error in [
            driver.unwrap_err(),
            response.unwrap_err().into_error(),
            completion.await.unwrap_err(),
        ] {
            assert_eq!(error.kind(), ErrorKind::Io);
            assert_eq!(
                std::error::Error::source(&error)
                    .unwrap()
                    .downcast_ref::<io::Error>()
                    .unwrap()
                    .to_string(),
                "original write failure"
            );
        }
    });
}

#[cfg(feature = "server")]
#[test]
fn supplied_tcp_duplex_echo_keeps_upload_alive_after_final_response() {
    karmaio::Runtime::new().unwrap().block_on(async {
        karmaio::time::timeout(std::time::Duration::from_secs(5), async {
            let listener = karmaio::net::tcp::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (connected, accepted) = pair(
                karmaio::net::tcp::TcpStream::connect(listener.local_addr().unwrap()),
                listener.accept(),
            )
            .await;
            let client = connected.unwrap();
            let (server, _) = accepted.unwrap();
            let service = vakya::server::with_context(async |request, context| {
                drop(context);
                Ok::<_, Infallible>(Response::new(request.into_body()))
            });
            let server = vakya::server::conn::http1::Builder::new().serve_connection(server, service);
            let gate = Gate::default();
            let produced = Cell::new(false);
            let recycled = Cell::new(0);
            let (sender, driver) = Builder::new().handshake(client);
            let application = async {
                let mut trailers = HeaderMap::new();
                trailers.insert("x-upload", "complete".parse().unwrap());
                let mut request = request(
                    Delayed {
                        gate: gate.clone(),
                        produced: &produced,
                        recycled: &recycled,
                    }
                    .with_trailers(trailers),
                );
                request.headers_mut().insert("connection", "close".parse().unwrap());
                let response = sender.send_request(request).await.unwrap();
                assert_eq!(response.status(), 200);
                assert!(!produced.get());
                gate.open();
                let collected = response.into_body().collect(16).await.unwrap();
                assert_eq!(collected.bytes().as_ref(), b"upload");
                assert_eq!(collected.trailers().unwrap()["x-upload"], "complete");
            };
            let ((client, server), ()) = pair(pair(driver.run(), server.run()), application).await;
            client.unwrap();
            server.unwrap();
            assert_eq!(recycled.get(), 1);
        })
        .await
        .expect("duplex exchange timed out");
    });
}

/// Holds the flush after the last write until its gate opens.
struct FlushGate {
    writer: Writer,
    gate: Gate,
    submitted: Rc<Cell<bool>>,
}
impl AsyncWrite for FlushGate {
    async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
        self.writer.write(buffer).await
    }
    async fn write_vectored<V: IoVectoredBuf>(&mut self, buffers: V) -> BufResult<usize, V> {
        self.writer.write_vectored(buffers).await
    }
    async fn flush(&mut self) -> io::Result<()> {
        self.submitted.set(true);
        self.gate.wait().await;
        // Model an operation that completes successfully as cancellation
        // races with its completion. Requesting cancellation is not its result.
        Ok(())
    }
    async fn shutdown(&mut self) -> io::Result<()> {
        // Like the one of TLS, it submits an operation, which can be cancelled.
        let socket = karmaio::net::udp::UdpSocket::bind("127.0.0.1:0").await?;
        let BufResult(result, _) = socket.send_to(vec![0; 1], socket.local_addr()?).await;
        result.map(drop)
    }
}

#[test]
fn upload_abort_racing_successful_flush_still_retires_connection() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let gate = Gate::default();
        let submitted = Rc::new(Cell::new(false));
        let writer = FlushGate {
            writer: Writer::limited(128),
            gate: gate.clone(),
            submitted: submitted.clone(),
        };
        let (sender, driver) = Builder::new().handshake(answering(
            reader(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"),
            writer,
        ));
        let mut pending = sender.start_request(request(Empty::new())).await.unwrap();
        let mut completion = pin!(pending.take_completion().unwrap());
        let control = pending.control();
        let mut driver = pin!(driver.run());
        assert!(poll(driver.as_mut()).is_pending());
        assert!(poll(driver.as_mut()).is_pending()); // The peer answered.
        assert!(submitted.get());
        let response = pending.response().await.unwrap();
        drop(response);
        assert!(poll(driver.as_mut()).is_pending());
        control.abort();
        assert!(poll(driver.as_mut()).is_pending());
        assert!(poll(completion.as_mut()).is_pending());
        gate.open();
        driver.await.unwrap();
        assert_eq!(
            completion.await.unwrap(),
            ExchangeOutcome::Closed(CloseReason::UploadAbort)
        );
        assert_eq!(sender.reserve().await.err().unwrap().kind(), ErrorKind::Closed);
    });
}

#[test]
fn upload_is_finished_only_after_its_last_flush() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let gate = Gate::default();
        let submitted = Rc::new(Cell::new(false));
        let writer = FlushGate {
            writer: Writer::limited(128),
            gate: gate.clone(),
            submitted: submitted.clone(),
        };
        let (sender, driver) = Builder::new().handshake(answering(
            // The unused second response keeps the peer's side open while idle.
            Reader::new([
                ReadStep::Data(Bytes::from_static(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")),
                ReadStep::Data(Bytes::from_static(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")),
            ]),
            writer,
        ));
        let pending = sender.start_request(request(Empty::new())).await.unwrap();
        let control = pending.control();
        // A task of its own runs again only if the end of the upload wakes it.
        let waiter = karmaio::runtime::spawn_local({
            let control = control.clone();
            async move { control.finished().await }
        });
        let mut driver = pin!(driver.run());
        {
            let mut dropped = pin!(control.finished());
            assert!(poll(dropped.as_mut()).is_pending());
        }
        let mut finished = pin!(control.finished());
        assert!(poll(driver.as_mut()).is_pending());
        karmaio::runtime::yield_now().await;
        assert!(submitted.get());
        assert!(!waiter.is_finished());
        assert!(poll(finished.as_mut()).is_pending());
        gate.open();
        assert!(poll(driver.as_mut()).is_pending());
        assert!(poll(finished.as_mut()).is_ready());
        waiter.await.unwrap();

        drop(sender);
        let (result, response) = pair(driver, pending.response()).await;
        result.unwrap();
        assert_eq!(response.unwrap().status(), 200);
        control.finished().await; // Later waits return at once.
    });
}

#[test]
fn early_response_does_not_finish_the_upload() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let gate = Gate::default();
        let produced = Cell::new(false);
        let recycled = Cell::new(0);
        let (sender, driver) = Builder::new().handshake(answering(
            reader(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"),
            Writer::limited(128),
        ));
        let pending = sender
            .start_request(request(Delayed {
                gate: gate.clone(),
                produced: &produced,
                recycled: &recycled,
            }))
            .await
            .unwrap();
        drop(sender);
        let control = pending.control();
        let mut finished = pin!(control.finished());
        let mut driver = pin!(driver.run());
        let mut response = pin!(pending.response());
        assert!(poll(driver.as_mut()).is_pending());
        assert!(poll(driver.as_mut()).is_pending()); // The peer answered.
        assert!(matches!(poll(response.as_mut()), Poll::Ready(Ok(_))));
        assert!(poll(finished.as_mut()).is_pending());
        gate.open();
        let (result, ()) = pair(driver, finished).await;
        result.unwrap();
        assert!(produced.get());
    });
}

#[test]
fn failed_upload_is_finished() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let gate = Gate::default();
        let writer = Writer::new([
            WriteStep::Wait(gate.clone()),
            WriteStep::Error(io::ErrorKind::BrokenPipe.into()),
        ]);
        let (sender, driver) = Builder::new().handshake(answering(reader(b""), writer));
        let pending = sender
            .start_request(request(Full::new(Bytes::from_static(b"upload"))))
            .await
            .unwrap();
        let control = pending.control();
        let mut finished = pin!(control.finished());
        let mut driver = pin!(driver.run());
        assert!(poll(driver.as_mut()).is_pending());
        assert!(poll(finished.as_mut()).is_pending());
        gate.open();
        let (result, ()) = pair(driver, finished).await;
        assert!(result.is_err());
        assert!(pending.response().await.is_err());
    });
}

#[test]
fn aborted_upload_is_finished_once_its_operation_settles() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let gate = Gate::default();
        let submitted = Rc::new(Cell::new(false));
        let writer = FlushGate {
            writer: Writer::limited(128),
            gate: gate.clone(),
            submitted: submitted.clone(),
        };
        let (sender, driver) = Builder::new().handshake(answering(
            reader(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"),
            writer,
        ));
        let pending = sender.start_request(request(Empty::new())).await.unwrap();
        let control = pending.control();
        let mut finished = pin!(control.finished());
        let mut driver = pin!(driver.run());
        assert!(poll(driver.as_mut()).is_pending());
        assert!(submitted.get());
        control.abort();
        assert!(poll(driver.as_mut()).is_pending());
        assert!(poll(finished.as_mut()).is_pending());
        gate.open();
        let (result, response) = pair(driver, pending.response()).await;
        result.unwrap();
        response.unwrap();
        assert!(poll(finished.as_mut()).is_ready());
    });
}

#[test]
fn dropped_driver_finishes_started_and_queued_uploads() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for started in [true, false] {
            let writer = Writer::new([WriteStep::Wait(Gate::default())]);
            let (sender, driver) = Builder::new().handshake(answering(reader(b""), writer));
            let pending = sender.start_request(request(Empty::new())).await.unwrap();
            let control = pending.control();
            let mut finished = pin!(control.finished());
            {
                let mut driver = pin!(driver.run());
                if started {
                    assert!(poll(driver.as_mut()).is_pending());
                }
                assert!(poll(finished.as_mut()).is_pending());
            }
            assert!(poll(finished.as_mut()).is_ready());
            let error = pending.response().await.unwrap_err();
            assert_eq!(matches!(error, SendError::Submission(_)), !started);
        }
    });
}
