use super::{
    BodyMode, Expectation,
    activity::{ReceiveResources, TransmitResources},
    body_io::{ReceiveEnd, discard_buffered, incoming, map_send_error, receive_body_configured, send_body},
    decode::BodyDecoder,
    encode::{BodyEncoder, BodyMetadata, prepare_response_head},
    exchange::{ActivityEnd, ExchangePolicy, Outcome},
    head::{HeadError, HeadParser, RequestHead, RequestRole, ValidatedRequestHead},
};
use crate::{
    body::{Body, Incoming, SizeHint, TrailerHint, incoming::IncomingProducer},
    connection::{ConnectionControl, ConnectionOutcome, ConnectionParts},
    error::{Error, ErrorDetail, ErrorKind, LimitKind, TimeoutPhase},
    future::{Race, abandon_on_cancel, cancellable_wait, race},
    io::{
        recv::{ReadStatus, RecvBuffer},
        send::write_all,
        transport::ReceivePolicy,
    },
    server::{
        conn::http1::config::Config as ServerConfig,
        HttpService,
        context::{self, Command, InformationalReceiver, RequestContext},
    },

    upgrade::{PendingUpgrade, Upgraded},
};
use http::{
    HeaderMap, HeaderValue, Method, Request, Response, StatusCode, Version,
    header::{CONNECTION, DATE},
};
use karmaio::{
    io::{AsyncRead, AsyncWrite, IntoOwnedSplit},
    runtime::{CancellationSource, FutureExt},
};
use std::{
    cell::Cell,
    future::poll_fn,
    pin::pin,
    task::Poll,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// How long a connection that ends before its peer finished sending keeps
/// discarding input.
const LINGER: Duration = Duration::from_secs(1);

pub(crate) async fn run<I, S, B>(
    io: I,
    service: S,
    config: ServerConfig,
    connection: ConnectionControl,
) -> Result<ConnectionOutcome<I::ReadHalf, I::WriteHalf>, Error>
where
    I: IntoOwnedSplit,
    S: HttpService<ResBody = B>,
    S::Error: Into<Box<dyn std::error::Error + 'static>>,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    let shutdown = karmaio::runtime::CancellationSource::new();
    let strategy = ReceivePolicy::new(config.h1.managed_receive);

    connection
        .instrument(connection.drive(
            &shutdown,
            pin!(run_inner(io, service, strategy, config, &connection, &shutdown)),
        ))
        .await
}

async fn run_inner<I, S, B>(
    io: I,
    service: S,
    strategy: ReceivePolicy,
    config: ServerConfig,
    connection: &ConnectionControl,
    shutdown: &karmaio::runtime::CancellationSource,
) -> Result<ConnectionOutcome<I::ReadHalf, I::WriteHalf>, Error>
where
    I: IntoOwnedSplit,
    S: HttpService<ResBody = B>,
    S::Error: Into<Box<dyn std::error::Error + 'static>>,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    let (mut reader, writer) = io.into_split();
    let mut writer = crate::io::deadline::Write {
        inner: writer,
        timeout: config.h1.write_progress_timeout,
    };
    let mut buffer = RecvBuffer::new(config.h1.preferred_read, config.h1.retained_input())?;
    let mut parser = HeadParser::<RequestRole>::request(config.h1.head)
        .with_preserved_header_case(config.h1.preserve_header_case);
    // Graceful idle-read cancellation must leave transport shutdown usable.
    let idle_read = CancellationSource::new();

    let mut can_recover = true;
    let mut exchanges = crate::trace::Exchanges::default();
    'connection: loop {
        karmaio::runtime::coop::consume_budget().await;

        if connection.stopping() {
            break;
        }

        // The connection idles until the next request's first byte arrives,
        // then the head budget starts. Buffered pipelined input starts it now.
        let mut receiving_head = !buffer.bytes().is_empty();
        let mut deadline = crate::io::deadline::after(if receiving_head {
            config.h1.head_timeout
        } else {
            config.idle_timeout
        });

        let head = loop {
            if deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
                if !receiving_head {
                    break 'connection;
                }
                let failure = Error::new(ErrorKind::Timeout, "HTTP head deadline exceeded")
                    .with_detail(ErrorDetail::Timeout(TimeoutPhase::Head));
                break Err((StatusCode::REQUEST_TIMEOUT, failure));
            }

            match parser.head_len(buffer.bytes()) {
                Ok(Some(consumed)) => {
                    let input = buffer.take_shared_prefix(consumed)?;
                    match parser.parse_shared(input).and_then(RequestHead::validate_received) {
                        Ok(head) => break Ok(head),
                        Err(error) => {
                            break Err(illegal_head(error));
                        }
                    }
                }
                Err(error) => {
                    break Err(illegal_head(error));
                }
                Ok(None) => {
                    let mut read = pin!(
                        strategy
                            .read_until(&mut reader, buffer, Some(idle_read.token()), deadline)
                            .with_cancellation(shutdown.token())
                    );
                    let mut stopped = pin!(connection.stopped());

                    let (result, returned) = match race(stopped.as_mut(), read.as_mut()).await {
                        Race::First(()) => {
                            idle_read.cancel();
                            let (result, returned) = read.await;
                            buffer = returned;
                            if let Err(error) = result
                                && !error.is_canceled()
                            {
                                return Err(error);
                            }
                            break 'connection;
                        }
                        Race::Second(result) => result,
                    };

                    buffer = returned;

                    let status = match result {
                        Ok(status) => Some(status),
                        // An expired idle wait closes cleanly, unless input
                        // arrived as it expired; that input starts a head.
                        Err(error) if error.kind() == ErrorKind::Timeout && !receiving_head => {
                            if buffer.bytes().is_empty() {
                                break 'connection;
                            }
                            None
                        }
                        Err(error) if error.kind() == ErrorKind::Timeout => {
                            let status = StatusCode::REQUEST_TIMEOUT;
                            break Err((status, error));
                        }
                        // The head outgrew an explicitly smaller receive buffer.
                        Err(error) if error.detail() == Some(ErrorDetail::IncomingLimit(LimitKind::RetainedInput)) => {
                            let status = StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE;
                            break Err((status, error));
                        }
                        Err(error) => return Err(error),
                    };

                    if status == Some(ReadStatus::Eof) {
                        if !buffer.bytes().is_empty() {
                            return Err(Error::new(
                                ErrorKind::InvalidMessage,
                                "connection ended inside a request head",
                            ));
                        }
                        break 'connection;
                    }

                    if !receiving_head && !buffer.bytes().is_empty() {
                        receiving_head = true;
                        deadline = crate::io::deadline::after(config.h1.head_timeout);
                    }
                }
            }
        };
        let head = match head {
            Ok(head) => head,
            Err((status, failure)) => {
                let input = ReceiveResources {
                    reader: &mut reader,
                    strategy,
                    buffer,
                    parser: (),
                };
                return Err(reply_and_close(&mut writer, input, status, failure, &config, shutdown).await);
            }
        };
        let span = exchanges.next();
        let (result, returned) = span
            .instrument(exchange(
                ReceiveResources {
                    reader: &mut reader,
                    strategy,
                    buffer,
                    parser: BodyDecoder::with_limits(head.body, config.h1.decode),
                },
                TransmitResources {
                    writer: &mut writer,
                    encoding: config.h1.encode,
                },
                head,
                &service,
                &config,
                connection,
                shutdown,
            ))
            .await;
        buffer = returned;
        if let Ok(result) = &result {
            span.outcome(match result.outcome {
                Outcome::Handoff(_) => "handoff",
                Outcome::Close => "close",
                Outcome::Reusable => "reusable",
            });
        } else if let Err(error) = &result {
            span.failure(error.kind());
        }
        let ExchangeResult {
            outcome,
            upgrade,
            recoverable,
        } = result?;
        match outcome {
            Outcome::Handoff(kind) => {
                let upgraded = Upgraded::new(reader, writer.inner, buffer.take_all(), kind);
                return Ok(match upgrade.fulfill(upgraded) {
                    Ok(kind) => ConnectionOutcome::UpgradeClaimed(kind),
                    Err(upgraded) => ConnectionOutcome::Upgraded(upgraded),
                });
            }
            Outcome::Close => {
                can_recover = recoverable;
                break;
            }
            Outcome::Reusable => {}
        }
    }
    if connection.recovering() && can_recover {
        return Ok(ConnectionOutcome::Recovered(ConnectionParts {
            reader,
            writer: writer.inner,
            read_ahead: buffer.take_all(),
        }));
    }
    writer.shutdown().with_cancellation(shutdown.token()).await?;
    // The response came before the end of the request body, which the peer may
    // still be sending.
    if !can_recover {
        let input = ReceiveResources {
            reader: &mut reader,
            strategy,
            buffer,
            parser: (),
        };
        linger(input, shutdown).await;
    }
    Ok(ConnectionOutcome::Closed)
}

// The reader and writer are borrowed exclusively by their own retained futures.
// Neither a final head nor a completed response implies request-body completion.
struct ExchangeResult {
    outcome: Outcome,
    upgrade: PendingUpgrade,
    recoverable: bool,
}

async fn exchange<R, W, S, B>(
    resources: ReceiveResources<'_, R, BodyDecoder>,
    mut transmit: TransmitResources<'_, W>,
    head: ValidatedRequestHead,
    service: &S,
    config: &ServerConfig,
    connection: &ConnectionControl,
    source: &CancellationSource,
) -> (Result<ExchangeResult, Error>, RecvBuffer)
where
    W: AsyncWrite,
    R: karmaio::io::AsyncRead,
    S: HttpService<ResBody = B>,
    S::Error: Into<Box<dyn std::error::Error + 'static>>,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    let mut state = ExchangePolicy::new(&head, config.h1.max_informational);
    let version = head.head.version;
    let expect_continue = head.expectation == Expectation::Continue && version == Version::HTTP_11;
    let (context, informationals, upgrade) = context::channel();
    let close = informationals.close_flag();
    let (producer, body) = incoming(head.body);
    let request = request_message(head.head, body, config);
    let receive = receive_request(resources, producer, expect_continue, &informationals, config, source);
    let mut receive = pin!(receive);
    let mut received = None;

    // Select a final response while receive, the service, and the sole
    // informational writer progress. A service failure still settles receive.
    let response = {
        let mut call = pin!(call_service(
            &mut transmit,
            service,
            request,
            context,
            &informationals,
            version,
            config,
            source
        ));
        match race(receive.as_mut(), call.as_mut()).await {
            Race::First((ReceiveEnd::Failed(error), buffer)) => {
                source.cancel();
                let _ = call.await;
                return (Err(error), buffer);
            }
            Race::First(result) => {
                received = Some(result);
                call.await
            }
            Race::Second(result) => result,
        }
    };
    let response = match response {
        Ok(response) => response,
        Err(error) => {
            source.cancel();
            let (_, buffer) = match received {
                Some(result) => result,
                None => receive.await,
            };
            return (Err(error), buffer);
        }
    };
    // Observe body abandonment caused by the completed service before committing
    // headers. Poll once without awaiting demand or delaying an early response.
    if received.is_none() {
        received = match poll_fn(|cx| Poll::Ready(receive.as_mut().poll(cx))).await {
            Poll::Ready(result) => Some(result),
            Poll::Pending => None,
        };
    }
    if let Some((ReceiveEnd::Failed(error), buffer)) = received {
        return (Err(error), buffer);
    }
    if matches!(received, Some((ReceiveEnd::Abandoned, _))) {
        close.set(true);
    }

    // Continue request reception during final transmission. Every path awaits
    // both retained directions before composing policy or returning the buffer.
    let sent = {
        let send = write_response(
            &mut transmit,
            response,
            version,
            close,
            config,
            connection,
            source,
            &mut state,
        );
        let mut send = pin!(send);
        if received.is_some() {
            send.await
        } else {
            match race(receive.as_mut(), send.as_mut()).await {
                Race::First((ReceiveEnd::Failed(error), buffer)) => {
                    source.cancel();
                    let _ = send.await;
                    return (Err(error), buffer);
                }
                Race::First(result) => {
                    received = Some(result);
                    send.await
                }
                Race::Second(result) => result,
            }
        }
    };
    if sent.is_err() {
        source.cancel();
    }
    let (end, buffer) = match received {
        Some(result) => result,
        None => receive.await,
    };
    if let Err(error) = sent {
        return (Err(error), buffer);
    }
    (finish_exchange(end, state, close.get(), upgrade), buffer)
}

fn request_message(head: RequestHead, body: Incoming, config: &ServerConfig) -> Request<Incoming> {
    let mut request = Request::new(body.with_drain_config(config.h1.drain));
    #[cfg(feature = "tls")]
    if let Some(info) = &config.h1.tls_info {
        request.extensions_mut().insert(info.clone());
    }
    if let Some(header_case) = head.header_case {
        request.extensions_mut().insert(header_case);
    }
    *request.method_mut() = head.method;
    *request.uri_mut() = head.target;
    *request.version_mut() = head.version;
    *request.headers_mut() = head.headers;
    request
}

/// Receives the request body on demand. A body that the application drops does
/// not cost the connection when the rest of it has already arrived.
async fn receive_request<R: karmaio::io::AsyncRead>(
    resources: ReceiveResources<'_, R, BodyDecoder>,
    producer: Option<IncomingProducer>,
    expect_continue: bool,
    informationals: &InformationalReceiver,
    config: &ServerConfig,
    source: &CancellationSource,
) -> (ReceiveEnd, RecvBuffer) {
    let mut decoder = resources.parser;
    let resources = ReceiveResources {
        reader: resources.reader,
        strategy: resources.strategy,
        buffer: resources.buffer,
        parser: &mut decoder,
    };
    let (end, mut buffer) =
        receive_demanded(resources, producer, expect_continue, informationals, config, source).await;
    match end {
        ReceiveEnd::Abandoned if discard_buffered(&mut decoder, &mut buffer) => (ReceiveEnd::Complete, buffer),
        end => (end, buffer),
    }
}

/// Owns only receive resources; Continue permission precedes transport reads.
async fn receive_demanded<R: karmaio::io::AsyncRead>(
    resources: ReceiveResources<'_, R, &mut BodyDecoder>,
    producer: Option<IncomingProducer>,
    expect_continue: bool,
    informationals: &InformationalReceiver,
    config: &ServerConfig,
    source: &CancellationSource,
) -> (ReceiveEnd, RecvBuffer) {
    let ReceiveResources {
        reader,
        strategy,
        buffer,
        parser,
    } = resources;
    let Some(mut producer) = producer else {
        return (ReceiveEnd::Complete, buffer);
    };
    if expect_continue {
        match cancellable_wait(producer.demand(), Some(source.token())).await {
            Some(Ok(())) => {}
            Some(Err(_)) => return (ReceiveEnd::Abandoned, buffer),
            None => {
                return (
                    ReceiveEnd::fail(producer, Error::new(ErrorKind::Canceled, "request receive canceled")),
                    buffer,
                );
            }
        }
        match cancellable_wait(informationals.continue_permission(), Some(source.token())).await {
            Some(Ok(())) => {}
            Some(Err(error)) => return (ReceiveEnd::fail(producer, error), buffer),
            None => {
                return (
                    ReceiveEnd::fail(producer, Error::new(ErrorKind::Canceled, "Continue demand canceled")),
                    buffer,
                );
            }
        }
    }
    receive_body_configured(
        reader,
        strategy,
        buffer,
        parser,
        producer,
        Some(source.token()),
        config.h1.body_progress_timeout,
    )
    .await
}

/// Called only after final transmission and request reception have settled.
fn finish_exchange(
    end: ReceiveEnd,
    mut state: ExchangePolicy,
    close: bool,
    upgrade: PendingUpgrade,
) -> Result<ExchangeResult, Error> {
    let request_end = match end {
        ReceiveEnd::Failed(error) => return Err(error),
        ReceiveEnd::Abandoned => ActivityEnd::Retired,
        ReceiveEnd::Complete => ActivityEnd::Complete,
    };
    if close {
        state.close_after_exchange();
    }
    state
        .finish(request_end, ActivityEnd::Complete)
        .map(|outcome| ExchangeResult {
            outcome,
            upgrade,
            recoverable: request_end == ActivityEnd::Complete,
        })
}

#[allow(clippy::too_many_arguments)] // Service and the sole head writer progress in the same scope.
async fn call_service<W, S, B>(
    transmit: &mut TransmitResources<'_, W>,
    service: &S,
    request: Request<Incoming>,
    context: RequestContext,
    informationals: &InformationalReceiver,
    version: Version,
    config: &ServerConfig,
    source: &CancellationSource,
) -> Result<Response<B>, Error>
where
    W: AsyncWrite,
    S: HttpService<ResBody = B>,
    S::Error: Into<Box<dyn std::error::Error + 'static>>,
{
    let mut call = pin!(abandon_on_cancel(HttpService::call(service, request, context), Some(source.token())));
    let mut heads = pin!(write_informationals(transmit, informationals, version, config, source));
    match race(call.as_mut(), heads.as_mut()).await {
        Race::First(result) => {
            informationals.select_final();
            if !matches!(result, Some(Ok(_))) {
                source.cancel();
            }
            // A selected final response cannot drop an in-flight informational
            // write, even if its application waiter has already disappeared.
            let written = heads.await;
            let response = match result {
                Some(Ok(response)) => response,
                Some(Err(error)) => {
                    return Err(Error::with_boxed_source(
                        ErrorKind::Service,
                        "HTTP service failed",
                        error.into(),
                    ));
                }
                None => return Err(Error::new(ErrorKind::Canceled, "HTTP service canceled")),
            };
            written?;
            Ok(response)
        }
        Race::Second(result) => {
            source.cancel();
            let _ = call.await;
            result?;
            Err(Error::new(ErrorKind::Canceled, "informational writer stopped"))
        }
    }
}

async fn write_informationals<W: AsyncWrite>(
    transmit: &mut TransmitResources<'_, W>,
    receiver: &InformationalReceiver,
    version: Version,
    config: &ServerConfig,
    source: &CancellationSource,
) -> Result<(), Error> {
    use karmaio::runtime::FutureExt;
    let encoding = transmit.encoding;
    let writer = &mut *transmit.writer;
    let mut count = 0;
    loop {
        let command = match cancellable_wait(receiver.next(), Some(source.token())).await {
            Some(Some(command)) => command,
            Some(None) => return Ok(()),
            None => return Err(Error::new(ErrorKind::Canceled, "informational writer canceled")),
        };
        let automatic = matches!(command, Command::Continue);
        let response = match command {
            Command::Continue => Response::builder()
                .status(100)
                .body(())
                .expect("valid automatic Continue"),
            Command::Application(response) => response,
        };
        let head = (|| {
            if version != Version::HTTP_11 {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "informational responses require HTTP/1.1",
                ));
            }
            if count == config.h1.max_informational {
                return Err(Error::new(ErrorKind::Limit, "too many informational responses")
                    .with_detail(ErrorDetail::OutgoingLimit(LimitKind::InformationalResponses)));
            }
            let (parts, ()) = response.into_parts();
            let head = prepare_response_head(
                parts.status,
                version,
                parts.headers,
                Some(&parts.extensions),
                BodyMetadata {
                    size: SizeHint::with_exact(0),
                    trailers: TrailerHint::None,
                },
                &Method::GET,
                encoding,
            )?;
            Ok(head)
        })();
        let head = match head {
            Ok(head) => head,
            Err(error) if !automatic => {
                receiver.complete(Err(error));
                continue;
            }
            Err(error) => return Err(error),
        };
        let (result, _) = write_all(writer, head.bytes, Some(source.token())).await.into_parts();
        let result = match result {
            Ok(_) => writer
                .flush()
                .with_cancellation(source.token())
                .await
                .map_err(Error::from),
            Err(error) => Err(error.into()),
        };
        if let Err(error) = result {
            if !automatic {
                let (driver, observer) = error.split();
                receiver.complete(Err(observer));
                return Err(driver);
            }
            return Err(error);
        }
        count += 1;
        if automatic {
            receiver.continued();
        } else {
            receiver.complete(Ok(()));
        }
    }
}

#[allow(clippy::too_many_arguments)] // The final head combines exchange, application, and connection policy.
async fn write_response<W: AsyncWrite, B: Body>(
    transmit: &mut TransmitResources<'_, W>,
    response: Response<B>,
    request_version: Version,
    close: &Cell<bool>,
    config: &ServerConfig,
    connection: &ConnectionControl,
    source: &CancellationSource,
    state: &mut ExchangePolicy,
) -> Result<(), Error>
where
    B::Error: std::error::Error + 'static,
{
    let encoding = transmit.encoding;
    let writer = &mut *transmit.writer;
    let (mut parts, mut body) = response.into_parts();
    if parts.status.is_informational() && parts.status != http::StatusCode::SWITCHING_PROTOCOLS {
        return Err(Error::new(
            ErrorKind::Unsupported,
            "informational responses and transport handoff require their dedicated APIs",
        ));
    }
    // A transferred transport outlives this HTTP connection, so the request's
    // persistence and a graceful shutdown do not apply to it. Recovery keeps
    // the transport open, so it does not announce a closure either.
    let transfers = parts.status == StatusCode::SWITCHING_PROTOCOLS
        || (state.method() == Method::CONNECT && parts.status.is_success());
    let retiring = state.closing() || (connection.stopping() && !connection.recovering());
    if close.get() || (retiring && !transfers) {
        parts.headers.append(CONNECTION, HeaderValue::from_static("close"));
    }
    if config.auto_date && !parts.headers.contains_key(DATE) {
        parts.headers.insert(DATE, http_date());
    }
    let metadata = BodyMetadata {
        size: body.size_hint(),
        trailers: body.trailer_hint(),
    };
    let plan = prepare_response_head(
        parts.status,
        // The connection's protocol decides the version. A forwarded response
        // still carries that of the connection it was received on.
        request_version,
        parts.headers,
        Some(&parts.extensions),
        metadata,
        state.method(),
        encoding,
    )?;
    let mode = plan.head.body;
    if plan.head.upgrade.is_some() && close.get() {
        return Err(Error::new(
            ErrorKind::Upgrade,
            "closing exchange cannot transfer transport ownership",
        ));
    }
    state.sent_response(&plan.head)?;
    crate::trace::response_head(plan.head.head.status.as_u16());
    drop(plan.head); // The wire bytes and exchange policy now own what is needed.
    let mut encoder = BodyEncoder::new(mode, metadata, encoding)?;
    // HEAD and 304 metadata describes a representation, not a producer to poll.
    // Otherwise the head travels with the first ready body frame.
    if mode == BodyMode::None {
        let (result, _) = write_all(writer, plan.bytes, Some(source.token())).await.into_parts();
        result?;
    } else {
        send_body(writer, plan.bytes, &mut body, &mut encoder, Some(source.token()))
            .await
            .map_err(|error| map_send_error(error, "response body failed", "response production canceled"))?;
    }
    // Custom buffered transports may need an explicit flush before the exchange
    // is considered sent. Apply the scope before this operation is first polled.
    use karmaio::runtime::FutureExt;
    writer.flush().with_cancellation(source.token()).await?;
    Ok(())
}

/// The status that answers a head this server cannot accept, with the failure
/// that its driver reports.
fn illegal_head(error: HeadError) -> (StatusCode, Error) {
    let status = match error {
        HeadError::Limit(_) => StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
        _ => StatusCode::BAD_REQUEST,
    };
    (status, Error::from(error))
}

/// Writes a bodyless `status` response with `Connection: close` when automatic
/// error responses are enabled, shuts the transport down, and returns `failure`.
/// Write failures are ignored: the original failure is what the driver reports.
async fn reply_and_close<R: AsyncRead, W: AsyncWrite>(
    writer: &mut W,
    input: ReceiveResources<'_, R, ()>,
    status: StatusCode,
    failure: Error,
    config: &ServerConfig,
    shutdown: &CancellationSource,
) -> Error {
    if !config.auto_error_response {
        return failure;
    }

    let mut headers = HeaderMap::new();
    headers.insert(CONNECTION, HeaderValue::from_static("close"));
    if config.auto_date {
        headers.insert(DATE, http_date());
    }
    let Ok(head) = prepare_response_head(
        status,
        Version::HTTP_11,
        headers,
        None,
        BodyMetadata {
            size: SizeHint::with_exact(0),
            trailers: TrailerHint::None,
        },
        &Method::GET,
        config.h1.encode,
    ) else {
        return failure;
    };

    let written = async {
        let (result, _) = write_all(writer, head.bytes, Some(shutdown.token())).await.into_parts();
        result?;
        writer.flush().with_cancellation(shutdown.token()).await?;
        writer.shutdown().with_cancellation(shutdown.token()).await?;
        Ok::<(), Error>(())
    }
    .await;
    if written.is_ok() {
        linger(input, shutdown).await;
    }
    failure
}

/// Discards input until the peer closes, for up to [`LINGER`]. Call this after
/// shutting down the writer. Closing a socket with unread input can reset it and
/// destroy the response before the peer reads it (RFC 9112, section 9.6).
/// Failures end the wait and are ignored: the response is already sent.
async fn linger<R: AsyncRead>(input: ReceiveResources<'_, R, ()>, shutdown: &CancellationSource) {
    let deadline = crate::io::deadline::after(Some(LINGER));
    let mut buffer = input.buffer;
    loop {
        karmaio::runtime::coop::consume_budget().await;
        let _ = buffer.take_all();
        let (status, returned) = input
            .strategy
            .read_until(input.reader, buffer, Some(shutdown.token()), deadline)
            .await;
        buffer = returned;
        if !matches!(status, Ok(ReadStatus::Data(_))) {
            return;
        }
    }
}

thread_local! {
    /// Connections on one runtime thread share a formatted Date per second.
    static DATE_CACHE: std::cell::RefCell<Option<(u64, HeaderValue)>> = const { std::cell::RefCell::new(None) };
}

fn http_date() -> HeaderValue {
    let now = SystemTime::now();
    let second = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    DATE_CACHE.with_borrow_mut(|cache| match cache {
        Some((cached, value)) if *cached == second => value.clone(),
        _ => {
            let value = HeaderValue::from_str(&httpdate::fmt_http_date(now)).expect("HTTP date is a valid header value");
            *cache = Some((second, value.clone()));
            value
        }
    })
}
