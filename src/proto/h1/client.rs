use super::{
    BodyMode, Expectation,
    body_io::{ReceiveEnd, incoming, map_send_error, receive_body_configured, send_body},
    decode::BodyDecoder,
    encode::{BodyEncoder, BodyMetadata, EncodeConfig, MessagePlan, prepare_request_head},
    exchange::{ActivityEnd, ExchangePolicy, HeadAction, Outcome},
    head::{HeadParser, RequestHead, ResponseRole, ValidatedRequestHead},
    header_case::HeaderCaseMap,
};
use crate::{
    Response,
    body::Body,
    body::pipe::Producer,
    client::{
        CloseReason, ExchangeOutcome, SendError, SubmitError,
        admission::{Job, Receiver},
        completion::CompletionGuard,
        conn::http1::config::Config as ClientConfig,
        response::{ActiveUpload, ContinuePermission, Control, ResponseEvent},
    },
    connection::{ConnectionOutcome, ConnectionParts},
    error::{Error, ErrorDetail, ErrorKind, TimeoutPhase},
    future::{Race, cancellable_wait, race},
    io::{
        deadline::settle_unless,
        recv::{ReadStatus, RecvBuffer},
        send::write_all,
        transport::ReceivePolicy,
    },
    upgrade::Upgraded,
};
use karmaio::{
    io::{AsyncRead, AsyncWrite, IntoOwnedSplit},
    runtime::{CancellationSource, CancellationToken, FutureExt},
};
use std::{
    future::Future,
    pin::{Pin, pin},
    time::{Duration, Instant},
};

/// How long a response may take to arrive after the peer closed its side during
/// the upload. A response sent before that is normally buffered already.
const REJECTION_GRACE: Duration = Duration::from_secs(1);

pub(crate) async fn run<I, B>(
    io: I,
    requests: Receiver<B>,
    config: ClientConfig,
    connection: crate::connection::ConnectionControl,
) -> Result<ConnectionOutcome<I::ReadHalf, I::WriteHalf>, Error>
where
    I: IntoOwnedSplit,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    let shutdown = karmaio::runtime::CancellationSource::new();
    let strategy = ReceivePolicy::new(config.h1.managed_receive);

    let mut terminal = None;
    let result = connection
        .instrument(connection.drive(
            &shutdown,
            pin!(run_inner(
                io,
                requests,
                strategy,
                config,
                &connection,
                &shutdown,
                &mut terminal
            )),
        ))
        .await;
    // The outer shutdown controller may replace a cancellation with its deadline
    // outcome. Publish only after that final originating-error composition.
    if let Some((completion, outcome)) = terminal {
        match result {
            Ok(result) => {
                completion.finish(Ok(outcome));
                Ok(result)
            }
            Err(error) => {
                let (driver, receipt) = error.split();
                completion.finish(Err(receipt));
                Err(driver)
            }
        }
    } else {
        result
    }
}

async fn run_inner<I, B>(
    io: I,
    mut requests: Receiver<B>,
    strategy: ReceivePolicy,
    config: ClientConfig,
    connection: &crate::connection::ConnectionControl,
    shutdown: &karmaio::runtime::CancellationSource,
    terminal: &mut Option<(CompletionGuard, ExchangeOutcome)>,
) -> Result<ConnectionOutcome<I::ReadHalf, I::WriteHalf>, Error>
where
    I: IntoOwnedSplit,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    let (mut reader, writer) = io.into_split();
    let mut writer = crate::io::deadline::Write {
        inner: writer,
        timeout: config.h1.write_progress_timeout,
    };
    let mut buffer = RecvBuffer::new(config.h1.preferred_read, config.h1.retained_input())?;
    let mut parser = HeadParser::<ResponseRole>::response(config.h1.head)
        .with_preserved_header_case(config.h1.preserve_header_case);
    // Canceled only when the connection ends: a canceled read may leave the
    // transport unusable.
    let idle_read = CancellationSource::new();

    let mut can_recover = true;
    let mut peer_closed = false;
    let mut exchanges = crate::trace::Exchanges::default();
    loop {
        // One read spans the idle wait and the start of the next response, so
        // no input is lost and reuse cancels nothing.
        let mut read =
            pin!(read_owned(reader, strategy, buffer, idle_read.token()).with_cancellation(shutdown.token()));
        let next = loop {
            // Input is checked first: a connection that has already closed never
            // starts a queued request, which goes back to its sender instead.
            let next = if connection.recovering() {
                Race::Second(requests.next().await)
            } else {
                race(read.as_mut(), pin!(requests.next())).await
            };
            karmaio::runtime::coop::consume_budget().await;
            match next {
                Race::First(settled) => break Race::First(settled),
                Race::Second(None) => break Race::Second(None),
                Race::Second(Some(job)) => {
                    match Started::prepare(job, config.h1.encode, config.h1.max_informational) {
                        Some(started) => break Race::Second(Some(started)),
                        // Nothing was sent, so the connection is still idle.
                        None => requests.reopen(),
                    }
                }
            }
        };
        let started = match next {
            Race::Second(Some(started)) => started,
            Race::Second(None) => {
                drop(requests);
                if connection.recovering() {
                    // This read was never submitted, so canceling it only
                    // returns the untouched transport and buffer.
                    idle_read.cancel();
                    let (_, reader, mut buffer) = read.await;
                    return Ok(ConnectionOutcome::Recovered(ConnectionParts {
                        reader,
                        writer: writer.inner,
                        read_ahead: buffer.take_all(),
                    }));
                }
                // Shut down while the read is still pending, because canceling
                // it first would fail a TLS session before its close alert.
                let closed = writer.shutdown().with_cancellation(shutdown.token()).await;
                idle_read.cancel();
                let _ = read.await;
                closed?;
                return Ok(ConnectionOutcome::Closed);
            }
            Race::First((result, ..)) => {
                // Settle admission before awaiting transport shutdown.
                drop(requests);
                if result? != ReadStatus::Eof {
                    return Err(unsolicited());
                }
                writer.shutdown().with_cancellation(shutdown.token()).await?;
                return Ok(ConnectionOutcome::Closed);
            }
        };
        let Started {
            request,
            policy,
            response,
            upload,
            upgrade,
            completion,
        } = started;
        *terminal = Some((completion, ExchangeOutcome::Closed(CloseReason::MessagePolicy)));
        let span = exchanges.next();
        let settled = span
            .instrument(exchange(
                Receiving {
                    first: read,
                    idle_read: &idle_read,
                    strategy,
                    parser: &mut parser,
                },
                &mut writer,
                request,
                policy,
                response,
                upload,
                &config,
                shutdown,
            ))
            .await?;
        span.outcome(match settled.outcome {
            Outcome::Handoff(_) => "handoff",
            Outcome::Close => "close",
            Outcome::Reusable => "reusable",
        });
        reader = settled.reader;
        buffer = settled.buffer;

        match settled.outcome {
            Outcome::Handoff(kind) => {
                drop(requests);
                let upgraded = Upgraded::new(reader, writer.inner, buffer.take_all(), kind);
                let outcome = match upgrade.fulfill(upgraded) {
                    Ok(kind) => ConnectionOutcome::UpgradeClaimed(kind),
                    Err(upgraded) => ConnectionOutcome::Upgraded(upgraded),
                };
                terminal.as_mut().expect("active receipt").1 = ExchangeOutcome::Upgraded(kind);
                return Ok(outcome);
            }
            Outcome::Close => {
                can_recover = !matches!(
                    settled.close_reason,
                    CloseReason::BodyAbandonment | CloseReason::UploadAbort | CloseReason::UploadRejected
                );
                peer_closed = settled.peer_closed;
                terminal.as_mut().expect("active receipt").1 = ExchangeOutcome::Closed(settled.close_reason);
                break;
            }
            Outcome::Reusable => {
                // No other request has been sent: read-ahead cannot belong to
                // a later response. Only handoff may transfer this prefix.
                if !buffer.bytes().is_empty() {
                    return Err(unsolicited());
                }
            }
        }

        if !requests.release() {
            terminal.as_mut().expect("active receipt").1 = ExchangeOutcome::Closed(if connection.stopping() {
                CloseReason::Shutdown
            } else {
                CloseReason::ApplicationClosure
            });
            break;
        }
        terminal
            .take()
            .expect("active receipt")
            .0
            .finish(Ok(ExchangeOutcome::Reusable));
    }
    // Close admission before awaiting transport shutdown so reservations cannot
    // wait for an exchange that will never run.
    drop(requests);
    if connection.recovering() && can_recover {
        return Ok(ConnectionOutcome::Recovered(ConnectionParts {
            reader,
            writer: writer.inner,
            read_ahead: buffer.take_all(),
        }));
    }
    let closed = writer.shutdown().with_cancellation(shutdown.token()).await;
    // A peer that closed during the upload has nothing left to shut down.
    if !peer_closed {
        closed?;
    }

    Ok(ConnectionOutcome::Closed)
}

fn unsolicited() -> Error {
    Error::new(
        ErrorKind::InvalidMessage,
        "unsolicited data on an idle HTTP connection",
    )
}

/// One transport read that owns its half, so it can outlive the idle wait it
/// was submitted in. Nothing is submitted until it is first polled.
async fn read_owned<R: AsyncRead>(
    mut reader: R,
    strategy: ReceivePolicy,
    buffer: RecvBuffer,
    cancellation: CancellationToken,
) -> OwnedRead<R> {
    let (result, buffer) = strategy.read(&mut reader, buffer, Some(cancellation)).await;
    (result, reader, buffer)
}

type OwnedRead<R> = (Result<ReadStatus, Error>, R, RecvBuffer);

/// The receive direction of one exchange. `first` is the read carried over from
/// the idle wait; it returns the read half and buffer that later reads use.
struct Receiving<'a, F> {
    first: Pin<&'a mut F>,
    idle_read: &'a CancellationSource,
    strategy: ReceivePolicy,
    parser: &'a mut HeadParser<ResponseRole>,
}

/// Settle a read submitted before this exchange, applying the exchange's
/// cancellation and head deadline to it.
async fn finish_first_read<F, R, E>(
    mut read: Pin<&mut F>,
    idle_read: &CancellationSource,
    exchange: CancellationToken,
    overdue: Pin<&mut E>,
) -> OwnedRead<R>
where
    F: Future<Output = OwnedRead<R>>,
    E: Future<Output = ()>,
{
    let ended = async { matches!(race(pin!(exchange.cancelled()), overdue).await, Race::Second(())) };
    match race(read.as_mut(), pin!(ended)).await {
        Race::First(settled) => settled,
        Race::Second(elapsed) => {
            idle_read.cancel();
            let (result, reader, buffer) = read.await;
            (timed_head(result, elapsed), reader, buffer)
        }
    }
}

/// Ends when the final response head is overdue. The budget starts when the
/// upload is over, because until then the peer may still be waiting for it.
async fn head_overdue(control: &Control, timeout: Option<Duration>) {
    control.upload_ended().await;
    match control.head_deadline(timeout) {
        Some(deadline) => karmaio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

/// Reports an expired head budget, preserving independent failures.
fn timed_head(result: Result<ReadStatus, Error>, elapsed: bool) -> Result<ReadStatus, Error> {
    if elapsed && (result.is_ok() || result.as_ref().is_err_and(Error::is_canceled)) {
        Err(head_timeout())
    } else {
        result
    }
}

fn head_timeout() -> Error {
    Error::new(ErrorKind::Timeout, "HTTP head deadline exceeded").with_detail(ErrorDetail::Timeout(TimeoutPhase::Head))
}

struct SettledExchange<R> {
    reader: R,
    buffer: RecvBuffer,
    outcome: Outcome,
    close_reason: CloseReason,
    /// The upload failed because the peer closed its side.
    peer_closed: bool,
}

/// Receive returns policy with its recovered input only after body I/O settles.
struct ReceivedResponse<R> {
    end: ReceiveEnd,
    reader: R,
    buffer: RecvBuffer,
    policy: ExchangePolicy,
}

/// A request that passed local validation, with its driver endpoints.
struct Started<B> {
    request: RequestUpload<B>,
    policy: ExchangePolicy,
    response: Producer<ResponseEvent, SendError<B>>,
    upload: ActiveUpload,
    upgrade: crate::upgrade::PendingUpgrade,
    completion: CompletionGuard,
}

impl<B: Body> Started<B> {
    /// Prepares a queued request, or returns it to its sender unchanged when it
    /// cannot be sent.
    fn prepare(job: Job<B>, encoding: EncodeConfig, max_informational: usize) -> Option<Self> {
        let Job {
            request,
            response,
            upload,
            upgrade,
            completion,
        } = job;
        match RequestUpload::prepare(request, encoding, max_informational) {
            Ok((request, policy)) => Some(Self {
                request,
                policy,
                response,
                upload,
                upgrade,
                completion,
            }),
            Err(failure) => {
                let (request, error) = *failure;
                let (receipt, error) = error.split();
                completion.finish(Err(receipt));
                response.fail(SendError::Submission(SubmitError::new(request, error)));
                None
            }
        }
    }
}

/// Prepared before either direction is polled. Preparation errors are local.
struct RequestUpload<B> {
    plan: MessagePlan<ValidatedRequestHead>,
    body: B,
    encoder: BodyEncoder,
    // Preserve application extensions until the complete exchange scope exits.
    extensions: http::Extensions,
}

/// The version to write for a request. A request forwarded from a newer protocol
/// is still sent with the one this connection speaks. HTTP/1.0 stays available.
fn wire_version(version: http::Version) -> http::Version {
    match version {
        http::Version::HTTP_2 | http::Version::HTTP_3 => http::Version::HTTP_11,
        version => version,
    }
}

/// An unsendable request and the reason, boxed because it is the rare case.
type Unsendable<B> = Box<(http::Request<B>, Error)>;

impl<B: Body> RequestUpload<B> {
    fn prepare(
        request: http::Request<B>,
        encoding: EncodeConfig,
        max_informational: usize,
    ) -> Result<(Self, ExchangePolicy), Unsendable<B>> {
        let (mut parts, body) = request.into_parts();
        let metadata = BodyMetadata {
            size: body.size_hint(),
            trailers: body.trailer_hint(),
        };
        let mut head = RequestHead {
            method: parts.method,
            target: parts.uri,
            version: wire_version(parts.version),
            headers: parts.headers,
            header_case: None,
        };
        let original_case = parts.extensions.get::<HeaderCaseMap>();
        let prepared =
            prepare_request_head(&mut head, original_case, metadata, encoding).and_then(|(bytes, semantics)| {
                let encoder = BodyEncoder::new(semantics.body, metadata, encoding)?;
                Ok((bytes, semantics, encoder))
            });
        let (bytes, semantics, encoder) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                parts.method = head.method;
                parts.uri = head.target;
                parts.headers = head.headers;
                return Err(Box::new((http::Request::from_parts(parts, body), error.into())));
            }
        };
        let plan = MessagePlan {
            bytes,
            head: semantics.attach(head),
        };
        let policy = ExchangePolicy::new(&plan.head, max_informational);
        Ok((
            Self {
                plan,
                body,
                encoder,
                extensions: parts.extensions,
            },
            policy,
        ))
    }
}

/// How an upload that did not fail ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum UploadEnd {
    Complete,
    /// The peer answered instead of asking for the body.
    Withheld,
}

/// Borrow the producer from the exchange scope so it outlives both activities.
async fn send_request<W: AsyncWrite, B: Body>(
    writer: &mut W,
    mut bytes: bytes::Bytes,
    head: &ValidatedRequestHead,
    body: &mut B,
    encoder: &mut BodyEncoder,
    control: &Control,
    continue_wait: Option<Duration>,
) -> Result<UploadEnd, Error>
where
    B::Error: std::error::Error + 'static,
{
    let mode = head.body;
    let awaits_continue = head.expectation == Expectation::Continue
        && !matches!(mode, BodyMode::None | BodyMode::Fixed(0))
        && continue_wait.is_some();
    // The head travels with the first ready body frame unless it must reach the
    // peer first: bodyless requests and requests awaiting 100 Continue.
    if mode == BodyMode::None || awaits_continue {
        let (result, _) = write_all(writer, std::mem::take(&mut bytes), Some(control.upload.token()))
            .await
            .into_parts();
        result?;
    }
    if awaits_continue && let Some(timeout) = continue_wait {
        writer.flush().with_cancellation(control.upload.token()).await?;

        // Receive settles permission before offering a 100 or final event;
        // an application pause cannot hold the upload's permission.
        // Expiry of the bounded wait permits the upload.
        let wait = async {
            match crate::io::deadline::after(Some(timeout)) {
                Some(deadline) => karmaio::time::timeout_at(deadline, control.wait_continue())
                    .await
                    .unwrap_or(ContinuePermission::Granted),
                None => control.wait_continue().await,
            }
        };
        match cancellable_wait(wait, Some(control.upload.token())).await {
            Some(ContinuePermission::Granted) => {}
            Some(ContinuePermission::Refused) => return Ok(UploadEnd::Withheld),
            None => return Err(Error::new(ErrorKind::Canceled, "Continue wait canceled")),
        }
    }

    if mode != BodyMode::None {
        send_body(writer, bytes, body, encoder, Some(control.upload.token()))
            .await
            .map_err(|error| map_send_error(error, "request body failed", "request production canceled"))?;
    }
    writer.flush().with_cancellation(control.upload.token()).await?;
    control.upload_complete.set(true);
    Ok(UploadEnd::Complete)
}

#[allow(clippy::too_many_arguments)] // Both directions and the request's endpoints settle in one scope.
async fn exchange<F, R, W, B>(
    receiving: Receiving<'_, F>,
    writer: &mut W,
    request: RequestUpload<B>,
    policy: ExchangePolicy,
    response: Producer<ResponseEvent, SendError<B>>,
    active: ActiveUpload,
    config: &ClientConfig,
    shutdown: &karmaio::runtime::CancellationSource,
) -> Result<SettledExchange<R>, Error>
where
    F: Future<Output = OwnedRead<R>>,
    W: AsyncWrite,
    B: Body,
    B::Error: std::error::Error + 'static,
    R: AsyncRead,
{
    let mut response = Some(response);
    let control = active.control().clone();

    let work = exchange_inner(receiving, writer, request, policy, &mut response, active, config);
    let result = {
        let mut work = pin!(work);
        let mut canceled = pin!(shutdown.token().cancelled());

        match race(canceled.as_mut(), work.as_mut()).await {
            Race::First(()) => {
                control.cancel();
                work.await
            }
            Race::Second(result) => result,
        }
    };

    match result {
        Err(error) => {
            if let Some(response) = response {
                let (driver, observer) = error.split();
                response.fail(SendError::Exchange(observer));
                Err(driver)
            } else {
                Err(error)
            }
        }
        Ok(result) => Ok(result),
    }
}

async fn exchange_inner<F, R, W, B>(
    receiving: Receiving<'_, F>,
    writer: &mut W,
    upload: RequestUpload<B>,
    policy: ExchangePolicy,
    response: &mut Option<Producer<ResponseEvent, SendError<B>>>,
    active: ActiveUpload,
    config: &ClientConfig,
) -> Result<SettledExchange<R>, Error>
where
    F: Future<Output = OwnedRead<R>>,
    W: AsyncWrite,
    B: Body,
    B::Error: std::error::Error + 'static,
    R: AsyncRead,
{
    let control = &*active.control().clone();
    // Keep request-owned resources in their original scope and drop order.
    let _extensions = upload.extensions;
    let mut body = upload.body;
    let plan = upload.plan;
    let mut encoder = upload.encoder;
    let send = async {
        // Dropped with this activity, however it ends.
        let _active = active;
        send_request(
            writer,
            plan.bytes,
            &plan.head,
            &mut body,
            &mut encoder,
            control,
            config.continue_wait,
        )
        .await
    }
    .with_cancellation(control.exchange.token());
    let receive = receive(receiving, policy, response, control, config);
    let mut send = pin!(send);
    let mut receive = pin!(receive);

    // The first terminal direction may request cancellation of its peer. Retain
    // and await that peer here before interpreting either result or reusing I/O.
    let (sent, received) = match race(receive.as_mut(), send.as_mut()).await {
        Race::First(received) => {
            if received.is_err()
                || received
                    .as_ref()
                    .is_ok_and(|received| matches!(received.end, ReceiveEnd::Abandoned))
            {
                control.cancel();
            }
            (send.await, received)
        }
        Race::Second(Err(error)) if is_peer_closure(&error) => {
            // A peer that rejects a request often responds and closes without
            // reading the rest of it. Prefer that response to the write failure.
            let received = {
                let mut grace = pin!(karmaio::time::sleep(REJECTION_GRACE));
                match race(receive.as_mut(), grace.as_mut()).await {
                    Race::First(received) => received,
                    Race::Second(()) => {
                        if !control.answered.get() {
                            control.cancel();
                        }
                        receive.await
                    }
                }
            };
            // Without a complete response, the closure is what ended both directions.
            if received.is_err() {
                return Err(error);
            }
            (Err(error), received)
        }
        Race::Second(sent) => {
            // Explicit upload abort preserves response receiving. Every other
            // send failure cancels and settles the retained read before return.
            if sent
                .as_ref()
                .is_err_and(|error| !error.is_canceled() || !explicit_abort(control))
            {
                control.cancel();
            }
            (sent, receive.await)
        }
    };

    finish_exchange(sent, received, explicit_abort(control))
}

/// Pure composition of already-settled results; cancellation happens above.
fn finish_exchange<R>(
    sent: Result<UploadEnd, Error>,
    received: Result<ReceivedResponse<R>, Error>,
    upload_aborted: bool,
) -> Result<SettledExchange<R>, Error> {
    // Prefer the originating failure over the other half's cancellation.
    let ReceivedResponse {
        end,
        reader,
        buffer,
        policy,
    } = match received {
        Ok(result) => result,
        Err(error) => {
            return Err(match sent {
                Err(sent) if !sent.is_canceled() && error.is_canceled() => sent,
                _ => error,
            });
        }
    };

    let peer_closed = sent.as_ref().is_err_and(is_peer_closure);
    let response_end = match end {
        ReceiveEnd::Failed(error) => return Err(error),
        ReceiveEnd::Abandoned => {
            if let Err(error) = sent
                && !error.is_canceled()
                && !peer_closed
            {
                return Err(error);
            }
            return Ok(SettledExchange {
                reader,
                buffer,
                outcome: policy.finish(ActivityEnd::Retired, ActivityEnd::Retired)?,
                close_reason: CloseReason::BodyAbandonment,
                peer_closed,
            });
        }
        ReceiveEnd::Complete => ActivityEnd::Complete,
    };

    let (request_end, close_reason) = match sent {
        // An abort can race with successful completion. Admission must still
        // retire: the application requested abort while upload was unfinished.
        Ok(_) if upload_aborted => (ActivityEnd::Retired, CloseReason::UploadAbort),
        Err(error) if upload_aborted && error.is_canceled() => (ActivityEnd::Retired, CloseReason::UploadAbort),
        // The peer has already given its complete response.
        Err(_) if peer_closed => (ActivityEnd::Retired, CloseReason::UploadRejected),
        Err(error) => return Err(error),
        Ok(UploadEnd::Withheld) => (ActivityEnd::Retired, CloseReason::UploadRejected),
        Ok(UploadEnd::Complete) => (ActivityEnd::Complete, CloseReason::MessagePolicy),
    };
    Ok(SettledExchange {
        reader,
        buffer,
        outcome: policy.finish(request_end, response_end)?,
        close_reason,
        peer_closed,
    })
}

/// Whether a send failed because the peer no longer receives, which does not
/// rule out a response that it sent before.
fn is_peer_closure(error: &Error) -> bool {
    use std::io::ErrorKind::{BrokenPipe, ConnectionAborted, ConnectionReset};
    error.kind() == ErrorKind::Io
        && std::error::Error::source(error)
            .and_then(|source| source.downcast_ref::<std::io::Error>())
            .is_some_and(|source| matches!(source.kind(), BrokenPipe | ConnectionAborted | ConnectionReset))
}

fn explicit_abort(control: &Control) -> bool {
    control.aborted.get()
}

async fn receive<F, R, B>(
    receiving: Receiving<'_, F>,
    mut state: ExchangePolicy,
    response: &mut Option<Producer<ResponseEvent, SendError<B>>>,
    control: &Control,
    config: &ClientConfig,
) -> Result<ReceivedResponse<R>, Error>
where
    F: Future<Output = OwnedRead<R>>,
    R: AsyncRead,
{
    let Receiving {
        first,
        idle_read,
        strategy,
        parser,
    } = receiving;
    let mut overdue = pin!(head_overdue(control, config.h1.head_timeout));
    let (result, mut reader, mut buffer) =
        finish_first_read(first, idle_read, control.exchange.token(), overdue.as_mut()).await;
    let mut status = result?;
    let head = loop {
        // Input that is always ready would never let the timer be polled.
        if control
            .head_deadline(config.h1.head_timeout)
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(head_timeout());
        }

        match parser.head_len(buffer.bytes())? {
            Some(consumed) => {
                let input = buffer.take_shared_prefix(consumed)?;
                let (head, action) = state.receive_head(parser.parse_shared(input)?)?;

                crate::trace::response_head(head.head.status.as_u16());
                match action {
                    HeadAction::Final => {
                        // A success can still want the body: some servers
                        // respond before they read it, without a 100.
                        control.decide_continue(if head.head.status.is_success() {
                            ContinuePermission::Granted
                        } else {
                            ContinuePermission::Refused
                        });
                        break head;
                    }
                    HeadAction::Informational => {
                        if head.head.status == 100 {
                            control.decide_continue(ContinuePermission::Granted);
                        }

                        let mut message = Response::new(());
                        #[cfg(feature = "tls")]
                        if let Some(info) = &config.h1.tls_info {
                            message.extensions_mut().insert(info.clone());
                        }
                        if let Some(header_case) = head.head.header_case {
                            message.extensions_mut().insert(header_case);
                        }
                        if let Some(reason) = head.head.reason {
                            message.extensions_mut().insert(reason);
                        }
                        *message.status_mut() = head.head.status;
                        *message.version_mut() = head.head.version;
                        *message.headers_mut() = head.head.headers;

                        let offer = pin!(offer_event(response, ResponseEvent::Informational(message), control));
                        match race(offer, overdue.as_mut()).await {
                            Race::First(offered) => offered?,
                            Race::Second(()) => return Err(head_timeout()),
                        }

                        continue;
                    }
                    HeadAction::Upgrade(_) => {
                        control.decide_continue(ContinuePermission::Granted);
                        break head;
                    }
                }
            }
            None => {
                if status == ReadStatus::Eof {
                    return Err(Error::new(
                        if buffer.bytes().is_empty() {
                            ErrorKind::Closed
                        } else {
                            ErrorKind::InvalidMessage
                        },
                        "connection ended before a final response head",
                    ));
                }
                let read = pin!(strategy.read(&mut reader, buffer, Some(control.exchange.token())));
                let ((result, returned), elapsed) = settle_unless(overdue.as_mut(), read).await;
                buffer = returned;
                status = timed_head(result, elapsed)?;
            }
        }
    };

    control.answered.set(true);

    let (producer, incoming) = incoming(head.body);
    let incoming = incoming.with_drain_config(config.h1.drain);

    let mut message = Response::new(incoming);
    #[cfg(feature = "tls")]
    if let Some(info) = &config.h1.tls_info {
        message.extensions_mut().insert(info.clone());
    }
    if let Some(header_case) = head.head.header_case {
        message.extensions_mut().insert(header_case);
    }
    if let Some(reason) = head.head.reason {
        message.extensions_mut().insert(reason);
    }
    *message.status_mut() = head.head.status;
    *message.version_mut() = head.head.version;
    *message.headers_mut() = head.head.headers;

    offer_event(response, ResponseEvent::Final(message), control).await?;
    response.take().expect("final response offered once").close();

    let (end, buffer) = match producer {
        Some(producer) => {
            receive_body_configured(
                &mut reader,
                strategy,
                buffer,
                &mut BodyDecoder::with_limits(head.body, config.h1.decode),
                producer,
                Some(control.exchange.token()),
                config.h1.body_progress_timeout,
            )
            .await
        }
        None => (ReceiveEnd::Complete, buffer),
    };

    match end {
        ReceiveEnd::Failed(error) => Err(error),
        end => Ok(ReceivedResponse {
            end,
            reader,
            buffer,
            policy: state,
        }),
    }
}

async fn offer_event<E>(
    response: &mut Option<Producer<ResponseEvent, E>>,
    event: ResponseEvent,
    control: &Control,
) -> Result<(), Error> {
    let observed = cancellable_wait(
        response.as_mut().expect("response stream remains open").offer(event),
        Some(control.exchange.token()),
    )
    .await;

    if !matches!(observed, Some(Ok(()))) {
        return Err(Error::new(ErrorKind::Canceled, "response observation abandoned"));
    }

    Ok(())
}
