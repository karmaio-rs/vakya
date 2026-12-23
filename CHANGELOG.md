# Changelog

All notable changes to this project will be documented in this file.

The project follows [Semantic Versioning](https://semver.org/). Before 1.0, breaking changes are made only in minor releases (for example, 0.1 to 0.2).

## [Unreleased]

### Added

- Client connections watch the transport between requests. If the peer closes an idle connection or sends unsolicited data, the driver ends and `SendRequest::is_closed` becomes true. `Connection::run_without_shutdown` keeps its earlier behavior and does not watch.
- `SendError::into_error`.
- `CloseReason::UploadRejected` reports a peer that responded without taking the whole request.
- Services can return any error that converts into `Box<dyn std::error::Error>`, including that box itself.
- `UploadControl::finished` waits until a request's upload is over, whether it was sent, failed, or was aborted.

### Changed (breaking)

- Vakya requires Karmaio 0.3.
- A queued request that the driver never started, because the connection closed first, comes back unchanged in `SendError::Submission`. For this, `PendingResponse` has the request body type as a parameter, and its `response` and `next_event` methods return `SendError` instead of `Error`.
- A request that cannot be sent, for example without `Host` or with a head above the outgoing limit, also comes back in `SendError::Submission`, and the connection stays open. Before, it ended the connection and was lost. Check `Error::kind` before you retry a `Submission`: only `Closed` means that another connection can help.
- `SendError` is `#[non_exhaustive]`, so matching it needs a fallback arm.
- The client `head_timeout` starts when the upload is over, not when the request starts.
- The `source` of `SendError`, `SubmitError`, and `body::Either` errors is the cause of the error they display, not that same error again. To reach the `Error`, use `SendError::error`, `SubmitError::error`, or the `Either` variants.

### Changed

- Requests without content no longer send `Content-Length: 0` when their method does not expect any: `GET`, `HEAD`, `DELETE`, `OPTIONS`, `TRACE`, and `CONNECT`.
- Clients accept responses with status codes from 600 to 999, which some servers send although they are not valid. Servers still refuse to send them.
- A client whose request expects `100-continue` does not send the body after a final response other than 2xx. It closes the connection after that response.
- A server that shuts down gracefully during a request adds `Connection: close` to the response, unless its transport is to be recovered.
- A `HEAD` response with an empty body no longer gets a synthesized `Content-Length: 0`.
- The connection decides the HTTP version of the messages it sends. Requests marked HTTP/2 or HTTP/3 are sent as HTTP/1.1, and responses use the version of their request. Before, forwarding an HTTP/2 message failed, and a response marked HTTP/1.0 was sent as such to HTTP/1.1 clients.
- A server that closes a connection before the client finished sending discards input after its response, until the client closes or for up to one second, so that the client receives the response instead of a connection reset. This applies to services that respond without reading a large body, and to 400, 408, and 431 replies to rejected request heads.

### Fixed

- `HEAD` responses with an empty body keep a supplied `Content-Length` or `Transfer-Encoding`. Before, the connection failed, which broke gateways.
- Servers accept requests that have only one of `Upgrade` and `Connection: upgrade`, or a malformed offer, and serve them without an upgrade. Before, they replied 400.
- Empty members in `Connection`, as in `close, `, are ignored in both roles.
- HTTP/1.0 clients receive bodies of unknown length that may have trailers. The connection's end marks the end of the body, and trailers are discarded. Before, the connection failed.
- `CONNECT` over HTTP/1.0 or with `Connection: close` can establish a tunnel.
- A supplied `Content-Length` frames a body of unknown size, for example after `map_data`, and is enforced. Trailers of such a body are discarded. Before, the connection failed.
- Incoming head, trailer, and chunk-line limits above 128 KiB take effect, because the default receive buffer grows with them. A head that does not fit in an explicit `read_buffer_limits` gets 431 instead of a closed connection.
- A server keeps the connection open when a service ignores a request body that has already arrived in full.
- If a server responds and closes during an upload, the client delivers that response instead of a broken pipe error.

## [0.1.0] - 2026-12-10

First release of the 0.1 series. Requires Rust 1.95 and Karmaio 0.2.1.

### Added

- HTTP/1 client and server connection drivers over transports you supply.
- Streaming bodies with trailers, `BodyExt` combinators, bounded `collect`, and `body::channel`.
- `server::with_context` for informational responses, upgrades, and closing a connection. Servers apply a 60-second `idle_timeout` and reply 400, 408, or 431 to bad requests.
- `connection::GracefulShutdown` for draining groups of connections, and `ext::ReasonPhrase` for non-canonical reason phrases.
- On Linux 6.12+, idle TCP and Unix connections use io_uring managed receive and hold no receive buffer. Turn it off with `managed_receive(false)`.
- Optional features: `tls`, `tls12`, `fs`, and `tracing`.

### Changed (breaking, from 0.1.0-alpha.1)

- `client` and `server` no longer enable `http1`; enable both, for example `features = ["http1", "server"]`.
- `tls` no longer selects a Rustls crypto provider or TLS 1.2. Pass a provider yourself, and enable `tls12` if you need it.
- Server connections take an `HttpService`. Wrap handlers that need the request context with `server::with_context`.
- Claim upgrades with `PendingResponse::on_upgrade`, which resolves to `BoxedUpgraded`. The `*_with_upgrade` and typed variants are removed.
- `BodyExt::collect` replaces `body::collect`, `map_data` replaces `map_frame`, and `Incoming` yields `Bytes`.
- HTTP/1 builder setters are infallible and panic on invalid limits. `head_timeout` now starts at a request's first byte; use `idle_timeout` for keep-alive waits.
- `serve_tcp` and `handshake_tcp` are removed (`serve_connection` and `handshake` take TCP streams directly), and `Connection` is exported only from `vakya::connection`.

## [0.1.0-alpha.1] - 2026-09-18

### Added

- Completion-native HTTP/1 client and server connection building blocks for the Karmaio runtime, with owned-buffer streaming bodies.
- Optional Karmaio Rustls integration with ALPN validation, TLS metadata, encrypted handoff, and application-owned provider and trust configuration.

[Unreleased]: https://github.com/karmaio-rs/vakya/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/karmaio-rs/vakya/compare/v0.1.0-alpha.1...v0.1.0
[0.1.0-alpha.1]: https://github.com/karmaio-rs/vakya/releases/tag/v0.1.0-alpha.1
