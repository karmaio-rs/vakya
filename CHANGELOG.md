# Changelog

All notable changes to this project will be documented in this file.

The project follows [Semantic Versioning](https://semver.org/). Before 1.0, breaking changes are made only in minor releases (for example, 0.1 to 0.2).

## [Unreleased]

## [0.2.0] - 2026-12-24

HTTP/1 is rebuilt: it spends much less CPU time per message, moves large bodies faster, and server connections take less memory. Requires Karmaio 0.3.

### Added

- `half_close` lets an HTTP/1 server answer clients that close their sending side early.
- `unread_body_limit` sets how much of an unread request body an HTTP/1 server discards to keep the connection open, 64 KB by default.
- `UploadControl::finished` waits until a request's upload is over.
- `Body::prefer_whole` tells a body that its consumer wants all of the content at once. Bodies that wrap another one should pass it on.
- Services can return any error that converts into `Box<dyn std::error::Error>`.

### Changed (breaking)

- Requests that were never sent come back in `SendError::Submission`. Retry on another connection only if `Error::kind` is `Closed`.
- `PendingResponse` has the request body type as a parameter, and its `response` and `next_event` methods return `SendError`.
- `SendError` is `#[non_exhaustive]`.
- The client `head_timeout` starts when the upload is over, not when the request starts.
- If a client leaves during a request, the server drops the service call or response body, and `run` returns a `Closed` error. To answer clients that only close their sending side, enable `half_close`.
- `managed_receive` is off by default. Servers on Linux with very many idle connections can enable it to save memory.
- The first argument of `read_buffer_limits` is the largest read, not the size of every read. The defaults are now 256 KB and 512 KB.

### Fixed

- On Linux, connections with `managed_receive` no longer fail with "No buffer space available" when the buffer pool is empty.
- Clients receive a response that the server sends before the upload is over, instead of a connection error.
- Aborting an upload before its head was sent fails the request instead of leaving it waiting forever.
- HTTP/2 messages can be forwarded over HTTP/1, and `HEAD` responses keep their `Content-Length`. Both used to fail in gateways.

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

[Unreleased]: https://github.com/karmaio-rs/vakya/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/karmaio-rs/vakya/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/karmaio-rs/vakya/compare/v0.1.0-alpha.1...v0.1.0
[0.1.0-alpha.1]: https://github.com/karmaio-rs/vakya/releases/tag/v0.1.0-alpha.1
