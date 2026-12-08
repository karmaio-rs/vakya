# Changelog

All notable changes to this project will be documented in this file.

The project follows [Semantic Versioning](https://semver.org/). During the `0.1.0` alpha series, APIs and behavior may change between prereleases.

## [Unreleased]

### Added

- `Connection` implements `IntoFuture`, so a connection can be awaited or spawned directly.
- HTTP/1 builders have a `managed_receive` setting, on by default, that lets connections wait for input with Karmaio managed receives where the transport supports them.
- `RequestContext::into_parts` separates a `RequestControl` (close and informational responses) from a `server::UpgradeSlot`, so each can be handed to different code.
- `body::channel` creates a bounded `ChannelSender` and `ChannelBody` pair for producing a body from other local code, with trailers, abort, and buffer recycling back to the sender. Dropping the sender without `finish` or `send_trailers` fails the body instead of ending it early.
- `ext::ReasonPhrase` (with the `http1` feature) carries non-canonical HTTP/1 reason phrases. Clients record a received phrase that differs from the canonical one, and servers write a phrase found in a response's extensions, so forwarded responses keep their status line.
- `connection::GracefulShutdown` coordinates graceful shutdown across many connections: `watch` drives a connection as a group member, and `shutdown` or `shutdown_with_deadline` stops every member, including ones watched later, then waits for all of them to return.
- The HTTP/1 server builder has an `idle_timeout` setting, 60 seconds by default, bounding the wait for the first byte of each request, including the keep-alive wait between requests. Expiry closes the connection cleanly instead of reporting an error.
- `Error` is also exported from the crate root.
- `Connection`, `SendRequest`, `RequestPermit`, `PendingResponse`, `UploadControl`, and `ExchangeCompletion` implement `Debug`.
- `&WithContext`, `Box<WithContext>`, and `Rc<WithContext>` implement `HttpService`, so one context-aware service can be shared.
- HTTP/1 servers send `408 Request Timeout` before closing when `head_timeout` expires with a request head partly received. `auto_error_response(false)` disables it, as for 400 and 431.

### Changed

- `collect` returns a single-frame body without copying when its data type converts to `Bytes` without a copy (`Bytes`, `BytesMut`, `Vec<u8>`, `Box<[u8]>`, `String`, and static slices), including an `Incoming` body received in one frame; that buffer is not returned through `Body::recycle`. To tell, the first frame is held while the next one is awaited, unless the body's size bounds show that more data follows. Multi-frame bodies are copied and recycled as before.
- HTTP/1 submits a message head together with its first ready body frame, and the final chunk together with the chunked terminator, so a small response or request takes one vectored write instead of two or three.

- Ready body frames and partial-write retries yield through Karmaio's per-task cooperative budget, shared with Karmaio's channels and locks, instead of a private per-loop counter.
- Vakya enables Karmaio's `sync` feature. Connection shutdown wakes every waiting reservation and the driver through a Karmaio `Notify`, rather than one remembered waker that relayed the wake-up.
- **Breaking:** requires Karmaio 0.2 and Rustls 0.23.48.
- **Breaking:** `Connection` and `BoxedConnection` are exported only from `connection`; the `client::conn::http1` and `server::conn::http1` paths are removed.
- **Breaking:** `ConnectionOutcome`, `ConnectionParts`, `UpgradeKind`, `ResponseEvent`, and `CollectError` are `#[non_exhaustive]`.
- **Breaking:** `incoming_body_limits` is replaced by the `incoming_chunk_line_limit` and `incoming_trailer_limits` builder settings.
- **Breaking:** removed the free `body::collect` function; use `BodyExt::collect`, borrowing with `&mut body` to keep the producer.
- **Breaking:** removed `BodyExt::map_frame` and `MapFrame`; use `map_data` to transform payloads.
- **Breaking:** body adapters are created only through `BodyExt`. Removed the `new` constructors of `BoxBody`, `MapError`, `InspectFrame`, `WithTrailers`, `BodyStream`, and `BodyDataStream`, and `MapError`'s `get_ref`, `get_mut`, and `into_inner`.
- **Breaking:** `tls` no longer selects Rustls's `ring` provider or enables TLS 1.2, following Karmaio 0.2. Pass a crypto provider to `builder_with_provider`, for example from `rustls-graviola` or Rustls with `aws-lc-rs`, and enable the new `tls12` feature for TLS 1.2. `full` includes `tls12`.
- **Breaking:** `client` and `server` no longer enable `http1`. Enable a protocol and a role together, for example `features = ["http1", "server"]`; a role without a protocol is a compile error.
- **Breaking:** concurrent `SendRequest::reserve` calls now wait in arrival order instead of failing with `Busy`.
- **Breaking:** removed `SendRequest::send_request_with_upgrade`, `SendRequest::send_request_with_typed_upgrade`, `PendingResponse::response_with_upgrade`, and `PendingResponse::response_with_typed_upgrade`. Claim with `PendingResponse::on_upgrade` before awaiting `PendingResponse::response`.
- **Breaking:** upgrade claims are a single `OnUpgrade` that resolves to `BoxedUpgraded`. Removed `on_upgrade_typed` and `BoxedOnUpgrade`; recover concrete halves with `BoxedUpgraded::downcast`, or leave the upgrade unclaimed to receive them from `ConnectionOutcome::Upgraded`.
- **Breaking:** `Incoming` yields `Bytes` instead of `IncomingData`, which is removed. Received data is `Send`, works with any `Bytes`-based body, and no longer limits a connection to one retained managed buffer. On Linux, TCP connections still receive into runtime pool buffers without copying, taking large receives out of the pool and copying small ones, and an idle connection holds no receive buffer.
- **Breaking:** removed `server::conn::http1::Builder::serve_tcp` and `client::conn::http1::Builder::handshake_tcp`. `serve_connection` and `handshake` now use managed receives for any transport that offers them, including TCP and Unix streams on Linux, so a supplied TCP stream no longer selects ordinary reads; use `managed_receive(false)` for that.
- **Breaking:** server connections accept an `HttpService` instead of `Service<(Request<Incoming>, RequestContext)>`. Every `Service<Request<Incoming>>` is an `HttpService`; wrap handlers that need the context with `server::with_context`. Removed `request_service_fn` and `RequestServiceFn`.
- **Breaking:** `SizeHint::with_bounds` returns `Option<SizeHint>` instead of a `LocalMessage` error.
- **Breaking:** removed `BusyReason::ReservationWaiter`; reservations no longer fail while another waits.
- **Breaking:** `TlsInfo::alpn_protocol` returns the negotiated identifier borrowed from the value (`Option<&[u8]>`) rather than a `'static` slice.
- **Breaking:** the HTTP/1 server's `head_timeout` starts at a request head's first byte instead of when the driver begins waiting, so it no longer includes idle keep-alive time; use `idle_timeout` for that.
- **Breaking:** HTTP/1 builder setters are infallible and return `&mut Self`. Zero limits and reversed read-buffer limits panic; timeouts too large to represent as a deadline never elapse.

## [0.1.0-alpha.1] - 2026-09-18

### Added

- Completion-native HTTP/1 client and server connection building blocks for the Karmaio runtime with Owned-buffer streaming bodies.
- Optional Karmaio Rustls integration with ALPN validation, TLS metadata, encrypted handoff, and application-owned provider and trust configuration.

[Unreleased]: https://github.com/karmaio-rs/vakya/compare/v0.1.0-alpha.1...HEAD
[0.1.0-alpha.1]: https://github.com/karmaio-rs/vakya/releases/tag/v0.1.0-alpha.1
