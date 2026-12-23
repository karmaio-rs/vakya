# Vakya

Vakya is a low-level HTTP library for Rust, built for the [Karmaio](https://github.com/karmaio-rs/karmaio) completion-based runtime.
It provides caller-driven client and server connections, streaming bodies, informational responses, protocol upgrades, graceful shutdown, and optional TLS integration.

Applications provide established transports and own dialing, listeners, task supervision, TLS configuration, connection pools, and retries. Vakya handles HTTP framing and connection execution.

> Vakya is pre-1.0. Breaking changes are made in minor releases (0.1 → 0.2) and listed in the [changelog](CHANGELOG.md).

## What Vakya provides

- Completion-native I/O over Karmaio-owned buffers.
- HTTP/1 client and server connection drivers over established transports.
- Streaming request and response bodies, trailers, bounded collection, and body combinators.
- Informational responses, request admission, graceful shutdown, deadlines, protocol upgrades, and CONNECT handoff.
- Optional Karmaio Rustls integration for already-established TLS streams.
- Optional connection and exchange tracing without recording headers, URIs, or payload contents.

Vakya does not dial, listen, resolve names, establish TLS, spawn application tasks, pool connections, or retry requests.

## Getting started

Rust **1.95** or newer is required.

```toml
[dependencies]
vakya = { version = "0.1", features = ["http1", "client", "server"] }
karmaio = { version = "0.3", features = ["macros", "net"] }
```

No Vakya features are enabled by default:

| Feature | Enables |
| --- | --- |
| `http1` | HTTP/1 protocol implementation and connection types |
| `client` | Client APIs for each enabled protocol |
| `server` | Server APIs for each enabled protocol |
| `tls` | Integration with established Karmaio Rustls streams (TLS 1.3 only; bring your own Rustls crypto provider) |
| `tls12` | `tls`, plus TLS 1.2 support in Rustls |
| `tracing` | Connection and exchange instrumentation |
| `fs` | Streaming bodies over supplied Karmaio files |
| `full` | `http1`, `client`, `server`, `tls`, `tls12`, `tracing`, and `fs` |

See the [API documentation](https://docs.rs/vakya) for the complete public surface.

## Platform notes

Each connection reads into a buffer of its own, which takes about 4 KB while it is idle. Servers with very many idle connections on Linux can enable `managed_receive(true)` on the HTTP/1 builder instead: TCP and Unix connections then wait with an io_uring managed receive and hold no receive buffer. That path requires Linux **6.12+** with io_uring enabled. Set `buffer_pool_size` on the Karmaio runtime to the number of connections that may receive at once.
The library does not perform any runtime checks, so it is up to you to ensure that the Linux kernel baseline is met.

## Examples

The repository contains complete programs for clients, servers, reverse proxying, JSON APIs, graceful shutdown, upgrades, informational responses, body utilities, and HTTPS.

Browse the [examples catalog](https://github.com/karmaio-rs/vakya/tree/main/examples).
From a checkout, run a plain HTTP server and client with:

```sh
cargo run --example hello --features http1,server
cargo run --example client --features http1,client -- http://127.0.0.1:3000/
```

## License

Licensed under either the Apache License, Version 2.0 or the MIT License, at your option.
