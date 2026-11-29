# Changelog

All notable changes to this project will be documented in this file.

The project follows [Semantic Versioning](https://semver.org/). During the `0.1.0` alpha series, APIs and behavior may change between prereleases.

## [Unreleased]

### Changed

- **Breaking:** `client` and `server` no longer enable `http1`. Enable a protocol and a role together, for example `features = ["http1", "server"]`; a role without a protocol is a compile error.
- **Breaking:** HTTP/1 builder setters are infallible and return `&mut Self`. Zero limits and reversed read-buffer limits panic; timeouts too large to represent as a deadline never elapse.

## [0.1.0-alpha.1] - 2026-09-18

### Added

- Completion-native HTTP/1 client and server connection building blocks for the Karmaio runtime with Owned-buffer streaming bodies.
- Optional Karmaio Rustls integration with ALPN validation, TLS metadata, encrypted handoff, and application-owned provider and trust configuration.

[Unreleased]: https://github.com/karmaio-rs/vakya/compare/v0.1.0-alpha.1...HEAD
[0.1.0-alpha.1]: https://github.com/karmaio-rs/vakya/releases/tag/v0.1.0-alpha.1
