//! Completion-native HTTP building blocks for Karmaio.
//!
//! Message metadata uses the standard [`http`] types. Vakya targets Karmaio's
//! local execution and owned-buffer model, without requiring `Send` or `Sync`
//! on application work.
//!
//! # Features
//!
//! No features are enabled by default. Protocol features (`http1`) and role
//! features (`client`, `server`) are independent: enable at least one of each
//! to get connection drivers, for example `features = ["http1", "server"]`.
//! `tls` adds supplied-TLS-stream integration without selecting a role,
//! crypto provider, or trust store; Rustls then supports TLS 1.3 only, and
//! `tls12` adds TLS 1.2. `fs` adds supplied-file streaming bodies.
//! `tracing` observes lifecycle events, and `full` enables everything.
//!
//! # Execution and ownership
//!
//! Applications supply established transports and drive the returned connection
//! future concurrently with their service or client operations. Vakya does not
//! spawn a driver, establish TLS, resolve names, pool connections, or retry
//! accepted requests. See the `client` and `server` modules for role entry points.
//!
//! A connection makes progress only while it is driven: await it, spawn it on
//! the local runtime, or poll it alongside the code that sends requests or
//! consumes bodies. Waiting on a response, a completion receipt, or an
//! incoming-body drain does not drive the connection by itself.
//!
//! [`body::Body`] uses native async methods and Karmaio-owned buffers.
//! [`body::Incoming`] applies bounded demand; dropping it abandons unfinished
//! receiving. A final response head can arrive before its request's upload
//! completes.
//!
//! Every explicit ending — graceful shutdown, abort, and timeouts — cancels
//! and then awaits retained transport operations before returning, so their
//! buffers are recovered. Dropping a connection instead is always memory-safe
//! for Karmaio buffers, but it does not flush pending output, shut down the
//! transport, or return recovered buffers to body producers through
//! [`body::Body::recycle`].
//!
//! HTTP/1 is implemented; HTTP/2 and HTTP/3 are outside the current API.

#![warn(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod body;
pub mod error;
pub mod service;

mod waker;

#[cfg(all(any(feature = "client", feature = "server"), not(feature = "http1")))]
compile_error!("the `client` and `server` features require a protocol feature: enable `http1`");

// A protocol feature without a role compiles no protocol code; keep its
// dependencies referenced so that configuration builds without warnings.
#[cfg(all(feature = "http1", not(any(feature = "client", feature = "server"))))]
use {httparse as _, itoa as _};

pub use error::Error;
#[doc(no_inline)]
pub use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, Uri, Version};

// The next items need a protocol and at least one role. A macro that repeats the
// condition would hide the files behind them from `cargo fmt`.
#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
mod io;
#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
mod proto;
#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
mod trace;

#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
#[cfg_attr(
    docsrs,
    doc(cfg(all(feature = "http1", any(feature = "client", feature = "server"))))
)]
pub mod connection;

#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
#[cfg_attr(
    docsrs,
    doc(cfg(all(feature = "http1", any(feature = "client", feature = "server"))))
)]
pub mod upgrade;

#[cfg(test)]
#[allow(dead_code)] // Unit-test feature sets use different transport helpers.
#[path = "../tests/support/transport.rs"]
mod test_transport;

#[cfg(all(feature = "server", feature = "http1"))]
#[cfg_attr(docsrs, doc(cfg(all(feature = "server", feature = "http1"))))]
pub mod server;

#[cfg(all(feature = "client", feature = "http1"))]
#[cfg_attr(docsrs, doc(cfg(all(feature = "client", feature = "http1"))))]
pub mod client;

#[cfg(feature = "tls")]
#[cfg_attr(docsrs, doc(cfg(feature = "tls")))]
pub mod tls;

#[cfg(feature = "http1")]
#[cfg_attr(docsrs, doc(cfg(feature = "http1")))]
pub mod ext;
