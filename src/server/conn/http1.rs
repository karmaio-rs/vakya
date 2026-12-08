//! HTTP/1 server connections over independently progressing Karmaio I/O halves.
//!
//! [`Builder`] returns a [`crate::connection::Connection`] for the caller to drive.
mod builder;
pub(crate) mod config;
pub use builder::Builder;
