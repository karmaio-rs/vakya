//! TLS metadata for connections over established Karmaio TLS streams.
//!
//! Applications configure Rustls providers, certificates, trust, peer names,
//! and ALPN, then perform the TLS handshake through Karmaio. Vakya's HTTP/1
//! TLS constructors accept absent ALPN or `http/1.1` and use portable decrypted
//! reads. This feature does not select a crypto provider or trust store: pass
//! one to `builder_with_provider`, for example from `rustls-graviola` or
//! Rustls with `aws-lc-rs`. Only TLS 1.3 is enabled unless `tls12` is too.
//!
//! A typed CONNECT handoff can be passed directly through Karmaio TLS and back
//! into Vakya. The application supplies the configured connector and drives
//! the resulting connection alongside its requests (requires `client,tls`).
//!
//! ```no_run
//! # #[cfg(feature = "client")]
//! async fn request_through_tunnel<R, W>(
//!     tunnel: vakya::upgrade::Upgraded<R, W>,
//!     connector: &karmaio::tls::TlsConnector,
//! ) -> Result<(), Box<dyn std::error::Error>>
//! where
//!     R: karmaio::io::AsyncRead + 'static,
//!     W: karmaio::io::AsyncWrite + 'static,
//! {
//!     use vakya::{Request, body::{BodyExt, Empty}, client::conn::http1::Builder};
//!     let tls = connector.connect("example.com".try_into()?, tunnel).await?;
//!     let (sender, connection) = Builder::new().handshake_tls::<_, Empty>(tls)?;
//!     let driver = karmaio::runtime::spawn_local(connection.run());
//!     let response = sender.send_request(Request::builder()
//!         .uri("/").header("host", "example.com").body(Empty::new())?).await?;
//!     let body = response.into_body().collect(1024 * 1024).await?;
//!     drop(body);
//!     drop(sender);
//!     driver.await??;
//!     Ok(())
//! }
//! ```

#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
use crate::error::{Error, ErrorKind};
pub use karmaio::tls::rustls;

/// The ALPN identifier used for HTTP/1.1 connections.
pub const HTTP_11_ALPN: &[u8] = b"http/1.1";

/// Negotiated TLS metadata for an HTTP connection.
///
/// The TLS-specific constructors insert this value into the extensions of every request received by a
/// TLS server and every response received by a TLS client. The metadata is a
/// compact snapshot and does not retain the TLS session or certificate chain.
#[derive(Clone, Debug)]
pub struct TlsInfo {
    // Owned rather than a flag so protocols beyond HTTP/1.1 can be reported.
    alpn_protocol: Option<std::sync::Arc<[u8]>>,
    protocol_version: Option<rustls::ProtocolVersion>,
    cipher_suite: Option<rustls::CipherSuite>,
    handshake_kind: Option<rustls::HandshakeKind>,
    // Shared so cloning into each message's extensions does not allocate.
    server_name: Option<std::sync::Arc<str>>,
}

impl TlsInfo {
    #[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
    pub(crate) fn new(
        alpn_protocol: Option<&[u8]>,
        protocol_version: Option<rustls::ProtocolVersion>,
        cipher_suite: Option<rustls::SupportedCipherSuite>,
        handshake_kind: Option<rustls::HandshakeKind>,
        server_name: Option<&str>,
    ) -> Self {
        Self {
            alpn_protocol: alpn_protocol.map(Into::into),
            protocol_version,
            cipher_suite: cipher_suite.map(|suite| suite.suite()),
            handshake_kind,
            server_name: server_name.map(Into::into),
        }
    }

    /// Returns the negotiated ALPN protocol, if the peer selected one.
    ///
    /// Vakya accepts only `http/1.1`, so this is either that identifier or
    /// `None` when the handshake completed without ALPN negotiation.
    #[inline]
    pub fn alpn_protocol(&self) -> Option<&[u8]> {
        self.alpn_protocol.as_deref()
    }

    /// Returns the negotiated TLS protocol version.
    #[inline]
    pub const fn protocol_version(&self) -> Option<rustls::ProtocolVersion> {
        self.protocol_version
    }

    /// Returns the negotiated TLS cipher suite.
    #[inline]
    pub const fn cipher_suite(&self) -> Option<rustls::CipherSuite> {
        self.cipher_suite
    }

    /// Returns whether the connection used a full or resumed handshake.
    #[inline]
    pub const fn handshake_kind(&self) -> Option<rustls::HandshakeKind> {
        self.handshake_kind
    }

    /// Returns the server name supplied through SNI on an accepted connection.
    ///
    /// Client-side metadata returns `None`; the application supplies the peer
    /// name when establishing TLS. SNI alone does not authenticate a client.
    #[inline]
    pub fn server_name(&self) -> Option<&str> {
        self.server_name.as_deref()
    }
}

#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
pub(crate) fn validate_alpn(protocol: Option<&[u8]>) -> Result<(), Error> {
    match protocol {
        None | Some(HTTP_11_ALPN) => Ok(()),
        Some(_) => Err(Error::new(
            ErrorKind::Unsupported,
            "negotiated TLS protocol is not HTTP/1.1",
        )),
    }
}
