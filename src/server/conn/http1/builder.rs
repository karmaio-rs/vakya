use super::config::Config;
use crate::connection::{Connection, ConnectionControl, ConnectionOutcome};
use crate::{body::Body, error::Error, proto::h1::server, server::HttpService};
use karmaio::io::IntoOwnedSplit;
use std::future::Future;

/// Configuration for low-level HTTP/1 server connections.
///
/// Defaults bound heads to 64 KiB/100 fields, retained input to 512 KiB with
/// reads of up to 256 KiB, chunk lines to 8 KiB, total chunk extensions to 16 KiB,
/// and trailers to 16 KiB/32 fields.
/// Missing Date headers are inserted where HTTP requires them.
#[derive(Clone, Debug, Default)]
pub struct Builder {
    config: Config,
}

impl Builder {
    /// Create a builder with bounded defaults.
    pub fn new() -> Self {
        Self::default()
    }

    crate::proto::h1::config::shared_builder_setters!();

    /// Set how long a connection may wait for the first byte of a request.
    ///
    /// This bounds the wait for the first request on a new connection and the
    /// keep-alive wait between requests. When it expires the connection closes
    /// cleanly, like a peer EOF between requests, and `run()` returns success.
    /// Once a byte arrives, [`Self::head_timeout`] applies instead.
    /// Defaults to 60 seconds; `None` disables it. Zero is an immediately
    /// expired budget; a duration too large to represent as a deadline never
    /// elapses.
    pub fn idle_timeout(&mut self, timeout: Option<std::time::Duration>) -> &mut Self {
        self.config.idle_timeout = timeout;
        self
    }

    /// Set the total deadline for receiving a request head, starting at its first byte.
    ///
    /// Idle time before the first byte is bounded by [`Self::idle_timeout`]
    /// instead. Incremental bytes do not reset this budget, which bounds peers
    /// that trickle a head slowly. Pipelined input already buffered starts the
    /// budget as soon as the previous exchange ends. Expiry sends 408 Request
    /// Timeout when [`Self::auto_error_response`] is enabled, then fails
    /// `run()` with `Timeout`. Defaults to 30 seconds; `None` disables it. Zero is an
    /// immediately expired budget; a duration too large to represent as a
    /// deadline never elapses.
    pub fn head_timeout(&mut self, timeout: Option<std::time::Duration>) -> &mut Self {
        self.config.h1.head_timeout = timeout;
        self
    }

    /// Enable or disable automatic Date insertion. Supplied values are preserved.
    pub fn auto_date(&mut self, enabled: bool) -> &mut Self {
        self.config.auto_date = enabled;
        self
    }

    /// Send an error response before closing when a request head fails.
    ///
    /// Illegal heads get 400, heads that exceed configured limits get 431, and
    /// heads still incomplete when [`Self::head_timeout`] expires get 408.
    /// Defaults to `true`. Partial heads that end at EOF, and connections closed
    /// by [`Self::idle_timeout`], still close without a response.
    ///
    /// After the response, the connection discards input until the peer closes,
    /// for up to one second, so that a peer that is still sending receives it.
    pub fn auto_error_response(&mut self, enabled: bool) -> &mut Self {
        self.config.auto_error_response = enabled;
        self
    }

    /// Set how much of a request body to read after the service dropped it.
    ///
    /// A client that is still sending would otherwise cost the connection: the
    /// next request starts only where this one ends. If the rest is known to be
    /// longer than this, turns out to be longer, or takes more than a second
    /// after the response, the connection closes instead. The limit counts bytes
    /// on the wire. Defaults to 64 KiB; zero reads nothing more.
    pub fn unread_body_limit(&mut self, bytes: u64) -> &mut Self {
        self.config.unread_body_limit = bytes;
        self
    }

    /// Let clients close their sending side and still receive a response.
    ///
    /// By default that closure means that the client left: the service call or
    /// response body in progress is dropped, and `run()` fails with `Closed`.
    /// TCP cannot tell a client that left from one that only finished sending,
    /// as `printf 'GET ...' | nc host 80` does. When enabled, a client that left
    /// is noticed when the response is written.
    ///
    /// Either way, a request that offers an upgrade or a tunnel is not watched,
    /// and neither is any on a connection that returns its transport with
    /// [`run_without_shutdown`](crate::connection::Connection::run_without_shutdown).
    /// Defaults to `false`.
    pub fn half_close(&mut self, enabled: bool) -> &mut Self {
        self.config.half_close = enabled;
        self
    }

    /// Record the original casing of received request header names.
    ///
    /// The metadata is kept in a private request extension. Vakya HTTP/1
    /// encoders recognize it when the request is forwarded or its extensions
    /// are transferred to a response. This preserves each received spelling;
    /// fields without recorded metadata continue to use lowercase names.
    /// Defaults to `false`.
    pub fn preserve_header_case(&mut self, enabled: bool) -> &mut Self {
        self.config.h1.preserve_header_case = enabled;
        self
    }

    /// Write outgoing header names in title case.
    ///
    /// This applies to response heads, generated framing fields, and trailers.
    /// When [`Self::preserve_header_case`] metadata is present, the received
    /// spelling takes precedence and title case is used only as a fallback.
    /// Defaults to `false`, which writes lowercase names.
    pub fn title_case_headers(&mut self, enabled: bool) -> &mut Self {
        self.config.h1.set_title_case_headers(enabled);
        self
    }

    /// Create a connection from established, independently splittable Karmaio I/O.
    /// The caller must have selected HTTP/1 on any negotiated transport.
    /// Transports with a Karmaio managed receive path, such as TCP on Linux, use
    /// it while idle unless [`Self::managed_receive`] is disabled; others use
    /// ordinary reads. No dialing, accepting, or spawning occurs here. Any [`HttpService`] works: a plain service over
    /// `Request<Incoming>`, or [`crate::server::with_context`] for request controls.
    /// Its error can be any [`std::error::Error`], `Box<dyn std::error::Error>`, or another
    /// type that converts into that box.
    /// The connection owns a configuration copy and does not borrow the builder.
    ///
    /// ```
    /// use karmaio::io::IntoOwnedSplit;
    /// use vakya::Response;
    /// use vakya::{body::Empty, error::Error};
    /// use vakya::server::{conn::http1::Builder, with_context};
    ///
    /// async fn serve<I: IntoOwnedSplit>(io: I) -> Result<(), Error> {
    ///     let calls = std::cell::Cell::new(0);
    ///     let service = with_context(async |_request, context| {
    ///         calls.set(calls.get() + 1);
    ///         context.close_connection();
    ///         Ok::<_, std::convert::Infallible>(Response::new(Empty::new()))
    ///     });
    ///     Builder::new().serve_connection(io, service).run().await?;
    ///     Ok(())
    /// }
    /// ```
    #[allow(clippy::type_complexity)] // Preserve concrete halves and an unboxed future without transport erasure.
    pub fn serve_connection<I, S, B>(
        &self,
        io: I,
        service: S,
    ) -> Connection<impl Future<Output = Result<ConnectionOutcome<I::ReadHalf, I::WriteHalf>, Error>> + use<I, S, B>>
    where
        I: IntoOwnedSplit,
        S: HttpService<ResBody = B>,
        S::Error: Into<Box<dyn std::error::Error + 'static>>,
        B: Body,
        B::Error: std::error::Error + 'static,
    {
        let control = ConnectionControl::new("server");
        Connection::new(server::run(io, service, self.config.clone(), control.clone()), control)
    }

    /// Create an HTTP/1 driver over an already-handshaken Karmaio TLS stream.
    /// This performs no TLS handshake. Decrypted input uses portable reads and
    /// requests carry [`crate::tls::TlsInfo`] in their extensions. Handoff
    /// returns the concrete encrypted TLS halves. The underlying transport's
    /// `'static` bound comes from Karmaio splitting; services and bodies may borrow.
    ///
    /// # Errors
    /// Rejects negotiated ALPN other than absent or `http/1.1`, before HTTP I/O.
    /// Rejection drops the supplied stream without an HTTP exchange.
    #[cfg(feature = "tls")]
    #[cfg_attr(docsrs, doc(cfg(feature = "tls")))]
    #[allow(clippy::type_complexity)] // Preserve concrete TLS halves and the unboxed driver.
    pub fn serve_tls<I, S, B>(
        &self,
        io: karmaio::tls::ServerTlsStream<I>,
        service: S,
    ) -> Result<
        Connection<
            impl Future<
                Output = Result<
                    ConnectionOutcome<karmaio::tls::ServerTlsReadHalf<I>, karmaio::tls::ServerTlsWriteHalf<I>>,
                    Error,
                >,
            > + use<I, S, B>,
        >,
        Error,
    >
    where
        I: IntoOwnedSplit + 'static,
        S: HttpService<ResBody = B>,
        S::Error: Into<Box<dyn std::error::Error + 'static>>,
        B: Body,
        B::Error: std::error::Error + 'static,
    {
        crate::tls::validate_alpn(io.alpn_protocol())?;

        let mut builder = self.clone();
        builder.config.h1.tls_info = Some(crate::tls::TlsInfo::new(
            io.alpn_protocol(),
            io.protocol_version(),
            io.negotiated_cipher_suite(),
            io.handshake_kind(),
            io.server_name(),
        ));

        Ok(builder.serve_connection(io, service))
    }
}

#[cfg(test)]
mod timeout_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn head_timeout_defaults_to_thirty_seconds() {
        assert_eq!(Builder::new().config.h1.head_timeout, Some(Duration::from_secs(30)));
    }

    #[test]
    fn idle_timeout_defaults_to_sixty_seconds() {
        let mut builder = Builder::new();
        assert_eq!(builder.config.idle_timeout, Some(Duration::from_secs(60)));
        builder.idle_timeout(None);
        assert_eq!(builder.config.idle_timeout, None);
        assert_eq!(builder.config.h1.head_timeout, Some(Duration::from_secs(30)));
    }

    #[test]
    fn managed_receive_defaults_to_enabled_and_can_be_disabled() {
        let mut builder = Builder::new();
        assert!(builder.config.h1.managed_receive);
        builder.managed_receive(false);
        assert!(!builder.config.h1.managed_receive);
    }
}
