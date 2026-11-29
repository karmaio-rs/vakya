use super::{Connection, config::Config};
use crate::connection::{ConnectionControl, ConnectionOutcome};
use crate::{
    body::{Body, Incoming},
    error::Error,
    io::transport::{Portable, Tcp},
    proto::h1::server,
    server::RequestContext,
    service::Service,
};
use http::{Request, Response};
use karmaio::{io::IntoOwnedSplit, net::tcp::TcpStream};
use std::future::Future;

/// Configuration for low-level HTTP/1 server connections.
///
/// Defaults bound heads to 64 KiB/100 fields, retained input to 128 KiB with
/// 16 KiB reads, chunk lines to 8 KiB, total chunk extensions to 16 KiB,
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

    /// Set the total deadline for a request head, including idle keep-alive.
    /// Defaults to 30 seconds; `None` disables it. Incremental bytes do not
    /// reset this budget. The clock starts when the driver awaits the head.
    /// Zero is an immediately expired budget; a duration too large to
    /// represent as a deadline never elapses.
    pub fn head_timeout(&mut self, timeout: Option<std::time::Duration>) -> &mut Self {
        self.config.h1.head_timeout = timeout;
        self
    }

    /// Enable or disable automatic Date insertion. Supplied values are preserved.
    pub fn auto_date(&mut self, enabled: bool) -> &mut Self {
        self.config.auto_date = enabled;
        self
    }

    /// Send 400 or 431 before closing when a request head is illegal or exceeds
    /// configured limits. Defaults to `true`. Partial heads that end at EOF
    /// still close without a response.
    pub fn auto_error_response(&mut self, enabled: bool) -> &mut Self {
        self.config.auto_error_response = enabled;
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
    /// Generic transports use portable reads; no dialing, accepting, or spawning
    /// occurs here. Services receive `(Request<Incoming>, RequestContext)`.
    /// The connection owns a configuration copy and does not borrow the builder.
    ///
    /// ```
    /// use karmaio::io::IntoOwnedSplit;
    /// use vakya::{Request, Response};
    /// use vakya::{body::{Empty, Incoming}, error::Error, service::service_fn};
    /// use vakya::server::{RequestContext, conn::http1::Builder};
    ///
    /// async fn serve<I: IntoOwnedSplit>(io: I) -> Result<(), Error> {
    ///     let calls = std::cell::Cell::new(0);
    ///     let service = service_fn(async |(_, context): (Request<Incoming>, RequestContext)| {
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
        S: Service<(Request<Incoming>, RequestContext), Response = Response<B>>,
        S::Error: std::error::Error + 'static,
        B: Body,
        B::Error: std::error::Error + 'static,
    {
        let control = ConnectionControl::new("server");
        Connection::new(
            server::run(io, service, Portable, self.config.clone(), control.clone()),
            control,
        )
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
        S: Service<(Request<Incoming>, RequestContext), Response = Response<B>>,
        S::Error: std::error::Error + 'static,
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

    /// Create a connection from established TCP using the explicit TCP receive strategy.
    /// Linux uses demand-driven managed receives and requires kernel 6.12+ with io_uring enabled, as required by Karmaio.
    /// Other platforms use portable reads. Retained payload leases and partial parser prefixes use bounded portable fallback.
    /// Use `serve_connection` to select portable I/O explicitly, including on Linux.
    #[allow(clippy::type_complexity)] // Preserve concrete halves and an unboxed future without transport erasure.
    pub fn serve_tcp<S, B>(
        &self,
        io: TcpStream,
        service: S,
    ) -> Connection<
        impl Future<
            Output = Result<
                ConnectionOutcome<<TcpStream as IntoOwnedSplit>::ReadHalf, <TcpStream as IntoOwnedSplit>::WriteHalf>,
                Error,
            >,
        > + use<S, B>,
    >
    where
        S: Service<(Request<Incoming>, RequestContext), Response = Response<B>>,
        S::Error: std::error::Error + 'static,
        B: Body,
        B::Error: std::error::Error + 'static,
    {
        let control = ConnectionControl::new("server");
        Connection::new(
            server::run(io, service, Tcp, self.config.clone(), control.clone()),
            control,
        )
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
}
