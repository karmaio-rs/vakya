use super::{Connection, config::Config};
use crate::connection::{ConnectionControl, ConnectionOutcome};
use crate::{
    body::Body,
    client::{SendRequest, admission},
    error::Error,
    io::transport::{Portable, Tcp},
    proto::h1::client,
};
use karmaio::{io::IntoOwnedSplit, net::tcp::TcpStream};
use std::future::Future;

/// Configuration for low-level HTTP/1 client connections.
///
/// Defaults bound heads to 64 KiB/100 fields, retained input to 128 KiB with
/// 16 KiB reads, chunk lines to 8 KiB, total chunk extensions to 16 KiB,
/// and trailers to 16 KiB/32 fields.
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

    /// Set the total deadline for a final response head, including informational responses.
    /// Defaults to disabled; `None` disables it. Incremental bytes do not
    /// reset this budget. The clock starts when the driver awaits the head.
    /// Zero is an immediately expired budget; a duration too large to
    /// represent as a deadline never elapses.
    pub fn head_timeout(&mut self, timeout: Option<std::time::Duration>) -> &mut Self {
        self.config.h1.head_timeout = timeout;
        self
    }

    /// Configure bounded waiting after flushing an Expect: 100-continue request
    /// head. A peer 100, any final response, or timeout permits the upload.
    /// Defaults to one second. `None` sends the body immediately. This does
    /// not add an Expect header.
    /// Zero is an immediately expired budget; a duration too large to
    /// represent as a deadline never elapses.
    pub fn continue_wait(&mut self, timeout: Option<std::time::Duration>) -> &mut Self {
        self.config.continue_wait = timeout;
        self
    }

    /// Record the original casing of received response header names.
    ///
    /// The metadata is kept in a private response extension. Vakya HTTP/1
    /// encoders recognize it when the response is forwarded or its extensions
    /// are transferred to a request. This preserves each received spelling;
    /// fields without recorded metadata continue to use lowercase names.
    /// Defaults to `false`.
    pub fn preserve_header_case(&mut self, enabled: bool) -> &mut Self {
        self.config.h1.preserve_header_case = enabled;
        self
    }

    /// Write outgoing header names in title case.
    ///
    /// This applies to request heads, generated framing fields, and trailers.
    /// When [`Self::preserve_header_case`] metadata is present, the received
    /// spelling takes precedence and title case is used only as a fallback.
    /// Defaults to `false`, which writes lowercase names.
    pub fn title_case_headers(&mut self, enabled: bool) -> &mut Self {
        self.config.h1.set_title_case_headers(enabled);
        self
    }

    /// Create a sender and unboxed driver over established Karmaio I/O.
    /// The caller selects HTTP/1 on negotiated transports and drives `run()`
    /// concurrently with sender operations. No dialing or spawning occurs.
    #[allow(clippy::type_complexity)] // Preserve concrete halves and an unboxed future without transport erasure.
    pub fn handshake<I, B>(
        &self,
        io: I,
    ) -> (
        SendRequest<B>,
        Connection<impl Future<Output = Result<ConnectionOutcome<I::ReadHalf, I::WriteHalf>, Error>> + use<I, B>>,
    )
    where
        I: IntoOwnedSplit,
        B: Body,
        B::Error: std::error::Error + 'static,
    {
        let control = ConnectionControl::new("client");
        let (sender, receiver) = admission::channel(control.clone());
        (
            sender,
            Connection::new(
                client::run(io, receiver, Portable, self.config.clone(), control.clone()),
                control,
            ),
        )
    }

    /// Create an HTTP/1 driver over an already-handshaken Karmaio TLS stream.
    /// This performs no TLS handshake. Decrypted input uses portable reads and
    /// responses carry [`crate::tls::TlsInfo`] in their extensions. Handoff
    /// returns the concrete encrypted TLS halves. The underlying transport's
    /// `'static` bound comes from Karmaio splitting; outgoing bodies may borrow.
    ///
    /// # Errors
    /// Rejects negotiated ALPN other than absent or `http/1.1`, before HTTP I/O.
    /// Rejection drops the supplied stream without an HTTP exchange.
    #[cfg(feature = "tls")]
    #[cfg_attr(docsrs, doc(cfg(feature = "tls")))]
    #[allow(clippy::type_complexity)] // Preserve concrete TLS halves and the unboxed driver.
    pub fn handshake_tls<I, B>(
        &self,
        io: karmaio::tls::ClientTlsStream<I>,
    ) -> Result<
        (
            SendRequest<B>,
            Connection<
                impl Future<
                    Output = Result<
                        ConnectionOutcome<karmaio::tls::ClientTlsReadHalf<I>, karmaio::tls::ClientTlsWriteHalf<I>>,
                        Error,
                    >,
                > + use<I, B>,
            >,
        ),
        Error,
    >
    where
        I: IntoOwnedSplit + 'static,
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
            None,
        ));

        Ok(builder.handshake(io))
    }

    /// Create a sender and driver using the explicit TCP receive strategy.
    /// Linux uses demand-driven managed receives and requires kernel 6.12+ with io_uring enabled, as required by Karmaio.
    /// An idle connection then holds no receive buffer. Other platforms, and reads that extend a partial
    /// message head, use portable reads. Use `handshake` to select portable I/O explicitly, including on Linux.
    #[allow(clippy::type_complexity)] // Preserve concrete halves and an unboxed future without transport erasure.
    pub fn handshake_tcp<B>(
        &self,
        io: TcpStream,
    ) -> (
        SendRequest<B>,
        Connection<
            impl Future<
                Output = Result<
                    ConnectionOutcome<
                        <TcpStream as IntoOwnedSplit>::ReadHalf,
                        <TcpStream as IntoOwnedSplit>::WriteHalf,
                    >,
                    Error,
                >,
            > + use<B>,
        >,
    )
    where
        B: Body,
        B::Error: std::error::Error + 'static,
    {
        let control = ConnectionControl::new("client");
        let (sender, receiver) = admission::channel(control.clone());
        (
            sender,
            Connection::new(
                client::run(io, receiver, Tcp, self.config.clone(), control.clone()),
                control,
            ),
        )
    }
}

#[cfg(test)]
mod timeout_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn continue_wait_defaults_to_one_second_and_can_be_disabled() {
        let mut builder = Builder::new();
        assert_eq!(builder.config.continue_wait, Some(Duration::from_secs(1)));
        builder.continue_wait(Some(Duration::MAX));
        assert_eq!(builder.config.continue_wait, Some(Duration::MAX));
        builder.continue_wait(None);
        assert_eq!(builder.config.continue_wait, None);
    }
}
