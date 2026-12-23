use super::{decode::DecodeLimits, encode::EncodeConfig, head::HeadLimits};
use crate::body::incoming::DrainConfig;
use std::time::Duration;

/// Protocol, timeout, and receive configuration shared by both HTTP/1 roles.
///
/// Role configurations embed this value and add only their own settings.
#[derive(Clone, Debug)]
pub(crate) struct Config {
    pub(crate) head: HeadLimits,
    pub(crate) decode: DecodeLimits,
    pub(crate) encode: EncodeConfig,
    pub(crate) max_informational: usize,
    pub(crate) preserve_header_case: bool,
    pub(crate) drain: DrainConfig,
    #[cfg(feature = "tls")]
    pub(crate) tls_info: Option<crate::tls::TlsInfo>,
    pub(crate) head_timeout: Option<Duration>,
    pub(crate) body_progress_timeout: Option<Duration>,
    pub(crate) write_progress_timeout: Option<Duration>,
    /// The largest read. Smaller ones are used until reads fill up.
    pub(crate) max_read: usize,
    /// The explicit bound on retained input. See [`Config::retained_input`].
    pub(crate) max_retained: Option<usize>,
    pub(crate) managed_receive: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            head: HeadLimits::new(64 * 1024, 100),
            decode: DecodeLimits::default(),
            encode: EncodeConfig::new(64 * 1024, 16 * 1024),
            max_informational: 16,
            preserve_header_case: false,
            drain: DrainConfig::default(),
            #[cfg(feature = "tls")]
            tls_info: None,
            head_timeout: None,
            body_progress_timeout: None,
            write_progress_timeout: None,
            max_read: 256 * 1024,
            max_retained: None,
            managed_receive: false,
        }
    }
}

impl Config {
    pub(crate) fn set_incoming_head_limits(&mut self, bytes: usize, fields: usize) {
        self.head = HeadLimits::new(bytes, fields);
    }

    pub(crate) fn set_outgoing_head_limit(&mut self, bytes: usize) {
        assert!(bytes > 0, "outgoing head limit must be nonzero");
        self.encode.max_head_bytes = bytes;
    }

    pub(crate) fn set_incoming_chunk_line_limit(&mut self, bytes: usize) {
        self.decode = self.decode.with_chunk_line_limit(bytes);
    }

    pub(crate) fn set_incoming_trailer_limits(&mut self, bytes: usize, fields: usize) {
        self.decode = self.decode.with_trailer_limits(bytes, fields);
    }

    pub(crate) fn set_incoming_chunk_extension_limit(&mut self, bytes: usize) {
        self.decode = self.decode.with_chunk_extension_limit(bytes);
    }

    pub(crate) fn set_outgoing_trailer_limit(&mut self, bytes: usize) {
        assert!(bytes > 0, "outgoing trailer limit must be nonzero");
        self.encode.max_trailer_bytes = bytes;
    }

    pub(crate) fn set_title_case_headers(&mut self, enabled: bool) {
        self.encode.title_case_headers = enabled;
    }

    pub(crate) fn set_read_buffer_limits(&mut self, max_read: usize, retained: usize) {
        assert!(
            max_read > 0 && max_read <= retained,
            "receive limits must be nonzero and ordered"
        );
        self.max_read = max_read;
        self.max_retained = Some(retained);
    }

    /// The bound on retained input. By default it has room for the largest
    /// element that must be buffered whole, and one more byte to recognize an
    /// element above its own limit.
    pub(crate) fn retained_input(&self) -> usize {
        self.max_retained.unwrap_or_else(|| {
            let element = self.head.max_bytes().max(self.decode.max_buffered_bytes());
            element.saturating_add(1).max(512 * 1024)
        })
    }
}

/// Generates the builder setters shared by the HTTP/1 client and server.
///
/// The invoking builder must store its role configuration in `self.config`,
/// with the shared [`Config`] in its `h1` field.
macro_rules! shared_builder_setters {
    () => {
        /// Set incoming head bytes and field count without changing outgoing limits.
        /// The default receive buffer grows to fit; one set explicitly with
        /// [`Self::read_buffer_limits`] does not.
        ///
        /// # Panics
        /// Panics if either limit is zero.
        pub fn incoming_head_limits(&mut self, bytes: usize, fields: usize) -> &mut Self {
            self.config.h1.set_incoming_head_limits(bytes, fields);
            self
        }

        /// Set encoded head bytes without changing incoming limits.
        ///
        /// # Panics
        /// Panics if `bytes` is zero.
        pub fn outgoing_head_limit(&mut self, bytes: usize) -> &mut Self {
            self.config.h1.set_outgoing_head_limit(bytes);
            self
        }

        /// Set the longest incoming chunk-size line, including its extensions.
        /// The total chunk-extension budget is separate; configure it with
        /// [`Self::incoming_chunk_extension_limit`].
        ///
        /// # Panics
        /// Panics if `bytes` is zero.
        pub fn incoming_chunk_line_limit(&mut self, bytes: usize) -> &mut Self {
            self.config.h1.set_incoming_chunk_line_limit(bytes);
            self
        }

        /// Set incoming trailer bytes and field count without changing outgoing limits.
        ///
        /// # Panics
        /// Panics if either limit is zero.
        pub fn incoming_trailer_limits(&mut self, bytes: usize, fields: usize) -> &mut Self {
            self.config.h1.set_incoming_trailer_limits(bytes, fields);
            self
        }

        /// Set the total incoming chunk-extension bytes allowed per message body.
        /// Defaults to 16 KiB; zero forbids extensions. The budget includes the
        /// semicolon and extension syntax on every chunk, including the last chunk.
        /// Other framing-limit setters preserve this setting. Payload bytes are
        /// unaffected; use [`crate::body::BodyExt::limit`] to bound consumption.
        pub fn incoming_chunk_extension_limit(&mut self, bytes: usize) -> &mut Self {
            self.config.h1.set_incoming_chunk_extension_limit(bytes);
            self
        }

        /// Set encoded trailer bytes without changing incoming limits.
        ///
        /// # Panics
        /// Panics if `bytes` is zero.
        pub fn outgoing_trailer_limit(&mut self, bytes: usize) -> &mut Self {
            self.config.h1.set_outgoing_trailer_limit(bytes);
            self
        }

        /// Set the maximum informational heads per exchange, including automatic
        /// 100 Continue. Defaults to 16; zero disables informational responses, so
        /// exchanges that need a 100 Continue fail.
        pub fn max_informational(&mut self, count: usize) -> &mut Self {
            self.config.h1.max_informational = count;
            self
        }

        /// Set the total budget for discarding an incoming body with `Incoming::drain`.
        /// Defaults to five seconds. Progress does not reset this finite budget.
        /// Zero permits only immediately ready completion. A duration too large
        /// to represent as a deadline never elapses.
        pub fn drain_timeout(&mut self, timeout: std::time::Duration) -> &mut Self {
            self.config.h1.drain.timeout = timeout;
            self
        }

        /// Set extra wire bytes allowed above the payload limit passed to `Incoming::drain`.
        /// Defaults to 64 KiB. Zero is allowed; the combined wire budget saturates at `u64::MAX`.
        /// This bounds framing overhead without changing ordinary body decoding limits.
        pub fn drain_wire_allowance(&mut self, bytes: u64) -> &mut Self {
            self.config.h1.drain.wire_allowance = bytes;
            self
        }

        /// Set the maximum wait for each demanded body read to make peer progress.
        /// Disabled by default. Application pauses without demand are excluded.
        /// Zero is an immediately expired budget; a duration too large to
        /// represent as a deadline never elapses.
        pub fn body_progress_timeout(&mut self, timeout: Option<std::time::Duration>) -> &mut Self {
            self.config.h1.body_progress_timeout = timeout;
            self
        }

        /// Set the maximum wait for each write, flush, or shutdown completion.
        /// Disabled by default. Waiting for the application to produce a body frame
        /// is excluded. Submitted operations are canceled and settled on timeout.
        /// Zero is an immediately expired budget; a duration too large to
        /// represent as a deadline never elapses.
        pub fn write_progress_timeout(&mut self, timeout: Option<std::time::Duration>) -> &mut Self {
            self.config.h1.write_progress_timeout = timeout;
            self
        }

        /// Set the largest read and the maximum initialized input retained by the
        /// parser. Body data is delivered on demand; application-retained data is
        /// outside this limit.
        ///
        /// Reads start small and grow while they fill up, so only a fast upload or
        /// download uses the largest size. Up to that many bytes are allocated for
        /// each connection that transfers at such a speed. A body of known length
        /// that is collected with [`BodyExt::collect`](crate::body::BodyExt::collect)
        /// is received in one piece instead, within the limit given there. Defaults to 256 KiB
        /// reads and 512 KiB retained, or more when an incoming head, trailer, or
        /// chunk-line limit needs it. An explicit `retained` is never raised, so a
        /// head that does not fit in it is rejected even when
        /// [`Self::incoming_head_limits`] would allow it.
        ///
        /// # Panics
        /// Panics if `max_read` is zero or greater than `retained`.
        pub fn read_buffer_limits(&mut self, max_read: usize, retained: usize) -> &mut Self {
            self.config.h1.set_read_buffer_limits(max_read, retained);
            self
        }

        /// Wait for input with Karmaio managed receives where the transport
        /// supports them. Defaults to `false`: each connection reads into a
        /// buffer of its own, which takes about 4 KiB while it is idle.
        ///
        /// Enable this for very many connections that are mostly idle. On Linux,
        /// TCP and Unix streams then wait with an io_uring receive into a buffer
        /// of the runtime's pool, chosen when data arrives, so an idle connection
        /// holds no receive buffer. This requires Linux 6.12+ with io_uring
        /// enabled. Other transports and platforms always use ordinary reads.
        ///
        /// All connections of a runtime share its pool. Give it as many buffers
        /// as connections may receive at once, with
        /// `karmaio::RuntimeBuilder::buffer_pool_size`; the default is 64. A
        /// connection that finds the pool empty reads into a buffer of its own
        /// instead, which works but costs an extra operation each time.
        pub fn managed_receive(&mut self, enabled: bool) -> &mut Self {
            self.config.h1.managed_receive = enabled;
            self
        }
    };
}

pub(crate) use shared_builder_setters;

#[cfg(test)]
mod tests {
    use super::Config;

    #[test]
    fn retained_input_grows_with_element_limits_unless_it_is_set() {
        let mut config = Config::default();
        assert_eq!(config.retained_input(), 512 * 1024);
        config.set_incoming_head_limits(1024 * 1024, 100);
        assert_eq!(config.retained_input(), 1024 * 1024 + 1);
        config.set_incoming_trailer_limits(2048 * 1024, 32);
        assert_eq!(config.retained_input(), 2048 * 1024 + 1);
        config.set_incoming_chunk_line_limit(usize::MAX);
        assert_eq!(config.retained_input(), usize::MAX);
        config.set_read_buffer_limits(16, 32);
        assert_eq!(config.retained_input(), 32);
    }
}
