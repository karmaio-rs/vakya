//! Private server configuration consumed by an HTTP/1 connection driver.

#[derive(Clone, Debug)]
pub(crate) struct Config {
    pub(crate) h1: crate::proto::h1::config::Config,
    /// How long to wait for the first byte of each request.
    pub(crate) idle_timeout: Option<std::time::Duration>,
    pub(crate) auto_date: bool,
    pub(crate) auto_error_response: bool,
    /// How much of a request body to read after the service dropped it.
    pub(crate) unread_body_limit: u64,
    /// Whether a client that closed its sending side still gets its response.
    pub(crate) half_close: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            h1: crate::proto::h1::config::Config {
                head_timeout: Some(std::time::Duration::from_secs(30)),
                ..Default::default()
            },
            idle_timeout: Some(std::time::Duration::from_secs(60)),
            auto_date: true,
            auto_error_response: true,
            unread_body_limit: 64 * 1024,
            half_close: false,
        }
    }
}
