//! Private server configuration consumed by an HTTP/1 connection driver.

#[derive(Clone, Debug)]
pub(crate) struct Config {
    pub(crate) h1: crate::proto::h1::config::Config,
    pub(crate) auto_date: bool,
    pub(crate) auto_error_response: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            h1: crate::proto::h1::config::Config {
                head_timeout: Some(std::time::Duration::from_secs(30)),
                ..Default::default()
            },
            auto_date: true,
            auto_error_response: true,
        }
    }
}
