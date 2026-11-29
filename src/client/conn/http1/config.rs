//! Private client configuration consumed by an HTTP/1 connection driver.

#[derive(Clone, Debug)]
pub(crate) struct Config {
    pub(crate) h1: crate::proto::h1::config::Config,
    pub(crate) continue_wait: Option<std::time::Duration>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            h1: crate::proto::h1::config::Config::default(),
            continue_wait: Some(std::time::Duration::from_secs(1)),
        }
    }
}
