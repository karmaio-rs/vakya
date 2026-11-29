pub(crate) mod deadline;
pub(crate) mod recv;
pub(crate) mod send;
pub(crate) mod transport;

#[cfg(target_os = "linux")]
pub(crate) mod managed;
