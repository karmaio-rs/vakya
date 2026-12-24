mod syntax;
use syntax::trim_ows;

pub(crate) mod config;
#[cfg(any(feature = "client", feature = "server"))]
mod core;
pub(super) mod decode;
#[cfg(any(feature = "client", feature = "server"))]
mod driver;
pub(super) mod encode;
pub(super) mod exchange;
#[cfg(any(feature = "client", feature = "server"))]
mod feed;
pub(super) mod head;
mod header_case;
#[cfg(any(feature = "client", feature = "server"))]
mod link;
#[cfg(any(feature = "client", feature = "server"))]
mod outbox;
#[cfg(feature = "server")]
pub(crate) mod server;
#[cfg(any(feature = "client", feature = "server"))]
mod transfer;

#[cfg(feature = "client")]
pub(crate) mod client;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum BodyMode {
    None,
    Fixed(u64),
    Chunked,
    UntilEof,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Persistence {
    Reusable,
    Close,
}

pub(super) use crate::upgrade::UpgradeKind;

pub(super) fn upgrade_protocols_match(offered: &[http::HeaderValue], selected: &http::HeaderMap) -> bool {
    let mut selected_any = false;
    for value in selected.get_all(http::header::UPGRADE) {
        for selected in value.as_bytes().split(|byte| *byte == b',').map(trim_ows) {
            if selected.is_empty() {
                return false;
            }
            selected_any = true;
            let was_offered = offered.iter().any(|value| {
                value
                    .as_bytes()
                    .split(|byte| *byte == b',')
                    .map(trim_ows)
                    .any(|offered| offered.eq_ignore_ascii_case(selected))
            });
            if !was_offered {
                return false;
            }
        }
    }
    selected_any
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TargetForm {
    Origin,
    Absolute,
    Authority,
    Asterisk,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Expectation {
    None,
    Continue,
}
