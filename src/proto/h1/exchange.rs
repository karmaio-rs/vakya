#[cfg(feature = "server")]
use super::head::ResponseSemantics;
use super::{
    Persistence, UpgradeKind,
    head::{RequestSemantics, ResponseHead, ValidatedResponseHead},
    upgrade_protocols_match,
};
use crate::error::{Error, ErrorDetail, ErrorKind, LimitKind};
use http::{HeaderMap, HeaderValue, Method, header::UPGRADE};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ResponsePhase {
    AwaitingHead,
    Final,
    Upgrade(UpgradeKind),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum HeadAction {
    Informational,
    Final,
    Upgrade(UpgradeKind),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Outcome {
    Reusable,
    Close,
    Handoff(UpgradeKind),
}

/// What the heads of one exchange say about its connection.
///
/// Heads select policy; they do not assert that a message is complete. The cores
/// know that, and ask for the [`outcome`](Self::outcome) only then.
#[derive(Debug)]
pub(super) struct ExchangePolicy {
    phase: ResponsePhase,
    persistence: Persistence,
    method: Method,
    upgrade: Option<UpgradeKind>,
    offered_protocols: Vec<HeaderValue>,
    /// How many more informational responses this exchange may have.
    pub(super) informational_left: usize,
}

impl ExchangePolicy {
    pub(super) fn new(
        method: &Method,
        headers: &HeaderMap,
        semantics: &RequestSemantics,
        max_informational: usize,
    ) -> Self {
        Self {
            phase: ResponsePhase::AwaitingHead,
            persistence: semantics.persistence,
            method: method.clone(),
            upgrade: semantics.upgrade,
            offered_protocols: if semantics.upgrade == Some(UpgradeKind::Protocol) {
                headers.get_all(UPGRADE).iter().cloned().collect()
            } else {
                Vec::new()
            },
            informational_left: max_informational,
        }
    }

    /// The request method that response framing depends on.
    #[cfg(feature = "server")]
    pub(super) fn method(&self) -> &Method {
        &self.method
    }

    /// Validate a peer response in the context of its request. A final response
    /// does not settle or cancel the upload. Drivers own Expect permission.
    pub(super) fn receive_head(&mut self, head: ResponseHead) -> Result<(ValidatedResponseHead, HeadAction), Error> {
        if self.phase != ResponsePhase::AwaitingHead {
            return Err(Error::new(
                ErrorKind::InvalidMessage,
                "response head after final response",
            ));
        }
        let head = head.validate(&self.method)?;
        if let Some(upgrade) = head.upgrade {
            self.accept_upgrade(upgrade, &head.head.headers)?;
            return Ok((head, HeadAction::Upgrade(upgrade)));
        }
        if head.head.status.is_informational() {
            if self.informational_left == 0 {
                return Err(Error::new(ErrorKind::Limit, "too many informational responses")
                    .with_detail(ErrorDetail::IncomingLimit(LimitKind::InformationalResponses)));
            }
            self.informational_left -= 1;
            return Ok((head, HeadAction::Informational));
        }
        self.accept_final(head.persistence);
        Ok((head, HeadAction::Final))
    }

    /// Validate the server's chosen transition before committing any bytes. The
    /// request body can still be on its way.
    #[cfg(feature = "server")]
    pub(super) fn sent_response(&mut self, semantics: &ResponseSemantics, headers: &HeaderMap) -> Result<(), Error> {
        if self.phase != ResponsePhase::AwaitingHead {
            return Err(Error::new(ErrorKind::Internal, "invalid final response transition"));
        }
        match semantics.upgrade {
            Some(upgrade) => self.accept_upgrade(upgrade, headers)?,
            None => self.accept_final(semantics.persistence),
        }
        Ok(())
    }

    /// A response may only select what its request offered.
    fn accept_upgrade(&mut self, upgrade: UpgradeKind, headers: &HeaderMap) -> Result<(), Error> {
        let offered = self.upgrade == Some(upgrade)
            && (upgrade != UpgradeKind::Protocol || upgrade_protocols_match(&self.offered_protocols, headers));
        if !offered {
            return Err(Error::new(
                ErrorKind::Upgrade,
                "response did not match the requested upgrade",
            ));
        }
        self.phase = ResponsePhase::Upgrade(upgrade);
        Ok(())
    }

    fn accept_final(&mut self, persistence: Persistence) {
        self.phase = ResponsePhase::Final;
        if persistence == Persistence::Close {
            self.persistence = Persistence::Close;
        }
    }

    /// Whether a message already rules out reuse of the connection.
    #[cfg(feature = "server")]
    pub(super) fn closing(&self) -> bool {
        self.persistence == Persistence::Close
    }

    /// Whether the request offers to transfer the transport.
    #[cfg(feature = "server")]
    pub(super) fn offers_upgrade(&self) -> bool {
        self.upgrade.is_some()
    }

    /// Prevent reuse without pretending that outstanding work has completed.
    pub(super) fn close_after_exchange(&mut self) {
        self.persistence = Persistence::Close;
    }

    /// What two complete messages lead to. `None` before the final head.
    pub(super) fn outcome(&self) -> Option<Outcome> {
        match (self.phase, self.persistence) {
            (ResponsePhase::AwaitingHead, _) => None,
            (ResponsePhase::Upgrade(kind), _) => Some(Outcome::Handoff(kind)),
            (ResponsePhase::Final, Persistence::Reusable) => Some(Outcome::Reusable),
            (ResponsePhase::Final, Persistence::Close) => Some(Outcome::Close),
        }
    }
}
