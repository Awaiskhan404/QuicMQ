//! Public types for topic lifecycle, subscription ends and connection control.

use std::sync::Arc;

use quicmq_core::error::{APPLICATION_CODE_MAX, APPLICATION_CODE_MIN};
use quicmq_core::ErrorCode;

use crate::delivery::DeliveryClass;

/// Why the broker ended a subscription.
///
/// Network clients that subscribed with `SUBSCRIBE_REQ` receive it as a
/// `SUBSCRIPTION_END` frame after every message queued before the end; an
/// in-process [`LocalSubscription`](crate::LocalSubscription) reports it from
/// [`end_reason`](crate::LocalSubscription::end_reason) once
/// [`recv`](crate::LocalSubscription::recv) returns `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionEnd {
    code: ErrorCode,
    reason: Arc<str>,
}

impl SubscriptionEnd {
    /// Creates an end with `code` and a client-visible `reason`.
    pub fn new(code: ErrorCode, reason: impl Into<String>) -> Self {
        Self {
            code,
            reason: Arc::from(reason.into()),
        }
    }

    /// The code: [`ErrorCode::TopicClosed`], [`ErrorCode::TopicDeleted`],
    /// [`ErrorCode::SubscriptionRevoked`] or, when a resumed subscription's
    /// history could not be read, [`ErrorCode::ReplayUnavailable`].
    pub fn code(&self) -> ErrorCode {
        self.code
    }

    /// The client-visible reason.
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

impl std::fmt::Display for SubscriptionEnd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}: {}", self.code, self.reason)
    }
}

/// A snapshot of one topic the broker currently holds in memory.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TopicInfo {
    /// The topic's delivery class.
    pub class: DeliveryClass,
    /// `Some(reason)` once the topic has been closed.
    pub closed: Option<String>,
    /// Active subscriptions (network and in-process).
    pub subscribers: usize,
}

/// Options for an in-process subscription
/// ([`BrokerHandle::subscribe_with`](crate::BrokerHandle::subscribe_with)).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SubscribeOptions {
    /// Resume after this message id: deliver the topic's retained messages
    /// with greater ids first, then live ones, with no gap and no duplicate.
    /// Ignored for ephemeral topics.
    pub resume_after: Option<quicmq_core::MessageId>,
}

impl SubscribeOptions {
    /// Live delivery from now on.
    pub fn new() -> Self {
        Self::default()
    }

    /// Resume after `id` (see [`SubscribeOptions::resume_after`]).
    pub fn resume_after(mut self, id: quicmq_core::MessageId) -> Self {
        self.resume_after = Some(id);
        self
    }
}

/// Why the embedding application closes a connection.
///
/// Clients that use request-scoped frames receive the code and reason in a
/// `GOAWAY` frame; every client then sees the transport close (a QUIC
/// application close carrying the same code and reason, or a WebSocket close
/// frame).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloseReason {
    code: u16,
    reason: String,
}

/// An application close code outside `4000..=4999`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("application close codes must be in 4000..=4999, got {0}")]
pub struct InvalidCloseCode(pub u16);

impl CloseReason {
    /// Closes with the generic [`ErrorCode::ConnectionClosed`] code.
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            code: ErrorCode::ConnectionClosed.as_u16(),
            reason: reason.into(),
        }
    }

    /// Closes with an application-defined `code` in `4000..=4999`, so the
    /// client can tell kinds of closes apart without parsing `reason`.
    ///
    /// # Errors
    ///
    /// [`InvalidCloseCode`] for a code outside that range.
    pub fn with_code(code: u16, reason: impl Into<String>) -> Result<Self, InvalidCloseCode> {
        if !(APPLICATION_CODE_MIN..=APPLICATION_CODE_MAX).contains(&code) {
            return Err(InvalidCloseCode(code));
        }
        Ok(Self {
            code,
            reason: reason.into(),
        })
    }

    /// A close the broker decides because the client broke the protocol
    /// (for example `PAYLOAD_TOO_LARGE` for a frame over the limit).
    pub(crate) fn protocol(code: ErrorCode, reason: impl Into<String>) -> Self {
        Self {
            code: code.as_u16(),
            reason: reason.into(),
        }
    }

    /// The broker's own shutdown close.
    pub(crate) fn shutting_down() -> Self {
        Self {
            code: ErrorCode::ShuttingDown.as_u16(),
            reason: "broker shutting down".to_string(),
        }
    }

    /// The close code.
    pub fn code(&self) -> u16 {
        self.code
    }

    /// The client-visible reason.
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_reason_codes() {
        assert_eq!(
            CloseReason::new("bye").code(),
            ErrorCode::ConnectionClosed.as_u16()
        );
        assert_eq!(
            CloseReason::with_code(4001, "signed out")
                .expect("valid")
                .code(),
            4001
        );
        assert_eq!(
            CloseReason::with_code(1008, "x"),
            Err(InvalidCloseCode(1008))
        );
        assert_eq!(
            CloseReason::with_code(5000, "x"),
            Err(InvalidCloseCode(5000))
        );
        assert_eq!(
            CloseReason::shutting_down().code(),
            ErrorCode::ShuttingDown.as_u16()
        );
    }

    #[test]
    fn subscription_end_accessors() {
        let end = SubscriptionEnd::new(ErrorCode::TopicClosed, "match over");
        assert_eq!(end.code(), ErrorCode::TopicClosed);
        assert_eq!(end.reason(), "match over");
        assert_eq!(end.to_string(), "TopicClosed: match over");
    }
}
