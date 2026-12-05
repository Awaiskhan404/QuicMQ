//! Public types for topic lifecycle and subscription ends.

use std::sync::Arc;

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscription_end_accessors() {
        let end = SubscriptionEnd::new(ErrorCode::TopicClosed, "match over");
        assert_eq!(end.code(), ErrorCode::TopicClosed);
        assert_eq!(end.reason(), "match over");
        assert_eq!(end.to_string(), "TopicClosed: match over");
    }
}
