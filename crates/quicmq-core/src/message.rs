//! The [`Message`] type and the [`MessageId`] newtype with its atomic generator.

use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;

use crate::content_type::ContentType;
use crate::priority::Priority;
use crate::topic::TopicName;

/// A monotonically increasing identifier assigned to each published message.
///
/// Wraps a `u64`. Values are produced by [`MessageIdGenerator`] and are unique
/// for the lifetime of a single broker process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MessageId(pub u64);

impl MessageId {
    /// Returns the raw `u64` value of this identifier.
    pub fn as_u64(self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for MessageId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// A thread-safe generator of monotonically increasing [`MessageId`]s.
///
/// The broker holds one of these and shares it across connection tasks. A
/// single relaxed atomic fetch-add is sufficient: we need uniqueness and rough
/// monotonicity, not a total order across CPUs.
#[derive(Debug, Default)]
pub struct MessageIdGenerator {
    next: AtomicU64,
}

impl MessageIdGenerator {
    /// Creates a generator whose first id will be `0`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a generator whose first id will be `next`.
    ///
    /// Used to resume a monotonic id sequence after a restart: seed it with one
    /// past the highest id already persisted so new ids never collide with
    /// existing ones.
    pub fn starting_at(next: u64) -> Self {
        Self {
            next: AtomicU64::new(next),
        }
    }

    /// Returns the next unique [`MessageId`].
    pub fn next_id(&self) -> MessageId {
        MessageId(self.next.fetch_add(1, Ordering::Relaxed))
    }

    /// Returns the id the next call to [`next_id`](Self::next_id) would
    /// return, without consuming it. Every id issued after this call (in the
    /// sense of happens-before) is at least this value.
    pub fn peek_next(&self) -> MessageId {
        MessageId(self.next.load(Ordering::Relaxed))
    }
}

/// A message published to a topic and delivered to subscribers.
///
/// The payload is [`Bytes`], which is reference-counted, so cloning a `Message`
/// for fan-out to many subscribers does not copy the payload bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// The broker-assigned identifier for this message.
    pub id: MessageId,
    /// The topic the message was published to.
    pub topic: TopicName,
    /// The publisher-declared content type of the payload.
    pub content_type: ContentType,
    /// The delivery priority of this message.
    pub priority: Priority,
    /// The message payload.
    pub payload: Bytes,
    /// The broker's wall-clock receipt time, in Unix milliseconds.
    pub timestamp: u64,
}

impl Message {
    /// Constructs a message from its parts.
    pub fn new(
        id: MessageId,
        topic: TopicName,
        content_type: ContentType,
        priority: Priority,
        payload: Bytes,
        timestamp: u64,
    ) -> Self {
        Self {
            id,
            topic,
            content_type,
            priority,
            payload,
            timestamp,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_id_generator_produces_increasing_ids() {
        let generator = MessageIdGenerator::new();
        assert_eq!(generator.next_id(), MessageId(0));
        assert_eq!(generator.next_id(), MessageId(1));
        assert_eq!(generator.next_id(), MessageId(2));
    }
}
