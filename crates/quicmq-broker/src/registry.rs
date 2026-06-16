//! The topic registry and per-topic broadcast fan-out.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use dashmap::DashMap;
use quicmq_core::{Message, MessageIdGenerator, TopicName};
use tokio::sync::broadcast;

/// One topic's fan-out channel.
///
/// Every subscriber holds a [`broadcast::Receiver`] cloned from this sender, so
/// a single `send` reaches all of them. The broadcast channel is the right
/// primitive here: publish is "every subscriber gets every message", and the
/// channel drops the oldest messages for a lagging subscriber rather than
/// blocking the publisher.
struct Topic {
    tx: broadcast::Sender<Arc<Message>>,
}

/// The broker's registry of topics.
///
/// Backed by a [`DashMap`] because the access pattern is read-mostly with
/// high concurrency: every publish and subscribe looks up a topic, but topics
/// are created infrequently (only on first use). `DashMap` gives sharded
/// locking so lookups on different topics don't contend.
pub struct Registry {
    topics: DashMap<TopicName, Topic>,
    id_generator: MessageIdGenerator,
    channel_capacity: usize,
}

impl Registry {
    /// Creates an empty registry whose per-topic channels hold
    /// `channel_capacity` messages.
    pub fn new(channel_capacity: usize) -> Self {
        Self {
            topics: DashMap::new(),
            id_generator: MessageIdGenerator::new(),
            channel_capacity,
        }
    }

    /// Subscribes to `topic`, creating it if it does not yet exist.
    ///
    /// Returns a receiver that will yield every message published to the topic
    /// from this point forward.
    pub fn subscribe(&self, topic: &TopicName) -> broadcast::Receiver<Arc<Message>> {
        // Fast path: topic already exists.
        if let Some(existing) = self.topics.get(topic) {
            return existing.tx.subscribe();
        }
        // Slow path: create the topic. `entry` closes the race where two
        // subscribers create the same topic concurrently — the second sees the
        // first's sender.
        let entry = self.topics.entry(topic.clone()).or_insert_with(|| Topic {
            tx: broadcast::channel(self.channel_capacity).0,
        });
        entry.tx.subscribe()
    }

    /// Publishes `payload` to `topic`, assigning a fresh message id.
    ///
    /// Returns the number of subscribers the message was delivered to. A topic
    /// with no subscribers yields `0` and the message is dropped — this is the
    /// expected pub/sub semantics, not an error.
    pub fn publish(&self, topic: TopicName, payload: Bytes) -> usize {
        let message = Arc::new(Message::new(
            self.id_generator.next_id(),
            topic.clone(),
            payload,
            now_unix_millis(),
        ));

        match self.topics.get(&topic) {
            // `send` returns Err only when there are no receivers; treat that
            // the same as a topic that was never created — zero deliveries.
            Some(t) => t.tx.send(message).unwrap_or(0),
            None => 0,
        }
    }
}

/// Returns the current Unix time in milliseconds.
///
/// A clock set before the Unix epoch is not something we can meaningfully
/// timestamp against, so we saturate to `0` rather than propagate an error
/// into the publish hot path.
fn now_unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic(name: &str) -> TopicName {
        TopicName::new(name).expect("valid topic")
    }

    #[tokio::test]
    async fn publish_to_topic_with_no_subscribers_delivers_to_zero() {
        let registry = Registry::new(16);
        let delivered = registry.publish(topic("orders"), Bytes::from_static(b"x"));
        assert_eq!(delivered, 0);
    }

    #[tokio::test]
    async fn subscriber_receives_published_message() {
        let registry = Registry::new(16);
        let mut rx = registry.subscribe(&topic("orders"));
        let delivered = registry.publish(topic("orders"), Bytes::from_static(b"hello"));
        assert_eq!(delivered, 1);

        let msg = rx.recv().await.expect("message delivered");
        assert_eq!(msg.payload, Bytes::from_static(b"hello"));
        assert_eq!(msg.topic, topic("orders"));
    }

    #[tokio::test]
    async fn message_ids_are_monotonic_across_topics() {
        let registry = Registry::new(16);
        let mut a = registry.subscribe(&topic("a"));
        let mut b = registry.subscribe(&topic("b"));
        registry.publish(topic("a"), Bytes::from_static(b"1"));
        registry.publish(topic("b"), Bytes::from_static(b"2"));

        let first = a.recv().await.expect("a delivered").id;
        let second = b.recv().await.expect("b delivered").id;
        assert!(second.as_u64() > first.as_u64());
    }
}
