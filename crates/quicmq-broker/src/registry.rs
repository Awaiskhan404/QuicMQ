//! The topic registry, per-topic broadcast fan-out, and write-ahead logging.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use dashmap::DashMap;
use quicmq_core::{Message, MessageId, MessageIdGenerator, TopicName};
use quicmq_wal::{WalConfig, WalError, WalReader, WalWriter};
use tokio::sync::{broadcast, Mutex};

use crate::error::BrokerError;

/// A unique identifier for one subscriber slot within a topic.
///
/// Scoped to a single broker process and to a single topic. Phase 2 does not
/// persist subscriber identity across reconnects (see the module note in
/// `connection.rs`), so a fresh `SubscriberId` is minted on every SUBSCRIBE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SubscriberId(u64);

/// Per-subscriber bookkeeping held inside a [`Topic`].
///
/// Tracks the highest message id this subscriber has acknowledged. At-least-once
/// delivery uses it to know where a reconnecting client should resume; in Phase
/// 2 the client drives that resume explicitly by sending `REPLAY` with its last
/// ack, so this is recorded for observability and the Phase 3 redelivery path.
#[derive(Debug, Default)]
struct SubscriberSlot {
    last_acked: Option<MessageId>,
}

/// One topic's fan-out channel, write-ahead log, and subscriber slots.
///
/// - `tx` is a [`broadcast::Sender`]: publish is "every subscriber gets every
///   message", and the channel drops the oldest messages for a lagging
///   subscriber rather than blocking the publisher.
/// - `wal` is the topic's durable log, behind a [`Mutex`] because
///   [`WalWriter::append`] needs `&mut self` and is shared across the connection
///   tasks that publish to this topic.
/// - `subscribers` records per-subscriber ack state, keyed by [`SubscriberId`].
struct Topic {
    tx: broadcast::Sender<Arc<Message>>,
    wal: Mutex<WalWriter>,
    subscribers: DashMap<SubscriberId, SubscriberSlot>,
}

/// A live subscription handle returned by [`Registry::subscribe`].
pub struct Subscription {
    /// Identifies this subscriber's slot for later `ACK` updates.
    pub id: SubscriberId,
    /// Yields every message published to the topic from now on.
    pub receiver: broadcast::Receiver<Arc<Message>>,
}

/// The broker's registry of topics.
///
/// Backed by a [`DashMap`] because the access pattern is read-mostly with high
/// concurrency: every publish and subscribe looks up a topic, but topics are
/// created infrequently (only on first use). `DashMap` gives sharded locking so
/// operations on different topics do not contend.
pub struct Registry {
    topics: DashMap<TopicName, Arc<Topic>>,
    id_generator: MessageIdGenerator,
    channel_capacity: usize,
    /// Root directory under which each topic's WAL subdirectory lives.
    wal_dir: PathBuf,
    /// Maximum WAL segment size, passed through to each topic's writer.
    max_segment_bytes: u64,
    /// Source of unique [`SubscriberId`]s across all topics.
    next_subscriber_id: AtomicU64,
}

impl Registry {
    /// Creates an empty registry whose message-id sequence starts at `start_id`.
    ///
    /// `channel_capacity` is each topic's broadcast capacity; `wal_dir` and
    /// `max_segment_bytes` configure the per-topic write-ahead logs. `start_id`
    /// is the first id new publishes will receive — on a fresh broker this is
    /// `0`, and after a restart it is one past the highest id already in the WAL
    /// (see [`Registry::next_id_from_wal`]).
    pub fn new(
        channel_capacity: usize,
        wal_dir: PathBuf,
        max_segment_bytes: u64,
        start_id: u64,
    ) -> Self {
        Self {
            topics: DashMap::new(),
            id_generator: MessageIdGenerator::starting_at(start_id),
            channel_capacity,
            wal_dir,
            max_segment_bytes,
            next_subscriber_id: AtomicU64::new(0),
        }
    }

    /// Scans every existing topic WAL under `wal_dir` and returns the message id
    /// the broker should assign next: one past the global highest persisted id,
    /// or `0` if no WAL exists yet.
    ///
    /// Called once at startup so the monotonic id sequence resumes after a
    /// restart instead of resetting to `0` and colliding with replayed entries.
    /// Each topic's highest id is found by reading only its last segment, so the
    /// scan does not read the whole log.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] if `wal_dir` cannot be read or a topic's last
    /// segment is unreadable or corrupt.
    pub async fn next_id_from_wal(wal_dir: &Path) -> Result<u64, BrokerError> {
        // No WAL root yet: a brand-new broker starts its ids at 0.
        let mut entries = match tokio::fs::read_dir(wal_dir).await {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(WalError::from(e).into()),
        };

        let mut highest: Option<MessageId> = None;
        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|e| BrokerError::from(WalError::from(e)))?
        {
            // Each subdirectory of wal_dir is one topic's WAL.
            let path = entry.path();
            if !tokio::fs::metadata(&path)
                .await
                .map(|m| m.is_dir())
                .unwrap_or(false)
            {
                continue;
            }
            if let Some(id) = WalReader::highest_id(&path).await? {
                highest = Some(highest.map_or(id, |h| h.max(id)));
            }
        }

        // One past the highest existing id, or 0 when the WAL holds nothing.
        Ok(highest.map_or(0, |id| id.as_u64() + 1))
    }

    /// Returns the per-topic WAL subdirectory for `topic`.
    ///
    /// Topic names are validated to `[a-zA-Z0-9._-]`, so they are always safe,
    /// single-component path segments — no traversal or separator characters.
    fn topic_wal_dir(&self, topic: &TopicName) -> PathBuf {
        self.wal_dir.join(topic.as_str())
    }

    /// Returns the existing topic or creates and inserts a new one.
    ///
    /// Creating a topic opens its WAL writer, which is fallible, so this is
    /// async and returns a [`BrokerError`] on WAL setup failure.
    async fn topic(&self, topic: &TopicName) -> Result<Arc<Topic>, BrokerError> {
        if let Some(existing) = self.topics.get(topic) {
            return Ok(Arc::clone(existing.value()));
        }

        // Open the WAL writer outside the map lock; the writer is cheap to drop
        // if we lose the insert race below.
        let config = WalConfig {
            dir: self.topic_wal_dir(topic),
            max_segment_bytes: self.max_segment_bytes,
        };
        let writer = WalWriter::open(config).await?;
        let new_topic = Arc::new(Topic {
            tx: broadcast::channel(self.channel_capacity).0,
            wal: Mutex::new(writer),
            subscribers: DashMap::new(),
        });

        // `entry` closes the race where two callers create the same topic
        // concurrently — the loser sees the winner's `Topic` and its writer is
        // dropped.
        let entry = self
            .topics
            .entry(topic.clone())
            .or_insert_with(|| new_topic);
        Ok(Arc::clone(entry.value()))
    }

    /// Subscribes to `topic`, creating it if it does not yet exist.
    ///
    /// Returns a [`Subscription`] whose receiver yields every message published
    /// to the topic from this point forward, plus a [`SubscriberId`] for `ACK`
    /// tracking.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] if the topic's WAL writer cannot be opened.
    pub async fn subscribe(&self, topic: &TopicName) -> Result<Subscription, BrokerError> {
        let topic = self.topic(topic).await?;
        let id = SubscriberId(self.next_subscriber_id.fetch_add(1, Ordering::Relaxed));
        topic.subscribers.insert(id, SubscriberSlot::default());
        Ok(Subscription {
            id,
            receiver: topic.tx.subscribe(),
        })
    }

    /// Publishes `payload` to `topic`, assigning a fresh message id.
    ///
    /// The message is appended to the topic's write-ahead log and flushed
    /// *before* it is fanned out to subscribers, so a delivered message is
    /// always already durable. Returns the number of subscribers the message
    /// was delivered to; a topic with no subscribers yields `0` and the message
    /// is still logged.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] if the WAL append or flush fails.
    #[tracing::instrument(
        name = "topic::publish",
        skip(self, payload),
        fields(topic = %topic, msg_id = tracing::field::Empty, payload_len = payload.len())
    )]
    pub async fn publish(&self, topic: TopicName, payload: Bytes) -> Result<usize, BrokerError> {
        let started = std::time::Instant::now();
        let topic_entry = self.topic(&topic).await?;
        let id = self.id_generator.next_id();
        // The id is only known after generation; record it on the span now.
        tracing::Span::current().record("msg_id", id.as_u64());
        let topic_name = topic.clone();
        let message = Arc::new(Message::new(id, topic, payload, now_unix_millis()));

        // Durability first: append and flush before any subscriber sees it.
        {
            let mut wal = topic_entry.wal.lock().await;
            wal.append(&message).await?;
            wal.flush().await?;
        }

        // `send` returns Err only when there are no receivers; that is the
        // expected no-subscribers case, not an error — zero deliveries.
        let delivered = topic_entry.tx.send(message).unwrap_or(0);
        crate::metrics::message_published(topic_name.as_str());
        crate::metrics::observe_publish_duration(topic_name.as_str(), started);
        Ok(delivered)
    }

    /// Records that `subscriber` on `topic` has acknowledged up to `msg_id`.
    ///
    /// A no-op if the topic or subscriber slot no longer exists (for example
    /// after disconnect). `last_acked` only ever moves forward.
    pub fn ack(&self, topic: &TopicName, subscriber: SubscriberId, msg_id: MessageId) {
        if let Some(topic) = self.topics.get(topic) {
            if let Some(mut slot) = topic.subscribers.get_mut(&subscriber) {
                let advance = slot.last_acked.is_none_or(|prev| msg_id > prev);
                if advance {
                    slot.last_acked = Some(msg_id);
                }
            }
        }
    }

    /// Opens a reader over `topic`'s write-ahead log for a `REPLAY` request.
    ///
    /// Returns `None` if the topic has never been published to (no WAL exists
    /// yet), in which case there is nothing to replay.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] if the existing WAL directory cannot be scanned.
    pub async fn open_replay_reader(
        &self,
        topic: &TopicName,
    ) -> Result<Option<WalReader>, WalError> {
        let dir = self.topic_wal_dir(topic);
        if !dir_exists(&dir).await {
            return Ok(None);
        }
        Ok(Some(WalReader::open(&dir).await?))
    }
}

/// Returns `true` if `dir` exists as a directory.
async fn dir_exists(dir: &Path) -> bool {
    tokio::fs::metadata(dir)
        .await
        .map(|m| m.is_dir())
        .unwrap_or(false)
}

/// Returns the current Unix time in milliseconds.
///
/// A clock set before the Unix epoch is not something we can meaningfully
/// timestamp against, so we saturate to `0` rather than propagate an error into
/// the publish hot path.
fn now_unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn topic(name: &str) -> TopicName {
        TopicName::new(name).expect("valid topic")
    }

    fn registry(dir: &TempDir) -> Registry {
        Registry::new(16, dir.path().to_path_buf(), 64 * 1024 * 1024, 0)
    }

    #[tokio::test]
    async fn publish_to_topic_with_no_subscribers_delivers_to_zero() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let delivered = registry
            .publish(topic("orders"), Bytes::from_static(b"x"))
            .await
            .expect("publish");
        assert_eq!(delivered, 0);
    }

    #[tokio::test]
    async fn subscriber_receives_published_message() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let mut sub = registry.subscribe(&topic("orders")).await.expect("sub");
        let delivered = registry
            .publish(topic("orders"), Bytes::from_static(b"hello"))
            .await
            .expect("publish");
        assert_eq!(delivered, 1);

        let msg = sub.receiver.recv().await.expect("message delivered");
        assert_eq!(msg.payload, Bytes::from_static(b"hello"));
        assert_eq!(msg.topic, topic("orders"));
    }

    #[tokio::test]
    async fn message_ids_are_monotonic_across_topics() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let mut a = registry.subscribe(&topic("a")).await.expect("sub a");
        let mut b = registry.subscribe(&topic("b")).await.expect("sub b");
        registry
            .publish(topic("a"), Bytes::from_static(b"1"))
            .await
            .expect("publish");
        registry
            .publish(topic("b"), Bytes::from_static(b"2"))
            .await
            .expect("publish");

        let first = a.receiver.recv().await.expect("a delivered").id;
        let second = b.receiver.recv().await.expect("b delivered").id;
        assert!(second.as_u64() > first.as_u64());
    }

    #[tokio::test]
    async fn ack_records_last_acked_and_only_advances() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let sub = registry.subscribe(&topic("orders")).await.expect("sub");

        registry.ack(&topic("orders"), sub.id, MessageId(5));
        // A lower ack must not move it backwards; a higher one must advance it.
        registry.ack(&topic("orders"), sub.id, MessageId(2));
        registry.ack(&topic("orders"), sub.id, MessageId(9));

        let t = registry.topics.get(&topic("orders")).expect("topic exists");
        let slot = t.subscribers.get(&sub.id).expect("slot exists");
        assert_eq!(slot.last_acked, Some(MessageId(9)));
    }
}
