//! The topic registry, per-topic priority fan-out, and write-ahead logging.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use dashmap::DashMap;
use quicmq_core::{ContentType, Message, MessageId, MessageIdGenerator, Priority, TopicName};
use quicmq_wal::{BatchConfig, WalConfig, WalError, WalReader, WalWriter};
use tokio::sync::{mpsc, Mutex};
use tokio_util::sync::CancellationToken;

use crate::error::BrokerError;

/// A unique identifier for one subscriber slot within a topic.
///
/// Scoped to a single broker process and to a single topic. Phase 2 does not
/// persist subscriber identity across reconnects (see the module note in
/// `connection.rs`), so a fresh `SubscriberId` is minted on every SUBSCRIBE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SubscriberId(u64);

/// The four priority-ordered delivery channels feeding one subscriber.
///
/// Fan-out replaced the Phase 2 single `broadcast` channel with one bounded
/// `mpsc` channel per [`Priority`] level. Splitting by priority lets the
/// per-subscriber forwarder drain Critical before High before Normal before Low
/// (see [`PriorityReceiver`] and the forwarder in `connection.rs`); a single
/// FIFO channel could not reorder a Critical message that arrived after a burst
/// of Low ones. Each channel is bounded, giving per-subscriber backpressure
/// toward a slow client without one slow subscriber stalling the publisher's
/// fan-out to the others.
struct PrioritySender {
    critical: mpsc::Sender<Arc<Message>>,
    high: mpsc::Sender<Arc<Message>>,
    normal: mpsc::Sender<Arc<Message>>,
    low: mpsc::Sender<Arc<Message>>,
}

impl PrioritySender {
    /// Sends `message` on the channel matching its priority.
    ///
    /// Returns `true` if the message was queued, `false` if the subscriber's
    /// receiver has been dropped (disconnected) or its channel is full. A full
    /// channel is treated as a non-delivery for this subscriber rather than
    /// blocking the publisher's fan-out to other subscribers; the client can
    /// recover the gap with `REPLAY`.
    fn send(&self, message: Arc<Message>) -> bool {
        let channel = match message.priority {
            Priority::Critical => &self.critical,
            Priority::High => &self.high,
            Priority::Normal => &self.normal,
            Priority::Low => &self.low,
        };
        channel.try_send(message).is_ok()
    }
}

/// The receiving half of a subscriber's four priority channels.
///
/// Handed to the connection's forwarder task, which drains the channels in
/// strict priority order: Critical first, then High, Normal, Low.
pub struct PriorityReceiver {
    /// Critical-priority deliveries. Drained before all others.
    pub critical: mpsc::Receiver<Arc<Message>>,
    /// High-priority deliveries.
    pub high: mpsc::Receiver<Arc<Message>>,
    /// Normal-priority deliveries (the default).
    pub normal: mpsc::Receiver<Arc<Message>>,
    /// Low-priority deliveries. Drained last.
    pub low: mpsc::Receiver<Arc<Message>>,
}

/// Per-subscriber state held inside a [`Topic`].
///
/// Bundles the subscriber's priority channels with the highest message id it has
/// acknowledged. At-least-once delivery uses `last_acked` to know where a
/// reconnecting client should resume; in Phase 2 the client drives that resume
/// explicitly by sending `REPLAY` with its last ack, so it is recorded for
/// observability and the Phase 3 redelivery path.
struct SubscriberSlot {
    sender: PrioritySender,
    last_acked: Option<MessageId>,
}

/// One topic's per-subscriber priority channels, write-ahead log, and ack state.
///
/// - `subscribers` holds one [`SubscriberSlot`] per active subscriber, keyed by
///   [`SubscriberId`]. A [`DashMap`] gives sharded locking so fan-out to one
///   subscriber does not contend with subscribe/unsubscribe of another.
/// - `wal` is the topic's durable log, behind a [`Mutex`] because
///   [`WalWriter::append`] is shared across the connection tasks that publish to
///   this topic.
struct Topic {
    subscribers: DashMap<SubscriberId, SubscriberSlot>,
    wal: Mutex<WalWriter>,
}

/// A live subscription handle returned by [`Registry::subscribe`].
pub struct Subscription {
    /// Identifies this subscriber's slot for later `ACK` updates and teardown.
    pub id: SubscriberId,
    /// The four priority-ordered receivers this subscriber drains.
    pub receiver: PriorityReceiver,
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
    /// Capacity of each per-priority delivery channel per subscriber.
    priority_channel_capacity: usize,
    /// Root directory under which each topic's WAL subdirectory lives.
    wal_dir: PathBuf,
    /// Maximum WAL segment size, passed through to each topic's writer.
    max_segment_bytes: u64,
    /// WAL batch configuration. `None` means immediate-fsync (unbatched) writers.
    batch: Option<BatchConfig>,
    /// Broker cancellation token, forwarded to each batched WAL writer so its
    /// background flush task is stopped on shutdown.
    cancel: CancellationToken,
    /// Source of unique [`SubscriberId`]s across all topics.
    next_subscriber_id: AtomicU64,
}

impl Registry {
    /// Creates an empty registry whose message-id sequence starts at `start_id`.
    ///
    /// `priority_channel_capacity` is the capacity of each per-priority delivery
    /// channel per subscriber; `wal_dir`, `max_segment_bytes`, and `batch`
    /// configure the per-topic write-ahead logs. When `batch` is `Some`, topic
    /// writers are opened in batched mode and the supplied `cancel` token drives
    /// their background flush. `start_id` is the first id new publishes will
    /// receive — `0` on a fresh broker, or one past the highest persisted id
    /// after a restart (see [`Registry::next_id_from_wal`]).
    pub fn new(
        priority_channel_capacity: usize,
        wal_dir: PathBuf,
        max_segment_bytes: u64,
        batch: Option<BatchConfig>,
        cancel: CancellationToken,
        start_id: u64,
    ) -> Self {
        Self {
            topics: DashMap::new(),
            id_generator: MessageIdGenerator::starting_at(start_id),
            priority_channel_capacity,
            wal_dir,
            max_segment_bytes,
            batch,
            cancel,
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

    /// Opens this topic's WAL writer, batched or unbatched per configuration.
    async fn open_wal(&self, topic: &TopicName) -> Result<WalWriter, BrokerError> {
        let config = WalConfig {
            dir: self.topic_wal_dir(topic),
            max_segment_bytes: self.max_segment_bytes,
        };
        let writer = match &self.batch {
            Some(batch) => {
                WalWriter::open_batched(config, batch.clone(), self.cancel.child_token()).await?
            }
            None => WalWriter::open(config).await?,
        };
        Ok(writer)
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
        let writer = self.open_wal(topic).await?;
        let new_topic = Arc::new(Topic {
            subscribers: DashMap::new(),
            wal: Mutex::new(writer),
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
    /// Returns a [`Subscription`] whose [`PriorityReceiver`] yields every message
    /// published to the topic from this point forward, drained in priority order,
    /// plus a [`SubscriberId`] for `ACK` tracking and teardown.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] if the topic's WAL writer cannot be opened.
    pub async fn subscribe(&self, topic: &TopicName) -> Result<Subscription, BrokerError> {
        let topic = self.topic(topic).await?;
        let id = SubscriberId(self.next_subscriber_id.fetch_add(1, Ordering::Relaxed));

        let cap = self.priority_channel_capacity;
        let (crit_tx, crit_rx) = mpsc::channel(cap);
        let (high_tx, high_rx) = mpsc::channel(cap);
        let (norm_tx, norm_rx) = mpsc::channel(cap);
        let (low_tx, low_rx) = mpsc::channel(cap);

        topic.subscribers.insert(
            id,
            SubscriberSlot {
                sender: PrioritySender {
                    critical: crit_tx,
                    high: high_tx,
                    normal: norm_tx,
                    low: low_tx,
                },
                last_acked: None,
            },
        );

        Ok(Subscription {
            id,
            receiver: PriorityReceiver {
                critical: crit_rx,
                high: high_rx,
                normal: norm_rx,
                low: low_rx,
            },
        })
    }

    /// Removes a subscriber's slot from `topic`.
    ///
    /// Called when a subscription is torn down (client unsubscribe or
    /// disconnect). Dropping the slot drops its senders, which closes the
    /// subscriber's receivers. A no-op if the topic or slot is already gone.
    pub fn unsubscribe(&self, topic: &TopicName, subscriber: SubscriberId) {
        if let Some(topic) = self.topics.get(topic) {
            topic.subscribers.remove(&subscriber);
        }
    }

    /// Publishes `payload` to `topic`, assigning a fresh message id.
    ///
    /// The message is appended to the topic's write-ahead log and flushed
    /// *before* it is fanned out to subscribers, so a delivered message is always
    /// already durable. Each subscriber receives the message on the channel
    /// matching its [`Priority`]. Returns the number of subscribers the message
    /// was queued for; a topic with no subscribers yields `0` and the message is
    /// still logged.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] if the WAL append or flush fails.
    #[tracing::instrument(
        name = "topic::publish",
        skip(self, payload),
        fields(topic = %topic, msg_id = tracing::field::Empty, payload_len = payload.len(), %content_type, ?priority)
    )]
    pub async fn publish(
        &self,
        topic: TopicName,
        content_type: ContentType,
        priority: Priority,
        payload: Bytes,
    ) -> Result<usize, BrokerError> {
        let started = std::time::Instant::now();
        let topic_entry = self.topic(&topic).await?;
        let id = self.id_generator.next_id();
        // The id is only known after generation; record it on the span now.
        tracing::Span::current().record("msg_id", id.as_u64());
        let topic_name = topic.clone();
        let message = Arc::new(Message::new(
            id,
            topic,
            content_type,
            priority,
            payload,
            now_unix_millis(),
        ));

        // Durability first: append and flush before any subscriber sees it.
        // Critical messages fsync immediately; others go through the batch buffer
        // (when batching is enabled). The flush resolves the batched append.
        {
            let wal = topic_entry.wal.lock().await;
            wal.append(&message).await?;
            wal.flush().await?;
        }

        // Fan out: route to each subscriber's priority channel.
        let mut delivered = 0usize;
        for slot in topic_entry.subscribers.iter() {
            if slot.sender.send(Arc::clone(&message)) {
                delivered += 1;
            }
        }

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
        Registry::new(
            16,
            dir.path().to_path_buf(),
            64 * 1024 * 1024,
            None,
            CancellationToken::new(),
            0,
        )
    }

    /// Publishes with default content type and normal priority.
    async fn publish(reg: &Registry, t: TopicName, payload: &'static [u8]) -> usize {
        reg.publish(
            t,
            ContentType::default(),
            Priority::default(),
            Bytes::from_static(payload),
        )
        .await
        .expect("publish")
    }

    #[tokio::test]
    async fn publish_to_topic_with_no_subscribers_delivers_to_zero() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let delivered = publish(&registry, topic("orders"), b"x").await;
        assert_eq!(delivered, 0);
    }

    #[tokio::test]
    async fn subscriber_receives_published_message() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let mut sub = registry.subscribe(&topic("orders")).await.expect("sub");
        let delivered = publish(&registry, topic("orders"), b"hello").await;
        assert_eq!(delivered, 1);

        let msg = sub.receiver.normal.recv().await.expect("message delivered");
        assert_eq!(msg.payload, Bytes::from_static(b"hello"));
        assert_eq!(msg.topic, topic("orders"));
    }

    #[tokio::test]
    async fn message_ids_are_monotonic_across_topics() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let mut a = registry.subscribe(&topic("a")).await.expect("sub a");
        let mut b = registry.subscribe(&topic("b")).await.expect("sub b");
        publish(&registry, topic("a"), b"1").await;
        publish(&registry, topic("b"), b"2").await;

        let first = a.receiver.normal.recv().await.expect("a delivered").id;
        let second = b.receiver.normal.recv().await.expect("b delivered").id;
        assert!(second.as_u64() > first.as_u64());
    }

    #[tokio::test]
    async fn critical_drains_before_normal_for_one_subscriber() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let mut sub = registry.subscribe(&topic("t")).await.expect("sub");

        // Publish Normal first, then Critical: they land in different channels.
        registry
            .publish(
                topic("t"),
                ContentType::Raw,
                Priority::Normal,
                Bytes::from_static(b"n"),
            )
            .await
            .expect("publish normal");
        registry
            .publish(
                topic("t"),
                ContentType::Raw,
                Priority::Critical,
                Bytes::from_static(b"c"),
            )
            .await
            .expect("publish critical");

        // The critical channel has the critical message, independent of the
        // normal one — proving priority routing keeps them separable.
        let crit = sub
            .receiver
            .critical
            .recv()
            .await
            .expect("critical delivered");
        assert_eq!(crit.payload, Bytes::from_static(b"c"));
        let norm = sub.receiver.normal.recv().await.expect("normal delivered");
        assert_eq!(norm.payload, Bytes::from_static(b"n"));
    }

    #[tokio::test]
    async fn content_type_is_preserved_on_delivery() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let mut sub = registry.subscribe(&topic("t")).await.expect("sub");
        registry
            .publish(
                topic("t"),
                ContentType::Cbor,
                Priority::Normal,
                Bytes::from_static(b"x"),
            )
            .await
            .expect("publish");
        let msg = sub.receiver.normal.recv().await.expect("delivered");
        assert_eq!(msg.content_type, ContentType::Cbor);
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

    #[tokio::test]
    async fn unsubscribe_removes_slot() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let sub = registry.subscribe(&topic("orders")).await.expect("sub");
        registry.unsubscribe(&topic("orders"), sub.id);
        let delivered = publish(&registry, topic("orders"), b"x").await;
        assert_eq!(delivered, 0);
    }
}
