//! The topic registry, per-topic priority fan-out, and write-ahead logging.
//!
//! Each topic has a [`DeliveryClass`]. Durable topics log every message and
//! feed subscribers through bounded per-priority channels (a full channel
//! drops the *new* message for that subscriber, recoverable with `REPLAY`).
//! Ephemeral topics skip the log and feed subscribers through an
//! [`EphemeralQueue`] that drops the *oldest* message when full.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use dashmap::DashMap;
use quicmq_core::{ContentType, Message, MessageId, MessageIdGenerator, Priority, TopicName};
use quicmq_wal::{BatchConfig, WalConfig, WalError, WalReader, WalWriter};
use tokio::sync::{mpsc, Mutex, Notify};
use tokio_util::sync::CancellationToken;

use crate::delivery::{DeliveryClass, DeliveryClassResolver, DeliveryClassRules};
use crate::error::BrokerError;

/// The default per-priority capacity of an ephemeral subscriber queue.
pub const DEFAULT_EPHEMERAL_QUEUE_CAPACITY: usize = 256;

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
    /// A full channel is treated as a non-delivery for this subscriber
    /// ([`Enqueued::Dropped`]) rather than blocking the publisher's fan-out to
    /// other subscribers; the client can recover the gap with `REPLAY`.
    fn send(&self, message: Arc<Message>) -> Enqueued {
        use tokio::sync::mpsc::error::TrySendError;

        let channel = match message.priority {
            Priority::Critical => &self.critical,
            Priority::High => &self.high,
            Priority::Normal => &self.normal,
            Priority::Low => &self.low,
        };
        match channel.try_send(message) {
            Ok(()) => Enqueued::Queued,
            Err(TrySendError::Full(_)) => Enqueued::Dropped,
            Err(TrySendError::Closed(_)) => Enqueued::Closed,
        }
    }
}

/// What happened when a message was offered to one subscriber.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Enqueued {
    /// Queued for the subscriber.
    Queued,
    /// Queued, after evicting the subscriber's oldest queued message of the
    /// same priority (ephemeral topics).
    QueuedEvictingOldest,
    /// Not queued: the subscriber's queue was full (durable topics).
    Dropped,
    /// Not queued: the subscriber is gone.
    Closed,
}

/// Index of a priority level in a four-level array, highest first.
fn priority_index(priority: Priority) -> usize {
    match priority {
        Priority::Critical => 0,
        Priority::High => 1,
        Priority::Normal => 2,
        Priority::Low => 3,
    }
}

/// A bounded, priority-ordered, drop-oldest queue feeding one ephemeral
/// subscriber.
///
/// Each priority level holds at most `capacity` messages. Pushing onto a full
/// level evicts that level's oldest message, so the publisher never waits and
/// the subscriber always converges on the newest data. The single consumer
/// pops the highest non-empty priority first, FIFO within a level.
///
/// The lock is a plain `std` mutex held only for O(1) deque operations, never
/// across an await.
pub(crate) struct EphemeralQueue {
    state: std::sync::Mutex<EphemeralState>,
    notify: Notify,
    capacity: usize,
}

struct EphemeralState {
    levels: [VecDeque<Arc<Message>>; 4],
    closed: bool,
}

impl EphemeralQueue {
    fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new(EphemeralState {
                levels: Default::default(),
                closed: false,
            }),
            notify: Notify::new(),
            capacity: capacity.max(1),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, EphemeralState> {
        // No code path panics while holding the lock, but recover rather than
        // propagate a poison if one ever does.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues `message`, evicting the oldest message of its priority if that
    /// level is full.
    fn push(&self, message: Arc<Message>) -> Enqueued {
        let outcome = {
            let mut state = self.lock();
            if state.closed {
                return Enqueued::Closed;
            }
            let level = &mut state.levels[priority_index(message.priority)];
            let evicted = if level.len() >= self.capacity {
                level.pop_front();
                true
            } else {
                false
            };
            level.push_back(message);
            if evicted {
                Enqueued::QueuedEvictingOldest
            } else {
                Enqueued::Queued
            }
        };
        // `notify_one` stores a permit if the consumer is not waiting yet, so
        // a push racing the consumer's empty check is never missed.
        self.notify.notify_one();
        outcome
    }

    /// Pops the highest-priority message, or reports empty / closed.
    fn try_pop(&self) -> Result<Arc<Message>, bool> {
        let mut state = self.lock();
        for level in state.levels.iter_mut() {
            if let Some(message) = level.pop_front() {
                return Ok(message);
            }
        }
        Err(state.closed)
    }

    /// Marks the queue closed: further pushes are refused, and the consumer
    /// sees the end once it has drained what is queued.
    fn close(&self) {
        self.lock().closed = true;
        self.notify.notify_one();
    }

    /// Returns the next message, waiting if the queue is empty; `None` once
    /// the queue is closed and drained.
    async fn pop(&self) -> Option<Arc<Message>> {
        loop {
            match self.try_pop() {
                Ok(message) => return Some(message),
                Err(true) => return None,
                Err(false) => self.notify.notified().await,
            }
        }
    }
}

/// The publishing side of an ephemeral subscriber. Dropping it (when the
/// subscriber slot is removed) closes the queue.
struct EphemeralSender(Arc<EphemeralQueue>);

impl Drop for EphemeralSender {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// The consuming side of an ephemeral subscriber. Dropping it closes the
/// queue so publishers stop counting this subscriber.
pub(crate) struct EphemeralReceiver(Arc<EphemeralQueue>);

impl Drop for EphemeralReceiver {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// How a publish reaches one subscriber.
enum SubscriberSender {
    Durable(PrioritySender),
    Ephemeral(EphemeralSender),
}

impl SubscriberSender {
    fn send(&self, message: Arc<Message>) -> Enqueued {
        match self {
            SubscriberSender::Durable(sender) => sender.send(message),
            SubscriberSender::Ephemeral(sender) => sender.0.push(message),
        }
    }
}

/// The receiving side of one subscription, whatever the topic's class.
pub(crate) enum SubscriberReceiver {
    /// A durable topic's four priority channels.
    Durable(PriorityReceiver),
    /// An ephemeral topic's drop-oldest queue.
    Ephemeral(EphemeralReceiver),
}

impl From<PriorityReceiver> for SubscriberReceiver {
    fn from(receiver: PriorityReceiver) -> Self {
        SubscriberReceiver::Durable(receiver)
    }
}

impl SubscriberReceiver {
    /// Returns the next message in strict priority order (Critical, High,
    /// Normal, Low; FIFO within a level), waiting if none is queued. Returns
    /// `None` once the subscription has ended and everything queued has been
    /// drained. Cancel-safe.
    pub(crate) async fn recv(&mut self) -> Option<Arc<Message>> {
        match self {
            SubscriberReceiver::Durable(receiver) => receiver.recv().await,
            SubscriberReceiver::Ephemeral(receiver) => receiver.0.pop().await,
        }
    }
}

/// The receiving half of a subscriber's four priority channels.
///
/// Drained by [`PriorityReceiver::recv`] in strict priority order: Critical
/// first, then High, Normal, Low.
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

impl PriorityReceiver {
    /// Returns the next message, highest priority first; `None` once every
    /// channel is closed and drained.
    ///
    /// Ordering is enforced two ways. First, before blocking, every channel is
    /// checked non-blocking from Critical down, so a queued higher-priority
    /// message is never overtaken by a lower one. Second, the blocking
    /// `select!` is `biased`: when several channels wake together, Critical
    /// wins over High over Normal over Low. A `None` from one closed channel is
    /// ignored and the loop re-drains; the end is reported only once *every*
    /// channel is closed, so lower-priority leftovers are never lost. (All
    /// four senders live in one slot and are dropped together.)
    pub async fn recv(&mut self) -> Option<Arc<Message>> {
        loop {
            match self.try_recv_in_priority_order() {
                TryDrain::Message(message) => return Some(message),
                TryDrain::AllClosed => return None,
                TryDrain::Empty => {}
            }
            let woken = tokio::select! {
                biased;
                m = self.critical.recv() => m,
                m = self.high.recv() => m,
                m = self.normal.recv() => m,
                m = self.low.recv() => m,
            };
            if let Some(message) = woken {
                return Some(message);
            }
        }
    }

    /// Tries to dequeue one message, checking Critical, then High, Normal, Low.
    fn try_recv_in_priority_order(&mut self) -> TryDrain {
        use tokio::sync::mpsc::error::TryRecvError;

        let mut all_closed = true;
        for channel in [
            &mut self.critical,
            &mut self.high,
            &mut self.normal,
            &mut self.low,
        ] {
            match channel.try_recv() {
                Ok(message) => return TryDrain::Message(message),
                Err(TryRecvError::Empty) => all_closed = false,
                Err(TryRecvError::Disconnected) => {}
            }
        }
        if all_closed {
            TryDrain::AllClosed
        } else {
            TryDrain::Empty
        }
    }
}

/// The outcome of one non-blocking priority drain attempt.
enum TryDrain {
    /// A message was dequeued from the highest non-empty channel.
    Message(Arc<Message>),
    /// No channel had a message ready, but at least one is still open.
    Empty,
    /// Every channel is closed and drained: the subscriber is gone.
    AllClosed,
}

/// Per-subscriber state held inside a [`Topic`].
///
/// Bundles the subscriber's priority channels with the highest message id it has
/// acknowledged. At-least-once delivery uses `last_acked` to know where a
/// reconnecting client should resume; in Phase 2 the client drives that resume
/// explicitly by sending `REPLAY` with its last ack, so it is recorded for
/// observability and the Phase 3 redelivery path.
struct SubscriberSlot {
    sender: SubscriberSender,
    last_acked: Option<MessageId>,
}

/// One topic's per-subscriber queues, write-ahead log, and ack state.
///
/// - `class` is fixed when the topic is created.
/// - `subscribers` holds one [`SubscriberSlot`] per active subscriber, keyed by
///   [`SubscriberId`]. A [`DashMap`] gives sharded locking so fan-out to one
///   subscriber does not contend with subscribe/unsubscribe of another.
/// - `wal` is the topic's durable log — `None` for ephemeral topics — behind a
///   [`Mutex`] because [`WalWriter::append`] is shared across the connection
///   tasks that publish to this topic.
struct Topic {
    class: DeliveryClass,
    subscribers: DashMap<SubscriberId, SubscriberSlot>,
    wal: Option<Mutex<WalWriter>>,
}

/// A live subscription handle returned by [`Registry::subscribe`].
pub(crate) struct Subscription {
    /// Identifies this subscriber's slot for later `ACK` updates and teardown.
    pub id: SubscriberId,
    /// The topic's delivery class.
    pub class: DeliveryClass,
    /// The priority-ordered queue this subscriber drains.
    pub receiver: SubscriberReceiver,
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
    /// Decides each new topic's delivery class.
    resolver: RwLock<Arc<dyn DeliveryClassResolver>>,
    /// Per-priority capacity of each ephemeral subscriber queue.
    ephemeral_capacity: usize,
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
            resolver: RwLock::new(Arc::new(DeliveryClassRules::default())),
            ephemeral_capacity: DEFAULT_EPHEMERAL_QUEUE_CAPACITY,
        }
    }

    /// Sets the per-priority capacity of ephemeral subscriber queues.
    pub fn with_ephemeral_capacity(mut self, capacity: usize) -> Self {
        self.ephemeral_capacity = capacity.max(1);
        self
    }

    /// Replaces the delivery-class resolver.
    ///
    /// Topics the registry has already created keep their class; only topics
    /// first seen afterwards use the new resolver.
    pub fn set_resolver(&self, resolver: Arc<dyn DeliveryClassResolver>) {
        *self
            .resolver
            .write()
            .unwrap_or_else(PoisonError::into_inner) = resolver;
    }

    /// Returns `topic`'s delivery class: the class it was created with if the
    /// registry already has it, otherwise what the resolver would assign now.
    /// Never creates the topic.
    pub fn delivery_class(&self, topic: &TopicName) -> DeliveryClass {
        match self.topics.get(topic) {
            Some(existing) => existing.class,
            None => self.resolve(topic),
        }
    }

    fn resolve(&self, topic: &TopicName) -> DeliveryClass {
        self.resolver
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .resolve(topic)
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

        // Ephemeral topics never touch the disk. For durable ones, open the
        // WAL writer outside the map lock; it is cheap to drop if we lose the
        // insert race below.
        let class = self.resolve(topic);
        let wal = match class {
            DeliveryClass::Durable => Some(Mutex::new(self.open_wal(topic).await?)),
            DeliveryClass::Ephemeral => None,
        };
        let new_topic = Arc::new(Topic {
            class,
            subscribers: DashMap::new(),
            wal,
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
    /// Returns a [`Subscription`] whose receiver yields every message
    /// published to the topic from this point forward, drained in priority order,
    /// plus a [`SubscriberId`] for `ACK` tracking and teardown.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] if the topic's WAL writer cannot be opened.
    pub(crate) async fn subscribe(&self, topic: &TopicName) -> Result<Subscription, BrokerError> {
        let topic = self.topic(topic).await?;
        let id = SubscriberId(self.next_subscriber_id.fetch_add(1, Ordering::Relaxed));

        let (sender, receiver) = match topic.class {
            DeliveryClass::Durable => {
                // `mpsc::channel` rejects a zero capacity; treat 0 as 1.
                let cap = self.priority_channel_capacity.max(1);
                let (crit_tx, crit_rx) = mpsc::channel(cap);
                let (high_tx, high_rx) = mpsc::channel(cap);
                let (norm_tx, norm_rx) = mpsc::channel(cap);
                let (low_tx, low_rx) = mpsc::channel(cap);
                (
                    SubscriberSender::Durable(PrioritySender {
                        critical: crit_tx,
                        high: high_tx,
                        normal: norm_tx,
                        low: low_tx,
                    }),
                    SubscriberReceiver::Durable(PriorityReceiver {
                        critical: crit_rx,
                        high: high_rx,
                        normal: norm_rx,
                        low: low_rx,
                    }),
                )
            }
            DeliveryClass::Ephemeral => {
                let queue = EphemeralQueue::new(self.ephemeral_capacity);
                (
                    SubscriberSender::Ephemeral(EphemeralSender(Arc::clone(&queue))),
                    SubscriberReceiver::Ephemeral(EphemeralReceiver(queue)),
                )
            }
        };

        topic.subscribers.insert(
            id,
            SubscriberSlot {
                sender,
                last_acked: None,
            },
        );

        Ok(Subscription {
            id,
            class: topic.class,
            receiver,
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
    /// For a durable topic the message is appended to the topic's write-ahead
    /// log and flushed *before* it is fanned out to subscribers, so a delivered
    /// message is always already durable. An ephemeral topic skips the log.
    /// Each subscriber receives the message on the queue matching its
    /// [`Priority`]. Returns the message id and the number of subscribers the
    /// message was queued for; a topic with no subscribers yields `0` (and a
    /// durable message is still logged).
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
    ) -> Result<(MessageId, usize), BrokerError> {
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
        if let Some(wal) = &topic_entry.wal {
            let wal = wal.lock().await;
            wal.append(&message).await?;
            wal.flush().await?;
        }

        // Fan out: route to each subscriber's priority queue. Never waits: a
        // full durable queue drops this message for that subscriber, a full
        // ephemeral queue drops its oldest message instead.
        let mut delivered = 0usize;
        let mut dropped = 0u64;
        for slot in topic_entry.subscribers.iter() {
            match slot.sender.send(Arc::clone(&message)) {
                Enqueued::Queued => delivered += 1,
                Enqueued::QueuedEvictingOldest => {
                    delivered += 1;
                    dropped += 1;
                }
                Enqueued::Dropped => dropped += 1,
                Enqueued::Closed => {}
            }
        }
        if dropped > 0 {
            crate::metrics::messages_dropped(topic_name.as_str(), topic_entry.class, dropped);
        }

        crate::metrics::message_published(topic_name.as_str());
        crate::metrics::observe_publish_duration(topic_name.as_str(), started);
        Ok((id, delivered))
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
    /// yet) or is ephemeral, in which case there is nothing to replay.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] if the existing WAL directory cannot be scanned.
    pub async fn open_replay_reader(
        &self,
        topic: &TopicName,
    ) -> Result<Option<WalReader>, WalError> {
        if self.delivery_class(topic) == DeliveryClass::Ephemeral {
            return Ok(None);
        }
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

    /// Publishes with default content type and normal priority, returning
    /// the number of subscribers it was queued for.
    async fn publish(reg: &Registry, t: TopicName, payload: &'static [u8]) -> usize {
        reg.publish(
            t,
            ContentType::default(),
            Priority::default(),
            Bytes::from_static(payload),
        )
        .await
        .expect("publish")
        .1
    }

    /// The durable receiver behind a subscription (test topics default to
    /// durable).
    fn durable(sub: Subscription) -> (SubscriberId, PriorityReceiver) {
        match sub.receiver {
            SubscriberReceiver::Durable(rx) => (sub.id, rx),
            SubscriberReceiver::Ephemeral(_) => panic!("expected a durable subscription"),
        }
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
        let (_, mut rx) = durable(registry.subscribe(&topic("orders")).await.expect("sub"));
        let delivered = publish(&registry, topic("orders"), b"hello").await;
        assert_eq!(delivered, 1);

        let msg = rx.normal.recv().await.expect("message delivered");
        assert_eq!(msg.payload, Bytes::from_static(b"hello"));
        assert_eq!(msg.topic, topic("orders"));
    }

    #[tokio::test]
    async fn message_ids_are_monotonic_across_topics() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let (_, mut a) = durable(registry.subscribe(&topic("a")).await.expect("sub a"));
        let (_, mut b) = durable(registry.subscribe(&topic("b")).await.expect("sub b"));
        publish(&registry, topic("a"), b"1").await;
        publish(&registry, topic("b"), b"2").await;

        let first = a.normal.recv().await.expect("a delivered").id;
        let second = b.normal.recv().await.expect("b delivered").id;
        assert!(second.as_u64() > first.as_u64());
    }

    #[tokio::test]
    async fn critical_drains_before_normal_for_one_subscriber() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let (_, mut rx) = durable(registry.subscribe(&topic("t")).await.expect("sub"));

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
        let crit = rx.critical.recv().await.expect("critical delivered");
        assert_eq!(crit.payload, Bytes::from_static(b"c"));
        let norm = rx.normal.recv().await.expect("normal delivered");
        assert_eq!(norm.payload, Bytes::from_static(b"n"));
    }

    #[tokio::test]
    async fn content_type_is_preserved_on_delivery() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let (_, mut rx) = durable(registry.subscribe(&topic("t")).await.expect("sub"));
        registry
            .publish(
                topic("t"),
                ContentType::Cbor,
                Priority::Normal,
                Bytes::from_static(b"x"),
            )
            .await
            .expect("publish");
        let msg = rx.normal.recv().await.expect("delivered");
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

    /// A registry whose `eph.*` topics are ephemeral, with a tiny queue.
    fn ephemeral_registry(dir: &TempDir, capacity: usize) -> Registry {
        let registry = registry(dir).with_ephemeral_capacity(capacity);
        registry.set_resolver(Arc::new(
            DeliveryClassRules::new(DeliveryClass::Durable).with_rule(
                quicmq_core::TopicPattern::new("eph.*").expect("pattern"),
                DeliveryClass::Ephemeral,
            ),
        ));
        registry
    }

    async fn publish_with(reg: &Registry, t: &str, priority: Priority, body: Vec<u8>) {
        reg.publish(topic(t), ContentType::Raw, priority, Bytes::from(body))
            .await
            .expect("publish");
    }

    #[tokio::test]
    async fn ephemeral_topic_never_touches_the_wal() {
        let dir = TempDir::new().expect("tempdir");
        let registry = ephemeral_registry(&dir, 4);
        let mut sub = registry.subscribe(&topic("eph.a")).await.expect("sub");
        assert_eq!(sub.class, DeliveryClass::Ephemeral);
        let delivered = publish(&registry, topic("eph.a"), b"x").await;
        assert_eq!(delivered, 1);
        assert_eq!(
            sub.receiver.recv().await.expect("delivered").payload,
            Bytes::from_static(b"x")
        );

        assert!(!dir.path().join("eph.a").exists(), "no WAL directory");
        assert!(registry
            .open_replay_reader(&topic("eph.a"))
            .await
            .expect("no error")
            .is_none());

        // Durable topics are unaffected by the rule.
        publish(&registry, topic("other"), b"y").await;
        assert!(dir.path().join("other").exists());
    }

    #[tokio::test]
    async fn ephemeral_queue_drops_oldest_when_full() {
        let dir = TempDir::new().expect("tempdir");
        let registry = ephemeral_registry(&dir, 4);
        let mut sub = registry.subscribe(&topic("eph.a")).await.expect("sub");
        for i in 0..10u8 {
            publish_with(&registry, "eph.a", Priority::Normal, vec![i]).await;
        }
        let mut got = Vec::new();
        for _ in 0..4 {
            got.push(sub.receiver.recv().await.expect("message").payload[0]);
        }
        assert_eq!(got, vec![6, 7, 8, 9], "the newest four survive, in order");
    }

    #[tokio::test]
    async fn ephemeral_queue_bounds_each_priority_separately_and_drains_highest_first() {
        let dir = TempDir::new().expect("tempdir");
        let registry = ephemeral_registry(&dir, 2);
        let mut sub = registry.subscribe(&topic("eph.a")).await.expect("sub");
        for i in 0..3u8 {
            publish_with(&registry, "eph.a", Priority::Low, vec![b'l', i]).await;
        }
        publish_with(&registry, "eph.a", Priority::Critical, vec![b'c', 0]).await;

        let mut got = Vec::new();
        for _ in 0..3 {
            got.push(sub.receiver.recv().await.expect("message").payload.to_vec());
        }
        assert_eq!(got, vec![vec![b'c', 0], vec![b'l', 1], vec![b'l', 2]]);
    }

    #[tokio::test]
    async fn stalled_ephemeral_subscriber_does_not_affect_another() {
        let dir = TempDir::new().expect("tempdir");
        let registry = ephemeral_registry(&dir, 2);
        let _stalled = registry.subscribe(&topic("eph.a")).await.expect("sub");
        let mut live = registry.subscribe(&topic("eph.a")).await.expect("sub");
        for i in 0..100u8 {
            publish_with(&registry, "eph.a", Priority::Normal, vec![i]).await;
            assert_eq!(live.receiver.recv().await.expect("message").payload[0], i);
        }
    }

    #[tokio::test]
    async fn dropped_ephemeral_receiver_is_not_counted_as_delivered() {
        let dir = TempDir::new().expect("tempdir");
        let registry = ephemeral_registry(&dir, 2);
        let sub = registry.subscribe(&topic("eph.a")).await.expect("sub");
        drop(sub);
        assert_eq!(publish(&registry, topic("eph.a"), b"x").await, 0);
    }

    #[tokio::test]
    async fn unsubscribe_ends_an_ephemeral_subscription_after_draining() {
        let dir = TempDir::new().expect("tempdir");
        let registry = ephemeral_registry(&dir, 4);
        let mut sub = registry.subscribe(&topic("eph.a")).await.expect("sub");
        publish(&registry, topic("eph.a"), b"last").await;
        registry.unsubscribe(&topic("eph.a"), sub.id);
        assert_eq!(
            sub.receiver.recv().await.expect("queued message").payload,
            Bytes::from_static(b"last")
        );
        assert!(sub.receiver.recv().await.is_none(), "then the end");
    }

    #[tokio::test]
    async fn delivery_class_is_fixed_at_topic_creation() {
        let dir = TempDir::new().expect("tempdir");
        let registry = ephemeral_registry(&dir, 4);
        assert_eq!(
            registry.delivery_class(&topic("eph.a")),
            DeliveryClass::Ephemeral
        );
        assert!(
            registry.topics.is_empty(),
            "querying the class creates nothing"
        );
        let _sub = registry.subscribe(&topic("eph.a")).await.expect("sub");

        // A new resolver affects only topics created afterwards.
        registry.set_resolver(Arc::new(DeliveryClassRules::default()));
        assert_eq!(
            registry.delivery_class(&topic("eph.a")),
            DeliveryClass::Ephemeral
        );
        assert_eq!(
            registry.delivery_class(&topic("eph.b")),
            DeliveryClass::Durable
        );
    }

    #[tokio::test]
    async fn full_durable_queue_drops_the_new_message() {
        let dir = TempDir::new().expect("tempdir");
        let registry = Registry::new(
            1,
            dir.path().to_path_buf(),
            64 * 1024 * 1024,
            None,
            CancellationToken::new(),
            0,
        );
        let (_, mut rx) = durable(registry.subscribe(&topic("d")).await.expect("sub"));
        assert_eq!(publish(&registry, topic("d"), b"first").await, 1);
        assert_eq!(publish(&registry, topic("d"), b"second").await, 0);
        assert_eq!(
            rx.recv().await.expect("message").payload,
            Bytes::from_static(b"first")
        );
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
