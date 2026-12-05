//! The topic registry, per-topic priority fan-out, and write-ahead logging.
//!
//! Each topic has a [`DeliveryClass`]. Durable topics log every message and
//! feed subscribers through bounded per-priority channels (a full channel
//! drops the *new* message for that subscriber, recoverable with `REPLAY`).
//! Ephemeral topics skip the log and feed subscribers through an
//! [`EphemeralQueue`] that drops the *oldest* message when full.
//!
//! Subscriptions made in [`SubscribeMode::Ordered`] (request-scoped
//! `SUBSCRIBE_REQ`, and in-process [`subscribe_with`](crate::BrokerHandle::subscribe_with))
//! to a durable topic instead get one id-ordered queue: when it is full the
//! subscriber is marked as lagging and catches up from the WAL (see
//! `cursor.rs`), so it never loses a message.
//!
//! ## Ordering
//!
//! A topic's publishes are serialised by the topic's state lock, which covers
//! assigning the message id, appending it to the WAL and offering it to every
//! subscriber. Within one topic, ids therefore increase in WAL order and in
//! the order subscribers receive them — what resuming from a message id needs.
//!
//! ## Lifecycle
//!
//! Topics are created on first use (or with [`Registry::create_topic`]).
//! [`Registry::close_topic`] refuses further publishes and ends every
//! subscription; a durable topic keeps its history, and its closed state is
//! persisted as a `CLOSED` marker file in its WAL directory, so it survives a
//! restart. [`Registry::delete_topic`] ends every subscription and removes
//! the topic and its WAL segments. [`Registry::release_topic`] unloads an idle
//! topic (closing its WAL file) without changing anything on disk.

use std::collections::hash_map::DefaultHasher;
use std::collections::VecDeque;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use dashmap::DashMap;
use quicmq_core::{
    ContentType, ErrorCode, Message, MessageId, MessageIdGenerator, Priority, TopicName,
};
use quicmq_wal::{BatchConfig, WalConfig, WalError, WalReader, WalWriter};
use tokio::sync::{mpsc, Mutex, Notify};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::config::MetricLabels;
use crate::delivery::{DeliveryClass, DeliveryClassResolver, DeliveryClassRules};
use crate::error::BrokerError;
use crate::fanout::SharedMessage;
use crate::lifecycle::{SubscriptionEnd, TopicInfo};

/// The default per-priority capacity of an ephemeral subscriber queue.
pub const DEFAULT_EPHEMERAL_QUEUE_CAPACITY: usize = 256;

/// Number of lock stripes serialising topic creation, deletion and release.
const LIFECYCLE_STRIPES: usize = 64;

/// Marker file in a durable topic's WAL directory recording that the topic is
/// closed; its content is the close reason. Not a `.wal` file, so the WAL
/// ignores it.
const CLOSED_MARKER: &str = "CLOSED";

/// File in the WAL root holding the lowest message id the broker may issue
/// after a restart, written when a topic is deleted so the ids of deleted
/// history are never issued again. Topic names cannot start with `.`, so it
/// can never clash with a topic directory.
const ID_FLOOR_FILE: &str = ".id-floor";

/// The longest close reason persisted in a `CLOSED` marker, in bytes.
const MAX_MARKER_REASON: usize = 1024;

/// A unique identifier for one subscriber slot within a topic.
///
/// Scoped to a single broker process and to a single topic. Phase 2 does not
/// persist subscriber identity across reconnects (see the module note in
/// `connection.rs`), so a fresh `SubscriberId` is minted on every SUBSCRIBE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SubscriberId(u64);

impl SubscriberId {
    /// An arbitrary id for unit tests outside this module.
    #[cfg(test)]
    pub(crate) fn for_tests(id: u64) -> Self {
        Self(id)
    }
}

/// How a new subscription is fed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubscribeMode {
    /// Per-priority channels; a full durable channel drops the new message
    /// (the original behaviour, kept for `SUBSCRIBE` and
    /// [`BrokerHandle::subscribe`](crate::BrokerHandle::subscribe)).
    Legacy,
    /// Durable topics: one id-ordered queue whose overflow is caught up from
    /// the WAL. Ephemeral topics: the same drop-oldest queue as `Legacy`.
    Ordered,
}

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
    critical: mpsc::Sender<Arc<SharedMessage>>,
    high: mpsc::Sender<Arc<SharedMessage>>,
    normal: mpsc::Sender<Arc<SharedMessage>>,
    low: mpsc::Sender<Arc<SharedMessage>>,
}

impl PrioritySender {
    /// Sends `message` on the channel matching its priority.
    ///
    /// A full channel is treated as a non-delivery for this subscriber
    /// ([`Enqueued::Dropped`]) rather than blocking the publisher's fan-out to
    /// other subscribers; the client can recover the gap with `REPLAY`.
    fn send(&self, message: Arc<SharedMessage>) -> Enqueued {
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
    /// Not queued, but the subscriber was marked as lagging and will read it
    /// from the WAL (ordered durable subscriptions).
    Deferred,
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
    levels: [VecDeque<Arc<SharedMessage>>; 4],
    closed: bool,
    /// Messages evicted since the consumer last heard of a gap.
    dropped: u64,
}

impl EphemeralQueue {
    fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new(EphemeralState {
                levels: Default::default(),
                closed: false,
                dropped: 0,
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
    fn push(&self, message: Arc<SharedMessage>) -> Enqueued {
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
                state.dropped = state.dropped.saturating_add(1);
            }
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

    /// Pops the highest-priority message — or, when messages were evicted
    /// since the last pop, first reports that gap — or reports empty /
    /// closed.
    fn try_pop(&self) -> Result<Received, bool> {
        let mut state = self.lock();
        if state.dropped > 0 {
            let dropped = std::mem::take(&mut state.dropped);
            return Ok(Received::Gap(dropped));
        }
        for level in state.levels.iter_mut() {
            if let Some(message) = level.pop_front() {
                return Ok(Received::Message(message));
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

    /// Returns the next message or gap, waiting if the queue is empty; `None`
    /// once the queue is closed and drained.
    async fn pop(&self) -> Option<Received> {
        loop {
            match self.try_pop() {
                Ok(received) => return Some(received),
                Err(true) => return None,
                Err(false) => self.notify.notified().await,
            }
        }
    }
}

/// What a subscription's queue yields.
#[derive(Debug)]
pub(crate) enum Received {
    /// The next message.
    Message(Arc<SharedMessage>),
    /// The subscriber fell behind: this many messages of an ephemeral topic
    /// were evicted from its queue here (RT-7: the reader is told, and the
    /// topic never waits for it).
    Gap(u64),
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
    /// An ordered durable subscription: one FIFO queue in id order, and the
    /// flag telling its reader that a message did not fit and must be read
    /// from the WAL.
    Ordered {
        tx: mpsc::Sender<Arc<SharedMessage>>,
        lagged: Arc<AtomicBool>,
    },
    Ephemeral(EphemeralSender),
}

impl SubscriberSender {
    fn send(&self, message: Arc<SharedMessage>) -> Enqueued {
        use tokio::sync::mpsc::error::TrySendError;

        match self {
            SubscriberSender::Durable(sender) => sender.send(message),
            SubscriberSender::Ordered { tx, lagged } => match tx.try_send(message) {
                Ok(()) => Enqueued::Queued,
                Err(TrySendError::Full(_)) => {
                    lagged.store(true, Ordering::Release);
                    Enqueued::Deferred
                }
                Err(TrySendError::Closed(_)) => Enqueued::Closed,
            },
            SubscriberSender::Ephemeral(sender) => sender.0.push(message),
        }
    }
}

/// The receiving side of one subscription, whatever the topic's class.
pub(crate) enum SubscriberReceiver {
    /// A durable topic's four priority channels.
    Durable(PriorityReceiver),
    /// An ordered durable subscription's id-ordered queue.
    Ordered(mpsc::Receiver<Arc<SharedMessage>>),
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
    /// Normal, Low; FIFO within a level) — or, for an ordered subscription, in
    /// id order — waiting if none is queued. On an ephemeral topic a
    /// [`Received::Gap`] comes first where the subscriber lost messages.
    /// Returns `None` once the subscription has ended and everything queued
    /// has been drained. Cancel-safe.
    pub(crate) async fn next(&mut self) -> Option<Received> {
        match self {
            SubscriberReceiver::Durable(receiver) => receiver.recv().await.map(Received::Message),
            SubscriberReceiver::Ordered(receiver) => receiver.recv().await.map(Received::Message),
            SubscriberReceiver::Ephemeral(receiver) => receiver.0.pop().await,
        }
    }

    /// Like [`next`](Self::next), skipping gaps.
    #[cfg(test)]
    pub(crate) async fn recv(&mut self) -> Option<Arc<SharedMessage>> {
        loop {
            match self.next().await? {
                Received::Message(message) => return Some(message),
                Received::Gap(_) => {}
            }
        }
    }
}

/// The receiving half of a subscriber's four priority channels.
///
/// Drained by [`PriorityReceiver::recv`] in strict priority order: Critical
/// first, then High, Normal, Low.
pub struct PriorityReceiver {
    /// Critical-priority deliveries. Drained before all others.
    pub critical: mpsc::Receiver<Arc<SharedMessage>>,
    /// High-priority deliveries.
    pub high: mpsc::Receiver<Arc<SharedMessage>>,
    /// Normal-priority deliveries (the default).
    pub normal: mpsc::Receiver<Arc<SharedMessage>>,
    /// Low-priority deliveries. Drained last.
    pub low: mpsc::Receiver<Arc<SharedMessage>>,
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
    pub async fn recv(&mut self) -> Option<Arc<SharedMessage>> {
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
    Message(Arc<SharedMessage>),
    /// No channel had a message ready, but at least one is still open.
    Empty,
    /// Every channel is closed and drained: the subscriber is gone.
    AllClosed,
}

/// Per-subscriber state held inside a [`Topic`].
///
/// Bundles the subscriber's queue with the highest message id it has
/// acknowledged, and the slot where the broker records why it ended the
/// subscription (set before the slot is removed, so the reader sees it once
/// its queue closes).
struct SubscriberSlot {
    sender: SubscriberSender,
    last_acked: Option<MessageId>,
    end: Arc<OnceLock<SubscriptionEnd>>,
}

/// One topic's per-subscriber queues, write-ahead log, and ack state.
///
/// - `class` is fixed when the topic is created.
/// - `subscribers` holds one [`SubscriberSlot`] per active subscriber, keyed by
///   [`SubscriberId`]. A [`DashMap`] gives sharded locking so acks for one
///   subscriber do not contend with another. Slots are inserted only while
///   `state` is locked, so a closed topic never gains a subscriber.
/// - `state` serialises publishes (see the module docs) and holds the WAL
///   writer (`None` for ephemeral and closed topics) and the closed state.
struct Topic {
    class: DeliveryClass,
    subscribers: DashMap<SubscriberId, SubscriberSlot>,
    state: Mutex<TopicState>,
}

#[derive(Default)]
struct TopicState {
    wal: Option<WalWriter>,
    /// Set once the topic is closed (or deleted).
    end: Option<SubscriptionEnd>,
    /// Set when the registry dropped this entry from its map
    /// ([`Registry::release_topic`]); a caller still holding it retries with
    /// a fresh lookup.
    released: bool,
}

/// A live subscription handle returned by [`Registry::subscribe`].
pub(crate) struct Subscription {
    /// Identifies this subscriber's slot for later `ACK` updates and teardown.
    pub id: SubscriberId,
    /// The topic's delivery class.
    pub class: DeliveryClass,
    /// The queue this subscriber drains.
    pub receiver: SubscriberReceiver,
    /// Why the broker ended the subscription, once it has.
    pub end: Arc<OnceLock<SubscriptionEnd>>,
    /// For ordered durable subscriptions: set when a message did not fit.
    pub lagged: Option<Arc<AtomicBool>>,
    /// The highest id issued before this subscription started (`None` if the
    /// broker has issued none): every live message it receives is newer.
    pub start_after: Option<MessageId>,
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
    /// Serialise creating, deleting and releasing a topic (striped by name),
    /// so a topic being deleted is never re-created over its WAL directory
    /// while that directory is being removed.
    lifecycle: Vec<Mutex<()>>,
    /// Which labels the broker's metrics carry.
    metric_labels: MetricLabels,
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
            lifecycle: (0..LIFECYCLE_STRIPES).map(|_| Mutex::new(())).collect(),
            metric_labels: MetricLabels::default(),
        }
    }

    /// Sets which labels the broker's metrics carry.
    pub fn with_metric_labels(mut self, labels: MetricLabels) -> Self {
        self.metric_labels = labels;
        self
    }

    /// Which labels the broker's metrics carry.
    pub(crate) fn metric_labels(&self) -> &MetricLabels {
        &self.metric_labels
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
        match self.loaded(topic) {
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

    /// The topic if it is loaded. The map guard is released before returning.
    fn loaded(&self, topic: &TopicName) -> Option<Arc<Topic>> {
        self.topics
            .get(topic)
            .map(|entry| Arc::clone(entry.value()))
    }

    /// The lifecycle lock stripe for `topic`.
    fn stripe(&self, topic: &TopicName) -> &Mutex<()> {
        let mut hasher = DefaultHasher::new();
        topic.hash(&mut hasher);
        // `lifecycle` always has LIFECYCLE_STRIPES entries.
        let index = (hasher.finish() % LIFECYCLE_STRIPES as u64) as usize;
        &self.lifecycle[index]
    }

    /// Scans every existing topic WAL under `wal_dir` and returns the message id
    /// the broker should assign next: one past the global highest persisted id,
    /// or `0` if no WAL exists yet — but never below the floor recorded when a
    /// topic was deleted, so ids of deleted history are not issued again.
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
        let from_wal = highest.map_or(0, |id| id.as_u64().saturating_add(1));
        Ok(from_wal.max(read_id_floor(wal_dir).await))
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

    /// Returns the existing topic or loads (or creates) and inserts it.
    ///
    /// Loading a durable topic opens its WAL writer — unless its directory
    /// holds a `CLOSED` marker, in which case it is loaded closed — so this is
    /// async and returns a [`BrokerError`] on WAL setup failure.
    async fn topic(&self, topic: &TopicName) -> Result<Arc<Topic>, BrokerError> {
        if let Some(existing) = self.loaded(topic) {
            return Ok(existing);
        }
        let _lifecycle = self.stripe(topic).lock().await;
        if let Some(existing) = self.loaded(topic) {
            return Ok(existing);
        }

        // Ephemeral topics never touch the disk.
        let class = self.resolve(topic);
        let state = match class {
            DeliveryClass::Durable => match read_closed_marker(&self.topic_wal_dir(topic)).await? {
                Some(reason) => TopicState {
                    end: Some(SubscriptionEnd::new(ErrorCode::TopicClosed, reason)),
                    ..TopicState::default()
                },
                None => TopicState {
                    wal: Some(self.open_wal(topic).await?),
                    ..TopicState::default()
                },
            },
            DeliveryClass::Ephemeral => TopicState::default(),
        };
        let new_topic = Arc::new(Topic {
            class,
            subscribers: DashMap::new(),
            state: Mutex::new(state),
        });
        self.topics.insert(topic.clone(), Arc::clone(&new_topic));
        Ok(new_topic)
    }

    /// Subscribes to `topic`, creating it if it does not yet exist.
    ///
    /// Returns a [`Subscription`] whose receiver yields every message
    /// published to the topic from this point forward, plus a
    /// [`SubscriberId`] for `ACK` tracking and teardown. On a closed topic the
    /// subscription has already ended: its receiver yields nothing and its
    /// `end` is set.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] if the topic's WAL writer cannot be opened.
    pub(crate) async fn subscribe(
        &self,
        topic: &TopicName,
        mode: SubscribeMode,
    ) -> Result<Subscription, BrokerError> {
        loop {
            let entry = self.topic(topic).await?;
            let state = entry.state.lock().await;
            if state.released {
                continue;
            }
            let id = SubscriberId(self.next_subscriber_id.fetch_add(1, Ordering::Relaxed));
            let (sender, receiver, lagged) = self.channels(entry.class, mode);
            let end = Arc::new(OnceLock::new());
            // Under the topic lock no publish is in progress: every message of
            // this topic so far has an id below `peek_next`, every later one
            // an id at or above it.
            let start_after = self
                .id_generator
                .peek_next()
                .0
                .checked_sub(1)
                .map(MessageId);
            match &state.end {
                Some(closed) => {
                    // Dropping the sender ends the receiver at once.
                    let _ = end.set(closed.clone());
                    drop(sender);
                }
                None => {
                    entry.subscribers.insert(
                        id,
                        SubscriberSlot {
                            sender,
                            last_acked: None,
                            end: Arc::clone(&end),
                        },
                    );
                }
            }
            return Ok(Subscription {
                id,
                class: entry.class,
                receiver,
                end,
                lagged,
                start_after,
            });
        }
    }

    /// Builds one subscriber's queue for a topic of `class`.
    fn channels(
        &self,
        class: DeliveryClass,
        mode: SubscribeMode,
    ) -> (
        SubscriberSender,
        SubscriberReceiver,
        Option<Arc<AtomicBool>>,
    ) {
        // `mpsc::channel` rejects a zero capacity; treat 0 as 1.
        let cap = self.priority_channel_capacity.max(1);
        match (class, mode) {
            (DeliveryClass::Durable, SubscribeMode::Legacy) => {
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
                    None,
                )
            }
            (DeliveryClass::Durable, SubscribeMode::Ordered) => {
                let (tx, rx) = mpsc::channel(cap);
                let lagged = Arc::new(AtomicBool::new(false));
                (
                    SubscriberSender::Ordered {
                        tx,
                        lagged: Arc::clone(&lagged),
                    },
                    SubscriberReceiver::Ordered(rx),
                    Some(lagged),
                )
            }
            (DeliveryClass::Ephemeral, _) => {
                let queue = EphemeralQueue::new(self.ephemeral_capacity);
                (
                    SubscriberSender::Ephemeral(EphemeralSender(Arc::clone(&queue))),
                    SubscriberReceiver::Ephemeral(EphemeralReceiver(queue)),
                    None,
                )
            }
        }
    }

    /// Removes a subscriber's slot from `topic`.
    ///
    /// Called when a subscription is torn down (client unsubscribe or
    /// disconnect). Dropping the slot drops its senders, which closes the
    /// subscriber's receivers. A no-op if the topic or slot is already gone.
    pub fn unsubscribe(&self, topic: &TopicName, subscriber: SubscriberId) {
        if let Some(topic) = self.loaded(topic) {
            topic.subscribers.remove(&subscriber);
        }
    }

    /// Ends one subscription with `end`: its reader receives what is already
    /// queued, then sees the end. Returns `false` if the topic or slot is
    /// already gone.
    pub(crate) fn end_subscriber(
        &self,
        topic: &TopicName,
        subscriber: SubscriberId,
        end: SubscriptionEnd,
    ) -> bool {
        let Some(topic) = self.loaded(topic) else {
            return false;
        };
        match topic.subscribers.remove(&subscriber) {
            Some((_, slot)) => {
                let _ = slot.end.set(end);
                true
            }
            None => false,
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
    /// [`BrokerError::TopicClosed`] if the topic is closed (or was deleted
    /// while this publish was waiting for it); [`BrokerError`] if the WAL
    /// append or flush fails.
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
        loop {
            let topic_entry = self.topic(&topic).await?;
            // The lock covers id assignment, the WAL append and the fan-out,
            // which keeps the topic's ids in WAL and delivery order.
            let state = topic_entry.state.lock().await;
            if state.released {
                continue;
            }
            if let Some(end) = &state.end {
                return Err(BrokerError::TopicClosed {
                    topic: topic.to_string(),
                    reason: end.reason().to_string(),
                });
            }
            let id = self.id_generator.next_id();
            // The id is only known after generation; record it on the span now.
            tracing::Span::current().record("msg_id", id.as_u64());
            let topic_name = topic.clone();
            let message = SharedMessage::new(Message::new(
                id,
                topic,
                content_type,
                priority,
                payload,
                now_unix_millis(),
            ));

            // Durability first: append and flush before any subscriber sees it.
            // Critical messages fsync immediately; others go through the batch
            // buffer (when batching is enabled). The flush resolves the batched
            // append.
            if let Some(wal) = &state.wal {
                wal.append(message.message()).await?;
                wal.flush().await?;
            }

            // Fan out: route to each subscriber's queue. Never waits: a full
            // legacy durable queue drops this message for that subscriber, an
            // ordered one defers it to a WAL catch-up, a full ephemeral queue
            // drops its oldest message instead.
            let mut delivered = 0usize;
            let mut dropped = 0u64;
            for slot in topic_entry.subscribers.iter() {
                match slot.sender.send(Arc::clone(&message)) {
                    Enqueued::Queued | Enqueued::Deferred => delivered += 1,
                    Enqueued::QueuedEvictingOldest => {
                        delivered += 1;
                        dropped += 1;
                    }
                    Enqueued::Dropped => dropped += 1,
                    Enqueued::Closed => {}
                }
            }
            drop(state);
            if dropped > 0 {
                crate::metrics::messages_dropped(
                    &self.metric_labels,
                    topic_name.as_str(),
                    topic_entry.class,
                    dropped,
                );
            }

            crate::metrics::message_published(&self.metric_labels, topic_name.as_str());
            crate::metrics::observe_publish_duration(
                &self.metric_labels,
                topic_name.as_str(),
                started,
            );
            return Ok((id, delivered));
        }
    }

    /// Records that `subscriber` on `topic` has acknowledged up to `msg_id`.
    ///
    /// A no-op if the topic or subscriber slot no longer exists (for example
    /// after disconnect). `last_acked` only ever moves forward.
    pub fn ack(&self, topic: &TopicName, subscriber: SubscriberId, msg_id: MessageId) {
        if let Some(topic) = self.loaded(topic) {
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

    /// Creates `topic` if it does not exist yet (or loads it from disk), with
    /// the class the resolver assigns, and returns its state.
    ///
    /// # Errors
    ///
    /// [`BrokerError::Wal`] if a durable topic's log cannot be opened.
    pub async fn create_topic(&self, topic: &TopicName) -> Result<TopicInfo, BrokerError> {
        let entry = self.topic(topic).await?;
        Ok(info(&entry).await)
    }

    /// Returns the state of `topic` if the registry holds it in memory.
    pub async fn topic_info(&self, topic: &TopicName) -> Option<TopicInfo> {
        let entry = self.loaded(topic)?;
        Some(info(&entry).await)
    }

    /// Closes `topic`: later publishes are refused with
    /// [`BrokerError::TopicClosed`], and every subscription ends with
    /// [`ErrorCode::TopicClosed`] and `reason` once it has delivered what was
    /// already queued. A durable topic keeps its history (it can still be
    /// subscribed to with a resume point, after which the subscription ends)
    /// and stays closed across restarts. Closing a topic the registry has not
    /// seen creates it closed. Idempotent: the first reason is kept.
    ///
    /// # Errors
    ///
    /// [`BrokerError::Wal`] if the closed marker cannot be written.
    pub async fn close_topic(&self, topic: &TopicName, reason: &str) -> Result<(), BrokerError> {
        let end = SubscriptionEnd::new(ErrorCode::TopicClosed, reason);
        let _lifecycle = self.stripe(topic).lock().await;
        let Some(entry) = self.loaded(topic) else {
            // Not loaded: record it as closed without opening a WAL writer.
            let class = self.resolve(topic);
            let dir = self.topic_wal_dir(topic);
            let end = match class {
                DeliveryClass::Durable => match read_closed_marker(&dir).await? {
                    Some(existing) => SubscriptionEnd::new(ErrorCode::TopicClosed, existing),
                    None => {
                        write_closed_marker(&dir, reason).await?;
                        end
                    }
                },
                DeliveryClass::Ephemeral => end,
            };
            self.topics.insert(
                topic.clone(),
                Arc::new(Topic {
                    class,
                    subscribers: DashMap::new(),
                    state: Mutex::new(TopicState {
                        end: Some(end),
                        ..TopicState::default()
                    }),
                }),
            );
            return Ok(());
        };

        let mut state = entry.state.lock().await;
        if state.end.is_some() {
            return Ok(());
        }
        if entry.class == DeliveryClass::Durable {
            write_closed_marker(&self.topic_wal_dir(topic), reason).await?;
        }
        state.end = Some(end.clone());
        // Every append completed under this lock, so nothing is pending.
        state.wal = None;
        // No slot is inserted once `end` is set (inserts hold the lock), so
        // ending the current ones after unlocking misses no one.
        drop(state);
        end_all(&entry, &end);
        Ok(())
    }

    /// Deletes `topic`: every subscription ends with
    /// [`ErrorCode::TopicDeleted`], the topic is dropped from memory and its
    /// WAL directory (segments and markers) is removed. The name can be used
    /// again afterwards, as a new, empty topic. Returns `false` if there was
    /// nothing to delete, in memory or on disk.
    ///
    /// Message ids of deleted history are never issued again, even after a
    /// restart (the WAL root records a floor for the id sequence).
    ///
    /// # Errors
    ///
    /// [`BrokerError::Wal`] if the directory or the id floor cannot be written.
    pub async fn delete_topic(&self, topic: &TopicName) -> Result<bool, BrokerError> {
        let _lifecycle = self.stripe(topic).lock().await;
        let mut existed = false;
        if let Some((_, entry)) = self.topics.remove(topic) {
            existed = true;
            let end = SubscriptionEnd::new(ErrorCode::TopicDeleted, "topic deleted");
            let mut state = entry.state.lock().await;
            // A publisher still holding this entry sees it closed.
            state.end = Some(end.clone());
            state.wal = None;
            drop(state);
            end_all(&entry, &end);
        }
        let dir = self.topic_wal_dir(topic);
        if dir_exists(&dir).await {
            self.write_id_floor().await?;
            match tokio::fs::remove_dir_all(&dir).await {
                Ok(()) => existed = true,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(WalError::from(e).into()),
            }
        }
        Ok(existed)
    }

    /// Unloads `topic` if it has no subscribers: drops its in-memory state and
    /// closes its WAL file, changing nothing on disk. The next use loads it
    /// again (closed, if it was closed). Returns `false` if the topic is not
    /// loaded, still has subscribers, or is a closed ephemeral topic (whose
    /// closed state exists only in memory).
    pub async fn release_topic(&self, topic: &TopicName) -> bool {
        let _lifecycle = self.stripe(topic).lock().await;
        let Some(entry) = self.loaded(topic) else {
            return false;
        };
        let mut state = entry.state.lock().await;
        if !entry.subscribers.is_empty()
            || (state.end.is_some() && entry.class == DeliveryClass::Ephemeral)
        {
            return false;
        }
        state.released = true;
        state.wal = None;
        self.topics.remove(topic);
        true
    }

    /// Records the next id to issue as the floor for the id sequence after a
    /// restart (written before a topic's history is deleted).
    async fn write_id_floor(&self) -> Result<(), BrokerError> {
        let next = self.id_generator.peek_next().as_u64();
        let tmp = self.wal_dir.join(format!("{ID_FLOOR_FILE}.tmp"));
        let path = self.wal_dir.join(ID_FLOOR_FILE);
        tokio::fs::create_dir_all(&self.wal_dir)
            .await
            .map_err(WalError::from)?;
        tokio::fs::write(&tmp, next.to_string())
            .await
            .map_err(WalError::from)?;
        tokio::fs::rename(&tmp, &path)
            .await
            .map_err(WalError::from)?;
        Ok(())
    }
}

/// Ends every subscription of `topic` with `end`.
fn end_all(topic: &Topic, end: &SubscriptionEnd) {
    let ids: Vec<SubscriberId> = topic.subscribers.iter().map(|slot| *slot.key()).collect();
    for id in ids {
        if let Some((_, slot)) = topic.subscribers.remove(&id) {
            // Set before the slot (and its sender) is dropped, so the reader
            // sees the reason as soon as its queue closes.
            let _ = slot.end.set(end.clone());
        }
    }
}

/// A [`TopicInfo`] snapshot of `topic`.
async fn info(topic: &Topic) -> TopicInfo {
    let state = topic.state.lock().await;
    TopicInfo {
        class: topic.class,
        closed: state.end.as_ref().map(|end| end.reason().to_string()),
        subscribers: topic.subscribers.len(),
    }
}

/// Reads the close reason from `dir`'s `CLOSED` marker, if there is one.
async fn read_closed_marker(dir: &Path) -> Result<Option<String>, BrokerError> {
    match tokio::fs::read(dir.join(CLOSED_MARKER)).await {
        Ok(bytes) => Ok(Some(String::from_utf8_lossy(&bytes).into_owned())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(WalError::from(e).into()),
    }
}

/// Writes `dir`'s `CLOSED` marker, creating the directory if needed.
async fn write_closed_marker(dir: &Path, reason: &str) -> Result<(), BrokerError> {
    let mut end = reason.len().min(MAX_MARKER_REASON);
    while end > 0 && !reason.is_char_boundary(end) {
        end -= 1;
    }
    tokio::fs::create_dir_all(dir)
        .await
        .map_err(WalError::from)?;
    tokio::fs::write(dir.join(CLOSED_MARKER), &reason.as_bytes()[..end])
        .await
        .map_err(WalError::from)?;
    Ok(())
}

/// Reads the id floor in `wal_dir`; `0` when there is none. An unreadable
/// floor is logged and ignored.
async fn read_id_floor(wal_dir: &Path) -> u64 {
    match tokio::fs::read_to_string(wal_dir.join(ID_FLOOR_FILE)).await {
        Ok(text) => match text.trim().parse::<u64>() {
            Ok(floor) => floor,
            Err(e) => {
                warn!(error = %e, "ignoring unreadable message id floor");
                0
            }
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => {
            warn!(error = %e, "ignoring unreadable message id floor");
            0
        }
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
            SubscriberReceiver::Ordered(_) | SubscriberReceiver::Ephemeral(_) => {
                panic!("expected a durable subscription")
            }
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
        let (_, mut rx) = durable(
            registry
                .subscribe(&topic("orders"), SubscribeMode::Legacy)
                .await
                .expect("sub"),
        );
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
        let (_, mut a) = durable(
            registry
                .subscribe(&topic("a"), SubscribeMode::Legacy)
                .await
                .expect("sub a"),
        );
        let (_, mut b) = durable(
            registry
                .subscribe(&topic("b"), SubscribeMode::Legacy)
                .await
                .expect("sub b"),
        );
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
        let (_, mut rx) = durable(
            registry
                .subscribe(&topic("t"), SubscribeMode::Legacy)
                .await
                .expect("sub"),
        );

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
        let (_, mut rx) = durable(
            registry
                .subscribe(&topic("t"), SubscribeMode::Legacy)
                .await
                .expect("sub"),
        );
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
        let sub = registry
            .subscribe(&topic("orders"), SubscribeMode::Legacy)
            .await
            .expect("sub");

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
        let mut sub = registry
            .subscribe(&topic("eph.a"), SubscribeMode::Legacy)
            .await
            .expect("sub");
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
        let mut sub = registry
            .subscribe(&topic("eph.a"), SubscribeMode::Legacy)
            .await
            .expect("sub");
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
    async fn ephemeral_queue_reports_each_gap_before_the_next_message() {
        let dir = TempDir::new().expect("tempdir");
        let registry = ephemeral_registry(&dir, 4);
        let mut sub = registry
            .subscribe(&topic("eph.a"), SubscribeMode::Ordered)
            .await
            .expect("sub");
        for i in 0..10u8 {
            publish_with(&registry, "eph.a", Priority::Normal, vec![i]).await;
        }
        assert!(matches!(sub.receiver.next().await, Some(Received::Gap(6))));
        for expected in 6..10u8 {
            match sub.receiver.next().await {
                Some(Received::Message(m)) => assert_eq!(m.payload[0], expected),
                other => panic!("expected message {expected}, got {other:?}"),
            }
        }
        // A later overflow is a new gap, counted from zero.
        for i in 10..15u8 {
            publish_with(&registry, "eph.a", Priority::Normal, vec![i]).await;
        }
        assert!(matches!(sub.receiver.next().await, Some(Received::Gap(1))));
        match sub.receiver.next().await {
            Some(Received::Message(m)) => assert_eq!(m.payload[0], 11),
            other => panic!("expected message 11, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn durable_queues_never_report_gaps() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let mut sub = registry
            .subscribe(&topic("d"), SubscribeMode::Ordered)
            .await
            .expect("sub");
        publish(&registry, topic("d"), b"x").await;
        assert!(matches!(
            sub.receiver.next().await,
            Some(Received::Message(_))
        ));
    }

    #[tokio::test]
    async fn ephemeral_queue_bounds_each_priority_separately_and_drains_highest_first() {
        let dir = TempDir::new().expect("tempdir");
        let registry = ephemeral_registry(&dir, 2);
        let mut sub = registry
            .subscribe(&topic("eph.a"), SubscribeMode::Legacy)
            .await
            .expect("sub");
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
        let _stalled = registry
            .subscribe(&topic("eph.a"), SubscribeMode::Legacy)
            .await
            .expect("sub");
        let mut live = registry
            .subscribe(&topic("eph.a"), SubscribeMode::Legacy)
            .await
            .expect("sub");
        for i in 0..100u8 {
            publish_with(&registry, "eph.a", Priority::Normal, vec![i]).await;
            assert_eq!(live.receiver.recv().await.expect("message").payload[0], i);
        }
    }

    #[tokio::test]
    async fn dropped_ephemeral_receiver_is_not_counted_as_delivered() {
        let dir = TempDir::new().expect("tempdir");
        let registry = ephemeral_registry(&dir, 2);
        let sub = registry
            .subscribe(&topic("eph.a"), SubscribeMode::Legacy)
            .await
            .expect("sub");
        drop(sub);
        assert_eq!(publish(&registry, topic("eph.a"), b"x").await, 0);
    }

    #[tokio::test]
    async fn unsubscribe_ends_an_ephemeral_subscription_after_draining() {
        let dir = TempDir::new().expect("tempdir");
        let registry = ephemeral_registry(&dir, 4);
        let mut sub = registry
            .subscribe(&topic("eph.a"), SubscribeMode::Legacy)
            .await
            .expect("sub");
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
        let _sub = registry
            .subscribe(&topic("eph.a"), SubscribeMode::Legacy)
            .await
            .expect("sub");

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
        let (_, mut rx) = durable(
            registry
                .subscribe(&topic("d"), SubscribeMode::Legacy)
                .await
                .expect("sub"),
        );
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
        let sub = registry
            .subscribe(&topic("orders"), SubscribeMode::Legacy)
            .await
            .expect("sub");
        registry.unsubscribe(&topic("orders"), sub.id);
        let delivered = publish(&registry, topic("orders"), b"x").await;
        assert_eq!(delivered, 0);
    }

    #[tokio::test]
    async fn concurrent_publishes_to_one_topic_keep_ids_in_delivery_order() {
        let dir = TempDir::new().expect("tempdir");
        // Room for all 40 messages, so none is deferred to a WAL catch-up.
        let registry = Arc::new(Registry::new(
            64,
            dir.path().to_path_buf(),
            64 * 1024 * 1024,
            None,
            CancellationToken::new(),
            0,
        ));
        let mut sub = registry
            .subscribe(&topic("t"), SubscribeMode::Ordered)
            .await
            .expect("sub");
        let mut tasks = Vec::new();
        for i in 0..8u8 {
            let registry = Arc::clone(&registry);
            tasks.push(tokio::spawn(async move {
                for _ in 0..5 {
                    publish_with(&registry, "t", Priority::Normal, vec![i]).await;
                }
            }));
        }
        for task in tasks {
            task.await.expect("publisher");
        }
        let mut last = None;
        for _ in 0..40 {
            let id = sub.receiver.recv().await.expect("message").id;
            assert!(last.is_none_or(|l| id > l), "{id:?} after {last:?}");
            last = Some(id);
        }
        // The WAL holds the same order.
        let reader = registry
            .open_replay_reader(&topic("t"))
            .await
            .expect("reader")
            .expect("wal exists");
        use futures::StreamExt;
        let ids: Vec<u64> = reader
            .into_stream(MessageId(0))
            .map(|m| m.expect("entry").id.as_u64())
            .collect()
            .await;
        assert!(ids.windows(2).all(|w| w[0] < w[1]), "{ids:?}");
    }

    #[tokio::test]
    async fn ordered_subscription_defers_overflow_and_flags_lag() {
        let dir = TempDir::new().expect("tempdir");
        let registry = Registry::new(
            2,
            dir.path().to_path_buf(),
            64 * 1024 * 1024,
            None,
            CancellationToken::new(),
            0,
        );
        let sub = registry
            .subscribe(&topic("d"), SubscribeMode::Ordered)
            .await
            .expect("sub");
        let lagged = sub.lagged.clone().expect("ordered durable has a lag flag");
        assert_eq!(sub.start_after, None, "nothing issued yet");
        for _ in 0..2 {
            assert_eq!(publish(&registry, topic("d"), b"fits").await, 1);
        }
        assert!(!lagged.load(Ordering::Acquire));
        // Counted as delivered: the reader will get it from the WAL.
        assert_eq!(publish(&registry, topic("d"), b"overflow").await, 1);
        assert!(lagged.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn start_after_is_the_last_id_issued_before_the_subscription() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        publish(&registry, topic("other"), b"a").await;
        publish(&registry, topic("other"), b"b").await;
        let sub = registry
            .subscribe(&topic("t"), SubscribeMode::Ordered)
            .await
            .expect("sub");
        assert_eq!(sub.start_after, Some(MessageId(1)));
    }

    #[tokio::test]
    async fn closing_a_topic_refuses_publishes_and_ends_subscribers_after_queued_messages() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let mut sub = registry
            .subscribe(&topic("m"), SubscribeMode::Ordered)
            .await
            .expect("sub");
        publish(&registry, topic("m"), b"last words").await;
        registry
            .close_topic(&topic("m"), "match over")
            .await
            .expect("close");

        assert_eq!(
            sub.receiver.recv().await.expect("queued message").payload,
            Bytes::from_static(b"last words")
        );
        assert!(sub.receiver.recv().await.is_none(), "then the end");
        let end = sub.end.get().expect("end reason recorded");
        assert_eq!(end.code(), ErrorCode::TopicClosed);
        assert_eq!(end.reason(), "match over");

        let refused = registry
            .publish(
                topic("m"),
                ContentType::Raw,
                Priority::Normal,
                Bytes::from_static(b"late"),
            )
            .await;
        assert!(
            matches!(refused, Err(BrokerError::TopicClosed { .. })),
            "{refused:?}"
        );

        // Idempotent; the first reason stays.
        registry
            .close_topic(&topic("m"), "again")
            .await
            .expect("close");
        let info = registry.topic_info(&topic("m")).await.expect("loaded");
        assert_eq!(info.closed.as_deref(), Some("match over"));
        assert_eq!(info.subscribers, 0);
    }

    #[tokio::test]
    async fn subscribing_to_a_closed_topic_ends_at_once() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        registry
            .close_topic(&topic("m"), "done")
            .await
            .expect("close");
        let mut sub = registry
            .subscribe(&topic("m"), SubscribeMode::Ordered)
            .await
            .expect("sub");
        assert!(sub.receiver.recv().await.is_none());
        assert_eq!(
            sub.end.get().map(SubscriptionEnd::code),
            Some(ErrorCode::TopicClosed)
        );
    }

    #[tokio::test]
    async fn a_closed_durable_topic_stays_closed_after_a_restart_and_keeps_its_history() {
        let dir = TempDir::new().expect("tempdir");
        {
            let registry = registry(&dir);
            publish(&registry, topic("m"), b"kept").await;
            registry
                .close_topic(&topic("m"), "final")
                .await
                .expect("close");
        }
        assert!(dir.path().join("m").join(CLOSED_MARKER).exists());

        let start = Registry::next_id_from_wal(dir.path()).await.expect("scan");
        assert_eq!(start, 1);
        let registry = Registry::new(
            16,
            dir.path().to_path_buf(),
            64 * 1024 * 1024,
            None,
            CancellationToken::new(),
            start,
        );
        let refused = registry
            .publish(topic("m"), ContentType::Raw, Priority::Normal, Bytes::new())
            .await;
        assert!(
            matches!(refused, Err(BrokerError::TopicClosed { ref reason, .. }) if reason == "final")
        );
        let reader = registry
            .open_replay_reader(&topic("m"))
            .await
            .expect("reader")
            .expect("history kept");
        use futures::StreamExt;
        let kept: Vec<Bytes> = reader
            .into_stream(MessageId(0))
            .map(|m| m.expect("entry").payload)
            .collect()
            .await;
        assert_eq!(kept, vec![Bytes::from_static(b"kept")]);
    }

    #[tokio::test]
    async fn closing_an_unseen_durable_topic_opens_no_wal_writer() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        registry
            .close_topic(&topic("fresh"), "never used")
            .await
            .expect("close");
        let entries: Vec<_> = std::fs::read_dir(dir.path().join("fresh"))
            .expect("dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec![CLOSED_MARKER.to_string()]);
    }

    #[tokio::test]
    async fn deleting_a_topic_ends_subscribers_and_removes_its_wal() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let mut sub = registry
            .subscribe(&topic("m"), SubscribeMode::Legacy)
            .await
            .expect("sub");
        publish(&registry, topic("m"), b"x").await;
        assert!(dir.path().join("m").exists());

        assert!(registry.delete_topic(&topic("m")).await.expect("delete"));
        assert!(!dir.path().join("m").exists(), "WAL directory removed");
        assert!(registry.topic_info(&topic("m")).await.is_none());
        // The queued message, then the end.
        assert!(sub.receiver.recv().await.is_some());
        assert!(sub.receiver.recv().await.is_none());
        assert_eq!(
            sub.end.get().map(SubscriptionEnd::code),
            Some(ErrorCode::TopicDeleted)
        );

        // Deleting again finds nothing; the name is free for a new topic.
        assert!(!registry.delete_topic(&topic("m")).await.expect("delete"));
        assert_eq!(publish(&registry, topic("m"), b"new").await, 0);
        assert!(dir.path().join("m").exists());
    }

    #[tokio::test]
    async fn ids_of_deleted_history_are_not_reissued_after_a_restart() {
        let dir = TempDir::new().expect("tempdir");
        {
            let registry = registry(&dir);
            for _ in 0..5 {
                publish(&registry, topic("gone"), b"x").await;
            }
            registry.delete_topic(&topic("gone")).await.expect("delete");
        }
        // Only the floor remembers ids 0..=4.
        assert_eq!(
            Registry::next_id_from_wal(dir.path()).await.expect("scan"),
            5
        );
    }

    #[tokio::test]
    async fn deleting_an_ephemeral_topic_forgets_it() {
        let dir = TempDir::new().expect("tempdir");
        let registry = ephemeral_registry(&dir, 4);
        registry
            .close_topic(&topic("eph.a"), "closed")
            .await
            .expect("close");
        assert!(registry
            .delete_topic(&topic("eph.a"))
            .await
            .expect("delete"));
        assert_eq!(publish(&registry, topic("eph.a"), b"open again").await, 0);
        assert!(
            !dir.path().join(ID_FLOOR_FILE).exists(),
            "no history, no floor"
        );
    }

    #[tokio::test]
    async fn releasing_an_idle_topic_unloads_it_and_the_next_use_reloads_it() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let sub = registry
            .subscribe(&topic("inbox"), SubscribeMode::Legacy)
            .await
            .expect("sub");
        publish(&registry, topic("inbox"), b"a").await;
        assert!(
            !registry.release_topic(&topic("inbox")).await,
            "has a subscriber"
        );
        registry.unsubscribe(&topic("inbox"), sub.id);
        assert!(registry.release_topic(&topic("inbox")).await);
        assert!(registry.topic_info(&topic("inbox")).await.is_none());
        assert!(!registry.release_topic(&topic("inbox")).await, "not loaded");

        // Reloaded on use, continuing the same WAL.
        publish(&registry, topic("inbox"), b"b").await;
        let reader = registry
            .open_replay_reader(&topic("inbox"))
            .await
            .expect("reader")
            .expect("wal");
        use futures::StreamExt;
        assert_eq!(reader.into_stream(MessageId(0)).count().await, 2);

        // A closed ephemeral topic is not released: it would reopen.
        let eph = ephemeral_registry(&dir, 4);
        eph.close_topic(&topic("eph.x"), "closed")
            .await
            .expect("close");
        assert!(!eph.release_topic(&topic("eph.x")).await);
    }

    #[tokio::test]
    async fn create_topic_reports_class_and_state() {
        let dir = TempDir::new().expect("tempdir");
        let registry = ephemeral_registry(&dir, 4);
        let info = registry
            .create_topic(&topic("eph.a"))
            .await
            .expect("create");
        assert_eq!(info.class, DeliveryClass::Ephemeral);
        assert_eq!(info.closed, None);
        let info = registry.create_topic(&topic("d")).await.expect("create");
        assert_eq!(info.class, DeliveryClass::Durable);
        assert!(
            dir.path().join("d").exists(),
            "durable topic opened its WAL"
        );
    }

    #[tokio::test]
    async fn ending_one_subscriber_leaves_the_others() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir);
        let mut gone = registry
            .subscribe(&topic("m"), SubscribeMode::Ordered)
            .await
            .expect("sub");
        let mut kept = registry
            .subscribe(&topic("m"), SubscribeMode::Ordered)
            .await
            .expect("sub");
        assert!(registry.end_subscriber(
            &topic("m"),
            gone.id,
            SubscriptionEnd::new(ErrorCode::SubscriptionRevoked, "left the match"),
        ));
        assert!(!registry.end_subscriber(
            &topic("m"),
            gone.id,
            SubscriptionEnd::new(ErrorCode::SubscriptionRevoked, "again"),
        ));
        assert!(gone.receiver.recv().await.is_none());
        assert_eq!(
            gone.end.get().map(SubscriptionEnd::reason),
            Some("left the match")
        );
        assert_eq!(publish(&registry, topic("m"), b"x").await, 1);
        assert!(kept.receiver.recv().await.is_some());
    }
}
