//! In-process access to a broker for embedding applications.

use std::sync::Arc;

use bytes::Bytes;
use quicmq_core::{ContentType, Message, MessageId, Priority, TopicName};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::auth::ConnectionInfo;
use crate::config::BrokerConfig;
use crate::control::ConnectionRegistry;
use crate::cursor::{Cursor, Next};
use crate::delivery::DeliveryClass;
use crate::error::BrokerError;
use crate::fanout::SharedMessage;
use crate::lifecycle::{CloseReason, SubscribeOptions, SubscriptionEnd, TopicInfo};
use crate::registry::{Registry, SubscribeMode, SubscriberId};

/// In-process access to a broker, for applications that embed it.
///
/// A [`BrokerHandle`] publishes into and subscribes to the broker's topics
/// directly, with no network connection. Obtain one from
/// [`Broker::handle`](crate::Broker::handle) — before or after
/// [`Broker::run`](crate::Broker::run) starts — and clone it freely.
///
/// In-process calls are **trusted**: they skip authentication, the
/// [`Hooks`](crate::Hooks), and the per-connection rate limit. They honour
/// everything that is a property of the topic rather than of a client: the
/// delivery class (durable topics are logged before delivery; ephemeral ones
/// are not), the payload size limit, priority ordering, and fan-out to network
/// and in-process subscribers alike.
///
/// A handle also manages topic lifecycles: [`create_topic`](Self::create_topic),
/// [`close_topic`](Self::close_topic), [`delete_topic`](Self::delete_topic)
/// (which removes the topic's WAL segments) and
/// [`release_topic`](Self::release_topic).
///
/// And it controls live network connections: close them by connection id or
/// by principal ([`close_connection`](Self::close_connection),
/// [`close_principal`](Self::close_principal)) — for example when a session
/// is revoked — or end one connection's subscription to a topic
/// ([`drop_subscription`](Self::drop_subscription)).
///
/// Because a handle can exist before the broker runs, hooks can hold one —
/// for example to publish to a principal's topic from
/// [`Hooks::on_connect`](crate::Hooks::on_connect):
///
/// ```no_run
/// # async fn run() -> Result<(), quicmq_broker::BrokerError> {
/// use std::sync::Arc;
///
/// use bytes::Bytes;
/// use quicmq_broker::{async_trait, Broker, BrokerConfig, BrokerHandle, ConnectionInfo, Hooks, Principal};
/// use quicmq_core::TopicName;
///
/// struct Greeter {
///     broker: BrokerHandle,
/// }
///
/// #[async_trait]
/// impl Hooks for Greeter {
///     async fn on_connect(&self, principal: &Principal, _connection: &ConnectionInfo) {
///         if let Ok(topic) = TopicName::new(format!("direct.{}", principal.id())) {
///             let _ = self.broker.publish(topic, Bytes::from_static(b"welcome")).await;
///         }
///     }
/// }
///
/// let addr = "127.0.0.1:4242".parse().expect("valid address");
/// let broker = Broker::bind(BrokerConfig::new(addr)).await?;
/// let handle = broker.handle();
/// let broker = broker.with_hooks(Arc::new(Greeter { broker: handle.clone() }));
/// broker.run().await
/// # }
/// ```
#[derive(Clone)]
pub struct BrokerHandle {
    registry: Arc<Registry>,
    config: Arc<BrokerConfig>,
    cancel: CancellationToken,
    connections: Arc<ConnectionRegistry>,
}

impl std::fmt::Debug for BrokerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BrokerHandle")
            .field("shut_down", &self.cancel.is_cancelled())
            .finish_non_exhaustive()
    }
}

/// The outcome of an in-process publish.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PublishReceipt {
    /// The id the broker assigned to the message.
    pub id: MessageId,
    /// How many subscribers (network and in-process) the message was queued
    /// for at publish time.
    pub delivered: usize,
}

impl BrokerHandle {
    pub(crate) fn new(
        registry: Arc<Registry>,
        config: Arc<BrokerConfig>,
        cancel: CancellationToken,
        connections: Arc<ConnectionRegistry>,
    ) -> Self {
        Self {
            registry,
            config,
            cancel,
            connections,
        }
    }

    /// Publishes `payload` to `topic` with the default content type
    /// ([`ContentType::Raw`]) and priority ([`Priority::Normal`]).
    ///
    /// # Errors
    ///
    /// As [`publish_typed`](Self::publish_typed).
    pub async fn publish(
        &self,
        topic: TopicName,
        payload: Bytes,
    ) -> Result<PublishReceipt, BrokerError> {
        self.publish_typed(topic, payload, ContentType::default(), Priority::default())
            .await
    }

    /// Publishes `payload` to `topic` with an explicit content type and
    /// priority, exactly as a network `PUBLISH` would be handled after its
    /// checks: logged first if the topic is durable, then fanned out to every
    /// subscriber. Returns once the message is logged (if durable) and queued.
    ///
    /// # Errors
    ///
    /// [`BrokerError::PayloadTooLarge`] if `payload` exceeds
    /// [`BrokerConfig::max_payload_bytes`]; [`BrokerError::ShutDown`] once the
    /// broker has been shut down; [`BrokerError::TopicClosed`] if the topic is
    /// closed; [`BrokerError::Wal`] if a durable topic's log cannot be written.
    pub async fn publish_typed(
        &self,
        topic: TopicName,
        payload: Bytes,
        content_type: ContentType,
        priority: Priority,
    ) -> Result<PublishReceipt, BrokerError> {
        if self.cancel.is_cancelled() {
            return Err(BrokerError::ShutDown);
        }
        if payload.len() > self.config.max_payload_bytes {
            return Err(BrokerError::PayloadTooLarge {
                size: payload.len(),
                limit: self.config.max_payload_bytes,
            });
        }
        let (id, delivered) = self
            .registry
            .publish(topic, content_type, priority, payload)
            .await?;
        Ok(PublishReceipt { id, delivered })
    }

    /// Subscribes to `topic` in-process. The returned subscription receives
    /// every message published to the topic from now on, by network clients
    /// and in-process publishers alike, until it is dropped or the broker ends
    /// it (topic closed or deleted).
    ///
    /// Messages arrive highest priority first; for a durable topic a full
    /// queue misses new messages. Use [`subscribe_with`](Self::subscribe_with)
    /// for id-ordered delivery that never misses a message and can resume.
    ///
    /// # Errors
    ///
    /// [`BrokerError::ShutDown`] once the broker has been shut down;
    /// [`BrokerError::Wal`] if a new durable topic's log cannot be opened.
    pub async fn subscribe(&self, topic: TopicName) -> Result<LocalSubscription, BrokerError> {
        self.subscribe_mode(topic, SubscribeMode::Legacy, None)
            .await
    }

    /// Subscribes to `topic` in-process with `options`.
    ///
    /// On a durable topic the subscription is gap-free and in message-id
    /// order: when its queue is full it catches up from the WAL instead of
    /// missing messages. With [`SubscribeOptions::resume_after`] it first
    /// delivers the retained messages after that id, then live ones, with no
    /// gap and no duplicate between them. On an ephemeral topic it behaves
    /// like [`subscribe`](Self::subscribe) (there is no history).
    ///
    /// # Errors
    ///
    /// As [`subscribe`](Self::subscribe).
    pub async fn subscribe_with(
        &self,
        topic: TopicName,
        options: SubscribeOptions,
    ) -> Result<LocalSubscription, BrokerError> {
        self.subscribe_mode(topic, SubscribeMode::Ordered, options.resume_after)
            .await
    }

    async fn subscribe_mode(
        &self,
        topic: TopicName,
        mode: SubscribeMode,
        resume_after: Option<MessageId>,
    ) -> Result<LocalSubscription, BrokerError> {
        if self.cancel.is_cancelled() {
            return Err(BrokerError::ShutDown);
        }
        let subscription = self.registry.subscribe(&topic, mode).await?;
        let labels = self.registry.metric_labels();
        crate::metrics::subscription_opened(labels, topic.as_str());
        let delivered = crate::metrics::delivered_counter(labels, topic.as_str(), Uuid::new_v4());
        let id = subscription.id;
        let class = subscription.class;
        let cursor = Cursor::new(
            subscription,
            Arc::clone(&self.registry),
            topic.clone(),
            resume_after,
        );
        Ok(LocalSubscription {
            topic,
            id,
            class,
            cursor,
            end: None,
            registry: Arc::clone(&self.registry),
            cancel: self.cancel.clone(),
            delivered,
            dropped: 0,
        })
    }

    /// Creates `topic` now rather than on first use (or loads it if it exists
    /// on disk), with the class the delivery-class policy assigns, and returns
    /// its state. A durable topic's WAL is opened.
    ///
    /// # Errors
    ///
    /// [`BrokerError::ShutDown`]; [`BrokerError::Wal`] if a durable topic's
    /// log cannot be opened.
    pub async fn create_topic(&self, topic: &TopicName) -> Result<TopicInfo, BrokerError> {
        if self.cancel.is_cancelled() {
            return Err(BrokerError::ShutDown);
        }
        let info = self.registry.create_topic(topic).await?;
        crate::metrics::topic_lifecycle("created");
        Ok(info)
    }

    /// Closes `topic`: later publishes (network and in-process) are refused
    /// with `TOPIC_CLOSED` / [`BrokerError::TopicClosed`], and every
    /// subscription ends with `reason` after delivering what was already
    /// queued. Request-scoped network subscribers receive a
    /// `SUBSCRIPTION_END` frame; other network subscribers see their delivery
    /// stream end.
    ///
    /// A durable topic keeps its history — subscribing with a resume point
    /// still delivers it, then ends — and stays closed across restarts (a
    /// `CLOSED` marker in its WAL directory). Closing an unknown topic creates
    /// it closed. Idempotent: the first reason is kept.
    ///
    /// # Errors
    ///
    /// [`BrokerError::ShutDown`]; [`BrokerError::Wal`] if the marker cannot
    /// be written.
    pub async fn close_topic(&self, topic: &TopicName, reason: &str) -> Result<(), BrokerError> {
        if self.cancel.is_cancelled() {
            return Err(BrokerError::ShutDown);
        }
        self.registry.close_topic(topic, reason).await?;
        crate::metrics::topic_lifecycle("closed");
        Ok(())
    }

    /// Deletes `topic`: every subscription ends (`TOPIC_DELETED`), the topic
    /// is dropped from memory and its WAL directory — segments and markers —
    /// is removed. The name may be used again as a new, empty topic; ids of
    /// the deleted history are never issued again. Returns `false` when there
    /// was nothing to delete.
    ///
    /// # Errors
    ///
    /// [`BrokerError::ShutDown`]; [`BrokerError::Wal`] if the files cannot be
    /// removed.
    pub async fn delete_topic(&self, topic: &TopicName) -> Result<bool, BrokerError> {
        if self.cancel.is_cancelled() {
            return Err(BrokerError::ShutDown);
        }
        let deleted = self.registry.delete_topic(topic).await?;
        if deleted {
            crate::metrics::topic_lifecycle("deleted");
        }
        Ok(deleted)
    }

    /// Unloads an idle `topic` (no subscribers): frees its memory and closes
    /// its WAL file without changing anything on disk; the next use loads it
    /// again. Use it to bound memory and open files when many topics are
    /// touched once and then go quiet. Returns `false` if the topic is not
    /// loaded, has subscribers, or is a closed ephemeral topic.
    pub async fn release_topic(&self, topic: &TopicName) -> bool {
        let released = self.registry.release_topic(topic).await;
        if released {
            crate::metrics::topic_lifecycle("released");
        }
        released
    }

    /// Returns `topic`'s state if the broker holds it in memory, without
    /// loading or creating it.
    pub async fn topic_info(&self, topic: &TopicName) -> Option<TopicInfo> {
        self.registry.topic_info(topic).await
    }

    /// Closes network connection `connection_id` (as in
    /// [`ConnectionInfo::id`]): a client that uses request-scoped frames gets
    /// a `GOAWAY` with `reason`'s code and text, then the transport closes
    /// (QUIC application close or WebSocket close frame with the same code and
    /// text). Its subscriptions end and [`Hooks::on_disconnect`] runs as for
    /// any disconnect. Returns `false` if no such connection is open.
    ///
    /// The close is asynchronous: this returns once the connection has been
    /// told. A connection too stuck to take the command is torn down without
    /// a `GOAWAY`.
    ///
    /// [`Hooks::on_disconnect`]: crate::Hooks::on_disconnect
    pub fn close_connection(&self, connection_id: Uuid, reason: CloseReason) -> bool {
        self.connections.close(connection_id, reason)
    }

    /// Closes every network connection bound to principal `principal_id`
    /// (see [`close_connection`](Self::close_connection)); returns how many.
    /// Use it to cut a principal off — a revoked session, a ban.
    pub fn close_principal(&self, principal_id: &str, reason: CloseReason) -> usize {
        self.connections.close_principal(principal_id, reason)
    }

    /// Ends network connection `connection_id`'s subscription to `topic`: it
    /// receives what is already queued, then — if it subscribed with
    /// `SUBSCRIBE_REQ` — a `SUBSCRIPTION_END` with `SUBSCRIPTION_REVOKED` and
    /// `reason`; a plain subscription's delivery stream just ends. The
    /// connection stays open, and its hooks still decide whether it may
    /// subscribe again. Returns `false` if the connection is not open or
    /// cannot take the command now; `true` does not mean it was subscribed.
    pub fn drop_subscription(&self, connection_id: Uuid, topic: &TopicName, reason: &str) -> bool {
        self.connections
            .drop_subscription(connection_id, topic, reason)
    }

    /// Ends the subscription to `topic` on every connection of
    /// `principal_id` (see [`drop_subscription`](Self::drop_subscription));
    /// returns how many connections took the command.
    pub fn drop_principal_subscription(
        &self,
        principal_id: &str,
        topic: &TopicName,
        reason: &str,
    ) -> usize {
        self.connections
            .drop_principal_subscription(principal_id, topic, reason)
    }

    /// The open network connections of `principal_id`.
    pub fn connections_of(&self, principal_id: &str) -> Vec<ConnectionInfo> {
        self.connections.connections_of(principal_id)
    }

    /// How many authenticated network connections are open.
    pub fn connection_count(&self) -> usize {
        self.connections.count()
    }

    /// Returns `topic`'s delivery class without creating the topic.
    pub fn delivery_class(&self, topic: &TopicName) -> DeliveryClass {
        self.registry.delivery_class(topic)
    }

    /// Returns `true` once the broker has been told to shut down.
    pub fn is_shut_down(&self) -> bool {
        self.cancel.is_cancelled()
    }
}

/// An in-process subscription created by [`BrokerHandle::subscribe`] or
/// [`BrokerHandle::subscribe_with`].
///
/// Messages queue in the same bounded queue a network subscriber has, so a
/// subscription that is not drained never blocks publishers. Dropping it
/// unsubscribes.
pub struct LocalSubscription {
    topic: TopicName,
    id: SubscriberId,
    class: DeliveryClass,
    cursor: Cursor,
    end: Option<SubscriptionEnd>,
    registry: Arc<Registry>,
    cancel: CancellationToken,
    /// This subscriber's `messages_delivered_total` series, resolved once.
    delivered: metrics::Counter,
    /// Messages lost on an ephemeral topic because this subscriber fell
    /// behind.
    dropped: u64,
}

impl std::fmt::Debug for LocalSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalSubscription")
            .field("topic", &self.topic)
            .field("class", &self.class)
            .finish_non_exhaustive()
    }
}

impl LocalSubscription {
    /// The subscribed topic.
    pub fn topic(&self) -> &TopicName {
        &self.topic
    }

    /// The topic's delivery class.
    pub fn delivery_class(&self) -> DeliveryClass {
        self.class
    }

    /// Waits for the next message. Returns `None` once the broker shuts down
    /// or ends the subscription — see [`end_reason`](Self::end_reason). Every
    /// message queued before an end is returned first. Cancel-safe.
    pub async fn recv(&mut self) -> Option<Message> {
        if self.end.is_some() {
            return None;
        }
        loop {
            let next = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return None,
                next = self.cursor.next() => next,
            };
            match next {
                Next::Message(message) => {
                    self.delivered.increment(1);
                    return Some(SharedMessage::into_message(message));
                }
                Next::Gap(dropped) => {
                    self.dropped = self.dropped.saturating_add(dropped);
                }
                Next::End(end) => {
                    self.end = end;
                    return None;
                }
            }
        }
    }

    /// How many messages this subscription lost because it fell behind on an
    /// ephemeral topic (its queue was full and the oldest messages were
    /// dropped), counted as [`recv`](Self::recv) reaches each gap. Always 0
    /// on durable topics.
    pub fn dropped_messages(&self) -> u64 {
        self.dropped
    }

    /// Why the broker ended this subscription, once [`recv`](Self::recv) has
    /// returned `None` because of it: the topic was closed or deleted, or a
    /// resumed subscription's history could not be read. `None` while the
    /// subscription is live, and after a shutdown.
    pub fn end_reason(&self) -> Option<&SubscriptionEnd> {
        self.end.as_ref()
    }
}

impl Drop for LocalSubscription {
    fn drop(&mut self) {
        self.registry.unsubscribe(&self.topic, self.id);
        crate::metrics::subscription_closed(self.registry.metric_labels(), self.topic.as_str());
    }
}
