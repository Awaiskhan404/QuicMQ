//! In-process access to a broker, for applications that embed it.
//!
//! A [`BrokerHandle`] publishes into and subscribes to the broker's topics
//! directly, with no network connection. Obtain one from
//! [`Broker::handle`](crate::Broker::handle) — before or after
//! [`Broker::run`](crate::Broker::run) starts — and clone it freely.
//!
//! In-process calls are **trusted**: they skip authentication, the
//! [`Hooks`](crate::Hooks), and the per-connection rate limit. They honour
//! everything that is a property of the topic rather than of a client: the
//! delivery class (durable topics are logged before delivery; ephemeral ones
//! are not), the payload size limit, priority ordering, and fan-out to network
//! and in-process subscribers alike.
//!
//! Because a handle can exist before the broker runs, hooks can hold one —
//! for example to publish to a principal's topic from
//! [`Hooks::on_connect`](crate::Hooks::on_connect):
//!
//! ```no_run
//! # async fn run() -> Result<(), quicmq_broker::BrokerError> {
//! use std::sync::Arc;
//!
//! use bytes::Bytes;
//! use quicmq_broker::{async_trait, Broker, BrokerConfig, BrokerHandle, ConnectionInfo, Hooks, Principal};
//! use quicmq_core::TopicName;
//!
//! struct Greeter {
//!     broker: BrokerHandle,
//! }
//!
//! #[async_trait]
//! impl Hooks for Greeter {
//!     async fn on_connect(&self, principal: &Principal, _connection: &ConnectionInfo) {
//!         if let Ok(topic) = TopicName::new(format!("inbox.{}", principal.id())) {
//!             let _ = self.broker.publish(topic, Bytes::from_static(b"welcome")).await;
//!         }
//!     }
//! }
//!
//! let broker = Broker::bind(BrokerConfig::new("127.0.0.1:4242".parse().unwrap())).await?;
//! let handle = broker.handle();
//! let broker = broker.with_hooks(Arc::new(Greeter { broker: handle.clone() }));
//! broker.run().await
//! # }
//! ```

use std::sync::Arc;

use bytes::Bytes;
use quicmq_core::{ContentType, Message, MessageId, Priority, TopicName};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::config::BrokerConfig;
use crate::delivery::DeliveryClass;
use crate::error::BrokerError;
use crate::registry::{Registry, SubscriberId, SubscriberReceiver};

/// A cloneable, in-process handle to a [`Broker`](crate::Broker). See the
/// [module documentation](self).
#[derive(Clone)]
pub struct BrokerHandle {
    registry: Arc<Registry>,
    config: Arc<BrokerConfig>,
    cancel: CancellationToken,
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
    ) -> Self {
        Self {
            registry,
            config,
            cancel,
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
    /// broker has been shut down; [`BrokerError::Wal`] if a durable topic's
    /// log cannot be written.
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
    /// and in-process publishers alike, until it is dropped.
    ///
    /// # Errors
    ///
    /// [`BrokerError::ShutDown`] once the broker has been shut down;
    /// [`BrokerError::Wal`] if a new durable topic's log cannot be opened.
    pub async fn subscribe(&self, topic: TopicName) -> Result<LocalSubscription, BrokerError> {
        if self.cancel.is_cancelled() {
            return Err(BrokerError::ShutDown);
        }
        let subscription = self.registry.subscribe(&topic).await?;
        crate::metrics::subscription_opened(topic.as_str());
        Ok(LocalSubscription {
            topic,
            id: subscription.id,
            class: subscription.class,
            receiver: subscription.receiver,
            registry: Arc::clone(&self.registry),
            cancel: self.cancel.clone(),
            metric_label: Uuid::new_v4(),
        })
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

/// An in-process subscription created by [`BrokerHandle::subscribe`].
///
/// Messages queue in the same bounded, priority-ordered queue a network
/// subscriber has (drop-oldest for ephemeral topics; for durable topics a full
/// queue misses new messages), so a subscription that is not drained never
/// blocks publishers. Dropping it unsubscribes.
pub struct LocalSubscription {
    topic: TopicName,
    id: SubscriberId,
    class: DeliveryClass,
    receiver: SubscriberReceiver,
    registry: Arc<Registry>,
    cancel: CancellationToken,
    /// Labels this subscriber in `messages_delivered_total`.
    metric_label: Uuid,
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

    /// Waits for the next message, highest priority first. Returns `None` once
    /// the broker shuts down. Cancel-safe.
    pub async fn recv(&mut self) -> Option<Message> {
        let message = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => return None,
            message = self.receiver.recv() => message?,
        };
        crate::metrics::message_delivered(self.topic.as_str(), self.metric_label);
        Some(Arc::try_unwrap(message).unwrap_or_else(|shared| (*shared).clone()))
    }
}

impl Drop for LocalSubscription {
    fn drop(&mut self) {
        self.registry.unsubscribe(&self.topic, self.id);
        crate::metrics::subscription_closed(self.topic.as_str());
    }
}
