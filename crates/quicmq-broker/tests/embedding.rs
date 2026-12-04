//! In-process embedding through `BrokerHandle`, with network clients on both
//! transports.

mod common;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::{next_within, topic, wal_entries, TestBroker, Wire};
use quicmq_broker::{
    async_trait, AuthError, Authenticator, Broker, BrokerConfig, BrokerError, BrokerHandle,
    ConnectionInfo, DeliveryClass, DeliveryClassRules, Denied, Hooks, Principal,
};
use quicmq_client::QuicMQClient;
use quicmq_core::{ContentType, MessageId, Priority, TopicName, TopicPattern};

/// Starts a broker and returns it with an in-process handle taken before
/// `run`, plus anything `install` adds (it receives the handle).
async fn broker_with_handle(
    adjust_config: impl FnOnce(BrokerConfig) -> BrokerConfig,
    install: impl FnOnce(Broker, BrokerHandle) -> Broker,
) -> (TestBroker, BrokerHandle) {
    let mut taken = None;
    let broker = TestBroker::start_with(adjust_config, |broker| {
        let handle = broker.handle();
        taken = Some(handle.clone());
        install(broker, handle)
    })
    .await;
    (broker, taken.expect("handle taken during startup"))
}

/// Every token is accepted; the token text is the principal id.
struct TokenIsId;

#[async_trait]
impl Authenticator for TokenIsId {
    async fn authenticate(&self, token: &[u8], _: &ConnectionInfo) -> Result<Principal, AuthError> {
        let id = std::str::from_utf8(token).map_err(|_| AuthError::new("token is not UTF-8"))?;
        Ok(Principal::user(id))
    }
}

/// A generic per-principal topic policy, using a broker handle from a hook:
/// - `on_connect` publishes a welcome message to `direct.<principal id>`;
/// - a principal may subscribe only to its own `direct.<id>`;
/// - no network client may publish at all.
struct DirectTopicHooks {
    broker: BrokerHandle,
}

#[async_trait]
impl Hooks for DirectTopicHooks {
    async fn on_connect(&self, principal: &Principal, _: &ConnectionInfo) {
        if let Ok(direct) = TopicName::new(format!("direct.{}", principal.id())) {
            let _ = self
                .broker
                .publish(direct, Bytes::from(format!("welcome {}", principal.id())))
                .await;
        }
    }

    async fn authorize_subscribe(
        &self,
        principal: &Principal,
        topic: &TopicName,
    ) -> Result<(), Denied> {
        if topic.as_str() == format!("direct.{}", principal.id()) {
            Ok(())
        } else {
            Err(Denied::new("only your own direct topic"))
        }
    }

    async fn authorize_publish(&self, _: &Principal, _: &TopicName) -> Result<(), Denied> {
        Err(Denied::new("clients may not publish"))
    }
}

both_transports! {
    handle_publish_reaches_network_subscriber => handle_publish_reaches_network_subscriber;
    network_publish_reaches_local_subscriber => network_publish_reaches_local_subscriber;
    hook_holding_a_handle_publishes_to_the_principal_on_connect => hook_holding_a_handle_publishes_to_the_principal_on_connect;
    handle_publishes_bypass_hooks => handle_publishes_bypass_hooks;
}

async fn handle_publish_reaches_network_subscriber(wire: Wire) {
    let (broker, handle) = broker_with_handle(|c| c, |b, _| b).await;
    let client = broker.connect(wire).await;
    let mut sub = client
        .subscribe(topic("from.server"))
        .await
        .expect("subscribe");
    client.flush().await.expect("subscription established");

    let receipt = handle
        .publish_typed(
            topic("from.server"),
            Bytes::from_static(b"pushed"),
            ContentType::Json,
            Priority::High,
        )
        .await
        .expect("in-process publish");
    assert_eq!(receipt.delivered, 1);

    let message = next_within(&mut sub).await;
    assert_eq!(message.payload, Bytes::from_static(b"pushed"));
    assert_eq!(message.id, receipt.id);
    assert_eq!(message.content_type, ContentType::Json);
    assert_eq!(message.priority, Priority::High);
    broker.shutdown().await;
}

async fn network_publish_reaches_local_subscriber(wire: Wire) {
    let (broker, handle) = broker_with_handle(|c| c, |b, _| b).await;
    let mut local = handle
        .subscribe(topic("to.server"))
        .await
        .expect("subscribe");

    let client = broker.connect(wire).await;
    client
        .publish(topic("to.server"), Bytes::from_static(b"hello server"))
        .await
        .expect("publish");

    let message = tokio::time::timeout(Duration::from_secs(5), local.recv())
        .await
        .expect("arrives")
        .expect("a message");
    assert_eq!(message.payload, Bytes::from_static(b"hello server"));
    assert_eq!(message.topic, topic("to.server"));
    broker.shutdown().await;
}

async fn hook_holding_a_handle_publishes_to_the_principal_on_connect(wire: Wire) {
    let (broker, _handle) = broker_with_handle(
        |c| c,
        |b, handle| {
            b.with_authenticator(Arc::new(TokenIsId))
                .with_hooks(Arc::new(DirectTopicHooks { broker: handle }))
        },
    )
    .await;

    let client = QuicMQClient::connect(broker.client_config(wire).with_auth_token("p42"))
        .await
        .expect("connects");
    // `on_connect` finished before connect returned, so the welcome is
    // already in the durable direct topic: subscribe and replay it.
    let mut direct = client
        .subscribe(topic("direct.p42"))
        .await
        .expect("subscribe");
    client
        .replay(topic("direct.p42"), MessageId(0))
        .await
        .expect("replay");
    assert_eq!(
        next_within(&mut direct).await.payload,
        Bytes::from_static(b"welcome p42")
    );

    // The same policy keeps other principals' direct topics private.
    let _other = client.subscribe(topic("direct.p7")).await.expect("queues");
    assert_eq!(
        common::error_within(&client, Duration::from_secs(5)).await,
        Some(quicmq_core::ErrorCode::NotAuthorized)
    );
    broker.shutdown().await;
}

async fn handle_publishes_bypass_hooks(wire: Wire) {
    let (broker, handle) = broker_with_handle(
        |c| c,
        |b, handle| {
            b.with_authenticator(Arc::new(TokenIsId))
                .with_hooks(Arc::new(DirectTopicHooks { broker: handle }))
        },
    )
    .await;
    let client = QuicMQClient::connect(broker.client_config(wire).with_auth_token("p1"))
        .await
        .expect("connects");
    let mut direct = client
        .subscribe(topic("direct.p1"))
        .await
        .expect("subscribe");
    client.flush().await.expect("subscription established");

    // Network publishes are refused by the hooks; the trusted handle is not.
    handle
        .publish(topic("direct.p1"), Bytes::from_static(b"direct"))
        .await
        .expect("in-process publish");
    assert_eq!(
        next_within(&mut direct).await.payload,
        Bytes::from_static(b"direct")
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn handle_works_before_the_broker_runs() {
    let wal_dir = tempfile::tempdir().expect("tempdir");
    let mut config = BrokerConfig::new("127.0.0.1:0".parse().expect("addr"));
    config.wal_dir = wal_dir.path().to_path_buf();
    let broker = Broker::bind(config).await.expect("binds");
    let handle = broker.handle();

    let receipt = handle
        .publish(topic("early"), Bytes::from_static(b"before run"))
        .await
        .expect("publish before run");
    assert_eq!(receipt.delivered, 0);
    assert_eq!(wal_entries(wal_dir.path(), "early").await.len(), 1);

    let shutdown = broker.shutdown_token();
    let addr = broker.local_addr().expect("addr");
    let task = tokio::spawn(broker.run());
    let client = QuicMQClient::connect(
        quicmq_client::ClientConfig::new(addr).danger_accept_any_certificate(),
    )
    .await
    .expect("connects");
    let mut sub = client.subscribe(topic("early")).await.expect("subscribe");
    client
        .replay(topic("early"), MessageId(0))
        .await
        .expect("replay");
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"before run")
    );
    shutdown.cancel();
    task.await.expect("joins").expect("runs");
}

#[tokio::test]
async fn local_subscription_on_an_ephemeral_topic_drops_oldest_and_is_not_logged() {
    let (broker, handle) = broker_with_handle(
        |mut c| {
            c.delivery_classes = DeliveryClassRules::new(DeliveryClass::Durable).with_rule(
                TopicPattern::new("live.*").expect("pattern"),
                DeliveryClass::Ephemeral,
            );
            c.ephemeral_queue_capacity = 3;
            c
        },
        |b, _| b,
    )
    .await;
    assert_eq!(
        handle.delivery_class(&topic("live.x")),
        DeliveryClass::Ephemeral
    );
    let mut local = handle.subscribe(topic("live.x")).await.expect("subscribe");
    assert_eq!(local.delivery_class(), DeliveryClass::Ephemeral);

    // Nobody reads while ten messages are published; the publisher is never
    // held back and only the newest three survive.
    for i in 0..10u8 {
        handle
            .publish(topic("live.x"), Bytes::from(vec![i]))
            .await
            .expect("publish");
    }
    let mut got = Vec::new();
    for _ in 0..3 {
        got.push(local.recv().await.expect("message").payload[0]);
    }
    assert_eq!(got, vec![7, 8, 9]);
    assert!(!broker.wal_path().join("live.x").exists());
    broker.shutdown().await;
}

#[tokio::test]
async fn oversized_in_process_publish_is_rejected() {
    let (broker, handle) = broker_with_handle(
        |mut c| {
            c.max_payload_bytes = 8;
            c
        },
        |b, _| b,
    )
    .await;
    let err = handle
        .publish(topic("t"), Bytes::from_static(b"0123456789"))
        .await
        .expect_err("too large");
    assert!(matches!(
        err,
        BrokerError::PayloadTooLarge { size: 10, limit: 8 }
    ));
    broker.shutdown().await;
}

#[tokio::test]
async fn dropping_a_local_subscription_unsubscribes() {
    let (broker, handle) = broker_with_handle(|c| c, |b, _| b).await;
    let local = handle.subscribe(topic("t")).await.expect("subscribe");
    let receipt = handle
        .publish(topic("t"), Bytes::from_static(b"a"))
        .await
        .expect("publish");
    assert_eq!(receipt.delivered, 1);
    drop(local);
    let receipt = handle
        .publish(topic("t"), Bytes::from_static(b"b"))
        .await
        .expect("publish");
    assert_eq!(receipt.delivered, 0);
    broker.shutdown().await;
}

#[tokio::test]
async fn handle_refuses_work_after_shutdown_and_local_subscriptions_end() {
    let (broker, handle) = broker_with_handle(|c| c, |b, _| b).await;
    let mut local = handle.subscribe(topic("t")).await.expect("subscribe");
    broker.shutdown().await;

    assert!(handle.is_shut_down());
    let next = tokio::time::timeout(Duration::from_secs(5), local.recv())
        .await
        .expect("recv resolves after shutdown");
    assert!(next.is_none());
    assert!(matches!(
        handle
            .publish(topic("t"), Bytes::from_static(b"late"))
            .await,
        Err(BrokerError::ShutDown)
    ));
    assert!(matches!(
        handle.subscribe(topic("t")).await,
        Err(BrokerError::ShutDown)
    ));
}
