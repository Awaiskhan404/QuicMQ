//! Per-topic delivery classes (durable vs ephemeral), over both transports.

mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::{error_within, next_within, topic, wal_entries, RawConn, TestBroker, Wire};
use quicmq_broker::{BrokerConfig, DeliveryClass, DeliveryClassResolver, DeliveryClassRules};
use quicmq_core::{ErrorCode, Frame, MessageId, TopicName, TopicPattern};

/// Topics under `live.*` are ephemeral with a small per-subscriber queue;
/// everything else stays durable.
fn live_is_ephemeral(mut config: BrokerConfig) -> BrokerConfig {
    config.delivery_classes = DeliveryClassRules::new(DeliveryClass::Durable).with_rule(
        TopicPattern::new("live.*").expect("pattern"),
        DeliveryClass::Ephemeral,
    );
    config.ephemeral_queue_capacity = 16;
    config
}

both_transports! {
    ephemeral_messages_are_delivered_but_never_logged => ephemeral_messages_are_delivered_but_never_logged;
    replay_on_an_ephemeral_topic_is_refused => replay_on_an_ephemeral_topic_is_refused;
    topics_outside_the_rules_stay_durable => topics_outside_the_rules_stay_durable;
    embedder_resolver_overrides_the_config_rules => embedder_resolver_overrides_the_config_rules;
    stalled_ephemeral_subscriber_blocks_neither_publisher_nor_other_subscribers => stalled_ephemeral_subscriber_blocks_neither_publisher_nor_other_subscribers;
}

async fn ephemeral_messages_are_delivered_but_never_logged(wire: Wire) {
    let broker = TestBroker::start_with(live_is_ephemeral, |b| b).await;
    let client = broker.connect(wire).await;
    let mut sub = client.subscribe(topic("live.a")).await.expect("subscribe");
    client
        .publish(topic("live.a"), Bytes::from_static(b"now"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"now")
    );
    client.flush().await.expect("flush");

    assert!(
        !broker.wal_path().join("live.a").exists(),
        "an ephemeral topic must not create a WAL directory"
    );
    assert!(wal_entries(&broker.wal_path(), "live.a").await.is_empty());
    broker.shutdown().await;
}

async fn replay_on_an_ephemeral_topic_is_refused(wire: Wire) {
    let broker = TestBroker::start_with(live_is_ephemeral, |b| b).await;
    let client = broker.connect(wire).await;
    let _sub = client.subscribe(topic("live.a")).await.expect("subscribe");
    client
        .replay(topic("live.a"), MessageId(0))
        .await
        .expect("queues");
    assert_eq!(
        error_within(&client, Duration::from_secs(5)).await,
        Some(ErrorCode::ReplayUnavailable)
    );
    client.flush().await.expect("the connection stays open");
    broker.shutdown().await;
}

async fn topics_outside_the_rules_stay_durable(wire: Wire) {
    let broker = TestBroker::start_with(live_is_ephemeral, |b| b).await;
    let client = broker.connect(wire).await;
    client
        .publish(topic("orders"), Bytes::from_static(b"kept"))
        .await
        .expect("publish");
    // `live.a.b` has three segments, so `live.*` does not match it.
    client
        .publish(topic("live.a.b"), Bytes::from_static(b"kept-too"))
        .await
        .expect("publish");
    client.flush().await.expect("flush");
    assert_eq!(wal_entries(&broker.wal_path(), "orders").await.len(), 1);
    assert_eq!(wal_entries(&broker.wal_path(), "live.a.b").await.len(), 1);
    broker.shutdown().await;
}

/// Makes every topic ending in `-volatile` ephemeral.
struct SuffixResolver;

impl DeliveryClassResolver for SuffixResolver {
    fn resolve(&self, topic: &TopicName) -> DeliveryClass {
        if topic.as_str().ends_with("-volatile") {
            DeliveryClass::Ephemeral
        } else {
            DeliveryClass::Durable
        }
    }
}

async fn embedder_resolver_overrides_the_config_rules(wire: Wire) {
    let broker = TestBroker::start_with(live_is_ephemeral, |b| {
        b.with_delivery_class_resolver(Arc::new(SuffixResolver))
    })
    .await;
    let client = broker.connect(wire).await;
    client
        .publish(topic("ticks-volatile"), Bytes::from_static(b"v"))
        .await
        .expect("publish");
    // The config rule no longer applies once a resolver is installed.
    client
        .publish(topic("live.a"), Bytes::from_static(b"d"))
        .await
        .expect("publish");
    client.flush().await.expect("flush");
    assert!(wal_entries(&broker.wal_path(), "ticks-volatile")
        .await
        .is_empty());
    assert_eq!(wal_entries(&broker.wal_path(), "live.a").await.len(), 1);
    broker.shutdown().await;
}

async fn stalled_ephemeral_subscriber_blocks_neither_publisher_nor_other_subscribers(wire: Wire) {
    const FLOOD: usize = 4000;
    const BODY: usize = 4096;
    let broker = TestBroker::start_with(live_is_ephemeral, |b| b).await;

    // A subscriber that subscribes and then stops reading entirely, so its
    // transport (QUIC stream flow control, or the TCP socket) fills up.
    let mut stalled = RawConn::connect(&broker, wire).await;
    stalled
        .send(&Frame::Subscribe {
            topic: topic("live.feed"),
        })
        .await;
    stalled.send(&Frame::Ping).await;
    assert_eq!(stalled.next_frame().await, Some(Frame::Pong));

    // A healthy subscriber that keeps reading.
    let healthy = broker.connect(wire).await;
    let mut sub = healthy
        .subscribe(topic("live.feed"))
        .await
        .expect("subscribe");
    healthy.flush().await.expect("flush");
    let saw_end = Arc::new(AtomicBool::new(false));
    let healthy_count = Arc::new(AtomicUsize::new(0));
    let consumer = {
        let saw_end = Arc::clone(&saw_end);
        let healthy_count = Arc::clone(&healthy_count);
        tokio::spawn(async move {
            while let Ok(message) = sub.next().await {
                healthy_count.fetch_add(1, Ordering::Relaxed);
                if message.payload.as_ref() == b"end" {
                    saw_end.store(true, Ordering::Relaxed);
                }
            }
        })
    };

    // The publisher floods far more than the stalled subscriber's transport
    // and queue can hold. It must never be held back by that subscriber.
    let publisher = broker.connect(wire).await;
    let body = Bytes::from(vec![7u8; BODY]);
    let flooded = tokio::time::timeout(Duration::from_secs(30), async {
        for _ in 0..FLOOD {
            publisher
                .publish(topic("live.feed"), body.clone())
                .await
                .expect("publish");
        }
        publisher.flush().await.expect("flush");
    })
    .await;
    assert!(flooded.is_ok(), "the publisher must not be blocked");

    // The healthy subscriber keeps receiving fresh data.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !saw_end.load(Ordering::Relaxed) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "healthy subscriber never caught up"
        );
        publisher
            .publish(topic("live.feed"), Bytes::from_static(b"end"))
            .await
            .expect("publish");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(healthy_count.load(Ordering::Relaxed) > 0);

    // The stalled subscriber, once it reads again, gets what was already in
    // flight and then the newest messages: older ones were dropped.
    let mut received = 0usize;
    let mut reached_end = false;
    while let Some(frame) = stalled.next_delivery().await {
        received += 1;
        if let Frame::Deliver { payload, .. } = frame {
            if payload.as_ref() == b"end" {
                reached_end = true;
                break;
            }
        }
    }
    assert!(reached_end, "drop-oldest keeps the newest messages");
    assert!(
        received < FLOOD,
        "a stalled subscriber must lose old messages, got {received} of {FLOOD}"
    );

    drop(healthy);
    consumer.abort();
    broker.shutdown().await;
}
