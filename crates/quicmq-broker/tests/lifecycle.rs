//! Topic lifecycle (create, close, delete, release) through `BrokerHandle`,
//! seen by plain network clients on both transports and by in-process
//! subscriptions.

mod common;

use std::time::Duration;

use bytes::Bytes;
use common::{error_within, next_within, topic, wal_entries, TestBroker, Wire};
use quicmq_broker::{BrokerConfig, BrokerError, BrokerHandle, DeliveryClass, SubscribeOptions};
use quicmq_core::{ErrorCode, MessageId};

async fn broker_with_handle() -> (TestBroker, BrokerHandle) {
    broker_with_config(|c| c).await
}

async fn broker_with_config(
    adjust: impl FnOnce(BrokerConfig) -> BrokerConfig,
) -> (TestBroker, BrokerHandle) {
    let mut taken = None;
    let broker = TestBroker::start_with(adjust, |broker| {
        taken = Some(broker.handle());
        broker
    })
    .await;
    (broker, taken.expect("handle taken during startup"))
}

both_transports! {
    closing_a_topic_ends_a_plain_subscription_after_its_messages => closing_a_topic_ends_a_plain_subscription_after_its_messages;
    publishing_to_a_closed_topic_is_refused_with_a_code_old_clients_know => publishing_to_a_closed_topic_is_refused_with_a_code_old_clients_know;
    a_plain_subscribe_to_a_closed_topic_is_refused => a_plain_subscribe_to_a_closed_topic_is_refused;
    deleting_a_topic_ends_subscriptions_and_removes_its_wal => deleting_a_topic_ends_subscriptions_and_removes_its_wal;
}

async fn closing_a_topic_ends_a_plain_subscription_after_its_messages(wire: Wire) {
    let (broker, handle) = broker_with_handle().await;
    let client = broker.connect(wire).await;
    let mut sub = client.subscribe(topic("game.1")).await.expect("subscribe");
    client.flush().await.expect("subscription established");

    handle
        .publish(topic("game.1"), Bytes::from_static(b"final score"))
        .await
        .expect("publish");
    handle
        .close_topic(&topic("game.1"), "game over")
        .await
        .expect("close");

    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"final score")
    );
    // The subscription is dropped on the broker: a new SUBSCRIBE is handled
    // afresh (and refused, the topic being closed) instead of being ignored
    // as a duplicate.
    let info = handle.topic_info(&topic("game.1")).await.expect("loaded");
    assert_eq!(info.subscribers, 0);
    assert_eq!(info.closed.as_deref(), Some("game over"));
    let _ = client.subscribe(topic("game.1")).await.expect("queued");
    assert_eq!(
        error_within(&client, Duration::from_secs(5)).await,
        Some(ErrorCode::NotAuthorized)
    );
    broker.shutdown().await;
}

async fn publishing_to_a_closed_topic_is_refused_with_a_code_old_clients_know(wire: Wire) {
    let (broker, handle) = broker_with_handle().await;
    handle
        .close_topic(&topic("game.2"), "game over")
        .await
        .expect("close");
    let client = broker.connect(wire).await;
    client
        .publish(topic("game.2"), Bytes::from_static(b"late move"))
        .await
        .expect("queued");
    let report = tokio::time::timeout(Duration::from_secs(5), client.next_error())
        .await
        .expect("error before the deadline")
        .expect("an error");
    // TOPIC_CLOSED (1010) is newer than this client's protocol: it gets the
    // closest older code, with the reason in the text.
    assert_eq!(report.code, ErrorCode::NotAuthorized);
    assert!(
        report.message.contains("topic is closed"),
        "{}",
        report.message
    );
    assert!(report.message.contains("game over"), "{}", report.message);
    broker.shutdown().await;
}

async fn a_plain_subscribe_to_a_closed_topic_is_refused(wire: Wire) {
    let (broker, handle) = broker_with_handle().await;
    handle
        .close_topic(&topic("game.3"), "game over")
        .await
        .expect("close");
    let client = broker.connect(wire).await;
    let _sub = client.subscribe(topic("game.3")).await.expect("queued");
    assert_eq!(
        error_within(&client, Duration::from_secs(5)).await,
        Some(ErrorCode::NotAuthorized)
    );
    broker.shutdown().await;
}

async fn deleting_a_topic_ends_subscriptions_and_removes_its_wal(wire: Wire) {
    let (broker, handle) = broker_with_handle().await;
    let client = broker.connect(wire).await;
    let _sub = client.subscribe(topic("game.4")).await.expect("subscribe");
    client.flush().await.expect("subscription established");
    handle
        .publish(topic("game.4"), Bytes::from_static(b"x"))
        .await
        .expect("publish");
    assert_eq!(wal_entries(&broker.wal_path(), "game.4").await.len(), 1);

    assert!(handle.delete_topic(&topic("game.4")).await.expect("delete"));
    assert!(!broker.wal_path().join("game.4").exists());
    assert!(handle.topic_info(&topic("game.4")).await.is_none());

    // The name is free again: a fresh subscription to a fresh topic works.
    let client = broker.connect(wire).await;
    let mut again = client.subscribe(topic("game.4")).await.expect("subscribe");
    client.flush().await.expect("subscription established");
    handle
        .publish(topic("game.4"), Bytes::from_static(b"new life"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut again).await.payload,
        Bytes::from_static(b"new life")
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn in_process_subscriptions_report_why_they_ended() {
    let (broker, handle) = broker_with_handle().await;
    let mut local = handle
        .subscribe_with(topic("game.5"), SubscribeOptions::new())
        .await
        .expect("subscribe");
    handle
        .publish(topic("game.5"), Bytes::from_static(b"last"))
        .await
        .expect("publish");
    handle
        .close_topic(&topic("game.5"), "game over")
        .await
        .expect("close");
    let last = tokio::time::timeout(Duration::from_secs(5), local.recv())
        .await
        .expect("in time")
        .expect("queued message first");
    assert_eq!(last.payload, Bytes::from_static(b"last"));
    assert!(local.recv().await.is_none());
    let end = local.end_reason().expect("ended by the broker");
    assert_eq!(end.code(), ErrorCode::TopicClosed);
    assert_eq!(end.reason(), "game over");

    let refused = handle
        .publish(topic("game.5"), Bytes::from_static(b"late"))
        .await;
    assert!(
        matches!(refused, Err(BrokerError::TopicClosed { .. })),
        "{refused:?}"
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn in_process_resume_replays_the_gap_and_continues_live() {
    let (broker, handle) = broker_with_handle().await;
    let mut ids = Vec::new();
    for body in ["a", "b", "c"] {
        ids.push(
            handle
                .publish(topic("feed"), Bytes::from(body))
                .await
                .expect("publish")
                .id,
        );
    }
    let mut local = handle
        .subscribe_with(topic("feed"), SubscribeOptions::new().resume_after(ids[0]))
        .await
        .expect("subscribe");
    handle
        .publish(topic("feed"), Bytes::from_static(b"d"))
        .await
        .expect("publish");
    let mut got = Vec::new();
    for _ in 0..3 {
        let message = tokio::time::timeout(Duration::from_secs(5), local.recv())
            .await
            .expect("in time")
            .expect("message");
        got.push(String::from_utf8_lossy(&message.payload).into_owned());
    }
    assert_eq!(got, ["b", "c", "d"]);
    broker.shutdown().await;
}

#[tokio::test]
async fn a_slow_in_process_subscriber_misses_nothing_on_a_durable_topic() {
    let (broker, handle) = broker_with_config(|mut c| {
        c.priority_channel_capacity = 4;
        c
    })
    .await;
    let mut local = handle
        .subscribe_with(topic("feed"), SubscribeOptions::new())
        .await
        .expect("subscribe");
    for i in 0..100u32 {
        handle
            .publish(topic("feed"), Bytes::from(i.to_string()))
            .await
            .expect("publish");
    }
    for i in 0..100u32 {
        let message = tokio::time::timeout(Duration::from_secs(5), local.recv())
            .await
            .expect("in time")
            .expect("message");
        assert_eq!(message.payload, Bytes::from(i.to_string()));
    }
    broker.shutdown().await;
}

#[tokio::test]
async fn create_and_release_topics() {
    let (broker, handle) = broker_with_handle().await;
    let info = handle.create_topic(&topic("made")).await.expect("create");
    assert_eq!(info.class, DeliveryClass::Durable);
    assert!(broker.wal_path().join("made").exists());
    assert!(handle.release_topic(&topic("made")).await);
    assert!(handle.topic_info(&topic("made")).await.is_none());
    // Releasing changes nothing on disk.
    assert!(broker.wal_path().join("made").exists());
    let receipt = handle
        .publish(topic("made"), Bytes::from_static(b"reloaded"))
        .await
        .expect("publish");
    assert!(receipt.id >= MessageId(0));
    broker.shutdown().await;
}

#[tokio::test]
async fn lifecycle_calls_are_refused_after_shutdown() {
    let (broker, handle) = broker_with_handle().await;
    broker.shutdown().await;
    assert!(matches!(
        handle.close_topic(&topic("t"), "x").await,
        Err(BrokerError::ShutDown)
    ));
    assert!(matches!(
        handle.delete_topic(&topic("t")).await,
        Err(BrokerError::ShutDown)
    ));
    assert!(matches!(
        handle.create_topic(&topic("t")).await,
        Err(BrokerError::ShutDown)
    ));
}
