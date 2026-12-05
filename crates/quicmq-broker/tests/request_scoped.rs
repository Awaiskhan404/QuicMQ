//! The request-scoped frames (SUBSCRIBE_REQ / SUBSCRIBE_OK, UNSUBSCRIBE /
//! UNSUBSCRIBE_OK, PUBLISH_REQ / PUBLISH_OK, ERROR with a request id,
//! SUBSCRIPTION_END), driven with raw frames over both transports.

mod common;

use std::time::Duration;

use bytes::Bytes;
use common::{topic, RawConn, TestBroker, Wire};
use quicmq_broker::{async_trait, BrokerHandle, Denied, Hooks, Principal};
use quicmq_core::{ContentType, ErrorCode, Frame, MessageId, Priority, TopicName};

/// Refuses publishing to and subscribing to anything under `secret.`.
struct NoSecrets;

#[async_trait]
impl Hooks for NoSecrets {
    async fn authorize_subscribe(&self, _: &Principal, topic: &TopicName) -> Result<(), Denied> {
        refuse_secret(topic)
    }

    async fn authorize_publish(&self, _: &Principal, topic: &TopicName) -> Result<(), Denied> {
        refuse_secret(topic)
    }
}

fn refuse_secret(topic: &TopicName) -> Result<(), Denied> {
    if topic.as_str().starts_with("secret.") {
        Err(Denied::new("secret"))
    } else {
        Ok(())
    }
}

async fn broker() -> (TestBroker, BrokerHandle) {
    let mut taken = None;
    let broker = TestBroker::start_with(
        |mut c| {
            c.max_payload_bytes = 1024;
            c
        },
        |broker| {
            taken = Some(broker.handle());
            broker.with_hooks(std::sync::Arc::new(NoSecrets))
        },
    )
    .await;
    (broker, taken.expect("handle"))
}

fn publish_req(request_id: u32, name: &str, body: &'static [u8]) -> Frame {
    Frame::PublishReq {
        request_id,
        topic: topic(name),
        content_type: ContentType::Raw,
        priority: Priority::Normal,
        payload: Bytes::from_static(body),
    }
}

/// The next control frame that is not a delivery (over WebSocket deliveries
/// share the socket).
async fn next_control(raw: &mut RawConn) -> Frame {
    loop {
        match raw.next_frame().await {
            Some(Frame::Deliver { .. } | Frame::SubscribeOk { .. }) => continue,
            Some(frame) => return frame,
            None => panic!("connection ended"),
        }
    }
}

both_transports! {
    pipelined_publishes_are_each_acknowledged_or_refused_by_request_id => pipelined_publishes_are_each_acknowledged_or_refused_by_request_id;
    subscribe_ok_opens_the_subscription_stream_and_precedes_deliveries => subscribe_ok_opens_the_subscription_stream_and_precedes_deliveries;
    a_denied_subscribe_request_names_its_request => a_denied_subscribe_request_names_its_request;
    unsubscribe_stops_delivery_and_is_confirmed => unsubscribe_stops_delivery_and_is_confirmed;
    a_closed_topic_ends_the_subscription_with_subscription_end => a_closed_topic_ends_the_subscription_with_subscription_end;
    resume_replays_the_gap_then_continues_live => resume_replays_the_gap_then_continues_live;
    resuming_a_closed_topic_delivers_the_rest_then_ends => resuming_a_closed_topic_delivers_the_rest_then_ends;
    a_second_subscribe_request_replaces_the_first => a_second_subscribe_request_replaces_the_first;
}

async fn pipelined_publishes_are_each_acknowledged_or_refused_by_request_id(wire: Wire) {
    let (broker, handle) = broker().await;
    handle
        .close_topic(&topic("closed.t"), "done")
        .await
        .expect("close");
    let mut raw = RawConn::connect(&broker, wire).await;
    // Sent back to back, without waiting for any reply.
    raw.send(&publish_req(1, "open.t", b"one")).await;
    raw.send(&publish_req(2, "secret.t", b"two")).await;
    raw.send(&publish_req(3, "closed.t", b"three")).await;
    raw.send(&Frame::PublishReq {
        request_id: 4,
        topic: topic("open.t"),
        content_type: ContentType::Raw,
        priority: Priority::Normal,
        payload: Bytes::from(vec![0u8; 2048]),
    })
    .await;
    raw.send(&publish_req(5, "open.t", b"five")).await;

    let mut acks = Vec::new();
    let mut errors = Vec::new();
    for _ in 0..5 {
        match next_control(&mut raw).await {
            Frame::PublishOk { request_id, msg_id } => acks.push((request_id, msg_id)),
            Frame::Error {
                code,
                request_id: Some(request_id),
                ..
            } => errors.push((request_id, code)),
            other => panic!("unexpected reply {other:?}"),
        }
    }
    assert_eq!(acks.iter().map(|(r, _)| *r).collect::<Vec<_>>(), [1, 5]);
    assert!(acks[0].1 < acks[1].1, "ids follow publish order");
    errors.sort_by_key(|(r, _)| *r);
    assert_eq!(
        errors,
        [
            (2, ErrorCode::NotAuthorized),
            (3, ErrorCode::TopicClosed),
            (4, ErrorCode::PayloadTooLarge),
        ]
    );
    broker.shutdown().await;
}

async fn subscribe_ok_opens_the_subscription_stream_and_precedes_deliveries(wire: Wire) {
    let (broker, handle) = broker().await;
    let mut raw = RawConn::connect(&broker, wire).await;
    raw.send(&Frame::SubscribeReq {
        request_id: 7,
        topic: topic("news"),
        resume_after: None,
    })
    .await;
    assert_eq!(
        raw.next_stream_frame().await,
        Some(Frame::SubscribeOk {
            request_id: 7,
            topic: topic("news"),
            ephemeral: false,
        })
    );
    // Live once SUBSCRIBE_OK is seen: no PING round trip needed.
    let receipt = handle
        .publish(topic("news"), Bytes::from_static(b"hello"))
        .await
        .expect("publish");
    assert_eq!(receipt.delivered, 1);
    match raw.next_stream_frame().await {
        Some(Frame::Deliver {
            msg_id, payload, ..
        }) => {
            assert_eq!(msg_id, receipt.id);
            assert_eq!(payload, Bytes::from_static(b"hello"));
        }
        other => panic!("expected a delivery, got {other:?}"),
    }
    broker.shutdown().await;
}

async fn a_denied_subscribe_request_names_its_request(wire: Wire) {
    let (broker, _handle) = broker().await;
    let mut raw = RawConn::connect(&broker, wire).await;
    raw.send(&Frame::SubscribeReq {
        request_id: 42,
        topic: topic("secret.plans"),
        resume_after: None,
    })
    .await;
    match next_control(&mut raw).await {
        Frame::Error {
            code,
            request_id,
            message,
        } => {
            assert_eq!(code, ErrorCode::NotAuthorized);
            assert_eq!(request_id, Some(42));
            assert!(message.contains("secret"), "{message}");
        }
        other => panic!("expected an error, got {other:?}"),
    }
    broker.shutdown().await;
}

async fn unsubscribe_stops_delivery_and_is_confirmed(wire: Wire) {
    let (broker, handle) = broker().await;
    let mut raw = RawConn::connect(&broker, wire).await;
    raw.send(&Frame::SubscribeReq {
        request_id: 1,
        topic: topic("news"),
        resume_after: None,
    })
    .await;
    assert!(matches!(
        raw.next_stream_frame().await,
        Some(Frame::SubscribeOk { request_id: 1, .. })
    ));
    raw.send(&Frame::Unsubscribe {
        request_id: 2,
        topic: topic("news"),
    })
    .await;
    assert_eq!(
        next_control(&mut raw).await,
        Frame::UnsubscribeOk {
            request_id: 2,
            topic: topic("news"),
        }
    );
    let receipt = handle
        .publish(topic("news"), Bytes::from_static(b"nobody listens"))
        .await
        .expect("publish");
    assert_eq!(receipt.delivered, 0);
    // Unsubscribing again is confirmed too.
    raw.send(&Frame::Unsubscribe {
        request_id: 3,
        topic: topic("news"),
    })
    .await;
    assert!(matches!(
        next_control(&mut raw).await,
        Frame::UnsubscribeOk { request_id: 3, .. }
    ));
    broker.shutdown().await;
}

async fn a_closed_topic_ends_the_subscription_with_subscription_end(wire: Wire) {
    let (broker, handle) = broker().await;
    let mut raw = RawConn::connect(&broker, wire).await;
    raw.send(&Frame::SubscribeReq {
        request_id: 1,
        topic: topic("match.9"),
        resume_after: None,
    })
    .await;
    assert!(matches!(
        raw.next_stream_frame().await,
        Some(Frame::SubscribeOk { .. })
    ));
    handle
        .publish(topic("match.9"), Bytes::from_static(b"winner"))
        .await
        .expect("publish");
    handle
        .close_topic(&topic("match.9"), "match over")
        .await
        .expect("close");
    assert!(matches!(
        raw.next_stream_frame().await,
        Some(Frame::Deliver { .. })
    ));
    assert_eq!(
        raw.next_stream_frame().await,
        Some(Frame::SubscriptionEnd {
            topic: topic("match.9"),
            code: ErrorCode::TopicClosed.as_u16(),
            reason: "match over".to_string(),
        })
    );
    if wire == Wire::Quic {
        assert_eq!(raw.next_stream_frame().await, None, "the stream finishes");
    }
    // The connection itself stays usable.
    raw.send(&publish_req(9, "other", b"x")).await;
    assert!(matches!(
        next_control(&mut raw).await,
        Frame::PublishOk { request_id: 9, .. }
    ));
    broker.shutdown().await;
}

async fn resume_replays_the_gap_then_continues_live(wire: Wire) {
    let (broker, handle) = broker().await;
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
    let mut raw = RawConn::connect(&broker, wire).await;
    raw.send(&Frame::SubscribeReq {
        request_id: 5,
        topic: topic("feed"),
        resume_after: Some(ids[0]),
    })
    .await;
    assert!(matches!(
        raw.next_stream_frame().await,
        Some(Frame::SubscribeOk {
            request_id: 5,
            ephemeral: false,
            ..
        })
    ));
    handle
        .publish(topic("feed"), Bytes::from_static(b"d"))
        .await
        .expect("publish");
    let mut got = Vec::new();
    for _ in 0..3 {
        match raw.next_stream_frame().await {
            Some(Frame::Deliver { payload, .. }) => {
                got.push(String::from_utf8_lossy(&payload).into_owned())
            }
            other => panic!("expected a delivery, got {other:?}"),
        }
    }
    assert_eq!(got, ["b", "c", "d"]);
    broker.shutdown().await;
}

async fn resuming_a_closed_topic_delivers_the_rest_then_ends(wire: Wire) {
    let (broker, handle) = broker().await;
    let first = handle
        .publish(topic("match.3"), Bytes::from_static(b"move"))
        .await
        .expect("publish")
        .id;
    handle
        .publish(topic("match.3"), Bytes::from_static(b"result"))
        .await
        .expect("publish");
    handle
        .close_topic(&topic("match.3"), "match over")
        .await
        .expect("close");

    let mut raw = RawConn::connect(&broker, wire).await;
    raw.send(&Frame::SubscribeReq {
        request_id: 1,
        topic: topic("match.3"),
        resume_after: Some(first),
    })
    .await;
    assert!(matches!(
        raw.next_stream_frame().await,
        Some(Frame::SubscribeOk { .. })
    ));
    assert!(matches!(
        raw.next_stream_frame().await,
        Some(Frame::Deliver { ref payload, .. }) if payload == &Bytes::from_static(b"result")
    ));
    assert!(matches!(
        raw.next_stream_frame().await,
        Some(Frame::SubscriptionEnd { code, .. }) if code == ErrorCode::TopicClosed.as_u16()
    ));
    broker.shutdown().await;
}

async fn a_second_subscribe_request_replaces_the_first(wire: Wire) {
    let (broker, handle) = broker().await;
    let mut raw = RawConn::connect(&broker, wire).await;
    let first = handle
        .publish(topic("feed"), Bytes::from_static(b"a"))
        .await
        .expect("publish")
        .id;
    raw.send(&Frame::SubscribeReq {
        request_id: 1,
        topic: topic("feed"),
        resume_after: None,
    })
    .await;
    assert!(matches!(
        raw.next_stream_frame().await,
        Some(Frame::SubscribeOk { request_id: 1, .. })
    ));
    handle
        .publish(topic("feed"), Bytes::from_static(b"b"))
        .await
        .expect("publish");
    raw.send(&Frame::SubscribeReq {
        request_id: 2,
        topic: topic("feed"),
        resume_after: Some(first),
    })
    .await;
    // Over QUIC the replacement gets a stream of its own.
    if let RawConn::Quic { delivery, .. } = &mut raw {
        *delivery = None;
    }
    let mut saw_ok = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match raw.next_stream_frame().await {
            Some(Frame::SubscribeOk { request_id: 2, .. }) => saw_ok = true,
            Some(Frame::Deliver { payload, .. }) if saw_ok => {
                assert_eq!(payload, Bytes::from_static(b"b"));
                break;
            }
            Some(_) => continue,
            None => panic!("connection ended"),
        }
    }
    assert!(saw_ok);
    let info = handle.topic_info(&topic("feed")).await.expect("loaded");
    assert_eq!(info.subscribers, 1, "the first subscription is gone");
    broker.shutdown().await;
}

#[tokio::test]
async fn resume_on_an_ephemeral_topic_is_served_live_and_says_so() {
    let mut taken = None;
    let broker = TestBroker::start_with(
        |mut c| {
            c.delivery_classes =
                quicmq_broker::DeliveryClassRules::new(quicmq_broker::DeliveryClass::Ephemeral);
            c
        },
        |b| {
            taken = Some(b.handle());
            b
        },
    )
    .await;
    let handle = taken.expect("handle");
    handle
        .publish(topic("chat"), Bytes::from_static(b"before"))
        .await
        .expect("publish");
    let mut raw = RawConn::connect(&broker, Wire::Quic).await;
    raw.send(&Frame::SubscribeReq {
        request_id: 1,
        topic: topic("chat"),
        resume_after: Some(MessageId(0)),
    })
    .await;
    assert!(matches!(
        raw.next_stream_frame().await,
        Some(Frame::SubscribeOk {
            ephemeral: true,
            ..
        })
    ));
    handle
        .publish(topic("chat"), Bytes::from_static(b"after"))
        .await
        .expect("publish");
    assert!(matches!(
        raw.next_stream_frame().await,
        Some(Frame::Deliver { ref payload, .. }) if payload == &Bytes::from_static(b"after")
    ));
    broker.shutdown().await;
}
