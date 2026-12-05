//! The client's request-scoped API (`subscribe_with`, `unsubscribe`,
//! `publish_acked`, `start_publish`, `closed`, resume points) against a real
//! broker over both transports.

mod common;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::{topic, TestBroker, Wire};
use quicmq_broker::{
    async_trait, AuthError, Authenticator, BrokerHandle, CloseReason as BrokerCloseReason,
    ConnectionInfo, Denied, Hooks, Principal,
};
use quicmq_client::{
    ClientConfig, ClientError, CloseReason, QuicMQClient, ResumePoints, SubscribeOptions,
    Subscriber, SubscriptionEndReason, Transport, WebSocketOptions,
};
use quicmq_core::{ContentType, ErrorCode, Message, Priority, TopicName};

struct TokenIsId;

#[async_trait]
impl Authenticator for TokenIsId {
    async fn authenticate(&self, token: &[u8], _: &ConnectionInfo) -> Result<Principal, AuthError> {
        let id = std::str::from_utf8(token).map_err(|_| AuthError::new("token is not UTF-8"))?;
        Ok(Principal::user(id))
    }
}

/// Nothing under `secret.` may be published or subscribed to.
struct NoSecrets;

#[async_trait]
impl Hooks for NoSecrets {
    async fn authorize_subscribe(&self, _: &Principal, topic: &TopicName) -> Result<(), Denied> {
        refuse(topic)
    }
    async fn authorize_publish(&self, _: &Principal, topic: &TopicName) -> Result<(), Denied> {
        refuse(topic)
    }
}

fn refuse(topic: &TopicName) -> Result<(), Denied> {
    if topic.as_str().starts_with("secret.") {
        Err(Denied::new("secret"))
    } else {
        Ok(())
    }
}

async fn broker() -> (TestBroker, BrokerHandle) {
    let mut taken = None;
    let broker = TestBroker::start_with(
        |c| c,
        |b| {
            taken = Some(b.handle());
            b.with_authenticator(Arc::new(TokenIsId))
                .with_hooks(Arc::new(NoSecrets))
        },
    )
    .await;
    (broker, taken.expect("handle"))
}

async fn connect(broker: &TestBroker, wire: Wire, who: &'static str) -> QuicMQClient {
    let config = match wire {
        Wire::Quic => ClientConfig::new(broker.quic_addr),
        Wire::WebSocket => ClientConfig::new(broker.ws_addr)
            .with_transport(Transport::WebSocket(WebSocketOptions::default())),
    };
    QuicMQClient::connect(
        config
            .danger_accept_any_certificate()
            .with_auth_token(Bytes::from_static(who.as_bytes()))
            .with_request_timeout(Duration::from_secs(5)),
    )
    .await
    .expect("connect")
}

async fn next(sub: &mut Subscriber) -> Result<Message, ClientError> {
    tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .expect("the subscriber answers before the deadline")
}

async fn body(sub: &mut Subscriber) -> String {
    let message = next(sub).await.expect("a message");
    String::from_utf8_lossy(&message.payload).into_owned()
}

async fn publish(handle: &BrokerHandle, name: &str, body: &str) -> quicmq_core::MessageId {
    handle
        .publish(topic(name), Bytes::copy_from_slice(body.as_bytes()))
        .await
        .expect("publish")
        .id
}

both_transports! {
    subscribe_with_is_live_when_it_returns_and_acks_carry_the_message_id => subscribe_with_is_live_when_it_returns_and_acks_carry_the_message_id;
    refusals_name_their_request => refusals_name_their_request;
    pipelined_publishes_keep_their_order_and_their_verdicts => pipelined_publishes_keep_their_order_and_their_verdicts;
    unsubscribe_and_dropping_a_subscriber_stop_delivery => unsubscribe_and_dropping_a_subscriber_stop_delivery;
    broker_ends_are_reported_with_their_reason => broker_ends_are_reported_with_their_reason;
    a_new_connection_resumes_from_the_tracked_points => a_new_connection_resumes_from_the_tracked_points;
    a_lagging_subscriber_ends_and_resumes_without_a_gap => a_lagging_subscriber_ends_and_resumes_without_a_gap;
    a_second_subscription_replaces_the_first => a_second_subscription_replaces_the_first;
    closed_reports_why => closed_reports_why;
}

async fn subscribe_with_is_live_when_it_returns_and_acks_carry_the_message_id(wire: Wire) {
    let (broker, _handle) = broker().await;
    let alice = connect(&broker, wire, "alice").await;
    let bob = connect(&broker, wire, "bob").await;
    let mut sub = alice
        .subscribe_with(topic("news"), SubscribeOptions::new())
        .await
        .expect("subscribe");
    assert!(!sub.is_ephemeral());
    let id = bob
        .publish_acked(
            topic("news"),
            Bytes::from_static(b"hello"),
            ContentType::Raw,
            Priority::Normal,
        )
        .await
        .expect("acknowledged");
    let message = next(&mut sub).await.expect("delivered");
    assert_eq!(message.id, id);
    assert_eq!(sub.last_msg_id(), Some(id));
    broker.shutdown().await;
}

async fn refusals_name_their_request(wire: Wire) {
    let (broker, _handle) = broker().await;
    let client = connect(&broker, wire, "carol").await;
    match client
        .subscribe_with(topic("secret.plans"), SubscribeOptions::new())
        .await
    {
        Err(ClientError::Rejected { code, message }) => {
            assert_eq!(code, ErrorCode::NotAuthorized);
            assert!(message.contains("secret"), "{message}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    match client
        .publish_acked(
            topic("secret.plans"),
            Bytes::new(),
            ContentType::Raw,
            Priority::Normal,
        )
        .await
    {
        Err(ClientError::Rejected { code, .. }) => assert_eq!(code, ErrorCode::NotAuthorized),
        other => panic!("expected a refusal, got {other:?}"),
    }
    // Refusals of request-scoped operations do not reach next_error.
    assert!(
        tokio::time::timeout(Duration::from_millis(100), client.next_error())
            .await
            .is_err()
    );
    broker.shutdown().await;
}

async fn pipelined_publishes_keep_their_order_and_their_verdicts(wire: Wire) {
    let (broker, handle) = broker().await;
    let client = connect(&broker, wire, "dave").await;
    let mut local = handle
        .subscribe_with(topic("orders"), quicmq_broker::SubscribeOptions::new())
        .await
        .expect("local subscription");
    let mut acks = Vec::new();
    for i in 0..50u32 {
        let name = if i == 25 { "secret.x" } else { "orders" };
        acks.push(
            client
                .start_publish(
                    topic(name),
                    Bytes::from(i.to_string()),
                    ContentType::Raw,
                    Priority::Normal,
                )
                .await
                .expect("queued"),
        );
    }
    let mut ids = Vec::new();
    for (i, ack) in acks.into_iter().enumerate() {
        match ack.await {
            Ok(id) => ids.push(id),
            Err(ClientError::Rejected { code, .. }) => {
                assert_eq!(i, 25);
                assert_eq!(code, ErrorCode::NotAuthorized);
            }
            Err(e) => panic!("publish {i}: {e}"),
        }
    }
    assert_eq!(ids.len(), 49);
    assert!(
        ids.windows(2).all(|w| w[0] < w[1]),
        "ids follow publish order"
    );
    for i in (0..50u32).filter(|i| *i != 25) {
        let message = tokio::time::timeout(Duration::from_secs(5), local.recv())
            .await
            .expect("in time")
            .expect("message");
        assert_eq!(message.payload, Bytes::from(i.to_string()));
    }
    broker.shutdown().await;
}

async fn unsubscribe_and_dropping_a_subscriber_stop_delivery(wire: Wire) {
    let (broker, handle) = broker().await;
    let client = connect(&broker, wire, "erin").await;
    let mut sub = client
        .subscribe_with(topic("a"), SubscribeOptions::new())
        .await
        .expect("subscribe");
    client.unsubscribe(&topic("a")).await.expect("unsubscribed");
    assert!(matches!(
        next(&mut sub).await,
        Err(ClientError::SubscriptionEnded(
            SubscriptionEndReason::Unsubscribed
        ))
    ));
    assert_eq!(
        handle
            .publish(topic("a"), Bytes::new())
            .await
            .expect("publish")
            .delivered,
        0
    );

    let dropped = client
        .subscribe_with(topic("b"), SubscribeOptions::new())
        .await
        .expect("subscribe");
    drop(dropped);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let info = handle.topic_info(&topic("b")).await.expect("loaded");
        if info.subscribers == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "dropping unsubscribes"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    broker.shutdown().await;
}

async fn broker_ends_are_reported_with_their_reason(wire: Wire) {
    let (broker, handle) = broker().await;
    let client = connect(&broker, wire, "frank").await;
    let mut closing = client
        .subscribe_with(topic("match.1"), SubscribeOptions::new())
        .await
        .expect("subscribe");
    let mut revoked = client
        .subscribe_with(topic("match.2"), SubscribeOptions::new())
        .await
        .expect("subscribe");
    publish(&handle, "match.1", "last").await;
    handle
        .close_topic(&topic("match.1"), "match over")
        .await
        .expect("close");
    assert_eq!(body(&mut closing).await, "last");
    match next(&mut closing).await {
        Err(ClientError::SubscriptionEnded(SubscriptionEndReason::Broker { code, reason })) => {
            assert_eq!(code, ErrorCode::TopicClosed.as_u16());
            assert_eq!(reason, "match over");
        }
        other => panic!("expected the topic-closed end, got {other:?}"),
    }
    assert_eq!(
        handle.drop_principal_subscription("frank", &topic("match.2"), "left"),
        1
    );
    match next(&mut revoked).await {
        Err(ClientError::SubscriptionEnded(SubscriptionEndReason::Broker { code, .. })) => {
            assert_eq!(code, ErrorCode::SubscriptionRevoked.as_u16());
        }
        other => panic!("expected the revoked end, got {other:?}"),
    }
    // The connection is still fine.
    client
        .publish_acked(
            topic("ok"),
            Bytes::new(),
            ContentType::Raw,
            Priority::Normal,
        )
        .await
        .expect("still connected");
    broker.shutdown().await;
}

async fn a_new_connection_resumes_from_the_tracked_points(wire: Wire) {
    let (broker, handle) = broker().await;
    let points = ResumePoints::new();
    let first = connect(&broker, wire, "gina").await;
    let mut sub = first
        .subscribe_with(topic("match.5"), SubscribeOptions::new().track(&points))
        .await
        .expect("subscribe");
    publish(&handle, "match.5", "a").await;
    publish(&handle, "match.5", "b").await;
    assert_eq!(body(&mut sub).await, "a");
    assert_eq!(body(&mut sub).await, "b");
    // Disconnect, miss two messages, reconnect.
    drop(sub);
    drop(first);
    publish(&handle, "match.5", "c").await;
    publish(&handle, "match.5", "d").await;
    let second = connect(&broker, wire, "gina").await;
    let mut sub = second
        .subscribe_with(topic("match.5"), SubscribeOptions::new().track(&points))
        .await
        .expect("resubscribe");
    publish(&handle, "match.5", "e").await;
    assert_eq!(body(&mut sub).await, "c");
    assert_eq!(body(&mut sub).await, "d");
    assert_eq!(body(&mut sub).await, "e");
    assert_eq!(points.get(&topic("match.5")), sub.last_msg_id());
    broker.shutdown().await;
}

async fn a_lagging_subscriber_ends_and_resumes_without_a_gap(wire: Wire) {
    let (broker, handle) = broker().await;
    let client = connect(&broker, wire, "hank").await;
    let mut sub = client
        .subscribe_with(topic("burst"), SubscribeOptions::new().with_capacity(2))
        .await
        .expect("subscribe");
    for i in 0..20u32 {
        publish(&handle, "burst", &i.to_string()).await;
    }
    let mut got = Vec::new();
    loop {
        match next(&mut sub).await {
            Ok(message) => got.push(String::from_utf8_lossy(&message.payload).into_owned()),
            Err(ClientError::SubscriptionEnded(SubscriptionEndReason::Lagged)) => break,
            Err(e) => panic!("unexpected end: {e}"),
        }
    }
    assert!(got.len() < 20, "the queue of 2 overflowed");
    let resume = sub.last_msg_id().expect("received something");
    let mut sub = client
        .subscribe_with(topic("burst"), SubscribeOptions::new().resume_after(resume))
        .await
        .expect("resubscribe");
    while got.len() < 20 {
        got.push(body(&mut sub).await);
    }
    let expected: Vec<String> = (0..20u32).map(|i| i.to_string()).collect();
    assert_eq!(got, expected);
    broker.shutdown().await;
}

async fn a_second_subscription_replaces_the_first(wire: Wire) {
    let (broker, handle) = broker().await;
    let client = connect(&broker, wire, "ivy").await;
    let mut old = client
        .subscribe_with(topic("t"), SubscribeOptions::new())
        .await
        .expect("subscribe");
    let mut new = client
        .subscribe_with(topic("t"), SubscribeOptions::new())
        .await
        .expect("subscribe again");
    assert!(matches!(
        next(&mut old).await,
        Err(ClientError::SubscriptionEnded(
            SubscriptionEndReason::Replaced
        ))
    ));
    publish(&handle, "t", "only once").await;
    assert_eq!(body(&mut new).await, "only once");
    drop(old);
    publish(&handle, "t", "still live").await;
    assert_eq!(body(&mut new).await, "still live");
    broker.shutdown().await;
}

async fn closed_reports_why(wire: Wire) {
    let (broker, handle) = broker().await;
    let kicked = connect(&broker, wire, "jack").await;
    kicked
        .publish_acked(topic("x"), Bytes::new(), ContentType::Raw, Priority::Normal)
        .await
        .expect("request-scoped");
    let reason = BrokerCloseReason::with_code(4001, "signed out").expect("code");
    assert_eq!(handle.close_principal("jack", reason), 1);
    let closed = tokio::time::timeout(Duration::from_secs(5), kicked.closed())
        .await
        .expect("closes in time");
    assert_eq!(
        closed,
        CloseReason::Broker {
            code: 4001,
            reason: "signed out".to_string()
        }
    );
    assert!(kicked.is_closed());
    assert!(matches!(
        kicked
            .publish_acked(topic("x"), Bytes::new(), ContentType::Raw, Priority::Normal)
            .await,
        Err(ClientError::ConnectionClosed)
    ));

    let local = connect(&broker, wire, "kim").await;
    local.close();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), local.closed())
            .await
            .expect("closes in time"),
        CloseReason::Local
    );

    let leaving = connect(&broker, wire, "lee").await;
    leaving
        .publish_acked(topic("x"), Bytes::new(), ContentType::Raw, Priority::Normal)
        .await
        .expect("request-scoped");
    broker.shutdown().await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), leaving.closed())
            .await
            .expect("closes in time")
            .code(),
        Some(ErrorCode::ShuttingDown.as_u16())
    );
}

/// `next_error` reports the errors received before the end, then `None`
/// once the connection has ended.
#[tokio::test]
async fn next_error_ends_when_the_connection_ends() {
    for wire in [Wire::Quic, Wire::WebSocket] {
        let (broker, handle) = broker().await;
        let client = connect(&broker, wire, "mona").await;
        // A plain publish the hooks refuse: its ERROR answers no request.
        client
            .publish(topic("secret.x"), Bytes::new())
            .await
            .expect("queued");
        client.flush().await.expect("processed");
        assert_eq!(
            handle.close_principal("mona", BrokerCloseReason::new("bye")),
            1
        );
        let first = tokio::time::timeout(Duration::from_secs(5), client.next_error())
            .await
            .expect("in time");
        assert_eq!(first.map(|r| r.code), Some(ErrorCode::NotAuthorized));
        let end = tokio::time::timeout(Duration::from_secs(5), client.next_error())
            .await
            .expect("ends in time");
        assert!(end.is_none(), "{wire:?}: {end:?}");
        broker.shutdown().await;
    }
}
