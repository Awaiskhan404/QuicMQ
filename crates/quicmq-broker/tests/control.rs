//! Embedder control of live connections (`BrokerHandle::close_connection`,
//! `close_principal`, `drop_subscription`) and `GOAWAY`, over both transports.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::{eventually, topic, RawConn, TestBroker, Wire};
use quicmq_broker::{
    async_trait, AuthError, Authenticator, BrokerHandle, CloseReason, ConnectionInfo, Hooks,
    Principal,
};
use quicmq_client::{ClientConfig, QuicMQClient, Transport, WebSocketOptions};
use quicmq_core::{ContentType, ErrorCode, Frame, Priority};

/// The token text is the principal id.
struct TokenIsId;

#[async_trait]
impl Authenticator for TokenIsId {
    async fn authenticate(&self, token: &[u8], _: &ConnectionInfo) -> Result<Principal, AuthError> {
        let id = std::str::from_utf8(token).map_err(|_| AuthError::new("token is not UTF-8"))?;
        Ok(Principal::user(id))
    }
}

/// Counts disconnects.
#[derive(Default)]
struct CountDisconnects(AtomicUsize);

#[async_trait]
impl Hooks for CountDisconnects {
    async fn on_disconnect(&self, _: &Principal, _: &ConnectionInfo) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

async fn broker() -> (TestBroker, BrokerHandle, Arc<CountDisconnects>) {
    let hooks = Arc::new(CountDisconnects::default());
    let mut taken = None;
    let installed = Arc::clone(&hooks);
    let broker = TestBroker::start_with(
        |c| c,
        |b| {
            taken = Some(b.handle());
            b.with_authenticator(Arc::new(TokenIsId))
                .with_hooks(installed)
        },
    )
    .await;
    (broker, taken.expect("handle"), hooks)
}

/// A raw connection authenticated as `who`.
async fn raw_as(broker: &TestBroker, wire: Wire, who: &'static str) -> RawConn {
    let mut raw = RawConn::connect(broker, wire).await;
    raw.send(&Frame::Auth {
        token: Bytes::from_static(who.as_bytes()),
    })
    .await;
    match raw.next_frame().await {
        Some(Frame::AuthOk { principal_id }) => assert_eq!(principal_id, who),
        other => panic!("expected AUTH_OK, got {other:?}"),
    }
    raw
}

/// Marks a raw connection as request-scoped and waits for the ack.
async fn become_request_scoped(raw: &mut RawConn) {
    raw.send(&Frame::PublishReq {
        request_id: 1,
        topic: topic("hello"),
        content_type: ContentType::Raw,
        priority: Priority::Normal,
        payload: Bytes::new(),
    })
    .await;
    assert!(matches!(
        raw.next_frame().await,
        Some(Frame::PublishOk { request_id: 1, .. })
    ));
}

fn client_config(broker: &TestBroker, wire: Wire, token: &'static str) -> ClientConfig {
    let base = match wire {
        Wire::Quic => ClientConfig::new(broker.quic_addr),
        Wire::WebSocket => ClientConfig::new(broker.ws_addr)
            .with_transport(Transport::WebSocket(WebSocketOptions::default())),
    };
    base.danger_accept_any_certificate()
        .with_auth_token(Bytes::from_static(token.as_bytes()))
}

both_transports! {
    closing_a_principal_sends_goaway_then_closes => closing_a_principal_sends_goaway_then_closes;
    closing_a_plain_client_just_closes_it => closing_a_plain_client_just_closes_it;
    dropping_a_subscription_ends_it_and_keeps_the_connection => dropping_a_subscription_ends_it_and_keeps_the_connection;
    shutdown_sends_goaway_to_request_scoped_clients => shutdown_sends_goaway_to_request_scoped_clients;
}

async fn closing_a_principal_sends_goaway_then_closes(wire: Wire) {
    let (broker, handle, hooks) = broker().await;
    let mut alice = raw_as(&broker, wire, "alice").await;
    let mut bob = raw_as(&broker, wire, "bob").await;
    become_request_scoped(&mut alice).await;
    assert_eq!(handle.connections_of("alice").len(), 1);
    assert_eq!(handle.connection_count(), 2);

    let reason = CloseReason::with_code(4001, "signed out").expect("app code");
    assert_eq!(handle.close_principal("alice", reason), 1);
    assert_eq!(
        alice.next_frame().await,
        Some(Frame::GoAway {
            code: 4001,
            reason: "signed out".to_string(),
        })
    );
    alice.expect_closed().await;
    if wire == Wire::Quic {
        assert_eq!(alice.quic_close_code(), Some(4001));
    }
    assert!(eventually(|| hooks.0.load(Ordering::SeqCst) == 1).await);
    assert!(handle.connections_of("alice").is_empty());

    // Bob is untouched.
    become_request_scoped(&mut bob).await;
    assert_eq!(handle.close_principal("nobody", CloseReason::new("x")), 0);
    broker.shutdown().await;
}

async fn closing_a_plain_client_just_closes_it(wire: Wire) {
    let (broker, handle, _hooks) = broker().await;
    let client = QuicMQClient::connect(client_config(&broker, wire, "carol"))
        .await
        .expect("connect");
    let mut sub = client.subscribe(topic("news")).await.expect("subscribe");
    client.flush().await.expect("live");
    let id = handle.connections_of("carol")[0].id;
    assert!(handle.close_connection(id, CloseReason::new("revoked")));
    let ended = tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .expect("ends in time");
    assert!(ended.is_err(), "the connection closed");
    assert!(!handle.close_connection(id, CloseReason::new("again")));
    broker.shutdown().await;
}

async fn dropping_a_subscription_ends_it_and_keeps_the_connection(wire: Wire) {
    let (broker, handle, _hooks) = broker().await;
    let mut dave = raw_as(&broker, wire, "dave").await;
    dave.send(&Frame::SubscribeReq {
        request_id: 3,
        topic: topic("match.7"),
        resume_after: None,
    })
    .await;
    assert!(matches!(
        dave.next_stream_frame().await,
        Some(Frame::SubscribeOk { request_id: 3, .. })
    ));
    handle
        .publish(topic("match.7"), Bytes::from_static(b"queued"))
        .await
        .expect("publish");
    assert_eq!(
        handle.drop_principal_subscription("dave", &topic("match.7"), "left the match"),
        1
    );
    assert!(matches!(
        dave.next_stream_frame().await,
        Some(Frame::Deliver { .. })
    ));
    assert_eq!(
        dave.next_stream_frame().await,
        Some(Frame::SubscriptionEnd {
            topic: topic("match.7"),
            code: ErrorCode::SubscriptionRevoked.as_u16(),
            reason: "left the match".to_string(),
        })
    );
    let gone = {
        let handle = handle.clone();
        async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                let info = handle.topic_info(&topic("match.7")).await;
                if info.is_some_and(|i| i.subscribers == 0) {
                    return true;
                }
                if tokio::time::Instant::now() > deadline {
                    return false;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    };
    assert!(gone.await, "the broker dropped the subscription");
    // Still connected, and free to subscribe again.
    dave.send(&Frame::PublishReq {
        request_id: 4,
        topic: topic("other"),
        content_type: ContentType::Raw,
        priority: Priority::Normal,
        payload: Bytes::new(),
    })
    .await;
    loop {
        match dave.next_frame().await {
            Some(Frame::PublishOk { request_id: 4, .. }) => break,
            Some(_) => continue,
            None => panic!("connection ended"),
        }
    }
    broker.shutdown().await;
}

async fn shutdown_sends_goaway_to_request_scoped_clients(wire: Wire) {
    let (broker, _handle, _hooks) = broker().await;
    let mut erin = raw_as(&broker, wire, "erin").await;
    become_request_scoped(&mut erin).await;
    let shutdown = tokio::spawn(broker.shutdown());
    assert_eq!(
        erin.next_frame().await,
        Some(Frame::GoAway {
            code: ErrorCode::ShuttingDown.as_u16(),
            reason: "broker shutting down".to_string(),
        })
    );
    erin.expect_closed().await;
    if wire == Wire::Quic {
        assert_eq!(
            erin.quic_close_code(),
            Some(u64::from(ErrorCode::ShuttingDown.as_u16()))
        );
    }
    shutdown.await.expect("shutdown completes");
}

#[tokio::test]
async fn a_hook_may_close_the_connection_it_is_told_about() {
    struct CloseOnConnect {
        handle: std::sync::OnceLock<BrokerHandle>,
    }
    #[async_trait]
    impl Hooks for CloseOnConnect {
        async fn on_connect(&self, principal: &Principal, connection: &ConnectionInfo) {
            if principal.id() == "banned" {
                if let Some(handle) = self.handle.get() {
                    handle.close_connection(connection.id, CloseReason::new("banned"));
                }
            }
        }
    }
    let hooks = Arc::new(CloseOnConnect {
        handle: std::sync::OnceLock::new(),
    });
    let installed = Arc::clone(&hooks);
    let broker = TestBroker::start_with(
        |c| c,
        |b| {
            let _ = hooks.handle.set(b.handle());
            b.with_authenticator(Arc::new(TokenIsId))
                .with_hooks(installed)
        },
    )
    .await;
    let mut raw = RawConn::connect(&broker, Wire::Quic).await;
    raw.send(&Frame::Auth {
        token: Bytes::from_static(b"banned"),
    })
    .await;
    raw.expect_closed().await;
    assert_eq!(
        raw.quic_close_code(),
        Some(u64::from(ErrorCode::ConnectionClosed.as_u16()))
    );
    broker.shutdown().await;
}
