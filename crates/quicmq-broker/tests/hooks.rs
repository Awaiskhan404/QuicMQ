//! Lifecycle and authorization hooks, over both transports.

mod common;

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use common::{error_within, eventually, next_within, topic, TestBroker, Wire};
use quicmq_broker::{
    async_trait, AuthError, Authenticator, ConnectionInfo, Denied, Hooks, Principal, PrincipalKind,
    TransportKind,
};
use quicmq_client::QuicMQClient;
use quicmq_core::{ErrorCode, MessageId, TopicName};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
    Connect(String, TransportKind),
    Disconnect(String, TransportKind),
}

/// Records lifecycle events and applies a small generic policy:
/// - nobody may subscribe to `forbidden.*`, nor to any topic in `revoked`;
/// - only service principals may publish to `readonly.*`.
#[derive(Default)]
struct RecordingHooks {
    events: Mutex<Vec<Event>>,
    revoked: Mutex<HashSet<String>>,
}

impl RecordingHooks {
    fn events(&self) -> Vec<Event> {
        self.events.lock().expect("lock").clone()
    }

    fn count(&self, matches: impl Fn(&Event) -> bool) -> usize {
        self.events().iter().filter(|e| matches(e)).count()
    }

    fn connects(&self) -> usize {
        self.count(|e| matches!(e, Event::Connect(..)))
    }

    fn disconnects(&self) -> usize {
        self.count(|e| matches!(e, Event::Disconnect(..)))
    }

    fn revoke(&self, topic: &str) {
        self.revoked.lock().expect("lock").insert(topic.to_string());
    }
}

#[async_trait]
impl Hooks for RecordingHooks {
    async fn on_connect(&self, principal: &Principal, connection: &ConnectionInfo) {
        self.events.lock().expect("lock").push(Event::Connect(
            principal.id().to_string(),
            connection.transport,
        ));
    }

    async fn on_disconnect(&self, principal: &Principal, connection: &ConnectionInfo) {
        self.events.lock().expect("lock").push(Event::Disconnect(
            principal.id().to_string(),
            connection.transport,
        ));
    }

    async fn authorize_subscribe(
        &self,
        _principal: &Principal,
        topic: &TopicName,
    ) -> Result<(), Denied> {
        let revoked = self.revoked.lock().expect("lock").contains(topic.as_str());
        if topic.as_str().starts_with("forbidden.") || revoked {
            return Err(Denied::new("not for you"));
        }
        Ok(())
    }

    async fn authorize_publish(
        &self,
        principal: &Principal,
        topic: &TopicName,
    ) -> Result<(), Denied> {
        if topic.as_str().starts_with("readonly.") && principal.kind() != &PrincipalKind::Service {
            return Err(Denied::new("read-only topic"));
        }
        Ok(())
    }
}

/// Maps `user-token` to a user and `service-token` to a service.
struct TwoTokens;

#[async_trait]
impl Authenticator for TwoTokens {
    async fn authenticate(&self, token: &[u8], _: &ConnectionInfo) -> Result<Principal, AuthError> {
        match token {
            b"user-token" => Ok(Principal::user("user-1")),
            b"service-token" => Ok(Principal::service("service-1")),
            _ => Err(AuthError::new("unknown token")),
        }
    }
}

async fn broker_with(hooks: Arc<RecordingHooks>) -> TestBroker {
    TestBroker::start_with(
        |c| c,
        move |b| b.with_authenticator(Arc::new(TwoTokens)).with_hooks(hooks),
    )
    .await
}

async fn connect_as(broker: &TestBroker, wire: Wire, token: &'static str) -> QuicMQClient {
    QuicMQClient::connect(broker.client_config(wire).with_auth_token(token))
        .await
        .expect("connects")
}

fn transport(wire: Wire) -> TransportKind {
    match wire {
        Wire::Quic => TransportKind::Quic,
        Wire::WebSocket => TransportKind::WebSocket,
    }
}

both_transports! {
    subscribe_denial_reports_not_authorized_and_keeps_the_connection => subscribe_denial_reports_not_authorized_and_keeps_the_connection;
    publish_denial_reports_not_authorized_and_never_reaches_subscribers_or_the_wal => publish_denial_reports_not_authorized_and_never_reaches_subscribers_or_the_wal;
    publish_policy_can_depend_on_principal_kind => publish_policy_can_depend_on_principal_kind;
    replay_is_gated_by_subscribe_authorization => replay_is_gated_by_subscribe_authorization;
    on_connect_completes_before_connect_returns => on_connect_completes_before_connect_returns;
    on_disconnect_fires_exactly_once_when_the_client_closes => on_disconnect_fires_exactly_once_when_the_client_closes;
    on_disconnect_fires_exactly_once_on_broker_shutdown => on_disconnect_fires_exactly_once_on_broker_shutdown;
    rejected_authentication_fires_no_lifecycle_hooks => rejected_authentication_fires_no_lifecycle_hooks;
    anonymous_connections_get_lifecycle_hooks_without_an_authenticator => anonymous_connections_get_lifecycle_hooks_without_an_authenticator;
}

async fn subscribe_denial_reports_not_authorized_and_keeps_the_connection(wire: Wire) {
    let broker = broker_with(Arc::new(RecordingHooks::default())).await;
    let client = connect_as(&broker, wire, "user-token").await;

    let mut denied = client
        .subscribe(topic("forbidden.x"))
        .await
        .expect("queues");
    assert_eq!(
        error_within(&client, Duration::from_secs(5)).await,
        Some(ErrorCode::NotAuthorized)
    );

    // The connection is still fully usable.
    let mut allowed = client.subscribe(topic("open")).await.expect("subscribe");
    let publisher = connect_as(&broker, wire, "service-token").await;
    publisher
        .publish(topic("forbidden.x"), Bytes::from_static(b"secret"))
        .await
        .expect("publish");
    publisher
        .publish(topic("open"), Bytes::from_static(b"public"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut allowed).await.payload,
        Bytes::from_static(b"public")
    );
    // The denied subscription was never established, so nothing arrives.
    let leaked = tokio::time::timeout(Duration::from_millis(200), denied.next()).await;
    assert!(leaked.is_err(), "denied subscription must receive nothing");
    broker.shutdown().await;
}

async fn publish_denial_reports_not_authorized_and_never_reaches_subscribers_or_the_wal(
    wire: Wire,
) {
    let broker = broker_with(Arc::new(RecordingHooks::default())).await;
    let subscriber = connect_as(&broker, wire, "user-token").await;
    let mut sub = subscriber
        .subscribe(topic("readonly.news"))
        .await
        .expect("subscribe");
    subscriber.flush().await.expect("flush");

    let user = connect_as(&broker, wire, "user-token").await;
    user.publish(topic("readonly.news"), Bytes::from_static(b"spoof"))
        .await
        .expect("queues");
    assert_eq!(
        error_within(&user, Duration::from_secs(5)).await,
        Some(ErrorCode::NotAuthorized)
    );
    user.flush().await.expect("connection still open");

    let leaked = tokio::time::timeout(Duration::from_millis(200), sub.next()).await;
    assert!(leaked.is_err(), "denied publish must not be delivered");
    assert!(
        common::wal_entries(&broker.wal_path(), "readonly.news")
            .await
            .is_empty(),
        "denied publish must not be logged"
    );
    broker.shutdown().await;
}

async fn publish_policy_can_depend_on_principal_kind(wire: Wire) {
    let broker = broker_with(Arc::new(RecordingHooks::default())).await;
    let subscriber = connect_as(&broker, wire, "user-token").await;
    let mut sub = subscriber
        .subscribe(topic("readonly.news"))
        .await
        .expect("subscribe");
    subscriber.flush().await.expect("flush");

    let service = connect_as(&broker, wire, "service-token").await;
    service
        .publish(topic("readonly.news"), Bytes::from_static(b"official"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"official")
    );
    assert_eq!(
        error_within(&service, Duration::from_millis(200)).await,
        None
    );
    broker.shutdown().await;
}

async fn replay_is_gated_by_subscribe_authorization(wire: Wire) {
    let hooks = Arc::new(RecordingHooks::default());
    let broker = broker_with(Arc::clone(&hooks)).await;
    let service = connect_as(&broker, wire, "service-token").await;
    service
        .publish(topic("history"), Bytes::from_static(b"h0"))
        .await
        .expect("publish");
    service.flush().await.expect("flush");

    let client = connect_as(&broker, wire, "user-token").await;
    let mut sub = client.subscribe(topic("history")).await.expect("subscribe");
    client.flush().await.expect("subscription established");

    // Policy changes after the subscription: replay must re-check it.
    hooks.revoke("history");
    client
        .replay(topic("history"), MessageId(0))
        .await
        .expect("queues");
    assert_eq!(
        error_within(&client, Duration::from_secs(5)).await,
        Some(ErrorCode::NotAuthorized)
    );
    let leaked = tokio::time::timeout(Duration::from_millis(200), sub.next()).await;
    assert!(leaked.is_err(), "denied replay must deliver nothing");
    broker.shutdown().await;
}

async fn on_connect_completes_before_connect_returns(wire: Wire) {
    let hooks = Arc::new(RecordingHooks::default());
    let broker = broker_with(Arc::clone(&hooks)).await;
    let _client = connect_as(&broker, wire, "user-token").await;
    assert_eq!(
        hooks.events(),
        vec![Event::Connect("user-1".to_string(), transport(wire))]
    );
    broker.shutdown().await;
}

async fn on_disconnect_fires_exactly_once_when_the_client_closes(wire: Wire) {
    let hooks = Arc::new(RecordingHooks::default());
    let broker = broker_with(Arc::clone(&hooks)).await;
    let client = connect_as(&broker, wire, "user-token").await;
    let _sub = client.subscribe(topic("t")).await.expect("subscribe");
    client.flush().await.expect("flush");

    client.close();
    drop(client);
    assert!(
        eventually(|| hooks.disconnects() == 1).await,
        "on_disconnect fires"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(hooks.disconnects(), 1, "on_disconnect fires only once");
    assert_eq!(
        hooks.events().last(),
        Some(&Event::Disconnect("user-1".to_string(), transport(wire)))
    );
    broker.shutdown().await;
    assert_eq!(hooks.disconnects(), 1, "shutdown does not fire it again");
}

async fn on_disconnect_fires_exactly_once_on_broker_shutdown(wire: Wire) {
    let hooks = Arc::new(RecordingHooks::default());
    let broker = broker_with(Arc::clone(&hooks)).await;
    let a = connect_as(&broker, wire, "user-token").await;
    let b = connect_as(&broker, wire, "service-token").await;
    a.flush().await.expect("flush");
    b.flush().await.expect("flush");

    // `run` returns only after every handler has finished its teardown, so
    // the hooks have fired by the time shutdown completes.
    broker.shutdown().await;
    assert_eq!(hooks.connects(), 2);
    assert_eq!(hooks.disconnects(), 2);
    drop((a, b));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(hooks.disconnects(), 2);
}

async fn rejected_authentication_fires_no_lifecycle_hooks(wire: Wire) {
    let hooks = Arc::new(RecordingHooks::default());
    let broker = broker_with(Arc::clone(&hooks)).await;
    let result = QuicMQClient::connect(broker.client_config(wire).with_auth_token("bogus")).await;
    assert!(result.is_err());
    broker.shutdown().await;
    assert!(hooks.events().is_empty(), "got {:?}", hooks.events());
}

async fn anonymous_connections_get_lifecycle_hooks_without_an_authenticator(wire: Wire) {
    let hooks = Arc::new(RecordingHooks::default());
    let installed = Arc::clone(&hooks);
    let broker = TestBroker::start_with(|c| c, move |b| b.with_hooks(installed)).await;
    let client = broker.connect(wire).await;
    client.flush().await.expect("flush");
    assert_eq!(
        hooks.events(),
        vec![Event::Connect(
            Principal::ANONYMOUS_ID.to_string(),
            transport(wire)
        )]
    );
    drop(client);
    assert!(eventually(|| hooks.disconnects() == 1).await);
    broker.shutdown().await;
}
