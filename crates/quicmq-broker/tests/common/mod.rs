//! Shared harness for the integration tests that exercise both transports.
//!
//! Every broker started here serves QUIC *and* a `wss://` WebSocket listener,
//! and [`Wire`] picks which one a client uses, so a test body written once runs
//! over both via [`both_transports!`].

// Each test binary uses a different subset of these helpers.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use quicmq_broker::{Broker, BrokerConfig, WebSocketConfig};
use quicmq_client::{ClientConfig, QuicMQClient, Subscriber, Transport};
use quicmq_core::{Message, TopicName};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Which broker listener a client connects to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wire {
    Quic,
    WebSocket,
}

/// A broker on random ports with both listeners, plus shutdown control.
pub struct TestBroker {
    pub quic_addr: SocketAddr,
    pub ws_addr: SocketAddr,
    shutdown: CancellationToken,
    handle: JoinHandle<()>,
    wal_dir: Arc<tempfile::TempDir>,
}

impl TestBroker {
    /// Starts a broker with default settings.
    pub async fn start() -> Self {
        Self::start_with(|c| c, |b| b).await
    }

    /// Starts a broker, letting the caller adjust the config before binding
    /// and the bound broker (for example to install extensions) before it
    /// runs.
    pub async fn start_with(
        adjust_config: impl FnOnce(BrokerConfig) -> BrokerConfig,
        adjust_broker: impl FnOnce(Broker) -> Broker,
    ) -> Self {
        let wal_dir = Arc::new(tempfile::tempdir().expect("temp wal dir"));
        let any: SocketAddr = "127.0.0.1:0".parse().expect("addr");
        let mut config = BrokerConfig::new(any);
        config.wal_dir = wal_dir.path().to_path_buf();
        config.websocket = Some(WebSocketConfig::new(any));
        let config = adjust_config(config);

        let broker = Broker::bind(config).await.expect("broker binds");
        let quic_addr = broker.local_addr().expect("quic addr");
        let ws_addr = broker
            .local_websocket_addr()
            .expect("ws addr")
            .expect("ws listener configured");
        let shutdown = broker.shutdown_token();
        let broker = adjust_broker(broker);
        let handle = tokio::spawn(async move { broker.run().await.expect("broker runs") });
        Self {
            quic_addr,
            ws_addr,
            shutdown,
            handle,
            wal_dir,
        }
    }

    /// The root WAL directory this broker writes to.
    pub fn wal_path(&self) -> std::path::PathBuf {
        self.wal_dir.path().to_path_buf()
    }

    /// A development client config for `wire` that accepts the self-signed
    /// certificate.
    pub fn client_config(&self, wire: Wire) -> ClientConfig {
        match wire {
            Wire::Quic => ClientConfig::new(self.quic_addr).danger_accept_any_certificate(),
            Wire::WebSocket => ClientConfig::new(self.ws_addr)
                .with_transport(Transport::websocket())
                .danger_accept_any_certificate(),
        }
    }

    /// Connects a development client over `wire`.
    pub async fn connect(&self, wire: Wire) -> QuicMQClient {
        QuicMQClient::connect(self.client_config(wire))
            .await
            .expect("client connects")
    }

    /// Signals shutdown and waits for `run` to return.
    pub async fn shutdown(self) {
        self.shutdown.cancel();
        self.handle.await.expect("broker task joins");
    }
}

pub fn topic(name: &str) -> TopicName {
    TopicName::new(name).expect("valid topic")
}

/// Waits up to a generous deadline for the next message, so a hung test fails
/// fast rather than hanging the suite. The deadline is a safety net, not timing.
pub async fn next_within(sub: &mut Subscriber) -> Message {
    tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .expect("message arrives before deadline")
        .expect("message, not error")
}

/// Returns the next error code the broker reports within `within`, if any.
pub async fn error_within(
    client: &QuicMQClient,
    within: Duration,
) -> Option<quicmq_core::ErrorCode> {
    tokio::time::timeout(within, client.next_error())
        .await
        .ok()
        .flatten()
        .map(|report| report.code)
}

/// Polls `condition` until it holds or five seconds pass.
pub async fn eventually(mut condition: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if condition() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    condition()
}

/// Generates a `quic` and a `websocket` test that each run `$body(Wire)`.
#[macro_export]
macro_rules! both_transports {
    ($($name:ident => $body:ident;)+) => {
        $(
            mod $name {
                #[tokio::test]
                async fn quic() {
                    super::$body(super::common::Wire::Quic).await
                }

                #[tokio::test]
                async fn websocket() {
                    super::$body(super::common::Wire::WebSocket).await
                }
            }
        )+
    };
}
