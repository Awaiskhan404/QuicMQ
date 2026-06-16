//! Per-connection publish rate limiting.
//!
//! Each test starts its own broker (no metrics recorder is installed, so there
//! is no process-global conflict) configured with a small, fast rate limit so
//! the window resets quickly. Synchronization uses the client's `flush()` —
//! which completes only after the broker has processed every prior frame — and
//! `next_error()` to observe rejections, never a sleep, except where the test
//! is specifically about a time window elapsing.

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use quicmq_broker::{Broker, BrokerConfig, RateLimitConfig};
use quicmq_client::{ClientConfig, QuicMQClient};
use quicmq_core::{ErrorCode, TopicName};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// A broker on a random port with a caller-chosen rate limit.
struct TestBroker {
    addr: SocketAddr,
    shutdown: CancellationToken,
    handle: JoinHandle<()>,
    _wal_dir: tempfile::TempDir,
}

impl TestBroker {
    /// Starts a broker whose connections are limited to `requests` publishes
    /// per `per_duration`.
    async fn start(requests: u64, per_duration: Duration) -> Self {
        let wal_dir = tempfile::tempdir().expect("temp wal dir");
        let addr: SocketAddr = "127.0.0.1:0".parse().expect("addr");
        let mut config = BrokerConfig::new(addr);
        config.wal_dir = wal_dir.path().to_path_buf();
        config.default_rate_limit = Some(RateLimitConfig {
            requests,
            per_duration,
        });

        let broker = Broker::bind(config).await.expect("broker binds");
        let addr = broker.local_addr().expect("local addr");
        let shutdown = broker.shutdown_token();
        let handle = tokio::spawn(async move {
            broker.run().await.expect("broker runs");
        });
        Self {
            addr,
            shutdown,
            handle,
            _wal_dir: wal_dir,
        }
    }

    async fn connect(&self) -> QuicMQClient {
        let config = ClientConfig::new(self.addr).danger_accept_any_certificate();
        QuicMQClient::connect(config)
            .await
            .expect("client connects")
    }

    async fn shutdown(self) {
        self.shutdown.cancel();
        self.handle.await.expect("broker task joins");
    }
}

fn topic(name: &str) -> TopicName {
    TopicName::new(name).expect("valid topic")
}

/// Returns the next error reported by the broker within a deadline, or `None`
/// if none arrives in time.
async fn error_within(client: &QuicMQClient, within: Duration) -> Option<ErrorCode> {
    tokio::time::timeout(within, client.next_error())
        .await
        .ok()
        .flatten()
        .map(|report| report.code)
}

#[tokio::test]
async fn publish_within_rate_limit_succeeds() {
    // Generous budget: a couple of publishes are well within it.
    let broker = TestBroker::start(100, Duration::from_secs(1)).await;
    let client = broker.connect().await;

    let mut sub = client.subscribe(topic("rl_ok")).await.expect("subscribe");
    client
        .publish(topic("rl_ok"), Bytes::from_static(b"a"))
        .await
        .expect("publish queues");

    // The message is delivered, proving the publish was not rate-limited.
    let msg = tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .expect("delivery before deadline")
        .expect("a message");
    assert_eq!(msg.payload, Bytes::from_static(b"a"));

    // And no error frame was produced for it.
    assert!(
        error_within(&client, Duration::from_millis(200))
            .await
            .is_none(),
        "a within-limit publish must not produce an error"
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn publish_exceeding_rate_limit_returns_rate_limited_error() {
    // Budget of one publish per a long window: the second publish in a burst is
    // over budget and must be rejected.
    let broker = TestBroker::start(1, Duration::from_secs(60)).await;
    let client = broker.connect().await;

    // First publish consumes the only permit.
    client
        .publish(topic("rl_burst"), Bytes::from_static(b"1"))
        .await
        .expect("first publish queues");
    // Second publish, sent immediately, exceeds the limit.
    client
        .publish(topic("rl_burst"), Bytes::from_static(b"2"))
        .await
        .expect("second publish queues");

    let code = error_within(&client, Duration::from_secs(5))
        .await
        .expect("an error frame for the over-limit publish");
    assert_eq!(code, ErrorCode::RateLimited);
    broker.shutdown().await;
}

#[tokio::test]
async fn rate_limit_resets_after_duration() {
    // One publish per short window. After the window elapses the budget refills
    // and a further publish succeeds.
    let window = Duration::from_millis(300);
    let broker = TestBroker::start(1, window).await;
    let client = broker.connect().await;

    let mut sub = client
        .subscribe(topic("rl_reset"))
        .await
        .expect("subscribe");

    // First publish: within budget, delivered.
    client
        .publish(topic("rl_reset"), Bytes::from_static(b"first"))
        .await
        .expect("publish queues");
    let first = tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .expect("first delivered")
        .expect("a message");
    assert_eq!(first.payload, Bytes::from_static(b"first"));

    // Second publish in the same window is rejected.
    client
        .publish(topic("rl_reset"), Bytes::from_static(b"rejected"))
        .await
        .expect("publish queues");
    assert_eq!(
        error_within(&client, Duration::from_secs(5)).await,
        Some(ErrorCode::RateLimited),
        "the second publish in the window must be rate-limited"
    );

    // Wait out the window — this test is specifically about elapsed time, so a
    // sleep just past the window boundary is the behaviour under test, not a
    // synchronization hack.
    tokio::time::sleep(window + Duration::from_millis(200)).await;

    // Budget has refilled: a fresh publish is delivered again.
    client
        .publish(topic("rl_reset"), Bytes::from_static(b"after"))
        .await
        .expect("publish queues");
    let after = tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .expect("post-reset delivered")
        .expect("a message");
    assert_eq!(after.payload, Bytes::from_static(b"after"));
    broker.shutdown().await;
}
