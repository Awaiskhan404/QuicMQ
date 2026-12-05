//! Prometheus metrics endpoint and counter/gauge behaviour.
//!
//! The metrics recorder is process-global and may be installed only once, so
//! every test in this file shares a single broker started lazily via
//! [`harness`]. Tests stay independent by using a unique topic per test (so the
//! per-topic counters never collide) and by asserting on deltas of the global
//! `active_connections` gauge rather than its absolute value.
//!
//! Synchronization never sleeps: a publish is confirmed with `flush()` (a
//! PING/PONG round-trip that proves the broker processed it), a delivery is
//! confirmed by awaiting `next()`, and a scrape simply reads the current
//! snapshot afterwards.

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use quicmq_broker::{Broker, BrokerConfig, BrokerHandle, DeliveryClass, DeliveryClassRules};
use quicmq_client::{ClientConfig, QuicMQClient};
use quicmq_core::{TopicName, TopicPattern};
use tokio::sync::OnceCell;

/// A running broker with metrics enabled, plus the URL of its scrape endpoint.
struct Harness {
    broker_addr: SocketAddr,
    metrics_url: String,
    /// In-process access, for tests that need a subscriber that never reads.
    handle: BrokerHandle,
}

/// The single shared broker. Installing the metrics recorder is a once-per-
/// process operation, so all tests must run against one broker instance.
static HARNESS: OnceCell<Harness> = OnceCell::const_new();

/// Serializes the tests against the shared broker.
///
/// They observe process-global metrics — most pointedly the single
/// `active_connections` gauge, which every test's connection moves up and down.
/// Run concurrently, one test's connect/disconnect perturbs another's gauge
/// delta, so a "measure, act, measure" window must hold this lock for its whole
/// duration. `cargo test`'s own per-test threads still parallelize across the
/// *other* test binaries; only this file's tests are serialized.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Returns the shared metrics-enabled broker, starting it on first use.
///
/// The broker runs on its own multi-thread runtime in a **dedicated OS thread**
/// rather than on the calling test's `#[tokio::test]` runtime. Each test has its
/// own runtime that is torn down when the test ends; hosting the shared broker
/// on a test-owned runtime would kill the broker (and its QUIC acceptor) the
/// moment the first test finished, leaving every later test unable to connect.
/// A dedicated thread keeps the broker — and its once-per-process metrics
/// recorder — alive for the whole test binary.
///
/// The metrics endpoint is given a concrete loopback port chosen up front (the
/// broker's QUIC endpoint keeps its ephemeral `:0` port, read back after bind),
/// so the test knows the scrape URL without reading the HTTP port back through an
/// API. We then wait — without sleeping — for the endpoint to answer its first
/// request, so a scrape never races startup.
async fn harness() -> &'static Harness {
    HARNESS
        .get_or_init(|| async {
            let (tx, rx) = tokio::sync::oneshot::channel::<(SocketAddr, String, BrokerHandle)>();

            // The broker's own thread owns its runtime, WAL temp dir, and task
            // for the lifetime of the test binary.
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .expect("broker runtime builds");
                runtime.block_on(async move {
                    let wal_dir = tempfile::tempdir().expect("temp wal dir");
                    let listen: SocketAddr = "127.0.0.1:0".parse().expect("addr");
                    let metrics_port = pick_port();
                    let metrics_listen: SocketAddr =
                        format!("127.0.0.1:{metrics_port}").parse().expect("addr");

                    let mut config = BrokerConfig::new(listen);
                    config.wal_dir = wal_dir.path().to_path_buf();
                    config.metrics_addr = Some(metrics_listen);
                    // `metrics_eph.*` topics are ephemeral with a tiny queue,
                    // so drop counting can be exercised deterministically.
                    config.delivery_classes = DeliveryClassRules::new(DeliveryClass::Durable)
                        .with_rule(
                            TopicPattern::new("metrics_eph.*").expect("pattern"),
                            DeliveryClass::Ephemeral,
                        );
                    config.ephemeral_queue_capacity = 2;

                    let broker = Broker::bind(config).await.expect("broker binds");
                    let broker_addr = broker.local_addr().expect("local addr");
                    let metrics_url = format!("http://127.0.0.1:{metrics_port}/metrics");

                    tx.send((broker_addr, metrics_url, broker.handle()))
                        .expect("send harness addr");
                    // Run forever; the thread (and its temp WAL dir) lives until
                    // the process exits.
                    broker.run().await.expect("broker runs");
                });
            });

            let (broker_addr, metrics_url, handle) = rx.await.expect("broker reports its address");
            wait_for_endpoint(&metrics_url).await;

            Harness {
                broker_addr,
                metrics_url,
                handle,
            }
        })
        .await
}

/// Picks a free loopback port by binding and immediately dropping a listener.
///
/// There is an inherent (tiny) TOCTOU window between dropping the probe and the
/// broker binding the same port; in practice the OS does not immediately reuse
/// the port and the broker binds it first. Acceptable for a test harness.
fn pick_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind probe");
    let port = listener.local_addr().expect("probe addr").port();
    drop(listener);
    port
}

/// Polls the metrics URL until it answers, so scrapes do not race startup.
///
/// This is a readiness wait on an external HTTP server we cannot otherwise
/// synchronize on, not a fixed sleep: it returns the instant the endpoint is
/// up, and a generous overall timeout turns a genuinely dead endpoint into a
/// fast failure rather than a hang.
async fn wait_for_endpoint(url: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if reqwest::get(url).await.is_ok() {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("metrics endpoint never became ready at {url}");
        }
        tokio::task::yield_now().await;
    }
}

fn topic(name: &str) -> TopicName {
    TopicName::new(name).expect("valid topic")
}

/// Connects a development client to the shared broker.
async fn connect(h: &Harness) -> QuicMQClient {
    let config = ClientConfig::new(h.broker_addr).danger_accept_any_certificate();
    QuicMQClient::connect(config)
        .await
        .expect("client connects")
}

/// Fetches the `/metrics` body, returning the HTTP status and text.
async fn scrape(h: &Harness) -> (u16, String) {
    let resp = reqwest::get(&h.metrics_url).await.expect("scrape request");
    let status = resp.status().as_u16();
    let body = resp.text().await.expect("scrape body");
    (status, body)
}

/// Fetches an arbitrary path under the metrics server.
async fn scrape_path(h: &Harness, path: &str) -> u16 {
    let url = h.metrics_url.replace("/metrics", path);
    reqwest::get(&url).await.expect("request").status().as_u16()
}

/// Sums every sample line for `metric` whose label set contains all of
/// `label_filters` (each a `name="value"` fragment), returning `0.0` when no
/// such series exists.
///
/// Prometheus exposition lines look like
/// `metric_name{a="x",b="y"} 3`; this finds lines starting with `metric` and
/// containing each filter substring, then sums their trailing values. Summing
/// rather than taking a single line makes the helper robust to a metric being
/// split across label sets we are not filtering on.
fn metric_value(body: &str, metric: &str, label_filters: &[&str]) -> f64 {
    body.lines()
        .filter(|line| line.starts_with(metric))
        .filter(|line| label_filters.iter().all(|f| line.contains(f)))
        .filter_map(|line| line.rsplit(' ').next())
        .filter_map(|v| v.parse::<f64>().ok())
        .sum()
}

/// Waits — without sleeping — for a scraped metric to satisfy `pred`.
///
/// Metrics are observed slightly after the action that produced them (the
/// delivery counter, for instance, is incremented in the forwarder task just
/// after the client's `next()` resolves). Polling the scrape until the value
/// settles avoids both a sleep and a flaky single-shot read; a generous
/// deadline keeps a genuinely-missing metric a fast failure.
async fn scrape_until(h: &Harness, pred: impl Fn(&str) -> bool) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (_status, body) = scrape(h).await;
        if pred(&body) {
            return body;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("metric never reached expected value; last scrape:\n{body}");
        }
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn metrics_endpoint_returns_200_when_configured() {
    let _serial = SERIAL.lock().await;
    let h = harness().await;
    let (status, body) = scrape(h).await;
    assert_eq!(status, 200);
    // The body is Prometheus exposition text, so a known series name appears.
    assert!(
        body.contains("active_connections"),
        "expected exposition output, got:\n{body}"
    );
}

#[tokio::test]
async fn metrics_endpoint_returns_404_for_unknown_path() {
    let _serial = SERIAL.lock().await;
    let h = harness().await;
    let status = scrape_path(h, "/does-not-exist").await;
    assert_eq!(status, 404);
}

#[tokio::test]
async fn published_counter_increments_on_publish() {
    let _serial = SERIAL.lock().await;
    let h = harness().await;
    let client = connect(h).await;
    let t = topic("metrics_published");

    client
        .publish(t.clone(), Bytes::from_static(b"x"))
        .await
        .expect("publish");
    // `flush` proves the broker has processed the publish before we scrape.
    client.flush().await.expect("flush");

    let body = scrape_until(h, |b| {
        metric_value(
            b,
            "messages_published_total",
            &["topic=\"metrics_published\""],
        ) >= 1.0
    })
    .await;
    let count = metric_value(
        &body,
        "messages_published_total",
        &["topic=\"metrics_published\""],
    );
    assert!(count >= 1.0, "expected >= 1 publish, got {count}");
}

#[tokio::test]
async fn delivered_counter_increments_on_deliver() {
    let _serial = SERIAL.lock().await;
    let h = harness().await;
    let client = connect(h).await;
    let t = topic("metrics_delivered");

    let mut sub = client.subscribe(t.clone()).await.expect("subscribe");
    client
        .publish(t.clone(), Bytes::from_static(b"x"))
        .await
        .expect("publish");
    // Awaiting delivery guarantees the forwarder ran and recorded the metric.
    let msg = tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .expect("delivery before deadline")
        .expect("a message");
    assert_eq!(msg.payload, Bytes::from_static(b"x"));

    let body = scrape_until(h, |b| {
        metric_value(
            b,
            "messages_delivered_total",
            &["topic=\"metrics_delivered\""],
        ) >= 1.0
    })
    .await;
    let count = metric_value(
        &body,
        "messages_delivered_total",
        &["topic=\"metrics_delivered\""],
    );
    assert!(count >= 1.0, "expected >= 1 delivery, got {count}");
}

#[tokio::test]
async fn active_connections_gauge_increments_on_connect() {
    let _serial = SERIAL.lock().await;
    let h = harness().await;

    let before = {
        let (_s, body) = scrape(h).await;
        metric_value(&body, "active_connections", &[])
    };

    let client = connect(h).await;
    // A round-trip ensures the broker has accepted and is serving the
    // connection (the gauge is incremented as serving begins).
    client.flush().await.expect("flush");

    let body = scrape_until(h, |b| {
        metric_value(b, "active_connections", &[]) >= before + 1.0
    })
    .await;
    let after = metric_value(&body, "active_connections", &[]);
    assert!(
        after >= before + 1.0,
        "gauge should rise by at least one on connect: before={before}, after={after}"
    );

    // Keep the client alive until here so it is counted.
    drop(client);
}

#[tokio::test]
async fn active_connections_gauge_decrements_on_disconnect() {
    let _serial = SERIAL.lock().await;
    let h = harness().await;

    let client = connect(h).await;
    client.flush().await.expect("flush");
    let with_client = scrape_until(h, |b| metric_value(b, "active_connections", &[]) >= 1.0).await;
    let peak = metric_value(&with_client, "active_connections", &[]);

    // Close the connection; the gauge must fall back below the peak.
    client.close();
    drop(client);

    let body = scrape_until(h, |b| {
        metric_value(b, "active_connections", &[]) <= peak - 1.0
    })
    .await;
    let after = metric_value(&body, "active_connections", &[]);
    assert!(
        after <= peak - 1.0,
        "gauge should fall by at least one on disconnect: peak={peak}, after={after}"
    );
}

#[tokio::test]
async fn dropped_counter_counts_ephemeral_overflow() {
    let _serial = SERIAL.lock().await;
    let h = harness().await;
    let t = topic("metrics_eph.overflow");

    // A subscriber that never reads: its two-slot queue overflows on the
    // third publish and every one after it.
    let _stalled = h.handle.subscribe(t.clone()).await.expect("subscribe");
    for i in 0..5u8 {
        h.handle
            .publish(t.clone(), Bytes::from(vec![i]))
            .await
            .expect("publish");
    }

    let filters = ["topic=\"metrics_eph.overflow\"", "class=\"ephemeral\""];
    let body = scrape_until(h, |b| {
        metric_value(b, "messages_dropped_total", &filters) >= 3.0
    })
    .await;
    assert_eq!(metric_value(&body, "messages_dropped_total", &filters), 3.0);
}
