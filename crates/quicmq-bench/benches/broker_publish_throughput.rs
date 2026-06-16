//! End-to-end broker publish throughput.
//!
//! A real broker runs in-process on a random port (the same harness the
//! integration tests use) with a real client connected over QUIC. Each
//! iteration measures the full path: a `publish()` call returning, the broker
//! persisting and fanning the message out, and every subscriber's `next()`
//! resolving with it. Three fan-out shapes are measured: one subscriber, ten
//! subscribers, and none.
//!
//! For the zero-subscriber case there is no `next()` to await, so the iteration
//! instead awaits `flush()` — a PING/PONG round-trip that completes only once
//! the broker has processed the publish — giving a comparable end-to-end
//! boundary without a delivery to wait on.

use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use quicmq_bench::BenchBroker;
use quicmq_client::{QuicMQClient, Subscriber};
use quicmq_core::TopicName;
use tokio::runtime::Runtime;

/// A connected publisher plus a set of primed subscribers on one topic, held
/// across iterations so each timed iteration measures only publish + deliver.
struct Fixture {
    publisher: QuicMQClient,
    subscribers: Vec<Subscriber>,
    topic: TopicName,
    // Distinct payloads per iteration so a delivery cannot be confused with a
    // primed one.
    counter: AtomicU64,
    // Kept connected for the fixture's lifetime; dropping them would close the
    // subscriptions. Underscore-prefixed because they are never read directly.
    _subscriber_clients: Vec<QuicMQClient>,
    // The broker, torn down explicitly in `teardown`.
    broker: BenchBroker,
}

impl Fixture {
    /// Builds a fixture with `subscriber_count` primed subscribers on a unique
    /// topic, so concurrently built fixtures never share a topic.
    async fn build(subscriber_count: usize, topic_suffix: usize) -> Self {
        let broker = BenchBroker::start().await;
        let publisher = broker.connect().await;
        let topic = TopicName::new(format!("bench.publish.{topic_suffix}")).expect("valid topic");

        let mut subscribers = Vec::with_capacity(subscriber_count);
        let mut subscriber_clients = Vec::with_capacity(subscriber_count);
        for _ in 0..subscriber_count {
            // Each subscriber on its own connection so deliveries are real
            // network round-trips, not in-process channel hops.
            let client = broker.connect().await;
            let sub = client.subscribe(topic.clone()).await.expect("subscribe");
            subscribers.push(sub);
            subscriber_clients.push(client);
        }

        // Prime every subscription with one message each consumes, so the
        // subscribe has definitely registered before the timed loop begins.
        if !subscribers.is_empty() {
            publisher
                .publish(topic.clone(), Bytes::from_static(b"prime"))
                .await
                .expect("prime publish");
            for sub in &mut subscribers {
                let msg = sub.next().await.expect("primed delivery");
                assert_eq!(msg.payload, Bytes::from_static(b"prime"));
            }
        } else {
            // No subscribers to prime; just confirm the connection is live.
            publisher.flush().await.expect("flush");
        }

        Self {
            publisher,
            subscribers,
            topic,
            counter: AtomicU64::new(0),
            _subscriber_clients: subscriber_clients,
            broker,
        }
    }

    /// Publishes one fresh message and awaits its delivery to every subscriber
    /// (or, with no subscribers, awaits the broker's flush acknowledgement).
    async fn publish_and_await(&mut self) {
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let payload = Bytes::from(n.to_be_bytes().to_vec());
        self.publisher
            .publish(self.topic.clone(), payload.clone())
            .await
            .expect("publish");

        if self.subscribers.is_empty() {
            self.publisher.flush().await.expect("flush");
            return;
        }
        for sub in &mut self.subscribers {
            let msg = sub.next().await.expect("delivery");
            assert_eq!(msg.payload, payload);
        }
    }

    /// Tears the broker down cleanly.
    async fn teardown(self) {
        self.broker.shutdown().await;
    }
}

fn bench_broker_publish(c: &mut Criterion) {
    let rt = Runtime::new().expect("tokio runtime");
    let mut group = c.benchmark_group("broker_publish_throughput");
    // The end-to-end path crosses real QUIC streams, so keep the sample size
    // modest to bound wall-clock time without losing signal.
    group.sample_size(20);

    for (name, count, suffix) in [
        ("single_subscriber", 1usize, 0usize),
        ("ten_subscribers", 10, 1),
        ("zero_subscribers", 0, 2),
    ] {
        // Build the fixture once outside the timed loop; iterations reuse it.
        // It is shared behind a `Mutex` so the timed async closure can capture a
        // shared reference (criterion's `FnMut` closure may not let a `&mut`
        // borrow escape into the returned future).
        let fixture = std::sync::Arc::new(tokio::sync::Mutex::new(
            rt.block_on(Fixture::build(count, suffix)),
        ));
        group.bench_function(BenchmarkId::from_parameter(name), |b| {
            b.to_async(&rt).iter(|| {
                let fixture = std::sync::Arc::clone(&fixture);
                async move {
                    fixture.lock().await.publish_and_await().await;
                }
            });
        });
        // Reclaim the fixture and tear its broker down. The bench closure has
        // returned, so this is the only remaining owner.
        let fixture = std::sync::Arc::try_unwrap(fixture)
            .unwrap_or_else(|_| panic!("fixture still shared at teardown"))
            .into_inner();
        rt.block_on(fixture.teardown());
    }

    group.finish();
}

criterion_group!(benches, bench_broker_publish);
criterion_main!(benches);
