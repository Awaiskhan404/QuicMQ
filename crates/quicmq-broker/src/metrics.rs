//! Prometheus metrics: emission helpers and the scrape endpoint.
//!
//! The broker emits metrics through the [`metrics`] facade. When no recorder is
//! installed every macro is a cheap no-op, so emission sites are unconditional
//! and carry no runtime cost in the default (metrics-disabled) configuration.
//!
//! A recorder is installed and a `/metrics` HTTP endpoint is served only when
//! [`BrokerConfig::metrics_addr`](crate::BrokerConfig) is `Some`. See
//! [`serve`].
//!
//! ## Metric catalogue
//!
//! The `topic` labels follow [`BrokerConfig::metric_labels`](crate::BrokerConfig):
//! the full topic name (default), the matching pattern, or none; the
//! `subscriber_id` label can be turned off there too.
//!
//! | name | kind | labels |
//! |------|------|--------|
//! | `messages_published_total` | counter | `topic` |
//! | `messages_delivered_total` | counter | `topic`, `subscriber_id` |
//! | `messages_expired_total` | counter | `topic` |
//! | `active_connections` | gauge | — |
//! | `active_subscriptions` | gauge | `topic` |
//! | `publish_duration_seconds` | histogram | `topic` |
//! | `wal_append_duration_seconds` | histogram | — |
//! | `wal_segment_count` | gauge | — |
//! | `auth_failures_total` | counter | `reason` (`timeout`, `protocol`, `rejected`) |
//! | `authorization_denials_total` | counter | `operation` (`subscribe`, `publish`, `replay`) |
//! | `messages_dropped_total` | counter | `topic`, `class` (`durable`, `ephemeral`) |
//! | `subscription_catch_ups_total` | counter | — |
//! | `resyncs_sent_total` | counter | — |
//! | `publish_rate_limited_total` | counter | `scope` (`principal`, `principal and topic`, `topic`) |
//! | `oversized_frames_total` | counter | — |
//! | `topic_lifecycle_total` | counter | `action` (`created`, `closed`, `deleted`, `released`) |
//! | `connections_closed_by_embedder_total` | counter | — |
//!
//! `wal_append_duration_seconds` and `wal_segment_count` are emitted by the
//! `quicmq-wal` crate; the rest are emitted here.

use std::net::SocketAddr;
use std::time::Instant;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use metrics_exporter_prometheus::PrometheusHandle;
use tokio_util::sync::CancellationToken;
use tracing::info;
use uuid::Uuid;

use metrics::Label;

use crate::config::{MetricLabels, TopicLabels};
use crate::error::BrokerError;

/// The label a grouped topic gets when no pattern matches it.
const OTHER_TOPICS: &str = "other";

/// The labels a topic-labelled metric gets for `topic` under `policy`.
fn topic_labels(policy: &MetricLabels, topic: &str) -> Vec<Label> {
    match &policy.topics {
        TopicLabels::Full => vec![Label::new("topic", topic.to_owned())],
        TopicLabels::Grouped(patterns) => {
            let group = quicmq_core::TopicName::new(topic).ok().and_then(|name| {
                patterns
                    .iter()
                    .find(|pattern| pattern.matches(&name))
                    .map(|pattern| pattern.as_str().to_owned())
            });
            vec![Label::new(
                "topic",
                group.unwrap_or_else(|| OTHER_TOPICS.to_owned()),
            )]
        }
        TopicLabels::Omitted => Vec::new(),
    }
}

/// Records that a message was published to `topic`.
pub fn message_published(policy: &MetricLabels, topic: &str) {
    metrics::counter!("messages_published_total", topic_labels(policy, topic)).increment(1);
}

/// The `messages_delivered_total` series for deliveries on `topic` to the
/// subscriber identified by `connection_id`.
///
/// Resolved once per subscription and incremented per delivery, so the
/// fan-out path does not build label strings or look the series up for every
/// message it delivers.
pub fn delivered_counter(
    policy: &MetricLabels,
    topic: &str,
    connection_id: Uuid,
) -> metrics::Counter {
    let mut labels = topic_labels(policy, topic);
    if policy.connection_ids {
        labels.push(Label::new("subscriber_id", connection_id.to_string()));
    }
    metrics::counter!("messages_delivered_total", labels)
}

/// Records that a message on `topic` expired (TTL elapsed before delivery).
///
/// The TTL / dead-letter path that drives this counter is a later Phase 3
/// feature not yet wired into the broker, so this is currently unused; it exists
/// now so the `messages_expired_total` series is defined and dashboards
/// referencing it resolve. Marked `allow(dead_code)` deliberately for that
/// reason.
#[allow(dead_code)]
pub fn message_expired(topic: &str) {
    metrics::counter!("messages_expired_total", "topic" => topic.to_owned()).increment(1);
}

/// Records the wall-clock duration of one publish, in seconds, against `topic`.
pub fn observe_publish_duration(policy: &MetricLabels, topic: &str, started: Instant) {
    metrics::histogram!("publish_duration_seconds", topic_labels(policy, topic))
        .record(started.elapsed().as_secs_f64());
}

/// Records a failed connection authentication. `reason` is one of `timeout`,
/// `protocol` (the first frame was not a well-formed `AUTH`) or `rejected`
/// (the authenticator refused the token).
pub fn auth_failed(reason: &'static str) {
    metrics::counter!("auth_failures_total", "reason" => reason).increment(1);
}

/// Records `count` messages on `topic` dropped for subscribers whose queue
/// was full: for a durable topic the new message was not queued (recoverable
/// with `REPLAY`); for an ephemeral topic the oldest queued message was
/// evicted to make room.
pub fn messages_dropped(
    policy: &MetricLabels,
    topic: &str,
    class: crate::delivery::DeliveryClass,
    count: u64,
) {
    let mut labels = topic_labels(policy, topic);
    labels.push(Label::new("class", class.as_str()));
    metrics::counter!("messages_dropped_total", labels).increment(count);
}

/// Records a publish refused by a publish limit of `scope`.
pub fn publish_rate_limited(scope: &'static str) {
    metrics::counter!("publish_rate_limited_total", "scope" => scope).increment(1);
}

/// Records a connection closed for sending a frame over the size limit.
pub fn oversized_frame() {
    metrics::counter!("oversized_frames_total").increment(1);
}

/// Records a `RESYNC` sent to a subscriber of an ephemeral topic that fell
/// behind (RT-7).
pub fn resync_sent() {
    metrics::counter!("resyncs_sent_total").increment(1);
}

/// Records an ordered subscription whose queue overflowed starting a catch-up
/// from the WAL (no message is lost; the reader re-reads them from the log).
pub fn subscription_caught_up() {
    metrics::counter!("subscription_catch_ups_total").increment(1);
}

/// Records a topic lifecycle `action`: `created` (explicitly),
/// `closed`, `deleted` or `released`.
pub fn topic_lifecycle(action: &'static str) {
    metrics::counter!("topic_lifecycle_total", "action" => action).increment(1);
}

/// Records the embedding application closing one connection.
pub fn connection_closed_by_embedder() {
    metrics::counter!("connections_closed_by_embedder_total").increment(1);
}

/// Records a hook denying `operation` (`subscribe`, `publish` or `replay`).
pub fn authorization_denied(operation: &'static str) {
    metrics::counter!("authorization_denials_total", "operation" => operation).increment(1);
}

/// Increments the active-connections gauge as a connection begins serving.
pub fn connection_opened() {
    metrics::gauge!("active_connections").increment(1.0);
}

/// Decrements the active-connections gauge as a connection finishes.
pub fn connection_closed() {
    metrics::gauge!("active_connections").decrement(1.0);
}

/// Increments `topic`'s active-subscriptions gauge.
pub fn subscription_opened(policy: &MetricLabels, topic: &str) {
    metrics::gauge!("active_subscriptions", topic_labels(policy, topic)).increment(1.0);
}

/// Decrements `topic`'s active-subscriptions gauge.
pub fn subscription_closed(policy: &MetricLabels, topic: &str) {
    metrics::gauge!("active_subscriptions", topic_labels(policy, topic)).decrement(1.0);
}

/// Installs the Prometheus recorder, returning a handle that renders the
/// gathered metrics on demand.
///
/// Installing the recorder is process-global and may be done at most once; a
/// second attempt (for example a second broker in the same test process) is
/// reported as [`BrokerError::Metrics`].
///
/// # Errors
///
/// Returns [`BrokerError::Metrics`] if a recorder is already installed.
pub fn install_recorder() -> Result<PrometheusHandle, BrokerError> {
    let handle = metrics_exporter_prometheus::PrometheusBuilder::new()
        .install_recorder()
        .map_err(|e| BrokerError::Metrics(e.to_string()))?;
    describe_metrics();
    Ok(handle)
}

/// Registers a human-readable description for each metric so the exposition
/// output is self-documenting and every series is defined even before its first
/// observation.
fn describe_metrics() {
    use metrics::{describe_counter, describe_gauge, describe_histogram, Unit};

    describe_counter!(
        "messages_published_total",
        "Total messages accepted and published, by topic"
    );
    describe_counter!(
        "messages_delivered_total",
        "Total messages delivered to subscribers, by topic and subscriber id"
    );
    describe_counter!(
        "messages_expired_total",
        "Total messages that expired before delivery, by topic"
    );
    describe_gauge!("active_connections", "Currently active client connections");
    describe_counter!(
        "publish_rate_limited_total",
        "Publishes refused by a publish limit, by the limit's scope"
    );
    describe_counter!(
        "oversized_frames_total",
        "Connections closed for sending a frame over the size limit"
    );
    describe_counter!(
        "resyncs_sent_total",
        "RESYNC frames sent to subscribers of ephemeral topics that fell behind"
    );
    describe_counter!(
        "auth_failures_total",
        "Connections that failed authentication, by reason"
    );
    describe_counter!(
        "authorization_denials_total",
        "Operations refused by the authorization hooks, by operation"
    );
    describe_counter!(
        "messages_dropped_total",
        "Messages dropped for subscribers whose queue was full, by topic and delivery class"
    );
    describe_gauge!(
        "active_subscriptions",
        "Currently active subscriptions, by topic"
    );
    describe_histogram!(
        "publish_duration_seconds",
        Unit::Seconds,
        "Time to durably persist and fan out a publish, by topic"
    );
    describe_histogram!(
        "wal_append_duration_seconds",
        Unit::Seconds,
        "Time to append one entry to the write-ahead log"
    );
    describe_gauge!("wal_segment_count", "Number of WAL segments written so far");

    // Initialize the unlabeled gauges to 0 so they appear in the exposition
    // output immediately, before any connection or WAL write — a scrape of a
    // freshly started broker shows `active_connections 0` rather than an empty
    // body. Labeled series cannot be seeded without inventing label values, so
    // they appear on first observation, which is the conventional behaviour.
    metrics::gauge!("active_connections").set(0.0);
    metrics::gauge!("wal_segment_count").set(0.0);
}

/// Serves the `/metrics` scrape endpoint on `addr` until `cancel` fires.
///
/// Renders `handle`'s gathered metrics in the Prometheus text exposition
/// format. Any path other than `/metrics` returns `404 Not Found`. The server
/// shuts down gracefully when `cancel` is cancelled, so it participates in the
/// broker's normal teardown.
///
/// # Errors
///
/// Returns [`BrokerError::Metrics`] if the listener cannot bind `addr`.
pub async fn serve(
    addr: SocketAddr,
    handle: PrometheusHandle,
    cancel: CancellationToken,
) -> Result<(), BrokerError> {
    let app = Router::new()
        .route("/metrics", get(render))
        .with_state(handle);

    let listener = tokio::net::TcpListener::bind(addr).await.map_err(|e| {
        BrokerError::Metrics(format!("failed to bind metrics endpoint {addr}: {e}"))
    })?;
    let bound = listener
        .local_addr()
        .map_err(|e| BrokerError::Metrics(e.to_string()))?;
    info!(%bound, "metrics endpoint listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(async move { cancel.cancelled().await })
        .await
        .map_err(|e| BrokerError::Metrics(format!("metrics server error: {e}")))?;
    Ok(())
}

/// Axum handler for `GET /metrics`: renders the current metric snapshot.
///
/// Unknown paths never reach here — the router answers them with `404` — so
/// this always returns `200 OK` with the exposition-format body.
async fn render(State(handle): State<PrometheusHandle>) -> (StatusCode, String) {
    (StatusCode::OK, handle.render())
}

/// Notes that the broker serves no metrics endpoint of its own. Not a
/// warning: an embedder may install a recorder and render the metrics
/// itself.
pub fn log_disabled() {
    info!("broker metrics endpoint not served (no metrics_addr configured)");
}

#[cfg(test)]
mod tests {
    use quicmq_core::TopicPattern;

    use super::*;

    fn values(labels: &[Label]) -> Vec<(String, String)> {
        labels
            .iter()
            .map(|l| (l.key().to_owned(), l.value().to_owned()))
            .collect()
    }

    #[test]
    fn topic_labels_follow_the_policy() {
        let full = MetricLabels::default();
        assert_eq!(
            values(&topic_labels(&full, "user.42.inbox")),
            vec![("topic".to_owned(), "user.42.inbox".to_owned())]
        );

        let grouped = MetricLabels::bounded(vec![
            TopicPattern::new("user.*.inbox").expect("pattern"),
            TopicPattern::new("room.*.*").expect("pattern"),
        ]);
        assert!(!grouped.connection_ids);
        assert_eq!(
            values(&topic_labels(&grouped, "user.42.inbox")),
            vec![("topic".to_owned(), "user.*.inbox".to_owned())]
        );
        assert_eq!(
            values(&topic_labels(&grouped, "room.r1.chat")),
            vec![("topic".to_owned(), "room.*.*".to_owned())]
        );
        assert_eq!(
            values(&topic_labels(&grouped, "events.x")),
            vec![("topic".to_owned(), "other".to_owned())]
        );

        let omitted = MetricLabels::new(TopicLabels::Omitted, false);
        assert!(topic_labels(&omitted, "user.42.inbox").is_empty());
    }
}
