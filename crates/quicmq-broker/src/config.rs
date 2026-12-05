//! Broker configuration.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

pub use quicmq_wal::BatchConfig;

use crate::delivery::DeliveryClassRules;
pub use crate::registry::DEFAULT_EPHEMERAL_QUEUE_CAPACITY;

/// The default maximum payload size accepted by the broker: 1 MiB.
pub const DEFAULT_MAX_PAYLOAD_BYTES: usize = 1024 * 1024;

/// The default per-topic broadcast channel capacity.
pub const DEFAULT_TOPIC_CHANNEL_CAPACITY: usize = 1024;

/// The default capacity of each per-priority delivery channel per subscriber.
pub const DEFAULT_PRIORITY_CHANNEL_CAPACITY: usize = 1024;

/// The default maximum WAL segment size: 64 MiB.
pub const DEFAULT_MAX_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

/// How the broker obtains its TLS certificate.
#[derive(Debug, Clone)]
pub enum CertificateConfig {
    /// Generate a self-signed certificate at startup.
    ///
    /// Suitable for local development only. Clients must opt in to accepting an
    /// unverified certificate. Production deployments should use
    /// [`CertificateConfig::Files`] with a certificate from a real CA.
    SelfSigned,
    /// Load a PEM certificate chain and private key from disk.
    Files {
        /// Path to the PEM-encoded certificate chain.
        cert_path: PathBuf,
        /// Path to the PEM-encoded private key.
        key_path: PathBuf,
    },
}

/// A per-connection publish rate limit.
///
/// When set as [`BrokerConfig::default_rate_limit`], each connection may issue
/// at most `requests` `PUBLISH` frames per `per_duration` window; publishes
/// beyond that are rejected with a `RATE_LIMITED` error frame.
///
/// The limit is per-connection in Phase 3. Per-topic limits are Phase 4 scope.
#[derive(Debug, Clone)]
pub struct RateLimitConfig {
    /// The maximum number of publishes permitted within `per_duration`.
    pub requests: u64,
    /// The window over which `requests` publishes are permitted.
    pub per_duration: Duration,
}

/// A token bucket: up to `burst` operations at once, refilled at `refill`
/// tokens every `per`.
///
/// Each operation takes one token; an operation that finds no token is
/// refused. An idle bucket refills up to `burst`, so a client may burst after
/// a quiet period but cannot exceed `refill / per` on average.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TokenBucket {
    /// The bucket's capacity: how many operations may happen at once. At
    /// least 1.
    pub burst: u32,
    /// Tokens added every `per`. At least 1.
    pub refill: u32,
    /// The refill period. At least 1 ms.
    pub per: Duration,
}

impl TokenBucket {
    /// A bucket of `burst` tokens refilled at `per_second` tokens a second.
    pub fn per_second(burst: u32, per_second: u32) -> Self {
        Self {
            burst,
            refill: per_second,
            per: Duration::from_secs(1),
        }
    }

    /// The refill rate in tokens per second, with the documented minimums
    /// applied.
    pub(crate) fn rate_per_second(&self) -> f64 {
        let per = self.per.max(Duration::from_millis(1)).as_secs_f64();
        f64::from(self.refill.max(1)) / per
    }

    /// The capacity with its minimum applied.
    pub(crate) fn capacity(&self) -> f64 {
        f64::from(self.burst.max(1))
    }
}

/// Which publishes share one [`PublishLimit`] bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum LimitScope {
    /// One bucket per principal, across all of its connections and every
    /// topic the limit covers. Checked before the publish is authorized
    /// ([`Hooks::authorize_publish`](crate::Hooks::authorize_publish)), so it
    /// also bounds how often a principal can make the hooks work.
    Principal,
    /// One bucket per principal and topic. Checked after the publish is
    /// authorized.
    PrincipalAndTopic,
    /// One bucket per topic, shared by every publisher. Checked after the
    /// publish is authorized, so publishes the hooks refuse never use up a
    /// topic's budget.
    Topic,
}

impl LimitScope {
    /// A short name for error messages and metric labels.
    pub fn as_str(self) -> &'static str {
        match self {
            LimitScope::Principal => "principal",
            LimitScope::PrincipalAndTopic => "principal and topic",
            LimitScope::Topic => "topic",
        }
    }
}

/// A publish rate limit for network connections.
///
/// Configured in [`BrokerConfig::publish_limits`]. A publish is refused with
/// `RATE_LIMITED` (the `ERROR` names the limit's scope and when to retry) if
/// any limit that covers it has no token left; the connection stays open.
/// In-process publishes through a [`BrokerHandle`](crate::BrokerHandle) are
/// never limited.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishLimit {
    /// Which publishes share a bucket.
    pub scope: LimitScope,
    /// Only publishes to topics matching this pattern count against the
    /// limit; `None` covers every topic.
    pub topics: Option<quicmq_core::TopicPattern>,
    /// Only principals of this kind are limited; `None` limits every
    /// principal.
    pub principal_kind: Option<crate::PrincipalKind>,
    /// The bucket each key gets.
    pub bucket: TokenBucket,
}

impl PublishLimit {
    /// A limit of `scope` over every topic and every principal.
    pub fn new(scope: LimitScope, bucket: TokenBucket) -> Self {
        Self {
            scope,
            topics: None,
            principal_kind: None,
            bucket,
        }
    }

    /// Restricts the limit to topics matching `pattern`.
    pub fn for_topics(mut self, pattern: quicmq_core::TopicPattern) -> Self {
        self.topics = Some(pattern);
        self
    }

    /// Restricts the limit to principals of `kind`.
    pub fn for_principal_kind(mut self, kind: crate::PrincipalKind) -> Self {
        self.principal_kind = Some(kind);
        self
    }
}

/// How topic names appear in metric labels.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum TopicLabels {
    /// The topic name (the default). With topics per user or per session,
    /// the number of series grows without bound.
    #[default]
    Full,
    /// The text of the first pattern that matches the topic (for example
    /// `user.*.inbox`), or `other` when none does: one series per pattern.
    Grouped(Vec<quicmq_core::TopicPattern>),
    /// No topic label at all: one series per metric.
    Omitted,
}

/// Which labels the broker's metrics carry; see [`BrokerConfig::metric_labels`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct MetricLabels {
    /// The `topic` label of `messages_published_total`,
    /// `messages_delivered_total`, `publish_duration_seconds`,
    /// `active_subscriptions` and `messages_dropped_total`.
    pub topics: TopicLabels,
    /// Whether `messages_delivered_total` carries the `subscriber_id`
    /// (connection id) label. Each connection adds series, so turn it off
    /// for many connections.
    pub connection_ids: bool,
}

impl Default for MetricLabels {
    fn default() -> Self {
        Self {
            topics: TopicLabels::Full,
            connection_ids: true,
        }
    }
}

impl MetricLabels {
    /// Topic labels as `topics`, connection ids as `connection_ids`.
    pub fn new(topics: TopicLabels, connection_ids: bool) -> Self {
        Self {
            topics,
            connection_ids,
        }
    }

    /// Bounded labels: topics grouped by `patterns`, no connection ids.
    pub fn bounded(patterns: Vec<quicmq_core::TopicPattern>) -> Self {
        Self::new(TopicLabels::Grouped(patterns), false)
    }
}

/// The default time a connection has to authenticate when the broker has an
/// authenticator: from accept to a verified `AUTH` frame.
pub const DEFAULT_AUTH_TIMEOUT: Duration = Duration::from_secs(10);

/// The default maximum size of an `AUTH` token, in bytes.
pub const DEFAULT_MAX_AUTH_TOKEN_BYTES: usize = 16 * 1024;

/// The default WebSocket opening-handshake timeout (TCP accept to upgraded).
pub const DEFAULT_WEBSOCKET_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The default interval at which the broker pings idle WebSocket clients.
pub const DEFAULT_WEBSOCKET_PING_INTERVAL: Duration = Duration::from_secs(20);

/// The default time without any inbound WebSocket traffic (including pong
/// replies to the broker's pings) after which a connection is closed.
pub const DEFAULT_WEBSOCKET_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// How the WebSocket listener secures its connections.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum WebSocketTls {
    /// Serve `wss://`, using the same certificate as the QUIC endpoint
    /// ([`BrokerConfig::certificate`]). The default.
    #[default]
    BrokerCertificate,
    /// Serve plain `ws://` with no TLS.
    ///
    /// Only for deployments where a reverse proxy or load balancer terminates
    /// TLS in front of the broker. Never expose a plain listener directly.
    Plain,
}

/// Configuration for the optional WebSocket listener.
///
/// The WebSocket listener speaks exactly the same frame protocol as QUIC: each
/// binary WebSocket message carries one or more complete frames in the
/// standard `[u32 length][u8 type][payload]` encoding, and every subscription's
/// `DELIVER` frames are multiplexed onto the one connection (each `DELIVER`
/// names its topic). Authentication, authorization hooks, delivery classes,
/// rate limits and metrics behave identically on both transports.
///
/// WebSocket runs over a single TCP connection, so unlike QUIC a client that
/// stops reading one topic eventually stalls delivery of its other topics on
/// that connection. It never stalls publishers or other clients.
#[derive(Debug, Clone)]
pub struct WebSocketConfig {
    /// The TCP address the WebSocket listener binds.
    pub listen_addr: SocketAddr,
    /// `wss://` with the broker certificate (default) or plain `ws://`.
    pub tls: WebSocketTls,
    /// Maximum time from TCP accept to a completed TLS and WebSocket
    /// handshake; slower peers are dropped.
    pub handshake_timeout: Duration,
    /// How often the broker sends a WebSocket ping on an idle connection.
    pub ping_interval: Duration,
    /// How long the broker waits without receiving anything (messages, pings
    /// or pongs) before treating the client as gone. Must comfortably exceed
    /// `ping_interval`.
    pub idle_timeout: Duration,
}

impl WebSocketConfig {
    /// A `wss://` listener on `listen_addr` using the broker certificate and
    /// the default timeouts.
    pub fn new(listen_addr: SocketAddr) -> Self {
        Self {
            listen_addr,
            tls: WebSocketTls::BrokerCertificate,
            handshake_timeout: DEFAULT_WEBSOCKET_HANDSHAKE_TIMEOUT,
            ping_interval: DEFAULT_WEBSOCKET_PING_INTERVAL,
            idle_timeout: DEFAULT_WEBSOCKET_IDLE_TIMEOUT,
        }
    }

    /// A plain `ws://` listener on `listen_addr`, for use behind a
    /// TLS-terminating proxy. See [`WebSocketTls::Plain`].
    pub fn plain(listen_addr: SocketAddr) -> Self {
        Self {
            tls: WebSocketTls::Plain,
            ..Self::new(listen_addr)
        }
    }
}

/// Configuration for a [`crate::Broker`].
#[derive(Debug, Clone)]
pub struct BrokerConfig {
    /// The socket address the broker listens on.
    pub listen_addr: SocketAddr,
    /// How the broker's TLS certificate is obtained.
    pub certificate: CertificateConfig,
    /// The maximum `PUBLISH` payload size, in bytes. Larger publishes are
    /// rejected with an `ERROR` frame.
    pub max_payload_bytes: usize,
    /// The capacity of each topic's broadcast channel. When a subscriber falls
    /// this far behind it begins to lose messages (lagged), which the broker
    /// surfaces rather than blocking the publisher.
    pub topic_channel_capacity: usize,
    /// Directory under which per-topic write-ahead logs are stored. Each topic
    /// gets its own subdirectory so its segments are independent.
    pub wal_dir: PathBuf,
    /// The maximum size of a single WAL segment file, in bytes, before the
    /// writer rotates to a new segment.
    pub max_segment_bytes: u64,
    /// Address for the Prometheus `/metrics` scrape endpoint. `None` disables
    /// metrics entirely: no recorder is installed and no endpoint is served.
    pub metrics_addr: Option<SocketAddr>,
    /// Which labels the broker's metrics carry. The default labels by full
    /// topic name and by connection id, which grows without bound when
    /// topics are per user or connections many; see [`MetricLabels`].
    pub metric_labels: MetricLabels,
    /// The default per-connection publish rate limit. `None` disables rate
    /// limiting: every connection may publish without throttling.
    pub default_rate_limit: Option<RateLimitConfig>,
    /// Token-bucket publish limits per principal, per topic, or per
    /// principal and topic ([`PublishLimit`]). Empty (the default) imposes
    /// none. Applied to network publishes on both transports, in addition
    /// to [`default_rate_limit`](Self::default_rate_limit).
    pub publish_limits: Vec<PublishLimit>,
    /// The largest frame the broker reads from a client, in bytes (its
    /// payload, after the 5-byte header). Bounds what one connection can
    /// make the broker buffer. A client that sends a larger frame gets a
    /// `PAYLOAD_TOO_LARGE` error and is disconnected, since the rest of the
    /// frame is never read. Raised if needed to fit a publish of
    /// [`max_payload_bytes`](Self::max_payload_bytes) (so oversized
    /// publishes below this limit get the ordinary, correlated
    /// `PAYLOAD_TOO_LARGE` and the connection stays open), and capped at
    /// [`quicmq_core::codec::MAX_FRAME_PAYLOAD`] (the default).
    pub max_frame_bytes: usize,
    /// WAL batch configuration. `None` means immediate fsync per message (safer,
    /// slower). `Some` enables batched WAL writes, where non-critical messages
    /// are fsynced together; `Priority::Critical` always fsyncs immediately.
    pub batch: Option<BatchConfig>,
    /// Capacity of each per-priority delivery channel, per subscriber. Four such
    /// channels (Critical/High/Normal/Low) exist per subscriber.
    pub priority_channel_capacity: usize,
    /// The optional WebSocket listener. `None` (the default) serves QUIC only.
    pub websocket: Option<WebSocketConfig>,
    /// When the broker has an authenticator, how long a new connection has to
    /// open its control channel, send `AUTH`, and be verified. Ignored without
    /// an authenticator.
    pub auth_timeout: Duration,
    /// The largest `AUTH` token accepted, in bytes. Checked before the token
    /// is buffered, so an unauthenticated peer cannot make the broker allocate
    /// more than this.
    pub max_auth_token_bytes: usize,
    /// Which topics are durable and which ephemeral. The default makes every
    /// topic durable. An embedder can replace this with its own resolver via
    /// [`Broker::with_delivery_class_resolver`](crate::Broker::with_delivery_class_resolver).
    pub delivery_classes: DeliveryClassRules,
    /// Per-subscriber, per-priority capacity of an ephemeral topic's queue.
    /// When full, the oldest queued message of that priority is dropped.
    pub ephemeral_queue_capacity: usize,
}

/// The most a `PUBLISH_REQ` frame adds to its payload: request id, topic
/// length and the longest topic, content type and priority.
const PUBLISH_FRAME_OVERHEAD: usize = 4 + 2 + quicmq_core::topic::MAX_TOPIC_BYTES + 2;

impl BrokerConfig {
    /// The frame size limit the broker enforces: [`max_frame_bytes`](Self::max_frame_bytes),
    /// raised to fit a maximum publish, capped at the codec's ceiling.
    pub(crate) fn inbound_frame_limit(&self) -> u32 {
        let ceiling = quicmq_core::codec::MAX_FRAME_PAYLOAD;
        let wanted = self.max_frame_bytes.max(
            self.max_payload_bytes
                .saturating_add(PUBLISH_FRAME_OVERHEAD),
        );
        u32::try_from(wanted).unwrap_or(ceiling).min(ceiling)
    }

    /// Creates a development configuration: the given listen address, a
    /// self-signed certificate, default payload and channel limits, a WAL
    /// directory of `./quicmq-wal`, and metrics and rate limiting disabled.
    pub fn new(listen_addr: SocketAddr) -> Self {
        Self {
            listen_addr,
            certificate: CertificateConfig::SelfSigned,
            max_payload_bytes: DEFAULT_MAX_PAYLOAD_BYTES,
            topic_channel_capacity: DEFAULT_TOPIC_CHANNEL_CAPACITY,
            wal_dir: PathBuf::from("quicmq-wal"),
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
            metrics_addr: None,
            metric_labels: MetricLabels::default(),
            default_rate_limit: None,
            publish_limits: Vec::new(),
            max_frame_bytes: quicmq_core::codec::MAX_FRAME_PAYLOAD as usize,
            batch: None,
            priority_channel_capacity: DEFAULT_PRIORITY_CHANNEL_CAPACITY,
            websocket: None,
            auth_timeout: DEFAULT_AUTH_TIMEOUT,
            max_auth_token_bytes: DEFAULT_MAX_AUTH_TOKEN_BYTES,
            delivery_classes: DeliveryClassRules::default(),
            ephemeral_queue_capacity: DEFAULT_EPHEMERAL_QUEUE_CAPACITY,
        }
    }
}
