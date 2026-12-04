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
    /// The default per-connection publish rate limit. `None` disables rate
    /// limiting: every connection may publish without throttling.
    pub default_rate_limit: Option<RateLimitConfig>,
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

impl BrokerConfig {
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
            default_rate_limit: None,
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
