//! Broker configuration.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

pub use quicmq_wal::BatchConfig;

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
        }
    }
}
