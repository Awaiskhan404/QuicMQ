//! Write-ahead log configuration.

use std::path::PathBuf;
use std::time::Duration;

/// The default maximum segment size: 64 MiB.
///
/// Matches the broker's default so a freshly configured broker and a bare
/// `WalConfig` agree on rotation behaviour.
pub const DEFAULT_MAX_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

/// Configuration for a [`crate::WalWriter`].
#[derive(Debug, Clone)]
pub struct WalConfig {
    /// Directory holding the WAL segment files. Created if it does not exist.
    pub dir: PathBuf,
    /// The maximum size of a single segment file, in bytes. Once a segment
    /// reaches this size the writer rotates to a new one before the next append.
    pub max_segment_bytes: u64,
}

impl WalConfig {
    /// Creates a configuration for `dir` with the default segment size.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
        }
    }
}

/// The default number of buffered messages that forces a batch flush.
pub const DEFAULT_MAX_BATCH_SIZE: usize = 500;

/// The default maximum time a buffered message is held before a flush.
pub const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_millis(5);

/// Configuration for batched WAL writes.
///
/// When a [`crate::WalWriter`] is opened with [`crate::WalWriter::open_batched`],
/// non-critical messages accumulate in memory and are fsynced together — either
/// when the buffer reaches `max_batch_size` or when `flush_interval` elapses,
/// whichever comes first. Batching trades a few milliseconds of latency for a
/// large throughput gain, since one fsync covers many messages.
///
/// `Priority::Critical` messages always bypass the buffer and fsync immediately.
#[derive(Debug, Clone)]
pub struct BatchConfig {
    /// Maximum messages to buffer before forcing a flush.
    /// Default: 500
    pub max_batch_size: usize,
    /// Maximum time to hold a message before forcing a flush.
    /// Default: 5ms
    pub flush_interval: Duration,
}

impl Default for BatchConfig {
    fn default() -> Self {
        Self {
            max_batch_size: DEFAULT_MAX_BATCH_SIZE,
            flush_interval: DEFAULT_FLUSH_INTERVAL,
        }
    }
}
