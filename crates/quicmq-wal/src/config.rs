//! Write-ahead log configuration.

use std::path::PathBuf;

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
