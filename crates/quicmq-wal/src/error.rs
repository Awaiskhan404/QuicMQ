//! The [`WalError`] type covering I/O, encoding, and corruption failures.

use std::path::PathBuf;

use thiserror::Error;

/// Errors produced by the write-ahead log.
#[derive(Debug, Error)]
pub enum WalError {
    /// An I/O error occurred while reading from or writing to a segment file.
    #[error("wal i/o error: {0}")]
    Io(#[from] std::io::Error),

    /// The configured WAL directory could not be created or opened.
    #[error("failed to open wal directory {path}: {source}")]
    OpenDir {
        /// The directory that could not be opened.
        path: PathBuf,
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// A segment file name did not match the expected `{id:016x}.wal` form.
    ///
    /// The directory should contain only WAL segments; a stray file with a
    /// `.wal` extension whose stem is not 16 hex digits is reported rather than
    /// silently skipped, so corruption or misuse surfaces early.
    #[error("segment file name is not a valid 16-hex-digit id: {0:?}")]
    BadSegmentName(String),

    /// A WAL entry's stored CRC32 did not match its recomputed checksum.
    ///
    /// This means the entry was truncated or its bytes were corrupted on disk.
    #[error("wal entry at segment offset {offset} failed crc check (stored {stored:#010x}, computed {computed:#010x})")]
    CorruptEntry {
        /// Byte offset of the entry's CRC field within its segment.
        offset: u64,
        /// The CRC32 read from the file.
        stored: u32,
        /// The CRC32 recomputed over the entry body.
        computed: u32,
    },

    /// A WAL entry's encoded topic name failed validation on read-back.
    #[error("wal entry has invalid topic: {0}")]
    Topic(#[from] quicmq_core::TopicError),

    /// A WAL entry's topic bytes were not valid UTF-8.
    #[error("wal entry topic is not valid UTF-8")]
    TopicNotUtf8,
}
