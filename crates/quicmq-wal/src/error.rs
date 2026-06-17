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

    /// A segment file began with a WAL format version byte this build cannot
    /// read. The only previously shipped version is `0x01` (Phase 2–4), which
    /// lacked the per-entry content type and priority fields added in Phase 5.
    #[error("unsupported wal format version {found:#04x}, expected {expected:#04x}")]
    UnsupportedVersion {
        /// The version byte read from the start of the segment file.
        found: u8,
        /// The version byte this build writes and understands.
        expected: u8,
    },

    /// A WAL entry carried a content-type byte with no known meaning.
    #[error("wal entry has unknown content type: {0}")]
    ContentType(#[from] quicmq_core::ContentTypeError),

    /// A WAL entry carried a priority byte with no known meaning.
    #[error("wal entry has unknown priority: {0}")]
    Priority(#[from] quicmq_core::PriorityError),

    /// A batched append was waiting on a flush, but the writer was dropped
    /// before the batch could be persisted, closing the completion channel.
    #[error("wal flush channel closed before batch was persisted")]
    FlushChannelClosed,

    /// A batched flush failed. The wrapped string is the underlying error's
    /// message: a flush serves many waiting appends at once and the source
    /// [`std::io::Error`] is not `Clone`, so its `Display` form is captured once
    /// and shared with every waiter.
    #[error("wal batch flush failed: {0}")]
    FlushFailed(String),
}
