//! The [`WalWriter`]: appends entries to the active segment, rotating on size.

use std::path::PathBuf;

use quicmq_core::Message;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncWriteExt, BufWriter};
use tracing::debug;

use crate::config::WalConfig;
use crate::entry::encode_entry;
use crate::error::WalError;
use crate::segment::{scan_segments, segment_path, SegmentId, WAL_FORMAT_VERSION};

/// Appends messages to the write-ahead log.
///
/// A writer owns exactly one open segment file at a time — the active segment.
/// Each [`append`](WalWriter::append) writes one entry; when the active segment
/// would exceed `max_segment_bytes` the writer rotates to a fresh segment with
/// the next id before writing.
///
/// Writes pass through a [`BufWriter`] for efficiency. The OS buffer is *not*
/// guaranteed durable until [`flush`](WalWriter::flush) is called, which the
/// broker does after every append in Phase 2.
pub struct WalWriter {
    dir: PathBuf,
    max_segment_bytes: u64,
    /// The id of the segment currently being written.
    active_id: SegmentId,
    /// Buffered handle to the active segment, opened for append.
    file: BufWriter<File>,
    /// Bytes written to the active segment so far, used for rotation decisions.
    active_len: u64,
}

impl WalWriter {
    /// Opens a writer over the configured directory.
    ///
    /// If the directory already contains segments, writing continues by
    /// appending to the latest one (highest id). Otherwise segment
    /// `0000000000000000.wal` is created. The directory itself is created if it
    /// does not exist.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] if the directory cannot be created or scanned, a
    /// segment name is malformed, or the segment file cannot be opened.
    pub async fn open(config: WalConfig) -> Result<Self, WalError> {
        let existing = scan_segments(&config.dir).await?;
        let active_id = existing.last().copied().unwrap_or(0);
        let path = segment_path(&config.dir, active_id);

        // Append mode so an existing segment is continued rather than truncated.
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await?;
        let existing_len = file.metadata().await?.len();
        let mut file = BufWriter::new(file);
        // A brand-new (empty) segment needs its format version byte written
        // before any entry. An existing segment already carries it.
        let active_len = write_version_if_empty(&mut file, existing_len).await?;
        debug!(?path, active_id, active_len, "wal writer opened");

        Ok(Self {
            dir: config.dir,
            max_segment_bytes: config.max_segment_bytes,
            active_id,
            file,
            active_len,
        })
    }

    /// Appends `msg` as a single entry, rotating first if the active segment is
    /// already at or beyond its size limit.
    ///
    /// Rotation happens *before* the write when the current segment has reached
    /// the limit, so each entry lands wholly within one segment and is never
    /// split across a boundary.
    ///
    /// # Errors
    ///
    /// Returns [`WalError::Io`] if the write or a rotation fails.
    #[tracing::instrument(
        name = "WalWriter::append",
        skip(self, msg),
        fields(segment_id = self.active_id, msg_id = msg.id.as_u64())
    )]
    pub async fn append(&mut self, msg: &Message) -> Result<(), WalError> {
        let started = std::time::Instant::now();

        // Rotate when the active segment has reached its limit and already holds
        // at least one entry. The `active_len > 0` guard ensures an entry larger
        // than `max_segment_bytes` still gets written (to its own segment)
        // rather than rotating forever.
        if self.active_len >= self.max_segment_bytes && self.active_len > 0 {
            self.rotate().await?;
            // The span's `segment_id` was recorded before rotation; correct it to
            // the segment this entry actually lands in.
            tracing::Span::current().record("segment_id", self.active_id);
        }

        let bytes = encode_entry(msg);
        self.file.write_all(&bytes).await?;
        self.active_len += bytes.len() as u64;

        // Observability: time per append and the current segment count. The
        // count is `active_id + 1` because segment ids are zero-based and
        // monotonic, so the active id equals the number of prior segments.
        metrics::histogram!("wal_append_duration_seconds").record(started.elapsed().as_secs_f64());
        metrics::gauge!("wal_segment_count").set((self.active_id + 1) as f64);
        Ok(())
    }

    /// Flushes buffered writes through to the operating system.
    ///
    /// After this returns the bytes have left the in-process buffer; the broker
    /// calls it after each append for simple, correct durability semantics.
    ///
    /// # Errors
    ///
    /// Returns [`WalError::Io`] if the underlying flush fails.
    pub async fn flush(&mut self) -> Result<(), WalError> {
        self.file.flush().await?;
        Ok(())
    }

    /// Closes the active segment and opens the next one.
    async fn rotate(&mut self) -> Result<(), WalError> {
        // Flush the segment we are leaving so nothing is lost at the boundary.
        self.file.flush().await?;
        let next_id = self.active_id + 1;
        let path = segment_path(&self.dir, next_id);
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await?;
        debug!(?path, next_id, "wal rotated to new segment");
        self.active_id = next_id;
        let mut file = BufWriter::new(file);
        // The fresh segment is empty, so it always gets a version byte.
        self.active_len = write_version_if_empty(&mut file, 0).await?;
        self.file = file;
        Ok(())
    }
}

/// Writes the [`WAL_FORMAT_VERSION`] byte to `file` when the segment is empty,
/// returning the segment length to track from. For an existing non-empty
/// segment the version byte is already present and `existing_len` is returned
/// unchanged.
async fn write_version_if_empty(
    file: &mut BufWriter<File>,
    existing_len: u64,
) -> Result<u64, WalError> {
    if existing_len == 0 {
        file.write_all(&[WAL_FORMAT_VERSION]).await?;
        file.flush().await?;
        Ok(1)
    } else {
        Ok(existing_len)
    }
}
