//! The [`WalWriter`]: appends entries to the active segment, rotating on size.
//!
//! A writer can run in two modes:
//!
//! * **Unbatched** ([`WalWriter::open`]) — every [`append`](WalWriter::append)
//!   fsyncs before returning. Simple and maximally durable, but one fsync per
//!   message caps throughput.
//! * **Batched** ([`WalWriter::open_batched`]) — non-critical messages buffer in
//!   memory and are fsynced together on a size threshold or a time interval,
//!   amortising the fsync cost across many messages. `Priority::Critical`
//!   messages still bypass the buffer and fsync immediately.

use std::path::PathBuf;
use std::sync::Arc;

use quicmq_core::{Message, Priority};
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::{oneshot, Mutex};
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::config::{BatchConfig, WalConfig};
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
/// The segment state lives behind an [`Arc<Mutex<_>>`] so that, in batched mode,
/// a background flush task can drive the same buffer the caller appends to.
pub struct WalWriter {
    inner: Arc<Mutex<WriterInner>>,
    /// `Some` when batching is enabled. Holds the batch tuning parameters.
    batch: Option<BatchConfig>,
    /// The background interval-flush task, present only in batched mode. Aborted
    /// on drop so it never outlives the writer.
    flush_task: Option<tokio::task::JoinHandle<()>>,
}

/// The owned, mutable writer state shared with the background flush task.
struct WriterInner {
    dir: PathBuf,
    max_segment_bytes: u64,
    /// The id of the segment currently being written.
    active_id: SegmentId,
    /// Buffered handle to the active segment, opened for append.
    file: BufWriter<File>,
    /// Bytes written to the active segment so far, used for rotation decisions.
    active_len: u64,
    /// Pending entries awaiting a batched flush. Each carries its encoded bytes
    /// and a one-shot channel that resolves once the entry is durably fsynced.
    /// Empty in unbatched mode.
    buffer: Vec<BufferedEntry>,
    /// Set once the background flush task has performed its final drain after
    /// cancellation. Appends arriving after this fsync their own entry inline
    /// rather than parking on a buffer that will never be flushed again.
    closed: bool,
}

/// One entry queued for a batched flush, paired with its completion channel.
struct BufferedEntry {
    bytes: bytes::Bytes,
    done: oneshot::Sender<Result<(), WalError>>,
}

impl WalWriter {
    /// Opens an unbatched writer over the configured directory.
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
        let inner = WriterInner::open(config).await?;
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
            batch: None,
            flush_task: None,
        })
    }

    /// Opens a writer with batching enabled (recommended for production).
    ///
    /// Non-critical messages buffer in memory and are flushed together when the
    /// buffer reaches `batch.max_batch_size` or every `batch.flush_interval`,
    /// whichever comes first. A background task drives the interval flush and is
    /// stopped by `cancel`; on cancellation any remaining buffered entries are
    /// flushed so nothing acknowledged-as-pending is lost.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] for the same reasons as [`WalWriter::open`].
    pub async fn open_batched(
        config: WalConfig,
        batch: BatchConfig,
        cancel: CancellationToken,
    ) -> Result<Self, WalError> {
        let inner = Arc::new(Mutex::new(WriterInner::open(config).await?));

        // The background task periodically flushes the shared buffer until the
        // token fires, then performs one final flush so a clean shutdown drains
        // every queued entry.
        let task_inner = Arc::clone(&inner);
        let interval = batch.flush_interval;
        let flush_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => {
                        // Final drain. A failed flush is reported to each waiting
                        // caller via its one-shot channel inside `flush_locked`.
                        // Mark the writer closed so any append that pushes after
                        // this drain fsyncs itself inline rather than parking on a
                        // buffer that will never be flushed again.
                        let mut guard = task_inner.lock().await;
                        let _ = guard.flush_locked().await;
                        guard.closed = true;
                        return;
                    }
                    _ = tokio::time::sleep(interval) => {
                        let mut guard = task_inner.lock().await;
                        if !guard.buffer.is_empty() {
                            let _ = guard.flush_locked().await;
                        }
                    }
                }
            }
        });

        Ok(Self {
            inner,
            batch: Some(batch),
            flush_task: Some(flush_task),
        })
    }

    /// Appends `msg` as a single entry.
    ///
    /// In unbatched mode, or for any `Priority::Critical` message, the entry is
    /// written and fsynced before this returns. Otherwise the entry is buffered
    /// and the call awaits the batch flush that durably persists it — triggered
    /// by the size threshold or the interval task.
    ///
    /// Takes `&self` rather than `&mut self` so many tasks can append
    /// concurrently against one writer — essential for batching, where the
    /// throughput win comes from many in-flight appends coalescing into a single
    /// fsync. Internal mutation is guarded by a [`Mutex`].
    ///
    /// # Errors
    ///
    /// Returns [`WalError::Io`] if the write or fsync fails, or
    /// [`WalError::FlushChannelClosed`] if the writer was dropped before the
    /// pending batch could flush.
    pub async fn append(&self, msg: &Message) -> Result<(), WalError> {
        match &self.batch {
            // Unbatched: write and fsync immediately.
            None => {
                let mut guard = self.inner.lock().await;
                guard.write_and_sync(msg).await
            }
            Some(batch) => {
                // Critical messages never wait in the buffer.
                if msg.priority == Priority::Critical {
                    let mut guard = self.inner.lock().await;
                    return guard.write_and_sync(msg).await;
                }

                let bytes = encode_entry(msg);
                let (tx, rx) = oneshot::channel();
                {
                    let mut guard = self.inner.lock().await;
                    // After shutdown's final drain, no future flush will run, so
                    // persist this entry inline rather than parking forever.
                    if guard.closed {
                        return guard.write_and_sync(msg).await;
                    }
                    guard.buffer.push(BufferedEntry { bytes, done: tx });
                    if guard.buffer.len() >= batch.max_batch_size {
                        // Flush while holding the lock so the size trigger is not
                        // racy: every caller that pushed before the threshold is
                        // resolved by this flush.
                        guard.flush_locked().await?;
                    }
                }
                // Wait for whichever flush resolves our entry (this one, the
                // interval task, or a later size-triggered flush).
                rx.await.map_err(|_| WalError::FlushChannelClosed)?
            }
        }
    }

    /// Forces all buffered entries to disk immediately.
    ///
    /// In unbatched mode the buffer is always empty, so this only flushes the OS
    /// buffer of the active segment. In batched mode it writes every queued
    /// entry, fsyncs once, and resolves all pending [`append`](WalWriter::append)
    /// callers.
    ///
    /// # Errors
    ///
    /// Returns [`WalError::Io`] if the underlying write or fsync fails.
    pub async fn flush(&self) -> Result<(), WalError> {
        let mut guard = self.inner.lock().await;
        guard.flush_locked().await
    }
}

impl Drop for WalWriter {
    fn drop(&mut self) {
        // Stop the interval task so it cannot outlive the writer. Cancellation
        // would normally trigger a final drain, but on a bare drop (no token
        // fired) we simply abort; callers awaiting an un-flushed batch observe a
        // closed channel. Production shutdown uses the `CancellationToken` for a
        // clean drain instead.
        if let Some(task) = self.flush_task.take() {
            task.abort();
        }
    }
}

impl WriterInner {
    /// Opens the active segment for the configured directory.
    async fn open(config: WalConfig) -> Result<Self, WalError> {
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
            buffer: Vec::new(),
            closed: false,
        })
    }

    /// Encodes and writes `msg`, then fsyncs immediately. Used by the unbatched
    /// path and by critical-priority appends.
    async fn write_and_sync(&mut self, msg: &Message) -> Result<(), WalError> {
        let started = std::time::Instant::now();
        let bytes = encode_entry(msg);
        self.write_entry(&bytes).await?;
        self.sync().await?;

        metrics::histogram!("wal_append_duration_seconds").record(started.elapsed().as_secs_f64());
        metrics::gauge!("wal_segment_count").set((self.active_id + 1) as f64);
        Ok(())
    }

    /// Flushes the in-process buffer and fsyncs the active segment to disk.
    ///
    /// This is the durability barrier: until `sync_data` returns, an entry that
    /// was `write`-n may still live only in the OS page cache. Batching exists
    /// precisely to share the cost of this call across many entries — it is the
    /// expensive part of an append.
    async fn sync(&mut self) -> Result<(), WalError> {
        self.file.flush().await?;
        self.file.get_ref().sync_data().await?;
        Ok(())
    }

    /// Writes one already-encoded entry to the active segment, rotating first if
    /// the segment has reached its size limit.
    ///
    /// Rotation happens *before* the write when the current segment has reached
    /// the limit, so each entry lands wholly within one segment and is never
    /// split across a boundary.
    async fn write_entry(&mut self, bytes: &[u8]) -> Result<(), WalError> {
        // Rotate when the active segment has reached its limit and already holds
        // more than the lone version byte. The `active_len > 1` guard ensures an
        // entry larger than `max_segment_bytes` still gets written (to its own
        // segment) rather than rotating forever.
        if self.active_len >= self.max_segment_bytes && self.active_len > 1 {
            self.rotate().await?;
        }
        self.file.write_all(bytes).await?;
        self.active_len += bytes.len() as u64;
        Ok(())
    }

    /// Writes every buffered entry, fsyncs once, then resolves all waiters.
    ///
    /// A write or fsync failure is reported to *every* waiting caller so none
    /// hangs, and is also returned so the caller that triggered the flush sees
    /// it directly.
    async fn flush_locked(&mut self) -> Result<(), WalError> {
        if self.buffer.is_empty() {
            // Nothing queued: still fsync the active segment so an explicit
            // `flush()` is a true durability barrier even with no pending batch.
            self.sync().await?;
            return Ok(());
        }

        let started = std::time::Instant::now();
        let entries = std::mem::take(&mut self.buffer);

        // Write each entry, handling rotation between entries. On the first
        // error, report it to all waiters and abort the batch.
        let mut result = Ok(());
        for entry in &entries {
            if let Err(e) = self.write_entry(&entry.bytes).await {
                result = Err(io_error_string(&e));
                break;
            }
        }
        if result.is_ok() {
            // One fsync covers the whole batch — this is the throughput win.
            if let Err(e) = self.sync().await {
                result = Err(io_error_string(&e));
            }
        }

        let batch_len = entries.len();
        for entry in entries {
            let send = match &result {
                Ok(()) => Ok(()),
                Err(msg) => Err(WalError::FlushFailed(msg.clone())),
            };
            // A dropped receiver (caller gave up) is fine to ignore.
            let _ = entry.done.send(send);
        }

        metrics::histogram!("wal_batch_flush_duration_seconds")
            .record(started.elapsed().as_secs_f64());
        metrics::histogram!("wal_batch_flush_size").record(batch_len as f64);
        metrics::gauge!("wal_segment_count").set((self.active_id + 1) as f64);

        result.map_err(WalError::FlushFailed)
    }

    /// Closes the active segment and opens the next one.
    async fn rotate(&mut self) -> Result<(), WalError> {
        // Fsync the segment we are leaving so entries already written to it are
        // durable before we stop tracking it — a later `sync()` only covers the
        // new active segment.
        self.sync().await?;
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

/// Renders a [`WalError`] to an owned string so it can be cloned across the many
/// one-shot channels a single failed flush must notify. `std::io::Error` is not
/// `Clone`, so we capture its `Display` form once.
fn io_error_string(e: &WalError) -> String {
    e.to_string()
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
