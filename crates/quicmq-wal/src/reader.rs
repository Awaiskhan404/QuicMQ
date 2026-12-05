//! The [`WalReader`]: streams entries across all segments from an offset.

use std::path::{Path, PathBuf};

use futures::stream::{self, Stream};
use quicmq_core::{Message, MessageId};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, BufReader};

use crate::entry::{decode_entry, Decoded};
use crate::error::WalError;
use crate::segment::{scan_segments, segment_path, SegmentId, WAL_FORMAT_VERSION};

/// Reads entries back from the write-ahead log.
///
/// A reader is opened against a directory and snapshots the set of segments
/// present at open time. [`read_from`](WalReader::read_from) produces an async
/// [`Stream`] of every message with id `>= from`, in ascending publish order
/// across all segments.
pub struct WalReader {
    dir: PathBuf,
    /// Segment ids present at open time, ascending.
    segments: Vec<SegmentId>,
}

impl WalReader {
    /// Opens a reader over the WAL directory.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] if the directory cannot be scanned or a segment
    /// name is malformed.
    pub async fn open(dir: &Path) -> Result<Self, WalError> {
        let segments = scan_segments(dir).await?;
        Ok(Self {
            dir: dir.to_path_buf(),
            segments,
        })
    }

    /// Returns the highest message id stored in the topic WAL at `dir`, or
    /// `None` if the directory is empty, contains no entries, or does not exist.
    ///
    /// Message ids are assigned in increasing order and segments are written in
    /// increasing id order, so the highest id is the last valid entry of the
    /// last segment. This reads only that final segment — not the whole log —
    /// making it cheap enough to call for every topic on broker startup.
    ///
    /// A trailing partial entry (an interrupted write) is skipped as a clean end
    /// of segment; a complete-but-corrupt entry surfaces as
    /// [`WalError::CorruptEntry`].
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] if the directory cannot be scanned or the last
    /// segment cannot be read or holds a corrupt entry.
    pub async fn highest_id(dir: &Path) -> Result<Option<MessageId>, WalError> {
        // A missing directory simply has no history yet.
        if tokio::fs::metadata(dir).await.is_err() {
            return Ok(None);
        }

        let segments = scan_segments(dir).await?;
        let Some(last) = segments.last().copied() else {
            return Ok(None);
        };

        let path = segment_path(dir, last);
        let file = File::open(&path).await?;
        let mut reader = BufReader::new(file);
        let mut buf = Vec::new();
        reader.read_to_end(&mut buf).await?;

        // Walk the segment's entries, keeping the id of the last complete one.
        let mut highest = None;
        let mut offset = entry_start_offset(&buf)?;
        while let Decoded::Entry { message, consumed } =
            decode_entry(&buf[offset..], offset as u64)?
        {
            highest = Some(message.id);
            offset += consumed;
        }
        Ok(highest)
    }

    /// Streams every entry whose message id is `>= from`, in order.
    ///
    /// Entries are read segment by segment in ascending id order. Within the
    /// stream, the first segments may be fully skipped and individual entries
    /// below `from` are filtered out, so the consumer sees only the requested
    /// suffix of the log. A request for an offset beyond the last written
    /// message yields an empty stream.
    ///
    /// The returned stream item is `Result<Message, WalError>`: a corrupt entry
    /// surfaces as an `Err` item and ends iteration, rather than being silently
    /// dropped.
    ///
    /// # Errors
    ///
    /// The outer `Result` is `Ok` once the stream is constructed; per-entry
    /// I/O and corruption errors are reported as `Err` items of the stream.
    #[tracing::instrument(name = "WalReader::read_from", skip(self), fields(from_id = from.as_u64()))]
    pub async fn read_from(
        &mut self,
        from: MessageId,
    ) -> Result<impl Stream<Item = Result<Message, WalError>>, WalError> {
        Ok(stream_segments(
            self.dir.clone(),
            self.segments.clone(),
            from,
        ))
    }

    /// Consumes the reader and streams every entry whose id is `>= from`, in
    /// order — the same entries as [`read_from`](Self::read_from), as a stream
    /// that owns its state, so it can be stored or moved to another task.
    ///
    /// The segment set is the one snapshotted when the reader was opened.
    pub fn into_stream(
        self,
        from: MessageId,
    ) -> impl Stream<Item = Result<Message, WalError>> + Send + 'static {
        stream_segments(self.dir, self.segments, from)
    }
}

/// Streams the entries with id `>= from` of `segments` (ascending) in `dir`.
fn stream_segments(
    dir: PathBuf,
    segments: Vec<SegmentId>,
    from: MessageId,
) -> impl Stream<Item = Result<Message, WalError>> + Send + 'static {
    // The stream walks the segment list, reading one segment's entries at a
    // time and emitting those with id >= from. State threaded through
    // `try_unfold` is the work queue: remaining segments and a buffer of
    // entries already decoded from the current segment.
    let state = StreamState {
        dir,
        segments: segments.into_iter(),
        pending: Vec::new().into_iter(),
        from,
    };

    stream::try_unfold(state, |mut state| async move {
        loop {
            // Drain any entries already decoded from the current segment.
            if let Some(message) = state.pending.next() {
                return Ok(Some((message, state)));
            }
            // Otherwise load the next segment, decode and filter it.
            match state.segments.next() {
                Some(id) => {
                    let path = segment_path(&state.dir, id);
                    let messages = read_segment_from(&path, state.from).await?;
                    state.pending = messages.into_iter();
                    // Loop back to emit from the freshly loaded segment.
                }
                // No more segments: the stream is exhausted.
                None => return Ok(None),
            }
        }
    })
}

/// Internal state threaded through the reader's `try_unfold` stream.
struct StreamState {
    dir: PathBuf,
    segments: std::vec::IntoIter<SegmentId>,
    pending: std::vec::IntoIter<Message>,
    from: MessageId,
}

/// Reads one segment fully into memory and returns its entries with id `>= from`.
///
/// Entries are decoded sequentially; a trailing partial entry (a write that did
/// not complete before a crash) is treated as a clean end of segment, while a
/// complete-but-corrupt entry surfaces as a [`WalError::CorruptEntry`].
async fn read_segment_from(path: &Path, from: MessageId) -> Result<Vec<Message>, WalError> {
    let file = File::open(path).await?;
    let mut reader = BufReader::new(file);
    let mut buf = Vec::new();
    reader.read_to_end(&mut buf).await?;

    let mut messages = Vec::new();
    let mut offset = entry_start_offset(&buf)?;
    // Decode entries until the tail no longer holds a complete one. A partial
    // trailing entry (an interrupted write) is the normal end of a segment.
    while let Decoded::Entry { message, consumed } = decode_entry(&buf[offset..], offset as u64)? {
        if message.id >= from {
            messages.push(message);
        }
        offset += consumed;
    }
    Ok(messages)
}

/// Validates a segment's leading format version byte and returns the byte offset
/// at which entry data begins.
///
/// An empty buffer (a zero-length segment file) has no version byte and no
/// entries; it is treated as a clean, empty segment. Any other first byte that
/// is not [`WAL_FORMAT_VERSION`] — notably `0x01`, the Phase 2–4 format — is
/// reported as [`WalError::UnsupportedVersion`].
fn entry_start_offset(buf: &[u8]) -> Result<usize, WalError> {
    match buf.first() {
        None => Ok(0),
        Some(&WAL_FORMAT_VERSION) => Ok(1),
        Some(&found) => Err(WalError::UnsupportedVersion {
            found,
            expected: WAL_FORMAT_VERSION,
        }),
    }
}
