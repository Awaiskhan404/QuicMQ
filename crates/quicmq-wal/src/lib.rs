#![deny(clippy::all)]
//! Append-only write-ahead log for quicmq message durability.
//!
//! Every published message is appended to the WAL before it is fanned out to
//! subscribers, so the broker can replay messages from any offset after a
//! restart. The log is split into fixed-size *segment* files named
//! `{id:016x}.wal`; a [`WalWriter`] appends to the latest segment and rotates
//! to a new one when it grows past `max_segment_bytes`, while a [`WalReader`]
//! streams entries back across all segments in publish order.
//!
//! Each entry carries a CRC32 over its body, so truncation or corruption is
//! detected on read rather than silently delivering a bad message.

mod config;
mod entry;
mod error;
mod reader;
mod segment;
mod writer;

pub use config::{WalConfig, DEFAULT_MAX_SEGMENT_BYTES};
pub use error::WalError;
pub use reader::WalReader;
pub use writer::WalWriter;

#[cfg(test)]
mod tests {
    use std::path::Path;

    use bytes::Bytes;
    use futures::StreamExt;
    use quicmq_core::{ContentType, Message, MessageId, Priority, TopicName};
    use tempfile::TempDir;
    use tokio::fs;

    use super::*;

    fn message(id: u64, topic: &str, payload: &[u8]) -> Message {
        message_typed(
            id,
            topic,
            payload,
            ContentType::default(),
            Priority::default(),
        )
    }

    fn message_typed(
        id: u64,
        topic: &str,
        payload: &[u8],
        content_type: ContentType,
        priority: Priority,
    ) -> Message {
        Message::new(
            MessageId(id),
            TopicName::new(topic).expect("valid topic"),
            content_type,
            priority,
            Bytes::copy_from_slice(payload),
            id, // use id as a stand-in timestamp for determinism
        )
    }

    /// Collects a `read_from` stream into a vector, failing on the first error.
    async fn collect_from(dir: &Path, from: u64) -> Vec<Message> {
        let mut reader = WalReader::open(dir).await.expect("reader opens");
        let stream = reader
            .read_from(MessageId(from))
            .await
            .expect("stream constructed");
        let mut out = Vec::new();
        futures::pin_mut!(stream);
        while let Some(item) = stream.next().await {
            out.push(item.expect("entry reads cleanly"));
        }
        out
    }

    #[tokio::test]
    async fn wal_writer_creates_segment_on_open() {
        let dir = TempDir::new().expect("tempdir");
        let _writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");

        let segment = dir.path().join("0000000000000000.wal");
        assert!(segment.exists(), "segment 0 should be created on open");
    }

    #[tokio::test]
    async fn wal_writer_appends_single_entry() {
        let dir = TempDir::new().expect("tempdir");
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");
        writer
            .append(&message(0, "orders", b"one"))
            .await
            .expect("append");
        writer.flush().await.expect("flush");

        let read = collect_from(dir.path(), 0).await;
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].payload, Bytes::from_static(b"one"));
    }

    #[tokio::test]
    async fn wal_writer_appends_multiple_entries_in_order() {
        let dir = TempDir::new().expect("tempdir");
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");
        for i in 0..5u64 {
            writer
                .append(&message(i, "orders", format!("m{i}").as_bytes()))
                .await
                .expect("append");
        }
        writer.flush().await.expect("flush");

        let read = collect_from(dir.path(), 0).await;
        let ids: Vec<u64> = read.iter().map(|m| m.id.as_u64()).collect();
        assert_eq!(ids, vec![0, 1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn wal_reader_reads_all_entries() {
        let dir = TempDir::new().expect("tempdir");
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");
        for i in 0..3u64 {
            writer.append(&message(i, "t", b"x")).await.expect("append");
        }
        writer.flush().await.expect("flush");

        let read = collect_from(dir.path(), 0).await;
        assert_eq!(read.len(), 3);
    }

    #[tokio::test]
    async fn wal_reader_streams_entries_from_offset() {
        let dir = TempDir::new().expect("tempdir");
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");
        for i in 0..10u64 {
            writer.append(&message(i, "t", b"x")).await.expect("append");
        }
        writer.flush().await.expect("flush");

        let read = collect_from(dir.path(), 5).await;
        let ids: Vec<u64> = read.iter().map(|m| m.id.as_u64()).collect();
        assert_eq!(ids, vec![5, 6, 7, 8, 9]);
    }

    #[tokio::test]
    async fn wal_reader_skips_entries_before_offset() {
        let dir = TempDir::new().expect("tempdir");
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");
        for i in 0..4u64 {
            writer.append(&message(i, "t", b"x")).await.expect("append");
        }
        writer.flush().await.expect("flush");

        let read = collect_from(dir.path(), 2).await;
        assert!(read.iter().all(|m| m.id.as_u64() >= 2));
        assert_eq!(read.len(), 2);
    }

    #[tokio::test]
    async fn wal_reader_returns_empty_stream_for_offset_beyond_last_entry() {
        let dir = TempDir::new().expect("tempdir");
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");
        for i in 0..3u64 {
            writer.append(&message(i, "t", b"x")).await.expect("append");
        }
        writer.flush().await.expect("flush");

        let read = collect_from(dir.path(), 100).await;
        assert!(read.is_empty());
    }

    #[tokio::test]
    async fn wal_reader_detects_corrupted_crc_and_returns_error() {
        let dir = TempDir::new().expect("tempdir");
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");
        writer
            .append(&message(0, "t", b"hello"))
            .await
            .expect("append");
        writer.flush().await.expect("flush");

        // Corrupt the last byte (a payload byte) of the only segment.
        let path = dir.path().join("0000000000000000.wal");
        let mut bytes = fs::read(&path).await.expect("read segment");
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        fs::write(&path, &bytes).await.expect("write segment");

        let mut reader = WalReader::open(dir.path()).await.expect("reader opens");
        let stream = reader
            .read_from(MessageId(0))
            .await
            .expect("stream constructed");
        futures::pin_mut!(stream);
        let first = stream.next().await.expect("an item");
        assert!(matches!(first, Err(WalError::CorruptEntry { .. })));
    }

    #[tokio::test]
    async fn wal_writer_rotates_to_new_segment_when_size_exceeded() {
        let dir = TempDir::new().expect("tempdir");
        // Tiny segment limit forces rotation after the first entry.
        let config = WalConfig {
            dir: dir.path().to_path_buf(),
            max_segment_bytes: 16,
        };
        let mut writer = WalWriter::open(config).await.expect("writer opens");
        for i in 0..3u64 {
            writer
                .append(&message(i, "t", b"payload-bytes"))
                .await
                .expect("append");
        }
        writer.flush().await.expect("flush");

        // More than one segment file should now exist.
        let segments = super::segment::scan_segments(dir.path())
            .await
            .expect("scan");
        assert!(
            segments.len() > 1,
            "expected rotation to create multiple segments, got {segments:?}"
        );
    }

    #[tokio::test]
    async fn wal_reader_reads_across_multiple_segments() {
        let dir = TempDir::new().expect("tempdir");
        let config = WalConfig {
            dir: dir.path().to_path_buf(),
            max_segment_bytes: 16,
        };
        let mut writer = WalWriter::open(config).await.expect("writer opens");
        for i in 0..6u64 {
            writer
                .append(&message(i, "t", b"payload-bytes"))
                .await
                .expect("append");
        }
        writer.flush().await.expect("flush");

        let read = collect_from(dir.path(), 0).await;
        let ids: Vec<u64> = read.iter().map(|m| m.id.as_u64()).collect();
        assert_eq!(ids, vec![0, 1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn wal_recovery_reads_entries_written_before_process_restart() {
        let dir = TempDir::new().expect("tempdir");
        // First "process": write and drop the writer to simulate shutdown.
        {
            let mut writer = WalWriter::open(WalConfig::new(dir.path()))
                .await
                .expect("writer opens");
            for i in 0..3u64 {
                writer
                    .append(&message(i, "orders", b"survives"))
                    .await
                    .expect("append");
            }
            writer.flush().await.expect("flush");
        }

        // Second "process": a fresh reader sees the persisted entries.
        let read = collect_from(dir.path(), 0).await;
        assert_eq!(read.len(), 3);
        assert!(read
            .iter()
            .all(|m| m.payload == Bytes::from_static(b"survives")));

        // And a fresh writer continues the existing segment rather than
        // truncating it: after appending one more, all four are present.
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer reopens");
        writer
            .append(&message(3, "orders", b"more"))
            .await
            .expect("append");
        writer.flush().await.expect("flush");
        let read = collect_from(dir.path(), 0).await;
        assert_eq!(read.len(), 4);
    }

    #[tokio::test]
    async fn wal_reader_highest_id_returns_none_for_empty_dir() {
        let dir = TempDir::new().expect("tempdir");
        // A freshly created, never-written directory has no entries.
        let highest = WalReader::highest_id(dir.path())
            .await
            .expect("highest_id ok");
        assert_eq!(highest, None);

        // A non-existent directory is likewise treated as empty.
        let missing = dir.path().join("does-not-exist");
        let highest = WalReader::highest_id(&missing)
            .await
            .expect("highest_id ok");
        assert_eq!(highest, None);
    }

    #[tokio::test]
    async fn wal_reader_highest_id_returns_last_id_written() {
        let dir = TempDir::new().expect("tempdir");
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");
        for i in [3u64, 7, 42] {
            writer.append(&message(i, "t", b"x")).await.expect("append");
        }
        writer.flush().await.expect("flush");

        let highest = WalReader::highest_id(dir.path())
            .await
            .expect("highest_id ok");
        assert_eq!(highest, Some(MessageId(42)));
    }

    #[tokio::test]
    async fn wal_reader_highest_id_scans_last_segment_only() {
        let dir = TempDir::new().expect("tempdir");
        // A tiny segment limit forces rotation so the highest id lives in a
        // later segment, not segment 0.
        let config = WalConfig {
            dir: dir.path().to_path_buf(),
            max_segment_bytes: 16,
        };
        let mut writer = WalWriter::open(config).await.expect("writer opens");
        for i in 0..6u64 {
            writer
                .append(&message(i, "t", b"payload-bytes"))
                .await
                .expect("append");
        }
        writer.flush().await.expect("flush");

        // More than one segment must exist for this test to be meaningful.
        let segments = super::segment::scan_segments(dir.path())
            .await
            .expect("scan");
        assert!(segments.len() > 1, "expected multiple segments");

        // Corrupting segment 0 must not affect the result: highest_id reads only
        // the last segment, where the highest id (5) lives.
        let first = super::segment::segment_path(dir.path(), 0);
        let mut bytes = fs::read(&first).await.expect("read seg 0");
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        fs::write(&first, &bytes).await.expect("write seg 0");

        let highest = WalReader::highest_id(dir.path())
            .await
            .expect("highest_id ok despite corrupt earlier segment");
        assert_eq!(highest, Some(MessageId(5)));
    }

    #[tokio::test]
    async fn wal_entry_includes_content_type_and_priority() {
        let dir = TempDir::new().expect("tempdir");
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");
        let msg = message_typed(
            0,
            "vehicle.brake",
            b"0xDE",
            ContentType::CanFrame,
            Priority::Critical,
        );
        writer.append(&msg).await.expect("append");
        writer.flush().await.expect("flush");

        let read = collect_from(dir.path(), 0).await;
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].content_type, ContentType::CanFrame);
        assert_eq!(read[0].priority, Priority::Critical);
    }

    #[tokio::test]
    async fn wal_reader_returns_correct_content_type() {
        let dir = TempDir::new().expect("tempdir");
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");
        for (i, ct) in [ContentType::Json, ContentType::Cbor, ContentType::DdsCdr]
            .into_iter()
            .enumerate()
        {
            let msg = message_typed(i as u64, "t", b"x", ct, Priority::Normal);
            writer.append(&msg).await.expect("append");
        }
        writer.flush().await.expect("flush");

        let read = collect_from(dir.path(), 0).await;
        let cts: Vec<ContentType> = read.iter().map(|m| m.content_type).collect();
        assert_eq!(
            cts,
            vec![ContentType::Json, ContentType::Cbor, ContentType::DdsCdr]
        );
    }

    #[tokio::test]
    async fn wal_reader_returns_correct_priority() {
        let dir = TempDir::new().expect("tempdir");
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");
        for (i, p) in [
            Priority::Critical,
            Priority::High,
            Priority::Normal,
            Priority::Low,
        ]
        .into_iter()
        .enumerate()
        {
            let msg = message_typed(i as u64, "t", b"x", ContentType::Raw, p);
            writer.append(&msg).await.expect("append");
        }
        writer.flush().await.expect("flush");

        let read = collect_from(dir.path(), 0).await;
        let ps: Vec<Priority> = read.iter().map(|m| m.priority).collect();
        assert_eq!(
            ps,
            vec![
                Priority::Critical,
                Priority::High,
                Priority::Normal,
                Priority::Low
            ]
        );
    }

    #[tokio::test]
    async fn wal_reader_rejects_old_format_segment() {
        let dir = TempDir::new().expect("tempdir");
        // Write a real v2 segment, then overwrite its version byte with the old
        // 0x01 format marker to simulate a segment from Phase 2–4.
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");
        writer.append(&message(0, "t", b"x")).await.expect("append");
        writer.flush().await.expect("flush");
        drop(writer);

        let path = dir.path().join("0000000000000000.wal");
        let mut bytes = fs::read(&path).await.expect("read segment");
        assert_eq!(bytes[0], super::segment::WAL_FORMAT_VERSION);
        bytes[0] = 0x01; // old format
        fs::write(&path, &bytes).await.expect("write segment");

        let mut reader = WalReader::open(dir.path()).await.expect("reader opens");
        let stream = reader
            .read_from(MessageId(0))
            .await
            .expect("stream constructed");
        futures::pin_mut!(stream);
        let first = stream.next().await.expect("an item");
        assert!(matches!(
            first,
            Err(WalError::UnsupportedVersion {
                found: 0x01,
                expected: 0x02
            })
        ));
    }

    #[tokio::test]
    async fn wal_highest_id_works_with_new_format() {
        let dir = TempDir::new().expect("tempdir");
        let mut writer = WalWriter::open(WalConfig::new(dir.path()))
            .await
            .expect("writer opens");
        for i in [2u64, 5, 11] {
            let msg = message_typed(i, "t", b"x", ContentType::Json, Priority::High);
            writer.append(&msg).await.expect("append");
        }
        writer.flush().await.expect("flush");

        let highest = WalReader::highest_id(dir.path())
            .await
            .expect("highest_id ok");
        assert_eq!(highest, Some(MessageId(11)));
    }
}
