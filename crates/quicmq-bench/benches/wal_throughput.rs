//! Write-ahead log throughput: appending entries and reading them all back.
//!
//! Each append benchmark writes 1000 messages of a fixed size into a fresh
//! temporary WAL and flushes, measuring the durable-write path the broker runs
//! on every publish. The read benchmark streams 1000 pre-written entries back
//! from the start, measuring sequential replay. All file I/O lands in a
//! `tempfile` directory removed when the benchmark ends.

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use futures::StreamExt;
use quicmq_core::{Message, MessageId, TopicName};
use quicmq_wal::{WalConfig, WalReader, WalWriter};
use tokio::runtime::Runtime;

/// Number of messages each throughput benchmark moves.
const MESSAGE_COUNT: u64 = 1000;

/// Builds message `id` carrying a `size`-byte payload on a fixed topic.
fn message(id: u64, size: usize) -> Message {
    Message::new(
        MessageId(id),
        TopicName::new("bench.wal").expect("valid topic"),
        Bytes::from(vec![0x5Au8; size]),
        id, // id doubles as a deterministic timestamp
    )
}

/// Appends `MESSAGE_COUNT` messages of `size` bytes to a fresh WAL and flushes.
async fn append_run(size: usize) {
    let dir = tempfile::tempdir().expect("temp wal dir");
    let mut writer = WalWriter::open(WalConfig::new(dir.path()))
        .await
        .expect("writer opens");
    for id in 0..MESSAGE_COUNT {
        writer.append(&message(id, size)).await.expect("append");
    }
    writer.flush().await.expect("flush");
}

/// Writes `MESSAGE_COUNT` small messages into `dir` so a read benchmark has a
/// populated log to stream back.
async fn populate(dir: &std::path::Path, size: usize) {
    let mut writer = WalWriter::open(WalConfig::new(dir))
        .await
        .expect("writer opens");
    for id in 0..MESSAGE_COUNT {
        writer.append(&message(id, size)).await.expect("append");
    }
    writer.flush().await.expect("flush");
}

/// Streams every entry from the start of the WAL at `dir`, counting them.
async fn read_all(dir: &std::path::Path) -> usize {
    let mut reader = WalReader::open(dir).await.expect("reader opens");
    let stream = reader
        .read_from(MessageId(0))
        .await
        .expect("stream constructed");
    futures::pin_mut!(stream);
    let mut count = 0usize;
    while let Some(item) = stream.next().await {
        item.expect("entry reads cleanly");
        count += 1;
    }
    count
}

fn bench_wal(c: &mut Criterion) {
    let rt = Runtime::new().expect("tokio runtime");
    let mut group = c.benchmark_group("wal_throughput");

    for (name, size) in [("small_messages", 64usize), ("medium_messages", 4 * 1024)] {
        group.throughput(Throughput::Elements(MESSAGE_COUNT));
        group.bench_with_input(BenchmarkId::new("wal_append", name), &size, |b, &size| {
            b.to_async(&rt).iter(|| append_run(size));
        });
    }

    // Read benchmark: populate once, then time streaming the whole log back.
    let read_dir = tempfile::tempdir().expect("temp wal dir");
    rt.block_on(populate(read_dir.path(), 64));
    group.throughput(Throughput::Elements(MESSAGE_COUNT));
    group.bench_function("wal_read_all_from_start", |b| {
        b.to_async(&rt).iter(|| async {
            let count = read_all(read_dir.path()).await;
            assert_eq!(count as u64, MESSAGE_COUNT);
        });
    });

    group.finish();
}

criterion_group!(benches, bench_wal);
criterion_main!(benches);
