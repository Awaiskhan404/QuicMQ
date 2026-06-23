//! Frame codec throughput: encode a `PUBLISH` frame, then decode it back.
//!
//! Measures the in-memory serialization path that sits on every published and
//! delivered message, across payload sizes from a small control message to a
//! large bulk transfer. No I/O is involved — this isolates the codec itself.

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use quicmq_core::codec::{decode_frame, encode_frame};
use quicmq_core::{ContentType, Frame, Priority, TopicName};

/// Builds a `PUBLISH` frame on `topic` carrying `size` payload bytes.
fn publish_frame(size: usize) -> Frame {
    Frame::Publish {
        topic: TopicName::new("bench.topic").expect("valid topic"),
        content_type: ContentType::Raw,
        priority: Priority::Normal,
        payload: Bytes::from(vec![0xABu8; size]),
    }
}

/// Encodes then decodes `frame`, returning the decoded frame so the optimizer
/// cannot elide the round-trip.
fn roundtrip(frame: &Frame) -> Frame {
    let bytes = encode_frame(frame);
    // The wire format is `[u32 len][u8 type][payload]`; `decode_frame` takes the
    // type byte and the payload, so split the encoded buffer accordingly.
    let type_byte = bytes[4];
    let payload = bytes.slice(5..);
    decode_frame(type_byte, payload).expect("decode succeeds")
}

fn bench_frame_codec(c: &mut Criterion) {
    let mut group = c.benchmark_group("frame_codec");

    for (name, size) in [
        ("publish_small", 64usize),
        ("publish_medium", 4 * 1024),
        ("publish_large", 64 * 1024),
    ] {
        let frame = publish_frame(size);
        group.throughput(Throughput::Bytes(size as u64));
        group.bench_with_input(
            BenchmarkId::new("encode_and_decode", name),
            &frame,
            |b, frame| {
                b.iter(|| {
                    let decoded = roundtrip(criterion::black_box(frame));
                    criterion::black_box(decoded);
                });
            },
        );
    }

    group.finish();
}

criterion_group!(benches, bench_frame_codec);
criterion_main!(benches);
