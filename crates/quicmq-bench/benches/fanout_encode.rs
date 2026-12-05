//! Fan-out encoding: what delivering one message to N subscribers costs.
//!
//! - `per_subscriber`: how the broker worked before shared fan-out — every
//!   subscriber's forwarder built its own `DELIVER` frame and the writer
//!   encoded it (`encode_frame`), an allocation and a payload copy (two, in
//!   `encode_frame`) per subscriber.
//! - `shared`: the message is encoded once (`encode_deliver`) and every
//!   subscriber writes a clone of the same `Bytes` (a reference-count bump).
//!
//! Before the timed runs the bench prints, from a counting allocator, how many
//! allocations and bytes one message to 1,000 subscribers costs each way.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use quicmq_core::codec::{encode_deliver, encode_frame};
use quicmq_core::{ContentType, Frame, Message, MessageId, Priority, TopicName};

/// Counts allocations and allocated bytes, passing everything to [`System`].
struct Counting;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static ALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);

// Safety: every call is forwarded unchanged to the system allocator.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        ALLOCATED_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn message(size: usize) -> Message {
    Message::new(
        MessageId(1_000_000),
        TopicName::new("room.0193a6e0-7b1c-7cc2-9d4e-1f2a3b4c5d6e.chat").expect("valid topic"),
        ContentType::Protobuf,
        Priority::Normal,
        Bytes::from(vec![0xABu8; size]),
        0,
    )
}

/// The old path: one frame and one encoding per subscriber.
fn per_subscriber(message: &Message, subscribers: usize) -> usize {
    let mut written = 0;
    for _ in 0..subscribers {
        let frame = Frame::Deliver {
            msg_id: message.id,
            topic: message.topic.clone(),
            content_type: message.content_type,
            priority: message.priority,
            payload: message.payload.clone(),
        };
        written += encode_frame(&frame).len();
    }
    written
}

/// The shared path: one encoding, a cheap clone per subscriber.
fn shared(message: &Message, subscribers: usize) -> usize {
    let frame = encode_deliver(message);
    let mut written = 0;
    for _ in 0..subscribers {
        written += frame.clone().len();
    }
    written
}

/// Allocations and bytes allocated by `run`.
fn measure(run: impl FnOnce() -> usize) -> (u64, u64) {
    let allocations = ALLOCATIONS.load(Ordering::Relaxed);
    let bytes = ALLOCATED_BYTES.load(Ordering::Relaxed);
    std::hint::black_box(run());
    (
        ALLOCATIONS.load(Ordering::Relaxed) - allocations,
        ALLOCATED_BYTES.load(Ordering::Relaxed) - bytes,
    )
}

fn report_allocations() {
    for size in [256usize, 4 * 1024] {
        let message = message(size);
        let (old_allocs, old_bytes) = measure(|| per_subscriber(&message, 1_000));
        let (new_allocs, new_bytes) = measure(|| shared(&message, 1_000));
        eprintln!(
            "fanout_encode: {size}-byte payload to 1000 subscribers: \
             per_subscriber {old_allocs} allocations / {old_bytes} bytes, \
             shared {new_allocs} allocations / {new_bytes} bytes"
        );
    }
}

fn bench_fanout(c: &mut Criterion) {
    report_allocations();
    let mut group = c.benchmark_group("fanout_encode");
    for subscribers in [100usize, 1_000] {
        for size in [256usize, 4 * 1024] {
            let message = message(size);
            group.throughput(Throughput::Elements(subscribers as u64));
            let id = format!("{subscribers}x{size}B");
            group.bench_with_input(BenchmarkId::new("per_subscriber", &id), &message, |b, m| {
                b.iter(|| per_subscriber(m, subscribers))
            });
            group.bench_with_input(BenchmarkId::new("shared", &id), &message, |b, m| {
                b.iter(|| shared(m, subscribers))
            });
        }
    }
    group.finish();
}

criterion_group!(benches, bench_fanout);
criterion_main!(benches);
