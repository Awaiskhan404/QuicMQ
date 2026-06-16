# quicmq

A message broker built on QUIC. Each topic subscription is an independent
QUIC stream — a slow consumer on topic A cannot stall messages on topic B.

## Why QUIC

- **Stream multiplexing eliminates head-of-line blocking.** Each subscription
  is a separate QUIC stream, so a stalled or lagging consumer on one topic does
  not block delivery on any other — unlike a single TCP connection, where one
  slow read backs up every topic sharing the socket.
- **TLS 1.3 is built into the transport.** Every connection is encrypted and
  authenticated by the QUIC handshake; there is no unencrypted mode.
- **0-RTT reconnection.** QUIC resumes a prior session without a full handshake
  round-trip, so reconnecting clients start sending immediately.

## Architecture

```
Publisher                  Broker                    Consumer
    |                        |                           |
    |── QUIC Connection ─────|── QUIC Connection ────────|
    |   control stream  ────>|                           |
    |   PUBLISH(orders) ────>|── stream: orders ─────────|
    |   PUBLISH(events) ────>|── stream: events ─────────|
```

One unidirectional QUIC stream per topic subscription. A single bidirectional
control stream carries everything the client sends — `SUBSCRIBE`, `PUBLISH`,
`ACK`, `REPLAY`, `PING` — plus the broker's `PONG` and `ERROR` replies. Message
`DELIVER` frames arrive on the per-topic delivery streams the broker opens, one
per subscription.

## Install

### macOS (Homebrew)

```sh
brew tap awaiskhan404/quicmq
brew install quicmq
```

### Linux/Ubuntu (apt)

```sh
curl -fsSL https://awaiskhan404.github.io/quicmq/apt/setup.sh | sh
```

### Linux/any (install.sh)

```sh
curl -fsSL https://awaiskhan404.github.io/quicmq/install.sh | sh
```

### Docker

```sh
docker run --rm -p 4242:4242 ghcr.io/awaiskhan404/quicmq:latest
```

### From source (cargo install)

```sh
git clone https://github.com/Awaiskhan404/quicmq
cargo install --path quicmq/crates/quicmq-broker
cargo install --path quicmq/crates/quicmq-cli
```

## Quick start

Start the broker. With no certificate configured it generates a self-signed one
at startup (development only).

```sh
quicmq-broker --addr 127.0.0.1:4242
```

Subscribe to a topic. The subscriber prints each message as it arrives.

```sh
quicmq sub orders --addr 127.0.0.1:4242
```

Publish a message from another terminal.

```sh
quicmq pub orders "hello" --addr 127.0.0.1:4242
```

Replay the topic's full WAL history before live delivery begins, then continue
streaming live messages on the same subscription:

```sh
quicmq sub orders --replay 0 --addr 127.0.0.1:4242
```

`--replay 0` replays from the start; `--replay <id>` replays from that message
id forward.

## Protocol

All integers are big-endian. Strings are UTF-8. Each frame is a 4-byte `length`
(the byte count of `payload` only), a 1-byte `type`, then `payload`.

```
+──────────────────+────────────────+──────────────────────+
│ length: u32      │ type: u8       │ payload: [u8; length] │
+──────────────────+────────────────+──────────────────────+
  4 bytes            1 byte           variable
```

| Type | Name      | Payload layout                                                |
|------|-----------|---------------------------------------------------------------|
| 0x01 | SUBSCRIBE | `[u16 topic_len][topic: utf8]`                                |
| 0x02 | PUBLISH   | `[u16 topic_len][topic: utf8][payload: bytes]`                |
| 0x03 | DELIVER   | `[u64 msg_id][u16 topic_len][topic: utf8][payload: bytes]`    |
| 0x04 | ERROR     | `[u16 code][u16 msg_len][msg: utf8]`                          |
| 0x05 | PING      | (empty)                                                       |
| 0x06 | PONG      | (empty)                                                       |
| 0x07 | ACK       | `[u64 msg_id]`                                                 |
| 0x08 | REPLAY    | `[u64 from_msg_id][u16 topic_len][topic: utf8]`               |

### Error codes

| Code | Name                | Meaning                              |
|------|---------------------|--------------------------------------|
| 1001 | TOPIC_NAME_INVALID  | Topic name failed validation          |
| 1002 | TOPIC_NAME_TOO_LONG | Topic name exceeds 255 bytes          |
| 1003 | PAYLOAD_TOO_LARGE   | Publish payload exceeds the limit     |
| 1004 | UNKNOWN_FRAME_TYPE  | Type byte is not a known frame        |
| 1005 | MALFORMED_FRAME     | Frame payload could not be parsed     |
| 1006 | RATE_LIMITED        | Connection exceeded its publish rate  |

### Topic name validation

- Not empty
- Maximum 255 bytes (UTF-8)
- Allowed characters: `[a-zA-Z0-9._-]`
- No leading or trailing `.`

## Performance

Measured with `cargo bench` (criterion) on an Apple M4 (Mac16,13), macOS 15.

| Benchmark                            | Time     |
|--------------------------------------|----------|
| Frame encode/decode, small (64 B)    | ~337 ns  |
| Broker single-subscriber round-trip  | ~74 µs   |

These are dev/criterion-measured figures; release builds are faster. Reproduce
with `cargo bench --workspace`.

## Configuration

The broker is configured through `BrokerConfig`. Fields and defaults:

| Field                    | Type                       | Default            |
|--------------------------|----------------------------|--------------------|
| `listen_addr`            | `SocketAddr`               | `127.0.0.1:4242`   |
| `certificate`            | `CertificateConfig`        | `SelfSigned`       |
| `max_payload_bytes`      | `usize`                    | `1048576` (1 MiB)  |
| `topic_channel_capacity` | `usize`                    | `1024`             |
| `wal_dir`                | `PathBuf`                  | `quicmq-wal`       |
| `max_segment_bytes`      | `u64`                      | `67108864` (64 MiB)|
| `metrics_addr`           | `Option<SocketAddr>`       | `None` (disabled)  |
| `default_rate_limit`     | `Option<RateLimitConfig>`  | `None` (disabled)  |

The broker binary exposes these CLI flags:

```sh
quicmq-broker [--addr 127.0.0.1:4242] [--cert <path> --key <path>] [--log-level info]
```

With no `--cert`/`--key` the broker generates a self-signed certificate at
startup. **Production deployments must supply a certificate from a real CA**;
the self-signed path is for local development only.

## Rust client

```rust
use bytes::Bytes;
use quicmq_client::{ClientConfig, QuicMQClient};
use quicmq_core::{MessageId, TopicName};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "127.0.0.1:4242".parse()?;

    // `danger_accept_any_certificate` is for the broker's dev self-signed cert.
    let config = ClientConfig::new(addr).danger_accept_any_certificate();
    let client = QuicMQClient::connect(config).await?;

    let topic = TopicName::new("orders")?;

    // Subscribe: each subscription is its own per-topic delivery stream.
    let mut subscriber = client.subscribe(topic.clone()).await?;

    // Publish, then flush so the frame reaches the broker.
    client.publish(topic.clone(), Bytes::from_static(b"hello")).await?;
    client.flush().await?;

    let message = subscriber.next().await?;
    println!("[{}] {} {:?}", message.id, message.topic, message.payload);
    client.ack(message.id).await?;

    // Replay WAL history from the start before/alongside live delivery.
    client.replay(topic, MessageId(0)).await?;

    client.close();
    Ok(())
}
```

## Roadmap

- Phase 1 ✅ Core pub/sub over QUIC
- Phase 2 ✅ WAL durability, message replay, per-topic streams
- Phase 3 ✅ Tracing, Prometheus metrics, rate limiting, benchmarks
- Phase 4 🔄 Distribution, packaging, multi-language clients
- Phase 5 ⬜ Python client, TypeScript client
- Phase 6 ⬜ Per-topic rate limits, consumer groups, reconnect identity

## License

Licensed under the [MIT License](LICENSE).
