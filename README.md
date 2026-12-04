# quicmq

A message broker built on QUIC. Each topic subscription is an independent
QUIC stream — a slow consumer on topic A cannot stall messages on topic B.

## Why QUIC

- **Stream multiplexing eliminates head-of-line blocking.** Each subscription
  is a separate QUIC stream, so a stalled or lagging consumer on one topic does
  not block delivery on any other — unlike a single TCP connection, where one
  slow read backs up every topic sharing the socket.
- **TLS 1.3 is built into the transport.** Every connection is encrypted and
  authenticated by the QUIC handshake; there is no unencrypted mode. (Only the
  optional WebSocket listener can be run as plain `ws://`, explicitly, for
  deployments behind a TLS-terminating proxy.)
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
control stream carries everything the client sends — `AUTH`, `SUBSCRIBE`,
`PUBLISH`, `ACK`, `REPLAY`, `PING` — plus the broker's `AUTH_OK`, `PONG` and
`ERROR` replies. Message `DELIVER` frames arrive on the per-topic delivery
streams the broker opens, one per subscription.

For networks that block UDP, an optional **WebSocket listener** carries the
identical frame protocol over `wss://` (or `ws://` behind a TLS-terminating
proxy). Every frame shares the one socket; each `DELIVER` names its topic, so
the client routes them the same way. Authentication, authorization hooks,
delivery classes, rate limits and metrics behave identically on both
transports. The trade-off: over WebSocket a client that stops reading one topic
eventually stalls its other topics (never other clients or publishers).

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

| Type | Name      | Direction | Payload layout                                                                       |
|------|-----------|-----------|--------------------------------------------------------------------------------------|
| 0x01 | SUBSCRIBE | C → B     | `[u16 topic_len][topic: utf8]`                                                       |
| 0x02 | PUBLISH   | C → B     | `[u16 topic_len][topic: utf8][u8 content_type][u8 priority][payload: bytes]`         |
| 0x03 | DELIVER   | B → C     | `[u64 msg_id][u16 topic_len][topic: utf8][u8 content_type][u8 priority][payload: bytes]` |
| 0x04 | ERROR     | B → C     | `[u16 code][u16 msg_len][msg: utf8]`                                                 |
| 0x05 | PING      | both      | (empty)                                                                              |
| 0x06 | PONG      | both      | (empty)                                                                              |
| 0x07 | ACK       | C → B     | `[u64 msg_id]`                                                                       |
| 0x08 | REPLAY    | C → B     | `[u64 from_msg_id][u16 topic_len][topic: utf8]`                                      |
| 0x09 | AUTH      | C → B     | `[token: bytes]` — the whole payload is the opaque token                             |
| 0x0A | AUTH_OK   | B → C     | `[u16 id_len][principal_id: utf8]` — trailing bytes reserved, ignored by decoders    |

Over WebSocket, each binary message carries one or more complete frames in
exactly this encoding (the broker sends one frame per message). Text messages
are rejected with `MALFORMED_FRAME`.

### Error codes

| Code | Name                | Meaning                              |
|------|---------------------|--------------------------------------|
| 1001 | TOPIC_NAME_INVALID  | Topic name failed validation          |
| 1002 | TOPIC_NAME_TOO_LONG | Topic name exceeds 255 bytes          |
| 1003 | PAYLOAD_TOO_LARGE   | Publish payload exceeds the limit     |
| 1004 | UNKNOWN_FRAME_TYPE  | Type byte is not a known frame        |
| 1005 | MALFORMED_FRAME     | Frame payload could not be parsed     |
| 1006 | RATE_LIMITED        | Connection exceeded its publish rate  |
| 1007 | AUTHENTICATION_FAILED | First frame was not `AUTH`, the token was rejected, or it did not arrive within the auth timeout. The broker then closes the connection (QUIC application close code 1007). |
| 1008 | NOT_AUTHORIZED      | A hook refused the `SUBSCRIBE`, `PUBLISH` or `REPLAY`. The connection stays open. |
| 1009 | REPLAY_UNAVAILABLE  | `REPLAY` on an ephemeral topic, which keeps no history. The connection stays open. |

### Topic name validation

- Not empty
- Maximum 255 bytes (UTF-8)
- Allowed characters: `[a-zA-Z0-9._-]`
- No leading or trailing `.`

### Topic patterns

Configuration and policy use dot-separated topic patterns in which a whole
segment may be `*`, matching exactly one segment: `orders.*` matches
`orders.eu` but not `orders` or `orders.eu.retail`.

## Authentication and authorization

Both are opt-in; with neither configured the broker behaves exactly as before.

- **Authentication.** Give the broker an `Authenticator`
  (`Broker::with_authenticator`). The first frame on every connection must then
  be `AUTH` with an opaque token, accepted within `auth_timeout`. The
  authenticator turns the token into a `Principal` (a stable id, a kind —
  user, service, … — and free-form attributes); the connection is bound to it
  for its lifetime and the broker replies `AUTH_OK`. Anything else earns
  `AUTHENTICATION_FAILED` and the connection is closed. Clients set a token
  with `ClientConfig::with_auth_token`; `connect` then fails fast on rejection.
- **Hooks.** A `Hooks` implementation (`Broker::with_hooks`) receives
  `on_connect` / `on_disconnect` (exactly once per connection, however it ends)
  and decides `authorize_subscribe` (also consulted for every `REPLAY`) and
  `authorize_publish` from the principal and topic. Denials return
  `NOT_AUTHORIZED` and keep the connection open.

## Delivery classes

Each topic is **durable** (the default: written to the WAL before delivery,
replayable) or **ephemeral** (memory only, never logged, `REPLAY` refused).
Ephemeral subscribers have a bounded per-priority queue that drops the *oldest*
message when full, so a stalled consumer never blocks the publisher or other
subscribers. The class is resolved once per topic from
`BrokerConfig::delivery_classes` — ordered pattern rules plus a default — or
from an embedder's `DeliveryClassResolver`:

```rust
use quicmq_broker::{DeliveryClass, DeliveryClassRules};

config.delivery_classes = DeliveryClassRules::new(DeliveryClass::Durable)
    .with_rule("sensors.*.live".parse()?, DeliveryClass::Ephemeral);
```

## Embedding

An application can run the broker in-process and use it as its event bus:

```rust
use std::sync::Arc;
use quicmq_broker::{Broker, BrokerConfig, WebSocketConfig};

let mut config = BrokerConfig::new("0.0.0.0:4242".parse()?);
config.websocket = Some(WebSocketConfig::new("0.0.0.0:4243".parse()?));
let broker = Broker::bind(config).await?;
let handle = broker.handle(); // cloneable; usable before and after `run`
let broker = broker
    .with_authenticator(Arc::new(MyAuthenticator))
    .with_hooks(Arc::new(MyHooks { broker: handle.clone() }));
tokio::spawn(broker.run());

handle.publish(TopicName::new("events.started")?, Bytes::from_static(b"{}")).await?;
let mut local = handle.subscribe(TopicName::new("commands")?).await?;
while let Some(message) = local.recv().await { /* ... */ }
```

`BrokerHandle` calls are trusted: they bypass authentication, hooks and rate
limits, but honour delivery classes, the payload limit and priority order, and
fan out to network and in-process subscribers alike.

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
| `batch`                  | `Option<BatchConfig>`      | `None` (fsync per message) |
| `priority_channel_capacity` | `usize`                 | `1024`             |
| `websocket`              | `Option<WebSocketConfig>`  | `None` (QUIC only) |
| `auth_timeout`           | `Duration`                 | `10s`              |
| `max_auth_token_bytes`   | `usize`                    | `16384`            |
| `delivery_classes`       | `DeliveryClassRules`       | every topic durable |
| `ephemeral_queue_capacity` | `usize`                  | `256` (per subscriber, per priority) |

`WebSocketConfig` fields: `listen_addr`; `tls` (`WebSocketTls::BrokerCertificate`
— `wss://` with the broker certificate, the default — or `WebSocketTls::Plain`
for `ws://` behind a TLS-terminating proxy); `handshake_timeout` (10s);
`ping_interval` (20s); `idle_timeout` (60s). The authenticator, hooks and a
custom delivery-class resolver are installed on the bound `Broker`
(`with_authenticator`, `with_hooks`, `with_delivery_class_resolver`) rather
than in the config.

The broker binary exposes these CLI flags:

```sh
quicmq-broker [--addr 127.0.0.1:4242] [--cert <path> --key <path>]
              [--ws-addr 127.0.0.1:4243 [--ws-plain]] [--log-level info]
```

The `quicmq` CLI accepts `--transport quic|ws|ws-plain` (point `--addr` at the
WebSocket listener for `ws`) and `--token <token>`.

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

Transport and credentials are part of `ClientConfig`; the rest of the API is
the same on every transport:

```rust
use quicmq_client::{ClientConfig, QuicMQClient, Transport};

let quic = ClientConfig::new("203.0.113.7:4242".parse()?).with_auth_token(token.clone());
let ws = ClientConfig::new("203.0.113.7:443".parse()?)
    .with_transport(Transport::websocket())
    .with_auth_token(token);
// Try QUIC first, fall back to WebSocket (stops early on a rejected token).
let client = QuicMQClient::connect_with_fallback([quic, ws]).await?;
println!("connected as {:?}", client.principal_id());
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
