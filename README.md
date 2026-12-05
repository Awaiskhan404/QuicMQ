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
| 0x04 | ERROR     | B → C     | `[u16 code][u16 msg_len][msg: utf8][u32 request_id]?` — the id is present when the error answers a request-scoped frame |
| 0x05 | PING      | both      | (empty)                                                                              |
| 0x06 | PONG      | both      | (empty)                                                                              |
| 0x07 | ACK       | C → B     | `[u64 msg_id]`                                                                       |
| 0x08 | REPLAY    | C → B     | `[u64 from_msg_id][u16 topic_len][topic: utf8]`                                      |
| 0x09 | AUTH      | C → B     | `[token: bytes]` — the whole payload is the opaque token                             |
| 0x0A | AUTH_OK   | B → C     | `[u16 id_len][principal_id: utf8]` — trailing bytes reserved, ignored by decoders    |
| 0x0B | SUBSCRIBE_REQ | C → B | `[u32 request_id][u8 flags][u64 after_id][u16 topic_len][topic: utf8]` — flag 0x01 RESUME |
| 0x0C | SUBSCRIBE_OK | B → C  | `[u32 request_id][u8 flags][u16 topic_len][topic: utf8]` — flag 0x01 EPHEMERAL; first frame of the subscription's delivery stream |
| 0x0D | UNSUBSCRIBE | C → B   | `[u32 request_id][u16 topic_len][topic: utf8]`                                        |
| 0x0E | UNSUBSCRIBE_OK | B → C | `[u32 request_id][u16 topic_len][topic: utf8]`                                     |
| 0x0F | PUBLISH_REQ | C → B   | `[u32 request_id][u16 topic_len][topic: utf8][u8 content_type][u8 priority][payload: bytes]` |
| 0x10 | PUBLISH_OK | B → C    | `[u32 request_id][u64 msg_id]`                                                         |
| 0x11 | SUBSCRIPTION_END | B → C | `[u16 code][u16 topic_len][topic: utf8][u16 reason_len][reason: utf8]` — last frame of an ended subscription |
| 0x12 | GOAWAY    | B → C     | `[u16 code][u16 reason_len][reason: utf8]` — sent before the broker closes the connection |

Over WebSocket, each binary message carries one or more complete frames in
exactly this encoding (the broker sends one frame per message). Text messages
are rejected with `MALFORMED_FRAME`.

### Request-scoped frames

`SUBSCRIBE`, `PUBLISH` and `ERROR` carry no correlation. The request-scoped
frames do: each request carries a client-chosen, non-zero `request_id`, and the
broker answers it with exactly one reply echoing the id — the matching `*_OK`,
or an `ERROR` whose trailing `request_id` names the request. A client can
therefore pipeline publishes and learn which one was refused, and knows a
subscription is live when its `SUBSCRIBE_OK` arrives.

- `SUBSCRIBE_REQ` subscribes in message-id order. On a durable topic the
  subscription never misses a message (a full queue is caught up from the
  WAL). With the `RESUME` flag the broker first delivers the retained messages
  with ids greater than `after_id`, then live ones, with no gap and no
  duplicate between them. `SUBSCRIBE_OK` is the first frame of the
  subscription's delivery stream (over QUIC, its own unidirectional stream);
  its `EPHEMERAL` flag says the topic keeps no history. A second request for
  the same topic replaces the subscription.
- `UNSUBSCRIBE` ends a subscription; `UNSUBSCRIBE_OK` confirms it.
- `SUBSCRIPTION_END` is the last frame of a request-scoped subscription the
  broker ended (topic closed or deleted, subscription removed by the
  embedder), after every message queued before the end.
- `GOAWAY` tells a client that uses request-scoped frames why the broker is
  about to close its connection (shutdown, or the embedder closing it).
- `RESYNC` (0x13, `[u16 topic_len][topic][u64 dropped]`) tells the subscriber
  of an ephemeral topic, in place on the subscription's delivery stream, that
  `dropped` messages were discarded there because it fell behind. The
  subscription stays live; the application refreshes its state.

A connection that never sends a request-scoped frame sees exactly the older
protocol: no new frame types and only error codes up to 1009.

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
| 1009 | REPLAY_UNAVAILABLE  | `REPLAY` on an ephemeral topic, which keeps no history, or a resumed subscription whose history could not be read. The connection stays open. |
| 1010 | TOPIC_CLOSED        | The topic is closed and accepts no publishes; also the `SUBSCRIPTION_END` code when it closes. Older clients get `NOT_AUTHORIZED` instead. |
| 1011 | TOPIC_DELETED       | `SUBSCRIPTION_END` code: the topic was deleted. |
| 1012 | SUBSCRIPTION_REVOKED | `SUBSCRIPTION_END` code: the embedding application removed the subscription. |
| 1013 | SHUTTING_DOWN       | `GOAWAY` code (and QUIC application close code): the broker is shutting down. |
| 1014 | CONNECTION_CLOSED   | `GOAWAY` code: the embedding application closed the connection. |
| 4000–4999 | (application) | `GOAWAY` codes an embedder chooses with `CloseReason::with_code`. |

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
subscribers. A request-scoped subscriber is told where it lost messages
(`RESYNC`; `Subscriber::next_event` returns `SubscriptionEvent::Resync`);
an older plain subscriber loses them silently. The class is resolved once per topic from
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

`subscribe_with(topic, SubscribeOptions::new().resume_after(id))` subscribes
in id order without ever missing a durable message, resuming after `id`.

### Topic lifecycle

```rust
handle.create_topic(&topic).await?;               // now, instead of on first use
handle.close_topic(&topic, "match over").await?;  // refuse publishes, end subscriptions
handle.delete_topic(&topic).await?;               // end subscriptions, remove WAL segments
handle.release_topic(&topic).await;               // unload an idle topic, keep its files
```

A closed durable topic keeps its history (a resumed subscription still
receives it, then ends) and stays closed across restarts. Deleted history's
message ids are never issued again.

### Connection control

```rust
handle.close_principal("user-42", CloseReason::with_code(4001, "signed out")?);
handle.close_connection(info.id, CloseReason::new("idle"));
handle.drop_principal_subscription("user-42", &topic, "left the room");
```

Closing sends `GOAWAY` to clients that understand it and closes the transport
with the same code and reason; `on_disconnect` runs as usual. Dropping a
subscription ends it with `SUBSCRIPTION_END SUBSCRIPTION_REVOKED` and keeps the
connection open.

## Performance

Measured with `cargo bench` (criterion) on an Apple M4 (Mac16,13), macOS 15.

| Benchmark                            | Time     |
|--------------------------------------|----------|
| Frame encode/decode, small (64 B)    | ~337 ns  |
| Broker single-subscriber round-trip  | ~74 µs   |

These are dev/criterion-measured figures; release builds are faster. Reproduce
with `cargo bench --workspace`.

**Fan-out.** A message's `DELIVER` frame is encoded once and its bytes shared
by every subscriber (QUIC writes them without copying; WebSocket sends them as
the binary message). `cargo bench -p quicmq-bench --bench fanout_encode`
compares this with encoding per subscriber: for 1,000 subscribers of a
256-byte message, 2 allocations (343 bytes) instead of 6,001 (825 KB), about
4.6 µs instead of 470-630 µs.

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
| `publish_limits`         | `Vec<PublishLimit>`        | empty (none)       |
| `max_frame_bytes`        | `usize`                    | `8388608` (raised to fit `max_payload_bytes`) |
| `metric_labels`          | `MetricLabels`             | full topic names and connection ids |

**Publish limits.** Each `PublishLimit` is a `TokenBucket` (`burst`, `refill`
per `per`) with a `LimitScope`: `Principal` (shared by all of a principal's
connections), `PrincipalAndTopic`, or `Topic` (shared by every publisher),
optionally restricted to topics matching a pattern and to one
`PrincipalKind`. Principal limits are checked before the hooks authorize a
publish, topic limits after (refused publishes never use a topic's budget).
A refused publish gets `RATE_LIMITED` (naming the scope and a retry delay)
and the connection stays open; in-process publishes are never limited.

**Frame size.** A client frame over `max_frame_bytes` is answered with
`PAYLOAD_TOO_LARGE` and the connection is closed (the frame is not read);
publishes over `max_payload_bytes` but within the frame limit get the
correlated `PAYLOAD_TOO_LARGE` and keep the connection.

**Metric labels.** `MetricLabels::bounded(patterns)` labels topics by the
first matching pattern (else `other`) and drops connection ids, so the number
of series stays bounded with per-user topics; `TopicLabels::Omitted` drops
topic labels altogether.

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

Request-scoped operations wait for the broker's answer, and resume points carry
subscriptions across reconnects without a gap:

```rust
use quicmq_client::{ClientError, ResumePoints, SubscribeOptions, SubscriptionEndReason};

let points = ResumePoints::new(); // keep across connections
let mut sub = client
    .subscribe_with(topic.clone(), SubscribeOptions::new().track(&points))
    .await?; // live when this returns, or Err(Rejected { code, .. })

let id = client
    .publish_acked(topic.clone(), payload, MessageContentType::Raw, MessagePriority::Normal)
    .await?; // the broker-assigned id, or why it refused

match sub.next().await {
    Ok(message) => { /* ... */ }
    Err(ClientError::SubscriptionEnded(SubscriptionEndReason::Lagged)) => {
        // resubscribe; `track` resumes after the last id this subscriber returned
    }
    Err(other) => { /* topic closed, revoked, connection closed ... */ }
}

// After a reconnect, the same `points` resume every topic where it stopped.
let reason = client.closed().await; // CloseReason::Broker { code, reason } from GOAWAY, Local, Lost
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
