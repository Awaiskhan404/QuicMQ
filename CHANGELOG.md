# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Phase 4: distribution and packaging — README, CHANGELOG, CI and release
  workflows, cross-compilation, Docker images, install script, GitHub Pages
  docs site, apt repository, and Homebrew formula.

## [0.3.0] - 2026-06-16

Phase 3: production observability and load controls.

### Added
- `tracing` spans on frame read/write and message dispatch across broker and
  client.
- Prometheus metrics exporter behind `BrokerConfig::metrics_addr`, exposing a
  `/metrics` scrape endpoint (disabled by default).
- Per-connection publish rate limiting via a Tower layer, configured with
  `BrokerConfig::default_rate_limit`; rejected publishes return error code
  `1006 RATE_LIMITED`.
- `quicmq-bench` crate with criterion benchmarks for the frame codec, WAL
  append/read, and broker publish round-trip.

## [0.2.0] - 2026-05-20

Phase 2: durability and head-of-line-blocking elimination.

### Added
- Write-ahead log (`quicmq-wal`): append-only segmented binary log, one entry
  per published message, with CRC-checked records and segment rotation at
  `max_segment_bytes`.
- Message replay from an offset: clients send `REPLAY(topic, from_id)` to stream
  WAL history before live delivery.
- At-least-once delivery: the broker tracks per-subscriber acknowledgement; the
  `ACK` frame (`0x07`) was added to the protocol.
- Per-topic QUIC streams: each subscription is served on its own unidirectional
  stream so a slow consumer on one topic cannot block delivery on another.
- `REPLAY` frame (`0x08`) added to the wire protocol.

## [0.1.0] - 2026-04-15

Phase 1: core broker.

### Added
- `quicmq-core`: `TopicName` and `MessageId` newtypes, `Message`, the `Frame`
  enum and wire codec (`FrameEncoder`/`FrameDecoder`), and `ProtocolError`.
- `quicmq-broker`: QUIC server with `BrokerConfig`, topic registry, broadcast
  fan-out, per-connection handling, graceful shutdown via `CancellationToken`,
  and a self-signed certificate generated at startup for development.
- `quicmq-client`: async client with `connect`, `publish`, `subscribe`, and a
  `Subscriber` handle exposing `next()`.
- `quicmq-cli`: `quicmq pub` and `quicmq sub` commands with an `--addr` flag.

[Unreleased]: https://github.com/Awaiskhan404/quicmq/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/Awaiskhan404/quicmq/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/Awaiskhan404/quicmq/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/Awaiskhan404/quicmq/releases/tag/v0.1.0
