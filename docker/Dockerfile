# Build stage
FROM rust:1.85-slim AS builder
WORKDIR /build
COPY . .
RUN cargo build --release -p quicmq-broker -p quicmq-cli

# Runtime stage — minimal
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /build/target/release/quicmq-broker /usr/local/bin/
COPY --from=builder /build/target/release/quicmq /usr/local/bin/

# The broker writes its WAL to a relative `quicmq-wal` directory (the hardcoded
# default in BrokerConfig::new; there is no --wal-dir flag). Run from /data so
# that directory lands inside the mounted volume and survives container restarts.
WORKDIR /data
EXPOSE 4242
VOLUME ["/data/quicmq-wal"]
ENV RUST_LOG=info
ENTRYPOINT ["quicmq-broker"]
CMD ["--addr", "0.0.0.0:4242"]
