FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY quicmq-broker /usr/local/bin/quicmq-broker
COPY quicmq        /usr/local/bin/quicmq
RUN chmod +x /usr/local/bin/quicmq-broker /usr/local/bin/quicmq
EXPOSE 4242
VOLUME ["/data"]
WORKDIR /data
ENV RUST_LOG=info
ENTRYPOINT ["quicmq-broker"]
CMD ["--addr", "0.0.0.0:4242"]
