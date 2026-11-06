# glibc avoids the contended musl allocator seen during archive conversion.
FROM rust:1.91-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY src src
RUN cargo build --release --locked --bin token-api --bin history2 \
    && strip target/release/token-api target/release/history2

FROM debian:bookworm-slim
# tini relaie SIGTERM ; ca-certificates pour les commandes history2.
RUN apt-get update && apt-get install -y --no-install-recommends tini ca-certificates wget \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home --home-dir /data app
COPY --from=build /src/target/release/token-api /src/target/release/history2 /usr/local/bin/
USER app
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["token-api", "run", "--thp2", "/thp2", "--listen", "0.0.0.0:8787"]
