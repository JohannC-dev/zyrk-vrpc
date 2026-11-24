# glibc avoids the contended musl allocator seen during archive conversion.
FROM rust:1.91-bookworm@sha256:c1e5f19e773b7878c3f7a805dd00a495e747acbdc76fb2337a4ebf0418896b33 AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY src src
# Cache mounts (same as crates/funrun/Dockerfile): with CI's persistent builder only
# the crates that changed are rebuilt. The binaries leave the mount through /out.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p token-history -p history-columns \
      --bin token-api --bin history2 --bin thp2-derived --bin thp2-snapshots --bin thp2-quotes --bin thp2-burns \
    && mkdir -p /out \
    && cp target/release/token-api target/release/history2 target/release/thp2-derived target/release/thp2-snapshots target/release/thp2-quotes target/release/thp2-burns /out/ \
    && strip /out/*

FROM debian:bookworm-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc
# tini relaie SIGTERM ; ca-certificates pour les commandes history2.
RUN apt-get update && apt-get install -y --no-install-recommends tini ca-certificates wget \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home --home-dir /data app \
    && install -d -o app -g app -m 0700 /var/cache/token-api
COPY --from=build /out/ /usr/local/bin/
USER app
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["token-api", "run", "--thp2", "/thp2", "--listen", "0.0.0.0:8787"]
