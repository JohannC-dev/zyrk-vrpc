# funrun v2: orchestrator (`funrun`) + account sandbox (`funrun-sandbox`).
# Build context: the repository root (the crates share the Cargo workspace).
#   docker build -f crates/funrun/Dockerfile -t token-history-funrun .
# Run it with the options of deploy/funrun.compose.yml (capabilities, seccomp,
# writable cgroups): without them the start-up probe fails and funrun exits.
FROM rust:1.91-bookworm@sha256:c1e5f19e773b7878c3f7a805dd00a495e747acbdc76fb2337a4ebf0418896b33 AS build
WORKDIR /src
# Prebuilt V8 of rusty_v8 =152.2.0, pinned: a tampered archive fails the build
# and the build never downloads V8 itself (crates/funrun-sandbox/README.md).
ADD --checksum=sha256:b6683e9afcb77fbd8cb2c3acf45d34d52029ab216b332522c95179c12f0fed3c \
    https://github.com/denoland/rusty_v8/releases/download/v152.2.0/librusty_v8_release_x86_64-unknown-linux-gnu.a.gz /rv8/
ENV RUSTY_V8_ARCHIVE=/rv8/librusty_v8_release_x86_64-unknown-linux-gnu.a.gz \
    RUSTY_V8_ARCHIVE_SHA256=b6683e9afcb77fbd8cb2c3acf45d34d52029ab216b332522c95179c12f0fed3c
ARG CARGO_BUILD_JOBS=4
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY src src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p funrun --bin funrun \
    && cargo build --release --locked -p funrun-sandbox --bin funrun-sandbox \
    && cargo build --release --locked -p history-columns --bin funrun-live-index \
    && mkdir -p /out \
    && cp target/release/funrun target/release/funrun-sandbox target/release/funrun-live-index /out/ \
    && strip /out/*

FROM debian:bookworm-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc
# tini relays SIGTERM and reaps; wget serves the healthcheck.
RUN apt-get update && apt-get install -y --no-install-recommends tini ca-certificates wget \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /data/funrun /thp2 && chmod 0700 /data/funrun
COPY --from=build /out/ /usr/local/bin/
ENV HOST=0.0.0.0 PORT=8790 \
    FUNRUN_DB=/data/funrun/funrun.sqlite \
    FUNRUN_RUN_DIR=/tmp/funrun \
    FUNRUN_SANDBOX_BIN=/usr/local/bin/funrun-sandbox \
    FUNRUN_LIVE_INDEX_BIN=/usr/local/bin/funrun-live-index \
    FUNRUN_THP2_DIR=/thp2/thp2
# The orchestrator runs as uid 0 *without* root's powers: the compose file
# drops every capability but SETUID/SETGID, which it needs to start each
# account's sandbox under that account's own uid (FUNRUN_SANDBOX_UID_BASE…).
# Docker gives no capability to a non-root USER (no ambient set) and
# no-new-privileges forbids file capabilities, so a non-root orchestrator
# could not do it. Guest code only ever runs in the sandboxes, as non-root
# uids without any capability.
USER 0:0
EXPOSE 8790
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["funrun"]
