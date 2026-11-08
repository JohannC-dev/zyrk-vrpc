# funrun v2: orchestrator (`funrun`) + account sandbox (`funrun-sandbox`).
# Build context: the repository root (the crates share the Cargo workspace).
#   docker build -f crates/funrun/Dockerfile -t token-history-funrun .
FROM rust:1.91-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY src src
# `funrun-sandbox` comes from the executor thread (crates/funrun-sandbox); the
# image is only complete once both crates are merged on feat/funrun-v2.
RUN cargo build --release --locked -p funrun --bin funrun \
    && mkdir -p /out && cp target/release/funrun /out/ \
    && if [ -d crates/funrun-sandbox ]; then \
         cargo build --release --locked -p funrun-sandbox \
         && cp target/release/funrun-sandbox /out/; \
       else echo "warning: crates/funrun-sandbox missing, image has no sandbox" >&2; fi \
    && strip /out/*

FROM debian:bookworm-slim
# tini relays SIGTERM and reaps sandbox processes; wget serves the healthcheck.
RUN apt-get update && apt-get install -y --no-install-recommends tini ca-certificates wget \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10002 --create-home --home-dir /data/funrun funrun
COPY --from=build /out/ /usr/local/bin/
ENV HOST=0.0.0.0 PORT=8790 \
    FUNRUN_DB=/data/funrun/funrun.sqlite \
    FUNRUN_RUN_DIR=/tmp/funrun \
    FUNRUN_SANDBOX_BIN=/usr/local/bin/funrun-sandbox \
    FUNRUN_THP2_DIR=/thp2/thp2
USER funrun
EXPOSE 8790
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["funrun"]
