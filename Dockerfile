# Image Rust : collecteur THP2 (history2) + base de service et API privée (token-api).
# Binaires musl statiques sur Alpine. Deux services à partir de la même image,
# même volume /data, un écrivain par fichier.
FROM rust:1.91-alpine3.22 AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY src src
RUN cargo build --release --locked --bin token-api --bin history2 \
    && strip target/release/token-api target/release/history2

FROM alpine:3.22
# tini relaie SIGTERM ; ca-certificates pour le RPC et PumpAPI en TLS.
RUN apk add --no-cache tini ca-certificates && adduser -S -u 10001 -h /data app
COPY --from=build /src/target/release/token-api /src/target/release/history2 /usr/local/bin/
USER app
VOLUME /data
ENTRYPOINT ["/sbin/tini", "--"]
CMD ["token-api", "run", "--data", "/data/serve", "--thp2", "/data/thp2", "--listen", "0.0.0.0:8787"]
