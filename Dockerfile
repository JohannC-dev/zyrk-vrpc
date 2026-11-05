# API THP2 en lecture seule ; history2 reste disponible comme outil hors service.
FROM rust:1.91-alpine3.22 AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY src src
RUN cargo build --release --locked --bin token-api --bin history2 \
    && strip target/release/token-api target/release/history2

FROM alpine:3.22
# tini relaie SIGTERM ; ca-certificates pour les commandes history2.
RUN apk add --no-cache tini ca-certificates && adduser -S -u 10001 -h /data app
COPY --from=build /src/target/release/token-api /src/target/release/history2 /usr/local/bin/
USER app
ENTRYPOINT ["/sbin/tini", "--"]
CMD ["token-api", "run", "--thp2", "/thp2", "--listen", "0.0.0.0:8787"]
