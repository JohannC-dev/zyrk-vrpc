# Builder et runtime sur la même version d'Alpine (libc, OpenSSL compatibles).
ARG ELIXIR=1.17.3
ARG OTP=27.1.2
ARG ALPINE=3.20.3
# Digests of the two base images above (multi-arch index): bump them with the versions
# (docker buildx imagetools inspect <image>:<tag>).
ARG ELIXIR_DIGEST=sha256:1ec24d1913fa669eb93797df02e70a021da73786ab2bbb1f0de1a6360ba90255
ARG ALPINE_DIGEST=sha256:1e42bbe2508154c9126d48c2b8a75420c3544343bf86fd041fb7527e017a4b4a
FROM hexpm/elixir:${ELIXIR}-erlang-${OTP}-alpine-${ALPINE}@${ELIXIR_DIGEST} AS build
RUN apk add --no-cache build-base git
ENV MIX_ENV=prod
WORKDIR /app
RUN mix local.hex --force && mix local.rebar --force
COPY mix.exs mix.lock* ./
RUN mix deps.get --only prod && mix deps.compile
COPY config config
COPY lib lib
COPY priv priv
RUN mix compile && mix release

FROM alpine:${ALPINE}@${ALPINE_DIGEST}
RUN apk add --no-cache libstdc++ libgcc ncurses-libs openssl ca-certificates tini && addgroup -S -g 10002 app && adduser -S -u 10002 -G app app
ENV LANG=C.UTF-8 MIX_ENV=prod PORT=4000
WORKDIR /app
COPY --from=build --chown=app:app /app/_build/prod/rel/gateway ./
RUN mkdir -p /data && chown app:app /data
VOLUME /data
USER app
EXPOSE 4000
# SIGTERM : drainage HTTP borné 15 s, fermeture WS 10 s.
ENTRYPOINT ["/sbin/tini", "--"]
CMD ["/app/bin/gateway", "start"]
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s CMD wget -q -O /dev/null http://127.0.0.1:4000/health/live || exit 1
