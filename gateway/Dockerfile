# Builder et runtime sur la même version d'Alpine (libc, OpenSSL compatibles).
ARG ELIXIR=1.17.3
ARG OTP=27.1.2
ARG ALPINE=3.20.3
FROM hexpm/elixir:${ELIXIR}-erlang-${OTP}-alpine-${ALPINE} AS build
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

FROM alpine:${ALPINE}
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
