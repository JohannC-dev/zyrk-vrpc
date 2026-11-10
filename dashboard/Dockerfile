# Build : Bun installe les dépendances et lance `next build` (rapide, image jetée).
# Sur la plateforme de la machine qui construit ($BUILDPLATFORM) : la sortie standalone
# n'est que du JavaScript, identique pour amd64 et arm64. Le build n'est donc fait
# qu'une fois, en natif, au lieu d'une seconde fois sous émulation QEMU (~100 s).
FROM --platform=$BUILDPLATFORM oven/bun:1.4.4-alpine@sha256:4cf82f5686b196504fe119db3fcd9185b191f82ece82c40680e597228ec6070a AS build
WORKDIR /app
COPY package.json bun.lock ./
RUN bun install --frozen-lockfile
COPY . .
ARG NEXT_PUBLIC_CONVEX_URL
ARG NEXT_PUBLIC_API_BASE_URL
ENV NEXT_TELEMETRY_DISABLED=1 NEXT_PUBLIC_CONVEX_URL=$NEXT_PUBLIC_CONVEX_URL NEXT_PUBLIC_API_BASE_URL=$NEXT_PUBLIC_API_BASE_URL
# Garde : un module natif (.node) serait compilé pour la machine de build, pas pour
# la cible ; le build échoue alors au lieu de livrer une image arm64 cassée.
RUN bun run build && rm -rf .next/standalone/node_modules/sharp .next/standalone/node_modules/@img \
    && if find .next/standalone -name '*.node' | grep .; then \
         echo 'native addon in the standalone output: cannot build it once for every platform' >&2; exit 1; \
       fi

# Runtime : sortie `standalone` de Next sur Alpine + Node d'apk (sans npm/yarn/corepack).
FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f
RUN apk add --no-cache nodejs tini && addgroup -S -g 10003 app && adduser -S -u 10003 -G app app
ENV NODE_ENV=production NEXT_TELEMETRY_DISABLED=1 PORT=3000 HOSTNAME=0.0.0.0
WORKDIR /app
COPY --from=build --chown=app:app /app/.next/standalone ./
COPY --from=build --chown=app:app /app/.next/static ./.next/static
USER app
EXPOSE 3000
ENTRYPOINT ["/sbin/tini", "--"]
CMD ["node", "server.js"]
HEALTHCHECK --interval=30s --timeout=3s CMD wget -q -O /dev/null http://127.0.0.1:3000/ || exit 1
