# Build : Bun installe les dépendances et lance `next build` (rapide, image jetée).
FROM oven/bun:1.4.4-alpine AS build
WORKDIR /app
COPY package.json bun.lock ./
RUN bun install --frozen-lockfile
COPY . .
ARG NEXT_PUBLIC_CONVEX_URL
ARG NEXT_PUBLIC_API_BASE_URL
ENV NEXT_TELEMETRY_DISABLED=1 NEXT_PUBLIC_CONVEX_URL=$NEXT_PUBLIC_CONVEX_URL NEXT_PUBLIC_API_BASE_URL=$NEXT_PUBLIC_API_BASE_URL
RUN bun run build && rm -rf .next/standalone/node_modules/sharp .next/standalone/node_modules/@img

# Runtime : sortie `standalone` de Next sur Alpine + Node d'apk (sans npm/yarn/corepack).
FROM alpine:3.22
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
