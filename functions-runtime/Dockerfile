FROM node:24-bookworm-slim AS build
WORKDIR /app
COPY package.json package-lock.json ./
COPY sdk/package.json ./sdk/package.json
RUN npm ci --ignore-scripts
COPY tsconfig.json ./
COPY src ./src
COPY sdk ./sdk
RUN npm run build && npm prune --omit=dev --ignore-scripts

FROM node:24-bookworm-slim
ENV NODE_ENV=production HOST=0.0.0.0 FUNCTIONS_DB=/data/functions.sqlite
WORKDIR /app
COPY --from=build --chown=node:node /app/package.json /app/package-lock.json ./
COPY --from=build --chown=node:node /app/node_modules ./node_modules
COPY --from=build --chown=node:node /app/dist ./dist
COPY --from=build --chown=node:node /app/sdk/package.json ./sdk/package.json
COPY --from=build --chown=node:node /app/sdk/dist ./sdk/dist
RUN mkdir /data && chown node:node /data
USER node
EXPOSE 8790
STOPSIGNAL SIGTERM
CMD ["node", "dist/main.js"]
