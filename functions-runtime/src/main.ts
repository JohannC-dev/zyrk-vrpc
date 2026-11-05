import { mkdirSync } from "node:fs";
import { dirname } from "node:path";
import { z } from "zod";
import { Store } from "./store.js";
import { Engine } from "./engine.js";
import { Events } from "./events.js";
import { createApi } from "./server.js";
import { upstream } from "./upstream.js";

const env = z
  .object({
    FUNCTIONS_TOKEN: z.string().min(32),
    INTERNAL_TOKEN: z.string().min(16),
    RUST_API_URL: z.url().default("http://127.0.0.1:8787"),
    GATEWAY_URL: z.url().default("http://127.0.0.1:4000"),
    FUNCTIONS_DB: z.string().default("./functions.sqlite"),
    PORT: z.coerce.number().int().min(1).max(65535).default(8790),
    HOST: z.string().default("127.0.0.1"),
  })
  .parse(process.env);
mkdirSync(dirname(env.FUNCTIONS_DB), { recursive: true });
const store = new Store(env.FUNCTIONS_DB);
const engine = new Engine(
  store,
  upstream({
    rustUrl: env.RUST_API_URL,
    rustToken: env.INTERNAL_TOKEN,
    gatewayUrl: env.GATEWAY_URL,
    serviceToken: env.FUNCTIONS_TOKEN,
  }),
);
const events = new Events(engine);
const server = createApi(engine, env.FUNCTIONS_TOKEN);
let stopping = false;
let timer: NodeJS.Timeout | undefined;
let cycle: Promise<void> = Promise.resolve();
function poll(): void {
  cycle = (async () => {
    try {
      await engine.tick();
      if (!stopping) await events.tick();
    } catch (error) {
      process.stderr.write(
        JSON.stringify({ event: "scheduler_error", message: String(error) }) +
          "\n",
      );
    }
    if (!stopping) timer = setTimeout(poll, 250);
  })();
}
server.listen(env.PORT, env.HOST, () => {
  process.stdout.write(
    JSON.stringify({ event: "listening", port: env.PORT }) + "\n",
  );
  if (!stopping) poll();
});
async function shutdown(): Promise<void> {
  if (stopping) return;
  stopping = true;
  if (timer) clearTimeout(timer);
  const closed = new Promise<void>((resolve) => server.close(() => resolve()));
  await cycle;
  await closed;
  await engine.stop();
  store.close();
}
process.on("SIGTERM", () => void shutdown());
process.on("SIGINT", () => void shutdown());
