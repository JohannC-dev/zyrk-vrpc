import { mkdirSync } from "node:fs";
import { dirname } from "node:path";
import { Cause, Config, Effect, Fiber, Layer, Schedule, Schema } from "effect";
import { StoreService } from "./store.js";
import { EngineService } from "./engine.js";
import { Events } from "./events.js";
import { ApiServer } from "./server.js";
import { UpstreamService } from "./upstream.js";

const secret = (name: string, minimum: number) =>
  Config.schema(Schema.String.check(Schema.isMinLength(minimum)), name);
const url = (name: string, fallback: string) =>
  Config.URL(name).pipe(
    Config.withDefault(new URL(fallback)),
    Config.map((value) => value.href),
  );
const Env = Config.all({
  functionsToken: secret("FUNCTIONS_TOKEN", 32),
  internalToken: secret("INTERNAL_TOKEN", 16),
  rustUrl: url("RUST_API_URL", "http://127.0.0.1:8787"),
  gatewayUrl: url("GATEWAY_URL", "http://127.0.0.1:4000"),
  database: Config.String("FUNCTIONS_DB").pipe(
    Config.withDefault("./functions.sqlite"),
  ),
  port: Config.Port("PORT").pipe(Config.withDefault(8790)),
  host: Config.String("HOST").pipe(Config.withDefault("127.0.0.1")),
});

const log = (event: string, cause: Cause.Cause<unknown>) =>
  Effect.sync(() => {
    process.stderr.write(
      JSON.stringify({ event, message: String(Cause.squash(cause)) }) + "\n",
    );
  });

/** Polls jobs and subscriptions every 250 ms once the API is listening. */
const Scheduler = Layer.effectDiscard(
  Effect.gen(function* () {
    yield* ApiServer;
    const engine = yield* EngineService;
    const events = new Events(
      engine.store,
      engine.upstream,
      engine.options,
      engine,
    );
    // A cycle is never cut short: shutdown waits for it, then stops the engine.
    const cycle = Effect.uninterruptible(
      engine.tick().pipe(
        Effect.andThen(events.tick()),
        Effect.catchCause((cause) => log("scheduler_error", cause)),
      ),
    );
    yield* Effect.forkScoped(
      cycle.pipe(Effect.repeat(Schedule.spaced("250 millis"))),
    );
  }),
);

const Main = Layer.unwrap(
  Effect.gen(function* () {
    const env = yield* Env;
    mkdirSync(dirname(env.database), { recursive: true });
    return Scheduler.pipe(
      Layer.provideMerge(
        ApiServer.layer({
          token: env.functionsToken,
          port: env.port,
          host: env.host,
        }),
      ),
      Layer.provideMerge(EngineService.layer),
      Layer.provide(StoreService.layer(env.database)),
      Layer.provide(
        UpstreamService.layer({
          rustUrl: env.rustUrl,
          rustToken: env.internalToken,
          gatewayUrl: env.gatewayUrl,
          serviceToken: env.functionsToken,
        }),
      ),
    );
  }),
);

const fiber = Effect.runFork(
  Layer.launch(Main).pipe(
    Effect.catchCause((cause) =>
      Cause.hasInterruptsOnly(cause)
        ? Effect.void
        : log("fatal", cause).pipe(
            Effect.andThen(
              Effect.sync(() => {
                process.exitCode = 1;
              }),
            ),
          ),
    ),
  ),
);
for (const signal of ["SIGTERM", "SIGINT"] as const)
  process.once(signal, () => {
    Effect.runFork(Fiber.interrupt(fiber));
  });
