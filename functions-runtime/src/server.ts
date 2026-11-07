import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";
import { timingSafeEqual } from "node:crypto";
import { Cause, Context, Effect, Layer, Option, Schema } from "effect";
import { Engine, EngineService } from "./engine.js";
import { Name } from "@johannc-dev/zyrk/contracts";
import { toJson } from "./json.js";
import { writeError } from "./log.js";
import {
  ExecutionFailure,
  InvalidRequest,
  Launch,
  decodeInputEffect,
  fault,
  limits,
} from "./protocol.js";
import type { Job } from "./store.js";

function summary(job: Job) {
  return {
    id: job.id,
    program: job.program,
    version: job.version,
    function: job.function,
    status: job.status,
    attempt: job.attempt,
    createdAt: job.createdAt,
    usage: job.usage,
  };
}

const Account = Schema.String.check(Schema.isPattern(/^[A-Za-z0-9_-]{1,128}$/));
const ExecutionId = Schema.String.check(
  Schema.isPattern(/^[A-Za-z0-9:-]{1,100}$/),
);
const DeployBody = Schema.Struct({
  code: Schema.String,
  force: Schema.Boolean.pipe(
    Schema.withDecodingDefaultKey(Effect.succeed(false)),
  ),
});
const InvokeBody = Schema.Struct({
  ...Launch.fields,
  requestId: Schema.String.check(
    Schema.isMinLength(1),
    Schema.isMaxLength(128),
  ),
});
const PauseBody = Schema.Struct({ paused: Schema.Boolean });

const body = (request: IncomingMessage) =>
  Effect.tryPromise({
    try: async () => {
      const chunks: Buffer[] = [];
      let size = 0;
      for await (const chunk of request.iterator({ destroyOnReturn: false })) {
        const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        size += buffer.length;
        if (size > limits.bundleBytes * 2) {
          request.resume();
          throw fault("limit", "request_too_large");
        }
        chunks.push(buffer);
      }
      return Buffer.concat(chunks).toString("utf8");
    },
    // Anything but the size limit is unexpected and answered as internal_error.
    catch: (error) => error,
  }).pipe(
    Effect.flatMap((text) =>
      Effect.try({
        try: (): unknown => JSON.parse(text),
        catch: (error) =>
          new InvalidRequest({
            what: "body",
            message: error instanceof Error ? error.message : String(error),
          }),
      }),
    ),
  );
const decodeBody = <
  S extends Schema.Top & { readonly DecodingServices: never },
>(
  request: IncomingMessage,
  schema: S,
) => body(request).pipe(Effect.flatMap(decodeInputEffect(schema, "body")));

interface Reply {
  status: number;
  value: unknown;
}
const ok = (status: number, value: unknown): Reply => ({ status, value });

const route = Effect.fnUntraced(function* (
  engine: Engine,
  expected: Buffer,
  request: IncomingMessage,
) {
  const url = new URL(request.url ?? "/", "http://runtime");
  if (url.pathname === "/health/live") return ok(200, { status: "alive" });
  const supplied = Buffer.from(request.headers.authorization ?? "");
  if (
    supplied.length !== expected.length ||
    !timingSafeEqual(supplied, expected)
  )
    return ok(401, { error: "unauthorized" });
  const account = yield* decodeInputEffect(
    Account,
    "x-functions-account",
  )(request.headers["x-functions-account"]);
  yield* engine.authorize(account);
  const { store } = engine;
  const path = url.pathname.split("/").filter(Boolean);
  if (path[0] !== "v1") return ok(404, { error: "not_found" });
  const method = request.method;
  if (path[1] === "events" && method === "GET" && path.length === 2) {
    let cursor: number | undefined;
    if (url.searchParams.has("after_seq")) {
      cursor = Number(url.searchParams.get("after_seq"));
      if (!Number.isSafeInteger(cursor) || cursor < 0)
        return yield* new InvalidRequest({
          what: "after_seq",
          message: "after_seq must be a non-negative safe integer",
        });
    }
    return ok(
      200,
      yield* store.atomically(() => store.stream(account, cursor)),
    );
  }
  if (path[1] === "measurements" && method === "GET" && path.length === 2)
    return ok(200, yield* store.atomically(() => store.measurements(account)));
  if (path[1] === "programs") {
    if (path.length === 2 && method === "GET")
      return ok(
        200,
        (yield* store.atomically(() => store.programs(account))).map((p) => ({
          name: p.name,
          version: p.version,
          stateVersion: p.stateVersion,
          paused: p.paused,
        })),
      );
    const program = yield* decodeInputEffect(Name, "program name")(path[2]);
    if (path.length === 3 && method === "PUT") {
      const payload = yield* decodeBody(request, DeployBody);
      return ok(
        200,
        yield* engine.deploy(account, program, payload.code, payload.force),
      );
    }
    const stored = yield* store.atomically(() =>
      store.program(account, program),
    );
    if (!stored) return ok(404, { error: "program_not_found" });
    if (path.length === 3 && method === "GET") {
      const detail = yield* store.atomically(() => {
        const current = store.program(account, program);
        if (!current) return undefined;
        return {
          name: current.name,
          version: current.version,
          stateVersion: current.stateVersion,
          paused: current.paused,
          manifest: store.version(
            current.account,
            current.name,
            current.version,
          ).manifest,
          subscriptions: store.subscriptions(current.account, current.name),
        };
      });
      return detail ? ok(200, detail) : ok(404, { error: "program_not_found" });
    }
    if (path[3] === "invoke" && path.length === 4 && method === "POST") {
      const { requestId, ...invocation } = yield* decodeBody(
        request,
        InvokeBody,
      );
      return ok(
        202,
        summary(yield* engine.launch(account, program, invocation, requestId)),
      );
    }
    if (path[3] === "executions" && path.length === 4 && method === "GET")
      return ok(
        200,
        (yield* store.atomically(() => store.jobs(account, program))).map(
          summary,
        ),
      );
    if (path[3] === "pause" && path.length === 4 && method === "POST") {
      const payload = yield* decodeBody(request, PauseBody);
      if (engine.isDeploying(account, program))
        return yield* fault("program", "deployment_in_progress");
      // Re-read inside the transaction: `stored` predates the body decode, and
      // a concurrent deploy or state write must not be overwritten by it.
      const found = yield* store.atomically(() => {
        const current = store.program(account, program);
        if (!current) return false;
        store.putProgram({ ...current, paused: payload.paused });
        return true;
      });
      if (!found) return ok(404, { error: "program_not_found" });
      return ok(200, { paused: payload.paused });
    }
  }
  if (path[1] === "executions" && path[2]) {
    const id = yield* decodeInputEffect(ExecutionId, "execution id")(path[2]);
    const job = yield* store.atomically(() => {
      store.expire();
      return store.job(account, id);
    });
    if (!job) return ok(404, { error: "execution_not_found" });
    if (path.length === 3 && method === "GET") return ok(200, toJson(job));
    if (path.length === 4 && path[3] === "cancel" && method === "POST") {
      yield* engine.cancel(account, id);
      return ok(200, { ok: true });
    }
    if (path.length === 4 && path[3] === "ack" && method === "POST") {
      yield* engine.acknowledge(account, id);
      return ok(200, { ok: true });
    }
  }
  return ok(404, { error: "not_found" });
});

/** Maps a failed request to its status and JSON body. */
function failure(cause: Cause.Cause<unknown>): Reply {
  const error = Option.getOrUndefined(Cause.findErrorOption(cause));
  if (error instanceof ExecutionFailure)
    return ok(
      error.kind === "permission"
        ? 403
        : error.kind === "limit"
          ? 429
          : error.kind === "infrastructure"
            ? 503
            : 400,
      { error: error.detail },
    );
  if (error instanceof InvalidRequest)
    return ok(400, {
      error: "invalid_request",
      message: `${error.what}: ${error.message}`.slice(0, 2048),
    });
  writeError("api_error", cause);
  return ok(500, { error: "internal_error" });
}

export function createApi(engine: Engine, token: string) {
  if (Buffer.byteLength(token) < 32)
    throw new Error("FUNCTIONS_TOKEN must contain at least 32 bytes");
  const expected = Buffer.from(`Bearer ${token}`);
  const send = (response: ServerResponse, { status, value }: Reply) => {
    if (response.writableEnded) return;
    response.writeHead(status);
    response.end(JSON.stringify(value));
  };
  const server = createServer((request, response) => {
    response.setHeader("content-type", "application/json");
    response.setHeader("cache-control", "no-store");
    void Effect.runPromise(
      route(engine, expected, request).pipe(
        Effect.catchCause((cause) => Effect.succeed(failure(cause))),
        Effect.map((reply) => send(response, reply)),
      ),
    );
  });
  server.requestTimeout = 15000;
  server.maxConnections = 64;
  server.headersTimeout = 10000;
  return server;
}

/** The HTTP API, listening for the lifetime of the layer. */
export class ApiServer extends Context.Service<
  ApiServer,
  ReturnType<typeof createApi>
>()("functions-runtime/ApiServer") {
  static readonly layer = (options: {
    token: string;
    port: number;
    host: string;
  }) =>
    Layer.effect(
      ApiServer,
      Effect.gen(function* () {
        const engine = yield* EngineService;
        return yield* Effect.acquireRelease(
          Effect.callback<ReturnType<typeof createApi>, Error>((resume) => {
            const server = createApi(engine, options.token);
            server.once("error", (error) => resume(Effect.fail(error)));
            server.listen(options.port, options.host, () => {
              process.stdout.write(
                JSON.stringify({ event: "listening", port: options.port }) +
                  "\n",
              );
              resume(Effect.succeed(server));
            });
          }),
          (server) =>
            Effect.callback<void>((resume) => {
              server.close(() => resume(Effect.void));
            }),
        );
      }),
    );
}
