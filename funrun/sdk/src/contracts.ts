/**
 * Schemas of what the service sends and accepts over HTTP and the event
 * stream. The guest types live in `@johannc-dev/zyrk` (no Effect there).
 */
import { Effect, Result, Schema, type SchemaAST } from "effect";
import { DecodeError, Failure } from "./errors.js";

export { Failure } from "./errors.js";
export { MAX_BUNDLE_BYTES } from "./limits.js";

export const Json = Schema.Json;
export type Json = typeof Json.Type;

export const Name = Schema.String.check(
  Schema.isPattern(/^[A-Za-z][A-Za-z0-9_-]{0,63}$/),
).annotate({ identifier: "Name" });
export const Address = Schema.String.check(
  Schema.isPattern(/^[1-9A-HJ-NP-Za-km-z]{32,44}$/),
).annotate({ identifier: "Address" });

const IntBetween = (min: number, max: number) =>
  Schema.Number.check(
    Schema.isInt(),
    Schema.isBetween({ minimum: min, maximum: max }),
  );

/** `priceVariation` factor: 1.01 to 11, at most four decimals. */
const PriceFactor = Schema.Number.check(
  Schema.isBetween({ minimum: 1.01, maximum: 11 }),
  Schema.makeFilter<number>(
    (n) => Math.abs(n * 10_000 - Math.round(n * 10_000)) < 1e-6,
    { description: "at most four decimals" },
  ),
);

export const Trigger = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("trade"),
    mint: Schema.optionalKey(Address),
    wallet: Schema.optionalKey(Address),
  }),
  Schema.Struct({
    kind: Schema.Literal("volume"),
    thresholdRaw: Schema.String.check(Schema.isPattern(/^[1-9][0-9]{0,19}$/)),
    mint: Schema.optionalKey(Address),
    quote: Schema.optionalKey(Address),
    windowMs: Schema.optionalKey(IntBetween(1000, 3600000)),
  }),
  Schema.Struct({
    kind: Schema.Literal("priceVariation"),
    mint: Schema.optionalKey(Address),
    mode: Schema.Literals(["rise", "fall", "both"]),
    factor: PriceFactor,
    durationMs: IntBetween(15000, 3600000),
  }),
  Schema.Struct({
    kind: Schema.Literal("interval"),
    everyMs: IntBetween(1000, 86400000),
  }),
  Schema.Struct({
    kind: Schema.Literal("poolEvent"),
    mint: Schema.optionalKey(Address),
    // Any name: kinds added by the service decode in older clients (it checks them).
    events: Schema.optionalKey(Schema.Array(Schema.String)),
  }),
]);
export type Trigger = typeof Trigger.Type;

export const Subscription = Schema.Struct({
  function: Name,
  trigger: Trigger,
  recovery: Schema.Literals(["latest", "replay"]),
  maxReplayEvents: IntBetween(1, 10000).pipe(
    Schema.withDecodingDefaultKey(Effect.succeed(1000)),
  ),
});
export type Subscription = typeof Subscription.Type;

/**
 * Measured usage of an execution. Every field is optional so that a field
 * added or renamed by the service does not break older clients.
 */
export const Usage = Schema.Struct({
  cpuMs: Schema.optionalKey(Schema.Number),
  wallMs: Schema.optionalKey(Schema.Number),
  readBytes: Schema.optionalKey(Schema.Number),
  readCalls: Schema.optionalKey(Schema.Number),
  /** CPU time spent serving history reads (not in `cpuMs`). */
  readMs: Schema.optionalKey(Schema.Number),
  hostOps: Schema.optionalKey(Schema.Number),
  outputBytes: Schema.optionalKey(Schema.Number),
  peakHeapBytes: Schema.optionalKey(Schema.Number),
  /** User storage (`ctx.storage`), counted by the service. */
  storageReadBytes: Schema.optionalKey(Schema.Number),
  storageWriteBytes: Schema.optionalKey(Schema.Number),
  storageCalls: Schema.optionalKey(Schema.Number),
  storageMs: Schema.optionalKey(Schema.Number),
});
export type Usage = typeof Usage.Type;

/** Every status an execution record can have. */
export const JobStatus = Schema.Literals([
  "queued",
  "running",
  "succeeded",
  "failed",
  "cancelled",
  "expired",
  "acknowledged",
  "continued",
]);
export type JobStatus = typeof JobStatus.Type;

const common = {
  id: Schema.String,
  program: Schema.String,
  version: Schema.String,
  workflow: Schema.String,
  function: Schema.String,
  createdAt: Schema.Number,
  attempt: Schema.Number,
  depth: Schema.optionalKey(Schema.Number),
  onComplete: Schema.optionalKey(Schema.String),
  parent: Schema.optionalKey(Schema.String),
  subscription: Schema.optionalKey(Schema.String),
  usage: Schema.optionalKey(Usage),
  logs: Schema.optionalKey(Schema.Array(Json)),
};

/** `GET /v1/functions/executions/{id}`. */
export const Job = Schema.Union([
  Schema.Struct({
    ...common,
    status: JobStatus.pick(["continued"]),
    nextExecutionId: Schema.String,
  }),
  Schema.Struct({ ...common, status: JobStatus.pick(["queued", "running"]) }),
  Schema.Struct({
    ...common,
    status: JobStatus.pick(["succeeded"]),
    result: Json,
  }),
  Schema.Struct({
    ...common,
    status: JobStatus.pick(["failed"]),
    error: Failure,
  }),
  Schema.Struct({
    ...common,
    status: JobStatus.pick(["cancelled", "expired", "acknowledged"]),
  }),
]);
export type Job = typeof Job.Type;

/** Same shape as the guest's `JobResult` (`ctx.jobs.wait/result`). */
export type JobResult =
  | { readonly id: string; readonly status: "queued" | "running" }
  | { readonly id: string; readonly status: "succeeded"; readonly result: Json }
  | { readonly id: string; readonly status: "failed"; readonly error: Failure }
  | {
      readonly id: string;
      readonly status: "cancelled" | "expired" | "acknowledged";
    };

/** `POST /v1/functions/programs/{name}/invoke` (202). */
export const Started = Schema.Struct({ id: Schema.String });

/** `GET /v1/functions/programs`. */
export const ProgramSummary = Schema.Struct({
  name: Schema.String,
  version: Schema.String,
  stateVersion: Schema.Number,
  paused: Schema.Boolean,
});
export type ProgramSummary = typeof ProgramSummary.Type;

/** What `DELETE programs/{program}` removed (counts). */
export const ProgramDeleted = Schema.Struct({
  deleted: Schema.Boolean,
  program: Schema.String,
  removed: Schema.Struct({
    versions: Schema.Number,
    stateKeys: Schema.Number,
    subscriptions: Schema.Number,
    executions: Schema.Number,
    cancelledExecutions: Schema.Number,
    replays: Schema.Number,
    cancelledReplays: Schema.Number,
    streamEvents: Schema.Number,
  }),
});
export type ProgramDeleted = typeof ProgramDeleted.Type;

/** A schema that decodes without Effect services, so decoding is synchronous. */
export type Decodable = Schema.Top & { readonly DecodingServices: never };

export const NonNegativeInt = Schema.Number.check(
  Schema.isInt(),
  Schema.isGreaterThanOrEqualTo(0),
);

/** Decodes `unknown` with `options`, mapping the schema error through `onError`. */
export const decodeWith = <S extends Decodable, E>(
  schema: S,
  options: SchemaAST.ParseOptions | undefined,
  onError: (message: string) => E,
) => {
  const parse = Schema.decodeUnknownResult(schema);
  return (input: unknown): Result.Result<S["Type"], E> =>
    Result.mapError(parse(input, options), (error) => onError(error.message));
};

/** A stream event kind: every job status transition, plus guest `ctx.emit`. */
export const ExecutionEventKind = Schema.Literals([
  ...JobStatus.literals,
  "emitted",
]);
export type ExecutionEventKind = typeof ExecutionEventKind.Type;

export const ExecutionEvent = Schema.Struct({
  seq: NonNegativeInt,
  executionId: Schema.String,
  workflow: Schema.String,
  program: Schema.String,
  function: Schema.String,
  version: Schema.String,
  attempt: Schema.Number,
  createdAt: Schema.Number,
  kind: ExecutionEventKind,
  data: Json,
});
export type ExecutionEvent = typeof ExecutionEvent.Type;

/** Events between `resumeAfter` and `headSeq` were dropped by the server. */
export const Gap = Schema.Struct({
  resumeAfter: Schema.Number,
  headSeq: Schema.Number,
});
export type Gap = typeof Gap.Type;

/** Decodes service data; unknown keys are stripped. */
export const decode = <S extends Decodable>(schema: S, what: string) => {
  const parse = decodeWith(
    schema,
    { errors: "all" },
    (message) => new DecodeError({ what, message }),
  );
  return (input: unknown): Effect.Effect<S["Type"], DecodeError> =>
    Effect.suspend(() => Effect.fromResult(parse(input)));
};

/** The guest-facing view of an execution record (continuations not followed). */
export const toJobResult = (job: Job): JobResult => {
  switch (job.status) {
    case "succeeded":
      return { id: job.id, status: job.status, result: job.result };
    case "failed":
      return { id: job.id, status: job.status, error: job.error };
    case "continued":
      return { id: job.id, status: "running" };
    default:
      return { id: job.id, status: job.status };
  }
};
