import { Effect, Result, Schema, type SchemaAST } from "effect";
import { DecodeError, Failure } from "./errors.js";

export { Failure } from "./errors.js";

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
  }),
  Schema.Struct({
    kind: Schema.Literal("priceVariation"),
    mint: Schema.optionalKey(Address),
    mode: Schema.Literals(["rise", "fall", "both"]),
    factor: IntBetween(2, 11),
    durationMs: IntBetween(15000, 3600000),
  }),
  Schema.Struct({
    kind: Schema.Literal("interval"),
    everyMs: IntBetween(1000, 86400000),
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
/** What program authors write: `maxReplayEvents` may be omitted. */
export type SubscriptionInput = typeof Subscription.Encoded;

const TextParam = Schema.String.check(Schema.isMaxLength(512));
const NumericParam = Schema.Union([TextParam, Schema.Finite]);
const pageParams = {
  limit: Schema.optionalKey(NumericParam),
  cursor: Schema.optionalKey(TextParam),
  allow_partial: Schema.optionalKey(
    Schema.Union([TextParam, Schema.Boolean, Schema.Literals([0, 1])]),
  ),
};
const OperationParams = Schema.Struct({
  ...pageParams,
  since_ms: Schema.optionalKey(NumericParam),
  until_ms: Schema.optionalKey(NumericParam),
});
const TotalsParams = Schema.Struct({ quote: Schema.optionalKey(TextParam) });
const VolumeParams = Schema.Struct({
  ...pageParams,
  since: Schema.optionalKey(NumericParam),
  until: Schema.optionalKey(NumericParam),
  min: Schema.optionalKey(NumericParam),
  max: Schema.optionalKey(NumericParam),
  currency: Schema.optionalKey(TextParam),
  quote: Schema.optionalKey(TextParam),
});
export const DataQuery = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("tokenOperations"),
    mint: Address,
    params: OperationParams,
  }),
  Schema.Struct({
    kind: Schema.Literal("walletOperations"),
    wallet: Address,
    params: OperationParams,
  }),
  Schema.Struct({
    kind: Schema.Literal("walletBuys"),
    wallet: Address,
    params: OperationParams,
  }),
  Schema.Struct({
    kind: Schema.Literal("tokenTotals"),
    mint: Address,
    params: TotalsParams,
  }),
  Schema.Struct({ kind: Schema.Literal("volumeSearch"), params: VolumeParams }),
]);
export type DataQuery = typeof DataQuery.Type;

export const MAX_BUNDLE_BYTES = 1024 * 1024;

const Usage = Schema.Struct({
  cpuMs: Schema.Number,
  wallMs: Schema.Number,
  readBytes: Schema.Number,
  outputBytes: Schema.Number,
  rpcCalls: Schema.Number,
  peakMemoryBytes: Schema.Number,
  /** Deprecated, always 0; removed after SDK 0.2. */
  querySteps: Schema.optional(Schema.Number),
});
const common = {
  id: Schema.String,
  account: Schema.String,
  program: Schema.String,
  version: Schema.String,
  workflow: Schema.String,
  function: Schema.String,
  args: Json,
  createdAt: Schema.Number,
  attempt: Schema.Number,
  depth: Schema.Number,
  onComplete: Schema.optionalKey(Schema.String),
  parent: Schema.optionalKey(Schema.String),
  subscription: Schema.optionalKey(Schema.String),
  usage: Usage,
  logs: Schema.Array(Json),
};
/** Every status a job can have; each Job variant below picks from this list. */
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

export const Job = Schema.Union([
  Schema.Struct({
    ...common,
    status: JobStatus.pick(["continued"]),
    nextExecutionId: Schema.String,
    endedAt: Schema.Number,
    expiresAt: Schema.Number,
  }),
  Schema.Struct({
    ...common,
    status: JobStatus.pick(["queued"]),
    availableAt: Schema.Number,
  }),
  Schema.Struct({
    ...common,
    status: JobStatus.pick(["running"]),
    startedAt: Schema.Number,
  }),
  Schema.Struct({
    ...common,
    status: JobStatus.pick(["succeeded"]),
    result: Json,
    endedAt: Schema.Number,
    expiresAt: Schema.Number,
  }),
  Schema.Struct({
    ...common,
    status: JobStatus.pick(["failed"]),
    error: Failure,
    endedAt: Schema.Number,
    expiresAt: Schema.Number,
  }),
  Schema.Struct({
    ...common,
    status: JobStatus.pick(["cancelled"]),
    endedAt: Schema.Number,
  }),
  Schema.Struct({
    ...common,
    status: JobStatus.pick(["acknowledged", "expired"]),
    endedAt: Schema.Number,
  }),
]);
export type Job = typeof Job.Type;

/** A schema that decodes without Effect services, so decoding is synchronous. */
export type Decodable = Schema.Top & { readonly DecodingServices: never };

export const NonNegativeInt = Schema.Number.check(
  Schema.isInt(),
  Schema.isGreaterThanOrEqualTo(0),
);

/**
 * The one decode path: decodes `unknown` input with `options` and maps the
 * schema error's message through `onError`. Every other decoder (Effect,
 * throwing, stream) is derived from this.
 */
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

/** Decode trusted-ish data (server responses, storage); unknown keys are stripped. */
export const decode = <S extends Decodable>(schema: S, what: string) => {
  const parse = decodeWith(
    schema,
    { errors: "all" },
    (message) => new DecodeError({ what, message }),
  );
  return (input: unknown): Effect.Effect<S["Type"], DecodeError> =>
    Effect.suspend(() => Effect.fromResult(parse(input)));
};
