import { Effect, Schema } from "effect";
import {
  Name,
  Subscription,
  DataQuery,
  Json,
  MAX_BUNDLE_BYTES,
  Failure,
} from "@johannc-dev/zyrk/contracts";
import { ExecutionFailure, fault } from "@johannc-dev/zyrk/errors";

export { ExecutionFailure, fault };

/** Untrusted input (HTTP body, guest RPC, manifest) did not match its contract. */
export class InvalidRequest extends Schema.TaggedError<InvalidRequest>()(
  "InvalidRequest",
  { what: Schema.String, message: Schema.String },
) {}

type Decodable = Schema.Top & { readonly DecodingServices: never };

/**
 * Synchronous strict decoder: unknown keys are rejected at every level, as the
 * zod `.strict()` contracts did. Throws {@link InvalidRequest}.
 */
export const decodeInput =
  <S extends Decodable>(schema: S, what: string) =>
  (input: unknown): S["Type"] => {
    try {
      return Schema.decodeUnknownSync(schema)(input, {
        onExcessProperty: "error",
        errors: "all",
      });
    } catch (error) {
      throw new InvalidRequest({
        what,
        message: error instanceof Error ? error.message : String(error),
      });
    }
  };
/** Effect variant of {@link decodeInput}. */
export const decodeInputEffect =
  <S extends Decodable>(schema: S, what: string) =>
  (input: unknown): Effect.Effect<S["Type"], InvalidRequest> =>
    Effect.try({
      try: () => decodeInput(schema, what)(input),
      catch: (error) => error as InvalidRequest,
    });

const Int = Schema.Number.check(Schema.isInt());
const NonNegativeInt = Schema.Number.check(
  Schema.isInt(),
  Schema.isGreaterThanOrEqualTo(0),
);

export const WorkerInput = Schema.Struct({
  code: Schema.String.check(Schema.isMaxLength(MAX_BUNDLE_BYTES)),
  mode: Schema.Literals(["validate", "run"]),
  function: Schema.String,
  args: Json,
  execution: Schema.Struct({
    id: Schema.String,
    version: Schema.String,
    attempt: Schema.Number,
  }),
  wallMs: Schema.Number,
  cpuMs: Schema.Number,
  memoryBytes: Schema.Number,
});
export type WorkerInput = typeof WorkerInput.Type;

export const WorkerMessage = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("rpc"),
    id: Int,
    text: Schema.String.check(Schema.isMaxLength(131072)),
  }),
  Schema.Struct({
    kind: Schema.Literal("done"),
    value: Json,
    cpuMs: Schema.Number,
    peakMemoryBytes: Schema.Number,
  }),
  Schema.Struct({
    kind: Schema.Literal("failed"),
    error: Failure,
    cpuMs: Schema.Number,
    peakMemoryBytes: Schema.Number,
  }),
]);
export type WorkerMessage = typeof WorkerMessage.Type;

export const WorkerReply = Schema.Struct({
  kind: Schema.Literal("reply"),
  id: Int,
  text: Schema.String,
});
export type WorkerReply = typeof WorkerReply.Type;

export const Manifest = Schema.Struct({
  functions: Schema.Array(Name).check(
    Schema.isMinLength(1),
    Schema.isMaxLength(128),
  ),
  stateVersion: NonNegativeInt,
  migration: Schema.optionalKey(Name),
  subscriptions: Schema.Record(Name, Subscription).pipe(
    Schema.withDecodingDefaultKey(Effect.succeed({})),
  ),
}).check(
  Schema.makeFilter((m) => {
    const issues: string[] = [];
    for (const s of Object.values(m.subscriptions))
      if (!m.functions.includes(s.function))
        issues.push("Unknown subscription function");
    if (m.migration && !m.functions.includes(m.migration))
      issues.push("Unknown migration function");
    if (Object.keys(m.subscriptions).length > 64)
      issues.push("Too many subscriptions");
    return issues.length ? issues : undefined;
  }),
);
export type Manifest = typeof Manifest.Type;

const launchFields = {
  function: Name,
  args: Json,
  onComplete: Schema.optionalKey(Name),
};
export const Launch = Schema.Struct(launchFields);
export type Launch = typeof Launch.Type;

export const Rpc = Schema.Union([
  Schema.Struct({ op: Schema.Literal("data"), query: DataQuery }),
  Schema.Struct({ op: Schema.Literal("stateGet"), key: Name }),
  Schema.Struct({ op: Schema.Literal("stateSet"), key: Name, value: Json }),
  Schema.Struct({ op: Schema.Literal("stateDelete"), key: Name }),
  Schema.Struct({ op: Schema.Literal("start"), ...launchFields }),
  Schema.Struct({
    op: Schema.Literal("result"),
    id: Schema.String.check(Schema.isMaxLength(100)),
  }),
  Schema.Struct({
    op: Schema.Literal("subscribe"),
    name: Name,
    subscription: Subscription,
  }),
  Schema.Struct({ op: Schema.Literal("unsubscribe"), name: Name }),
  Schema.Struct({ op: Schema.Literal("log"), value: Json }),
  Schema.Struct({ op: Schema.Literal("emit"), value: Json }),
  Schema.Struct({ op: Schema.Literal("continue"), args: Json }),
]);
export type Rpc = typeof Rpc.Type;
/** What the guest sends: defaults (e.g. `maxReplayEvents`) may be omitted. */
export type RpcInput = typeof Rpc.Encoded;

export function bytes(value: unknown): number {
  return Buffer.byteLength(JSON.stringify(value));
}
export const limits = {
  bundleBytes: MAX_BUNDLE_BYTES,
  inputBytes: 32768,
  outputBytes: 65536,
  stateBytes: 65536,
  memoryBytes: 64 * 1024 * 1024,
  wallMs: 60000,
  cpuMs: 10000,
  validationMs: 1500,
  resultTtlMs: 15 * 60000,
  maxReplayEvents: 1000,
  maxQueue: 1000,
  concurrency: 4,
  maxChildren: 32,
  maxDepth: 16,
  maxReadBytes: 256 * 1024 * 1024,
  maxRpcCalls: 10000,
  maxWorkflowReadBytes: 1024 * 1024 * 1024,
  maxWorkflowCpuMs: 60000,
  maxWorkflowAttempts: 256,
  maxWorkflowQuerySteps: 500_000_000,
  maxPageBytes: 2 * 1024 * 1024,
  maxParallelReads: 4,
  // Rust shares 4,096 leases and 128 distinct rules with WebSocket clients.
  maxPriceSubscriptionsPerAccount: 8,
  workerRssBytes: 256 * 1024 * 1024,
  maxPrograms: 32,
  maxStoredCodeBytes: 32 * 1024 * 1024,
  maxSubscriptions: 64,
  emitOverheadBytes: 768,
  reservedQuerySteps: 5_000_000,
  recoveryStaleMs: 5000,
  maxRetryAttempts: 3,
  retryBackoffMs: 250,
};
export type Limits = typeof limits;
