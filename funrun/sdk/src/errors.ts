import { Schema } from "effect";

/** Why an execution failed, as reported by the service. */
export const FailureKind = Schema.Literals([
  "program",
  "limit",
  "infrastructure",
  "permission",
]);
export type FailureKind = typeof FailureKind.Type;

export const Failure = Schema.Struct({
  kind: FailureKind,
  code: Schema.String.check(Schema.isMaxLength(128)),
  message: Schema.String.check(Schema.isMaxLength(2048)),
});
export type Failure = typeof Failure.Type;

/** The message of a thrown value: `Error#message`, else its string form. */
export const messageOf = (cause: unknown): string =>
  cause instanceof Error ? cause.message : String(cause);

/** The CLI or client is missing configuration (URL, API key, arguments). */
export class ConfigError extends Schema.TaggedError<ConfigError>()(
  "ConfigError",
  { message: Schema.String },
) {}

/**
 * The service could not be reached (DNS, TLS, connection reset, abort), or
 * it ended a live stream. `reason` is set by the stream:
 * - `functions_disabled`: Functions access was removed from the account;
 * - `channel_closed`: the server closed the stream (subscribe again with
 *   `afterSeq`);
 * - the server's reason of a refused join (e.g. `functions_unavailable`).
 */
export class NetworkError extends Schema.TaggedError<NetworkError>()(
  "NetworkError",
  {
    url: Schema.String,
    message: Schema.String,
    cause: Schema.Unknown,
    reason: Schema.optional(Schema.String),
  },
) {}

/** The service answered with a non-2xx status. */
export class ApiError extends Schema.TaggedError<ApiError>()("ApiError", {
  status: Schema.Number,
  /** Stable machine code, e.g. `program_not_found`, `sdk_version_unsupported`. */
  code: Schema.String,
  message: Schema.String,
  failure: Schema.optional(Failure),
  body: Schema.Unknown,
}) {}

/** A response or event did not match the expected contract. */
export class DecodeError extends Schema.TaggedError<DecodeError>()(
  "DecodeError",
  { what: Schema.String, message: Schema.String },
) {}

/** The execution finished with a failure raised by the program or the runtime. */
export class ExecutionFailed extends Schema.TaggedError<ExecutionFailed>()(
  "ExecutionFailed",
  { executionId: Schema.String, failure: Failure },
) {
  override get message(): string {
    return `Execution ${this.executionId} failed (${this.failure.kind}/${this.failure.code}): ${this.failure.message}`;
  }
}

/** The execution ended without a result (cancelled, expired, acknowledged). */
export class ExecutionEnded extends Schema.TaggedError<ExecutionEnded>()(
  "ExecutionEnded",
  {
    executionId: Schema.String,
    status: Schema.Literals(["cancelled", "expired", "acknowledged"]),
  },
) {
  override get message(): string {
    return `Execution ${this.executionId} ended without result: ${this.status}`;
  }
}

/** `wait` gave up after `timeoutMs`; the execution keeps running. */
export class WaitTimeout extends Schema.TaggedError<WaitTimeout>()(
  "WaitTimeout",
  { executionId: Schema.String, timeoutMs: Schema.Number },
) {
  override get message(): string {
    return `Execution ${this.executionId} not finished after ${this.timeoutMs} ms`;
  }
}

/**
 * Building the program failed. `stage` is stable:
 * - `v1_api`: the program uses the removed 0.1 API (`ctx.data.query/pages`);
 * - `forbidden_import`: a Node module (`fs`, `net`, `node:*`…);
 * - `forbidden_global`: `fetch` or another network API in the program's code;
 * - `typecheck`, `bundle`, `size` (over 1 MiB), `write`.
 */
export class BuildError extends Schema.TaggedError<BuildError>()("BuildError", {
  stage: Schema.Literals([
    "v1_api",
    "forbidden_import",
    "forbidden_global",
    "typecheck",
    "bundle",
    "size",
    "write",
  ]),
  message: Schema.String,
}) {}

export type ClientError =
  | ConfigError
  | NetworkError
  | ApiError
  | DecodeError
  | ExecutionFailed
  | ExecutionEnded
  | WaitTimeout;
