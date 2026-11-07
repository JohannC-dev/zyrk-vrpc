import { Schema } from "effect";

/** Why an execution failed, as reported by the runtime to callers. */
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

/**
 * A failure that crosses the runtime boundary (sandbox, engine, HTTP API).
 * Its `kind` decides the HTTP status and whether the attempt is retried.
 */
export class ExecutionFailure extends Schema.TaggedError<ExecutionFailure>()(
  "ExecutionFailure",
  {
    kind: FailureKind,
    code: Schema.String,
    message: Schema.String,
    cpuMs: Schema.Number,
    peakMemoryBytes: Schema.Number,
  },
) {
  get detail(): Failure {
    return { kind: this.kind, code: this.code, message: this.message };
  }
}
export const fault = (
  kind: FailureKind,
  code: string,
  message: string = code,
): ExecutionFailure =>
  new ExecutionFailure({
    kind,
    code,
    message: message.slice(0, 2048),
    cpuMs: 0,
    peakMemoryBytes: 0,
  });

/** The message of a thrown value: `Error#message`, else its string form. */
export const messageOf = (cause: unknown): string =>
  cause instanceof Error ? cause.message : String(cause);

// ---- Client-side errors -------------------------------------------------

/** The CLI or client is missing configuration (URL, API key, arguments). */
export class ConfigError extends Schema.TaggedError<ConfigError>()(
  "ConfigError",
  { message: Schema.String },
) {}

/** The service could not be reached (DNS, TLS, connection reset, abort). */
export class NetworkError extends Schema.TaggedError<NetworkError>()(
  "NetworkError",
  { url: Schema.String, message: Schema.String, cause: Schema.Unknown },
) {}

/** The service answered with a non-2xx status. */
export class ApiError extends Schema.TaggedError<ApiError>()("ApiError", {
  status: Schema.Number,
  /** Stable machine code, e.g. `program_not_found`, `migration_required`. */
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

/** The execution finished with a failure raised by the program or runtime. */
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

/** Type-checking or bundling the user program failed. */
export class BuildError extends Schema.TaggedError<BuildError>()("BuildError", {
  stage: Schema.Literals(["typecheck", "bundle", "size", "write"]),
  message: Schema.String,
}) {}

export type ClientError =
  | ConfigError
  | NetworkError
  | ApiError
  | DecodeError
  | ExecutionFailed
  | ExecutionEnded;
