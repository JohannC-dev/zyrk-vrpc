import { Effect, Result, Schema } from "effect";
import {
  type Decodable,
  Json,
  Subscription,
  Job,
  decodeWith,
} from "@johannc-dev/zyrk/contracts";
import { Manifest } from "./protocol.js";

/** A persisted row does not match the shape this runtime writes. */
export class StoreError extends Schema.TaggedError<StoreError>()("StoreError", {
  what: Schema.String,
  message: Schema.String,
}) {}

const ProgramRow = Schema.Struct({
  account: Schema.String,
  name: Schema.String,
  version: Schema.String,
  stateVersion: Schema.Number,
  state: Schema.Record(Schema.String, Json),
  paused: Schema.Boolean,
});
export type StoredProgram = typeof ProgramRow.Type;
const SubscriptionRow = Schema.Struct({
  ...Subscription.fields,
  name: Schema.String,
  cursor: Schema.Number,
  nextAt: Schema.Number,
  paused: Schema.Boolean,
  // Price cursors belong to one volatile Rust instance; null means not yet bound.
  instance: Schema.NullOr(Schema.String).pipe(
    Schema.withDecodingDefaultKey(Effect.succeed(null)),
  ),
  // Rows written before revision tracking compare as "legacy" in advanceSubscription.
  revision: Schema.String.pipe(
    Schema.withDecodingDefaultKey(Effect.succeed("legacy")),
  ),
});
export type StoredSubscription = typeof SubscriptionRow.Type;
const Body = Schema.Struct({ body: Schema.String });
const Usage = Schema.Struct({
  attempts: Schema.Number,
  cpu: Schema.Number,
  reads: Schema.Number,
  outputs: Schema.Number,
  querySteps: Schema.Number,
});
export type WorkflowUsage = typeof Usage.Type;

/** Decodes a value read from SQLite; mismatches throw {@link StoreError}. */
function check<S extends Decodable>(schema: S, what: string) {
  const parse = decodeWith(
    schema,
    undefined,
    (message) => new StoreError({ what, message }),
  );
  return (value: unknown): S["Type"] => Result.getOrThrow(parse(value));
}
export function parseJson(text: string, what: string): unknown {
  try {
    return JSON.parse(text);
  } catch (error) {
    throw new StoreError({ what, message: String(error) });
  }
}
/** Decodes a `{ body }` row holding a JSON document. */
function document<S extends Decodable>(schema: S, what: string) {
  const row = check(Body, what);
  const value = check(schema, what);
  return (raw: unknown): S["Type"] => value(parseJson(row(raw).body, what));
}
export const decodeProgram = document(ProgramRow, "program");
export const decodeJob = document(Job, "job");
export const decodeSubscription = document(SubscriptionRow, "subscription");
export const encodeJob = check(Job, "job");
export const decodeUsage = check(Usage, "workflow_usage");
export const decodeVersion = check(
  Schema.Struct({ code: Schema.String, body: Schema.String }),
  "version",
);
export const decodeManifest = check(Manifest, "manifest");
export const decodeJson = check(Json, "json");
export const decodeEvent = check(
  Schema.Record(Schema.String, Json),
  "stream_event",
);
export const decodeSeqBody = check(
  Schema.Struct({ seq: Schema.Number, body: Schema.String }),
  "stream_event",
);
const field = <K extends string, S extends Decodable>(key: K, schema: S) => {
  const decode = check(Schema.Record(Schema.Literal(key), schema), key);
  return (row: unknown): S["Type"] => decode(row)[key];
};
export const userVersion = field("user_version", Schema.Number);
export const size = field("size", Schema.Number);
export const seq = field("seq", Schema.Number);
export const jobId = field("job", Schema.String);
export const decodeHead = check(
  Schema.Struct({ head: Schema.Number, pruned: Schema.Number }),
  "stream_head",
);
