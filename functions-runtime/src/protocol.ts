import { z } from "zod";
import {
  name,
  subscription,
  dataQuery,
  json,
  MAX_BUNDLE_BYTES,
  type Failure,
  failure,
} from "@johannc-dev/zyrk/contracts";

export const workerInput = z.object({
  code: z.string().max(MAX_BUNDLE_BYTES),
  mode: z.enum(["validate", "run"]),
  function: z.string(),
  args: json,
  execution: z.object({
    id: z.string(),
    version: z.string(),
    attempt: z.number(),
  }),
  wallMs: z.number(),
  cpuMs: z.number(),
  memoryBytes: z.number(),
});
export type WorkerInput = z.infer<typeof workerInput>;

export const workerMessage = z.discriminatedUnion("kind", [
  z.object({
    kind: z.literal("rpc"),
    id: z.number().int(),
    text: z.string().max(131072),
  }),
  z.object({
    kind: z.literal("done"),
    value: json,
    cpuMs: z.number(),
    peakMemoryBytes: z.number(),
  }),
  z.object({
    kind: z.literal("failed"),
    error: failure,
    cpuMs: z.number(),
    peakMemoryBytes: z.number(),
  }),
]);
export type WorkerMessage = z.infer<typeof workerMessage>;

export const workerReply = z.object({
  kind: z.literal("reply"),
  id: z.number().int(),
  text: z.string(),
});
export type WorkerReply = z.infer<typeof workerReply>;

export const manifest = z
  .object({
    functions: z.array(name).min(1).max(128),
    stateVersion: z.number().int().nonnegative(),
    migration: name.optional(),
    subscriptions: z.record(name, subscription).default({}),
  })
  .strict()
  .superRefine((m, ctx) => {
    for (const s of Object.values(m.subscriptions)) {
      if (!m.functions.includes(s.function))
        ctx.addIssue({
          code: "custom",
          message: "Unknown subscription function",
        });
    }
    if (m.migration && !m.functions.includes(m.migration))
      ctx.addIssue({ code: "custom", message: "Unknown migration function" });
    if (Object.keys(m.subscriptions).length > 64)
      ctx.addIssue({ code: "custom", message: "Too many subscriptions" });
  });
export type Manifest = z.infer<typeof manifest>;
export const launch = z
  .object({ function: name, args: json, onComplete: name.optional() })
  .strict();
export const rpc = z.discriminatedUnion("op", [
  z.object({ op: z.literal("data"), query: dataQuery }).strict(),
  z.object({ op: z.literal("stateGet"), key: name }).strict(),
  z.object({ op: z.literal("stateSet"), key: name, value: json }).strict(),
  z.object({ op: z.literal("stateDelete"), key: name }).strict(),
  z.object({ op: z.literal("start"), ...launch.shape }).strict(),
  z.object({ op: z.literal("result"), id: z.string().max(100) }).strict(),
  z.object({ op: z.literal("subscribe"), name, subscription }).strict(),
  z.object({ op: z.literal("unsubscribe"), name }).strict(),
  z.object({ op: z.literal("log"), value: json }).strict(),
  z.object({ op: z.literal("emit"), value: json }).strict(),
  z.object({ op: z.literal("continue"), args: json }).strict(),
]);
export type Rpc = z.infer<typeof rpc>;
export class ExecutionError extends Error {
  constructor(
    readonly detail: Failure,
    readonly cpuMs = 0,
    readonly peakMemoryBytes = 0,
  ) {
    super(detail.message);
  }
}
export function fault(
  kind: Failure["kind"],
  code: string,
  message = code,
): ExecutionError {
  return new ExecutionError({ kind, code, message: message.slice(0, 2048) });
}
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
};
