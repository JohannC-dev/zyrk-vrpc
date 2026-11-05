import { z } from "zod";

export const json = z.json();
export type Json = z.infer<typeof json>;
export const name = z.string().regex(/^[A-Za-z][A-Za-z0-9_-]{0,63}$/);
export const address = z.string().regex(/^[1-9A-HJ-NP-Za-km-z]{32,44}$/);
export const trigger = z.discriminatedUnion("kind", [
  z
    .object({
      kind: z.literal("trade"),
      mint: address.optional(),
      wallet: address.optional(),
    })
    .strict(),
  z
    .object({
      kind: z.literal("volume"),
      thresholdRaw: z.string().regex(/^[1-9][0-9]{0,19}$/),
      mint: address.optional(),
      quote: address.optional(),
    })
    .strict(),
  z
    .object({
      kind: z.literal("interval"),
      everyMs: z.number().int().min(1000).max(86400000),
    })
    .strict(),
]);
export const subscription = z
  .object({
    function: name,
    trigger,
    recovery: z.enum(["latest", "replay"]),
    maxReplayEvents: z.number().int().min(1).max(10000).default(1000),
  })
  .strict();
export type Subscription = z.infer<typeof subscription>;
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
const textParam = z.string().max(512);
const numericParam = z.union([textParam, z.number().finite()]);
const pageParams = {
  limit: numericParam.optional(),
  cursor: textParam.optional(),
  allow_partial: z
    .union([textParam, z.boolean(), z.literal(0), z.literal(1)])
    .optional(),
};
const operationParams = z
  .object({
    ...pageParams,
    since_ms: numericParam.optional(),
    until_ms: numericParam.optional(),
  })
  .strict();
const totalsParams = z.object({ quote: textParam.optional() }).strict();
const volumeParams = z
  .object({
    ...pageParams,
    since: numericParam.optional(),
    until: numericParam.optional(),
    min: numericParam.optional(),
    max: numericParam.optional(),
    currency: textParam.optional(),
    quote: textParam.optional(),
  })
  .strict();
export const dataQuery = z.discriminatedUnion("kind", [
  z
    .object({
      kind: z.literal("tokenOperations"),
      mint: address,
      params: operationParams,
    })
    .strict(),
  z
    .object({
      kind: z.literal("walletOperations"),
      wallet: address,
      params: operationParams,
    })
    .strict(),
  z
    .object({
      kind: z.literal("walletBuys"),
      wallet: address,
      params: operationParams,
    })
    .strict(),
  z
    .object({
      kind: z.literal("tokenTotals"),
      mint: address,
      params: totalsParams,
    })
    .strict(),
  z.object({ kind: z.literal("volumeSearch"), params: volumeParams }).strict(),
]);
export type DataQuery = z.infer<typeof dataQuery>;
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
export const failure = z.object({
  kind: z.enum(["program", "limit", "infrastructure", "permission"]),
  code: z.string().max(128),
  message: z.string().max(2048),
});
export type Failure = z.infer<typeof failure>;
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
  bundleBytes: 1024 * 1024,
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
  workerRssBytes: 256 * 1024 * 1024,
};
