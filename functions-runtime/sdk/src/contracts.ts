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
      kind: z.literal("priceVariation"),
      mint: address.optional(),
      mode: z.enum(["rise", "fall", "both"]),
      factor: z.number().int().min(2).max(11),
      durationMs: z.number().int().min(15000).max(3600000),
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
export const failure = z.object({
  kind: z.enum(["program", "limit", "infrastructure", "permission"]),
  code: z.string().max(128),
  message: z.string().max(2048),
});
export type Failure = z.infer<typeof failure>;

export const MAX_BUNDLE_BYTES = 1024 * 1024;

const usage = z.object({
  cpuMs: z.number(),
  wallMs: z.number(),
  readBytes: z.number(),
  outputBytes: z.number(),
  rpcCalls: z.number(),
  peakMemoryBytes: z.number(),
  querySteps: z.number(),
});
const common = {
  id: z.string(),
  account: z.string(),
  program: z.string(),
  version: z.string(),
  workflow: z.string(),
  function: z.string(),
  args: json,
  createdAt: z.number(),
  attempt: z.number(),
  depth: z.number(),
  onComplete: z.string().optional(),
  parent: z.string().optional(),
  subscription: z.string().optional(),
  usage,
  logs: z.array(json),
};
export const jobSchema = z.discriminatedUnion("status", [
  z.object({
    ...common,
    status: z.literal("continued"),
    nextExecutionId: z.string(),
    endedAt: z.number(),
    expiresAt: z.number(),
  }),
  z.object({ ...common, status: z.literal("queued"), availableAt: z.number() }),
  z.object({ ...common, status: z.literal("running"), startedAt: z.number() }),
  z.object({
    ...common,
    status: z.literal("succeeded"),
    result: json,
    endedAt: z.number(),
    expiresAt: z.number(),
  }),
  z.object({
    ...common,
    status: z.literal("failed"),
    error: failure,
    endedAt: z.number(),
    expiresAt: z.number(),
  }),
  z.object({ ...common, status: z.literal("cancelled"), endedAt: z.number() }),
  z.object({
    ...common,
    status: z.enum(["acknowledged", "expired"]),
    endedAt: z.number(),
  }),
]);
export type Job = z.infer<typeof jobSchema>;
