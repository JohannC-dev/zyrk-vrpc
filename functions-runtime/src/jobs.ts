import { z } from "zod";
import { failure, json } from "./protocol.js";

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
