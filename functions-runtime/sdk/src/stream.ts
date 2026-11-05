import { Socket } from "phoenix";
import { z } from "zod";
import { json } from "./contracts.js";

export const executionEvent = z.object({
  seq: z.number().int().nonnegative(),
  executionId: z.string(),
  workflow: z.string(),
  program: z.string(),
  function: z.string(),
  version: z.string(),
  attempt: z.number(),
  createdAt: z.number(),
  kind: z.enum([
    "queued",
    "running",
    "succeeded",
    "failed",
    "cancelled",
    "expired",
    "acknowledged",
    "emitted",
    "continued",
  ]),
  data: json,
});
export type ExecutionEvent = z.infer<typeof executionEvent>;
export function subscribeFunctions(options: {
  url: string;
  apiKey: string;
  afterSeq?: number;
  onEvent: (event: ExecutionEvent) => void;
  onGap?: (gap: { resumeAfter: number; headSeq: number }) => void;
  onError?: (error: unknown) => void;
}) {
  let cursor = options.afterSeq;
  const endpoint = new URL("/v1/stream", options.url);
  endpoint.protocol =
    endpoint.protocol === "https:" || endpoint.protocol === "wss:"
      ? "wss:"
      : "ws:";
  const socket = new Socket(endpoint.toString(), {
    params: { api_key: options.apiKey },
    transport: WebSocket,
  });
  const channel = socket.channel("functions", () =>
    cursor === undefined ? {} : { after_seq: cursor },
  );
  channel.on("execution", (raw: unknown) => {
    const event = executionEvent.parse(raw);
    if (cursor !== undefined && event.seq <= cursor) return;
    options.onEvent(event);
    cursor = event.seq;
  });
  channel.on("gap", (raw: unknown) => {
    const gap = z
      .object({ resumeAfter: z.number(), headSeq: z.number() })
      .parse(raw);
    options.onGap?.(gap);
    cursor = gap.resumeAfter;
  });
  socket.onError((error) => options.onError?.(error));
  channel.onError((error) => options.onError?.(error));
  socket.connect();
  channel.join().receive("error", (error) => options.onError?.(error));
  return {
    close() {
      channel.leave();
      socket.disconnect();
    },
    get cursor() {
      return cursor;
    },
  };
}
