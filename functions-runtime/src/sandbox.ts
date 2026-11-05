import { fork } from "node:child_process";
import { readFile } from "node:fs/promises";
import { z } from "zod";
import { failure, json, type Json } from "@johannc-dev/zyrk/contracts";
import { ExecutionError, fault, limits, type Rpc, rpc } from "./protocol.js";

const message = z.discriminatedUnion("kind", [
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
export interface SandboxInput {
  code: string;
  mode: "validate" | "run";
  function: string;
  args: Json;
  execution: { id: string; version: string; attempt: number };
  signal?: AbortSignal;
  wallMs?: number;
  cpuMs?: number;
  memoryBytes?: number;
}
export async function sandbox(
  input: SandboxInput,
  handle: (request: Rpc, signal: AbortSignal) => Promise<Json>,
): Promise<{ value: Json; cpuMs: number; peakMemoryBytes: number }> {
  if (input.signal?.aborted) throw fault("permission", "cancelled");
  return new Promise((resolve, reject) => {
    const child = fork(new URL("./worker.js", import.meta.url), [], {
      env: {},
      execArgv: ["--max-old-space-size=192"],
      stdio: ["ignore", "ignore", "ignore", "ipc"],
    });
    let finished = false;
    const bridgeAbort = new AbortController();
    let calls = 0;
    let peakMemoryBytes = 0;
    let sampling = false;
    const wallMs =
      input.wallMs ??
      (input.mode === "validate" ? limits.validationMs : limits.wallMs);
    const finish = (
      error?: unknown,
      result?: { value: Json; cpuMs: number; peakMemoryBytes: number },
    ) => {
      if (finished) return;
      finished = true;
      bridgeAbort.abort();
      clearTimeout(timer);
      clearInterval(memoryTimer);
      input.signal?.removeEventListener("abort", abort);
      child.kill("SIGKILL");
      if (error)
        reject(
          error instanceof ExecutionError
            ? new ExecutionError(
                error.detail,
                error.cpuMs,
                Math.max(error.peakMemoryBytes, peakMemoryBytes),
              )
            : error,
        );
      else if (result) resolve(result);
    };
    const abort = () =>
      finish(
        input.signal?.reason instanceof ExecutionError
          ? input.signal.reason
          : fault("permission", "cancelled"),
      );
    const timer = setTimeout(
      () => finish(fault("limit", "execution_timeout")),
      wallMs + 2000,
    );
    const memoryTimer = setInterval(async () => {
      if (finished || sampling || !child.pid) return;
      sampling = true;
      try {
        const status = await readFile(`/proc/${child.pid}/status`, "utf8");
        const rss = Number(/^VmRSS:\s+(\d+)/m.exec(status)?.[1] ?? 0) * 1024;
        peakMemoryBytes = Math.max(peakMemoryBytes, rss);
        if (rss > limits.workerRssBytes)
          finish(
            fault(
              "limit",
              "process_memory_limit",
              "Worker memory exceeded its resident-memory limit; read smaller pages or continue in bounded chunks",
            ),
          );
      } catch {
      } finally {
        sampling = false;
      }
    }, 50);
    input.signal?.addEventListener("abort", abort, { once: true });
    child.on("error", () =>
      finish(fault("infrastructure", "worker_start_failed")),
    );
    child.on("exit", () => finish(fault("infrastructure", "worker_exited")));
    child.on("message", async (raw) => {
      if (finished) return;
      const parsed = message.safeParse(raw);
      if (!parsed.success)
        return finish(fault("infrastructure", "invalid_worker_message"));
      const msg = parsed.data;
      if (msg.kind === "done")
        return finish(undefined, {
          value: msg.value,
          cpuMs: msg.cpuMs,
          peakMemoryBytes: Math.max(msg.peakMemoryBytes, peakMemoryBytes),
        });
      if (msg.kind === "failed")
        return finish(
          new ExecutionError(msg.error, msg.cpuMs, msg.peakMemoryBytes),
        );
      try {
        if (++calls > limits.maxRpcCalls) throw fault("limit", "rpc_limit");
        if (input.mode === "validate")
          throw fault(
            "program",
            "top_level_side_effect",
            "Use the context inside a function, not at module initialization",
          );
        const request = rpc.parse(JSON.parse(msg.text));
        const value = await handle(request, bridgeAbort.signal);
        if (!finished)
          child.send({
            kind: "reply",
            id: msg.id,
            text: JSON.stringify({ ok: true, value }),
          });
      } catch (error) {
        if (error instanceof ExecutionError && error.detail.kind !== "program")
          return finish(error);
        const detail =
          error instanceof ExecutionError
            ? error.detail.code
            : "invalid_sdk_request";
        if (!finished)
          child.send({
            kind: "reply",
            id: msg.id,
            text: JSON.stringify({ ok: false, error: detail }),
          });
      }
    });
    child.send({
      ...input,
      signal: undefined,
      wallMs,
      cpuMs: input.cpuMs ?? limits.cpuMs,
      memoryBytes: input.memoryBytes ?? limits.memoryBytes,
    });
  });
}
