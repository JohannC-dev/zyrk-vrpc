import { z } from "zod";
import { jobSchema, type Job, json, type Json } from "./contracts.js";

export class FunctionsClient {
  constructor(private readonly config: { url: string; apiKey: string }) {}
  async request(
    method: string,
    path: string,
    body?: unknown,
    signal?: AbortSignal,
  ): Promise<Json> {
    const response = await fetch(
      `${this.config.url.replace(/\/$/, "")}/v1/functions/${path}`,
      {
        method,
        headers: {
          authorization: `Bearer ${this.config.apiKey}`,
          "content-type": "application/json",
        },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
        redirect: "error",
        signal,
      },
    );
    const value = json.parse(await response.json());
    if (!response.ok)
      throw new Error(
        JSON.stringify({ status: response.status, detail: value }),
      );
    return value;
  }
  deploy(
    program: string,
    code: string,
    options: { force?: boolean } = {},
  ): Promise<Json> {
    return this.request("PUT", `programs/${encodeURIComponent(program)}`, {
      code,
      force: options.force ?? false,
    });
  }
  async start(
    program: string,
    input: {
      function: string;
      args: Json;
      onComplete?: string;
      requestId?: string;
    },
    signal?: AbortSignal,
  ): Promise<string> {
    const result = await this.request(
      "POST",
      `programs/${encodeURIComponent(program)}/invoke`,
      { ...input, requestId: input.requestId ?? crypto.randomUUID() },
      signal,
    );
    return z.object({ id: z.string() }).parse(result).id;
  }
  async execution(id: string, signal?: AbortSignal): Promise<Job> {
    return jobSchema.parse(
      await this.request(
        "GET",
        `executions/${encodeURIComponent(id)}`,
        undefined,
        signal,
      ),
    );
  }
  async wait(
    id: string,
    options: { signal?: AbortSignal; pollMs?: number } = {},
  ): Promise<Json> {
    for (;;) {
      options.signal?.throwIfAborted();
      const job = await this.execution(id, options.signal);
      switch (job.status) {
        case "continued":
          id = job.nextExecutionId;
          continue;
        case "succeeded":
          return job.result;
        case "failed":
          throw new Error(JSON.stringify(job.error));
        case "cancelled":
        case "expired":
        case "acknowledged":
          throw new Error(`Execution ${job.status}`);
        case "queued":
        case "running":
          break;
      }
      await new Promise<void>((resolve, reject) => {
        const done = () => {
          options.signal?.removeEventListener("abort", abort);
          resolve();
        };
        const timer = setTimeout(done, options.pollMs ?? 1000);
        const abort = () => {
          clearTimeout(timer);
          reject(options.signal?.reason);
        };
        options.signal?.addEventListener("abort", abort, { once: true });
        if (options.signal?.aborted) abort();
      });
    }
  }
  async run(
    program: string,
    input: { function: string; args: Json; requestId?: string },
    options: { signal?: AbortSignal } = {},
  ): Promise<Json> {
    return this.wait(await this.start(program, input, options.signal), options);
  }
  acknowledge(id: string): Promise<Json> {
    return this.request("POST", `executions/${encodeURIComponent(id)}/ack`, {});
  }
  cancel(id: string): Promise<Json> {
    return this.request(
      "POST",
      `executions/${encodeURIComponent(id)}/cancel`,
      {},
    );
  }
  pause(program: string, paused = true): Promise<Json> {
    return this.request(
      "POST",
      `programs/${encodeURIComponent(program)}/pause`,
      { paused },
    );
  }
}
