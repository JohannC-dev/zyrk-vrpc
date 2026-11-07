import { getQuickJS } from "quickjs-emscripten";
import { performance } from "node:perf_hooks";
import { Schema } from "effect";
import {
  limits,
  WorkerInput,
  WorkerReply,
  type WorkerMessage,
} from "./protocol.js";
import { guestBootstrap } from "./guest.js";

const bootstrap = `(${guestBootstrap.toString()})(${limits.outputBytes})`;
/** SDK error codes a guest may catch; uncaught, they fail the execution as limits. */
const CATCHABLE_SDK_CODES = new Set(["history_work_limit"]);

process.once("message", async (raw) => {
  const request = Schema.decodeUnknownSync(WorkerInput)(raw);
  const QuickJS = await getQuickJS();
  const runtime = QuickJS.newRuntime();
  runtime.setMemoryLimit(request.memoryBytes);
  runtime.setMaxStackSize(512 * 1024);
  let cpuMs = 0;
  let segmentStart = performance.now();
  const started = performance.now();
  let interrupted = false;
  runtime.setInterruptHandler(() => {
    interrupted =
      cpuMs + performance.now() - segmentStart > request.cpuMs ||
      performance.now() - started > request.wallMs;
    return interrupted;
  });
  const vm = runtime.newContext();
  const pending = new Map<number, ReturnType<typeof vm.newPromise>>();
  let next = 0;
  let active = true;
  let wake: (() => void) | undefined;
  let bridgeError: Error | undefined;
  function measured<T>(run: () => T): T {
    segmentStart = performance.now();
    try {
      return run();
    } finally {
      cpuMs += performance.now() - segmentStart;
    }
  }
  const host = vm.newFunction("__host", (value) => {
    const text = vm.getString(value);
    if (text.length > 131072 || pending.size >= 4)
      throw new Error("RPC limit exceeded");
    const deferred = vm.newPromise();
    const id = next++;
    pending.set(id, deferred);
    process.send?.({ kind: "rpc", id, text } satisfies WorkerMessage);
    return deferred.handle;
  });
  vm.setProp(vm.global, "__host", host);
  host.dispose();
  process.on("message", (message) => {
    if (!active) return;
    if (!Schema.is(WorkerReply)(message)) return;
    const deferred = pending.get(message.id);
    if (!deferred) return;
    try {
      measured(() => {
        const value = vm.newString(message.text);
        try {
          deferred.resolve(value);
        } finally {
          value.dispose();
        }
      });
      pending.delete(message.id);
      deferred.dispose();
    } catch {
      bridgeError = new Error(
        "Guest memory limit exceeded while receiving SDK data",
      );
    } finally {
      wake?.();
    }
  });
  try {
    const runner = measured(() => vm.unwrapResult(vm.evalCode(bootstrap)));
    measured(() =>
      vm.unwrapResult(vm.evalCode(request.code, "program.js")),
    ).dispose();
    const argv = [
      request.mode,
      request.function,
      JSON.stringify(request.args),
      JSON.stringify(request.execution),
    ].map((v) => vm.newString(v));
    const promise = measured(() =>
      vm.unwrapResult(vm.callFunction(runner, vm.undefined, ...argv)),
    );
    argv.forEach((v) => v.dispose());
    runner.dispose();
    let settled = false;
    const resultPromise = vm.resolvePromise(promise).finally(() => {
      settled = true;
      wake?.();
    });
    while (!settled) {
      if (bridgeError) throw bridgeError;
      const jobs = measured(() => runtime.executePendingJobs(1000));
      if (jobs.error) {
        const error = vm.dump(jobs.error);
        jobs.error.dispose();
        throw new Error(JSON.stringify(error));
      }
      await Promise.resolve();
      if (!settled && !runtime.hasPendingJob())
        await new Promise<void>((resolve) => {
          wake = resolve;
        });
    }
    if (bridgeError) throw bridgeError;
    const result = vm.unwrapResult(await resultPromise);
    const text = vm.getString(result);
    result.dispose();
    promise.dispose();
    if (pending.size)
      throw new Error(
        "Unawaited SDK calls: await every context operation before returning",
      );
    if (Buffer.byteLength(text) > limits.outputBytes)
      throw new Error("Result size exceeded");
    process.send?.({
      kind: "done",
      value: JSON.parse(text),
      cpuMs,
      peakMemoryBytes: process.resourceUsage().maxRSS * 1024,
    } satisfies WorkerMessage);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    // SDK errors the guest may catch keep their code when left uncaught.
    const sdkCode = (error as { cause?: { code?: unknown } } | null)?.cause
      ?.code;
    if (typeof sdkCode === "string" && CATCHABLE_SDK_CODES.has(sdkCode)) {
      process.send?.({
        kind: "failed",
        error: {
          kind: "limit",
          code: sdkCode,
          message: message.slice(0, 2048),
        },
        cpuMs,
        peakMemoryBytes: process.resourceUsage().maxRSS * 1024,
      } satisfies WorkerMessage);
      return;
    }
    const limited =
      interrupted ||
      /out of memory|stack overflow|limit exceeded|size exceeded/i.test(
        message,
      );
    process.send?.({
      kind: "failed",
      error: {
        kind: limited ? "limit" : "program",
        code: interrupted
          ? "execution_limit"
          : limited
            ? "resource_limit"
            : "program_error",
        message: message.slice(0, 2048),
      },
      cpuMs,
      peakMemoryBytes: process.resourceUsage().maxRSS * 1024,
    } satisfies WorkerMessage);
  } finally {
    active = false;
    for (const deferred of pending.values()) deferred.dispose();
    // One OS process per attempt: disposal cannot keep guest timers or state alive.
    process.disconnect?.();
    process.exit(0);
  }
});
