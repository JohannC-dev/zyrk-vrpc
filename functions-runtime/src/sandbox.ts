import { fork } from "node:child_process";
import { readFile } from "node:fs/promises";
import {
  Cause,
  Deferred,
  Effect,
  Exit,
  FiberSet,
  Option,
  Schedule,
  Schema,
} from "effect";
import { type Json } from "@johannc-dev/zyrk/contracts";
import {
  ExecutionFailure,
  decodeInput,
  fault,
  limits,
  Rpc,
  WorkerMessage,
  type WorkerInput,
  type WorkerReply,
} from "./protocol.js";

export interface SandboxInput
  extends Omit<WorkerInput, "wallMs" | "cpuMs" | "memoryBytes"> {
  wallMs?: number;
  cpuMs?: number;
  memoryBytes?: number;
}
export interface SandboxResult {
  value: Json;
  cpuMs: number;
  peakMemoryBytes: number;
}
/**
 * Answers one guest SDK call. A `program` {@link ExecutionFailure} is returned
 * to the guest as an error code; any other ExecutionFailure aborts the
 * execution; any other error or defect is reported as `invalid_sdk_request`.
 */
export type RpcHandler<E = never> = (
  request: Rpc,
) => Effect.Effect<Json, E | ExecutionFailure>;

const decodeMessage = Schema.decodeUnknownOption(WorkerMessage);
const decodeRpc = decodeInput(Rpc, "rpc");

/**
 * Runs one attempt in a fresh worker process. The process is a scoped
 * resource: success, failure, timeout and interruption all SIGKILL it, and
 * in-flight SDK calls are interrupted with it.
 */
export const sandbox = <E>(
  input: SandboxInput,
  handle: RpcHandler<E>,
): Effect.Effect<SandboxResult, ExecutionFailure> =>
  Effect.scoped(
    Effect.gen(function* () {
      const wallMs =
        input.wallMs ??
        (input.mode === "validate" ? limits.validationMs : limits.wallMs);
      const outcome = yield* Deferred.make<SandboxResult, ExecutionFailure>();
      const finished = () => Deferred.isDoneUnsafe(outcome);
      const fail = (error: ExecutionFailure) =>
        Deferred.doneUnsafe(outcome, Effect.fail(error));
      let peakMemoryBytes = 0;
      let calls = 0;

      const child = yield* Effect.acquireRelease(
        Effect.sync(() =>
          fork(new URL("./worker.js", import.meta.url), [], {
            env: {},
            execArgv: ["--max-old-space-size=192"],
            stdio: ["ignore", "ignore", "ignore", "ipc"],
          }),
        ),
        (child) => Effect.sync(() => child.kill("SIGKILL")),
      );
      // Released before the child is killed: SDK calls never outlive the attempt.
      const runRpc = yield* FiberSet.makeRuntime<never, void, never>();

      const reply = (id: number, payload: Json) => {
        if (finished()) return;
        try {
          child.send({
            kind: "reply",
            id,
            text: JSON.stringify(payload),
          } satisfies WorkerReply);
        } catch {
          fail(fault("infrastructure", "worker_exited"));
        }
      };
      const answer = (id: number, text: string) =>
        Effect.suspend(() => {
          if (++calls > limits.maxRpcCalls)
            return Effect.fail(fault("limit", "rpc_limit"));
          if (input.mode === "validate")
            return Effect.fail(
              fault(
                "program",
                "top_level_side_effect",
                "Use the context inside a function, not at module initialization",
              ),
            );
          return Effect.try({
            try: () => decodeRpc(JSON.parse(text)),
            catch: (error) => error,
          }).pipe(Effect.flatMap((request) => handle(request)));
        }).pipe(
          Effect.exit,
          Effect.flatMap((exit) =>
            Effect.sync(() => {
              if (Exit.isSuccess(exit))
                return reply(id, { ok: true, value: exit.value });
              if (Cause.hasInterruptsOnly(exit.cause)) return;
              const error = Option.getOrUndefined(
                Cause.findErrorOption(exit.cause),
              );
              if (error instanceof ExecutionFailure && error.kind !== "program")
                return fail(error);
              reply(
                id,
                error instanceof ExecutionFailure
                  ? { ok: false, error: error.code, message: error.message }
                  : { ok: false, error: "invalid_sdk_request" },
              );
            }),
          ),
        );

      child.on("error", () =>
        fail(fault("infrastructure", "worker_start_failed")),
      );
      child.on("exit", () => fail(fault("infrastructure", "worker_exited")));
      child.on("message", (raw) => {
        if (finished()) return;
        const parsed = decodeMessage(raw);
        if (Option.isNone(parsed))
          return fail(fault("infrastructure", "invalid_worker_message"));
        const msg = parsed.value;
        if (msg.kind === "done")
          return Deferred.doneUnsafe(
            outcome,
            Effect.succeed({
              value: msg.value,
              cpuMs: msg.cpuMs,
              peakMemoryBytes: Math.max(msg.peakMemoryBytes, peakMemoryBytes),
            }),
          );
        if (msg.kind === "failed")
          return fail(
            new ExecutionFailure({
              ...msg.error,
              cpuMs: msg.cpuMs,
              peakMemoryBytes: msg.peakMemoryBytes,
            }),
          );
        runRpc(answer(msg.id, msg.text));
      });

      const sample = Effect.gen(function* () {
        if (finished() || !child.pid) return;
        const status = yield* Effect.tryPromise(() =>
          readFile(`/proc/${child.pid}/status`, "utf8"),
        ).pipe(Effect.orElseSucceed(() => ""));
        const rss = Number(/^VmRSS:\s+(\d+)/m.exec(status)?.[1] ?? 0) * 1024;
        peakMemoryBytes = Math.max(peakMemoryBytes, rss);
        if (rss > limits.workerRssBytes)
          fail(
            fault(
              "limit",
              "process_memory_limit",
              "Worker memory exceeded its resident-memory limit; read smaller pages or continue in bounded chunks",
            ),
          );
      });
      yield* Effect.forkScoped(
        sample.pipe(Effect.repeat(Schedule.spaced("50 millis"))),
      );

      child.send({
        ...input,
        wallMs,
        cpuMs: input.cpuMs ?? limits.cpuMs,
        memoryBytes: input.memoryBytes ?? limits.memoryBytes,
      } satisfies WorkerInput);

      return yield* Deferred.await(outcome).pipe(
        Effect.timeoutOrElse({
          duration: wallMs + 2000,
          orElse: () => Effect.fail(fault("limit", "execution_timeout")),
        }),
        Effect.mapError(
          (error) =>
            new ExecutionFailure({
              ...error.detail,
              cpuMs: error.cpuMs,
              peakMemoryBytes: Math.max(error.peakMemoryBytes, peakMemoryBytes),
            }),
        ),
      );
    }),
  );
