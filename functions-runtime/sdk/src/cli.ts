#!/usr/bin/env node
import {
  Cause,
  Console,
  Effect,
  Exit,
  FileSystem,
  Layer,
  Option,
  Path,
  Stdio,
  Terminal,
} from "effect";
import { Argument, CliError, Command, Flag } from "effect/cli";
import { ChildProcessSpawner } from "effect/process";
import { BUNDLE_PATH, writeBundleEffect } from "./build.js";
import { ZyrkClient } from "./client.js";
import { decode, Json } from "./contracts.js";
import { DecodeError } from "./errors.js";

const print = (value: unknown) => Console.log(JSON.stringify(value, null, 2));

const entry = Argument.String("entry.ts").pipe(
  Argument.withDescription("TypeScript entry point of the program"),
);
const program = Argument.String("program").pipe(
  Argument.withDescription("Program name"),
);
const execution = Argument.String("execution").pipe(
  Argument.withDescription("Execution id"),
);
const fn = Argument.String("function").pipe(
  Argument.withDescription("Function to invoke"),
);
const args = Argument.String("json").pipe(
  Argument.withDescription("JSON arguments (default null)"),
  Argument.optional,
);

const parseArgs = (raw: Option.Option<string>) =>
  Effect.try({
    try: () => JSON.parse(Option.getOrElse(raw, () => "null")) as unknown,
    catch: (cause) =>
      new DecodeError({
        what: "arguments",
        message: cause instanceof Error ? cause.message : String(cause),
      }),
  }).pipe(Effect.flatMap(decode(Json, "arguments")));

const start = Effect.fnUntraced(function* (input: {
  program: string;
  function: string;
  json: Option.Option<string>;
}) {
  const client = yield* ZyrkClient;
  const id = yield* client.start(input.program, {
    function: input.function,
    args: yield* parseArgs(input.json),
  });
  yield* Console.error(JSON.stringify({ executionId: id }));
  return { client, id };
});

const withClient = <A, E>(
  f: (client: ZyrkClient["Service"]) => Effect.Effect<A, E>,
) =>
  ZyrkClient.use(f).pipe(
    Effect.flatMap(print),
    Effect.provide(ZyrkClient.layerConfig),
  );

const onExecution = (
  name: string,
  description: string,
  f: (client: ZyrkClient["Service"], id: string) => Effect.Effect<Json, any>,
) =>
  Command.make(name, { execution }, (input) =>
    withClient((client) => f(client, input.execution)),
  ).pipe(Command.withDescription(description));

const onProgram = (
  name: string,
  description: string,
  f: (
    client: ZyrkClient["Service"],
    program: string,
  ) => Effect.Effect<Json, any>,
) =>
  Command.make(name, { program }, (input) =>
    withClient((client) => f(client, input.program)),
  ).pipe(Command.withDescription(description));

const zyrk = Command.make("zyrk").pipe(
  Command.withDescription(
    "Zyrk hosted functions. Environment: TH_API_URL, TH_API_KEY. Install npm dependencies locally; the service receives only the bundle.",
  ),
  Command.withSubcommands([
    Command.make("build", { entry }, (input) =>
      writeBundleEffect(input.entry).pipe(
        Effect.andThen(Console.log(BUNDLE_PATH)),
      ),
    ).pipe(
      Command.withDescription(`Type-check and bundle into ${BUNDLE_PATH}`),
    ),
    Command.make(
      "deploy",
      {
        program,
        entry,
        force: Flag.Boolean("force").pipe(
          Flag.withDescription("Deploy even if state migration is required"),
          Flag.withDefault(false),
        ),
      },
      (input) =>
        Effect.gen(function* () {
          const code = yield* writeBundleEffect(input.entry);
          const client = yield* ZyrkClient;
          yield* print(
            yield* client.deploy(input.program, code, { force: input.force }),
          );
        }).pipe(Effect.provide(ZyrkClient.layerConfig)),
    ).pipe(Command.withDescription("Build and deploy a program")),
    Command.make("run", { program, function: fn, json: args }, (input) =>
      start(input).pipe(
        Effect.flatMap(({ client, id }) => client.wait(id)),
        Effect.flatMap(print),
        Effect.provide(ZyrkClient.layerConfig),
      ),
    ).pipe(Command.withDescription("Start a function and wait for its result")),
    Command.make("start", { program, function: fn, json: args }, (input) =>
      start(input).pipe(
        Effect.flatMap(({ id }) => print({ id })),
        Effect.provide(ZyrkClient.layerConfig),
      ),
    ).pipe(Command.withDescription("Start a function without waiting")),
    onExecution("result", "Show an execution", (c, id) => c.execution(id)),
    onExecution("ack", "Acknowledge an execution", (c, id) =>
      c.acknowledge(id),
    ),
    onExecution("cancel", "Cancel an execution", (c, id) => c.cancel(id)),
    onProgram("inspect", "Show a program", (c, p) => c.inspect(p)),
    onProgram("pause", "Pause a program", (c, p) => c.pause(p, true)),
    onProgram("resume", "Resume a program", (c, p) => c.pause(p, false)),
  ]),
);

/** One readable line per tagged error, e.g. `error[ApiError 404 program_not_found]: ...`. */
const describe = (error: unknown): string => {
  if (typeof error !== "object" || error === null || !("_tag" in error))
    return `error: ${error instanceof Error ? error.message : String(error)}`;
  const e = error as { _tag: string; message?: string } & Record<string, any>;
  switch (e._tag) {
    case "ApiError":
      return `error[ApiError ${e.status} ${e.code}]: ${e.message}`;
    case "BuildError":
      return `error[BuildError ${e.stage}]:\n${e.message}`;
    case "DecodeError":
      return `error[DecodeError ${e.what}]: ${e.message}`;
    case "ExecutionFailed":
      return `error[ExecutionFailed ${e.failure.kind}/${e.failure.code}]: ${e.message}`;
    case "ExecutionEnded":
      return `error[ExecutionEnded ${e.status}]: ${e.message}`;
    default:
      return `error[${e._tag}]: ${e.message ?? String(error)}`;
  }
};

// effect/cli needs these platform services; only args parsing and console
// output are used, so the rest are inert.
const CliEnvironment = Layer.mergeAll(
  FileSystem.layerNoop({}),
  Path.layer,
  Stdio.layerTest({}),
  Layer.succeed(
    Terminal.Terminal,
    Terminal.make({
      columns: Effect.sync(() => process.stdout.columns ?? 80),
      rows: Effect.sync(() => process.stdout.rows ?? 24),
      size: Effect.die("unsupported"),
      readInput: Effect.die("unsupported"),
      readLine: Effect.die("unsupported"),
      display: (text) => Effect.sync(() => void process.stdout.write(text)),
    }),
  ),
  Layer.succeed(
    ChildProcessSpawner.ChildProcessSpawner,
    ChildProcessSpawner.make(() => Effect.die("unsupported")),
  ),
);

Effect.runPromiseExit(
  Command.runWith(zyrk, { version: "0.1.1" })(process.argv.slice(2)).pipe(
    Effect.provide(CliEnvironment),
  ),
).then((exit) => {
  if (Exit.isSuccess(exit)) return;
  const error = Cause.findErrorOption(exit.cause);
  // effect/cli already rendered its own usage errors.
  if (Option.isNone(error))
    process.stderr.write(Cause.pretty(exit.cause) + "\n");
  else if (!CliError.isCliError(error.value))
    process.stderr.write(describe(error.value) + "\n");
  process.exitCode = 1;
});
