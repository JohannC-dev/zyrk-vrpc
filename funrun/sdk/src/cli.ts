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
import { BUNDLE_PATH, writeBundleEffect, type BuildResult } from "./build.js";
import { ZyrkClient, type RequestError } from "./client.js";
import { decode, Json } from "./contracts.js";
import {
  BuildError,
  DecodeError,
  messageOf,
  type ClientError,
} from "./errors.js";

export const VERSION = "0.2.0";

const print = (value: unknown) => Console.log(JSON.stringify(value, null, 2));

const entry = Argument.String("entry.ts").pipe(
  Argument.withDescription(
    "TypeScript or JavaScript entry point of the program",
  ),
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
const minify = Flag.Boolean("minify").pipe(
  Flag.withDescription("Minify the bundle (smaller, harder to read in errors)"),
  Flag.withDefault(false),
);
const noTypecheck = Flag.Boolean("no-typecheck").pipe(
  Flag.withDescription("Skip type-checking (the static checks still run)"),
  Flag.withDefault(false),
);
const timeout = Flag.Int("timeout").pipe(
  Flag.withDescription("Stop waiting after this many milliseconds"),
  Flag.optional,
);

const parseArgs = (raw: Option.Option<string>) =>
  Effect.try({
    try: () => JSON.parse(Option.getOrElse(raw, () => "null")) as unknown,
    catch: (cause) =>
      new DecodeError({ what: "arguments", message: messageOf(cause) }),
  }).pipe(Effect.flatMap(decode(Json, "arguments")));

const bundleWith = (input: {
  entry: string;
  minify: boolean;
  "no-typecheck": boolean;
}) =>
  writeBundleEffect(input.entry, {
    minify: input.minify,
    typecheck: !input["no-typecheck"],
  }).pipe(
    Effect.tap((result: BuildResult) =>
      Effect.forEach(result.warnings, (w) => Console.error(`warning: ${w}`)),
    ),
  );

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

/** A subcommand taking one positional argument and calling the client with it. */
const onArgument = (
  name: string,
  description: string,
  argument: Argument.Argument<string>,
  f: (
    client: ZyrkClient["Service"],
    value: string,
  ) => Effect.Effect<unknown, RequestError>,
) =>
  Command.make(name, { value: argument }, (input) =>
    withClient((client) => f(client, input.value)),
  ).pipe(Command.withDescription(description));

const timeoutOf = (value: Option.Option<number>) =>
  Option.match(value, {
    onNone: () => ({}),
    onSome: (timeoutMs) => ({ timeoutMs }),
  });

const webhook = Command.make("webhook").pipe(
  Command.withDescription(
    "Outbound webhook of the account: configuration, test, delivery log",
  ),
  Command.withSubcommands([
    Command.make("get", {}, () => withClient((c) => c.webhook())).pipe(
      Command.withDescription("Show the configuration (secrets masked)"),
    ),
    Command.make(
      "set",
      {
        url: Argument.String("url").pipe(
          Argument.withDescription("https:// URL of your receiver"),
        ),
        events: Flag.String("events").pipe(
          Flag.withDescription(
            "Automatic alerts, comma separated: failed, limit, cpu_limit…",
          ),
          Flag.withDefault(""),
        ),
        disabled: Flag.Boolean("disabled").pipe(
          Flag.withDescription("Keep the configuration but deliver nothing"),
          Flag.withDefault(false),
        ),
      },
      (input) =>
        withClient((c) =>
          c.setWebhook({
            url: input.url,
            events: input.events
              .split(",")
              .map((e) => e.trim())
              .filter((e) => e !== ""),
            enabled: !input.disabled,
          }),
        ),
    ).pipe(
      Command.withDescription(
        "Set the URL and alerts; the first time prints the secret (keep it)",
      ),
    ),
    Command.make(
      "rotate",
      {
        force: Flag.Boolean("force").pipe(
          Flag.withDescription(
            "Rotate again although the previous secret is still valid (it stops working now)",
          ),
          Flag.withDefault(false),
        ),
      },
      (input) =>
        withClient((c) => c.rotateWebhookSecret({ force: input.force })),
    ).pipe(
      Command.withDescription(
        "New secret (printed); the previous one stays valid for 24 h",
      ),
    ),
    Command.make("test", {}, () => withClient((c) => c.testWebhook())).pipe(
      Command.withDescription("Send a test message"),
    ),
    Command.make(
      "deliveries",
      {
        limit: Flag.Int("limit").pipe(
          Flag.withDescription("Attempts to show (1 to 100)"),
          Flag.optional,
        ),
      },
      (input) =>
        withClient((c) =>
          c.webhookDeliveries(Option.getOrUndefined(input.limit)),
        ),
    ).pipe(
      Command.withDescription(
        "Last delivery attempts (status, latency, error) and pending count",
      ),
    ),
    Command.make("delete", {}, () => withClient((c) => c.deleteWebhook())).pipe(
      Command.withDescription("Remove the webhook and its queued messages"),
    ),
  ]),
);

const zyrk = Command.make("zyrk").pipe(
  Command.withDescription(
    "Zyrk hosted functions (SDK 0.2). Environment: TH_API_URL, TH_API_KEY. Install npm dependencies locally; the service receives only the bundle.",
  ),
  Command.withSubcommands([
    Command.make(
      "build",
      { entry, minify, "no-typecheck": noTypecheck },
      (input) =>
        bundleWith(input).pipe(
          Effect.flatMap((r) =>
            Console.log(`${BUNDLE_PATH} (${r.bytes} bytes)`),
          ),
        ),
    ).pipe(
      Command.withDescription(
        `Check and bundle into ${BUNDLE_PATH}. Refuses Node modules, fetch and the 0.1 API.`,
      ),
    ),
    Command.make(
      "deploy",
      {
        program,
        entry,
        minify,
        "no-typecheck": noTypecheck,
        force: Flag.Boolean("force").pipe(
          Flag.withDescription(
            "Deploy even if executions in flight are incompatible (they are cancelled)",
          ),
          Flag.withDefault(false),
        ),
      },
      (input) =>
        Effect.gen(function* () {
          const { code } = yield* bundleWith(input);
          const client = yield* ZyrkClient;
          yield* print(
            yield* client.deploy(input.program, code, { force: input.force }),
          );
        }).pipe(Effect.provide(ZyrkClient.layerConfig)),
    ).pipe(Command.withDescription("Build and deploy a program")),
    Command.make(
      "run",
      { program, function: fn, json: args, timeout },
      (input) =>
        start(input).pipe(
          Effect.flatMap(({ client, id }) =>
            client.wait(id, timeoutOf(input.timeout)),
          ),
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
    Command.make("wait", { execution, timeout }, (input) =>
      withClient((c) => c.wait(input.execution, timeoutOf(input.timeout))),
    ).pipe(Command.withDescription("Wait for the result of an execution")),
    onArgument(
      "result",
      "Status and result of an execution (continuations followed)",
      execution,
      (c, id) => c.result(id),
    ),
    onArgument(
      "execution",
      "Full record of one execution (logs, usage)",
      execution,
      (c, id) => c.execution(id),
    ),
    onArgument("ack", "Acknowledge an execution", execution, (c, id) =>
      c.acknowledge(id),
    ),
    onArgument("cancel", "Cancel an execution", execution, (c, id) =>
      c.cancel(id),
    ),
    Command.make("programs", {}, () => withClient((c) => c.programs())).pipe(
      Command.withDescription("List the programs of the account"),
    ),
    onArgument("inspect", "Show a program", program, (c, p) => c.inspect(p)),
    onArgument(
      "executions",
      "Recent executions of a program",
      program,
      (c, p) => c.executions(p),
    ),
    onArgument("pause", "Pause a program", program, (c, p) => c.pause(p, true)),
    onArgument("resume", "Resume a program", program, (c, p) =>
      c.pause(p, false),
    ),
    Command.make("measurements", {}, () =>
      withClient((c) => c.measurements()),
    ).pipe(Command.withDescription("Daily usage of the account")),
    webhook,
  ]),
);

/** Everything the CLI itself can fail with, apart from `effect/cli` usage errors. */
type CommandError = ClientError | BuildError;

/** One readable line per tagged error, e.g. `error[ApiError 404 program_not_found]: ...`. */
const describe = (error: CommandError): string => {
  switch (error._tag) {
    case "ApiError":
      return `error[ApiError ${error.status} ${error.code}]: ${error.message}`;
    case "BuildError":
      return `error[BuildError ${error.stage}]:\n${error.message}`;
    case "DecodeError":
      return `error[DecodeError ${error.what}]: ${error.message}`;
    case "ExecutionFailed":
      return `error[ExecutionFailed ${error.failure.kind}/${error.failure.code}]: ${error.message}`;
    case "ExecutionEnded":
      return `error[ExecutionEnded ${error.status}]: ${error.message}`;
    case "WaitTimeout":
    case "ConfigError":
    case "NetworkError":
      return `error[${error._tag}]: ${error.message}`;
    default:
      return error satisfies never;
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
  Command.runWith(zyrk, { version: VERSION })(process.argv.slice(2)).pipe(
    Effect.provide(CliEnvironment),
  ),
).then((exit) => {
  if (Exit.isSuccess(exit)) return;
  const error = Cause.findErrorOption(exit.cause);
  // effect/cli already rendered its own usage errors.
  if (Option.isNone(error))
    process.stderr.write(Cause.pretty(exit.cause) + "\n");
  else if (!CliError.isCliError(error.value))
    process.stderr.write(describe(error.value as CommandError) + "\n");
  process.exitCode = 1;
});
