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
  exportHistory,
  exportTotals,
  exportVolumeSearch,
  exportCompute,
  exportSnapshots,
  type ExportConnection,
} from "./export.js";
import { LocalRunner } from "./local.js";
import type { Json as JsonValue, VolumeSearchParams } from "./sdk.js";
import {
  BuildError,
  DecodeError,
  messageOf,
  type ClientError,
} from "./errors.js";

export const VERSION = "0.2.2";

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

/** `2026-11-07`, `2026-11-07T13:00:00Z` or milliseconds since the epoch. */
export function timeOf(text: string): number {
  const ms = /^\d+$/.test(text) ? Number(text) : Date.parse(text);
  if (!Number.isFinite(ms)) throw new Error(`Not a date: ${text}`);
  return ms;
}

/**
 * Whether `zyrk delete` may go on: `--yes`, or a `y` typed at the prompt.
 * Without a terminal (a script, CI) and without `--yes` it refuses.
 */
export async function confirmDeletion(
  name: string,
  yes: boolean,
  interactive: boolean = process.stdin.isTTY === true,
): Promise<boolean> {
  if (yes) return true;
  if (!interactive) {
    process.stderr.write(
      `error[NotConfirmed]: zyrk delete ${name} deletes the program, its state, subscriptions, executions and replays: add --yes to confirm without a terminal\n`,
    );
    return false;
  }
  const { createInterface } = await import("node:readline/promises");
  const prompt = createInterface({
    input: process.stdin,
    output: process.stderr,
  });
  try {
    const answer = await prompt.question(
      `Delete program ${name} with its state, subscriptions, executions and replays (ctx.storage stays)? [y/N] `,
    );
    return /^y(es)?$/i.test(answer.trim());
  } finally {
    prompt.close();
  }
}

/** Runs a local command; failures become one `error[...]` line and exit code 1. */
const local = (name: string, body: () => Promise<void>) =>
  Effect.promise(() =>
    body().catch((error: unknown) => {
      process.stderr.write(
        `error[${name}]: ${error instanceof Error ? error.message : String(error)}\n`,
      );
      process.exitCode = 1;
    }),
  );

const optionalString = (name: string, description: string) =>
  Flag.String(name).pipe(Flag.withDescription(description), Flag.optional);
const flag = (name: string, description: string) =>
  Flag.Boolean(name).pipe(
    Flag.withDescription(description),
    Flag.withDefault(false),
  );
const value = <A>(o: Option.Option<A>): A | undefined =>
  Option.getOrUndefined(o);

const exportCommand = Command.make(
  "export",
  {
    token: optionalString("token", "Mint whose trades to export"),
    wallet: optionalString("wallet", "Wallet whose trades to export"),
    since: optionalString(
      "since",
      "Start (included): 2026-11-07, ISO time or ms",
    ),
    until: optionalString(
      "until",
      "End (excluded): 2026-11-08, ISO time or ms",
    ),
    side: optionalString("side", "buy or sell (default: both)"),
    "with-signatures": flag("with-signatures", "Export batch.signatures"),
    "with-market": flag("with-market", "Export batch.market (reserves, fees)"),
    "with-events": flag(
      "with-events",
      "Export pool events too (implies --with-market)",
    ),
    "with-order": flag("with-order", "Export batch.order (on-chain order)"),
    "with-tx": flag(
      "with-tx",
      "Export batch.tx (transaction of each trade, place in it)",
    ),
    columns: optionalString(
      "columns",
      "Only these batch columns, comma-separated (e.g. timeMs,side,quoteRaw,trader)",
    ),
    refresh: flag(
      "refresh",
      "Download every hour again (a finished export only re-downloads the hours that were open or not sealed, or exported by an older version)",
    ),
    totals: optionalString(
      "totals",
      "Also save the totals of this mint (ctx.data.tokenTotals, tokenInfo)",
    ),
    quote: optionalString("quote", "Quote mint of --totals, or auto"),
    compute: optionalString(
      "compute",
      "Also save the answer of ctx.compute(<json plan or array of plans>), computed by the service",
    ),
    snapshots: optionalString(
      "snapshots",
      "Also save the answer of ctx.data.tokenSnapshots(<json query>) (creatorHistory: the query with its creator)",
    ),
    "volume-search": optionalString(
      "volume-search",
      "Also save every page of ctx.data.volumeSearch(<json params>)",
    ),
    rpm: Flag.Int("rpm").pipe(
      Flag.withDescription(
        "At most this many requests per minute (optional: the server allows 30 a second per account)",
      ),
      Flag.optional,
    ),
    out: Flag.String("out").pipe(
      Flag.withAlias("o"),
      Flag.withDescription("Data directory (created, resumed if it exists)"),
      Flag.withDefault("data"),
    ),
  },
  (input) =>
    local("export", async () => {
      const url = process.env.TH_API_URL;
      const apiKey = process.env.TH_API_KEY;
      if (!url || !apiKey) throw new Error("Set TH_API_URL and TH_API_KEY");
      const connection: ExportConnection = {
        url,
        apiKey,
        ...(Option.isSome(input.rpm) ? { rpm: input.rpm.value } : {}),
        onWarning: (m) => process.stderr.write(`warning: ${m}\n`),
        onProgress: (p) =>
          process.stderr.write(
            p.done
              ? `${p.read}: done, ${p.hours} hour files, ${p.bytes} bytes\n`
              : `${p.read}: hour ${p.hour} (${p.hours})\r`,
          ),
      };
      const token = value(input.token);
      const wallet = value(input.wallet);
      let work = false;
      if (token || wallet) {
        if (token && wallet) throw new Error("--token or --wallet, not both");
        const since = value(input.since);
        const until = value(input.until);
        if (!since || !until)
          throw new Error("--since and --until are required");
        const side = value(input.side);
        if (side !== undefined && side !== "buy" && side !== "sell")
          throw new Error("--side is buy or sell");
        const summary = await exportHistory(connection, input.out, {
          scope: token ? "token" : "wallet",
          key: (token ?? wallet)!,
          sinceMs: timeOf(since),
          untilMs: timeOf(until),
          ...(side ? { side } : {}),
          withSignatures: input["with-signatures"],
          withMarket: input["with-market"],
          withEvents: input["with-events"],
          withOrder: input["with-order"],
          withTx: input["with-tx"],
          ...(value(input.columns) !== undefined
            ? {
                columns: value(input.columns)!
                  .split(",")
                  .map((c) => c.trim())
                  .filter(Boolean),
              }
            : {}),
          refresh: input.refresh,
        });
        process.stderr.write(
          `${summary.reads.length} part(s), ${summary.requests} requests, ${summary.bytes} bytes written to ${input.out}\n`,
        );
        work = true;
      }
      const totals = value(input.totals);
      if (totals) {
        await exportTotals(
          connection,
          input.out,
          totals,
          value(input.quote) ?? null,
        );
        work = true;
      }
      const computeText = value(input.compute);
      if (computeText) {
        const r = await exportCompute(
          connection,
          input.out,
          JSON.parse(computeText) as JsonValue,
        );
        process.stderr.write(
          `compute: ${r.rows === null ? "an error answer (saved: the local run throws it)" : `${r.rows} row(s)`}\n`,
        );
        work = true;
      }
      const snapshotsText = value(input.snapshots);
      if (snapshotsText) {
        const r = await exportSnapshots(
          connection,
          input.out,
          JSON.parse(snapshotsText) as JsonValue,
        );
        process.stderr.write(
          `snapshots: ${r.rows === null ? "an error answer (saved: the local run throws it)" : `${r.rows} row(s)`}\n`,
        );
        work = true;
      }
      const volume = value(input["volume-search"]);
      if (volume) {
        const pages = await exportVolumeSearch(
          connection,
          input.out,
          JSON.parse(volume) as VolumeSearchParams,
        );
        process.stderr.write(`volumeSearch: ${pages} page(s)\n`);
        work = true;
      }
      if (!work)
        throw new Error(
          "Nothing to export: --token/--wallet, --totals, --volume-search, --compute or --snapshots",
        );
    }),
).pipe(
  Command.withDescription(
    "Download history (one file per hour, as hosted programs see it) for zyrk dev. Resumes an interrupted export.",
  ),
);

const devCommand = Command.make(
  "dev",
  {
    entry,
    function: fn,
    json: args,
    data: optionalString("data", "Directory written by zyrk export"),
    state: optionalString(
      "state",
      "Keep the program state in this folder between runs",
    ),
    storage: optionalString(
      "storage",
      "Keep ctx.storage in this folder (default: memory)",
    ),
    bundle: flag("bundle", "entry is a built bundle (.functions/program.js)"),
    replay: optionalString(
      "replay",
      "Replay this subscription over --since/--until: <function> is ignored, json is unused",
    ),
    since: optionalString("since", "Replay start"),
    until: optionalString("until", "Replay end"),
    "events-per-delivery": Flag.Int("events-per-delivery").pipe(
      Flag.withDescription(
        "Events per replayed delivery (1 to 32, default 32; interval triggers: 1)",
      ),
      Flag.optional,
    ),
    quiet: flag("quiet", "Do not print logs and emits as they happen"),
    "no-typecheck": noTypecheck,
  },
  (input) =>
    local("dev", async () => {
      const source = input.bundle
        ? { code: (await import("node:fs")).readFileSync(input.entry, "utf8") }
        : input.entry;
      const runner = await LocalRunner.load(source, {
        ...(Option.isSome(input.data) ? { data: input.data.value } : {}),
        ...(Option.isSome(input.state) ? { state: input.state.value } : {}),
        ...(Option.isSome(input.storage)
          ? { storage: input.storage.value }
          : {}),
        console: !input.quiet,
        typecheck: !input["no-typecheck"],
      });
      const replay = value(input.replay);
      if (replay) {
        const since = value(input.since);
        const until = value(input.until);
        if (!since || !until)
          throw new Error("--replay needs --since and --until");
        const r = await runner.replay({
          subscription: replay,
          sinceMs: timeOf(since),
          untilMs: timeOf(until),
          ...(Option.isSome(input["events-per-delivery"])
            ? { eventsPerDelivery: input["events-per-delivery"].value }
            : {}),
        });
        for (const w of [...r.warnings, ...runner.warnings])
          process.stderr.write(`warning: ${w}\n`);
        console.log(
          JSON.stringify(
            {
              id: r.id,
              status: r.status,
              ...(r.error ? { error: r.error } : {}),
              progress: r.progress,
              deliveries: r.runs.map((x) => ({
                id: x.id,
                status: x.status,
                ...(x.error ? { error: x.error } : { result: x.result }),
              })),
              state: Object.fromEntries(r.state),
            },
            null,
            2,
          ),
        );
        if (r.status !== "succeeded") process.exitCode = 1;
        return;
      }
      const parsed = JSON.parse(
        Option.getOrElse(input.json, () => "null"),
      ) as JsonValue;
      const run = await runner.run(input.function, parsed);
      await runner.idle();
      for (const w of runner.warnings) process.stderr.write(`warning: ${w}\n`);
      const last = run.executions[run.executions.length - 1];
      if (last) process.stderr.write(`usage: ${JSON.stringify(last.usage)}\n`);
      if (run.status === "succeeded")
        console.log(JSON.stringify(run.result, null, 2));
      else {
        process.stderr.write(
          `error[ExecutionFailed ${run.error?.kind}/${run.error?.code}]: ${run.error?.message}\n`,
        );
        process.exitCode = 1;
      }
    }),
).pipe(
  Command.withDescription(
    "Run a function on your machine with the same ctx as the service, on data from zyrk export",
  ),
);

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
        raw: Flag.Boolean("raw").pipe(
          Flag.withDescription(
            "Send the payload alone, no envelope (Discord, Telegram)",
          ),
          Flag.withDefault(false),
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
            format: input.raw ? "raw" : "envelope",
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
    Command.make(
      "delete",
      {
        program,
        yes: flag("yes", "Do not ask for confirmation"),
      },
      (input) =>
        Effect.promise(() => confirmDeletion(input.program, input.yes)).pipe(
          Effect.flatMap((confirmed) => {
            if (confirmed) return withClient((c) => c.delete(input.program));
            process.exitCode = 1;
            return Effect.void;
          }),
        ),
    ).pipe(
      Command.withDescription(
        "Delete a program and everything bound to it (state, subscriptions, executions, replays); ctx.storage stays. Asks first unless --yes",
      ),
    ),
    onArgument("pause", "Pause a program", program, (c, p) => c.pause(p, true)),
    onArgument("resume", "Resume a program", program, (c, p) =>
      c.pause(p, false),
    ),
    exportCommand,
    devCommand,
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
