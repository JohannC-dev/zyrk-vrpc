#!/usr/bin/env node
import { FunctionsClient } from "./client.js";
import { writeBundle } from "./build.js";
import { json } from "./contracts.js";

async function main(): Promise<void> {
  const [command, arg1, arg2, ...rest] = process.argv.slice(2);
  if (command === "build") {
    if (!arg1) throw new Error("Usage: zyrk build <entry.ts>");
    await writeBundle(arg1);
    process.stdout.write(".functions/program.js\n");
    return;
  }
  if (!command || command === "--help") {
    process.stdout.write(
      "zyrk build <entry.ts>\nzyrk deploy <program> <entry.ts> [--force]\nzyrk run <program> <function> [JSON]\nzyrk start <program> <function> [JSON]\nzyrk result|ack|cancel <execution>\nzyrk inspect|pause|resume <program>\nEnvironment: TH_API_URL, TH_API_KEY. Install npm dependencies locally; the service receives only the bundle.\n",
    );
    return;
  }
  const url = process.env.TH_API_URL,
    apiKey = process.env.TH_API_KEY;
  if (!url || !apiKey) throw new Error("Set TH_API_URL and TH_API_KEY");
  const client = new FunctionsClient({ url, apiKey });
  let result: unknown;
  switch (command) {
    case "deploy":
      if (!arg1 || !arg2) throw new Error("Expected program and entry.ts");
      result = await client.deploy(arg1, await writeBundle(arg2), {
        force: rest.includes("--force"),
      });
      break;
    case "run":
    case "start": {
      if (!arg1 || !arg2) throw new Error("Expected program and function");
      const id = await client.start(arg1, {
        function: arg2,
        args: json.parse(JSON.parse(rest[0] ?? "null")),
      });
      process.stderr.write(JSON.stringify({ executionId: id }) + "\n");
      result = command === "run" ? await client.wait(id) : { id };
      break;
    }
    case "result":
      if (!arg1) throw new Error("Expected execution id");
      result = await client.execution(arg1);
      break;
    case "ack":
      if (!arg1) throw new Error("Expected execution id");
      result = await client.acknowledge(arg1);
      break;
    case "cancel":
      if (!arg1) throw new Error("Expected execution id");
      result = await client.cancel(arg1);
      break;
    case "inspect":
      if (!arg1) throw new Error("Expected program");
      result = await client.request(
        "GET",
        `programs/${encodeURIComponent(arg1)}`,
      );
      break;
    case "pause":
    case "resume":
      if (!arg1) throw new Error("Expected program");
      result = await client.pause(arg1, command === "pause");
      break;
    default:
      throw new Error("Unknown command. Use --help");
  }
  process.stdout.write(JSON.stringify(result, null, 2) + "\n");
}
main().catch((error) => {
  process.stderr.write(
    (error instanceof Error ? error.message : String(error)) + "\n",
  );
  process.exitCode = 1;
});
