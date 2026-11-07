import { test } from "node:test";
import assert from "node:assert/strict";
import { Cause, Effect, Exit, Option } from "effect";
import { ExecutionFailure, InvalidRequest } from "../protocol.js";
import { StoreError } from "../store.js";
import { fixture, bundle, perform } from "./helpers.js";

const failure = <A, E>(exit: Exit.Exit<A, E>) =>
  Exit.isFailure(exit)
    ? Option.getOrUndefined(Cause.findErrorOption(exit.cause))
    : undefined;

test("the engine facade types domain refusals instead of dying", async () => {
  const f = fixture();
  try {
    const refused = await Effect.runPromiseExit(
      f.engine.acknowledge("alice", "missing"),
    );
    const error = failure(refused);
    assert.ok(error instanceof ExecutionFailure);
    assert.equal(error.detail.code, "execution_not_found");

    const launched = await Effect.runPromiseExit(
      f.engine.launch(
        "alice",
        "absent",
        { function: "main", args: null },
        "token",
      ),
    );
    const missing = failure(launched);
    assert.ok(missing instanceof ExecutionFailure);
    assert.equal(missing.detail.code, "program_not_found");

    const invalid = await Effect.runPromiseExit(
      f.engine.launch("alice", "absent", { nope: true }, "token"),
    );
    assert.ok(failure(invalid) instanceof InvalidRequest);
  } finally {
    await f.close();
  }
});

test("the engine facade runs the synchronous core and returns its value", async () => {
  const f = fixture();
  try {
    await perform(f.engine.deploy("alice", "app", bundle(`main: async()=>1`)));
    const program = await perform(
      f.store.atomically(() => f.store.program("alice", "app")),
    );
    assert.ok(program);
    const job = await perform(
      f.engine.launch(
        "alice",
        "app",
        { function: "main", args: null },
        "token",
      ),
    );
    assert.equal(job.status, "queued");
    assert.equal(
      (await perform(f.store.atomically(() => f.store.job("alice", job.id))))
        ?.id,
      job.id,
    );
    await perform(
      f.store.atomically(() => {
        f.store.putProgram({ ...program, paused: true });
      }),
    );
    assert.equal(f.store.program("alice", "app")?.paused, true);
  } finally {
    await f.close();
  }
});

test("atomically keeps typed refusals typed and turns anything else into a defect", async () => {
  const f = fixture();
  const refuse = (error: unknown) =>
    f.store.atomically(() => {
      throw error;
    });
  for (const typed of [
    new StoreError({ what: "job", message: "corrupt" }),
    new InvalidRequest({ what: "body", message: "bad" }),
  ])
    assert.equal(failure(await Effect.runPromiseExit(refuse(typed))), typed);

  const exit = await Effect.runPromiseExit(refuse(new Error("sqlite")));
  assert.ok(Exit.isFailure(exit));
  assert.equal(failure(exit), undefined);
  assert.ok(Cause.hasDies(exit.cause));
  await f.close();
});
