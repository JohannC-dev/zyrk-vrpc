import { DatabaseSync } from "node:sqlite";
import { randomUUID } from "node:crypto";
import { Context, Effect, Layer, Schema } from "effect";
import {
  Json,
  Subscription,
  Job,
  type Json as JsonValue,
} from "@johannc-dev/zyrk/contracts";
import {
  ExecutionFailure,
  InvalidRequest,
  fault,
  Manifest,
} from "./protocol.js";
export type { Job } from "@johannc-dev/zyrk/contracts";

/** A persisted row does not match the shape this runtime writes. */
export class StoreError extends Schema.TaggedError<StoreError>()("StoreError", {
  what: Schema.String,
  message: Schema.String,
}) {}

const ProgramRow = Schema.Struct({
  account: Schema.String,
  name: Schema.String,
  version: Schema.String,
  stateVersion: Schema.Number,
  state: Schema.Record(Schema.String, Json),
  paused: Schema.Boolean,
});
export type StoredProgram = typeof ProgramRow.Type;
const SubscriptionRow = Schema.Struct({
  ...Subscription.fields,
  name: Schema.String,
  cursor: Schema.Number,
  nextAt: Schema.Number,
  paused: Schema.Boolean,
  // Price cursors belong to one volatile Rust instance; null means not yet bound.
  instance: Schema.NullOr(Schema.String).pipe(
    Schema.withDecodingDefaultKey(Effect.succeed(null)),
  ),
  // Rows written before revision tracking compare as "legacy" in advanceSubscription.
  revision: Schema.String.pipe(
    Schema.withDecodingDefaultKey(Effect.succeed("legacy")),
  ),
});
export type StoredSubscription = typeof SubscriptionRow.Type;
const Body = Schema.Struct({ body: Schema.String });
const Usage = Schema.Struct({
  attempts: Schema.Number,
  cpu: Schema.Number,
  reads: Schema.Number,
  outputs: Schema.Number,
  querySteps: Schema.Number,
});
export type WorkflowUsage = typeof Usage.Type;

type Decodable = Schema.Top & { readonly DecodingServices: never };
/** Decodes a value read from SQLite; mismatches throw {@link StoreError}. */
function check<S extends Decodable>(schema: S, what: string) {
  const decode = Schema.decodeUnknownSync(schema);
  return (value: unknown): S["Type"] => {
    try {
      return decode(value);
    } catch (error) {
      throw new StoreError({
        what,
        message: error instanceof Error ? error.message : String(error),
      });
    }
  };
}
function parseJson(text: string, what: string): unknown {
  try {
    return JSON.parse(text);
  } catch (error) {
    throw new StoreError({ what, message: String(error) });
  }
}
/** Decodes a `{ body }` row holding a JSON document. */
function document<S extends Decodable>(schema: S, what: string) {
  const row = check(Body, what);
  const value = check(schema, what);
  return (raw: unknown): S["Type"] => value(parseJson(row(raw).body, what));
}
const decodeProgram = document(ProgramRow, "program");
const decodeJob = document(Job, "job");
const decodeSubscription = document(SubscriptionRow, "subscription");
const encodeJob = check(Job, "job");
const decodeUsage = check(Usage, "workflow_usage");
const decodeVersion = check(
  Schema.Struct({ code: Schema.String, body: Schema.String }),
  "version",
);
const decodeManifest = check(Manifest, "manifest");
const decodeJson = check(Json, "json");
const decodeEvent = check(Schema.Record(Schema.String, Json), "stream_event");
const decodeSeqBody = check(
  Schema.Struct({ seq: Schema.Number, body: Schema.String }),
  "stream_event",
);
const field = <K extends string, S extends Decodable>(key: K, schema: S) => {
  const decode = check(
    Schema.Struct({ [key]: schema } as { [P in K]: S }),
    key,
  );
  return (row: unknown) => (decode(row) as Record<K, S["Type"]>)[key];
};
const userVersion = field("user_version", Schema.Number);
const size = field("size", Schema.Number);
const seq = field("seq", Schema.Number);
const jobId = field("job", Schema.String);
const decodeHead = check(
  Schema.Struct({ head: Schema.Number, pruned: Schema.Number }),
  "stream_head",
);

/**
 * SQLite persistence. node:sqlite is synchronous, and every method stays
 * synchronous on purpose: a transaction must never yield to another fiber
 * between BEGIN IMMEDIATE and COMMIT. Methods throw {@link StoreError} for
 * corrupt rows and {@link ExecutionFailure} for domain refusals; Effect code
 * reaches them through the typed facade `Engine.fx`.
 */
export class Store {
  readonly db: DatabaseSync;
  constructor(path: string) {
    this.db = new DatabaseSync(path);
    const version = userVersion(this.db.prepare("PRAGMA user_version").get());
    if (version > 1) {
      this.db.close();
      throw new Error("Functions database schema is newer than this runtime");
    }
    this.db
      .exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA secure_delete=ON;
      CREATE TABLE IF NOT EXISTS programs(account TEXT, name TEXT, body TEXT NOT NULL, PRIMARY KEY(account,name));
      CREATE TABLE IF NOT EXISTS versions(account TEXT, program TEXT, version TEXT, code TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(account,program,version));
      CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, account TEXT, program TEXT, status TEXT, created INTEGER, body TEXT NOT NULL);
      CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(status,created);
      CREATE INDEX IF NOT EXISTS jobs_owner ON jobs(account,program,created);
      CREATE TABLE IF NOT EXISTS subscriptions(account TEXT, program TEXT, name TEXT, body TEXT NOT NULL, PRIMARY KEY(account,program,name));
      CREATE TABLE IF NOT EXISTS idempotency(account TEXT, program TEXT, token TEXT, job TEXT, created INTEGER, PRIMARY KEY(account,program,token));
      CREATE TABLE IF NOT EXISTS measurements(account TEXT, day TEXT, attempts INTEGER DEFAULT 0, cpu REAL DEFAULT 0, wall REAL DEFAULT 0, reads INTEGER DEFAULT 0, outputs INTEGER DEFAULT 0, PRIMARY KEY(account,day));
      CREATE TABLE IF NOT EXISTS stream_events(seq INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT,execution TEXT,created INTEGER,body TEXT NOT NULL);
      CREATE INDEX IF NOT EXISTS stream_account ON stream_events(account,seq);
      CREATE INDEX IF NOT EXISTS stream_execution ON stream_events(execution);
      CREATE TABLE IF NOT EXISTS stream_heads(account TEXT PRIMARY KEY,head INTEGER NOT NULL,pruned INTEGER NOT NULL DEFAULT 0);
      CREATE TABLE IF NOT EXISTS workflow_usage(id TEXT PRIMARY KEY,account TEXT,attempts INTEGER DEFAULT 0,cpu REAL DEFAULT 0,reads INTEGER DEFAULT 0,outputs INTEGER DEFAULT 0,query_steps INTEGER DEFAULT 0);
      PRAGMA user_version=1;
    `);
  }
  transaction<T>(run: () => T): T {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = run();
      this.db.exec("COMMIT");
      return result;
    } catch (error) {
      this.db.exec("ROLLBACK");
      throw error;
    }
  }
  program(account: string, name: string): StoredProgram | undefined {
    const row = this.db
      .prepare("SELECT body FROM programs WHERE account=? AND name=?")
      .get(account, name);
    return row === undefined ? undefined : decodeProgram(row);
  }
  programs(account?: string): StoredProgram[] {
    const rows =
      account === undefined
        ? this.db.prepare("SELECT body FROM programs").all()
        : this.db
            .prepare("SELECT body FROM programs WHERE account=?")
            .all(account);
    return rows.map(decodeProgram);
  }
  putProgram(program: StoredProgram): void {
    this.db
      .prepare(
        "INSERT INTO programs VALUES(?,?,?) ON CONFLICT(account,name) DO UPDATE SET body=excluded.body",
      )
      .run(program.account, program.name, JSON.stringify(program));
  }
  putVersion(
    account: string,
    program: string,
    version: string,
    code: string,
    description: Manifest,
  ): void {
    this.db
      .prepare("INSERT OR IGNORE INTO versions VALUES(?,?,?,?,?)")
      .run(account, program, version, code, JSON.stringify(description));
  }
  codeBytes(account: string): number {
    return size(
      this.db
        .prepare(
          "SELECT COALESCE(SUM(length(CAST(code AS BLOB))),0) AS size FROM versions WHERE account=?",
        )
        .get(account),
    );
  }
  workflowUsage(id: string): WorkflowUsage {
    return decodeUsage(
      this.db
        .prepare(
          "SELECT attempts,cpu,reads,outputs,query_steps AS querySteps FROM workflow_usage WHERE id=?",
        )
        .get(id) ?? {
        attempts: 0,
        cpu: 0,
        reads: 0,
        outputs: 0,
        querySteps: 0,
      },
    );
  }
  chargeWorkflow(
    job: Job,
    delta: {
      attempts?: number;
      cpu?: number;
      reads?: number;
      outputs?: number;
      querySteps?: number;
    },
  ): void {
    this.db
      .prepare(
        `INSERT INTO workflow_usage VALUES(?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET attempts=attempts+excluded.attempts,cpu=cpu+excluded.cpu,reads=reads+excluded.reads,outputs=outputs+excluded.outputs,query_steps=query_steps+excluded.query_steps`,
      )
      .run(
        job.workflow,
        job.account,
        delta.attempts ?? 0,
        delta.cpu ?? 0,
        delta.reads ?? 0,
        delta.outputs ?? 0,
        delta.querySteps ?? 0,
      );
  }
  pruneVersions(account: string, program: string): void {
    this.db
      .prepare(
        `DELETE FROM versions WHERE account=? AND program=?
      AND rowid NOT IN (SELECT rowid FROM versions WHERE account=? AND program=? ORDER BY rowid DESC LIMIT 3)
      AND version NOT IN (SELECT json_extract(body,'$.version') FROM programs WHERE account=? AND name=?)
      AND version NOT IN (SELECT json_extract(body,'$.version') FROM jobs WHERE account=? AND program=?)`,
      )
      .run(
        account,
        program,
        account,
        program,
        account,
        program,
        account,
        program,
      );
  }
  version(
    account: string,
    program: string,
    version: string,
  ): { code: string; manifest: Manifest } {
    const row = decodeVersion(
      this.db
        .prepare(
          "SELECT code,body FROM versions WHERE account=? AND program=? AND version=?",
        )
        .get(account, program, version),
    );
    return {
      code: row.code,
      manifest: decodeManifest(parseJson(row.body, "manifest")),
    };
  }
  job(account: string, id: string): Job | undefined {
    const row = this.db
      .prepare("SELECT body FROM jobs WHERE account=? AND id=?")
      .get(account, id);
    return row === undefined ? undefined : decodeJob(row);
  }
  jobs(account?: string, program?: string, count = 100): Job[] {
    return this.db
      .prepare(
        "SELECT body FROM jobs WHERE (? IS NULL OR account=?) AND (? IS NULL OR program=?) ORDER BY created DESC LIMIT ?",
      )
      .all(
        account ?? null,
        account ?? null,
        program ?? null,
        program ?? null,
        count,
      )
      .map(decodeJob);
  }
  activeJobs(): Job[] {
    return this.db
      .prepare(
        "SELECT body FROM jobs WHERE status IN ('queued','running') ORDER BY created",
      )
      .all()
      .map(decodeJob);
  }
  hasActiveSubscriptionJob(
    account: string,
    program: string,
    name: string,
  ): boolean {
    return (
      this.db
        .prepare(
          `SELECT 1 FROM jobs WHERE account=? AND program=? AND status IN ('queued','running') AND json_extract(body,'$.subscription')=? LIMIT 1`,
        )
        .get(account, program, name) !== undefined
    );
  }
  claimJob(account: string, id: string, now = Date.now()): Job | undefined {
    return this.transaction(() => {
      const job = this.job(account, id);
      if (job?.status !== "queued" || job.availableAt > now) return;
      const running: Job = {
        ...job,
        status: "running",
        startedAt: now,
        attempt: job.attempt + 1,
      };
      this.putJob(running);
      return running;
    });
  }
  cancelJob(account: string, id: string): Job | undefined {
    const cancel = (): Job | undefined => {
      let job = this.job(account, id);
      while (job?.status === "continued")
        job = this.job(account, job.nextExecutionId);
      if (!job) throw fault("program", "execution_not_found");
      if (job.status !== "running" && job.status !== "queued") return;
      const cancelled: Job = {
        ...job,
        status: "cancelled",
        args: null,
        logs: [],
        endedAt: Date.now(),
      };
      this.putJob(cancelled);
      return cancelled;
    };
    return this.db.isTransaction ? cancel() : this.transaction(cancel);
  }
  putJob(job: Job): void {
    const parsed = encodeJob(job);
    const write = () => {
      const previous = this.job(parsed.account, parsed.id);
      this.db
        .prepare(
          "INSERT INTO jobs VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET status=excluded.status,body=excluded.body",
        )
        .run(
          parsed.id,
          parsed.account,
          parsed.program,
          parsed.status,
          parsed.createdAt,
          JSON.stringify(parsed),
        );
      if (
        previous?.status !== parsed.status ||
        previous?.attempt !== parsed.attempt
      ) {
        if (["acknowledged", "expired", "cancelled"].includes(parsed.status)) {
          this.db
            .prepare(
              "UPDATE stream_events SET body=json_set(body,'$.data',json('{\"redacted\":true}')) WHERE account=? AND execution=?",
            )
            .run(parsed.account, parsed.id);
        }
        const data =
          parsed.status === "succeeded"
            ? { result: parsed.result, logs: parsed.logs }
            : parsed.status === "failed"
              ? { error: parsed.error }
              : null;
        this.emit(parsed, parsed.status, decodeJson(data));
      }
    };
    if (this.db.isTransaction) write();
    else this.transaction(write);
  }
  emit(job: Job, kind: string, data: JsonValue): void {
    const event = {
      kind,
      executionId: job.id,
      program: job.program,
      function: job.function,
      version: job.version,
      workflow: job.workflow,
      attempt: job.attempt,
      createdAt: Date.now(),
      data,
    };
    const result = this.db
      .prepare(
        "INSERT INTO stream_events(account,execution,created,body) VALUES(?,?,?,?)",
      )
      .run(job.account, job.id, event.createdAt, JSON.stringify(event));
    this.db
      .prepare(
        "INSERT INTO stream_heads(account,head) VALUES(?,?) ON CONFLICT(account) DO UPDATE SET head=excluded.head",
      )
      .run(job.account, result.lastInsertRowid);
  }
  stream(account: string, after?: number, count = 50): JsonValue {
    const head = decodeHead(
      this.db
        .prepare("SELECT head,pruned FROM stream_heads WHERE account=?")
        .get(account) ?? { head: 0, pruned: 0 },
    );
    const cursor = after ?? head.head;
    const tail = this.db
      .prepare(
        "SELECT seq FROM stream_events WHERE account=? ORDER BY seq DESC LIMIT 1 OFFSET 1000",
      )
      .get(account);
    const floor = Math.max(head.pruned, tail ? seq(tail) : 0);
    const gap = cursor < floor || cursor > head.head;
    const resumeAfter =
      cursor > head.head ? head.head : Math.max(cursor, floor);
    const items = this.db
      .prepare(
        "SELECT seq,body FROM stream_events WHERE account=? AND seq>? ORDER BY seq LIMIT ?",
      )
      .all(account, resumeAfter, count)
      .map((raw) => {
        const row = decodeSeqBody(raw);
        const event = decodeEvent(parseJson(row.body, "stream_event"));
        return { ...event, seq: row.seq };
      });
    return { headSeq: head.head, resumeAfter, gap, items };
  }
  subscriptions(account: string, program: string): StoredSubscription[] {
    return this.db
      .prepare(
        "SELECT body FROM subscriptions WHERE account=? AND program=? ORDER BY name",
      )
      .all(account, program)
      .map(decodeSubscription);
  }
  putSubscription(
    account: string,
    program: string,
    sub: Omit<StoredSubscription, "revision">,
  ): void {
    this.db
      .prepare(
        "INSERT INTO subscriptions VALUES(?,?,?,?) ON CONFLICT(account,program,name) DO UPDATE SET body=excluded.body",
      )
      .run(
        account,
        program,
        sub.name,
        JSON.stringify({ ...sub, revision: randomUUID() }),
      );
  }
  advanceSubscription(
    account: string,
    program: string,
    sub: StoredSubscription,
    progress: Pick<StoredSubscription, "cursor" | "nextAt" | "instance">,
  ): boolean {
    return (
      this.db
        .prepare(
          `UPDATE subscriptions SET body=json_set(body,'$.cursor',?,'$.nextAt',?,'$.instance',?,'$.revision',?)
       WHERE account=? AND program=? AND name=? AND COALESCE(json_extract(body,'$.revision'),'legacy')=?`,
        )
        .run(
          progress.cursor,
          progress.nextAt,
          progress.instance,
          randomUUID(),
          account,
          program,
          sub.name,
          sub.revision,
        ).changes === 1
    );
  }
  removeSubscription(account: string, program: string, name: string): void {
    this.db
      .prepare(
        "DELETE FROM subscriptions WHERE account=? AND program=? AND name=?",
      )
      .run(account, program, name);
  }
  request(account: string, program: string, token: string): string | undefined {
    const row = this.db
      .prepare(
        "SELECT job FROM idempotency WHERE account=? AND program=? AND token=?",
      )
      .get(account, program, token);
    return row ? jobId(row) : undefined;
  }
  remember(account: string, program: string, token: string, id: string): void {
    this.db
      .prepare("INSERT INTO idempotency VALUES(?,?,?,?,?)")
      .run(account, program, token, id, Date.now());
  }
  measure(job: Job): void {
    const u = job.usage;
    this.db
      .prepare(
        `INSERT INTO measurements VALUES(?,?,1,?,?,?,?) ON CONFLICT(account,day) DO UPDATE SET attempts=attempts+1,cpu=cpu+excluded.cpu,wall=wall+excluded.wall,reads=reads+excluded.reads,outputs=outputs+excluded.outputs`,
      )
      .run(
        job.account,
        new Date().toISOString().slice(0, 10),
        u.cpuMs,
        u.wallMs,
        u.readBytes,
        u.outputBytes,
      );
  }
  measurements(account: string): JsonValue {
    return decodeJson(
      this.db
        .prepare(
          "SELECT day,attempts,cpu AS cpuMs,wall AS wallMs,reads AS readBytes,outputs AS outputBytes FROM measurements WHERE account=? ORDER BY day DESC LIMIT 31",
        )
        .all(account),
    );
  }
  expire(now = Date.now()): void {
    const rows = this.db
      .prepare(
        "SELECT body FROM jobs WHERE status IN ('succeeded','failed') AND json_extract(body,'$.expiresAt')<=?",
      )
      .all(now);
    for (const row of rows) {
      const job = decodeJob(row);
      if (job)
        this.putJob({
          ...job,
          status: "expired",
          args: null,
          logs: [],
          endedAt: now,
        });
    }
    this.db
      .prepare(
        "DELETE FROM jobs WHERE status IN ('expired','acknowledged','cancelled') AND created<?",
      )
      .run(now - 86400000);
    this.db
      .prepare("DELETE FROM idempotency WHERE created<?")
      .run(now - 86400000);
    this.db
      .prepare(
        "UPDATE jobs SET body=json_set(body,'$.logs',json('[]')) WHERE status='continued' AND json_extract(body,'$.expiresAt')<=?",
      )
      .run(now);
    this.db
      .prepare(
        "DELETE FROM jobs WHERE status='continued' AND created<? AND json_extract(body,'$.workflow') NOT IN (SELECT json_extract(body,'$.workflow') FROM jobs WHERE status IN ('queued','running'))",
      )
      .run(now - 86400000);
    this.db
      .prepare(
        "DELETE FROM workflow_usage WHERE id NOT IN (SELECT json_extract(body,'$.workflow') FROM jobs)",
      )
      .run();
    this.transaction(() => {
      this.db
        .prepare(
          `UPDATE stream_heads SET pruned=MAX(pruned,COALESCE((SELECT MAX(seq) FROM stream_events WHERE stream_events.account=stream_heads.account AND created<?),0))`,
        )
        .run(now - 15 * 60000);
      this.db
        .prepare("DELETE FROM stream_events WHERE created<?")
        .run(now - 15 * 60000);
    });
  }
  close(): void {
    this.db.close();
  }
}

export function queuedJob(input: {
  account: string;
  program: string;
  version: string;
  workflow?: string;
  function: string;
  args: JsonValue;
  depth?: number;
  id?: string;
  parent?: string;
  onComplete?: string;
  subscription?: string;
}): Job {
  const id = input.id ?? randomUUID();
  // Optional job fields are absent, never `undefined`, so rows decode strictly.
  const defined = Object.fromEntries(
    Object.entries(input).filter(([, value]) => value !== undefined),
  ) as typeof input;
  return {
    ...defined,
    id,
    workflow: input.workflow ?? id,
    depth: input.depth ?? 0,
    status: "queued",
    createdAt: Date.now(),
    availableAt: Date.now(),
    attempt: 0,
    logs: [],
    usage: {
      cpuMs: 0,
      wallMs: 0,
      readBytes: 0,
      outputBytes: 0,
      rpcCalls: 0,
      peakMemoryBytes: 0,
      querySteps: 0,
    },
  };
}

/** The process-wide store, opened for the lifetime of the layer. */
export class StoreService extends Context.Service<StoreService, Store>()(
  "functions-runtime/Store",
) {
  static readonly layer = (path: string) =>
    Layer.effect(
      StoreService,
      Effect.acquireRelease(
        Effect.try({
          try: () => new Store(path),
          catch: (error) =>
            new StoreError({ what: "database", message: String(error) }),
        }),
        (store) => Effect.sync(() => store.close()),
      ),
    );
}

/** The refusals synchronous store/engine code is allowed to throw. */
export type Refusal = ExecutionFailure | StoreError | InvalidRequest;

/**
 * The sync/Effect boundary: runs synchronous store/engine code as one
 * uninterrupted step. Typed refusals land in the error channel; anything else
 * (SQLite errors, bugs) is a defect. Effect code should not call this inline:
 * define an Effect method once with {@link step} (see `Engine.fx`).
 */
export const attempt = <A>(run: () => A): Effect.Effect<A, Refusal> =>
  Effect.suspend(() => {
    try {
      return Effect.succeed(run());
    } catch (error) {
      return error instanceof ExecutionFailure ||
        error instanceof StoreError ||
        error instanceof InvalidRequest
        ? Effect.fail(error)
        : Effect.die(error);
    }
  });

/**
 * Defines an Effect-returning method over a synchronous one. The body stays
 * synchronous, so a transaction inside it can never span an await; the error
 * channel is fixed to {@link Refusal} at the definition, not at each call.
 */
export const step =
  <Args extends unknown[], A>(run: (...args: Args) => A) =>
  (...args: Args): Effect.Effect<A, Refusal> =>
    attempt(() => run(...args));
