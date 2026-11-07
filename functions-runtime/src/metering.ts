import { Effect, Option, Schema } from "effect";
import { bytes, fault, type Limits, type Rpc } from "./protocol.js";
import type { Job, Store } from "./store.js";
import type { Upstream } from "./upstream.js";

const decodeQueryCost = Schema.decodeUnknownOption(
  Schema.Struct({
    queryCost: Schema.Struct({
      sqliteSteps: Schema.Number.check(
        Schema.isInt(),
        Schema.isGreaterThanOrEqualTo(0),
      ),
    }),
  }),
);

/** What a metered read needs from the engine. */
export interface ReadContext {
  readonly store: Store;
  readonly upstream: Upstream;
  readonly options: Limits;
}

/** The counters of an attempt's usage that a read advances. */
export interface ReadUsage {
  querySteps: number;
  readBytes: number;
}

/**
 * The per-workflow budget: one place that reads the workflow's usage, compares
 * it to the limits and charges against it. Every method is a transaction body.
 */
export class WorkflowBudget {
  constructor(
    private readonly store: Store,
    private readonly options: Limits,
    private readonly job: Job,
  ) {}

  /** Throws unless the workflow may start another attempt; charges it and reserves CPU, returning the reserve. */
  admit(): number {
    const { store, options, job } = this;
    const prior = store.workflowUsage(job.workflow);
    if (
      prior.attempts >= options.maxWorkflowAttempts ||
      prior.reads >= options.maxWorkflowReadBytes ||
      prior.querySteps >= options.maxWorkflowQuerySteps ||
      prior.cpu >= options.maxWorkflowCpuMs
    )
      throw fault("limit", "workflow_budget_exhausted");
    const cpu = Math.min(options.cpuMs, options.maxWorkflowCpuMs - prior.cpu);
    store.chargeWorkflow(job, { attempts: 1, cpu });
    return cpu;
  }

  /** Throws unless the workflow may start another read. */
  checkRead(): void {
    if (
      this.store.workflowUsage(this.job.workflow).reads >=
      this.options.maxWorkflowReadBytes
    )
      throw fault("limit", "workflow_read_limit");
  }

  /** Throws unless `steps` more query steps fit; charges them. */
  reserveQuerySteps(steps: number): void {
    const { store, options, job } = this;
    if (
      store.workflowUsage(job.workflow).querySteps + steps >
      options.maxWorkflowQuerySteps
    )
      throw fault("limit", "workflow_query_work_limit");
    store.chargeWorkflow(job, { querySteps: steps });
  }

  /** Charges a finished read (and the query steps beyond the reservation); true if the workflow is over its read limit. */
  chargeRead(size: number, extraSteps?: number): boolean {
    const { store, options, job } = this;
    if (extraSteps !== undefined)
      store.chargeWorkflow(job, { querySteps: extraSteps });
    store.chargeWorkflow(job, { reads: size });
    return (
      store.workflowUsage(job.workflow).reads > options.maxWorkflowReadBytes
    );
  }

  /** Charges output bytes, which stay recorded when over the limit; true if the workflow is over it. */
  chargeOutput(size: number): boolean {
    const { store, options, job } = this;
    store.chargeWorkflow(job, { outputs: size });
    return store.workflowUsage(job.workflow).outputs > options.outputBytes;
  }

  /** Settles a CPU reservation against what the attempt reported (a negative charge refunds). */
  settleCpu(reserved: number, reported: number): void {
    this.store.chargeWorkflow(this.job, { cpu: reported - reserved });
  }
}

/** Runs one upstream query, charging its steps and bytes against the attempt and workflow. */
export const meteredRead = Effect.fnUntraced(function* (
  context: ReadContext,
  job: Job,
  usage: ReadUsage,
  query: Extract<Rpc, { op: "data" }>["query"],
) {
  const { store, options } = context;
  const budget = new WorkflowBudget(store, options, job);
  const reservedSteps = options.reservedQuerySteps;
  yield* store.atomically(() => budget.reserveQuerySteps(reservedSteps));
  usage.querySteps += reservedSteps;
  const result = yield* context.upstream.query(query);
  const cost = decodeQueryCost(result);
  const size = bytes(result);
  const steps = Option.isSome(cost)
    ? cost.value.queryCost.sqliteSteps - reservedSteps
    : 0;
  usage.querySteps += steps;
  usage.readBytes += size;
  const workflowOver = yield* store.atomically(() =>
    budget.chargeRead(size, Option.isSome(cost) ? steps : undefined),
  );
  if (size > options.maxPageBytes)
    return yield* fault(
      "limit",
      "page_memory_limit",
      "Reduce the page limit and stream the history instead of collecting it",
    );
  if (usage.readBytes > options.maxReadBytes || workflowOver)
    return yield* fault("limit", "read_limit");
  return result;
});
