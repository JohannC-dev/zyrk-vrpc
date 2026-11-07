import { Effect } from "effect";
import { bytes, fault, type Limits, type Rpc } from "./protocol.js";
import type { Job, Store } from "./store.js";
import type { Upstream } from "./upstream.js";

/** The counters of an attempt's usage that a read advances. */
export interface ReadUsage {
  readBytes: number;
}

/**
 * The per-workflow budget: one place that reads the workflow's usage, compares
 * it to the limits and charges against it. Every method is a transaction body.
 */
export class WorkflowBudget {
  constructor(
    readonly store: Store,
    readonly options: Limits,
    private readonly job: Job,
  ) {}

  /** Throws unless the workflow may start another attempt; charges it and reserves CPU, returning the reserve. */
  static admit(store: Store, options: Limits, job: Job): number {
    const prior = store.workflowUsage(job.workflow);
    if (
      prior.attempts >= options.maxWorkflowAttempts ||
      prior.reads >= options.maxWorkflowReadBytes ||
      prior.cpu >= options.maxWorkflowCpuMs
    )
      throw fault("limit", "workflow_budget_exhausted");
    const cpu = Math.min(options.cpuMs, options.maxWorkflowCpuMs - prior.cpu);
    store.chargeWorkflow(job, { attempts: 1, cpu });
    return cpu;
  }

  /** Throws unless the workflow may start another read. */
  admitRead(): void {
    const { store, options, job } = this;
    if (store.workflowUsage(job.workflow).reads >= options.maxWorkflowReadBytes)
      throw fault("limit", "workflow_read_limit");
  }

  /** Charges a finished read; true if the workflow is over its read limit. */
  chargeRead(size: number): boolean {
    const { store, options, job } = this;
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

/** Runs one upstream query, charging its bytes against the attempt and workflow. */
export const meteredRead = Effect.fnUntraced(function* (
  budget: WorkflowBudget,
  upstream: Upstream,
  usage: ReadUsage,
  query: Extract<Rpc, { op: "data" }>["query"],
) {
  const { store, options } = budget;
  yield* store.atomically(() => budget.admitRead());
  const result = yield* upstream.query(query);
  const size = bytes(result);
  usage.readBytes += size;
  const workflowOver = yield* store.atomically(() => budget.chargeRead(size));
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
