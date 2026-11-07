import { Effect, Option, Schema } from "effect";
import type { Job } from "@johannc-dev/zyrk/contracts";
import { bytes, fault, type Limits, type Rpc } from "./protocol.js";
import type { Store } from "./store.js";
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

/** Runs one upstream query, charging its steps and bytes against the attempt and workflow. */
export const meteredRead = Effect.fnUntraced(function* (
  engine: ReadContext,
  job: Job,
  usage: ReadUsage,
  query: Extract<Rpc, { op: "data" }>["query"],
) {
  const { store, options } = engine;
  const reservedSteps = options.reservedQuerySteps;
  yield* store.atomically(() => {
    if (
      store.workflowUsage(job.workflow).querySteps + reservedSteps >
      options.maxWorkflowQuerySteps
    )
      throw fault("limit", "workflow_query_work_limit");
    store.chargeWorkflow(job, { querySteps: reservedSteps });
  });
  usage.querySteps += reservedSteps;
  const result = yield* engine.upstream.query(query);
  const cost = decodeQueryCost(result);
  const size = bytes(result);
  const steps = Option.isSome(cost)
    ? cost.value.queryCost.sqliteSteps - reservedSteps
    : 0;
  usage.querySteps += steps;
  usage.readBytes += size;
  const workflowReads = yield* store.atomically(() => {
    if (Option.isSome(cost)) store.chargeWorkflow(job, { querySteps: steps });
    store.chargeWorkflow(job, { reads: size });
    return store.workflowUsage(job.workflow).reads;
  });
  if (size > options.maxPageBytes)
    return yield* fault(
      "limit",
      "page_memory_limit",
      "Reduce the page limit and stream the history instead of collecting it",
    );
  if (
    usage.readBytes > options.maxReadBytes ||
    workflowReads > options.maxWorkflowReadBytes
  )
    return yield* fault("limit", "read_limit");
  return result;
});
