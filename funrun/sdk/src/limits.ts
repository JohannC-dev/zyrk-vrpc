/**
 * Limits of hosted functions, mirrored from the server defaults. The server is the
 * authority; these constants let tools and programs plan around them.
 *
 * No dependency: safe to import from guest code.
 */

const KIB = 1024;
const MIB = 1024 * KIB;

/** Per execution, enforced by the sandbox. */
export const execLimits = {
  /**
   * CPU time of the isolate thread (not instructions, not wall time), history
   * reads excluded: they count in `readMs`.
   */
  cpuMs: 10_000,
  /**
   * Wall time, waits (`ctx.jobs.wait`, host operations, timers) included.
   * Time spent waiting for history reads (`ctx.data.*`) does not count, up
   * to `readWaitMs`.
   */
  wallMs: 60_000,
  heapBytes: 256 * MIB,
  /** JSON arguments of a direct call or a job. */
  inputBytes: 32 * KIB,
  /**
   * JSON arguments of an event delivery (live or replay): 32 real trade events
   * are ~64 KB (~2 KB each). A replay `batchSize` multiplies it.
   */
  eventInputBytes: 128 * KIB,
  /** Result + logs + emits of one execution. */
  outputBytes: 64 * KIB,
  /** History bytes served to one execution (columns, totals, volume pages). */
  readBytes: 256 * MIB,
  /** Calls to `ctx.state`, `ctx.jobs`, `ctx.subscriptions`, `ctx.log`, `ctx.emit`. */
  hostOps: 10_000,
  /**
   * CPU time spent by the service serving history reads (`ctx.data.*`:
   * decompression, filtering) for one execution. Over it: `read_time_limit`.
   */
  readMs: 30_000,
  /** User storage bytes read plus written by one execution (`io_limit`). */
  storageBytes: 1024 * MIB,
  /**
   * History read wait not counted in `wallMs`, at most: an execution lasts
   * `wallMs + readWaitMs` (15 minutes) at most.
   */
  readWaitMs: 14 * 60_000,
  /**
   * Of one history read call, at most this much is given back to `wallMs`:
   * a read that hangs still ends at the wall limit.
   */
  readCallWaitMs: 120_000,
} as const;

/** User storage (`ctx.storage`), per account. Server defaults; operators may change them. */
export const storageLimits = {
  shortQuotaBytes: 1024 * MIB,
  shortTtlMs: 24 * 3_600_000,
  longQuotaBytes: 500 * MIB,
  longTtlMs: 7 * 24 * 3_600_000,
  /** Never expires. */
  durableQuotaBytes: 50 * MIB,
  /** Largest object (`too_large`). Reading one whole keeps it in memory (`heapBytes`). */
  maxObjectBytes: 64 * MIB,
  /** Bytes per host operation: larger values take several. */
  chunkBytes: 4 * MIB,
  maxKeyBytes: 512,
  maxMetadataEntries: 16,
  maxMetadataBytes: 4096,
  /** Items per `list` page. */
  maxList: 1000,
  /** `writer()`s open at once in one execution. */
  maxUploads: 4,
} as const;

/** Per account and per workflow, enforced by the orchestrator. */
export const accountLimits = {
  /** Executions of one account running at once (job grids). */
  parallelExecutions: 8,
  queuedExecutions: 1000,
  /** Jobs started by one execution. */
  maxChildren: 32,
  maxDepth: 16,
  stateBytesPerProgram: 32 * MIB,
  stateValueBytes: MIB,
  maxPrograms: 32,
  storedCodeBytes: 32 * MIB,
  bundleBytes: MIB,
  maxSubscriptions: 64,
  maxPriceSubscriptions: 8,
  workflowCpuMs: 60_000,
  workflowReadBytes: 1024 * MIB,
  /** History read time (`execLimits.readMs`) of a workflow, children included. */
  workflowReadMs: 180_000,
  workflowAttempts: 256,
  /** Results are kept this long, or until acknowledged. */
  resultTtlMs: 15 * 60_000,
  retryAttempts: 3,
  retryBackoffMs: 250,
} as const;

/** Bundle size accepted by `zyrk build` and by the server. */
export const MAX_BUNDLE_BYTES = accountLimits.bundleBytes;

/** Longest history window of one read (`[sinceMs, untilMs)`), as the HTTP API. */
export const MAX_WINDOW_MS = 31 * 24 * 3_600_000;

/** Subscription delivery: events per batch and replay cap. */
export const subscriptionLimits = {
  eventsPerDelivery: 32,
  maxReplayEvents: 1000,
} as const;
