//! Limits of funrun v2. Same numbers as the v1 runtime
//! (`functions-runtime/src/protocol.ts`, deleted at cutover) except where `docs/FUNRUN_V2.md`
//! records a decision: state (32 MiB) and parallel executions (8 per account).
use serde::{Deserialize, Serialize};

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;

/// Per execution, enforced by the sandbox.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExecLimits {
    /// CPU time of the isolate thread (not instructions), history reads
    /// excluded: they count in `read_ms`.
    pub cpu_ms: u64,
    /// Wall-clock time, waits (`ctx.jobs.wait`, host operations, timers)
    /// included and time spent waiting for history reads excluded, up to
    /// `read_wait_ms`.
    pub wall_ms: u64,
    pub heap_bytes: u64,
    /// JSON arguments of a direct call or a job (`ctx.jobs.start`, launches).
    pub input_bytes: u64,
    /// JSON arguments of an event delivery (live or replay, `kind:
    /// "events"`): a batch of 32 real trade events is ~60 KiB (~1.9 KB each).
    /// A replay with a larger `batchSize` multiplies it.
    #[serde(default = "default_event_input_bytes")]
    pub event_input_bytes: u64,
    pub output_bytes: u64,
    pub read_bytes: u64,
    pub host_ops: u64,
    /// CPU time of the isolate thread spent serving history reads
    /// (`HistoryReader` calls: block decompression, filtering).
    #[serde(default = "default_read_ms")]
    pub read_ms: u64,
    /// User storage bytes read plus written by one execution (enforced by
    /// the orchestrator, which serves storage).
    #[serde(default = "default_storage_bytes")]
    pub storage_bytes: u64,
    /// Server CPU time (every thread) of the `ctx.compute` calls of one
    /// execution: the history reading done for the guest, not its own
    /// computation (not in `cpu_ms` nor `read_ms`). The sandbox uses at
    /// most this and what the orchestrator grants at the first call
    /// (`ipc::HostOp::ComputeAllowance`: what is left of the account's daily
    /// budget, less what its other executions hold).
    #[serde(default = "default_compute_ms")]
    pub compute_ms: u64,
    /// Trades the `ctx.compute` calls of one execution read, every pass.
    #[serde(default = "default_compute_trades")]
    pub compute_trades: u64,
    /// Wall time spent waiting for history reads (`HistoryReader` calls:
    /// `ctx.data.*`, totals, info, volume search) given back to `wall_ms`,
    /// at most: an execution never runs longer than `wall_ms +
    /// read_wait_ms` (plus the forced-GC extension of the sandbox, under
    /// the orchestrator's kill grace). 0: reads count in `wall_ms`.
    #[serde(default = "default_read_wait_ms")]
    pub read_wait_ms: u64,
    /// Of one history read call, at most this much wall time is given back
    /// (the rest counts in `wall_ms`): a read that hangs is stopped by the
    /// wall limit long before `read_wait_ms` is used up.
    #[serde(default = "default_read_call_wait_ms")]
    pub read_call_wait_ms: u64,
}

fn default_compute_ms() -> u64 {
    ExecLimits::default().compute_ms
}
fn default_compute_trades() -> u64 {
    ExecLimits::default().compute_trades
}

/// Default of [`ExecLimits::read_call_wait_ms`]: two minutes, well above a
/// cold read of the largest wallet under load.
pub const READ_CALL_WAIT_MS: u64 = 120_000;

fn default_read_call_wait_ms() -> u64 {
    READ_CALL_WAIT_MS
}

/// Default of [`ExecLimits::read_wait_ms`]: with the 60 s wall limit, an
/// execution lasts 15 minutes at most.
pub const READ_WAIT_MS: u64 = 14 * 60_000;

fn default_read_wait_ms() -> u64 {
    ExecLimits::default().read_wait_ms
}

fn default_storage_bytes() -> u64 {
    ExecLimits::default().storage_bytes
}

fn default_event_input_bytes() -> u64 {
    ExecLimits::default().event_input_bytes
}

fn default_read_ms() -> u64 {
    ExecLimits::default().read_ms
}

fn default_workflow_read_ms() -> u64 {
    AccountLimits::default().workflow_read_ms
}

impl Default for ExecLimits {
    fn default() -> Self {
        Self {
            cpu_ms: 10_000,
            wall_ms: 60_000,
            heap_bytes: 256 * MIB,
            input_bytes: 32 * KIB,
            event_input_bytes: 128 * KIB,
            output_bytes: 64 * KIB,
            read_bytes: 256 * MIB,
            host_ops: 10_000,
            read_ms: 30_000,
            storage_bytes: 1024 * MIB,
            // 5 minutes of server time: 30 days of every token in one call
            // takes about 1.5 minutes with pre-decoded columns.
            compute_ms: 300_000,
            compute_trades: 4_000_000_000,
            read_wait_ms: READ_WAIT_MS,
            read_call_wait_ms: READ_CALL_WAIT_MS,
        }
    }
}

/// Per account and per workflow, enforced by the orchestrator.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AccountLimits {
    /// Executions running at once for one account (grids of jobs).
    pub parallel_executions: u32,
    pub queued_executions: u32,
    pub max_children: u32,
    pub max_depth: u32,
    pub state_bytes_per_program: u64,
    pub state_value_bytes: u64,
    pub max_programs: u32,
    pub stored_code_bytes: u64,
    pub bundle_bytes: u64,
    pub max_subscriptions: u32,
    pub max_price_subscriptions: u32,
    pub workflow_cpu_ms: u64,
    pub workflow_read_bytes: u64,
    /// History read time (`ExecLimits::read_ms`) of all the attempts of one
    /// workflow.
    #[serde(default = "default_workflow_read_ms")]
    pub workflow_read_ms: u64,
    pub workflow_attempts: u32,
    pub result_ttl_ms: u64,
    pub retry_attempts: u32,
    pub retry_backoff_ms: u64,
    /// Resident memory of one account sandbox process.
    pub sandbox_rss_bytes: u64,
    /// Server CPU time of the `ctx.compute` calls of one account per UTC
    /// day (every execution): at its first `ctx.compute` call, an attempt
    /// reserves the smaller of `ExecLimits::compute_ms` and what is left of
    /// it (less what the account's other executions hold). 0 (the
    /// default): no daily cap, only `ExecLimits::compute_ms` per execution.
    #[serde(default = "default_compute_daily_ms")]
    pub compute_daily_ms: u64,
}

fn default_compute_daily_ms() -> u64 {
    AccountLimits::default().compute_daily_ms
}

impl Default for AccountLimits {
    fn default() -> Self {
        Self {
            parallel_executions: 8,
            queued_executions: 1000,
            max_children: 32,
            max_depth: 16,
            state_bytes_per_program: 32 * MIB,
            state_value_bytes: MIB,
            max_programs: 32,
            stored_code_bytes: 32 * MIB,
            bundle_bytes: MIB,
            max_subscriptions: 64,
            max_price_subscriptions: 8,
            workflow_cpu_ms: 60_000,
            workflow_read_bytes: 1024 * MIB,
            workflow_read_ms: 180_000,
            workflow_attempts: 256,
            result_ttl_ms: 15 * 60_000,
            retry_attempts: 3,
            retry_backoff_ms: 250,
            sandbox_rss_bytes: 2048 * MIB,
            // One hour of server time a day: about 40 calls over 30 days of
            // every token with pre-decoded columns.
            compute_daily_ms: 0,
        }
    }
}

impl AccountLimits {
    /// Executions of one account blocked in `ctx.jobs.wait` at once: one
    /// worker always stays free to run the jobs they wait for (a grid of
    /// waiters could otherwise hold every slot and never finish).
    pub fn max_job_waits(&self) -> u32 {
        self.parallel_executions.saturating_sub(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_slot_stays_free_for_waited_jobs() {
        assert_eq!(AccountLimits::default().max_job_waits(), 7);
        let one = AccountLimits {
            parallel_executions: 1,
            ..AccountLimits::default()
        };
        assert_eq!(one.max_job_waits(), 0);
    }
}
