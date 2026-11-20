//! Stable failure codes of the sandbox and their [`FailureKind`].
//!
//! Codes are part of the public API: guest code reads them on caught errors
//! (`e.code`) and the orchestrator stores them on failed executions.
use funrun_proto::ipc::{Failure, FailureKind};

/// The thread spent more than `ExecLimits::cpu_ms` of CPU time, history
/// reads excluded.
pub const CPU_LIMIT: &str = "cpu_limit";
/// The execution ran longer than `ExecLimits::wall_ms`.
pub const WALL_LIMIT: &str = "wall_limit";
/// The V8 heap reached `ExecLimits::heap_bytes` (not retried: the same
/// execution would reach it again).
pub const MEMORY_LIMIT: &str = "memory_limit";
/// The executions of the account together nearly filled the memory of
/// their sandbox and this one held the most (`crate::headroom`): stopped
/// so the others go on. Retried once by the orchestrator (the account may
/// be calmer then).
pub const ACCOUNT_MEMORY_LIMIT: &str = "account_memory_limit";
/// The call stack overflowed (uncaught `RangeError`).
pub const STACK_LIMIT: &str = "stack_limit";
/// `args` were larger than `ExecLimits::input_bytes`.
pub const INPUT_LIMIT: &str = "input_limit";
/// The JSON result was larger than `ExecLimits::output_bytes`.
pub const OUTPUT_LIMIT: &str = "output_limit";
/// History reads went over `ExecLimits::read_bytes`. Catchable.
pub const READ_LIMIT: &str = "read_limit";
/// History reads spent more than `ExecLimits::read_ms` of CPU time.
pub const READ_TIME_LIMIT: &str = "read_time_limit";
/// More host operations than `ExecLimits::host_ops`. Catchable.
pub const OP_LIMIT: &str = "op_limit";
/// The orchestrator cancelled the execution.
pub const CANCELLED: &str = "cancelled";
/// A bundle without `__zyrkSdk === "0.2"` (a v1 bundle): rebuild with SDK 0.2.
pub const SDK_VERSION_UNSUPPORTED: &str = "sdk_version_unsupported";
/// A `volumeSearch`/`tokenTotals` request needed too much work. Catchable.
pub const QUERY_WORK_LIMIT: &str = "query_work_limit";
/// `ctx.compute` limits (`funrun_proto::compute::codes`). Catchable.
pub const COMPUTE_LIMIT: &str = "compute_limit";
pub const COMPUTE_RESULT_LIMIT: &str = "compute_result_limit";
pub const COMPUTE_MEMORY_LIMIT: &str = "compute_memory_limit";
pub const COMPUTE_OVERFLOW: &str = "compute_overflow";
/// A `ctx.compute` plan the reader refuses (the message names the field).
pub const INVALID_PLAN: &str = "invalid_plan";

/// Uncaught exception thrown by guest code.
pub const PROGRAM_ERROR: &str = "program_error";
/// The bundle does not compile or does not define `defineProgram({ functions })`.
pub const INVALID_PROGRAM: &str = "invalid_program";
pub const UNKNOWN_FUNCTION: &str = "unknown_function";
/// Bad argument to a context method (wrong type, payload too large…). Catchable.
pub const INVALID_ARGUMENT: &str = "invalid_argument";
/// `ctx.invoke` nested deeper than [`crate::worker::MAX_INVOKE_DEPTH`].
pub const INVOCATION_DEPTH: &str = "invocation_depth";
/// The function returned while context operations were still pending.
pub const UNAWAITED_OPERATION: &str = "unawaited_operation";
/// The function awaits a promise nothing can settle (no pending operation).
pub const PROGRAM_STALLED: &str = "program_stalled";
/// The result cannot be serialized to JSON (BigInt, cycle…).
pub const INVALID_RESULT: &str = "invalid_result";

/// `Run` named a bundle this sandbox has not loaded.
pub const UNKNOWN_BUNDLE: &str = "unknown_bundle";
/// The sandbox is stopping (`Shutdown` or lost orchestrator).
pub const SANDBOX_SHUTDOWN: &str = "sandbox_shutdown";
/// An execution with the same id is already queued or running.
pub const DUPLICATE_EXECUTION: &str = "duplicate_execution";
/// Internal error of the sandbox (V8 refused to create a context…).
pub const SANDBOX_ERROR: &str = "sandbox_error";
/// Out of CPU or wall time in V8's efficiency mode (`crate::tiering`): the
/// function runs in normal mode from then on, and this failure is retried.
pub const SAFE_MODE_LIMIT: &str = "safe_mode_limit";

/// History read errors (`funrun_proto::columns::ReadError::code`).
pub const INVALID_WINDOW: &str = "invalid_window";
pub const PARTIAL_COVERAGE: &str = "partial_coverage";
pub const HISTORY_PREPARING: &str = "history_preparing";
pub const STORAGE_BUSY: &str = "storage_busy";
pub const HISTORY_UNAVAILABLE: &str = "history_unavailable";

/// Kind of an execution that ends on an uncaught SDK error with this code.
/// SDK errors are tagged by the sandbox: guest code cannot forge them.
pub fn kind_of_sdk_code(code: &str) -> FailureKind {
    match code {
        READ_LIMIT | READ_TIME_LIMIT | OP_LIMIT | MEMORY_LIMIT | ACCOUNT_MEMORY_LIMIT
        | CPU_LIMIT | WALL_LIMIT | OUTPUT_LIMIT | INPUT_LIMIT | STACK_LIMIT | QUERY_WORK_LIMIT
        | COMPUTE_LIMIT | COMPUTE_RESULT_LIMIT | COMPUTE_MEMORY_LIMIT | COMPUTE_OVERFLOW => {
            FailureKind::Limit
        }
        CANCELLED => FailureKind::Cancelled,
        HISTORY_PREPARING | STORAGE_BUSY | HISTORY_UNAVAILABLE | SANDBOX_ERROR => {
            FailureKind::Infrastructure
        }
        // invalid_window, partial_coverage, invalid_argument, unknown_function,
        // the parameter errors of volumeSearch. Errors of ops carry their own
        // kind (`OpError::kind`).
        _ => FailureKind::User,
    }
}

/// Failure messages are shown to users; keep them bounded.
pub const MAX_MESSAGE_BYTES: usize = 2048;

pub fn failure(kind: FailureKind, code: &str, message: impl Into<String>) -> Failure {
    let mut message = message.into();
    if message.len() > MAX_MESSAGE_BYTES {
        let mut end = MAX_MESSAGE_BYTES;
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
    }
    Failure {
        kind,
        code: code.to_string(),
        message,
    }
}

pub fn limit(code: &str, message: impl Into<String>) -> Failure {
    failure(FailureKind::Limit, code, message)
}

pub fn user(code: &str, message: impl Into<String>) -> Failure {
    failure(FailureKind::User, code, message)
}

pub fn cancelled(message: impl Into<String>) -> Failure {
    failure(FailureKind::Cancelled, CANCELLED, message)
}

pub fn infrastructure(code: &str, message: impl Into<String>) -> Failure {
    failure(FailureKind::Infrastructure, code, message)
}
