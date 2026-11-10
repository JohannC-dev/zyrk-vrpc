//! Orchestrator ↔ account sandbox, over a Unix socket. Each frame is a
//! little-endian `u32` length followed by that many bytes of JSON of
//! [`ToSandbox`] or [`FromSandbox`], at most [`MAX_FRAME_BYTES`] either way.
//!
//! History reads never cross this socket: the sandbox serves them in-process
//! through [`crate::columns::HistoryReader`]. Everything with durable effects
//! (state, jobs, subscriptions, emits) does, so the orchestrator stays the only
//! writer of its database.
//!
//! # Launch convention
//!
//! 1. The orchestrator binds a Unix socket in a private directory and starts
//!    the sandbox binary with an **empty environment** plus [`env::SOCKET`]
//!    (the socket path) and the other variables of [`env`].
//! 2. The sandbox applies its OS isolation, connects, and sends
//!    [`FromSandbox::Ready`] as its **first frame**, within
//!    [`READY_TIMEOUT_MS`]. `Ready` carries the [`IsolationReport`] of what was
//!    actually applied; the orchestrator refuses a sandbox whose report is not
//!    [`IsolationReport::strict`] unless it runs with an explicit
//!    development option.
//! 3. Then the orchestrator sends `Load`, `Run`, `OpResult`, `Cancel`,
//!    `Unload` and finally `Shutdown`.
//!
//! The orchestrator treats every frame from a sandbox as untrusted: a sandbox
//! runs public code in V8, so it may be compromised. It checks sizes, ids,
//! names and numbers (see [`Usage`]) before using them.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::limits::ExecLimits;

pub type ExecId = String;
pub type CallId = u64;

/// Largest frame accepted in either direction, checked by both sides before
/// reading or writing the body. A migration carries the whole state of a
/// program (`AccountLimits::state_bytes_per_program`, 32 MiB) in its args and
/// its result; a bundle is at most 1 MiB.
pub const MAX_FRAME_BYTES: usize = 48 * 1024 * 1024;

/// Delay between the start of the sandbox process and its `Ready` frame.
pub const READY_TIMEOUT_MS: u64 = 10_000;

/// Environment of a sandbox process, set by the orchestrator.
pub mod env {
    /// Path of the Unix socket to connect to (required).
    pub const SOCKET: &str = "FUNRUN_SOCKET";
    /// Account served by this process (logs only).
    pub const ACCOUNT: &str = "FUNRUN_ACCOUNT";
    /// Worker threads (`AccountLimits::parallel_executions`).
    pub const PARALLEL: &str = "FUNRUN_PARALLEL";
    /// THP2 directory, read-only.
    pub const THP2_DIR: &str = "FUNRUN_THP2_DIR";
    /// Shared index of the open live hours, published by one
    /// `funrun-live-index` process (read-only for sandboxes). Unset: each
    /// sandbox indexes the live journals itself.
    pub const LIVE_INDEX_DIR: &str = "FUNRUN_LIVE_INDEX_DIR";
    /// Resident-memory cap of the process, in bytes (informative: the
    /// orchestrator enforces it).
    pub const RSS_BYTES: &str = "FUNRUN_RSS_BYTES";
}

/// The 4-byte header of a frame of `len` bytes, or `None` when `len` is over
/// [`MAX_FRAME_BYTES`].
pub fn frame_header(len: usize) -> Option<[u8; 4]> {
    (len <= MAX_FRAME_BYTES).then(|| (len as u32).to_le_bytes())
}

/// Length announced by a header, or `None` when it is over [`MAX_FRAME_BYTES`]
/// (the reader must then drop the connection without reading the body).
pub fn frame_length(header: [u8; 4]) -> Option<usize> {
    let len = u32::from_le_bytes(header) as usize;
    (len <= MAX_FRAME_BYTES).then_some(len)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExecutionMeta {
    pub id: ExecId,
    pub workflow: String,
    pub program: String,
    pub version: String,
    pub attempt: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunRequest {
    pub execution: ExecutionMeta,
    /// Hash of a bundle already sent with [`ToSandbox::Load`].
    pub code_hash: String,
    pub function: String,
    pub args: Value,
    pub limits: ExecLimits,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ToSandbox {
    /// Compile once per sandbox; later runs only name the hash. Answered by
    /// [`FromSandbox::Loaded`] with the bundle's manifest.
    Load {
        code_hash: String,
        code: String,
    },
    /// Forget a bundle (old version, failed deployment). Runs already started
    /// finish; later runs of this hash fail with `unknown_bundle`. No answer.
    Unload {
        code_hash: String,
    },
    Run(RunRequest),
    OpResult {
        exec: ExecId,
        call: CallId,
        result: Result<Value, OpError>,
    },
    Cancel {
        exec: ExecId,
    },
    Shutdown,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum FromSandbox {
    /// First frame of every sandbox.
    Ready {
        pid: u32,
        isolation: IsolationReport,
    },
    Loaded {
        code_hash: String,
        result: Result<Manifest, Failure>,
    },
    Op {
        exec: ExecId,
        call: CallId,
        op: HostOp,
    },
    Done {
        exec: ExecId,
        outcome: Outcome,
        usage: Usage,
    },
}

/// What the sandbox applied before running any guest code.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IsolationReport {
    /// A new network namespace (no interface but a down loopback).
    pub netns: bool,
    pub netns_error: Option<String>,
    /// Landlock status: `FullyEnforced`, `PartiallyEnforced`, `NotEnforced`,
    /// or empty when Landlock was not applied.
    pub landlock: String,
    /// The seccomp allow-list is installed on every thread.
    pub seccomp: bool,
    /// Real and effective ids of the process.
    pub uid: u32,
    pub gid: u32,
}

impl IsolationReport {
    /// What production requires: network namespace, Landlock fully enforced,
    /// seccomp, and not root. `Err` lists what is missing. Whether the uid is
    /// the account's own is the orchestrator's check (it chose it).
    pub fn strict(&self) -> Result<(), String> {
        let mut missing = Vec::new();
        if !self.netns {
            missing.push("network namespace");
        }
        if self.landlock != "FullyEnforced" {
            missing.push("landlock");
        }
        if !self.seccomp {
            missing.push("seccomp");
        }
        if self.uid == 0 || self.gid == 0 {
            missing.push("non-root user");
        }
        if missing.is_empty() {
            Ok(())
        } else {
            Err(missing.join(", "))
        }
    }
}

/// What a bundle declares, read by the sandbox at `Load` (top-level code
/// only, no host op). The orchestrator validates every field again.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    /// `__app.default.__zyrkSdk`: the sandbox refuses anything but
    /// [`SDK_VERSION`] with `sdk_version_unsupported` (program).
    pub sdk: String,
    pub functions: Vec<String>,
    #[serde(default)]
    pub state_version: u64,
    #[serde(default)]
    pub migration: Option<String>,
    /// Static subscriptions by name, as written in `defineProgram`.
    #[serde(default)]
    pub subscriptions: BTreeMap<String, Value>,
}

/// The only SDK version a sandbox accepts (`defineProgram` of
/// `@johannc-dev/zyrk` 0.2 marks `__app.default.__zyrkSdk`). v1 bundles have
/// no mark and are refused.
pub const SDK_VERSION: &str = "0.2";

/// Durable effects requested by guest code. `ctx.invoke` stays inside the
/// sandbox (same context, same budget) and has no op.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum HostOp {
    StateGet {
        key: String,
    },
    StateSet {
        key: String,
        value: Value,
    },
    StateDelete {
        key: String,
    },
    /// Answered with the child's id (a string).
    JobStart {
        function: String,
        args: Value,
        on_complete: Option<String>,
    },
    /// Answered with `Vec<JobRecord>` in the order of `ids` when every listed
    /// job is final, or at `timeout_ms` (default and maximum: the remaining
    /// wall time) with the current records. At most
    /// [`crate::limits::AccountLimits::max_job_waits`] executions of an
    /// account wait at once; beyond, the op fails with `job_wait_limit`.
    JobWait {
        ids: Vec<String>,
        timeout_ms: Option<u64>,
    },
    /// Answered with one [`JobRecord`].
    JobResult {
        id: String,
    },
    /// `ctx.jobs.continue`, the only way to continue: once answered (with the
    /// continuation's id), the execution ends as `continued` whatever value
    /// its function then returns.
    Continue {
        args: Value,
    },
    Subscribe {
        name: String,
        subscription: Value,
    },
    Unsubscribe {
        name: String,
    },
    Log {
        value: Value,
    },
    Emit {
        value: Value,
    },
    /// `ctx.webhook.send`: queued for delivery at once (not at commit),
    /// answered with `{ id, seq, dropped: false }`. With `drop_if_full`, a
    /// full queue answers `{ id: null, seq: null, dropped: true }` instead of
    /// failing with `webhook_queue_full`.
    WebhookSend {
        payload: Value,
        #[serde(default)]
        drop_if_full: bool,
    },
}

/// A failed op. Guest code receives it as an error with `code`; uncaught, it
/// fails the execution with this `kind` (a limit stays a limit, an outage
/// stays an outage and is retried).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpError {
    pub kind: FailureKind,
    pub code: String,
    pub message: String,
}

/// Why an execution failed, as the sandbox sees it. The orchestrator maps it
/// to the public kinds of HTTP and the SDK ([`ErrorKind`]) in one place.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FailureKind {
    /// Thrown by guest code, or invalid program.
    User,
    /// A limit of [`ExecLimits`] was reached: never retried.
    Limit,
    /// Our fault (crash, storage): retried.
    Infrastructure,
    /// The orchestrator sent [`ToSandbox::Cancel`]: never retried.
    Cancelled,
}

/// Public kind of a failure (HTTP bodies, SDK `JobFailure.kind`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ErrorKind {
    Program,
    Limit,
    Infrastructure,
    Permission,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failure {
    pub kind: FailureKind,
    pub code: String,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Outcome {
    /// The function's JSON result. Ignored when a `Continue` op was answered.
    Ok(Value),
    Failed(Failure),
}

/// Measured by the sandbox. **Not trusted**: the orchestrator clamps every
/// number to what is possible (CPU ≤ its own wall clock, reads ≤ the limit it
/// passed, finite and non-negative) before charging or recording it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Usage {
    pub cpu_ms: f64,
    pub wall_ms: f64,
    pub read_bytes: u64,
    pub read_calls: u64,
    pub host_ops: u64,
    pub peak_heap_bytes: u64,
    /// Bytes of the JSON result.
    pub output_bytes: u64,
    /// CPU time spent serving history reads (not in `cpu_ms`).
    #[serde(default)]
    pub read_ms: f64,
}

/// Where a job stands, as `ctx.jobs.wait` and `ctx.jobs.result` answer it
/// (SDK `JobResult`). Continuations are followed: `id` is the id that was
/// asked for, the rest is the last execution of its chain.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JobRecord {
    pub id: String,
    pub status: JobState,
    /// Only when `succeeded`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// Only when `failed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<JobError>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JobState {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    Expired,
    Acknowledged,
}

impl JobState {
    pub fn is_final(self) -> bool {
        !matches!(self, JobState::Queued | JobState::Running)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobError {
    pub kind: ErrorKind,
    pub code: String,
    pub message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_bounds() {
        assert_eq!(frame_header(3), Some([3, 0, 0, 0]));
        assert_eq!(frame_header(MAX_FRAME_BYTES + 1), None);
        assert_eq!(
            frame_length((MAX_FRAME_BYTES as u32).to_le_bytes()),
            Some(MAX_FRAME_BYTES)
        );
        assert_eq!(frame_length(u32::MAX.to_le_bytes()), None);
    }

    #[test]
    fn strict_isolation() {
        let mut r = IsolationReport {
            netns: true,
            netns_error: None,
            landlock: "FullyEnforced".into(),
            seccomp: true,
            uid: 10_001,
            gid: 10_001,
        };
        assert!(r.strict().is_ok());
        r.netns = false;
        r.uid = 0;
        assert_eq!(r.strict().unwrap_err(), "network namespace, non-root user");
    }

    #[test]
    fn job_record_shape() {
        let r = JobRecord {
            id: "a".into(),
            status: JobState::Failed,
            result: None,
            error: Some(JobError {
                kind: ErrorKind::Limit,
                code: "cpu_limit".into(),
                message: "m".into(),
            }),
        };
        assert_eq!(
            serde_json::to_value(&r).unwrap(),
            serde_json::json!({"id":"a","status":"failed","error":{"kind":"limit","code":"cpu_limit","message":"m"}})
        );
    }
}
