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
    Run(Box<RunRequest>),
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
    /// While a `ctx.compute` call runs, about every second: what the
    /// execution's calls used so far (server time of every thread, trades),
    /// charged to the account's daily budget even when the process dies
    /// before `Done`. Untrusted, clamped like [`Usage`].
    Progress {
        exec: ExecId,
        compute_ms: f64,
        compute_trades: u64,
    },
    /// Wall time `exec` has spent waiting for history reads so far, in
    /// total, at most `ExecLimits::read_wait_ms`. The sandbox pushes its
    /// wall deadline back by a read wait only once it has sent it, so the
    /// orchestrator, which pushes its own deadline back by the largest value
    /// received, never stops an execution the sandbox still lets run. Sent
    /// in steps (`funrun_sandbox::watchdog::READ_WAIT_STEP`), possibly once
    /// more after `Done` (ignored). `attempt` is the one of the `Run`
    /// (`ExecutionMeta::attempt`): a late report never applies to the next
    /// attempt of the same execution. `None` (older sandboxes): any.
    ReadWait {
        exec: ExecId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attempt: Option<u32>,
        wait_ms: u64,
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
    /// `ctx.subscriptions.replay`: starts a history replay of this program
    /// (same body as `POST /v1/programs/{p}/replay`), answered with its record.
    Replay {
        request: Value,
    },
    Log {
        value: Value,
    },
    Emit {
        value: Value,
    },
    /// User storage (`ctx.storage.short` / `ctx.storage.long`), served by
    /// the orchestrator for the sandbox's account only, shaped like Lakebed's
    /// `StorageProvider`. Binary data is [`crate::b64`] in `data` fields, at
    /// most [`STORAGE_CHUNK_BYTES`] decoded bytes per op. See
    /// `docs/FUNRUN_V2.md`, section User storage.
    ///
    /// Answered with `null` (absent or expired) or the head
    /// (`{key, size, contentType, metadata, lastModified, writtenAt,
    /// expiresAt, etag}`) plus `offset` and `data`: `length` bytes (default
    /// and maximum [`STORAGE_CHUNK_BYTES`]) from `offset`. Reads never extend
    /// the expiry.
    StorageGet {
        area: StorageArea,
        key: String,
        #[serde(default)]
        offset: u64,
        #[serde(default)]
        length: Option<u64>,
    },
    /// The head, or `null`.
    StorageHead {
        area: StorageArea,
        key: String,
    },
    /// Writes a whole object of at most [`STORAGE_CHUNK_BYTES`]; answered
    /// with its head.
    StoragePut {
        area: StorageArea,
        key: String,
        data: String,
        #[serde(default)]
        options: StoragePutOptions,
    },
    /// Larger objects: start an upload (answered with its id), send chunks
    /// in order, then commit (answered with the head). Nothing is visible
    /// before the commit; an upload not committed when the execution ends is
    /// cancelled.
    StorageUploadStart {
        area: StorageArea,
        key: String,
        #[serde(default)]
        options: StoragePutOptions,
    },
    StorageUploadChunk {
        upload: String,
        data: String,
    },
    StorageUploadCommit {
        upload: String,
    },
    StorageUploadAbort {
        upload: String,
    },
    /// Idempotent; answered with `null`. With `if_match`, only if the
    /// object still has that etag (`precondition_failed` otherwise).
    StorageDelete {
        area: StorageArea,
        key: String,
        #[serde(default)]
        if_match: Option<String>,
    },

    /// Answered with `{objects: [{key, size, contentType, lastModified,
    /// expiresAt}], cursor}` in key order; pass `cursor` back as `after`
    /// (`null` at the end).
    StorageList {
        area: StorageArea,
        #[serde(default)]
        prefix: String,
        #[serde(default)]
        after: Option<String>,
        #[serde(default)]
        max_objects: Option<u32>,
    },
    /// Answered with the ledger usage of the area (`usedBytes`,
    /// `reservedBytes`, `uncertainBytes`, `committedBytes`, `deletingBytes`,
    /// `reservations`) and its limits.
    StorageUsage {
        area: StorageArea,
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
    /// Sent by the sandbox itself (never by guest code) before the first
    /// `ctx.compute` call of an execution: the orchestrator reserves then,
    /// not at the start, at most `ExecLimits::compute_ms` of what is left of
    /// the account's daily `ctx.compute` budget, held until the execution
    /// ends. Answered with a [`ComputeGrant`]; asked again, the same grant.
    /// Not counted as a context operation.
    ComputeAllowance,
}

/// The answer to [`HostOp::ComputeAllowance`]: `ms` of server time this
/// execution may use, or (`ms` 0) why none is left.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ComputeGrant {
    pub ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<ComputeRefused>,
}

/// Why no `ctx.compute` time is left: thrown to the guest as is.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ComputeRefused {
    pub code: String,
    pub message: String,
    #[serde(default)]
    pub retry_after_ms: Option<u64>,
}

/// Lakebed's `StoragePutOptions`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoragePutOptions {
    #[serde(default)]
    pub content_type: Option<String>,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
    #[serde(default)]
    pub if_absent: bool,
    /// Write only if the object still has this etag (`precondition_failed`).
    #[serde(default)]
    pub if_match: Option<String>,
}

/// The two storage areas of an account (quotas and lifetimes are the
/// orchestrator's options).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StorageArea {
    /// 1 GiB by default, each item expires 24 h after its last write.
    Short,
    /// 500 MiB by default, each item expires 7 days after its last write.
    Long,
    /// 50 MiB by default, never expires.
    Durable,
}

impl StorageArea {
    pub fn as_str(self) -> &'static str {
        match self {
            StorageArea::Short => "short",
            StorageArea::Long => "long",
            StorageArea::Durable => "durable",
        }
    }
}

/// Decoded bytes carried by one storage op (one read or written chunk):
/// 4 MiB, about 5.4 MiB of base64, far under [`MAX_FRAME_BYTES`].
pub const STORAGE_CHUNK_BYTES: u64 = 4 * 1024 * 1024;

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
    /// Server CPU time of the `ctx.compute` calls (every thread).
    #[serde(default)]
    pub compute_ms: f64,
    #[serde(default)]
    pub compute_calls: u64,
    /// Trades read by the `ctx.compute` calls.
    #[serde(default)]
    pub compute_trades: u64,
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
