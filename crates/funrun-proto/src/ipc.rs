//! Orchestrator ↔ account sandbox, over a Unix socket. Each frame is a
//! little-endian `u32` length followed by that many bytes of JSON of
//! [`ToSandbox`] or [`FromSandbox`].
//!
//! History reads never cross this socket: the sandbox serves them in-process
//! through [`crate::columns::HistoryReader`]. Everything with durable effects
//! (state, jobs, subscriptions, emits) does, so the orchestrator stays the only
//! writer of its database.
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::limits::ExecLimits;

pub type ExecId = String;
pub type CallId = u64;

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
    /// Compile once per sandbox; later runs only name the hash.
    Load {
        code_hash: String,
        code: String,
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
    Ready {
        pid: u32,
    },
    Loaded {
        code_hash: String,
        result: Result<(), Failure>,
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
    JobStart {
        function: String,
        args: Value,
        on_complete: Option<String>,
    },
    /// Resolves when every listed job is final, or at `timeout_ms`.
    JobWait {
        ids: Vec<String>,
        timeout_ms: Option<u64>,
    },
    JobResult {
        id: String,
    },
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
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpError {
    pub code: String,
    pub message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FailureKind {
    /// Thrown by guest code, or invalid program.
    User,
    /// A limit of [`ExecLimits`] was reached: never retried.
    Limit,
    /// Our fault (crash, storage): retried.
    Infrastructure,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failure {
    pub kind: FailureKind,
    pub code: String,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Outcome {
    Ok(Value),
    /// `ctx.jobs.continue`: the orchestrator schedules the continuation.
    Continued {
        job: String,
    },
    Failed(Failure),
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Usage {
    pub cpu_ms: f64,
    pub wall_ms: f64,
    pub read_bytes: u64,
    pub read_calls: u64,
    pub host_ops: u64,
    pub peak_heap_bytes: u64,
}
