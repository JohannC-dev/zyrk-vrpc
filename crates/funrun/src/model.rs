//! Persisted and wire shapes: jobs (executions), manifests, subscriptions and
//! the orchestrator options. JSON field names match the v1 runtime so the
//! gateway and the SDK keep reading the same documents.
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use funrun_proto::limits::{AccountLimits, ExecLimits};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::error::{Failure, Fault, Kind, fault, fault_msg};

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Byte length of the JSON text of `value` (`Buffer.byteLength(JSON.stringify(v))`).
pub fn json_bytes(value: &Value) -> u64 {
    serde_json::to_string(value)
        .map(|s| s.len() as u64)
        .unwrap_or(u64::MAX)
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// Deterministic id for work derived from `parent` (`continue`, `child:…`).
pub fn derived_id(parent: &str, suffix: &str) -> String {
    sha256_hex(format!("{parent}:{suffix}").as_bytes())
}

/// Id of the completion work queued for `parent`.
pub fn completion_id(parent: &str) -> String {
    format!("{parent}:completion")
}

pub fn random_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// `^[A-Za-z][A-Za-z0-9_-]{0,63}$`: program, function, state key and subscription names.
pub fn is_name(text: &str) -> bool {
    let bytes = text.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && bytes[0].is_ascii_alphabetic()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-')
}

/// `^[A-Za-z0-9_-]{1,128}$`: the account header set by the gateway.
pub fn is_account(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 128
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// `^[A-Za-z0-9:-]{1,100}$`: execution ids in URLs and guest calls.
pub fn is_execution_id(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 100
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b':' || b == b'-')
}

/// Base58 Solana address, 32 to 44 characters.
pub fn is_address(text: &str) -> bool {
    (32..=44).contains(&text.len())
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'O' | b'I' | b'l'))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JobStatus {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    Expired,
    Acknowledged,
    Continued,
}

impl JobStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            JobStatus::Queued => "queued",
            JobStatus::Running => "running",
            JobStatus::Succeeded => "succeeded",
            JobStatus::Failed => "failed",
            JobStatus::Cancelled => "cancelled",
            JobStatus::Expired => "expired",
            JobStatus::Acknowledged => "acknowledged",
            JobStatus::Continued => "continued",
        }
    }
    pub fn is_active(self) -> bool {
        matches!(self, JobStatus::Queued | JobStatus::Running)
    }
    /// No further transition can bring a result (what `ctx.jobs.wait` waits for).
    pub fn is_final(self) -> bool {
        matches!(
            self,
            JobStatus::Succeeded
                | JobStatus::Failed
                | JobStatus::Cancelled
                | JobStatus::Expired
                | JobStatus::Acknowledged
        )
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Usage {
    pub cpu_ms: f64,
    pub wall_ms: f64,
    pub read_bytes: u64,
    pub output_bytes: u64,
    /// Host operations (SDK calls that cross the sandbox socket).
    pub rpc_calls: u64,
    /// Peak V8 heap of the execution's isolate.
    pub peak_memory_bytes: u64,
    /// New in SDK 0.2: hour batches read from history.
    #[serde(default)]
    pub read_calls: u64,
    /// CPU time spent serving history reads (not in `cpu_ms`).
    #[serde(default)]
    pub read_ms: f64,
    /// User storage (`ctx.storage`): bytes read and written, operations,
    /// and the orchestrator's time serving them. Measured by the
    /// orchestrator (trusted); absent from JSON while zero.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub storage_read_bytes: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub storage_write_bytes: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub storage_calls: u64,
    #[serde(default, skip_serializing_if = "is_zero_f")]
    pub storage_ms: f64,
    /// `ctx.compute`: server CPU time (every thread), calls, trades read.
    /// Reported by the sandbox, clamped (`attempt::clamp_usage`).
    #[serde(default, skip_serializing_if = "is_zero_f")]
    pub compute_ms: f64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub compute_calls: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub compute_trades: u64,
}

fn is_zero(v: &u64) -> bool {
    *v == 0
}

fn is_zero_f(v: &f64) -> bool {
    *v == 0.0
}

fn present<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

/// One execution. Status-specific fields are `None` outside their status
/// (see [`Job::normalize`]), exactly like the v1 `Job` union.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Job {
    pub id: String,
    pub account: String,
    pub program: String,
    pub version: String,
    pub workflow: String,
    pub function: String,
    pub args: Value,
    pub created_at: i64,
    pub attempt: u32,
    pub depth: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_complete: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription: Option<String>,
    /// The history replay this job belongs to (`crate::replay`): sandboxed
    /// state, emits kept apart from the account stream. Inherited by
    /// continuations, children and completions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay: Option<String>,
    /// A replay delivery `batchSize` times larger than live's (and its
    /// continuations): its argument, output and op limits are this many
    /// times `ExecLimits`' (`replay.rs`); 1 otherwise.
    #[serde(default = "one", skip_serializing_if = "is_one")]
    pub scale: u32,
    /// It already had its one retry that did not count as an attempt
    /// (`crate::error::kinds::SAFE_MODE_LIMIT`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub safe_retried: bool,
    pub usage: Usage,
    pub logs: Vec<Value>,
    pub status: JobStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_execution_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<Failure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
}

fn one() -> u32 {
    1
}

fn is_one(n: &u32) -> bool {
    *n == 1
}

/// What a new job is built from (`queuedJob` in v1).
#[derive(Clone, Debug, Default)]
pub struct NewJob {
    pub account: String,
    pub program: String,
    pub version: String,
    pub workflow: Option<String>,
    pub function: String,
    pub args: Value,
    pub depth: u32,
    pub id: Option<String>,
    pub parent: Option<String>,
    pub on_complete: Option<String>,
    pub subscription: Option<String>,
    pub replay: Option<String>,
}

impl Job {
    pub fn queued(input: NewJob, now: i64) -> Job {
        let id = input.id.unwrap_or_else(random_id);
        Job {
            workflow: input.workflow.unwrap_or_else(|| id.clone()),
            id,
            account: input.account,
            program: input.program,
            version: input.version,
            function: input.function,
            args: input.args,
            created_at: now,
            attempt: 0,
            depth: input.depth,
            on_complete: input.on_complete,
            parent: input.parent,
            subscription: input.subscription,
            replay: input.replay,
            scale: 1,
            safe_retried: false,
            usage: Usage::default(),
            logs: Vec::new(),
            status: JobStatus::Queued,
            available_at: Some(now),
            started_at: None,
            next_execution_id: None,
            result: None,
            error: None,
            ended_at: None,
            expires_at: None,
        }
    }

    /// Work derived from this job: same account, program, version and
    /// workflow, linked back to it.
    pub fn derived(&self, input: NewJob, now: i64) -> Job {
        Job::queued(
            NewJob {
                account: self.account.clone(),
                program: self.program.clone(),
                version: self.version.clone(),
                workflow: Some(self.workflow.clone()),
                parent: Some(self.id.clone()),
                replay: input.replay.or_else(|| self.replay.clone()),
                ..input
            },
            now,
        )
    }

    /// Drops the fields that do not belong to the current status.
    pub fn normalize(&mut self) {
        use JobStatus::*;
        let s = self.status;
        if s != Queued {
            self.available_at = None;
        }
        if s != Running {
            self.started_at = None;
        }
        if s != Continued {
            self.next_execution_id = None;
        }
        if s != Succeeded {
            self.result = None;
        }
        if s != Failed {
            self.error = None;
        }
        if matches!(s, Queued | Running) {
            self.ended_at = None;
        }
        if !matches!(s, Continued | Succeeded | Failed) {
            self.expires_at = None;
        }
    }

    /// The job as stored and returned by the API.
    /// The job as guest code sees it (`ctx.jobs.result/wait`), under the id
    /// that was asked for (`asked`, the head of a continuation chain).
    pub fn record(&self, asked: &str) -> funrun_proto::ipc::JobRecord {
        use funrun_proto::ipc::{JobError, JobRecord, JobState};
        let status = match self.status {
            JobStatus::Queued => JobState::Queued,
            JobStatus::Running => JobState::Running,
            JobStatus::Succeeded => JobState::Succeeded,
            JobStatus::Failed => JobState::Failed,
            JobStatus::Cancelled => JobState::Cancelled,
            JobStatus::Expired => JobState::Expired,
            JobStatus::Acknowledged => JobState::Acknowledged,
            // A continuation not visible yet: its chain is still going.
            JobStatus::Continued => JobState::Queued,
        };
        JobRecord {
            id: asked.to_string(),
            status,
            result: (status == JobState::Succeeded)
                .then(|| self.result.clone().unwrap_or(Value::Null)),
            error: (status == JobState::Failed).then(|| {
                let e = self.error.clone().unwrap_or_else(|| {
                    Failure::new(Kind::Infrastructure, "runtime_failure", "unknown failure")
                });
                JobError {
                    kind: e.kind,
                    code: e.code,
                    message: e.message,
                }
            }),
        }
    }

    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// The `summary` of v1 listings (no args, result or logs).
    pub fn summary(&self) -> Value {
        serde_json::json!({
            "id": self.id,
            "program": self.program,
            "version": self.version,
            "function": self.function,
            "status": self.status,
            "attempt": self.attempt,
            "createdAt": self.created_at,
            "usage": self.usage,
            "replay": self.replay,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PriceMode {
    Rise,
    Fall,
    Both,
}

/// A `priceVariation` factor in ten-thousandths (`2` is 20 000, `1.25` is
/// 12 500): exact, hashable, and integers keep their integer JSON, so stored
/// subscriptions and lease ids written before decimal factors are unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PriceFactor(pub u32);

impl PriceFactor {
    pub const SCALE: u32 = 10_000;
    /// 1.01 to 11, four decimals at most.
    pub const MIN: PriceFactor = PriceFactor(10_100);
    pub const MAX: PriceFactor = PriceFactor(110_000);

    pub const fn whole(factor: u32) -> PriceFactor {
        PriceFactor(factor * Self::SCALE)
    }

    /// Exact decimal text (`2`, `1.25`, `1.1112`); no sign, no exponent.
    pub fn parse(text: &str) -> Option<PriceFactor> {
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        if whole.is_empty() || whole.len() > 6 || text.ends_with('.') {
            return None;
        }
        let fraction = fraction.trim_end_matches('0');
        if fraction.len() > 4
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let mut units = whole.parse::<u32>().ok()? * Self::SCALE;
        let mut scale = Self::SCALE / 10;
        for b in fraction.bytes() {
            units += u32::from(b - b'0') * scale;
            scale /= 10;
        }
        Some(PriceFactor(units))
    }
}

impl Serialize for PriceFactor {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if self.0.is_multiple_of(Self::SCALE) {
            s.serialize_u32(self.0 / Self::SCALE)
        } else {
            s.serialize_f64(f64::from(self.0) / f64::from(Self::SCALE))
        }
    }
}

impl<'de> Deserialize<'de> for PriceFactor {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let number = serde_json::Number::deserialize(d)?;
        PriceFactor::parse(&number.to_string()).ok_or_else(|| {
            serde::de::Error::custom("trigger.factor: expected 1.01..11, at most 4 decimals")
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Trigger {
    #[serde(rename_all = "camelCase")]
    Trade {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mint: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wallet: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Volume {
        threshold_raw: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mint: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        quote: Option<String>,
        /// Sliding window: volume of the last `window_ms`, instead of since creation.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_ms: Option<u64>,
    },
    #[serde(rename_all = "camelCase")]
    PriceVariation {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mint: Option<String>,
        mode: PriceMode,
        factor: PriceFactor,
        duration_ms: u64,
    },
    #[serde(rename_all = "camelCase")]
    Interval { every_ms: u64 },
    /// Pool events of the live publication (`market_flags::EVENTS` names):
    /// of one token, or of every token without `mint`; every kind without
    /// `events`.
    #[serde(rename_all = "camelCase")]
    PoolEvent {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mint: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        events: Option<Vec<String>>,
    },
}

impl Trigger {
    pub fn is_price(&self) -> bool {
        matches!(self, Trigger::PriceVariation { .. })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Recovery {
    Latest,
    Replay,
}

fn default_replay() -> u32 {
    1000
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Subscription {
    pub function: String,
    pub trigger: Trigger,
    pub recovery: Recovery,
    #[serde(default = "default_replay")]
    pub max_replay_events: u32,
}

/// Strict decoding of a subscription written by guest code or a manifest:
/// unknown keys are refused at every level, like the v1 schemas.
pub fn decode_subscription(value: &Value) -> Result<Subscription, String> {
    let object = value.as_object().ok_or("expected an object")?;
    for key in object.keys() {
        if !["function", "trigger", "recovery", "maxReplayEvents"].contains(&key.as_str()) {
            return Err(format!("unknown key {key}"));
        }
    }
    let trigger = object
        .get("trigger")
        .and_then(Value::as_object)
        .ok_or("trigger: expected an object")?;
    let allowed: &[&str] = match trigger.get("kind").and_then(Value::as_str) {
        Some("trade") => &["kind", "mint", "wallet"],
        Some("volume") => &["kind", "thresholdRaw", "mint", "quote", "windowMs"],
        Some("priceVariation") => &["kind", "mint", "mode", "factor", "durationMs"],
        Some("interval") => &["kind", "everyMs"],
        Some("poolEvent") => &["kind", "mint", "events"],
        _ => return Err("trigger.kind: unknown trigger".into()),
    };
    for key in trigger.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(format!("trigger: unknown key {key}"));
        }
    }
    let sub: Subscription = serde_json::from_value(value.clone()).map_err(|e| e.to_string())?;
    if !is_name(&sub.function) {
        return Err("function: invalid name".into());
    }
    if !(1..=10_000).contains(&sub.max_replay_events) {
        return Err("maxReplayEvents: expected 1..10000".into());
    }
    let address = |field: &str, value: &Option<String>| match value {
        Some(v) if !is_address(v) => Err(format!("trigger.{field}: invalid address")),
        _ => Ok(()),
    };
    match &sub.trigger {
        Trigger::Trade { mint, wallet } => {
            address("mint", mint)?;
            address("wallet", wallet)?;
        }
        Trigger::Volume {
            threshold_raw,
            mint,
            quote,
            window_ms,
        } => {
            if window_ms.is_some_and(|w| !(1_000..=3_600_000).contains(&w)) {
                return Err("trigger.windowMs: expected 1000..3600000".into());
            }
            let digits = threshold_raw.as_bytes();
            if digits.is_empty()
                || digits.len() > 20
                || digits[0] == b'0'
                || !digits.iter().all(u8::is_ascii_digit)
            {
                return Err("trigger.thresholdRaw: expected 1 to 20 digits".into());
            }
            address("mint", mint)?;
            address("quote", quote)?;
        }
        Trigger::PriceVariation {
            mint,
            factor,
            duration_ms,
            ..
        } => {
            address("mint", mint)?;
            if !(PriceFactor::MIN..=PriceFactor::MAX).contains(factor) {
                return Err("trigger.factor: expected 1.01..11, at most 4 decimals".into());
            }
            if !(15_000..=3_600_000).contains(duration_ms) {
                return Err("trigger.durationMs: expected 15000..3600000".into());
            }
        }
        Trigger::Interval { every_ms } => {
            if !(1_000..=86_400_000).contains(every_ms) {
                return Err("trigger.everyMs: expected 1000..86400000".into());
            }
        }
        Trigger::PoolEvent { mint, events } => {
            address("mint", mint)?;
            if let Some(events) = events {
                let known = funrun_proto::columns::market_flags::EVENTS;
                if events.is_empty() || events.len() > known.len() {
                    return Err("trigger.events: expected 1 or more pool event kinds".into());
                }
                for (i, event) in events.iter().enumerate() {
                    if !known.iter().any(|k| k.1 == event) {
                        return Err(format!("trigger.events: unknown pool event {event}"));
                    }
                    if events[..i].contains(event) {
                        return Err(format!("trigger.events: {event} listed twice"));
                    }
                }
            }
        }
    }
    Ok(sub)
}

/// A subscription as stored: its declaration plus delivery progress.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredSubscription {
    #[serde(flatten)]
    pub spec: Subscription,
    pub name: String,
    /// Market `publishSeq`, or price buffer seq within `instance`.
    pub cursor: i64,
    pub next_at: i64,
    pub paused: bool,
    /// Price cursors belong to one volatile Rust instance; `None` = not yet bound.
    #[serde(default)]
    pub instance: Option<String>,
    #[serde(default)]
    pub revision: String,
}

/// What a program declares about itself, extracted from its bundle by the
/// sandbox at deployment.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub functions: Vec<String>,
    pub state_version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration: Option<String>,
    #[serde(default)]
    pub subscriptions: BTreeMap<String, Subscription>,
}

impl Manifest {
    pub fn has(&self, function: &str) -> bool {
        self.functions.iter().any(|f| f == function)
    }

    /// Validates the manifest reported by the sandbox (`Manifest` in v1).
    pub fn decode(value: &Value, max_subscriptions: u32) -> Result<Manifest, Fault> {
        let bad = |message: String| fault_msg(Kind::Program, "invalid_manifest", &message);
        let object = value
            .as_object()
            .ok_or_else(|| bad("expected an object".into()))?;
        let functions: Vec<String> =
            serde_json::from_value(object.get("functions").cloned().unwrap_or(Value::Null))
                .map_err(|e| bad(format!("functions: {e}")))?;
        if functions.is_empty() || functions.len() > 128 {
            return Err(bad("functions: expected 1 to 128 names".into()));
        }
        if let Some(name) = functions.iter().find(|f| !is_name(f)) {
            return Err(bad(format!("functions: invalid name {name}")));
        }
        let state_version = match object.get("stateVersion") {
            None | Some(Value::Null) => 0,
            Some(v) => v
                .as_u64()
                .ok_or_else(|| bad("stateVersion: expected a non-negative integer".into()))?,
        };
        let migration = match object.get("migration") {
            None | Some(Value::Null) => None,
            Some(Value::String(name)) if is_name(name) => Some(name.clone()),
            Some(_) => return Err(bad("migration: invalid name".into())),
        };
        let mut subscriptions = BTreeMap::new();
        match object.get("subscriptions") {
            None | Some(Value::Null) => {}
            Some(Value::Object(entries)) => {
                for (name, spec) in entries {
                    if !is_name(name) {
                        return Err(bad(format!("subscriptions: invalid name {name}")));
                    }
                    let sub = decode_subscription(spec)
                        .map_err(|e| bad(format!("subscriptions.{name}: {e}")))?;
                    subscriptions.insert(name.clone(), sub);
                }
            }
            Some(_) => return Err(bad("subscriptions: expected an object".into())),
        }
        let manifest = Manifest {
            functions,
            state_version,
            migration,
            subscriptions,
        };
        if manifest
            .subscriptions
            .values()
            .any(|s| !manifest.has(&s.function))
        {
            return Err(bad("Unknown subscription function".into()));
        }
        if let Some(m) = &manifest.migration
            && !manifest.has(m)
        {
            return Err(bad("Unknown migration function".into()));
        }
        if manifest.subscriptions.len() > max_subscriptions as usize {
            return Err(fault(Kind::Program, "subscription_limit"));
        }
        Ok(manifest)
    }
}

/// A program row (its state lives in its own table).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Program {
    pub account: String,
    pub name: String,
    pub version: String,
    pub state_version: u64,
    pub paused: bool,
    /// Bumped by every state write; lets a migration detect concurrent writes.
    #[serde(skip)]
    pub state_rev: i64,
}

/// How history reads are limited (`FUNRUN_READ_LIMIT_MODE`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReadLimitMode {
    /// The read limits of `funrun_proto::limits` (256 MiB and 30 s of read
    /// time per execution, 1 GiB and 180 s per workflow).
    #[default]
    Strict,
    /// Reads are metered (`readBytes`, `readMs` in usage, as always) and
    /// bounded only by the safety caps of [`MeterCaps`].
    Meter,
}

impl ReadLimitMode {
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "" | "strict" => Some(Self::Strict),
            "meter" => Some(Self::Meter),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::Meter => "meter",
        }
    }
}

/// Safety caps of history reads in [`ReadLimitMode::Meter`]. Defaults sized
/// in docs/READ_BUDGETS.md (measured 2026-11-12): 30 days of the busiest
/// token with market columns (~1.8 GiB, ~12 s of read CPU) fit one execution
/// about 9 times; 300 s of read CPU is ~3 days of every token, and bounds
/// what a runaway read loop costs (one core for 5 minutes).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MeterCaps {
    pub exec_read_bytes: u64,
    pub exec_read_ms: u64,
    pub workflow_read_bytes: u64,
    pub workflow_read_ms: u64,
}

impl Default for MeterCaps {
    fn default() -> Self {
        const GIB: u64 = 1 << 30;
        Self {
            exec_read_bytes: 16 * GIB,
            exec_read_ms: 300_000,
            workflow_read_bytes: 64 * GIB,
            workflow_read_ms: 1_800_000,
        }
    }
}

/// Every limit the orchestrator applies. Defaults: `funrun_proto::limits`
/// plus the v1 values that are not part of the shared contract.
#[derive(Clone, Debug)]
pub struct Options {
    pub exec: ExecLimits,
    pub account: AccountLimits,
    /// Set by [`Options::set_read_limits`]; shown by the admin snapshot.
    pub read_limit_mode: ReadLimitMode,
    /// Deployment checks (manifest extraction, migration), like v1.
    pub validation_ms: u64,
    /// Wait for a `Loaded` answer. The sandbox bounds a load itself (1.5 s
    /// of CPU, 6 s of wall time); with a sandbox start (up to 10 s) a
    /// deployment stays under the gateway's 30 s proxy timeout.
    pub load_ms: u64,
    /// Catch-up cap of a subscription delivery, whatever `maxReplayEvents` says.
    pub max_replay_events: u32,
    /// Publications per delivery (v1: `maxChildren`, 32).
    pub delivery_batch: u32,
    /// Charged per `ctx.emit` on top of its payload.
    pub emit_overhead_bytes: u64,
    /// `recovery: "latest"` skips ahead after this long without a poll.
    pub recovery_stale_ms: i64,
    /// Executions running at once across all accounts.
    pub max_running: usize,
    /// Ids accepted by one `ctx.jobs.wait`.
    pub max_wait_ids: usize,
    /// Extra time after `wall_ms`, then after a `Cancel`, before the
    /// orchestrator kills an unresponsive sandbox.
    pub kill_grace_ms: u64,
    /// How long the gateway's "functions enabled" answer for an account is
    /// reused (a revocation takes effect within this). 0: never cached.
    pub verdict_ttl_ms: u64,
    /// How long a failed lookup of that answer is reused.
    pub verdict_error_ttl_ms: u64,
    /// The scheduling round waits this long for those answers; an account
    /// not answered yet is skipped for this round (its lookup goes on).
    pub verdict_schedule_ms: u64,
    /// An HTTP request gets this long to authorize its account.
    pub authorize_ms: u64,
    /// A deployment request (after its body is received) gets this long,
    /// sandbox start, load, migration and commit included. With
    /// `authorize_ms` it stays under the gateway's 30 s proxy timeout
    /// (`functions_controller.ex`, `receive_timeout: 30_000`).
    pub deploy_ms: u64,
    /// User storage (`ctx.storage`); disabled while `storage.dir` is `None`.
    pub storage: crate::storage::StorageOptions,
    /// Outbound webhooks (`crate::webhooks`).
    pub webhook: crate::webhooks::WebhookOptions,
    /// History replays (`crate::replay`).
    pub replay: crate::replay::ReplayLimits,
    /// Host operations per second of one account that reach the store or
    /// the disk (state, emits, jobs, storage, webhooks), all its executions
    /// together; one second of burst. Over it, operations wait. 0: no limit.
    pub ops_per_sec: u32,
    /// Held reads of executions (`waitMs`, [`crate::exec_wait`]).
    pub wait: crate::exec_wait::WaitLimits,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            exec: ExecLimits::default(),
            account: AccountLimits::default(),
            read_limit_mode: ReadLimitMode::Strict,
            validation_ms: 1_500,
            load_ms: 8_000,
            max_replay_events: 1_000,
            delivery_batch: 32,
            emit_overhead_bytes: 768,
            recovery_stale_ms: 5_000,
            max_running: 32,
            max_wait_ids: 256,
            kill_grace_ms: 2_000,
            verdict_ttl_ms: 3_000,
            verdict_error_ttl_ms: 500,
            verdict_schedule_ms: 500,
            authorize_ms: 4_000,
            deploy_ms: 25_000,
            storage: crate::storage::StorageOptions::default(),
            webhook: crate::webhooks::WebhookOptions::default(),
            replay: Default::default(),
            ops_per_sec: 2_000,
            wait: Default::default(),
        }
    }
}

impl Options {
    /// Puts the read limits of `mode` in place: `Strict` keeps those set
    /// (defaults or `FUNRUN_EXEC_READ_MS`…); `Meter` raises each to its
    /// safety cap, never lowers one (a call that works in `Strict` works in
    /// `Meter`).
    pub fn set_read_limits(&mut self, mode: ReadLimitMode, caps: &MeterCaps) {
        self.read_limit_mode = mode;
        if mode == ReadLimitMode::Strict {
            return;
        }
        let (exec, account) = (&mut self.exec, &mut self.account);
        exec.read_bytes = exec.read_bytes.max(caps.exec_read_bytes);
        exec.read_ms = exec.read_ms.max(caps.exec_read_ms);
        account.workflow_read_bytes = account.workflow_read_bytes.max(caps.workflow_read_bytes);
        account.workflow_read_ms = account.workflow_read_ms.max(caps.workflow_read_ms);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn read_limits_stay_strict_by_default_and_meter_only_raises_them() {
        let strict = Options::default();
        assert_eq!(strict.read_limit_mode, ReadLimitMode::Strict);
        assert_eq!(ReadLimitMode::parse(""), Some(ReadLimitMode::Strict));
        assert_eq!(ReadLimitMode::parse("meter"), Some(ReadLimitMode::Meter));
        assert_eq!(ReadLimitMode::parse("loose"), None);
        let mut same = Options::default();
        same.set_read_limits(ReadLimitMode::Strict, &MeterCaps::default());
        assert_eq!(
            (same.exec.read_bytes, same.exec.read_ms),
            (256 << 20, 30_000)
        );
        assert_eq!(
            (
                same.account.workflow_read_bytes,
                same.account.workflow_read_ms
            ),
            (1 << 30, 180_000)
        );

        let mut meter = Options::default();
        meter.set_read_limits(ReadLimitMode::Meter, &MeterCaps::default());
        assert_eq!(meter.read_limit_mode, ReadLimitMode::Meter);
        assert_eq!(
            (meter.exec.read_bytes, meter.exec.read_ms),
            (16 << 30, 300_000)
        );
        assert_eq!(
            (
                meter.account.workflow_read_bytes,
                meter.account.workflow_read_ms
            ),
            (64 << 30, 1_800_000)
        );
        // Every other limit is the same.
        assert_eq!(meter.exec.wall_ms, strict.exec.wall_ms);
        assert_eq!(meter.exec.read_wait_ms, strict.exec.read_wait_ms);
        assert_eq!(meter.exec.cpu_ms, strict.exec.cpu_ms);

        // A cap below a strict limit raised by the operator lowers nothing.
        let mut raised = Options::default();
        raised.exec.read_ms = 400_000;
        raised.set_read_limits(ReadLimitMode::Meter, &MeterCaps::default());
        assert_eq!(raised.exec.read_ms, 400_000);
    }

    #[test]
    fn job_round_trips_with_null_result() {
        let mut job = Job::queued(
            NewJob {
                account: "a".into(),
                program: "p".into(),
                version: "v".into(),
                function: "main".into(),
                ..Default::default()
            },
            1,
        );
        job.status = JobStatus::Succeeded;
        job.result = Some(Value::Null);
        job.ended_at = Some(2);
        job.expires_at = Some(3);
        job.normalize();
        let text = serde_json::to_string(&job).unwrap();
        assert!(text.contains("\"result\":null"));
        assert!(!text.contains("availableAt"));
        let back: Job = serde_json::from_str(&text).unwrap();
        assert_eq!(back, job);
    }

    #[test]
    fn subscriptions_decode_strictly() {
        let ok = decode_subscription(&json!({
            "function": "main",
            "trigger": {"kind": "interval", "everyMs": 1000},
            "recovery": "latest"
        }))
        .unwrap();
        assert_eq!(ok.max_replay_events, 1000);
        let pool = json!({
            "function": "main",
            "trigger": {"kind": "poolEvent", "mint": "So11111111111111111111111111111111111111112", "events": ["migrate", "remove"]},
            "recovery": "replay"
        });
        let decoded = decode_subscription(&pool).unwrap();
        assert_eq!(
            decoded.trigger,
            Trigger::PoolEvent {
                mint: Some("So11111111111111111111111111111111111111112".into()),
                events: Some(vec!["migrate".into(), "remove".into()]),
            }
        );
        // Stored as declared, so it reloads unchanged.
        assert_eq!(
            serde_json::to_value(&decoded).unwrap()["trigger"],
            pool["trigger"]
        );
        let all =
            json!({"function": "main", "trigger": {"kind": "poolEvent"}, "recovery": "latest"});
        assert_eq!(
            decode_subscription(&all).unwrap().trigger,
            Trigger::PoolEvent {
                mint: None,
                events: None
            }
        );
        for bad in [
            json!({"function": "main", "trigger": {"kind": "interval", "everyMs": 999}, "recovery": "latest"}),
            json!({"function": "main", "trigger": {"kind": "interval", "everyMs": 1000, "x": 1}, "recovery": "latest"}),
            json!({"function": "main", "trigger": {"kind": "trade"}, "recovery": "latest", "extra": 1}),
            json!({"function": "main", "trigger": {"kind": "volume", "thresholdRaw": "01"}, "recovery": "replay"}),
            json!({"function": "main", "trigger": {"kind": "priceVariation", "mode": "rise", "factor": 12, "durationMs": 15000}, "recovery": "replay"}),
            json!({"function": "main", "trigger": {"kind": "priceVariation", "mode": "rise", "factor": 1.009, "durationMs": 15000}, "recovery": "replay"}),
            json!({"function": "main", "trigger": {"kind": "priceVariation", "mode": "rise", "factor": 1.23456, "durationMs": 15000}, "recovery": "replay"}),
            json!({"function": "main", "trigger": {"kind": "priceVariation", "mode": "rise", "factor": "2", "durationMs": 15000}, "recovery": "replay"}),
            json!({"function": "main", "trigger": {"kind": "volume", "thresholdRaw": "1", "windowMs": 999}, "recovery": "replay"}),
            json!({"function": "main", "trigger": {"kind": "volume", "thresholdRaw": "1", "windowMs": 3600001}, "recovery": "replay"}),
            json!({"function": "main", "trigger": {"kind": "trade", "mint": "0OIl"}, "recovery": "replay"}),
            json!({"function": "main", "trigger": {"kind": "poolEvent", "events": []}, "recovery": "replay"}),
            json!({"function": "main", "trigger": {"kind": "poolEvent", "events": ["swap"]}, "recovery": "replay"}),
            json!({"function": "main", "trigger": {"kind": "poolEvent", "events": ["add", "add"]}, "recovery": "replay"}),
            json!({"function": "main", "trigger": {"kind": "poolEvent", "wallet": "x"}, "recovery": "replay"}),
        ] {
            assert!(decode_subscription(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn decimal_factors_and_volume_windows_round_trip() {
        let decimal = json!({"function": "main", "trigger": {"kind": "priceVariation", "mode": "fall", "factor": 1.1112, "durationMs": 60000}, "recovery": "latest", "maxReplayEvents": 1000});
        let sub = decode_subscription(&decimal).unwrap();
        assert!(matches!(
            sub.trigger,
            Trigger::PriceVariation {
                factor: PriceFactor(11_112),
                ..
            }
        ));
        assert_eq!(serde_json::to_value(&sub).unwrap(), decimal);
        // Integer factors stored before decimals load and serialize unchanged.
        let stored = json!({"function": "main", "trigger": {"kind": "priceVariation", "mode": "rise", "factor": 3, "durationMs": 15000}, "recovery": "replay", "maxReplayEvents": 1000});
        let old: Subscription = serde_json::from_value(stored.clone()).unwrap();
        assert_eq!(serde_json::to_value(&old).unwrap(), stored);
        let window = json!({"function": "main", "trigger": {"kind": "volume", "thresholdRaw": "5", "windowMs": 60000}, "recovery": "replay", "maxReplayEvents": 1000});
        let sub = decode_subscription(&window).unwrap();
        assert_eq!(serde_json::to_value(&sub).unwrap(), window);
        let cumulative = json!({"function": "main", "trigger": {"kind": "volume", "thresholdRaw": "5"}, "recovery": "replay", "maxReplayEvents": 1000});
        assert_eq!(
            serde_json::to_value(decode_subscription(&cumulative).unwrap()).unwrap(),
            cumulative
        );
        assert_eq!(PriceFactor::parse("1.25000"), Some(PriceFactor(12_500)));
        for bad in ["", "1.", ".5", "-1", "1e1", "1.00001"] {
            assert_eq!(PriceFactor::parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn manifests_check_their_references() {
        let m = Manifest::decode(
            &json!({"functions": ["main", "migrate"], "stateVersion": 2, "migration": "migrate"}),
            64,
        )
        .unwrap();
        assert_eq!(m.state_version, 2);
        assert!(
            Manifest::decode(&json!({"functions": ["main"], "migration": "nope"}), 64).is_err()
        );
        assert!(Manifest::decode(&json!({"functions": []}), 64).is_err());
        assert!(
            Manifest::decode(
                &json!({"functions": ["main"], "subscriptions": {"s": {"function": "other", "trigger": {"kind": "trade"}, "recovery": "latest"}}}),
                64
            )
            .is_err()
        );
    }

    #[test]
    fn name_and_address_patterns() {
        assert!(is_name("main"));
        assert!(!is_name("_main"));
        assert!(!is_name("__manifest__"));
        assert!(is_address("So11111111111111111111111111111111111111112"));
        assert!(!is_address("short"));
        assert!(is_execution_id("abc:completion"));
        assert!(!is_execution_id("a/b"));
    }
}
