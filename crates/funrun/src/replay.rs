//! History replays (`docs/FUNCTIONS.md`, section *Replay*): a subscription's
//! function receives past events in the delivery format of live, so that
//! tests and live run the same code.
//!
//! - Source: token-api's `/internal/v1/replay/events` (sealed hours, one
//!   token, up to [`ReplayLimits::max_mints`] tokens or every token, chain
//!   order within each hour file), or `/internal/v1/replay/price-signals`
//!   (the live price engine on a simulated clock), or the simulated clock
//!   alone (`interval`).
//! - Triggers: the live classification (`events::classify_market`, the
//!   sliding-window index [`VolumeWindows`]), fed in replay order with a
//!   replay-local `publishSeq`.
//! - Deliveries: at most `delivery_batch` events (or the request's
//!   `batchSize`), one at a time, `gap` events where history has holes.
//!   The driver runs them itself (`attempt::run_inline`): one execution per
//!   delivery, as live, in an execution slot of the account kept from one
//!   delivery to the next; the replay's state, the delivery's workflow, its
//!   emits and its record stay in memory ([`ReplayMemory`]) until a
//!   checkpoint (every [`CHECKPOINT_MS`], [`CHECKPOINT_DELIVERIES`] or
//!   [`FEED_FLUSH_BYTES`]): measurements in the store, emits and records
//!   to the replay's feed (`crate::replay_feed`: sent to the user, never
//!   stored), state and progress in the store.
//!   A delivery that asks for jobs (`ctx.jobs.start`, `wait`, `result`)
//!   hands everything to the store and the replay goes on with queued jobs
//!   (the next one queued once every job of the replay is final; the final
//!   ones then leave the store for the feed).
//! - Source pages are read one ahead, while the deliveries run.
//! - Isolation: replay jobs (`Job::replay`) read and write a sandboxed
//!   state that starts empty ([`state_owner`]) and a storage space of
//!   their own (`storage::scratch_account`, in the account's `short` quota,
//!   deleted at the end unless `keepStorage` copies it), their emits and
//!   status events stay in the replay (never on the account stream), and
//!   they may not change subscriptions nor start replays.
//! - Budgets: the CPU and reads of replay jobs count in the account's
//!   measurements like any execution, the history read by the source too;
//!   each replay has its own CPU, read, delivery, event and wall-clock
//!   bounds ([`ReplayLimits::max_duration_ms`]), an account runs
//!   [`ReplayLimits::concurrent`] at once (no daily quota).
//!
//! Replays are driven in memory: a restart of the orchestrator fails the
//! running ones (`service_restarted`) and cancels their jobs; a driver
//! that panics fails its replay (`replay_crashed`, [`DriveGuard`]).
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

use crate::attempt::{InlineEnd, ReplayMemory};
use crate::engine::Engine;
use crate::error::{Error, Kind, Result, fault, fault_msg, invalid, log_event};
use crate::model::{
    Job, JobStatus, NewJob, Program, Subscription, Trigger, decode_subscription, derived_id,
    is_address, now_ms, random_id,
};
use crate::policy;
use crate::upstream::{EventPage, MarketEvent, REPLAY_UNAVAILABLE, REPLAY_WAIT, ReplayQuery};
use crate::windows::VolumeWindows;
use funrun_proto::ipc::StorageArea;

const HOUR_MS: i64 = 3_600_000;
/// Window of a `priceVariation` replay (token-api computes it in one request).
pub const MAX_PRICE_WINDOW_MS: i64 = 6 * HOUR_MS;
/// Since-creation totals kept per replay (then all are dropped, incomplete).
const MAX_TOTALS: usize = 200_000;
/// Largest `batchSize` of a replay (live delivers 32 events at most).
pub const MAX_BATCH: u32 = 1_000;
/// Room kept in a sandbox frame next to a delivery's arguments (execution
/// metadata, limits, JSON framing).
const FRAME_HEADROOM: u64 = 1 << 20;

/// Largest `FUNRUN_EXEC_EVENT_INPUT_KB` (in bytes) such that the arguments of
/// the largest replay delivery (`MAX_BATCH` events, the limit times
/// ⌈MAX_BATCH / live batch⌉) still fit in one sandbox frame.
pub fn max_event_input_bytes(live_batch: u32) -> u64 {
    let scale = u64::from(MAX_BATCH).div_ceil(u64::from(live_batch.max(1)));
    (funrun_proto::ipc::MAX_FRAME_BYTES as u64 - FRAME_HEADROOM) / scale
}

/// Inline deliveries between two checkpoints (records, emits, usage and
/// progress written in one transaction), at most.
const CHECKPOINT_DELIVERIES: u64 = 1_024;
/// Longest time between two checkpoints of a running replay.
const CHECKPOINT_MS: i64 = 1_000;
/// Emits and records in memory that make a checkpoint come sooner (they
/// then go to the feed, whose room is checked before each delivery).
const FEED_FLUSH_BYTES: u64 = 1 << 20;
/// Checkpoints in a row that may fail on a store error before the replay does.
const MAX_FAILED_CHECKPOINTS: u32 = 3;
/// Keys a `keepStorage.keys` list names, at most.
pub const MAX_KEEP_KEYS: usize = 1_000;

/// Per-account and per-replay bounds (`FUNRUN_REPLAY_*`, see `main.rs`).
/// Defaults come from the measured cost (docs/FUNCTIONS.md, *Replay*).
#[derive(Clone, Debug, PartialEq)]
pub struct ReplayLimits {
    /// Replays of one account running at once.
    pub concurrent: u32,
    /// Replays running at once over every account (token-api prepares one
    /// hour at a time; this bounds its queue and disk).
    pub global: u32,
    /// Longest window, tokens listed (or one token).
    pub max_window_ms: i64,
    /// Longest window without a token list (every token).
    pub all_tokens_window_ms: i64,
    /// Tokens of `mints`.
    pub max_mints: usize,
    /// CPU of all the executions of one replay.
    pub cpu_ms: u64,
    /// Bytes read by one replay: its executions' history reads and the
    /// replayed history itself.
    pub read_bytes: u64,
    /// Deliveries of one replay.
    pub max_deliveries: u64,
    /// Events delivered by one replay (gaps aside).
    pub max_events: u64,
    /// Items per source page.
    pub page: u32,
    /// Executions of all the replays of one account running at once
    /// (deliveries and their children): the other
    /// `parallel_executions - replay_parallel` slots stay for live work.
    pub parallel: u32,
    /// Longest wait for token-api to prepare history, per page.
    pub source_wait_ms: u64,
    /// Longest wall-clock time of one replay, waits included (an idle
    /// replay never keeps its place for longer).
    pub max_duration_ms: u64,
    /// What waits in the feeds of the replays to be read by the user.
    pub feed: crate::replay_feed::FeedLimits,
}

impl Default for ReplayLimits {
    fn default() -> Self {
        Self {
            concurrent: 2,
            global: 3,
            max_window_ms: 24 * HOUR_MS,
            all_tokens_window_ms: HOUR_MS,
            max_mints: 100,
            cpu_ms: 600_000,
            read_bytes: 8 << 30,
            max_deliveries: 250_000,
            max_events: 10_000_000,
            page: 500,
            parallel: 2,
            source_wait_ms: 30 * 60_000,
            max_duration_ms: 30 * 60_000,
            feed: crate::replay_feed::FeedLimits::default(),
        }
    }
}

/// The state rows of a replay: `program#replay:id` (`#` is never in a name).
pub fn state_owner(program: &str, replay: &str) -> String {
    format!("{program}#replay:{replay}")
}

/// A decoded replay request.
#[derive(Clone, Debug)]
pub struct ReplayRequest {
    pub name: String,
    pub subscription: Subscription,
    /// Tokens read (`None`: every token; empty for `interval`).
    pub mints: Option<Vec<String>>,
    pub since_ms: i64,
    pub until_ms: i64,
    /// Events per delivery (`batchSize`), when not live's.
    pub batch: Option<u32>,
    /// `keepStorage`: what of the replay's storage is copied to the
    /// account's storage when it succeeds (else everything is deleted).
    pub keep_storage: Option<KeepStorage>,
}

/// `keepStorage: {to: "long" | "durable", from?: area, keys?: [key]}`:
/// the objects the replay wrote in `from` (default: `to`), or only `keys`,
/// copied to the account's `to` area at the end of a successful replay.
#[derive(Clone, Debug, PartialEq)]
pub struct KeepStorage {
    pub to: StorageArea,
    pub from: StorageArea,
    pub keys: Option<Vec<String>>,
}

fn decode_keep(value: &Value) -> std::result::Result<KeepStorage, String> {
    let object = value.as_object().ok_or("keepStorage: expected an object")?;
    if let Some(key) = object
        .keys()
        .find(|k| !["to", "from", "keys"].contains(&k.as_str()))
    {
        return Err(format!("keepStorage: unknown key {key}"));
    }
    let area = |v: Option<&Value>, what: &str| match v.and_then(Value::as_str) {
        Some("short") => Ok(StorageArea::Short),
        Some("long") => Ok(StorageArea::Long),
        Some("durable") => Ok(StorageArea::Durable),
        _ => Err(format!(
            "keepStorage.{what}: expected short, long or durable"
        )),
    };
    let to = match object.get("to").and_then(Value::as_str) {
        Some("long") => StorageArea::Long,
        Some("durable") => StorageArea::Durable,
        _ => return Err("keepStorage.to: expected long or durable".into()),
    };
    let from = match object.get("from") {
        None | Some(Value::Null) => to,
        v => area(v, "from")?,
    };
    let keys = match object.get("keys") {
        None | Some(Value::Null) => None,
        Some(Value::Array(keys)) => {
            if keys.is_empty() || keys.len() > MAX_KEEP_KEYS {
                return Err(format!("keepStorage.keys: 1 to {MAX_KEEP_KEYS} keys"));
            }
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                let key = key.as_str().ok_or("keepStorage.keys: expected strings")?;
                crate::storage::check_key("keepStorage.keys", key, false)
                    .map_err(|e| e.failure().message)?;
                out.push(key.to_string());
            }
            Some(out)
        }
        Some(_) => return Err("keepStorage.keys: expected an array".into()),
    };
    Ok(KeepStorage { to, from, keys })
}

fn trigger_mint(t: &Trigger) -> Option<&Option<String>> {
    match t {
        Trigger::Trade { mint, .. }
        | Trigger::Volume { mint, .. }
        | Trigger::PoolEvent { mint, .. }
        | Trigger::PriceVariation { mint, .. } => Some(mint),
        Trigger::Interval { .. } => None,
    }
}

/// Checks a request: `{subscription, sinceMs, untilMs, mints?, name?, speed?,
/// batchSize?, keepStorage?}`.
pub fn decode_request(
    value: &Value,
    limits: &ReplayLimits,
    now: i64,
) -> std::result::Result<ReplayRequest, String> {
    let object = value.as_object().ok_or("expected an object")?;
    for key in object.keys() {
        if ![
            "subscription",
            "sinceMs",
            "untilMs",
            "mints",
            "name",
            "speed",
            "batchSize",
            "keepStorage",
        ]
        .contains(&key.as_str())
        {
            return Err(format!("unknown key {key}"));
        }
    }
    match object.get("speed") {
        None | Some(Value::Null) => {}
        Some(Value::String(s)) if s == "max" => {}
        _ => return Err("speed: only \"max\" is supported".into()),
    }
    let mut spec = object
        .get("subscription")
        .cloned()
        .ok_or("subscription: required")?;
    // A replay has no interruption to recover from.
    if spec.get("recovery").is_none()
        && let Some(o) = spec.as_object_mut()
    {
        o.insert("recovery".into(), "replay".into());
    }
    let subscription = decode_subscription(&spec).map_err(|e| format!("subscription: {e}"))?;
    let batch = match object.get("batchSize") {
        None | Some(Value::Null) => None,
        Some(v) => match v.as_u64() {
            _ if matches!(subscription.trigger, Trigger::Interval { .. }) => {
                return Err("batchSize: an interval replay delivers one tick at a time".into());
            }
            Some(n) if (1..=u64::from(MAX_BATCH)).contains(&n) => Some(n as u32),
            _ => return Err(format!("batchSize: 1 to {MAX_BATCH} events")),
        },
    };
    let keep_storage = match object.get("keepStorage") {
        None | Some(Value::Null) => None,
        Some(v) => Some(decode_keep(v)?),
    };
    let name = match object.get("name") {
        None | Some(Value::Null) => "replay".to_string(),
        Some(Value::String(n)) if crate::model::is_name(n) => n.clone(),
        _ => return Err("name: invalid subscription name".into()),
    };
    let time = |k: &str| {
        object
            .get(k)
            .and_then(Value::as_i64)
            .filter(|t| *t >= 0)
            .ok_or(format!("{k}: expected a timestamp in ms"))
    };
    let (since_ms, until_ms) = (time("sinceMs")?, time("untilMs")?);
    if until_ms <= since_ms {
        return Err("untilMs must be after sinceMs".into());
    }
    if until_ms > now {
        return Err("untilMs: the replayed window must be in the past".into());
    }
    let listed = match object.get("mints") {
        None | Some(Value::Null) => None,
        Some(Value::Array(a)) => {
            let mut m: Vec<String> = a
                .iter()
                .map(|v| v.as_str().filter(|s| is_address(s)).map(str::to_owned))
                .collect::<Option<_>>()
                .ok_or("mints: expected addresses")?;
            m.sort();
            m.dedup();
            if m.is_empty() || m.len() > limits.max_mints {
                return Err(format!("mints: 1 to {} tokens", limits.max_mints));
            }
            Some(m)
        }
        _ => return Err("mints: expected an array".into()),
    };
    let mints = match (trigger_mint(&subscription.trigger), listed) {
        (None, Some(_)) => return Err("mints: an interval trigger reads no token".into()),
        (None, None) => Some(vec![]),
        (Some(Some(_)), Some(_)) => return Err("mints: the trigger already names its mint".into()),
        (Some(Some(m)), None) => Some(vec![m.clone()]),
        (Some(None), listed) => listed,
    };
    let window = until_ms - since_ms;
    let max = match &mints {
        None => limits.all_tokens_window_ms,
        Some(_) => limits.max_window_ms,
    };
    if window > max {
        return Err(format!("window: at most {max} ms for this scope"));
    }
    if subscription.trigger.is_price() && mints.is_none() {
        return Err("mints: a priceVariation replay names its tokens (1 to 100)".into());
    }
    if subscription.trigger.is_price() && window > MAX_PRICE_WINDOW_MS {
        return Err(format!(
            "window: at most {MAX_PRICE_WINDOW_MS} ms for priceVariation"
        ));
    }
    Ok(ReplayRequest {
        name,
        subscription,
        mints,
        since_ms,
        until_ms,
        batch,
        keep_storage,
    })
}

/// Starts a replay of `program` for `account`; answers its record.
pub fn start(engine: &Arc<Engine>, account: &str, program: &str, body: Value) -> Result<Value> {
    let limits = engine.options.replay.clone();
    let now = now_ms();
    let request = decode_request(&body, &limits, now).map_err(|e| invalid("replay", e))?;
    if engine.is_deploying(account, program) {
        return Err(fault(Kind::Program, "deployment_in_progress").into());
    }
    let id = random_id();
    let record = engine.db.tx(|s| {
        let current = s
            .program(account, program)?
            .ok_or_else(|| fault(Kind::Program, "program_not_found"))?;
        policy::check_function(
            s,
            account,
            program,
            &current.version,
            &request.subscription.function,
            None,
        )?;
        let running = s.running_replays(account)?;
        if running >= limits.concurrent {
            return Err(fault_msg(
                Kind::Limit,
                "replay_concurrency_limit",
                &format!(
                    "At most {} replays of an account run at once",
                    limits.concurrent
                ),
            )
            .into());
        }
        if s.unfinished_replays()?.len() >= limits.global as usize {
            return Err(fault_msg(
                Kind::Limit,
                "replay_capacity",
                "Too many replays are running: retry in a few minutes",
            )
            .into());
        }
        let record = json!({
            "id": id, "program": program, "version": current.version,
            "subscription": request.name,
            "spec": serde_json::to_value(&request.subscription)?,
            "mints": request.mints, "sinceMs": request.since_ms, "untilMs": request.until_ms,
            "speed": "max", "batchSize": request.batch,
            "keepStorage": request.keep_storage.as_ref().map(|k| json!({"to": k.to, "from": k.from, "keys": k.keys})),
            "status": "running", "createdAt": now, "startedAt": now,
            "endedAt": null, "error": null, "lastExecution": null,
            "progress": {"simulatedMs": request.since_ms, "fraction": 0.0, "eventsRead": 0,
                "eventsDelivered": 0, "deliveries": 0, "gaps": 0, "orderFallbacks": 0,
                "historyPages": 0, "historyReadBytes": 0},
            "usage": {"cpuMs": 0.0, "readBytes": 0, "readMs": 0.0, "attempts": 0},
            "limits": {"cpuMs": limits.cpu_ms, "readBytes": limits.read_bytes,
                "maxDeliveries": limits.max_deliveries, "maxEvents": limits.max_events,
                "maxDurationMs": limits.max_duration_ms,
                "feedBytes": limits.feed.replay_bytes},
        });
        s.put_replay(account, &record)?;
        Ok(record)
    })?;
    engine.feeds.open(account, &id);
    let guard = DriveGuard {
        engine: engine.clone(),
        account: account.to_string(),
        id: id.clone(),
        armed: true,
    };
    tokio::spawn(drive(guard, request));
    Ok(record)
}

/// Fails the replays a previous process left running (they are driven in
/// memory), cancels their queued and running jobs (a retried job of a
/// failed replay would run for nobody) and deletes every replay's storage
/// space.
pub fn recover(engine: &Engine) -> Result<()> {
    let now = now_ms();
    engine.db.tx(|s| {
        for (account, mut record) in s.unfinished_replays()? {
            record["endedAt"] = now.into();
            if record["status"] == "cancelling" {
                record["status"] = "cancelled".into();
            } else {
                record["status"] = "failed".into();
                record["error"] = json!({"kind": "infrastructure", "code": "service_restarted",
                    "message": "The replay was interrupted by a restart: start it again"});
            }
            s.put_replay(&account, &record)?;
            let id = record["id"].as_str().unwrap_or_default();
            for job in s.replay_jobs(&account, id, 0, u32::MAX)? {
                if matches!(job.status, JobStatus::Queued | JobStatus::Running) {
                    s.cancel_job(&account, &job.id, now)?;
                }
            }
        }
        Ok(())
    })?;
    if let Some(storage) = &engine.storage {
        storage.drop_scratch()?;
    }
    Ok(())
}

/// Fails the replay if its driver ends without recording an outcome (a
/// panic, or the task dropped): never a replay `running` forever.
pub(crate) struct DriveGuard {
    engine: Arc<Engine>,
    account: String,
    id: String,
    armed: bool,
}

impl Drop for DriveGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let ended = now_ms();
        let result = self.engine.db.tx(|s| {
            let Some(mut record) = s.replay(&self.account, &self.id)? else {
                return Ok(());
            };
            if record["status"] == "cancelling" {
                record["status"] = "cancelled".into();
            } else if record["status"] == "running" {
                record["status"] = "failed".into();
                record["error"] = json!({"kind": "infrastructure", "code": "replay_crashed",
                    "message": "The replay stopped on an internal error: start it again"});
            }
            record["endedAt"] = ended.into();
            s.put_replay(&self.account, &record)
        });
        if let Err(error) = result {
            log_event(
                "replay_record_error",
                &[("replay", &self.id), ("message", &error.to_string())],
            );
        }
        log_event("replay_crashed", &[("replay", &self.id)]);
        self.engine.feeds.end(&self.id);
        drop_storage(&self.engine, &self.account, &self.id);
    }
}

/// Deletes a replay's storage space (logged on failure: the next start
/// deletes it anyway).
fn drop_storage(engine: &Engine, account: &str, id: &str) {
    if let Some(storage) = &engine.storage
        && let Err(error) = storage.drop_account(&crate::storage::scratch_account(account, id))
    {
        log_event(
            "replay_storage_error",
            &[("replay", id), ("message", &error.to_string())],
        );
    }
}

/// Cancels a replay and its executions; answers its record. The replay is
/// `cancelling` (and keeps its slot) until its driver has really stopped,
/// then `cancelled`.
pub fn cancel(engine: &Arc<Engine>, account: &str, id: &str) -> Result<Option<Value>> {
    let record = engine.db.tx(|s| {
        let Some(mut record) = s.replay(account, id)? else {
            return Ok(None);
        };
        if record["status"] == "running" {
            record["status"] = "cancelling".into();
            s.put_replay(account, &record)?;
        }
        Ok(Some(record))
    })?;
    if record.is_some() {
        engine.abort_replay(id);
        let active: Vec<Job> = engine
            .db
            .read(|s| s.replay_jobs(account, id, 0, u32::MAX))?;
        for job in active
            .iter()
            .filter(|j| matches!(j.status, JobStatus::Queued | JobStatus::Running))
        {
            engine.cancel(account, &job.id)?;
        }
    }
    Ok(record)
}

/// One event waiting for its delivery, with its simulated time.
struct Pending {
    event: Value,
    time: i64,
    gap: bool,
}

/// The next page of history, requested while the deliveries run; dropped
/// (with the replay), it stops.
struct Prefetch(tokio::task::JoinHandle<Result<(Value, u64)>>);

impl Drop for Prefetch {
    fn drop(&mut self) {
        self.0.abort();
    }
}

enum Source {
    Market {
        cursor: Option<String>,
        first: bool,
        next: Option<Prefetch>,
    },
    Price,
    Interval {
        next: i64,
        every: i64,
    },
    Done,
}

/// The in-memory state of a running replay.
struct Run {
    account: String,
    id: String,
    request: ReplayRequest,
    source: Source,
    pending: VecDeque<Pending>,
    /// Gaps `(fromMs, toMs, reason)` not delivered yet, oldest first.
    gaps: VecDeque<(i64, i64, &'static str)>,
    seq: i64,
    windows: Option<VolumeWindows>,
    /// Since-creation quote volume per (mint, quote): (total, complete).
    totals: HashMap<(String, String), (u128, bool)>,
    clock: i64,
    progress: Value,
    /// State, workflows, records and emits of the inline attempts.
    memory: Arc<Mutex<ReplayMemory>>,
    /// Deliveries run as queued jobs (after one asked for jobs).
    classic: bool,
    /// The record's `usage` (cpuMs, readBytes) at the last checkpoint.
    recorded: (f64, u64),
    /// History bytes not yet in the account's measurements.
    history_unrecorded: u64,
    last_execution: Option<String>,
    /// State version of the program when the replay started.
    state_version: u64,
    /// The execution slot of the inline deliveries, kept from one to the
    /// next while history is ready.
    slot: Option<crate::engine::InlineSlot>,
    /// When the replay must have ended (`max_duration_ms` after its start).
    deadline_ms: i64,
}

fn gap_event(reason: &str, from: i64, to: i64, after: i64) -> Value {
    json!({"kind": "gap", "reason": reason, "fromMs": from, "toMs": to, "after": after})
}

impl Run {
    fn new(account: String, id: String, request: ReplayRequest) -> Run {
        let source = match &request.subscription.trigger {
            Trigger::Interval { every_ms } => Source::Interval {
                next: request.since_ms,
                every: *every_ms as i64,
            },
            Trigger::PriceVariation { .. } => Source::Price,
            _ => Source::Market {
                cursor: None,
                first: true,
                next: None,
            },
        };
        let windows = match &request.subscription.trigger {
            Trigger::Volume {
                window_ms: Some(w), ..
            } => {
                let mut index = VolumeWindows::default();
                index.retain_for(Some(*w as i64));
                Some(index)
            }
            _ => None,
        };
        Run {
            account,
            id,
            clock: request.since_ms,
            request,
            source,
            pending: VecDeque::new(),
            gaps: VecDeque::new(),
            seq: 0,
            windows,
            totals: HashMap::new(),
            progress: json!({}),
            memory: Arc::default(),
            classic: false,
            recorded: (0.0, 0),
            history_unrecorded: 0,
            last_execution: None,
            state_version: 0,
            slot: None,
            deadline_ms: i64::MAX,
        }
    }

    /// Whether the next page is read already (or none is needed).
    fn page_ready(&self) -> bool {
        match &self.source {
            Source::Market { next, .. } => next.as_ref().is_some_and(|n| n.0.is_finished()),
            Source::Done => true,
            _ => false,
        }
    }

    /// CPU and read bytes not yet in the record, with the history read.
    fn unrecorded(&self) -> (f64, u64) {
        let m = ReplayMemory::lock(&self.memory);
        let cpu = m.usages.iter().map(|u| u.0.cpu_ms).sum();
        let read: u64 = m.usages.iter().map(|u| u.0.read_bytes).sum();
        (
            cpu,
            read + self.progress["historyReadBytes"].as_u64().unwrap_or(0),
        )
    }

    fn count(&mut self, key: &str, n: u64) {
        let v = self.progress[key].as_u64().unwrap_or(0) + n;
        self.progress[key] = v.into();
    }

    fn query(&self, cursor: Option<String>, page: u32) -> ReplayQuery {
        ReplayQuery {
            since_ms: self.request.since_ms,
            until_ms: self.request.until_ms,
            mints: self.request.mints.clone(),
            cursor,
            limit: page,
        }
    }

    /// Delivers the pending gaps that start at or before `clock` (the
    /// monotone simulated clock).
    fn gaps_until(&mut self, clock: i64) {
        while let Some(&(from, to, reason)) = self.gaps.front().filter(|g| g.0 <= clock) {
            self.gaps.pop_front();
            self.pending.push_back(Pending {
                event: gap_event(reason, from, to, self.seq),
                time: from.max(self.clock),
                gap: true,
            });
            // The next event is not `seq + 1`: the window index restarts, as
            // after missing events live; since-creation totals are no longer
            // complete.
            self.seq += 1;
            for t in self.totals.values_mut() {
                t.1 = false;
            }
            self.count("gaps", 1);
        }
    }

    /// Gaps of the first page: coverage holes, retention, hours not sealed yet.
    fn plan_gaps(&mut self, page: &Value) {
        let (since, until) = (self.request.since_ms, self.request.until_ms);
        let mut gaps = Vec::new();
        let horizon = page["retentionHorizonMs"].as_i64().unwrap_or(0);
        if since < horizon {
            gaps.push((since, horizon.min(until), "retention"));
        }
        for g in page["coverage"]["gaps"].as_array().into_iter().flatten() {
            let from = g["fromMs"].as_i64().unwrap_or(since).max(since);
            let to = g["toMs"].as_i64().unwrap_or(until).min(until);
            if from < to {
                gaps.push((from, to, "history_gap"));
            }
        }
        let sealed = page["sealedUntilMs"].as_i64().unwrap_or(i64::MAX);
        if sealed < until {
            gaps.push((sealed.max(since), until, "not_sealed"));
        }
        gaps.sort();
        self.gaps = gaps.into();
    }

    /// Numbers one history item and completes it as the live publication
    /// would (since-creation total, `signalEligible`).
    fn publication(&mut self, mut item: Value) -> std::result::Result<(MarketEvent, bool), String> {
        let create = item
            .as_object_mut()
            .and_then(|o| o.remove("replayCreate"))
            .is_some();
        let fallback = item["order"]["txIndex"].is_null();
        self.seq += 1;
        item["publishSeq"] = self.seq.into();
        if item.get("type").is_none() {
            let key = (
                item["mint"].as_str().unwrap_or_default().to_string(),
                item["quote"]["mint"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
            );
            if create {
                if self.totals.len() >= MAX_TOTALS {
                    self.totals.clear();
                }
                self.totals.entry(key.clone()).or_insert((0, true));
            }
            let amount: u128 = item["quote"]["raw"]
                .as_str()
                .and_then(|r| r.parse().ok())
                .unwrap_or(0);
            let total = self.totals.get_mut(&key).map(|t| {
                t.0 = t.0.saturating_add(amount);
                *t
            });
            item["cumulativeQuoteRawAfter"] = total
                .map(|t| Value::String(t.0.to_string()))
                .unwrap_or(Value::Null);
            item["sinceCreationComplete"] = total.is_some_and(|t| t.1).into();
            // History is complete by construction: never a stale publication.
            item["signalEligible"] = true.into();
        }
        let event = MarketEvent::decode(item).map_err(|e| format!("history item: {e}"))?;
        Ok((event, fallback))
    }

    /// Classifies a run of publications without a gap between them, as live
    /// classifies a page (`events::classify_page`), and queues the deliveries
    /// at their simulated times.
    fn classify(&mut self, run: Vec<(MarketEvent, bool, i64)>) {
        if run.is_empty() {
            return;
        }
        let meta: HashMap<i64, (bool, i64)> = run
            .iter()
            .map(|(e, f, t)| (e.publish_seq, (*f, *t)))
            .collect();
        let events: Vec<MarketEvent> = run.into_iter().map(|(e, _, _)| e).collect();
        self.count("eventsRead", events.len() as u64);
        if let Some(index) = &mut self.windows {
            index.ingest(&EventPage {
                head_seq: events.last().map_or(0, |e| e.publish_seq),
                oldest_seq: 0,
                items: events.clone(),
                scanned_seq: None,
                stream_losses: None,
            });
        }
        let classified = crate::events::classify_page(
            &self.request.subscription.trigger,
            events,
            self.windows.as_ref(),
        );
        for (seq, out) in classified {
            // Every classified event comes from `run`; an unknown one keeps
            // the clock and no fallback flag rather than stopping the replay.
            let (fallback, time) = meta.get(&seq).copied().unwrap_or((false, self.clock));
            for mut e in out {
                let gap = e["kind"] == "gap";
                if fallback && !gap {
                    e["orderFallback"] = true.into();
                    self.count("orderFallbacks", 1);
                }
                self.pending.push_back(Pending {
                    event: e,
                    time,
                    gap,
                });
            }
        }
    }

    /// One page of history: gaps placed on the monotone simulated clock,
    /// publications classified between them.
    fn ingest_page(&mut self, items: Vec<Value>) -> std::result::Result<(), String> {
        let times = monotone_clock(
            &items
                .iter()
                .map(|i| i["time"]["ms"].as_i64())
                .collect::<Vec<_>>(),
            self.clock,
        );
        let mut run = Vec::new();
        for (item, clock) in items.into_iter().zip(times) {
            if self.gaps.front().is_some_and(|g| g.0 <= clock) {
                self.classify(std::mem::take(&mut run));
                self.gaps_until(clock);
            }
            self.clock = clock;
            let (event, fallback) = self.publication(item)?;
            run.push((event, fallback, clock));
        }
        self.classify(run);
        Ok(())
    }

    /// Reads one more page of the source.
    async fn fetch(&mut self, engine: &Arc<Engine>) -> Result<()> {
        let page_size = engine.options.replay.page;
        match std::mem::replace(&mut self.source, Source::Done) {
            Source::Done => {}
            // One tick per delivery, as live sends it when on time.
            Source::Interval { mut next, every } => {
                if next < self.request.until_ms {
                    self.pending.push_back(Pending {
                        event: json!({"kind": "interval", "scheduledAt": next}),
                        time: next,
                        gap: false,
                    });
                    self.clock = next;
                    next += every;
                }
                if next < self.request.until_ms {
                    self.source = Source::Interval { next, every };
                }
            }
            Source::Price => {
                let Trigger::PriceVariation {
                    mode,
                    factor,
                    duration_ms,
                    ..
                } = &self.request.subscription.trigger
                else {
                    return Ok(());
                };
                let rule = json!({"mode": mode, "factor": factor, "durationMs": duration_ms});
                let query = self.query(None, 0);
                let page = self
                    .with_retries(engine, || engine.upstream.replay_prices(&query, &rule))
                    .await?;
                self.count_history(page_bytes(&page));
                self.plan_gaps(&page);
                let items = page["items"].as_array().cloned().unwrap_or_default();
                let times = monotone_clock(
                    &items
                        .iter()
                        .map(|i| {
                            i["observedAtMs"]
                                .as_i64()
                                .or_else(|| i["coverageSinceMs"].as_i64())
                        })
                        .collect::<Vec<_>>(),
                    self.clock,
                );
                for (item, time) in items.into_iter().zip(times) {
                    self.gaps_until(time);
                    self.clock = time;
                    self.count("eventsRead", 1);
                    let after = item["publishSeq"].as_i64().unwrap_or(1) - 1;
                    let event = match item["type"].as_str() {
                        Some("signal") if item["invalidated"] != true => {
                            let mut signal = item.clone();
                            if let Some(o) = signal.as_object_mut() {
                                o.remove("type");
                                o.remove("invalidated");
                            }
                            json!({"kind": "priceVariation", "signal": signal})
                        }
                        Some("coverage_gap") => json!({"kind": "gap", "reason": "price_coverage",
                            "after": after, "mint": item["mint"],
                            "coverageSinceMs": item["coverageSinceMs"], "cause": item["reason"]}),
                        _ => continue,
                    };
                    let gap = event["kind"] == "gap";
                    self.pending.push_back(Pending { event, time, gap });
                }
                if page["truncated"] == true {
                    self.pending.push_back(Pending {
                        event: gap_event(
                            "replay_limit",
                            self.clock,
                            self.request.until_ms,
                            self.seq,
                        ),
                        time: self.clock,
                        gap: true,
                    });
                }
                self.gaps_until(i64::MAX);
            }
            Source::Market {
                cursor,
                first,
                next,
            } => {
                let (mut page, bytes) = match next {
                    Some(mut next) => (&mut next.0).await.map_err(|e| {
                        crate::error::Error::Internal(format!("replay page: {e}"))
                    })??,
                    None => {
                        let query = self.query(cursor, page_size);
                        let page = self
                            .with_retries(engine, || engine.upstream.replay_events(&query))
                            .await?;
                        let bytes = page_bytes(&page);
                        (page, bytes)
                    }
                };
                self.count_history(bytes);
                if first {
                    self.plan_gaps(&page);
                }
                for h in page["hours"].as_array().into_iter().flatten() {
                    // An hour listed `prepared: false` was left out because
                    // it holds no row of the window: its rejections are not
                    // the window's.
                    if h["prepared"] == Value::Bool(false) {
                        continue;
                    }
                    if h["normalizationSkipped"].as_u64().unwrap_or(0) > 0 {
                        for t in self.totals.values_mut() {
                            t.1 = false;
                        }
                    }
                }
                let items = match page["items"].take() {
                    Value::Array(items) => items,
                    _ => Vec::new(),
                };
                self.ingest_page(items)
                    .map_err(|e| fault_msg(Kind::Infrastructure, "invalid_history", &e))?;
                match page["nextCursor"].as_str() {
                    Some(c) => {
                        // The next page is read while these deliveries run.
                        let query = self.query(Some(c.to_string()), page_size);
                        let (engine, account, id) =
                            (engine.clone(), self.account.clone(), self.id.clone());
                        let bounds = (self.unrecorded(), self.deadline_ms);
                        let next = tokio::spawn(async move {
                            let page = with_retries(&engine, &account, &id, bounds, || {
                                engine.upstream.replay_events(&query)
                            })
                            .await?;
                            let bytes = page_bytes(&page);
                            Ok((page, bytes))
                        });
                        self.source = Source::Market {
                            cursor: Some(c.to_string()),
                            first: false,
                            next: Some(Prefetch(next)),
                        }
                    }
                    None => self.gaps_until(i64::MAX),
                }
            }
        }
        Ok(())
    }

    /// History read by the source counts in the account's reads (at the
    /// next checkpoint) and in the replay's.
    fn count_history(&mut self, bytes: u64) {
        self.count("historyPages", 1);
        self.count("historyReadBytes", bytes);
        self.history_unrecorded += bytes;
    }

    fn done(&self) -> bool {
        matches!(self.source, Source::Done) && self.pending.is_empty()
    }

    /// The next delivery: up to `batch` events, in order.
    fn take(&mut self, batch: usize) -> Vec<Pending> {
        let mut taken = Vec::new();
        while taken.len() < batch
            && let Some(p) = self.pending.pop_front()
        {
            taken.push(p);
        }
        taken
    }

    /// Stops the replay when it was cancelled or used its CPU or read
    /// budget: checked before every source request, between its retries,
    /// and at every checkpoint.
    fn check(&self, engine: &Engine) -> Result<()> {
        check(
            engine,
            &self.account,
            &self.id,
            self.unrecorded(),
            self.deadline_ms,
        )
    }

    /// The budget of the record at the last checkpoint and what the inline
    /// attempts used since: checked before every inline delivery.
    fn check_budget(&self, engine: &Engine) -> Result<()> {
        duration(engine, self.deadline_ms)?;
        let (cpu, read) = self.unrecorded();
        budget(
            engine,
            self.recorded.0 + cpu,
            self.recorded.1.saturating_add(read),
        )
    }

    async fn with_retries<F, Fut>(&self, engine: &Engine, call: F) -> Result<Value>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = std::result::Result<Value, crate::error::Fault>>,
    {
        with_retries(
            engine,
            &self.account,
            &self.id,
            (self.unrecorded(), self.deadline_ms),
            call,
        )
        .await
    }

    /// Hands over what the inline attempts left in memory, and answers
    /// whether the replay still runs:
    ///
    /// 1. measurements (the account's) and the replay's usage, with the
    ///    history read, in their own transaction: true whatever the replay
    ///    becomes; when it fails, everything goes back to memory for the
    ///    next checkpoint (nothing is lost);
    /// 2. emits and final records to the replay's feed, in the order they
    ///    happened (to the user, never the database);
    /// 3. progress, and the state when `state` is set, in the replay's
    ///    record, after the program's state version is checked (a
    ///    migration stops the replay, as it fails a live execution that
    ///    ran on the previous state version).
    fn checkpoint(&mut self, engine: &Engine, state: bool) -> Result<bool> {
        let (emits, usages, snapshot) = {
            let mut m = ReplayMemory::lock(&self.memory);
            let snapshot = (state && !self.classic).then(|| {
                m.state
                    .iter()
                    .map(|(k, (v, _))| (k.clone(), v.clone()))
                    .collect::<serde_json::Map<String, Value>>()
            });
            m.feed_bytes = 0;
            (
                std::mem::take(&mut m.emits),
                std::mem::take(&mut m.usages),
                snapshot,
            )
        };
        let history = std::mem::take(&mut self.history_unrecorded);
        let (account, id) = (self.account.clone(), self.id.clone());
        let measured = engine.db.tx(|s| {
            for (usage, output, ending) in &usages {
                s.measure(&account, usage, *output, *ending)?;
                s.charge_replay(&id, usage)?;
            }
            if history > 0 {
                s.measure_reads(&account, history)?;
            }
            Ok(())
        });
        if let Err(error) = measured {
            let mut m = ReplayMemory::lock(&self.memory);
            m.usages.splice(0..0, usages);
            m.emits.splice(0..0, emits);
            drop(m);
            self.history_unrecorded += history;
            return Err(error);
        }
        engine
            .feeds
            .push(&id, emits.into_iter().map(|(_, item)| item));
        let run = &*self;
        let record = engine.db.tx(|s| {
            let Some(mut record) = s.replay(&account, &id)? else {
                return Ok(None);
            };
            let program = record["program"].as_str().unwrap_or_default().to_string();
            if s.program(&account, &program)?.map(|p| p.state_version) != Some(run.state_version) {
                return Err(fault(Kind::Program, "state_version_changed").into());
            }
            if let Some(state) = &snapshot {
                s.state_replace(&account, &state_owner(&program, &id), state)?;
            }
            merge_progress(&mut record, run);
            if let Some(last) = &run.last_execution {
                record["lastExecution"] = last.clone().into();
            }
            s.put_replay(&account, &record)?;
            Ok(Some(record))
        })?;
        let Some(record) = record else {
            return Err(fault(Kind::Program, "replay_not_found").into());
        };
        self.recorded = (
            record["usage"]["cpuMs"].as_f64().unwrap_or(0.0),
            record["usage"]["readBytes"].as_u64().unwrap_or(0),
        );
        Ok(record["status"] == "running")
    }
}

/// A final execution record as its feed item.
pub(crate) fn execution_item(job: &Job) -> Value {
    json!({"kind": "execution", "execution": job.to_value()})
}

/// Moves the final records of a replay's queued jobs from the store to its
/// feed (the store only keeps the jobs that still run).
fn forward_jobs(engine: &Engine, account: &str, id: &str) -> Result<()> {
    let jobs = engine.db.tx(|s| s.take_replay_jobs(account, id))?;
    engine.feeds.push(id, jobs.iter().map(execution_item));
    Ok(())
}

/// [`Run::check`] for a page read ahead (it has no `Run`).
fn check(
    engine: &Engine,
    account: &str,
    id: &str,
    unrecorded: (f64, u64),
    deadline_ms: i64,
) -> Result<()> {
    duration(engine, deadline_ms)?;
    let record = engine
        .db
        .read(|s| s.replay(account, id))?
        .ok_or_else(|| fault(Kind::Program, "replay_not_found"))?;
    if record["status"] != "running" {
        return Err(fault(Kind::Program, STOPPED).into());
    }
    let usage = &record["usage"];
    budget(
        engine,
        usage["cpuMs"].as_f64().unwrap_or(0.0) + unrecorded.0,
        usage["readBytes"]
            .as_u64()
            .unwrap_or(0)
            .saturating_add(unrecorded.1),
    )
}

/// The wall-clock bound of a replay (`max_duration_ms`).
fn duration(engine: &Engine, deadline_ms: i64) -> Result<()> {
    if now_ms() >= deadline_ms {
        return Err(fault_msg(
            Kind::Limit,
            "replay_duration_limit",
            &format!(
                "A replay runs at most {} minutes (waits included): split the window",
                engine.options.replay.max_duration_ms / 60_000
            ),
        )
        .into());
    }
    Ok(())
}

fn budget(engine: &Engine, cpu_ms: f64, read: u64) -> Result<()> {
    let limits = &engine.options.replay;
    if cpu_ms >= limits.cpu_ms as f64 || read >= limits.read_bytes {
        return Err(fault_msg(
            Kind::Limit,
            "replay_budget_exhausted",
            "The replay used its CPU or read budget",
        )
        .into());
    }
    Ok(())
}

/// One source request: outages retried a few times, "come back later"
/// answers waited out (up to `source_wait_ms`), the replay checked first.
async fn with_retries<F, Fut>(
    engine: &Engine,
    account: &str,
    id: &str,
    (unrecorded, deadline_ms): ((f64, u64), i64),
    mut call: F,
) -> Result<Value>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = std::result::Result<Value, crate::error::Fault>>,
{
    let mut attempt = 0;
    let mut waited = 0u64;
    loop {
        check(engine, account, id, unrecorded, deadline_ms)?;
        match call().await {
            Ok(v) => return Ok(v),
            Err(f) if f.0.code == REPLAY_WAIT => {
                let ms =
                    f.0.message
                        .parse::<u64>()
                        .unwrap_or(2_000)
                        .clamp(100, 10_000);
                if waited >= engine.options.replay.source_wait_ms {
                    return Err(fault_msg(
                        Kind::Infrastructure,
                        "replay_source_timeout",
                        "token-api did not prepare the history in time",
                    )
                    .into());
                }
                waited += ms;
                tokio::time::sleep(Duration::from_millis(ms)).await;
            }
            Err(f)
                if f.kind() == Kind::Infrastructure
                    && f.0.code != REPLAY_UNAVAILABLE
                    && attempt < 4 =>
            {
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(500 << attempt)).await;
            }
            Err(f) => return Err(Error::Fault(f)),
        }
    }
}

/// The bytes a history page counts for (its JSON).
fn page_bytes(page: &Value) -> u64 {
    serde_json::to_vec(page).map_or(0, |b| b.len() as u64)
}

/// Code of the internal stop of a cancelled replay.
const STOPPED: &str = "replay_stopped";

/// A non-decreasing simulated clock for items in replay order: each item's
/// clock is the earliest time of the items left in the page (so a gap is
/// never delivered before an event that happened before it), never before
/// `start`; items without a time take the previous clock.
fn monotone_clock(times: &[Option<i64>], start: i64) -> Vec<i64> {
    let mut suffix = vec![i64::MAX; times.len()];
    let mut min = i64::MAX;
    for (i, t) in times.iter().enumerate().rev() {
        if let Some(t) = t {
            min = min.min(*t);
        }
        suffix[i] = min;
    }
    let mut clock = start;
    suffix
        .into_iter()
        .map(|m| {
            if m != i64::MAX {
                clock = clock.max(m);
            }
            clock
        })
        .collect()
}

enum Outcome {
    Finished,
    Stopped,
}

async fn drive(mut guard: DriveGuard, request: ReplayRequest) {
    let (engine, account, id) = (
        guard.engine.clone(),
        guard.account.clone(),
        guard.id.clone(),
    );
    let keep = request.keep_storage.clone();
    let mut run = Run::new(account.clone(), id.clone(), request);
    run.deadline_ms = now_ms().saturating_add(engine.options.replay.max_duration_ms as i64);
    let mut outcome = match run_replay(&engine, &mut run).await {
        Err(Error::Fault(f)) if f.0.code == STOPPED => Ok(Outcome::Stopped),
        other => other,
    };
    run.slot = None;
    // What the inline attempts left in memory, whatever the outcome. A
    // replay whose last results could not be handed over did not succeed.
    if let Err(error) = run.checkpoint(&engine, true) {
        log_event(
            "replay_record_error",
            &[("replay", &id), ("message", &error.to_string())],
        );
        if matches!(outcome, Ok(Outcome::Finished)) {
            outcome = Err(error);
        }
    }
    // Final records of queued jobs (the ones that still run stay in the store).
    if let Err(error) = forward_jobs(&engine, &account, &id) {
        log_event(
            "replay_record_error",
            &[("replay", &id), ("message", &error.to_string())],
        );
    }
    // Nothing reaches the account's storage from a replay whose program
    // was deleted meanwhile (its record went with it).
    let exists = matches!(engine.db.read(|s| s.replay(&account, &id)), Ok(Some(_)));
    let kept = match (&outcome, &keep) {
        (Ok(Outcome::Finished), Some(keep)) if exists => {
            Some(keep_storage(&engine, &account, &id, keep).await)
        }
        _ => None,
    };
    {
        let (engine, account, id) = (engine.clone(), account.clone(), id.clone());
        let _ = tokio::task::spawn_blocking(move || drop_storage(&engine, &account, &id)).await;
    }
    let ended = now_ms();
    let result = engine.db.tx(|s| {
        let Some(mut record) = s.replay(&account, &id)? else {
            return Ok(());
        };
        merge_progress(&mut record, &run);
        if let Some(kept) = &kept {
            record["keptStorage"] = kept.clone();
        }
        // The driver has stopped: the slot of a cancelled replay is free now.
        if record["status"] == "cancelling" {
            record["status"] = "cancelled".into();
            record["endedAt"] = ended.into();
        }
        if record["status"] == "running" {
            match &outcome {
                Ok(Outcome::Finished) => record["status"] = "succeeded".into(),
                Ok(Outcome::Stopped) => {}
                Err(error) => {
                    let failure = error.failure();
                    record["status"] = "failed".into();
                    record["error"] = json!({"kind": failure.kind, "code": failure.code,
                        "message": failure.message});
                }
            }
            record["endedAt"] = ended.into();
        }
        s.put_replay(&account, &record)
    });
    if let Err(error) = result {
        log_event(
            "replay_record_error",
            &[("replay", &id), ("message", &error.to_string())],
        );
    }
    engine.feeds.end(&id);
    guard.armed = false;
}

/// Copies what `keepStorage` names from the replay's storage space to the
/// account's (quota of the target area, refused as a whole when it does
/// not fit); answers the record's `keptStorage`.
async fn keep_storage(engine: &Arc<Engine>, account: &str, id: &str, keep: &KeepStorage) -> Value {
    let Some(storage) = engine.storage.clone() else {
        return json!({"copied": false, "error": crate::storage::disabled().failure()});
    };
    let scratch = crate::storage::scratch_account(account, id);
    let (to, keep) = (account.to_string(), keep.clone());
    let copied = tokio::task::spawn_blocking(move || {
        storage.copy_objects(&scratch, keep.from, &to, keep.to, keep.keys.as_deref())
    })
    .await
    .map_err(|e| Error::Internal(format!("storage task: {e}")))
    .and_then(|r| r);
    match copied {
        Ok((objects, bytes)) => json!({"copied": true, "objects": objects, "bytes": bytes}),
        Err(error) => json!({"copied": false, "error": error.failure()}),
    }
}

fn merge_progress(record: &mut Value, run: &Run) {
    if let Some(o) = run.progress.as_object() {
        for (k, v) in o {
            record["progress"][k] = v.clone();
        }
    }
    let (since, until) = (run.request.since_ms, run.request.until_ms);
    record["progress"]["simulatedMs"] = run.clock.into();
    let fraction = if run.done() {
        1.0
    } else {
        ((run.clock - since) as f64 / (until - since) as f64).clamp(0.0, 1.0)
    };
    record["progress"]["fraction"] = fraction.into();
}

/// The last delivery, followed through its continuations, failed for good.
fn delivery_failed(engine: &Engine, account: &str, id: &str) -> Result<Option<String>> {
    engine.db.read(|s| {
        let mut current = id.to_string();
        loop {
            let Some(job) = s.job(account, &current)? else {
                return Ok(None);
            };
            match job.status {
                JobStatus::Continued => {
                    current = job.next_execution_id.clone().unwrap_or_default();
                }
                JobStatus::Failed => {
                    return Ok(Some(
                        job.error
                            .map(|e| format!("{}: {}", e.code, e.message))
                            .unwrap_or_default(),
                    ));
                }
                _ => return Ok(None),
            }
        }
    })
}

/// The version a replay runs: its program (as the store has it now) and code.
fn version_of(engine: &Engine, run: &Run) -> Result<(Program, String, String)> {
    engine.db.read(|s| {
        let record = s
            .replay(&run.account, &run.id)?
            .ok_or_else(|| fault(Kind::Program, "replay_not_found"))?;
        let name = record["program"].as_str().unwrap_or_default().to_string();
        let version = record["version"].as_str().unwrap_or_default().to_string();
        let program = s
            .program(&run.account, &name)?
            .ok_or_else(|| fault(Kind::Program, "program_not_found"))?;
        let code = s.code(&run.account, &name, &version)?;
        Ok((program, version, code))
    })
}

/// How the inline run of one delivery ended.
enum Delivered {
    Done,
    /// The function asked for jobs: this execution (delivery or
    /// continuation) runs again as a queued job.
    NeedsJobs(Box<Job>),
}

fn delivery_error(job: &str, error: &str) -> Error {
    fault_msg(
        Kind::Program,
        "delivery_failed",
        &format!("execution {job} failed: {error}"),
    )
    .into()
}

/// Runs one delivery and its continuations inline, retries included, one
/// attempt at a time in a replay slot of the account.
async fn deliver_inline(
    engine: &Arc<Engine>,
    run: &mut Run,
    job: Job,
    program: &Program,
    code: &str,
    scale: u64,
) -> Result<Delivered> {
    let workflow = job.workflow.clone();
    let delivered = deliver_attempts(engine, run, job, program, code, scale).await;
    // The delivery's budget ends with it (a queued run takes it along).
    if !matches!(delivered, Ok(Delivered::NeedsJobs(_))) {
        ReplayMemory::lock(&run.memory).workflows.remove(&workflow);
    }
    delivered
}

async fn deliver_attempts(
    engine: &Arc<Engine>,
    run: &mut Run,
    mut job: Job,
    program: &Program,
    code: &str,
    scale: u64,
) -> Result<Delivered> {
    loop {
        let slot = match run.slot.take().filter(|s| !s.aborted()) {
            Some(mut slot) => {
                slot.rebind(&job);
                slot
            }
            None => loop {
                // Never a new slot for a replay that was cancelled or ran out.
                run.check(engine)?;
                let mut changes = engine.subscribe_changes();
                if let Some(slot) = engine.enter_inline(&job)? {
                    break slot;
                }
                let _ = tokio::time::timeout(Duration::from_millis(500), changes.changed()).await;
            },
        };
        job.status = JobStatus::Running;
        job.attempt += 1;
        job.started_at = Some(now_ms());
        run.last_execution = Some(job.id.clone());
        let id = job.id.clone();
        let end = crate::attempt::run_inline(
            engine.clone(),
            job,
            program.clone(),
            code,
            run.memory.clone(),
            scale,
            slot.abort.clone(),
        )
        .await;
        if !slot.aborted() {
            run.slot = Some(slot);
        }
        match end {
            InlineEnd::Done(Some(next)) => job = *next,
            InlineEnd::Done(None) => return Ok(Delivered::Done),
            InlineEnd::Retry(ms, again) => {
                job = *again;
                job.status = JobStatus::Queued;
                tokio::time::sleep(Duration::from_millis(ms)).await;
                run.check(engine)?;
            }
            InlineEnd::Failed(f) => {
                return Err(delivery_error(&id, &format!("{}: {}", f.code, f.message)));
            }
            // Cancelled with the replay, or by a forced deployment (live
            // goes on with the next delivery).
            InlineEnd::Cancelled => {
                run.check(engine)?;
                return Ok(Delivered::Done);
            }
            InlineEnd::NeedsJobs(again) => {
                let mut job = *again;
                job.status = JobStatus::Queued;
                job.attempt -= 1;
                job.started_at = None;
                return Ok(Delivered::NeedsJobs(Box::new(job)));
            }
        }
    }
}

async fn run_replay(engine: &Arc<Engine>, run: &mut Run) -> Result<Outcome> {
    let limits = engine.options.replay.clone();
    // `interval`: one tick per delivery, as live.
    let live_batch = engine.options.delivery_batch.max(1);
    let batch = match run.request.subscription.trigger {
        Trigger::Interval { .. } => 1,
        _ => run.request.batch.unwrap_or(live_batch) as usize,
    };
    // Larger batches than live's: argument, output and op limits in
    // proportion (CPU, wall and memory stay live's).
    let scale = (batch as u64).div_ceil(u64::from(live_batch));
    let (program, version, code) = version_of(engine, run)?;
    run.state_version = program.state_version;
    let mut changes = engine.subscribe_changes();
    let mut last: Option<String> = None;
    let mut since_checkpoint = 0u64;
    let mut failed_checkpoints = 0u32;
    // What may wait in memory before it goes to the feed: a fraction of
    // the feed's bound, so that bound holds closely.
    let flush_bytes = FEED_FLUSH_BYTES.min(limits.feed.replay_bytes / 4).max(1);
    let mut checkpointed = now_ms();
    let (account, id) = (run.account.clone(), run.id.clone());
    loop {
        if run.classic {
            let record = engine
                .db
                .read(|s| s.replay(&account, &id))?
                .ok_or_else(|| fault(Kind::Program, "replay_not_found"))?;
            if record["status"] != "running" {
                return Ok(Outcome::Stopped);
            }
            // One delivery at a time: every job of the replay final first.
            if engine.db.read(|s| s.replay_busy(&id))? {
                let _ = tokio::time::timeout(Duration::from_millis(500), changes.changed()).await;
                continue;
            }
            // A delivery that failed for good stops the replay (live pauses the
            // subscription the same way).
            if let Some(job) = &last
                && let Some(error) = delivery_failed(engine, &account, job)?
            {
                return Err(delivery_error(job, &error));
            }
            // Every job of the replay is final: their records go to the user.
            forward_jobs(engine, &account, &id)?;
            run.check(engine)?;
        } else {
            run.check_budget(engine)?;
            let now = now_ms();
            let pending = ReplayMemory::lock(&run.memory).feed_bytes;
            if since_checkpoint >= CHECKPOINT_DELIVERIES
                || now - checkpointed >= CHECKPOINT_MS
                || pending >= flush_bytes
            {
                since_checkpoint = 0;
                checkpointed = now;
                match run.checkpoint(engine, false) {
                    Ok(true) => failed_checkpoints = 0,
                    Ok(false) => return Ok(Outcome::Stopped),
                    // A store outage: everything stayed in memory, the next
                    // checkpoint tries again (a few times, then the replay
                    // fails). A fault (state version changed) stops it.
                    Err(Error::Fault(f)) => return Err(Error::Fault(f)),
                    Err(error) if failed_checkpoints < MAX_FAILED_CHECKPOINTS => {
                        failed_checkpoints += 1;
                        log_event(
                            "replay_checkpoint_error",
                            &[("replay", &id), ("message", &error.to_string())],
                        );
                    }
                    Err(error) => return Err(error),
                }
                run.check_budget(engine)?;
            }
        }
        // The user has not read enough of the feed: the replay waits (its
        // slot freed), then fails if nothing is read for `feed.wait_ms`.
        if !engine.feeds.has_room(&account, &id) {
            run.slot = None;
            let replay = &*run;
            engine
                .feeds
                .wait_room(&account, &id, || replay.check(engine))
                .await?;
        }
        // Waiting for history (an hour being prepared) frees the slot.
        if run.pending.len() < batch && !run.page_ready() {
            run.slot = None;
        }
        while run.pending.len() < batch && !matches!(run.source, Source::Done) {
            run.check(engine)?;
            run.fetch(engine).await?;
        }
        if run.done() {
            return Ok(Outcome::Finished);
        }
        let deliveries = run.progress["deliveries"].as_u64().unwrap_or(0);
        if run.progress["eventsDelivered"].as_u64().unwrap_or(0) >= limits.max_events {
            return Err(fault_msg(
                Kind::Limit,
                "replay_event_limit",
                &format!("A replay delivers at most {} events", limits.max_events),
            )
            .into());
        }
        if deliveries >= limits.max_deliveries {
            return Err(fault_msg(
                Kind::Limit,
                "replay_delivery_limit",
                &format!(
                    "A replay makes at most {} deliveries",
                    limits.max_deliveries
                ),
            )
            .into());
        }
        let mut taken = run.take(batch);
        let clock = taken.last().map_or(run.clock, |p| p.time);
        let delivered = taken.iter().filter(|p| !p.gap).count() as u64;
        // Inline deliveries never go back to the queue: their events move.
        let events: Vec<Value> = if run.classic {
            taken.iter().map(|p| p.event.clone()).collect()
        } else {
            std::mem::take(&mut taken)
                .into_iter()
                .map(|p| p.event)
                .collect()
        };
        let mut args = json!({"kind": "events", "subscription": run.request.name, "events": null,
            "replay": {"id": id, "delivery": deliveries + 1, "clockMs": clock,
                "sinceMs": run.request.since_ms, "untilMs": run.request.until_ms,
                "simulated": true}});
        // Moved in (`json!` would copy every event).
        args["events"] = Value::Array(events);
        let queued = if run.classic {
            None
        } else {
            let job = Job::queued(
                NewJob {
                    id: Some(derived_id(&id, &format!("delivery:{}", deliveries + 1))),
                    account: account.clone(),
                    program: program.name.clone(),
                    version: version.clone(),
                    function: run.request.subscription.function.clone(),
                    args: std::mem::take(&mut args),
                    replay: Some(id.clone()),
                    ..Default::default()
                },
                now_ms(),
            );
            run.count("deliveries", 1);
            run.count("eventsDelivered", delivered);
            since_checkpoint += 1;
            match deliver_inline(engine, run, job, &program, &code, scale).await? {
                Delivered::Done => continue,
                // Children need records in the store: everything in memory
                // goes there, and this replay goes on with queued jobs.
                Delivered::NeedsJobs(job) => {
                    // Queued jobs take their own slots.
                    run.slot = None;
                    if !run.checkpoint(engine, true)? {
                        return Ok(Outcome::Stopped);
                    }
                    run.classic = true;
                    let mut job = *job;
                    // Its limits stay the delivery's (×⌈batchSize / 32⌉).
                    job.scale = scale as u32;
                    Some(job)
                }
            }
        };
        let job_id = queued
            .as_ref()
            .map_or_else(random_id, |j: &Job| j.id.clone());
        let options = engine.options.clone();
        let history = run.history_unrecorded;
        let queued = engine.db.tx(|s| {
            // Read whatever the replay becomes.
            if history > 0 {
                s.measure_reads(&account, history)?;
            }
            let Some(mut record) = s.replay(&account, &id)? else {
                return Ok(false);
            };
            if record["status"] != "running" {
                return Ok(false);
            }
            match &queued {
                Some(job) => {
                    // The workflow of the delivery so far.
                    if let Some(usage) =
                        ReplayMemory::lock(&run.memory).workflows.get(&job.workflow)
                    {
                        s.charge_workflow(
                            job,
                            &crate::store::Charge {
                                attempts: usage.attempts,
                                cpu_ms: usage.cpu,
                                read_bytes: usage.reads as i64,
                                read_ms: usage.read_ms,
                                output_bytes: usage.outputs,
                            },
                        )?;
                    }
                    s.put_job(job)?;
                }
                None => {
                    policy::check_queue(s, &options, &account, 1)?;
                    let mut job = Job::queued(
                        NewJob {
                            id: Some(job_id.clone()),
                            account: account.clone(),
                            program: program.name.clone(),
                            version: version.clone(),
                            function: run.request.subscription.function.clone(),
                            args: args.clone(),
                            replay: Some(id.clone()),
                            ..Default::default()
                        },
                        now_ms(),
                    );
                    job.scale = scale as u32;
                    s.put_job(&job)?;
                    run.count("deliveries", 1);
                    run.count("eventsDelivered", delivered);
                }
            }
            merge_progress(&mut record, run);
            record["lastExecution"] = job_id.clone().into();
            s.put_replay(&account, &record)?;
            Ok(true)
        });
        match queued {
            Ok(true) => run.history_unrecorded = 0,
            // Measured in that transaction too (it committed).
            Ok(false) => {
                run.history_unrecorded = 0;
                return Ok(Outcome::Stopped);
            }
            // The account's queue is full: wait for room, the delivery is retried.
            Err(Error::Fault(f)) if f.0.code == "service_capacity" => {
                // Each event keeps its own simulated time.
                for (i, p) in taken.into_iter().enumerate() {
                    run.pending.insert(i, p);
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
            Err(e) => return Err(e),
        }
        run.last_execution = Some(job_id.clone());
        last = Some(job_id);
        engine.job_changed();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_driver_that_dies_fails_its_replay() {
        use crate::sandbox::{Pool, PoolConfig};
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(crate::store::Db::open(&dir.path().join("f.sqlite")).unwrap());
        let pool = Pool::new(PoolConfig {
            command: "/nonexistent".into(),
            args: Vec::new(),
            run_dir: dir.path().join("run"),
            env: Vec::new(),
            max_processes: 1,
            parallel: 1,
            rss_bytes: 0,
            idle_ms: 60_000,
            hold_ms: 0,
            start_timeout_ms: 1_000,
            rss_sample_ms: 50,
            allow_weak_isolation: true,
            accounts: None,
        });
        let engine = Engine::new(
            db.clone(),
            crate::model::Options::default(),
            crate::testing::FakeUpstream::new(),
            pool,
        )
        .unwrap();
        let record = json!({"id": "r1", "program": "p", "status": "running", "createdAt": 1});
        db.tx(|s| s.put_replay("alice", &record)).unwrap();
        engine.feeds.open("alice", "r1");
        let guard = DriveGuard {
            engine: engine.clone(),
            account: "alice".into(),
            id: "r1".into(),
            armed: true,
        };
        // A panic in the driver task drops the guard while unwinding.
        let task = tokio::spawn(async move {
            let _guard = guard;
            panic!("driver bug");
        });
        assert!(task.await.unwrap_err().is_panic());
        let after = db.read(|s| s.replay("alice", "r1")).unwrap().unwrap();
        assert_eq!(after["status"], "failed");
        assert_eq!(after["error"]["code"], "replay_crashed");
        assert!(after["endedAt"].is_i64());
    }

    #[test]
    fn the_largest_replay_delivery_fits_in_a_frame() {
        let max = max_event_input_bytes(32);
        // ⌈1000 / 32⌉ = 32 times the limit, plus the frame's headroom.
        assert!(max * 32 + FRAME_HEADROOM <= funrun_proto::ipc::MAX_FRAME_BYTES as u64);
        assert!((max + 1024) * 32 + FRAME_HEADROOM > funrun_proto::ipc::MAX_FRAME_BYTES as u64);
        // The default (128 KiB) is far below it.
        assert!(funrun_proto::limits::ExecLimits::default().event_input_bytes <= max);
    }
}
