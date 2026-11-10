//! History replays of hosted functions (`funrun` replays).
//!
//! `GET /internal/v1/replay/events`: the operations and pool events of sealed
//! hours, of up to [`MAX_MINTS`] tokens or of every token, merged in chain
//! order within each hour file (provider order in an hour without a current
//! `order.t2`), hour files in sequence. Items are the JSON of the live
//! publication (`query::operation`, `query::pool_event`).
//!
//! An hour is prepared once per (hour revision, tokens, window): one pass over
//! its blocks (every block for every token, the postings otherwise) writes
//! sorted runs of items to compressed temporary files; pages then merge the
//! runs from a cursor, reading a few frames each. Memory stays bounded by one
//! run under construction ([`RUN_ITEMS`] items); [`cache_hours`] prepared
//! hours are kept (files deleted on eviction).
//!
//! `GET /internal/v1/replay/price-signals`: the live price engine, fresh and
//! private to the request, fed with the same stream on a simulated clock.
use std::collections::{BinaryHeap, HashSet, VecDeque};
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::ops::{Op, Side};
use super::price_signals::{Engine, Factor, Mode, RuleSpec};
use super::query::{self, HOUR, PageKey, Params, api_err};
use crate::thp2::Store;

/// Longest window of one replay request.
pub const MAX_WINDOW_MS: i64 = 7 * 24 * HOUR;
/// Longest window of a price replay (computed in one request).
pub const MAX_PRICE_WINDOW_MS: i64 = 6 * HOUR;
/// Tokens of one request (`mints`); none means every token.
pub const MAX_MINTS: usize = 100;
/// Items of a run kept in memory before it is sorted and written.
pub const RUN_ITEMS: usize = 16_384;
const FRAME_ITEMS: usize = 256;
/// Signals and coverage gaps returned at most by a price replay.
pub const MAX_ITEMS: usize = 10_000;
/// A page stops preparing further hours after this long (it returns a cursor
/// at the next hour), and fails beyond [`MAX_WALL`].
const SOFT_WALL: Duration = Duration::from_secs(20);
const MAX_WALL: Duration = Duration::from_secs(110);

/// Prepared hours kept (`TOKEN_API_REPLAY_CACHE_HOURS`, default 4).
pub fn cache_hours() -> usize {
    std::env::var("TOKEN_API_REPLAY_CACHE_HOURS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4)
        .max(1)
}

struct Frame {
    first: PageKey,
    offset: u64,
    len: u32,
}

struct Run {
    file: File,
    frames: Vec<Frame>,
}

/// One hour, ready to page.
pub struct Prepared {
    id: String,
    pub hour: i64,
    pub ordered: bool,
    pub skipped: u64,
    pub items: u64,
    pub bytes: u64,
    pub build_ms: f64,
    pub blocks_read: u64,
    runs: Vec<Run>,
    paths: Vec<PathBuf>,
}

impl Drop for Prepared {
    fn drop(&mut self) {
        for p in &self.paths {
            let _ = std::fs::remove_file(p);
        }
    }
}

struct Cache {
    dir: PathBuf,
    entries: Mutex<VecDeque<Arc<Prepared>>>,
    /// One preparation at a time: bounded memory and disk bandwidth.
    build: Mutex<()>,
    seq: AtomicU64,
}

fn cache() -> &'static Cache {
    static CACHE: OnceLock<Cache> = OnceLock::new();
    CACHE.get_or_init(|| {
        let root = std::env::var_os("TOKEN_API_REPLAY_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        // Runs of processes that ended (a crash, a restart) are deleted.
        for entry in std::fs::read_dir(&root).into_iter().flatten().flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(pid) = name.strip_prefix("token-api-replay-")
                && (pid == std::process::id().to_string()
                    || !std::path::Path::new("/proc").join(pid).exists())
            {
                let _ = std::fs::remove_dir_all(entry.path());
            }
        }
        let dir = root.join(format!("token-api-replay-{}", std::process::id()));
        Cache {
            dir,
            entries: Mutex::new(VecDeque::new()),
            build: Mutex::new(()),
            seq: AtomicU64::new(0),
        }
    })
}

fn key_text(k: &PageKey) -> String {
    let (h, (slot, tx, ev), line, op) = *k;
    format!("{h},{slot},{tx},{ev},{line},{op}")
}

fn parse_key(t: &str) -> Option<PageKey> {
    let n: Vec<&str> = t.split(',').collect();
    if n.len() != 6 {
        return None;
    }
    Some((
        n[0].parse().ok()?,
        (n[1].parse().ok()?, n[2].parse().ok()?, n[3].parse().ok()?),
        n[4].parse().ok()?,
        n[5].parse().ok()?,
    ))
}

/// Tokens kept by a request: `mints=a,b` (at most [`MAX_MINTS`]), or every token.
fn mints_of(p: &Params) -> Result<Option<HashSet<String>>> {
    let Some(text) = p.get("mints").filter(|t| !t.is_empty()) else {
        return Ok(None);
    };
    let set: HashSet<String> = text.split(',').map(str::to_owned).collect();
    if set.len() > MAX_MINTS || set.iter().any(|m| m.is_empty() || m.len() > 64) {
        bail!(api_err(
            400,
            "invalid_parameter",
            json!({"parameter": "mints", "max": MAX_MINTS})
        ));
    }
    Ok(Some(set))
}

fn scope_id(mints: Option<&HashSet<String>>) -> String {
    match mints {
        None => "all".into(),
        Some(m) => {
            let mut v: Vec<&String> = m.iter().collect();
            v.sort();
            let joined: Vec<&str> = v.iter().map(|s| s.as_str()).collect();
            format!("{:x}", Sha256::digest(joined.join(",")))[..24].to_owned()
        }
    }
}

fn write_run(
    dir: &std::path::Path,
    seq: u64,
    mut items: Vec<(PageKey, Vec<u8>)>,
) -> Result<(Run, PathBuf, u64)> {
    items.sort_by(|a, b| a.0.cmp(&b.0));
    std::fs::create_dir_all(dir)?;
    let path = dir.join(format!("run-{seq}.zst"));
    let mut file = File::options()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .with_context(|| format!("replay run {}", path.display()))?;
    let mut frames = Vec::new();
    let mut offset = 0u64;
    for chunk in items.chunks(FRAME_ITEMS) {
        let mut raw = Vec::new();
        for (k, v) in chunk {
            raw.extend_from_slice(key_text(k).as_bytes());
            raw.push(b'\t');
            raw.extend_from_slice(v);
            raw.push(b'\n');
        }
        let packed = zstd::encode_all(&raw[..], 1)?;
        file.write_all(&packed)?;
        frames.push(Frame {
            first: chunk[0].0,
            offset,
            len: u32::try_from(packed.len())?,
        });
        offset += packed.len() as u64;
    }
    Ok((Run { file, frames }, path, offset))
}

/// The prepared hour of this request (built if needed).
fn prepared(
    s: &mut Store,
    hour: i64,
    mints: Option<&HashSet<String>>,
    window: (i64, i64),
) -> Result<(Arc<Prepared>, bool)> {
    let generation = query::generation(s, hour)?;
    let id = format!(
        "{hour}:{generation}:{}:{}:{}",
        scope_id(mints),
        window.0,
        window.1
    );
    let c = cache();
    let find = || {
        c.entries
            .lock()
            .unwrap()
            .iter()
            .find(|p| p.id == id)
            .cloned()
    };
    if let Some(p) = find() {
        return Ok((p, false));
    }
    let _building = c.build.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(p) = find() {
        return Ok((p, false));
    }
    let start = Instant::now();
    let blocks_before = s.blocks_read;
    let mut runs = Vec::new();
    let mut paths = Vec::new();
    let (mut items, mut bytes) = (0u64, 0u64);
    let mut chunk: Vec<(PageKey, Vec<u8>)> = Vec::new();
    let mut flush = |chunk: &mut Vec<(PageKey, Vec<u8>)>| -> Result<()> {
        if chunk.is_empty() {
            return Ok(());
        }
        let (run, path, size) = write_run(
            &c.dir,
            c.seq.fetch_add(1, Ordering::Relaxed),
            std::mem::take(chunk),
        )?;
        runs.push(run);
        paths.push(path);
        bytes += size;
        Ok(())
    };
    let mut failed = None;
    let (ordered, skipped) = query::replay_hour(s, hour, mints, window, &mut |k, v| {
        items += 1;
        chunk.push((k, serde_json::to_vec(&v)?));
        if chunk.len() >= RUN_ITEMS
            && let Err(e) = flush(&mut chunk)
        {
            failed = Some(e);
        }
        Ok(())
    })?;
    if let Some(e) = failed {
        return Err(e);
    }
    flush(&mut chunk)?;
    let p = Arc::new(Prepared {
        id,
        hour,
        ordered,
        skipped,
        items,
        bytes,
        build_ms: start.elapsed().as_secs_f64() * 1000.0,
        blocks_read: s.blocks_read - blocks_before,
        runs,
        paths,
    });
    let mut entries = c.entries.lock().unwrap();
    entries.push_back(p.clone());
    while entries.len() > cache_hours() {
        entries.pop_front();
    }
    Ok((p, true))
}

/// Items of one run after a key, frame by frame.
struct RunCursor<'a> {
    run: &'a Run,
    frame: usize,
    lines: VecDeque<(PageKey, String)>,
}

impl<'a> RunCursor<'a> {
    fn open(run: &'a Run, after: Option<PageKey>) -> Result<RunCursor<'a>> {
        let frame = match after {
            None => 0,
            Some(a) => run
                .frames
                .partition_point(|f| f.first <= a)
                .saturating_sub(1),
        };
        let mut c = RunCursor {
            run,
            frame,
            lines: VecDeque::new(),
        };
        c.load()?;
        while c
            .lines
            .front()
            .is_some_and(|l| after.is_some_and(|a| l.0 <= a))
        {
            c.lines.pop_front();
            if c.lines.is_empty() {
                c.frame += 1;
                c.load()?;
            }
        }
        Ok(c)
    }
    fn load(&mut self) -> Result<()> {
        let Some(f) = self.run.frames.get(self.frame) else {
            return Ok(());
        };
        let mut packed = vec![0; f.len as usize];
        self.run.file.read_exact_at(&mut packed, f.offset)?;
        let raw = String::from_utf8(zstd::decode_all(&packed[..])?)?;
        for line in raw.lines() {
            let (k, v) = line.split_once('\t').context("replay run line")?;
            self.lines
                .push_back((parse_key(k).context("replay run key")?, v.to_owned()));
        }
        Ok(())
    }
    fn head(&self) -> Option<PageKey> {
        self.lines.front().map(|l| l.0)
    }
    fn pop(&mut self) -> Result<Option<(PageKey, String)>> {
        let item = self.lines.pop_front();
        if self.lines.is_empty() && item.is_some() {
            self.frame += 1;
            self.load()?;
        }
        Ok(item)
    }
}

/// Merges the runs of `p` after `after`; `f` returns false to stop.
fn merge(
    p: &Prepared,
    after: Option<PageKey>,
    f: &mut dyn FnMut(PageKey, String) -> Result<bool>,
) -> Result<bool> {
    let mut cursors = p
        .runs
        .iter()
        .map(|r| RunCursor::open(r, after))
        .collect::<Result<Vec<_>>>()?;
    let mut heap: BinaryHeap<std::cmp::Reverse<(PageKey, usize)>> = cursors
        .iter()
        .enumerate()
        .filter_map(|(i, c)| c.head().map(|k| std::cmp::Reverse((k, i))))
        .collect();
    while let Some(std::cmp::Reverse((_, i))) = heap.pop() {
        let (k, v) = cursors[i].pop()?.context("replay merge")?;
        if let Some(next) = cursors[i].head() {
            heap.push(std::cmp::Reverse((next, i)));
        }
        if !f(k, v)? {
            return Ok(!heap.is_empty());
        }
    }
    Ok(false)
}

fn window(p: &Params, max: i64) -> Result<(i64, i64)> {
    let get = |k: &'static str| {
        p.get(k)
            .and_then(|v| v.parse::<i64>().ok())
            .ok_or_else(|| api_err(400, "invalid_parameter", json!({"parameter": k})))
    };
    let (since, until) = (get("since_ms")?, get("until_ms")?);
    if since < 0 || until <= since || until - since > max {
        bail!(api_err(400, "invalid_window", json!({"maxMs": max})));
    }
    Ok((since, until))
}

/// Stored hour files that may hold rows of the window (a row can sit in the
/// file of a neighbouring hour), ascending.
fn hours_of(s: &Store, (since, until): (i64, i64)) -> Vec<i64> {
    let (a, b) = (since.div_euclid(HOUR) - 1, (until - 1).div_euclid(HOUR) + 1);
    s.hours
        .keys()
        .copied()
        .filter(|h| (a..=b).contains(h))
        .collect()
}

/// Every item of the window, in replay order (one prepared hour after the
/// other); `f` returns false to stop.
fn each(
    s: &mut Store,
    mints: Option<&HashSet<String>>,
    w: (i64, i64),
    start: Instant,
    f: &mut dyn FnMut(&Prepared, Value) -> Result<bool>,
) -> Result<()> {
    for hour in hours_of(s, w) {
        if start.elapsed() > MAX_WALL {
            bail!(api_err(
                429,
                "query_work_limit",
                json!({"hint": "narrow the window"})
            ));
        }
        let (p, _) = prepared(s, hour, mints, w)?;
        let more = merge(&p, None, &mut |_, v| f(&p, serde_json::from_str(&v)?))?;
        if more {
            return Ok(());
        }
    }
    Ok(())
}

/// `GET /internal/v1/replay/events?since_ms&until_ms&mints&cursor&limit`.
pub fn events(s: &mut Store, p: &Params) -> Result<Value> {
    let start = Instant::now();
    let w = window(p, MAX_WINDOW_MS)?;
    let mints = mints_of(p)?;
    let scope = scope_id(mints.as_ref());
    let limit: usize = match p.get("limit").map(|l| l.parse()) {
        None => 500,
        Some(Ok(n)) if (1..=1000).contains(&n) => n,
        _ => bail!(api_err(400, "invalid_limit", json!({"max": 1000}))),
    };
    let bad = || api_err(400, "invalid_cursor", json!({}));
    let cursor: Option<Value> = match p.get("cursor") {
        None => None,
        Some(c) => {
            let v: Value =
                serde_json::from_slice(&B64.decode(c).map_err(|_| bad())?).map_err(|_| bad())?;
            if v["scope"] != scope || v["since"] != w.0 || v["until"] != w.1 {
                bail!(bad());
            }
            Some(v)
        }
    };
    let from_hour = cursor.as_ref().and_then(|c| c["h"].as_i64());
    let after = match cursor.as_ref().map(|c| &c["k"]) {
        Some(Value::String(k)) => Some(parse_key(k).ok_or_else(bad)?),
        _ => None,
    };
    let mut items = Vec::new();
    let mut hours = Vec::new();
    let mut next = None;
    let (mut built, mut build_ms, mut blocks) = (0u64, 0.0f64, 0u64);
    for hour in hours_of(s, w) {
        if from_hour.is_some_and(|h| hour < h) {
            continue;
        }
        let resume = from_hour == Some(hour);
        if resume
            && let Some(g) = cursor.as_ref().and_then(|c| c["g"].as_str())
            && g != query::generation(s, hour)?
        {
            bail!(api_err(
                409,
                "cursor_expired",
                json!({"hint": "the hour was repaired or left retention: restart the replay"})
            ));
        }
        // Enough time spent preparing: resume at this hour (a page may be
        // empty: the caller asks again).
        if start.elapsed() > SOFT_WALL {
            next = Some(json!({"h": hour, "k": null}));
            break;
        }
        if start.elapsed() > MAX_WALL {
            bail!(api_err(
                429,
                "query_work_limit",
                json!({"hint": "narrow the window"})
            ));
        }
        let (prep, new) = prepared(s, hour, mints.as_ref(), w)?;
        if new {
            built += 1;
            build_ms += prep.build_ms;
            blocks += prep.blocks_read;
        }
        hours.push(
            json!({"hour": hour, "ordered": prep.ordered, "operations": prep.items,
            "normalizationSkipped": prep.skipped, "preparedBytes": prep.bytes}),
        );
        let mut last = None;
        let more = merge(&prep, if resume { after } else { None }, &mut |k, v| {
            items.push(serde_json::from_str::<Value>(&v)?);
            last = Some(k);
            Ok(items.len() < limit)
        })?;
        if items.len() >= limit {
            if more {
                next = Some(json!({"h": hour, "k": last.map(|k| key_text(&k))}));
            } else {
                next = Some(json!({"h": hour + 1, "k": null}));
            }
            break;
        }
    }
    let next = next.map(|mut c| {
        let h = c["h"].as_i64().unwrap_or(0);
        c["g"] = query::generation(s, h)
            .map(Value::String)
            .unwrap_or(Value::Null);
        c["scope"] = scope.clone().into();
        c["since"] = w.0.into();
        c["until"] = w.1.into();
        B64.encode(c.to_string())
    });
    let (horizon, sealed) = query::bounds(s);
    let coverage = if cursor.is_none() {
        query::coverage(s, w.0, w.1)?
    } else {
        Value::Null
    };
    Ok(
        json!({"items": items, "nextCursor": next, "hours": hours, "coverage": coverage,
        "retentionHorizonMs": horizon, "sealedUntilMs": sealed,
        "window": {"sinceMs": w.0, "untilMs": w.1},
        "sort": "chain_within_hour",
        "workCost": {"hoursPrepared": built, "prepareMs": build_ms, "blocksRead": blocks,
            "pageMs": start.elapsed().as_secs_f64() * 1000.0}}),
    )
}

/// The engine input of an operation item (`query::operation`): what the
/// price model reads. Reception is the operation time (simulated clock).
fn op_of(item: &Value) -> Option<Op> {
    if item.get("type").is_some() {
        return None;
    }
    let protocol = match item["protocol"].as_str()? {
        "pumpfun" => "pump",
        "pumpswap" => "pump-amm",
        _ => return None,
    };
    let raw = |v: &Value| v.as_str().and_then(|s| s.parse::<i64>().ok());
    let ts = item["time"]["ms"].as_i64()?;
    Some(Op {
        mint: item["mint"].as_str()?.to_owned(),
        pool_id: item["pool"].as_str()?.to_owned(),
        protocol: protocol.to_owned(),
        quote_mint: item["quote"]["mint"].as_str()?.to_owned(),
        trader: item["trader"].as_str().map(str::to_owned),
        side: if item["side"] == "buy" {
            Side::Buy
        } else {
            Side::Sell
        },
        token_raw: raw(&item["token"]["raw"])?,
        quote_raw: raw(&item["quote"]["raw"])?,
        decimals: u8::try_from(item["token"]["decimals"].as_u64()?).ok()?,
        quote_decimals: u8::try_from(item["quote"]["decimals"].as_u64()?).ok()?,
        ts_ms: ts,
        slot: item["order"]["slot"].as_i64().unwrap_or(0),
        op_index: 0,
        ops_in_row: 1,
        signature: None,
        received_ms: Some(ts),
        price: None,
        price_sol: None,
        price_usd: None,
        quote_price_usd: None,
        usd_micro: None,
        market: None,
    })
}

/// `GET /internal/v1/replay/price-signals?since_ms&until_ms&mints&mode&factor&duration_ms`:
/// one token rule per listed token, or one global rule.
pub fn price_signals(s: &mut Store, p: &Params) -> Result<Value> {
    let start = Instant::now();
    let w = window(p, MAX_PRICE_WINDOW_MS)?;
    let mints = mints_of(p)?;
    let mode: Mode = serde_json::from_value(json!(p.get("mode")))
        .map_err(|_| api_err(400, "invalid_parameter", json!({"parameter": "mode"})))?;
    let factor = p
        .get("factor")
        .and_then(|f| Factor::parse(f))
        .ok_or_else(|| api_err(400, "invalid_parameter", json!({"parameter": "factor"})))?;
    let duration_ms = p
        .get("duration_ms")
        .and_then(|d| d.parse().ok())
        .ok_or_else(|| {
            api_err(
                400,
                "invalid_parameter",
                json!({"parameter": "duration_ms"}),
            )
        })?;
    let mut specs: Vec<RuleSpec> = match &mints {
        None => vec![RuleSpec {
            scope: "global".into(),
            mint: None,
            mode,
            factor,
            duration_ms,
        }],
        Some(set) => set
            .iter()
            .map(|m| RuleSpec {
                scope: "token".into(),
                mint: Some(m.clone()),
                mode,
                factor,
                duration_ms,
            })
            .collect(),
    };
    specs.sort_by(|a, b| a.mint.cmp(&b.mint));
    let mut engine = Engine::new(w.0);
    let renew = |engine: &mut Engine, now: i64| -> Result<()> {
        for (i, spec) in specs.iter().enumerate() {
            engine.upsert(&format!("replay-{i}"), spec.clone(), now)?;
        }
        Ok(())
    };
    renew(&mut engine, w.0)?;
    let (mut renewed, mut now) = (w.0, w.0);
    let (mut seq, mut after) = (0i64, 0i64);
    let mut items = Vec::new();
    let mut truncated = false;
    let mut failed = None;
    each(s, mints.as_ref(), w, start, &mut |_, item| {
        seq += 1;
        let Some(op) = op_of(&item) else {
            return Ok(true);
        };
        // A monotonic simulated clock: the latest operation time seen.
        now = now.max(op.ts_ms);
        if now - renewed >= 20_000 {
            if let Err(e) = renew(&mut engine, now) {
                failed = Some(e);
                return Ok(false);
            }
            renewed = now;
        }
        engine.observe(&op, seq, now, 30_000);
        if seq % 1000 == 0 {
            truncated |= drain(&mut engine, &mut after, now, &mut items);
        }
        Ok(!truncated)
    })?;
    if let Some(e) = failed {
        return Err(e);
    }
    truncated |= drain(&mut engine, &mut after, now, &mut items);
    Ok(
        json!({"items": items, "truncated": truncated, "rules": specs,
        "window": {"sinceMs": w.0, "untilMs": w.1}, "simulatedUntilMs": now,
        "coverage": query::coverage(s, w.0, w.1)?,
        "workCost": {"operations": seq, "ms": start.elapsed().as_secs_f64() * 1000.0}}),
    )
}

/// Moves the engine's new signals and gaps to `items`; true when full.
fn drain(engine: &mut Engine, after: &mut i64, now: i64, items: &mut Vec<Value>) -> bool {
    let page = engine.events(*after, MAX_ITEMS, now, None);
    for mut e in page["items"].as_array().cloned().unwrap_or_default() {
        *after = (*after).max(e["publishSeq"].as_i64().unwrap_or(*after));
        // Deterministic: two replays of the same window are equal.
        e["instance"] = "replay".into();
        if items.len() >= MAX_ITEMS {
            return true;
        }
        items.push(e);
    }
    false
}
