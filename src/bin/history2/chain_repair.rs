//! `history2 chain-repair`: the automatic, hourly form of `chain-backfill`.
//!
//! Each sealed hour (once `order-hours` has written its `order.t2`, or
//! [`ORDER_WAIT_MS`] after its end without it) is read once, in order, and
//! its candidates queued (`WORK/queue.jsonl`):
//! * **break**: the reserve chain of a pool breaks between two rows
//!   ([`token_history::chain_check`], the rule of the column reads'
//!   `chainBreak`: pump.fun curve and PumpSwap token reserve, inverted pools
//!   with their fee rule), rows in chain order (block, `txIndex`, line). The
//!   previous row of a pool may be in an earlier hour: the last row of each
//!   pool is kept ([`POOLS_FILE`], [`Config::pool_keep_ms`]), so a pool that
//!   trades again days later closes its break then. Left out as in the
//!   census (`chain-candidates`): a sign flip (the row moved the reserve the
//!   wrong way, nothing missing), a reorder pair (two breaks that cancel
//!   over at most 4 slots), and a break around a phantom row of the pool
//!   (the relanded candidate covers it);
//! * **relanded**: the slots of rows flagged `NOT_FINALIZED` (with their
//!   signatures);
//! * **missedBlock**: inside a break of at most [`MISSED_SPAN`] slots of
//!   the hour, the slots without any row that have a finalized block
//!   (`getBlocks`, one request per break): a block the provider never sent.
//!
//! Then, within a budget of RPC requests per hour (a token bucket,
//! [`Config::requests_per_hour`]), the queued candidates are searched
//! ([`chain_backfill::collect`]) and the transactions found built into the
//! patches ([`chain_backfill::apply`]). A patched hour is asked to be sealed
//! again once its patch has not changed for [`Config::settle_ms`] (several
//! rounds grouped into one seal); only the patches this service wrote are
//! asked (never those of a manual `chain-backfill --no-request`). A
//! candidate that failed [`MAX_ATTEMPTS`] times over at least
//! [`GIVE_UP_MIN_MS`], or is still not done [`GIVE_UP_MAX_MS`] after its
//! first search, or a transaction not built after [`APPLY_GIVE_UP_MS`], is
//! given up (noted); the RPC overloaded or down, the page cap of a break,
//! an archive not published yet are no failures (tried again, spaced out).
//! An hour whose reading fails [`MAX_HOUR_ERRORS`] times over at least
//! [`HOUR_ERROR_SPAN_MS`] is passed (noted in the status) and read again
//! every [`SKIPPED_RETRY_MS`]; an RPC that refuses the client (HTTP 401/403)
//! stops the pass. Everything resumes after a
//! cut: the queue, the journal and the state are files of `WORK`
//! ([`WORK_DIR`]). `WORK/status.json` says where it is.
//!
//! Off unless `TOKEN_HISTORY_CHAIN_REPAIR=on`: the loop then only writes
//! its status.
use super::chain_backfill::{self as cb, Archives, Calls, Candidate, Journal, Request};
use super::*;
use funrun_proto::columns::{SIDE_EVENT, market_flags as mf};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::Duration;
use token_history::chain_check::{ChainEntry, ChainLink, compute_chain};

/// Work directory, in the store (never under `tmp/`).
pub(super) const WORK_DIR: &str = "live/chain-repair";
/// The last row of each pool, for breaks across hours.
const POOLS_FILE: &str = "pools.jsonl.zst";
pub(super) const ENV_ON: &str = "TOKEN_HISTORY_CHAIN_REPAIR";
/// An hour waits this long after its end for its `order.t2`; then it is
/// read without (no relanded candidates).
const ORDER_WAIT_MS: i64 = 3 * HOUR_MS;
/// A missing hour (never sealed) is passed this long after its end, the
/// pools' last rows dropped (a link over it cannot be trusted).
const MISSING_WAIT_MS: i64 = 6 * HOUR_MS;
/// Breaks of at most this many slots are looked through for missed blocks.
const MISSED_SPAN: u64 = 300;
/// Missed blocks queued per hour at most (a whole block is a large answer).
const MISSED_PER_HOUR: usize = 24;
/// Failures of a candidate before it is given up (and at least
/// [`GIVE_UP_MIN_MS`] after its first search).
const MAX_ATTEMPTS: u32 = 3;
const GIVE_UP_MIN_MS: i64 = 6 * HOUR_MS;
/// A candidate still not done this long after its first search (waiting
/// for a passing cause) is given up.
const GIVE_UP_MAX_MS: i64 = 48 * HOUR_MS;
/// Wait before a candidate not done is searched again: doubled at each
/// round, up to [`RETRY_MAX_MS`].
const RETRY_MS: i64 = 10 * 60_000;
const RETRY_MAX_MS: i64 = 2 * HOUR_MS;
/// Failed readings of an hour before it is passed, at least
/// [`HOUR_ERROR_SPAN_MS`] apart from first to last; a passed hour is read
/// again every [`SKIPPED_RETRY_MS`] (on its own, without the pools' links
/// over it) until it is [`CACHE_KEEP_MS`] old.
const MAX_HOUR_ERRORS: u32 = 3;
const HOUR_ERROR_SPAN_MS: i64 = 30 * 60_000;
const SKIPPED_RETRY_MS: i64 = 6 * HOUR_MS;
/// A transaction found but not built this long after its block is given up.
const APPLY_GIVE_UP_MS: i64 = 48 * HOUR_MS;
/// Pages of 1,000 signatures read per break (the census's long breaks are
/// cold pools: a few pages).
const MAX_PAGES: usize = 10;
/// Candidates queued at most: past it, an hour's candidates are dropped
/// (counted; a lasting provider fault needs a manual backfill).
const MAX_QUEUE: usize = 50_000;
/// Hours detected per pass at most (the rest at the next one).
const HOURS_PER_PASS: usize = 12;
/// Work files rewritten when larger.
const JOURNAL_COMPACT_BYTES: u64 = 32 << 20;
const RPC_LOG_MAX_BYTES: u64 = 64 << 20;
/// Cached transactions and block lists kept this long.
const CACHE_KEEP_MS: i64 = 7 * 24 * HOUR_MS;

#[derive(Clone, Debug)]
pub(super) struct Config {
    pub requests_per_hour: f64,
    pub pool_keep_ms: i64,
    pub settle_ms: i64,
    pub max_pages: usize,
    pub hours_per_pass: usize,
    pub archive_cap: u64,
    /// No downloads nor live RPC (tests): fixtures and local archives only.
    pub offline: bool,
    pub fixtures: Vec<std::path::PathBuf>,
    pub archive_files: HashMap<String, std::path::PathBuf>,
    pub rpc_interval: Duration,
    /// RPC URLs in place of the environment's (tests: a live RPC even
    /// `offline`).
    pub rpc_urls: Vec<String>,
}

impl Config {
    fn from_env(a: &Args) -> Result<Config> {
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());
        let num = |k: &str, flag: &str, d: f64| -> Result<f64> {
            match a.opt(flag).map(str::to_owned).or_else(|| env(k)) {
                Some(v) => v
                    .trim()
                    .parse()
                    .with_context(|| format!("{k} / {flag}: {v}")),
                None => Ok(d),
            }
        };
        let keyed = env("CHAIN_RPC_URLS").is_some();
        Ok(Config {
            requests_per_hour: num(
                "TOKEN_HISTORY_CHAIN_REPAIR_RPH",
                "--requests-per-hour",
                1200.0,
            )?,
            pool_keep_ms: (num(
                "TOKEN_HISTORY_CHAIN_REPAIR_POOL_HOURS",
                "--pool-hours",
                72.0,
            )? * HOUR_MS as f64) as i64,
            settle_ms: (num(
                "TOKEN_HISTORY_CHAIN_REPAIR_SETTLE_MIN",
                "--settle-min",
                120.0,
            )? * 60_000.0) as i64,
            max_pages: MAX_PAGES,
            hours_per_pass: HOURS_PER_PASS,
            archive_cap: (num(
                "TOKEN_HISTORY_CHAIN_REPAIR_CACHE_GB",
                "--archive-cache-gb",
                3.0,
            )? * (1u64 << 30) as f64) as u64,
            offline: false,
            fixtures: Vec::new(),
            archive_files: HashMap::new(),
            rpc_interval: Duration::from_millis(if keyed { 120 } else { 300 }),
            rpc_urls: Vec::new(),
        })
    }
}

// ---- rows as the chain check reads them --------------------------------------

/// One operation of a row ([`ChainEntry`]), kept as the pool's last row.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct Op {
    line: u64,
    ts: i64,
    side: u8,
    protocol: u8,
    token_raw: u64,
    quote_raw: u64,
    event: u8,
    reserves: Option<(u64, u64)>,
    vqs: Option<i64>,
    pool_fee_bps: Option<f64>,
    route_fee_bps: Option<f64>,
    inverted: bool,
    #[serde(skip)]
    pool: u32,
    #[serde(skip)]
    flags: u16,
    #[serde(skip)]
    link: Option<ChainLink>,
}

impl ChainEntry for Op {
    fn line(&self) -> u64 {
        self.line
    }
    fn time_ms(&self) -> i64 {
        self.ts
    }
    fn pool(&self) -> u32 {
        self.pool
    }
    fn side(&self) -> u8 {
        self.side
    }
    fn protocol(&self) -> u8 {
        self.protocol
    }
    fn token_raw(&self) -> u64 {
        self.token_raw
    }
    fn quote_raw(&self) -> u64 {
        self.quote_raw
    }
    fn event(&self) -> u8 {
        self.event
    }
    fn reserves(&self) -> Option<(u64, u64)> {
        self.reserves
    }
    fn virtual_quote_signed(&self) -> Option<i64> {
        self.vqs
    }
    fn pool_fee_bps(&self) -> f64 {
        self.pool_fee_bps.unwrap_or(f64::NAN)
    }
    fn route_fee_bps(&self) -> f64 {
        self.route_fee_bps.unwrap_or(f64::NAN)
    }
    fn inverted(&self) -> bool {
        self.inverted
    }
    fn has_market(&self) -> bool {
        true
    }
    fn add_flags(&mut self, bits: u16) {
        self.flags |= bits;
    }
    fn chain_link(&mut self, link: ChainLink) {
        self.link = Some(link);
    }
}

/// A provider row of a Pump pool: where it is, and its operations.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct PoolRow {
    /// The stored hour of the row.
    #[serde(default)]
    hour: i64,
    pool: String,
    mint: String,
    slot: u64,
    tx_index: Option<u64>,
    ms: i64,
    sig: Option<String>,
    decimals: u8,
    ops: Vec<Op>,
}

fn bps(row: &Value, k: &str) -> Option<f64> {
    let v = row.get(k)?;
    let x = match v {
        Value::Number(n) => n.as_f64()?,
        Value::String(s) => s.parse().ok()?,
        _ => return None,
    };
    Some(x * 10_000.0)
}

/// The row as [`compute_chain`] reads it (as the column reads do, events
/// with their trades), `None` for a row of no Pump pool or without amounts.
fn pool_row(row: &Value) -> Option<PoolRow> {
    use token_history::serve::ops;
    let protocol = row["pool"]
        .as_str()
        .and_then(token_history::pumpapi::protocol_code)?;
    if protocol > 1 {
        return None;
    }
    let line = line_of(row)?;
    let (pool, mint) = (row["poolId"].as_str()?, row["mint"].as_str()?);
    let (slot, ms) = (row["block"].as_u64()?, row["timestamp"].as_i64()?);
    let quote = row["quoteMint"].as_str()?;
    let dec_t = u8::try_from(row["decimals"].as_u64()?).ok()?;
    let dec_q = ops::quote_decimals(row, quote)?;
    let raw = |k: &str, d: u8| row.get(k).and_then(|v| ops::raw_units(v, d));
    let reserves = match (raw("tokensInPool", dec_t), raw("quoteInPool", dec_q)) {
        (Some(t), Some(q)) => Some((t as u64, q as u64)),
        _ => None,
    };
    let vq = if protocol == 0 {
        "vQuoteInBondingCurve"
    } else {
        "virtualQuoteInPool"
    };
    let base = Op {
        line,
        ts: ms,
        side: SIDE_EVENT,
        protocol,
        token_raw: 0,
        quote_raw: 0,
        event: mf::EVENT_NONE,
        reserves,
        vqs: row.get(vq).and_then(|v| ops::signed_raw_units(v, dec_q)),
        pool_fee_bps: bps(row, "poolFeeRate"),
        route_fee_bps: bps(row, "solRouteFeeRate"),
        inverted: protocol == 1
            && row.get("virtualTokensInPool").is_some()
            && row.get("virtualQuoteInPool").is_none(),
        pool: 0,
        flags: 0,
        link: None,
    };
    let mut out = Vec::new();
    if let Some(kind) = ops::pool_event_code(row) {
        let (t, q) = if kind == mf::EVENT_CREATE {
            (0, 0)
        } else {
            let (_, t, q) = ops::event_total(row, dec_t, dec_q);
            (t as u64, q as u64)
        };
        out.push(Op {
            event: kind,
            token_raw: t,
            quote_raw: q,
            ..base.clone()
        });
    }
    let breakdown = row["breakdown"].as_array();
    for (i, t, q, _, _) in ops::row_amounts(row) {
        let side = match breakdown
            .and_then(|b| b.get(i as usize))
            .and_then(|o| o["action"].as_str())
        {
            Some("buy") => 0,
            Some("sell") => 1,
            _ => continue,
        };
        out.push(Op {
            side,
            token_raw: t as u64,
            quote_raw: q as u64,
            ..base.clone()
        });
    }
    if out.is_empty() {
        return None;
    }
    Some(PoolRow {
        hour: 0,
        pool: pool.to_owned(),
        mint: mint.to_owned(),
        slot,
        tx_index: row["txIndex"].as_u64(),
        ms,
        sig: row["signature"].as_str().map(str::to_owned),
        decimals: dec_t,
        ops: out,
    })
}

/// Whether a row sets the pool's last state for the next check, as
/// [`compute_chain`] keeps it: `Some(true)` it does, `Some(false)` it
/// clears it (no reserves), `None` it leaves it (fee distribution).
fn sets_state(r: &PoolRow) -> Option<bool> {
    if r.ops.iter().all(|o| o.event >= mf::EVENT_FEE_HOLDERS) {
        return None;
    }
    Some(r.ops[0].reserves.is_some())
}

// ---- detection ----------------------------------------------------------------------

/// What the reading of one hour gave.
#[derive(Default, Debug, serde::Serialize)]
pub(super) struct HourCounts {
    pub rows: u64,
    pub breaks: u64,
    pub cross_hour: u64,
    pub sign_flips: u64,
    /// Breaks within 2e-3 tokens (the census's tolerance: rounding).
    pub tiny: u64,
    pub reorders: u64,
    pub near_phantoms: u64,
    pub without_signature: u64,
    pub phantom_rows: u64,
    pub relanded_slots: u64,
    pub missed_blocks: u64,
    /// Missed blocks found past [`MISSED_PER_HOUR`] (dropped).
    pub missed_dropped_cap: u64,
    /// Short breaks not looked through: past the cap, or out of budget.
    pub missed_spans_skipped_cap: u64,
    pub missed_spans_skipped_budget: u64,
    pub order: bool,
}

/// A break between two rows of a pool (`prev` may be the pool's last row
/// from an earlier hour).
struct Brk {
    prev: PoolRow,
    next: PoolRow,
    residual: i128,
    delta: i128,
    cross: bool,
}

/// The breaks of one mint's rows (chain order), after `seeds` (the pools'
/// last rows of earlier hours); updates `seeds`.
fn mint_breaks(rows: &mut [PoolRow], seeds: &mut HashMap<String, PoolRow>) -> Vec<Brk> {
    rows.sort_by_key(|r| (r.slot, r.tx_index.unwrap_or(u64::MAX), r.ops[0].line));
    let mut ids: HashMap<&str, u32> = HashMap::new();
    for r in rows.iter() {
        let n = ids.len() as u32;
        ids.entry(r.pool.as_str()).or_insert(n);
    }
    // Seeds first, under lines no row of the hour has.
    let mut owners: Vec<(bool, usize)> = Vec::new();
    let mut entries: Vec<Op> = Vec::new();
    let mut seeded: Vec<PoolRow> = Vec::new();
    for (pool, &id) in &ids {
        if let Some(s) = seeds.get(*pool) {
            let line = u64::MAX - seeded.len() as u64;
            for o in &s.ops {
                entries.push(Op {
                    line,
                    pool: id,
                    ..o.clone()
                });
                owners.push((true, seeded.len()));
            }
            let mut s = s.clone();
            for o in &mut s.ops {
                o.line = line;
            }
            seeded.push(s);
        }
    }
    for (k, r) in rows.iter().enumerate() {
        let id = ids[r.pool.as_str()];
        for o in &r.ops {
            entries.push(Op {
                pool: id,
                flags: 0,
                link: None,
                ..o.clone()
            });
            owners.push((false, k));
        }
    }
    compute_chain(&mut entries, true);
    let by_line: HashMap<u64, (bool, usize)> = entries
        .iter()
        .zip(&owners)
        .map(|(e, o)| (e.line, *o))
        .collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < entries.len() {
        let e = &entries[i];
        let (seed, k) = owners[i];
        let mut j = i + 1;
        while j < entries.len() && entries[j].line == e.line {
            j += 1;
        }
        if !seed
            && e.flags & mf::CHAIN_BREAK != 0
            && let Some(l) = e.link
            && let Some(&(ps, pk)) = by_line.get(&l.prev_line)
        {
            out.push(Brk {
                prev: if ps {
                    seeded[pk].clone()
                } else {
                    rows[pk].clone()
                },
                next: rows[k].clone(),
                residual: l.residual,
                delta: l.delta,
                cross: ps,
            });
        }
        i = j;
    }
    // The pools' last state after these rows.
    for r in rows.iter() {
        match sets_state(r) {
            Some(true) => {
                let mut s = r.clone();
                for o in &mut s.ops {
                    o.flags = 0;
                    o.link = None;
                }
                seeds.insert(r.pool.clone(), s);
            }
            Some(false) => {
                seeds.remove(&r.pool);
            }
            None => {}
        }
    }
    out
}

/// 2e-3 of a token (the census's tolerance), at least 2 raw units.
fn tolerance(decimals: u8) -> i128 {
    (2 * 10i128.pow(u32::from(decimals))) / 1000 + 2
}

/// A sign flip: the row moved the reserve by its amount the other way
/// (`residual` = −2 × its own move), nothing missing. Inverted pools' fees
/// (tens of bps) are allowed.
fn sign_flip(b: &Brk) -> bool {
    let tol = tolerance(b.next.decimals) + b.delta.abs() / 100 * i128::from(b.next.ops[0].inverted);
    b.delta != 0 && (b.residual + 2 * b.delta).abs() <= tol
}

/// Breaks of one pool that cancel out: the provider's order of two rows
/// within a few slots, nothing missing (both left out).
fn reorder_pairs(breaks: &[Brk]) -> HashSet<usize> {
    let mut out = HashSet::new();
    for i in 1..breaks.len() {
        let (a, c) = (&breaks[i - 1], &breaks[i]);
        if out.contains(&(i - 1)) || a.next.pool != c.next.pool {
            continue;
        }
        let tol = tolerance(a.next.decimals).max(a.residual.abs() / 1_000_000_000);
        if a.next.ops[0].line == c.prev.ops[0].line
            && !c.cross
            && (a.residual + c.residual).abs() <= tol
            && c.next.slot.saturating_sub(a.prev.slot) <= 4
        {
            out.insert(i - 1);
            out.insert(i);
        }
    }
    out
}

/// The candidates of one stored hour; `seeds` updated. `finalized_in`
/// lists the slots of a range with a finalized block (`None`: no RPC, no
/// missed-block search).
fn detect_hour(
    store: &mut Store,
    dir: &Path,
    h: i64,
    seeds: &mut HashMap<String, PoolRow>,
    finalized_in: &mut dyn FnMut(u64, u64) -> Result<Option<Vec<u64>>>,
) -> Result<(Vec<Candidate>, HourCounts)> {
    let mut counts = HourCounts::default();
    // Only rows of earlier hours link (an hour read again after a cut
    // would otherwise follow its own last rows).
    seeds.retain(|_, s| s.hour < h);
    let files = store.hour_files(h)?.context("hour not stored")?;
    let name = files.name.clone();
    // Phantom rows (`NOT_FINALIZED`) when the hour's order is current.
    let mut order = None;
    if token_history::order::hour::has_current_order(dir, &files.row, false)
        && let Some(f) = token_history::order::OrderFile::open_hour(dir, &name)?
    {
        order = Some(token_history::order::OrderReader::new(f));
    }
    counts.order = order.is_some();
    let mut slots: HashSet<u64> = HashSet::new();
    let mut phantoms: BTreeMap<u64, BTreeSet<String>> = BTreeMap::new();
    let mut phantom_pools: Vec<(String, u64)> = Vec::new();
    let mut unsigned_phantom = false;
    let mut breaks: Vec<Brk> = Vec::new();
    let mut mint_rows: Vec<PoolRow> = Vec::new();
    let mut flush = |rows: &mut Vec<PoolRow>, breaks: &mut Vec<Brk>| {
        if !rows.is_empty() {
            breaks.extend(mint_breaks(rows, seeds));
            rows.clear();
        }
    };
    let blocks = files.blocks.clone();
    for b in &blocks {
        let (start, rows) = store.block(h, b.id)?;
        for (k, row) in rows.iter().enumerate() {
            counts.rows += 1;
            if let Some(s) = row["block"].as_u64() {
                slots.insert(s);
            }
            if let Some(o) = order.as_mut()
                && o.get(start + k as u32)?.flags & token_history::order::flags::NOT_FINALIZED != 0
            {
                counts.phantom_rows += 1;
                if let Some(s) = row["block"].as_u64() {
                    match row["signature"].as_str() {
                        Some(g) => {
                            phantoms.entry(s).or_default().insert(g.to_owned());
                        }
                        None => {
                            phantoms.entry(s).or_default();
                            unsigned_phantom = true;
                        }
                    }
                    if let Some(p) = row["poolId"].as_str() {
                        phantom_pools.push((p.to_owned(), s));
                    }
                }
                continue;
            }
            let Some(mut r) = pool_row(row) else { continue };
            r.hour = h;
            if mint_rows.last().is_some_and(|l| l.mint != r.mint) {
                flush(&mut mint_rows, &mut breaks);
            }
            mint_rows.push(r);
        }
    }
    flush(&mut mint_rows, &mut breaks);
    // Grouped by pool, in chain order (reorder pairs are consecutive).
    breaks.sort_by(|a, b| {
        (&a.next.pool, a.next.slot, a.next.ops[0].line).cmp(&(
            &b.next.pool,
            b.next.slot,
            b.next.ops[0].line,
        ))
    });
    let reorders = reorder_pairs(&breaks);
    let mut out = Vec::new();
    let mut spans: Vec<(u64, u64)> = Vec::new();
    for (i, b) in breaks.iter().enumerate() {
        counts.breaks += 1;
        counts.cross_hour += u64::from(b.cross);
        if reorders.contains(&i) {
            counts.reorders += 1;
            continue;
        }
        if b.residual.abs() <= tolerance(b.next.decimals) {
            counts.tiny += 1;
            continue;
        }
        if sign_flip(b) {
            counts.sign_flips += 1;
            continue;
        }
        if phantom_pools
            .iter()
            .any(|(p, s)| *p == b.next.pool && (b.prev.slot..=b.next.slot).contains(s))
        {
            counts.near_phantoms += 1;
            continue;
        }
        let (Some(ps), Some(ns)) = (&b.prev.sig, &b.next.sig) else {
            counts.without_signature += 1;
            continue;
        };
        if b.prev.slot > b.next.slot || ps == ns {
            continue;
        }
        if !b.cross && b.next.slot - b.prev.slot <= MISSED_SPAN && b.next.slot > b.prev.slot + 1 {
            spans.push((b.prev.slot + 1, b.next.slot - 1));
        }
        out.push(Candidate::Break {
            hour: b.prev.ms.div_euclid(HOUR_MS),
            mint: b.next.mint.clone(),
            pool: b.next.pool.clone(),
            prev_slot: b.prev.slot,
            next_slot: b.next.slot,
            prev_sig: ps.clone(),
            next_sig: ns.clone(),
            prev_ms: Some(b.prev.ms),
            reserve_diff: Some(b.residual as f64 / 10f64.powi(i32::from(b.next.decimals))),
        });
    }
    // Missed blocks: slots inside short breaks without any row of the hour
    // that have a finalized block.
    spans.sort_unstable();
    let mut merged: Vec<(u64, u64)> = Vec::new();
    for (a, z) in spans {
        match merged.last_mut() {
            Some(l) if a <= l.1 + 1 => l.1 = l.1.max(z),
            _ => merged.push((a, z)),
        }
    }
    let mut missed = BTreeSet::new();
    let open: Vec<(u64, u64)> = merged
        .into_iter()
        .filter(|(a, z)| !(*a..=*z).all(|s| slots.contains(&s)))
        .collect();
    for (i, &(a, z)) in open.iter().enumerate() {
        let rest = (open.len() - i) as u64;
        if missed.len() >= MISSED_PER_HOUR {
            counts.missed_spans_skipped_cap += rest;
            break;
        }
        let Some(fin) = finalized_in(a, z)? else {
            counts.missed_spans_skipped_budget += rest;
            break;
        };
        for s in fin {
            if (a..=z).contains(&s) && !slots.contains(&s) && !missed.contains(&s) {
                if missed.len() < MISSED_PER_HOUR {
                    missed.insert(s);
                } else {
                    counts.missed_dropped_cap += 1;
                }
            }
        }
    }
    counts.missed_blocks = missed.len() as u64;
    out.extend(missed.into_iter().map(|slot| Candidate::MissedBlock {
        hour: Some(h),
        slot,
    }));
    counts.relanded_slots = phantoms.len() as u64;
    for (slot, sigs) in phantoms {
        out.push(Candidate::Relanded {
            hour: h,
            skipped_slot: slot,
            // Without signatures (dropped from the store): the phantom
            // rows of the hour's archive.
            signatures: (!unsigned_phantom).then(|| sigs.into_iter().collect()),
        });
    }
    Ok((out, counts))
}

// ---- state ----------------------------------------------------------------------

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct State {
    /// Next hour to read.
    next_hour: Option<i64>,
    /// Searches of the candidates not done, by key.
    #[serde(default)]
    tries: BTreeMap<String, Tries>,
    /// Failed readings by hour (cleared once read), and when the first was.
    #[serde(default)]
    hour_errors: BTreeMap<i64, u32>,
    #[serde(default)]
    hour_error_first: BTreeMap<i64, i64>,
    /// Hours passed after their failures: when each is read again.
    #[serde(default)]
    skipped: BTreeMap<i64, i64>,
    #[serde(default)]
    hours_passed: u64,
    /// Hours whose patch this service changed and has not asked to seal.
    #[serde(default)]
    patched_hours: BTreeSet<i64>,
    /// By hour, the signatures of the patch rows this service may ask a
    /// seal for: those it wrote, and those of a patch already asked before
    /// it merged into it. A patch with any other row (a manual
    /// `chain-backfill --no-request`) is not asked by the service.
    #[serde(default)]
    own: BTreeMap<i64, BTreeSet<String>>,
    #[serde(default)]
    missed_dropped_cap: u64,
    #[serde(default)]
    missed_spans_skipped_cap: u64,
    #[serde(default)]
    missed_spans_skipped_budget: u64,
    /// Request tokens left and when they were counted.
    #[serde(default)]
    tokens: f64,
    #[serde(default)]
    tokens_ms: i64,
    /// Counts of the last hours read, by hour name.
    #[serde(default)]
    hours: BTreeMap<String, Value>,
    #[serde(default)]
    given_up: u64,
    #[serde(default)]
    dropped_queue_full: u64,
}

/// The searches of one candidate not done.
#[derive(Default, Clone, serde::Serialize, serde::Deserialize)]
struct Tries {
    first_ms: i64,
    failures: u32,
    waits: u32,
    /// Not searched again before.
    retry_ms: i64,
}

fn read_json<T: serde::de::DeserializeOwned + Default>(p: &Path) -> Result<T> {
    match fs::read(p) {
        Ok(raw) => Ok(serde_json::from_slice(&raw)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(T::default()),
        Err(e) => Err(e.into()),
    }
}

fn write_atomic(p: &Path, data: &[u8]) -> Result<()> {
    let tmp = p.with_extension(format!("tmp{}", std::process::id()));
    fs::write(&tmp, data)?;
    File::open(&tmp)?.sync_all()?;
    fs::rename(&tmp, p)?;
    Ok(())
}

fn read_pools(work: &Path) -> Result<HashMap<String, PoolRow>> {
    let raw = match fs::read(work.join(POOLS_FILE)) {
        Ok(r) => zstd::stream::decode_all(&r[..])?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(e) => return Err(e.into()),
    };
    let mut out = HashMap::new();
    for l in raw.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
        let r: PoolRow = serde_json::from_slice(l)?;
        out.insert(r.pool.clone(), r);
    }
    Ok(out)
}

fn write_pools(work: &Path, pools: &HashMap<String, PoolRow>) -> Result<()> {
    let mut raw = Vec::new();
    for r in pools.values() {
        serde_json::to_writer(&mut raw, r)?;
        raw.push(b'\n');
    }
    write_atomic(
        &work.join(POOLS_FILE),
        &zstd::stream::encode_all(&raw[..], 3)?,
    )
}

fn read_queue(work: &Path) -> Result<Vec<Candidate>> {
    let text = match fs::read_to_string(work.join("queue.jsonl")) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut out = Vec::new();
    for l in text.lines().filter(|l| !l.trim().is_empty()) {
        // A line cut by a crash is dropped (its hour is not read again).
        if let Ok(c) = serde_json::from_str::<Value>(l)
            .map_err(anyhow::Error::from)
            .and_then(|v| cb::parse_candidate(&v))
        {
            out.push(c);
        }
    }
    Ok(out)
}

fn write_queue(work: &Path, q: &[Candidate]) -> Result<()> {
    let mut raw = String::new();
    let mut seen = HashSet::new();
    for c in q {
        if seen.insert(c.key()) {
            raw.push_str(&c.to_json().to_string());
            raw.push('\n');
        }
    }
    write_atomic(&work.join("queue.jsonl"), raw.as_bytes())
}

// ---- one pass -------------------------------------------------------------------

/// What the reading of one hour gave.
enum HourRead {
    /// Its `order.t2` not written yet: waits.
    WaitsOrder,
    /// The RPC down: read again at the next pass (no failure).
    RpcDown(String),
    Read(Vec<Candidate>, HourCounts),
}

/// Reads hour `h` (see [`detect_hour`]); `budget` says whether a request
/// may still be made.
fn read_hour(
    store: &mut Store,
    dir: &Path,
    calls: &mut Calls,
    h: i64,
    now: i64,
    seeds: &mut HashMap<String, PoolRow>,
    budget: &dyn Fn(&Calls) -> bool,
) -> Result<HourRead> {
    let row = token_history::thp2::hour_row(&store.db, h)?.context("hour row")?;
    let ordered = token_history::order::hour::has_current_order(dir, &row, false);
    if !ordered && now < (h + 1) * HOUR_MS + ORDER_WAIT_MS {
        return Ok(HourRead::WaitsOrder);
    }
    let mut rpc_down: Option<String> = None;
    let mut finalized = |a: u64, z: u64| -> Result<Option<Vec<u64>>> {
        if !budget(calls) {
            return Ok(None);
        }
        match calls.finalized_blocks(a, z) {
            Ok(b) => Ok(Some(b)),
            Err(e) if cb::is_passing(&e) => {
                rpc_down = Some(format!("{e:#}"));
                Ok(None)
            }
            Err(e) => Err(e),
        }
    };
    let (cands, counts) = detect_hour(store, dir, h, seeds, &mut finalized)?;
    Ok(match rpc_down {
        Some(m) => HourRead::RpcDown(m),
        None => HourRead::Read(cands, counts),
    })
}

/// The candidates of an hour read queued (unless the queue is full), its
/// counts kept in the state.
fn take_hour(
    st: &mut State,
    queue: &mut Vec<Candidate>,
    name: &str,
    cands: Vec<Candidate>,
    counts: &HourCounts,
    t0: Instant,
) -> Result<()> {
    st.missed_dropped_cap += counts.missed_dropped_cap;
    st.missed_spans_skipped_cap += counts.missed_spans_skipped_cap;
    st.missed_spans_skipped_budget += counts.missed_spans_skipped_budget;
    let mut c = serde_json::to_value(counts)?;
    c["candidates"] = cands.len().into();
    if queue.len() + cands.len() > MAX_QUEUE {
        c["dropped_queue_full"] = cands.len().into();
        st.dropped_queue_full += cands.len() as u64;
    } else {
        queue.extend(cands);
    }
    c["seconds"] = t0.elapsed().as_secs_f64().into();
    eprintln!("{}", json!({"chain_repair_hour": name, "counts": c}));
    st.hours.insert(name.to_owned(), c);
    while st.hours.len() > 72 {
        let first = st.hours.keys().next().cloned().unwrap();
        st.hours.remove(&first);
    }
    Ok(())
}

/// An RPC that refuses this client stops the pass (every request would
/// fail): the state kept, the requests made charged.
fn denied(
    work: &Path,
    st: &mut State,
    calls: &Calls,
    start_requests: u64,
    e: anyhow::Error,
) -> anyhow::Error {
    st.tokens -= (calls.requests() - start_requests) as f64;
    if let Err(w) = serde_json::to_vec(&*st)
        .map_err(anyhow::Error::from)
        .and_then(|v| write_atomic(&work.join("state.json"), &v))
    {
        eprintln!(
            "{}",
            json!({"chain_repair_state_not_written": format!("{w:#}")})
        );
    }
    e.context("the RPC refuses this client: check CHAIN_RPC_URLS")
}

/// Hours whose patch holds rows this service built (found in its journal)
/// but whose state was never written (a pass cut between the patch and the
/// state): asked again, unless that patch is already asked. Rows of other
/// writers in such a patch keep it held (see [`State::own`]).
fn recover_patched(dir: &Path, journal: &Journal, st: &mut State, now: i64) {
    let mut by_hour: BTreeMap<i64, BTreeSet<String>> = BTreeMap::new();
    for (sig, t) in cb::found_all(journal) {
        let h = (t * 1000).div_euclid(HOUR_MS);
        // Rows go to the hour of their block, or its neighbour.
        for h in h - 1..=h + 1 {
            if !st.patched_hours.contains(&h) && now - h * HOUR_MS < CACHE_KEEP_MS {
                by_hour.entry(h).or_default().insert(sig.clone());
            }
        }
    }
    for (h, sigs) in by_hour {
        let name = hour_name(h * HOUR_MS);
        let Ok(Some((rows, sha))) = cb::read_patch(dir, &name) else {
            continue;
        };
        let mine: BTreeSet<String> = rows
            .iter()
            .filter_map(|r| r["signature"].as_str())
            .filter(|s| sigs.contains(*s))
            .map(str::to_owned)
            .collect();
        if mine.is_empty() || cb::requested(dir, h, &sha) {
            continue;
        }
        eprintln!("{}", json!({"chain_repair_patch_recovered": name}));
        st.patched_hours.insert(h);
        st.own.entry(h).or_default().extend(mine);
    }
}

/// Reads the hours ready (in order, at most `hours_per_pass`), searches the
/// queue within the budget, builds and merges what was found, asks for the
/// seals of the settled patches. Returns the status written.
pub(super) fn pass(dir: &Path, cfg: &Config, now: i64) -> Result<Value> {
    let work = dir.join(WORK_DIR);
    fs::create_dir_all(&work)?;
    let lock = File::create(work.join(".lock"))?;
    if lock.try_lock().is_err() {
        bail!("another chain-repair runs on this store");
    }
    let mut st: State = read_json(&work.join("state.json"))?;
    let mut seeds = read_pools(&work)?;
    let mut queue = read_queue(&work)?;
    let live = if !cfg.rpc_urls.is_empty() {
        Some(cb::Rpc::new(cfg.rpc_urls.clone(), cfg.rpc_interval)?)
    } else if cfg.offline {
        None
    } else {
        Some(cb::Rpc::from_env(cfg.rpc_interval)?)
    };
    let fixtures: Vec<&Path> = cfg.fixtures.iter().map(|p| p.as_path()).collect();
    let mut calls = Calls::open(&fixtures, Some(&work.join("rpc.jsonl")), Some(&work), live)?;
    // Budget: requests per hour, a bucket of at most one hour's worth.
    let rph = cfg.requests_per_hour.max(0.0);
    if st.tokens_ms == 0 {
        st.tokens = rph;
    } else {
        st.tokens += rph * (now - st.tokens_ms).max(0) as f64 / HOUR_MS as f64;
    }
    st.tokens = st.tokens.min(rph);
    st.tokens_ms = now;
    let start_requests = calls.requests();
    // 1. Detection.
    let mut store = Store::open(dir)?;
    let stored: BTreeSet<i64> = store.hours.keys().copied().collect();
    let newest = stored.last().copied();
    let mut read_now = Vec::new();
    if st.next_hour.is_none() {
        // First pass: from the newest hour ready (no backfill of the past).
        st.next_hour = newest;
    }
    let tokens = st.tokens;
    let detect_budget =
        move |calls: &Calls| tokens - (calls.requests() - start_requests) as f64 > 0.0;
    while let Some(h) = st.next_hour {
        if read_now.len() >= cfg.hours_per_pass || newest.is_none_or(|n| h > n) {
            break;
        }
        let name = hour_name(h * HOUR_MS);
        if !stored.contains(&h) {
            if now < (h + 1) * HOUR_MS + MISSING_WAIT_MS {
                break;
            }
            // Never sealed: passed, the pools' links over it dropped.
            eprintln!("{}", json!({"chain_repair_hour_missing": name}));
            seeds.clear();
            write_pools(&work, &seeds)?;
            st.next_hour = Some(h + 1);
            continue;
        }
        let t0 = Instant::now();
        let read = read_hour(
            &mut store,
            dir,
            &mut calls,
            h,
            now,
            &mut seeds,
            &detect_budget,
        );
        let (cands, counts) = match read {
            Ok(HourRead::Read(c, n)) => (c, n),
            // Waits for its order.
            Ok(HourRead::WaitsOrder) => break,
            // The RPC down: the hour is read again at the next pass (no
            // failure).
            Ok(HourRead::RpcDown(m)) => {
                eprintln!("{}", json!({"chain_repair_hour_waits": name, "rpc": m}));
                seeds = read_pools(&work)?;
                break;
            }
            Err(e) => {
                // The pools' last rows as before the hour.
                seeds = read_pools(&work)?;
                if cb::is_denied(&e) {
                    return Err(denied(&work, &mut st, &calls, start_requests, e));
                }
                let n = st.hour_errors.entry(h).or_default();
                *n += 1;
                let n = *n;
                let first = *st.hour_error_first.entry(h).or_insert(now);
                let err = format!("{e:#}");
                eprintln!(
                    "{}",
                    json!({"chain_repair_hour_error": name, "error": err, "failures": n})
                );
                // Failures close together (one bad moment) do not pass it.
                if n < MAX_HOUR_ERRORS || now - first < HOUR_ERROR_SPAN_MS {
                    write_atomic(&work.join("state.json"), &serde_json::to_vec(&st)?)?;
                    break;
                }
                // Passed: the pools' links over it dropped, as for a
                // missing hour; read again later on its own.
                st.hour_errors.remove(&h);
                st.hour_error_first.remove(&h);
                st.hours_passed += 1;
                st.skipped.insert(h, now + SKIPPED_RETRY_MS);
                st.hours
                    .insert(name.clone(), json!({"passed": err, "failures": n}));
                seeds.clear();
                write_pools(&work, &seeds)?;
                st.next_hour = Some(h + 1);
                write_atomic(&work.join("state.json"), &serde_json::to_vec(&st)?)?;
                continue;
            }
        };
        st.hour_errors.remove(&h);
        st.hour_error_first.remove(&h);
        let keep_from = now - cfg.pool_keep_ms;
        seeds.retain(|_, r| r.ms >= keep_from);
        take_hour(&mut st, &mut queue, &name, cands, &counts, t0)?;
        // Queue first: a cut after it reads the hour again, which adds
        // nothing twice (the journal's done keys, the queue's keys).
        write_queue(&work, &queue)?;
        write_pools(&work, &seeds)?;
        st.next_hour = Some(h + 1);
        write_atomic(&work.join("state.json"), &serde_json::to_vec(&st)?)?;
        read_now.push(name);
    }
    // Passed hours due again: read on their own (no pools' links over
    // them), given up once as old as the caches.
    let due: Vec<i64> = st
        .skipped
        .iter()
        .filter(|&(_, t)| *t <= now)
        .map(|(h, _)| *h)
        .collect();
    for h in due {
        let name = hour_name(h * HOUR_MS);
        if now - h * HOUR_MS >= CACHE_KEEP_MS || !stored.contains(&h) {
            st.skipped.remove(&h);
            eprintln!("{}", json!({"chain_repair_hour_given_up": name}));
            write_atomic(&work.join("state.json"), &serde_json::to_vec(&st)?)?;
            continue;
        }
        let t0 = Instant::now();
        let mut alone = HashMap::new();
        match read_hour(
            &mut store,
            dir,
            &mut calls,
            h,
            now,
            &mut alone,
            &detect_budget,
        ) {
            Ok(HourRead::Read(cands, counts)) => {
                st.skipped.remove(&h);
                take_hour(&mut st, &mut queue, &name, cands, &counts, t0)?;
                write_queue(&work, &queue)?;
                read_now.push(name);
            }
            Ok(HourRead::WaitsOrder | HourRead::RpcDown(_)) => {}
            Err(e) if cb::is_denied(&e) => {
                return Err(denied(&work, &mut st, &calls, start_requests, e));
            }
            Err(e) => {
                st.skipped.insert(h, now + SKIPPED_RETRY_MS);
                eprintln!(
                    "{}",
                    json!({"chain_repair_hour_error": name, "error": format!("{e:#}"), "skipped": true})
                );
            }
        }
        write_atomic(&work.join("state.json"), &serde_json::to_vec(&st)?)?;
    }
    drop(store);
    // 2. Search, within the budget.
    let mut arch = Archives::new(
        dir,
        &work,
        cfg.archive_files.clone(),
        cfg.archive_cap,
        cfg.offline,
    );
    cb::sweep_archive_cache(dir, cb::ARCHIVE_CACHE_KEEP_MS);
    let mut journal = Journal::open(work.join("found.jsonl"))?;
    recover_patched(dir, &journal, &mut st, now);
    let mut notes = Vec::new();
    let mut summary = json!({"hours_read": read_now});
    let queued = queue.len();
    let tokens = st.tokens;
    // Candidates searched again too soon are held back.
    let (held, ready): (Vec<Candidate>, Vec<Candidate>) = std::mem::take(&mut queue)
        .into_iter()
        .partition(|c| st.tries.get(&c.key()).is_some_and(|t| t.retry_ms > now));
    let collected = cb::collect(
        dir,
        &mut calls,
        &mut arch,
        &mut journal,
        &mut notes,
        ready,
        cfg.max_pages,
        &mut |c| tokens - (c.requests() - start_requests) as f64 > 0.0,
    )?;
    summary["search"] = collected.summary.clone();
    summary["search"]["held_back"] = held.len().into();
    for k in &collected.done {
        st.tries.remove(k);
    }
    let mut give_up = Vec::new();
    let mut retry = Vec::new();
    let failed: HashSet<&String> = collected.failed.iter().collect();
    let waiting: HashSet<&String> = collected.waiting.iter().collect();
    // Candidates not done stay queued, spaced out, until given up.
    for c in collected.tried {
        let k = c.key();
        let (f, w) = (failed.contains(&k), waiting.contains(&k));
        if !f && !w {
            continue;
        }
        let t = st.tries.entry(k.clone()).or_insert_with(|| Tries {
            first_ms: now,
            ..Default::default()
        });
        t.failures += u32::from(f);
        t.waits += u32::from(w);
        let rounds = (t.failures + t.waits).clamp(1, 16) - 1;
        t.retry_ms = now + (RETRY_MS << rounds).min(RETRY_MAX_MS);
        let age = now - t.first_ms;
        let why = if t.failures >= MAX_ATTEMPTS && age >= GIVE_UP_MIN_MS {
            Some("attempts")
        } else if age >= GIVE_UP_MAX_MS {
            Some("time")
        } else {
            None
        };
        match why {
            Some(why) => {
                give_up.push(json!({"done": k, "gaveUp": why,
                    "failures": t.failures, "waits": t.waits}));
                st.tries.remove(&k);
            }
            None => retry.push(c),
        }
    }
    st.given_up += give_up.len() as u64;
    journal.write(&give_up)?;
    queue = collected.left;
    queue.extend(retry);
    queue.extend(held);
    let keys: HashSet<String> = queue.iter().map(Candidate::key).collect();
    st.tries.retain(|k, _| keys.contains(k));
    write_queue(&work, &queue)?;
    // 3. Rows built and merged (an error costs this pass's building only);
    // the settled patches this service wrote asked to be sealed.
    match cb::apply(
        dir,
        &mut calls,
        &mut arch,
        &mut journal,
        &mut notes,
        None,
        false,
        Request::Never,
    ) {
        Ok(applied) => {
            st.patched_hours.extend(applied.patched.iter().copied());
            for (h, sigs) in applied.added.iter().chain(&applied.covered) {
                st.own.entry(*h).or_default().extend(sigs.iter().cloned());
            }
            // At once: a cut after it still asks the seals of these hours.
            write_atomic(&work.join("state.json"), &serde_json::to_vec(&st)?)?;
            arch.tidy(&applied.patched);
            // Transactions never built (no template, archive never published).
            let old: Vec<Value> = cb::found_entries(&journal)
                .into_iter()
                .filter(|(sig, t)| {
                    applied.pending.contains(sig) && now - t * 1000 > APPLY_GIVE_UP_MS
                })
                .map(|(sig, _)| json!({"applied": sig, "gaveUp": "not built"}))
                .collect();
            st.given_up += old.len() as u64;
            journal.write(&old)?;
            summary["apply"] = applied.summary;
        }
        Err(e) => {
            arch.tidy(&BTreeSet::new());
            eprintln!("{}", json!({"chain_repair_apply_error": format!("{e:#}")}));
            notes.push(json!({"error": format!("apply: {e:#}")}));
            summary["apply"] = json!({"error": format!("{e:#}")});
        }
    }
    // A patch with rows the service did not write (nor saw asked) is left
    // to whoever wrote them.
    let own = &st.own;
    let foreign = |h: i64, rows: &[Value]| {
        let o = own.get(&h);
        rows.iter().any(|r| {
            !r["signature"]
                .as_str()
                .is_some_and(|s| o.is_some_and(|o| o.contains(s)))
        })
    };
    let req = cb::request_patches(dir, cfg.settle_ms, Some(&st.patched_hours), Some(&foreign))?;
    for h in &req.handled {
        st.patched_hours.remove(h);
    }
    // A patch refused for a week (unreadable, or held) is no longer waited
    // for.
    st.patched_hours
        .retain(|h| now - h * HOUR_MS < CACHE_KEEP_MS);
    st.own.retain(|h, _| now - h * HOUR_MS < CACHE_KEEP_MS);
    summary["reseal_requested"] = req.asked.into();
    summary["reseal_held"] = req
        .held
        .iter()
        .map(|h| hour_name(h * HOUR_MS))
        .collect::<Vec<_>>()
        .into();
    let used = (calls.requests() - start_requests) as f64;
    st.tokens -= used;
    summary["rpc"] = calls.stats();
    // 4. Housekeeping.
    if journal.bytes() > JOURNAL_COMPACT_BYTES {
        journal.compact(&queue.iter().map(Candidate::key).collect())?;
    }
    tidy_work(&work)?;
    cb::append_lines(
        &work.join("notes.jsonl"),
        &notes
            .iter()
            .map(|n| {
                let mut n = n.clone();
                n["ms"] = now.into();
                n.to_string()
            })
            .collect::<Vec<_>>(),
    )?;
    write_atomic(&work.join("state.json"), &serde_json::to_vec(&st)?)?;
    let status = json!({"enabled": true, "updated_ms": now, "next_hour": st.next_hour.map(|h| hour_name(h * HOUR_MS)),
        "queued_before": queued, "queued": queue.len(), "pools_kept": seeds.len(),
        "requests_this_pass": used, "request_tokens_left": st.tokens,
        "requests_per_hour": cfg.requests_per_hour, "given_up_total": st.given_up, "dropped_queue_full_total": st.dropped_queue_full,
        "missed_dropped_cap_total": st.missed_dropped_cap,
        "missed_spans_skipped_cap_total": st.missed_spans_skipped_cap,
        "missed_spans_skipped_budget_total": st.missed_spans_skipped_budget,
        "hours_passed_total": st.hours_passed,
        "hours_skipped": st.skipped.keys().map(|h| hour_name(h * HOUR_MS)).collect::<Vec<_>>(),
        "hour_errors": st.hour_errors.iter().map(|(h, n)| (hour_name(h * HOUR_MS), *n)).collect::<BTreeMap<_, _>>(),
        "candidates_retrying": st.tries.len(), "patches_to_request": st.patched_hours.len(),
        "pass": summary, "last_hours": st.hours.iter().rev().take(24).collect::<BTreeMap<_, _>>()});
    write_atomic(
        &work.join("status.json"),
        &serde_json::to_vec_pretty(&status)?,
    )?;
    Ok(status)
}

/// Cached transactions and block lists older than [`CACHE_KEEP_MS`], and
/// the RPC log past [`RPC_LOG_MAX_BYTES`] (a cache: answers are asked again).
fn tidy_work(work: &Path) -> Result<()> {
    for kind in ["tx", "blocks"] {
        let Ok(rd) = fs::read_dir(work.join(kind)) else {
            continue;
        };
        for d in rd.flatten() {
            let Ok(files) = fs::read_dir(d.path()) else {
                continue;
            };
            for f in files.flatten() {
                let old = f
                    .metadata()
                    .ok()
                    .and_then(|m| m.modified().ok())
                    .and_then(|t| t.elapsed().ok())
                    .is_some_and(|d| d.as_millis() as i64 > CACHE_KEEP_MS);
                if old {
                    fs::remove_file(f.path()).ok();
                }
            }
        }
    }
    let log = work.join("rpc.jsonl");
    if fs::metadata(&log).is_ok_and(|m| m.len() > RPC_LOG_MAX_BYTES) {
        fs::remove_file(&log)?;
    }
    let notes = work.join("notes.jsonl");
    if fs::metadata(&notes).is_ok_and(|m| m.len() > RPC_LOG_MAX_BYTES) {
        fs::rename(&notes, work.join("notes.old.jsonl"))?;
    }
    Ok(())
}

/// `history2 chain-repair OUT [--loop SECS] [--requests-per-hour N]
/// [--pool-hours H] [--settle-min M] [--archive-cache-gb G]`: one pass, or
/// one every SECS. Off unless `TOKEN_HISTORY_CHAIN_REPAIR=on`.
pub fn run(dir: &Path, a: &Args) -> Result<()> {
    let on = std::env::var(ENV_ON).is_ok_and(|v| v.trim() == "on");
    let every = a.opt("--loop").map(str::parse::<u64>).transpose()?;
    let work = dir.join(WORK_DIR);
    if !on {
        eprintln!(
            "{}",
            json!({"chain_repair": "off", "enable_with": format!("{ENV_ON}=on")})
        );
        if fs::create_dir_all(&work).is_ok() {
            write_atomic(
                &work.join("status.json"),
                &serde_json::to_vec_pretty(&json!({"enabled": false, "updated_ms": now_ms()}))?,
            )
            .ok();
        }
        // A service left running idles (a restart loop would only log).
        if every.is_some() {
            loop {
                std::thread::sleep(Duration::from_secs(3600));
            }
        }
        return Ok(());
    }
    cb::check_owner(dir)?;
    let cfg = Config::from_env(a)?;
    loop {
        let t0 = Instant::now();
        match pass(dir, &cfg, now_ms()) {
            Ok(s) => eprintln!(
                "{}",
                json!({"chain_repair_pass": s["pass"], "queued": s["queued"],
                    "next_hour": s["next_hour"], "seconds": t0.elapsed().as_secs_f64()})
            ),
            Err(e) if every.is_some() => {
                eprintln!("{}", json!({"chain_repair_error": format!("{e:#}")}))
            }
            Err(e) => return Err(e),
        }
        let Some(s) = every else { return Ok(()) };
        std::thread::sleep(Duration::from_secs(s));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIX: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/bin/history2/testdata/chain-backfill"
    );
    const POOL: &str = "GkJyDHcMr4hpnyFzC4pGyj6U2R8viaUuKZyK29Ah9hm8";
    /// The buy the provider restart of 2026-11-21 swallowed, between the
    /// pool's rows `ibLC..` and `3oe6..`.
    const FOUND: &str =
        "5zF2Livu4CYPfNdVCKAQHVSQY5xmU1tmYjz2yjRppQYLJeQcyFky8inH2Qj6VSHz5F7sSayTMXq6PufxMU6MC8An";

    fn fixture(n: &str) -> std::path::PathBuf {
        Path::new(FIX).join(n)
    }

    /// The archive hour 2026-11-21-14 of the fixtures (six rows, five of
    /// the pool).
    pub(in super::super) fn archive_rows() -> Vec<Value> {
        let raw = zstd::stream::decode_all(
            &fs::read(fixture("archive-2026-11-21-14.jsonl.zst")).unwrap()[..],
        )
        .unwrap();
        raw.split(|b| *b == b'\n')
            .filter(|l| !l.is_empty())
            .map(|l| serde_json::from_slice(l).unwrap())
            .collect()
    }

    fn opts() -> Opts {
        Opts {
            block_rows: 4,
            max_block_rows: MAX_BLOCK_ROWS,
            level: 1,
            sig_bytes: SIG,
            workers: 1,
            hours: usize::MAX,
        }
    }

    fn store_hour(d: &Path, hour: i64, rows: &[Value]) -> Result<()> {
        let stored: Vec<Value> = rows
            .iter()
            .enumerate()
            .filter_map(|(i, r)| project_archive(i as u64 + 1, r.clone()).unwrap())
            .collect();
        let (db, dict, mut persisted) = open_rw(d)?;
        let r = seal_hour(
            d,
            &hour_name(hour * HOUR_MS),
            "archive".into(),
            None,
            &opts(),
            &dict,
            &mut |emit| {
                for row in &stored {
                    emit(row.clone())?;
                }
                Ok(())
            },
        )?;
        append_hour(d, &db, &dict, &mut persisted, &r)?;
        Ok(())
    }

    fn config(settle_ms: i64) -> Config {
        Config {
            requests_per_hour: 1000.0,
            pool_keep_ms: 72 * HOUR_MS,
            settle_ms,
            max_pages: 5,
            hours_per_pass: 12,
            archive_cap: 0,
            offline: true,
            fixtures: vec![fixture("rpc.jsonl.zst")],
            archive_files: [(
                "2026-11-21-14".to_owned(),
                fixture("archive-2026-11-21-14.jsonl.zst"),
            )]
            .into_iter()
            .collect(),
            rpc_interval: Duration::from_millis(1),
            rpc_urls: Vec::new(),
        }
    }

    /// The break of the fixture pool spans two hours: its previous row is
    /// the pool's last row of the hour before (kept between the hours).
    /// The trade is found, built into the patch of its block's hour, and
    /// that hour asked to be sealed again only once the patch has settled.
    /// A second pass reads no hour again and adds nothing.
    /// The fixture pool's break across two stored hours (`5hNA..` and
    /// `ibLC..` an hour earlier), the work state at the first; returns the
    /// later hour and a time when both are ready.
    fn two_hours(d: &Path) -> Result<(i64, i64)> {
        let rows = archive_rows();
        let h = hour_id("2026-11-21-14")?;
        // `5hNA..` and `ibLC..` an hour earlier.
        let (before, after): (Vec<Value>, Vec<Value>) = rows
            .iter()
            .cloned()
            .partition(|r| r["block"].as_u64().unwrap() <= 472173938 && r["poolId"] == POOL);
        let before: Vec<Value> = before
            .into_iter()
            .map(|mut r| {
                r["timestamp"] = (r["timestamp"].as_i64().unwrap() - HOUR_MS).into();
                r
            })
            .collect();
        assert_eq!((before.len(), after.len()), (2, 4));
        store_hour(d, h - 1, &before)?;
        store_hour(d, h, &after)?;
        let work = d.join(WORK_DIR);
        fs::create_dir_all(&work)?;
        fs::write(
            work.join("state.json"),
            serde_json::to_vec(&json!({"next_hour": h - 1}))?,
        )?;
        Ok((h, (h + 1) * HOUR_MS + ORDER_WAIT_MS + 1))
    }

    /// Makes the patch of `name` look written `hours` ago.
    fn age_patch(d: &Path, name: &str, hours: u64) -> Result<()> {
        File::options()
            .write(true)
            .open(cb::patch_path(d, name))?
            .set_modified(std::time::SystemTime::now() - Duration::from_secs(hours * 3600))?;
        Ok(())
    }

    /// A chain row of the fixtures that the service did not write.
    fn foreign_row() -> Value {
        let mut row = archive_rows()[0].clone();
        row[cb::REPAIRED_FROM] = cb::REPAIRED_CHAIN.into();
        row
    }

    fn state(d: &Path) -> Result<Value> {
        Ok(serde_json::from_slice(&fs::read(
            d.join(WORK_DIR).join("state.json"),
        )?)?)
    }

    #[test]
    fn a_break_across_two_hours_is_found_built_and_its_seal_asked_once_settled() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (h, now) = two_hours(d)?;
        let s = pass(d, &config(2 * HOUR_MS), now)?;
        assert_eq!(
            s["pass"]["hours_read"],
            json!(["2026-11-21-13", "2026-11-21-14"])
        );
        let c = &s["last_hours"]["2026-11-21-14"];
        assert_eq!(
            (c["breaks"].as_u64(), c["cross_hour"].as_u64()),
            (Some(1), Some(1)),
            "{s}"
        );
        assert_eq!(c["candidates"], 1);
        assert_eq!(s["pass"]["search"]["transactions_found"], 1, "{s}");
        assert_eq!(s["queued"], 0);
        let (patch, _) = cb::read_patch(d, "2026-11-21-14")?.expect("patch");
        assert_eq!(patch.len(), 1);
        assert_eq!(patch[0]["signature"], FOUND);
        // Not settled yet: no request.
        assert!(!d.join("live/repair_requests").exists());
        // Settled (the patch two hours old): asked once.
        let p = cb::patch_path(d, "2026-11-21-14");
        File::options()
            .write(true)
            .open(&p)?
            .set_modified(std::time::SystemTime::now() - Duration::from_secs(3 * 3600))?;
        let s = pass(d, &config(2 * HOUR_MS), now + 60_000)?;
        assert_eq!(s["pass"]["hours_read"], json!([]));
        assert_eq!(s["pass"]["apply"]["transactions_built"], 0);
        let req = fs::read_to_string(d.join("live/repair_requests"))?;
        assert_eq!(req.lines().count(), 1);
        assert!(req.starts_with(&format!("{h} chain:")));
        pass(d, &config(2 * HOUR_MS), now + 120_000)?;
        assert_eq!(fs::read_to_string(d.join("live/repair_requests"))?, req);
        Ok(())
    }

    /// Classification over one stored hour: the phantom rows of a skipped
    /// slot (`order.t2`) give a relanded candidate (with their signatures)
    /// and are kept out of the chain; a row of the wrong direction is a
    /// sign flip (nothing missing); a short break looks for blocks without
    /// rows that the chain finalized.
    #[test]
    fn hour_reading_gives_relanded_and_missed_blocks_and_leaves_sign_flips_out() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let h = hour_id("2026-11-21-14")?;
        let mut rows = archive_rows();
        // `3oe6..` moved 10 slots after `ibLC..` (a short break).
        let prev_slot = 472173938u64;
        for r in &mut rows {
            if r["signature"].as_str().unwrap().starts_with("3oe6") {
                r["block"] = (prev_slot + 10).into();
            }
            // `3FRr..` (a buy) sent as a sell.
            if r["signature"].as_str().unwrap().starts_with("3FRr") {
                r["action"] = "sell".into();
                r["breakdown"][0]["action"] = "sell".into();
            }
        }
        store_hour(d, h, &rows)?;
        // `5hNA..` (the pool's first row) from a skipped slot.
        let mut store = Store::open(d)?;
        let row = token_history::thp2::hour_row(&store.db, h)?.unwrap();
        let files = store.hour_files(h)?.unwrap();
        let mut orders = vec![
            token_history::order::RowOrder::unknown(
                token_history::order::flags::UNKNOWN_NOT_COVERED
            );
            row.rows as usize
        ];
        for b in &files.blocks {
            let (start, rs) = store.block(h, b.id)?;
            for (k, r) in rs.iter().enumerate() {
                if r["signature"].as_str().unwrap().starts_with("5hNA") {
                    orders[start as usize + k] = token_history::order::RowOrder::unknown(
                        token_history::order::flags::NOT_FINALIZED,
                    );
                }
            }
        }
        let odir = token_history::order::order_hour_dir(d, &row.name);
        fs::create_dir_all(&odir)?;
        token_history::order::write_order_file(
            &odir,
            token_history::order::order_revision(&row.name, row.rows, &row.receipt),
            &orders,
            &[],
            &[],
            &json!({"mode": "finality"}),
        )?;
        let mut seeds = HashMap::new();
        let mut asked = Vec::new();
        let (cands, counts) = detect_hour(&mut store, d, h, &mut seeds, &mut |a, z| {
            asked.push((a, z));
            Ok(Some(vec![a + 2, a + 4, z + 50]))
        })?;
        assert!(counts.order);
        assert_eq!(counts.phantom_rows, 1);
        assert_eq!(counts.sign_flips, 1, "{counts:?}");
        assert_eq!(asked, vec![(prev_slot + 1, prev_slot + 9)]);
        let kinds: Vec<Value> = cands.iter().map(Candidate::to_json).collect();
        let relanded: Vec<&Value> = kinds.iter().filter(|c| c["kind"] == "relanded").collect();
        assert_eq!(relanded.len(), 1);
        assert_eq!(relanded[0]["skippedSlot"], 472173824);
        assert!(
            relanded[0]["signatures"][0]
                .as_str()
                .unwrap()
                .starts_with("5hNA")
        );
        let missed: Vec<u64> = kinds
            .iter()
            .filter(|c| c["kind"] == "missedBlock")
            .map(|c| c["slot"].as_u64().unwrap())
            .collect();
        assert_eq!(missed, vec![prev_slot + 3, prev_slot + 5]);
        let breaks: Vec<&Value> = kinds.iter().filter(|c| c["kind"] == "break").collect();
        assert_eq!(breaks.len(), 1, "{kinds:?}");
        assert_eq!(breaks[0]["prevSlot"], prev_slot);
        // The missing buy: the reserve change of the census (UI tokens).
        assert!((breaks[0]["reserveDiff"].as_f64().unwrap() + 144268.54937).abs() < 1e-6);
        // The candidates read back as they were written.
        for c in &cands {
            assert_eq!(&cb::parse_candidate(&c.to_json())?, c);
        }
        // The pool's last row is kept for the next hour.
        assert_eq!(seeds[POOL].sig.as_deref().map(|s| &s[..4]), Some("4PT5"));
        Ok(())
    }

    fn brk(prev: (u64, u64), next: (u64, u64), residual: i128, cross: bool) -> Brk {
        let row = |(line, slot): (u64, u64)| PoolRow {
            hour: 0,
            pool: POOL.into(),
            mint: "m".into(),
            slot,
            tx_index: None,
            ms: 0,
            sig: Some(format!("s{line}")),
            decimals: 6,
            ops: vec![Op {
                line,
                ts: 0,
                side: 0,
                protocol: 0,
                token_raw: 1,
                quote_raw: 1,
                event: 0,
                reserves: Some((1, 1)),
                vqs: None,
                pool_fee_bps: None,
                route_fee_bps: None,
                inverted: false,
                pool: 0,
                flags: 0,
                link: None,
            }],
        };
        Brk {
            prev: row(prev),
            next: row(next),
            residual,
            delta: 5,
            cross,
        }
    }

    /// Two breaks through the same row that cancel within 4 slots are the
    /// provider's order, not a loss; farther apart, or not cancelling, they
    /// stay. A sign flip is −2 × the row's own move.
    #[test]
    fn reorder_pairs_and_sign_flips_are_not_losses() {
        let pair = [
            brk((1, 100), (2, 101), 7_000_000, false),
            brk((2, 101), (3, 103), -7_000_000, false),
        ];
        assert_eq!(reorder_pairs(&pair), [0, 1].into_iter().collect());
        let far = [
            brk((1, 100), (2, 101), 7_000_000, false),
            brk((2, 101), (3, 110), -7_000_000, false),
        ];
        assert!(reorder_pairs(&far).is_empty());
        let other = [
            brk((1, 100), (2, 101), 7_000_000, false),
            brk((2, 101), (3, 102), -9_000_000, false),
        ];
        assert!(reorder_pairs(&other).is_empty());
        let apart = [
            brk((1, 100), (2, 101), 7_000_000, false),
            brk((4, 101), (3, 102), -7_000_000, false),
        ];
        assert!(reorder_pairs(&apart).is_empty());
        let mut f = brk((1, 100), (2, 101), -10, false);
        assert!(sign_flip(&f));
        f.residual = -11_000;
        assert!(!sign_flip(&f));
    }

    /// Off by default: the command writes its status and does nothing.
    #[test]
    fn off_unless_enabled() -> Result<()> {
        // SAFETY: no other test of this binary reads or sets this variable.
        unsafe { std::env::remove_var(ENV_ON) };
        let dir = tempfile::tempdir()?;
        run(
            dir.path(),
            &Args(vec!["history2".into(), "chain-repair".into()]),
        )?;
        let s: Value =
            serde_json::from_slice(&fs::read(dir.path().join(WORK_DIR).join("status.json"))?)?;
        assert_eq!(s["enabled"], false);
        assert!(!dir.path().join("live/repair_requests").exists());
        Ok(())
    }

    /// An hour that cannot be read is tried again by the next passes, then
    /// passed (noted in the status) once its failures span 30 minutes: it
    /// never stalls the hours after it. It is read again 6 hours later.
    #[test]
    fn an_hour_that_cannot_be_read_is_passed_after_its_failures() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let h = hour_id("2026-11-21-14")?;
        store_hour(d, h, &archive_rows())?;
        let files = Store::open(d)?.hour_files(h)?.unwrap();
        let blocks = d
            .join("hours")
            .join(&files.name)
            .join(&files.row.blocks_file);
        let good = fs::read(&blocks)?;
        fs::write(&blocks, b"")?;
        let work = d.join(WORK_DIR);
        fs::create_dir_all(&work)?;
        fs::write(
            work.join("state.json"),
            serde_json::to_vec(&json!({"next_hour": h}))?,
        )?;
        let now = (h + 1) * HOUR_MS + ORDER_WAIT_MS + 1;
        // Failures close together: not passed.
        for n in 1..=MAX_HOUR_ERRORS + 1 {
            let s = pass(d, &config(0), now + i64::from(n))?;
            assert_eq!(s["next_hour"], "2026-11-21-14");
            assert_eq!(s["hour_errors"]["2026-11-21-14"], n, "{s}");
        }
        let later = now + 1 + HOUR_ERROR_SPAN_MS;
        let s = pass(d, &config(0), later)?;
        assert_eq!(s["next_hour"], "2026-11-21-15");
        assert_eq!(s["hours_passed_total"], 1);
        assert!(
            s["last_hours"]["2026-11-21-14"]["passed"].is_string(),
            "{s}"
        );
        assert_eq!(s["hour_errors"], json!({}));
        assert_eq!(s["hours_skipped"], json!(["2026-11-21-14"]));
        // Readable again: not before its retry time, then read on its own.
        fs::write(&blocks, &good)?;
        let s = pass(d, &config(0), later + SKIPPED_RETRY_MS - 1)?;
        assert_eq!(s["pass"]["hours_read"], json!([]), "{s}");
        let s = pass(d, &config(0), later + SKIPPED_RETRY_MS)?;
        assert_eq!(s["pass"]["hours_read"], json!(["2026-11-21-14"]), "{s}");
        assert_eq!(s["hours_skipped"], json!([]));
        assert!(
            s["last_hours"]["2026-11-21-14"]["rows"].as_u64() > Some(0),
            "{s}"
        );
        Ok(())
    }

    /// A candidate that fails is searched again, spaced out, and given up
    /// only after its attempts and 6 hours.
    #[test]
    fn a_failing_candidate_is_given_up_after_attempts_and_time() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let h = hour_id("2026-11-21-14")?;
        store_hour(d, h, &archive_rows())?;
        let work = d.join(WORK_DIR);
        fs::create_dir_all(&work)?;
        fs::write(
            work.join("state.json"),
            serde_json::to_vec(&json!({"next_hour": h + 1}))?,
        )?;
        // No recorded answer for this pool: each search fails.
        let c = Candidate::Break {
            hour: h,
            mint: "m".into(),
            pool: "UnknownPoo1".into(),
            prev_slot: 1,
            next_slot: 9,
            prev_sig: "a".into(),
            next_sig: "b".into(),
            prev_ms: None,
            reserve_diff: None,
        };
        write_queue(&work, std::slice::from_ref(&c))?;
        let t0 = (h + 2) * HOUR_MS;
        let mut searched = 0;
        for at in [0, 60_000, 11 * 60_000, 32 * 60_000, 80 * 60_000] {
            let s = pass(d, &config(0), t0 + at)?;
            searched += s["pass"]["search"]["searched"].as_u64().unwrap();
            assert_eq!(s["queued"], 1, "{s}");
            assert_eq!(s["given_up_total"], 0);
        }
        // Held back between its tries (the second pass came too soon).
        assert_eq!(searched, 4);
        let s = pass(d, &config(0), t0 + 6 * HOUR_MS + 1)?;
        assert_eq!(
            (s["queued"].as_u64(), s["given_up_total"].as_u64()),
            (Some(0), Some(1)),
            "{s}"
        );
        Ok(())
    }

    /// A patch the service did not write (a manual `chain-backfill
    /// --no-request`) is never asked to be sealed by it.
    #[test]
    fn only_the_services_own_patches_are_asked() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let h = hour_id("2026-11-21-14")?;
        store_hour(d, h, &archive_rows())?;
        let mut row = archive_rows()[0].clone();
        row[cb::REPAIRED_FROM] = cb::REPAIRED_CHAIN.into();
        let p = cb::patch_path(d, "2026-11-21-14");
        fs::create_dir_all(p.parent().unwrap())?;
        fs::write(&p, format!("{row}\n"))?;
        File::options()
            .write(true)
            .open(&p)?
            .set_modified(std::time::SystemTime::now() - Duration::from_secs(3 * 3600))?;
        let work = d.join(WORK_DIR);
        fs::create_dir_all(&work)?;
        fs::write(
            work.join("state.json"),
            serde_json::to_vec(&json!({"next_hour": h + 1}))?,
        )?;
        let s = pass(d, &config(0), (h + 2) * HOUR_MS)?;
        assert_eq!(s["pass"]["reseal_requested"], 0);
        assert!(!d.join("live/repair_requests").exists());
        Ok(())
    }

    /// An RPC that refuses the client (401) while an hour is read stops the
    /// pass; the hour counts no failure and is read again.
    #[test]
    fn a_refused_rpc_stops_the_pass_without_failing_the_hour() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let h = hour_id("2026-11-21-14")?;
        let mut rows = archive_rows();
        // `3oe6..` 10 slots after `ibLC..`: a short break, a block list asked.
        for r in &mut rows {
            if r["signature"].as_str().unwrap().starts_with("3oe6") {
                r["block"] = (472173938u64 + 10).into();
            }
        }
        store_hour(d, h, &rows)?;
        let work = d.join(WORK_DIR);
        fs::create_dir_all(&work)?;
        fs::write(
            work.join("state.json"),
            serde_json::to_vec(&json!({"next_hour": h}))?,
        )?;
        let mut cfg = config(0);
        cfg.rpc_urls = vec![cb::tests::server(401, "{}")];
        let now = (h + 1) * HOUR_MS + ORDER_WAIT_MS + 1;
        let e = pass(d, &cfg, now).unwrap_err();
        assert!(format!("{e:#}").contains("refuses this client"), "{e:#}");
        let st = state(d)?;
        assert_eq!(st["next_hour"], h);
        assert_eq!(st["hour_errors"], json!({}));
        Ok(())
    }

    /// The hours patched are in the state as soon as the patch is written:
    /// an error later in the pass does not lose their seal request.
    #[test]
    fn a_patched_hour_survives_an_error_after_the_patch() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (h, now) = two_hours(d)?;
        // The notes cannot be written: the pass fails after the patch.
        fs::create_dir_all(d.join(WORK_DIR).join("notes.jsonl"))?;
        assert!(pass(d, &config(2 * HOUR_MS), now).is_err());
        assert!(cb::read_patch(d, "2026-11-21-14")?.is_some());
        assert_eq!(state(d)?["patched_hours"], json!([h]));
        fs::remove_dir(d.join(WORK_DIR).join("notes.jsonl"))?;
        age_patch(d, "2026-11-21-14", 3)?;
        let s = pass(d, &config(2 * HOUR_MS), now + 60_000)?;
        assert_eq!(s["pass"]["reseal_requested"], 1, "{s}");
        Ok(())
    }

    /// A cut between the patch and the state (the state of before): the
    /// hour is found again from the journal and asked.
    #[test]
    fn a_patched_hour_lost_by_a_cut_is_found_again_from_the_journal() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (_, now) = two_hours(d)?;
        let s = pass(d, &config(2 * HOUR_MS), now)?;
        assert_eq!(s["patches_to_request"], 1, "{s}");
        let p = d.join(WORK_DIR).join("state.json");
        let mut st = state(d)?;
        st["patched_hours"] = json!([]);
        st["own"] = json!({});
        fs::write(&p, serde_json::to_vec(&st)?)?;
        age_patch(d, "2026-11-21-14", 3)?;
        let s = pass(d, &config(2 * HOUR_MS), now + 60_000)?;
        assert_eq!(s["pass"]["reseal_requested"], 1, "{s}");
        // Asked: not found again.
        let s = pass(d, &config(2 * HOUR_MS), now + 120_000)?;
        assert_eq!(s["patches_to_request"], 0, "{s}");
        Ok(())
    }

    /// The service's patch then a manual `--no-request` row in the same
    /// hour: the service does not ask its seal (held) until someone asks
    /// that patch.
    #[test]
    fn a_patch_with_a_manual_unasked_row_is_not_asked_by_the_service() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (h, now) = two_hours(d)?;
        pass(d, &config(2 * HOUR_MS), now)?;
        cb::append_lines(
            &cb::patch_path(d, "2026-11-21-14"),
            &[foreign_row().to_string()],
        )?;
        age_patch(d, "2026-11-21-14", 3)?;
        let s = pass(d, &config(2 * HOUR_MS), now + 60_000)?;
        assert_eq!(s["pass"]["reseal_requested"], 0, "{s}");
        assert_eq!(s["pass"]["reseal_held"], json!(["2026-11-21-14"]));
        assert!(!d.join("live/repair_requests").exists());
        // The operator asks it: handled.
        let (_, sha) = cb::read_patch(d, "2026-11-21-14")?.unwrap();
        fs::create_dir_all(d.join("live"))?;
        fs::write(
            d.join("live/repair_requests"),
            format!("{h} {}{}\n", cb::REQUEST_TAG, &sha[..8]),
        )?;
        let s = pass(d, &config(2 * HOUR_MS), now + 120_000)?;
        assert_eq!(s["pass"]["reseal_requested"], 0, "{s}");
        assert_eq!(s["patches_to_request"], 0, "{s}");
        Ok(())
    }

    /// A manual patch already asked, then the service merges into it: the
    /// service asks the new patch (nothing of another writer left unasked).
    #[test]
    fn a_patch_asked_before_the_service_merges_is_asked_again() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (h, now) = two_hours(d)?;
        let p = cb::patch_path(d, "2026-11-21-14");
        fs::create_dir_all(p.parent().unwrap())?;
        fs::write(&p, format!("{}\n", foreign_row()))?;
        let (_, sha) = cb::read_patch(d, "2026-11-21-14")?.unwrap();
        fs::create_dir_all(d.join("live"))?;
        fs::write(
            d.join("live/repair_requests"),
            format!("{h} {}{}\n", cb::REQUEST_TAG, &sha[..8]),
        )?;
        let s = pass(d, &config(2 * HOUR_MS), now)?;
        assert_eq!(s["pass"]["search"]["transactions_found"], 1, "{s}");
        assert_eq!(cb::read_patch(d, "2026-11-21-14")?.unwrap().0.len(), 2);
        age_patch(d, "2026-11-21-14", 3)?;
        let s = pass(d, &config(2 * HOUR_MS), now + 60_000)?;
        assert_eq!(s["pass"]["reseal_requested"], 1, "{s}");
        assert_eq!(
            fs::read_to_string(d.join("live/repair_requests"))?
                .lines()
                .count(),
            2
        );
        Ok(())
    }
}
