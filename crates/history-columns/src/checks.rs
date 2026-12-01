//! Writes `derived/<name>/checks.t2` (`token_history::coverage_checks`,
//! the format and the reader): the completeness checks of a sealed hour,
//! from its pre-decoded columns (`cols.t2` v4, current), its `order.t2`
//! when current, and the pool table of the earlier hours' files.
//!
//! Per mint, the hour's trades and pool events (as a token read
//! `withEvents` returns them: the trades of an event's line left out but
//! for a creation) go through the token reserve check of
//! [`crate::batch::compute_chain`] (pump.fun curve; PumpSwap token side;
//! inverted pools with every fee reading). Each provider row of a pool is:
//! - checked against the pool's previous row (`Ok` or a break);
//! - the pool's first row of the hour: its genesis (`create`, `createPool`,
//!   `migrate`, the creator's initial buy) needs nothing; otherwise it is
//!   checked against the pool's state after its last row of an earlier hour
//!   (the hour before, else the mint's latest earlier hour in the index
//!   holding the pool, every hour in between stored): no such state
//!   is `no_prior`;
//! - not checkable (`unchecked`, `other_protocol`).
//!
//! A break is a sign flip when the reserve moved by −delta instead of
//! +delta; two consecutive breaks of a pool whose residuals cancel within
//! 4 slots (from the row before the first to the row after it) are a
//! reorder pair (`flips` + 2); a break at a pool's first row of the hour
//! that cancels the previous hour's last break of the pool is `across`.
//!
//! Written oldest first by `thp2-derived fill` ([`Builder::fill`]): an
//! hour waits for its `cols.t2` and for the file of the hour before, unless
//! that hour failed in the pass (no current `cols.t2`, an error): then its
//! pools' state before is unknown, and the file is rewritten once the hour
//! before has one.
use crate::{
    allhours::AllHours,
    batch::{self, ChainEntry, Link, Open, compute_chain_observed},
    compute::hour::{Key, NONE, Piece},
    derived,
};
use anyhow::Result;
use funrun_proto::columns::{EVENT_OP, SIDE_EVENT, market_flags as mf};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use token_history::coverage_checks::{
    self as cc, Counts, Deps, HourChecks, PoolEnd, chain_digest, pool_hash,
};
use token_history::order::{self as chain, OrderFile, OrderReader};
use token_history::thp2::{TokenCol, hour_row, parse_entries};

/// Rules of the checks (bumped whenever the counts of the same hours
/// change): the high half of the file's `rules`, the low half
/// [`derived::RULES`] (the rows read).
pub const RULES: u32 = (token_history::coverage_checks::RULES << 16) | derived::RULES;
/// Raw units of a residual that are rounding, plus 1 per 2^50 of the
/// reserve ([`item_of`]).
const ROUNDING: i128 = 8;
/// A pool whose chain breaks on this many links of the hour at least, and
/// on more than 1 in [`SYSTEMATIC_SHARE`] of its judged links, does not
/// follow the reserve equation (a fee or a transfer tax the rule does not
/// know, e.g. some inverted pools): `unchecked`, its breaks not counted.
const SYSTEMATIC_BREAKS: usize = 3;
const SYSTEMATIC_SHARE: usize = 5;
/// Slots within which two cancelling breaks are a reorder pair.
const REORDER_SLOTS: u64 = 4;
/// Earlier hours of a mint tried for a pool's state.
const MAX_PRIOR_HOURS: usize = 8;
/// Pool tables kept decoded.
const CACHE_HOURS: usize = 48;

/// One trade or pool event of a mint's hour.
#[derive(Clone)]
struct Tr {
    line: u32,
    op: u16,
    slot: u64,
    time: i64,
    side: u8,
    protocol: u8,
    pool: u32,
    token_raw: u64,
    quote_raw: u64,
    flags: u16,
    event: u8,
    tok_res: u64,
    quo_res: u64,
    vq_signed: i64,
    pool_fee: u64,
    route_fee: u64,
    /// Row in the hour (`NONE`: unknown).
    row: u32,
}

impl ChainEntry for Tr {
    fn line(&self) -> u64 {
        self.line as u64
    }
    fn time_ms(&self) -> i64 {
        self.time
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
        (self.flags & mf::RESERVES != 0).then_some((self.tok_res, self.quo_res))
    }
    fn virtual_quote_signed(&self) -> Option<i64> {
        ((self.flags & mf::VIRTUAL_QUOTE_RESERVE) != 0 || self.vq_signed < 0)
            .then_some(self.vq_signed)
    }
    fn pool_fee_bps(&self) -> f64 {
        f64::from_bits(self.pool_fee)
    }
    fn route_fee_bps(&self) -> f64 {
        f64::from_bits(self.route_fee)
    }
    fn inverted(&self) -> bool {
        self.flags & mf::INVERTED_POOL != 0
    }
    fn has_market(&self) -> bool {
        true
    }
    fn add_flags(&mut self, _bits: u16) {}
}

/// A pool's state before the hour, as the builder found it.
pub(crate) enum Prior {
    Found(PoolEnd),
    None,
}

/// One link of a pool's chain in the hour.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Item {
    Ok,
    Break {
        residual: i128,
        tol: i128,
        flip: bool,
    },
    Genesis,
    NoPrior,
    Unchecked,
    /// A break (not a sign flip) on a single-operation row of an inverted
    /// pool: that link is not verified (the provider's reserve follows the
    /// fee rule on most rows only), no evidence of a missing trade. It
    /// still pairs as a reorder ([`pair`]).
    Unverified {
        residual: i128,
        tol: i128,
    },
}

/// What the hour gives, before its file is encoded.
pub(crate) struct Computed {
    pub total: Counts,
    pub mints: Vec<(u64, Counts)>,
    pub pools: Vec<(u64, PoolEnd)>,
}

/// The trades and events of each mint of the hour (by mint id), as a
/// token read `withEvents` returns them, in provider order.
fn by_mint(pieces: &[Piece], row_start: &dyn Fn(u32) -> Option<u32>) -> HashMap<u32, Vec<Tr>> {
    let mut out: HashMap<u32, Vec<Tr>> = HashMap::new();
    let mut suppress: HashMap<u32, HashSet<u32>> = HashMap::new();
    for p in pieces {
        let start = row_start(p.block);
        let row = |pos: u32| match (start, pos) {
            (Some(s), pos) if pos != NONE => s.checked_add(pos).unwrap_or(NONE),
            _ => NONE,
        };
        let mut at = 0usize;
        for r in &p.runs {
            let range = at..at + r.n as usize;
            at = range.end;
            let v = out.entry(r.mint).or_default();
            for j in range {
                v.push(Tr {
                    line: p.line[j],
                    op: p.op[j],
                    slot: p.slot[j],
                    time: p.time[j],
                    side: p.side[j],
                    protocol: p.protocol[j],
                    pool: if p.extended { p.pool[j] } else { NONE },
                    token_raw: p.token_raw[j],
                    quote_raw: p.quote_raw[j],
                    flags: p.market_flags[j],
                    event: mf::EVENT_NONE,
                    tok_res: if p.extended { p.tok_res[j] } else { 0 },
                    quo_res: if p.extended { p.quo_res[j] } else { 0 },
                    vq_signed: if p.extended { p.vq_signed[j] } else { 0 },
                    pool_fee: if p.extended {
                        p.pool_fee[j]
                    } else {
                        f64::NAN.to_bits()
                    },
                    route_fee: if p.extended {
                        p.route_fee[j]
                    } else {
                        f64::NAN.to_bits()
                    },
                    row: row(p.pos[j]),
                });
            }
        }
        for e in &p.events {
            if e.event != mf::EVENT_CREATE {
                suppress.entry(e.mint).or_default().insert(e.line);
            }
            out.entry(e.mint).or_default().push(Tr {
                line: e.line,
                op: EVENT_OP,
                slot: e.slot,
                time: e.time,
                side: SIDE_EVENT,
                protocol: e.protocol,
                pool: e.pool,
                token_raw: e.token_raw,
                quote_raw: e.quote_raw,
                flags: e.market_flags,
                event: e.event,
                tok_res: e.tok_res,
                quo_res: e.quo_res,
                vq_signed: e.vq_signed,
                pool_fee: e.pool_fee_bits,
                route_fee: e.route_fee_bits,
                row: row(e.pos),
            });
        }
    }
    for (m, v) in out.iter_mut() {
        if let Some(s) = suppress.get(m) {
            v.retain(|x| x.side == SIDE_EVENT || !s.contains(&x.line));
        }
        v.sort_by_key(|x| (x.line, x.op));
        // A repeated `(line, op)` keeps the last one, as a token read.
        let mut kept: Vec<Tr> = Vec::with_capacity(v.len());
        for x in v.drain(..) {
            if kept
                .last()
                .is_some_and(|l| (l.line, l.op) == (x.line, x.op))
            {
                kept.pop();
            }
            kept.push(x);
        }
        *v = kept;
    }
    out
}

/// The row opens its pool: a creation, a new pool, a migration, or the
/// creator's initial buy.
fn genesis(row: &[Tr]) -> bool {
    row.iter().any(|e| {
        matches!(
            e.event,
            mf::EVENT_CREATE | mf::EVENT_CREATE_POOL | mf::EVENT_MIGRATE
        ) || e.flags & mf::CREATOR_INITIAL_BUY != 0
    })
}

/// The hour's checks. `prior(mint, pool hash)`: the pool's state before
/// the hour; `not_finalized(row)`: the row is `notFinalized` (`None`
/// without a current `order.t2`); `repaired(line)`: the provider line was
/// rebuilt from the chain.
pub(crate) fn compute(
    keys: &crate::compute::hour::Keys,
    pieces: &[Piece],
    row_start: &dyn Fn(u32) -> Option<u32>,
    prior: &mut dyn FnMut(&str, u64) -> Result<Prior>,
    not_finalized: &mut dyn FnMut(u32) -> Result<bool>,
    repaired: &dyn Fn(u32) -> bool,
) -> Result<Computed> {
    let mut groups: Vec<(u32, Vec<Tr>)> = by_mint(pieces, row_start).into_iter().collect();
    groups.sort_unstable_by_key(|g| g.0);
    let mut total = Counts::default();
    let mut mints = Vec::new();
    let mut pools: Vec<(u64, PoolEnd)> = Vec::new();
    let mut hour_slots: BTreeSet<u64> = BTreeSet::new();
    for (mint, mut trades) in groups {
        let key = &keys.list[mint as usize];
        let mint_text = key.text();
        let mut counts = Counts::default();
        // Rows: repaired and not finalized, by line; their slots.
        let mut lines_rep: HashSet<u32> = HashSet::new();
        let mut lines_nf: HashSet<u32> = HashSet::new();
        let mut slots_nf: BTreeSet<u64> = BTreeSet::new();
        for t in &trades {
            if repaired(t.line) {
                lines_rep.insert(t.line);
            }
            if t.row != NONE && !lines_nf.contains(&t.line) && not_finalized(t.row)? {
                lines_nf.insert(t.line);
                slots_nf.insert(t.slot);
            }
        }
        counts.repaired = lines_rep.len() as u64;
        counts.not_finalized = lines_nf.len() as u64;
        counts.dropped_slots = slots_nf.len() as u64;
        hour_slots.extend(slots_nf);

        let mut links = Vec::new();
        let ends = compute_chain_observed(&mut trades, true, Some(&mut |l| links.push(l)));
        // Per pool, in order: its items, with the slot of their row and
        // of the pool's row before (`None`: before the hour, unknown).
        let mut order: Vec<u32> = Vec::new();
        let mut items: HashMap<u32, Vec<(Item, u64, Option<u64>)>> = HashMap::new();
        let mut last_slot: HashMap<u32, u64> = HashMap::new();
        let mut first_prior: HashMap<u32, Option<PoolEnd>> = HashMap::new();
        let mut other: HashSet<u32> = HashSet::new();
        for l in links {
            let row = &trades[l.start..l.end];
            let slot = row[0].slot;
            let item = match l.link {
                Link::Skipped {
                    other_protocol: true,
                } => {
                    other.insert(l.pool);
                    continue;
                }
                Link::Skipped { .. } => continue,
                Link::Ok => Item::Ok,
                Link::Break {
                    residual,
                    tol,
                    flip,
                } => item_of(residual, tol, flip, row[0].tok_res),
                Link::Unchecked => Item::Unchecked,
                Link::First(_) if genesis(row) => Item::Genesis,
                Link::First(open) if l.pool != NONE => {
                    let hash = pool_hash(&key_bytes(&keys.list[l.pool as usize]));
                    match prior(&mint_text, hash)? {
                        Prior::Found(end) => {
                            let item = judge_first(&end, open.as_ref());
                            first_prior.insert(l.pool, Some(end));
                            item
                        }
                        Prior::None => Item::NoPrior,
                    }
                }
                Link::First(_) => Item::Unchecked,
            };
            let item = on_inverted(item, row);
            if !items.contains_key(&l.pool) {
                order.push(l.pool);
            }
            let before = last_slot.insert(l.pool, slot).or_else(|| {
                first_prior
                    .get(&l.pool)
                    .and_then(|p| p.as_ref().map(|e| e.slot))
            });
            items.entry(l.pool).or_default().push((item, slot, before));
        }
        counts.other_protocol = other.len() as u64;
        for pool in order {
            let its = &items[&pool];
            if pool == NONE {
                counts.unchecked += 1;
                continue;
            }
            // Inverted pools' unverified links count as breaks here: a
            // pool breaking systematically is `unchecked` whatever its kind.
            let breaks = its
                .iter()
                .filter(|x| {
                    matches!(
                        x.0,
                        Item::Break { flip: false, .. } | Item::Unverified { .. }
                    )
                })
                .count();
            let judged = its
                .iter()
                .filter(|x| matches!(x.0, Item::Ok | Item::Break { .. } | Item::Unverified { .. }))
                .count();
            let systematic = breaks >= SYSTEMATIC_BREAKS && breaks * SYSTEMATIC_SHARE > judged;
            match its
                .iter()
                .find(|x| matches!(x.0, Item::NoPrior | Item::Unchecked))
            {
                Some(i) if i.0 == Item::NoPrior => counts.no_prior += 1,
                Some(_) => counts.unchecked += 1,
                None if systematic => counts.unchecked += 1,
                None => {}
            }
            let trail_before = first_prior
                .get(&pool)
                .and_then(|p| p.as_ref().and_then(|e| e.trail));
            let trail = if systematic {
                None
            } else {
                pair(its, trail_before, &mut counts)
            };
            let (reserve, fee) = match ends.get(&pool) {
                Some((r, f)) => (Some(*r), f.clone()),
                None => (None, None),
            };
            pools.push((
                pool_hash(&key_bytes(&keys.list[pool as usize])),
                PoolEnd {
                    reserve,
                    fee,
                    slot: *last_slot.get(&pool).unwrap_or(&0),
                    trail,
                },
            ));
        }
        total.add(&counts);
        if !counts.is_zero() {
            mints.push((
                pool_hash(&token_history::history::address_key(&mint_text)),
                counts,
            ));
        }
    }
    total.dropped_slots = hour_slots.len() as u64;
    let (mints, pools) = merge_hashes(mints, pools);
    Ok(Computed {
        total,
        mints,
        pools,
    })
}

type Mints = Vec<(u64, Counts)>;
type Pools = Vec<(u64, PoolEnd)>;
/// Sorts the mints and pools by their 64-bit hash, merging those of one
/// hash (two addresses, never seen): the mints' counts summed; the pools'
/// state unknown (the next hour cannot judge their first rows: unverified).
fn merge_hashes(mut mints: Mints, mut pools: Pools) -> (Mints, Pools) {
    mints.sort_by_key(|m| m.0);
    let mut out_m: Vec<(u64, Counts)> = Vec::with_capacity(mints.len());
    for (h, c) in mints {
        match out_m.last_mut() {
            Some(l) if l.0 == h => l.1.add(&c),
            _ => out_m.push((h, c)),
        }
    }
    pools.sort_by_key(|p| p.0);
    let mut out_p: Vec<(u64, PoolEnd)> = Vec::with_capacity(pools.len());
    for (h, e) in pools {
        match out_p.last_mut() {
            Some(l) if l.0 == h => {
                l.1 = PoolEnd {
                    reserve: None,
                    fee: None,
                    slot: l.1.slot.max(e.slot),
                    trail: None,
                };
            }
            _ => out_p.push((h, e)),
        }
    }
    (out_m, out_p)
}

fn key_bytes(k: &Key) -> Vec<u8> {
    match k {
        Key::Bin(b) => b.to_vec(),
        Key::Text(s) => s.as_bytes().to_vec(),
    }
}

/// Inverted pools: a sign flip stays one; another break on a row of one
/// trade operation (its events not counted) is that link unverified; on a
/// row of several (an older one, still judged), the pool is not checked.
fn on_inverted(item: Item, row: &[Tr]) -> Item {
    match item {
        Item::Break {
            residual,
            tol,
            flip: false,
        } if row.iter().any(|e| e.inverted()) => {
            if row.iter().filter(|e| e.side != SIDE_EVENT).count() <= 1 {
                Item::Unverified { residual, tol }
            } else {
                Item::Unchecked
            }
        }
        i => i,
    }
}

/// A pool's first row of the hour against its state before.
fn judge_first(end: &PoolEnd, open: Option<&Open>) -> Item {
    let (Some(prev), Some(open)) = (end.reserve, open) else {
        return Item::Unchecked;
    };
    match batch::judge(prev, end.fee.as_ref(), open) {
        Link::Ok => Item::Ok,
        Link::Break {
            residual,
            tol,
            flip,
        } => item_of(residual, tol, flip, open.after),
        _ => Item::Unchecked,
    }
}

/// A break as counted: a residual of a few raw units (the provider's
/// rounding: reserves written as 64-bit floats, trades of 1 raw unit)
/// is no break.
fn item_of(residual: i128, tol: i128, flip: bool, reserve: u64) -> Item {
    if residual.abs() <= ROUNDING + i128::from(reserve >> 50) {
        Item::Ok
    } else {
        Item::Break {
            residual,
            tol,
            flip,
        }
    }
}

/// Counts the breaks of a pool's items (reorder pairs first, then sign
/// flips, then unverified links, the rest breaks); `trail_before`: the
/// previous hour's last break of the pool. Returns the pool's trailing
/// break, if any.
fn pair(
    its: &[(Item, u64, Option<u64>)],
    trail_before: Option<(i128, i128, u64)>,
    c: &mut Counts,
) -> Option<(i128, i128, u64)> {
    let cancel = |r1: i128, t1: i128, r2: i128, t2: i128| (r1 + r2).abs() <= t1 + t2;
    let mut used = vec![false; its.len()];
    let brk = |k: usize| match its[k].0 {
        Item::Break { residual, tol, .. } | Item::Unverified { residual, tol } => {
            Some((residual, tol))
        }
        _ => None,
    };
    // Across the hour: only the pool's first link of the hour, against the
    // previous hour's last break.
    if let (Some((r0, t0, s0)), Some((r, t))) = (trail_before, brk(0))
        && cancel(r0, t0, r, t)
        && its[0].1.saturating_sub(s0) <= REORDER_SLOTS
    {
        used[0] = true;
        c.across += 1;
    }
    for k in 0..its.len().saturating_sub(1) {
        if used[k] || used[k + 1] {
            continue;
        }
        if let (Some((r1, t1)), Some((r2, t2)), Some(before)) = (brk(k), brk(k + 1), its[k].2)
            && cancel(r1, t1, r2, t2)
            && its[k + 1].1.saturating_sub(before) <= REORDER_SLOTS
        {
            used[k] = true;
            used[k + 1] = true;
            c.flips += 2;
        }
    }
    let mut trail = None;
    for (k, (it, _, before)) in its.iter().enumerate() {
        trail = None;
        if used[k] {
            continue;
        }
        match *it {
            Item::Break { flip: true, .. } => c.flips += 1,
            Item::Break { residual, tol, .. } => {
                c.breaks += 1;
                trail = before.map(|b| (residual, tol, b));
            }
            // Not a break: no trail (an across pair takes one off `breaks`).
            Item::Unverified { .. } => c.unverified_links += 1,
            _ => {}
        }
    }
    trail
}

// ---- builder ------------------------------------------------------------------

/// An earlier hour's file a pool's state is needed from is not there yet.
#[derive(Debug)]
struct EarlierHour;
impl std::fmt::Display for EarlierHour {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "an earlier hour has no checks file yet")
    }
}
impl std::error::Error for EarlierHour {}

/// The state of an hour's file.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub enum Status {
    Current,
    Due(String),
    /// Its `cols.t2` (v4, current) or the previous hour's file is not
    /// there yet.
    Waiting(&'static str),
    NotStored,
}

/// What [`Builder::build`] did.
#[derive(Clone, Debug, serde::Serialize)]
pub enum Built {
    Written {
        bytes: usize,
        breaks: u64,
        flips: u64,
        unverified: u64,
        pools: usize,
        /// CPU of the read of `cols.t2` and of the checks, seconds.
        read_cpu_s: f64,
        checks_cpu_s: f64,
    },
    Current,
    Waiting(&'static str),
    Skipped(&'static str),
}

/// [`Builder::fill`]'s counts.
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct FillStats {
    pub written: u64,
    pub current: u64,
    pub waiting: u64,
    pub failed: u64,
    pub bytes: u64,
}

/// Writes the checks files of a store, oldest first.
pub struct Builder {
    dir: PathBuf,
    all: AllHours,
    /// Decoded files (pool tables), by hour.
    cache: HashMap<i64, Arc<HourChecks>>,
    /// Hours of this [`Builder::fill`] pass that could not get a file
    /// (`cols.t2` missing or not v4, an error): the hours after them do not
    /// wait for them, the pools' state before them unknown.
    failed: HashSet<i64>,
}

/// The previous hour's chain digest a file records when that hour had no
/// file (failed): the pools' state before the hour unknown.
const NO_PREVIOUS_FILE: [u8; 32] = [0; 32];

/// The file's path.
pub fn path(dir: &Path, name: &str) -> PathBuf {
    cc::path(dir, name)
}

/// Digest of `order.t2` of hour `name` when current for its rows (its
/// tail: revision, row count, sections), `None` otherwise.
fn order_digest(dir: &Path, row: &token_history::thp2::HourRow) -> Option<[u8; 32]> {
    use sha2::Digest;
    use std::os::unix::fs::FileExt;
    let f = OrderFile::open_hour(dir, &row.name).ok()??;
    if f.revision != chain::order_revision(&row.name, row.rows, &row.receipt) {
        return None;
    }
    let p = chain::order_path(dir, &row.name);
    let file = std::fs::File::open(p).ok()?;
    let len = file.metadata().ok()?.len();
    let n = len.min(128);
    let mut b = vec![0u8; n as usize];
    file.read_exact_at(&mut b, len - n).ok()?;
    let mut h = sha2::Sha256::new();
    h.update(len.to_le_bytes());
    h.update(&b);
    Some(h.finalize().into())
}

/// The last provider line of the archive of a patched hour: lines after it
/// were rebuilt from the chain (`None`: the hour has no patch; `Some(None)`:
/// patched, its report unreadable).
fn archive_lines(dir: &Path, row: &token_history::thp2::HourRow) -> Option<Option<u64>> {
    let receipt: serde_json::Value = serde_json::from_str(&row.receipt).ok()?;
    receipt.get("chain_patch")?;
    let report = std::fs::read(dir.join("hours").join(&row.name).join("source-report.json"))
        .ok()
        .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok());
    Some(report.and_then(|r| r["lines"].as_u64()))
}

impl Builder {
    pub fn open(dir: &Path) -> Result<Builder> {
        Ok(Builder {
            dir: dir.to_owned(),
            all: AllHours::open(dir)?,
            cache: HashMap::new(),
            failed: HashSet::new(),
        })
    }

    /// Sealed hours, oldest first.
    pub fn hours(&self) -> Result<Vec<i64>> {
        let mut st = self
            .all
            .store
            .db
            .prepare("SELECT hour FROM hours ORDER BY hour")?;
        let v = st
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<i64>>>()?;
        Ok(v)
    }

    fn head(&self, name: &str) -> Option<cc::Head> {
        use std::os::unix::fs::FileExt;
        let f = std::fs::File::open(path(&self.dir, name)).ok()?;
        let mut b = vec![0u8; cc::HEAD];
        f.read_exact_at(&mut b, 0).ok()?;
        cc::Head::parse(&b).ok()
    }

    /// The file of `hour` fits the hour as stored (rules, revision,
    /// content hash, previous hour's identity): its chain digest when so.
    fn own_current(&self, hour: i64) -> Result<Option<[u8; 32]>> {
        let db = &self.all.store.db;
        let Some(row) = hour_row(db, hour)? else {
            return Ok(None);
        };
        let Some(h) = self.head(&row.name) else {
            return Ok(None);
        };
        let own = (row.revision(), derived::content_hash(db, hour)?);
        let prev = cc::identity(db, hour - 1)?;
        Ok(
            (h.hour == hour && h.rules == RULES && cc::fits(&h.deps, &own, prev.as_ref()).is_ok())
                .then_some(h.chain),
        )
    }

    pub fn status(&self, hour: i64) -> Result<Status> {
        let db = &self.all.store.db;
        let Some((files, seal)) = derived::files_and_seal(&self.all, hour)? else {
            return Ok(Status::NotStored);
        };
        let prev_stored = hour_row(db, hour - 1)?.is_some();
        let prev_chain = if prev_stored {
            self.own_current(hour - 1)?
        } else {
            None
        };
        if self.own_current(hour)?.is_some()
            && let Some(h) = self.head(&files.name)
        {
            let chain_ok = match (&h.deps.prev, prev_stored) {
                // Written while the previous hour had no file: current until
                // it has one.
                (Some((_, _, c)), true) if *c == NO_PREVIOUS_FILE => prev_chain.is_none(),
                (Some((_, _, c)), true) => prev_chain.as_ref() == Some(c),
                _ => true,
            };
            let order_ok = h.deps.order == order_digest(&self.dir, &files.row);
            if chain_ok && order_ok {
                return Ok(Status::Current);
            }
        }
        if derived::current(&self.dir, &files, seal).is_err() {
            return Ok(Status::Waiting("cols.t2"));
        }
        if prev_stored && prev_chain.is_none() && !self.failed.contains(&(hour - 1)) {
            return Ok(Status::Waiting("previous hour"));
        }
        Ok(Status::Due(
            if self.head(&files.name).is_some() {
                "stale"
            } else {
                "missing"
            }
            .into(),
        ))
    }

    /// The decoded file of a stored hour (cached), `None` without one.
    fn table(&mut self, hour: i64) -> Result<Option<Arc<HourChecks>>> {
        let Some(row) = hour_row(&self.all.store.db, hour)? else {
            return Ok(None);
        };
        if let Some(c) = self.cache.get(&hour)
            && c.deps.revision == row.revision()
        {
            return Ok(Some(c.clone()));
        }
        let b = match std::fs::read(path(&self.dir, &row.name)) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let Ok(c) = HourChecks::decode(&b) else {
            return Ok(None);
        };
        let c = Arc::new(c);
        if self.cache.len() >= CACHE_HOURS {
            let far = *self
                .cache
                .keys()
                .max_by_key(|h| h.abs_diff(hour))
                .expect("cache");
            self.cache.remove(&far);
        }
        self.cache.insert(hour, c.clone());
        Ok(Some(c))
    }

    /// The hours before `hour` the mint has rows in, newest first.
    fn mint_hours(&self, mint: &str, hour: i64) -> Result<Vec<i64>> {
        let s = &self.all.store;
        let Some(id) = s.id(mint)? else {
            return Ok(Vec::new());
        };
        let first = s.hours.keys().min().copied().unwrap_or(hour);
        let mut out = Vec::new();
        for (day, data) in s.token_days(
            id,
            TokenCol::Blocks,
            first.div_euclid(24),
            hour.div_euclid(24),
        )? {
            for e in parse_entries(&data, 4)? {
                let h = day * 24 + e[0] as i64;
                if h < hour {
                    out.push(h);
                }
            }
        }
        out.sort_unstable();
        out.dedup();
        out.reverse();
        Ok(out)
    }

    /// Computes and writes the file of `hour` unless current (or with
    /// `force`); installs it only if the hour is still the one read.
    pub fn build(&mut self, hour: i64, force: bool) -> Result<Built> {
        match self.status(hour)? {
            Status::NotStored => return Ok(Built::Skipped("not stored")),
            Status::Waiting(w) => return Ok(Built::Waiting(w)),
            Status::Current if !force => return Ok(Built::Current),
            _ => {}
        }
        let t0 = crate::compute::thread_cpu_ns();
        let Some((files, seal)) = derived::files_and_seal(&self.all, hour)? else {
            return Ok(Built::Skipped("not stored"));
        };
        let (keys, pieces, _) = match derived::read_hour(&self.dir, &files, seal) {
            Ok(x) => x,
            Err(_) => return Ok(Built::Waiting("cols.t2")),
        };
        if pieces.iter().any(|p| !p.extended) && !pieces.is_empty() {
            return Ok(Built::Waiting("cols.t2 v4"));
        }
        let t1 = crate::compute::thread_cpu_ns();
        let prev_id = cc::identity(&self.all.store.db, hour - 1)?;
        let prev = match prev_id {
            Some((r, s)) => match self.table(hour - 1)? {
                Some(t) if t.deps.revision == r => Some((r, s, t.chain, Some(t))),
                _ if self.failed.contains(&(hour - 1)) => Some((r, s, NO_PREVIOUS_FILE, None)),
                _ => return Ok(Built::Waiting("previous hour")),
            },
            None => None,
        };
        let starts: HashMap<u32, u32> = files.blocks.iter().map(|b| (b.id, b.row_start)).collect();
        let order = order_digest(&self.dir, &files.row);
        let mut reader = match order {
            Some(_) => OrderFile::open_hour(&self.dir, &files.name)?.map(OrderReader::new),
            None => None,
        };
        let lines = archive_lines(&self.dir, &files.row);
        let repaired_total = match lines {
            Some(None) => serde_json::from_str::<serde_json::Value>(&files.row.receipt)
                .ok()
                .and_then(|r| r["chain_patch"]["rows"].as_u64())
                .unwrap_or(0),
            _ => 0,
        };
        let stored: Vec<i64> = {
            let mut v: Vec<i64> = self.all.store.hours.keys().copied().collect();
            v.sort_unstable();
            v
        };
        let contiguous = |a: i64, b: i64| -> bool {
            let i = stored.partition_point(|&h| h < a);
            let j = stored.partition_point(|&h| h <= b);
            (j - i) as i64 == b - a + 1
        };
        let prev_table = prev.as_ref().and_then(|p| p.3.clone());
        // The hour before failed: what its rows did is unknown, no earlier
        // state holds.
        let prev_failed = prev.as_ref().is_some_and(|p| p.3.is_none());
        // Pools the hour before does not hold: the mint's earlier hours,
        // once per pool.
        let mut found: HashMap<(String, u64), Option<PoolEnd>> = HashMap::new();
        let mut prior = |mint: &str, hash: u64| -> Result<Prior> {
            if let Some(t) = &prev_table
                && let Some(e) = t.pool(hash)
            {
                return Ok(Prior::Found(e.clone()));
            }
            if prev_failed {
                return Ok(Prior::None);
            }
            let k = (mint.to_owned(), hash);
            if let Some(e) = found.get(&k) {
                return Ok(e.clone().map_or(Prior::None, Prior::Found));
            }
            let mut got = None;
            for g in self
                .mint_hours(mint, hour - 1)?
                .into_iter()
                .take(MAX_PRIOR_HOURS)
            {
                if !contiguous(g, hour) {
                    break;
                }
                match self.table(g)? {
                    Some(t) => {
                        if let Some(e) = t.pool(hash) {
                            got = Some(e.clone());
                            break;
                        }
                    }
                    // A failed hour: the pool's state before it unknown.
                    None if self.failed.contains(&g) => break,
                    None => return Err(EarlierHour.into()),
                }
            }
            found.insert(k, got.clone());
            Ok(got.map_or(Prior::None, Prior::Found))
        };
        let mut nf = |row: u32| -> Result<bool> {
            Ok(match &mut reader {
                Some(r) => r.get(row)?.flags & chain::flags::NOT_FINALIZED != 0,
                None => false,
            })
        };
        let repaired = |line: u32| matches!(lines, Some(Some(n)) if u64::from(line) > n);
        let c = compute(
            &keys,
            &pieces,
            &|b| starts.get(&b).copied(),
            &mut prior,
            &mut nf,
            &repaired,
        );
        let mut c = match c {
            Ok(c) => c,
            Err(e) if e.is::<EarlierHour>() => return Ok(Built::Waiting("earlier hour")),
            Err(e) => return Err(e),
        };
        c.total.repaired = c.total.repaired.max(repaired_total);
        let t2 = crate::compute::thread_cpu_ns();
        let mut file = HourChecks {
            hour,
            rules: RULES,
            deps: Deps {
                revision: files.revision,
                seal,
                prev: prev.as_ref().map(|p| (p.0, p.1, p.2)),
                order,
            },
            chain: [0; 32],
            total: c.total,
            mints: c.mints,
            pools: c.pools,
        };
        file.chain = chain_digest(
            hour,
            &file.pools_raw(),
            file.deps.prev.as_ref().map(|p| &p.2),
        );
        let bytes = file.encode()?;
        let same = |db: &rusqlite::Connection| -> Result<bool> {
            Ok(
                hour_row(db, hour)?.is_some_and(|r| r.revision() == files.revision)
                    && derived::content_hash(db, hour)? == seal,
            )
        };
        if !same(&self.all.store.db)? {
            return Ok(Built::Skipped("changed while read"));
        }
        cc::write(&self.dir, &files.name, &bytes)?;
        if !same(&self.all.store.db)? {
            std::fs::remove_file(path(&self.dir, &files.name)).ok();
            return Ok(Built::Skipped("changed while installed"));
        }
        let pools = file.pools.len();
        let (breaks, flips, unverified) = (
            file.total.breaks,
            file.total.flips + file.total.across,
            file.total.unverified(),
        );
        self.cache.insert(hour, Arc::new(file));
        Ok(Built::Written {
            bytes: bytes.len(),
            breaks,
            flips,
            unverified,
            pools,
            read_cpu_s: (t1 - t0) as f64 / 1e9,
            checks_cpu_s: (t2 - t1) as f64 / 1e9,
        })
    }

    /// One pass: every sealed hour due, oldest first, at most `max`
    /// written.
    pub fn fill(
        &mut self,
        max: u64,
        log: &mut dyn FnMut(i64, &Result<Built>),
    ) -> Result<FillStats> {
        let mut st = FillStats::default();
        // The index as it is now.
        self.all = AllHours::open(&self.dir)?;
        self.failed.clear();
        for h in self.hours()? {
            if st.written >= max {
                break;
            }
            let r = self.build(h, false);
            match &r {
                Ok(Built::Written { bytes, .. }) => {
                    st.written += 1;
                    st.bytes += *bytes as u64;
                }
                Ok(Built::Current) => st.current += 1,
                Ok(Built::Waiting(_)) => st.waiting += 1,
                Ok(Built::Skipped(_)) => {}
                Err(_) => st.failed += 1,
            }
            // An hour that cannot get a file now does not hold the next
            // ones back (they wait only for a file being made).
            if matches!(r, Err(_) | Ok(Built::Waiting("cols.t2" | "cols.t2 v4"))) {
                self.failed.insert(h);
            }
            if !matches!(r, Ok(Built::Current)) {
                log(h, &r);
            }
        }
        Ok(st)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(residual: i128, slot: u64, before: Option<u64>) -> (Item, u64, Option<u64>) {
        (
            Item::Break {
                residual,
                tol: 0,
                flip: false,
            },
            slot,
            before,
        )
    }

    #[test]
    fn breaks_pair_flip_or_trail() {
        // Two cancelling breaks within 4 slots: a reorder pair.
        let mut c = Counts::default();
        let t = pair(&[b(5, 11, Some(10)), b(-5, 12, Some(11))], None, &mut c);
        assert_eq!((c.breaks, c.flips, t), (0, 2, None));
        // Too far apart: two breaks, the last one trails.
        let mut c = Counts::default();
        let t = pair(&[b(5, 11, Some(10)), b(-5, 20, Some(11))], None, &mut c);
        assert_eq!((c.breaks, c.flips, t), (2, 0, Some((-5, 0, 11))));
        // A sign flip.
        let mut c = Counts::default();
        let flip = (
            Item::Break {
                residual: 8,
                tol: 0,
                flip: true,
            },
            3,
            Some(2),
        );
        assert_eq!(pair(&[flip, (Item::Ok, 4, Some(3))], None, &mut c), None);
        assert_eq!((c.breaks, c.flips), (0, 1));
        // Across the hour: the first break cancels the previous hour's last.
        let mut c = Counts::default();
        let t = pair(&[b(-7, 101, Some(100))], Some((7, 0, 99)), &mut c);
        assert_eq!((c.breaks, c.across, t), (0, 1, None));
    }

    /// Inverted pools' reorder pairs still pair; a lone unverified link
    /// counts as one, not as a break.
    #[test]
    fn unverified_links_pair_as_reorders() {
        let u = |residual, slot, before| (Item::Unverified { residual, tol: 0 }, slot, before);
        let mut c = Counts::default();
        let t = pair(&[u(5, 11, Some(10)), u(-5, 12, Some(11))], None, &mut c);
        assert_eq!((c.breaks, c.flips, c.unverified_links, t), (0, 2, 0, None));
        let mut c = Counts::default();
        let t = pair(
            &[u(5, 11, Some(10)), (Item::Ok, 12, Some(11))],
            None,
            &mut c,
        );
        assert_eq!((c.breaks, c.flips, c.unverified_links, t), (0, 0, 1, None));
    }

    /// On an inverted pool: a sign flip stays one; another break is
    /// unverified on a row of one trade operation (events not counted),
    /// unchecked on a row of several.
    #[test]
    fn inverted_rows_by_trade_operations() {
        let e = |side: u8, event: u8| Tr {
            line: 1,
            op: 0,
            slot: 1,
            time: 0,
            side,
            protocol: 0,
            pool: 0,
            token_raw: 0,
            quote_raw: 0,
            flags: mf::INVERTED_POOL,
            event,
            tok_res: 0,
            quo_res: 0,
            vq_signed: 0,
            pool_fee: 0,
            route_fee: 0,
            row: NONE,
        };
        let brk = |flip| Item::Break {
            residual: 9,
            tol: 1,
            flip,
        };
        let trade = e(0, mf::EVENT_NONE);
        let with_event = [e(SIDE_EVENT, mf::EVENT_CREATE_POOL), trade.clone()];
        let one = [trade.clone()];
        let two = [trade.clone(), trade.clone()];
        let unverified = Item::Unverified {
            residual: 9,
            tol: 1,
        };
        assert_eq!(on_inverted(brk(false), &one), unverified);
        assert_eq!(on_inverted(brk(false), &with_event), unverified);
        assert_eq!(on_inverted(brk(false), &two), Item::Unchecked);
        assert_eq!(on_inverted(brk(true), &one), brk(true));
        assert_eq!(on_inverted(brk(true), &two), brk(true));
        // Not an inverted pool: unchanged.
        let mut plain = trade.clone();
        plain.flags = 0;
        assert_eq!(on_inverted(brk(false), &[plain.clone(), plain]), brk(false));
    }

    /// Two mints or two pools of one 64-bit hash: merged, none dropped
    /// (counts summed; the pool's state unknown).
    #[test]
    fn hash_collisions_merge() {
        let c = |breaks, unchecked| Counts {
            breaks,
            unchecked,
            ..Counts::default()
        };
        let end = |reserve, slot| PoolEnd {
            reserve: Some(reserve),
            fee: Some(vec![0]),
            slot,
            trail: Some((5, 0, slot - 1)),
        };
        let (m, p) = merge_hashes(
            vec![(9, c(1, 0)), (3, c(0, 1)), (9, c(2, 1))],
            vec![(7, end(100, 50)), (2, end(10, 5)), (7, end(200, 60))],
        );
        assert_eq!(m.len(), 2);
        assert_eq!((m[0].0, m[0].1.unchecked), (3, 1));
        assert_eq!((m[1].0, m[1].1.breaks, m[1].1.unchecked), (9, 3, 1));
        assert_eq!(p.len(), 2);
        assert_eq!(p[0].0, 2);
        assert_eq!(p[0].1.reserve, Some(10));
        let merged = &p[1].1;
        assert_eq!(
            (
                p[1].0,
                merged.reserve,
                &merged.fee,
                merged.slot,
                merged.trail
            ),
            (7, None, &None, 60, None)
        );
        // The next hour cannot judge the merged pool's first row.
        let open = Open {
            after: 190,
            base: 200,
            delta: -10,
            sums: vec![(0, 0)],
        };
        assert_eq!(judge_first(merged, Some(&open)), Item::Unchecked);
    }
}
