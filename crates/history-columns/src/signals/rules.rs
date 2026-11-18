//! The three rules, over one hour and its two neighbours.
//!
//! Each rule is **local**: whether a trade is marked depends only on trades
//! of its token within a few slots of it (rules 1 and 2) or within
//! [`WASH_WINDOW_MS`] of it (rule 3), never on where hours start. The
//! trades of the file of hour `H` are marked from the trades and creations
//! of the files `H − 1`, `H` and `H + 1`, which hold every trade within an
//! hour of them (a file holds the trades the provider received in its hour,
//! a few seconds at most from their `timeMs`): the marks are those of the
//! whole history, whatever the hour boundaries.
use super::extract::{Extract, NONE, Tr};
use super::flags;
use crate::compute::hour::{FxMap, Key};
use std::collections::HashMap;

/// Rule 1: the effective quote reserve after a line is at least this many
/// times the one before it.
pub const JUMP_FACTOR: u64 = 5;
/// Rule 2: distinct wallets other than the creator buying in the creation
/// slot.
pub const BUNDLE_MIN_WALLETS: usize = 3;
/// Rule 2: part of the supply those wallets buy in the creation slot, in
/// basis points (5 %).
pub const BUNDLE_MIN_SUPPLY_BPS: u128 = 500;
/// Rule 2: a pump.fun token's supply, whole tokens (`10^decimals` raw each).
pub const SUPPLY_TOKENS: u128 = 1_000_000_000;
/// Rule 3: the two legs of a round trip are at most this many slots apart.
pub const WASH_SLOTS: u64 = 2;
/// Rule 3: their token amounts differ by at most this, in basis points of
/// the larger one (5 %).
pub const WASH_TOLERANCE_BPS: u128 = 500;
/// Rule 3: legs of round trips of the same wallet on the same token within
/// this much time of a leg (both sides).
pub const WASH_WINDOW_MS: i64 = 30 * 60_000;
/// Rule 3: a leg is marked when its round trip is inside one provider line
/// (one transaction), or when at least this many legs of the wallet on the
/// token (itself included) are within [`WASH_WINDOW_MS`]: 3 round trips.
pub const WASH_MIN_LEGS: usize = 6;

/// A bundled launch found (research, examples).
#[derive(Clone, Debug)]
pub struct Bundle {
    pub mint: String,
    pub slot: u64,
    pub creator: Option<String>,
    pub wallets: usize,
    /// Part of the supply bought in the creation slot by those wallets, bps.
    pub supply_bps: u64,
    /// Creation in the current hour.
    pub here: bool,
}

/// What the rules give an hour.
#[derive(Default)]
pub struct Marks {
    /// `(line << 16 | op, flags)` of the hour's marked trades, by key.
    pub marks: Vec<(u64, u8)>,
    /// Bundled launches whose creation slot trades are in the context.
    pub bundles: Vec<Bundle>,
}

/// A trade's key in its hour: provider line and operation.
#[inline]
pub fn key(line: u32, op: u16) -> u64 {
    (u64::from(line) << 16) | u64::from(op)
}

/// Ids shared by the extracts of the context.
struct Shared<'a> {
    map: FxMap<&'a Key, u32>,
    names: Vec<&'a Key>,
    /// Per extract: its ids to shared ones.
    of: Vec<Vec<u32>>,
}

impl<'a> Shared<'a> {
    fn new(ctx: &[&'a Extract]) -> Shared<'a> {
        let mut s = Shared {
            map: FxMap::default(),
            names: Vec::new(),
            of: Vec::new(),
        };
        for e in ctx {
            let v = e
                .names
                .iter()
                .map(|n| {
                    *s.map.entry(n).or_insert_with(|| {
                        s.names.push(n);
                        (s.names.len() - 1) as u32
                    })
                })
                .collect();
            s.of.push(v);
        }
        s
    }
    #[inline]
    fn id(&self, e: usize, i: u32) -> u32 {
        if i == NONE {
            NONE
        } else {
            self.of[e][i as usize]
        }
    }
}

/// Marks of `cur`'s trades, `prev` and `next` its neighbour hours (`None`:
/// not stored).
pub fn marks(prev: Option<&Extract>, cur: &Extract, next: Option<&Extract>) -> Marks {
    let mut ctx: Vec<&Extract> = Vec::with_capacity(3);
    ctx.extend(prev);
    let c = ctx.len();
    ctx.push(cur);
    ctx.extend(next);
    let sh = Shared::new(&ctx);
    let mut flags_of: HashMap<u64, u8> = HashMap::new();
    let mut mark = |t: &Tr, f: u8| *flags_of.entry(key(t.line, t.op)).or_default() |= f;

    // Rule 1: made at extraction (the row alone).
    for t in &cur.trades {
        if t.jump {
            mark(t, flags::RESERVE_JUMP);
        }
    }

    // Rule 2: bundled launches. Creation slot and creator of each mint (its
    // first creation by file hour then line).
    let mut launch: HashMap<u32, (u64, u32, (i64, u32), bool)> = HashMap::new();
    for (e, x) in ctx.iter().enumerate() {
        for cr in &x.creates {
            let Some(slot) = cr.slot else { continue };
            let at = (x.hour, cr.line);
            let m = sh.id(e, cr.mint);
            let v = (slot, sh.id(e, cr.creator), at, e == c);
            launch
                .entry(m)
                .and_modify(|o| {
                    if at < o.2 {
                        *o = v
                    }
                })
                .or_insert(v);
        }
    }
    let mut bundles = Vec::new();
    if !launch.is_empty() {
        // Per mint: wallets other than the creator buying in the creation
        // slot, their tokens (raw) and the supply at the token's decimals.
        let mut buys: HashMap<u32, (Vec<u32>, u128, u128)> = HashMap::new();
        for (e, x) in ctx.iter().enumerate() {
            for t in &x.trades {
                if t.side != 0 {
                    continue;
                }
                let m = sh.id(e, t.mint);
                let Some(&(slot, creator, ..)) = launch.get(&m) else {
                    continue;
                };
                if t.slot != slot {
                    continue;
                }
                let tr = sh.id(e, t.trader);
                let b = buys.entry(m).or_default();
                b.2 = SUPPLY_TOKENS * 10u128.pow(u32::from(t.token_decimals.min(18)));
                if tr != NONE && tr != creator {
                    b.0.push(tr);
                    b.1 += u128::from(t.token_raw);
                }
            }
        }
        let mut bundled: HashMap<u32, u64> = HashMap::new();
        for (m, (mut wallets, tokens, supply)) in buys {
            wallets.sort_unstable();
            wallets.dedup();
            if wallets.len() >= BUNDLE_MIN_WALLETS
                && supply > 0
                && tokens * 10_000 >= BUNDLE_MIN_SUPPLY_BPS * supply
            {
                let (slot, creator, _, here) = launch[&m];
                bundled.insert(m, slot);
                bundles.push(Bundle {
                    mint: sh.names[m as usize].text(),
                    slot,
                    creator: (creator != NONE).then(|| sh.names[creator as usize].text()),
                    wallets: wallets.len(),
                    supply_bps: (tokens * 10_000 / supply) as u64,
                    here,
                });
            }
        }
        bundles.sort_by(|a, b| a.mint.cmp(&b.mint));
        for t in &cur.trades {
            if t.side == 0 && bundled.get(&sh.id(c, t.mint)) == Some(&t.slot) {
                mark(t, flags::BUNDLE);
            }
        }
    }

    // Rule 3: round trips of a wallet on a token. Groups (mint, trader)
    // with a trade in `cur`, from every extract of the context.
    let mut wanted: std::collections::HashSet<(u32, u32)> = Default::default();
    for t in &cur.trades {
        if t.trader != NONE && t.side <= 1 {
            wanted.insert((sh.id(c, t.mint), sh.id(c, t.trader)));
        }
    }
    // (mint, trader, slot, extract, index).
    let mut rows: Vec<(u32, u32, u64, u8, u32)> = Vec::new();
    for (e, x) in ctx.iter().enumerate() {
        for (i, t) in x.trades.iter().enumerate() {
            if t.trader == NONE || t.side > 1 || t.token_raw == 0 {
                continue;
            }
            let g = (sh.id(e, t.mint), sh.id(e, t.trader));
            if wanted.contains(&g) {
                rows.push((g.0, g.1, t.slot, e as u8, i as u32));
            }
        }
    }
    // Total order: group, slot, file hour (extracts are in hour order),
    // line, operation.
    rows.sort_unstable_by_key(|r| {
        let t = &ctx[r.3 as usize].trades[r.4 as usize];
        (r.0, r.1, r.2, r.3, t.line, t.op)
    });
    let tr = |r: &(u32, u32, u64, u8, u32)| -> &Tr { &ctx[r.3 as usize].trades[r.4 as usize] };
    let mut start = 0;
    while start < rows.len() {
        let mut end = start + 1;
        while end < rows.len() && (rows[end].0, rows[end].1) == (rows[start].0, rows[start].1) {
            end += 1;
        }
        let g = &rows[start..end];
        start = end;
        if g.len() < 2 {
            continue;
        }
        // Legs: a trade with an opposite one within `WASH_SLOTS` and
        // `WASH_TOLERANCE_BPS`; `same`: one of them in its own line.
        let mut leg = vec![false; g.len()];
        let mut same = vec![false; g.len()];
        let mut lo = 0;
        for i in 0..g.len() {
            let a = tr(&g[i]);
            while g[lo].2 + WASH_SLOTS < g[i].2 {
                lo += 1;
            }
            for j in lo..g.len() {
                if g[j].2 > g[i].2 + WASH_SLOTS {
                    break;
                }
                let b = tr(&g[j]);
                if j == i || b.side == a.side {
                    continue;
                }
                let (x, y) = (u128::from(a.token_raw), u128::from(b.token_raw));
                if x.abs_diff(y) * 10_000 <= WASH_TOLERANCE_BPS * x.max(y) {
                    leg[i] = true;
                    if g[i].3 == g[j].3 && a.line == b.line {
                        same[i] = true;
                    }
                }
            }
        }
        if !leg.iter().any(|&l| l) {
            continue;
        }
        let mut times: Vec<i64> = (0..g.len())
            .filter(|&i| leg[i])
            .map(|i| tr(&g[i]).time)
            .collect();
        times.sort_unstable();
        for i in 0..g.len() {
            if !leg[i] || g[i].3 as usize != c {
                continue;
            }
            let t = tr(&g[i]);
            let near = || {
                let a = times.partition_point(|&x| x < t.time.saturating_sub(WASH_WINDOW_MS));
                let b = times.partition_point(|&x| x <= t.time.saturating_add(WASH_WINDOW_MS));
                b - a >= WASH_MIN_LEGS
            };
            if same[i] || near() {
                mark(t, flags::WASH);
            }
        }
    }
    let mut marks: Vec<(u64, u8)> = flags_of.into_iter().collect();
    marks.sort_unstable();
    Marks { marks, bundles }
}
