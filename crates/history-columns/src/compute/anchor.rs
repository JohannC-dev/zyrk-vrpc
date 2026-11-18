//! Plans with `anchors`: one row per anchor (the first trade, in its
//! token's sequence, of each group of `anchors.by`), measured on that
//! trade and on its token's trades around it.
//!
//! The precision rule (`docs/FUNCTIONS.md`, "Anchored windows"): order and
//! timing are exact within one token, never across tokens.
//! - The **sequence** of a token: its trades the plan keeps (quote rule,
//!   `where`), in the order of `ctx.data.tokenTrades(mint, { withOrder:
//!   true })`: hour files in increasing order, each by `(slot, txIndex,
//!   eventIndex, line, op)` (on-chain order when known; an unknown
//!   transaction last in its slot, then provider order).
//! - The **sequence time** of a trade: the largest `timeMs` of the trades up
//!   to it in the sequence (it never goes back). `order.blockTimeMs` (1 s)
//!   is never used.
//! - With `t` the anchor's sequence time, an offset `n >= 0` looks at the
//!   trades at or after the anchor in the sequence, a negative one at those
//!   before it: `asOf` (before) is the last of them with sequence time
//!   `<= t + n` (and `>= t + n - within`); `asOf` (after) the first with
//!   sequence time `>= t + n` (and `< t + n + within`); a window `[a, b)`
//!   holds those with sequence time in `[t + a, t + b)` (`a >= 0`: from the
//!   anchor on).
//!
//! Workers give each job's kept trades as [`Item`]s, sorted by token and
//! sequence, with their sequence time within the job; the merger, in job
//! (hour) order, carries each token's sequence time across hours and runs
//! the anchors as a stream: an anchor opens at its trade, reads the trades
//! before it it needs from a short history, then each next trade of its
//! token until its last measure is settled.
//!
//! Memory: the short history of each token (trades within the reach before
//! an anchor) and the open anchors are also dropped by the hour of the job
//! merged: a trade of a later hour file has a time at most an hour before
//! that file's hour, so what lies before `hour - 1h - reach` is never read
//! again, and an anchor whose window ended before `hour - 1h` is settled.
//! Without it, a token that stops trading kept its history to the end.
use super::eval::{Acc, CPlan, Row, Val, acc_merge, acc_new, finish_acc, table_bytes, vec_bytes};
use super::hour::{FxMap, FxSet, Keys, NONE, Seq};
use crate::flat::decimal_f64;
use funrun_proto::compute::{Agg, Field, GroupKey};
use std::collections::VecDeque;

/// One kept trade of a job, ids of the job's dictionary until merged.
#[derive(Clone, Debug)]
pub(crate) struct Item {
    pub seq: Seq,
    pub time: i64,
    /// Sequence time within the job (filled by [`finish_items`]).
    pub eff: i64,
    pub quote_raw: u64,
    pub token_raw: u64,
    /// The token's creation time (`i64::MIN`: unknown).
    pub created: i64,
    pub mint: u32,
    pub trader: u32,
    pub quote: u32,
    /// Bit `m`: the `where` of measure `m` holds (or it has none).
    pub mask: u32,
    pub side: u8,
    pub protocol: u8,
    pub quote_decimals: u8,
    pub token_decimals: u8,
    /// The trade passes `anchors.where`.
    pub candidate: bool,
}

const ITEM_BYTES: u64 = std::mem::size_of::<Item>() as u64;
const HOUR_MS: i64 = 3_600_000;

/// Sorts a job's items by token and sequence and fills their sequence time
/// within the job.
pub(crate) fn finish_items(items: &mut [Item]) {
    items.sort_by_key(|i| (i.mint, i.seq));
    let mut prev = (NONE, i64::MIN);
    for i in items.iter_mut() {
        if i.mint != prev.0 {
            prev = (i.mint, i64::MIN);
        }
        prev.1 = prev.1.max(i.time);
        i.eff = prev.1;
    }
}

impl Item {
    fn quote_amount(&self) -> f64 {
        decimal_f64(self.quote_raw as i128, self.quote_decimals as u32)
    }
    fn token_amount(&self) -> f64 {
        decimal_f64(self.token_raw as i128, self.token_decimals as u32)
    }
    fn int(&self, f: Field) -> u64 {
        match f {
            Field::QuoteRaw => self.quote_raw,
            _ => self.token_raw,
        }
    }
    fn float(&self, f: Field) -> Option<f64> {
        Some(match f {
            Field::TimeMs => self.time as f64,
            Field::AgeMs => {
                if self.created == i64::MIN {
                    return None;
                }
                (self.time - self.created) as f64
            }
            Field::QuoteAmount => self.quote_amount(),
            Field::TokenAmount => self.token_amount(),
            Field::ExecPrice => self.quote_amount() / self.token_amount(),
            Field::QuoteRaw | Field::TokenRaw => self.int(f) as f64,
            _ => return None,
        })
    }
    /// The value of a field as a measure answers it.
    fn value(&self, f: Field) -> Val {
        if f.integer() {
            Val::Int(Some(self.int(f) as u128))
        } else {
            Val::F(self.float(f).unwrap_or(f64::NAN))
        }
    }
}

/// An anchor whose measures are not all settled.
struct Open {
    key: super::eval::GK,
    anchor: Item,
    t: i64,
    accs: Vec<Acc>,
    sets: Vec<FxSet<u32>>,
    /// Per measure, an as-of trade found (before: the last so far).
    asof: Vec<Option<Val>>,
    /// Per measure, settled.
    settled: Vec<bool>,
    /// Sequence time past which nothing changes.
    until: i64,
    /// Bytes of its distinct sets' tables.
    set_bytes: u64,
}

/// Bytes of an open anchor but its sets' tables.
fn open_bytes(measures: usize) -> u64 {
    use std::mem::size_of;
    (size_of::<Open>()
        + measures * (size_of::<Acc>() + size_of::<FxSet<u32>>() + size_of::<Option<Val>>() + 1)
        + 4 * 16) as u64
}
/// Bytes of a settled row.
fn row_bytes(measures: usize) -> u64 {
    (std::mem::size_of::<Row>() + measures * std::mem::size_of::<Val>() + 16) as u64
}

/// The anchors of one plan, run over the merged jobs.
pub(crate) struct Stream {
    /// Sequence time of each token so far (call ids).
    carry: FxMap<u32, i64>,
    seen: FxSet<super::eval::GK>,
    recent: FxMap<u32, VecDeque<Item>>,
    open: FxMap<u32, Vec<Open>>,
    pub rows: Vec<Row>,
    /// How far back an anchor reads before its trade.
    back: i64,
    /// Bytes of the histories' trades, open anchors and rows (the tables
    /// themselves: [`Stream::mem`]).
    held: u64,
    /// Trades read by the anchors (work).
    pub work: u64,
}

fn reach(p: &CPlan) -> (i64, i64) {
    let (mut back, mut ahead) = (0i64, 0i64);
    for m in p.measures() {
        match (m.agg, m.window) {
            (
                Agg::AsOf {
                    offset_ms,
                    after,
                    within_ms,
                    ..
                },
                _,
            ) => {
                if after {
                    back = back.max(-offset_ms);
                    ahead = ahead.max(offset_ms + within_ms);
                } else {
                    // A positive offset looks from the anchor on: no history.
                    if offset_ms < 0 {
                        back = back.max(within_ms - offset_ms);
                    }
                    ahead = ahead.max(offset_ms + 1);
                }
            }
            (_, Some((a, b))) => {
                back = back.max(-a);
                ahead = ahead.max(b);
            }
            _ => {}
        }
    }
    (back.max(0), ahead.max(1))
}

impl Stream {
    pub fn new(p: &CPlan) -> Stream {
        Stream {
            carry: FxMap::default(),
            seen: FxSet::default(),
            recent: FxMap::default(),
            open: FxMap::default(),
            rows: Vec::new(),
            back: reach(p).0,
            held: 0,
            work: 0,
        }
    }

    /// Bytes held, estimated from sizes and capacities.
    pub fn mem(&self) -> u64 {
        use std::mem::size_of;
        self.held
            + table_bytes(self.carry.capacity(), size_of::<(u32, i64)>())
            + table_bytes(self.seen.capacity(), size_of::<super::eval::GK>())
            + table_bytes(self.recent.capacity(), size_of::<(u32, VecDeque<Item>)>())
            + table_bytes(self.open.capacity(), size_of::<(u32, Vec<Open>)>())
            + vec_bytes(&self.rows)
    }

    /// After the job of `hour`: drops what no later trade can read (see the
    /// module's comment).
    fn evict(&mut self, p: &CPlan, hour: i64) {
        let horizon = (hour - 1).saturating_mul(HOUR_MS);
        let back = self.back;
        let mut dropped = 0u64;
        self.recent.retain(|_, r| {
            while r
                .front()
                .is_some_and(|f| f.eff < horizon.saturating_sub(back))
            {
                r.pop_front();
                dropped += ITEM_BYTES;
            }
            !r.is_empty()
        });
        let m = p.measures().len();
        let mut settled = Vec::new();
        self.open.retain(|_, os| {
            let mut i = 0;
            while i < os.len() {
                if os[i].until <= horizon {
                    settled.push(os.swap_remove(i));
                } else {
                    i += 1;
                }
            }
            !os.is_empty()
        });
        for o in settled {
            dropped += open_bytes(m) + o.set_bytes;
            self.rows.push(settle(p, o));
            self.held += row_bytes(m);
        }
        self.held = self.held.saturating_sub(dropped);
    }

    /// The items of one job (its dictionary `hk`), in job order; `hour`:
    /// the job's hour file (`None`: a token read, every hour of one token).
    pub fn feed(
        &mut self,
        p: &CPlan,
        items: Vec<Item>,
        hk: &Keys,
        keys: &mut Keys,
        hour: Option<i64>,
    ) {
        let mut remap = vec![NONE; hk.len()];
        let mut map = |id: u32, keys: &mut Keys| -> u32 {
            if id == NONE {
                return NONE;
            }
            let r = &mut remap[id as usize];
            if *r == NONE {
                *r = keys.id(&hk.list[id as usize]);
            }
            *r
        };
        let (_, ahead) = reach(p);
        let mut prev_mint = NONE;
        let mut carry_in = i64::MIN;
        for mut it in items {
            it.mint = map(it.mint, keys);
            it.trader = map(it.trader, keys);
            it.quote = map(it.quote, keys);
            if it.mint != prev_mint {
                prev_mint = it.mint;
                carry_in = self.carry.get(&it.mint).copied().unwrap_or(i64::MIN);
            }
            it.eff = it.eff.max(carry_in);
            self.carry.insert(it.mint, it.eff);
            // An anchor opens at the first candidate of its key.
            let opened = if it.candidate {
                let key = anchor_key(p, &it);
                if self.seen.insert(key) {
                    let mut o = Open {
                        key,
                        t: it.eff,
                        accs: p.measures().iter().map(acc_new).collect(),
                        sets: vec![FxSet::default(); p.measures().len()],
                        asof: vec![None; p.measures().len()],
                        settled: vec![false; p.measures().len()],
                        until: it.eff.saturating_add(ahead),
                        anchor: it.clone(),
                        set_bytes: 0,
                    };
                    // The trades before it it reads.
                    if let Some(r) = self.recent.get(&it.mint) {
                        for b in r {
                            self.work += 1;
                            step(p, &mut o, b, false);
                        }
                    }
                    Some(o)
                } else {
                    None
                }
            } else {
                None
            };
            let open = self.open.entry(it.mint).or_default();
            let m = p.measures().len();
            if let Some(o) = opened {
                self.held += open_bytes(m) + o.set_bytes;
                open.push(o);
            }
            // This trade, for every anchor of its token not settled.
            let mut i = 0;
            while i < open.len() {
                self.work += 1;
                self.held += step(p, &mut open[i], &it, true);
                if it.eff >= open[i].until || open[i].settled.iter().all(|s| *s) {
                    let o = open.swap_remove(i);
                    self.held = self.held.saturating_sub(open_bytes(m) + o.set_bytes);
                    self.rows.push(settle(p, o));
                    self.held += row_bytes(m);
                } else {
                    i += 1;
                }
            }
            if self.back > 0 {
                let r = self.recent.entry(it.mint).or_default();
                r.push_back(it.clone());
                self.held += ITEM_BYTES;
                while r.front().is_some_and(|f| f.eff < it.eff - self.back) {
                    r.pop_front();
                    self.held = self.held.saturating_sub(ITEM_BYTES);
                }
            }
        }
        if let Some(h) = hour {
            self.evict(p, h);
        }
    }

    /// Settles the anchors still open (the range ended).
    pub fn finish(&mut self, p: &CPlan) {
        let mut open: Vec<(u32, Vec<Open>)> = std::mem::take(&mut self.open).into_iter().collect();
        open.sort_by_key(|(m, _)| *m);
        for (_, os) in open {
            for o in os {
                self.rows.push(settle(p, o));
            }
        }
        // Deterministic order before the plan's own (finish sorts).
        self.rows.sort_by(|a, b| a.key.cmp(&b.key));
    }
}

fn anchor_key(p: &CPlan, it: &Item) -> super::eval::GK {
    let mut k = [0u64; 5];
    for (j, g) in p.keys().iter().enumerate() {
        k[j] = match g {
            GroupKey::Token => it.mint as u64,
            GroupKey::Trader => it.trader as u64,
            GroupKey::QuoteMint => it.quote as u64,
            GroupKey::Side => it.side as u64,
            GroupKey::Protocol => it.protocol as u64,
            // Refused by the parser.
            GroupKey::Time(_) | GroupKey::Age(_) => 0,
        };
    }
    k
}

/// Trade `b` for anchor `o`: `after` it is at or after the anchor in the
/// sequence (else before it). Answers the bytes its distinct sets grew by.
fn step(p: &CPlan, o: &mut Open, b: &Item, after: bool) -> u64 {
    let t = o.t;
    let before = o.set_bytes;
    for (mi, m) in p.measures().iter().enumerate() {
        if o.settled[mi] {
            continue;
        }
        let pass = b.mask & (1 << mi) != 0;
        match (m.agg, m.window) {
            (Agg::Anchor(_) | Agg::Ratio(..), _) => o.settled[mi] = true,
            (
                Agg::AsOf {
                    field,
                    offset_ms,
                    after: forward,
                    within_ms,
                },
                _,
            ) => {
                let at = t.saturating_add(offset_ms);
                // Where this offset looks: from the anchor on, or before it.
                let side_ok = (offset_ms >= 0) == after || (forward && offset_ms < 0);
                if forward {
                    if b.eff >= at.saturating_add(within_ms) {
                        o.settled[mi] = true;
                    } else if b.eff >= at && side_ok && pass {
                        o.asof[mi] = Some(b.value(field));
                        o.settled[mi] = true;
                    }
                } else if b.eff > at {
                    if after {
                        o.settled[mi] = true;
                    }
                } else if b.eff >= at.saturating_sub(within_ms) && side_ok && pass {
                    o.asof[mi] = Some(b.value(field));
                }
            }
            (agg, Some((from, to))) => {
                if after && b.eff >= t.saturating_add(to) {
                    o.settled[mi] = true;
                    continue;
                }
                let lo = t.saturating_add(from);
                let hi = t.saturating_add(to);
                let inside = b.eff >= lo && b.eff < hi && (after || from < 0);
                if !inside || !pass {
                    continue;
                }
                let cap = o.sets[mi].capacity();
                update(&mut o.accs[mi], &mut o.sets[mi], agg, b);
                let now = o.sets[mi].capacity();
                if now != cap {
                    o.set_bytes += table_bytes(now, 4) - table_bytes(cap, 4);
                }
            }
            _ => o.settled[mi] = true,
        }
    }
    o.set_bytes - before
}

fn update(acc: &mut Acc, set: &mut FxSet<u32>, agg: Agg, b: &Item) {
    match agg {
        Agg::Count => acc_merge(acc, Acc::Count(1)),
        Agg::CountDistinct(f) => {
            let v = match f {
                Field::Token => b.mint,
                Field::Trader => b.trader,
                _ => b.quote,
            };
            if v != NONE {
                set.insert(v);
            }
        }
        agg => {
            let Some(f) = agg.field() else { return };
            if f.integer() {
                let v = b.int(f);
                let x = match agg {
                    Agg::Sum(_) => Acc::SumI(v as u128),
                    Agg::Min(_) => Acc::MinI(Some(v)),
                    Agg::Max(_) => Acc::MaxI(Some(v)),
                    Agg::Avg(_) => Acc::AvgI(v as u128, 1),
                    Agg::First(_) => Acc::FirstI(b.seq, Some(v)),
                    _ => Acc::LastI(b.seq, Some(v)),
                };
                acc_merge(acc, x);
            } else {
                let Some(v) = b.float(f) else { return };
                if v.is_nan() {
                    return;
                }
                let x = match agg {
                    Agg::Sum(_) => Acc::SumF(v),
                    Agg::Min(_) => Acc::MinF(v),
                    Agg::Max(_) => Acc::MaxF(v),
                    Agg::Avg(_) => Acc::AvgF(v, 1),
                    Agg::First(_) => Acc::FirstF(b.seq, v),
                    _ => Acc::LastF(b.seq, v),
                };
                acc_merge(acc, x);
            }
        }
    }
}

fn settle(p: &CPlan, o: Open) -> Row {
    let mut vals: Vec<Val> = p
        .measures()
        .iter()
        .enumerate()
        .map(|(mi, m)| match m.agg {
            Agg::Anchor(f) => o.anchor.value(f),
            Agg::AsOf { field, .. } => o.asof[mi].unwrap_or(if field.integer() {
                Val::Int(None)
            } else {
                Val::F(f64::NAN)
            }),
            _ => finish_acc(&o.accs[mi], Some(&o.sets[mi])),
        })
        .collect();
    for (mi, m) in p.measures().iter().enumerate() {
        if let Agg::Ratio(a, b) = m.agg {
            vals[mi] = Val::F(vals[a].as_f64() / vals[b].as_f64());
        }
    }
    Row { key: o.key, vals }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compute::hour::Key;
    use std::sync::Arc;

    fn item(mint: u32, time: i64, candidate: bool) -> Item {
        Item {
            seq: (time as u128, 0),
            time,
            eff: time,
            quote_raw: 1,
            token_raw: 1,
            created: i64::MIN,
            mint,
            trader: NONE,
            quote: NONE,
            mask: u32::MAX,
            side: 0,
            protocol: 0,
            quote_decimals: 9,
            token_decimals: 6,
            candidate,
        }
    }

    /// A token that stops trading no longer keeps its history (and its open
    /// anchors) to the end of the range: an asOf before the anchor read a
    /// day of tokens trading once each into `compute_memory_limit`.
    #[test]
    fn histories_and_anchors_are_dropped_by_the_hour() {
        let h0 = 500_000i64;
        let v = serde_json::json!({
            "range": {"since": h0 * HOUR_MS, "until": (h0 + 24) * HOUR_MS},
            "quote": "any",
            "anchors": {"by": ["token", "quoteMint"], "where": {"side": "sell"}},
            "measures": {"p": {"asOf": "execPrice", "offsetMs": -90_000},
                "n": {"count": true, "window": [0, 600_000]}}
        });
        let plan = Arc::new(
            funrun_proto::compute::parse(&v, (h0 + 30) * HOUR_MS)
                .unwrap()
                .remove(0),
        );
        let p = CPlan::new(&plan, None, Vec::new());
        let mut s = Stream::new(&p);
        let mut keys = Keys::default();
        let mut peak = 0u64;
        for h in 0..24i64 {
            // 5 000 new tokens an hour, each one buy (history) and no anchor.
            let mut hk = Keys::default();
            let items: Vec<Item> = (0..5_000u32)
                .map(|i| {
                    let mut b = [0u8; 32];
                    b[..8].copy_from_slice(&((h as u64) << 32 | i as u64).to_le_bytes());
                    let id = hk.take(Key::Bin(b));
                    item(id, (h0 + h) * HOUR_MS + i as i64, false)
                })
                .collect();
            s.feed(&p, items, &hk, &mut keys, Some(h0 + h));
            peak = peak.max(s.recent.values().map(|r| r.len()).sum::<usize>() as u64);
        }
        // At most the hours within the reach (and the hour of slack) stay.
        assert!(peak <= 3 * 5_000, "{peak}");
        let kept: usize = s.recent.values().map(|r| r.len()).sum();
        assert!(kept <= 3 * 5_000, "{kept}");
        // An anchor whose window ended an hour ago is settled, not kept.
        let mut hk = Keys::default();
        let id = hk.take(Key::Bin([7; 32]));
        s.feed(
            &p,
            vec![item(id, (h0 + 24) * HOUR_MS, true)],
            &hk,
            &mut keys,
            Some(h0 + 24),
        );
        assert_eq!(s.open.values().map(Vec::len).sum::<usize>(), 1);
        s.feed(&p, Vec::new(), &Keys::default(), &mut keys, Some(h0 + 26));
        assert!(s.open.is_empty());
        assert_eq!(s.rows.len(), 1);
    }
}
