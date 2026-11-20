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
use super::hour::{FxMap, FxSet, Key, Keys, NONE, Seq};
use crate::flat::decimal_f64;
use funrun_proto::compute::{Agg, Field, GroupKey};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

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

    /// The items of one job (its dictionary `hk`), in job order, as one
    /// stream fed them before [`Shards`]: ids interned as the items meet
    /// them.
    #[cfg(test)]
    pub fn feed(
        &mut self,
        p: &CPlan,
        items: Vec<Item>,
        hk: &Keys,
        keys: &mut Keys,
        hour: Option<i64>,
    ) {
        let mut remap = vec![NONE; hk.len()];
        for it in &items {
            for id in [it.mint, it.trader, it.quote] {
                if id != NONE && remap[id as usize] == NONE {
                    remap[id as usize] = keys.id(&hk.list[id as usize]);
                }
            }
        }
        self.feed_ids(p, items, &remap, hour);
    }

    /// The items of one job in job order, `remap` from the job's dictionary
    /// to the call's ([`intern`]); `hour`: the job's hour file (`None`: a
    /// token read, every hour of one token).
    pub fn feed_ids(&mut self, p: &CPlan, items: Vec<Item>, remap: &[u32], hour: Option<i64>) {
        let map = |id: u32| -> u32 { if id == NONE { NONE } else { remap[id as usize] } };
        let (_, ahead) = reach(p);
        let mut prev_mint = NONE;
        let mut carry_in = i64::MIN;
        for mut it in items {
            it.mint = map(it.mint);
            it.trader = map(it.trader);
            it.quote = map(it.quote);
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

/// A job's items of one anchored plan, cut by token for [`Shards`] (on the
/// job's worker).
pub(crate) struct Split {
    /// Ids of the job's dictionary the items name, in the order a single
    /// stream meets them (so the call's dictionary gets the ids it got when
    /// one thread fed every item).
    pub used: Vec<u32>,
    /// The items of each shard, in job order.
    pub parts: Vec<Vec<Item>>,
}

impl Split {
    pub fn bytes(&self) -> u64 {
        vec_bytes(&self.used) + self.parts.iter().map(vec_bytes).sum::<u64>()
    }
}

/// The shard of a token: the same in every job (a token's sequence goes to
/// one stream).
fn shard_of(k: &Key, n: usize) -> usize {
    if n <= 1 {
        return 0;
    }
    let h = match k {
        Key::Bin(b) => u64::from_le_bytes(b[..8].try_into().unwrap()),
        Key::Text(t) => {
            use std::hash::{BuildHasher, BuildHasherDefault};
            BuildHasherDefault::<super::hour::Fx>::default().hash_one(t)
        }
    };
    (h % n as u64) as usize
}

/// Cuts a job's sorted items (`finish_items`) into `n` shards by token.
pub(crate) fn split(items: Vec<Item>, hk: &Keys, n: usize) -> Split {
    let n = n.max(1);
    let mut seen = vec![false; hk.len()];
    let mut used = Vec::new();
    let mut parts: Vec<Vec<Item>> = (0..n).map(|_| Vec::new()).collect();
    let mut prev = (NONE, 0usize);
    for it in items {
        for id in [it.mint, it.trader, it.quote] {
            if id != NONE && !seen[id as usize] {
                seen[id as usize] = true;
                used.push(id);
            }
        }
        if it.mint != prev.0 {
            prev = (it.mint, shard_of(&hk.list[it.mint as usize], n));
        }
        parts[prev.1].push(it);
    }
    Split { used, parts }
}

/// The call's ids of the job's dictionary ids `used`, interned in that
/// order; other ids map to `NONE`.
pub(crate) fn intern(used: &[u32], hk: &Keys, keys: &mut Keys) -> Vec<u32> {
    let mut remap = vec![NONE; hk.len()];
    for &id in used {
        remap[id as usize] = keys.id(&hk.list[id as usize]);
    }
    remap
}

/// A plan's share of a batch: the call's ids of the job's dictionary, the
/// shard's items.
type Part = (Arc<Vec<u32>>, Vec<Item>);

/// One job's items for one shard: per plan (anchored ones), the job's
/// dictionary remapped to the call's, and the shard's items.
struct Batch {
    hour: Option<i64>,
    parts: Vec<Option<Part>>,
    bytes: u64,
}

/// One job's items of a plan for [`Shards::push`] (`None`: not anchored):
/// the job's dictionary remapped ([`intern`]) and the items of each shard.
pub(crate) type Fed = Option<(Vec<u32>, Vec<Vec<Item>>)>;

/// A shard's rows per plan, once finished.
type Finished = Vec<Option<Vec<Row>>>;

/// The anchors of a call's plans cut by token: each token's sequence is fed
/// to one shard's streams, in job order, and shards are fed on whichever
/// thread of the pass is free. A shard holds what a single stream holds for
/// its tokens (a token's carry, history, open anchors; anchor keys include
/// the token), so the rows are those of a single stream.
pub(crate) struct Shards {
    /// Per shard, a stream per plan (`None`: not anchored).
    state: Vec<Mutex<Vec<Option<Stream>>>>,
    queue: Vec<Mutex<VecDeque<Batch>>>,
    /// Batches queued or being fed.
    inflight: AtomicUsize,
    /// Bytes of each shard's streams.
    held: Vec<AtomicU64>,
    /// Bytes of the queued batches.
    queued: AtomicU64,
    /// Serializes [`Shards::publish`]: a stale total never overwrites a newer one.
    publishing: Mutex<()>,
}

impl Shards {
    pub fn new(plans: &[CPlan], n: usize) -> Shards {
        let n = n.max(1);
        Shards {
            state: (0..n)
                .map(|_| {
                    Mutex::new(
                        plans
                            .iter()
                            .map(|p| p.anchored.then(|| Stream::new(p)))
                            .collect(),
                    )
                })
                .collect(),
            queue: (0..n).map(|_| Mutex::new(VecDeque::new())).collect(),
            inflight: AtomicUsize::new(0),
            held: (0..n).map(|_| AtomicU64::new(0)).collect(),
            queued: AtomicU64::new(0),
            publishing: Mutex::new(()),
        }
    }

    pub fn len(&self) -> usize {
        self.state.len()
    }

    /// Bytes held: streams and queued batches.
    pub fn bytes(&self) -> u64 {
        self.held
            .iter()
            .map(|b| b.load(Ordering::Relaxed))
            .sum::<u64>()
            + self.queued.load(Ordering::Relaxed)
    }

    /// Stores [`Shards::bytes`] into `to`, read and stored under one lock, so
    /// the last store is never older than a push or feed that came before it.
    pub fn publish(&self, to: &AtomicU64) {
        let _g = self.publishing.lock().unwrap();
        to.store(self.bytes(), Ordering::Relaxed);
    }

    /// Batches queued in the fullest shard (a slow shard must not let the
    /// others' emptiness queue more jobs ahead of it).
    pub fn deepest(&self) -> usize {
        self.queue
            .iter()
            .map(|q| q.lock().unwrap().len())
            .max()
            .unwrap_or(0)
    }

    /// Batches queued or being fed.
    pub fn inflight(&self) -> usize {
        self.inflight.load(Ordering::Acquire)
    }

    /// Queues one job's items, jobs in order (one caller: the merger): per
    /// plan (anchored ones), the remapped dictionary and the items of each
    /// shard. Every shard gets a batch (its hour drops what it no longer
    /// needs).
    pub fn push(&self, hour: Option<i64>, plans: Vec<Fed>) {
        let n = self.len();
        let mut per: Vec<Batch> = (0..n)
            .map(|_| Batch {
                hour,
                parts: Vec::with_capacity(plans.len()),
                bytes: 0,
            })
            .collect();
        for plan in plans {
            match plan {
                Some((remap, parts)) => {
                    let share = vec_bytes(&remap) / n as u64;
                    let remap = Arc::new(remap);
                    for (b, items) in per.iter_mut().zip(parts) {
                        b.bytes += share + vec_bytes(&items);
                        b.parts.push(Some((remap.clone(), items)));
                    }
                }
                None => per.iter_mut().for_each(|b| b.parts.push(None)),
            }
        }
        for (q, b) in self.queue.iter().zip(per) {
            self.queued.fetch_add(b.bytes, Ordering::Relaxed);
            self.inflight.fetch_add(1, Ordering::AcqRel);
            q.lock().unwrap().push_back(b);
        }
    }

    /// Feeds the next batch of a shard no other thread is feeding, looking
    /// from shard `start` on; `work(n)`: trades the anchors read. Answers
    /// whether it fed one.
    pub fn help(&self, plans: &[CPlan], start: usize, work: &dyn Fn(u64)) -> bool {
        let n = self.len();
        for i in 0..n {
            let s = (start + i) % n;
            if self.queue[s].lock().unwrap().is_empty() {
                continue;
            }
            let Ok(mut streams) = self.state[s].try_lock() else {
                continue;
            };
            // Under the shard's lock: its batches are fed in queue order.
            let Some(b) = self.queue[s].lock().unwrap().pop_front() else {
                continue;
            };
            for ((p, st), part) in plans.iter().zip(streams.iter_mut()).zip(b.parts) {
                if let (Some(st), Some((remap, items))) = (st, part) {
                    let before = st.work;
                    st.feed_ids(p, items, &remap, b.hour);
                    work(st.work - before);
                }
            }
            self.held[s].store(
                streams.iter().flatten().map(Stream::mem).sum(),
                Ordering::Relaxed,
            );
            drop(streams);
            self.queued.fetch_sub(b.bytes, Ordering::Relaxed);
            self.inflight.fetch_sub(1, Ordering::AcqRel);
            return true;
        }
        false
    }

    /// Once every batch is fed: per plan (anchored ones), the rows of all
    /// shards in the order of a single stream's [`Stream::finish`] (by key,
    /// one row per key). Shards settle on up to `threads` threads.
    pub fn finish(self, plans: &[CPlan], par: super::Par) -> Vec<Option<Vec<Row>>> {
        let shards: Vec<Mutex<Option<Vec<Option<Stream>>>>> = self
            .state
            .into_iter()
            .map(|m| Mutex::new(Some(m.into_inner().unwrap())))
            .collect();
        let done: Mutex<Vec<(usize, Finished)>> = Mutex::new(Vec::new());
        let next = AtomicUsize::new(0);
        std::thread::scope(|s| {
            for _ in 0..par.threads.clamp(1, shards.len()) {
                s.spawn(|| {
                    par.charged(|| {
                        loop {
                            let i = next.fetch_add(1, Ordering::Relaxed);
                            let Some(slot) = shards.get(i) else { break };
                            let streams = slot.lock().unwrap().take().unwrap();
                            let rows: Vec<Option<Vec<Row>>> = plans
                                .iter()
                                .zip(streams)
                                .map(|(p, st)| {
                                    st.map(|mut st| {
                                        st.finish(p);
                                        st.rows
                                    })
                                })
                                .collect();
                            done.lock().unwrap().push((i, rows));
                        }
                    })
                });
            }
        });
        let mut done = done.into_inner().unwrap();
        done.sort_by_key(|d| d.0);
        let mut out: Vec<Option<Vec<Row>>> = plans.iter().map(|_| None).collect();
        for (_, shard) in done {
            for (o, rows) in out.iter_mut().zip(shard) {
                if let Some(rows) = rows {
                    o.get_or_insert_with(Vec::new).extend(rows);
                }
            }
        }
        for rows in out.iter_mut().flatten() {
            rows.sort_by(|a, b| a.key.cmp(&b.key));
        }
        out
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

    /// Rows as bits (NaN equals NaN).
    fn row_bits(rows: &[Row]) -> Vec<(super::super::eval::GK, Vec<(u8, u128)>)> {
        rows.iter()
            .map(|r| {
                let v = r
                    .vals
                    .iter()
                    .map(|v| match *v {
                        Val::Count(c) => (0, c as u128),
                        Val::Int(None) => (1, 0),
                        Val::Int(Some(x)) => (2, x),
                        Val::F(f) => (3, f.to_bits() as u128),
                    })
                    .collect();
                (r.key, v)
            })
            .collect()
    }

    /// Streams cut by token give, over many hours, the rows and the call's
    /// dictionary (ids included) of the single stream that fed every trade.
    #[test]
    fn shards_give_the_rows_of_one_stream() {
        let h0 = 500_000i64;
        let v = serde_json::json!({
            "range": {"since": h0 * HOUR_MS, "until": (h0 + 8) * HOUR_MS},
            "quote": "any",
            "anchors": {"by": ["trader", "token", "quoteMint"], "where": {"side": "buy"}},
            "measures": {"t": {"anchor": "timeMs"},
                "before": {"asOf": "execPrice", "offsetMs": -90_000},
                "after": {"asOf": "execPrice", "offsetMs": [3_000, 600_000]},
                "n": {"count": true, "window": [-5_000, 1_200_000]},
                "v": {"sum": "quoteAmount", "window": [0, 10_000]},
                "d": {"countDistinct": "trader", "window": [0, 3_600_000]}}
        });
        let plan = Arc::new(
            funrun_proto::compute::parse(&v, (h0 + 30) * HOUR_MS)
                .unwrap()
                .remove(0),
        );
        let p = CPlan::new(&plan, None, Vec::new());
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move |m: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % m
        };
        let key = |tag: u8, i: u64| {
            let mut b = [0u8; 32];
            b[0] = tag;
            b[1..9].copy_from_slice(&i.to_le_bytes());
            // Spread over the shards (the first 8 bytes choose).
            b[..8]
                .iter_mut()
                .for_each(|c| *c ^= (i as u8).wrapping_mul(37));
            Key::Bin(b)
        };
        // Hours of trades, each with its own dictionary (in its own order).
        let mut jobs = Vec::new();
        for h in 0..8i64 {
            let mut hk = Keys::default();
            let mut items = Vec::new();
            for _ in 0..3_000 {
                let m = next(60);
                let mint = hk.take(key(1, m));
                let trader = if next(20) == 0 {
                    NONE
                } else {
                    hk.take(key(2, next(200)))
                };
                let quote = hk.take(key(3, next(2)));
                let t = (h0 + h) * HOUR_MS + next(HOUR_MS as u64) as i64 - 30_000;
                let mut it = item(mint, t, next(3) == 0);
                it.seq = (next(1 << 40) as u128, next(4));
                it.trader = trader;
                it.quote = quote;
                it.side = (!it.candidate) as u8;
                it.quote_raw = 1 + next(1_000_000_000);
                it.token_raw = 1 + next(1_000_000_000_000);
                it.mask = next(64) as u32 | 0b11;
                items.push(it);
            }
            finish_items(&mut items);
            jobs.push((h0 + h, hk, items));
        }
        let mut one = Stream::new(&p);
        let mut want_keys = Keys::default();
        for (h, hk, items) in &jobs {
            one.feed(&p, items.clone(), hk, &mut want_keys, Some(*h));
        }
        one.finish(&p);
        let plans = [p];
        for n in [1, 2, 5] {
            let shards = Shards::new(&plans, n);
            let mut keys = Keys::default();
            for (i, (h, hk, items)) in jobs.iter().enumerate() {
                let s = split(items.clone(), hk, n);
                let remap = intern(&s.used, hk, &mut keys);
                shards.push(Some(*h), vec![Some((remap, s.parts))]);
                // Fed now and then, behind the pushes.
                if i % 3 == 2 {
                    while shards.help(&plans, i, &|_| {}) {}
                }
            }
            while shards.help(&plans, 0, &|_| {}) {}
            assert_eq!(shards.inflight(), 0);
            let cpu = AtomicU64::new(0);
            let rows = shards
                .finish(
                    &plans,
                    super::super::Par {
                        threads: 3,
                        cpu: &cpu,
                    },
                )
                .remove(0)
                .unwrap();
            assert_eq!(keys.list, want_keys.list, "{n} shards: dictionary");
            assert_eq!(rows.len(), one.rows.len(), "{n} shards: rows");
            assert!(rows.len() > 1_000, "{}", rows.len());
            assert_eq!(row_bits(&rows), row_bits(&one.rows), "{n} shards: rows");
        }
    }
}
