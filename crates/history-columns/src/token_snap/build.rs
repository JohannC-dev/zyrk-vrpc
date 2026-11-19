//! Building `snap.t2` hour after hour ([`Builder`], `thp2-snapshots`).
//!
//! The hours of the store are built in increasing order, each from its
//! trades (its `cols.t2` when current, else its blocks, with its
//! `order.t2`) and the state of its tokens so far ([`Tracker`]). The state
//! lives in memory only: a token idle for `idle_hours`, or every token
//! after a restart or when an earlier hour must be rebuilt, gets its state
//! back from its own past ([`History`]: its trades read as `ctx.data` reads
//! them, from its creation hour to the hour before), the first time it
//! trades again. Memory is the tokens active in the last `idle_hours`
//! (their wallets' positions), whatever the retention.
//!
//! A pass ([`Builder::pass`]) finds the first hour whose file is missing or
//! no longer matches the store (its manifest entry: revision, content
//! hash, `order.t2` content: a copy with the same content keeps it, its
//! metadata recorded), drops what the manifest says about it and every
//! later hour, then builds from there. Tokens whose creation hour left the
//! store (retention) are dropped first, as a restart would. An hour waits (the pass stops) until its
//! `order.t2` is current (at most `order_wait_ms` after the hour's end) and
//! its `cols.t2` too (at most `cols_wait_ms`; read from its blocks after).
use super::file::{self, Creation, Entry, Manifest, Source, TokRows};
use super::state::{Interner, Tok, Tr};
use super::{HOUR, NF};
use crate::allhours::AllHours;
use crate::compute::hour::{Create, FxMap, Key, Keys, NONE, Piece, Seq, seq};
use crate::{ColumnsReader, Live, derived};
use anyhow::{Context, Result};
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter, market_flags as mf};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::Instant;
use token_history::thp2::{HourFiles, hour_row, rename_durable};

/// A token's past, as its token reads give it, a part at a time.
pub(crate) enum Past<'a> {
    /// Its first creation: time, file hour, creator.
    Created {
        created: i64,
        hour: i64,
        creator: Option<Key>,
    },
    /// A file hour from the creation's, in order: its rejected operations,
    /// then its trades in sequence order.
    Hour {
        hour: i64,
        skipped: u64,
        trades: &'a [PastTrade],
    },
}
pub(crate) struct PastTrade {
    pub time: i64,
    pub side: u8,
    pub protocol: u8,
    pub quote: Key,
    pub quote_raw: u64,
    pub token_raw: u64,
    pub quote_decimals: u8,
    pub token_decimals: u8,
    pub trader: Option<Key>,
}

/// Where a token's state comes back from.
pub(crate) trait History {
    /// The first creation of `mint`, then its file hours from the
    /// creation's to `before` (excluded), given to `each` one at a time
    /// (a token's whole past is never held); `false` without a creation.
    fn past(&mut self, mint: &Key, before: i64, each: &mut dyn FnMut(Past<'_>)) -> Result<bool>;
}

/// A token's past from token reads (`ctx.data`'s reads), the store's hours
/// starting at `first_ms`.
pub(crate) struct TokenReads<'a> {
    pub reader: &'a dyn HistoryReader,
    pub first_ms: i64,
    /// Longest window of one read ([`READ_WINDOW`]).
    pub window: i64,
    /// Reads made (tests).
    pub reads: std::rc::Rc<std::cell::Cell<u64>>,
}

/// Longest window of one read (the reader's limit is 31 days).
const READ_WINDOW: i64 = 30 * 24 * HOUR;

fn request(m: &str, since: i64, until: i64, after: Option<i64>, events: bool) -> ReadRequest {
    ReadRequest {
        scope: Scope::Token(m.into()),
        since_ms: since.max(0),
        until_ms: until,
        side: SideFilter::Any,
        with_signatures: false,
        allow_partial: true,
        after_hour: after,
        with_market: events,
        with_events: events,
        with_order: !events,
        with_tx: false,
        columns: None,
        market_columns_listed: false,
    }
}

fn read_err(e: funrun_proto::columns::ReadError) -> anyhow::Error {
    anyhow::anyhow!("{}: {}", e.code, e.message)
}

impl TokenReads<'_> {
    /// The token's first creation: the first `create` event of its first
    /// hours (a few trades may be filed an hour before it).
    fn creation(&self, m: &str, before: i64) -> Result<Option<(i64, i64, Option<Key>)>> {
        let mut w = self.first_ms - HOUR;
        while w < before * HOUR {
            let until = (w + READ_WINDOW).min(before * HOUR + HOUR);
            let mut after = None;
            let mut seen = 0;
            while seen < 3 {
                let r = request(m, w, until, after, true);
                self.reads.set(self.reads.get() + 1);
                let Some(b) = self.reader.read_hour(&r).map_err(read_err)? else {
                    break;
                };
                if b.hour >= before {
                    return Ok(None);
                }
                after = Some(b.hour);
                seen += 1;
                let mut best: Option<(u32, i64, Option<Key>)> = None;
                if let Some(mk) = b.market.as_ref() {
                    for i in 0..b.len {
                        if b.side[i] == 2
                            && mk.event[i] == mf::EVENT_CREATE
                            && best.as_ref().is_none_or(|x| b.line[i] < x.0)
                        {
                            let s = mk.signer[i];
                            best = Some((
                                b.line[i],
                                b.time_ms[i] as i64,
                                (s >= 0).then(|| Key::of(&b.addresses[s as usize])),
                            ));
                        }
                    }
                }
                if let Some((_, t, c)) = best {
                    return Ok(Some((b.hour, t, c)));
                }
            }
            if seen > 0 {
                return Ok(None);
            }
            w = until;
        }
        Ok(None)
    }
}

/// File hours being read: rejected operations and trades (with their
/// sequence keys).
type Pending = std::collections::BTreeMap<i64, (u64, Vec<(Seq, PastTrade)>)>;

/// Gives `each` the pending hours before `upto`, in order, each in its
/// sequence order.
fn flush(pending: &mut Pending, upto: i64, each: &mut dyn FnMut(Past<'_>)) {
    while let Some(e) = pending.first_entry()
        && *e.key() < upto
    {
        let (hour, (skipped, mut v)) = e.remove_entry();
        v.sort_by_key(|x| x.0);
        let trades: Vec<PastTrade> = v.into_iter().map(|x| x.1).collect();
        each(Past::Hour {
            hour,
            skipped,
            trades: &trades,
        });
    }
}

impl History for TokenReads<'_> {
    fn past(&mut self, mint: &Key, before: i64, each: &mut dyn FnMut(Past<'_>)) -> Result<bool> {
        let m = mint.text();
        let Some((hour, created, creator)) = self.creation(&m, before)? else {
            return Ok(false);
        };
        each(Past::Created {
            created,
            hour,
            creator,
        });
        // Trades of the file hours `[hour, before)`, read in windows of at
        // most 30 days, given hour by hour. A token read takes file hour
        // `h` for the trades timed in `[(h - 1) HOUR, (h + 2) HOUR)` only: once a
        // window up to `until` is read, the hours up to `until / HOUR - 2`
        // are whole (later windows never return them); an hour cut by two
        // windows waits for the second, and is merged in its sequence order.
        let mut pending = Pending::new();
        let (mut w, end) = ((hour - 2) * HOUR, (before + 1) * HOUR);
        while w < end {
            let until = (w + self.window).min(end);
            let mut after = Some(hour - 1);
            loop {
                let r = request(&m, w, until, after, false);
                self.reads.set(self.reads.get() + 1);
                let Some(b) = self.reader.read_hour(&r).map_err(read_err)? else {
                    break;
                };
                if b.hour >= before {
                    break;
                }
                after = Some(b.hour);
                flush(&mut pending, b.hour.min(until.div_euclid(HOUR) - 1), each);
                let e = pending.entry(b.hour).or_default();
                e.0 += b.skipped as u64;
                let o = b.order.as_ref();
                for i in 0..b.len {
                    if b.side[i] > 1 {
                        continue;
                    }
                    let tr = b.trader[i];
                    let slot = b.slot[i];
                    let sq = seq(
                        b.hour,
                        if slot.is_finite() && slot >= 0.0 {
                            slot as u64
                        } else {
                            0
                        },
                        o.map_or(u32::MAX, |o| o.tx_index[i]),
                        o.map_or(u16::MAX, |o| o.event_index[i]),
                        b.line[i],
                        b.op[i],
                    );
                    e.1.push((
                        sq,
                        PastTrade {
                            time: b.time_ms[i] as i64,
                            side: b.side[i],
                            protocol: b.protocol[i],
                            quote: Key::of(&b.addresses[b.quote_mint[i] as usize]),
                            quote_raw: b.quote_raw[i],
                            token_raw: b.token_raw[i],
                            quote_decimals: b.quote_decimals[i],
                            token_decimals: b.token_decimals[i],
                            trader: (tr >= 0).then(|| Key::of(&b.addresses[tr as usize])),
                        },
                    ));
                }
            }
            flush(&mut pending, until.div_euclid(HOUR) - 1, each);
            w = until;
        }
        flush(&mut pending, i64::MAX, each);
        Ok(true)
    }
}

/// What a tracker gives for one hour.
pub(crate) struct HourOut {
    pub toks: Vec<TokRows>,
    pub creations: Vec<Creation>,
    pub woken: u64,
    pub woken_found: u64,
    pub wake_ns: u64,
    /// Mints with trades in the hour (tracked or not).
    pub mints: u64,
    pub trades: u64,
}

/// The state of every token, carried from hour to hour.
pub(crate) struct Tracker {
    toks: Vec<Option<Tok>>,
    free: Vec<usize>,
    by_mint: FxMap<Key, usize>,
    /// Mints trading without a known creation (created before the store),
    /// with the last hour seen.
    untracked: FxMap<Key, i64>,
    wallets: Interner,
    quotes: Interner,
    scratch: Vec<i64>,
    pub idle_hours: i64,
    /// Distinct wallets of the tokens held when last counted, and the
    /// hours since.
    live_wallets: usize,
    hours_since_count: u32,
    /// [`COMPACT_MIN`] (tests lower it).
    compact_min: usize,
}

/// Wallet dictionary compacted when it holds this many times the distinct
/// wallets of the tokens held (and at least [`COMPACT_MIN`]); counted when
/// it reaches that many times the last count, or every [`COUNT_HOURS`].
const COMPACT_FACTOR: usize = 2;
const COMPACT_MIN: usize = 1 << 20;
const COUNT_HOURS: u32 = 12;
/// Hours a mint seen without a creation is remembered.
const UNTRACKED_HOURS: i64 = 72;

impl Tracker {
    pub fn new(idle_hours: i64) -> Tracker {
        Tracker {
            toks: Vec::new(),
            free: Vec::new(),
            by_mint: FxMap::default(),
            untracked: FxMap::default(),
            wallets: Interner::default(),
            quotes: Interner::default(),
            scratch: Vec::new(),
            idle_hours,
            live_wallets: 0,
            hours_since_count: 0,
            compact_min: COMPACT_MIN,
        }
    }

    fn insert(&mut self, t: Tok) -> usize {
        let k = t.mint.clone();
        let i = match self.free.pop() {
            Some(i) => {
                self.toks[i] = Some(t);
                i
            }
            None => {
                self.toks.push(Some(t));
                self.toks.len() - 1
            }
        };
        self.by_mint.insert(k, i);
        i
    }

    /// Memory held: tokens, positions, dictionaries (estimated).
    pub fn stats(&self) -> Value {
        let toks = self.by_mint.len();
        let pairs: usize = self.toks.iter().flatten().map(Tok::wallets).sum();
        let bytes: u64 = self.toks.iter().flatten().map(Tok::bytes).sum::<u64>()
            + self.wallets.bytes()
            + crate::compute::eval::table_bytes(self.by_mint.capacity(), 48)
            + crate::compute::eval::table_bytes(self.untracked.capacity(), 48);
        json!({"tokens": toks, "positions": pairs, "wallets": self.wallets.len(),
            "untracked": self.untracked.len(), "bytes": bytes})
    }

    /// A token woken from its past (state at the end of hour `before - 1`),
    /// its trades applied hour by hour as they are read.
    fn wake(&mut self, h: &mut dyn History, mint: &Key, before: i64) -> Result<Option<usize>> {
        let (wallets, quotes) = (&mut self.wallets, &mut self.quotes);
        let mut tok: Option<Tok> = None;
        let found = h.past(mint, before, &mut |p| match p {
            Past::Created {
                created,
                hour,
                creator,
            } => {
                let creator = creator.as_ref().map_or(NONE, |c| wallets.id(c));
                tok = Some(Tok::new(mint.clone(), created, hour, creator));
            }
            Past::Hour {
                hour,
                skipped,
                trades,
            } => {
                let Some(t) = tok.as_mut() else { return };
                t.skipped += skipped;
                for x in trades {
                    let tr = Tr {
                        seq: (0, 0),
                        time: x.time,
                        side: x.side,
                        protocol: x.protocol,
                        quote: quotes.id(&x.quote),
                        quote_raw: x.quote_raw,
                        token_raw: x.token_raw,
                        quote_decimals: x.quote_decimals,
                        token_decimals: x.token_decimals,
                        trader: x.trader.as_ref().map_or(NONE, |w| wallets.id(w)),
                    };
                    t.apply(&tr, |_, _, _| {});
                }
                if !trades.is_empty() {
                    t.last_hour = hour;
                }
            }
        })?;
        match tok {
            Some(t) if found => Ok(Some(self.insert(t))),
            _ => Ok(None),
        }
    }

    /// Drops the tokens created before `first` (an hour retention removed):
    /// a token is tracked only from a creation in the stored hours, as
    /// after a restart.
    pub fn forget_before(&mut self, first: i64) {
        for i in 0..self.toks.len() {
            if self.toks[i]
                .as_ref()
                .is_some_and(|t| t.created_hour < first)
            {
                let t = self.toks[i].take().unwrap();
                self.by_mint.remove(&t.mint);
                self.free.push(i);
            }
        }
    }

    /// Runs file hour `hour`: its creations, then its trades (pieces with
    /// their order columns filled when known). `missing(from, to)`: an
    /// hour of `[from, to]` is missing or has a gap.
    pub fn hour(
        &mut self,
        hour: i64,
        keys: &Keys,
        creates: &[Create],
        pieces: &[Piece],
        history: &mut dyn History,
        missing: &dyn Fn(i64, i64) -> bool,
    ) -> Result<HourOut> {
        let mut out = HourOut {
            toks: Vec::new(),
            creations: Vec::new(),
            woken: 0,
            woken_found: 0,
            wake_ns: 0,
            mints: 0,
            trades: 0,
        };
        // 1. Creations (the first of each mint).
        let mut creates: Vec<&Create> = creates.iter().collect();
        creates.sort_by_key(|c| c.line);
        for c in creates {
            let mint = &keys.list[c.mint as usize];
            if self.by_mint.contains_key(mint) {
                continue;
            }
            self.untracked.remove(mint);
            let creator_key = c.creator.map(|k| keys.list[k as usize].clone());
            let creator = creator_key.as_ref().map_or(NONE, |k| self.wallets.id(k));
            out.creations.push(Creation {
                mint: mint.clone(),
                created: c.time,
                creator: creator_key,
            });
            self.insert(Tok::new(mint.clone(), c.time, hour, creator));
        }
        // 2. The hour's trades of tracked tokens.
        let mut mint_of: Vec<u32> = vec![u32::MAX - 1; keys.len()];
        let mut wallet_of: Vec<u32> = vec![u32::MAX - 1; keys.len()];
        let mut quote_of: Vec<u32> = vec![u32::MAX - 1; keys.len()];
        let mut items: Vec<(u32, Tr)> = Vec::new();
        for p in pieces {
            let mut at = 0usize;
            for run in &p.runs {
                let range = at..at + run.n as usize;
                at += run.n as usize;
                let mid = run.mint as usize;
                if mint_of[mid] == u32::MAX - 1 {
                    out.mints += 1;
                    let mint = &keys.list[mid];
                    mint_of[mid] = if let Some(&i) = self.by_mint.get(mint) {
                        i as u32
                    } else if let Some(seen) = self.untracked.get_mut(mint) {
                        *seen = hour;
                        NONE
                    } else {
                        let t0 = crate::compute::thread_cpu_ns();
                        let w = self.wake(history, mint, hour)?;
                        out.woken += 1;
                        out.woken_found += w.is_some() as u64;
                        out.wake_ns += crate::compute::thread_cpu_ns() - t0;
                        match w {
                            Some(i) => i as u32,
                            None => {
                                self.untracked.insert(mint.clone(), hour);
                                NONE
                            }
                        }
                    };
                }
                let ti = mint_of[mid];
                if ti == NONE {
                    continue;
                }
                self.toks[ti as usize].as_mut().unwrap().skipped += run.skipped.len() as u64;
                for i in range {
                    let q = p.quote[i] as usize;
                    if quote_of[q] == u32::MAX - 1 {
                        quote_of[q] = self.quotes.id(&keys.list[q]);
                    }
                    let w = p.trader[i];
                    let trader = if w == NONE {
                        NONE
                    } else {
                        if wallet_of[w as usize] == u32::MAX - 1 {
                            wallet_of[w as usize] = self.wallets.id(&keys.list[w as usize]);
                        }
                        wallet_of[w as usize]
                    };
                    items.push((
                        ti,
                        Tr {
                            seq: seq(
                                hour,
                                p.slot[i],
                                p.order_tx.get(i).copied().unwrap_or(u32::MAX),
                                p.order_event.get(i).copied().unwrap_or(u16::MAX),
                                p.line[i],
                                p.op[i],
                            ),
                            time: p.time[i],
                            side: p.side[i],
                            protocol: p.protocol[i],
                            quote: quote_of[q],
                            quote_raw: p.quote_raw[i],
                            token_raw: p.token_raw[i],
                            quote_decimals: p.quote_decimals[i],
                            token_decimals: p.token_decimals[i],
                            trader,
                        },
                    ));
                }
            }
        }
        out.trades = items.len() as u64;
        items.sort_unstable_by_key(|(t, tr)| (*t, tr.seq));
        // 3. Each token's trades in sequence: rows at the ages crossed,
        // then its end-of-hour row.
        let mut i = 0;
        while i < items.len() {
            let ti = items[i].0;
            let tok = self.toks[ti as usize].as_mut().unwrap();
            let miss = missing(tok.created_hour, hour);
            let mut rows: Vec<[u64; NF]> = Vec::new();
            let scratch = &mut self.scratch;
            while i < items.len() && items[i].0 == ti {
                tok.apply(&items[i].1, |t, first, last| {
                    rows.push(t.row(first, last, miss, scratch));
                });
                i += 1;
            }
            rows.push(tok.row(u32::MAX, 0, miss, scratch));
            tok.last_hour = hour;
            out.toks.push(TokRows {
                mint: tok.mint.clone(),
                created: tok.created,
                quote: (tok.quote != NONE).then(|| self.quotes.list[tok.quote as usize].clone()),
                quote_decimals: tok.quote_decimals,
                token_decimals: tok.token_decimals,
                rows,
            });
        }
        // 4. Idle tokens leave memory.
        let horizon = hour - self.idle_hours;
        for i in 0..self.toks.len() {
            if self.toks[i].as_ref().is_some_and(|t| t.last_hour < horizon) {
                let t = self.toks[i].take().unwrap();
                self.by_mint.remove(&t.mint);
                self.free.push(i);
            }
        }
        // Mints without a creation are few and cheap: kept longer, so a
        // token created before the store is not looked up every few hours.
        let old = hour - self.idle_hours.max(UNTRACKED_HOURS);
        self.untracked.retain(|_, h| *h >= old);
        self.hours_since_count += 1;
        self.compact_if_needed();
        Ok(out)
    }

    /// Distinct wallets of the tokens held (creators and positions).
    fn distinct_wallets(&self) -> usize {
        let mut seen = vec![0u64; self.wallets.len().div_ceil(64)];
        let mut n = 0;
        let mut mark = |id: u32| {
            if id != NONE {
                let (w, b) = (id as usize / 64, 1u64 << (id % 64));
                if seen[w] & b == 0 {
                    seen[w] |= b;
                    n += 1;
                }
            }
        };
        for t in self.toks.iter().flatten() {
            mark(t.creator);
            t.wallet_ids().for_each(&mut mark);
        }
        n
    }

    /// Rebuilds the wallet dictionary from the tokens held when most of its
    /// wallets belong to tokens gone.
    fn compact_if_needed(&mut self) {
        let len = self.wallets.len();
        if len < self.compact_min
            || (len < COMPACT_FACTOR * self.live_wallets && self.hours_since_count < COUNT_HOURS)
        {
            return;
        }
        self.live_wallets = self.distinct_wallets();
        self.hours_since_count = 0;
        if len < COMPACT_FACTOR * self.live_wallets {
            return;
        }
        let old = std::mem::take(&mut self.wallets);
        let remap = |id: u32, new: &mut Interner| -> u32 {
            if id == NONE {
                NONE
            } else {
                new.id(&old.list[id as usize])
            }
        };
        let mut new = Interner::default();
        for t in self.toks.iter_mut().flatten() {
            t.creator = remap(t.creator, &mut new);
            t.remap_wallets(|id| remap(id, &mut new));
        }
        self.live_wallets = new.len();
        self.wallets = new;
    }
}

// ---- the store -----------------------------------------------------------------

/// One stored hour as a pass sees it.
pub(crate) struct StoreHour {
    pub hour: i64,
    pub name: String,
    rows: u64,
    receipt: String,
    pub revision: [u8; 32],
    pub seal: Option<[u8; 32]>,
}

/// Builds the snapshot files of a store, hour after hour.
pub struct Builder {
    dir: PathBuf,
    all: AllHours,
    reader: ColumnsReader,
    /// The tracker and the last hour it ran.
    state: Option<(i64, Tracker)>,
    pub idle_hours: i64,
    pub order_wait_ms: i64,
    pub cols_wait_ms: i64,
}

/// What a pass did.
#[derive(Debug, Default, serde::Serialize)]
pub struct PassStats {
    pub built: u64,
    pub current: u64,
    pub rebuilt_from: Option<String>,
    pub waiting: Option<String>,
    pub bytes: u64,
}

/// The metadata of an hour's `order.t2` (or that there is none): what
/// tells cheaply that the file is the one seen before.
pub(crate) fn order_stat(dir: &Path, name: &str) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::MetadataExt;
    let mut h = Sha256::new();
    match std::fs::metadata(token_history::order::order_path(dir, name)) {
        Ok(m) => {
            h.update([1]);
            for v in [m.len(), m.dev(), m.ino()] {
                h.update(v.to_le_bytes());
            }
            for v in [m.mtime(), m.mtime_nsec(), m.ctime(), m.ctime_nsec()] {
                h.update(v.to_le_bytes());
            }
        }
        Err(_) => h.update([0]),
    }
    h.finalize().into()
}

/// `order.t2` id of an hour: a hash of its file's content when current,
/// else 0. The same order written again (a late copy, a rewrite) keeps it.
pub(crate) fn order_content(dir: &Path, h: &StoreHour) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    use token_history::order::{OrderFile, order_path, order_revision};
    let rev = order_revision(&h.name, h.rows, &h.receipt);
    let Ok(Some(f)) = OrderFile::open_hour(dir, &h.name) else {
        return [0; 32];
    };
    if f.revision != rev {
        return [0; 32];
    }
    let Ok(mut file) = std::fs::File::open(order_path(dir, &h.name)) else {
        return [0; 32];
    };
    let mut d = Sha256::new();
    d.update(rev);
    let mut buf = vec![0u8; 1 << 20];
    loop {
        match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => d.update(&buf[..n]),
            Err(_) => return [0; 32],
        }
    }
    d.finalize().into()
}

/// An hour's `order.t2` against its manifest entry.
pub(crate) enum OrderCheck {
    /// The file seen at the build.
    Same,
    /// Another file with the same content: its metadata now.
    Rewritten([u8; 32]),
    Changed,
}

pub(crate) fn order_check(dir: &Path, h: &StoreHour, e: &Entry) -> OrderCheck {
    let stat = order_stat(dir, &h.name);
    if stat == e.order_stat {
        return OrderCheck::Same;
    }
    if order_content(dir, h) == e.order && order_stat(dir, &h.name) == stat {
        OrderCheck::Rewritten(stat)
    } else {
        OrderCheck::Changed
    }
}

/// The stored hours, ascending, with their revision and content hash.
pub(crate) fn store_hours(db: &rusqlite::Connection) -> Result<Vec<StoreHour>> {
    let has_hash: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('hours') WHERE name='content_hash')",
        [],
        |r| r.get(0),
    )?;
    let sql = if has_hash {
        "SELECT hour,name,rows,blocks,receipt,content_hash FROM hours ORDER BY hour"
    } else {
        "SELECT hour,name,rows,blocks,receipt,NULL FROM hours ORDER BY hour"
    };
    let mut st = db.prepare(sql)?;
    let v = st
        .query_map([], |r| {
            let name: String = r.get(1)?;
            let rows: u64 = r.get(2)?;
            let blocks: u64 = r.get(3)?;
            let receipt: String = r.get(4)?;
            let seal: Option<Vec<u8>> = r.get(5)?;
            Ok(StoreHour {
                hour: r.get(0)?,
                revision: token_history::thp2::content_revision(&name, rows, blocks, &receipt),
                name,
                rows,
                receipt,
                seal: seal.and_then(|b| <[u8; 32]>::try_from(b.as_slice()).ok()),
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(v)
}

/// Hours in `[first, last]` that are missing or overlap a gap.
fn bad_hours(db: &rusqlite::Connection, hours: &[StoreHour]) -> Result<Vec<i64>> {
    let mut bad = Vec::new();
    for w in hours.windows(2) {
        bad.extend(w[0].hour + 1..w[1].hour);
    }
    let mut st = db.prepare("SELECT from_ms, to_ms FROM gaps")?;
    let gaps = st
        .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if let (Some(f), Some(l)) = (hours.first(), hours.last()) {
        for (a, b) in gaps {
            let (ha, hb) = (
                a.div_euclid(HOUR).max(f.hour),
                (b - 1).div_euclid(HOUR).min(l.hour),
            );
            bad.extend(ha..=hb);
        }
    }
    bad.sort_unstable();
    bad.dedup();
    Ok(bad)
}

/// An hour loaded: its dictionary, creations, pieces, and whether they came
/// from its `cols.t2`.
type Loaded = (Keys, Vec<Create>, Vec<Piece>, bool);

/// The pieces, creations and dictionary of a sealed hour (its derived file
/// when current, else its blocks), order columns filled from `order.t2`.
fn load(
    dir: &Path,
    all: &mut AllHours,
    files: &HourFiles,
    seal: derived::Content,
) -> Result<Option<Loaded>> {
    let (keys, creates, mut pieces, from_cols) = match derived::DerivedHour::open(dir, &files.name)
        .and_then(|d| d.check(files, seal).map(|_| d))
    {
        Ok(d) => {
            let mut keys = d.keys()?;
            let creates = d.creates(&mut keys)?;
            let mut pieces = Vec::with_capacity(d.chunks());
            for i in 0..d.chunks() {
                pieces.push(d.piece(i, &keys)?);
            }
            (keys, creates, pieces, true)
        }
        Err(_) => {
            let Some(h) = all.read(files, &|| false)? else {
                return Ok(None);
            };
            (h.keys, h.creates, h.pieces, false)
        }
    };
    let mut order = crate::compute::Order::open(dir, files)?;
    for p in &mut pieces {
        order.fill(p)?;
    }
    Ok(Some((keys, creates, pieces, from_cols)))
}

impl Builder {
    pub fn open(dir: &Path) -> Result<Builder> {
        Ok(Builder {
            dir: dir.to_owned(),
            all: AllHours::open(dir)?,
            reader: ColumnsReader::open(dir, Live::Off)?,
            state: None,
            idle_hours: 6,
            order_wait_ms: 3 * HOUR,
            cols_wait_ms: HOUR / 3,
        })
    }

    /// Memory of the tracker (`null` without one).
    pub fn tracker_stats(&self) -> Value {
        self.state.as_ref().map_or(
            Value::Null,
            |(h, t)| json!({"hour": h, "tracker": t.stats()}),
        )
    }

    /// Store hours and how many are built and current, from the manifest.
    pub fn status(&self) -> Result<Value> {
        let db = &self.all.store.db;
        let hours = store_hours(db)?;
        let man = Manifest::read(&self.dir).unwrap_or_default();
        let valid = valid_prefix(&hours, &man);
        let bytes: u64 = hours
            .iter()
            .map(|h| std::fs::metadata(file::path(&self.dir, &h.name)).map_or(0, |m| m.len()))
            .sum();
        Ok(json!({"hours": hours.len(), "current": valid,
            "builtUntil": valid.checked_sub(1).map(|i| token_history::thp2::hour_name(hours[i].hour * HOUR)),
            "bytes": bytes}))
    }

    /// Builds the hours due, in order, at most `max` of them. `log` gets a
    /// line per hour built.
    pub fn pass(&mut self, now_ms: i64, max: u64, log: &mut dyn FnMut(Value)) -> Result<PassStats> {
        let hours = store_hours(&self.all.store.db)?;
        let bad = bad_hours(&self.all.store.db, &hours)?;
        let mut man = Manifest::read(&self.dir).unwrap_or_default();
        let (valid, rewritten) = valid_prefix_deep(&self.dir, &hours, &man);
        let mut st = PassStats {
            current: valid as u64,
            ..Default::default()
        };
        // The manifest keeps the valid prefix only, with the metadata of
        // the `order.t2` files written again with the same content.
        let keep: Vec<Entry> = man
            .entries
            .iter()
            .filter(|e| hours[..valid].iter().any(|h| h.hour == e.hour))
            .map(|e| {
                let mut e = *e;
                if let Some((_, s)) = rewritten.iter().find(|r| r.0 == e.hour) {
                    e.order_stat = *s;
                }
                e
            })
            .collect();
        if keep != man.entries {
            man.entries = keep;
            man.write(&self.dir)?;
        }
        let last_valid = valid.checked_sub(1).map(|i| hours[i].hour);
        if self
            .state
            .as_ref()
            .is_some_and(|(h, _)| Some(*h) != last_valid)
        {
            if valid < hours.len() {
                st.rebuilt_from = Some(hours[valid].name.clone());
            }
            self.state = None;
        }
        if valid == hours.len() {
            return Ok(st);
        }
        let missing = |from: i64, to: i64| {
            let i = bad.partition_point(|&b| b < from);
            bad.get(i).is_some_and(|&b| b <= to)
        };
        let generation = man.next_gen;
        man.next_gen += 1;
        let mut gen_used = false;
        for h in &hours[valid..] {
            if st.built >= max {
                break;
            }
            let row = hour_row(&self.all.store.db, h.hour)?.context("hour row")?;
            let end = (h.hour + 1) * HOUR;
            let ordered = token_history::order::hour::has_current_order(&self.dir, &row, true);
            if !ordered && now_ms < end + self.order_wait_ms {
                st.waiting = Some(format!("{}: order.t2", h.name));
                break;
            }
            let Some((files, seal)) = derived::files_and_seal(&self.all, h.hour)? else {
                break;
            };
            if derived::current(&self.dir, &files, seal).is_err()
                && now_ms < end + self.cols_wait_ms
            {
                st.waiting = Some(format!("{}: cols.t2", h.name));
                break;
            }
            if files.revision != h.revision || seal != h.seal {
                // Resealed since the list: the next pass starts again.
                break;
            }
            // What this hour's `order.t2` is now; the file is not used if
            // it changes before the build ends.
            let order_stat0 = order_stat(&self.dir, &h.name);
            let order = order_content(&self.dir, h);
            let t0 = Instant::now();
            let cpu0 = crate::compute::thread_cpu_ns();
            let Some((keys, creates, pieces, from_cols)) =
                load(&self.dir, &mut self.all, &files, seal)?
            else {
                break;
            };
            let load_ns = crate::compute::thread_cpu_ns() - cpu0;
            let (_, tracker) = self
                .state
                .get_or_insert_with(|| (h.hour - 1, Tracker::new(self.idle_hours)));
            tracker.idle_hours = self.idle_hours;
            tracker.forget_before(hours[0].hour);
            let mut past = TokenReads {
                reader: &self.reader,
                first_ms: hours[0].hour * HOUR,
                window: READ_WINDOW,
                reads: Default::default(),
            };
            let out = tracker.hour(h.hour, &keys, &creates, &pieces, &mut past, &missing)?;
            drop((keys, creates, pieces));
            let src = Source {
                hour: h.hour,
                generation,
                revision: h.revision,
                seal: h.seal,
                order,
            };
            let hdir = derived::hour_dir(&self.dir, &h.name);
            std::fs::create_dir_all(&hdir)?;
            let tmp = hdir.join(super::BUILDING);
            let ws = match file::write(&tmp, &src, out.toks, out.creations) {
                Ok(w) => w,
                Err(e) => {
                    std::fs::remove_file(&tmp).ok();
                    return Err(e);
                }
            };
            let target = file::path(&self.dir, &h.name);
            rename_durable(&tmp, &target)?;
            let still = hour_row(&self.all.store.db, h.hour)?
                .is_some_and(|r| r.revision() == h.revision)
                && derived::content_hash(&self.all.store.db, h.hour)? == h.seal
                && order_stat(&self.dir, &h.name) == order_stat0;
            if !still {
                std::fs::remove_file(&target).ok();
                self.state = None;
                break;
            }
            gen_used = true;
            man.entries.push(Entry {
                hour: h.hour,
                generation,
                seal: src.seal_digest(),
                order,
                order_stat: order_stat0,
            });
            man.write(&self.dir)?;
            if let Some((last, _)) = self.state.as_mut() {
                *last = h.hour;
            }
            st.built += 1;
            st.bytes += ws.bytes;
            let cpu = crate::compute::thread_cpu_ns() - cpu0;
            log(
                json!({"snapshots": h.name, "bytes": ws.bytes, "tokens": ws.tokens,
                "ageRows": ws.age_rows, "endRows": ws.end_rows, "creations": ws.creations,
                "trades": out.trades, "mints": out.mints, "woken": out.woken, "wokenFound": out.woken_found, "wakeCpuMs": out.wake_ns as f64 / 1e6,
                "loadCpuMs": load_ns as f64 / 1e6, "cpuMs": cpu as f64 / 1e6,
                "fromCols": from_cols, "ordered": ordered,
                "seconds": t0.elapsed().as_secs_f64(), "memory": self.tracker_stats()}),
            );
        }
        if !gen_used {
            man.next_gen -= 1;
        }
        Ok(st)
    }
}

/// The manifest entries of the store's hours, from the first, while they
/// list them in order with their seal. Entries before the first stored
/// hour (retention) are ignored; one for an hour no longer stored stops it.
pub(crate) fn prefix_entries<'a>(hours: &[StoreHour], man: &'a Manifest) -> Vec<&'a Entry> {
    let Some(first) = hours.first() else {
        return Vec::new();
    };
    man.entries
        .iter()
        .filter(|e| e.hour >= first.hour)
        .zip(hours)
        .take_while(|(x, h)| x.hour == h.hour && x.seal == file::seal_digest(&h.revision, h.seal))
        .map(|x| x.0)
        .collect()
}

/// How many store hours, from the first, the manifest lists in order with
/// their seal (a reader checks the rest as it reads, see `read`).
pub(crate) fn valid_prefix(hours: &[StoreHour], man: &Manifest) -> usize {
    prefix_entries(hours, man).len()
}

/// [`valid_prefix`], each file's footer and `order.t2` checked too; and the
/// hours whose `order.t2` was written again with the same content (their
/// metadata now).
pub(crate) fn valid_prefix_deep(
    dir: &Path,
    hours: &[StoreHour],
    man: &Manifest,
) -> (usize, Vec<(i64, [u8; 32])>) {
    let mut rewritten = Vec::new();
    let mut n = 0;
    for (x, h) in prefix_entries(hours, man).into_iter().zip(hours) {
        let ok = file::footer(&file::path(dir, &h.name))
            .ok()
            .flatten()
            .is_some_and(|s| {
                s.generation == x.generation
                    && s.revision == h.revision
                    && s.seal == h.seal
                    && s.order == x.order
            });
        if !ok {
            break;
        }
        match order_check(dir, h, x) {
            OrderCheck::Same => {}
            OrderCheck::Rewritten(s) => rewritten.push((h.hour, s)),
            OrderCheck::Changed => break,
        }
        n += 1;
    }
    (n, rewritten)
}

/// A token's past as a wake reads it, windows of `window_ms`: per part,
/// the reads made before it was given, its file hour (`None`: the
/// creation) and its trades `(time, side, token raw)` (tests).
#[doc(hidden)]
#[allow(clippy::type_complexity)]
pub fn test_past(
    dir: &Path,
    mint: &str,
    before: i64,
    window_ms: i64,
) -> Result<(Vec<(u64, Option<i64>, Vec<(i64, u8, u64)>)>, u64)> {
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let first = store_hours(&token_history::thp2::Store::open(dir)?.db)?
        .first()
        .map_or(0, |h| h.hour);
    let mut t = TokenReads {
        reader: &reader,
        first_ms: first * HOUR,
        window: window_ms,
        reads: Default::default(),
    };
    let mut parts = Vec::new();
    let counter = t.reads.clone();
    t.past(&Key::of(mint), before, &mut |p| {
        let n = counter.get();
        match p {
            Past::Created { .. } => parts.push((n, None, Vec::new())),
            Past::Hour { hour, trades, .. } => parts.push((
                n,
                Some(hour),
                trades
                    .iter()
                    .map(|x| (x.time, x.side, x.token_raw))
                    .collect(),
            )),
        }
    })?;
    Ok((parts, t.reads.get()))
}

/// Rows of a file: test and tool access.
pub(crate) fn rows_of(f: &file::SnapFile) -> Result<Vec<TokRows>> {
    let mut v = Vec::new();
    for i in 0..f.table.len() {
        v.extend(f.chunk(i)?);
    }
    Ok(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Tokens sharing their wallets: the dictionary is compacted against
    /// the distinct wallets held, not the positions.
    #[test]
    fn the_wallet_dictionary_compacts_against_the_distinct_wallets_held() {
        let mut t = Tracker::new(6);
        t.compact_min = 0;
        let w: Vec<Key> = (0..400)
            .map(|i| Key::Text(format!("w{i}").into()))
            .collect();
        for k in &w {
            t.wallets.id(k);
        }
        let q = t.quotes.id(&Key::Text("q".into()));
        // 3 tokens, each with a position for the same 100 wallets: 300
        // positions, 100 distinct wallets, 400 in the dictionary.
        for m in 0..3 {
            let mut tok = Tok::new(Key::Text(format!("m{m}").into()), 0, 0, NONE);
            for i in 300..400u32 {
                let tr = Tr {
                    seq: (0, 0),
                    time: 1,
                    side: 0,
                    protocol: 0,
                    quote: q,
                    quote_raw: 1,
                    token_raw: 1,
                    quote_decimals: 9,
                    token_decimals: 6,
                    trader: i,
                };
                tok.apply(&tr, |_, _, _| {});
            }
            t.insert(tok);
        }
        t.compact_if_needed();
        assert_eq!(t.wallets.len(), 100);
        for tok in t.toks.iter().flatten() {
            let mut held: Vec<Key> = tok
                .wallet_ids()
                .map(|i| t.wallets.list[i as usize].clone())
                .collect();
            held.sort();
            let mut want = w[300..].to_vec();
            want.sort();
            assert_eq!(held, want);
        }
    }
}
