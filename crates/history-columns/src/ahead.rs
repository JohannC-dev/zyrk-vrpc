//! Read-ahead of the next hours of a read, across `read_hour` calls.
//!
//! A guest reads a window hour after hour (`after_hour` = the last hour
//! returned). Once a caller (a thread: one execution in a sandbox) has read
//! two hours of the same scope and window in a row, each of its reads sends,
//! for the next hours of the window, the files the next reads will wait on
//! as readahead hints: `posix_fadvise(WILLNEED)` sent by the hint thread of
//! the process-wide read queue (`token_history::read_queue`), which
//! sends them one small step at a time, after every waiting read, fair
//! between callers and between their reads, and keeps what the whole process
//! has hinted and not yet read within a small bound
//! (`TOKEN_HISTORY_READ_AHEAD_INFLIGHT_KB`). Nothing is decoded, nor read on
//! the caller's thread, so nothing is charged to its read time but choosing
//! what to send. Each hour returned tells the queue that the hints up to it
//! are read.
//!
//! - a token's hour: its blocks (and signature ranges), whose locations the
//!   window's plan holds;
//! - a wallet's hour: the tail of its `wallets.t2` (footer and tables), then,
//!   on a later read once that tail is cached, the wallet's directory chunk
//!   (found from the cached tail); its blocks file and signatures are
//!   opened, which brings their metadata in.
//!
//! At most [`ReadAhead::hours`] hours and [`ReadAhead::bytes`] bytes ahead
//! of the hour returned, never past the window's end; a read of one hour
//! sends nothing. Open (live) hours are not read ahead.
use crate::{HOUR, Target};
use funrun_proto::columns::ReadRequest;
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fs::File,
    path::PathBuf,
    sync::Mutex,
    thread::ThreadId,
};
use token_history::{
    read_queue::{HintWork, Queue},
    wallet_file::{self, WalletFile},
};

/// How far a read is read ahead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadAhead {
    /// Hours ahead at most (`TOKEN_HISTORY_READ_AHEAD_HOURS`, default 4).
    pub hours: usize,
    /// Bytes ahead of the hour returned at most, per read
    /// (`TOKEN_HISTORY_READ_AHEAD_MB`, default 8).
    pub bytes: u64,
}

impl Default for ReadAhead {
    fn default() -> Self {
        ReadAhead {
            hours: 4,
            bytes: 8 << 20,
        }
    }
}

/// Bytes counted for a wallet hour (its `wallets.t2` tail; the chunk is
/// smaller than what the tail designates, and unknown until then).
const WALLET_HOUR_BYTES: u64 = 64 << 10;
/// Reads followed at most per caller thread, and in all (least recently
/// read dropped first): a guest iterating up to 256 scopes at once on one
/// isolate thread keeps read-ahead for each; a sandbox has 8 isolate
/// threads. A few hundred bytes each (the key, a few hours sent).
pub(crate) const READS_PER_CALLER: usize = 256;
pub(crate) const READS: usize = 1024;
/// Tries at the directory chunk of a wallet hour (its tail may not be
/// cached yet at the first).
const CHUNK_TRIES: u8 = 2;

/// A caller's read in progress: the scope and window, the last hour returned.
pub(crate) struct Streak {
    key: String,
    wallet: bool,
    window: (i64, i64),
    signatures: bool,
    /// What else the read asks for (side, market, events, order, tx).
    flags: (funrun_proto::columns::SideFilter, [bool; 5]),
    last: i64,
    /// When last read (the table's clock), to drop the least recent.
    used: u64,
    /// Hours sent, and for a wallet hour how far: 1 tail, 2.. chunk tries.
    sent: BTreeMap<i64, u8>,
    /// Its hints in the read queue.
    stream: u64,
}

impl Streak {
    fn of(r: &ReadRequest, hour: i64) -> Streak {
        let (key, wallet) = scope(r);
        Streak {
            key: key.to_owned(),
            wallet,
            window: (r.since_ms, r.until_ms),
            signatures: r.with_signatures,
            flags: flags(r),
            last: hour,
            used: 0,
            sent: BTreeMap::new(),
            stream: token_history::read_queue::new_stream(),
        }
    }

    /// No more read ahead: its hints still waiting are dropped.
    fn end(self) {
        if !self.sent.is_empty()
            && let Some(q) = Queue::global()
        {
            q.hints_end(self.stream);
        }
    }

    /// Whether `r` is a request of this read (scope, window and flags), from
    /// any hour.
    fn same_read(&self, r: &ReadRequest) -> bool {
        let (key, wallet) = scope(r);
        self.key == key
            && self.wallet == wallet
            && self.window == (r.since_ms, r.until_ms)
            && self.signatures == r.with_signatures
            && self.flags == flags(r)
    }

    /// Whether `r` reads on from this streak: the same read, from the hour
    /// after the last one returned.
    fn continued_by(&self, r: &ReadRequest) -> bool {
        self.same_read(r) && r.after_hour == Some(self.last)
    }
}

fn flags(r: &ReadRequest) -> (funrun_proto::columns::SideFilter, [bool; 5]) {
    (
        r.side,
        [
            r.allow_partial,
            r.with_market,
            r.with_events,
            r.with_order,
            r.with_tx,
        ],
    )
}

fn scope(r: &ReadRequest) -> (&str, bool) {
    match &r.scope {
        funrun_proto::columns::Scope::Wallet(w) => (w.as_str(), true),
        funrun_proto::columns::Scope::Token(m) => (m.as_str(), false),
    }
}

/// The reads in progress of each caller thread, by scope: a caller reading
/// several scopes in turn (a guest iterating many tokens at once) keeps a
/// streak for each, so that each is read ahead from its own second hour.
#[derive(Default)]
pub(crate) struct Callers {
    table: Mutex<Table>,
    /// Scope, hour sent and what, when recording (tests, measurements):
    /// bounded.
    pub(crate) log: Mutex<Option<Vec<Sent>>>,
}

/// A log entry: scope, hour, what.
pub(crate) type Sent = (String, i64, &'static str);

#[derive(Default)]
struct Table {
    /// Streaks of each thread, by scope key (several reads of one scope
    /// differ by window or flags).
    by_caller: HashMap<ThreadId, HashMap<String, Vec<Streak>>>,
    /// Streaks of each thread, and in all.
    per_caller: HashMap<ThreadId, usize>,
    len: usize,
    clock: u64,
}

impl Table {
    fn remove(&mut self, me: ThreadId, r: &ReadRequest) -> Option<Streak> {
        let (key, _) = scope(r);
        let scopes = self.by_caller.get_mut(&me)?;
        let reads = scopes.get_mut(key)?;
        let i = reads.iter().position(|s| s.same_read(r))?;
        let s = reads.swap_remove(i);
        if reads.is_empty() {
            scopes.remove(key);
        }
        self.forget(me);
        Some(s)
    }

    /// One streak of `me` less.
    fn forget(&mut self, me: ThreadId) {
        self.len -= 1;
        let n = self.per_caller.get_mut(&me).expect("caller counted");
        *n -= 1;
        if *n == 0 {
            self.per_caller.remove(&me);
            self.by_caller.remove(&me);
        }
    }

    /// The least recently read streak (of `me` only when `mine`), removed.
    fn evict(&mut self, me: ThreadId, mine: bool) -> Option<Streak> {
        let (caller, key, i, _) = self
            .by_caller
            .iter()
            .filter(|(c, _)| !mine || **c == me)
            .flat_map(|(c, scopes)| {
                scopes.iter().flat_map(move |(k, reads)| {
                    reads
                        .iter()
                        .enumerate()
                        .map(move |(i, s)| (*c, k, i, s.used))
                })
            })
            .min_by_key(|x| x.3)
            .map(|(c, k, i, u)| (c, k.clone(), i, u))?;
        let scopes = self.by_caller.get_mut(&caller)?;
        let reads = scopes.get_mut(&key)?;
        let s = reads.swap_remove(i);
        if reads.is_empty() {
            scopes.remove(&key);
        }
        self.forget(caller);
        Some(s)
    }

    fn insert(&mut self, me: ThreadId, mut s: Streak) -> Vec<Streak> {
        let mut out = Vec::new();
        while self.per_caller.get(&me).copied().unwrap_or(0) >= READS_PER_CALLER {
            out.extend(self.evict(me, true));
        }
        while self.len >= READS {
            out.extend(self.evict(me, false));
        }
        self.clock += 1;
        s.used = self.clock;
        self.by_caller
            .entry(me)
            .or_default()
            .entry(s.key.clone())
            .or_default()
            .push(s);
        *self.per_caller.entry(me).or_default() += 1;
        self.len += 1;
        out
    }
}

impl Callers {
    /// The calling thread's streak of the read of `r` when `r` continues it:
    /// this read is then at least the second hour in a row, and reads ahead.
    pub(crate) fn take(&self, r: &ReadRequest) -> Option<Streak> {
        let me = std::thread::current().id();
        let s = self.lock().remove(me, r)?;
        if s.continued_by(r) {
            Some(s)
        } else {
            s.end();
            None
        }
    }

    /// Whether the calling thread's read of `r` continues a streak that
    /// already sent read-ahead (the hour `r` reads is hinted, or past it).
    pub(crate) fn reads_ahead(&self, r: &ReadRequest) -> bool {
        let me = std::thread::current().id();
        let (key, _) = scope(r);
        let t = self.lock();
        t.by_caller
            .get(&me)
            .and_then(|scopes| scopes.get(key))
            .is_some_and(|reads| {
                reads
                    .iter()
                    .any(|s| s.continued_by(r) && !s.sent.is_empty())
            })
    }

    /// Records that `r` returned `hour` (`None`: the read ended or failed,
    /// the streak with it).
    pub(crate) fn put(&self, r: &ReadRequest, streak: Option<Streak>, hour: Option<i64>) {
        let Some(hour) = hour else {
            if let Some(s) = streak {
                s.end();
            }
            return;
        };
        let mut s = streak.unwrap_or_else(|| Streak::of(r, hour));
        s.last = hour;
        if !s.sent.is_empty()
            && let Some(q) = Queue::global()
        {
            // Read: no longer in flight at the disk, nor worth sending.
            q.hints_read_past(s.stream, hour);
        }
        s.sent.retain(|&h, _| h > hour);
        let me = std::thread::current().id();
        let dropped = {
            let mut t = self.lock();
            // A streak of the same read left by another request (a failed
            // read, two iterations of one read): replaced.
            let mut old: Vec<Streak> = t.remove(me, r).into_iter().collect();
            old.extend(t.insert(me, s));
            old
        };
        for old in dropped {
            old.end();
        }
    }

    /// Streaks kept: of the calling thread, and in all.
    #[cfg(test)]
    pub(crate) fn len(&self) -> (usize, usize) {
        let t = self.lock();
        let me = std::thread::current().id();
        (t.per_caller.get(&me).copied().unwrap_or(0), t.len)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Table> {
        self.table.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn note(&self, key: &str, hour: i64, what: &'static str) {
        let mut log = self.log.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(log) = log.as_mut()
            && log.len() < 4096
        {
            log.push((key.to_owned(), hour, what));
        }
    }
}

/// Sends the readahead of the hours after `hour` (just returned) of a read
/// of `t`, as far as `limits` allow: see the module documentation.
#[allow(clippy::too_many_arguments)]
pub(crate) fn send(
    callers: &Callers,
    limits: &ReadAhead,
    dir: &std::path::Path,
    c: &crate::Conn,
    t: &Target,
    id: Option<u32>,
    hour: i64,
    streak: &mut Streak,
) {
    let Some(id) = id else {
        return;
    };
    let end = (t.until - 1).div_euclid(HOUR);
    let mut bytes = 0u64;
    let hdir = |name: &str| dir.join("hours").join(name);
    if !t.wallet {
        let Some(w) = c.window.as_ref() else {
            return;
        };
        for (h, row, blocks, width) in w
            .token_hours_after(c.version, id, hour, end)
            .take(limits.hours)
        {
            let w = (if t.with_signatures { width } else { 0 }) as u64;
            let size: u64 = blocks.iter().map(|b| b.length + b.rows as u64 * w).sum();
            // An hour larger than the bytes allowed alone, the next one: its
            // first bytes (what its read waits on first).
            let cut = bytes == 0 && size > limits.bytes;
            if bytes + size > limits.bytes && !cut {
                break;
            }
            bytes += size;
            if streak.sent.contains_key(&h) {
                if cut {
                    break;
                }
                continue;
            }
            // Ranges only of an hour not sent yet.
            let mut ranges: Vec<(u64, u64)> = blocks.iter().map(|b| (b.offset, b.length)).collect();
            let mut sigs: Vec<(u64, u64)> = blocks
                .iter()
                .filter(|_| w > 0)
                .map(|b| (b.row_start as u64 * w, b.rows as u64 * w))
                .collect();
            merge(&mut ranges);
            merge(&mut sigs);
            if cut {
                let mut left = limits.bytes;
                keep_first(&mut ranges, &mut left);
                keep_first(&mut sigs, &mut left);
            }
            let blocks_path = hdir(&row.name).join(&row.blocks_file);
            let sigs_path = hdir(&row.name).join("sigs.bin");
            let later = |path: PathBuf, ranges: Vec<(u64, u64)>| {
                token_history::pread::will_need_later(
                    streak.stream,
                    h,
                    HintWork::Ranges {
                        path,
                        ranges: VecDeque::from(ranges),
                    },
                )
            };
            if !later(blocks_path, ranges) {
                break;
            }
            callers.note(&streak.key, h, "blocks");
            streak.sent.insert(h, 1);
            // Signatures (when read) after the blocks, as the read reads them.
            if (!sigs.is_empty() && !later(sigs_path, sigs)) || cut {
                break;
            }
        }
    } else {
        let mut hours: Vec<i64> = c
            .store
            .hours
            .keys()
            .copied()
            .filter(|&h| h > hour && h <= end)
            .collect();
        hours.sort_unstable();
        // Hours the day's wallet index (already loaded) says the wallet is
        // absent from are not read: not read ahead either.
        let row = |h: i64| {
            c.window
                .as_ref()
                .and_then(|w| w.wallet_row(c.version, id, h))
                .flatten()
        };
        let hours = hours
            .into_iter()
            .filter(|&h| row(h).is_none_or(|r| !c.days.known_absent(h, id, r)));
        for h in hours.take(limits.hours) {
            if bytes + WALLET_HOUR_BYTES > limits.bytes {
                break;
            }
            bytes += WALLET_HOUR_BYTES;
            let stage = streak.sent.get(&h).copied().unwrap_or(0);
            if stage > CHUNK_TRIES {
                continue;
            }
            let Some(name) = c.store.hours.get(&h) else {
                continue;
            };
            let path = hdir(name).join(wallet_file::NAME);
            // The files the hour's read opens, for their metadata.
            let mut opened: Vec<PathBuf> = Vec::new();
            if stage == 0
                && let Some(Some(row)) = c
                    .window
                    .as_ref()
                    .and_then(|w| w.wallet_row(c.version, id, h))
            {
                opened.push(hdir(name).join(&row.blocks_file));
                if t.with_signatures {
                    opened.push(hdir(name).join("sigs.bin"));
                }
            }
            let chunk = stage > 0;
            let sent = token_history::pread::will_need_later(
                streak.stream,
                h,
                HintWork::Once {
                    bytes: WALLET_HOUR_BYTES,
                    run: Box::new(move || {
                        let (_, bytes) = WalletFile::will_need_lookup(&path, id, chunk);
                        for p in opened {
                            let _ = File::open(p);
                        }
                        bytes
                    }),
                },
            );
            if !sent {
                break;
            }
            callers.note(
                &streak.key,
                h,
                if chunk { "wallet chunk" } else { "wallet tail" },
            );
            streak.sent.insert(h, stage + 1);
        }
    }
}

/// The first `left` bytes of `ranges` (in order), `left` lowered by them.
pub(crate) fn keep_first(ranges: &mut Vec<(u64, u64)>, left: &mut u64) {
    let mut out = Vec::new();
    for &(o, l) in ranges.iter() {
        if *left == 0 {
            break;
        }
        let n = l.min(*left);
        out.push((o, n));
        *left -= n;
    }
    *ranges = out;
}

/// Sorted, adjacent ranges merged.
pub(crate) fn merge(ranges: &mut Vec<(u64, u64)>) {
    ranges.sort_unstable();
    let mut out: Vec<(u64, u64)> = Vec::with_capacity(ranges.len());
    for &(o, l) in ranges.iter() {
        match out.last_mut() {
            Some(last) if last.0 + last.1 >= o => last.1 = last.1.max(o + l - last.0),
            _ => out.push((o, l)),
        }
    }
    *ranges = out;
}

#[cfg(test)]
mod tests {
    use super::*;
    use funrun_proto::columns::{Scope, SideFilter};

    fn request(key: u64, after: Option<i64>) -> ReadRequest {
        ReadRequest {
            scope: Scope::Token(format!("mint{key}")),
            since_ms: 0,
            until_ms: 100 * HOUR,
            side: SideFilter::Any,
            with_signatures: false,
            allow_partial: true,
            after_hour: after,
            with_market: false,
            with_events: false,
            with_order: false,
            with_tx: false,
            columns: None,
            market_columns_listed: false,
        }
    }

    /// One `read_hour` of `r` returning `hour`: whether it read ahead.
    fn read(c: &Callers, r: &ReadRequest, hour: i64) -> bool {
        let s = c.take(r);
        let ahead = s.is_some();
        c.put(r, s, Some(hour));
        ahead
    }

    #[test]
    fn interleaved_reads_each_read_ahead_from_their_second_hour() {
        let c = Callers::default();
        for hour in 0..4i64 {
            for k in 0..60 {
                let r = request(k, (hour > 0).then(|| hour - 1));
                assert_eq!(read(&c, &r, hour), hour > 0, "scope {k} hour {hour}");
            }
        }
        // One hour of each of many scopes: none reads ahead.
        let c = Callers::default();
        for k in 0..500 {
            assert!(!read(&c, &request(k, None), 0));
        }
        // Another window, or other flags: another read.
        let c = Callers::default();
        let r = request(1, None);
        read(&c, &r, 0);
        let mut other = request(1, Some(0));
        other.until_ms += 1;
        assert!(!read(&c, &other, 1));
        let mut other = request(1, Some(0));
        other.with_order = true;
        assert!(!read(&c, &other, 1));
        assert!(read(&c, &request(1, Some(0)), 1));
    }

    #[test]
    fn the_table_is_bounded_per_caller_and_in_all() {
        let c = Callers::default();
        for k in 0..2000 {
            read(&c, &request(k, None), 0);
        }
        assert_eq!(c.len(), (READS_PER_CALLER, READS_PER_CALLER));
        // The least recently read went first: the last ones are kept.
        assert!(read(&c, &request(1999, Some(0)), 1));
        assert!(!read(&c, &request(0, Some(0)), 1));
        std::thread::scope(|s| {
            for t in 0..8u64 {
                let c = &c;
                s.spawn(move || {
                    for k in 0..300 {
                        read(c, &request(t * 1000 + k, None), 0);
                    }
                    assert!(c.len().0 <= READS_PER_CALLER);
                });
            }
        });
        assert_eq!(c.len().1, READS);
    }

    #[test]
    fn ranges_merged() {
        let mut r = vec![(100, 10), (0, 50), (50, 20), (110, 5), (200, 1), (60, 5)];
        super::merge(&mut r);
        assert_eq!(r, vec![(0, 70), (100, 15), (200, 1)]);
        let mut left = 80;
        super::keep_first(&mut r, &mut left);
        assert_eq!((r, left), (vec![(0, 70), (100, 10)], 0));
    }
}
