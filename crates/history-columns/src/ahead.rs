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
/// Callers tracked at most (a sandbox has a few isolate threads).
const CALLERS: usize = 64;
/// Tries at the directory chunk of a wallet hour (its tail may not be
/// cached yet at the first).
const CHUNK_TRIES: u8 = 2;

/// A caller's read in progress: the scope and window, the last hour returned.
pub(crate) struct Streak {
    key: String,
    wallet: bool,
    window: (i64, i64),
    signatures: bool,
    last: i64,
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
            last: hour,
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

    /// Whether `r` reads on from this streak: same scope and window, from the
    /// hour after the last one returned.
    fn continued_by(&self, r: &ReadRequest) -> bool {
        let (key, wallet) = scope(r);
        self.key == key
            && self.wallet == wallet
            && self.window == (r.since_ms, r.until_ms)
            && self.signatures == r.with_signatures
            && r.after_hour == Some(self.last)
    }
}

fn scope(r: &ReadRequest) -> (&str, bool) {
    match &r.scope {
        funrun_proto::columns::Scope::Wallet(w) => (w.as_str(), true),
        funrun_proto::columns::Scope::Token(m) => (m.as_str(), false),
    }
}

/// The streak of each caller.
#[derive(Default)]
pub(crate) struct Callers {
    streaks: Mutex<HashMap<ThreadId, Streak>>,
    /// Hours sent and what, when recording (tests, measurements): bounded.
    pub(crate) log: Mutex<Option<Vec<(i64, &'static str)>>>,
}

impl Callers {
    /// The calling thread's streak when `r` continues it: this read is then
    /// at least the second hour in a row, and reads ahead.
    pub(crate) fn take(&self, r: &ReadRequest) -> Option<Streak> {
        let me = std::thread::current().id();
        let s = self.lock().remove(&me)?;
        if s.continued_by(r) {
            Some(s)
        } else {
            s.end();
            None
        }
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
        let mut streaks = self.lock();
        if streaks.len() >= CALLERS
            && let Some(k) = streaks.keys().next().copied()
            && let Some(old) = streaks.remove(&k)
        {
            old.end();
        }
        if let Some(old) = streaks.insert(std::thread::current().id(), s) {
            old.end();
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<ThreadId, Streak>> {
        self.streaks.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn note(&self, hour: i64, what: &'static str) {
        let mut log = self.log.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(log) = log.as_mut()
            && log.len() < 4096
        {
            log.push((hour, what));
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
            let mut ranges: Vec<(u64, u64)> = blocks.iter().map(|b| (b.offset, b.length)).collect();
            let w = if t.with_signatures { width } else { 0 };
            let sigs: Vec<(u64, u64)> = blocks
                .iter()
                .filter(|_| w > 0)
                .map(|b| (b.row_start as u64 * w as u64, b.rows as u64 * w as u64))
                .collect();
            let size: u64 = ranges.iter().chain(&sigs).map(|r| r.1).sum();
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
            merge(&mut ranges);
            let mut sigs = sigs;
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
            callers.note(h, "blocks");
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
        for h in hours.into_iter().take(limits.hours) {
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
            callers.note(h, if chunk { "wallet chunk" } else { "wallet tail" });
            streak.sent.insert(h, stage + 1);
        }
    }
}

/// The first `left` bytes of `ranges` (in order), `left` lowered by them.
fn keep_first(ranges: &mut Vec<(u64, u64)>, left: &mut u64) {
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
fn merge(ranges: &mut Vec<(u64, u64)>) {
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
