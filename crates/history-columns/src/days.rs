//! The per-day wallet indexes (`token_history::wallet_day_index`) as a wallet
//! read uses them: an hour where the index says the wallet has no entry is
//! answered without opening the hour, exactly as the per-hour path answers
//! an hour whose `wallets.t2` does not list the wallet (an empty scan).
//!
//! Never waited for: the index is used for an hour only when what it needs
//! (the file's metadata, its tables, the wallet's chunk) is already in the
//! page cache, read without waiting (`preadv2(RWF_NOWAIT)`,
//! [`pread::read_cached`]). Whatever is missing is hinted (the read queue's
//! I/O threads open the file and `posix_fadvise(WILLNEED)` the bytes) and
//! the hour goes the per-hour way meanwhile: an index never costs a read a
//! blocking read, it only saves some once warm. As soon as a wallet is
//! known, every day of the window (32 at a time at most) is hinted in one
//! batch: the file (opened, its tail read ahead) when its tables are not
//! known, the wallet's chunk when they are. After an hour or two of the
//! read the indexes are warm and the absent hours are skipped.
//!
//! Kept per connection: the tables (tail) of each day's index and the mask
//! of the last wallet looked up in it. No file stays open (a sandbox has few
//! descriptors; one is open at a time, for a cached read): before the index
//! of a day answers for one of its hours, the file is checked (one `statx`:
//! same device, inode, size and mtime as the one loaded) and read again when
//! it changed. An index of another store (`meta` row `store_id`) is never
//! used, nor one of another epoch (`meta` row `wallet_days_epoch`, read
//! again whenever `PRAGMA data_version` changed: as of the hour's row or
//! later).
//!
//! An hour is skipped only when the day's index covers it as of the hour's
//! current revision (the `hours` row the read planned) and the wallet's
//! mask has no bit for it. Anything else (no index, another version or
//! store, a corrupt or truncated file, an hour not covered or of another
//! revision, bytes not cached yet) leaves the hour to the per-hour path:
//! never an error.
use std::{
    collections::HashMap,
    fs::File,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use token_history::{
    pread,
    read_queue::{self, HintWork},
    thp2::HourRow,
    wallet_day_index::{self as wallet_days, DayTables},
};

/// Days looked at together at most (the rest of a longer window later).
const AHEAD_DAYS: i64 = 32;
/// Days kept per connection at most.
const KEPT: usize = 64;
/// A cached read that keeps missing is hinted again every this many misses
/// (pages read ahead, then evicted before use).
const HINT_AGAIN: u32 = 8;
/// A probe the I/O threads have not served after this long is sent again.
const PROBE_LOST: Duration = Duration::from_secs(5);

/// What identifies the file a day's tables were read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Ident {
    dev: u64,
    ino: u64,
    len: u64,
    mtime: (i64, i64),
}

fn ident_of(m: &std::fs::Metadata) -> Ident {
    Ident {
        dev: m.dev(),
        ino: m.ino(),
        len: m.len(),
        mtime: (m.mtime(), m.mtime_nsec()),
    }
}

/// What a probe found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Probed {
    /// The index file, its identity.
    Found(Ident),
    /// No index file.
    Missing,
    /// Dropped by the read queue without running (stale, evicted for
    /// another caller): sent again at once.
    Dropped,
}

type Probe = Arc<OnceLock<Probed>>;

/// The work of a probe: open the file, record what it is, hint its tail
/// ([`wallet_days::TAIL`] bytes at most), close it. Holds no descriptor
/// until it runs; dropped without running, it records [`Probed::Dropped`].
struct ProbeJob {
    path: PathBuf,
    probe: Probe,
    ahead: bool,
}

impl ProbeJob {
    /// The bytes hinted.
    fn run(self) -> u64 {
        let mut hinted = 0;
        let found = File::open(&self.path).ok().and_then(|f| {
            let m = f.metadata().ok()?;
            let n = m.len().min(wallet_days::TAIL);
            if self.ahead {
                pread::will_need(&f, m.len() - n, n);
                hinted = n;
            }
            Some(ident_of(&m))
        });
        let _ = self
            .probe
            .set(found.map_or(Probed::Missing, Probed::Found));
        hinted
    }
}

impl Drop for ProbeJob {
    fn drop(&mut self) {
        // After `run`: already set, nothing changes.
        let _ = self.probe.set(Probed::Dropped);
    }
}

enum State {
    /// The I/O threads were asked (at `.1`) to open the file and read its
    /// tail ahead; the file is not touched here until they did.
    Probing(Probe, Instant),
    /// No index file, as of the last look.
    Missing,
    /// The file `.0` cannot be used (corrupt, another version, day or store).
    Unusable(Ident),
    /// The file `ident`, its tables not all cached yet (`misses` so far).
    Cold { ident: Ident, misses: u32 },
    Loaded {
        ident: Ident,
        tables: Box<DayTables>,
        /// Mask of the last wallet looked up (`None`: not yet).
        mask: Option<(u32, u32)>,
        /// Misses of the cached read of the current wallet's chunk (its
        /// hint counts as one).
        misses: u32,
    },
}

/// A hint for the I/O threads, about one day's index file.
enum Hint {
    /// Open the file, record what it is, read its last [`wallet_days::TAIL`]
    /// bytes ahead.
    Probe(PathBuf, Probe),
    /// Read `(offset, len)` of the file ahead.
    Range(PathBuf, u64, u64),
}

impl Hint {
    /// Bytes read ahead (a probe's tail at most: the file's size is known
    /// only once it is open).
    fn bytes(&self) -> u64 {
        match self {
            Hint::Probe(..) => wallet_days::TAIL,
            Hint::Range(_, _, len) => *len,
        }
    }
}

thread_local! {
    /// Hints served on the calling thread (tests: deterministic, an index
    /// is used from a read's first hour when its bytes are cached).
    static INLINE_HINTS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Hints served on the calling thread without reading anything ahead
    /// (tests: probes record the file, nothing is ever cached by a hint).
    static NO_READ_AHEAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The read queue stream of the calling thread's day index hints: one
    /// per caller (the queue's callers are threads too), whatever the
    /// connections it reads through.
    static STREAM: u64 = read_queue::new_stream();
    /// `(jobs, bytes, refused)` hinted by the calling thread (tests,
    /// measurements): jobs and bytes submitted, jobs the read queue refused.
    static HINTED: std::cell::Cell<(u64, u64, u64)> = const { std::cell::Cell::new((0, 0, 0)) };
}

/// See [`crate::testing::inline_day_hints`].
pub(crate) fn inline_hints(on: bool) {
    INLINE_HINTS.with(|c| c.set(on));
}

/// See [`crate::testing::day_hints_without_read_ahead`].
pub(crate) fn no_read_ahead(on: bool) {
    NO_READ_AHEAD.with(|c| c.set(on));
}

/// See [`crate::testing::day_hints`].
pub(crate) fn hinted() -> (u64, u64, u64) {
    HINTED.with(|c| c.get())
}

/// The only place this module reaches the read queue and the page cache
/// hints: one small one-shot job per day's index, through
/// [`pread::will_need_later`] on the calling thread's own stream
/// ([`STREAM`]: whatever the connections and windows it reads, a caller's
/// day hints take at most [`read_queue::HINTS_PER_STREAM`] of its waiting
/// hints; the rest of the caller's bound is left to its read-ahead),
/// tagged with `hour` (the hour being read when it was asked for; nothing
/// releases the stream by hour, its jobs are released by the queue's own
/// rules) and counted with its real byte count: a range as
/// [`HintWork::range`], a probe as [`HintWork::Once`] of the tail it hints
/// (it opens one file while it runs, nothing while it waits).
///
/// Served on this thread when the read queue is off (as without the queue:
/// metadata reads only, never the index's bytes). `false`: refused (this
/// stream's, this caller's or the process's waiting hints at their bounds,
/// or no hint thread): the caller goes the per-hour way and asks again at
/// a later call; a refused probe records nothing.
fn hint_day(hour: i64, hint: Hint) -> bool {
    let stream = STREAM.with(|s| *s);
    let bytes = hint.bytes();
    let ahead = !NO_READ_AHEAD.with(|c| c.get());
    let inline = !ahead
        || INLINE_HINTS.with(|c| c.get())
        || token_history::read_queue::Queue::global().is_none();
    let sent = match hint {
        Hint::Probe(path, probe) => {
            let job = ProbeJob { path, probe, ahead };
            if inline {
                job.run();
                true
            } else {
                pread::will_need_later(
                    stream,
                    hour,
                    HintWork::Once {
                        bytes,
                        run: Box::new(move || job.run()),
                    },
                )
            }
        }
        Hint::Range(path, off, len) => {
            if inline {
                if ahead && let Ok(f) = File::open(&path) {
                    pread::will_need(&f, off, len);
                }
                true
            } else {
                pread::will_need_later(stream, hour, HintWork::range(path, off, len))
            }
        }
    };
    HINTED.with(|c| {
        let (j, b, r) = c.get();
        c.set(if sent { (j + 1, b + bytes, r) } else { (j, b, r + 1) });
    });
    sent
}

/// `len` bytes at `off` of `file` if the page cache holds them all.
fn cached(file: &File, off: u64, len: u64) -> Option<Vec<u8>> {
    let mut b = vec![0u8; usize::try_from(len).ok()?];
    (pread::read_cached(file, &mut b, off) == b.len()).then_some(b)
}

/// The file at `path` and what it is now.
fn open_now(path: &Path) -> Option<(File, Ident)> {
    let f = File::open(path).ok()?;
    let i = ident_of(&f.metadata().ok()?);
    Some((f, i))
}

/// A connection's day indexes.
#[derive(Default)]
pub(crate) struct Days {
    enabled: bool,
    /// The store's id (`meta`), once read.
    store: Option<[u8; 16]>,
    /// The store's day index epoch and the `PRAGMA data_version` read just
    /// before it: current while the version is.
    epoch: Option<(i64, u64)>,
    /// The wallet the masks and hints are for.
    wallet: Option<u32>,
    days: HashMap<i64, State>,
}

impl Days {
    /// A new read call, of a wallet with the indexes on (`enabled`) or not.
    /// Off as well when the store has no `days/` directory (nothing else is
    /// then touched) or no id.
    pub(crate) fn next_call(&mut self, enabled: bool, dir: &Path, db: &rusqlite::Connection) {
        self.enabled = enabled && dir.join(wallet_days::DIR).is_dir();
        if self.enabled && self.store.is_none() {
            self.store = token_history::thp2::store_id(db);
        }
        self.enabled &= self.store.is_some();
    }

    /// Whether `wallet` has no entry in `hour` (planned row `row`), as the
    /// day's index says, from what the page cache holds; hints what is
    /// missing for the days from `hour`'s to `last_hour`'s. `false` whenever
    /// the index cannot tell now.
    /// `row` was read from `db` (or checked current) before this call;
    /// `version`: the `PRAGMA data_version` the caller read after `row`
    /// (`None`: read here).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn absent(
        &mut self,
        db: &rusqlite::Connection,
        dir: &Path,
        hour: i64,
        last_hour: i64,
        wallet: u32,
        row: &HourRow,
        version: Option<i64>,
    ) -> bool {
        if !self.enabled {
            return false;
        }
        // The epoch as of `version` (read after `row`), hence as of `row` or
        // later.
        if !self.refresh_epoch(db, version) {
            return false;
        }
        let day = hour.div_euclid(24);
        let last = last_hour.div_euclid(24).clamp(day, day + AHEAD_DAYS - 1);
        if self.wallet != Some(wallet) {
            self.wallet = Some(wallet);
            for s in self.days.values_mut() {
                if let State::Loaded { mask, misses, .. } = s {
                    *mask = None;
                    *misses = 0;
                }
            }
        }
        self.hint_window(dir, hour, day, last, wallet);
        self.refresh(dir, hour, day, wallet, true);
        for d in day + 1..=last {
            self.refresh(dir, hour, d, wallet, false);
        }
        if self.days.len() > KEPT {
            self.days.retain(|d, _| (day..=last).contains(d));
        }
        self.known_absent(hour, wallet, row)
    }

    /// The store's epoch, read again when `PRAGMA data_version` (`version`,
    /// or read now when `None`) changed since it was read (another
    /// connection committed). `false`: it cannot be read now (no index is
    /// trusted).
    fn refresh_epoch(&mut self, db: &rusqlite::Connection, version: Option<i64>) -> bool {
        let version = match version {
            Some(v) => Ok(v),
            None => db
                .prepare_cached("PRAGMA data_version")
                .and_then(|mut st| st.query_row([], |r| r.get::<_, i64>(0))),
        };
        let Ok(version) = version else {
            self.epoch = None;
            return false;
        };
        if self.epoch.is_some_and(|(v, _)| v == version) {
            return true;
        }
        // Read after the version: current while it does not change.
        self.epoch = wallet_days::epoch(db).map(|e| (version, e));
        self.epoch.is_some()
    }

    /// [`Days::absent`] from what is loaded only (no file touched): read-ahead.
    pub(crate) fn known_absent(&self, hour: i64, wallet: u32, row: &HourRow) -> bool {
        if !self.enabled {
            return false;
        }
        let Some((_, epoch)) = self.epoch else {
            return false;
        };
        let Some(State::Loaded {
            tables,
            mask: Some((w, mask)),
            ..
        }) = self.days.get(&hour.div_euclid(24))
        else {
            return false;
        };
        let hod = hour.rem_euclid(24) as usize;
        *w == wallet
            && tables.epoch == epoch
            && tables.covers(hod, &row.revision())
            && mask & (1 << hod) == 0
    }

    /// One batch of hints for the days `first..=last`: a probe for each day
    /// not seen yet, `wallet`'s chunk for each day whose tables are known
    /// and whose chunk was not hinted for it.
    /// `hour`: the hour being read (the hints' tag).
    fn hint_window(&mut self, dir: &Path, hour: i64, first: i64, last: i64, wallet: u32) {
        for d in first..=last {
            let state = self.days.get_mut(&d);
            match state {
                None => {
                    let p = Probe::default();
                    if hint_day(hour, Hint::Probe(wallet_days::path(dir, d), p.clone())) {
                        self.days.insert(d, State::Probing(p, Instant::now()));
                    }
                }
                Some(State::Probing(p, at)) if at.elapsed() > PROBE_LOST => {
                    let fresh = Probe::default();
                    if hint_day(hour, Hint::Probe(wallet_days::path(dir, d), fresh.clone())) {
                        (*p, *at) = (fresh, Instant::now());
                    }
                }
                Some(State::Loaded {
                    tables,
                    mask: None,
                    misses,
                    ..
                }) if *misses == 0 => {
                    if let Some((_, off, len)) = tables.chunk_of(wallet)
                        && hint_day(
                            hour,
                            Hint::Range(wallet_days::path(dir, d), off, len as u64),
                        )
                    {
                        *misses = 1;
                    }
                }
                _ => {}
            }
        }
    }

    /// Moves day `day` on as far as the page cache allows: its probe's
    /// result, its tables, `wallet`'s mask. `current`: the day of the hour
    /// being read, whose file is checked (`statx`) before it answers;
    /// `hour`: the hour being read (the hints' tag).
    fn refresh(&mut self, dir: &Path, hour: i64, day: i64, wallet: u32, current: bool) {
        if let Some(State::Probing(p, _)) = self.days.get(&day)
            && p.get() == Some(&Probed::Dropped)
        {
            // Dropped by the queue: probed again at the next call.
            self.days.remove(&day);
            return;
        }
        let Some(state) = self.days.get_mut(&day) else {
            return;
        };
        if let State::Probing(p, _) = state {
            match p.get() {
                // Not served yet: the file is not touched here meanwhile.
                None | Some(Probed::Dropped) => return,
                Some(Probed::Missing) => *state = State::Missing,
                // Its tail hinted by the probe already.
                Some(Probed::Found(ident)) => {
                    *state = State::Cold {
                        ident: *ident,
                        misses: 1,
                    }
                }
            }
        }
        let path = wallet_days::path(dir, day);
        let had = match state {
            State::Missing | State::Probing(..) => None,
            State::Unusable(i) | State::Cold { ident: i, .. } | State::Loaded { ident: i, .. } => {
                Some(*i)
            }
        };
        if current {
            // The file now, compared with the one the state is about.
            let now = std::fs::metadata(&path).ok().map(|m| ident_of(&m));
            if now != had {
                *state = match now {
                    None => State::Missing,
                    Some(ident) => State::Cold { ident, misses: 0 },
                };
            }
        }
        let resolved = match state {
            State::Missing | State::Unusable(_) | State::Probing(..) => true,
            State::Loaded { mask, .. } => mask.is_some_and(|m| m.0 == wallet),
            State::Cold { .. } => false,
        };
        if resolved {
            return;
        }
        let Some((file, now)) = open_now(&path) else {
            *state = State::Missing;
            return;
        };
        if Some(now) != had {
            // Replaced since (a day not checked by `statx` yet).
            *state = State::Cold {
                ident: now,
                misses: 0,
            };
        }
        let mut hint = None;
        // Epochs are random: only an index of the current one serves.
        let epoch = self.epoch.map(|(_, e)| e);
        if let State::Cold { ident, misses } = state {
            match tables_from_cache(&file, ident.len) {
                Tables::Cached(t)
                    if t.day == day
                        && Some(t.store) == self.store
                        && epoch == Some(t.epoch) =>
                {
                    *state = State::Loaded {
                        ident: *ident,
                        tables: t,
                        mask: None,
                        misses: 0,
                    };
                }
                Tables::Cached(_) | Tables::Bad => {
                    *state = State::Unusable(*ident);
                    return;
                }
                Tables::Missing(off, len) => {
                    if *misses % HINT_AGAIN == 0 {
                        hint = Some(Hint::Range(path.clone(), off, len));
                    }
                    *misses += 1;
                }
            }
        }
        if let State::Loaded { .. } = state {
            mask_from_cache(state, &file, &path, wallet, &mut hint);
        }
        drop(file);
        if let Some(h) = hint {
            // Not sent: hinted again at a later miss.
            let _ = hint_day(hour, h);
        }
    }
}

enum Tables {
    Cached(Box<DayTables>),
    /// Not a usable index.
    Bad,
    /// `(offset, len)` not all in the page cache.
    Missing(u64, u64),
}

/// The tables of an index file of `len` bytes, from the page cache only.
fn tables_from_cache(file: &File, len: u64) -> Tables {
    let n = len.min(wallet_days::TAIL);
    let Some(tail) = cached(file, len - n, n) else {
        return Tables::Missing(len - n, n);
    };
    match DayTables::parse(&tail, len) {
        Ok(Ok(t)) => Tables::Cached(Box::new(t)),
        // Tables larger than the tail (bounded by the parser): from the
        // cache too.
        Ok(Err(needed)) => match cached(file, len - needed, needed) {
            Some(all) => match DayTables::parse(&all, len) {
                Ok(Ok(t)) => Tables::Cached(Box::new(t)),
                _ => Tables::Bad,
            },
            None => Tables::Missing(len - needed, needed),
        },
        Err(_) => Tables::Bad,
    }
}

/// `wallet`'s mask in the loaded day `state` of `file`, from the page cache
/// only; its chunk hinted when missing.
fn mask_from_cache(
    state: &mut State,
    file: &File,
    path: &Path,
    wallet: u32,
    hint: &mut Option<Hint>,
) {
    let State::Loaded {
        ident,
        tables,
        mask,
        misses,
    } = state
    else {
        return;
    };
    let Some((k, off, len)) = tables.chunk_of(wallet) else {
        *mask = Some((wallet, 0));
        return;
    };
    match cached(file, off, len as u64) {
        Some(c) => match tables.mask_in(k, &c, wallet) {
            Ok(m) => *mask = Some((wallet, m)),
            // A corrupt chunk: the whole day goes the per-hour way.
            Err(_) => *state = State::Unusable(*ident),
        },
        None => {
            if *misses % HINT_AGAIN == 0 {
                *hint = Some(Hint::Range(path.to_owned(), off, len as u64));
            }
            *misses += 1;
        }
    }
}
