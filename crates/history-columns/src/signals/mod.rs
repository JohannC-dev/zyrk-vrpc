//! Manipulation signals: trades of sealed hours a strategy should set aside
//! because their gains were not reachable by an outside trader
//! (`docs/FUNCTIONS.md`, « Signaux de manipulation »). Three rules
//! ([`rules`], thresholds there):
//!
//! 1. [`flags::RESERVE_JUMP`]: the trade's provider line multiplies the
//!    effective quote reserve of its pool by 5 or more
//!    ([`extract::effective_reserves`]);
//! 2. [`flags::BUNDLE`]: a buy in the creation slot of a token whose launch
//!    is bundled (at least 3 wallets other than the creator buy in that slot,
//!    together at least 5 % of the supply);
//! 3. [`flags::WASH`]: a leg of a round trip of a wallet on a token (a buy
//!    and a sell within 2 slots, token amounts within 5 %), inside one
//!    transaction or repeated (3 round trips within 30 minutes).
//!
//! Stored per sealed hour, `derived/<name>/signals.t2`: the marked trades
//! only, `(line, op, flags)` sorted, LEB128 deltas in a zstd frame (a few
//! tens of KB an hour). Written by `thp2-derived fill` ([`Builder`]) once
//! the next hour is sealed too: the marks of an hour depend on its two
//! neighbours ([`rules`]: a bundle or a round trip across an hour
//! boundary). Readers join the file by `(line, op)`: `ctx.compute`
//! (`signalFlags` in `where`) and `ctx.data` (`signalFlags` named in
//! `columns`); a trade of an hour without a current file (the open hour, an
//! hour whose next is not sealed or whose file is not written yet) has
//! [`flags::UNCHECKED`] and no other bit, in both.
//!
//! Tied to the hours it was computed from: the footer records the revision
//! and content hash (`hours.content_hash`) of the hour and of its two
//! neighbours (or their absence), and [`RULES`]. A reader uses the file only
//! when the hour is the same, each neighbour is the same or has been removed
//! since (retention removes the oldest hour: the next one keeps its marks),
//! and a neighbour absent then is still absent. Writers remove
//! `derived/<name>/` with the hour's rows (seal, repair, `remove-hours`,
//! retention); a neighbour sealed again makes the file stale, and
//! `fill` rewrites it.
pub mod extract;
pub mod rules;

use anyhow::{Context, Result, bail, ensure};
pub use extract::{Cr, Extract, NONE, Tr};
use rusqlite::Connection;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use token_history::thp2::{hour_row, rename_durable};

/// Bits of `signalFlags` (`SignalFlag` in the SDK).
pub use funrun_proto::columns::signal_flags as flags;

pub const FILE: &str = "signals.t2";
const BUILDING: &str = token_history::thp2::SIGNALS_BUILDING;
const MAGIC: &[u8; 4] = b"THSG";
pub const VERSION: u32 = 1;
/// Version of the rules (thresholds, definitions, the trades they read):
/// bumped whenever the marks of the same hours change, so that every file
/// written before is stale. `tests/signals.rs` pins the marks of a test
/// store to it.
pub const RULES: u32 = 1;
/// `RULES` of `derived` too: the trades the rules read are those of a
/// plain token read, which `derived::RULES` versions.
const READ_RULES: u32 = crate::derived::RULES;
const DEP: usize = 1 + 32 + 1 + 32;
const HEAD: usize = 4 + 4 + 4 + 4 + 8 + 3 * DEP + 4 + 4;
const HOUR_MS: i64 = 3_600_000;

/// What a file was computed from: revision and content hash of an hour, or
/// its absence.
pub type Dep = Option<([u8; 32], Option<[u8; 32]>)>;
/// The hour before, the hour, the hour after.
pub type Deps = [Dep; 3];

/// `derived/<name>/signals.t2`.
pub fn path(dir: &Path, name: &str) -> PathBuf {
    crate::derived::hour_dir(dir, name).join(FILE)
}

/// Revision and content hash of `hour`, `hour ± 1`, in one read
/// transaction, with the hour's name.
pub fn deps(db: &Connection, hour: i64) -> Result<(Option<String>, Deps)> {
    let own = db.is_autocommit();
    if own {
        db.execute_batch("BEGIN DEFERRED")?;
    }
    let read = (|| -> Result<(Option<String>, Deps)> {
        let mut out: Deps = [None; 3];
        let mut name = None;
        for (k, h) in [hour - 1, hour, hour + 1].into_iter().enumerate() {
            if let Some(r) = hour_row(db, h)? {
                if k == 1 {
                    name = Some(r.name.clone());
                }
                out[k] = Some((r.revision(), crate::derived::content_hash(db, h)?));
            }
        }
        Ok((name, out))
    })();
    if own {
        let end = db.execute_batch(if read.is_ok() { "COMMIT" } else { "ROLLBACK" });
        if end.is_err() && !db.is_autocommit() {
            let _ = db.execute_batch("ROLLBACK");
        }
        if read.is_ok() {
            end?;
        }
    }
    read
}

/// Whether a file computed from `then` is current now (module doc).
pub fn current(then: &Deps, now: &Deps) -> bool {
    then[1].is_some()
        && then[1] == now[1]
        && [0, 2].iter().all(|&k| match (&then[k], &now[k]) {
            (Some(a), Some(b)) => a == b,
            (Some(_), None) => true,
            (None, n) => n.is_none(),
        })
}

/// The marks of one hour, by `(line, op)`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct HourSignals {
    keys: Vec<u64>,
    flags: Vec<u8>,
}

impl HourSignals {
    /// `signalFlags` of the trade `(line, op)`: 0 when not marked.
    #[inline]
    pub fn get(&self, line: u32, op: u16) -> u8 {
        match self.keys.binary_search(&rules::key(line, op)) {
            Ok(i) => self.flags[i],
            Err(_) => 0,
        }
    }
    pub fn len(&self) -> usize {
        self.keys.len()
    }
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
    /// `(line << 16 | op, flags)` in key order.
    pub fn iter(&self) -> impl Iterator<Item = (u64, u8)> + '_ {
        self.keys.iter().copied().zip(self.flags.iter().copied())
    }
    pub fn bytes(&self) -> u64 {
        (self.keys.capacity() * 8 + self.flags.capacity()) as u64
    }
}

// ---- file -------------------------------------------------------------------

fn put(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn uint(b: &mut &[u8]) -> Result<u64> {
    let mut v = 0u64;
    let mut shift = 0;
    loop {
        let (&x, rest) = b.split_first().context("truncated")?;
        *b = rest;
        ensure!(shift < 64, "varint too long");
        v |= u64::from(x & 0x7f) << shift;
        if x < 0x80 {
            return Ok(v);
        }
        shift += 7;
    }
}

/// The bytes of a file.
pub fn encode(hour: i64, deps: &Deps, marks: &[(u64, u8)]) -> Result<Vec<u8>> {
    let mut payload = Vec::with_capacity(marks.len() * 3);
    let mut last = 0u64;
    for (i, &(k, f)) in marks.iter().enumerate() {
        ensure!(i == 0 || k > last, "marks out of order");
        put(&mut payload, k - last);
        payload.push(f);
        last = k;
    }
    let z = zstd::bulk::compress(&payload, 19)?;
    let mut out = Vec::with_capacity(HEAD + z.len() + 4);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&VERSION.to_le_bytes());
    out.extend_from_slice(&RULES.to_le_bytes());
    out.extend_from_slice(&READ_RULES.to_le_bytes());
    out.extend_from_slice(&hour.to_le_bytes());
    for d in deps {
        out.push(d.is_some() as u8);
        let (rev, seal) = d.unwrap_or(([0; 32], None));
        out.extend_from_slice(&rev);
        out.push(seal.is_some() as u8);
        out.extend_from_slice(&seal.unwrap_or([0; 32]));
    }
    out.extend_from_slice(&(marks.len() as u32).to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&z);
    let crc = crc32fast::hash(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

/// Why a file is not used.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unusable {
    Missing,
    Stale(&'static str),
    Corrupt(String),
}
impl std::fmt::Display for Unusable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unusable::Missing => write!(f, "missing"),
            Unusable::Stale(w) => write!(f, "stale ({w})"),
            Unusable::Corrupt(e) => write!(f, "corrupt: {e}"),
        }
    }
}

/// The head of a file: its hour and deps (no CRC check).
fn head(b: &[u8]) -> Result<(i64, Deps), Unusable> {
    if b.len() < HEAD + 4 || &b[..4] != MAGIC {
        return Err(Unusable::Corrupt("head".into()));
    }
    let u32_at = |o: usize| u32::from_le_bytes(b[o..o + 4].try_into().unwrap());
    if u32_at(4) != VERSION {
        return Err(Unusable::Stale("version"));
    }
    if u32_at(8) != RULES || u32_at(12) != READ_RULES {
        return Err(Unusable::Stale("rules"));
    }
    let hour = i64::from_le_bytes(b[16..24].try_into().unwrap());
    let mut deps: Deps = [None; 3];
    for (k, d) in deps.iter_mut().enumerate() {
        let o = 24 + k * DEP;
        if b[o] == 1 {
            let rev: [u8; 32] = b[o + 1..o + 33].try_into().unwrap();
            let seal = (b[o + 33] == 1).then(|| b[o + 34..o + 66].try_into().unwrap());
            *d = Some((rev, seal));
        }
    }
    Ok((hour, deps))
}

/// Decodes a whole file (every check but the deps).
pub fn decode(b: &[u8]) -> Result<(i64, Deps, HourSignals), Unusable> {
    let (hour, deps) = head(b)?;
    let corrupt = |e: anyhow::Error| Unusable::Corrupt(format!("{e:#}"));
    let n = b.len();
    let crc = u32::from_le_bytes(b[n - 4..].try_into().unwrap());
    if crc32fast::hash(&b[..n - 4]) != crc {
        return Err(Unusable::Corrupt("crc".into()));
    }
    let o = 24 + 3 * DEP;
    let count = u32::from_le_bytes(b[o..o + 4].try_into().unwrap()) as usize;
    let raw = u32::from_le_bytes(b[o + 4..o + 8].try_into().unwrap()) as usize;
    let read = (|| -> Result<HourSignals> {
        ensure!(raw <= 64 << 20 && count <= raw, "lengths");
        let payload = token_history::zstd_ctx::decompress(&b[o + 8..n - 4], raw)?;
        ensure!(payload.len() == raw, "payload length");
        let mut p = payload.as_slice();
        let mut s = HourSignals {
            keys: Vec::with_capacity(count),
            flags: Vec::with_capacity(count),
        };
        let mut last = 0u64;
        for i in 0..count {
            let d = uint(&mut p)?;
            ensure!(i == 0 || d > 0, "keys out of order");
            last = last.checked_add(d).context("key")?;
            let (&f, rest) = p.split_first().context("truncated")?;
            p = rest;
            ensure!(f != 0 && f & flags::UNCHECKED == 0, "flags");
            s.keys.push(last);
            s.flags.push(f);
        }
        ensure!(p.is_empty(), "trailing bytes");
        Ok(s)
    })()
    .map_err(corrupt)?;
    Ok((hour, deps, read))
}

// ---- readers ------------------------------------------------------------------

/// Files read, by store and hour, with what they were computed from.
type Cache = HashMap<(PathBuf, i64), (Deps, Arc<HourSignals>)>;
static CACHE: Mutex<Option<Cache>> = Mutex::new(None);
/// Hours kept parsed (each a few hundred KB at most).
const CACHE_HOURS: usize = 96;

/// The marks of sealed `hour` when its file is current, `None` otherwise
/// (every trade of the hour is then [`flags::UNCHECKED`]). Errors are the
/// index's; a missing, stale or corrupt file is `None` (a corrupt one is
/// logged).
pub fn load(dir: &Path, db: &Connection, hour: i64) -> Result<Option<Arc<HourSignals>>> {
    let (name, now) = deps(db, hour)?;
    let Some(name) = name else { return Ok(None) };
    let k = (dir.to_owned(), hour);
    if let Some((then, s)) = CACHE
        .lock()
        .unwrap()
        .get_or_insert_with(HashMap::new)
        .get(&k)
        && current(then, &now)
    {
        return Ok(Some(s.clone()));
    }
    let bytes = match std::fs::read(path(dir, &name)) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    match decode(&bytes) {
        Ok((h, then, s)) if h == hour && current(&then, &now) => {
            let s = Arc::new(s);
            let mut g = CACHE.lock().unwrap();
            let c = g.get_or_insert_with(HashMap::new);
            while c.len() >= CACHE_HOURS {
                let Some(old) = c.keys().min_by_key(|k| k.1).cloned() else {
                    break;
                };
                c.remove(&old);
            }
            c.insert(k, (then, s.clone()));
            Ok(Some(s))
        }
        Ok(_) | Err(Unusable::Stale(_)) | Err(Unusable::Missing) => Ok(None),
        Err(u) => {
            eprintln!(
                "{}",
                serde_json::json!({"signals_corrupt": name, "why": u.to_string()})
            );
            Ok(None)
        }
    }
}

/// Fills `out` with `signalFlags` of trades `(line, op)` of an hour:
/// `marks` joined, or [`flags::UNCHECKED`] without them.
pub fn fill(marks: Option<&HourSignals>, line: &[u32], op: &[u16], out: &mut Vec<u8>) {
    out.clear();
    match marks {
        Some(m) => out.extend(line.iter().zip(op).map(|(&l, &o)| m.get(l, o))),
        None => out.resize(line.len(), flags::UNCHECKED),
    }
}

// ---- writer -------------------------------------------------------------------

/// The state of an hour's file.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub enum Status {
    Current,
    /// No file, stale or corrupt: due for [`Builder::build`].
    Due(String),
    /// Not built until the next hour is sealed (or a later one, the next
    /// being a gap).
    Waiting,
    NotStored,
}

/// What [`Builder::build`] did.
#[derive(Clone, Debug, serde::Serialize)]
pub enum Built {
    Written {
        marks: usize,
        bytes: usize,
        reserve_jump: usize,
        bundle: usize,
        wash: usize,
        /// CPU of the hours read for it (extractions not cached) and of
        /// the rules, seconds.
        read_cpu_s: f64,
        rules_cpu_s: f64,
    },
    Current,
    Waiting,
    Skipped(&'static str),
}

/// Writes the signals files of a store. Keeps the last few hours it read
/// (a fill reads each hour once for itself and its two neighbours).
pub struct Builder {
    dir: PathBuf,
    all: crate::allhours::AllHours,
    cache: Vec<(i64, Dep, Arc<Extract>)>,
    cold_before: i64,
}

/// Hours kept extracted: an hour and its two neighbours.
const KEEP: usize = 3;

/// Addresses the reader may keep resolved before it is reopened (≈ 100 B
/// each; a real hour resolves ≈ 40 000 new ones).
const MAX_RESOLVED: usize = 200_000;

impl Builder {
    pub fn open(dir: &Path) -> Result<Builder> {
        Ok(Builder {
            dir: dir.to_owned(),
            all: crate::allhours::AllHours::open(dir)?,
            cache: Vec::new(),
            cold_before: i64::MIN,
        })
    }

    /// A new reader of the store: the index as it is now (one replaced by
    /// a rename is seen) and no resolved addresses. Extracts kept as they are.
    fn reopen(&mut self) -> Result<()> {
        self.all = crate::allhours::AllHours::open(&self.dir)?;
        Ok(())
    }

    /// Hours before `hour` leave the page cache once read.
    pub fn set_cold_before(&mut self, hour: i64) {
        self.cold_before = hour;
    }

    /// Sealed hours, newest first.
    pub fn hours(&self) -> Result<Vec<i64>> {
        let mut st = self
            .all
            .store
            .db
            .prepare("SELECT hour FROM hours ORDER BY hour DESC")?;
        let v = st
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<i64>>>()?;
        Ok(v)
    }

    fn later_sealed(&self, hour: i64) -> Result<bool> {
        Ok(self
            .all
            .store
            .db
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM hours WHERE hour > ?1)")?
            .query_row([hour], |r| r.get(0))?)
    }

    pub fn status(&self, hour: i64) -> Result<Status> {
        let (name, now) = deps(&self.all.store.db, hour)?;
        let Some(name) = name else {
            return Ok(Status::NotStored);
        };
        let state = match std::fs::read(path(&self.dir, &name)) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(Unusable::Missing),
            Err(e) => return Err(e.into()),
            Ok(b) => match decode(&b) {
                Ok((h, then, _)) if h == hour && current(&then, &now) => Ok(()),
                Ok(_) => Err(Unusable::Stale("hours")),
                Err(u) => Err(u),
            },
        };
        Ok(match state {
            Ok(()) => Status::Current,
            Err(u) if now[2].is_none() && !self.later_sealed(hour + 1)? => {
                let _ = u;
                Status::Waiting
            }
            Err(u) => Status::Due(u.to_string()),
        })
    }

    /// The extract of `hour` for `dep` (cached), and the CPU it took.
    fn extract(&mut self, hour: i64, dep: Dep) -> Result<Option<(Arc<Extract>, f64)>> {
        if dep.is_none() {
            return Ok(None);
        }
        if let Some((_, _, e)) = self.cache.iter().find(|c| c.0 == hour && c.1 == dep) {
            return Ok(Some((e.clone(), 0.0)));
        }
        if self.all.resolved() > MAX_RESOLVED {
            self.reopen()?;
        }
        let t0 = crate::compute::thread_cpu_ns();
        let Some((files, seal)) = crate::derived::files_and_seal(&self.all, hour)? else {
            return Ok(None);
        };
        if Some((files.revision, seal)) != dep {
            bail!(Changed);
        }
        let mut e = self.all.read_signals(&files, &|| false)?.context("read")?;
        e.shrink();
        if hour < self.cold_before {
            drop_cache(&files.file);
        }
        let e = Arc::new(e);
        self.cache.retain(|c| c.0 != hour);
        if self.cache.len() >= KEEP {
            // The hour farthest from this one goes.
            let far = (0..self.cache.len())
                .max_by_key(|&i| self.cache[i].0.abs_diff(hour))
                .unwrap();
            self.cache.remove(far);
        }
        self.cache.push((hour, dep, e.clone()));
        let cpu = (crate::compute::thread_cpu_ns() - t0) as f64 / 1e9;
        Ok(Some((e, cpu)))
    }

    /// The extract of `hour` if kept (research).
    pub fn cached(&self, hour: i64) -> Option<Arc<Extract>> {
        self.cache.iter().find(|c| c.0 == hour).map(|c| c.2.clone())
    }

    /// The marks of `hour` from its hours as stored now (research, tests).
    pub fn compute(&mut self, hour: i64) -> Result<Option<(Deps, rules::Marks, f64, f64)>> {
        let (_, d) = deps(&self.all.store.db, hour)?;
        if d[1].is_none() {
            return Ok(None);
        }
        let mut read = 0.0;
        let mut ex = Vec::new();
        for (k, h) in [hour - 1, hour, hour + 1].into_iter().enumerate() {
            let e = match self.extract(h, d[k]) {
                Ok(e) => e,
                Err(e) if e.is::<Changed>() => bail!(Changed),
                Err(e) => return Err(e),
            };
            read += e.as_ref().map_or(0.0, |x| x.1);
            ex.push(e.map(|x| x.0));
        }
        let Some(cur) = ex[1].clone() else {
            return Ok(None);
        };
        let t0 = crate::compute::thread_cpu_ns();
        let m = rules::marks(ex[0].as_deref(), &cur, ex[2].as_deref());
        let cpu = (crate::compute::thread_cpu_ns() - t0) as f64 / 1e9;
        Ok(Some((d, m, read, cpu)))
    }

    /// Writes the file of `hour` unless it is current (or with `force`) or
    /// waiting for its next hour; installs it only if the three hours are
    /// still the ones it was computed from, checked before and after the
    /// rename.
    pub fn build(&mut self, hour: i64, force: bool) -> Result<Built> {
        match self.status(hour)? {
            Status::NotStored => return Ok(Built::Skipped("not stored")),
            Status::Waiting => return Ok(Built::Waiting),
            Status::Current if !force => return Ok(Built::Current),
            _ => {}
        }
        let (d, m, read, cpu) = match self.compute(hour) {
            Ok(Some(x)) => x,
            Ok(None) => return Ok(Built::Skipped("not stored")),
            Err(e) if e.is::<Changed>() => return Ok(Built::Skipped("changed while read")),
            Err(e) => return Err(e),
        };
        let db = &self.all.store.db;
        let same = |db: &Connection| -> Result<Option<String>> {
            let (name, now) = deps(db, hour)?;
            Ok(name.filter(|_| now == d))
        };
        let Some(name) = same(db)? else {
            return Ok(Built::Skipped("changed while read"));
        };
        let bytes = encode(hour, &d, &m.marks)?;
        let hdir = crate::derived::hour_dir(&self.dir, &name);
        std::fs::create_dir_all(&hdir)?;
        let tmp = hdir.join(BUILDING);
        std::fs::write(&tmp, &bytes)?;
        if same(db)?.is_none() {
            std::fs::remove_file(&tmp).ok();
            return Ok(Built::Skipped("changed while read"));
        }
        let target = path(&self.dir, &name);
        rename_durable(&tmp, &target)?;
        if same(db)?.is_none() {
            std::fs::remove_file(&target).ok();
            return Ok(Built::Skipped("changed while installed"));
        }
        let count = |f: u8| m.marks.iter().filter(|x| x.1 & f != 0).count();
        Ok(Built::Written {
            marks: m.marks.len(),
            bytes: bytes.len(),
            reserve_jump: count(flags::RESERVE_JUMP),
            bundle: count(flags::BUNDLE),
            wash: count(flags::WASH),
            read_cpu_s: read,
            rules_cpu_s: cpu,
        })
    }

    /// One pass of `fill`: every sealed hour due, newest first, at most
    /// `max` written. Returns (written, current, waiting, failed, bytes).
    pub fn fill(
        &mut self,
        max: u64,
        log: &mut dyn FnMut(i64, &Result<Built>),
    ) -> Result<FillStats> {
        let mut st = FillStats::default();
        // Each pass reads the index as it is now, from an empty dictionary.
        self.reopen()?;
        let hours = self.hours()?;
        // Between passes, only the two newest hours stay extracted: the
        // next hour sealed needs them (≈ 65 MB each on a real day).
        let newest = hours.first().copied().unwrap_or(i64::MIN);
        let out = self.fill_hours(&hours, max, &mut st, log);
        self.cache.retain(|c| c.0 >= newest - 1);
        out.map(|()| st)
    }

    fn fill_hours(
        &mut self,
        hours: &[i64],
        max: u64,
        st: &mut FillStats,
        log: &mut dyn FnMut(i64, &Result<Built>),
    ) -> Result<()> {
        for &h in hours {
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
                Ok(Built::Waiting) => st.waiting += 1,
                Ok(Built::Skipped(_)) => {}
                Err(_) => st.failed += 1,
            }
            if !matches!(r, Ok(Built::Current)) {
                log(h, &r);
            }
        }
        Ok(())
    }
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

/// An hour changed while it was read.
#[derive(Debug)]
struct Changed;
impl std::fmt::Display for Changed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "an hour changed while read")
    }
}
impl std::error::Error for Changed {}

fn drop_cache(file: &std::fs::File) {
    use std::os::fd::AsRawFd;
    // SAFETY: a valid descriptor, the whole file; advice only.
    unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
}

/// The name of the `HOUR_MS` constant's hour (logs).
pub fn hour_ms(hour: i64) -> i64 {
    hour * HOUR_MS
}

/// Research: every sealed hour of `dir` extracted, oldest first, with the
/// CPU of each extraction.
#[doc(hidden)]
pub fn extract_hours(dir: &Path, each: &mut dyn FnMut(Extract, f64)) -> Result<()> {
    let mut a = crate::allhours::AllHours::open(dir)?;
    let mut hours: Vec<i64> = a.store.hours.keys().copied().collect();
    hours.sort_unstable();
    for h in hours {
        let Some(files) = a.files(h)? else { continue };
        let t0 = crate::compute::thread_cpu_ns();
        let Some(e) = a.read_signals(&files, &|| false)? else {
            continue;
        };
        let cpu = (crate::compute::thread_cpu_ns() - t0) as f64 / 1e9;
        each(e, cpu);
    }
    Ok(())
}
