//! In-memory index of the unsealed live journals (`live/*.jsonl.zst`), so the
//! history routes can read the open hour before it is sealed.
//!
//! Nothing is copied to disk. Postings point into complete zstd frames of the
//! journal; rows are decoded on demand. Per-mint minute curves are built with
//! the same `Curves::add_row` as the sealed index, so volumes agree once sealed.
//! A journal line keeps its `_liveLine` when sealed, so `ord` and operation ids
//! are identical before and after sealing (unless the hour is repaired).
use super::query::HOUR;
use crate::{
    history::{Curves, mint_key},
    thp2::{hour_id, hour_name},
};
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    os::unix::fs::{FileExt, MetadataExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
};

/// Newest unsealed journals indexed; older ones are reported as missing hours.
pub const MAX_OPEN_HOURS: usize = 6;
/// Compressed journal bytes indexed per tick (startup catches up over ticks).
const TICK_READ: usize = 64 << 20;
const MAX_RAW: u64 = 64 << 20;
/// Largest compressed frame that can decode within `MAX_RAW` (zstd bound).
const MAX_FRAME: usize = MAX_RAW as usize + (MAX_RAW as usize >> 7) + (1 << 16);
const CACHE_BYTES: usize = 128 << 20;
/// A sealed hour stays served from its journal this long, so a request whose
/// snapshot predates the seal does not see a hole.
const SEALED_LINGER_MS: i64 = 60_000;

#[derive(Clone, Copy, Debug)]
pub struct RowRef {
    pub frame: u32,
    pub start: u32,
    pub len: u32,
    pub line: u64,
    /// The row's transaction (`tx.t2` of the sealed hour, same ids).
    pub tx: crate::tx::RowTx,
}

struct Hour {
    path: PathBuf,
    ino: u64,
    pos: u64,
    frames: Vec<(u64, u32)>,
    mints: HashMap<String, Vec<RowRef>>,
    wallets: HashMap<String, Vec<RowRef>>,
    curves: HashMap<String, Curves>,
    /// First create row of a mint in provider order: (timestamp, complete).
    creates: HashMap<String, (i64, bool)>,
    rows: u64,
    broken: Option<String>,
    /// Journal length when `broken` was set: a grown journal is retried, since
    /// the failing frame may only have been partly flushed.
    broken_len: u64,
    /// Compressed size of the failing frame, so a retry reads only that frame.
    broken_need: usize,
    sealed_seen: Option<i64>,
    /// Transaction ids, assigned in line order as the sealer does.
    txs: crate::tx::Assigner,
}
impl Hour {
    fn new(path: PathBuf, ino: u64) -> Self {
        Self {
            path,
            ino,
            pos: 0,
            frames: Vec::new(),
            mints: HashMap::new(),
            wallets: HashMap::new(),
            curves: HashMap::new(),
            creates: HashMap::new(),
            rows: 0,
            broken: None,
            broken_len: 0,
            broken_need: 0,
            sealed_seen: None,
            txs: crate::tx::Assigner::default(),
        }
    }
}

#[derive(Default)]
struct State {
    hours: BTreeMap<i64, Hour>,
    until: Option<i64>,
    /// Last tick's problems; informational, the last good index stays served.
    error: Option<String>,
    /// Last successfully read sealed hours (kept when the index is busy).
    sealed: BTreeSet<i64>,
}

/// What the open hours add to a request, captured once per request.
#[derive(Default, Clone, Debug)]
pub struct LiveCoverage {
    /// Indexed, readable unsealed hours not present in the sealed snapshot.
    pub hours: BTreeSet<i64>,
    /// Every row received up to this time is indexed (collector `last_rx`).
    pub until: Option<i64>,
}

/// Rows of one key in one open hour, in provider (line) order.
pub struct Postings {
    pub hour: i64,
    path: PathBuf,
    ino: u64,
    frames: Vec<(u64, u32)>,
    pub refs: Vec<RowRef>,
}

pub struct Summary {
    pub curves: Vec<Curves>,
    pub created: Option<(i64, bool)>,
}

#[derive(Default)]
struct Cache {
    map: HashMap<(i64, u64, u32), Arc<Vec<u8>>>,
    order: VecDeque<(i64, u64, u32)>,
    bytes: usize,
}

#[derive(Default)]
pub struct OpenHours {
    state: RwLock<State>,
    cache: Mutex<Cache>,
}

fn decode_frame(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut raw = Vec::new();
    zstd::stream::read::Decoder::new(bytes)?
        .take(MAX_RAW + 1)
        .read_to_end(&mut raw)?;
    ensure!(raw.len() as u64 <= MAX_RAW, "journal frame decode limit");
    Ok(raw)
}

struct Delta {
    frame: (u64, u32),
    rows: Vec<(Value, u32, u32)>,
}

impl OpenHours {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn error(&self) -> Option<String> {
        self.state.read().unwrap().error.clone()
    }

    /// Indexes newly flushed frames. Reads `last_rx` before scanning: the
    /// collector writes it after flushing, so every row received up to it is
    /// on disk once the scan reaches the end of every journal.
    ///
    /// Problems are per hour: a failing journal keeps its last good index and
    /// only holds `until` back. They are reported as the error after the tick.
    pub fn tick(&self, dir: &Path, now: i64) -> Result<()> {
        let mut warn = Vec::new();
        let r = self.tick_inner(dir, now, &mut warn);
        if let Err(e) = &r {
            warn.push(format!("{e:#}"));
        }
        let error = (!warn.is_empty()).then(|| warn.join("; "));
        self.state.write().unwrap().error = error.clone();
        match error {
            Some(e) => Err(anyhow::anyhow!(e)),
            None => Ok(()),
        }
    }

    fn tick_inner(&self, dir: &Path, now: i64, warn: &mut Vec<String>) -> Result<()> {
        let rx = fs::read_to_string(dir.join("live/last_rx"))
            .ok()
            .and_then(|v| v.trim().parse::<i64>().ok());
        let mut caught_up = true;
        let mut files: Vec<(i64, PathBuf)> = Vec::new();
        match fs::read_dir(dir.join("live")) {
            Ok(rd) => {
                for e in rd {
                    let path = match e {
                        Ok(e) => e.path(),
                        Err(e) => {
                            // A journal may be missing from this listing.
                            warn.push(format!("live dir entry: {e}"));
                            caught_up = false;
                            continue;
                        }
                    };
                    if let Some(h) = path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .and_then(|n| n.strip_suffix(".jsonl.zst"))
                        .and_then(|n| hour_id(n).ok())
                    {
                        files.push((h, path));
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        files.sort();
        let skip = files.len().saturating_sub(MAX_OPEN_HOURS);
        let files = &files[skip..];
        // A busy index keeps the last good answer (and drops no hour on it).
        let (sealed, sealed_ok) = match sealed_hours(dir, now) {
            Ok(s) => {
                self.state.write().unwrap().sealed = s.clone();
                (s, true)
            }
            Err(e) => {
                warn.push(format!("sealed hours: {e:#}"));
                (self.state.read().unwrap().sealed.clone(), false)
            }
        };
        // Hours whose journal left `live/`: keep them while the seal is recent.
        // File checks run before taking the write lock.
        let live: BTreeSet<i64> = files.iter().map(|f| f.0).collect();
        let gone: Vec<(i64, u64, PathBuf)> = {
            let st = self.state.read().unwrap();
            st.hours
                .iter()
                .filter(|(h, _)| !live.contains(h))
                .map(|(h, hour)| (*h, hour.ino, hour.path.clone()))
                .collect()
        };
        let mut probe: HashMap<i64, (Option<PathBuf>, bool)> = HashMap::new();
        for (h, ino, path) in gone {
            let moved = dir
                .join("live/sealed")
                .join(format!("{}.jsonl.zst", hour_name(h * HOUR)));
            if fs::metadata(&moved).is_ok_and(|m| m.ino() == ino) {
                probe.insert(h, (Some(moved), true));
            } else {
                probe.insert(h, (None, path.exists()));
            }
        }
        {
            let mut st = self.state.write().unwrap();
            st.hours.retain(|h, hour| {
                if live.contains(h) {
                    hour.sealed_seen = None;
                    return true;
                }
                let Some((moved, exists)) = probe.remove(h) else {
                    return true;
                };
                if let Some(moved) = moved {
                    hour.path = moved;
                }
                let seen = *hour.sealed_seen.get_or_insert(now);
                (sealed.contains(h) || !sealed_ok) && now - seen < SEALED_LINGER_MS && exists
            });
        }
        let mut budget = TICK_READ;
        for (h, path) in files {
            let m = match fs::metadata(path) {
                Ok(m) => m,
                // Sealed (renamed) since the listing; its rows may not be served.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    caught_up = false;
                    continue;
                }
                Err(e) => {
                    warn.push(format!("{}: {e}", path.display()));
                    caught_up = false;
                    continue;
                }
            };
            let (pos, retry) = {
                let mut st = self.state.write().unwrap();
                let hour = st
                    .hours
                    .entry(*h)
                    .or_insert_with(|| Hour::new(path.clone(), m.ino()));
                // A rewritten journal (crash recovery) keeps its lines; reindex it.
                if hour.ino != m.ino() || hour.pos > m.len() {
                    *hour = Hour::new(path.clone(), m.ino());
                }
                // Rows past a broken frame are not indexed: hold `until` back
                // unless the sealed index already covers the hour.
                if hour.broken.is_some() && !sealed.contains(h) {
                    caught_up = false;
                }
                // Retry a broken frame once the journal grew (it may only have
                // been partly flushed); a frame too large to decode never is.
                let retry = match hour.broken {
                    None => None,
                    Some(_) if hour.broken_len == u64::MAX || hour.broken_len == m.len() => {
                        continue;
                    }
                    Some(_) => Some(hour.broken_need),
                };
                (hour.pos, retry)
            };
            if pos == m.len() {
                continue;
            }
            if budget == 0 {
                caught_up = false;
                continue;
            }
            let full = budget == TICK_READ;
            let limit = retry.map_or(budget, |n| n.clamp(1, budget));
            let read = |limit| match read_journal(path, m.ino(), pos, limit) {
                Ok(Some(buf)) => Ok(Some(buf)),
                // Replaced (reindexed next tick) or sealed meanwhile.
                Ok(None) => Ok(None),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(format!("{}: {e}", path.display())),
            };
            let mut buf = match read(limit) {
                Ok(Some(buf)) => buf,
                Ok(None) => {
                    caught_up = false;
                    continue;
                }
                Err(e) => {
                    warn.push(e);
                    caught_up = false;
                    continue;
                }
            };
            // Stopped by the limit, not by the end of the file: more rows wait.
            let mut truncated = buf.len() == limit && pos + (buf.len() as u64) < m.len();
            // Each frame is indexed as soon as it is parsed: the rows of a whole
            // read never sit in memory as values at once.
            let mut index = |d: Delta| {
                if let Some(hour) = self.state.write().unwrap().hours.get_mut(h) {
                    apply(hour, d);
                }
            };
            let (mut off, mut broken) = scan_frames(&buf, pos, &mut index);
            if off == 0 && broken.is_none() && truncated {
                // The first frame alone exceeds the limit.
                if !full && retry.is_none() {
                    // Retry with a full budget next tick.
                    budget = 0;
                    caught_up = false;
                    continue;
                }
                buf = match read(MAX_FRAME) {
                    Ok(Some(buf)) => buf,
                    Ok(None) => {
                        caught_up = false;
                        continue;
                    }
                    Err(e) => {
                        warn.push(e);
                        caught_up = false;
                        continue;
                    }
                };
                truncated = buf.len() == MAX_FRAME && pos + (buf.len() as u64) < m.len();
                (off, broken) = scan_frames(&buf, pos, &mut index);
                if off == 0 && broken.is_none() && truncated {
                    broken = Some((
                        format!("journal frame exceeds {MAX_FRAME} bytes"),
                        usize::MAX,
                    ));
                }
            }
            if truncated {
                caught_up = false;
            }
            budget = budget.saturating_sub(buf.len());
            let mut st = self.state.write().unwrap();
            let hour = st.hours.get_mut(h).context("open hour")?;
            hour.pos = pos + off as u64;
            match broken {
                Some((e, need)) => {
                    if !sealed.contains(h) {
                        caught_up = false;
                    }
                    // Per-hour state (left out of coverage), not a tick error.
                    hour.broken = Some(e);
                    hour.broken_len = if need == usize::MAX {
                        u64::MAX
                    } else {
                        m.len()
                    };
                    hour.broken_need = need;
                }
                None => hour.broken = None,
            }
        }
        let mut st = self.state.write().unwrap();
        if caught_up && let Some(rx) = rx {
            st.until = Some(st.until.map_or(rx, |u| u.max(rx)));
        }
        Ok(())
    }

    /// Captures the open hours visible next to a sealed snapshot.
    pub fn coverage(&self, sealed: &HashMap<i64, String>) -> LiveCoverage {
        // A tick error does not hide the last good index: `until` only
        // advances on a clean pass and broken hours are left out.
        let st = self.state.read().unwrap();
        LiveCoverage {
            hours: st
                .hours
                .iter()
                .filter(|(h, v)| v.broken.is_none() && !sealed.contains_key(h))
                .map(|(h, _)| *h)
                .collect(),
            until: st.until,
        }
    }

    /// The mints with postings in an open hour, in text order.
    pub fn mints(&self, hour: i64) -> Vec<String> {
        let st = self.state.read().unwrap();
        let mut v: Vec<String> = st
            .hours
            .get(&hour)
            .map(|h| h.mints.keys().cloned().collect())
            .unwrap_or_default();
        v.sort_unstable();
        v
    }

    pub fn postings(&self, hour: i64, key: &str, wallet: bool) -> Option<Postings> {
        let st = self.state.read().unwrap();
        let h = st.hours.get(&hour)?;
        let refs = if wallet { &h.wallets } else { &h.mints }.get(key)?;
        Some(Postings {
            hour,
            path: h.path.clone(),
            ino: h.ino,
            frames: h.frames.clone(),
            refs: refs.clone(),
        })
    }

    /// Decoded frame, shared across requests. Returns (bytes, decoded now).
    pub fn frame(&self, p: &Postings, frame: u32) -> Result<(Arc<Vec<u8>>, bool)> {
        let key = (p.hour, p.ino, frame);
        if let Some(v) = self.cache.lock().unwrap().map.get(&key) {
            return Ok((v.clone(), false));
        }
        let (offset, len) = p.frames[frame as usize];
        let sealed = p
            .path
            .parent()
            .context("journal dir")?
            .join("sealed")
            .join(p.path.file_name().context("journal name")?);
        let file = File::open(&p.path).or_else(|_| File::open(&sealed))?;
        if file.metadata()?.ino() != p.ino {
            anyhow::bail!(super::query::api_err(
                503,
                "storage_busy",
                serde_json::json!({"message":"History is being updated. Please retry shortly.","retryAfterSeconds":1})
            ));
        }
        let mut buf = vec![0; len as usize];
        file.read_exact_at(&mut buf, offset)?;
        let raw = Arc::new(decode_frame(&buf)?);
        let mut c = self.cache.lock().unwrap();
        if c.map.insert(key, raw.clone()).is_none() {
            c.order.push_back(key);
            c.bytes += raw.len();
        }
        while c.bytes > CACHE_BYTES {
            let Some(old) = c.order.pop_front() else {
                break;
            };
            if let Some(v) = c.map.remove(&old) {
                c.bytes -= v.len();
            }
        }
        Ok((raw, true))
    }

    /// Calls `f` with each mint's curves of the given open hours.
    pub fn each_curves(
        &self,
        hours: &BTreeSet<i64>,
        f: &mut dyn FnMut(&str, &Curves) -> Result<()>,
    ) -> Result<()> {
        let st = self.state.read().unwrap();
        for h in hours {
            if let Some(hour) = st.hours.get(h) {
                for (mint, c) in &hour.curves {
                    f(mint, c)?;
                }
            }
        }
        Ok(())
    }

    pub fn summary(&self, hours: &BTreeSet<i64>, mint: &str) -> Summary {
        let st = self.state.read().unwrap();
        let mut s = Summary {
            curves: Vec::new(),
            created: None,
        };
        for h in hours {
            if let Some(hour) = st.hours.get(h) {
                if let Some(c) = hour.curves.get(mint) {
                    s.curves.push(c.clone());
                }
                if s.created.is_none() {
                    s.created = hour.creates.get(mint).copied();
                }
            }
        }
        s
    }

    pub fn rows(&self) -> u64 {
        self.state
            .read()
            .unwrap()
            .hours
            .values()
            .map(|h| h.rows)
            .sum()
    }

    /// Calls `f` with each indexed hour, under the read lock (for a process
    /// that republishes the index, e.g. `history-columns`' shared snapshot).
    pub fn each_hour(&self, f: &mut dyn FnMut(HourView<'_>) -> Result<()>) -> Result<()> {
        let st = self.state.read().unwrap();
        for (h, hour) in &st.hours {
            f(HourView {
                hour: *h,
                path: &hour.path,
                ino: hour.ino,
                rows: hour.rows,
                broken: hour.broken.is_some(),
                frames: &hour.frames,
                mints: &hour.mints,
                wallets: &hour.wallets,
                curves: &hour.curves,
                creates: &hour.creates,
            })?;
        }
        Ok(())
    }
}

/// Read-only view of one indexed hour (see [`OpenHours::each_hour`]).
pub struct HourView<'a> {
    pub hour: i64,
    pub path: &'a Path,
    pub ino: u64,
    pub rows: u64,
    pub broken: bool,
    /// (offset, compressed length) of each indexed frame, in journal order.
    pub frames: &'a [(u64, u32)],
    pub mints: &'a HashMap<String, Vec<RowRef>>,
    pub wallets: &'a HashMap<String, Vec<RowRef>>,
    pub curves: &'a HashMap<String, Curves>,
    pub creates: &'a HashMap<String, (i64, bool)>,
}

/// What `token_totals` and `volume_search` read from the open hours:
/// `OpenHours`, or an index published by another process.
pub trait LiveCurves {
    fn coverage(&self, sealed: &HashMap<i64, String>) -> LiveCoverage;
    fn each_curves(
        &self,
        hours: &BTreeSet<i64>,
        f: &mut dyn FnMut(&str, &Curves) -> Result<()>,
    ) -> Result<()>;
    fn summary(&self, hours: &BTreeSet<i64>, mint: &str) -> Summary;
    /// The mint's last row (highest line) of the newest of `hours` holding
    /// postings of it: token metadata (`token_info`). One frame read.
    fn latest_row(&self, _hours: &BTreeSet<i64>, _mint: &str) -> Result<Option<Value>> {
        Ok(None)
    }
}
impl LiveCurves for OpenHours {
    fn coverage(&self, sealed: &HashMap<i64, String>) -> LiveCoverage {
        OpenHours::coverage(self, sealed)
    }
    fn each_curves(
        &self,
        hours: &BTreeSet<i64>,
        f: &mut dyn FnMut(&str, &Curves) -> Result<()>,
    ) -> Result<()> {
        OpenHours::each_curves(self, hours, f)
    }
    fn summary(&self, hours: &BTreeSet<i64>, mint: &str) -> Summary {
        OpenHours::summary(self, hours, mint)
    }
    fn latest_row(&self, hours: &BTreeSet<i64>, mint: &str) -> Result<Option<Value>> {
        for h in hours.iter().rev() {
            let Some(p) = self.postings(*h, mint, false) else {
                continue;
            };
            if let Some(r) = p.refs.iter().max_by_key(|r| r.line) {
                return journal_row(&self.frame(&p, r.frame)?.0, r).map(Some);
            }
        }
        Ok(None)
    }
}

/// The row `r` points to in its decoded journal frame.
pub fn journal_row(frame: &[u8], r: &RowRef) -> Result<Value> {
    let bytes = r
        .start
        .checked_add(r.len)
        .and_then(|end| frame.get(r.start as usize..end as usize))
        .context("journal row out of frame")?;
    Ok(serde_json::from_slice(bytes)?)
}
impl<T: LiveCurves + ?Sized> LiveCurves for Arc<T> {
    fn coverage(&self, sealed: &HashMap<i64, String>) -> LiveCoverage {
        (**self).coverage(sealed)
    }
    fn each_curves(
        &self,
        hours: &BTreeSet<i64>,
        f: &mut dyn FnMut(&str, &Curves) -> Result<()>,
    ) -> Result<()> {
        (**self).each_curves(hours, f)
    }
    fn summary(&self, hours: &BTreeSet<i64>, mint: &str) -> Summary {
        (**self).summary(hours, mint)
    }
    fn latest_row(&self, hours: &BTreeSet<i64>, mint: &str) -> Result<Option<Value>> {
        (**self).latest_row(hours, mint)
    }
}

fn index_frame(bytes: &[u8], offset: u64) -> Result<Delta> {
    let raw = decode_frame(bytes)?;
    // Parse a whole frame before indexing any row.
    let mut rows = Vec::new();
    let mut start = 0usize;
    for line in raw.split(|b| *b == b'\n') {
        let len = line.len();
        if len > 0 {
            rows.push((serde_json::from_slice(line)?, start as u32, len as u32));
        }
        start += len + 1;
    }
    Ok(Delta {
        frame: (offset, bytes.len() as u32),
        rows,
    })
}

/// `live/handoff_ms` next to a journal (in `live/` or `live/sealed/`).
fn handoff_ms(journal: &Path) -> Option<i64> {
    journal.ancestors().skip(1).take(2).find_map(|d| {
        fs::read_to_string(d.join("handoff_ms"))
            .ok()?
            .trim()
            .parse()
            .ok()
    })
}

fn apply(hour: &mut Hour, d: Delta) {
    let frame = hour.frames.len() as u32;
    hour.frames.push(d.frame);
    let handoff = handoff_ms(&hour.path);
    for (row, start, len) in d.rows {
        hour.rows += 1;
        // A row without provider line cannot be ordered; the sealer refuses it too.
        let Some(line) = row.get("_liveLine").and_then(Value::as_u64) else {
            continue;
        };
        // Every row with a line, withheld or not: the sealer keeps the
        // handoff rows the archive lacks.
        let tx = hour.txs.add(&crate::tx::TxKey::of(&row));
        // Handoff window (before `handoff_ms`): the archive of the previous
        // hour normally holds these events; the sealer drops those it finds
        // there. Withheld here so the open hour never double-counts them.
        if handoff.is_some_and(|h| row["timestamp"].as_i64().is_some_and(|t| t < h)) {
            continue;
        }
        let r = RowRef {
            frame,
            start,
            len,
            line,
            tx,
        };
        let mint = mint_key(&row);
        if !mint.is_empty() {
            hour.mints.entry(mint.to_owned()).or_default().push(r);
            hour.curves
                .entry(mint.to_owned())
                .or_default()
                .add_row(&row);
            if row["action"] == "create" && !hour.creates.contains_key(mint) {
                let complete = super::ops::row_ops(&row, &mut Vec::new()).skipped_ops == 0;
                if let Some(ts) = row["timestamp"].as_i64() {
                    hour.creates.insert(mint.to_owned(), (ts, complete));
                }
            }
        }
        // Same rule as the sealed wallet postings.
        for w in crate::wallet_file::traders(&row) {
            hour.wallets.entry(w.to_owned()).or_default().push(r);
        }
    }
}

/// Reads `limit` bytes at `pos`; `None` when the path now holds another inode.
fn read_journal(path: &Path, ino: u64, pos: u64, limit: usize) -> std::io::Result<Option<Vec<u8>>> {
    let mut file = File::open(path)?;
    if file.metadata()?.ino() != ino {
        return Ok(None);
    }
    file.seek(SeekFrom::Start(pos))?;
    let mut buf = Vec::new();
    file.take(limit as u64).read_to_end(&mut buf)?;
    Ok(Some(buf))
}

/// Indexes the complete frames at the start of `buf`, one at a time through
/// `index`. Returns the bytes consumed and the first failing frame (error,
/// compressed size).
fn scan_frames(
    buf: &[u8],
    pos: u64,
    index: &mut dyn FnMut(Delta),
) -> (usize, Option<(String, usize)>) {
    let mut off = 0;
    while off < buf.len() {
        let Ok(n) = zstd::zstd_safe::find_frame_compressed_size(&buf[off..]) else {
            break;
        };
        if n == 0 || off + n > buf.len() {
            break;
        }
        match index_frame(&buf[off..off + n], pos + off as u64) {
            Ok(d) => index(d),
            Err(e) => return (off, Some((format!("{e:#}"), n))),
        }
        off += n;
    }
    (off, None)
}

fn sealed_hours(dir: &Path, now: i64) -> Result<BTreeSet<i64>> {
    let path = dir.join("index.sqlite");
    if !path.exists() {
        return Ok(BTreeSet::new());
    }
    let db =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    let since = now.div_euclid(HOUR) - 48;
    let hours = db
        .prepare("SELECT hour FROM hours WHERE hour>=?1")?
        .query_map([since], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    Ok(hours)
}
