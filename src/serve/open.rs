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
    history::{Curves, ROLE_BUY, ROLE_SELL, mint_key, wallet_roles},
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
    sealed_seen: Option<i64>,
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
            sealed_seen: None,
        }
    }
}

#[derive(Default)]
struct State {
    hours: BTreeMap<i64, Hour>,
    until: Option<i64>,
    error: Option<String>,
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
    pub fn tick(&self, dir: &Path, now: i64) -> Result<()> {
        let r = self.tick_inner(dir, now);
        self.state.write().unwrap().error = r.as_ref().err().map(|e| format!("{e:#}"));
        r
    }

    fn tick_inner(&self, dir: &Path, now: i64) -> Result<()> {
        let rx = fs::read_to_string(dir.join("live/last_rx"))
            .ok()
            .and_then(|v| v.trim().parse::<i64>().ok());
        let mut files: Vec<(i64, PathBuf)> = Vec::new();
        match fs::read_dir(dir.join("live")) {
            Ok(rd) => {
                for e in rd {
                    let path = e?.path();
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
        let sealed = sealed_hours(dir)?;
        // Hours whose journal left `live/`: keep them while the seal is recent.
        {
            let mut st = self.state.write().unwrap();
            let live: BTreeSet<i64> = files.iter().map(|f| f.0).collect();
            st.hours.retain(|h, hour| {
                if live.contains(h) {
                    return true;
                }
                let moved = dir
                    .join("live/sealed")
                    .join(format!("{}.jsonl.zst", hour_name(h * HOUR)));
                if fs::metadata(&moved).is_ok_and(|m| m.ino() == hour.ino) {
                    hour.path = moved;
                }
                let seen = *hour.sealed_seen.get_or_insert(now);
                sealed.contains(h) && now - seen < SEALED_LINGER_MS && hour.path.exists()
            });
            for (h, hour) in st.hours.iter_mut() {
                if live.contains(h) {
                    hour.sealed_seen = None;
                }
            }
        }
        let mut budget = TICK_READ;
        let mut caught_up = true;
        for (h, path) in files {
            let m = match fs::metadata(path) {
                Ok(m) => m,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            let pos = {
                let mut st = self.state.write().unwrap();
                let hour = st
                    .hours
                    .entry(*h)
                    .or_insert_with(|| Hour::new(path.clone(), m.ino()));
                // A rewritten journal (crash recovery) keeps its lines; reindex it.
                if hour.ino != m.ino() || hour.pos > m.len() {
                    *hour = Hour::new(path.clone(), m.ino());
                }
                if hour.broken.is_some() {
                    continue;
                }
                hour.pos
            };
            if pos == m.len() {
                continue;
            }
            if budget == 0 {
                caught_up = false;
                continue;
            }
            let mut file = File::open(path)?;
            ensure!(file.metadata()?.ino() == m.ino(), "journal replaced");
            file.seek(SeekFrom::Start(pos))?;
            let mut buf = Vec::new();
            (&mut file).take(budget as u64).read_to_end(&mut buf)?;
            // Stopped by the budget, not by the end of the file: more rows wait.
            if buf.len() == budget && pos + (buf.len() as u64) < m.len() {
                caught_up = false;
            }
            budget -= buf.len();
            let mut off = 0;
            let mut deltas = Vec::new();
            let mut broken = None;
            while off < buf.len() {
                let Ok(n) = zstd::zstd_safe::find_frame_compressed_size(&buf[off..]) else {
                    break;
                };
                if n == 0 || off + n > buf.len() {
                    break;
                }
                match index_frame(&buf[off..off + n], pos + off as u64) {
                    Ok(d) => deltas.push(d),
                    Err(e) => {
                        broken = Some(format!("{e:#}"));
                        break;
                    }
                }
                off += n;
            }
            let mut st = self.state.write().unwrap();
            let hour = st.hours.get_mut(h).context("open hour")?;
            for d in deltas {
                apply(hour, d);
            }
            hour.pos = pos + off as u64;
            hour.broken = broken;
        }
        let mut st = self.state.write().unwrap();
        if caught_up && let Some(rx) = rx {
            st.until = Some(st.until.map_or(rx, |u| u.max(rx)));
        }
        Ok(())
    }

    /// Captures the open hours visible next to a sealed snapshot.
    pub fn coverage(&self, sealed: &HashMap<i64, String>) -> LiveCoverage {
        let st = self.state.read().unwrap();
        if st.error.is_some() {
            return LiveCoverage::default();
        }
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
            let Some(old) = c.order.pop_front() else { break };
            if let Some(v) = c.map.remove(&old) {
                c.bytes -= v.len();
            }
        }
        Ok((raw, true))
    }

    /// Calls `f` with each mint's curves of the given open hours.
    pub fn each_curves(&self, hours: &BTreeSet<i64>, f: &mut dyn FnMut(&str, &Curves) -> Result<()>) -> Result<()> {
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
        self.state.read().unwrap().hours.values().map(|h| h.rows).sum()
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

fn apply(hour: &mut Hour, d: Delta) {
    let frame = hour.frames.len() as u32;
    hour.frames.push(d.frame);
    let mut roles = Vec::new();
    for (row, start, len) in d.rows {
        hour.rows += 1;
        // A row without provider line cannot be ordered; the sealer refuses it too.
        let Some(line) = row.get("_liveLine").and_then(Value::as_u64) else {
            continue;
        };
        let r = RowRef {
            frame,
            start,
            len,
            line,
        };
        let mint = mint_key(&row);
        if !mint.is_empty() {
            hour.mints.entry(mint.to_owned()).or_default().push(r);
            hour.curves.entry(mint.to_owned()).or_default().add_row(&row);
            if row["action"] == "create" && !hour.creates.contains_key(mint) {
                let complete =
                    super::ops::row_ops(&row, &mut Vec::new()).skipped_ops == 0;
                if let Some(ts) = row["timestamp"].as_i64() {
                    hour.creates.insert(mint.to_owned(), (ts, complete));
                }
            }
        }
        // Same rule as the sealed wallet postings (buy or sell trader role).
        wallet_roles(&row, &mut roles, &mut Default::default());
        let mut seen: Vec<&str> = Vec::new();
        for (w, role) in &roles {
            if role & (ROLE_BUY | ROLE_SELL) != 0 && !seen.contains(&w.as_str()) {
                seen.push(w);
                hour.wallets.entry(w.clone()).or_default().push(r);
            }
        }
    }
}

fn sealed_hours(dir: &Path) -> Result<BTreeSet<i64>> {
    let path = dir.join("index.sqlite");
    if !path.exists() {
        return Ok(BTreeSet::new());
    }
    let db = rusqlite::Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    let since = crate::serve::query::now_ms().div_euclid(HOUR) - 48;
    let hours = db
        .prepare("SELECT hour FROM hours WHERE hour>=?1")?
        .query_map([since], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    Ok(hours)
}
