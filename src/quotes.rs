//! Sidecar quote store (`quotes/<hour>/quotes.t2`) for non-SOL `quoteMint`s
//! used by `pump` / `pump-amm` pools (multihop `SOL <-> quoteMint <-> token`).
//!
//! Storage format: concatenated zstd frames of UTF-8 JSON lines (same
//! append-safe, crash-resilient layout as `live/*.jsonl.zst`). Each frame is
//! self-contained so `token-api` can read the open hour immediately without
//! waiting for the hour to seal; a truncated trailing frame simply ends the
//! read cleanly.
use crate::serve::ops::SOL_MINT;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

pub const QUOTES_DIR: &str = "quotes";
pub const HOUR_MS: i64 = 3_600_000;
pub const MAX_ACTIVE_MINTS: usize = 64;
pub const MAX_QUOTE_LIMIT: usize = 50_000;
const MAX_FRAME: usize = 8 << 20;
const MAX_RAW: u64 = 64 << 20;
const MAX_PENDING_BYTES: usize = 16 << 20;
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuoteSource {
    DflowQuoteStream,
    DflowBookStream,
    JupiterPriceV3,
}

/// One quote observation for `quote_mint` priced in `base_mint` (usually SOL).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuoteSample {
    pub ts_ms: i64,
    #[serde(default)]
    pub slot: u64,
    pub quote_mint: String,
    pub base_mint: String,
    pub source: QuoteSource,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bid: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ask: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bid_size: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ask_size: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bids: Option<Vec<[f64; 2]>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asks: Option<Vec<[f64; 2]>>,
}

impl QuoteSample {
    /// Mid price when both bid and ask are finite and positive, else whichever side is valid.
    pub fn mid(&self) -> Option<f64> {
        let valid = |v: &f64| v.is_finite() && *v > 0.0;
        match (self.bid.filter(valid), self.ask.filter(valid)) {
            (Some(b), Some(a)) => {
                let m = 0.5 * b + 0.5 * a;
                (m.is_finite() && m > 0.0).then_some(m)
            }
            (Some(b), None) => Some(b),
            (None, Some(a)) => Some(a),
            (None, None) => None,
        }
    }
}

/// Result of [`read_quotes`]: sorted samples and whether more matching samples existed beyond `limit`.
#[derive(Clone, Debug, PartialEq)]
pub struct QuotePage {
    pub items: Vec<QuoteSample>,
    pub truncated: bool,
}

pub fn hour_path(thp2_dir: &Path, hour: i64) -> PathBuf {
    thp2_dir
        .join(QUOTES_DIR)
        .join(hour.to_string())
        .join("quotes.t2")
}

/// Downsamples high-frequency slot ticks per `(quote_mint, base_mint, source)`:
/// keeps a sample when `min_interval_ms` elapsed OR price moved by `>= min_bps`.
#[derive(Debug)]
pub struct Downsampler {
    min_interval_ms: i64,
    min_bps: f64,
    last: HashMap<(String, String, QuoteSource), (i64, Option<f64>)>,
}

impl Downsampler {
    pub fn new(min_interval_ms: i64, min_bps: f64) -> Self {
        Self {
            min_interval_ms: min_interval_ms.max(0),
            min_bps: min_bps.max(0.0),
            last: HashMap::new(),
        }
    }

    pub fn accept(&mut self, sample: &QuoteSample) -> bool {
        let key = (
            sample.quote_mint.clone(),
            sample.base_mint.clone(),
            sample.source,
        );
        let mid = sample.mid();
        if let Some(&(prev_ts, prev_mid)) = self.last.get(&key) {
            let dt = sample.ts_ms.saturating_sub(prev_ts);
            let moved = match (prev_mid, mid) {
                (Some(p), Some(c)) if p > 0.0 => ((c - p).abs() / p) * 10_000.0 >= self.min_bps,
                (None, Some(_)) => true,
                _ => false,
            };
            if dt < self.min_interval_ms && !moved {
                return false;
            }
        }
        self.last.insert(key, (sample.ts_ms, mid));
        true
    }
}

/// Bounded set of active non-SOL `quoteMint`s discovered from live Pump rows.
#[derive(Debug)]
pub struct ActiveQuoteMints {
    max_mints: usize,
    ttl_ms: i64,
    seen: HashMap<String, i64>,
}

impl ActiveQuoteMints {
    pub fn new(max_mints: usize, ttl_ms: i64) -> Self {
        Self {
            max_mints: max_mints.max(1),
            ttl_ms: ttl_ms.max(1_000),
            seen: HashMap::new(),
        }
    }

    /// Records a quote mint if it is non-SOL. Returns `true` if the active set changed.
    pub fn observe(&mut self, mint: &str, now_ms: i64) -> bool {
        if mint.is_empty() || mint == SOL_MINT {
            return false;
        }
        let is_new = !self.seen.contains_key(mint);
        self.seen.insert(mint.to_owned(), now_ms);
        if self.seen.len() > self.max_mints
            && let Some(oldest) = self
                .seen
                .iter()
                .min_by_key(|(_, ts)| **ts)
                .map(|(k, _)| k.clone())
        {
            self.seen.remove(&oldest);
        }
        is_new
    }

    /// Evicts mints not seen within `ttl_ms`. Returns `true` if any were removed.
    pub fn evict(&mut self, now_ms: i64) -> bool {
        let before = self.seen.len();
        let cutoff = now_ms.saturating_sub(self.ttl_ms);
        self.seen.retain(|_, ts| *ts >= cutoff);
        self.seen.len() != before
    }

    pub fn mints(&self) -> Vec<String> {
        let mut v: Vec<_> = self.seen.iter().collect();
        v.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
        v.into_iter().map(|(k, _)| k.clone()).collect()
    }

    pub fn len(&self) -> usize {
        self.seen.len()
    }

    pub fn is_empty(&self) -> bool {
        self.seen.is_empty()
    }
}

/// Buffers samples and appends compressed zstd frames to `quotes/<hour>/quotes.t2`.
/// Writes hour by hour and only drops buffered data after it is flushed to disk,
/// enforcing a memory cap (`MAX_PENDING_BYTES`) if disk writes fail persistently.
pub struct QuoteWriter {
    thp2_dir: PathBuf,
    level: i32,
    pending: HashMap<i64, (Vec<u8>, usize)>,
    pending_count: usize,
    pending_bytes: usize,
    max_pending_bytes: usize,
    /// Hours whose file was cut back to its last complete frame (once per run).
    repaired: HashSet<i64>,
}

/// Length of the leading run of complete zstd frames of `path` (0 if missing).
fn complete_frames_len(path: &Path) -> Result<u64> {
    let data = match fs::read(path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e.into()),
    };
    let mut off = 0usize;
    while off < data.len() {
        match zstd::zstd_safe::find_frame_compressed_size(&data[off..]) {
            Ok(n) if n > 0 && off + n <= data.len() => off += n,
            _ => break,
        }
    }
    Ok(off as u64)
}

impl QuoteWriter {
    pub fn new(thp2_dir: PathBuf) -> Self {
        Self {
            thp2_dir,
            level: 3,
            pending: HashMap::new(),
            pending_count: 0,
            pending_bytes: 0,
            max_pending_bytes: MAX_PENDING_BYTES,
            repaired: HashSet::new(),
        }
    }

    pub fn push(&mut self, sample: &QuoteSample) -> Result<()> {
        let mut line = serde_json::to_vec(sample)?;
        line.push(b'\n');
        while self.pending_bytes.saturating_add(line.len()) > self.max_pending_bytes {
            let Some(&oldest_hour) = self.pending.keys().min() else {
                break;
            };
            if let Some((dropped_buf, dropped_cnt)) = self.pending.remove(&oldest_hour) {
                self.pending_bytes = self.pending_bytes.saturating_sub(dropped_buf.len());
                self.pending_count = self.pending_count.saturating_sub(dropped_cnt);
                eprintln!(
                    "[thp2-quotes] pending buffer full, dropped hour {} ({} samples, {} bytes)",
                    oldest_hour,
                    dropped_cnt,
                    dropped_buf.len()
                );
            }
        }
        let hour = sample.ts_ms.div_euclid(HOUR_MS);
        let (buf, count) = self.pending.entry(hour).or_insert_with(|| (Vec::new(), 0));
        buf.extend_from_slice(&line);
        *count += 1;
        self.pending_count += 1;
        self.pending_bytes += line.len();
        Ok(())
    }

    pub fn pending_count(&self) -> usize {
        self.pending_count
    }

    pub fn flush(&mut self) -> Result<usize> {
        let mut hours: Vec<i64> = self.pending.keys().copied().collect();
        hours.sort_unstable();
        let mut flushed = 0usize;
        for hour in hours {
            let Some((raw, count)) = self.pending.get(&hour) else {
                continue;
            };
            if raw.is_empty() {
                let (removed_buf, removed_cnt) = self.pending.remove(&hour).unwrap();
                self.pending_bytes = self.pending_bytes.saturating_sub(removed_buf.len());
                self.pending_count = self.pending_count.saturating_sub(removed_cnt);
                continue;
            }
            let path = hour_path(&self.thp2_dir, hour);
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)
                    .with_context(|| format!("create {}", parent.display()))?;
            }
            let frame = zstd::encode_all(raw.as_slice(), self.level)?;
            let mut file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .with_context(|| format!("open {}", path.display()))?;
            // A frame cut by a crash would hide every later frame from readers:
            // drop it before the first append of this run.
            if self.repaired.insert(hour) {
                let good = complete_frames_len(&path)?;
                if good < file.metadata()?.len() {
                    file.set_len(good)?;
                }
            }
            let start = file.metadata()?.len();
            if let Err(e) = file.write_all(&frame).and_then(|()| file.flush()) {
                // Undo the partial frame; the samples stay pending for a retry.
                let _ = file.set_len(start);
                return Err(e.into());
            }
            let written_bytes = raw.len();
            let written_count = *count;
            self.pending.remove(&hour);
            self.pending_bytes = self.pending_bytes.saturating_sub(written_bytes);
            self.pending_count = self.pending_count.saturating_sub(written_count);
            flushed += 1;
        }
        Ok(flushed)
    }
}

/// Streams all complete zstd frames of a `quotes.t2` file with bounded memory.
/// A truncated trailing frame (e.g. mid-write or crash) ends the read cleanly.
pub fn read_hour_file(path: &Path, mut emit: impl FnMut(QuoteSample)) -> Result<()> {
    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let mut buf = Vec::new();
    let mut line = String::new();
    loop {
        let room = MAX_FRAME.saturating_sub(buf.len());
        if room == 0 {
            break;
        }
        let before = buf.len();
        (&mut file).take(room as u64).read_to_end(&mut buf)?;
        let eof = buf.len() - before < room;
        let mut off = 0usize;
        while off < buf.len() {
            let slice = &buf[off..];
            let frame_len = match zstd::zstd_safe::find_frame_compressed_size(slice) {
                Ok(n) if n > 0 && off + n <= buf.len() => n,
                _ => break,
            };
            let Ok(dec) = zstd::Decoder::new(&slice[..frame_len]) else {
                return Ok(());
            };
            let mut reader = BufReader::new(dec.take(MAX_RAW));
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) => break,
                    Ok(_) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        if let Ok(sample) = serde_json::from_str::<QuoteSample>(trimmed) {
                            emit(sample);
                        }
                    }
                    Err(_) => break,
                }
            }
            off += frame_len;
        }
        buf.drain(..off);
        if eof {
            break;
        }
    }
    Ok(())
}

/// Reads quote samples for `quote_mint` in `[since_ms, until_ms]`.
/// Only visits existing hour directories in `thp2/quotes/` within `[h0, h1]`,
/// sorts by `(ts_ms, slot)` before truncating to `limit`, and reports `truncated`.
pub fn read_quotes(
    thp2_dir: &Path,
    quote_mint: &str,
    since_ms: i64,
    until_ms: i64,
    limit: usize,
) -> Result<QuotePage> {
    ensure!(since_ms >= 0, "since_ms must be >= 0");
    ensure!(since_ms <= until_ms, "since_ms must be <= until_ms");
    ensure!(
        (1..=MAX_QUOTE_LIMIT).contains(&limit),
        "limit must be between 1 and {MAX_QUOTE_LIMIT}"
    );
    let h0 = since_ms.div_euclid(HOUR_MS);
    let h1 = until_ms.div_euclid(HOUR_MS);
    let dir = thp2_dir.join(QUOTES_DIR);
    let rd = match fs::read_dir(&dir) {
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(QuotePage {
                items: Vec::new(),
                truncated: false,
            });
        }
        Err(e) => return Err(e.into()),
    };
    let mut hours = Vec::new();
    for entry in rd {
        let entry = entry?;
        let Some(h) = entry
            .file_name()
            .to_str()
            .and_then(|s| s.parse::<i64>().ok())
        else {
            continue;
        };
        if h >= h0 && h <= h1 {
            hours.push(h);
        }
    }
    hours.sort_unstable();

    let mut out = Vec::new();
    let mut truncated = false;
    for h in hours {
        let path = hour_path(thp2_dir, h);
        let mut hour_samples = Vec::new();
        read_hour_file(&path, |s| {
            if s.quote_mint == quote_mint && s.ts_ms >= since_ms && s.ts_ms <= until_ms {
                hour_samples.push(s);
            }
        })?;
        if hour_samples.is_empty() {
            continue;
        }
        hour_samples.sort_by_key(|s| (s.ts_ms, s.slot));
        if out.len() + hour_samples.len() > limit {
            let take = limit.saturating_sub(out.len());
            out.extend(hour_samples.into_iter().take(take));
            truncated = true;
            break;
        }
        out.extend(hour_samples);
    }
    out.sort_by_key(|s| (s.ts_ms, s.slot));
    Ok(QuotePage {
        items: out,
        truncated,
    })
}

/// Removes quote hour directories older than `retention_days`.
pub fn prune_old_hours(thp2_dir: &Path, now_ms: i64, retention_days: u64) -> Result<usize> {
    let dir = thp2_dir.join(QUOTES_DIR);
    let rd = match fs::read_dir(&dir) {
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e.into()),
    };
    let cutoff_hour = now_ms.div_euclid(HOUR_MS) - (retention_days as i64) * 24;
    let mut removed = 0usize;
    for entry in rd {
        let entry = entry?;
        let Some(hour) = entry
            .file_name()
            .to_str()
            .and_then(|s| s.parse::<i64>().ok())
        else {
            continue;
        };
        if hour < cutoff_hour {
            fs::remove_dir_all(entry.path())?;
            removed += 1;
        }
    }
    Ok(removed)
}

fn pos_f64(v: Option<&Value>) -> Option<f64> {
    let val = match v? {
        Value::Number(n) => n.as_f64()?,
        Value::String(s) => s.parse::<f64>().ok()?,
        _ => return None,
    };
    (val.is_finite() && val > 0.0).then_some(val)
}

/// Parses a DFlow `/quote-stream` JSON frame into `QuoteSample`s:
/// `{"u":473040881,"ts":1795458038,"updates":[{"sb":"...","sq":"...","b":...,"B":...,"a":...,"A":...}]}`
/// where `u` = slot, `ts` = unix seconds (`* 1000` ms), `sb` = `quote_mint`,
/// `sq` = `base_mint`, `b` = `bid`, `B` = `bid_size`, `a` = `ask`, `A` = `ask_size`.
/// Server error frames (`{"type":"bad_request",...}` or `"error"`) are logged explicitly.
pub fn parse_dflow_frame(text: &str, now_ms: i64) -> Vec<QuoteSample> {
    let Ok(v) = serde_json::from_str::<Value>(text) else {
        return Vec::new();
    };
    let Some(obj) = v.as_object() else {
        return Vec::new();
    };
    if matches!(
        obj.get("type").and_then(Value::as_str),
        Some("bad_request" | "error")
    ) || !matches!(
        obj.get("error"),
        None | Some(Value::Null | Value::Bool(false))
    ) {
        eprintln!("[thp2-quotes] dflow server error frame: {text}");
        return Vec::new();
    }
    let Some(updates) = obj.get("updates").and_then(Value::as_array) else {
        return Vec::new();
    };
    let slot = obj.get("u").and_then(Value::as_u64).unwrap_or(0);
    let ts_ms = obj
        .get("ts")
        .and_then(Value::as_i64)
        .filter(|&t| t > 0)
        .map(|t| {
            if t < 10_000_000_000 {
                t.saturating_mul(1000)
            } else {
                t
            }
        })
        .unwrap_or(now_ms);

    let mut out = Vec::with_capacity(updates.len());
    for item in updates {
        let Some(u) = item.as_object() else {
            continue;
        };
        let Some(quote_mint) = u
            .get("sb")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let base_mint = u
            .get("sq")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(SOL_MINT);
        let bid = pos_f64(u.get("b"));
        let bid_size = pos_f64(u.get("B"));
        let ask = pos_f64(u.get("a"));
        let ask_size = pos_f64(u.get("A"));
        if bid.is_none() && ask.is_none() {
            continue;
        }
        out.push(QuoteSample {
            ts_ms,
            slot,
            quote_mint: quote_mint.to_owned(),
            base_mint: base_mint.to_owned(),
            source: QuoteSource::DflowQuoteStream,
            bid,
            ask,
            bid_size,
            ask_size,
            bids: None,
            asks: None,
        });
    }
    out
}

/// Fetches batch prices from Jupiter `/price/v3` (up to 50 mints in 1 request)
/// and converts USD prices into SOL-denominated `QuoteSample`s using `SOL_MINT`.
pub fn parse_jupiter_price_v3(body: &str, now_ms: i64) -> Result<Vec<QuoteSample>> {
    let v: Value = serde_json::from_str(body)?;
    let map = v
        .get("data")
        .and_then(Value::as_object)
        .or_else(|| v.as_object())
        .context("unexpected jupiter price/v3 payload")?;

    let usd_of = |mint: &str| -> Option<f64> {
        let entry = map.get(mint)?.as_object()?;
        pos_f64(entry.get("usdPrice").or_else(|| entry.get("price")))
    };

    let sol_usd = usd_of(SOL_MINT).context("SOL_MINT missing from jupiter price/v3 response")?;
    let mut out = Vec::new();
    for (mint, _) in map {
        if mint == SOL_MINT {
            continue;
        }
        let Some(usd) = usd_of(mint) else {
            continue;
        };
        let price_sol = usd / sol_usd;
        if !price_sol.is_finite() || price_sol <= 0.0 {
            continue;
        }
        out.push(QuoteSample {
            ts_ms: now_ms,
            slot: 0,
            quote_mint: mint.clone(),
            base_mint: SOL_MINT.to_owned(),
            source: QuoteSource::JupiterPriceV3,
            bid: Some(price_sol),
            ask: Some(price_sol),
            bid_size: None,
            ask_size: None,
            bids: None,
            asks: None,
        });
    }
    Ok(out)
}

#[derive(Deserialize)]
struct RowPeek<'a> {
    #[serde(default)]
    pool: Option<&'a str>,
    #[serde(default, rename = "quoteMint")]
    quote_mint: Option<&'a str>,
}

/// Finds the first byte offset in `buf` that starts a valid complete zstd frame.
fn find_first_zstd_frame(buf: &[u8]) -> Option<usize> {
    let mut pos = 0usize;
    while pos + 4 <= buf.len() {
        if buf[pos..pos + 4] == ZSTD_MAGIC
            && let Ok(n) = zstd::zstd_safe::find_frame_compressed_size(&buf[pos..])
            && n > 0
            && pos + n <= buf.len()
        {
            return Some(pos);
        }
        pos += 1;
    }
    None
}

/// Scans the latest live journals (`live/*.jsonl.zst`) for non-SOL `quoteMint`s
/// on `pump` / `pump-amm` rows, starting from the last known `(inode, offset)`.
/// Uses bounded chunk reads (`MAX_FRAME`) and never re-reads from byte 0 unless
/// the inode changes or the file shrinks. On first sight of a large existing
/// file (`> MAX_FRAME`), only scans the trailing `MAX_FRAME` bytes so startup
/// stays non-blocking.
pub fn scan_live_journals(
    thp2_dir: &Path,
    offsets: &mut HashMap<PathBuf, (u64, u64)>,
    active: &mut ActiveQuoteMints,
    now_ms: i64,
) -> Result<bool> {
    let files = crate::serve::journal::journal_files(thp2_dir)?;
    let mut changed = false;
    let current_paths: HashSet<PathBuf> = files.iter().map(|(_, p)| p.clone()).collect();
    offsets.retain(|p, _| current_paths.contains(p));

    let mut remaining = MAX_FRAME;
    let mut line = String::new();

    // Only tail the 2 most recent journals (current open hour + previous).
    for (_, path) in files.iter().rev().take(2) {
        if remaining == 0 {
            break;
        }
        let mut file = match File::open(path) {
            Ok(f) => f,
            Err(_) => continue,
        };
        let meta = match file.metadata() {
            Ok(m) => m,
            Err(_) => continue,
        };
        let ino = meta.ino();
        let len = meta.len();

        let (start, align_magic) = match offsets.get(path).copied() {
            Some((old_ino, old_off)) if old_ino == ino && old_off <= len => (old_off, false),
            Some(_) => (0, false),
            None => {
                if len > MAX_FRAME as u64 {
                    (len - MAX_FRAME as u64, true)
                } else {
                    (0, false)
                }
            }
        };
        if len <= start {
            offsets.insert(path.clone(), (ino, start));
            continue;
        }

        file.seek(SeekFrom::Start(start))?;
        let mut buf = Vec::new();
        (&mut file).take(remaining as u64).read_to_end(&mut buf)?;
        remaining = remaining.saturating_sub(buf.len());

        let mut off = if align_magic {
            match find_first_zstd_frame(&buf) {
                Some(p) => p,
                None => {
                    // No complete frame in the tail window; advance to end of read.
                    offsets.insert(path.clone(), (ino, start + buf.len() as u64));
                    continue;
                }
            }
        } else {
            0usize
        };

        while off < buf.len() {
            let slice = &buf[off..];
            let frame_len = match zstd::zstd_safe::find_frame_compressed_size(slice) {
                Ok(n) if n > 0 && off + n <= buf.len() => n,
                _ => break,
            };
            if let Ok(dec) = zstd::Decoder::new(&slice[..frame_len]) {
                let mut reader = BufReader::new(dec.take(MAX_RAW));
                loop {
                    line.clear();
                    match reader.read_line(&mut line) {
                        Ok(0) => break,
                        Ok(_) => {
                            let Ok(peek) = serde_json::from_str::<RowPeek<'_>>(&line) else {
                                continue;
                            };
                            if !matches!(peek.pool, Some("pump" | "pump-amm")) {
                                continue;
                            }
                            if let Some(qm) = peek.quote_mint
                                && active.observe(qm, now_ms)
                            {
                                changed = true;
                            }
                        }
                        Err(_) => break,
                    }
                }
            }
            off += frame_len;
        }
        offsets.insert(path.clone(), (ino, start + off as u64));
    }
    if active.evict(now_ms) {
        changed = true;
    }
    Ok(changed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(ts_ms: i64, slot: u64, mint: &str, bid: f64, ask: f64) -> QuoteSample {
        QuoteSample {
            ts_ms,
            slot,
            quote_mint: mint.to_owned(),
            base_mint: SOL_MINT.to_owned(),
            source: QuoteSource::DflowQuoteStream,
            bid: Some(bid),
            ask: Some(ask),
            bid_size: Some(100.0),
            ask_size: Some(100.0),
            bids: None,
            asks: None,
        }
    }

    #[test]
    fn writer_and_reader_round_trip_and_survive_truncated_frame() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut w = QuoteWriter::new(dir.path().to_path_buf());
        let h0 = 490_000 * HOUR_MS;
        w.push(&sample(h0 + 1000, 10, "MINT_A", 0.01, 0.0101))?;
        w.push(&sample(h0 + 2000, 11, "MINT_B", 0.02, 0.0202))?;
        w.push(&sample(h0 + HOUR_MS + 500, 12, "MINT_A", 0.011, 0.0111))?;
        assert_eq!(w.flush()?, 2);
        assert_eq!(w.pending_count(), 0);

        // Append garbage simulating a crash mid-frame on hour 0.
        let p0 = hour_path(dir.path(), 490_000);
        let mut f = OpenOptions::new().append(true).open(&p0)?;
        f.write_all(&[0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x01])?;

        let got = read_quotes(dir.path(), "MINT_A", h0, h0 + HOUR_MS + 1000, 100)?;
        assert!(!got.truncated);
        assert_eq!(got.items.len(), 2);
        assert_eq!(got.items[0].ts_ms, h0 + 1000);
        assert_eq!(got.items[1].ts_ms, h0 + HOUR_MS + 500);
        Ok(())
    }

    #[test]
    fn writer_cuts_partial_frame_before_appending() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let h0 = 490_000 * HOUR_MS;
        let mut w = QuoteWriter::new(dir.path().to_path_buf());
        w.push(&sample(h0 + 1000, 10, "MINT_A", 0.01, 0.0101))?;
        w.flush()?;
        // Crash mid-frame, then a new run appends to the same hour.
        let p0 = hour_path(dir.path(), 490_000);
        let mut f = OpenOptions::new().append(true).open(&p0)?;
        f.write_all(&[0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x01])?;
        let mut w = QuoteWriter::new(dir.path().to_path_buf());
        w.push(&sample(h0 + 2000, 11, "MINT_A", 0.02, 0.0202))?;
        w.flush()?;
        let got = read_quotes(dir.path(), "MINT_A", h0, h0 + HOUR_MS, 100)?;
        assert_eq!(
            got.items.iter().map(|s| s.ts_ms).collect::<Vec<_>>(),
            [h0 + 1000, h0 + 2000]
        );
        Ok(())
    }

    #[test]
    fn read_quotes_huge_window_sorts_before_truncating_and_sets_truncated() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut w = QuoteWriter::new(dir.path().to_path_buf());
        let h0 = 490_000 * HOUR_MS;
        // Push intentionally out-of-order samples within the same hour and across hours.
        w.push(&sample(h0 + 3000, 30, "MINT_A", 0.03, 0.031))?;
        w.push(&sample(h0 + 1000, 10, "MINT_A", 0.01, 0.011))?;
        w.push(&sample(h0 + 2000, 25, "MINT_A", 0.025, 0.026))?;
        w.push(&sample(h0 + 2000, 20, "MINT_A", 0.02, 0.021))?;
        w.push(&sample(h0 + HOUR_MS + 100, 40, "MINT_A", 0.04, 0.041))?;
        w.flush()?;

        // 10-year window spanning h0 must not loop over missing hours.
        let ten_years_until = h0 + 10 * 365 * 24 * HOUR_MS;
        let page = read_quotes(dir.path(), "MINT_A", 0, ten_years_until, 3)?;
        assert!(page.truncated);
        assert_eq!(page.items.len(), 3);
        assert_eq!(
            page.items
                .iter()
                .map(|s| (s.ts_ms, s.slot))
                .collect::<Vec<_>>(),
            vec![(h0 + 1000, 10), (h0 + 2000, 20), (h0 + 2000, 25)]
        );

        // Exact limit matching total count -> truncated must be false.
        let full = read_quotes(dir.path(), "MINT_A", 0, ten_years_until, 5)?;
        assert!(!full.truncated);
        assert_eq!(full.items.len(), 5);
        Ok(())
    }

    #[test]
    fn downsampler_respects_interval_and_bps_threshold() {
        let mut d = Downsampler::new(1000, 15.0);
        assert!(d.accept(&sample(1000, 1, "M", 1.0, 1.0)));
        // 200ms later, 1 bps move -> dropped
        assert!(!d.accept(&sample(1200, 2, "M", 1.0001, 1.0001)));
        // 300ms later, 20 bps move -> accepted
        assert!(d.accept(&sample(1300, 3, "M", 1.0020, 1.0020)));
        // 1000ms later, 0 bps move -> accepted
        assert!(d.accept(&sample(2300, 4, "M", 1.0020, 1.0020)));
    }

    #[test]
    fn active_mints_ignores_sol_and_evicts_by_ttl() {
        let mut a = ActiveQuoteMints::new(2, 5000);
        assert!(!a.observe(SOL_MINT, 1000));
        assert!(a.observe("Q1", 1000));
        assert!(a.observe("Q2", 2000));
        assert!(a.observe("Q3", 3000));
        assert_eq!(a.len(), 2);
        assert_eq!(a.mints(), vec!["Q3", "Q2"]);
        assert!(a.evict(7500));
        assert_eq!(a.mints(), vec!["Q3"]);
    }

    #[test]
    fn parse_dflow_quote_stream_and_jupiter_payloads() -> Result<()> {
        // Real DFlow /quote-stream payload shape (u = slot, ts = seconds, updates[].{sb,sq,b,B,a,A}).
        let df = r#"{"u":473040881,"ts":1795458038,"updates":[{"sb":"EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v","sq":"So11111111111111111111111111111111111111112","b":0.00674,"B":1500.5,"a":0.00676,"A":1420.0},{"sb":"USD1ttGY1N17NEEHLmELoaybftRBUSErhqYiQzvEmuB","sq":"So11111111111111111111111111111111111111112","b":0.00673,"B":0,"a":-1,"A":10}]}"#;
        let samples = parse_dflow_frame(df, 0);
        assert_eq!(samples.len(), 2);
        assert_eq!(samples[0].source, QuoteSource::DflowQuoteStream);
        assert_eq!(samples[0].slot, 473_040_881);
        assert_eq!(samples[0].ts_ms, 1_795_458_038_000);
        assert_eq!(
            samples[0].quote_mint,
            "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
        );
        assert_eq!(samples[0].base_mint, SOL_MINT);
        assert_eq!(samples[0].bid, Some(0.00674));
        assert_eq!(samples[0].bid_size, Some(1500.5));
        assert_eq!(samples[0].ask, Some(0.00676));
        assert_eq!(samples[0].ask_size, Some(1420.0));
        // Second update has non-positive bid_size (0) and ask (-1), both filtered out.
        assert_eq!(samples[1].bid, Some(0.00673));
        assert_eq!(samples[1].bid_size, None);
        assert_eq!(samples[1].ask, None);
        assert_eq!(samples[1].ask_size, Some(10.0));

        // Server error frame returns empty vec without panicking.
        let err_frame = r#"{"type":"bad_request","message":"invalid base_mint"}"#;
        assert!(parse_dflow_frame(err_frame, 0).is_empty());

        // QuoteSample::mid rejects NaN / Inf / <= 0.
        let mut bad = sample(1, 1, "M", f64::NAN, f64::INFINITY);
        assert_eq!(bad.mid(), None);
        bad.bid = Some(0.5);
        assert_eq!(bad.mid(), Some(0.5));

        let jup = format!(
            r#"{{"{}":{{"usdPrice":200.0}},"USDC":{{"usdPrice":1.0}},"ZERO":{{"usdPrice":0.0}}}}"#,
            SOL_MINT
        );
        let js = parse_jupiter_price_v3(&jup, 9999)?;
        assert_eq!(js.len(), 1);
        assert_eq!(js[0].quote_mint, "USDC");
        assert!((js[0].bid.unwrap() - 0.005).abs() < 1e-12);
        Ok(())
    }

    #[test]
    fn scan_live_journals_incremental_and_inode_change() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let live_dir = dir.path().join("live");
        fs::create_dir_all(&live_dir)?;
        let journal = live_dir.join("2026-11-23T19.jsonl.zst");

        let append_frame = |path: &Path, lines: &[&str]| -> Result<()> {
            let mut raw = Vec::new();
            for l in lines {
                raw.extend_from_slice(l.as_bytes());
                raw.push(b'\n');
            }
            let frame = zstd::encode_all(raw.as_slice(), 1)?;
            let mut f = OpenOptions::new().create(true).append(true).open(path)?;
            f.write_all(&frame)?;
            f.flush()?;
            Ok(())
        };

        append_frame(
            &journal,
            &[
                r#"{"pool":"pump-amm","quoteMint":"QUOTE_1"}"#,
                r#"{"pool":"raydium","quoteMint":"IGNORED"}"#,
            ],
        )?;

        let mut offsets = HashMap::new();
        let mut active = ActiveQuoteMints::new(16, 60_000);
        assert!(scan_live_journals(
            dir.path(),
            &mut offsets,
            &mut active,
            1000
        )?);
        assert_eq!(active.mints(), vec!["QUOTE_1"]);
        let first_state = offsets[&journal];
        assert!(first_state.1 > 0);

        // Second scan with no new data -> no change, offset unchanged.
        assert!(!scan_live_journals(
            dir.path(),
            &mut offsets,
            &mut active,
            2000
        )?);
        assert_eq!(offsets[&journal], first_state);

        // Append a second zstd frame -> incremental scan discovers QUOTE_2.
        append_frame(&journal, &[r#"{"pool":"pump","quoteMint":"QUOTE_2"}"#])?;
        assert!(scan_live_journals(
            dir.path(),
            &mut offsets,
            &mut active,
            3000
        )?);
        let mints = active.mints();
        assert!(mints.contains(&"QUOTE_1".to_owned()));
        assert!(mints.contains(&"QUOTE_2".to_owned()));
        assert!(offsets[&journal].1 > first_state.1);

        // Replace journal with a brand new file (different inode, smaller or larger) -> resets to 0.
        let tmp = live_dir.join("replacement.tmp");
        append_frame(&tmp, &[r#"{"pool":"pump-amm","quoteMint":"QUOTE_3"}"#])?;
        fs::rename(&tmp, &journal)?;
        assert!(scan_live_journals(
            dir.path(),
            &mut offsets,
            &mut active,
            4000
        )?);
        assert!(active.mints().contains(&"QUOTE_3".to_owned()));
        assert_ne!(offsets[&journal].0, first_state.0);
        Ok(())
    }
}
