//! Bounded, volatile publication from the collector's existing live journals.
//! Startup and rewritten journals start at EOF. No replay or durable operation copy.
use super::{
    ops,
    query::{self, HOUR},
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

const MAX_EVENTS: usize = 10_000;
const MAX_EVENT_BYTES: usize = 32 << 20;
const MAX_TOTALS: usize = 100_000;
/// Pool events (`query::pool_event`) are kept apart from trades, far longer:
/// about 3 000 an hour (creations included), so several hours.
const MAX_POOL_EVENTS: usize = 20_000;
const MAX_POOL_EVENT_BYTES: usize = 32 << 20;
const MAX_FRAME: usize = 8 << 20;
const MAX_RAW: u64 = 64 << 20;

pub fn journal_files(thp2: &Path) -> Result<Vec<(String, PathBuf)>> {
    let mut files = Vec::new();
    for dir in [thp2.join("live/sealed"), thp2.join("live")] {
        let rd = match fs::read_dir(&dir) {
            Ok(v) => v,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        for entry in rd {
            let path = entry?.path();
            if let Some(name) = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_suffix(".jsonl.zst"))
            {
                files.push((name.to_owned(), path));
            }
        }
    }
    files.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));
    files.dedup_by(|a, b| a.0 == b.0);
    Ok(files)
}
fn complete_prefix(path: &Path) -> Result<u64> {
    let mut file = File::open(path)?;
    let mut buf = Vec::new();
    let mut position = 0;
    loop {
        let room = MAX_FRAME - buf.len();
        ensure!(room > 0, "journal frame exceeds read budget");
        let before = buf.len();
        (&mut file).take(room as u64).read_to_end(&mut buf)?;
        let eof = buf.len() - before < room;
        let mut off = 0;
        while off < buf.len() {
            let Ok(n) = zstd::zstd_safe::find_frame_compressed_size(&buf[off..]) else {
                break;
            };
            if n == 0 || off + n > buf.len() {
                break;
            }
            off += n;
        }
        position += off as u64;
        buf.drain(..off);
        if eof {
            return Ok(position);
        }
    }
}
#[derive(Default)]
struct Total {
    amount: i128,
    complete: bool,
    created: i64,
}
pub struct Stream {
    head: i64,
    items: VecDeque<(Value, usize, i64)>,
    bytes: usize,
    /// Pool events, numbered in the same `publishSeq` sequence as trades.
    pool: VecDeque<(Value, usize, i64)>,
    pool_bytes: usize,
    /// Every pool event after this sequence number is in `pool`.
    pool_dropped: i64,
    positions: HashMap<String, (u64, u64)>,
    totals: HashMap<(String, String), Total>,
    started: i64,
    pub heartbeat: i64,
    pub error: Option<String>,
    pub losses: u64,
    pub prices: super::price_signals::service::PriceService,
    last_source_gap: i64,
    /// Transaction ids of the newest hours, assigned in line order as the
    /// sealer and the open-hour index do (`crate::tx`).
    txs: std::collections::BTreeMap<i64, crate::tx::Assigner>,
}
impl Default for Stream {
    fn default() -> Self {
        Self::new(query::now_ms())
    }
}
impl Stream {
    pub fn new(now: i64) -> Self {
        Self {
            head: now * 1000,
            items: VecDeque::new(),
            bytes: 0,
            pool: VecDeque::new(),
            pool_bytes: 0,
            pool_dropped: now * 1000,
            positions: HashMap::new(),
            totals: HashMap::new(),
            started: now,
            heartbeat: 0,
            error: None,
            losses: 0,
            prices: super::price_signals::service::PriceService::new(now),
            last_source_gap: now,
            txs: std::collections::BTreeMap::new(),
        }
    }
    pub fn initialize(&mut self, dir: &Path) -> Result<()> {
        for (name, path) in journal_files(dir)? {
            let m = fs::metadata(&path)?;
            let position = if path.parent().is_some_and(|p| p.ends_with("sealed")) {
                m.len()
            } else {
                complete_prefix(&path)?
            };
            self.positions.insert(name, (m.ino(), position));
        }
        self.heartbeat = query::now_ms();
        Ok(())
    }
    fn invalidate_totals(&mut self) {
        for total in self.totals.values_mut() {
            total.complete = false;
        }
        self.losses += 1;
    }
    fn invalidate(&mut self) {
        self.invalidate_totals();
        self.prices.invalidate(query::now_ms(), "source_gap");
    }
    pub fn publish_row(&mut self, row: &Value, hour: i64, now: i64, max_lag: i64) -> Result<()> {
        let Some(line) = row["_liveLine"].as_u64() else {
            return Ok(());
        };
        // Every row with a line, published or not, as the open-hour index.
        let tx = self
            .txs
            .entry(hour)
            .or_default()
            .add(&crate::tx::TxKey::of(row));
        while self.txs.len() > 2 {
            self.txs.pop_first();
        }
        let Some(rx) = row["_receivedMs"].as_i64() else {
            return Ok(());
        };
        let Some(ts) = row["timestamp"].as_i64() else {
            self.invalidate_totals();
            self.prices.invalidate_row(row, now);
            return Ok(());
        };
        // Rows already on disk at startup, including catch-up/repair, never fire live signals.
        if rx < self.started {
            return Ok(());
        }
        let mint = row["mint"].as_str().unwrap_or("");
        let quote = row["quoteMint"].as_str().unwrap_or("");
        let key = (mint.to_owned(), quote.to_owned());
        if row["action"] == "create" && !mint.is_empty() && !quote.is_empty() {
            if self.totals.len() >= MAX_TOTALS {
                self.totals.clear();
                self.losses += 1;
            }
            self.totals.entry(key.clone()).or_insert(Total {
                amount: 0,
                complete: true,
                created: ts,
            });
        }
        let mut ops = Vec::new();
        let outcome = ops::row_ops(row, &mut ops);
        if outcome.skipped_ops > 0 {
            // The liquidity operations of a pool event (`add`, `remove`) are
            // not trades: they leave the volume totals complete.
            let liquidity = row["action"]
                .as_str()
                .and_then(funrun_proto::columns::market_flags::event_kind)
                .map_or(0, |_| {
                    row["breakdown"].as_array().map_or(0, |b| {
                        b.iter()
                            .filter(|o| matches!(o["action"].as_str(), Some("add" | "remove")))
                            .count() as u64
                    })
                });
            if outcome.skipped_ops > liquidity {
                self.invalidate_totals();
            }
            self.prices.invalidate_row(row, now);
        }
        for op in ops {
            let mut item = query::operation(&op, hour, line, "live");
            item["tx"] = crate::tx::op_json(&tx, line, Some(op.op_index as usize), None);
            let cumulative = if let Some(total) = self
                .totals
                .get_mut(&(op.mint.clone(), op.quote_mint.clone()))
            {
                total.amount = total
                    .amount
                    .checked_add(op.quote_raw as i128)
                    .context("live cumulative overflow")?;
                Some((total.amount, total.complete))
            } else {
                None
            };
            self.head = self
                .head
                .checked_add(1)
                .context("publication sequence overflow")?;
            self.prices.observe(&op, self.head, now, max_lag);
            item["publishSeq"] = self.head.into();
            item["cumulativeQuoteRawAfter"] = cumulative
                .map(|v| Value::String(v.0.to_string()))
                .unwrap_or(Value::Null);
            item["sinceCreationComplete"] = cumulative.is_some_and(|v| v.1).into();
            item["signalEligible"] = (rx <= now && now - rx <= max_lag).into();
            let bytes = serde_json::to_vec(&item)?.len();
            self.bytes += bytes;
            self.items.push_back((item, bytes, (hour + 3) * HOUR));
            while self.items.len() > MAX_EVENTS || self.bytes > MAX_EVENT_BYTES {
                self.bytes -= self.items.pop_front().unwrap().1;
            }
        }
        // After the trades of its line (`op` 65535 sorts last), like history columns.
        if let Some(mut item) = query::pool_event(row, hour, line, "live") {
            item["tx"] = crate::tx::op_json(&tx, line, None, None);
            self.head = self
                .head
                .checked_add(1)
                .context("publication sequence overflow")?;
            item["publishSeq"] = self.head.into();
            let bytes = serde_json::to_vec(&item)?.len();
            self.pool_bytes += bytes;
            self.pool.push_back((item, bytes, (hour + 3) * HOUR));
            while self.pool.len() > MAX_POOL_EVENTS || self.pool_bytes > MAX_POOL_EVENT_BYTES {
                let (old, bytes, _) = self.pool.pop_front().unwrap();
                self.pool_bytes -= bytes;
                self.pool_dropped = old["publishSeq"].as_i64().unwrap_or(self.pool_dropped);
            }
        }
        Ok(())
    }
    fn read_new(&mut self, dir: &Path, max_lag: i64) -> Result<()> {
        let mut remaining = MAX_FRAME;
        let files = journal_files(dir)?;
        self.positions
            .retain(|name, _| files.iter().any(|f| &f.0 == name));
        for (name, path) in files {
            let mut file = match File::open(&path) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            let m = file.metadata()?;
            let old = self.positions.get(&name).copied();
            if old.is_some_and(|(ino, pos)| ino != m.ino() || pos > m.len()) {
                self.invalidate();
                self.positions
                    .insert(name, (m.ino(), complete_prefix(&path)?));
                continue;
            }
            let pos = old.map_or(0, |v| v.1);
            if pos == m.len() || remaining == 0 {
                continue;
            }
            file.seek(SeekFrom::Start(pos))?;
            let mut buf = Vec::new();
            file.take(remaining as u64).read_to_end(&mut buf)?;
            remaining -= buf.len();
            let mut off = 0;
            while off < buf.len() {
                let Ok(n) = zstd::zstd_safe::find_frame_compressed_size(&buf[off..]) else {
                    ensure!(
                        buf.len() - off < MAX_FRAME,
                        "journal frame exceeds read budget"
                    );
                    break;
                };
                if n == 0 || off + n > buf.len() {
                    break;
                }
                let mut raw = Vec::new();
                zstd::stream::read::Decoder::new(&buf[off..off + n])?
                    .take(MAX_RAW + 1)
                    .read_to_end(&mut raw)?;
                ensure!(raw.len() as u64 <= MAX_RAW, "journal frame decode limit");
                // Parse a whole frame before publishing any row. A bad line must not partially replay.
                let rows: Vec<Value> = raw
                    .split(|b| *b == b'\n')
                    .filter(|l| !l.is_empty())
                    .map(serde_json::from_slice)
                    .collect::<Result<_, _>>()?;
                for row in &rows {
                    self.publish_row(row, crate::thp2::hour_id(&name)?, query::now_ms(), max_lag)?;
                }
                off += n;
                self.positions
                    .insert(name.clone(), (m.ino(), pos + off as u64));
            }
        }
        Ok(())
    }
    pub fn tick(&mut self, dir: &Path, max_lag: i64) -> Result<()> {
        if self.heartbeat > 0 && query::now_ms() - self.heartbeat > 30_000 {
            self.invalidate();
        }
        let result = (|| {
            self.read_new(dir, max_lag)?;
            let store = crate::thp2::Store::open(dir)?;
            let has: bool = store.db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='gaps')",
                [],
                |r| r.get(0),
            )?;
            if has {
                let to: Option<i64> = store.db.query_row(
                    "SELECT MAX(to_ms) FROM gaps WHERE to_ms>?1",
                    [self.started],
                    |r| r.get(0),
                )?;
                if let Some(to) = to {
                    if to > self.last_source_gap {
                        self.last_source_gap = to;
                        self.prices.invalidate(query::now_ms(), "source_gap");
                    }
                    for total in self.totals.values_mut() {
                        if total.created < to {
                            total.complete = false;
                        }
                    }
                }
            }
            // A stale collector can have an as-yet unrecorded disconnect.
            let rx = fs::read_to_string(dir.join("live/last_rx"))?
                .trim()
                .parse::<i64>()?;
            ensure!(
                query::now_ms().saturating_sub(rx) <= 30_000,
                "collector is stale"
            );
            Ok(())
        })();
        match &result {
            Ok(()) => {
                self.heartbeat = query::now_ms();
                self.error = None;
            }
            Err(e) => {
                self.invalidate();
                self.error = Some(format!("{e:#}"));
            }
        }
        result
    }
    /// Trades only: `page(.., None)`.
    pub fn events(&self, after: i64, limit: usize, now: i64) -> Value {
        self.page(after, limit, now, None)
    }

    /// One page of the publication. `filter`: `None`, trades only (the
    /// contract-2 shape, whose `publishSeq` skips pool events);
    /// `Some(Filter::Pool)`, pool events only; `Some(Filter::All)`, both.
    /// `scannedSeq`: every publication of the filter numbered in
    /// `(after, scannedSeq]` is in `items`, so a reader of a filtered page
    /// resumes there without a hole.
    pub fn page(&self, after: i64, limit: usize, now: i64, filter: Option<Filter>) -> Value {
        let seq = |v: &(Value, usize, i64)| v.0["publishSeq"].as_i64().unwrap();
        let trade_oldest = self.items.front().map_or(self.head + 1, seq);
        let pool_oldest = self.pool_dropped + 1;
        let oldest = match filter {
            None => trade_oldest,
            Some(Filter::Pool) => pool_oldest,
            Some(Filter::All) => trade_oldest.max(pool_oldest),
        };
        let trades = self.items.iter().filter(|_| filter != Some(Filter::Pool));
        let pool = self.pool.iter().filter(|_| filter.is_some());
        let mut trades = trades.filter(|v| seq(v) > after).peekable();
        let mut pool = pool.filter(|v| seq(v) > after).peekable();
        let mut items = Vec::new();
        while items.len() < limit {
            // Both rings are in sequence order: merge them.
            let next = match (trades.peek(), pool.peek()) {
                (Some(t), Some(p)) if seq(p) < seq(t) => pool.next(),
                (Some(_), _) => trades.next(),
                (None, _) => pool.next(),
            };
            let Some((v, _, signature_until)) = next else {
                break;
            };
            let mut v = v.clone();
            if now >= *signature_until {
                v["signature"] = Value::Null;
            }
            if v.get("type").is_none() {
                // Once coverage is lost, already buffered operations must not fire signals either.
                let key = (
                    v["mint"].as_str().unwrap_or("").to_owned(),
                    v["quote"]["mint"].as_str().unwrap_or("").to_owned(),
                );
                if !self.totals.get(&key).is_some_and(|t| t.complete) {
                    v["sinceCreationComplete"] = false.into();
                }
            }
            items.push(v);
        }
        let scanned = if items.len() == limit {
            items
                .last()
                .and_then(|v| v["publishSeq"].as_i64())
                .unwrap_or(after)
        } else {
            self.head
        };
        json!({"contract":2,"items":items,"headSeq":self.head,"oldestSeq":oldest,"scannedSeq":scanned,
            "gap":after<oldest-1,"streamLosses":self.losses,"durable":false})
    }
}

/// `type` of `/internal/v1/events`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Filter {
    /// `type=poolEvent`.
    Pool,
    /// `type=all`: trades and pool events.
    All,
}
