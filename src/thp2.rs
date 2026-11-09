//! Read-only access to the existing THP2 index and compressed blocks.
use crate::{history::*, packed2};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::Value;
use std::{
    collections::HashMap,
    fs::File,
    io::Read,
    os::unix::fs::{FileExt, MetadataExt},
    path::{Path, PathBuf},
};
const FRAME_LIMIT: u64 = 256 << 20;
/// Day index for market-wide reads (volume search); the primary key is per mint.
/// Kept out of `SCHEMA` and idempotent so every open path can apply it, which
/// also backfills the index on stores created before it existed.
pub const TOKEN_DAYS_DAY_INDEX: &str =
    "CREATE INDEX IF NOT EXISTS token_days_day ON token_days(day);";
pub const SCHEMA: &str = "PRAGMA journal_mode=DELETE; PRAGMA page_size=4096;
CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE hours(hour INTEGER PRIMARY KEY, name TEXT NOT NULL, rows INTEGER NOT NULL, blocks INTEGER NOT NULL, data_bytes INTEGER NOT NULL, sig_bytes INTEGER NOT NULL, receipt TEXT NOT NULL);
CREATE TABLE blocks(hour INTEGER NOT NULL, id INTEGER NOT NULL, offset INTEGER NOT NULL, length INTEGER NOT NULL, rows INTEGER NOT NULL, row_start INTEGER NOT NULL, PRIMARY KEY(hour,id)) WITHOUT ROWID;
CREATE TABLE keys(addr BLOB PRIMARY KEY, id INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE token_days(mint INTEGER NOT NULL, day INTEGER NOT NULL, blocks BLOB NOT NULL, curves BLOB NOT NULL, PRIMARY KEY(mint,day)) WITHOUT ROWID;
CREATE TABLE wallet_days(wallet INTEGER NOT NULL, day INTEGER NOT NULL, postings BLOB NOT NULL, PRIMARY KEY(wallet,day)) WITHOUT ROWID;";
/// A requested position past the rows of the block (`Store::block_rows`).
#[derive(Debug)]
pub struct RowOutOfBlock {
    pub position: u32,
    pub rows: u32,
}
impl std::fmt::Display for RowOutOfBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "row {} out of block ({} rows)", self.position, self.rows)
    }
}
impl std::error::Error for RowOutOfBlock {}
pub struct Store {
    dir: PathBuf,
    pub db: Connection,
    pub hours: HashMap<i64, String>,
    // signature bytes per row of each hour (0 = signatures dropped)
    pub widths: HashMap<i64, usize>,
    pub addrs: File,
    files: HashMap<i64, (File, Option<File>)>,
    cache: Option<((i64, u32), u32, Vec<Value>)>,
    pub blocks_read: u64,
    pub compressed_read: u64,
}
impl Store {
    pub fn directory(&self) -> &Path {
        &self.dir
    }

    pub fn hour_revision(&self, hour: i64) -> Result<String> {
        let raw:String=self.db.query_row("SELECT name||':'||rows||':'||blocks||':'||data_bytes||':'||receipt FROM hours WHERE hour=?1",[hour],|r|r.get(0))?;
        let file = std::fs::metadata(
            self.dir
                .join("hours")
                .join(self.hours.get(&hour).context("hour")?)
                .join("blocks.t2"),
        )?;
        Ok(format!(
            "{raw}:{}:{}:{}",
            file.ino(),
            file.mtime(),
            file.mtime_nsec()
        ))
    }
    pub fn address(&self, id: u32) -> Result<String> {
        let mut bytes = [0; 32];
        self.addrs.read_exact_at(&mut bytes, id as u64 * 32)?;
        Ok(bs58::encode(bytes).into_string())
    }
    pub fn open(dir: &Path) -> Result<Store> {
        Self::open_inner(dir, false)
    }

    /// A bounded API request holds this snapshot until the store is dropped.
    /// CLI audits use `open` so a full-dataset verification does not lock out the collector.
    pub fn snapshot(dir: &Path) -> Result<Store> {
        Self::open_inner(dir, true)
    }

    fn open_inner(dir: &Path, snapshot: bool) -> Result<Store> {
        ensure!(dir.join("report.json").exists(), "incomplete THP2 store");
        let db = Connection::open_with_flags(
            dir.join("index.sqlite"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        // API snapshots fail fast (503 storage_busy); the live writer and CLI
        // tools wait out another process's write instead of exiting.
        db.busy_timeout(std::time::Duration::from_secs(if snapshot {
            5
        } else {
            60
        }))?;
        let report: Value = serde_json::from_slice(&std::fs::read(dir.join("report.json"))?)?;
        ensure!(report["format"] == "THP2", "unsupported THP2 format");
        let version: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        ensure!(version == 0, "unsupported THP2 index version {version}");
        if snapshot {
            db.execute_batch("BEGIN")?;
        }
        let mut hours = HashMap::new();
        let mut widths = HashMap::new();
        let mut st = db.prepare("SELECT hour,name,rows,sig_bytes FROM hours")?;
        let mut q = st.query([])?;
        while let Some(r) = q.next()? {
            let (hour, name, rows, sig): (i64, String, u64, u64) =
                (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?);
            let w = if rows == 0 { 0 } else { sig / rows };
            ensure!(
                w <= SIG as u64 && w * rows == sig,
                "signature width of {name}"
            );
            hours.insert(hour, name);
            widths.insert(hour, w as usize);
        }
        drop(q);
        drop(st);
        let addrs = File::open(dir.join("addrs.bin"))?;
        Ok(Store {
            dir: dir.into(),
            db,
            hours,
            widths,
            addrs,
            files: HashMap::new(),
            cache: None,
            blocks_read: 0,
            compressed_read: 0,
        })
    }
    pub fn id(&self, addr: &str) -> Result<Option<u32>> {
        Ok(self
            .db
            .query_row(
                "SELECT id FROM keys WHERE addr=?1",
                [address_key(addr)],
                |r| r.get(0),
            )
            .optional()?)
    }
    /// Compressed frame of a block, decompressed: (rows, row_start, raw, compressed length).
    fn frame(&mut self, hour: i64, id: u32) -> Result<(u32, u32, Vec<u8>, u64)> {
        let (offset, length, rows, row_start): (u64, u64, u32, u32) = self.db.query_row(
            "SELECT offset,length,rows,row_start FROM blocks WHERE hour=?1 AND id=?2",
            params![hour, id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
        ensure!(length <= FRAME_LIMIT, "block length");
        if !self.files.contains_key(&hour) {
            self.files.clear();
            let h = self
                .dir
                .join("hours")
                .join(self.hours.get(&hour).context("hour")?);
            self.files.insert(
                hour,
                (
                    File::open(h.join("blocks.t2"))?,
                    match self.widths[&hour] {
                        0 => None,
                        _ => Some(File::open(h.join("sigs.bin"))?),
                    },
                ),
            );
        }
        let mut c = vec![0; length as usize];
        self.files[&hour].0.read_exact_at(&mut c, offset)?;
        let mut d = zstd::stream::read::Decoder::new(c.as_slice())?;
        d.window_log_max(27)?;
        let mut raw = Vec::new();
        (&mut d).take(FRAME_LIMIT + 1).read_to_end(&mut raw)?;
        ensure!(raw.len() as u64 <= FRAME_LIMIT, "block decode limit");
        Ok((rows, row_start, raw, length))
    }
    fn external(addrs: &File) -> impl Fn(u32) -> Result<String> + '_ {
        move |id| {
            let mut k = [0u8; 32];
            addrs.read_exact_at(&mut k, id as u64 * 32)?;
            Ok(bs58::encode(k).into_string())
        }
    }
    /// Expanded rows of one block (row_start of the block returned too).
    pub fn block(&mut self, hour: i64, id: u32) -> Result<(u32, &[Value])> {
        if self.cache.as_ref().map(|c| c.0) != Some((hour, id)) {
            let (rows, row_start, raw, length) = self.frame(hour, id)?;
            let w = self.widths[&hour];
            let mut s = vec![0; rows as usize * w];
            if let Some(sigs) = &self.files[&hour].1 {
                sigs.read_exact_at(&mut s, row_start as u64 * w as u64)?;
            }
            let decoded = packed2::decode_with(&raw, &Self::external(&self.addrs))?;
            ensure!(decoded.len() == rows as usize, "block rows");
            let v = decoded
                .into_iter()
                .enumerate()
                .map(|(k, r)| expand_stored(r, &s[k * w..(k + 1) * w]))
                .collect::<Result<Vec<_>>>()?;
            self.blocks_read += 1;
            self.compressed_read += length + s.len() as u64;
            self.cache = Some(((hour, id), row_start, v));
        }
        let c = self.cache.as_ref().unwrap();
        Ok((c.1, &c.2))
    }
    /// Expanded rows `positions` of one block, in that order (duplicates allowed),
    /// equal to `block(hour, id)?.1[p]`: one decompression, and values,
    /// dictionary words, signatures and expansion only for these rows. Served
    /// from the `block` cache when it holds this block; never fills it.
    pub fn block_rows(&mut self, hour: i64, id: u32, positions: &[u32]) -> Result<Vec<Value>> {
        if let Some(c) = self.cache.as_ref().filter(|c| c.0 == (hour, id)) {
            return positions
                .iter()
                .map(|&p| {
                    c.2.get(p as usize).cloned().ok_or_else(|| {
                        RowOutOfBlock {
                            position: p,
                            rows: c.2.len() as u32,
                        }
                        .into()
                    })
                })
                .collect();
        }
        let (rows, row_start, raw, length) = self.frame(hour, id)?;
        if let Some(&p) = positions.iter().find(|p| **p >= rows) {
            return Err(RowOutOfBlock { position: p, rows }.into());
        }
        ensure!(packed2::row_count(&raw)? == rows as usize, "block rows");
        let decoded = packed2::decode_rows(&raw, positions, &Self::external(&self.addrs))?;
        let w = self.widths[&hour];
        let mut s = vec![0; w];
        let v = decoded
            .into_iter()
            .zip(positions)
            .map(|(r, &p)| {
                if let Some(sigs) = &self.files[&hour].1 {
                    sigs.read_exact_at(&mut s, (row_start as u64 + p as u64) * w as u64)?;
                }
                expand_stored(r, &s)
            })
            .collect::<Result<Vec<_>>>()?;
        self.blocks_read += 1;
        self.compressed_read += length + (positions.len() * w) as u64;
        Ok(v)
    }
    pub fn days(
        &self,
        table: &str,
        key: &str,
        id: u32,
        col: &str,
        since_day: i64,
        until_day: i64,
    ) -> Result<Vec<(i64, Vec<u8>)>> {
        let mut st = self.db.prepare(&format!(
            "SELECT day,{col} FROM {table} WHERE {key}=?1 AND day>=?2 AND day<=?3 ORDER BY day"
        ))?;
        let v = st
            .query_map(params![id, since_day, until_day], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?
            .collect::<Result<_, _>>()?;
        Ok(v)
    }
}

pub fn parse_entries(blob: &[u8], width: usize) -> Result<Vec<Vec<u64>>> {
    let mut c = Cursor { data: blob };
    let mut v = Vec::new();
    while !c.data.is_empty() {
        let mut e = Vec::with_capacity(width);
        for _ in 0..width {
            e.push(c.uint()? as u64);
        }
        v.push(e);
    }
    Ok(v)
}
pub fn parse_postings(blob: &[u8]) -> Result<Vec<(u64, u32, u8)>> {
    let mut c = Cursor { data: blob };
    let mut v = Vec::new();
    while !c.data.is_empty() {
        let h = c.uint()? as u64;
        let b = c.uint()? as u32;
        v.push((h, b, c.take(1)?[0]));
    }
    Ok(v)
}

pub fn hour_id(name: &str) -> Result<i64> {
    // YYYY-MM-DD-HH -> hours since Unix epoch (days_from_civil).
    let p: Vec<i64> = name
        .split('-')
        .map(|x| x.parse())
        .collect::<Result<_, _>>()?;
    ensure!(p.len() == 4, "hour name {name}");
    let (y, m, d) = (if p[1] <= 2 { p[0] - 1 } else { p[0] }, p[1], p[2]);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Ok((era * 146097 + doe - 719468) * 24 + p[3])
}

pub fn hour_name(ms: i64) -> String {
    // Inverse of hour_id: civil_from_days.
    let h = ms.div_euclid(3_600_000);
    let z = h.div_euclid(24) + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}-{:02}", h.rem_euclid(24))
}
