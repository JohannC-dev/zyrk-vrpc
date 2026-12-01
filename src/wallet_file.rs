//! `hours/<h>/wallets.t2`: where each wallet traded in one sealed hour, and a
//! copy, sorted by wallet, of the rows of the wallets active in that hour.
//!
//! Entries: one per (wallet, stored row) where the wallet is the trader of a
//! buy or sell operation of the row (`wallet_trades::row_trades`, operations
//! that normalization rejects included). An entry gives the row's position
//! `(blk, pos)` in `blocks.t2`.
//! - Every wallet of the hour has its entries in the directory (postings):
//!   a reader decodes only these rows of their blocks.
//! - A wallet with at least [`ACTIVE_ROWS`] entries also has a copy of its rows,
//!   contiguous, reduced as in `blocks.t2` and trimmed to the fields the
//!   readers use ([`KEEP`]): a few frames instead of one row in each of
//!   hundreds of token blocks.
//!
//! Layout: `copy frames | directory chunks | frame table | chunk table |
//! revision | footer`.
//! - copy frame: zstd(packed2(rows)) of [`FRAME_ROWS`] consecutive copied entries;
//! - directory chunk: zstd of, for up to [`CHUNK_WALLETS`] wallets in id order:
//!   `wallet - first wallet`, `count << 1 | copied`, then the entries in
//!   provider line order (rows without line first): the line (`line + 1`, 0
//!   without line) and the block as zigzag differences with the previous
//!   entry's, then `pos`, then the timestamp code (0 without timestamp, else
//!   `zigzag(timestamp - hour start) + 1`) as a zigzag difference: a read
//!   skips the rows outside its window without decoding them. A page reads from its cursor and stops when full,
//!   and its rows sit in one or two copy frames;
//! - frame table: `offset u64, length u32` per frame;
//! - chunk table: `first wallet u32, first copied entry u64, offset u64, length u32`;
//! - revision: [`crate::thp2::content_revision`] of the hour the file was built
//!   from (32 bytes). A reader uses the file only when it equals the current one;
//! - footer ([`FOOTER`] bytes): frame rows u32, frames u32, chunks u32,
//!   version u32, wallets u64, entries u64, copied u64, frame table offset u64,
//!   magic `THW2`, zstd level u32 (to recompress only once; bit [`INLINE`]
//!   set when every copy frame stores its addresses inline).
//!
//! The file is written to a temporary name then renamed: a reader sees the old
//! file or the new one, never a partial one.
use crate::{
    history::{ELIDED, expand_stored},
    packed2,
    thp2::{Changed, HourFiles, Store},
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Map, Value};
use std::{
    cell::RefCell,
    collections::HashMap,
    fs::{self, File},
    io::{BufRead, BufReader, BufWriter, Write},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
};

pub const NAME: &str = "wallets.t2";
/// The file in place while `build_from_blocks` installs another (a hard link).
pub const PREVIOUS: &str = "wallets.prev.t2";
const MAGIC: &[u8; 4] = b"THW2";
/// 3: copies keep the pool state and fee fields (`with_market` reads). A
/// file of another version is stale: not read, rebuilt by `upgrade-hours`.
const VERSION: u32 = 3;

/// A wallet file of another [`VERSION`].
#[derive(Debug)]
pub struct OtherVersion(pub u32);
impl std::fmt::Display for OtherVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "wallet file version {} (current {VERSION})", self.0)
    }
}
impl std::error::Error for OtherVersion {}
pub const FRAME_ROWS: usize = 1024;
pub const CHUNK_WALLETS: usize = 512;
/// Directory bytes per chunk before compression, about (one wallet at least).
pub const CHUNK_BYTES: usize = 16 << 10;
/// Entries in the hour from which a wallet gets a copy of its rows.
pub const ACTIVE_ROWS: usize = 20;
/// zstd level of a new file (recompressed later, see [`recompress`]).
pub const LEVEL: i32 = 9;
/// Footer flag beside the level: copy frames hold no global dictionary id.
/// Files without it (older ones) are re-encoded by [`recompress`].
pub const INLINE: u32 = 1 << 8;
const FOOTER: usize = 56;
/// Copied rows held in memory at once while writing (JSON bytes).
const GROUP_ROWS: usize = 131_072;
const PART_LIMIT: usize = 64 << 20;

/// Row fields the readers use: `history_columns::row::ROW_SPEC_MARKET`
/// (`ROW_SPEC` and the pool state / fee fields of `with_market` reads),
/// which are also the fields of an HTTP item (`ops::row_ops`, `row_trades`).
/// Any field added here needs `upgrade-hours --force` on sealed hours.
pub const KEEP: [&str; 37] = [
    "mint",
    "pool",
    "poolId",
    "quoteMint",
    "timestamp",
    "block",
    "_archiveLine",
    "_liveLine",
    "_receivedMs",
    "decimals",
    "quoteDecimals",
    "action",
    "initialBuy",
    "txSigner",
    "quoteAmount",
    "tokenAmount",
    "priceSol",
    "priceUsd",
    "quotePriceUsd",
    "signature",
    "price",
    "quotePriceSol",
    "serviceMessage",
    "breakdown",
    "tokensInPool",
    "quoteInPool",
    "vTokensInBondingCurve",
    "vQuoteInBondingCurve",
    "virtualTokensInPool",
    "virtualQuoteInPool",
    "poolFeeRate",
    "solRouteFeeRate",
    "holderRewardsRate",
    "creatorFeeAddress",
    "cashbackEnabled",
    "mayhemMode",
    "priorityFee",
];
const KEEP_OP: [&str; 9] = [
    "action",
    "trader",
    "tokenAmount",
    "quoteAmount",
    "tokenChange",
    "quoteChange",
    crate::router_hops::RECIPIENT,
    crate::router_hops::SOURCE,
    ELIDED,
];

/// A reduced row restricted to [`KEEP`] (and, in `breakdown`, [`KEEP_OP`]).
pub fn trim(row: &Value) -> Value {
    let Some(o) = row.as_object() else {
        return row.clone();
    };
    let mut out = Map::new();
    for (k, v) in o {
        if !KEEP.contains(&k.as_str()) {
            continue;
        }
        let v = match (k.as_str(), v) {
            ("breakdown", Value::Array(a)) => Value::Array(
                a.iter()
                    .map(|op| match op.as_object() {
                        Some(m) => Value::Object(
                            m.iter()
                                .filter(|(k, _)| KEEP_OP.contains(&k.as_str()))
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect(),
                        ),
                        None => op.clone(),
                    })
                    .collect(),
            ),
            _ => v.clone(),
        };
        out.insert(k.clone(), v);
    }
    Value::Object(out)
}

/// Traders of the buy/sell operations of a provider row, each once, and the
/// signer of a `create` (the creations of a wallet): the wallets that get an
/// entry for this row.
pub fn traders(row: &Value) -> Vec<&str> {
    let mut v: Vec<&str> = Vec::new();
    if row.get("action").and_then(Value::as_str) == Some("create")
        && let Some(s) = row.get("txSigner").and_then(Value::as_str)
    {
        v.push(s);
    }
    for op in row
        .get("breakdown")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if !matches!(
            op.get("action").and_then(Value::as_str),
            Some("buy" | "sell")
        ) {
            continue;
        }
        if let Some(t) = op.get("trader").and_then(Value::as_str)
            && !v.contains(&t)
        {
            v.push(t);
        }
    }
    v
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Written {
    pub entries: u64,
    pub wallets: u64,
    pub copied_wallets: u64,
    pub copied: u64,
    pub frames: u64,
    pub frame_bytes: u64,
    pub directory_bytes: u64,
    pub bytes: u64,
}

/// Builds a wallet file from the rows of an hour, in any order, with bounded
/// memory: rows are spilled (zstd 1, JSON lines of the trimmed reduced row)
/// and read back by groups of copied rows.
pub struct Builder {
    spill_path: PathBuf,
    spill: Option<zstd::stream::write::Encoder<'static, BufWriter<File>>>,
    rows: u32,
    /// (wallet, provider line + 1 or 0, blk, pos, spilled row, timestamp
    /// code): sorted, the rows of a wallet in provider line order.
    entries: Vec<(u32, u64, u32, u32, u32, u64)>,
    /// Start of the hour (ms), for the timestamp offsets.
    hour_ms: i64,
}

impl Builder {
    /// A builder for stored hour `hour` (hours since the epoch).
    pub fn new(spill_path: &Path, hour: i64) -> Result<Builder> {
        let file = File::create(spill_path)
            .with_context(|| format!("wallet file spill {}", spill_path.display()))?;
        Ok(Builder {
            spill_path: spill_path.to_owned(),
            spill: Some(zstd::stream::write::Encoder::new(BufWriter::new(file), 1)?),
            rows: 0,
            entries: Vec::new(),
            hour_ms: hour * 3_600_000,
        })
    }

    /// One stored row: `row` as the provider sent it (or expanded from its
    /// block), `reduced` as stored in block `blk` at `pos`.
    pub fn add(
        &mut self,
        blk: u32,
        pos: u32,
        row: &Value,
        reduced: &Value,
        wallet_id: &mut dyn FnMut(&str) -> Result<u32>,
    ) -> Result<()> {
        let traders = traders(row);
        if traders.is_empty() {
            return Ok(());
        }
        let n = self.rows;
        let line = crate::serve::query::provider_line(row).map_or(0, |l| l + 1);
        let ts = row
            .get("timestamp")
            .and_then(Value::as_i64)
            .map_or(0, |t| zigzag((t - self.hour_ms) as i128) as u64 + 1);
        for t in traders {
            self.entries.push((wallet_id(t)?, line, blk, pos, n, ts));
        }
        let w = self.spill.as_mut().context("builder finished")?;
        serde_json::to_writer(&mut *w, &trim(reduced))?;
        w.write_all(b"\n")?;
        self.rows += 1;
        Ok(())
    }

    /// Writes the file at `path` (through `path.tmp`, then a rename), tagged
    /// with `revision`. Addresses are stored inline in the copy frames.
    pub fn finish(mut self, path: &Path, revision: &[u8; 32], level: i32) -> Result<Written> {
        self.spill
            .take()
            .context("builder finished")?
            .finish()?
            .into_inner()?
            .sync_all()?;
        let mut entries = std::mem::take(&mut self.entries);
        entries.sort_unstable();
        // Entries of each wallet: [start, end) in `entries`.
        let mut wallets: Vec<(u32, usize, usize)> = Vec::new();
        for (i, e) in entries.iter().enumerate() {
            match wallets.last_mut() {
                Some(w) if w.0 == e.0 => w.2 = i + 1,
                _ => wallets.push((e.0, i, i + 1)),
            }
        }
        for w in entries.windows(2) {
            ensure!(
                (w[0].0, w[0].2, w[0].3) != (w[1].0, w[1].2, w[1].3),
                "a row listed twice for a wallet"
            );
        }
        let active = |w: &(u32, usize, usize)| w.2 - w.1 >= ACTIVE_ROWS;
        // Copied entries, in file order: the spilled row of each.
        let copy: Vec<u32> = wallets
            .iter()
            .filter(|w| active(w))
            .flat_map(|w| entries[w.1..w.2].iter().map(|e| e.4))
            .collect();
        let tmp = path.with_extension("t2.tmp");
        let mut out = BufWriter::new(File::create(&tmp)?);
        let mut written = Written {
            entries: entries.len() as u64,
            wallets: wallets.len() as u64,
            copied_wallets: wallets.iter().filter(|w| active(w)).count() as u64,
            copied: copy.len() as u64,
            ..Default::default()
        };
        let mut zc = zstd::bulk::Compressor::new(level)?;
        let mut offset = 0u64;
        let mut frames: Vec<(u64, u32)> = Vec::new();
        let mut pending: Vec<Vec<u8>> = Vec::new();
        let mut emit = |rows: &[Vec<u8>], out: &mut BufWriter<File>| -> Result<()> {
            let values = rows
                .iter()
                .map(|r| Ok(serde_json::from_slice::<Value>(r)?))
                .collect::<Result<Vec<_>>>()?;
            let c = zc.compress(&packed2::encode(&values)?)?;
            out.write_all(&c)?;
            frames.push((offset, c.len() as u32));
            offset += c.len() as u64;
            Ok(())
        };
        for group in copy.chunks(GROUP_ROWS) {
            // Slots of the group by spilled row; one pass over the spill fills them.
            let mut want: Vec<(u32, usize)> =
                group.iter().enumerate().map(|(i, &r)| (r, i)).collect();
            want.sort_unstable();
            let mut slots: Vec<Option<Vec<u8>>> = vec![None; group.len()];
            let mut lines = BufReader::new(zstd::stream::read::Decoder::new(File::open(
                &self.spill_path,
            )?)?)
            .split(b'\n');
            let mut at = 0u32;
            let mut line = Vec::new();
            for &(row, slot) in &want {
                while at <= row {
                    line = lines.next().context("wallet file spill too short")??;
                    at += 1;
                }
                slots[slot] = Some(line.clone());
            }
            for s in slots {
                pending.push(s.context("unfilled copy slot")?);
                if pending.len() == FRAME_ROWS {
                    emit(&pending, &mut out)?;
                    pending.clear();
                }
            }
        }
        if !pending.is_empty() {
            emit(&pending, &mut out)?;
        }
        written.frames = frames.len() as u64;
        written.frame_bytes = offset;
        // Directory, by chunks of at most CHUNK_WALLETS wallets or about
        // CHUNK_BYTES: a lookup decompresses one small chunk.
        let mut chunks: Vec<(u32, u64, u64, u32)> = Vec::new();
        let mut copied = 0u64;
        let mut i = 0;
        while i < wallets.len() {
            let (first, first_copy) = (wallets[i].0, copied);
            let mut buf = Vec::new();
            let mut k = 0;
            while i < wallets.len() && k < CHUNK_WALLETS && (k == 0 || buf.len() < CHUNK_BYTES) {
                let w = &wallets[i];
                let n = (w.2 - w.1) as u64;
                let is_copied = active(w);
                packed2::uint(&mut buf, (w.0 - first) as u128);
                packed2::uint(&mut buf, (n << 1 | u64::from(is_copied)) as u128);
                let (mut prev, mut prev_line, mut prev_ts) = (0i128, 0i128, 0i128);
                for e in &entries[w.1..w.2] {
                    packed2::uint(&mut buf, zigzag(e.1 as i128 - prev_line));
                    packed2::uint(&mut buf, zigzag(e.2 as i128 - prev));
                    packed2::uint(&mut buf, e.3 as u128);
                    packed2::uint(&mut buf, zigzag(e.5 as i128 - prev_ts));
                    prev = e.2 as i128;
                    prev_line = e.1 as i128;
                    prev_ts = e.5 as i128;
                }
                if is_copied {
                    copied += n;
                }
                i += 1;
                k += 1;
            }
            let c = zc.compress(&buf)?;
            out.write_all(&c)?;
            chunks.push((first, first_copy, offset, c.len() as u32));
            offset += c.len() as u64;
            written.directory_bytes += c.len() as u64;
        }
        write_tail(
            &mut out,
            offset,
            &frames,
            &chunks,
            revision,
            &written,
            level.max(0) as u32 | INLINE,
        )?;
        let f = out.into_inner()?;
        f.sync_all()?;
        written.bytes = f.metadata()?.len();
        drop(f);
        crate::thp2::rename_durable(&tmp, path)?;
        fs::remove_file(&self.spill_path).ok();
        Ok(written)
    }
}

impl Drop for Builder {
    fn drop(&mut self) {
        self.spill.take();
        fs::remove_file(&self.spill_path).ok();
    }
}

fn write_tail(
    out: &mut impl Write,
    table: u64,
    frames: &[(u64, u32)],
    chunks: &[(u32, u64, u64, u32)],
    revision: &[u8; 32],
    w: &Written,
    // zstd level, with [`INLINE`] when set.
    footer_level: u32,
) -> Result<()> {
    for (o, l) in frames {
        out.write_all(&o.to_le_bytes())?;
        out.write_all(&l.to_le_bytes())?;
    }
    for (fw, fc, o, l) in chunks {
        out.write_all(&fw.to_le_bytes())?;
        out.write_all(&fc.to_le_bytes())?;
        out.write_all(&o.to_le_bytes())?;
        out.write_all(&l.to_le_bytes())?;
    }
    out.write_all(revision)?;
    out.write_all(&(FRAME_ROWS as u32).to_le_bytes())?;
    out.write_all(&(frames.len() as u32).to_le_bytes())?;
    out.write_all(&(chunks.len() as u32).to_le_bytes())?;
    out.write_all(&VERSION.to_le_bytes())?;
    out.write_all(&w.wallets.to_le_bytes())?;
    out.write_all(&w.entries.to_le_bytes())?;
    out.write_all(&w.copied.to_le_bytes())?;
    out.write_all(&table.to_le_bytes())?;
    out.write_all(MAGIC)?;
    out.write_all(&footer_level.to_le_bytes())?;
    Ok(())
}

/// The entries of one wallet in an hour.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Postings {
    /// `(blk, pos)` of each row in `blocks.t2`, in provider line order
    /// (rows without line first).
    pub entries: Vec<(u32, u32)>,
    /// Provider line of each entry's row (`None` for a row without one).
    pub lines: Vec<Option<u64>>,
    /// `timestamp - hour start` (ms) of each entry's row, `None` without one.
    pub ts: Vec<Option<i64>>,
    /// Index of the first copied entry when the wallet has a copy: entry `i`
    /// is row `(copy + i) % FRAME_ROWS` of frame `(copy + i) / FRAME_ROWS`.
    pub copy: Option<u64>,
}

impl Postings {
    /// Whether entry `i` can matter to a read of `[since, until)` in `hour`:
    /// a row without timestamp always does (a rejected operation of it is
    /// counted), another one when its timestamp is in the window.
    pub fn in_window(&self, i: usize, hour: i64, since: i64, until: i64) -> bool {
        self.ts[i].is_none_or(|o| (since..until).contains(&(hour * 3_600_000 + o)))
    }

    /// Frame and position in the frame of entry `i` (copied wallets only).
    pub fn copied(&self, i: usize) -> Option<(u32, u32)> {
        let e = self.copy? + i as u64;
        Some((
            (e / FRAME_ROWS as u64) as u32,
            (e % FRAME_ROWS as u64) as u32,
        ))
    }
}

/// Called by `WalletFile::walk` for each wallet of a chunk, with a closure
/// that parses its postings; returns whether to stop.
type Visit<'a> = dyn FnMut(u32, &mut dyn FnMut() -> Result<Postings>) -> Result<bool> + 'a;

pub struct WalletFile {
    file: File,
    frames: Vec<(u64, u32)>,
    chunks: Vec<(u32, u64, u64, u32)>,
    revision: [u8; 32],
    pub wallets: u64,
    pub entries: u64,
    pub copied: u64,
    /// zstd level the file was written with.
    pub level: i32,
    /// Copy frames hold their addresses inline (no global dictionary id).
    pub inline: bool,
}

/// Bytes read from the end of a wallet file at open (footer and tables).
const TAIL: u64 = 64 << 10;

impl WalletFile {
    /// Opens a wallet file. A missing file is an `std::io::Error` of kind
    /// `NotFound` in the chain (see [`not_found`]).
    pub fn open(path: &Path) -> Result<WalletFile> {
        Self::from_file(File::open(path)?)
    }

    pub fn from_file(file: File) -> Result<WalletFile> {
        Self::from_file_with(file, |f, b, o| Ok(crate::pread::read_exact_at(f, b, o)?))
    }

    /// Opens a wallet file from what the page cache holds of its tail (footer
    /// and tables), without waiting on the disk: `None` when they are not all
    /// cached (or the file is unreadable). For readahead.
    fn from_cache(file: File) -> Option<WalletFile> {
        Self::from_file_with(file, |f, b, o| {
            ensure!(crate::pread::read_cached(f, b, o) == b.len(), "not cached");
            Ok(())
        })
        .ok()
    }

    fn from_file_with(
        file: File,
        read_at: impl Fn(&File, &mut [u8], u64) -> Result<()>,
    ) -> Result<WalletFile> {
        let len = file.metadata()?.len();
        ensure!(len >= (FOOTER + 32) as u64, "wallet file too short");
        // Footer and tables in one pread from the end when they fit `TAIL`
        // (a cold open waits on the disk once, not twice).
        let tail_len = len.min(TAIL);
        let mut tail = vec![0u8; tail_len as usize];
        read_at(&file, &mut tail, len - tail_len)?;
        let f: [u8; FOOTER] = tail[tail.len() - FOOTER..].try_into().unwrap();
        ensure!(&f[48..52] == MAGIC, "not a wallet file");
        let u32_at = |i: usize| u32::from_le_bytes(f[i..i + 4].try_into().unwrap());
        let u64_at = |i: usize| u64::from_le_bytes(f[i..i + 8].try_into().unwrap());
        if u32_at(12) != VERSION {
            return Err(OtherVersion(u32_at(12)).into());
        }
        ensure!(
            u32_at(0) as usize == FRAME_ROWS,
            "unsupported wallet file version"
        );
        let (nf, nc, table) = (u32_at(4) as usize, u32_at(8) as usize, u64_at(40));
        let size = nf * 12 + nc * 24 + 32;
        ensure!(
            table.checked_add((size + FOOTER) as u64) == Some(len),
            "wallet file tables"
        );
        let t = if table >= len - tail_len {
            let at = (table - (len - tail_len)) as usize;
            tail[at..at + size].to_vec()
        } else {
            let mut t = vec![0u8; size];
            read_at(&file, &mut t, table)?;
            t
        };
        let rd32 = |b: &[u8]| u32::from_le_bytes(b[..4].try_into().unwrap());
        let rd64 = |b: &[u8]| u64::from_le_bytes(b[..8].try_into().unwrap());
        let frames: Vec<(u64, u32)> = (0..nf)
            .map(|i| (rd64(&t[i * 12..]), rd32(&t[i * 12 + 8..])))
            .collect();
        let c = &t[nf * 12..];
        let chunks: Vec<(u32, u64, u64, u32)> = (0..nc)
            .map(|i| {
                let b = &c[i * 24..];
                (rd32(b), rd64(&b[4..]), rd64(&b[12..]), rd32(&b[20..]))
            })
            .collect();
        let inside = |o: u64, l: u32| o.saturating_add(l as u64) <= table;
        ensure!(
            frames.iter().all(|f| inside(f.0, f.1)) && chunks.iter().all(|c| inside(c.2, c.3)),
            "wallet file offsets"
        );
        // Counters bounded by what the file can hold: a chunk decompresses to
        // PART_LIMIT bytes at most, an entry takes 4 bytes at least.
        let (wallets, entries, copied) = (u64_at(16), u64_at(24), u64_at(32));
        let max_entries = nc as u64 * (PART_LIMIT as u64 / 4);
        ensure!(
            entries <= max_entries
                && wallets <= entries
                && copied <= entries
                && copied <= nf as u64 * FRAME_ROWS as u64
                && chunks
                    .windows(2)
                    .all(|w| w[0].0 < w[1].0 && w[0].1 <= w[1].1)
                && chunks.iter().all(|c| c.1 <= copied),
            "wallet file counters"
        );
        Ok(WalletFile {
            file,
            frames,
            chunks,
            revision: t[size - 32..].try_into().unwrap(),
            wallets,
            entries,
            copied,
            level: (u32_at(52) & (INLINE - 1)) as i32,
            inline: u32_at(52) & INLINE != 0,
        })
    }

    pub fn revision(&self) -> &[u8; 32] {
        &self.revision
    }

    /// Readahead of what a [`WalletFile::lookup`] of `wallet` in the file at
    /// `path` waits on: its tail (footer and tables), and its directory
    /// chunk once the tail is in the page cache (found from the cached
    /// tail). Only `posix_fadvise(WILLNEED)` and cache-only reads: nothing is
    /// waited for or decoded. `chunk`: look for the chunk too. Returns
    /// whether the chunk was looked for, and the bytes hinted (one
    /// [`crate::pread::HINT_STEP`] at most).
    pub fn will_need_lookup(path: &Path, wallet: u32, chunk: bool) -> (bool, u64) {
        let Ok(file) = File::open(path) else {
            return (false, 0);
        };
        let Ok(len) = file.metadata().map(|m| m.len()) else {
            return (false, 0);
        };
        if chunk
            && let Ok(dup) = file.try_clone()
            && let Some(wf) = Self::from_cache(dup)
        {
            let k = wf.chunks.partition_point(|c| c.0 <= wallet);
            let sent = match k.checked_sub(1).and_then(|k| wf.chunks.get(k)) {
                Some(&(_, _, off, l)) => crate::pread::will_need_step(&wf.file, off, l as u64),
                None => 0,
            };
            return (true, sent);
        }
        let tail = len.min(TAIL);
        (false, crate::pread::will_need_step(&file, len - tail, tail))
    }

    pub fn frame_count(&self) -> usize {
        self.frames.len()
    }

    fn chunk(&self, k: usize) -> Result<Vec<u8>> {
        let (_, _, off, len) = self.chunks[k];
        let mut c = vec![0u8; len as usize];
        crate::pread::read_exact_at(&self.file, &mut c, off)?;
        crate::thp2::decompress_within(&c, PART_LIMIT as u64)
    }

    /// Parses chunk `k`, calling `each(wallet, postings)` until it returns true.
    fn walk(&self, k: usize, each: &mut Visit) -> Result<()> {
        let (first, first_copy, ..) = self.chunks[k];
        let d = self.chunk(k)?;
        let mut r = Cursor(&d);
        let mut copy = first_copy;
        while !r.0.is_empty() {
            let wallet = first
                .checked_add(u32::try_from(r.uint()?)?)
                .context("wallet id")?;
            let head = r.uint()?;
            let (n, copied) = (head >> 1, head & 1 == 1);
            // Each entry takes four varints, a byte each at least: a count
            // larger than the chunk's bytes is corruption, not an allocation.
            ensure!(
                n > 0 && n <= self.entries && n <= (r.0.len() / 4) as u64,
                "wallet file entry count"
            );
            ensure!(
                !copied || copy.checked_add(n).is_some_and(|e| e <= self.copied),
                "wallet file copy count"
            );
            let start = r.0;
            let mut parsed = None;
            let mut read = || -> Result<Postings> {
                let mut c = Cursor(start);
                let mut entries = Vec::with_capacity(n as usize);
                let mut lines = Vec::with_capacity(n as usize);
                let mut ts = Vec::with_capacity(n as usize);
                let mut t = 0i128;
                let (mut blk, mut line) = (0i128, 0i128);
                for _ in 0..n {
                    line += unzigzag(c.uint()?);
                    blk += unzigzag(c.uint()?);
                    ensure!((0..=u64::MAX as i128).contains(&line), "line");
                    let pos = u32::try_from(c.uint()?)?;
                    t += unzigzag(c.uint()?);
                    ensure!(t >= 0, "timestamp");
                    ts.push(match t {
                        0 => None,
                        t => Some(i64::try_from(unzigzag(u64::try_from(t - 1)?))?),
                    });
                    entries.push((u32::try_from(blk).context("block id")?, pos));
                    lines.push((line as u64).checked_sub(1));
                }
                parsed = Some(c.0.len());
                Ok(Postings {
                    entries,
                    lines,
                    ts,
                    copy: copied.then_some(copy),
                })
            };
            if each(wallet, &mut read)? {
                return Ok(());
            }
            match parsed {
                Some(rest) => r.0 = &start[start.len() - rest..],
                None => {
                    for _ in 0..4 * n {
                        r.uint()?;
                    }
                }
            }
            if copied {
                copy += n;
            }
        }
        Ok(())
    }

    /// The entries of `wallet`, `None` when it did not trade in the hour.
    pub fn lookup(&self, wallet: u32) -> Result<Option<Postings>> {
        let k = self.chunks.partition_point(|c| c.0 <= wallet);
        if k == 0 {
            return Ok(None);
        }
        let mut found = None;
        self.walk(k - 1, &mut |w, read| {
            if w == wallet {
                found = Some(read()?);
                return Ok(true);
            }
            Ok(w > wallet)
        })?;
        Ok(found)
    }

    /// Every wallet with its entries, in id order.
    pub fn all(&self) -> Result<Vec<(u32, Postings)>> {
        let mut v = Vec::new();
        for k in 0..self.chunks.len() {
            v.extend(self.chunk_postings(k)?);
        }
        Ok(v)
    }

    /// Every wallet of the hour, in id order: its directory chunks only
    /// (postings skipped, no copy frame read). For `wallet_day_index`.
    pub fn wallet_ids(&self) -> Result<Vec<u32>> {
        let mut v = Vec::with_capacity(self.wallets.min(1 << 24) as usize);
        for k in 0..self.chunks.len() {
            self.walk(k, &mut |w, _| {
                v.push(w);
                Ok(false)
            })?;
        }
        ensure!(
            v.windows(2).all(|w| w[0] < w[1]) && v.len() as u64 == self.wallets,
            "wallet file directory order"
        );
        Ok(v)
    }

    /// The wallets of directory chunk `k` with their entries, in id order.
    fn chunk_postings(&self, k: usize) -> Result<Vec<(u32, Postings)>> {
        let mut v = Vec::new();
        self.walk(k, &mut |w, read| {
            v.push((w, read()?));
            Ok(false)
        })?;
        Ok(v)
    }

    /// Copy frames `ids`, decompressed, read overlapped
    /// ([`crate::pread::read_ranges`]).
    pub fn frames(&self, ids: &[u32]) -> Result<Vec<Vec<u8>>> {
        let ranges = ids
            .iter()
            .map(|&i| {
                let (off, len) = *self.frames.get(i as usize).context("frame index")?;
                Ok((off, len as u64))
            })
            .collect::<Result<Vec<_>>>()?;
        crate::pread::read_ranges(&self.file, &ranges)?
            .iter()
            .map(|c| crate::thp2::decompress_within(c, PART_LIMIT as u64))
            .collect()
    }

    /// Copy frame `i`, decompressed (packed2).
    pub fn frame(&self, i: u32) -> Result<Vec<u8>> {
        let (off, len) = *self.frames.get(i as usize).context("frame index")?;
        let mut c = vec![0u8; len as usize];
        self.file.read_exact_at(&mut c, off)?;
        crate::thp2::decompress_within(&c, PART_LIMIT as u64)
    }
}

/// True when `e` is a missing file.
/// The file is missing, or of another [`VERSION`] (stale, never read).
pub fn not_found(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<std::io::Error>()
            .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound)
            || c.is::<OtherVersion>()
    })
}

/// Rewrites a wallet file with every frame and chunk recompressed at `level`
/// (same content, same revision) into `out`, through a temporary file and a
/// durable rename; `path` is not touched (the caller installs `out` when the
/// hour still has that revision). Copy frames are re-encoded with their
/// addresses inline (`external` resolves the global ids of older files).
/// Returns (old size, new size).
pub fn recompress(
    path: &Path,
    out_path: &Path,
    level: i32,
    external: &dyn Fn(u32) -> Result<String>,
) -> Result<(u64, u64)> {
    rewrite(path, out_path, level, external, &mut |_| None)
}

/// A copy of a wallet file in the older encoding: copy frames name the
/// addresses `ids` maps by global id (tests of the migration only).
#[doc(hidden)]
pub fn legacy_copy(
    path: &Path,
    out_path: &Path,
    ids: &mut dyn FnMut(&[u8; 32]) -> Option<u32>,
    external: &dyn Fn(u32) -> Result<String>,
) -> Result<(u64, u64)> {
    let level = WalletFile::open(path)?.level;
    rewrite(path, out_path, level, external, ids)
}

fn rewrite(
    path: &Path,
    out_path: &Path,
    level: i32,
    external: &dyn Fn(u32) -> Result<String>,
    ids: &mut dyn FnMut(&[u8; 32]) -> Option<u32>,
) -> Result<(u64, u64)> {
    let mut inline = true;
    let wf = WalletFile::open(path)?;
    let old = wf.file.metadata()?.len();
    let tmp = out_path.with_extension("t2.tmp");
    let mut out = BufWriter::new(File::create(&tmp)?);
    let mut zc = zstd::bulk::Compressor::new(level)?;
    let mut offset = 0u64;
    let mut frames = Vec::with_capacity(wf.frames.len());
    let mut written = Written {
        wallets: wf.wallets,
        entries: wf.entries,
        copied: wf.copied,
        ..Default::default()
    };
    // One frame at a time: an hour holds about a million copied rows, and
    // all of them decoded at once took gigabytes.
    for i in 0..wf.frames.len() {
        let values = packed2::decode_with(&wf.frame(i as u32)?, external)?;
        let mut uses_ids = false;
        let frame = packed2::encode_with(&values, &mut |k| {
            let id = ids(k);
            uses_ids |= id.is_some();
            id
        })?;
        drop(values);
        inline &= !uses_ids;
        let c = zc.compress(&frame)?;
        out.write_all(&c)?;
        frames.push((offset, c.len() as u32));
        offset += c.len() as u64;
    }
    let mut chunks = Vec::with_capacity(wf.chunks.len());
    for k in 0..wf.chunks.len() {
        let c = zc.compress(&wf.chunk(k)?)?;
        out.write_all(&c)?;
        let (first, first_copy, ..) = wf.chunks[k];
        chunks.push((first, first_copy, offset, c.len() as u32));
        offset += c.len() as u64;
    }
    written.frames = frames.len() as u64;
    write_tail(
        &mut out,
        offset,
        &frames,
        &chunks,
        &wf.revision,
        &written,
        level.max(0) as u32 | if inline { INLINE } else { 0 },
    )?;
    let f = out.into_inner()?;
    f.sync_all()?;
    let new = f.metadata()?.len();
    drop(f);
    // Same content: check it before replacing the file, chunk by chunk and
    // frame by frame (each old frame decoded again) to keep memory bounded.
    let back = WalletFile::open(&tmp)?;
    ensure!(
        back.revision == wf.revision
            && (back.wallets, back.entries, back.copied) == (wf.wallets, wf.entries, wf.copied)
            && back.chunks.len() == wf.chunks.len()
            && back.frames.len() == wf.frames.len(),
        "recompressed wallet file differs"
    );
    for k in 0..wf.chunks.len() {
        ensure!(
            (back.chunks[k].0, back.chunks[k].1) == (wf.chunks[k].0, wf.chunks[k].1)
                && back.chunk_postings(k)? == wf.chunk_postings(k)?,
            "recompressed wallet file differs"
        );
    }
    for i in 0..wf.frames.len() as u32 {
        ensure!(
            packed2::decode_with(&back.frame(i)?, external)?
                == packed2::decode_with(&wf.frame(i)?, external)?,
            "recompressed wallet frame differs"
        );
    }
    crate::thp2::rename_durable(&tmp, out_path)?;
    Ok((old, new))
}

/// Writes at `out` the wallet file of a planned hour, from its blocks: the
/// file a seal of the same rows writes. The spill goes next to `out`.
pub fn build_file(store: &Store, plan: &HourFiles, out: &Path, level: i32) -> Result<Written> {
    let mut b = Builder::new(&out.with_extension("spill.tmp"), plan.hour)?;
    let names: RefCell<HashMap<u32, String>> = RefCell::new(HashMap::new());
    let mut ids: HashMap<String, u32> = HashMap::new();
    for blk in &plan.blocks {
        let raw = plan.raw_block(blk)?;
        let rows = packed2::decode_with(&raw, &|e| {
            if let Some(s) = names.borrow().get(&e) {
                return Ok(s.clone());
            }
            let s = store.address(e)?;
            names.borrow_mut().insert(e, s.clone());
            Ok(s)
        })?;
        ensure!(rows.len() == blk.rows as usize, "block rows");
        for (id, name) in names.borrow_mut().drain() {
            ids.insert(name, id);
        }
        for (pos, reduced) in rows.iter().enumerate() {
            let row = expand_stored(reduced.clone(), &[])?;
            b.add(blk.id, pos as u32, &row, reduced, &mut |w| {
                if let Some(&id) = ids.get(w) {
                    return Ok(id);
                }
                // A trader stored in the frame itself (not a global
                // dictionary word): its id comes from the key table.
                let id = store
                    .id(w)?
                    .with_context(|| format!("trader {w} missing from keys"))?;
                ids.insert(w.to_owned(), id);
                Ok(id)
            })?;
        }
    }
    b.finish(out, &plan.revision, level)
}

/// Builds the wallet file of a stored hour from its blocks and installs it
/// (rename), unless the hour changed meanwhile. Only reads the index, in
/// short transactions. `Ok(None)`: the hour is gone or was replaced while
/// being read (a seal writes its own file).
///
/// A repair replaces the hour's directory, so the temporary file, written in
/// it, disappears and the rename fails. The revision is checked again just
/// before and just after the rename: an hour replaced in between counts as
/// changed. Even then the file installed carries the revision it was built
/// from, which readers compare with the hour's: a stale file is never read,
/// the hour is scanned instead until the next run rebuilds it.
pub fn build_from_blocks(store: &Store, hour: i64, level: i32) -> Result<Option<Written>> {
    let Some(plan) = store.hour_files(hour)? else {
        return Ok(None);
    };
    let hdir = store.directory().join("hours").join(&plan.name);
    let tmp = hdir.join("wallets.build.t2");
    let current = |store: &Store| -> Result<bool> {
        Ok(crate::thp2::hour_row(&store.db, hour)?.is_some_and(|r| r.revision() == plan.revision))
    };
    let built = (|| -> Result<Written> {
        let w = build_file(store, &plan, &tmp, level)?;
        // Installed only if the hour still has the revision it was read at.
        ensure!(current(store)?, Changed);
        let target = hdir.join(NAME);
        // What was in place, kept until the check after the rename.
        let backup = hdir.join(PREVIOUS);
        let _ = fs::remove_file(&backup);
        let kept = fs::hard_link(&target, &backup).is_ok();
        let ours = std::os::unix::fs::MetadataExt::ino(&fs::metadata(&tmp)?);
        // A day index built from the file in place would no longer describe
        // this one for certain (same revision, rebuilt directory): removed
        // with the rename, under the days lock (no builder publishes one
        // from the old file once this one is in place).
        crate::wallet_day_index::replace_hour_file(store.directory(), hour, &tmp, &target)?;
        if !current(store)? {
            // Replaced in between (a repair sealed it anew): put back what
            // was there, or at least never leave this stale file in place.
            if kept {
                crate::wallet_day_index::replace_hour_file(
                    store.directory(),
                    hour,
                    &backup,
                    &target,
                )?;
            } else if fs::metadata(&target)
                .is_ok_and(|m| std::os::unix::fs::MetadataExt::ino(&m) == ours)
            {
                fs::remove_file(&target)?;
                crate::thp2::sync_dir(&hdir)?;
            }
            bail!(Changed);
        }
        if kept {
            fs::remove_file(&backup).ok();
        }
        Ok(w)
    })();
    match built {
        Ok(w) => Ok(Some(w)),
        Err(e) if e.is::<Changed>() || not_found(&e) => {
            fs::remove_file(&tmp).ok();
            Ok(None)
        }
        Err(e) => {
            fs::remove_file(&tmp).ok();
            Err(e)
        }
    }
}

/// True when the hour's current wallet file holds what its blocks give
/// (same entries and frame rows; the level and address encoding may differ).
pub fn matches_blocks(store: &Store, hour: i64) -> Result<bool> {
    let plan = store.hour_files(hour)?.context("hour not stored")?;
    let Some(have) = current(&plan, store.directory())? else {
        return Ok(false);
    };
    let tmp = store
        .directory()
        .join("hours")
        .join(&plan.name)
        .join("wallets.verify.t2");
    let built = build_file(store, &plan, &tmp, 1);
    let want = built.and_then(|_| WalletFile::open(&tmp));
    fs::remove_file(&tmp).ok();
    let want = want?;
    if want.all()? != have.all()? || want.frame_count() != have.frame_count() {
        return Ok(false);
    }
    // Rows compared, not bytes: an older file names addresses by global id.
    let external = |e: u32| store.address(e);
    for i in 0..want.frame_count() as u32 {
        if packed2::decode(&want.frame(i)?)? != packed2::decode_with(&have.frame(i)?, &external)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The current wallet file of an hour: `Ok(None)` when it is missing or was
/// built for another revision of the hour (the caller scans the blocks).
pub fn current(files: &HourFiles, dir: &Path) -> Result<Option<WalletFile>> {
    match WalletFile::open(&dir.join("hours").join(&files.name).join(NAME)) {
        Ok(f) if f.revision() == &files.revision => Ok(Some(f)),
        Ok(_) => Ok(None),
        Err(e) if not_found(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

fn unzigzag(z: u64) -> i128 {
    (z >> 1) as i128 ^ -((z & 1) as i128)
}

fn zigzag(d: i128) -> u128 {
    ((d << 1) ^ (d >> 127)) as u128
}

struct Cursor<'a>(&'a [u8]);
impl Cursor<'_> {
    fn uint(&mut self) -> Result<u64> {
        let mut v = 0u64;
        for s in 0..10 {
            let (&b, rest) = self.0.split_first().context("truncated directory")?;
            self.0 = rest;
            v |= ((b & 127) as u64) << (7 * s);
            if b < 128 {
                return Ok(v);
            }
        }
        bail!("varint")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file whose single directory chunk holds `dir` (raw varints), with
    /// the footer counters given.
    fn forged(dir: &[u8], entries: u64, copied: u64) -> Result<tempfile::NamedTempFile> {
        let mut f = tempfile::NamedTempFile::new()?;
        let c = zstd::bulk::compress(dir, 1)?;
        f.write_all(&c)?;
        let w = Written {
            wallets: 1,
            entries,
            copied,
            ..Default::default()
        };
        write_tail(
            &mut f,
            c.len() as u64,
            &[],
            &[(0, 0, 0, c.len() as u32)],
            &[0; 32],
            &w,
            1,
        )?;
        Ok(f)
    }

    fn address(tag: u8, i: u32) -> String {
        let mut k = [tag; 32];
        k[..4].copy_from_slice(&i.to_le_bytes());
        bs58::encode(k).into_string()
    }

    /// A wallet file of `rows` rows over `wallets` wallets (each traded by
    /// one of them, in turn), every wallet active: all rows are copied.
    fn synthetic(path: &Path, wallets: u32, rows: u32) -> Result<Written> {
        let hour = 490_000;
        let mut b = Builder::new(&path.with_extension("spill"), hour)?;
        let mut ids = HashMap::new();
        for n in 0..rows {
            let w = address(1, n % wallets);
            let row = serde_json::json!({
                "mint": address(2, n % 7),
                "signature": format!("sig{n}"),
                "timestamp": hour * 3_600_000 + n as i64,
                "_archiveLine": n,
                "action": "buy",
                "txSigner": w,
                "tokenAmount": (n * 1000).to_string(),
                "quoteAmount": n.to_string(),
                "priceSol": 1.5e-7,
                "breakdown": [{"action": "buy", "trader": w, "tokenAmount": "1", "quoteAmount": "2"}],
            });
            let next = ids.len() as u32;
            b.add(n / 64, n % 64, &row, &row, &mut |t| {
                Ok(*ids.entry(t.to_owned()).or_insert(next))
            })?;
        }
        b.finish(path, &[7; 32], 1)
    }

    /// Every copied row of the file, frame by frame.
    fn copied_rows(wf: &WalletFile) -> Result<Vec<Vec<Value>>> {
        let none = |e: u32| -> Result<String> { bail!("global id {e}") };
        (0..wf.frame_count() as u32)
            .map(|i| packed2::decode_with(&wf.frame(i)?, &none))
            .collect()
    }

    #[test]
    fn recompress_of_a_multi_frame_legacy_file_keeps_every_row() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let src = dir.path().join("src.t2");
        // Three full frames and a partial one, over several directory chunks.
        let rows = 3 * FRAME_ROWS as u32 + 100;
        let w = synthetic(&src, 150, rows)?;
        assert_eq!((w.copied, w.frames), (rows as u64, 4));
        let built = WalletFile::open(&src)?;
        assert!(built.inline && built.chunks.len() > 1);
        let want = copied_rows(&built)?;
        assert_eq!(want.iter().map(Vec::len).sum::<usize>(), rows as usize);

        // Older encoding: wallet `i` named by global id `i`.
        let mut ids = |k: &[u8; 32]| {
            (k[4..] == [1; 28]).then(|| u32::from_le_bytes(k[..4].try_into().unwrap()))
        };
        let external = |e: u32| -> Result<String> { Ok(address(1, e)) };
        let legacy = dir.path().join("legacy.t2");
        legacy_copy(&src, &legacy, &mut ids, &external)?;
        let old = WalletFile::open(&legacy)?;
        assert!(!old.inline && copied_rows(&old).is_err());

        let out = dir.path().join("out.t2");
        let (before, after) = recompress(&legacy, &out, 3, &external)?;
        assert_eq!(before, fs::metadata(&legacy)?.len());
        assert_eq!(after, fs::metadata(&out)?.len());
        assert!(!out.with_extension("t2.tmp").exists());
        let new = WalletFile::open(&out)?;
        assert!(new.inline && new.level == 3);
        assert_eq!(new.revision(), built.revision());
        assert_eq!(new.all()?, built.all()?);
        assert_eq!(copied_rows(&new)?, want);
        // The source is left as it was.
        assert!(!WalletFile::open(&legacy)?.inline);

        // A global id that no longer resolves: refused, nothing installed.
        let missing = dir.path().join("missing.t2");
        assert!(recompress(&legacy, &missing, 3, &|e| bail!("global id {e}")).is_err());
        assert!(!missing.exists());
        Ok(())
    }

    #[test]
    fn a_lookup_is_read_ahead_from_a_cached_tail_only() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("w.t2");
        synthetic(&path, 150, 3 * FRAME_ROWS as u32)?;
        let wf = WalletFile::open(&path)?;
        assert!(wf.chunks.len() > 1);
        // The tail is cached (just read): the chunk of any wallet is hinted,
        // where the file system reads from the cache alone (not tmpfs).
        let nowait = crate::pread::read_cached(&File::open(&path)?, &mut [0; 1], 0) == 1;
        for wallet in [0, 75, 149, 10_000] {
            assert_eq!(WalletFile::will_need_lookup(&path, wallet, true).0, nowait);
        }
        // Tail only, or no file: nothing more.
        let len = std::fs::metadata(&path)?.len();
        assert_eq!(
            WalletFile::will_need_lookup(&path, 3, false),
            (false, len.min(TAIL))
        );
        assert_eq!(
            WalletFile::will_need_lookup(&dir.path().join("none"), 3, true),
            (false, 0)
        );
        // A file that is not a wallet file: its tail hinted, nothing parsed.
        std::fs::write(dir.path().join("x"), vec![0u8; 100_000])?;
        assert!(!WalletFile::will_need_lookup(&dir.path().join("x"), 3, true).0);
        Ok(())
    }

    #[test]
    fn a_forged_entry_count_is_refused_without_allocating() -> Result<()> {
        // Wallet 0 with 16 M entries (within the footer) in a 4-byte chunk.
        let mut dir = Vec::new();
        packed2::uint(&mut dir, 0);
        packed2::uint(&mut dir, (16u128 << 20) << 1);
        packed2::uint(&mut dir, 0);
        let f = forged(&dir, 16 << 20, 0)?;
        let wf = WalletFile::open(f.path())?;
        assert!(wf.lookup(0).is_err());
        assert!(wf.all().is_err());
        // Footer counters beyond what the file can hold: refused at open.
        let f = forged(&dir, u64::MAX / 2, 0)?;
        assert!(WalletFile::open(f.path()).is_err());
        let f = forged(&dir, 10, 11)?;
        assert!(WalletFile::open(f.path()).is_err());
        Ok(())
    }
}
