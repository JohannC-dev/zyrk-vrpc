//! PROTOTYPE (research/wallet-read-cost): a per-hour copy of the rows sorted by
//! trader, `hours/<h>/wallets.t2`, so that the trades of one wallet are a few
//! contiguous rows instead of one row in each of ~100 mint blocks.
//!
//! One entry per (trader, provider row) where the trader has a buy/sell
//! operation (`wallet_trades::row_trades`, rejected ones included). The row is
//! stored reduced (as in `blocks.t2`) and trimmed to the fields the readers use
//! (`ROW_SPEC` of the column reader, which are also the fields of an HTTP item).
//!
//! Layout: `frames | directory chunks | frame table | chunk table | footer`.
//! - frame: zstd(packed2(rows)) of `FRAME_ROWS` consecutive entries;
//! - directory chunk: zstd of, for `CHUNK_WALLETS` wallets, `wallet - first`,
//!   `count`, then `(blk, pos)` of each entry (position in `blocks.t2`, for
//!   signatures and the id of a row without provider line);
//! - frame table: `offset u64, length u32` per frame;
//! - chunk table: `first wallet u32, first entry u64, offset u64, length u32`;
//! - footer (40 bytes): frame rows u32, frames u32, chunks u32, pad u32,
//!   entries u64, frame table offset u64, magic `THW1`, pad u32.
use crate::{
    history::{expand_stored, mint_key},
    packed2,
    wallet_trades::row_trades,
};
use anyhow::{Context, Result, ensure};
use serde_json::{Map, Value};
use std::{fs::File, io::Write, os::unix::fs::FileExt, path::Path};

pub const NAME: &str = "wallets.t2";
const MAGIC: &[u8; 4] = b"THW1";
pub const FRAME_ROWS: usize = 1024;
pub const CHUNK_WALLETS: usize = 512;
const FOOTER: usize = 40;

const KEEP: [&str; 22] = [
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
    "breakdown",
];
const KEEP_OP: [&str; 5] = [
    "action",
    "trader",
    "tokenAmount",
    "quoteAmount",
    crate::history::ELIDED,
];

/// A reduced row restricted to the fields the readers project.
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

#[derive(Debug, Default)]
pub struct Written {
    pub entries: u64,
    pub wallets: u64,
    pub frames: u64,
    pub frame_bytes: u64,
    pub directory_bytes: u64,
    pub bytes: u64,
}

/// Writes the wallet file of one hour from its stored rows `(blk, pos, reduced row)`.
/// `wallet_id` maps a trader address to its dictionary id; `external` is the
/// global dictionary of `packed2::encode_with`.
pub fn write(
    path: &Path,
    hour: i64,
    rows: &[(u32, u32, Value)],
    wallet_id: &dyn Fn(&str) -> Option<u32>,
    external: &mut dyn FnMut(&[u8; 32]) -> Option<u32>,
    level: i32,
) -> Result<Written> {
    // (wallet, mint, line, blk, pos, row index)
    let mut entries: Vec<(u32, &str, i64, u32, u32, usize)> = Vec::new();
    let mut trades = Vec::new();
    for (i, (blk, pos, row)) in rows.iter().enumerate() {
        let full = expand_stored(row.clone(), &[])?;
        trades.clear();
        row_trades(&full, hour, *blk, *pos, &mut trades);
        let mut seen: Vec<u32> = Vec::new();
        for (w, t) in &trades {
            let id = wallet_id(w).with_context(|| format!("trader {w} not in dictionary"))?;
            if !seen.contains(&id) {
                seen.push(id);
                entries.push((id, mint_key(row), t.line, *blk, *pos, i));
            }
        }
    }
    // Rows of a wallet grouped by mint: better deltas than provider order.
    entries.sort_unstable();
    let mut out = std::io::BufWriter::new(File::create(path)?);
    let mut offset = 0u64;
    let mut w = Written {
        entries: entries.len() as u64,
        ..Default::default()
    };
    let mut frames: Vec<(u64, u32)> = Vec::new();
    let mut zc = zstd::bulk::Compressor::new(level)?;
    for chunk in entries.chunks(FRAME_ROWS) {
        let rows: Vec<Value> = chunk.iter().map(|e| trim(&rows[e.5].2)).collect();
        let c = zc.compress(&packed2::encode_with(&rows, external)?)?;
        out.write_all(&c)?;
        frames.push((offset, c.len() as u32));
        offset += c.len() as u64;
    }
    w.frames = frames.len() as u64;
    w.frame_bytes = offset;
    // Directory, in chunks of wallets.
    let mut chunks: Vec<(u32, u64, u64, u32)> = Vec::new();
    let mut i = 0;
    let mut wallets_in_chunk = 0;
    let mut buf = Vec::new();
    let mut first: Option<(u32, u64)> = None;
    while i < entries.len() {
        let wid = entries[i].0;
        let mut j = i;
        while j < entries.len() && entries[j].0 == wid {
            j += 1;
        }
        let (fw, _) = *first.get_or_insert((wid, i as u64));
        packed2::uint(&mut buf, (wid - fw) as u128);
        packed2::uint(&mut buf, (j - i) as u128);
        for e in &entries[i..j] {
            packed2::uint(&mut buf, e.3 as u128);
            packed2::uint(&mut buf, e.4 as u128);
        }
        w.wallets += 1;
        wallets_in_chunk += 1;
        i = j;
        if wallets_in_chunk == CHUNK_WALLETS || i == entries.len() {
            let c = zc.compress(&buf)?;
            out.write_all(&c)?;
            let (fw, fe) = first.take().unwrap();
            chunks.push((fw, fe, offset, c.len() as u32));
            offset += c.len() as u64;
            w.directory_bytes += c.len() as u64;
            buf.clear();
            wallets_in_chunk = 0;
        }
    }
    let table = offset;
    for (o, l) in &frames {
        out.write_all(&o.to_le_bytes())?;
        out.write_all(&l.to_le_bytes())?;
    }
    for (fw, fe, o, l) in &chunks {
        out.write_all(&fw.to_le_bytes())?;
        out.write_all(&fe.to_le_bytes())?;
        out.write_all(&o.to_le_bytes())?;
        out.write_all(&l.to_le_bytes())?;
    }
    out.write_all(&(FRAME_ROWS as u32).to_le_bytes())?;
    out.write_all(&(frames.len() as u32).to_le_bytes())?;
    out.write_all(&(chunks.len() as u32).to_le_bytes())?;
    out.write_all(&0u32.to_le_bytes())?;
    out.write_all(&(entries.len() as u64).to_le_bytes())?;
    out.write_all(&table.to_le_bytes())?;
    out.write_all(MAGIC)?;
    out.write_all(&0u32.to_le_bytes())?;
    let f = out.into_inner()?;
    f.sync_all()?;
    w.bytes = f.metadata()?.len();
    w.directory_bytes += w.bytes - table;
    Ok(w)
}

pub struct WalletFile {
    file: File,
    frame_rows: u64,
    frames: Vec<(u64, u32)>,
    chunks: Vec<(u32, u64, u64, u32)>,
}

/// One entry of a wallet: its frame, its position in the frame, and its row in `blocks.t2`.
#[derive(Clone, Copy, Debug)]
pub struct At {
    pub frame: u32,
    pub pos: u32,
    pub blk: u32,
    pub blk_pos: u32,
}

impl WalletFile {
    pub fn open(path: &Path) -> Result<WalletFile> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        ensure!(len >= FOOTER as u64, "wallet file too short");
        let mut f = [0u8; FOOTER];
        file.read_exact_at(&mut f, len - FOOTER as u64)?;
        ensure!(&f[32..36] == MAGIC, "not a wallet file");
        let u32_at = |i: usize| u32::from_le_bytes(f[i..i + 4].try_into().unwrap());
        let u64_at = |i: usize| u64::from_le_bytes(f[i..i + 8].try_into().unwrap());
        let (frame_rows, nf, nc, table) = (
            u32_at(0) as u64,
            u32_at(4) as usize,
            u32_at(8) as usize,
            u64_at(24),
        );
        let size = nf * 12 + nc * 24;
        ensure!(
            table + size as u64 + FOOTER as u64 == len,
            "wallet file tables"
        );
        let mut t = vec![0u8; size];
        file.read_exact_at(&mut t, table)?;
        let rd32 = |b: &[u8]| u32::from_le_bytes(b[..4].try_into().unwrap());
        let rd64 = |b: &[u8]| u64::from_le_bytes(b[..8].try_into().unwrap());
        let frames = (0..nf)
            .map(|i| (rd64(&t[i * 12..]), rd32(&t[i * 12 + 8..])))
            .collect();
        let c = &t[nf * 12..];
        let chunks = (0..nc)
            .map(|i| {
                let b = &c[i * 24..];
                (rd32(b), rd64(&b[4..]), rd64(&b[12..]), rd32(&b[20..]))
            })
            .collect();
        Ok(WalletFile {
            file,
            frame_rows,
            frames,
            chunks,
        })
    }

    /// Entries of `wallet`, in file order (empty when absent).
    pub fn lookup(&self, wallet: u32) -> Result<Vec<At>> {
        let k = self.chunks.partition_point(|c| c.0 <= wallet);
        if k == 0 {
            return Ok(Vec::new());
        }
        let (fw, fe, off, len) = self.chunks[k - 1];
        let mut c = vec![0u8; len as usize];
        self.file.read_exact_at(&mut c, off)?;
        let d = zstd::bulk::decompress(&c, 16 << 20)?;
        let mut r = Cursor(&d);
        let mut entry = fe;
        while !r.0.is_empty() {
            let w = fw + r.uint()? as u32;
            let n = r.uint()?;
            if w == wallet {
                let mut v = Vec::with_capacity(n as usize);
                for i in 0..n {
                    let e = entry + i;
                    v.push(At {
                        frame: (e / self.frame_rows) as u32,
                        pos: (e % self.frame_rows) as u32,
                        blk: r.uint()? as u32,
                        blk_pos: r.uint()? as u32,
                    });
                }
                return Ok(v);
            }
            for _ in 0..2 * n {
                r.uint()?;
            }
            entry += n;
        }
        Ok(Vec::new())
    }

    /// Every entry `(wallet, blk, pos)`, in file order (for experiments).
    pub fn all_entries(&self) -> Result<Vec<(u32, u32, u32)>> {
        let mut v = Vec::new();
        for &(fw, _, off, len) in &self.chunks {
            let mut c = vec![0u8; len as usize];
            self.file.read_exact_at(&mut c, off)?;
            let d = zstd::bulk::decompress(&c, 16 << 20)?;
            let mut r = Cursor(&d);
            while !r.0.is_empty() {
                let w = fw + r.uint()? as u32;
                for _ in 0..r.uint()? {
                    v.push((w, r.uint()? as u32, r.uint()? as u32));
                }
            }
        }
        Ok(v)
    }

    /// Decompressed packed2 frame `i`.
    pub fn frame(&self, i: u32) -> Result<Vec<u8>> {
        let (off, len) = *self.frames.get(i as usize).context("frame index")?;
        let mut c = vec![0u8; len as usize];
        self.file.read_exact_at(&mut c, off)?;
        Ok(zstd::bulk::decompress(&c, 64 << 20)?)
    }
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
        anyhow::bail!("varint")
    }
}
