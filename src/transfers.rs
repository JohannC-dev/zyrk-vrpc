//! Per-hour SPL transfer (`transfers/<hour>/transfers.t2`) and SPL / Token-2022
//! burn (`burns/<hour>/burns.t2`) sidecars, plus live transfer journal helpers.
//!
//! Format (both files):
//!   `[chunk_0 (zstd)] ... [chunk_k (zstd)] [table (zstd JSON)] [footer: 20 B]`
//!   Footer: `[magic: 7 B][version: u8][table_offset: u64 LE][table crc32: u32 LE]`
//!   - Each chunk holds up to `CHUNK_ROWS` JSONL rows of one mint, sorted by
//!     `(slot, time_ms)` (transfers) or `(slot, tx_index)` (burns).
//!   - The table maps each mint to `(first_chunk, chunk_count)` plus
//!     `chunks: Vec<(offset, length, crc32)>` and `(slot_min, slot_max)`.
//!   - The footer CRC covers only the compressed table; each chunk carries its
//!     own CRC, checked when it is read. Reading one mint reads the footer, the
//!     table and that mint's chunks, never the whole file.
use crate::history::dec;
use crate::serve::ops::{SOL_MINT, USDC_MINT};
use crate::thp2::{hour_name, rename_durable};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

pub const TRANSFERS_DIR: &str = "transfers";
pub const BURNS_DIR: &str = "burns";

pub const SPL_TOKEN_PROGRAM: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
pub const TOKEN_2022_PROGRAM: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";

/// Native SOL pseudo-mint emitted by PumpAPI on `isSolana: true` transfers.
pub const NATIVE_SOL_MINT: &str = "So11111111111111111111111111111111111111111";
/// USDT mainnet mint (excluded from launchpad transfer tracking alongside wSOL/USDC).
pub const USDT_MINT: &str = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB";

/// Pool / custody authority addresses that hold protocol liquidity rather than
/// user balances and must be excluded from Top-N holder calculations.
pub const EXCLUDED_HOLDER_AUTHORITIES: &[&str] = &[
    // Meteora DBC (Dynamic Bonding Curve) pool authority.
    "FhVo3mqL8PW5pH5U2CN4XE33DokiyZnUwuGpH2hmHLuM",
    // Meteora DAMM v2 pool authority.
    "HLnpSz9h2S4hiLQ43rnSD9XkcUThA7B8hQMKmDaiTLcC",
];

/// Whether `addr` is a known protocol custody/pool authority (not a user wallet).
#[inline]
pub fn is_excluded_holder(addr: &str) -> bool {
    EXCLUDED_HOLDER_AUTHORITIES.contains(&addr)
}

/// Whether `mint` is a major quote/native currency excluded from SPL transfer storage.
#[inline]
pub fn is_excluded_transfer_mint(mint: &str) -> bool {
    matches!(mint, NATIVE_SOL_MINT | SOL_MINT | USDC_MINT | USDT_MINT)
}

const TRANSFERS_MAGIC: &[u8; 7] = b"THPTRF1";
const BURNS_MAGIC: &[u8; 7] = b"THPBRN1";
const FORMAT_VERSION: u8 = 2;
pub const FOOTER_LEN: usize = 20;
const CHUNK_ROWS: usize = 512;
const MAX_CHUNK_BYTES: u64 = 32 << 20;
const MAX_TABLE_BYTES: u64 = 64 << 20;

/// One wallet-to-wallet SPL token transfer extracted from PumpAPI `action: "transfer"`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferRow {
    pub slot: u64,
    pub time_ms: i64,
    pub mint: String,
    pub from: String,
    pub to: String,
    /// Exact decimal string from PumpAPI (converted to raw units using the mint's decimals).
    pub amount: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    /// `None`: an SPL transfer the provider reported. `Some("routerHop")`:
    /// derived from a trade's balances ([`crate::router_hops`]), not an
    /// instruction of the transaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
}

impl TransferRow {
    /// Identity of a transfer across sources (archive hour vs live journal):
    /// `(signature, mint, from, to, amount)`.
    pub fn dedup_key(&self) -> (Option<String>, String, String, String, String) {
        (
            self.signature.clone(),
            self.mint.clone(),
            self.from.clone(),
            self.to.clone(),
            self.amount.clone(),
        )
    }
}

/// Drops the router hops ([`crate::router_hops`]) the provider already
/// reported as a transfer (same signature, slot, mint, from and to: whatever
/// its amount, the move is known; measured on 2026-11-24 05h: 192 of 1 990
/// hops, 7 of them with another amount), and a hop given twice. The slot
/// keeps apart the two landings of a relanded transaction (same
/// signature). Order kept.
pub fn drop_duplicate_hops(rows: &mut Vec<TransferRow>) {
    if !rows.iter().any(|r| r.kind.is_some()) {
        return;
    }
    fn key(r: &TransferRow) -> (Option<&str>, u64, &str, &str, &str) {
        (
            r.signature.as_deref(),
            r.slot,
            r.mint.as_str(),
            r.from.as_str(),
            r.to.as_str(),
        )
    }
    let mut seen: std::collections::HashSet<_> =
        rows.iter().filter(|r| r.kind.is_none()).map(key).collect();
    let keep: Vec<bool> = rows
        .iter()
        .map(|r| r.kind.is_none() || seen.insert(key(r)))
        .collect();
    drop(seen);
    let mut k = keep.into_iter();
    rows.retain(|_| k.next().unwrap_or(true));
}

/// One finalized SPL Token / Token-2022 `Burn` or `BurnChecked` instruction from SQD Portal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BurnRow {
    pub slot: u64,
    pub block_time_ms: i64,
    pub tx_index: u32,
    pub mint: String,
    pub owner: String,
    /// Exact raw token units (`u64` LE from the on-chain instruction data).
    pub amount_raw: u64,
}

#[derive(Serialize, Deserialize)]
struct Table {
    /// `(offset, compressed length, crc32 of the compressed bytes)`.
    chunks: Vec<(u64, u64, u32)>,
    /// Sorted by mint: `(mint, first_chunk, chunk_count)`.
    mints: Vec<(String, u32, u32)>,
    #[serde(default)]
    slot_min: u64,
    #[serde(default)]
    slot_max: u64,
    total_rows: u64,
}

/// Extracts non-SOL, non-stablecoin SPL token transfers from a raw PumpAPI row.
/// Returns an empty vec for non-transfer rows, SOL transfers, self-transfers
/// (`from == to`), and excluded quote mints (wSOL, USDC, USDT).
pub fn extract_pumpapi_transfers(row: &Value) -> Vec<TransferRow> {
    if row.get("pool").and_then(Value::as_str).is_some() {
        return Vec::new();
    }
    if row.get("action").and_then(Value::as_str) != Some("transfer") {
        return Vec::new();
    }
    let Some(items) = row.get("transfers").and_then(Value::as_array) else {
        return Vec::new();
    };
    let Some(slot) = row.get("block").and_then(Value::as_u64) else {
        return Vec::new();
    };
    let Some(time_ms) = row.get("timestamp").and_then(Value::as_i64) else {
        return Vec::new();
    };
    let signer = row
        .get("txSigner")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let signature = row
        .get("signature")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let mut out = Vec::new();
    for t in items {
        if t.get("isSolana").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let (Some(mint), Some(from), Some(to)) = (
            t.get("mint").and_then(Value::as_str),
            t.get("from").and_then(Value::as_str),
            t.get("to").and_then(Value::as_str),
        ) else {
            continue;
        };
        if mint.is_empty() || from.is_empty() || to.is_empty() || from == to {
            continue;
        }
        if is_excluded_transfer_mint(mint) {
            continue;
        }
        let Some(amt_val) = t.get("amount") else {
            continue;
        };
        let Some((n, _)) = dec(amt_val) else {
            continue;
        };
        if n <= 0 {
            continue;
        }
        let amount = match amt_val {
            Value::Number(num) => num.to_string(),
            Value::String(s) => s.clone(),
            _ => continue,
        };
        out.push(TransferRow {
            slot,
            time_ms,
            mint: mint.to_owned(),
            from: from.to_owned(),
            to: to.to_owned(),
            amount,
            signer: signer.clone(),
            signature: signature.clone(),
            kind: None,
        });
    }
    out
}

/// Decodes one committed SQD Portal instruction into a [`BurnRow`] if it is an
/// SPL Token or Token-2022 `Burn` (`0x08`) or `BurnChecked` (`0x0f`) instruction
/// with a non-zero amount and a non-excluded mint.
pub fn decode_sqd_burn_instruction(slot: u64, block_time_ms: i64, ix: &Value) -> Option<BurnRow> {
    if ix.get("isCommitted").and_then(Value::as_bool) == Some(false) {
        return None;
    }
    let program = ix.get("programId").and_then(Value::as_str)?;
    if program != SPL_TOKEN_PROGRAM && program != TOKEN_2022_PROGRAM {
        return None;
    }
    let tx_index = u32::try_from(ix.get("transactionIndex").and_then(Value::as_u64)?).ok()?;
    let accounts = ix.get("accounts").and_then(Value::as_array)?;
    if accounts.len() < 3 {
        return None;
    }
    let mint = accounts[1].as_str()?;
    let owner = accounts[2].as_str()?;
    if mint.is_empty() || owner.is_empty() || is_excluded_transfer_mint(mint) {
        return None;
    }
    let data = bs58::decode(ix.get("data").and_then(Value::as_str)?)
        .into_vec()
        .ok()?;
    let amount_raw = match data.first().copied()? {
        // SPL Token / Token-2022 Burn: [8, amount: u64 LE]
        8 if data.len() >= 9 => u64::from_le_bytes(data[1..9].try_into().ok()?),
        // SPL Token / Token-2022 BurnChecked: [15, amount: u64 LE, decimals: u8]
        15 if data.len() >= 10 => u64::from_le_bytes(data[1..9].try_into().ok()?),
        _ => return None,
    };
    if amount_raw == 0 {
        return None;
    }
    Some(BurnRow {
        slot,
        block_time_ms,
        tx_index,
        mint: mint.to_owned(),
        owner: owner.to_owned(),
        amount_raw,
    })
}

pub fn transfers_path(dir: &Path, hour: i64) -> PathBuf {
    dir.join(TRANSFERS_DIR)
        .join(hour_name(hour * crate::quotes::HOUR_MS))
        .join("transfers.t2")
}

pub fn burns_path(dir: &Path, hour: i64) -> PathBuf {
    dir.join(BURNS_DIR)
        .join(hour_name(hour * crate::quotes::HOUR_MS))
        .join("burns.t2")
}

pub fn live_transfers_path(dir: &Path, hour: i64) -> PathBuf {
    dir.join("live").join(TRANSFERS_DIR).join(format!(
        "{}.jsonl.zst",
        hour_name(hour * crate::quotes::HOUR_MS)
    ))
}

/// Appends one compressed zstd frame of [`TransferRow`] lines to
/// `live/transfers/<hour>.jsonl.zst`.
pub fn append_live_transfers(dir: &Path, hour: i64, rows: &[TransferRow]) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let path = live_transfers_path(dir, hour);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut raw = Vec::with_capacity(rows.len() * 192);
    for r in rows {
        serde_json::to_writer(&mut raw, r)?;
        raw.push(b'\n');
    }
    let frame = zstd::bulk::compress(&raw, 1)?;
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)?;
    f.write_all(&frame)?;
    Ok(())
}

fn write_indexed_file<T: Serialize>(
    path: &Path,
    magic: &[u8; 7],
    by_mint: BTreeMap<String, Vec<T>>,
    slot_min: u64,
    slot_max: u64,
    level: i32,
) -> Result<u64> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("t2.tmp");
    let mut file = File::create(&tmp)?;
    let mut offset = 0u64;
    let mut chunks = Vec::new();
    let mut mints = Vec::with_capacity(by_mint.len());
    let mut total_rows = 0u64;

    let mut write_chunk = |file: &mut File, buf: &[u8]| -> Result<(u64, u64, u32)> {
        let compressed = zstd::bulk::compress(buf, level)?;
        file.write_all(&compressed)?;
        let entry = (
            offset,
            compressed.len() as u64,
            crc32fast::hash(&compressed),
        );
        offset += compressed.len() as u64;
        Ok(entry)
    };

    let mut raw = Vec::new();
    for (mint, rows) in by_mint {
        if rows.is_empty() {
            continue;
        }
        let first_chunk = chunks.len() as u32;
        for slice in rows.chunks(CHUNK_ROWS) {
            raw.clear();
            for r in slice {
                serde_json::to_writer(&mut raw, r)?;
                raw.push(b'\n');
            }
            chunks.push(write_chunk(&mut file, &raw)?);
            total_rows += slice.len() as u64;
        }
        let count = chunks.len() as u32 - first_chunk;
        mints.push((mint, first_chunk, count));
    }

    let table = Table {
        chunks,
        mints,
        slot_min,
        slot_max,
        total_rows,
    };
    let table_offset = offset;
    let table_bytes = zstd::bulk::compress(&serde_json::to_vec(&table)?, level)?;
    file.write_all(&table_bytes)?;

    let mut footer = [0u8; FOOTER_LEN];
    footer[0..7].copy_from_slice(magic);
    footer[7] = FORMAT_VERSION;
    footer[8..16].copy_from_slice(&table_offset.to_le_bytes());
    footer[16..20].copy_from_slice(&crc32fast::hash(&table_bytes).to_le_bytes());
    file.write_all(&footer)?;
    file.sync_all()?;
    drop(file);
    rename_durable(&tmp, path)?;
    Ok(table_offset + table_bytes.len() as u64 + FOOTER_LEN as u64)
}

fn read_table(file: &File, magic: &[u8; 7]) -> Result<Table> {
    let len = file.metadata()?.len();
    ensure!(len >= FOOTER_LEN as u64, "sidecar file too short");
    let mut footer = [0u8; FOOTER_LEN];
    file.read_exact_at(&mut footer, len - FOOTER_LEN as u64)?;
    ensure!(&footer[0..7] == magic, "sidecar magic mismatch");
    ensure!(footer[7] == FORMAT_VERSION, "unsupported sidecar version");
    let table_offset = u64::from_le_bytes(footer[8..16].try_into().unwrap());
    let expected_crc = u32::from_le_bytes(footer[16..20].try_into().unwrap());
    let body_end = len - FOOTER_LEN as u64;
    ensure!(table_offset <= body_end, "corrupt table offset");
    let table_len = body_end - table_offset;
    ensure!(table_len <= MAX_TABLE_BYTES, "table too large");

    let mut compressed = vec![0u8; table_len as usize];
    file.read_exact_at(&mut compressed, table_offset)?;
    ensure!(
        crc32fast::hash(&compressed) == expected_crc,
        "sidecar table CRC mismatch"
    );
    let dec = zstd::stream::read::Decoder::new(compressed.as_slice())?;
    let mut raw = Vec::new();
    dec.take(MAX_TABLE_BYTES + 1).read_to_end(&mut raw)?;
    ensure!(
        raw.len() as u64 <= MAX_TABLE_BYTES,
        "decompressed table too large"
    );
    let table: Table = serde_json::from_slice(&raw)?;
    for &(off, clen, _) in &table.chunks {
        ensure!(
            off.checked_add(clen).is_some_and(|e| e <= table_offset),
            "sidecar chunk out of bounds"
        );
    }
    let n = table.chunks.len() as u64;
    for (_, first, count) in &table.mints {
        ensure!(
            (*first as u64)
                .checked_add(*count as u64)
                .is_some_and(|e| e <= n),
            "sidecar mint chunks out of bounds"
        );
    }
    Ok(table)
}

fn read_chunk<T: for<'de> Deserialize<'de>>(
    file: &File,
    (offset, len, crc): (u64, u64, u32),
    out: &mut Vec<T>,
) -> Result<()> {
    ensure!(len <= MAX_CHUNK_BYTES, "chunk too large");
    let mut compressed = vec![0u8; len as usize];
    file.read_exact_at(&mut compressed, offset)?;
    ensure!(
        crc32fast::hash(&compressed) == crc,
        "sidecar chunk CRC mismatch"
    );
    let dec = zstd::stream::read::Decoder::new(compressed.as_slice())?;
    let reader = BufReader::new(dec.take(MAX_CHUNK_BYTES + 1));
    for line in reader.lines() {
        let line = line?;
        if line.is_empty() {
            continue;
        }
        out.push(serde_json::from_str(&line)?);
    }
    Ok(())
}

/// Opens a sidecar file: `Ok(None)` when it does not exist.
fn open_opt(path: &Path) -> Result<Option<File>> {
    match File::open(path) {
        Ok(f) => Ok(Some(f)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("open {}", path.display())),
    }
}

/// Rows of one mint of a sidecar file (`None`: no file).
fn read_mint_opt<T: for<'de> Deserialize<'de>>(
    path: &Path,
    magic: &[u8; 7],
    mint: &str,
) -> Result<Option<Vec<T>>> {
    let Some(file) = open_opt(path)? else {
        return Ok(None);
    };
    let table = read_table(&file, magic).with_context(|| format!("{}", path.display()))?;
    let mut out = Vec::new();
    if let Ok(idx) = table
        .mints
        .binary_search_by(|(m, _, _)| m.as_str().cmp(mint))
    {
        let (_, first, count) = &table.mints[idx];
        // Bounds checked by `read_table`.
        for ci in *first..*first + *count {
            read_chunk(&file, table.chunks[ci as usize], &mut out)
                .with_context(|| format!("{}", path.display()))?;
        }
    }
    Ok(Some(out))
}

/// Every row of a sidecar file (`None`: no file).
fn read_all_opt<T: for<'de> Deserialize<'de>>(
    path: &Path,
    magic: &[u8; 7],
) -> Result<Option<Vec<T>>> {
    let Some(file) = open_opt(path)? else {
        return Ok(None);
    };
    let table = read_table(&file, magic).with_context(|| format!("{}", path.display()))?;
    let mut out = Vec::with_capacity(table.total_rows.min(1 << 20) as usize);
    for &c in &table.chunks {
        read_chunk(&file, c, &mut out).with_context(|| format!("{}", path.display()))?;
    }
    Ok(Some(out))
}

/// Writes `transfers/<hour>/transfers.t2` atomically, grouped by mint and sorted
/// by `(slot, time_ms)`. Router hops that repeat a transfer are dropped
/// ([`drop_duplicate_hops`]).
pub fn write_transfers_file(path: &Path, mut rows: Vec<TransferRow>, level: i32) -> Result<u64> {
    drop_duplicate_hops(&mut rows);
    let mut by_mint: BTreeMap<String, Vec<TransferRow>> = BTreeMap::new();
    let (mut slot_min, mut slot_max) = (u64::MAX, 0u64);
    for r in rows.drain(..) {
        slot_min = slot_min.min(r.slot);
        slot_max = slot_max.max(r.slot);
        by_mint.entry(r.mint.clone()).or_default().push(r);
    }
    for v in by_mint.values_mut() {
        v.sort_by_key(|r| (r.slot, r.time_ms));
    }
    if slot_min == u64::MAX {
        slot_min = 0;
    }
    write_indexed_file(path, TRANSFERS_MAGIC, by_mint, slot_min, slot_max, level)
}

/// Writes `burns/<hour>/burns.t2` atomically, grouped by mint and sorted by
/// `(slot, tx_index)`.
pub fn write_burns_file(
    path: &Path,
    slot_min: u64,
    slot_max: u64,
    mut rows: Vec<BurnRow>,
    level: i32,
) -> Result<u64> {
    let mut by_mint: BTreeMap<String, Vec<BurnRow>> = BTreeMap::new();
    for r in rows.drain(..) {
        by_mint.entry(r.mint.clone()).or_default().push(r);
    }
    for v in by_mint.values_mut() {
        v.sort_by_key(|r| (r.slot, r.tx_index));
    }
    write_indexed_file(path, BURNS_MAGIC, by_mint, slot_min, slot_max, level)
}

/// One opened and verified sidecar file (`transfers.t2` or `burns.t2`): its
/// table in memory, a mint's chunks read on demand (for callers that look up
/// many mints of one hour).
pub struct Sidecar {
    file: File,
    table: Table,
}

impl Sidecar {
    fn open(path: &Path, magic: &[u8; 7]) -> Result<Option<Sidecar>> {
        let Some(file) = open_opt(path)? else {
            return Ok(None);
        };
        let table = read_table(&file, magic).with_context(|| format!("{}", path.display()))?;
        Ok(Some(Sidecar { file, table }))
    }

    /// `transfers/<hour>/transfers.t2` (`None`: absent).
    pub fn transfers(dir: &Path, hour: i64) -> Result<Option<Sidecar>> {
        Self::open(&transfers_path(dir, hour), TRANSFERS_MAGIC)
    }

    /// `burns/<hour>/burns.t2` (`None`: absent).
    pub fn burns(dir: &Path, hour: i64) -> Result<Option<Sidecar>> {
        Self::open(&burns_path(dir, hour), BURNS_MAGIC)
    }

    /// Rows of `mint` (none when the file has none).
    pub fn rows<T: for<'de> Deserialize<'de>>(&self, mint: &str) -> Result<Vec<T>> {
        let mut out = Vec::new();
        if let Ok(idx) = self
            .table
            .mints
            .binary_search_by(|(m, _, _)| m.as_str().cmp(mint))
        {
            let (_, first, count) = &self.table.mints[idx];
            for ci in *first..*first + *count {
                read_chunk(&self.file, self.table.chunks[ci as usize], &mut out)?;
            }
        }
        Ok(out)
    }

    /// Bytes held (the table).
    pub fn bytes(&self) -> u64 {
        self.table
            .mints
            .iter()
            .map(|m| m.0.len() as u64 + 32)
            .sum::<u64>()
            + self.table.chunks.len() as u64 * 24
    }
}

/// Reads all transfers of one `mint` in a sealed hour (`Ok(vec![])` if the
/// sidecar file does not exist yet).
pub fn read_transfers_for_mint(dir: &Path, hour: i64, mint: &str) -> Result<Vec<TransferRow>> {
    Ok(read_transfers_for_mint_opt(dir, hour, mint)?.unwrap_or_default())
}

/// [`read_transfers_for_mint`], `Ok(None)` when the file does not exist.
pub fn read_transfers_for_mint_opt(
    dir: &Path,
    hour: i64,
    mint: &str,
) -> Result<Option<Vec<TransferRow>>> {
    read_mint_opt(&transfers_path(dir, hour), TRANSFERS_MAGIC, mint)
}

/// Reads all transfers of a sealed hour (`Ok(vec![])` if absent).
pub fn read_all_transfers(dir: &Path, hour: i64) -> Result<Vec<TransferRow>> {
    Ok(read_all_transfers_opt(dir, hour)?.unwrap_or_default())
}

/// [`read_all_transfers`], `Ok(None)` when the file does not exist.
pub fn read_all_transfers_opt(dir: &Path, hour: i64) -> Result<Option<Vec<TransferRow>>> {
    read_all_opt(&transfers_path(dir, hour), TRANSFERS_MAGIC)
}

/// Reads all burns of one `mint` in a sealed hour (`Ok(vec![])` if absent).
pub fn read_burns_for_mint(dir: &Path, hour: i64, mint: &str) -> Result<Vec<BurnRow>> {
    Ok(read_burns_for_mint_opt(dir, hour, mint)?.unwrap_or_default())
}

/// Burns of one `mint` in one open + verify: `Ok(None)` when `burns.t2`
/// does not exist (not fetched yet), `Ok(Some(rows))` when it is present and
/// valid, an error when it is corrupt.
pub fn read_burns_for_mint_opt(dir: &Path, hour: i64, mint: &str) -> Result<Option<Vec<BurnRow>>> {
    read_mint_opt(&burns_path(dir, hour), BURNS_MAGIC, mint)
}

/// Reads all burns of a sealed hour (`Ok(vec![])` if absent).
pub fn read_all_burns(dir: &Path, hour: i64) -> Result<Vec<BurnRow>> {
    Ok(read_all_burns_opt(dir, hour)?.unwrap_or_default())
}

/// [`read_all_burns`], `Ok(None)` when the file does not exist.
pub fn read_all_burns_opt(dir: &Path, hour: i64) -> Result<Option<Vec<BurnRow>>> {
    read_all_opt(&burns_path(dir, hour), BURNS_MAGIC)
}

/// Returns whether a valid `burns.t2` already exists for `hour`.
pub fn burns_valid(dir: &Path, hour: i64) -> bool {
    let Ok(file) = File::open(burns_path(dir, hour)) else {
        return false;
    };
    read_table(&file, BURNS_MAGIC).is_ok()
}

/// Whether a valid `transfers.t2` exists for `hour`.
pub fn transfers_valid(dir: &Path, hour: i64) -> bool {
    let Ok(file) = File::open(transfers_path(dir, hour)) else {
        return false;
    };
    read_table(&file, TRANSFERS_MAGIC).is_ok()
}

/// The 20-byte footer of a sidecar file (`transfers.t2` or `burns.t2`),
/// `None` when absent or too short. It holds the table offset and CRC, so it
/// changes whenever the file's content does: a cheap fingerprint for the
/// snapshot manifest (one 20-byte read, no table decode).
pub fn sidecar_fingerprint(path: &Path) -> Option<[u8; FOOTER_LEN]> {
    let file = File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    if len < FOOTER_LEN as u64 {
        return None;
    }
    let mut footer = [0u8; FOOTER_LEN];
    file.read_exact_at(&mut footer, len - FOOTER_LEN as u64)
        .ok()?;
    Some(footer)
}

/// Reads transfers from a live transfer journal (`live/transfers/<hour>.jsonl.zst`),
/// optionally filtered to a single mint. Ignores a trailing incomplete zstd frame.
pub fn read_live_transfers(dir: &Path, hour: i64, mint: Option<&str>) -> Result<Vec<TransferRow>> {
    let path = live_transfers_path(dir, hour);
    let data = match fs::read(&path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
    };
    let mut out = Vec::new();
    let mut off = 0usize;
    while off < data.len() {
        let slice = &data[off..];
        let Ok(frame_len) = zstd::zstd_safe::find_frame_compressed_size(slice) else {
            break;
        };
        if frame_len == 0 || off + frame_len > data.len() {
            break;
        }
        let Ok(dec) = zstd::stream::read::Decoder::new(&slice[..frame_len]) else {
            break;
        };
        for line in BufReader::new(dec.take(MAX_CHUNK_BYTES)).lines() {
            let Ok(line) = line else { break };
            if line.is_empty() {
                continue;
            }
            let Ok(row) = serde_json::from_str::<TransferRow>(&line) else {
                continue;
            };
            if mint.is_none_or(|m| row.mint == m) {
                out.push(row);
            }
        }
        off += frame_len;
    }
    Ok(out)
}

/// Length of the valid prefix of a live transfer journal: its complete
/// zstd frames, up to the first incomplete or undecodable one.
fn live_valid_prefix(data: &[u8]) -> usize {
    let mut off = 0usize;
    while off < data.len() {
        let slice = &data[off..];
        let Ok(frame_len) = zstd::zstd_safe::find_frame_compressed_size(slice) else {
            break;
        };
        if frame_len == 0 || off + frame_len > data.len() {
            break;
        }
        if zstd::stream::read::Decoder::new(&slice[..frame_len])
            .and_then(|d| std::io::copy(&mut d.take(MAX_CHUNK_BYTES), &mut std::io::sink()))
            .is_err()
        {
            break;
        }
        off += frame_len;
    }
    off
}

/// Cuts every live transfer journal (`live/transfers/*.jsonl.zst`) to its
/// last complete frame, as `Journal::open` does for the trade journals: a
/// frame cut by a crash would otherwise hide every frame appended after it.
/// Called once at the collector's start, before any append. Returns the
/// journals cut.
pub fn repair_live_transfers(dir: &Path) -> Result<Vec<PathBuf>> {
    let tdir = dir.join("live").join(TRANSFERS_DIR);
    let Ok(rd) = fs::read_dir(&tdir) else {
        return Ok(Vec::new());
    };
    let mut cut = Vec::new();
    for e in rd.flatten() {
        let path = e.path();
        if !path.to_string_lossy().ends_with(".jsonl.zst") {
            continue;
        }
        let data = fs::read(&path).with_context(|| format!("read {}", path.display()))?;
        let valid = live_valid_prefix(&data);
        if valid < data.len() {
            let f = fs::OpenOptions::new().write(true).open(&path)?;
            f.set_len(valid as u64)?;
            f.sync_all()?;
            cut.push(path);
        }
    }
    Ok(cut)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn extract_pumpapi_transfers_filters_sol_stablecoins_and_self() {
        let row = json!({
            "signature": "sig1",
            "action": "transfer",
            "txSigner": "signer1",
            "block": 472_733_852u64,
            "timestamp": 1_795_392_000_012i64,
            "transfers": [
                {"from": "A", "to": "B", "amount": 0.01, "isSolana": true, "mint": NATIVE_SOL_MINT},
                {"from": "A", "to": "B", "amount": 5.0, "isSolana": false, "mint": USDC_MINT},
                {"from": "A", "to": "A", "amount": 10.0, "isSolana": false, "mint": "MINT1"},
                {"from": "A", "to": "B", "amount": 0.0, "isSolana": false, "mint": "MINT1"},
                {"from": "A", "to": "B", "amount": 8698.9, "isSolana": false, "mint": "MINT1"}
            ]
        });
        let got = extract_pumpapi_transfers(&row);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].mint, "MINT1");
        assert_eq!(got[0].from, "A");
        assert_eq!(got[0].to, "B");
        assert_eq!(got[0].amount, "8698.9");
        assert_eq!(got[0].slot, 472_733_852);
        assert_eq!(got[0].signature.as_deref(), Some("sig1"));
    }

    #[test]
    fn decode_sqd_burn_and_burn_checked() {
        // Burn (tag 8) of 76_960_000_000_000 raw units
        let mut d_burn = vec![8u8];
        d_burn.extend_from_slice(&76_960_000_000_000u64.to_le_bytes());
        let ix = json!({
            "programId": TOKEN_2022_PROGRAM,
            "transactionIndex": 42,
            "isCommitted": true,
            "accounts": ["ata1", "MINT_CAN", "OWNER1"],
            "data": bs58::encode(&d_burn).into_string()
        });
        let b = decode_sqd_burn_instruction(471_275_000, 1_795_000_000_000, &ix).unwrap();
        assert_eq!(b.mint, "MINT_CAN");
        assert_eq!(b.owner, "OWNER1");
        assert_eq!(b.amount_raw, 76_960_000_000_000);
        assert_eq!(b.tx_index, 42);

        // BurnChecked (tag 15) with decimals byte
        let mut d_checked = vec![15u8];
        d_checked.extend_from_slice(&1_370_000_000_000u64.to_le_bytes());
        d_checked.push(6u8);
        let ix2 = json!({
            "programId": SPL_TOKEN_PROGRAM,
            "transactionIndex": 7,
            "accounts": ["ata2", "MINT_CAN", "OWNER2"],
            "data": bs58::encode(&d_checked).into_string()
        });
        let b2 = decode_sqd_burn_instruction(471_275_001, 1_795_000_001_000, &ix2).unwrap();
        assert_eq!(b2.amount_raw, 1_370_000_000_000);
        assert_eq!(b2.owner, "OWNER2");
    }

    #[test]
    fn transfers_and_burns_round_trip_and_lookup_by_mint() {
        let dir = tempfile::tempdir().unwrap();
        let hour = 498_720;
        let rows = vec![
            TransferRow {
                slot: 20,
                time_ms: 2000,
                mint: "MINT_B".into(),
                from: "W1".into(),
                to: "W2".into(),
                amount: "12.5".into(),
                signer: Some("W1".into()),
                signature: Some("sigB".into()),
                kind: None,
            },
            TransferRow {
                slot: 10,
                time_ms: 1000,
                mint: "MINT_A".into(),
                from: "W2".into(),
                to: "W3".into(),
                amount: "100".into(),
                signer: None,
                signature: None,
                kind: None,
            },
        ];
        write_transfers_file(&transfers_path(dir.path(), hour), rows, 3).unwrap();
        let a = read_transfers_for_mint(dir.path(), hour, "MINT_A").unwrap();
        assert_eq!(a.len(), 1);
        assert_eq!(a[0].amount, "100");
        assert!(
            read_transfers_for_mint(dir.path(), hour, "MINT_Z")
                .unwrap()
                .is_empty()
        );
        assert_eq!(read_all_transfers(dir.path(), hour).unwrap().len(), 2);

        let burns = vec![BurnRow {
            slot: 30,
            block_time_ms: 3000,
            tx_index: 5,
            mint: "MINT_A".into(),
            owner: "W3".into(),
            amount_raw: 50_000_000,
        }];
        write_burns_file(&burns_path(dir.path(), hour), 10, 30, burns, 3).unwrap();
        assert!(burns_valid(dir.path(), hour));
        let ba = read_burns_for_mint(dir.path(), hour, "MINT_A").unwrap();
        assert_eq!(ba.len(), 1);
        assert_eq!(ba[0].amount_raw, 50_000_000);
        assert_eq!(read_all_burns(dir.path(), hour).unwrap().len(), 1);
    }

    /// A hop the provider also sent as a transfer is kept once (the
    /// provider's, unmarked); a hop given twice once; the others stay, in
    /// the file with their marker.
    #[test]
    fn router_hops_repeating_a_transfer_are_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let hop = |slot: u64, amount: &str| TransferRow {
            kind: Some(crate::router_hops::KIND.into()),
            ..tr("M", slot, amount)
        };
        let rows = vec![
            tr("M", 1, "5.0"),
            hop(1, "5"),
            hop(1, "4.9"),
            hop(2, "7"),
            hop(2, "7"),
        ];
        let path = transfers_path(dir.path(), 7);
        write_transfers_file(&path, rows, 3).unwrap();
        let got = read_transfers_for_mint(dir.path(), 7, "M").unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(
            (got[0].amount.as_str(), got[0].kind.as_deref()),
            ("5.0", None)
        );
        assert_eq!(
            (got[1].amount.as_str(), got[1].kind.as_deref()),
            ("7", Some("routerHop"))
        );
        // A relanded transaction (same signature, another slot): its hop
        // stays.
        let mut rows = vec![tr("M", 1, "5"), hop(1, "5"), hop(1, "5")];
        rows[2].slot = 3;
        drop_duplicate_hops(&mut rows);
        assert_eq!(
            rows.iter()
                .map(|r| (r.slot, r.kind.is_some()))
                .collect::<Vec<_>>(),
            [(1, false), (3, true)]
        );
        // An old reader's row (no `kind`) still reads.
        let old: TransferRow = serde_json::from_str(
            r#"{"slot":1,"time_ms":2,"mint":"M","from":"a","to":"b","amount":"1"}"#,
        )
        .unwrap();
        assert_eq!(old.kind, None);
    }

    fn tr(mint: &str, slot: u64, amount: &str) -> TransferRow {
        TransferRow {
            slot,
            time_ms: slot as i64 * 400,
            mint: mint.into(),
            from: "W1".into(),
            to: "W2".into(),
            amount: amount.into(),
            signer: None,
            signature: Some(format!("sig{slot}")),
            kind: None,
        }
    }

    /// A damaged chunk fails the reads of its mint only; the table (and
    /// the other mints) stay readable: a read never checks the whole file.
    #[test]
    fn a_damaged_chunk_fails_only_its_mint() {
        let dir = tempfile::tempdir().unwrap();
        let hour = 498_720;
        let path = transfers_path(dir.path(), hour);
        write_transfers_file(&path, vec![tr("MINT_A", 1, "1"), tr("MINT_B", 2, "2")], 3).unwrap();
        let file = File::open(&path).unwrap();
        let table = read_table(&file, TRANSFERS_MAGIC).unwrap();
        drop(file);
        // MINT_A's chunk is the first one: flip one of its bytes.
        let (off, _, _) = table.chunks[0];
        let mut bytes = fs::read(&path).unwrap();
        bytes[off as usize + 4] ^= 0xFF;
        fs::write(&path, &bytes).unwrap();
        let e = read_transfers_for_mint(dir.path(), hour, "MINT_A").unwrap_err();
        assert!(format!("{e:#}").contains("chunk CRC"), "{e:#}");
        assert_eq!(
            read_transfers_for_mint(dir.path(), hour, "MINT_B").unwrap()[0].amount,
            "2"
        );
        assert!(transfers_valid(dir.path(), hour));
        assert!(read_all_transfers(dir.path(), hour).is_err());
        // The table damaged: every read fails, none reads garbage.
        let n = bytes.len();
        bytes[n - FOOTER_LEN - 2] ^= 0xFF;
        fs::write(&path, &bytes).unwrap();
        let e = read_transfers_for_mint(dir.path(), hour, "MINT_B").unwrap_err();
        assert!(format!("{e:#}").contains("table CRC"), "{e:#}");
        assert!(!transfers_valid(dir.path(), hour));
    }

    /// A table naming chunks past the table, or more chunks than it lists,
    /// is refused (no panic, no read out of the file).
    #[test]
    fn out_of_bounds_tables_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, table: &Table| -> PathBuf {
            let p = dir.path().join(name);
            let body = zstd::bulk::compress(&serde_json::to_vec(table).unwrap(), 3).unwrap();
            let mut b = vec![0u8; 8];
            b.extend_from_slice(&body);
            b.extend_from_slice(TRANSFERS_MAGIC);
            b.push(FORMAT_VERSION);
            b.extend_from_slice(&8u64.to_le_bytes());
            b.extend_from_slice(&crc32fast::hash(&body).to_le_bytes());
            fs::write(&p, b).unwrap();
            p
        };
        let past_table = write(
            "a.t2",
            &Table {
                chunks: vec![(4, 100, 0)],
                mints: vec![("M".into(), 0, 1)],
                slot_min: 0,
                slot_max: 0,
                total_rows: 1,
            },
        );
        let e = read_mint_opt::<TransferRow>(&past_table, TRANSFERS_MAGIC, "M").unwrap_err();
        assert!(format!("{e:#}").contains("chunk out of bounds"), "{e:#}");
        let too_many = write(
            "b.t2",
            &Table {
                chunks: vec![(0, 8, 0)],
                mints: vec![("M".into(), 0, u32::MAX)],
                slot_min: 0,
                slot_max: 0,
                total_rows: 1,
            },
        );
        let e = read_mint_opt::<TransferRow>(&too_many, TRANSFERS_MAGIC, "M").unwrap_err();
        assert!(
            format!("{e:#}").contains("mint chunks out of bounds"),
            "{e:#}"
        );
    }

    /// `read_burns_for_mint_opt`: `None` without a file, `Some(empty)` for a
    /// mint absent from a present file; the fingerprint follows the content.
    #[test]
    fn burns_opt_and_fingerprints() {
        let dir = tempfile::tempdir().unwrap();
        let hour = 498_721;
        assert_eq!(
            read_burns_for_mint_opt(dir.path(), hour, "M").unwrap(),
            None
        );
        assert_eq!(sidecar_fingerprint(&burns_path(dir.path(), hour)), None);
        write_burns_file(&burns_path(dir.path(), hour), 1, 9, Vec::new(), 3).unwrap();
        assert_eq!(
            read_burns_for_mint_opt(dir.path(), hour, "M").unwrap(),
            Some(Vec::new())
        );
        let empty = sidecar_fingerprint(&burns_path(dir.path(), hour)).unwrap();
        let b = BurnRow {
            slot: 5,
            block_time_ms: 5_000,
            tx_index: 1,
            mint: "M".into(),
            owner: "O".into(),
            amount_raw: 7,
        };
        write_burns_file(&burns_path(dir.path(), hour), 1, 9, vec![b.clone()], 3).unwrap();
        assert_eq!(
            read_burns_for_mint_opt(dir.path(), hour, "M").unwrap(),
            Some(vec![b])
        );
        assert_ne!(
            sidecar_fingerprint(&burns_path(dir.path(), hour)).unwrap(),
            empty
        );
    }

    /// A frame cut by a crash (the journal's tail) is ignored, the frames
    /// before it read; the mint filter applies.
    #[test]
    fn live_transfers_ignore_a_truncated_last_frame() {
        let dir = tempfile::tempdir().unwrap();
        let hour = 498_722;
        append_live_transfers(dir.path(), hour, &[tr("A", 1, "1"), tr("B", 2, "2")]).unwrap();
        append_live_transfers(dir.path(), hour, &[tr("A", 3, "3")]).unwrap();
        let path = live_transfers_path(dir.path(), hour);
        let whole = fs::read(&path).unwrap();
        append_live_transfers(dir.path(), hour, &[tr("A", 4, "4")]).unwrap();
        let mut bytes = fs::read(&path).unwrap();
        bytes.truncate(whole.len() + (bytes.len() - whole.len()) / 2);
        fs::write(&path, &bytes).unwrap();
        let got = read_live_transfers(dir.path(), hour, Some("A")).unwrap();
        assert_eq!(got.iter().map(|t| t.slot).collect::<Vec<_>>(), vec![1, 3]);
        assert_eq!(
            read_live_transfers(dir.path(), hour, None).unwrap().len(),
            3
        );
        assert!(
            read_live_transfers(dir.path(), hour + 1, None)
                .unwrap()
                .is_empty()
        );
    }

    /// A frame cut by a crash, then more frames appended: the start repair
    /// cuts the journal to its complete frames, so the later ones are read.
    #[test]
    fn repair_cuts_a_torn_frame_so_later_appends_are_read() {
        let dir = tempfile::tempdir().unwrap();
        let hour = 498_723;
        append_live_transfers(dir.path(), hour, &[tr("A", 1, "1")]).unwrap();
        let path = live_transfers_path(dir.path(), hour);
        let whole = fs::read(&path).unwrap().len();
        append_live_transfers(dir.path(), hour, &[tr("A", 2, "2")]).unwrap();
        let mut bytes = fs::read(&path).unwrap();
        bytes.truncate(whole + 3);
        fs::write(&path, &bytes).unwrap();
        assert_eq!(
            repair_live_transfers(dir.path()).unwrap(),
            vec![path.clone()]
        );
        assert_eq!(fs::read(&path).unwrap().len(), whole);
        append_live_transfers(dir.path(), hour, &[tr("A", 3, "3")]).unwrap();
        let got = read_live_transfers(dir.path(), hour, None).unwrap();
        assert_eq!(got.iter().map(|t| t.slot).collect::<Vec<_>>(), vec![1, 3]);
        // Nothing to cut any more.
        assert!(repair_live_transfers(dir.path()).unwrap().is_empty());
    }

    #[test]
    fn transfer_identity_ignores_time_and_signer() {
        let a = tr("A", 1, "1");
        let mut b = a.clone();
        b.time_ms += 1;
        b.signer = Some("S".into());
        assert_eq!(a.dedup_key(), b.dedup_key());
        b.amount = "2".into();
        assert_ne!(a.dedup_key(), b.dedup_key());
    }
}
