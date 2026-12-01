//! Transactions of the stored provider rows: a per-hour transaction id that
//! outlives the signatures (`sigs.bin` is kept 2 h), in `tx.t2`.
//!
//! Every row of an hour gets `id`, the provider line of the first row of its
//! transaction in the hour: rows (and so all their operations and pool
//! events) with the same `(hour, id)` are the same transaction, and a row
//! whose `id` is its own `line` opens its transaction. The rows are grouped
//! by `(signature, slot)` when they have a signature (sealing, live journal,
//! archive), else by `(slot, txIndex)` of `order.t2` (hours sealed without
//! signatures, once ordered). A row with neither has [`NO_TX_ID`]. The slot
//! is part of the key: after a skipped slot the provider may send a
//! transaction twice, the phantom row of the skipped slot then the copy
//! that landed in a later slot (same signature); they are two
//! transactions here, so the copy never takes the phantom's id.
//!
//! `before` places the row in its transaction in provider order: the
//! provider positions taken by the earlier lines of the transaction (each
//! line takes one for its pool event, then one per `breakdown` operation, at
//! least one). The position of the row's pool event is `before`, of its
//! operation `op` is `before + 1 + op` ([`op_tx`]). This is the provider's order, which groups events
//! by type (transfers, trades, liquidity, fees): readers prefer the chain's
//! `eventIndex` when `order.t2` knows the row.
//!
//! The live open hour assigns the same ids with [`Assigner`], in line order,
//! so a trade delivered live and read back once sealed has the same `id`
//! (except rows at the very start of an hour that the sealer drops as
//! already in the previous hour's archive). A row joins an earlier row of
//! its transaction only within [`WINDOW`] lines.
//!
//! File layout, indexed by row number like `order.t2` (unchanged by the
//! re-cut of `upgrade-hours`): zstd frames of 4 096 rows (per row its source;
//! for grouped rows `line - id`, 0 for the first row of a transaction, then
//! `before`, varints), statistics, frame table, footer (revision, rows,
//! magic `THPTXI1`). Most transactions have one row: ~0.1 byte per row.
use crate::{
    order::{Sig, get_varint, pack, put_varint},
    thp2::{decompress_frame, rename_durable, sync_dir},
};
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use sha2::Digest;
use std::{collections::HashMap, fs::File, io::Write, os::unix::fs::FileExt, path::Path};

/// File name of the transactions of an hour, in its directory.
pub const TX_FILE: &str = "tx.t2";
/// `id` of a row whose transaction is unknown.
pub const NO_TX_ID: u32 = u32::MAX;
const CHUNK_ROWS: u32 = 4096;
const MAX_CHUNK_ROWS: u32 = 1 << 15;
const MAGIC: &[u8; 8] = b"THPTXI1\0";
const TAIL: usize = 32 + 4 + 4 + 4 + 8 + 4 + 4 + 8;

/// How a row was grouped (`RowTx::source`).
pub mod source {
    /// No signature and no known chain order: `id` is `NO_TX_ID`.
    pub const UNKNOWN: u8 = 0;
    /// By its signature.
    pub const SIGNATURE: u8 = 1;
    /// By `(slot, txIndex)` of `order.t2`.
    pub const CHAIN: u8 = 2;
}

/// The transaction of one row: `back` lines after its first row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowTx {
    pub back: u32,
    pub before: u16,
    pub source: u8,
}
impl RowTx {
    pub const UNKNOWN: RowTx = RowTx {
        back: 0,
        before: 0,
        source: source::UNKNOWN,
    };
    pub fn known(&self) -> bool {
        self.source != source::UNKNOWN
    }
    /// The transaction id of the row of provider line `line`.
    pub fn id(&self, line: u64) -> u32 {
        match line.checked_sub(u64::from(self.back)) {
            Some(id) if self.known() => u32::try_from(id).unwrap_or(NO_TX_ID),
            _ => NO_TX_ID,
        }
    }
}

/// Provider positions a row takes in its transaction: one for its pool
/// event, then one per `breakdown` operation (at least one).
pub fn width(row: &Value) -> u16 {
    let ops = row
        .get("breakdown")
        .and_then(Value::as_array)
        .map_or(0, Vec::len)
        .clamp(1, usize::from(u16::MAX) - 1);
    ops as u16 + 1
}

/// What groups a row with the others of its transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxKey {
    /// Provider line (arrival order).
    pub line: u64,
    pub signature: Option<Sig>,
    /// The row's `block` (slot): rows of one signature group by slot too.
    pub slot: Option<u64>,
    /// `(slot, txIndex)` from `order.t2`.
    pub chain: Option<(u64, u32)>,
    pub width: u16,
}
impl TxKey {
    /// Keys of a row as stored or journaled (`signature` present when kept).
    pub fn of(row: &Value) -> TxKey {
        TxKey {
            line: row
                .get("_archiveLine")
                .or_else(|| row.get("_liveLine"))
                .and_then(Value::as_u64)
                .unwrap_or(u64::MAX),
            signature: row
                .get("signature")
                .and_then(Value::as_str)
                .and_then(signature),
            slot: row.get("block").and_then(Value::as_u64),
            chain: None,
            width: width(row),
        }
    }
}

/// A base58 signature of 64 bytes, not all zero.
pub fn signature(s: &str) -> Option<Sig> {
    let raw = bs58::decode(s).into_vec().ok()?;
    let sig: Sig = raw.try_into().ok()?;
    sig.iter().any(|b| *b != 0).then_some(sig)
}

/// Lines after a transaction's first row within which a row still joins it
/// (by signature or chain position). Bounds the memory of the live index
/// (a few MB per open hour); a provider sends the rows of one transaction
/// together, milliseconds apart. Sealing applies the same rule.
pub const WINDOW: u64 = 1 << 16;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum GroupKey {
    /// First 16 bytes of the signature (ed25519: uniformly random), and the
    /// row's slot (`u64::MAX` when it has none).
    Sig(u128, u64),
    Chain(u64, u32),
}

/// Assigns ids to rows given in provider line order (the live journal, or
/// [`assign`]): a transaction's id is the line of its first row.
#[derive(Default)]
pub struct Assigner {
    by_key: HashMap<GroupKey, u32>,
    /// Per id: provider positions taken so far.
    used: HashMap<u32, u16>,
    /// Keys by first line, oldest first, forgotten after [`WINDOW`] lines.
    recent: std::collections::VecDeque<(u32, GroupKey)>,
}
impl Assigner {
    pub fn add(&mut self, k: &TxKey) -> RowTx {
        let Ok(line) = u32::try_from(k.line) else {
            return RowTx::UNKNOWN;
        };
        if line == NO_TX_ID {
            return RowTx::UNKNOWN;
        }
        while let Some(&(first, key)) = self.recent.front()
            && u64::from(first) + WINDOW <= u64::from(line)
        {
            self.recent.pop_front();
            if let Some(id) = self.by_key.remove(&key) {
                self.used.remove(&id);
            }
        }
        let sig = k.signature.map(|s| {
            GroupKey::Sig(
                u128::from_le_bytes(s[..16].try_into().unwrap()),
                k.slot.unwrap_or(u64::MAX),
            )
        });
        let chain = k.chain.map(|(s, t)| GroupKey::Chain(s, t));
        let (id, source) = match (
            sig.and_then(|s| self.by_key.get(&s).copied()),
            chain.and_then(|c| self.by_key.get(&c).copied()),
        ) {
            (Some(id), _) => (id, source::SIGNATURE),
            (None, Some(id)) if sig.is_none() => (id, source::CHAIN),
            _ if sig.is_some() => (line, source::SIGNATURE),
            _ if chain.is_some() => (line, source::CHAIN),
            _ => return RowTx::UNKNOWN,
        };
        for key in [sig, chain].into_iter().flatten() {
            if let std::collections::hash_map::Entry::Vacant(e) = self.by_key.entry(key) {
                e.insert(id);
                self.recent.push_back((id, key));
            }
        }
        let used = self.used.entry(id).or_default();
        let before = *used;
        *used = before.saturating_add(k.width);
        RowTx {
            back: line - id,
            before,
            source,
        }
    }
}

/// Ids of rows indexed by row number (any line order): rows are taken in
/// `(line, row number)` order.
pub fn assign(keys: &[TxKey]) -> Vec<RowTx> {
    let mut by_line: Vec<usize> = (0..keys.len()).collect();
    by_line.sort_by_key(|&i| (keys[i].line, i));
    let mut a = Assigner::default();
    let mut out = vec![RowTx::UNKNOWN; keys.len()];
    for i in by_line {
        out[i] = a.add(&keys[i]);
    }
    out
}

/// Counts of an hour's ids, kept in the file.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxStats {
    pub rows: u64,
    pub by_signature: u64,
    pub by_chain: u64,
    pub unknown: u64,
    pub transactions: u64,
    /// Transactions with more than one row (routes, bundles).
    pub multi_row_transactions: u64,
}
/// Counts of `rows` (indexed by row number) of rows of lines `lines`.
pub fn stats(rows: &[RowTx], lines: impl Iterator<Item = u64>) -> TxStats {
    let mut s = TxStats {
        rows: rows.len() as u64,
        ..Default::default()
    };
    let mut multi = std::collections::HashSet::new();
    for (r, line) in rows.iter().zip(lines) {
        match r.source {
            source::SIGNATURE => s.by_signature += 1,
            source::CHAIN => s.by_chain += 1,
            _ => s.unknown += 1,
        }
        if r.known() && r.back == 0 {
            s.transactions += 1;
        } else if r.known() {
            multi.insert(r.id(line));
        }
    }
    s.multi_row_transactions = multi.len() as u64;
    s
}

/// What `tx.t2` is bound to: the hour's rows (as `order_revision`).
pub fn tx_revision(name: &str, rows: u64, receipt: &str) -> [u8; 32] {
    sha2::Sha256::digest(format!("tx1:{name}:{rows}:{receipt}")).into()
}

fn encode_chunk(rows: &[RowTx]) -> Result<Vec<u8>> {
    let mut b = Vec::with_capacity(rows.len() * 3 + 4);
    b.extend((rows.len() as u32).to_le_bytes());
    b.extend(rows.iter().map(|r| r.source));
    for r in rows.iter().filter(|r| r.known()) {
        put_varint(&mut b, u64::from(r.back));
    }
    for r in rows.iter().filter(|r| r.known()) {
        put_varint(&mut b, u64::from(r.before));
    }
    pack(&b)
}

fn decode_chunk(raw: &[u8], expect: usize) -> Result<Vec<RowTx>> {
    let n = u32::from_le_bytes(raw.get(..4).context("tx chunk")?.try_into()?) as usize;
    ensure!(n == expect, "tx chunk rows");
    let sources = raw.get(4..4 + n).context("tx chunk sources")?;
    let mut at = 4 + n;
    let mut out: Vec<RowTx> = Vec::with_capacity(n);
    for &s in sources {
        if s == source::UNKNOWN {
            out.push(RowTx::UNKNOWN);
            continue;
        }
        out.push(RowTx {
            back: u32::try_from(get_varint(raw, &mut at)?).context("tx back")?,
            before: 0,
            source: s,
        });
    }
    for r in out.iter_mut().filter(|r| r.known()) {
        r.before = u16::try_from(get_varint(raw, &mut at)?)?;
    }
    ensure!(at == raw.len(), "tx chunk trailing bytes");
    Ok(out)
}

/// Writes `tx.t2` for an hour (`rows` indexed by row number) under a
/// temporary name, synced, then renamed into `hdir`. Returns its size.
pub fn write_tx_file(
    hdir: &Path,
    revision: [u8; 32],
    rows: &[RowTx],
    stats: &TxStats,
) -> Result<u64> {
    let tmp = hdir.join(format!("{TX_FILE}.tmp"));
    let mut f = std::io::BufWriter::new(File::create(&tmp)?);
    let mut off = 0u64;
    let mut table = Vec::new();
    for chunk in rows.chunks(CHUNK_ROWS as usize) {
        let c = encode_chunk(chunk)?;
        f.write_all(&c)?;
        table.extend(off.to_le_bytes());
        table.extend((c.len() as u32).to_le_bytes());
        off += c.len() as u64;
    }
    let s = pack(serde_json::to_string(stats)?.as_bytes())?;
    f.write_all(&s)?;
    let (s_off, s_len) = (off, s.len() as u32);
    off += s.len() as u64;
    f.write_all(&table)?;
    let mut tail = Vec::with_capacity(TAIL + 8);
    tail.extend(revision);
    tail.extend((rows.len() as u32).to_le_bytes());
    tail.extend(CHUNK_ROWS.to_le_bytes());
    tail.extend((rows.len().div_ceil(CHUNK_ROWS as usize) as u32).to_le_bytes());
    tail.extend(s_off.to_le_bytes());
    tail.extend(s_len.to_le_bytes());
    tail.extend((table.len() as u32).to_le_bytes());
    tail.extend(off.to_le_bytes());
    tail.extend(MAGIC);
    f.write_all(&tail)?;
    let f = f.into_inner().map_err(|e| e.into_error())?;
    f.sync_all()?;
    let bytes = f.metadata()?.len();
    drop(f);
    rename_durable(&tmp, &hdir.join(TX_FILE))?;
    sync_dir(hdir)?;
    Ok(bytes)
}

/// An opened `tx.t2`: its frame table in memory, frames read on demand.
pub struct TxFile {
    pub revision: [u8; 32],
    pub rows: u32,
    chunk_rows: u32,
    chunks: Vec<(u64, u32)>,
    stats: (u64, u32),
    file: File,
    len: u64,
}
impl TxFile {
    /// `Ok(None)` when the hour has no `tx.t2`.
    pub fn open(hdir: &Path) -> Result<Option<TxFile>> {
        let file = match File::open(hdir.join(TX_FILE)) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let len = file.metadata()?.len();
        ensure!(len >= (TAIL + 8) as u64, "tx file too short");
        let mut tail = vec![0; TAIL + 8];
        file.read_exact_at(&mut tail, len - (TAIL + 8) as u64)?;
        ensure!(&tail[TAIL..] == MAGIC, "not a tx file");
        let u32_at = |i: usize| u32::from_le_bytes(tail[i..i + 4].try_into().unwrap());
        let u64_at = |i: usize| u64::from_le_bytes(tail[i..i + 8].try_into().unwrap());
        let revision: [u8; 32] = tail[..32].try_into()?;
        let (rows, chunk_rows, n) = (u32_at(32), u32_at(36), u64::from(u32_at(40)));
        let (s_off, s_len) = (u64_at(44), u32_at(52));
        let (table_len, table_off) = (u64::from(u32_at(56)), u64_at(60));
        ensure!(
            chunk_rows > 0
                && chunk_rows <= MAX_CHUNK_ROWS
                && n == u64::from(rows.div_ceil(chunk_rows)),
            "tx chunks"
        );
        ensure!(
            table_len == n * 12
                && table_off.checked_add(table_len) == Some(len - tail.len() as u64),
            "tx table"
        );
        let mut table = vec![0; table_len as usize];
        file.read_exact_at(&mut table, table_off)?;
        let chunks: Vec<(u64, u32)> = table
            .chunks_exact(12)
            .map(|c| {
                (
                    u64::from_le_bytes(c[..8].try_into().unwrap()),
                    u32::from_le_bytes(c[8..].try_into().unwrap()),
                )
            })
            .collect();
        let inside = |o: u64, l: u32| o.checked_add(u64::from(l)).is_some_and(|e| e <= table_off);
        ensure!(
            chunks.iter().all(|&(o, l)| inside(o, l)) && inside(s_off, s_len),
            "tx frame bounds"
        );
        Ok(Some(TxFile {
            revision,
            rows,
            chunk_rows,
            chunks,
            stats: (s_off, s_len),
            file,
            len,
        }))
    }
    /// The hour's file when it was computed for its current rows.
    pub fn current(dir: &Path, row: &crate::thp2::HourRow) -> Result<Option<TxFile>> {
        let rev = tx_revision(&row.name, row.rows, &row.receipt);
        Ok(TxFile::open(&dir.join("hours").join(&row.name))?
            .filter(|f| f.revision == rev && u64::from(f.rows) == row.rows))
    }
    pub fn bytes(&self) -> u64 {
        self.len
    }
    pub fn stats(&self) -> Result<TxStats> {
        let mut s = vec![0; self.stats.1 as usize];
        self.file.read_exact_at(&mut s, self.stats.0)?;
        Ok(serde_json::from_slice(&decompress_frame(&s)?)?)
    }
    /// Rows `k * chunk_rows ..` of the hour.
    pub fn chunk(&self, k: u32) -> Result<Vec<RowTx>> {
        let &(off, len) = self.chunks.get(k as usize).context("tx chunk")?;
        let mut c = vec![0; len as usize];
        self.file.read_exact_at(&mut c, off)?;
        let start = k * self.chunk_rows;
        let n = self.chunk_rows.min(self.rows - start) as usize;
        decode_chunk(&decompress_frame(&c)?, n)
    }
    /// Every row of the hour.
    pub fn all(&self) -> Result<Vec<RowTx>> {
        let mut out = Vec::with_capacity(self.rows as usize);
        for k in 0..self.chunks.len() as u32 {
            out.extend(self.chunk(k)?);
        }
        Ok(out)
    }
}

/// Reads the transactions of chosen rows of an hour, frame by frame (cached).
pub struct TxReader {
    file: TxFile,
    cache: HashMap<u32, Vec<RowTx>>,
}
impl TxReader {
    pub fn new(file: TxFile) -> Self {
        TxReader {
            file,
            cache: HashMap::new(),
        }
    }
    /// Transaction of row `row`; unknown beyond the file's rows.
    pub fn get(&mut self, row: u32) -> Result<RowTx> {
        if row >= self.file.rows {
            return Ok(RowTx::UNKNOWN);
        }
        let k = row / self.file.chunk_rows;
        if !self.cache.contains_key(&k) {
            if self.cache.len() >= 256 {
                self.cache.clear();
            }
            self.cache.insert(k, self.file.chunk(k)?);
        }
        Ok(self.cache[&k][(row - k * self.file.chunk_rows) as usize])
    }
}

/// True when the hour has no current `tx.t2` but could get one from its
/// stored signatures or its current `order.t2` ([`derive_hour`]).
pub fn needs_derive(dir: &Path, row: &crate::thp2::HourRow) -> bool {
    !TxFile::current(dir, row).is_ok_and(|f| f.is_some())
        && (row.sig_bytes > 0 || crate::order::hour::has_current_order(dir, row, true))
}

/// `(id, index, flags)` of one operation of a row of provider line `line`:
/// `op` is its breakdown index, `None` for the row's pool event. `index` is
/// the chain's event rank when `order` (the row's `order.t2` entry) knows
/// it, else the provider position (the row's pool event first, then its
/// operations). `flags`: `funrun_proto::columns::tx_flags`.
pub fn op_tx(
    t: &RowTx,
    line: u64,
    op: Option<usize>,
    order: Option<&crate::order::RowOrder>,
) -> (u32, u16, u8) {
    use funrun_proto::columns::tx_flags;
    if !t.known() {
        return (NO_TX_ID, u16::MAX, tx_flags::UNKNOWN);
    }
    let group = if t.source == source::SIGNATURE {
        tx_flags::BY_SIGNATURE
    } else {
        tx_flags::BY_CHAIN
    };
    let chain = order
        .filter(|o| o.known())
        .map(|o| o.event_of(op.unwrap_or(usize::MAX)))
        .filter(|e| *e != crate::order::NO_EVENT);
    match chain {
        Some(e) => (t.id(line), e, group | tx_flags::CHAIN_INDEX),
        None => {
            let at = op.map_or(0, |k| 1 + k.min(usize::from(u16::MAX)) as u32);
            let index = u16::try_from(u32::from(t.before) + at).unwrap_or(u16::MAX - 1);
            (t.id(line), index, group | tx_flags::PROVIDER_INDEX)
        }
    }
}

/// Names of `tx_flags`, as `TxFlag` of the functions SDK.
pub fn flag_names(flags: u8) -> Vec<&'static str> {
    use funrun_proto::columns::tx_flags as f;
    [
        (f::BY_SIGNATURE, "bySignature"),
        (f::BY_CHAIN, "byChain"),
        (f::CHAIN_INDEX, "chainIndex"),
        (f::PROVIDER_INDEX, "providerIndex"),
        (f::UNKNOWN, "unknown"),
    ]
    .iter()
    .filter(|(b, _)| flags & b != 0)
    .map(|(_, n)| *n)
    .collect()
}

/// The `tx` object of an operation in the JSON API: `id` (`null` when
/// unknown), `index`, `flags`.
pub fn op_json(
    t: &RowTx,
    line: u64,
    op: Option<usize>,
    order: Option<&crate::order::RowOrder>,
) -> Value {
    let (id, index, flags) = op_tx(t, line, op, order);
    let known = id != NO_TX_ID;
    serde_json::json!({"id": known.then_some(id), "index": known.then_some(index),
        "flags": flag_names(flags)})
}

/// Computes the ids of a sealed hour from its stored rows (signatures of
/// `sigs.bin` when kept) and its current `order.t2`, and installs `tx.t2`.
/// `Ok(None)` when the hour is gone, or when neither source groups a row
/// (nothing written: the hour stays without transactions).
pub fn derive_hour(dir: &Path, hour: i64) -> Result<Option<TxStats>> {
    derive_hour_with(dir, hour, &mut |_| None)
}

/// [`derive_hour`], with `signature` giving the signature of a stored row
/// that has none (e.g. from the hour's provider archive).
pub fn derive_hour_with(
    dir: &Path,
    hour: i64,
    signature: &mut dyn FnMut(&Value) -> Option<Sig>,
) -> Result<Option<TxStats>> {
    let mut store = crate::thp2::Store::open(dir)?;
    let Some(files) = store.hour_files(hour)? else {
        return Ok(None);
    };
    let n_rows = files.row.rows as usize;
    let mut keys: Vec<Option<(TxKey, Option<u64>)>> = vec![None; n_rows];
    for b in &files.blocks {
        let (start, block) = store.block(hour, b.id)?;
        for (k, r) in block.iter().enumerate() {
            let n = start as usize + k;
            ensure!(n < n_rows, "row out of hour");
            let mut k = TxKey::of(r);
            if k.signature.is_none() {
                k.signature = signature(r);
            }
            keys[n] = Some((k, r.get("block").and_then(Value::as_u64)));
        }
    }
    let keys: Vec<(TxKey, Option<u64>)> = keys
        .into_iter()
        .collect::<Option<_>>()
        .context("rows of the hour are not numbered contiguously")?;
    let hdir = dir.join("hours").join(&files.row.name);
    let rev = crate::order::order_revision(&files.row.name, files.row.rows, &files.row.receipt);
    let mut order = crate::order::OrderFile::open_hour(dir, &files.row.name)?
        .filter(|f| f.revision == rev && f.rows as usize == n_rows)
        .map(crate::order::OrderReader::new);
    let mut out = Vec::with_capacity(n_rows);
    for (n, (mut k, slot)) in keys.into_iter().enumerate() {
        if let (Some(o), Some(s)) = (order.as_mut(), slot) {
            let ro = o.get(n as u32)?;
            if ro.known() {
                k.chain = Some((s, ro.tx));
            }
        }
        out.push(k);
    }
    let keys = out;
    let rows = assign(&keys);
    let st = stats(&rows, keys.iter().map(|k| k.line));
    if st.unknown == st.rows {
        return Ok(None);
    }
    // As `order_loaded`: the hour repaired or removed while its rows were
    // read gets no file, and one installed meanwhile is taken back.
    let still = |store: &crate::thp2::Store| -> Result<bool> {
        Ok(crate::thp2::hour_row(&store.db, hour)?
            .is_some_and(|r| crate::order::order_revision(&r.name, r.rows, &r.receipt) == rev))
    };
    if !still(&store)? || !hdir.is_dir() {
        return Ok(None);
    }
    write_tx_file(
        &hdir,
        tx_revision(&files.row.name, files.row.rows, &files.row.receipt),
        &rows,
        &st,
    )?;
    if !still(&store)? {
        std::fs::remove_file(hdir.join(TX_FILE)).ok();
        return Ok(None);
    }
    Ok(Some(st))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(line: u64, sig: Option<u8>, chain: Option<(u64, u32)>, width: u16) -> TxKey {
        TxKey {
            line,
            signature: sig.map(|s| [s; 64]),
            slot: Some(7),
            chain,
            width,
        }
    }

    #[test]
    fn rows_of_one_signature_share_an_id_in_first_line_order() {
        // Row numbers follow (mint, line), not lines.
        let keys = vec![
            key(5, Some(2), None, 2),
            key(1, Some(1), None, 3),
            key(3, Some(1), None, 2),
            key(9, None, None, 2),
            key(7, None, Some((10, 4)), 2),
            key(8, None, Some((10, 4)), 2),
        ];
        let r = assign(&keys);
        let id = |i: usize| r[i].id(keys[i].line);
        assert_eq!((id(1), r[1].before), (1, 0));
        assert_eq!((id(2), r[2].before), (1, 3));
        assert_eq!((id(0), r[0].before), (5, 0));
        assert_eq!((r[3], id(3)), (RowTx::UNKNOWN, NO_TX_ID));
        assert_eq!((id(4), r[4].source), (7, source::CHAIN));
        assert_eq!((id(5), r[5].before), (7, 2));
        let s = stats(&r, keys.iter().map(|k| k.line));
        assert_eq!(
            (s.transactions, s.multi_row_transactions, s.unknown),
            (3, 2, 1)
        );
    }

    /// A skipped slot: the provider's phantom row (slot 100) and the copy
    /// that landed at slot 180, same signature, are two transactions; rows
    /// of one signature at one slot (two pools, two operations) stay one.
    #[test]
    fn one_signature_at_two_slots_is_two_transactions() {
        let at = |line: u64, slot: Option<u64>| TxKey {
            slot,
            ..key(line, Some(9), None, 2)
        };
        let keys = vec![
            at(10, Some(100)),
            at(11, Some(100)),
            at(40, Some(180)),
            at(41, Some(180)),
            at(50, None),
        ];
        let r = assign(&keys);
        let id = |i: usize| r[i].id(keys[i].line);
        assert_eq!([id(0), id(1), id(2), id(3), id(4)], [10, 10, 40, 40, 50]);
        assert_eq!([r[1].before, r[2].before, r[3].before], [2, 0, 2]);
        let s = stats(&r, keys.iter().map(|k| k.line));
        assert_eq!((s.transactions, s.multi_row_transactions), (3, 2));
    }

    #[test]
    fn live_assignment_in_line_order_matches_the_sealed_one() {
        // Signature i / 3 % 251 + 1: lines 3 apart join, lines 753 apart too,
        // unless more than WINDOW apart.
        let keys: Vec<TxKey> = (0..200_000u64)
            .map(|i| key(i, Some((i / 3 % 251) as u8 + 1), None, 2))
            .collect();
        let mut live = Assigner::default();
        let a: Vec<RowTx> = keys.iter().map(|k| live.add(k)).collect();
        let mut shuffled: Vec<TxKey> = keys.clone();
        shuffled.reverse();
        let mut b = assign(&shuffled);
        b.reverse();
        assert_eq!(a, b);
        // Within the window, every 753 lines: same transaction.
        assert_eq!(a[753].id(753), 0);
        assert_eq!(a[753].before, 6);
        // Past it, a new one.
        let w = WINDOW as usize;
        let first = (w / 753 + 1) * 753;
        assert_eq!(a[first].id(first as u64), first as u32);
    }

    #[test]
    fn the_file_round_trips_and_is_bound_to_its_rows() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let keys: Vec<TxKey> = (0..9000u64)
            .map(|i| key(i, (i % 11 != 0).then_some((i / 2 % 200) as u8 + 1), None, 2))
            .collect();
        let rows = assign(&keys);
        let rev = tx_revision("2026-11-07-12", 9000, "r");
        let st = stats(&rows, keys.iter().map(|k| k.line));
        write_tx_file(dir.path(), rev, &rows, &st)?;
        let f = TxFile::open(dir.path())?.unwrap();
        assert_eq!(f.revision, rev);
        assert_eq!(f.all()?, rows);
        assert_eq!(f.stats()?, st);
        let mut r = TxReader::new(TxFile::open(dir.path())?.unwrap());
        assert_eq!(r.get(8999)?, rows[8999]);
        assert_eq!(r.get(9000)?, RowTx::UNKNOWN);
        Ok(())
    }
}
