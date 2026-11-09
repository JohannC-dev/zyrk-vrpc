//! One sealed hour, read without holding the index.
//!
//! 1. A short read transaction takes everything the hour needs from the
//!    index: its `hours` row, the blocks to read (postings of the scope, or the
//!    `wallet_trades` rows of the wallet) and their offsets.
//! 2. The block files are opened, then the `hours` row is read again: the
//!    files opened belong to the planned revision when it did not change
//!    (`history2` writes an hour's files before committing its row, and
//!    deletes them only after committing its removal). Otherwise the hour is
//!    planned again; after a few attempts the read fails with `storage_busy`.
//! 3. Blocks are decompressed and projected outside any transaction.
use crate::{
    HOUR, Target,
    batch::Scan,
    row::{self, ROW_SPEC, Row},
};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;
use std::{
    borrow::Cow,
    collections::{BTreeSet, HashMap, hash_map::Entry},
    fs::File,
    io::Read,
    os::unix::fs::FileExt,
    path::Path,
};
use token_history::{
    history::{SIG, expand_stored},
    packed2::{self, WordRef},
    thp2::{parse_entries, parse_postings},
    wallet_trades::{BUY, SELL, SKIPPED},
};

const FRAME_LIMIT: u64 = 256 << 20;
const ATTEMPTS: usize = 3;

/// The hour kept changing while it was read.
#[derive(Debug)]
pub(crate) struct Changed;
impl std::fmt::Display for Changed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("hour changed while being read")
    }
}
impl std::error::Error for Changed {}

/// Signature bytes per row, as `Store::open` checks them.
pub(crate) fn width(rows: u64, sig_bytes: u64) -> Option<usize> {
    let w = if rows == 0 { 0 } else { sig_bytes / rows };
    (w <= SIG as u64 && w * rows == sig_bytes).then_some(w as usize)
}

/// The `hours` row: name, rows, blocks, data_bytes, sig_bytes, receipt.
type Revision = (String, u64, u64, u64, u64, String);
fn revision(db: &Connection, hour: i64) -> Result<Option<Revision>> {
    Ok(db
        .prepare_cached(
            "SELECT name,rows,blocks,data_bytes,sig_bytes,receipt FROM hours WHERE hour=?1",
        )?
        .query_row([hour], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })
        .optional()?)
}

struct BlockPlan {
    id: u32,
    offset: u64,
    length: u64,
    rows: u32,
    row_start: u32,
    /// Rows to project; `None` = every row (block scan).
    positions: Option<Vec<u32>>,
}

/// A `wallet_trades` row kept for the batch: (line, op, blk, pos).
type Wanted = (u64, u64, u32, u32);

struct HourPlan {
    revision: Revision,
    width: usize,
    blocks: Vec<BlockPlan>,
    /// Table path: the operations to return, in (line, op) order.
    wanted: Option<Vec<Wanted>>,
    /// Table path: rejected operations of the wallet in the window.
    rejected: u64,
}

fn plan(db: &Connection, t: &Target, hour: i64, id: u32, table: bool) -> Result<Option<HourPlan>> {
    let tx = db.unchecked_transaction()?;
    let Some(revision) = revision(&tx, hour)? else {
        return Ok(None);
    };
    let width = width(revision.1, revision.4).context("signature width")?;
    let (day, hod) = (hour.div_euclid(24), hour.rem_euclid(24) as u64);
    let mut ids: BTreeSet<u32> = BTreeSet::new();
    let mut wanted = None;
    let mut rejected = 0;
    if t.wallet && table {
        let mut found: Vec<Wanted> = Vec::new();
        let mut st = tx.prepare_cached(
            "SELECT line,op,ts,side,blk,pos FROM wallet_trades WHERE wallet=?1 AND hour=?2 ORDER BY line,op",
        )?;
        let mut q = st.query(params![id, hour])?;
        while let Some(r) = q.next()? {
            let offset: Option<i64> = r.get(2)?;
            let side: i64 = r.get(3)?;
            if side == SKIPPED {
                if offset.is_none_or(|o| t.in_window(hour * HOUR + o)) {
                    rejected += 1;
                }
                continue;
            }
            let in_window = offset.is_some_and(|o| t.in_window(hour * HOUR + o));
            let side_ok = match t.side {
                funrun_proto::columns::SideFilter::Any => true,
                funrun_proto::columns::SideFilter::Buy => side == BUY,
                funrun_proto::columns::SideFilter::Sell => side == SELL,
            };
            if in_window && side_ok {
                found.push((
                    r.get::<_, i64>(0)? as u64,
                    r.get::<_, i64>(1)? as u64,
                    r.get(4)?,
                    r.get(5)?,
                ));
            }
        }
        ids.extend(found.iter().map(|f| f.2));
        wanted = Some(found);
    } else {
        let (sql, wallet) = if t.wallet {
            (
                "SELECT postings FROM wallet_days WHERE wallet=?1 AND day=?2",
                true,
            )
        } else {
            (
                "SELECT blocks FROM token_days WHERE mint=?1 AND day=?2",
                false,
            )
        };
        let blob: Option<Vec<u8>> = tx
            .prepare_cached(sql)?
            .query_row(params![id, day], |r| r.get(0))
            .optional()?;
        if let Some(blob) = blob {
            if wallet {
                for (h, b, roles) in parse_postings(&blob)? {
                    if h == hod && roles & 3 != 0 {
                        ids.insert(b);
                    }
                }
            } else {
                for e in parse_entries(&blob, 4)? {
                    if e[0] == hod {
                        ids.insert(u32::try_from(e[1])?);
                    }
                }
            }
        }
    }
    let mut blocks = Vec::with_capacity(ids.len());
    {
        let mut st = tx.prepare_cached(
            "SELECT offset,length,rows,row_start FROM blocks WHERE hour=?1 AND id=?2",
        )?;
        for id in ids {
            let (offset, length, rows, row_start) = st.query_row(params![hour, id], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })?;
            let positions = wanted.as_ref().map(|w: &Vec<Wanted>| {
                let mut p: Vec<u32> = w.iter().filter(|f| f.2 == id).map(|f| f.3).collect();
                p.sort_unstable();
                p.dedup();
                p
            });
            blocks.push(BlockPlan {
                id,
                offset,
                length,
                rows,
                row_start,
                positions,
            });
        }
    }
    tx.commit()?;
    Ok(Some(HourPlan {
        revision,
        width,
        blocks,
        wanted,
        rejected,
    }))
}

/// The scan of one sealed hour; `None` when the hour is no longer stored.
pub(crate) fn hour(
    c: &mut crate::Conn,
    dir: &Path,
    t: &Target,
    hour: i64,
    id: Option<u32>,
    table: bool,
    external: &mut HashMap<u32, String>,
) -> Result<Option<Scan>> {
    let Some(id) = id else {
        return Ok(Some(Scan::new(t)));
    };
    // PROTOTYPE: the wallet-sorted copy of the hour, when present.
    if t.wallet && std::env::var("THP2_WALLET_FILE").as_deref() != Ok("0") {
        if let Some(scan) = wallet_file_hour(c, dir, t, hour, id, external)? {
            return Ok(scan);
        }
    }
    for _ in 0..ATTEMPTS {
        let t0 = std::time::Instant::now();
        let plan = plan(&c.store.db, t, hour, id, table)?;
        crate::profile::add(2, t0);
        let t0 = std::time::Instant::now();
        let Some(plan) = plan else {
            return Ok(None);
        };
        let hdir = dir.join("hours").join(&plan.revision.0);
        let sigs = t.with_signatures && plan.width > 0;
        let files = File::open(hdir.join("blocks.t2")).and_then(|b| {
            Ok((
                b,
                if sigs {
                    Some(File::open(hdir.join("sigs.bin"))?)
                } else {
                    None
                },
            ))
        });
        let (blocks_file, sigs_file) = match files {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if revision(&c.store.db, hour)?.as_ref() != Some(&plan.revision) {
            continue;
        }
        crate::profile::add(3, t0);
        let mut scan = Scan::new(t);
        read(
            &c.store,
            t,
            hour,
            &plan,
            &blocks_file,
            sigs_file.as_ref(),
            external,
            &mut scan,
        )?;
        return Ok(Some(scan));
    }
    Err(Changed.into())
}

#[allow(clippy::too_many_arguments)]
fn read(
    store: &token_history::thp2::Store,
    t: &Target,
    hour: i64,
    plan: &HourPlan,
    blocks: &File,
    sigs: Option<&File>,
    external: &mut HashMap<u32, String>,
    scan: &mut Scan,
) -> Result<()> {
    for _ in 0..plan.rejected {
        scan.wallet_rejected(t, hour, None);
    }
    let w = plan.width;
    for b in &plan.blocks {
        ensure!(b.length <= FRAME_LIMIT, "block length");
        let t0 = std::time::Instant::now();
        let mut compressed = vec![0; b.length as usize];
        blocks.read_exact_at(&mut compressed, b.offset)?;
        crate::profile::add(4, t0);
        let t0 = std::time::Instant::now();
        let mut d = zstd::stream::read::Decoder::new(compressed.as_slice())?;
        d.window_log_max(27)?;
        let mut raw = Vec::new();
        (&mut d).take(FRAME_LIMIT + 1).read_to_end(&mut raw)?;
        ensure!(raw.len() as u64 <= FRAME_LIMIT, "block decode limit");
        crate::profile::add(5, t0);
        crate::profile::count(1, b.rows as u64);
        ensure!(packed2::row_count(&raw)? == b.rows as usize, "block rows");
        if let Some(p) = b
            .positions
            .as_ref()
            .and_then(|p| p.iter().find(|p| **p >= b.rows))
        {
            bail!(
                "wallet_trades row out of block: row {p} out of block ({} rows)",
                b.rows
            );
        }
        // Signatures of the rows read, from the sidecar.
        let sidecar: Option<Vec<u8>> = match sigs {
            Some(f) if w > 0 => {
                let mut s = vec![0; b.rows as usize * w];
                f.read_exact_at(&mut s, b.row_start as u64 * w as u64)?;
                Some(s)
            }
            _ => None,
        };
        let sig = |pos: u32| {
            sidecar
                .as_ref()
                .map(|s| &s[pos as usize * w..(pos as usize + 1) * w])
        };
        let t0 = std::time::Instant::now();
        let projected = packed2::project(&raw, b.positions.as_deref(), &ROW_SPEC);
        crate::profile::add(6, t0);
        let t0 = std::time::Instant::now();
        match projected {
            Ok(projection) => {
                // Each dictionary word the rows use, resolved once.
                let mut ids = Vec::new();
                for item in projection.rows.iter().flatten() {
                    row::words(item, &mut ids);
                }
                ids.sort_unstable();
                ids.dedup();
                // Global addresses first (read once per call), then borrowed.
                for &id in &ids {
                    if let WordRef::External(e) = projection.word(id)?
                        && let Entry::Vacant(v) = external.entry(e)
                    {
                        v.insert(store.address(e)?);
                    }
                }
                let external = &*external;
                let mut table: HashMap<u32, Cow<str>> = HashMap::with_capacity(ids.len());
                for id in ids {
                    let text = match projection.word(id)? {
                        WordRef::Text(s) => Cow::Borrowed(s),
                        WordRef::Base58(bytes) => Cow::Owned(bs58::encode(bytes).into_string()),
                        WordRef::External(e) => Cow::Borrowed(external[&e].as_str()),
                    };
                    table.insert(id, text);
                }
                let word = |id: u32| -> Result<&str> {
                    table
                        .get(&id)
                        .map(|s| s.as_ref())
                        .context("dictionary word")
                };
                let rows = |pos: u32| -> Result<Row> {
                    let item = projection.rows[pos as usize]
                        .as_ref()
                        .context("missing root value")?;
                    row::from_item(item, &word)
                };
                crate::profile::add(7, t0);
                let t0 = std::time::Instant::now();
                select(t, hour, plan, b, &rows, &sig, scan)?;
                crate::profile::add(8, t0);
            }
            // A layout the projection does not read: decode the block in full,
            // as `Store::block` does (signature included by `expand_stored`).
            Err(e) if e.is::<packed2::SparseProjection>() => {
                let decoded = packed2::decode_with(&raw, &|id| store.address(id))?;
                let values = decoded
                    .into_iter()
                    .enumerate()
                    .map(|(pos, v)| expand_stored(v, sig(pos as u32).unwrap_or(&[])))
                    .collect::<Result<Vec<Value>>>()?;
                let rows = |pos: u32| row::from_value(&values[pos as usize]);
                select(t, hour, plan, b, &rows, &|_| None, scan)?;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// The operations of one block: the `wallet_trades` rows of the plan, or
/// every row of the block (block scan).
fn select<'r>(
    t: &Target,
    hour: i64,
    plan: &HourPlan,
    b: &BlockPlan,
    rows: &dyn Fn(u32) -> Result<Row<'r>>,
    sig: &dyn Fn(u32) -> Option<&'r [u8]>,
    scan: &mut Scan,
) -> Result<()> {
    match &plan.wanted {
        // Table path (`wallet_index::Index::hour`): the rows of the page only.
        Some(wanted) => {
            let mut cache: HashMap<u32, Row> = HashMap::new();
            for &(line, op, blk, pos) in wanted.iter().filter(|f| f.2 == b.id) {
                if let Entry::Vacant(v) = cache.entry(pos) {
                    v.insert(rows(pos)?);
                }
                let row = &cache[&pos];
                if row.provider_line() != Some(line) {
                    bail!("wallet_trades out of sync with blocks");
                }
                let mut ops = Vec::new();
                let (ctx, _) = row.ops(&mut ops);
                let found = ops
                    .iter()
                    .find(|o| o.op_index as u64 == op && o.trader == Some(t.key));
                let (Some(ctx), Some(o)) = (ctx, found) else {
                    bail!("wallet_trades out of sync with blocks (block {blk})");
                };
                scan.push(t, line, &ctx, o, sig(pos))?;
            }
        }
        None => {
            for pos in 0..b.rows {
                scan.row(t, hour, &rows(pos)?, (b.id, pos), sig(pos))?;
            }
        }
    }
    Ok(())
}

/// PROTOTYPE: one sealed hour of a wallet from `hours/<h>/wallets.t2`.
/// `Ok(None)`: no wallet file for this revision, the caller reads the blocks.
fn wallet_file_hour(
    c: &mut crate::Conn,
    dir: &Path,
    t: &Target,
    hour: i64,
    id: u32,
    external: &mut HashMap<u32, String>,
) -> Result<Option<Option<Scan>>> {
    use token_history::wallet_file::{At, NAME, WalletFile};
    for _ in 0..ATTEMPTS {
        let t0 = std::time::Instant::now();
        let Some(rev) = revision(&c.store.db, hour)? else {
            return Ok(Some(None));
        };
        let w = width(rev.1, rev.4).context("signature width")?;
        crate::profile::add(2, t0);
        let t0 = std::time::Instant::now();
        let hdir = dir.join("hours").join(&rev.0);
        let wf = match WalletFile::open(&hdir.join(NAME)) {
            Ok(f) => f,
            Err(e)
                if e.downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
            {
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        let sigs = if t.with_signatures && w > 0 {
            match File::open(hdir.join("sigs.bin")) {
                Ok(f) => Some(f),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            }
        } else {
            None
        };
        if revision(&c.store.db, hour)?.as_ref() != Some(&rev) {
            continue;
        }
        let entries = wf.lookup(id)?;
        crate::profile::add(3, t0);
        let mut scan = Scan::new(t);
        let mut by_frame: std::collections::BTreeMap<u32, Vec<At>> = Default::default();
        for e in entries {
            by_frame.entry(e.frame).or_default().push(e);
        }
        let mut row_start: HashMap<u32, u64> = HashMap::new();
        if sigs.is_some() {
            let mut st = c
                .store
                .db
                .prepare_cached("SELECT row_start FROM blocks WHERE hour=?1 AND id=?2")?;
            for e in by_frame.values().flatten() {
                if let Entry::Vacant(v) = row_start.entry(e.blk) {
                    v.insert(st.query_row(params![hour, e.blk], |r| r.get(0))?);
                }
            }
        }
        for (frame, ats) in &by_frame {
            let t0 = std::time::Instant::now();
            let raw = wf.frame(*frame)?;
            crate::profile::add(5, t0);
            crate::profile::count(1, packed2::row_count(&raw)? as u64);
            let sig_of = |a: &At| -> Result<Option<Vec<u8>>> {
                match &sigs {
                    Some(f) => {
                        let mut s = vec![0; w];
                        f.read_exact_at(&mut s, (row_start[&a.blk] + a.blk_pos as u64) * w as u64)?;
                        Ok(Some(s))
                    }
                    None => Ok(None),
                }
            };
            let mut positions: Vec<u32> = ats.iter().map(|a| a.pos).collect();
            positions.sort_unstable();
            positions.dedup();
            let t0 = std::time::Instant::now();
            let projected = packed2::project(&raw, Some(&positions), &ROW_SPEC);
            crate::profile::add(6, t0);
            match projected {
                Ok(projection) => {
                    let t0 = std::time::Instant::now();
                    let mut ids = Vec::new();
                    for item in projection.rows.iter().flatten() {
                        row::words(item, &mut ids);
                    }
                    ids.sort_unstable();
                    ids.dedup();
                    for &i in &ids {
                        if let WordRef::External(e) = projection.word(i)?
                            && let Entry::Vacant(v) = external.entry(e)
                        {
                            v.insert(c.store.address(e)?);
                        }
                    }
                    let ext = &*external;
                    let mut table: HashMap<u32, Cow<str>> = HashMap::with_capacity(ids.len());
                    for i in ids {
                        let text = match projection.word(i)? {
                            WordRef::Text(s) => Cow::Borrowed(s),
                            WordRef::Base58(b) => Cow::Owned(bs58::encode(b).into_string()),
                            WordRef::External(e) => Cow::Borrowed(ext[&e].as_str()),
                        };
                        table.insert(i, text);
                    }
                    let word = |i: u32| -> Result<&str> {
                        table.get(&i).map(|s| s.as_ref()).context("dictionary word")
                    };
                    crate::profile::add(7, t0);
                    let t0 = std::time::Instant::now();
                    for a in ats {
                        let item = projection.rows[a.pos as usize]
                            .as_ref()
                            .context("missing root value")?;
                        let r = row::from_item(item, &word)?;
                        let s = sig_of(a)?;
                        scan.row(t, hour, &r, (a.blk, a.blk_pos), s.as_deref())?;
                    }
                    crate::profile::add(8, t0);
                }
                Err(e) if e.is::<packed2::SparseProjection>() => {
                    let decoded = packed2::decode_with(&raw, &|e| c.store.address(e))?;
                    for a in ats {
                        let v = expand_stored(decoded[a.pos as usize].clone(), &[])?;
                        let r = row::from_value(&v)?;
                        let s = sig_of(a)?;
                        scan.row(t, hour, &r, (a.blk, a.blk_pos), s.as_deref())?;
                    }
                }
                Err(e) => return Err(e),
            }
        }
        return Ok(Some(Some(scan)));
    }
    Err(Changed.into())
}
