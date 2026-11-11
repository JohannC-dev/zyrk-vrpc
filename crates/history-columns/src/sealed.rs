//! One sealed hour, read without holding the index.
//!
//! 1. A short read transaction takes everything the hour needs from the
//!    index: its `hours` row and the blocks to read (a token's postings in
//!    `token_days`, or every block of the hour for a wallet) with their offsets.
//! 2. The block files are opened, then the `hours` row is read again: the
//!    files opened belong to the planned revision when it did not change
//!    (`history2` writes an hour's files before committing its row, and
//!    deletes them only after committing its removal or replacement).
//!    Otherwise the hour is planned again; after a few attempts the read
//!    fails with `storage_busy`.
//! 3. A wallet then looks itself up in the hour's `wallets.t2`, when it was
//!    built for that revision: the copy of an active wallet is read from its
//!    frames, another wallet's rows from their blocks. Without the file, every
//!    block of the hour is scanned (same result, rebuild pending).
//! 4. Blocks and frames are decompressed and projected outside any transaction.
use crate::{
    Target,
    batch::Scan,
    row::{self, Row},
};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, params};
use serde_json::Value;
use std::{
    borrow::Cow,
    collections::{BTreeSet, HashMap, hash_map::Entry},
    fs::File,
    os::unix::fs::FileExt,
    path::Path,
};
use token_history::{
    history::{SIG, expand_stored},
    packed2::{self, WordRef},
    thp2::{BlockLoc, Changed, HourRow, decompress_frame, hour_row, parse_entries},
    wallet_file::{self, Postings, WalletFile},
};

const ATTEMPTS: usize = 3;

/// Signature bytes per row, as `Store::open` checks them.
pub(crate) fn width(rows: u64, sig_bytes: u64) -> Option<usize> {
    let w = if rows == 0 { 0 } else { sig_bytes / rows };
    (w <= SIG as u64 && w * rows == sig_bytes).then_some(w as usize)
}

struct BlockPlan {
    loc: BlockLoc,
    /// Rows to project; `None` = every row (block scan).
    positions: Option<Vec<u32>>,
}

/// A token's blocks of one hour, planned in one short read transaction.
fn token_plan(db: &Connection, hour: i64, id: u32) -> Result<Option<(HourRow, Vec<BlockPlan>)>> {
    let tx = db.unchecked_transaction()?;
    let Some(row) = hour_row(&tx, hour)? else {
        return Ok(None);
    };
    let (day, hod) = (hour.div_euclid(24), hour.rem_euclid(24) as u64);
    let mut ids: BTreeSet<u32> = BTreeSet::new();
    {
        // The hour's row, or the whole day of an older index.
        let mut st = tx.prepare_cached(
            "SELECT blocks FROM token_days WHERE mint=?1 AND day=?2 AND hod IN (-1, ?3)",
        )?;
        let mut q = st.query(params![id, day, hod as i64])?;
        while let Some(r) = q.next()? {
            for e in parse_entries(&r.get::<_, Vec<u8>>(0)?, 4)? {
                if e[0] == hod {
                    ids.insert(u32::try_from(e[1])?);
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
            blocks.push(BlockPlan {
                loc: BlockLoc {
                    id,
                    offset,
                    length,
                    rows,
                    row_start,
                },
                positions: None,
            });
        }
    }
    tx.commit()?;
    Ok(Some((row, blocks)))
}

/// The scan of one sealed hour; `None` when the hour is no longer stored.
pub(crate) fn hour(
    c: &mut crate::Conn,
    dir: &Path,
    t: &Target,
    hour: i64,
    id: Option<u32>,
    external: &mut HashMap<u32, String>,
) -> Result<Option<Scan>> {
    let Some(id) = id else {
        return Ok(Some(Scan::new(t)));
    };
    if t.wallet {
        return wallet_hour(c, dir, t, hour, id, external);
    }
    for _ in 0..ATTEMPTS {
        let t0 = std::time::Instant::now();
        let Some((row, blocks)) = token_plan(&c.store.db, hour, id)? else {
            return Ok(None);
        };
        crate::profile::add(2, t0);
        let t0 = std::time::Instant::now();
        let Some(files) = open_files(dir, t, &row)? else {
            continue;
        };
        if hour_row(&c.store.db, hour)?.as_ref() != Some(&row) {
            continue;
        }
        crate::profile::add(3, t0);
        let mut scan = Scan::new(t);
        scan.attach_order(dir, t, &row)?;
        let w = width(row.rows, row.sig_bytes).context("signature width")?;
        read(
            &c.store,
            t,
            hour,
            w,
            &blocks,
            &files.0,
            files.1.as_ref(),
            external,
            &mut scan,
        )?;
        return Ok(Some(scan));
    }
    Err(Changed.into())
}

/// The blocks file of a planned hour, and its signatures when asked for;
/// `None` when one of them is gone (the hour changed).
fn open_files(dir: &Path, t: &Target, row: &HourRow) -> Result<Option<(File, Option<File>)>> {
    let hdir = dir.join("hours").join(&row.name);
    let w = width(row.rows, row.sig_bytes).context("signature width")?;
    let open = |name: &str| match File::open(hdir.join(name)) {
        Ok(f) => Ok(Some(f)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(anyhow::Error::from(e)),
    };
    let Some(blocks) = open(&row.blocks_file)? else {
        return Ok(None);
    };
    if !(t.with_signatures && w > 0) {
        return Ok(Some((blocks, None)));
    }
    Ok(open("sigs.bin")?.map(|s| (blocks, Some(s))))
}

/// Locations of blocks `ids` of an hour, in one read transaction.
fn block_locs(db: &Connection, hour: i64, ids: &[u32]) -> Result<Vec<BlockLoc>> {
    let tx = db.unchecked_transaction()?;
    let mut out = Vec::with_capacity(ids.len());
    {
        let mut st = tx.prepare_cached(
            "SELECT offset,length,rows,row_start FROM blocks WHERE hour=?1 AND id=?2",
        )?;
        for &id in ids {
            out.push(st.query_row(params![hour, id], |r| {
                Ok(BlockLoc {
                    id,
                    offset: r.get(0)?,
                    length: r.get(1)?,
                    rows: r.get(2)?,
                    row_start: r.get(3)?,
                })
            })?);
        }
    }
    tx.commit()?;
    Ok(out)
}

/// The current `wallets.t2` of an hour row: `None` when missing or stale.
fn wallet_file_of(dir: &Path, row: &HourRow) -> Result<Option<WalletFile>> {
    match WalletFile::open(&dir.join("hours").join(&row.name).join(wallet_file::NAME)) {
        Ok(f) if f.revision() == &row.revision() => Ok(Some(f)),
        Ok(_) => Ok(None),
        Err(e) if wallet_file::not_found(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

/// One sealed hour of a wallet: its entry in `wallets.t2` (the hour row and
/// the file only), then the blocks or frames it designates; every block of
/// the hour without a current file.
fn wallet_hour(
    c: &mut crate::Conn,
    dir: &Path,
    t: &Target,
    hour: i64,
    id: u32,
    external: &mut HashMap<u32, String>,
) -> Result<Option<Scan>> {
    for _ in 0..ATTEMPTS {
        let t0 = std::time::Instant::now();
        let Some(row) = hour_row(&c.store.db, hour)? else {
            return Ok(None);
        };
        let w = width(row.rows, row.sig_bytes).context("signature width")?;
        crate::profile::add(2, t0);
        let t0 = std::time::Instant::now();
        let Some(wf) = wallet_file_of(dir, &row)? else {
            return scan_hour(c, dir, t, hour, external);
        };
        let Some(p) = wf.lookup(id)? else {
            // As of this revision, the wallet did not trade in the hour.
            return Ok(Some(Scan::new(t)));
        };
        // Only the rows the window can use (timestamps in the directory).
        let keep: Vec<usize> = (0..p.entries.len())
            .filter(|&i| p.in_window(i, hour, t.since, t.until))
            .collect();
        if keep.is_empty() {
            return Ok(Some(Scan::new(t)));
        }
        // Positions by block (entries are in provider line order).
        let mut by_block: std::collections::BTreeMap<u32, Vec<u32>> = Default::default();
        for &i in &keep {
            let (blk, pos) = p.entries[i];
            by_block.entry(blk).or_default().push(pos);
        }
        let ids: Vec<u32> = by_block.keys().copied().collect();
        let copy = p.copy.is_some();
        // Row numbers of the copies (`with_order`, `with_tx`) come from the blocks too.
        let need_blocks = !copy || (t.with_signatures && w > 0) || t.order || t.tx;
        let locs = if need_blocks {
            block_locs(&c.store.db, hour, &ids)?
        } else {
            Vec::new()
        };
        let Some((blocks_file, sigs)) = open_files(dir, t, &row)? else {
            continue;
        };
        if hour_row(&c.store.db, hour)?.as_ref() != Some(&row) {
            continue;
        }
        crate::profile::add(3, t0);
        let mut scan = Scan::new(t);
        scan.attach_order(dir, t, &row)?;
        if copy {
            copied(
                &c.store,
                t,
                hour,
                w,
                &locs,
                &wf,
                &p,
                &keep,
                sigs.as_ref(),
                external,
                &mut scan,
            )?;
        } else {
            let mut blocks: Vec<BlockPlan> = Vec::with_capacity(locs.len());
            for (loc, (_, mut positions)) in locs.into_iter().zip(by_block) {
                positions.sort_unstable();
                blocks.push(BlockPlan {
                    loc,
                    positions: Some(positions),
                });
            }
            read(
                &c.store,
                t,
                hour,
                w,
                &blocks,
                &blocks_file,
                sigs.as_ref(),
                external,
                &mut scan,
            )?;
        }
        return Ok(Some(scan));
    }
    Err(Changed.into())
}

/// Every block of an hour (no current `wallets.t2`): the rows of the wallet
/// among all rows, as the block scan of a token reads its blocks.
fn scan_hour(
    c: &mut crate::Conn,
    dir: &Path,
    t: &Target,
    hour: i64,
    external: &mut HashMap<u32, String>,
) -> Result<Option<Scan>> {
    for _ in 0..ATTEMPTS {
        let Some(files) = c.store.hour_files(hour)? else {
            return Ok(None);
        };
        let w = width(files.row.rows, files.row.sig_bytes).context("signature width")?;
        let Some((_, sigs)) = open_files(dir, t, &files.row)? else {
            continue;
        };
        if hour_row(&c.store.db, hour)?.as_ref() != Some(&files.row) {
            continue;
        }
        let blocks: Vec<BlockPlan> = files
            .blocks
            .iter()
            .map(|loc| BlockPlan {
                loc: loc.clone(),
                positions: None,
            })
            .collect();
        let mut scan = Scan::new(t);
        scan.attach_order(dir, t, &files.row)?;
        read(
            &c.store,
            t,
            hour,
            w,
            &blocks,
            &files.file,
            sigs.as_ref(),
            external,
            &mut scan,
        )?;
        return Ok(Some(scan));
    }
    Err(Changed.into())
}

/// Dictionary words of a projection, resolved once: global addresses first
/// (cached per read), then borrowed.
fn words<'p>(
    store: &token_history::thp2::Store,
    projection: &'p packed2::Projection<'p>,
    external: &'p mut HashMap<u32, String>,
) -> Result<HashMap<u32, Cow<'p, str>>> {
    let mut ids = Vec::new();
    for item in projection.rows.iter().flatten() {
        row::words(item, &mut ids);
    }
    ids.sort_unstable();
    ids.dedup();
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
    Ok(table)
}

#[allow(clippy::too_many_arguments)]
fn read(
    store: &token_history::thp2::Store,
    t: &Target,
    hour: i64,
    w: usize,
    blocks: &[BlockPlan],
    file: &File,
    sigs: Option<&File>,
    external: &mut HashMap<u32, String>,
    scan: &mut Scan,
) -> Result<()> {
    for b in blocks {
        let loc = &b.loc;
        scan.block_start(loc.id, loc.row_start);
        ensure!(loc.length <= 256 << 20, "block length");
        let t0 = std::time::Instant::now();
        let mut compressed = vec![0; loc.length as usize];
        file.read_exact_at(&mut compressed, loc.offset)?;
        crate::profile::add(4, t0);
        let t0 = std::time::Instant::now();
        let raw = decompress_frame(&compressed)?;
        crate::profile::add(5, t0);
        crate::profile::count(1, loc.rows as u64);
        ensure!(packed2::row_count(&raw)? == loc.rows as usize, "block rows");
        if let Some(p) = b
            .positions
            .as_ref()
            .and_then(|p| p.iter().find(|p| **p >= loc.rows))
        {
            bail!(
                "wallets.t2 row out of block: row {p} out of block ({} rows)",
                loc.rows
            );
        }
        // Signatures of the rows read, from the sidecar.
        let sidecar: Option<Vec<u8>> = match sigs {
            Some(f) if w > 0 => {
                let mut s = vec![0; loc.rows as usize * w];
                f.read_exact_at(&mut s, loc.row_start as u64 * w as u64)?;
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
        let projected = packed2::project(&raw, b.positions.as_deref(), row::row_spec(t.market));
        crate::profile::add(6, t0);
        let t0 = std::time::Instant::now();
        match projected {
            Ok(projection) => {
                let table = words(store, &projection, external)?;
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
                select(t, hour, b, &rows, &sig, scan)?;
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
                select(t, hour, b, &rows, &|_| None, scan)?;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// The rows of one block: the wallet's postings, or every row.
fn select<'r>(
    t: &Target,
    hour: i64,
    b: &BlockPlan,
    rows: &dyn Fn(u32) -> Result<Row<'r>>,
    sig: &dyn Fn(u32) -> Option<&'r [u8]>,
    scan: &mut Scan,
) -> Result<()> {
    match &b.positions {
        Some(positions) => {
            for &pos in positions {
                let row = rows(pos)?;
                if t.wallet && !row.trades_of(t.key) {
                    bail!(
                        "wallets.t2 out of sync with blocks (hour {hour}, block {})",
                        b.loc.id
                    );
                }
                scan.row(t, hour, &row, (b.loc.id, pos), sig(pos))?;
            }
        }
        None => {
            for pos in 0..b.loc.rows {
                scan.row(t, hour, &rows(pos)?, (b.loc.id, pos), sig(pos))?;
            }
        }
    }
    Ok(())
}

/// An active wallet's rows from its copy in `wallets.t2`.
#[allow(clippy::too_many_arguments)]
fn copied(
    store: &token_history::thp2::Store,
    t: &Target,
    hour: i64,
    w: usize,
    blocks: &[BlockLoc],
    wf: &WalletFile,
    p: &Postings,
    keep: &[usize],
    sigs: Option<&File>,
    external: &mut HashMap<u32, String>,
    scan: &mut Scan,
) -> Result<()> {
    let at: Vec<(u32, u32)> = keep
        .iter()
        .map(|&i| p.copied(i).context("copied entry"))
        .collect::<Result<_>>()?;
    let sig_of = |(blk, pos): (u32, u32)| -> Result<Option<Vec<u8>>> {
        let Some(f) = sigs else { return Ok(None) };
        let loc = blocks
            .iter()
            .find(|b| b.id == blk)
            .context("wallets.t2 block out of hour")?;
        ensure!(pos < loc.rows, "wallets.t2 row out of block");
        let mut s = vec![0; w];
        f.read_exact_at(&mut s, (loc.row_start as u64 + pos as u64) * w as u64)?;
        Ok(Some(s))
    };
    for loc in blocks {
        scan.block_start(loc.id, loc.row_start);
    }
    let mut i = 0;
    for group in at.chunk_by(|a, b| a.0 == b.0) {
        let t0 = std::time::Instant::now();
        let raw = wf.frame(group[0].0)?;
        crate::profile::add(5, t0);
        crate::profile::count(1, packed2::row_count(&raw)? as u64);
        let positions: Vec<u32> = group.iter().map(|a| a.1).collect();
        let t0 = std::time::Instant::now();
        let projected = packed2::project(&raw, Some(&positions), row::row_spec(t.market));
        crate::profile::add(6, t0);
        match projected {
            Ok(projection) => {
                let t0 = std::time::Instant::now();
                let table = words(store, &projection, external)?;
                let word = |id: u32| -> Result<&str> {
                    table
                        .get(&id)
                        .map(|s| s.as_ref())
                        .context("dictionary word")
                };
                crate::profile::add(7, t0);
                let t0 = std::time::Instant::now();
                for &(_, pos) in group {
                    let item = projection.rows[pos as usize]
                        .as_ref()
                        .context("missing root value")?;
                    let r = row::from_item(item, &word)?;
                    ensure!(r.trades_of(t.key), "wallets.t2 copy of another wallet");
                    let e = p.entries[keep[i]];
                    scan.row(t, hour, &r, e, sig_of(e)?.as_deref())?;
                    i += 1;
                }
                crate::profile::add(8, t0);
            }
            Err(e) if e.is::<packed2::SparseProjection>() => {
                let decoded = packed2::decode_with(&raw, &|e| store.address(e))?;
                for &(_, pos) in group {
                    let e = p.entries[keep[i]];
                    let v = expand_stored(decoded[pos as usize].clone(), &[])?;
                    let r = row::from_value(&v)?;
                    ensure!(r.trades_of(t.key), "wallets.t2 copy of another wallet");
                    scan.row(t, hour, &r, e, sig_of(e)?.as_deref())?;
                    i += 1;
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
