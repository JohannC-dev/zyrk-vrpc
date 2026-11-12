//! One sealed hour, read without holding the index.
//!
//! 1. A short read transaction takes everything the hour needs from the
//!    index: its `hours` row and the blocks to read (a token's postings in
//!    `token_blocks`, or every block of the hour for a wallet) with their offsets.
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
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::File,
    path::Path,
};
use token_history::{
    history::{SIG, expand_stored},
    packed2::{self, WordRef},
    pread::{self, Batch, GAP},
    thp2::{
        BlockLoc, Changed, HourRow, TokenLayout, decompress_frame, hour_row, in_read_tx,
        parse_entries,
    },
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

/// A token's blocks by hour over days `days` (its token rows), as of index
/// version `version` (`PRAGMA data_version`).
pub(crate) struct TokenPostings {
    version: i64,
    id: u32,
    days: (i64, i64),
    pub(crate) hours: BTreeMap<i64, BTreeSet<u32>>,
}

impl TokenPostings {
    pub(crate) fn read(
        db: &Connection,
        version: i64,
        id: u32,
        days: (i64, i64),
    ) -> Result<TokenPostings> {
        let mut hours: BTreeMap<i64, BTreeSet<u32>> = BTreeMap::new();
        in_read_tx(db, || {
            let mut st = db.prepare_cached(&format!(
                "SELECT day,hod,blocks FROM {} WHERE mint=?1 AND day>=?2 AND day<=?3",
                TokenLayout::of(db)?.blocks()
            ))?;
            let mut q = st.query(params![id, days.0, days.1])?;
            while let Some(row) = q.next()? {
                let (day, hod, data): (i64, i64, Vec<u8>) = (row.get(0)?, row.get(1)?, row.get(2)?);
                for e in parse_entries(&data, 4)? {
                    // Every hour with postings; its blocks from the hour's row,
                    // or the whole day of an older index (what `token_plan` reads).
                    let blocks = hours.entry(day * 24 + e[0] as i64).or_default();
                    if e[0] < 24 && (hod == -1 || hod as u64 == e[0]) {
                        blocks.insert(u32::try_from(e[1])?);
                    }
                }
            }
            Ok(())
        })?;
        Ok(TokenPostings {
            version,
            id,
            days,
            hours,
        })
    }

    pub(crate) fn matches(&self, version: i64, id: u32, days: (i64, i64)) -> bool {
        (self.version, self.id, self.days) == (version, id, days)
    }

    /// The blocks of `hour` when these postings cover it as of `version`.
    fn of(&self, version: i64, id: u32, hour: i64) -> Option<BTreeSet<u32>> {
        let day = hour.div_euclid(24);
        (self.version == version && self.id == id && (self.days.0..=self.days.1).contains(&day))
            .then(|| self.hours.get(&hour).cloned().unwrap_or_default())
    }
}

/// A token's blocks of one hour, planned in one short read transaction; the
/// postings come from `cached` when the index did not change since.
fn token_plan(
    db: &Connection,
    hour: i64,
    id: u32,
    cached: Option<&TokenPostings>,
) -> Result<Option<(HourRow, Vec<BlockPlan>)>> {
    let tx = db.unchecked_transaction()?;
    let Some(row) = hour_row(&tx, hour)? else {
        return Ok(None);
    };
    let (day, hod) = (hour.div_euclid(24), hour.rem_euclid(24) as u64);
    let version: i64 = tx.query_row("PRAGMA data_version", [], |r| r.get(0))?;
    let mut ids: BTreeSet<u32> = BTreeSet::new();
    if let Some(known) = cached.and_then(|p| p.of(version, id, hour)) {
        ids = known;
    } else {
        // The hour's row, or the whole day of an older index.
        let mut st = tx.prepare_cached(&format!(
            "SELECT blocks FROM {} WHERE mint=?1 AND day=?2 AND hod IN (-1, ?3)",
            TokenLayout::of(&tx)?.blocks()
        ))?;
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
        let Some((row, blocks)) = token_plan(&c.store.db, hour, id, c.postings.as_ref())? else {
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

/// Compressed bytes of the blocks read together at most: the blocks of a
/// group are read overlapped (adjacent ones with one pread), then their global
/// words in one batch; memory stays bounded by the group (decoded, several
/// times its compressed size), not the hour.
const GROUP_BYTES: u64 = 2 << 20;
/// Copy frames of `wallets.t2` read together at most.
const GROUP_FRAMES: usize = 16;

/// Global dictionary ids a projection uses, and the frame-local word ids it
/// projects (sorted, deduped).
fn used_words(projection: &packed2::Projection<'_>, external: &mut Vec<u32>) -> Result<Vec<u32>> {
    let mut ids = Vec::new();
    for item in projection.rows.iter().flatten() {
        row::words(item, &mut ids);
    }
    ids.sort_unstable();
    ids.dedup();
    for &id in &ids {
        if let WordRef::External(e) = projection.word(id)? {
            external.push(e);
        }
    }
    Ok(ids)
}

/// Adds to the cache the addresses of `ids` it misses, read in one
/// overlapped batch.
fn resolve(
    store: &token_history::thp2::Store,
    ids: &mut Vec<u32>,
    external: &mut HashMap<u32, String>,
) -> Result<()> {
    if crate::flat::enabled() {
        return crate::flat::resolve(store, ids, external);
    }
    ids.retain(|e| !external.contains_key(e));
    if !ids.is_empty() {
        external.extend(store.addresses(ids)?);
    }
    ids.clear();
    Ok(())
}

/// Text of the words `ids` of a projection (global ones from the cache).
fn words<'p>(
    projection: &'p packed2::Projection<'p>,
    ids: &[u32],
    external: &'p HashMap<u32, String>,
) -> Result<HashMap<u32, Cow<'p, str>>> {
    let mut table: HashMap<u32, Cow<str>> = HashMap::with_capacity(ids.len());
    for &id in ids {
        let text = match projection.word(id)? {
            WordRef::Text(s) => Cow::Borrowed(s),
            WordRef::Base58(bytes) => Cow::Owned(bs58::encode(bytes).into_string()),
            WordRef::External(e) => {
                Cow::Borrowed(external.get(&e).context("dictionary word")?.as_str())
            }
        };
        table.insert(id, text);
    }
    Ok(table)
}

/// The resolver of a full decode: the cache, else one pread.
fn cached<'a>(
    store: &'a token_history::thp2::Store,
    external: &'a HashMap<u32, String>,
) -> impl Fn(u32) -> Result<String> + 'a {
    move |e| match external.get(&e) {
        Some(s) => Ok(s.clone()),
        None => store.address(e),
    }
}

/// How a decompressed frame is read: projected, or decoded in full.
enum Shape<'a> {
    Projected(packed2::Projection<'a>, Vec<u32>),
    Sparse,
    /// Read into columns (`crate::flat`), when it takes that path.
    Flat(Box<crate::flat::Flat<'a>>),
}

/// Projects `raw`, adding the global ids it needs to `external`.
fn shape<'a>(
    raw: &'a [u8],
    positions: Option<&[u32]>,
    t: &Target,
    external: &mut Vec<u32>,
) -> Result<Shape<'a>> {
    let flat = crate::flat::enabled();
    if flat {
        let t0 = std::time::Instant::now();
        let f = crate::flat::Flat::decode(raw, positions, t.market);
        crate::profile::add(6, t0);
        if let Some(f) = f {
            crate::flat::counted(crate::flat::Decoded::Flat);
            crate::profile::bump(11, 1);
            f.external(external);
            return Ok(Shape::Flat(Box::new(f)));
        }
        crate::profile::bump(12, 1);
    }
    use crate::flat::Decoded::{Fallback, Tree};
    crate::flat::counted(if flat { Fallback } else { Tree });
    let t0 = std::time::Instant::now();
    let projected = packed2::project(raw, positions, row::row_spec(t.market));
    crate::profile::add(6, t0);
    match projected {
        Ok(p) => {
            let ids = used_words(&p, external)?;
            Ok(Shape::Projected(p, ids))
        }
        // A layout the projection does not read: decoded in full, as
        // `Store::block` does (signature included by `expand_stored`).
        Err(e) if e.is::<packed2::SparseProjection>() => {
            external.extend(packed2::external_ids(raw)?);
            Ok(Shape::Sparse)
        }
        Err(e) => Err(e),
    }
}

/// Groups of consecutive items, each up to `max` by `size` (one item at least).
fn groups<T>(items: &[T], max: u64, size: impl Fn(&T) -> u64) -> Vec<&[T]> {
    let mut out = Vec::new();
    let mut rest = items;
    while !rest.is_empty() {
        let (mut n, mut bytes) = (1, size(&rest[0]));
        while n < rest.len() && bytes + size(&rest[n]) <= max {
            bytes += size(&rest[n]);
            n += 1;
        }
        let (g, tail) = rest.split_at(n);
        out.push(g);
        rest = tail;
    }
    out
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
        ensure!(loc.length <= 256 << 20, "block length");
        if let Some(p) = b.positions.iter().flatten().find(|p| **p >= loc.rows) {
            bail!(
                "wallets.t2 row out of block: row {p} out of block ({} rows)",
                loc.rows
            );
        }
    }
    let sigs = sigs.filter(|_| w > 0);
    let groups = groups(blocks, GROUP_BYTES, |b| b.loc.length);
    for (k, group) in groups.iter().enumerate() {
        // The next group is read ahead while this one is decoded.
        if let Some(next) = groups.get(k + 1) {
            for b in *next {
                pread::will_need(file, b.loc.offset, b.loc.length);
            }
        }
        let t0 = std::time::Instant::now();
        let ranges: Vec<(u64, u64)> = group.iter().map(|b| (b.loc.offset, b.loc.length)).collect();
        let (sig_ranges, sig_first) = block_sig_ranges(group, if sigs.is_some() { w } else { 0 });
        // Blocks and signatures in one pass: from the page cache without a
        // thread, the misses of both files overlapped.
        let mut batches = vec![Batch {
            file,
            ranges: &ranges,
            gap: 0,
        }];
        if let Some(f) = sigs {
            batches.push(Batch {
                file: f,
                ranges: &sig_ranges,
                gap: GAP,
            });
        }
        let mut read = pread::read_batches(&batches)?;
        let sidecar = sigs.map(|_| read.pop().expect("signatures"));
        let compressed = read.pop().expect("blocks");
        crate::profile::add(4, t0);
        let mut raws = Vec::with_capacity(group.len());
        for (j, b) in group.iter().enumerate() {
            let loc = &b.loc;
            let t0 = std::time::Instant::now();
            let raw = decompress_frame(compressed.get(j))?;
            crate::profile::add(5, t0);
            crate::profile::count(1, loc.rows as u64);
            ensure!(packed2::row_count(&raw)? == loc.rows as usize, "block rows");
            raws.push(raw);
        }
        drop(compressed);
        let mut ids = Vec::new();
        let shapes = group
            .iter()
            .zip(&raws)
            .map(|(b, raw)| shape(raw, b.positions.as_deref(), t, &mut ids))
            .collect::<Result<Vec<_>>>()?;
        let t0 = std::time::Instant::now();
        resolve(store, &mut ids, external)?;
        crate::profile::add(7, t0);
        let external = &*external;
        for (j, (b, shaped)) in group.iter().zip(shapes).enumerate() {
            let loc = &b.loc;
            scan.block_start(loc.id, loc.row_start);
            let sig = |pos: u32| -> Option<&[u8]> {
                let s = sidecar.as_ref()?;
                match &b.positions {
                    None => Some(&s.get(sig_first[j])[pos as usize * w..(pos as usize + 1) * w]),
                    // Positions are sorted.
                    Some(p) => p.binary_search(&pos).ok().map(|i| s.get(sig_first[j] + i)),
                }
            };
            match shaped {
                Shape::Projected(projection, ids) => {
                    let t0 = std::time::Instant::now();
                    let table = words(&projection, &ids, external)?;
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
                Shape::Sparse => {
                    let decoded = packed2::decode_with(&raws[j], &cached(store, external))?;
                    let values = decoded
                        .into_iter()
                        .enumerate()
                        .map(|(pos, v)| expand_stored(v, sig(pos as u32).unwrap_or(&[])))
                        .collect::<Result<Vec<Value>>>()?;
                    let rows = |pos: u32| row::from_value(&values[pos as usize]);
                    select(t, hour, b, &rows, &|_| None, scan)?;
                }
                Shape::Flat(f) => {
                    let t0 = std::time::Instant::now();
                    let w = f.words(external)?;
                    crate::profile::add(7, t0);
                    let t0 = std::time::Instant::now();
                    let (at, positions) = ((loc.id, loc.rows), b.positions.as_deref());
                    crate::flat::select(t, hour, at, positions, &f, &w, &sig, scan)?;
                    crate::profile::add(8, t0);
                }
            }
        }
    }
    Ok(())
}

/// Signature ranges of a group of blocks (`w` bytes a row): a block's whole
/// range when every row is read, else one per position; and the index of the
/// first range of each block.
fn block_sig_ranges(group: &[BlockPlan], w: usize) -> (Vec<(u64, u64)>, Vec<usize>) {
    let (mut ranges, mut first) = (Vec::new(), Vec::with_capacity(group.len()));
    if w == 0 {
        return (ranges, first);
    }
    for b in group {
        first.push(ranges.len());
        let at = |pos: u32| (b.loc.row_start as u64 + pos as u64) * w as u64;
        match &b.positions {
            None => ranges.push((at(0), b.loc.rows as u64 * w as u64)),
            Some(p) => ranges.extend(p.iter().map(|&pos| (at(pos), w as u64))),
        }
    }
    (ranges, first)
}

/// Signature range of each kept copied entry (`w` bytes a row), in `keep` order.
fn copy_sig_ranges(
    blocks: &[BlockLoc],
    entries: &[(u32, u32)],
    keep: &[usize],
    w: usize,
) -> Result<Vec<(u64, u64)>> {
    let by_id: HashMap<u32, &BlockLoc> = blocks.iter().map(|b| (b.id, b)).collect();
    keep.iter()
        .map(|&i| {
            let (blk, pos) = entries[i];
            let loc = by_id.get(&blk).context("wallets.t2 block out of hour")?;
            ensure!(pos < loc.rows, "wallets.t2 row out of block");
            Ok(((loc.row_start as u64 + pos as u64) * w as u64, w as u64))
        })
        .collect()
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
    // Signatures of the rows kept (`keep` order), rows close together read
    // with one pread, kept packed (the bytes between rows dropped).
    let sig_of = match sigs {
        Some(f) => Some(pread::read_packed(
            f,
            &copy_sig_ranges(blocks, &p.entries, keep, w)?,
            GAP,
        )?),
        None => None,
    };
    for loc in blocks {
        scan.block_start(loc.id, loc.row_start);
    }
    let mut i = 0;
    let by_frame: Vec<&[(u32, u32)]> = at.chunk_by(|a, b| a.0 == b.0).collect();
    for frames in by_frame.chunks(GROUP_FRAMES) {
        let t0 = std::time::Instant::now();
        let ids: Vec<u32> = frames.iter().map(|g| g[0].0).collect();
        let raws = wf.frames(&ids)?;
        crate::profile::add(5, t0);
        let mut ext = Vec::new();
        let mut shapes = Vec::with_capacity(frames.len());
        for (group, raw) in frames.iter().zip(&raws) {
            crate::profile::count(1, packed2::row_count(raw)? as u64);
            let positions: Vec<u32> = group.iter().map(|a| a.1).collect();
            shapes.push(shape(raw, Some(&positions), t, &mut ext)?);
        }
        let t0 = std::time::Instant::now();
        resolve(store, &mut ext, external)?;
        crate::profile::add(7, t0);
        let external = &*external;
        for ((group, raw), shaped) in frames.iter().zip(&raws).zip(shapes) {
            match shaped {
                Shape::Projected(projection, ids) => {
                    let t0 = std::time::Instant::now();
                    let table = words(&projection, &ids, external)?;
                    let word = |id: u32| -> Result<&str> {
                        table
                            .get(&id)
                            .map(|s| s.as_ref())
                            .context("dictionary word")
                    };
                    crate::profile::add(7, t0);
                    let t0 = std::time::Instant::now();
                    for &(_, pos) in *group {
                        let item = projection.rows[pos as usize]
                            .as_ref()
                            .context("missing root value")?;
                        let r = row::from_item(item, &word)?;
                        ensure!(r.trades_of(t.key), "wallets.t2 copy of another wallet");
                        let e = p.entries[keep[i]];
                        scan.row(t, hour, &r, e, sig_of.as_ref().map(|s| s.get(i)))?;
                        i += 1;
                    }
                    crate::profile::add(8, t0);
                }
                Shape::Sparse => {
                    let decoded = packed2::decode_with(raw, &cached(store, external))?;
                    for &(_, pos) in *group {
                        let e = p.entries[keep[i]];
                        let v = expand_stored(decoded[pos as usize].clone(), &[])?;
                        let r = row::from_value(&v)?;
                        ensure!(r.trades_of(t.key), "wallets.t2 copy of another wallet");
                        scan.row(t, hour, &r, e, sig_of.as_ref().map(|s| s.get(i)))?;
                        i += 1;
                    }
                }
                Shape::Flat(f) => {
                    let t0 = std::time::Instant::now();
                    let w = f.words(external)?;
                    crate::profile::add(7, t0);
                    let t0 = std::time::Instant::now();
                    let mut memo = crate::batch::Memo::new(&f, &w, t.key)?;
                    for &(_, pos) in *group {
                        let j = f.object(pos)?;
                        ensure!(memo.trades_of(&f, j), "wallets.t2 copy of another wallet");
                        let (e, s) = (p.entries[keep[i]], sig_of.as_ref().map(|s| s.get(i)));
                        scan.flat_row(t, hour, &f, &w, &mut memo, j, e, s)?;
                        i += 1;
                    }
                    crate::profile::add(8, t0);
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{BlockLoc, BlockPlan};
    use std::io::Write;

    fn loc(id: u32, rows: u32, row_start: u32) -> BlockLoc {
        BlockLoc {
            id,
            offset: 0,
            length: 0,
            rows,
            row_start,
        }
    }

    /// A signatures file of `rows` rows, `w` bytes each.
    fn sigs(rows: usize, w: usize) -> (tempfile::NamedTempFile, Vec<u8>) {
        let data: Vec<u8> = (0..rows * w).map(|i| (i * 31 + i / 7) as u8).collect();
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(&data).unwrap();
        (f, data)
    }

    #[test]
    fn copy_signatures_coalesced() -> anyhow::Result<()> {
        let w = 64;
        let (f, d) = sigs(100_000, w);
        // Three blocks, out of id order; rows of the wallet a few apart.
        let blocks = [
            loc(7, 40_000, 50_000),
            loc(2, 50_000, 0),
            loc(9, 10_000, 90_000),
        ];
        let mut entries = Vec::new();
        for k in 0..300u32 {
            entries.push((2, k * 100));
            entries.push((7, k * 120));
        }
        entries.push((9, 9_999));
        entries.push((2, 3));
        let keep: Vec<usize> = (0..entries.len()).filter(|i| i % 3 != 1).collect();
        let ranges = super::copy_sig_ranges(&blocks, &entries, &keep, w)?;
        let read = token_history::pread::read_packed(f.as_file(), &ranges, super::GAP)?;
        assert_eq!(read.len(), keep.len());
        for (k, &i) in keep.iter().enumerate() {
            let (blk, pos) = entries[i];
            let start = blocks.iter().find(|b| b.id == blk).unwrap().row_start;
            let at = (start + pos) as usize * w;
            assert_eq!(read.get(k), &d[at..at + w]);
        }
        // Hundreds of rows, a few preads.
        let runs = token_history::pread::read_slices(f.as_file(), &ranges, super::GAP)?.runs();
        assert!(runs <= 20, "{runs} runs");
        let err = |e: (u32, u32)| {
            super::copy_sig_ranges(&blocks, &[e], &[0], w)
                .unwrap_err()
                .to_string()
        };
        assert_eq!(err((3, 0)), "wallets.t2 block out of hour");
        assert_eq!(err((9, 10_000)), "wallets.t2 row out of block");
        Ok(())
    }

    #[test]
    fn block_signatures_whole_or_positions() {
        let plan = |l: BlockLoc, positions: Option<Vec<u32>>| BlockPlan { loc: l, positions };
        let group = [
            plan(loc(1, 10, 100), None),
            plan(loc(2, 50, 110), Some(vec![0, 7, 49])),
            plan(loc(3, 5, 160), None),
        ];
        let (ranges, first) = super::block_sig_ranges(&group, 32);
        assert_eq!(
            ranges,
            vec![
                (3200, 320),
                (110 * 32, 32),
                (117 * 32, 32),
                (159 * 32, 32),
                (160 * 32, 160)
            ]
        );
        assert_eq!(first, vec![0, 1, 4]);
        assert_eq!(super::block_sig_ranges(&group, 0), (vec![], vec![]));
    }

    #[test]
    fn groups_bounded_in_order() {
        let sizes = [5u64, 3, 9, 1, 1, 20, 2];
        let g = super::groups(&sizes, 8, |s| *s);
        assert_eq!(
            g,
            vec![&[5, 3][..], &[9][..], &[1, 1][..], &[20][..], &[2][..]]
        );
        assert!(super::groups(&[] as &[u64], 8, |s| *s).is_empty());
    }
}
