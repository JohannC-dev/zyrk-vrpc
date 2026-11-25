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
    slim::HourScan,
};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OptionalExtension, params};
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

/// Blocks planned per window at most (the rest of a longer window is planned
/// when the read gets there): bounds the memory of a plan (~40 bytes a block).
pub(crate) const PLANNED_BLOCKS: usize = 1 << 16;

/// The index rows a read of a window needs for its sealed hours, read once
/// (in the plan's transaction, as of index version `version`) instead of
/// per hour: each hour's `hours` row and, for a token, the location of its
/// blocks. Used only while `PRAGMA data_version` still equals `version`, so
/// it gives exactly what the per-hour queries would; any change of the index
/// sends the read back to them.
/// Where table `blocks` is in the index file, as of index version `version`.
pub(crate) struct Tree {
    pub(crate) version: i64,
    root: u32,
    page_size: u64,
}

impl Tree {
    pub(crate) fn read(db: &Connection, version: i64) -> Result<Option<Tree>> {
        let root: Option<u32> = db
            .prepare_cached(
                "SELECT rootpage FROM sqlite_schema WHERE name='blocks' AND type='table'",
            )?
            .query_row([], |r| r.get(0))
            .optional()?;
        let page_size: u64 = db
            .prepare_cached("PRAGMA page_size")?
            .query_row([], |r| r.get(0))?;
        Ok(root.map(|root| Tree {
            version,
            root,
            page_size,
        }))
    }

    /// Reads the `blocks` pages that lookups of `(hour, id)` keys visit (a
    /// hint: errors ignored).
    fn prefetch(&self, index: &File, keys: &[(i64, i64)]) {
        let _ = token_history::btree::prefetch(index, self.page_size, self.root, keys);
    }
}

pub(crate) struct WindowPlan {
    version: i64,
    id: u32,
    wallet: bool,
    /// Sealed hours planned (the next plan of the read plans twice as many).
    span: usize,
    /// Hours planned: `first..=last`.
    first: i64,
    last: i64,
    /// `hours` row of each planned hour (absent: not stored).
    rows: BTreeMap<i64, HourRow>,
    /// A token's blocks of each planned hour, by id. An hour missing here
    /// (a block without its row) is read the per-hour way.
    blocks: HashMap<i64, Vec<BlockLoc>>,
    /// A token's block ids of each planned hour whose locations are still to
    /// be read ([`WindowPlan::locate`]).
    pending: Vec<(i64, BTreeSet<u32>)>,
    /// When the block cap ended this plan before its hours: the first
    /// planned hour (a plan from it or later is cut the same way or sooner).
    capped: Option<i64>,
}

impl WindowPlan {
    /// Whether this plan is the one of `(version, id, wallet)` and covers `hour`.
    pub(crate) fn covers(&self, version: i64, id: u32, wallet: bool, hour: i64) -> bool {
        (self.version, self.id, self.wallet) == (version, id, wallet)
            && (self.first..=self.last).contains(&hour)
    }

    /// Whether a read of `(version, id, wallet)` from `hour` goes on with
    /// this plan's read (the next plan of it plans more hours).
    pub(crate) fn continued(&self, version: i64, id: u32, wallet: bool, hour: i64) -> bool {
        (self.version, self.id, self.wallet) == (version, id, wallet) && hour >= self.first
    }

    /// Whether this plan holds, from `hour`, `hours` planned hours or every
    /// hour up to `end`, or as many as its block cap let it hold (a plan of
    /// the same read from `hour` would hold no more).
    pub(crate) fn reaches(&self, hour: i64, hours: usize, end: i64) -> bool {
        self.last >= end
            || self.capped.is_some_and(|from| from <= hour)
            || if self.wallet {
                self.rows.range(hour..).count() >= hours
            } else {
                self.blocks.keys().filter(|&&h| h >= hour).count() >= hours
            }
    }

    pub(crate) fn span(&self) -> usize {
        self.span
    }

    /// Plans hours `scan.0..=scan.1`, whose sealed hours are `hours`
    /// (ascending), as of `version`: for a token, the ids of its blocks of
    /// each hour (its postings, already read), up to [`PLANNED_BLOCKS`]
    /// blocks. Inside the caller's read transaction; the hours' rows and the
    /// blocks' locations are read after it, by [`WindowPlan::locate`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn read(
        version: i64,
        id: u32,
        wallet: bool,
        scan: (i64, i64),
        hours: &[i64],
        postings: Option<&TokenPostings>,
        cap: usize,
    ) -> Result<Option<WindowPlan>> {
        if hours.is_empty() {
            return Ok(None);
        }
        let (first, end) = scan;
        let mut last = end;
        // A token's block ids of each planned hour (its postings).
        let mut per_hour: Vec<(i64, BTreeSet<u32>)> = Vec::new();
        let mut planned = 0;
        let mut capped = None;
        if !wallet {
            let postings = postings.context("token postings")?;
            for &h in hours {
                let Some(ids) = postings.of(version, id, h) else {
                    // Not covered by these postings: the per-hour way.
                    last = h - 1;
                    break;
                };
                if planned > 0 && planned + ids.len() > cap {
                    last = h - 1;
                    capped = per_hour.first().map(|p| p.0);
                    break;
                }
                planned += ids.len();
                per_hour.push((h, ids));
            }
        }
        Ok(Some(WindowPlan {
            version,
            id,
            wallet,
            span: hours.len(),
            first,
            last,
            rows: BTreeMap::new(),
            blocks: HashMap::new(),
            pending: per_hour,
            capped,
        }))
    }

    /// Reads what [`WindowPlan::read`] planned: first the `blocks` B-tree
    /// pages the lookups of a token's blocks visit (`tree`, a hint, outside
    /// any transaction: a cold walk does not hold the index's read lock),
    /// then, in a short read transaction of its own, the hours' rows (one
    /// query) and the blocks' locations (one query), used only if the index
    /// is still at the plan's version (`false` otherwise: the plan is stale
    /// and must be dropped).
    pub(crate) fn locate(&mut self, db: &Connection, tree: Option<(&File, &Tree)>) -> Result<bool> {
        let per_hour = std::mem::take(&mut self.pending);
        let planned: usize = per_hour.iter().map(|(_, ids)| ids.len()).sum();
        if planned > 0
            && let Some((index, tree)) = tree
        {
            let keys: Vec<(i64, i64)> = per_hour
                .iter()
                .flat_map(|(h, ids)| ids.iter().map(move |&b| (*h, b as i64)))
                .collect();
            tree.prefetch(index, &keys);
        }
        let t0 = std::time::Instant::now();
        let tx = db.unchecked_transaction()?;
        if data_version(&tx)? != self.version {
            return Ok(false);
        }
        let (first, end) = (self.first, self.last.max(self.first));
        let rows = &mut self.rows;
        {
            let mut st = tx.prepare_cached(
                "SELECT hour,name,rows,blocks,data_bytes,sig_bytes,receipt,blocks_file FROM hours WHERE hour>=?1 AND hour<=?2",
            )?;
            let mut q = st.query(params![first, end])?;
            while let Some(r) = q.next()? {
                rows.insert(
                    r.get::<_, i64>(0)?,
                    HourRow {
                        name: r.get(1)?,
                        rows: r.get(2)?,
                        blocks: r.get(3)?,
                        data_bytes: r.get(4)?,
                        sig_bytes: r.get(5)?,
                        receipt: r.get(6)?,
                        blocks_file: r.get(7)?,
                    },
                );
            }
        }
        let keys = format!(
            "[{}]",
            per_hour
                .iter()
                .flat_map(|(h, ids)| ids.iter().map(move |&b| ((h << 32) | b as i64).to_string()))
                .collect::<Vec<_>>()
                .join(",")
        );
        let mut found: HashMap<(i64, u32), BlockLoc> = HashMap::with_capacity(planned);
        if planned > 0 {
            let mut st = tx.prepare_cached(
                "SELECT j.value,b.offset,b.length,b.rows,b.row_start FROM json_each(?1) AS j \
                 CROSS JOIN blocks AS b ON b.hour=(j.value>>32) AND b.id=(j.value&4294967295)",
            )?;
            let mut q = st.query([keys])?;
            while let Some(r) = q.next()? {
                let key: i64 = r.get(0)?;
                let (h, b) = (key >> 32, (key & 0xffff_ffff) as u32);
                found.insert(
                    (h, b),
                    BlockLoc {
                        id: b,
                        offset: r.get(1)?,
                        length: r.get(2)?,
                        rows: r.get(3)?,
                        row_start: r.get(4)?,
                    },
                );
            }
        }
        tx.commit()?;
        crate::profile::tx(t0);
        // An hour without its row is not stored: read as such, not planned.
        for (h, ids) in per_hour
            .into_iter()
            .filter(|(h, _)| self.rows.contains_key(h))
        {
            // In id order, as `token_plan` reads them.
            let locs: Option<Vec<BlockLoc>> = ids.iter().map(|&b| found.remove(&(h, b))).collect();
            if let Some(locs) = locs {
                self.blocks.insert(h, locs);
            }
        }
        Ok(true)
    }

    /// The planned row and blocks of a token's `hour`, as [`token_plan`] would
    /// read them as of the plan's version (`Some(None)`: not stored); `None`
    /// when this plan cannot tell (another version, scope or hour).
    fn token_hour(
        &self,
        version: Option<i64>,
        id: u32,
        hour: i64,
    ) -> Option<Option<(HourRow, Vec<BlockPlan>)>> {
        if version.is_none_or(|v| !self.covers(v, id, false, hour)) {
            return None;
        }
        let Some(row) = self.rows.get(&hour) else {
            return Some(None);
        };
        let blocks = self.blocks.get(&hour)?;
        let plans = blocks
            .iter()
            .map(|loc| BlockPlan {
                loc: loc.clone(),
                positions: None,
            })
            .collect();
        Some(Some((row.clone(), plans)))
    }

    /// The planned row of a wallet's `hour` (`Some(None)`: not stored).
    fn wallet_hour(&self, version: Option<i64>, id: u32, hour: i64) -> Option<Option<HourRow>> {
        if version.is_none_or(|v| !self.covers(v, id, true, hour)) {
            return None;
        }
        Some(self.rows.get(&hour).cloned())
    }

    /// The planned hours of a token after `after` up to `end`, in order,
    /// with their row, blocks and signature width (read-ahead).
    pub(crate) fn token_hours_after(
        &self,
        version: Option<i64>,
        id: u32,
        after: i64,
        end: i64,
    ) -> impl Iterator<Item = (i64, &HourRow, &[BlockLoc], usize)> {
        let from = after.saturating_add(1);
        let ok = version == Some(self.version) && self.id == id && !self.wallet && from <= end;
        // An empty range when there is nothing after `after` (no inverted range).
        self.rows
            .range(from..=end.max(from))
            .filter(move |_| ok)
            .filter_map(|(&h, row)| {
                let blocks = self.blocks.get(&h)?;
                Some((h, row, blocks.as_slice(), width(row.rows, row.sig_bytes)?))
            })
    }

    /// The planned row of a wallet's `hour` (read-ahead).
    pub(crate) fn wallet_row(
        &self,
        version: Option<i64>,
        id: u32,
        hour: i64,
    ) -> Option<Option<&HourRow>> {
        (version == Some(self.version)
            && self.id == id
            && self.wallet
            && (self.first..=self.last).contains(&hour))
        .then(|| self.rows.get(&hour))
    }

    /// Whether the index is still at the plan's version (no commit since).
    fn current(&self, db: &Connection) -> Result<bool> {
        Ok(data_version(db)? == self.version)
    }
}

fn data_version(db: &Connection) -> Result<i64> {
    Ok(db
        .prepare_cached("PRAGMA data_version")?
        .query_row([], |r| r.get(0))?)
}

/// A token's blocks of one hour, planned in one short read transaction; the
/// postings come from `cached` when the index did not change since.
fn token_plan(
    db: &Connection,
    hour: i64,
    id: u32,
    cached: Option<&TokenPostings>,
) -> Result<Option<(HourRow, Vec<BlockPlan>)>> {
    let _timer = crate::profile::TxTimer::start();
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
/// What reads a token's hour from its derived file instead of its blocks
/// (`crate::slim`): given the index, the hour's row and the token's planned
/// `(block_id, row_start)` pairs, `None` when the file cannot serve it.
pub(crate) type FromDerived<'a> =
    &'a dyn Fn(&Connection, &HourRow, &[(u32, u32)]) -> Option<crate::slim::Slim>;

pub(crate) fn hour(
    c: &mut crate::Conn,
    dir: &Path,
    t: &Target,
    hour: i64,
    id: Option<u32>,
    external: &mut HashMap<u32, String>,
    derived: Option<FromDerived<'_>>,
) -> Result<Option<HourScan>> {
    let Some(id) = id else {
        return Ok(Some(HourScan::Blocks(Box::new(Scan::new(t)))));
    };
    crate::profile::hour();
    if t.wallet {
        return Ok(
            wallet_hour(c, dir, t, hour, id, external)?.map(|s| HourScan::Blocks(Box::new(s)))
        );
    }
    // Attempt 0 takes the window's plan, valid while the index is at its
    // version; the others (or when it cannot tell) plan the hour alone.
    for attempt in 0..=ATTEMPTS {
        let t0 = std::time::Instant::now();
        let window = if attempt == 0 {
            match c.window.as_ref() {
                Some(w) => Some(w),
                None => continue,
            }
        } else {
            None
        };
        let planned = match window {
            Some(w) => match w.token_hour(c.version, id, hour) {
                Some(p) => p,
                None => continue,
            },
            None => token_plan(&c.store.db, hour, id, c.postings.as_ref())?,
        };
        let Some((row, blocks)) = planned else {
            if let Some(w) = window
                && !w.current(&c.store.db)?
            {
                continue;
            }
            return Ok(None);
        };
        crate::profile::add(2, t0);
        if let Some(from) = derived
            && let Some(slim) = from(
                &c.store.db,
                &row,
                &blocks
                    .iter()
                    .map(|b| (b.loc.id, b.loc.row_start))
                    .collect::<Vec<_>>(),
            )
        {
            // As for blocks: what was read is the planned revision's.
            let same = match window {
                Some(w) => w.current(&c.store.db)?,
                None => hour_row(&c.store.db, hour)?.as_ref() == Some(&row),
            };
            if !same {
                continue;
            }
            return Ok(Some(HourScan::Derived(slim)));
        }
        let t0 = std::time::Instant::now();
        crate::test_hooks::before_open(dir, hour);
        let Some(files) = open_files(dir, t, &row)? else {
            continue;
        };
        // The files opened are the planned revision's when the index did not
        // change since the plan, or the hour's row did not.
        let same = match window {
            Some(w) => w.current(&c.store.db)?,
            None => hour_row(&c.store.db, hour)?.as_ref() == Some(&row),
        };
        if !same {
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
        return Ok(Some(HourScan::Blocks(Box::new(scan))));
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

/// Locations of blocks `ids` of an hour, in one read transaction. `None`
/// when a block has no row: the hour row was read in another transaction,
/// and the hour was removed (or sealed again) since; the caller reads the
/// hour again (an error here was a `history_unavailable` under a repair).
fn block_locs(db: &Connection, hour: i64, ids: &[u32]) -> Result<Option<Vec<BlockLoc>>> {
    let tx = db.unchecked_transaction()?;
    let mut out = Vec::with_capacity(ids.len());
    {
        let mut st = tx.prepare_cached(
            "SELECT offset,length,rows,row_start FROM blocks WHERE hour=?1 AND id=?2",
        )?;
        for &id in ids {
            let loc = st
                .query_row(params![hour, id], |r| {
                    Ok(BlockLoc {
                        id,
                        offset: r.get(0)?,
                        length: r.get(1)?,
                        rows: r.get(2)?,
                        row_start: r.get(3)?,
                    })
                })
                .optional()?;
            let Some(loc) = loc else {
                return Ok(None);
            };
            out.push(loc);
        }
    }
    tx.commit()?;
    Ok(Some(out))
}

/// [`block_locs`] in one statement (`ids` sorted): `None` when a block has
/// no row (the per-hour way then fails as before).
fn block_locs_one(c: &crate::Conn, hour: i64, ids: &[u32]) -> Result<Option<Vec<BlockLoc>>> {
    let db = &c.store.db;
    if let (Some(index), Some(tree)) = (&c.index, &c.tree)
        && Some(tree.version) == c.version
    {
        let keys: Vec<(i64, i64)> = ids.iter().map(|&b| (hour, b as i64)).collect();
        tree.prefetch(index, &keys);
    }
    let keys = format!(
        "[{}]",
        ids.iter().map(u32::to_string).collect::<Vec<_>>().join(",")
    );
    let mut st = db.prepare_cached(
        "SELECT j.value,b.offset,b.length,b.rows,b.row_start FROM json_each(?2) AS j \
         CROSS JOIN blocks AS b ON b.hour=?1 AND b.id=j.value",
    )?;
    let mut found: HashMap<u32, BlockLoc> = HashMap::with_capacity(ids.len());
    let mut q = st.query(params![hour, keys])?;
    while let Some(r) = q.next()? {
        let id: u32 = r.get(0)?;
        found.insert(
            id,
            BlockLoc {
                id,
                offset: r.get(1)?,
                length: r.get(2)?,
                rows: r.get(3)?,
                row_start: r.get(4)?,
            },
        );
    }
    Ok(ids.iter().map(|id| found.remove(id)).collect())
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
    // Attempt 0 takes the window's plan (see `hour`).
    for attempt in 0..=ATTEMPTS {
        let t0 = std::time::Instant::now();
        let window = if attempt == 0 {
            match c.window.as_ref() {
                Some(w) => Some(w),
                None => continue,
            }
        } else {
            None
        };
        // The planned row stands for a fresh read of it while the index is
        // at the plan's version: checked now, as the per-hour way reads it now
        // (an hour where the wallet did not trade returns before any recheck).
        // With the plan, the `PRAGMA data_version` read after it (the
        // planned row is current as of it): the day index's epoch check
        // reuses it instead of reading it again.
        let (planned, version) = match window {
            Some(w) => {
                let Some(p) = w.wallet_hour(c.version, id, hour) else {
                    continue;
                };
                let v = data_version(&c.store.db)?;
                if v != w.version {
                    continue;
                }
                (p, Some(v))
            }
            None => (hour_row(&c.store.db, hour)?, None),
        };
        let Some(row) = planned else {
            return Ok(None);
        };
        let w = width(row.rows, row.sig_bytes).context("signature width")?;
        // The day's wallet index, current for this revision of the hour,
        // says the wallet has no entry: what the lookup below would find.
        let last_hour = (t.until - 1).div_euclid(crate::HOUR) + 1;
        if c.days
            .absent(&c.store.db, dir, hour, last_hour, id, &row, version)
        {
            crate::profile::day_skip();
            return Ok(Some(Scan::new(t)));
        }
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
        if need_blocks && window.is_none() {
            crate::test_hooks::before_blocks(dir, hour);
        }
        let locs = match (need_blocks, window) {
            (false, _) => Vec::new(),
            // One statement; a block without its row is left to the per-hour way.
            (true, Some(_)) => match block_locs_one(c, hour, &ids)? {
                Some(locs) => locs,
                None => continue,
            },
            // Read in another transaction than the row: changed since, read again.
            (true, None) => match block_locs(&c.store.db, hour, &ids)? {
                Some(locs) => locs,
                None => continue,
            },
        };
        crate::test_hooks::before_open(dir, hour);
        let Some((blocks_file, sigs)) = open_files(dir, t, &row)? else {
            continue;
        };
        let same = match window {
            Some(w) => w.current(&c.store.db)?,
            None => hour_row(&c.store.db, hour)?.as_ref() == Some(&row),
        };
        if !same {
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

/// Whether the rows of `hour` are read with their market fields: asked for
/// (`t.market`), or needed by the real-amount rule (an hour that may hold
/// rows sent before it, `amounts::legacy_hour`: their conversion reads the
/// fee rate and reserves).
pub(crate) fn market_fields(t: &Target, hour: i64) -> bool {
    t.market || token_history::serve::amounts::legacy_hour(hour)
}

/// Projects `raw`, adding the global ids it needs to `external`.
fn shape<'a>(
    raw: &'a [u8],
    positions: Option<&[u32]>,
    market: bool,
    external: &mut Vec<u32>,
) -> Result<Shape<'a>> {
    let flat = crate::flat::enabled();
    if flat {
        let t0 = std::time::Instant::now();
        let f = crate::flat::Flat::decode(raw, positions, market);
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
    let projected = packed2::project(raw, positions, row::row_spec(market));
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
            .map(|(b, raw)| {
                shape(
                    raw,
                    b.positions.as_deref(),
                    market_fields(t, hour),
                    &mut ids,
                )
            })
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
            shapes.push(shape(
                raw,
                Some(&positions),
                market_fields(t, hour),
                &mut ext,
            )?);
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
