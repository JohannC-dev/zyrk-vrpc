//! Read-only access to the existing THP2 index and compressed blocks.
use crate::wallet_file::{self, WalletFile};
use crate::{history::*, packed2};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::Value;
use sha2::Digest;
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
/// Rows a wallet page decodes at once from `wallets.t2` before checking
/// whether it is full.
pub const WALLET_ROWS_STEP: usize = 256;
/// Index format: 1 = THP2 storage v2 (`wallets.t2` per hour instead of the
/// wallet tables, `hours.blocks_file`). `migrate_index` upgrades a version 0
/// index in place; the old wallet tables are then dead weight until
/// `history2 drop-wallet-tables` copies the index without them.
pub const INDEX_VERSION: i64 = 1;
pub const SCHEMA: &str = "PRAGMA journal_mode=DELETE; PRAGMA page_size=4096; PRAGMA user_version=1;
CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE hours(hour INTEGER PRIMARY KEY, name TEXT NOT NULL, rows INTEGER NOT NULL, blocks INTEGER NOT NULL, data_bytes INTEGER NOT NULL, sig_bytes INTEGER NOT NULL, receipt TEXT NOT NULL, blocks_file TEXT NOT NULL DEFAULT 'blocks.t2');
CREATE TABLE blocks(hour INTEGER NOT NULL, id INTEGER NOT NULL, offset INTEGER NOT NULL, length INTEGER NOT NULL, rows INTEGER NOT NULL, row_start INTEGER NOT NULL, PRIMARY KEY(hour,id)) WITHOUT ROWID;
CREATE TABLE keys(addr BLOB PRIMARY KEY, id INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE token_days(mint INTEGER NOT NULL, day INTEGER NOT NULL, hod INTEGER NOT NULL, blocks BLOB NOT NULL, curves BLOB NOT NULL, PRIMARY KEY(mint,day,hod)) WITHOUT ROWID;";
/// `token_days` rows: one per (mint, day, hour of day) since index version 1,
/// so that sealing an hour inserts its rows instead of rewriting the day's.
/// `hod = -1`: a whole day written by index version 0. Readers merge a day's
/// rows in `hod` order, which is provider order, and ignore the rows of an
/// hour absent from `hours`: the writer inserts them, in short transactions,
/// before the `hours` row that publishes them.
pub const TOKEN_DAYS_INSERT: &str =
    "INSERT OR REPLACE INTO token_days(mint,day,hod,blocks,curves) VALUES(?1,?2,?3,?4,?5)";
/// Columns of an `hours` row as the writers insert it.
pub const HOURS_INSERT: &str = "INSERT INTO hours(hour,name,rows,blocks,data_bytes,sig_bytes,receipt) VALUES(?1,?2,?3,?4,?5,?6,?7)";
/// Tables of index version 0 that `wallets.t2` replaces.
pub const OLD_WALLET_TABLES: [&str; 4] = [
    "wallet_trades",
    "wallet_trades_hours",
    "wallet_trades_wallets",
    "wallet_days",
];

/// Upgrades a version 0 index to [`INDEX_VERSION`] in one transaction:
/// `hours.blocks_file`, and `token_days` copied with `hod = -1` for its whole
/// days (readers are blocked meanwhile: seconds to a minute, once). The old
/// wallet tables are left in place. Idempotent.
pub fn migrate_index(db: &Connection) -> Result<()> {
    let version: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if version == INDEX_VERSION {
        return Ok(());
    }
    ensure!(version == 0, "unsupported THP2 index version {version}");
    let tx = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    let has: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('hours') WHERE name='blocks_file')",
        [],
        |r| r.get(0),
    )?;
    if !has {
        tx.execute_batch(
            "ALTER TABLE hours ADD COLUMN blocks_file TEXT NOT NULL DEFAULT 'blocks.t2'",
        )?;
    }
    let hod: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('token_days') WHERE name='hod')",
        [],
        |r| r.get(0),
    )?;
    if !hod {
        tx.execute_batch(
            "ALTER TABLE token_days RENAME TO token_days_v0;
             DROP INDEX IF EXISTS token_days_day;
             CREATE TABLE token_days(mint INTEGER NOT NULL, day INTEGER NOT NULL, hod INTEGER NOT NULL, blocks BLOB NOT NULL, curves BLOB NOT NULL, PRIMARY KEY(mint,day,hod)) WITHOUT ROWID;
             INSERT INTO token_days SELECT mint, day, -1, blocks, curves FROM token_days_v0;
             DROP TABLE token_days_v0;",
        )?;
        tx.execute_batch(TOKEN_DAYS_DAY_INDEX)?;
    }
    tx.execute_batch(&format!("PRAGMA user_version={INDEX_VERSION}"))?;
    tx.commit()?;
    Ok(())
}

/// What identifies the content of a stored hour: its rows and their positions
/// `(blk, pos)`. A repair or a new seal changes it; recompressing the files
/// (`history2 recompress`) does not. `wallets.t2` carries the revision it was
/// built from, and list cursors a prefix of it.
pub fn content_revision(name: &str, rows: u64, blocks: u64, receipt: &str) -> [u8; 32] {
    sha2::Sha256::digest(format!("{name}:{rows}:{blocks}:{receipt}")).into()
}

/// The hour changed (repair, retention, recompression) while being read.
#[derive(Debug)]
pub struct Changed;
impl std::fmt::Display for Changed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("hour changed while being read")
    }
}
impl std::error::Error for Changed {}

/// One `hours` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HourRow {
    pub name: String,
    pub rows: u64,
    pub blocks: u64,
    pub data_bytes: u64,
    pub sig_bytes: u64,
    pub receipt: String,
    pub blocks_file: String,
}
impl HourRow {
    pub fn revision(&self) -> [u8; 32] {
        content_revision(&self.name, self.rows, self.blocks, &self.receipt)
    }
}

pub fn hour_row(db: &Connection, hour: i64) -> Result<Option<HourRow>> {
    Ok(db
        .prepare_cached(
            "SELECT name,rows,blocks,data_bytes,sig_bytes,receipt,blocks_file FROM hours WHERE hour=?1",
        )?
        .query_row([hour], |r| {
            Ok(HourRow {
                name: r.get(0)?,
                rows: r.get(1)?,
                blocks: r.get(2)?,
                data_bytes: r.get(3)?,
                sig_bytes: r.get(4)?,
                receipt: r.get(5)?,
                blocks_file: r.get(6)?,
            })
        })
        .optional()?)
}

/// A block of a stored hour.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockLoc {
    pub id: u32,
    pub offset: u64,
    pub length: u64,
    pub rows: u32,
    pub row_start: u32,
}

/// A stored hour planned in a short read transaction, with its blocks file
/// opened and checked to belong to that plan (see [`Store::hour_files`]).
pub struct HourFiles {
    pub hour: i64,
    pub row: HourRow,
    pub name: String,
    pub revision: [u8; 32],
    pub blocks: Vec<BlockLoc>,
    pub file: File,
}
impl HourFiles {
    /// Decompressed packed2 frame of a block of this hour.
    pub fn raw_block(&self, b: &BlockLoc) -> Result<Vec<u8>> {
        ensure!(b.length <= FRAME_LIMIT, "block length");
        let mut c = vec![0; b.length as usize];
        self.file.read_exact_at(&mut c, b.offset)?;
        decompress_frame(&c)
    }
}

/// Compressed bytes of blocks [`Store::read_blocks`] reads together at most
/// (a larger block alone).
pub const BLOCK_GROUP_BYTES: u64 = 2 << 20;
/// Test hook: [`BLOCK_GROUP_BYTES`] instead (0: default).
#[doc(hidden)]
pub static TEST_BLOCK_GROUP_BYTES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// A stored hour's blocks located, its files opened ([`Store::hour_blocks`]).
pub struct HourBlocks {
    files: HourFiles,
    /// Index in `files.blocks` of each block id.
    at: HashMap<u32, usize>,
    sigs: Option<File>,
    width: usize,
}

/// Plans a stored hour (its row and blocks) in a short read transaction,
/// then opens its blocks file and checks the row did not change meanwhile:
/// the file read is the one of the plan (writers write an hour's files
/// before committing its row and delete them after committing its
/// removal or replacement). `Ok(None)` when the hour is not stored;
/// [`Changed`] after a few attempts. Inside a snapshot, the snapshot is
/// the transaction.
pub fn hour_files(db: &Connection, dir: &Path, hour: i64) -> Result<Option<HourFiles>> {
    for _ in 0..3 {
        let own = db.is_autocommit();
        if own {
            db.execute_batch("BEGIN")?;
        }
        let planned = (|| -> Result<Option<(HourRow, Vec<BlockLoc>)>> {
            let Some(row) = hour_row(db, hour)? else {
                return Ok(None);
            };
            let mut st = db.prepare_cached(
                "SELECT id,offset,length,rows,row_start FROM blocks WHERE hour=?1 ORDER BY id",
            )?;
            let blocks = st
                .query_map([hour], |r| {
                    Ok(BlockLoc {
                        id: r.get(0)?,
                        offset: r.get(1)?,
                        length: r.get(2)?,
                        rows: r.get(3)?,
                        row_start: r.get(4)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Some((row, blocks)))
        })();
        if own {
            let end = db.execute_batch(if planned.is_ok() {
                "COMMIT"
            } else {
                "ROLLBACK"
            });
            end?;
        }
        let Some((row, blocks)) = planned? else {
            return Ok(None);
        };
        ensure!(blocks.len() as u64 == row.blocks, "blocks of hour {hour}");
        let path = dir.join("hours").join(&row.name).join(&row.blocks_file);
        let file = match File::open(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if hour_row(db, hour)?.as_ref() != Some(&row) {
            continue;
        }
        return Ok(Some(HourFiles {
            hour,
            name: row.name.clone(),
            revision: row.revision(),
            row,
            blocks,
            file,
        }));
    }
    Err(Changed.into())
}

/// Syncs a directory: its entries (created, renamed, removed files) survive a
/// power loss.
pub fn sync_dir(dir: &Path) -> Result<()> {
    File::open(dir)
        .and_then(|d| d.sync_all())
        .with_context(|| format!("sync {}", dir.display()))
}

/// Renames `from` (already synced) to `to`, then syncs the directory of `to`:
/// after a power loss, `to` is the new file, never a missing one.
pub fn rename_durable(from: &Path, to: &Path) -> Result<()> {
    std::fs::rename(from, to)?;
    sync_dir(to.parent().context("rename target without directory")?)
}

/// zstd frame of a block, decompressed within `FRAME_LIMIT`.
pub fn decompress_frame(c: &[u8]) -> Result<Vec<u8>> {
    decompress_within(c, FRAME_LIMIT)
}

/// A zstd frame decompressed within `limit` bytes. A frame that records its
/// size (recompressed blocks, `wallets.t2`) is decoded in one call into a
/// buffer of that size: no window buffer, which a streaming decoder would
/// allocate per frame (8 MiB at level 19).
pub fn decompress_within(c: &[u8], limit: u64) -> Result<Vec<u8>> {
    if let Ok(Some(n)) = zstd::zstd_safe::get_frame_content_size(c)
        && n <= limit
    {
        let raw = zstd::bulk::decompress(c, n as usize)?;
        ensure!(raw.len() as u64 == n, "zstd frame size");
        return Ok(raw);
    }
    let mut d = zstd::stream::read::Decoder::new(c)?;
    d.window_log_max(27)?;
    let mut raw = Vec::new();
    (&mut d).take(limit + 1).read_to_end(&mut raw)?;
    ensure!(raw.len() as u64 <= limit, "block decode limit");
    Ok(raw)
}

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
    /// Inode of `index.sqlite` when opened: a pooled connection is dropped
    /// once the index was replaced (`history2 drop-wallet-tables`).
    pub index_ino: u64,
    pub hours: HashMap<i64, String>,
    // signature bytes per row of each hour (0 = signatures dropped)
    pub widths: HashMap<i64, usize>,
    pub addrs: File,
    /// Files of the last hour read: (hour, blocks file name) → blocks, signatures.
    files: Option<((i64, String), File, Option<File>)>,
    cache: Option<((i64, u32), u32, Vec<Value>)>,
    pub blocks_read: u64,
    /// Copy frames of `wallets.t2` decoded.
    pub wallet_frames_read: u64,
    /// Sealed hours whose wallet rows came from `wallets.t2`.
    pub wallet_file_hours: u64,
    pub compressed_read: u64,
    /// Reads of blocks and signatures issued (a coalesced run counts once;
    /// dictionary words of `addrs.bin` not counted).
    pub block_preads: u64,
}
impl Store {
    pub fn directory(&self) -> &Path {
        &self.dir
    }

    /// Hex of the content revision of a stored hour (see [`content_revision`]).
    pub fn hour_revision(&self, hour: i64) -> Result<String> {
        let row = hour_row(&self.db, hour)?.context("hour")?;
        Ok(row.revision().iter().map(|b| format!("{b:02x}")).collect())
    }
    pub fn address(&self, id: u32) -> Result<String> {
        let mut bytes = [0; 32];
        self.addrs.read_exact_at(&mut bytes, id as u64 * 32)?;
        Ok(bs58::encode(bytes).into_string())
    }
    /// Addresses of global ids `ids`, read overlapped ([`crate::pread::records`]):
    /// one per distinct id, in id order.
    pub fn addresses(&self, ids: &[u32]) -> Result<Vec<(u32, String)>> {
        Ok(crate::pread::records::<32>(&self.addrs, ids)?
            .into_iter()
            .map(|(id, k)| (id, bs58::encode(k).into_string()))
            .collect())
    }
    pub fn open(dir: &Path) -> Result<Store> {
        Self::open_inner(dir, false)
    }

    /// A bounded API request holds this snapshot until the store is dropped.
    /// CLI audits use `open` so a full-dataset verification does not lock out the collector.
    pub fn snapshot(dir: &Path) -> Result<Store> {
        Self::open_inner(dir, true)
    }

    /// Inode of the index file of a store.
    pub fn index_inode(dir: &Path) -> Result<u64> {
        Ok(std::fs::metadata(dir.join("index.sqlite"))?.ino())
    }

    fn open_inner(dir: &Path, snapshot: bool) -> Result<Store> {
        ensure!(dir.join("report.json").exists(), "incomplete THP2 store");
        // The index can be replaced by a rename: the inode is the one opened
        // when it did not change across the open.
        let (db, index_ino) = loop {
            let before = Self::index_inode(dir)?;
            let db = Connection::open_with_flags(
                dir.join("index.sqlite"),
                OpenFlags::SQLITE_OPEN_READ_ONLY,
            )?;
            if Self::index_inode(dir)? == before {
                break (db, before);
            }
        };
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
        ensure!(
            version == INDEX_VERSION,
            "unsupported THP2 index version {version} (the collector upgrades version 0 at start)"
        );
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
            index_ino,
            hours,
            widths,
            addrs,
            files: None,
            cache: None,
            blocks_read: 0,
            wallet_frames_read: 0,
            wallet_file_hours: 0,
            compressed_read: 0,
            block_preads: 0,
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
    /// [`hour_files`] on this store's connection.
    pub fn hour_files(&self, hour: i64) -> Result<Option<HourFiles>> {
        hour_files(&self.db, &self.dir, hour)
    }

    /// The blocks of a stored hour, located in one query ([`hour_files`]),
    /// with its blocks and signatures files opened: what [`Store::read_blocks`]
    /// reads, whatever the index becomes after.
    pub fn hour_blocks(&self, hour: i64) -> Result<HourBlocks> {
        let files = self.hour_files(hour)?.context("hour")?;
        let width = *self.widths.get(&hour).context("hour")?;
        let sigs = match width {
            0 => None,
            _ => Some(File::open(
                self.dir.join("hours").join(&files.name).join("sigs.bin"),
            )?),
        };
        let at = files
            .blocks
            .iter()
            .enumerate()
            .map(|(i, b)| (b.id, i))
            .collect();
        Ok(HourBlocks {
            files,
            at,
            sigs,
            width,
        })
    }

    /// Ends the read snapshot of [`Store::snapshot`] (a no-op without one):
    /// a long job that planned its reads (files opened, locations known)
    /// stops holding the index's shared lock. Queries after it see the
    /// index as it is then.
    pub fn end_snapshot(&self) -> Result<()> {
        if !self.db.is_autocommit() {
            self.db.execute_batch("COMMIT")?;
        }
        Ok(())
    }

    /// `each(id, rows)` of blocks `ids` of `h`, in that order, the rows as
    /// [`Store::block`] gives them. No query: the blocks (and their
    /// signatures) are read [`BLOCK_GROUP_BYTES`] at a time, adjacent ones
    /// with one pread ([`crate::pread::read_batches`]), the next group hinted
    /// to the kernel while one is decoded; the dictionary words of a group in
    /// one batch. Memory: one group, compressed and decompressed.
    pub fn read_blocks(
        &mut self,
        h: &HourBlocks,
        ids: &[u32],
        each: &mut dyn FnMut(u32, &[Value]) -> Result<()>,
    ) -> Result<()> {
        use crate::pread::{Batch, GAP, read_batches, will_need};
        let locs = ids
            .iter()
            .map(|id| {
                let b = h.at.get(id).map(|&i| &h.files.blocks[i]);
                let b = b.with_context(|| format!("block {id} of hour {}", h.files.hour))?;
                ensure!(b.length <= FRAME_LIMIT, "block length");
                Ok(b)
            })
            .collect::<Result<Vec<&BlockLoc>>>()?;
        let w = h.width as u64;
        let limit = match TEST_BLOCK_GROUP_BYTES.load(std::sync::atomic::Ordering::Relaxed) {
            0 => BLOCK_GROUP_BYTES,
            n => n,
        };
        let mut groups: Vec<std::ops::Range<usize>> = Vec::new();
        let (mut start, mut bytes) = (0, 0u64);
        for (i, b) in locs.iter().enumerate() {
            if i > start && bytes + b.length > limit {
                groups.push(start..i);
                (start, bytes) = (i, 0);
            }
            bytes += b.length;
        }
        if start < locs.len() {
            groups.push(start..locs.len());
        }
        let hint = |group: &[&BlockLoc]| {
            for b in group {
                will_need(&h.files.file, b.offset, b.length);
                if let Some(sigs) = &h.sigs {
                    will_need(sigs, u64::from(b.row_start) * w, u64::from(b.rows) * w);
                }
            }
        };
        for (g, range) in groups.iter().enumerate() {
            let group = &locs[range.clone()];
            let blocks: Vec<(u64, u64)> = group.iter().map(|b| (b.offset, b.length)).collect();
            let sig_ranges: Vec<(u64, u64)> = group
                .iter()
                .map(|b| (u64::from(b.row_start) * w, u64::from(b.rows) * w))
                .collect();
            let mut batches = vec![Batch {
                file: &h.files.file,
                ranges: &blocks,
                gap: GAP,
            }];
            if let Some(sigs) = &h.sigs {
                batches.push(Batch {
                    file: sigs,
                    ranges: &sig_ranges,
                    gap: GAP,
                });
            }
            let read = read_batches(&batches)?;
            self.block_preads += read.iter().map(|r| r.runs() as u64).sum::<u64>();
            if let Some(next) = groups.get(g + 1) {
                hint(&locs[next.clone()]);
            }
            let raws = (0..group.len())
                .map(|k| decompress_frame(read[0].get(k)))
                .collect::<Result<Vec<_>>>()?;
            let ids: Vec<u32> = raws
                .iter()
                .filter_map(|raw| packed2::external_ids(raw).ok())
                .flatten()
                .collect();
            let resolve = Self::resolver(&self.addrs, &ids);
            for (k, b) in group.iter().enumerate() {
                let s: &[u8] = match read.get(1) {
                    Some(sigs) => sigs.get(k),
                    None => &[],
                };
                let decoded = packed2::decode_with(&raws[k], &resolve)?;
                ensure!(decoded.len() == b.rows as usize, "block rows");
                let w = h.width;
                let v = decoded
                    .into_iter()
                    .enumerate()
                    .map(|(i, r)| expand_stored(r, &s[i * w..(i + 1) * w]))
                    .collect::<Result<Vec<_>>>()?;
                self.blocks_read += 1;
                self.compressed_read += b.length + s.len() as u64;
                each(b.id, &v)?;
            }
        }
        Ok(())
    }

    /// Compressed frame of a block, decompressed: (rows, row_start, raw, compressed length).
    fn frame(&mut self, hour: i64, id: u32) -> Result<(u32, u32, Vec<u8>, u64)> {
        let (offset, length, rows, row_start, file): (u64, u64, u32, u32, String) = self.db.query_row(
            "SELECT b.offset,b.length,b.rows,b.row_start,h.blocks_file FROM blocks b JOIN hours h ON h.hour=b.hour WHERE b.hour=?1 AND b.id=?2",
            params![hour, id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )?;
        ensure!(length <= FRAME_LIMIT, "block length");
        self.open_files(hour, file)?;
        self.block_preads += 1;
        let mut c = vec![0; length as usize];
        self.files
            .as_ref()
            .unwrap()
            .1
            .read_exact_at(&mut c, offset)?;
        Ok((rows, row_start, decompress_frame(&c)?, length))
    }
    /// Opens (or keeps) the blocks file `file` and the signatures of `hour`.
    fn open_files(&mut self, hour: i64, file: String) -> Result<()> {
        let key = (hour, file);
        if self.files.as_ref().is_none_or(|f| f.0 != key) {
            let h = self
                .dir
                .join("hours")
                .join(self.hours.get(&hour).context("hour")?);
            let blocks = File::open(h.join(&key.1))?;
            let sigs = match self.widths[&hour] {
                0 => None,
                _ => Some(File::open(h.join("sigs.bin"))?),
            };
            self.files = Some((key, blocks, sigs));
        }
        Ok(())
    }
    fn sigs(&self) -> Option<&File> {
        self.files.as_ref().and_then(|f| f.2.as_ref())
    }
    /// The global words of frame `raw`, fetched in one overlapped batch, as
    /// the resolver of `decode_with`. A word the batch could not read (bad
    /// frame, id past `addrs.bin`) is read alone when asked for, as before.
    fn external<'f>(addrs: &'f File, raw: &[u8]) -> Result<impl Fn(u32) -> Result<String> + 'f> {
        let ids = packed2::external_ids(raw).unwrap_or_default();
        Ok(Self::resolver(addrs, &ids))
    }
    /// Words `ids` fetched in one overlapped batch, as the resolver of
    /// `decode_with`; a word the batch could not read (id past `addrs.bin`)
    /// is read alone when asked for.
    fn resolver<'f>(addrs: &'f File, ids: &[u32]) -> impl Fn(u32) -> Result<String> + use<'f> {
        let known: HashMap<u32, String> = crate::pread::records::<32>(addrs, ids)
            .map(|v| {
                v.into_iter()
                    .map(|(id, k)| (id, bs58::encode(k).into_string()))
                    .collect()
            })
            .unwrap_or_default();
        move |id| match known.get(&id) {
            Some(s) => Ok(s.clone()),
            None => {
                let mut k = [0u8; 32];
                addrs.read_exact_at(&mut k, id as u64 * 32)?;
                Ok(bs58::encode(k).into_string())
            }
        }
    }
    /// Expanded rows of one block (row_start of the block returned too).
    pub fn block(&mut self, hour: i64, id: u32) -> Result<(u32, &[Value])> {
        if self.cache.as_ref().map(|c| c.0) != Some((hour, id)) {
            let (rows, row_start, raw, length) = self.frame(hour, id)?;
            let w = self.widths[&hour];
            let mut s = vec![0; rows as usize * w];
            if let Some(sigs) = self.sigs() {
                sigs.read_exact_at(&mut s, row_start as u64 * w as u64)?;
                self.block_preads += 1;
            }
            let decoded = packed2::decode_with(&raw, &Self::external(&self.addrs, &raw)?)?;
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
        let decoded = packed2::decode_rows(&raw, positions, &Self::external(&self.addrs, &raw)?)?;
        let w = self.widths[&hour];
        let mut s = vec![0; w];
        let v = decoded
            .into_iter()
            .zip(positions)
            .map(|(r, &p)| {
                if let Some(sigs) = self.sigs() {
                    sigs.read_exact_at(&mut s, (row_start as u64 + p as u64) * w as u64)?;
                }
                expand_stored(r, &s)
            })
            .collect::<Result<Vec<_>>>()?;
        self.blocks_read += 1;
        self.compressed_read += length + (positions.len() * w) as u64;
        Ok(v)
    }
    /// Rows of a wallet in a sealed hour, from the hour's `wallets.t2`, in
    /// provider line order (rows without line first): `each((blk, pos),
    /// expanded row)` for each row where `key` (dictionary id `id`) trades,
    /// with its signature as `block` restores it, until `each` returns true.
    /// With `from_line`, rows before that line (and rows without line) are
    /// skipped: a page starts at its cursor. Rows whose timestamp is outside
    /// `window` (ms) are skipped without being decoded. An active wallet's rows come from
    /// its copy, another wallet's from their blocks (`block_rows`), decoded by
    /// groups of [`WALLET_ROWS_STEP`] rows. `Ok(false)`: the hour has no wallet
    /// file at its current revision; the caller scans its blocks.
    pub fn wallet_rows(
        &mut self,
        hour: i64,
        id: u32,
        key: &str,
        window: (i64, i64),
        from_line: Option<u64>,
        each: &mut dyn FnMut((u32, u32), &Value) -> bool,
    ) -> Result<bool> {
        let Some(row) = hour_row(&self.db, hour)? else {
            return Ok(true);
        };
        let path = self
            .dir
            .join("hours")
            .join(&row.name)
            .join(wallet_file::NAME);
        let wf = match WalletFile::open(&path) {
            Ok(f) if f.revision() == &row.revision() => f,
            Ok(_) => return Ok(false),
            Err(e) if wallet_file::not_found(&e) => return Ok(false),
            Err(e) => return Err(e),
        };
        self.wallet_file_hours += 1;
        let Some(p) = wf.lookup(id)? else {
            return Ok(true);
        };
        // Entries are in line order already.
        let order: Vec<usize> = (0..p.entries.len())
            .filter(|&i| from_line.is_none_or(|f| p.lines[i].is_some_and(|l| l >= f)))
            .filter(|&i| p.in_window(i, hour, window.0, window.1))
            .collect();
        if p.copy.is_some() {
            self.open_files(hour, row.blocks_file.clone())?;
        }
        let w = self.widths[&hour];
        let mut frames: HashMap<u32, Vec<u8>> = HashMap::new();
        for step in order.chunks(WALLET_ROWS_STEP) {
            // Decoded by frame or block, then visited in line order.
            let mut rows: HashMap<usize, Value> = HashMap::with_capacity(step.len());
            let mut by_group: Vec<(u32, u32, usize)> = step
                .iter()
                .map(|&i| match p.copied(i) {
                    Some((frame, pos)) => (frame, pos, i),
                    None => (p.entries[i].0, p.entries[i].1, i),
                })
                .collect();
            by_group.sort_unstable();
            for group in by_group.chunk_by(|a, b| a.0 == b.0) {
                let positions: Vec<u32> = group.iter().map(|g| g.1).collect();
                let decoded = if p.copy.is_some() {
                    if !frames.contains_key(&group[0].0) {
                        frames.clear();
                        frames.insert(group[0].0, wf.frame(group[0].0)?);
                        self.wallet_frames_read += 1;
                    }
                    let raw = &frames[&group[0].0];
                    let decoded =
                        packed2::decode_rows(raw, &positions, &Self::external(&self.addrs, raw)?)?;
                    let mut v = Vec::with_capacity(group.len());
                    for (r, g) in decoded.into_iter().zip(group) {
                        let sig = self.signature(hour, p.entries[g.2], w)?;
                        v.push(expand_stored(r, &sig)?);
                    }
                    v
                } else {
                    self.block_rows(hour, group[0].0, &positions)?
                };
                for (r, g) in decoded.into_iter().zip(group) {
                    rows.insert(g.2, r);
                }
            }
            for &i in step {
                let r = &rows[&i];
                ensure!(
                    wallet_file::traders(r).contains(&key),
                    "wallets.t2 out of sync with blocks (hour {hour}, row {:?})",
                    p.entries[i]
                );
                if each(p.entries[i], r) {
                    return Ok(true);
                }
            }
        }
        Ok(true)
    }

    /// Stored signature bytes of row `pos` of block `blk` (empty without sidecar).
    fn signature(&mut self, hour: i64, (blk, pos): (u32, u32), w: usize) -> Result<Vec<u8>> {
        let mut s = vec![0; w];
        if let Some(sigs) = self.sigs() {
            let row_start: u64 = self
                .db
                .prepare_cached("SELECT row_start FROM blocks WHERE hour=?1 AND id=?2")?
                .query_row(params![hour, blk], |r| r.get(0))?;
            sigs.read_exact_at(&mut s, (row_start + pos as u64) * w as u64)?;
        }
        Ok(s)
    }

    /// `token_days` rows of a mint over days `[since_day, until_day]`, in
    /// provider order (day, hour): `(day, column)`. A row of an hour not
    /// published in `hours` (written ahead of its hour, see `append_hour`) is
    /// left out.
    pub fn token_days(
        &self,
        mint: u32,
        col: &str,
        since_day: i64,
        until_day: i64,
    ) -> Result<Vec<(i64, Vec<u8>)>> {
        let mut st = self.db.prepare(&format!(
            "SELECT day,hod,{col} FROM token_days WHERE mint=?1 AND day>=?2 AND day<=?3 ORDER BY day, hod"
        ))?;
        let mut v = Vec::new();
        let mut q = st.query(params![mint, since_day, until_day])?;
        while let Some(r) = q.next()? {
            let (day, hod): (i64, i64) = (r.get(0)?, r.get(1)?);
            if self.published(day, hod) {
                v.push((day, r.get(2)?));
            }
        }
        Ok(v)
    }

    /// Whether a `token_days` row is visible: a whole day (`hod = -1`), or
    /// an hour present in `hours`.
    pub fn published(&self, day: i64, hod: i64) -> bool {
        hod < 0 || self.hours.contains_key(&(day * 24 + hod))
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Index version 0 as stores were created before THP2 storage v2.
    const SCHEMA_V0: &str = "CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE hours(hour INTEGER PRIMARY KEY, name TEXT NOT NULL, rows INTEGER NOT NULL, blocks INTEGER NOT NULL, data_bytes INTEGER NOT NULL, sig_bytes INTEGER NOT NULL, receipt TEXT NOT NULL);
CREATE TABLE blocks(hour INTEGER NOT NULL, id INTEGER NOT NULL, offset INTEGER NOT NULL, length INTEGER NOT NULL, rows INTEGER NOT NULL, row_start INTEGER NOT NULL, PRIMARY KEY(hour,id)) WITHOUT ROWID;
CREATE TABLE keys(addr BLOB PRIMARY KEY, id INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE token_days(mint INTEGER NOT NULL, day INTEGER NOT NULL, blocks BLOB NOT NULL, curves BLOB NOT NULL, PRIMARY KEY(mint,day)) WITHOUT ROWID;
CREATE TABLE wallet_days(wallet INTEGER NOT NULL, day INTEGER NOT NULL, postings BLOB NOT NULL, PRIMARY KEY(wallet,day)) WITHOUT ROWID;
CREATE INDEX token_days_day ON token_days(day);";

    #[test]
    fn a_version_0_index_is_upgraded_in_place() -> Result<()> {
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("report.json"), r#"{"format":"THP2"}"#)?;
        std::fs::write(dir.path().join("addrs.bin"), [])?;
        let db = Connection::open(dir.path().join("index.sqlite"))?;
        db.execute_batch(SCHEMA_V0)?;
        db.execute(
            "INSERT INTO hours VALUES(480000,'2024-10-04-00',1,1,10,0,'r')",
            [],
        )?;
        db.execute(
            "INSERT INTO token_days VALUES(7,20000,x'00000001',x'0102')",
            [],
        )?;
        db.execute("INSERT INTO wallet_days VALUES(1,20000,x'00')", [])?;
        // Readers refuse it until the writer upgrades it.
        assert!(Store::open(dir.path()).is_err());
        let before = hour_row(&db, 480000).is_err();
        assert!(before, "no blocks_file column yet");
        migrate_index(&db)?;
        migrate_index(&db)?; // idempotent
        let v: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        assert_eq!(v, INDEX_VERSION);
        let row = hour_row(&db, 480000)?.unwrap();
        assert_eq!(row.blocks_file, "blocks.t2");
        let s = Store::open(dir.path())?;
        assert_eq!(
            s.token_days(7, "blocks", 19999, 20001)?,
            vec![(20000, vec![0, 0, 0, 1])]
        );
        let hod: i64 = db.query_row("SELECT hod FROM token_days", [], |r| r.get(0))?;
        assert_eq!(hod, -1);
        let index: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='token_days_day')",
            [],
            |r| r.get(0),
        )?;
        assert!(index);
        // The old wallet tables stay until drop-wallet-tables.
        let n: i64 = db.query_row("SELECT count(*) FROM wallet_days", [], |r| r.get(0))?;
        assert_eq!(n, 1);
        Ok(())
    }

    #[test]
    fn content_revision_ignores_the_physical_layout() {
        let a = content_revision("2026-11-07-00", 10, 2, "r");
        assert_eq!(a, content_revision("2026-11-07-00", 10, 2, "r"));
        assert_ne!(a, content_revision("2026-11-07-00", 10, 2, "repaired"));
        assert_ne!(a, content_revision("2026-11-07-00", 10, 3, "r"));
    }
}
