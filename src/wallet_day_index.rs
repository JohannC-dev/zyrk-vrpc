//! `days/<YYYY-MM-DD>/wallets.idx`: for each wallet of a UTC day, the hours
//! of that day where it has entries in `wallets.t2` (a 24-bit mask), so that
//! a wallet read skips the hours where the wallet is absent without opening
//! them.
//!
//! Built from the `wallets.t2` directories of the day's hours (never the
//! blocks, never the copy frames), each one only when it is current (built
//! for its hour's revision). The file records, for each hour it covers, the
//! [`crate::thp2::content_revision`] of the hour it was built from: a reader
//! uses it for an hour only when that revision equals the hour's current
//! one. Any other hour (not covered, re-sealed, repaired, removed) is read
//! the per-hour way, as is every hour of a day whose file is missing,
//! unreadable, corrupt or of another [`VERSION`].
//!
//! Wallet ids are the global ids of `wallets.t2` (offsets in `addrs.bin`,
//! never reused: `addrs.bin` only grows, and pruning removes only the keys
//! of mints and pools). The index answers, for an id, exactly what the
//! directories it was built from answer for that id; anything that rewrites
//! a `wallets.t2` other than a recompression (same directory, same bytes once
//! decompressed) removes the day's index ([`invalidate`]).
//!
//! Layout: `chunks | chunk table | hour table | footer`.
//! - chunk: zstd (with checksum) of up to [`CHUNK_WALLETS`] records in id
//!   order: `id - previous id` (varint; the first one relative to the chunk's
//!   first id, so 0), then the mask, 3 bytes little endian (bit `h`: hour
//!   `h` of the day);
//! - chunk table: `first wallet u32, wallets u32, offset u64, length u32`
//!   per chunk;
//! - hour table: 24 revisions of 32 bytes (zeros for an hour not covered);
//! - footer ([`FOOTER`] bytes): day i64, covered hours u32 (bit `h`),
//!   chunks u32, wallets u64, chunk table offset u64, store id (16 bytes,
//!   [`crate::thp2::store_id`]), epoch u64 ([`epoch`]), SHA-256 of the
//!   tables and the footer fields before it (first 16 bytes), version u32,
//!   flags u32 ([`PARTIAL`]), magic `THWD`, reserved u32. The last 16 bytes
//!   sit where they did in versions 1 and 2 (a reader of an older version
//!   sees another version and ignores the file, and so does this one).
//!
//! An index answers only for the store it was built for: wallet ids are
//! offsets in that store's `addrs.bin`, and a store rebuilt from the same
//! archives has the same hour revisions but other ids. A reader ignores an
//! index whose store id is not the one in its `meta` table, and one whose
//! epoch is not the store's current [`epoch`] (`meta` row [`EPOCH_KEY`]).
//!
//! A lookup reads the tail once (footer and tables, cached by the reader per
//! day), then one chunk: two dependent reads at most.
//!
//! Untrusted content: every size taken from the file is bounded (chunks,
//! chunk lengths, decoded bytes) and every id computed with checked
//! arithmetic; a file that does not parse is an error, never a panic.
//!
//! Written to a temporary name in the day's directory, synced, then renamed
//! (and the directory synced): a reader sees the old file or the new one.
//! The rename is done under the days lock ([`LOCK`]), right after a last
//! check that every `wallets.t2` read is still the file read; writers remove
//! the index under the same lock once their new files are in place, so a
//! stale index is never visible (see [`build`]). A writer that cannot remove
//! it (permissions, read-only mount, I/O error, no lock) makes every index
//! untrusted instead, in the very transaction that publishes its change: it
//! bumps the store's [`epoch`], which every index records ([`Invalidation`]).
use crate::{
    thp2::{HourRow, hour_name, hour_row},
    wallet_file::{self, WalletFile},
};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::Connection;
use sha2::Digest;
use std::{
    fs::{self, File},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
};

pub const DIR: &str = "days";
pub const NAME: &str = "wallets.idx";
const MAGIC: &[u8; 4] = b"THWD";
/// A file of another version is never read (the per-hour path is used) and
/// is rebuilt by the collector's maintenance.
/// Version 2: the store id in the footer. Version 3: the epoch too.
pub const VERSION: u32 = 3;
pub const FOOTER: usize = 88;
/// Bytes of the footer covered by its hash (the fields before it).
const FOOTER_HEAD: usize = 56;
const CHUNK_ENTRY: usize = 20;
const HOUR_TABLE: usize = 24 * 32;
/// Wallets per chunk at most (about 9 KB compressed on real days).
pub const CHUNK_WALLETS: usize = 4096;
/// Bytes read from the end of a file at open (footer and tables): the tables
/// of up to 357 chunks (1.4 million wallets a day; a real day has 155
/// chunks, 4 KB of tables). Larger tables are read in a second step.
pub const TAIL: u64 = 8 << 10;
/// Chunks at most: ids are u32.
pub const MAX_CHUNKS: usize = (1 << 32) / CHUNK_WALLETS;
/// Compressed bytes of a chunk at most (4 096 records of 8 bytes at most,
/// compressed: 33 KB at worst).
pub const MAX_CHUNK_BYTES: u32 = 64 << 10;
/// Footer flag: built by `build-wallet-days --partial` from a day that does
/// not have its 24 hours (measurements). Read like any other: every hour is
/// checked on its own.
pub const PARTIAL: u32 = 1;
/// Every hour of a day.
pub const ALL_HOURS: u32 = (1 << 24) - 1;
/// A record decodes to 8 bytes at most (varint of a u32, 3-byte mask).
const RECORD_MAX: u64 = 8;

/// The index of UTC day `day` (days since the epoch).
pub fn path(dir: &Path, day: i64) -> PathBuf {
    dir.join(DIR).join(day_name(day)).join(NAME)
}

/// `YYYY-MM-DD` of day `day`.
pub fn day_name(day: i64) -> String {
    hour_name(day * 24 * 3_600_000)[..10].to_owned()
}

/// An index of another [`VERSION`].
#[derive(Debug)]
pub struct OtherVersion(pub u32);
impl std::fmt::Display for OtherVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "wallet day index version {} (current {VERSION})", self.0)
    }
}
impl std::error::Error for OtherVersion {}

/// The tables of a day index (what its tail holds).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DayTables {
    pub day: i64,
    /// Bit `h`: hour `h` of the day is covered, built from `revisions[h]`.
    pub covered: u32,
    pub revisions: [[u8; 32]; 24],
    /// `(first wallet, wallets, offset, length)` of each chunk.
    pub chunks: Vec<(u32, u32, u64, u32)>,
    pub wallets: u64,
    pub flags: u32,
    /// Id of the store the index was built for ([`crate::thp2::store_id`]).
    pub store: [u8; 16],
    /// The store's [`epoch`] the index was built at: trusted only while it
    /// is still the store's.
    pub epoch: u64,
    /// Offset of the chunk table (chunks end there).
    table: u64,
}

impl DayTables {
    /// Whether hour `hod` of the day is covered as of `revision`.
    pub fn covers(&self, hod: usize, revision: &[u8; 32]) -> bool {
        hod < 24 && self.covered & (1 << hod) != 0 && &self.revisions[hod] == revision
    }

    /// The chunk that holds `wallet` if any wallet does: `(index, offset, length)`.
    pub fn chunk_of(&self, wallet: u32) -> Option<(usize, u64, u32)> {
        let k = self
            .chunks
            .partition_point(|c| c.0 <= wallet)
            .checked_sub(1)?;
        let (_, _, off, len) = self.chunks[k];
        Some((k, off, len))
    }

    /// The mask of `wallet` in chunk `k`, from its compressed bytes `c`
    /// (0 when the wallet has no entry that day).
    pub fn mask_in(&self, k: usize, c: &[u8], wallet: u32) -> Result<u32> {
        let (first, n, _, len) = *self.chunks.get(k).context("chunk index")?;
        ensure!(c.len() == len as usize, "wallet day chunk length");
        let d = decompress_chunk(c, n)?;
        let mut r = &d[..];
        let mut id = first as u64;
        for i in 0..n {
            id = id
                .checked_add(uint(&mut r)?)
                .context("wallet day id overflow")?;
            ensure!(i > 0 || id == first as u64, "wallet day chunk start");
            ensure!(id <= u32::MAX as u64, "wallet day id");
            ensure!(r.len() >= 3, "truncated wallet day chunk");
            let mask = u32::from_le_bytes([r[0], r[1], r[2], 0]);
            r = &r[3..];
            if id as u32 == wallet {
                return Ok(mask & self.covered);
            }
            if id as u32 > wallet {
                return Ok(0);
            }
        }
        ensure!(r.is_empty(), "wallet day chunk size");
        Ok(0)
    }

    /// Parses the tables from the last `tail.len()` bytes of a file of
    /// `len` bytes. `Ok(Err(needed))`: the tables start before the tail,
    /// `needed` bytes from the end are needed.
    pub fn parse(tail: &[u8], len: u64) -> Result<std::result::Result<DayTables, u64>> {
        ensure!(
            len >= FOOTER as u64 && tail.len() >= FOOTER && tail.len() as u64 <= len,
            "wallet day index too short"
        );
        let f: [u8; FOOTER] = tail[tail.len() - FOOTER..].try_into().unwrap();
        ensure!(
            &f[FOOTER - 8..FOOTER - 4] == MAGIC,
            "not a wallet day index"
        );
        let u32_at = |i: usize| u32::from_le_bytes(f[i..i + 4].try_into().unwrap());
        let u64_at = |i: usize| u64::from_le_bytes(f[i..i + 8].try_into().unwrap());
        if u32_at(FOOTER - 16) != VERSION {
            return Err(OtherVersion(u32_at(FOOTER - 16)).into());
        }
        let day = u64_at(0) as i64;
        let covered = u32_at(8);
        let nc = u32_at(12) as usize;
        let wallets = u64_at(16);
        let table = u64_at(24);
        let store: [u8; 16] = f[32..48].try_into().unwrap();
        let epoch = u64_at(48);
        let flags = u32_at(FOOTER - 12);
        ensure!(covered & !ALL_HOURS == 0, "wallet day hours");
        ensure!(nc <= MAX_CHUNKS, "wallet day chunk count");
        let size = (nc as u64)
            .checked_mul(CHUNK_ENTRY as u64)
            .and_then(|s| s.checked_add((HOUR_TABLE + FOOTER) as u64))
            .context("wallet day tables")?;
        ensure!(table.checked_add(size) == Some(len), "wallet day tables");
        if size > tail.len() as u64 {
            return Ok(Err(size));
        }
        let t = &tail[tail.len() - size as usize..];
        let hash = tables_hash(&t[..t.len() - FOOTER], &f[..FOOTER_HEAD]);
        ensure!(
            hash == f[FOOTER_HEAD..FOOTER_HEAD + 16],
            "wallet day index checksum"
        );
        let rd32 = |b: &[u8]| u32::from_le_bytes(b[..4].try_into().unwrap());
        let rd64 = |b: &[u8]| u64::from_le_bytes(b[..8].try_into().unwrap());
        let chunks: Vec<(u32, u32, u64, u32)> = (0..nc)
            .map(|i| {
                let b = &t[i * CHUNK_ENTRY..];
                (rd32(b), rd32(&b[4..]), rd64(&b[8..]), rd32(&b[16..]))
            })
            .collect();
        let mut revisions = [[0u8; 32]; 24];
        let h = &t[nc * CHUNK_ENTRY..];
        for (i, r) in revisions.iter_mut().enumerate() {
            r.copy_from_slice(&h[i * 32..(i + 1) * 32]);
        }
        ensure!(
            chunks.iter().all(|c| c.1 > 0
                && c.1 as usize <= CHUNK_WALLETS
                && c.3 <= MAX_CHUNK_BYTES
                && c.2.saturating_add(c.3 as u64) <= table)
                && chunks.windows(2).all(|w| w[0].0 < w[1].0)
                && chunks.iter().map(|c| c.1 as u64).sum::<u64>() == wallets,
            "wallet day chunk table"
        );
        Ok(Ok(DayTables {
            day,
            covered,
            revisions,
            chunks,
            wallets,
            flags,
            store,
            epoch,
            table,
        }))
    }

    /// Reads the tables of an open index file (one read when they fit [`TAIL`]).
    pub fn read(file: &File) -> Result<DayTables> {
        let len = file.metadata()?.len();
        let tail_len = len.min(TAIL);
        let mut tail = vec![0u8; tail_len as usize];
        crate::pread::read_exact_at(file, &mut tail, len - tail_len)?;
        match DayTables::parse(&tail, len)? {
            Ok(t) => Ok(t),
            Err(needed) => {
                let mut all = vec![0u8; needed as usize];
                crate::pread::read_exact_at(file, &mut all, len - needed)?;
                DayTables::parse(&all, len)?.map_err(|_| anyhow::anyhow!("wallet day tables"))
            }
        }
    }
}

/// A chunk of `n` records, decompressed. Only a frame that records its size,
/// within what `n` records can take (as [`write`] makes them): a forged
/// frame never makes the decoder allocate more (no streaming window).
fn decompress_chunk(c: &[u8], n: u32) -> Result<Vec<u8>> {
    let limit = n as u64 * RECORD_MAX;
    let size = zstd::zstd_safe::get_frame_content_size(c)
        .ok()
        .flatten()
        .filter(|&s| s <= limit)
        .context("wallet day chunk size")?;
    let d = crate::zstd_ctx::decompress(c, size as usize)?;
    ensure!(d.len() as u64 == size, "wallet day chunk size");
    Ok(d)
}

fn tables_hash(tables: &[u8], footer_head: &[u8]) -> [u8; 16] {
    let mut h = sha2::Sha256::new();
    h.update(tables);
    h.update(footer_head);
    h.finalize()[..16].try_into().unwrap()
}

fn uint(r: &mut &[u8]) -> Result<u64> {
    let mut v = 0u64;
    for s in 0..10 {
        let (&b, rest) = r.split_first().context("truncated wallet day chunk")?;
        *r = rest;
        v |= ((b & 127) as u64) << (7 * s);
        if b < 128 {
            return Ok(v);
        }
    }
    bail!("varint too long")
}

fn put_uint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// An open day index: the file and its tables.
pub struct DayIndex {
    file: File,
    pub tables: DayTables,
}

impl DayIndex {
    /// Opens the index of `day`. `Ok(None)` when there is none.
    pub fn open(dir: &Path, day: i64) -> Result<Option<DayIndex>> {
        let file = match File::open(path(dir, day)) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let tables = DayTables::read(&file)?;
        ensure!(tables.day == day, "wallet day index of another day");
        Ok(Some(DayIndex { file, tables }))
    }

    /// The hours of the day where `wallet` has entries (bit `h`), among the
    /// covered ones.
    pub fn mask(&self, wallet: u32) -> Result<u32> {
        let Some((k, off, len)) = self.tables.chunk_of(wallet) else {
            return Ok(0);
        };
        let mut c = vec![0u8; len as usize];
        crate::pread::read_exact_at(&self.file, &mut c, off)?;
        self.tables.mask_in(k, &c, wallet)
    }

    /// Every `(wallet, mask)` of the index, in id order (tests, `verify`).
    pub fn all(&self) -> Result<Vec<(u32, u32)>> {
        // The count comes from the file: reserved within a bound.
        let mut v = Vec::with_capacity(self.tables.wallets.min(1 << 20) as usize);
        for &(first, n, off, len) in &self.tables.chunks {
            let mut c = vec![0u8; len as usize];
            crate::pread::read_exact_at(&self.file, &mut c, off)?;
            let d = decompress_chunk(&c, n)?;
            let mut r = &d[..];
            let mut id = first as u64;
            for _ in 0..n {
                id = id
                    .checked_add(uint(&mut r)?)
                    .filter(|&i| i <= u32::MAX as u64)
                    .context("wallet day id")?;
                ensure!(r.len() >= 3, "truncated wallet day chunk");
                v.push((id as u32, u32::from_le_bytes([r[0], r[1], r[2], 0])));
                r = &r[3..];
            }
        }
        Ok(v)
    }
}

/// The `hours` rows of day `day`, by hour of the day.
pub fn day_rows(db: &Connection, day: i64) -> Result<Vec<(usize, HourRow)>> {
    let mut v = Vec::new();
    for hod in 0..24 {
        if let Some(r) = hour_row(db, day * 24 + hod as i64)? {
            v.push((hod, r));
        }
    }
    Ok(v)
}

/// `meta` row of the store's day index epoch: a random 64-bit value
/// (decimal, signed) that every index records ([`DayTables::epoch`]). An
/// index is trusted only while its epoch EQUALS the store's: there is no
/// order between epochs. A writer that could not remove an index it had to
/// remove replaces the value with a fresh random one in the transaction
/// that publishes its change ([`Invalidation::commit_with`]): every index
/// built so far is ignored, atomically with that commit, without touching
/// their files. Being random, a value is never reached again by accident:
/// not by later bumps after `index.sqlite` was restored from a backup (a
/// counter would climb back to the stamp of indexes left in `days/`), nor
/// by a row deleted and made again. No row, or a value that does not parse:
/// no index is trusted (and none is built) until a read-write open gives
/// the store a fresh value ([`EPOCH_INIT`]).
pub const EPOCH_KEY: &str = "wallet_days_epoch";

/// Gives the store a day index epoch unless it has one (a fresh random
/// value). Part of [`crate::thp2::SCHEMA`]; applied again by every
/// read-write open (`history2`) and by `build-wallet-days`, like
/// [`crate::thp2::STORE_ID`].
pub const EPOCH_INIT: &str =
    "INSERT OR IGNORE INTO meta(key,value) VALUES('wallet_days_epoch', CAST(random() AS TEXT))";

/// The store's day index epoch ([`EPOCH_KEY`]); `None` when it cannot be
/// read, has no row or does not parse (no index is then trusted).
pub fn epoch(db: &Connection) -> Option<u64> {
    let v: String = db
        .prepare_cached("SELECT value FROM meta WHERE key=?1")
        .and_then(|mut st| st.query_row([EPOCH_KEY], |r| r.get(0)))
        .ok()?;
    // The bits of SQLite's signed `random()`.
    v.parse::<i64>().ok().map(|e| e as u64)
}

/// Gives the store's day index epoch a fresh random value: every index
/// built so far is ignored from the commit of the caller's transaction on.
pub fn bump_epoch(db: &Connection) -> Result<()> {
    let before = epoch(db);
    loop {
        let fresh: i64 = db
            .query_row("SELECT random()", [], |r| r.get(0))
            .context("draw a wallet day index epoch")?;
        // Never the value it replaces (nor 0, the epoch of indexes made
        // before epochs were random), whatever the draw.
        if fresh == 0 || before == Some(fresh as u64) {
            continue;
        }
        db.execute(
            "INSERT INTO meta(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            rusqlite::params![EPOCH_KEY, fresh.to_string()],
        )
        .context("bump the wallet day index epoch")?;
        return Ok(());
    }
}

/// Whether the index of `day` covers every hour stored for the day (`rows`,
/// [`day_rows`]), each as of its current revision, for this store at its
/// current epoch: nothing to rebuild. A missing, unreadable or older index
/// is not current.
pub fn is_current(dir: &Path, db: &Connection, day: i64, rows: &[(usize, HourRow)]) -> bool {
    let Some(store) = crate::thp2::store_id(db) else {
        return false;
    };
    let Some(epoch) = epoch(db) else {
        return false;
    };
    match DayIndex::open(dir, day) {
        Ok(Some(i)) => {
            i.tables.store == store
                && i.tables.epoch == epoch
                && rows.iter().all(|(h, r)| i.tables.covers(*h, &r.revision()))
                && i.tables.covered.count_ones() as usize == rows.len()
        }
        _ => false,
    }
}

/// What [`build`] did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Built {
    pub day: i64,
    pub hours: u32,
    pub wallets: u64,
    pub bytes: u64,
    pub chunks: u32,
    /// Hours of the day stored but not covered (no current `wallets.t2`).
    pub uncovered: u32,
    pub partial: bool,
}

/// Why [`build`] wrote nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Skipped {
    /// Fewer than 24 hours stored (without `partial`).
    Incomplete(usize),
    /// An hour without a current `wallets.t2` (without `partial`).
    NoWalletFile(usize),
    /// No hour at all could be covered.
    Empty,
    /// An hour of the day (or the store's epoch) changed while the index
    /// was built.
    Changed,
    /// The store has no id yet (`meta` row `store_id`: given by the next
    /// read-write open, `history2` writers or `build-wallet-days`).
    NoStoreId,
}

/// Builds the index of `day` from the `wallets.t2` directories of its hours.
/// Without `partial`, only a day whose 24 hours are stored, each with a
/// current `wallets.t2`; with it, the hours that have one (measurements).
/// Nothing is written when an hour changed meanwhile.
///
/// A stale index is never visible: the files read are checked again (same
/// file: device, inode, size, mtime and ctime; same footer) once the index
/// is written and synced, then a last time under the days lock ([`LOCK`]),
/// which is held until the rename. Every writer that replaces or removes a
/// `wallets.t2` of a published hour takes the same lock to remove the index
/// ([`invalidate`], [`replace_hour_file`]) once its new files are in place:
/// either this last check sees them, or the writer removes this index. The
/// lock is held for that check (one `statx` per hour) and the rename only:
/// the reads, the compression and the fsyncs are done outside it.
///
/// The index records the store's [`epoch`], read before anything else: a
/// writer that could not remove an index bumps it when it commits, so an
/// index built from what was there before that commit is never trusted
/// after it (and one built after it read the writer's files).
pub fn build(
    dir: &Path,
    db: &Connection,
    day: i64,
    partial: bool,
) -> Result<std::result::Result<Built, Skipped>> {
    build_with(dir, db, day, partial, &BuildHooks::default())
}

/// [`build`], its locked step (check and rename) run by `publisher`: a
/// builder at lowered priority never holds the days lock (which a seal may
/// wait for) at that priority.
pub fn build_on(
    dir: &Path,
    db: &Connection,
    day: i64,
    partial: bool,
    publisher: &Publisher,
) -> Result<std::result::Result<Built, Skipped>> {
    build_with(
        dir,
        db,
        day,
        partial,
        &BuildHooks {
            publisher: Some(publisher),
            ..BuildHooks::default()
        },
    )
}

/// A thread that runs the locked step of [`build_on`] (the last check and
/// the rename, under the days lock) at the priority of the thread that
/// spawned it: spawned before a builder lowers its own priority. It ends
/// when the `Publisher` is dropped.
pub struct Publisher(std::sync::mpsc::Sender<Box<dyn FnOnce() + Send>>);

impl Publisher {
    pub fn spawn() -> std::io::Result<Publisher> {
        let (tx, rx) = std::sync::mpsc::channel::<Box<dyn FnOnce() + Send>>();
        std::thread::Builder::new()
            .name("wallet-days-publish".into())
            .spawn(move || {
                for job in rx {
                    job();
                }
            })?;
        Ok(Publisher(tx))
    }

    /// `f` on the publisher's thread; `None` if the thread is gone.
    fn run<T: Send + 'static>(&self, f: impl FnOnce() -> T + Send + 'static) -> Option<T> {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        self.0
            .send(Box::new(move || {
                let _ = tx.send(f());
            }))
            .ok()?;
        rx.recv().ok()
    }
}

/// Called by [`build_with`] at its worst moments (tests only), and the
/// [`Publisher`] of [`build_on`].
#[doc(hidden)]
#[derive(Default)]
pub struct BuildHooks<'a> {
    /// After the last check outside the lock, before the lock is taken.
    pub before_lock: Option<&'a dyn Fn()>,
    /// After the last check of the files read (under the days lock), just
    /// before the rename.
    pub before_rename: Option<&'a dyn Fn()>,
    /// Once the index is in place (the lock released).
    pub after_publish: Option<&'a dyn Fn()>,
    /// Runs the locked step (not with `before_rename`).
    pub publisher: Option<&'a Publisher>,
}

/// What identifies a file read by the builder: a file replaced since (even
/// one that got the inode of a removed one back) differs in its ctime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileId {
    dev: u64,
    ino: u64,
    len: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
}

fn file_id(m: &fs::Metadata) -> FileId {
    use std::os::unix::fs::MetadataExt;
    FileId {
        dev: m.dev(),
        ino: m.ino(),
        len: m.len(),
        mtime: (m.mtime(), m.mtime_nsec()),
        ctime: (m.ctime(), m.ctime_nsec()),
    }
}

/// Bytes of the end of a `wallets.t2` compared again before the rename
/// (its footer, revision included).
const SOURCE_FOOTER: u64 = 64;

/// A `wallets.t2` read by the builder.
struct Source {
    path: PathBuf,
    id: FileId,
    footer: Vec<u8>,
}

fn footer_of(f: &File, len: u64) -> Result<Vec<u8>> {
    let n = len.min(SOURCE_FOOTER);
    let mut b = vec![0u8; n as usize];
    crate::pread::read_exact_at(f, &mut b, len - n)?;
    Ok(b)
}

/// The file at `path` is still the one identified by `id`.
fn in_place(path: &Path, id: &FileId) -> bool {
    fs::metadata(path).is_ok_and(|m| file_id(&m) == *id)
}

impl Source {
    /// [`in_place`], and its footer reads the same.
    fn unchanged(&self) -> bool {
        let Ok(f) = File::open(&self.path) else {
            return false;
        };
        f.metadata().is_ok_and(|m| file_id(&m) == self.id)
            && footer_of(&f, self.id.len).is_ok_and(|b| b == self.footer)
    }
}

/// The locked step of a build: under the days lock, every file read still
/// in place, then `tmp` renamed to `out`. `false`: not published (`days/`
/// gone, or a file replaced).
fn publish_locked(
    dir: &Path,
    read: &[(PathBuf, FileId)],
    tmp: &Path,
    out: &Path,
    before_rename: Option<&dyn Fn()>,
) -> std::io::Result<bool> {
    // `None`: `days/` removed meanwhile (retention).
    let Some(_lock) = lock_days(dir, false)? else {
        return Ok(false);
    };
    if !read.iter().all(|(p, id)| in_place(p, id)) {
        return Ok(false);
    }
    if let Some(h) = before_rename {
        h();
    }
    fs::rename(tmp, out)?;
    Ok(true)
}

/// [`build`] with [`BuildHooks`].
#[doc(hidden)]
pub fn build_with(
    dir: &Path,
    db: &Connection,
    day: i64,
    partial: bool,
    hooks: &BuildHooks,
) -> Result<std::result::Result<Built, Skipped>> {
    // Before the rows and the files: an index never records an epoch newer
    // than what it was built from.
    let epoch = epoch(db).context("wallet day index epoch")?;
    let rows = day_rows(db, day)?;
    if !partial && rows.len() < 24 {
        return Ok(Err(Skipped::Incomplete(rows.len())));
    }
    let Some(store) = crate::thp2::store_id(db) else {
        return Ok(Err(Skipped::NoStoreId));
    };
    // (id << 5 | hour of the day) of every wallet of every covered hour.
    let mut keys: Vec<u64> = Vec::new();
    let mut covered = 0u32;
    let mut revisions = [[0u8; 32]; 24];
    let mut uncovered = 0u32;
    // Each `wallets.t2` read, as it was read: checked again before the rename.
    let mut read: Vec<Source> = Vec::new();
    for (hod, row) in &rows {
        let p = dir.join("hours").join(&row.name).join(wallet_file::NAME);
        let opened = File::open(&p).map_err(anyhow::Error::from).and_then(|f| {
            let id = file_id(&f.metadata()?);
            let footer = footer_of(&f, id.len)?;
            Ok((WalletFile::from_file(f)?, id, footer))
        });
        let wf = match opened {
            Ok((f, id, footer)) if f.revision() == &row.revision() => {
                read.push(Source {
                    path: p.clone(),
                    id,
                    footer,
                });
                Some(f)
            }
            Ok(_) => None,
            Err(e) if wallet_file::not_found(&e) => None,
            Err(e) => return Err(e.context(format!("wallets.t2 of {}", row.name))),
        };
        let Some(wf) = wf else {
            if !partial {
                return Ok(Err(Skipped::NoWalletFile(*hod)));
            }
            uncovered += 1;
            continue;
        };
        keys.extend(
            wf.wallet_ids()?
                .into_iter()
                .map(|w| (w as u64) << 5 | *hod as u64),
        );
        covered |= 1 << hod;
        revisions[*hod] = row.revision();
    }
    if covered == 0 {
        return Ok(Err(Skipped::Empty));
    }
    // The hours read are still the ones planned, their files the ones read,
    // the epoch the one recorded.
    let unchanged = || -> Result<bool> {
        Ok(day_rows(db, day)? == rows
            && read.iter().all(Source::unchanged)
            && self::epoch(db) == Some(epoch))
    };
    if !unchanged()? {
        return Ok(Err(Skipped::Changed));
    }
    keys.sort_unstable();
    let mut records: Vec<(u32, u32)> = Vec::new();
    for k in keys {
        let (w, h) = ((k >> 5) as u32, (k & 31) as u32);
        match records.last_mut() {
            Some(r) if r.0 == w => r.1 |= 1 << h,
            _ => records.push((w, 1 << h)),
        }
    }
    let flags = if covered == ALL_HOURS { 0 } else { PARTIAL };
    let out = path(dir, day);
    let ddir = out.parent().context("day directory")?;
    make_dir(&dir.join(DIR))?;
    make_dir(ddir)?;
    sweep_temps(ddir);
    let tmp = ddir.join(format!(
        "{NAME}.{}-{:x}.tmp",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    ));
    let written = (|| -> Result<Option<(u64, u32)>> {
        let mut f = BufWriter::new(File::create(&tmp)?);
        let (bytes, chunks) = write(
            &mut f, day, covered, &revisions, &records, flags, &store, epoch,
        )?;
        f.into_inner()?.sync_all()?;
        adopt(&tmp)?;
        // Checked again now that the slow part is done, outside the lock.
        if !unchanged()? {
            return Ok(None);
        }
        if let Some(h) = hooks.before_lock {
            h();
        }
        let ids: Vec<(PathBuf, FileId)> = read.iter().map(|s| (s.path.clone(), s.id)).collect();
        let published = match (hooks.publisher, hooks.before_rename) {
            (Some(p), None) => {
                let (d, t, o) = (dir.to_owned(), tmp.clone(), out.clone());
                match p.run(move || publish_locked(&d, &ids, &t, &o, None)) {
                    Some(r) => r?,
                    None => publish_locked(dir, &read_ids(&read), &tmp, &out, None)?,
                }
            }
            (_, h) => publish_locked(dir, &ids, &tmp, &out, h)?,
        };
        if !published {
            return Ok(None);
        }
        // Durable after the unlock: a writer never waits for this fsync.
        crate::thp2::sync_dir(ddir)?;
        Ok(Some((bytes, chunks)))
    })();
    let (bytes, chunks) = match written {
        Ok(Some(w)) => w,
        Ok(None) => {
            fs::remove_file(&tmp).ok();
            return Ok(Err(Skipped::Changed));
        }
        Err(e) => {
            fs::remove_file(&tmp).ok();
            return Err(e);
        }
    };
    if let Some(h) = hooks.after_publish {
        h();
    }
    Ok(Ok(Built {
        day,
        hours: covered.count_ones(),
        wallets: records.len() as u64,
        bytes,
        chunks,
        uncovered,
        partial: flags & PARTIAL != 0,
    }))
}

fn read_ids(read: &[Source]) -> Vec<(PathBuf, FileId)> {
    read.iter().map(|s| (s.path.clone(), s.id)).collect()
}

/// Writes a whole index; returns (bytes, chunks).
#[allow(clippy::too_many_arguments)]
fn write(
    out: &mut impl Write,
    day: i64,
    covered: u32,
    revisions: &[[u8; 32]; 24],
    records: &[(u32, u32)],
    flags: u32,
    store: &[u8; 16],
    epoch: u64,
) -> Result<(u64, u32)> {
    let mut zc = zstd::bulk::Compressor::new(19)?;
    zc.include_checksum(true)?;
    let mut offset = 0u64;
    let mut table = Vec::new();
    let mut n = 0u32;
    for c in records.chunks(CHUNK_WALLETS) {
        let mut buf = Vec::with_capacity(c.len() * 5);
        let mut prev = c[0].0;
        for &(w, m) in c {
            ensure!(m & !ALL_HOURS == 0, "mask beyond the day");
            put_uint(&mut buf, (w - prev) as u64);
            buf.extend_from_slice(&m.to_le_bytes()[..3]);
            prev = w;
        }
        let z = zc.compress(&buf)?;
        out.write_all(&z)?;
        table.extend_from_slice(&c[0].0.to_le_bytes());
        table.extend_from_slice(&(c.len() as u32).to_le_bytes());
        table.extend_from_slice(&offset.to_le_bytes());
        table.extend_from_slice(&(z.len() as u32).to_le_bytes());
        offset += z.len() as u64;
        n += 1;
    }
    for r in revisions {
        table.extend_from_slice(r);
    }
    let mut head = Vec::with_capacity(FOOTER_HEAD);
    head.extend_from_slice(&day.to_le_bytes());
    head.extend_from_slice(&covered.to_le_bytes());
    head.extend_from_slice(&n.to_le_bytes());
    head.extend_from_slice(&(records.len() as u64).to_le_bytes());
    head.extend_from_slice(&offset.to_le_bytes());
    head.extend_from_slice(store);
    head.extend_from_slice(&epoch.to_le_bytes());
    debug_assert_eq!(head.len(), FOOTER_HEAD);
    let hash = tables_hash(&table, &head);
    out.write_all(&table)?;
    out.write_all(&head)?;
    out.write_all(&hash)?;
    out.write_all(&VERSION.to_le_bytes())?;
    out.write_all(&flags.to_le_bytes())?;
    out.write_all(MAGIC)?;
    out.write_all(&0u32.to_le_bytes())?;
    Ok((offset + table.len() as u64 + FOOTER as u64, n))
}

/// Temporary files of a day directory older than an hour (an interrupted build).
fn sweep_temps(ddir: &Path) {
    let Ok(entries) = fs::read_dir(ddir) else {
        return;
    };
    for e in entries.flatten() {
        let old = e
            .metadata()
            .ok()
            .and_then(|m| m.modified().ok())
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|d| d.as_secs() >= 3600);
        if old && e.file_name().to_string_lossy().ends_with(".tmp") {
            fs::remove_file(e.path()).ok();
        }
    }
}

/// Owner (uid, gid) given to what this process creates under `days/`
/// ([`adopt_owner`]); unset: the process's own.
static OWNER: std::sync::OnceLock<(u32, u32)> = std::sync::OnceLock::new();

/// Everything this process creates under `days/` from now on (directories,
/// lock file, indexes) is given to `uid:gid` (a `build-wallet-days` run as
/// root on a store the collector owns: the collector must be able to remove
/// and replace it). Set once.
pub fn adopt_owner(uid: u32, gid: u32) {
    let _ = OWNER.set((uid, gid));
}

fn adopt(p: &Path) -> std::io::Result<()> {
    match OWNER.get() {
        Some(&(uid, gid)) => std::os::unix::fs::chown(p, Some(uid), Some(gid)),
        None => Ok(()),
    }
}

/// `p` as a directory (its parent exists), given to the [`adopt_owner`]
/// owner when one is set.
fn make_dir(p: &Path) -> std::io::Result<()> {
    match fs::create_dir(p) {
        Ok(()) => adopt(p),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && p.is_dir() => Ok(()),
        Err(e) => Err(e),
    }
}

/// Checks that this process may write under `dir`'s `days/` so that the
/// collector can still manage it: the user that owns the store
/// (`index.sqlite`), or root, whose files are then given to that owner
/// ([`adopt_owner`], with a warning on stderr). Any other user is refused:
/// the collector could not remove the indexes it made (its seals would
/// then distrust every index, see [`Invalidation`]).
pub fn check_user(dir: &Path) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let index = dir.join("index.sqlite");
    let m = fs::metadata(&index).with_context(|| format!("{}", index.display()))?;
    let (uid, gid) = (m.uid(), m.gid());
    // SAFETY: no arguments, cannot fail.
    let me = unsafe { libc::geteuid() };
    if me == uid {
        return Ok(());
    }
    if me == 0 {
        adopt_owner(uid, gid);
        eprintln!(
            "{}",
            serde_json::json!({"wallet_day_owner": format!("{uid}:{gid}"),
            "warning": "run as root: days/ and what this run writes in it are given to the store's owner"})
        );
        return Ok(());
    }
    bail!(
        "the store {} belongs to uid {uid}, this run is uid {me}: the collector could not remove \
         the indexes it would write. Run it as the store's owner (in the container: \
         `docker exec <container> history2 build-wallet-days ...`, without `-u`; on the host: \
         `sudo -u '#{uid}' ...`)",
        dir.display()
    )
}

/// File of the days lock (in `days/`): an exclusive `flock` held by a
/// builder from its last check of the files it read to its rename, and by
/// [`invalidate`] and [`replace_hour_file`] around their change. One lock
/// for the whole tree: each holder keeps it for milliseconds (a few `statx`,
/// a rename or an unlink), and it never goes away with a day's directory
/// (retention removes those whole). Readers never take it.
pub const LOCK: &str = "wallets.lock";

/// The days lock, held until the file is dropped (or the process dies).
/// Opened read-only when it exists (`flock` needs no write access: a lock
/// file made by another user still locks). `Ok(None)`: there is no `days/`
/// directory, hence no index at all (a builder creates it before its
/// checks); with `create`, `days/` is made instead.
fn lock_days(dir: &Path, create: bool) -> std::io::Result<Option<File>> {
    let days = dir.join(DIR);
    let p = days.join(LOCK);
    let f = match File::open(&p) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if create {
                make_dir(&days)?;
            }
            match fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(&p)
            {
                Ok(f) => {
                    adopt(&p)?;
                    f
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e),
            }
        }
        Err(e) => return Err(e),
    };
    f.lock()?;
    Ok(Some(f))
}

/// How long the days lock took to get (measurements: what a seal waits).
#[doc(hidden)]
pub fn time_lock(dir: &Path) -> std::io::Result<std::time::Duration> {
    let t0 = std::time::Instant::now();
    let l = lock_days(dir, false)?;
    let took = t0.elapsed();
    drop(l);
    Ok(took)
}

/// What to tell an operator whose day index could not be removed.
const REMEDY: &str = "the collector's user must own days/ and everything in it (chown -R \
    <collector uid>:<gid> <store>/days; typically left by a build-wallet-days run as another \
    user). Meanwhile the seal bumped the store's day index epoch: every day index is ignored \
    (wallet reads take the per-hour path, same results) until rebuilt";

/// What [`invalidate`] did. [`Invalidation::Untrusted`]: the index could
/// not be removed; the caller must bump the store's [`epoch`] in the
/// transaction that publishes its change, before its commit
/// ([`Invalidation::commit_with`]), or not commit at all.
#[must_use = "an index that could not be removed must be made untrusted in the commit (Invalidation::commit_with)"]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Invalidation {
    /// No index of the day is left (removed, or there was none).
    Removed,
    /// An index may be left (an error was logged).
    Untrusted,
}

impl Invalidation {
    /// In the transaction that publishes the writer's change: nothing when
    /// the index was removed; else every index is made untrusted (the
    /// store's [`epoch`] bumped) with the commit. An error here must fail
    /// the commit.
    pub fn commit_with(self, tx: &Connection) -> Result<()> {
        if self == Invalidation::Untrusted {
            bump_epoch(tx)?;
        }
        Ok(())
    }
}

fn log_invalidate_error(path: &Path, what: &str, e: &dyn std::fmt::Display) {
    eprintln!(
        "{}",
        serde_json::json!({"wallet_day_index_error": path.display().to_string(),
        "failed": what, "error": e.to_string(), "remedy": REMEDY})
    );
}

/// Removes the index of the day of `hour`: one of its hours was rewritten or
/// removed, its new files already in place (or its `hours` row not yet
/// published). Readers fall back to the per-hour path for that day until
/// the collector's maintenance builds it again. Under the days lock: a
/// builder that checked the old files before has renamed its index by now
/// (removed here), one that checks after sees the new files.
///
/// When the index cannot be removed (any error but "not found", or the lock
/// cannot be taken), the error is logged and [`Invalidation::Untrusted`] is
/// returned: the writer then bumps the store's epoch in its commit, which
/// makes every index untrusted without touching any file (a seal is never
/// held up by this optional index).
pub fn invalidate(dir: &Path, hour: i64) -> Invalidation {
    let p = path(dir, hour.div_euclid(24));
    let lock = match lock_days(dir, false) {
        Ok(Some(l)) => l,
        Ok(None) => return Invalidation::Removed,
        Err(e) => {
            log_invalidate_error(&dir.join(DIR).join(LOCK), "lock", &e);
            return Invalidation::Untrusted;
        }
    };
    let removed = fs::remove_file(&p);
    drop(lock);
    match removed {
        Ok(()) => {
            // Not durable until its directory is synced: after a power loss
            // the index could come back, stamped with the current epoch.
            match sync_removed(&p) {
                Ok(()) => Invalidation::Removed,
                Err(e) => {
                    log_invalidate_error(&p, "sync the directory after removing", &e);
                    Invalidation::Untrusted
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Invalidation::Removed,
        Err(e) => {
            log_invalidate_error(&p, "remove", &e);
            Invalidation::Untrusted
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Tests: the sync of a removed index's directory fails.
    static FAIL_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Syncs the directory of the removed index `p`: its removal durable.
fn sync_removed(p: &Path) -> Result<()> {
    #[cfg(test)]
    if FAIL_SYNC.with(|c| c.get()) {
        bail!("sync {} failed (test)", p.display());
    }
    crate::thp2::sync_dir(p.parent().context("index without directory")?)
}

/// Installs `from` as `to` (a file of a published `hour`, `wallets.t2`),
/// removing the day's index in the same step, under the days lock (`days/`
/// made first when missing, so that the step is always locked): no index
/// built from the file replaced is visible once `to` is the new file. Both
/// directories are synced after the unlock. When the index cannot be
/// removed (or the lock taken), nothing is renamed: an error naming the
/// path and the remedy (the hour keeps its file).
pub fn replace_hour_file(dir: &Path, hour: i64, from: &Path, to: &Path) -> Result<()> {
    let p = path(dir, hour.div_euclid(24));
    let lock = lock_days(dir, true)
        .with_context(|| {
            format!(
                "wallet day index lock {}: {REMEDY}",
                dir.join(DIR).join(LOCK).display()
            )
        })?
        .context("days/ removed while being locked")?;
    let cannot = |e: anyhow::Error, what: &str| {
        e.context(format!(
            "cannot {what} the wallet day index {} before replacing {}: {}",
            p.display(),
            to.display(),
            REMEDY.split(". Meanwhile").next().unwrap_or(REMEDY)
        ))
    };
    match fs::remove_file(&p) {
        // The removal durable before the new file is in place (no epoch to
        // bump here: after a power loss the index must not come back beside
        // the new file). Only when an index was there: one fsync under the
        // lock, for a maintenance rewrite of an indexed day.
        Ok(()) => sync_removed(&p).map_err(|e| cannot(e, "make durable the removal of"))?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(cannot(e.into(), "remove")),
    }
    fs::rename(from, to)?;
    drop(lock);
    crate::thp2::sync_dir(to.parent().context("rename target without directory")?)?;
    Ok(())
}

/// Removes the index directories of days before `first_day` (retention).
/// Returns how many were removed.
pub fn prune_before(dir: &Path, first_day: i64) -> usize {
    let Ok(entries) = fs::read_dir(dir.join(DIR)) else {
        return 0;
    };
    let mut n = 0;
    for e in entries.flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        let Ok(h) = crate::thp2::hour_id(&format!("{name}-00")) else {
            continue;
        };
        if h.div_euclid(24) < first_day && fs::remove_dir_all(e.path()).is_ok() {
            n += 1;
        }
    }
    n
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// An index written by [`write`] for `records`, its tables parsed back.
    fn written(records: &[(u32, u32)], covered: u32) -> Result<(Vec<u8>, DayTables)> {
        let mut revisions = [[0u8; 32]; 24];
        for (h, r) in revisions.iter_mut().enumerate() {
            if covered & (1 << h) != 0 {
                *r = [h as u8 + 1; 32];
            }
        }
        let mut out = Vec::new();
        let (bytes, chunks) = write(
            &mut out, 20_000, covered, &revisions, records, 0, &[9; 16], 7,
        )?;
        assert_eq!(bytes as usize, out.len());
        let t = DayTables::parse(&out, out.len() as u64)?.unwrap();
        assert_eq!(t.chunks.len(), chunks as usize);
        Ok((out, t))
    }

    fn mask(out: &[u8], t: &DayTables, w: u32) -> Result<u32> {
        let Some((k, off, len)) = t.chunk_of(w) else {
            return Ok(0);
        };
        t.mask_in(k, &out[off as usize..off as usize + len as usize], w)
    }

    #[test]
    fn every_wallet_finds_its_hours_across_chunks() -> Result<()> {
        // Ids with gaps and runs, more than two chunks.
        let records: Vec<(u32, u32)> = (0..(2 * CHUNK_WALLETS as u32 + 77))
            .map(|i| {
                (
                    5 + i * 3 + (i / 1000) * 100_000,
                    i.wrapping_mul(2_654_435_761) & ALL_HOURS | 1,
                )
            })
            .collect();
        let (out, t) = written(&records, ALL_HOURS)?;
        assert_eq!((t.chunks.len(), t.wallets), (3, records.len() as u64));
        assert_eq!((t.day, t.covered, t.flags), (20_000, ALL_HOURS, 0));
        for &(w, m) in &records {
            assert_eq!(mask(&out, &t, w)?, m, "wallet {w}");
            // Neighbours that are not in the index.
            for o in [w + 1, w.wrapping_sub(1)] {
                if !records.iter().any(|r| r.0 == o) {
                    assert_eq!(mask(&out, &t, o)?, 0, "wallet {o}");
                }
            }
        }
        assert_eq!(mask(&out, &t, 0)?, 0);
        assert_eq!(mask(&out, &t, u32::MAX)?, 0);
        // A partial day: masks limited to the covered hours.
        let (out, t) = written(&records, 0xff)?;
        assert!(t.covers(3, &[4; 32]) && !t.covers(3, &[5; 32]) && !t.covers(8, &[0; 32]));
        assert_eq!(mask(&out, &t, records[0].0)?, records[0].1 & 0xff);
        Ok(())
    }

    #[test]
    fn truncated_corrupt_or_other_versions_are_refused() -> Result<()> {
        let records: Vec<(u32, u32)> = (0..5000).map(|i| (i * 7, 1 << (i % 24))).collect();
        let (out, t) = written(&records, ALL_HOURS)?;
        let len = out.len() as u64;
        // Truncated anywhere: never parsed as valid tables.
        for cut in [
            1usize,
            2,
            17,
            FOOTER,
            FOOTER + 100,
            out.len() / 2,
            out.len() - 1,
        ] {
            let short = &out[..out.len() - cut];
            assert!(
                DayTables::parse(short, short.len() as u64).is_err_and(|_| true)
                    || DayTables::parse(short, short.len() as u64)
                        .unwrap()
                        .is_err(),
                "cut {cut}"
            );
        }
        // One byte changed in the tables or the footer: refused.
        let table = (t.table) as usize;
        for at in [
            table,
            table + 25,
            out.len() - FOOTER - 3,
            out.len() - FOOTER + 2,
        ] {
            let mut bad = out.clone();
            bad[at] ^= 0x40;
            assert!(DayTables::parse(&bad, len).is_err(), "byte {at}");
        }
        // Another version (1: before store ids, 2: before epochs).
        for other in [1u32, 2, 9] {
            let mut v = out.clone();
            let at = out.len() - 16;
            v[at..at + 4].copy_from_slice(&other.to_le_bytes());
            let e = DayTables::parse(&v, len).unwrap_err();
            assert!(e.is::<OtherVersion>(), "{e:#}");
        }
        // A chunk byte changed: its lookup fails (zstd checksum), never a wrong mask.
        let mut bad = out.clone();
        bad[30] ^= 0x01;
        let (k, off, l) = t.chunk_of(0).unwrap();
        assert!(
            t.mask_in(k, &bad[off as usize..(off + l as u64) as usize], 7)
                .is_err()
        );
        // Tables larger than the tail are asked for.
        let tail = &out[out.len() - FOOTER - 10..];
        assert_eq!(
            DayTables::parse(tail, len)?.unwrap_err(),
            (t.chunks.len() * CHUNK_ENTRY + HOUR_TABLE + FOOTER) as u64
        );
        Ok(())
    }

    /// `out` with its tables and footer head replaced by `tables` and
    /// `head` (48 bytes) and the hash recomputed: a forged file that passes
    /// the checksum.
    fn forge(out: &[u8], t: &DayTables, tables: &[u8], head: &[u8]) -> Vec<u8> {
        let mut f = out[..t.table as usize].to_vec();
        f.extend_from_slice(tables);
        f.extend_from_slice(head);
        f.extend_from_slice(&tables_hash(tables, head));
        f.extend_from_slice(&out[out.len() - 16..]);
        f
    }

    fn head(day: i64, covered: u32, nc: u32, wallets: u64, table: u64) -> Vec<u8> {
        let mut h = Vec::new();
        h.extend_from_slice(&day.to_le_bytes());
        h.extend_from_slice(&covered.to_le_bytes());
        h.extend_from_slice(&nc.to_le_bytes());
        h.extend_from_slice(&wallets.to_le_bytes());
        h.extend_from_slice(&table.to_le_bytes());
        h.extend_from_slice(&[9; 16]);
        h.extend_from_slice(&7u64.to_le_bytes());
        h
    }

    #[test]
    fn forged_sizes_and_ids_are_errors_never_panics_or_huge_allocations() -> Result<()> {
        let records: Vec<(u32, u32)> = (0..100).map(|i| (i * 3, 1)).collect();
        let (out, t) = written(&records, ALL_HOURS)?;
        let hours = &out[out.len() - FOOTER - HOUR_TABLE..out.len() - FOOTER];
        // More chunks than ids allow: refused before any allocation.
        let mut f = out.clone();
        let at = f.len() - FOOTER + 12;
        f[at..at + 4].copy_from_slice(&(MAX_CHUNKS as u32 + 1).to_le_bytes());
        let e = DayTables::parse(&f, f.len() as u64).unwrap_err();
        assert!(format!("{e:#}").contains("chunk count"), "{e:#}");
        // A chunk claimed longer than any chunk can be, hash recomputed.
        let mut table = Vec::new();
        table.extend_from_slice(&0u32.to_le_bytes());
        table.extend_from_slice(&100u32.to_le_bytes());
        table.extend_from_slice(&0u64.to_le_bytes());
        table.extend_from_slice(&(MAX_CHUNK_BYTES + 1).to_le_bytes());
        table.extend_from_slice(hours);
        let mut big = vec![0u8; MAX_CHUNK_BYTES as usize + 1];
        big.extend_from_slice(&table);
        let h = head(20_000, ALL_HOURS, 1, 100, MAX_CHUNK_BYTES as u64 + 1);
        big.extend_from_slice(&h);
        big.extend_from_slice(&tables_hash(&table, &h));
        big.extend_from_slice(&out[out.len() - 16..]);
        let e = DayTables::parse(&big, big.len() as u64).unwrap_err();
        assert!(format!("{e:#}").contains("chunk table"), "{e:#}");
        // Ids past u32 (`first` u32::MAX - 1, then +2) and past u64 (a delta
        // of u64::MAX; the chunk claims 3 records so that its 17 bytes fit
        // the decoded size allowed): errors, never an overflow.
        let chunk = |deltas: &[u64]| {
            let mut raw = Vec::new();
            for d in deltas {
                put_uint(&mut raw, *d);
                raw.extend_from_slice(&[1, 0, 0]);
            }
            raw
        };
        for (deltas, n) in [(vec![0, 2], 2u32), (vec![0, u64::MAX], 3)] {
            let z = zstd::bulk::compress(&chunk(&deltas), 3)?;
            let mut table = Vec::new();
            table.extend_from_slice(&(u32::MAX - 1).to_le_bytes());
            table.extend_from_slice(&n.to_le_bytes());
            table.extend_from_slice(&0u64.to_le_bytes());
            table.extend_from_slice(&(z.len() as u32).to_le_bytes());
            table.extend_from_slice(hours);
            let mut f = z.clone();
            f.extend_from_slice(&table);
            let h = head(20_000, ALL_HOURS, 1, n as u64, z.len() as u64);
            f.extend_from_slice(&h);
            f.extend_from_slice(&tables_hash(&table, &h));
            f.extend_from_slice(&out[out.len() - 16..]);
            let t = DayTables::parse(&f, f.len() as u64)?.unwrap();
            assert_eq!(t.mask_in(0, &z, u32::MAX - 1)?, 1);
            assert!(t.mask_in(0, &z, u32::MAX).is_err(), "{deltas:?}");
        }
        let raw = chunk(&[0, 1]);
        // A chunk frame without its size (streaming): refused, never decoded
        // with a window buffer of its choosing.
        let mut e = zstd::stream::Encoder::new(Vec::new(), 3)?;
        e.include_contentsize(false)?;
        std::io::Write::write_all(&mut e, &raw)?;
        let z = e.finish()?;
        let mut t2 = t.clone();
        t2.chunks = vec![(0, 2, 0, z.len() as u32)];
        assert!(t2.mask_in(0, &z, 0).is_err());
        Ok(())
    }

    /// xorshift64*: deterministic noise without a dependency.
    struct Noise(u64);
    impl Noise {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n.max(1) as u64) as usize
        }
    }

    /// Every lookup a reader makes on `file` (`len` bytes, maybe a tail of
    /// it): never a panic; an error, or the tables and masks of a file.
    fn lookups(file: &[u8], len: u64, wallets: &[u32]) -> Option<(DayTables, Vec<Result<u32>>)> {
        let t = match DayTables::parse(file, len) {
            Ok(Ok(t)) => t,
            Ok(Err(needed)) => {
                assert!(
                    needed <= len
                        && needed <= (MAX_CHUNKS * CHUNK_ENTRY + HOUR_TABLE + FOOTER) as u64
                );
                return None;
            }
            Err(_) => return None,
        };
        assert!(t.chunks.len() <= MAX_CHUNKS);
        assert!(t.chunks.iter().all(|c| c.3 <= MAX_CHUNK_BYTES));
        let base = len - file.len() as u64;
        let masks = wallets
            .iter()
            .map(|&w| {
                let Some((k, off, l)) = t.chunk_of(w) else {
                    return Ok(0);
                };
                let (a, b) = (off.checked_sub(base), (off + l as u64).checked_sub(base));
                let (Some(a), Some(b)) = (a, b) else {
                    bail!("chunk before the tail");
                };
                t.mask_in(k, &file[a as usize..b as usize], w)
            })
            .collect();
        Some((t, masks))
    }

    #[test]
    fn fuzzed_files_never_panic_and_unforged_ones_never_give_a_wrong_mask() -> Result<()> {
        let mut rng = Noise(0x9e37_79b9_7f4a_7c15);
        let records: Vec<(u32, u32)> = (0..5000u32)
            .map(|i| {
                (
                    i * 5 + (i / 700) * 9000,
                    (i.wrapping_mul(2_654_435_761) & ALL_HOURS) | 1,
                )
            })
            .collect();
        let (out, t) = written(&records, ALL_HOURS)?;
        let len = out.len() as u64;
        let truth: BTreeMap<u32, u32> = records.iter().copied().collect();
        let probe: Vec<u32> = (0..12)
            .map(|i| {
                if i % 2 == 0 {
                    records[rng.below(records.len())].0
                } else {
                    rng.next() as u32 % 60_000
                }
            })
            .collect();
        let right = |w: &u32, m: &Result<u32>| {
            m.as_ref()
                .map_or(true, |m| *m == truth.get(w).copied().unwrap_or(0))
        };
        // Truncated files and every tail size.
        // Every cut within the tables, one in 13 in the chunks.
        let cuts = (0..out.len()).filter(|&c| c as u64 >= t.table || c % 13 == 0);
        for cut in cuts {
            lookups(&out[..cut], cut as u64, &probe);
            if let Some((_, masks)) = lookups(&out[cut..], len, &probe) {
                assert!(
                    probe.iter().zip(&masks).all(|(w, m)| right(w, m)),
                    "tail from {cut}"
                );
            }
        }
        // Single bit flips anywhere: an error or the right mask.
        for _ in 0..1500 {
            let mut f = out.clone();
            let at = rng.below(f.len());
            f[at] ^= 1 << rng.below(8);
            if let Some((_, masks)) = lookups(&f, len, &probe) {
                assert!(
                    probe.iter().zip(&masks).all(|(w, m)| right(w, m)),
                    "bit flip at {at}"
                );
            }
        }
        // Forged tables (random entries, hash recomputed): no panic.
        let nc = t.chunks.len();
        let table = out[t.table as usize..out.len() - FOOTER].to_vec();
        for _ in 0..1500 {
            let mut tb = table.clone();
            for _ in 0..1 + rng.below(4) {
                let at = rng.below(tb.len());
                tb[at] = rng.next() as u8;
            }
            let mut h = out[out.len() - FOOTER..out.len() - 32].to_vec();
            if rng.below(4) == 0 {
                let at = rng.below(32);
                h[at] = rng.next() as u8;
            }
            let f = forge(&out, &t, &tb, &h);
            lookups(&f, f.len() as u64, &probe);
            let _ = nc;
        }
        // Random files, half of them ending like an index.
        for _ in 0..1500 {
            let mut f: Vec<u8> = (0..rng.below(3000)).map(|_| rng.next() as u8).collect();
            if rng.below(2) == 0 && f.len() >= FOOTER {
                let n = f.len();
                f[n - 16..n - 12].copy_from_slice(&VERSION.to_le_bytes());
                f[n - 8..n - 4].copy_from_slice(MAGIC);
            }
            lookups(&f, f.len() as u64, &probe);
        }
        Ok(())
    }

    #[test]
    fn the_days_lock_waits_for_its_holder_and_is_released_when_it_goes() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        // No `days/`: no index, nothing to lock, nothing created.
        assert!(lock_days(d, false)?.is_none());
        assert_eq!(invalidate(d, 480_000), Invalidation::Removed);
        assert!(!d.join(DIR).exists());
        let p = path(d, 20_000);
        fs::create_dir_all(p.parent().unwrap())?;
        fs::write(&p, b"index")?;
        let held = lock_days(d, false)?.unwrap();
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| {
                assert_eq!(invalidate(d, 20_000 * 24 + 5), Invalidation::Removed);
                done.store(true, std::sync::atomic::Ordering::SeqCst);
            });
            std::thread::sleep(std::time::Duration::from_millis(200));
            assert!(
                !done.load(std::sync::atomic::Ordering::SeqCst),
                "waits for the holder"
            );
            assert!(p.exists());
            // A holder that goes (or dies: the kernel closes its file).
            drop(held);
        });
        assert!(done.into_inner() && !p.exists());
        // Leftovers of an interrupted build (older than an hour) are swept.
        let ddir = p.parent().unwrap();
        let old = ddir.join("wallets.idx.1-2.tmp");
        fs::write(&old, b"partial")?;
        File::options()
            .write(true)
            .open(&old)?
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(7200))?;
        let fresh = ddir.join("wallets.idx.3-4.tmp");
        fs::write(&fresh, b"in flight")?;
        sweep_temps(ddir);
        assert!(!old.exists() && fresh.exists());
        assert!(d.join(DIR).join(LOCK).exists(), "the lock file stays");
        Ok(())
    }

    /// Epoch of the stores of these tests.
    const E0: u64 = 0x5eed_0000_0000_0001;

    /// A store's `meta` (id `[9; 16]`, epoch [`E0`]) and an index of day
    /// 20 000 covering hour 0 at `row`'s revision, epoch `epoch`.
    fn store_with_index(d: &Path, epoch: u64) -> Result<(Connection, HourRow)> {
        fs::create_dir_all(d)?;
        let db = Connection::open(d.join("index.sqlite"))?;
        db.execute_batch(
            "CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO meta VALUES('store_id', '09090909090909090909090909090909');",
        )?;
        db.execute(
            "INSERT INTO meta VALUES(?1, ?2)",
            rusqlite::params![EPOCH_KEY, (E0 as i64).to_string()],
        )?;
        let row = store_with_index_row();
        let mut revisions = [[0u8; 32]; 24];
        revisions[0] = row.revision();
        let p = path(d, 20_000);
        fs::create_dir_all(p.parent().unwrap())?;
        let mut out = Vec::new();
        write(
            &mut out,
            20_000,
            1,
            &revisions,
            &[(5, 1)],
            0,
            &[9; 16],
            epoch,
        )?;
        fs::write(&p, out)?;
        Ok((db, row))
    }

    #[test]
    fn an_index_is_current_only_for_its_store_and_epoch() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, row) = store_with_index(d, E0)?;
        let rows = vec![(0usize, row.clone())];
        assert_eq!(epoch(&db), Some(E0));
        assert!(is_current(d, &db, 20_000, &rows));
        // Another hour revision, or another hour stored: not current.
        let mut other = row.clone();
        other.receipt = "repaired".into();
        assert!(!is_current(d, &db, 20_000, &[(0, other)]));
        assert!(!is_current(
            d,
            &db,
            20_000,
            &[(0, row.clone()), (1, row.clone())]
        ));
        // Another store id (a store rebuilt from the same archives).
        db.execute(
            "UPDATE meta SET value='00112233445566778899aabbccddeeff' WHERE key='store_id'",
            [],
        )?;
        assert!(!is_current(d, &db, 20_000, &rows), "another store");
        db.execute(
            "UPDATE meta SET value='09090909090909090909090909090909' WHERE key='store_id'",
            [],
        )?;
        assert!(is_current(d, &db, 20_000, &rows));
        // The epoch bumped (a writer that could not remove an index): a
        // fresh random value, another one at each bump, never one seen
        // before (a restored `index.sqlite` whose later bumps climbed back to
        // the stamp of indexes left in `days/` was the failure of a counter).
        let mut seen = std::collections::HashSet::from([E0, 0]);
        for _ in 0..1000 {
            bump_epoch(&db)?;
            let e = epoch(&db).expect("an epoch");
            assert!(seen.insert(e), "epoch {e} drawn again");
            assert!(!is_current(d, &db, 20_000, &rows), "another epoch");
        }
        // Equality only: an index stamped with a higher value than the
        // store's is not current either.
        let now = epoch(&db).unwrap();
        db.execute(
            "UPDATE meta SET value=?2 WHERE key=?1",
            rusqlite::params![EPOCH_KEY, (E0 as i64 - 1).to_string()],
        )?;
        assert!(!is_current(d, &db, 20_000, &rows), "a lower store epoch");
        // An unreadable epoch: nothing is current.
        db.execute("UPDATE meta SET value='x' WHERE key=?1", [EPOCH_KEY])?;
        assert_eq!(epoch(&db), None);
        assert!(!is_current(d, &db, 20_000, &rows));
        // No row (removed by hand): nothing is current, not even an index of
        // epoch 0 (what indexes recorded for "no row" before epochs were
        // random).
        db.execute("DELETE FROM meta WHERE key=?1", [EPOCH_KEY])?;
        assert_eq!(epoch(&db), None);
        let (db0, row0) = store_with_index(&d.join("zero"), 0)?;
        db0.execute("DELETE FROM meta WHERE key=?1", [EPOCH_KEY])?;
        assert!(!is_current(&d.join("zero"), &db0, 20_000, &[(0, row0)]));
        // The next read-write open makes a fresh value; an existing one is
        // kept.
        db.execute_batch(EPOCH_INIT)?;
        let made = epoch(&db).expect("made");
        assert!(!seen.contains(&made) && made != now);
        db.execute_batch(EPOCH_INIT)?;
        assert_eq!(epoch(&db), Some(made));
        assert!(!is_current(d, &db, 20_000, &rows));
        Ok(())
    }

    #[test]
    fn a_removal_not_made_durable_is_untrusted_and_replaces_nothing() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, _) = store_with_index(d, E0)?;
        let p = path(d, 20_000);
        let bytes = fs::read(&p)?;
        drop(lock_days(d, false)?.unwrap());
        // The index is unlinked, but its directory cannot be synced: after
        // a power loss it could come back with the current epoch.
        FAIL_SYNC.with(|c| c.set(true));
        let inv = invalidate(d, 20_000 * 24 + 3);
        FAIL_SYNC.with(|c| c.set(false));
        assert_eq!(inv, Invalidation::Untrusted);
        assert!(!p.exists());
        let t = db.unchecked_transaction()?;
        inv.commit_with(&t)?;
        t.commit()?;
        assert!(epoch(&db).is_some_and(|e| e != E0));
        // No index left: nothing to sync, removed.
        FAIL_SYNC.with(|c| c.set(true));
        assert_eq!(invalidate(d, 20_000 * 24 + 3), Invalidation::Removed);
        FAIL_SYNC.with(|c| c.set(false));
        // `replace_hour_file`: the removal made durable before the rename,
        // else nothing renamed (the hour keeps its file).
        fs::write(&p, &bytes)?;
        let hdir = d.join("hours").join("h");
        fs::create_dir_all(&hdir)?;
        let (from, to) = (hdir.join("new.t2"), hdir.join("wallets.t2"));
        fs::write(&from, b"new")?;
        fs::write(&to, b"old")?;
        FAIL_SYNC.with(|c| c.set(true));
        let e = replace_hour_file(d, 20_000 * 24 + 3, &from, &to);
        FAIL_SYNC.with(|c| c.set(false));
        assert!(e.is_err());
        assert_eq!(fs::read(&to)?, b"old");
        assert!(from.exists());
        replace_hour_file(d, 20_000 * 24 + 3, &from, &to)?;
        assert_eq!(fs::read(&to)?, b"new");
        assert!(!p.exists());
        Ok(())
    }

    /// Whether this process ignores permissions (root): the failure cases
    /// below cannot be made then.
    fn ignores_permissions(d: &Path) -> bool {
        let probe = d.join("perm-probe");
        fs::create_dir(&probe).unwrap();
        fs::set_permissions(&probe, std::os::unix::fs::PermissionsExt::from_mode(0o555)).unwrap();
        let ignored = fs::write(probe.join("x"), b"").is_ok();
        fs::set_permissions(&probe, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
        fs::remove_dir_all(&probe).unwrap();
        ignored
    }

    #[test]
    fn an_index_that_cannot_be_removed_is_reported_untrusted_and_never_replaced_around()
    -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        if ignores_permissions(d) {
            eprintln!("SKIP: permissions are not enforced for this user (root?)");
            return Ok(());
        }
        let (db, _) = store_with_index(d, E0)?;
        let p = path(d, 20_000);
        let ddir = p.parent().unwrap().to_owned();
        // The lock file exists, then the day directory is read-only (a
        // `build-wallet-days` of another user).
        drop(lock_days(d, false)?.unwrap());
        fs::set_permissions(&ddir, fs::Permissions::from_mode(0o555))?;
        let inv = invalidate(d, 20_000 * 24 + 3);
        assert_eq!(inv, Invalidation::Untrusted);
        assert!(p.exists(), "still there");
        // The writer's commit bumps the epoch: the index is no longer current.
        let rows = vec![(0usize, store_with_index_row())];
        let t = db.unchecked_transaction()?;
        inv.commit_with(&t)?;
        t.commit()?;
        assert!(epoch(&db).is_some_and(|e| e != E0));
        assert!(!is_current(d, &db, 20_000, &rows));
        // A day without an index in a read-only directory: nothing to remove.
        assert_eq!(invalidate(d, 20_001 * 24), Invalidation::Removed);
        // `replace_hour_file` refuses before its rename.
        let hdir = d.join("hours").join("h");
        fs::create_dir_all(&hdir)?;
        let (from, to) = (hdir.join("new.t2"), hdir.join("wallets.t2"));
        fs::write(&from, b"new")?;
        fs::write(&to, b"old")?;
        let e = replace_hour_file(d, 20_000 * 24 + 3, &from, &to).unwrap_err();
        assert!(
            format!("{e:#}").contains("cannot remove the wallet day index"),
            "{e:#}"
        );
        assert_eq!(fs::read(&to)?, b"old");
        assert!(from.exists());
        fs::set_permissions(&ddir, fs::Permissions::from_mode(0o755))?;
        // A lock that cannot be taken (no `days/` access at all): untrusted too.
        fs::set_permissions(d.join(DIR), fs::Permissions::from_mode(0o000))?;
        assert_eq!(invalidate(d, 20_000 * 24 + 3), Invalidation::Untrusted);
        assert!(replace_hour_file(d, 20_000 * 24 + 3, &from, &to).is_err());
        assert_eq!(fs::read(&to)?, b"old");
        fs::set_permissions(d.join(DIR), fs::Permissions::from_mode(0o755))?;
        // Writable again: removed, and the file installed.
        replace_hour_file(d, 20_000 * 24 + 3, &from, &to)?;
        assert!(!p.exists() && fs::read(&to)? == b"new");
        Ok(())
    }

    fn store_with_index_row() -> HourRow {
        HourRow {
            name: hour_name(20_000 * 24 * 3_600_000),
            rows: 10,
            blocks: 2,
            data_bytes: 1,
            sig_bytes: 0,
            receipt: "r".into(),
            blocks_file: "blocks.t2".into(),
        }
    }

    #[test]
    fn replace_hour_file_makes_days_so_that_it_is_always_locked() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let hdir = d.join("hours").join("h");
        fs::create_dir_all(&hdir)?;
        let (from, to) = (hdir.join("new.t2"), hdir.join("wallets.t2"));
        fs::write(&from, b"new")?;
        assert!(!d.join(DIR).exists());
        replace_hour_file(d, 20_000 * 24, &from, &to)?;
        assert!(d.join(DIR).join(LOCK).exists(), "days/ and its lock made");
        assert_eq!(fs::read(&to)?, b"new");
        // A lock file this user cannot write still locks (opened read-only).
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(d.join(DIR).join(LOCK), fs::Permissions::from_mode(0o444))?;
        assert!(lock_days(d, false)?.is_some());
        Ok(())
    }

    #[test]
    fn day_names_and_paths() {
        assert_eq!(day_name(20_763), "2026-11-06");
        assert_eq!(
            path(Path::new("/s"), 20_763),
            Path::new("/s/days/2026-11-06/wallets.idx")
        );
    }
}
