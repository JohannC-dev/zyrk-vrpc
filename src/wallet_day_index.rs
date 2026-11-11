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
//!   chunks u32, wallets u64, chunk table offset u64, SHA-256 of the tables
//!   and the footer fields before it (first 16 bytes), version u32, flags u32
//!   ([`PARTIAL`]), magic `THWD`, reserved u32.
//!
//! A lookup reads the tail once (footer and tables, cached by the reader per
//! day), then one chunk: two dependent reads at most.
//!
//! Written to a temporary name in the day's directory, synced, then renamed
//! (and the directory synced): a reader sees the old file or the new one.
//! The rename is done under the days lock ([`LOCK`]), right after a last
//! check that every `wallets.t2` read is still the file read; writers remove
//! the index under the same lock once their new files are in place, so a
//! stale index is never visible (see [`build`]).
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
pub const VERSION: u32 = 1;
pub const FOOTER: usize = 64;
const CHUNK_ENTRY: usize = 20;
const HOUR_TABLE: usize = 24 * 32;
/// Wallets per chunk at most (about 9 KB compressed on real days).
pub const CHUNK_WALLETS: usize = 4096;
/// Bytes read from the end of a file at open (footer and tables).
pub const TAIL: u64 = 64 << 10;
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
        let d = crate::thp2::decompress_within(c, n as u64 * RECORD_MAX)?;
        let mut r = &d[..];
        let mut id = first as u64;
        for i in 0..n {
            id += uint(&mut r)?;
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
        ensure!(&f[56..60] == MAGIC, "not a wallet day index");
        let u32_at = |i: usize| u32::from_le_bytes(f[i..i + 4].try_into().unwrap());
        let u64_at = |i: usize| u64::from_le_bytes(f[i..i + 8].try_into().unwrap());
        if u32_at(48) != VERSION {
            return Err(OtherVersion(u32_at(48)).into());
        }
        let day = u64_at(0) as i64;
        let covered = u32_at(8);
        let nc = u32_at(12) as usize;
        let wallets = u64_at(16);
        let table = u64_at(24);
        let flags = u32_at(52);
        ensure!(covered & !ALL_HOURS == 0, "wallet day hours");
        let size = (nc as u64)
            .checked_mul(CHUNK_ENTRY as u64)
            .and_then(|s| s.checked_add((HOUR_TABLE + FOOTER) as u64))
            .context("wallet day tables")?;
        ensure!(table.checked_add(size) == Some(len), "wallet day tables");
        if size > tail.len() as u64 {
            return Ok(Err(size));
        }
        let t = &tail[tail.len() - size as usize..];
        let hash = tables_hash(&t[..t.len() - FOOTER], &f[..32]);
        ensure!(hash == f[32..48], "wallet day index checksum");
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
        let mut v = Vec::with_capacity(self.tables.wallets as usize);
        for &(first, n, off, len) in &self.tables.chunks {
            let mut c = vec![0u8; len as usize];
            crate::pread::read_exact_at(&self.file, &mut c, off)?;
            let d = crate::thp2::decompress_within(&c, n as u64 * RECORD_MAX)?;
            let mut r = &d[..];
            let mut id = first as u64;
            for _ in 0..n {
                id += uint(&mut r)?;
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

/// Whether the index of `day` covers every hour stored for the day (`rows`,
/// [`day_rows`]), each as of its current revision: nothing to rebuild. A
/// missing, unreadable or older index is not current.
pub fn is_current(dir: &Path, day: i64, rows: &[(usize, HourRow)]) -> bool {
    match DayIndex::open(dir, day) {
        Ok(Some(i)) => {
            rows.iter().all(|(h, r)| i.tables.covers(*h, &r.revision()))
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
    /// An hour of the day changed while the index was built.
    Changed,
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
pub fn build(
    dir: &Path,
    db: &Connection,
    day: i64,
    partial: bool,
) -> Result<std::result::Result<Built, Skipped>> {
    build_with(dir, db, day, partial, &BuildHooks::default())
}

/// Called by [`build_with`] at its worst moments (tests only).
#[doc(hidden)]
#[derive(Default)]
pub struct BuildHooks<'a> {
    /// After the last check of the files read (under the days lock), just
    /// before the rename.
    pub before_rename: Option<&'a dyn Fn()>,
    /// Once the index is in place (the lock released).
    pub after_publish: Option<&'a dyn Fn()>,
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

impl Source {
    /// The same file is still in place.
    fn in_place(&self) -> bool {
        fs::metadata(&self.path).is_ok_and(|m| file_id(&m) == self.id)
    }
    /// [`Source::in_place`], and its footer reads the same.
    fn unchanged(&self) -> bool {
        let Ok(f) = File::open(&self.path) else {
            return false;
        };
        f.metadata().is_ok_and(|m| file_id(&m) == self.id)
            && footer_of(&f, self.id.len).is_ok_and(|b| b == self.footer)
    }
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
    let rows = day_rows(db, day)?;
    if !partial && rows.len() < 24 {
        return Ok(Err(Skipped::Incomplete(rows.len())));
    }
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
    // The hours read are still the ones planned, their files the ones read.
    let unchanged =
        || -> Result<bool> { Ok(day_rows(db, day)? == rows && read.iter().all(Source::unchanged)) };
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
    fs::create_dir_all(ddir)?;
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
        let (bytes, chunks) = write(&mut f, day, covered, &revisions, &records, flags)?;
        f.into_inner()?.sync_all()?;
        // Checked again now that the slow part is done, outside the lock.
        if !unchanged()? {
            return Ok(None);
        }
        {
            // `None`: `days/` removed meanwhile (retention).
            let Some(_lock) = lock_days(dir)? else {
                return Ok(None);
            };
            if !read.iter().all(Source::in_place) {
                return Ok(None);
            }
            if let Some(h) = hooks.before_rename {
                h();
            }
            fs::rename(&tmp, &out)?;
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

/// Writes a whole index; returns (bytes, chunks).
fn write(
    out: &mut impl Write,
    day: i64,
    covered: u32,
    revisions: &[[u8; 32]; 24],
    records: &[(u32, u32)],
    flags: u32,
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
    let mut head = Vec::with_capacity(32);
    head.extend_from_slice(&day.to_le_bytes());
    head.extend_from_slice(&covered.to_le_bytes());
    head.extend_from_slice(&n.to_le_bytes());
    head.extend_from_slice(&(records.len() as u64).to_le_bytes());
    head.extend_from_slice(&offset.to_le_bytes());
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

/// File of the days lock (in `days/`): an exclusive `flock` held by a
/// builder from its last check of the files it read to its rename, and by
/// [`invalidate`] and [`replace_hour_file`] around their change. One lock
/// for the whole tree: each holder keeps it for milliseconds (a few `statx`,
/// a rename or an unlink), and it never goes away with a day's directory
/// (retention removes those whole). Readers never take it.
pub const LOCK: &str = "wallets.lock";

/// The days lock, held until the file is dropped (or the process dies).
/// `Ok(None)`: there is no `days/` directory, hence no index at all (a
/// builder creates it before its checks).
fn lock_days(dir: &Path) -> std::io::Result<Option<File>> {
    let f = match fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(DIR).join(LOCK))
    {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    f.lock()?;
    Ok(Some(f))
}

/// Removes the index of the day of `hour`: one of its hours was rewritten or
/// removed, its new files already in place (or its `hours` row not yet
/// published). Readers fall back to the per-hour path for that day until
/// the collector's maintenance builds it again. Under the days lock: a
/// builder that checked the old files before has renamed its index by now
/// (removed here), one that checks after sees the new files.
pub fn invalidate(dir: &Path, hour: i64) {
    let p = path(dir, hour.div_euclid(24));
    let lock = match lock_days(dir) {
        Ok(Some(l)) => Some(l),
        Ok(None) => return,
        Err(e) => {
            eprintln!(
                "{}",
                serde_json::json!({"wallet_day_lock_error": format!("{e}")})
            );
            None
        }
    };
    let removed = fs::remove_file(&p).is_ok();
    drop(lock);
    if removed && let Some(d) = p.parent() {
        crate::thp2::sync_dir(d).ok();
    }
}

/// Installs `from` as `to` (a file of a published `hour`, `wallets.t2`),
/// removing the day's index in the same step, under the days lock: no
/// index built from the file replaced is visible once `to` is the new
/// file. Both directories are synced after the unlock.
pub fn replace_hour_file(dir: &Path, hour: i64, from: &Path, to: &Path) -> Result<()> {
    let p = path(dir, hour.div_euclid(24));
    let removed = match lock_days(dir) {
        Ok(lock) => {
            let removed = fs::remove_file(&p).is_ok();
            fs::rename(from, to)?;
            drop(lock);
            removed
        }
        Err(e) => {
            // No lock (should not happen): removed before and after.
            eprintln!(
                "{}",
                serde_json::json!({"wallet_day_lock_error": format!("{e}")})
            );
            let a = fs::remove_file(&p).is_ok();
            fs::rename(from, to)?;
            a | fs::remove_file(&p).is_ok()
        }
    };
    crate::thp2::sync_dir(to.parent().context("rename target without directory")?)?;
    if removed && let Some(d) = p.parent() {
        crate::thp2::sync_dir(d).ok();
    }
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

    /// An index written by [`write`] for `records`, its tables parsed back.
    fn written(records: &[(u32, u32)], covered: u32) -> Result<(Vec<u8>, DayTables)> {
        let mut revisions = [[0u8; 32]; 24];
        for (h, r) in revisions.iter_mut().enumerate() {
            if covered & (1 << h) != 0 {
                *r = [h as u8 + 1; 32];
            }
        }
        let mut out = Vec::new();
        let (bytes, chunks) = write(&mut out, 20_000, covered, &revisions, records, 0)?;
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
        // Another version.
        let mut v = out.clone();
        let at = out.len() - 16;
        v[at..at + 4].copy_from_slice(&2u32.to_le_bytes());
        let e = DayTables::parse(&v, len).unwrap_err();
        assert!(e.is::<OtherVersion>(), "{e:#}");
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

    #[test]
    fn day_names_and_paths() {
        assert_eq!(day_name(20_763), "2026-11-06");
        assert_eq!(
            path(Path::new("/s"), 20_763),
            Path::new("/s/days/2026-11-06/wallets.idx")
        );
    }
}
