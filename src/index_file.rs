//! Where a store's `index.sqlite` lives, and how it is opened, in WAL mode.
//!
//! The index is in `journal_mode=WAL`: a reader keeps its snapshot while the
//! collector commits, and the collector's commit never waits for a reader
//! (a rollback journal made a seal wait for the longest reader, and every
//! new reader wait behind the seal: 503 `history_unavailable` each hour).
//!
//! WAL needs `index.sqlite-wal` and `index.sqlite-shm` next to the file,
//! and the readers write the `-shm` (their read marks). The containers mount
//! the store read-only, so the file is in a directory of its own, mounted
//! writable: `index/index-<generation>.sqlite`, named by the symlink
//! `index.sqlite -> index/index-<generation>.sqlite` at the store's root.
//! Every open goes through the link (SQLite resolves it: the `-wal` and
//! `-shm` are those of the real file), so paths stay `<store>/index.sqlite`.
//!
//! The index is replaced (by its migration, by `drop-wallet-tables`) only
//! as a new generation: a file of another name, with its own `-wal` and
//! `-shm`, then the link renamed over. A reader still on the old file keeps
//! its own `-wal`/`-shm`, never shares them with the new file (a `-wal` or
//! `-shm` left next to a file it does not belong to would be read as the
//! file's). Old generations are removed once the link has named another
//! for a while ([`remove_old`]).
//!
//! Every connection that writes the index holds the store's write lock
//! shared ([`open_write`], [`WRITE_LOCK`]); replacing the file holds it
//! exclusive. The writers keep the `-wal` and `-shm` when they close
//! ([`persist_wal`]): readers that cannot create them need them.
//!
//! A store of the old layout (`index.sqlite` a plain file, rollback journal)
//! is still read as before; the collector moves it ([`migrate`]) at its
//! start.
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs::{self, File},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
};

/// The path every process opens: a symlink to the current generation (a
/// plain file in a store of the old layout).
pub const LINK: &str = "index.sqlite";
/// Directory of the generations: the only one readers write (`-shm`).
pub const DIR: &str = "index";
/// Bytes the WAL is truncated to when it restarts after a complete
/// checkpoint: an hour's seal writes about that much.
pub const WAL_SIZE_LIMIT: i64 = 64 << 20;
/// A WAL past this size is logged as a warning (readers that hold snapshots
/// for long keep checkpoints from completing).
pub const WAL_WARN_BYTES: u64 = 1 << 30;
/// Old generations are removed once the link has named another for this
/// long: readers then reopen the new file (pools compare inodes per read).
pub const OLD_GENERATION_AGE: Duration = Duration::from_secs(600);

/// `<store>/index.sqlite`.
pub fn link(dir: &Path) -> PathBuf {
    dir.join(LINK)
}

/// The file `index.sqlite` names now: the generation the link points to, or
/// the link itself when it is a plain file (old layout).
pub fn real_path(dir: &Path) -> Result<PathBuf> {
    let l = link(dir);
    let m = fs::symlink_metadata(&l).with_context(|| format!("{}", l.display()))?;
    if m.file_type().is_symlink() {
        let target = fs::read_link(&l)?;
        Ok(dir.join(target))
    } else {
        Ok(l)
    }
}

/// `true` once the store is in the WAL layout (`index.sqlite` a link).
pub fn is_split(dir: &Path) -> bool {
    fs::symlink_metadata(link(dir)).is_ok_and(|m| m.file_type().is_symlink())
}

fn suffixed(path: &Path, suffix: &str) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(suffix);
    PathBuf::from(s)
}

/// The `-wal` of a database file.
pub fn wal_path(file: &Path) -> PathBuf {
    suffixed(file, "-wal")
}

/// The `-shm` of a database file.
pub fn shm_path(file: &Path) -> PathBuf {
    suffixed(file, "-shm")
}

/// The settings of a connection that writes the index (they are per
/// connection; `journal_mode=WAL` is the file's own). `synchronous=FULL`:
/// each commit syncs the WAL, so a committed hour survives a power loss
/// (with NORMAL the last commits before one could be lost while the hour's
/// files and `addrs.bin`, synced before, stay; one fsync per commit, fewer
/// than the rollback journal's). The WAL is truncated to
/// [`WAL_SIZE_LIMIT`] when it restarts.
/// The `-wal` and `-shm` are kept when the connection closes
/// ([`persist_wal`]).
pub fn writer_pragmas(db: &Connection) -> Result<()> {
    db.execute_batch(&format!(
        "PRAGMA synchronous=FULL; PRAGMA journal_size_limit={WAL_SIZE_LIMIT};"
    ))?;
    persist_wal(db, "main")
}

/// `SQLITE_FCNTL_PERSIST_WAL` on database `schema` of `db`: when it is the
/// last connection to close, SQLite checkpoints and empties the `-wal` but
/// keeps it and the `-shm`, instead of deleting both. Readers in SQLite's
/// read-only `-shm` mode (funrun, [`allow_readonly_shm`]) cannot create
/// them, and fail without them ("attempt to write a readonly database").
/// Every connection that writes the index sets it.
pub fn persist_wal(db: &Connection, schema: &str) -> Result<()> {
    let name = std::ffi::CString::new(schema)?;
    let mut on: std::ffi::c_int = 1;
    // SAFETY: a valid connection handle, a NUL-terminated name and a
    // pointer to an int, as SQLITE_FCNTL_PERSIST_WAL takes.
    let rc = unsafe {
        rusqlite::ffi::sqlite3_file_control(
            db.handle(),
            name.as_ptr(),
            rusqlite::ffi::SQLITE_FCNTL_PERSIST_WAL,
            (&mut on as *mut std::ffi::c_int).cast(),
        )
    };
    ensure!(
        rc == rusqlite::ffi::SQLITE_OK,
        "SQLITE_FCNTL_PERSIST_WAL on {schema}: {rc}"
    );
    Ok(())
}

/// The store-wide write lock, `index/write.lock` (`flock`): every
/// connection that writes the index holds it shared for its life
/// ([`open_write`]); replacing the index file (migration, [`publish`])
/// holds it exclusive, so that no write lands in a file about to be
/// replaced (it would be lost).
pub const WRITE_LOCK: &str = "write.lock";

fn lock_file(dir: &Path) -> Result<File> {
    let idir = dir.join(DIR);
    fs::create_dir_all(&idir)?;
    Ok(fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(idir.join(WRITE_LOCK))?)
}

/// The write lock held exclusive ([`WRITE_LOCK`]): no connection writes
/// the index meanwhile.
pub struct Exclusive(#[allow(dead_code)] File);

/// Takes the write lock exclusive, without waiting: an error while any
/// process (the collector, a maintenance tool) has the index open for
/// writing.
pub fn lock_exclusive(dir: &Path) -> Result<Exclusive> {
    let f = lock_file(dir)?;
    f.try_lock().map_err(|_| {
        anyhow::anyhow!(
            "{} is held: a process writes the index (the collector or a maintenance tool); stop it first",
            dir.join(DIR).join(WRITE_LOCK).display()
        )
    })?;
    Ok(Exclusive(f))
}

/// A connection that writes the index ([`open_write`]), with the write
/// lock held shared until it is dropped (the connection closes first).
pub struct Writer {
    db: Connection,
    _lock: File,
}
impl std::ops::Deref for Writer {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        &self.db
    }
}
impl std::ops::DerefMut for Writer {
    fn deref_mut(&mut self) -> &mut Connection {
        &mut self.db
    }
}

/// Opens the index for writing (through the link), with [`writer_pragmas`]
/// and the write lock held shared (waits while the index is replaced:
/// seconds per GB for a migration). Every writer of the index opens it so.
pub fn open_write(dir: &Path) -> Result<Writer> {
    let lock = lock_file(dir)?;
    lock.lock_shared()?;
    let db = Connection::open(link(dir))?;
    writer_pragmas(&db)?;
    Ok(Writer { db, _lock: lock })
}

/// Opens `path` (a store's `index.sqlite`) read-only for reading, and
/// checks it can be read in WAL mode ([`check_reader`]).
pub fn open_read(path: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .with_context(|| format!("open {}", path.display()))?;
    // The check reads (a commit of the old layout, a WAL recovery): callers
    // set their own timeout afterwards.
    db.busy_timeout(Duration::from_secs(5))?;
    check_reader(&db, path, readonly_shm_allowed())?;
    Ok(db)
}

static READONLY_SHM: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Lets this process read an index in WAL mode whose `-shm` it cannot
/// write, as SQLite allows (its read-only `-shm` mode: the `-shm` and `-wal`
/// exist and are readable, kept by the collector's open connection;
/// <https://sqlite.org/wal.html#readonly>). For the readers that must not
/// write anything in the store: funrun's orchestrator (uid 0 without
/// `CAP_DAC_OVERRIDE`) and its sandboxes (Landlock read-only, an account's
/// uid), which share it with untrusted code: a `-shm` they could write
/// could be made to corrupt the collector's checkpoints. Every other
/// reader requires a writable `-shm` ([`check_reader`]). Logged once.
pub fn allow_readonly_shm() {
    READONLY_SHM.store(true, std::sync::atomic::Ordering::Relaxed);
}

fn readonly_shm_allowed() -> bool {
    READONLY_SHM.load(std::sync::atomic::Ordering::Relaxed)
}

/// A read-only connection to an index in WAL mode writes the file's `-shm`
/// (its read marks; created when missing). When it cannot, SQLite falls
/// back to a read-only `-shm` (or cannot open the WAL at all, with no
/// `-shm`): unless `readonly_shm` ([`allow_readonly_shm`]), this fails at
/// once instead, naming the directory to mount writable. Reads the file's
/// header (a read transaction, ended).
pub fn check_reader(db: &Connection, path: &Path, readonly_shm: bool) -> Result<()> {
    // The link resolved by hand (no `realpath`: funrun's sandboxes allow
    // `readlink` but not every call it makes).
    let real = match fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_symlink() => {
            let target = fs::read_link(path)?;
            path.parent().unwrap_or(Path::new("/")).join(target)
        }
        _ => path.to_path_buf(),
    };
    let dir = real.parent().unwrap_or(Path::new("/")).to_path_buf();
    let hint = || {
        if readonly_shm {
            format!(
                "{}: an index in WAL mode read with a read-only -shm needs its -wal and \
                 -shm in {} to exist and be readable (the collector's connections keep them, \
                 SQLITE_FCNTL_PERSIST_WAL); start the collector once",
                path.display(),
                dir.display()
            )
        } else {
            format!(
                "{}: an index in WAL mode is read with its -shm, which readers write: \
                 the directory {} must be writable (it is mounted read-write; see docs/DEPLOY.md, \
                 \"index/\")",
                path.display(),
                dir.display()
            )
        }
    };
    // The header read opens the WAL when the file is in WAL mode (and
    // there is a -wal).
    if let Err(e) = db.query_row("PRAGMA schema_version", [], |r| r.get::<_, i64>(0)) {
        if (readonly_shm || !writable(&dir)) && real.exists() {
            return Err(anyhow::Error::from(e).context(hint()));
        }
        return Err(anyhow::Error::from(e).context(format!("read {}", path.display())));
    }
    let mode: String = db.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
    let shm = shm_path(&real);
    if mode.eq_ignore_ascii_case("wal") && !access(&shm, libc::R_OK | libc::W_OK) {
        if readonly_shm && access(&shm, libc::R_OK) {
            static SAID: std::sync::Once = std::sync::Once::new();
            SAID.call_once(|| {
                eprintln!(
                    "{}",
                    json!({"index_readonly_shm": path.display().to_string(),
                        "note": "WAL index read with a read-only -shm (SQLite's read-only WAL mode)"})
                )
            });
            return Ok(());
        }
        bail!("{}", hint());
    }
    Ok(())
}

/// `access(2)`: no file descriptor is opened. Closing a descriptor of a file
/// this process has SQLite connections to drops their POSIX locks.
fn access(path: &Path, mode: libc::c_int) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Ok(c) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: `c` is a valid NUL-terminated path.
    unsafe { libc::access(c.as_ptr(), mode) == 0 }
}

fn writable(dir: &Path) -> bool {
    access(dir, libc::W_OK | libc::X_OK)
}

/// A descriptor of the index file of inode `ino` (`path`, when it still is
/// that file), for reads beside SQLite (the B-tree read-ahead). Never closed
/// while the file is the current index of its store: POSIX locks are per
/// process and file, and closing any descriptor of the file drops the locks
/// of every SQLite connection of the process to it (a WAL reader's shared
/// lock tells the collector it is not the last connection, which would
/// otherwise empty the `-wal` in use). Shared by `(device, inode)`, so a
/// file is never opened twice; descriptors of files `path` no longer names
/// are closed once unused (nothing writes a replaced file), other stores'
/// left alone.
pub fn handle(path: &Path, ino: u64) -> Option<Arc<File>> {
    type Key = (u64, u64);
    /// Per file: the store path it was opened by, the descriptor.
    type Open = HashMap<Key, (PathBuf, Arc<File>)>;
    static OPEN: Mutex<Option<Open>> = Mutex::new(None);
    let mut g = OPEN.lock().unwrap();
    let map = g.get_or_insert_with(HashMap::new);
    let current: Option<Key> = fs::metadata(path).ok().map(|m| (m.dev(), m.ino()));
    map.retain(|k, (p, f)| p != path || Some(*k) == current || Arc::strong_count(f) > 1);
    let current = current.filter(|c| c.1 == ino)?;
    if let Some((_, f)) = map.get(&current) {
        return Some(f.clone());
    }
    // The mutex is held: nothing else opens it meanwhile. The file can be
    // replaced between the `stat` and the `open`: then the descriptor is of
    // the new current file, kept all the same (under its own key).
    let f = Arc::new(File::open(path).ok()?);
    let got = f.metadata().ok().map(|m| (m.dev(), m.ino()))?;
    if let Some((_, held)) = map.get(&got) {
        // Only if the link went back to a file still held: keep both
        // (closing either would drop the locks), the second for good.
        static SPARE: Mutex<Vec<Arc<File>>> = Mutex::new(Vec::new());
        SPARE.lock().unwrap().push(f);
        return (got == current).then(|| held.clone());
    }
    map.insert(got, (path.to_path_buf(), f.clone()));
    (got == current).then_some(f)
}

/// A name for a new generation, unused in `index/`.
fn new_generation(idir: &Path) -> PathBuf {
    let ms = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());
    let mut n = ms;
    loop {
        let p = idir.join(format!("index-{n:013}.sqlite"));
        if !p.exists() && !wal_path(&p).exists() && !shm_path(&p).exists() {
            return p;
        }
        n += 1;
    }
}

/// A temporary name in `index/` for a file to [`publish`] (on the same file
/// system as the generations). [`sweep_temp`] removes one left over.
pub fn temp_path(dir: &Path, what: &str) -> Result<PathBuf> {
    let idir = dir.join(DIR);
    fs::create_dir_all(&idir)?;
    Ok(idir.join(format!("{what}.tmp.sqlite")))
}

fn is_temp(name: &str) -> bool {
    name.contains(".tmp.sqlite") || name.starts_with(".link.tmp")
}

/// Removes temporary files left in `index/` by an interrupted [`publish`].
/// Only while nothing publishes (the collector's start, its locks held).
pub fn sweep_temp(dir: &Path) -> Result<u64> {
    let idir = dir.join(DIR);
    let mut n = 0;
    let Ok(rd) = fs::read_dir(&idir) else {
        return Ok(0);
    };
    for e in rd.flatten() {
        if e.file_name().to_str().is_some_and(is_temp) {
            fs::remove_file(e.path())?;
            n += 1;
        }
    }
    let _ = fs::remove_file(dir.join(".index.link.tmp"));
    Ok(n)
}

/// Makes `file` (a complete database in `index/`, closed, no connection
/// to it) the store's index: in WAL mode, renamed to a new generation,
/// then the link renamed over `index.sqlite` (a plain file of the old
/// layout included). Every step is synced: after a power loss the link
/// names either the old index or the new one, whole. Returns the new
/// generation.
pub fn publish(dir: &Path, file: &Path, _lock: &Exclusive) -> Result<PathBuf> {
    let idir = dir.join(DIR);
    ensure!(
        file.parent() == Some(idir.as_path()),
        "{} is not in {}",
        file.display(),
        idir.display()
    );
    {
        let db = Connection::open(file)?;
        let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        ensure!(
            mode == "wal",
            "journal_mode=WAL of {}: {mode}",
            file.display()
        );
        // The last connection to close checkpoints and removes the -wal.
    }
    ensure!(
        !wal_path(file).exists(),
        "{} left after its close",
        wal_path(file).display()
    );
    let _ = fs::remove_file(shm_path(file));
    File::open(file)?.sync_all()?;
    let generation = new_generation(&idir);
    crate::thp2::rename_durable(file, &generation)?;
    let name = generation.file_name().context("generation name")?;
    let target = Path::new(DIR).join(name);
    let tmp = dir.join(".index.link.tmp");
    let _ = fs::remove_file(&tmp);
    std::os::unix::fs::symlink(&target, &tmp)?;
    crate::thp2::rename_durable(&tmp, &link(dir))?;
    Ok(generation)
}

/// Creates the index of a new store: `schema` run on a new file, published
/// as its first generation. `index.sqlite` must not exist.
pub fn create(dir: &Path, schema: &str) -> Result<()> {
    ensure!(
        fs::symlink_metadata(link(dir)).is_err(),
        "{} exists",
        link(dir).display()
    );
    let tmp = temp_path(dir, "create")?;
    let _ = fs::remove_file(&tmp);
    {
        let db = Connection::open(&tmp)?;
        db.execute_batch(schema)?;
    }
    publish(dir, &tmp, &lock_exclusive(dir)?)?;
    Ok(())
}

/// Moves an index of the old layout (`index.sqlite` a plain file, rollback
/// journal) into `index/` in WAL mode: copied byte for byte under a read
/// transaction (no write can commit meanwhile), the copy published
/// ([`publish`]). The old file is left to the readers that have it open
/// (it is unlinked: its space is freed once they close it); they reopen
/// the new one, whose inode differs. `None` when already done. The caller
/// is the index's only writer (the collector at its start, its locks
/// held): a connection that writes the old file after the copy would lose
/// its writes.
pub fn migrate(dir: &Path) -> Result<Option<Value>> {
    if is_split(dir) || !link(dir).exists() {
        return Ok(None);
    }
    migrate_locked(dir, &lock_exclusive(dir)?)
}

/// [`migrate`] under a write lock taken by the caller: from the copy to the
/// new link, no write to the old file (a connection that writes the index
/// waits for the lock, then opens the new file).
pub fn migrate_locked(dir: &Path, lock: &Exclusive) -> Result<Option<Value>> {
    let l = link(dir);
    if is_split(dir) || !l.exists() {
        return Ok(None);
    }
    let t0 = Instant::now();
    let tmp = temp_path(dir, "migrate")?;
    let _ = fs::remove_file(&tmp);
    let bytes;
    {
        let db = Connection::open(&l)?;
        db.busy_timeout(Duration::from_secs(60))?;
        // Recovers a hot journal of an interrupted write first.
        let _: i64 = db.query_row("PRAGMA schema_version", [], |r| r.get(0))?;
        let mode: String = db.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        if mode == "wal" {
            // A WAL next to the plain file (by hand): everything into the file.
            let (busy, log, done): (i64, i64, i64) =
                db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?;
            ensure!(
                busy == 0 && log == done,
                "{} in WAL mode, checkpoint incomplete (readers?): retry",
                l.display()
            );
        }
        db.execute_batch("BEGIN")?;
        let _: i64 = db.query_row("SELECT count(*) FROM sqlite_schema", [], |r| r.get(0))?;
        bytes = fs::copy(&l, &tmp).with_context(|| format!("copy to {}", tmp.display()))?;
        db.execute_batch("COMMIT")?;
    }
    let result = (|| -> Result<PathBuf> {
        {
            // The whole file (no quick_check: minutes on a large index, the
            // collector not collecting meanwhile; a byte copy under a read
            // lock is the file).
            let db = Connection::open(&tmp)?;
            let (pages, size): (u64, u64) = db.query_row(
                "SELECT * FROM pragma_page_count, pragma_page_size",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            ensure!(
                pages * size == bytes,
                "copy of {} bytes, {pages} pages of {size}",
                bytes
            );
        }
        publish(dir, &tmp, lock)
    })();
    let generation = match result {
        Ok(g) => g,
        Err(e) => {
            let _ = fs::remove_file(&tmp);
            let _ = fs::remove_file(wal_path(&tmp));
            let _ = fs::remove_file(shm_path(&tmp));
            return Err(e);
        }
    };
    Ok(Some(json!({
        "index_migrated_to_wal": generation.display().to_string(),
        "bytes": bytes,
        "seconds": t0.elapsed().as_secs_f64(),
    })))
}

/// Removes the generations in `index/` other than the current one (with
/// their `-wal` and `-shm`), once the link has named the current one for
/// `min_age`. Readers still on an old one keep their open descriptors.
/// Returns the bytes freed (as names: space comes back once closed).
pub fn remove_old(dir: &Path, min_age: Duration) -> Result<u64> {
    if !is_split(dir) {
        return Ok(0);
    }
    let since = fs::symlink_metadata(link(dir))?
        .modified()?
        .elapsed()
        .unwrap_or_default();
    if since < min_age {
        return Ok(0);
    }
    let current = real_path(dir)?;
    let current = current.file_name().context("generation name")?;
    let mut freed = 0;
    for e in fs::read_dir(dir.join(DIR))?.flatten() {
        let name = e.file_name();
        let Some(n) = name.to_str() else { continue };
        let base = n
            .strip_suffix("-wal")
            .or_else(|| n.strip_suffix("-shm"))
            .unwrap_or(n);
        if !(base.starts_with("index-") && base.ends_with(".sqlite")) || base == current {
            continue;
        }
        freed += e.metadata().map_or(0, |m| m.len());
        fs::remove_file(e.path())?;
    }
    Ok(freed)
}

/// What [`checkpoint`] did.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Checkpoint {
    /// Frames in the WAL, and those in the file (-1, -1: not in WAL mode).
    pub frames: i64,
    pub checkpointed: i64,
    /// The WAL was emptied (`TRUNCATE`: no reader was reading from it).
    pub truncated: bool,
    /// Size of the `-wal` and `-shm` afterwards.
    pub wal_bytes: u64,
    pub shm_bytes: u64,
}
impl Checkpoint {
    pub fn json(&self) -> Value {
        json!({"index_wal": {"frames": self.frames, "checkpointed": self.checkpointed,
            "truncated": self.truncated, "wal_bytes": self.wal_bytes, "shm_bytes": self.shm_bytes}})
    }
}

/// Copies the WAL's frames into the file (`PASSIVE`: never waits; frames a
/// reader's snapshot still needs stay), then, when all are in, empties the
/// WAL (`TRUNCATE`, tried without waiting: it fails while a reader still
/// reads from the WAL, and is tried again next time). The autocheckpoint
/// (every 1000 pages, at commit) does the same `PASSIVE` copy; this bounds
/// the file between seals. `busy` is the connection's busy timeout, set
/// back afterwards.
pub fn checkpoint(db: &Connection, dir: &Path, busy: Duration) -> Result<Checkpoint> {
    let row = |sql: &str| -> Result<(i64, i64, i64)> {
        Ok(db.query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?)
    };
    let (_, frames, checkpointed) = row("PRAGMA wal_checkpoint(PASSIVE)")?;
    let mut c = Checkpoint {
        frames,
        checkpointed,
        ..Default::default()
    };
    if frames > 0 && frames == checkpointed {
        db.busy_timeout(Duration::ZERO)?;
        let r = row("PRAGMA wal_checkpoint(TRUNCATE)");
        db.busy_timeout(busy)?;
        c.truncated = matches!(r, Ok((0, 0, _)));
    }
    if let Ok(real) = real_path(dir) {
        c.wal_bytes = fs::metadata(wal_path(&real)).map_or(0, |m| m.len());
        c.shm_bytes = fs::metadata(shm_path(&real)).map_or(0, |m| m.len());
    }
    Ok(c)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::fs::PermissionsExt;
    use std::process::{Command, Stdio};

    const CHILD: &str = "INDEX_WAL_WRITER_CHILD";

    fn chmod(path: &Path, mode: u32) {
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    /// The permission tests need permissions enforced: as root (or with
    /// `CAP_DAC_OVERRIDE`) they would pass for nothing, so they fail.
    fn require_non_root() {
        // SAFETY: no arguments, cannot fail.
        assert!(
            unsafe { libc::geteuid() } != 0,
            "run these tests as a non-root user: root ignores the permissions they test"
        );
    }

    fn count(db: &Connection) -> i64 {
        db.query_row("SELECT count(*) FROM t", [], |r| r.get(0))
            .unwrap()
    }

    /// The writer of [`a_long_reader_neither_blocks_the_writer_nor_new_readers`],
    /// in its own process (run by it; does nothing otherwise). Never waits
    /// for a lock (busy timeout 0): a commit that had to wait fails.
    #[test]
    fn writer_child() {
        let Some(dir) = std::env::var_os(CHILD) else {
            return;
        };
        let dir = PathBuf::from(dir);
        let mut input = BufReader::new(std::io::stdin().lock());
        let mut wait = |want: &str| {
            let mut line = String::new();
            input.read_line(&mut line).unwrap();
            assert_eq!(line.trim(), want);
        };
        let say = |s: String| {
            println!("CHILD {s}");
            std::io::stdout().flush().unwrap();
        };
        let db = open_write(&dir).unwrap();
        db.busy_timeout(Duration::ZERO).unwrap();
        // A small cache: the transaction's pages spill to the WAL before
        // the commit (with a rollback journal, a spill locks readers out).
        db.execute_batch("PRAGMA cache_size=50; BEGIN IMMEDIATE")
            .unwrap();
        db.execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<20000)
             INSERT INTO t SELECT randomblob(200) FROM n",
            [],
        )
        .unwrap();
        say("open".into());
        wait("commit");
        let t0 = Instant::now();
        db.execute_batch("COMMIT").unwrap();
        say(format!("committed {}", t0.elapsed().as_millis()));
        for _ in 0..2 {
            wait("checkpoint");
            let c = checkpoint(&db, &dir, Duration::ZERO).unwrap();
            say(format!(
                "checkpoint {} {} {} {}",
                c.frames, c.checkpointed, c.truncated, c.wal_bytes
            ));
        }
    }

    /// One writer process, readers of this process opened read-only in a
    /// store whose only writable directory is `index/` (as the containers
    /// mount it). A reader holding a read transaction does not make the
    /// writer's commit wait (the writer never waits: busy timeout 0); a
    /// reader opened during the write transaction, and its commit, reads at
    /// once; the long reader keeps its snapshot; the WAL is emptied once it
    /// ends.
    #[test]
    fn a_long_reader_neither_blocks_the_writer_nor_new_readers() {
        require_non_root();
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        create(dir, "CREATE TABLE t(x); INSERT INTO t VALUES(1);").unwrap();
        assert!(is_split(dir));
        let real = real_path(dir).unwrap();
        assert!(!wal_path(&real).exists() && !shm_path(&real).exists());
        // The store read-only, `index/` writable.
        chmod(dir, 0o555);
        let path = link(dir);
        let long = open_read(&path).unwrap();
        long.busy_timeout(Duration::ZERO).unwrap();
        // Read-only connections.
        assert!(long.execute("INSERT INTO t VALUES(2)", []).is_err());
        long.execute_batch("BEGIN").unwrap();
        assert_eq!(count(&long), 1);

        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "index_file::tests::writer_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD, dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut to = child.stdin.take().unwrap();
        let mut from = BufReader::new(child.stdout.take().unwrap());
        let mut next = || -> String {
            loop {
                let mut line = String::new();
                assert!(from.read_line(&mut line).unwrap() > 0, "child ended");
                // The harness may print the test's name on the same line.
                if let Some((_, s)) = line.trim().split_once("CHILD ") {
                    return s.to_owned();
                }
            }
        };
        assert_eq!(next(), "open");
        // A new reader during the write transaction (its pages already in
        // the WAL): reads at once.
        let t0 = Instant::now();
        let during = open_read(&path).unwrap();
        during.busy_timeout(Duration::ZERO).unwrap();
        assert_eq!(count(&during), 1);
        during.execute_batch("BEGIN").unwrap();
        assert_eq!(count(&during), 1);
        assert!(t0.elapsed() < Duration::from_secs(1));
        // The commit, two read transactions open: no wait.
        writeln!(to, "commit").unwrap();
        let committed = next();
        assert!(committed.starts_with("committed "), "{committed}");
        let ms: u64 = committed["committed ".len()..].parse().unwrap();
        assert!(ms < 1000, "commit took {ms} ms");
        eprintln!("commit beside two open readers: {ms} ms");
        // Snapshots kept; a new read sees the commit.
        assert_eq!(count(&long), 1);
        assert_eq!(count(&during), 1);
        during.execute_batch("COMMIT").unwrap();
        assert_eq!(count(&during), 20001);
        let after = open_read(&path).unwrap();
        assert_eq!(count(&after), 20001);
        // The long reader keeps the WAL from being emptied...
        writeln!(to, "checkpoint").unwrap();
        let c = next();
        eprintln!("checkpoint, a reader on the old snapshot: {c}");
        let f: Vec<&str> = c.split(' ').collect();
        assert_eq!(f[3], "false", "{c}");
        assert!(f[4].parse::<u64>().unwrap() > 0, "{c}");
        // ... until it ends.
        long.execute_batch("COMMIT").unwrap();
        writeln!(to, "checkpoint").unwrap();
        let c = next();
        eprintln!("checkpoint, no reader in a transaction: {c}");
        let f: Vec<&str> = c.split(' ').collect();
        assert_eq!((f[3], f[4]), ("true", "0"), "{c}");
        drop(to);
        assert!(child.wait().unwrap().success());
        assert_eq!(count(&long), 20001);
        chmod(dir, 0o755);
    }

    /// A read-only connection that cannot write the `-shm` fails at its
    /// open, naming the directory to make writable, instead of reading in
    /// SQLite's fallback mode.
    #[test]
    fn a_reader_without_a_writable_shm_fails_clearly() {
        require_non_root();
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        create(dir, "CREATE TABLE t(x); INSERT INTO t VALUES(1);").unwrap();
        let idir = dir.join(DIR);
        // No -shm, and none can be made.
        chmod(dir, 0o555);
        chmod(&idir, 0o555);
        let e = open_read(&link(dir)).unwrap_err();
        assert!(format!("{e:#}").contains("must be writable"), "{e:#}");
        // A -shm (a writer has it open), not writable by readers.
        chmod(&idir, 0o755);
        let w = open_write(dir).unwrap();
        w.execute("INSERT INTO t VALUES(2)", []).unwrap();
        let real = real_path(dir).unwrap();
        assert!(shm_path(&real).exists());
        chmod(&shm_path(&real), 0o444);
        chmod(&idir, 0o555);
        let e = open_read(&link(dir)).unwrap_err();
        assert!(format!("{e:#}").contains("must be writable"), "{e:#}");
        // Unless allowed (funrun): SQLite's read-only -shm mode, which sees
        // the writer's commits.
        let ro = Connection::open_with_flags(link(dir), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        check_reader(&ro, &link(dir), true).unwrap();
        assert_eq!(count(&ro), 2);
        w.execute("INSERT INTO t VALUES(3)", []).unwrap();
        assert_eq!(count(&ro), 3);
        ro.execute_batch("BEGIN").unwrap();
        assert_eq!(count(&ro), 3);
        w.execute("INSERT INTO t VALUES(4)", []).unwrap();
        assert_eq!(count(&ro), 3, "its snapshot");
        ro.execute_batch("COMMIT").unwrap();
        assert_eq!(count(&ro), 4);
        drop(ro);
        // Writable again: reads.
        chmod(&idir, 0o755);
        chmod(&shm_path(&real), 0o644);
        assert_eq!(count(&open_read(&link(dir)).unwrap()), 4);
        drop(w);
        chmod(dir, 0o755);
    }

    /// An index of the old layout is moved into `index/` in WAL mode; a
    /// reader of the old file keeps reading it; a new generation replaces
    /// the current one with no `-wal` or `-shm` of another file next to it,
    /// and old generations go once unused.
    #[test]
    fn migration_and_new_generations_never_share_a_wal() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        {
            let db = Connection::open(link(dir)).unwrap();
            db.execute_batch(
                "PRAGMA journal_mode=DELETE; CREATE TABLE t(x);
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1000)
                 INSERT INTO t SELECT randomblob(100) FROM n;",
            )
            .unwrap();
        }
        let old = open_read(&link(dir)).unwrap();
        old.execute_batch("BEGIN").unwrap();
        assert_eq!(count(&old), 1000);
        let old_ino = fs::metadata(link(dir)).unwrap().ino();
        old.execute_batch("COMMIT").unwrap();
        // A connection open for writing (it holds the write lock shared):
        // no move, which would lose its later writes.
        let tool = open_write(dir).unwrap();
        let e = migrate(dir).unwrap_err();
        assert!(format!("{e:#}").contains("write.lock is held"), "{e:#}");
        assert!(!is_split(dir));
        drop(tool);
        // A writer that opens during the move waits for it, then writes the
        // new file: its write is not lost in the old one.
        let lock = lock_exclusive(dir).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let writer = {
            let dir = dir.to_path_buf();
            std::thread::spawn(move || {
                let w = open_write(&dir).unwrap();
                tx.send(()).unwrap();
                w.execute("INSERT INTO t VALUES(-1)", []).unwrap();
            })
        };
        std::thread::sleep(Duration::from_millis(200));
        assert!(rx.try_recv().is_err(), "the writer waits for the move");
        let v = migrate_locked(dir, &lock).unwrap().expect("migrated");
        eprintln!("{v}");
        drop(lock);
        writer.join().unwrap();
        assert_eq!(count(&open_read(&link(dir)).unwrap()), 1001);
        assert_eq!(count(&old), 1000, "the old file, unchanged");
        Connection::open(link(dir))
            .unwrap()
            .execute("DELETE FROM t WHERE x=-1", [])
            .unwrap();
        assert!(is_split(dir));
        assert_eq!(migrate(dir).unwrap(), None);
        assert_ne!(fs::metadata(link(dir)).unwrap().ino(), old_ino);
        assert_eq!(count(&old), 1000);
        let first = real_path(dir).unwrap();
        let w = open_write(dir).unwrap();
        let mode: String = w
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
        w.execute("INSERT INTO t VALUES(1)", []).unwrap();
        assert!(wal_path(&first).exists());
        drop(w);
        // A replacement (as drop-wallet-tables): a new file, published.
        let r = open_read(&link(dir)).unwrap();
        assert_eq!(count(&r), 1001);
        let tmpf = temp_path(dir, "compact").unwrap();
        {
            let c = Connection::open(&tmpf).unwrap();
            c.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES(7);")
                .unwrap();
        }
        let second = publish(dir, &tmpf, &lock_exclusive(dir).unwrap()).unwrap();
        assert_ne!(first, second);
        assert_eq!(real_path(dir).unwrap(), second);
        assert!(!wal_path(&second).exists() && !shm_path(&second).exists());
        assert!(!tmpf.exists());
        // The reader on the first generation keeps it, a new one reads the second.
        assert_eq!(count(&r), 1001);
        assert_eq!(count(&open_read(&link(dir)).unwrap()), 1);
        // Too recent: kept; then removed, the current one kept.
        assert_eq!(remove_old(dir, Duration::from_secs(3600)).unwrap(), 0);
        assert!(first.exists());
        assert!(remove_old(dir, Duration::ZERO).unwrap() > 0);
        assert!(!first.exists() && !wal_path(&first).exists() && !shm_path(&first).exists());
        assert!(second.exists());
        assert_eq!(count(&r), 1001);
        assert_eq!(count(&open_read(&link(dir)).unwrap()), 1);
        // Leftovers of an interrupted publish.
        fs::write(temp_path(dir, "migrate").unwrap(), b"partial").unwrap();
        assert_eq!(sweep_temp(dir).unwrap(), 1);
    }

    /// The writers keep the `-wal` and `-shm` when they close: a reader in
    /// SQLite's read-only `-shm` mode, in a read-only directory, still reads
    /// once the last writer is gone (and sees its commits); without them
    /// it fails with a message about them, not about mounting writable.
    #[test]
    fn a_readonly_shm_reader_reads_after_the_last_writer_closed() {
        require_non_root();
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        create(dir, "CREATE TABLE t(x); INSERT INTO t VALUES(1);").unwrap();
        let w = open_write(dir).unwrap();
        w.execute("INSERT INTO t VALUES(2)", []).unwrap();
        drop(w);
        let real = real_path(dir).unwrap();
        assert!(wal_path(&real).exists() && shm_path(&real).exists());
        let idir = dir.join(DIR);
        chmod(dir, 0o555);
        chmod(&idir, 0o555);
        let path = link(dir);
        let open = || {
            let db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            check_reader(&db, &path, true).map(|_| db)
        };
        assert_eq!(count(&open().unwrap()), 2);
        // A writer comes back, commits (into the WAL), goes.
        chmod(&idir, 0o755);
        let w = open_write(dir).unwrap();
        w.execute_batch("PRAGMA wal_autocheckpoint=0; INSERT INTO t VALUES(3)")
            .unwrap();
        let r = open().unwrap();
        assert_eq!(count(&r), 3);
        drop(w);
        chmod(&idir, 0o555);
        assert_eq!(count(&r), 3);
        assert_eq!(count(&open().unwrap()), 3);
        drop(r);
        // Gone (a writer without PERSIST_WAL): a clear error for funrun.
        chmod(&idir, 0o755);
        {
            let c = Connection::open(&path).unwrap();
            c.execute("INSERT INTO t VALUES(4)", []).unwrap();
        }
        assert!(!wal_path(&real).exists());
        chmod(&idir, 0o555);
        let e = open().expect_err("no -wal, no -shm");
        let e = format!("{e:#}");
        assert!(
            e.contains("start the collector once") && !e.contains("must be writable"),
            "{e}"
        );
        chmod(&idir, 0o755);
        chmod(dir, 0o755);
    }

    /// Descriptors for the read-ahead: one per file, kept while the file is
    /// current (closing one would drop the SQLite locks of the process).
    #[test]
    fn handles_are_shared_and_kept() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        create(dir, "CREATE TABLE t(x);").unwrap();
        let ino = fs::metadata(link(dir)).unwrap().ino();
        let a = handle(&link(dir), ino).unwrap();
        let b = handle(&link(dir), ino).unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        drop((a, b));
        let c = handle(&link(dir), ino).unwrap();
        assert!(Arc::strong_count(&c) >= 2, "kept in the table");
        assert!(handle(&link(dir), ino + 1).is_none());
    }
}
