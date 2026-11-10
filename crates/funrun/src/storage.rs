//! User storage (`ctx.storage.short` / `ctx.storage.long`): per-account
//! key/value areas with a quota and a lifetime counted from each item's last
//! write. Served by the orchestrator over the sandbox socket
//! ([`funrun_proto::ipc::HostOp`] `Storage*`); sandboxes never see a path.
//!
//! # Layout (under `FUNRUN_STORAGE_DIR`)
//!
//! - `index.sqlite`: its own SQLite database (WAL, `synchronous=FULL`), apart
//!   from the job database so that storage traffic never holds the
//!   scheduler's write lock. `items` (one row per live value, indexed by
//!   expiry), `usage` (bytes and items per account and area) and `trash`
//!   (files to unlink).
//! - `blobs/<account shard>/<blob id>`: one file per value, named by a random
//!   id. Keys are only ever SQL strings: nothing a guest sends becomes a path.
//! - `tmp/<blob id>`: values being written.
//!
//! # Crash safety
//!
//! A value is written to `tmp/`, fsynced, then one transaction (under the
//! same lock that checks the quota) records it, and only then is it renamed
//! into `blobs/`. On start, [`UserStorage::open`] finishes the renames whose
//! row is committed and deletes the other temporary files; files of replaced,
//! deleted or expired values are listed in `trash` by the transaction that
//! drops them, so a crash between commit and unlink only delays the unlink.
//! A reader therefore sees the old value or the new one, never a mix.
//!
//! # Quotas
//!
//! Every check and every change of `usage` happens under one mutex, in the
//! transaction that commits the value: the committed bytes of an area never
//! exceed its quota, whatever the number of parallel executions. Uploads in
//! progress also reserve their bytes (in memory) so that parallel uploads are
//! refused early instead of at commit, and the global disk cap counts them.
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use funrun_proto::ipc::{STORAGE_CHUNK_BYTES, StorageArea};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use crate::error::{Error, Fault, Kind, Result, fault_msg, invalid, log_event};
use crate::model::{now_ms, random_id, sha256_hex};

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const GIB: u64 = 1024 * MIB;

/// Quota and lifetime of one area.
#[derive(Clone, Debug, PartialEq)]
pub struct AreaOptions {
    pub quota_bytes: u64,
    /// Each item expires this long after its last write (reads do not count).
    pub ttl_ms: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StorageOptions {
    /// `None`: storage is disabled and every op fails with `storage_disabled`.
    pub dir: Option<PathBuf>,
    pub short: AreaOptions,
    pub long: AreaOptions,
    /// Largest value (written in [`STORAGE_CHUNK_BYTES`] chunks).
    pub max_value_bytes: u64,
    /// Bytes of all the accounts' values (and uploads in progress) together:
    /// writes are refused beyond, before the volume fills.
    pub disk_cap_bytes: u64,
    /// Writes are also refused when the volume has less free space than this.
    pub min_free_bytes: u64,
    /// Uploads in progress per execution.
    pub max_uploads: usize,
    /// Expired items deleted per sweep transaction.
    pub sweep_batch: u32,
    pub sweep_interval_ms: u64,
}

impl Default for StorageOptions {
    fn default() -> Self {
        Self {
            dir: None,
            short: AreaOptions {
                quota_bytes: GIB,
                ttl_ms: 24 * 3_600_000,
            },
            long: AreaOptions {
                quota_bytes: 500 * MIB,
                ttl_ms: 7 * 24 * 3_600_000,
            },
            max_value_bytes: 64 * MIB,
            disk_cap_bytes: 100 * GIB,
            min_free_bytes: 10 * GIB,
            max_uploads: 4,
            sweep_batch: 1000,
            sweep_interval_ms: 30_000,
        }
    }
}

impl StorageOptions {
    pub fn area(&self, area: StorageArea) -> &AreaOptions {
        match area {
            StorageArea::Short => &self.short,
            StorageArea::Long => &self.long,
        }
    }
}

/// Longest key (and prefix), in UTF-8 bytes.
pub const MAX_KEY_BYTES: usize = 512;
/// Most items per `list` page.
pub const MAX_LIST: u32 = 1000;

/// Keys are 1 to 512 bytes of UTF-8 without control characters. They are
/// never paths (see the module docs); the rule keeps them printable.
pub fn check_key(what: &str, key: &str, empty: bool) -> Result<()> {
    if (!empty && key.is_empty()) || key.len() > MAX_KEY_BYTES {
        return Err(invalid(what, "expected 1 to 512 bytes of UTF-8"));
    }
    if key.chars().any(|c| c.is_control()) {
        return Err(invalid(what, "control characters are not allowed"));
    }
    Ok(())
}

fn limit(code: &str, message: String) -> Error {
    fault_msg(Kind::Limit, code, &message).into()
}

/// An I/O failure: our fault, answered to guest code as a catchable
/// `storage_unavailable` (and logged).
fn io_fault(what: &str, error: std::io::Error) -> Error {
    log_event(
        "storage_error",
        &[("what", what), ("message", &error.to_string())],
    );
    fault_msg(
        Kind::Infrastructure,
        "storage_unavailable",
        "User storage is unavailable",
    )
    .into()
}

/// What `stat`, `put` and `list` answer for one item.
#[derive(Clone, Debug, PartialEq)]
pub struct Stat {
    pub key: String,
    pub size: u64,
    pub written_at: i64,
    pub expires_at: i64,
    /// Changes at every write: a chunked read checks it did not change.
    pub version: String,
}

impl Stat {
    pub fn to_json(&self) -> Value {
        json!({
            "key": self.key,
            "size": self.size,
            "writtenAt": self.written_at,
            "expiresAt": self.expires_at,
            "version": self.version,
        })
    }
}

/// Bytes and items of one area of one account.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct AreaUsage {
    pub bytes: u64,
    pub items: u64,
}

struct Inner {
    conn: Connection,
    /// Bytes of uploads in progress, per (account, area).
    reserved: HashMap<(String, StorageArea), u64>,
    reserved_total: u64,
    /// Committed bytes of every account (sum of `usage`).
    used_total: u64,
}

pub struct UserStorage {
    pub options: StorageOptions,
    dir: PathBuf,
    inner: Mutex<Inner>,
}

/// A value being written by one execution. Dropping it (abort, end of the
/// execution) deletes its file and releases its reservation.
pub struct Upload {
    storage: Arc<UserStorage>,
    account: String,
    area: StorageArea,
    key: String,
    blob: String,
    file: Option<File>,
    written: u64,
    /// Size of the value it replaces when it started (credited by the
    /// early check; the commit checks exactly).
    replaced: u64,
}

impl Drop for Upload {
    fn drop(&mut self) {
        if self.file.take().is_some() {
            let _ = fs::remove_file(self.storage.tmp_path(&self.blob));
        }
        self.storage.release(&self.account, self.area, self.written);
    }
}

impl Upload {
    pub fn account(&self) -> &str {
        &self.account
    }

    /// Appends one chunk (reserving its bytes first).
    pub fn write(&mut self, data: &[u8]) -> Result<()> {
        let n = data.len() as u64;
        if n > STORAGE_CHUNK_BYTES {
            return Err(invalid("data", "a chunk is at most 4 MiB"));
        }
        let max = self.storage.options.max_value_bytes;
        if self.written + n > max {
            return Err(limit(
                "storage_value_too_large",
                format!("A stored value is limited to {max} bytes"),
            ));
        }
        self.storage
            .reserve(&self.account, self.area, n, self.written, self.replaced)?;
        // Counted as soon as reserved: `Drop` releases `written`.
        self.written += n;
        let file = self.file.as_mut().expect("an open upload has its file");
        file.write_all(data).map_err(|e| io_fault("write", e))
    }

    /// Makes the value visible (replacing any previous one) and answers its stat.
    pub fn commit(mut self) -> Result<Stat> {
        let file = self.file.take().expect("an open upload has its file");
        file.sync_all().map_err(|e| io_fault("fsync", e))?;
        drop(file);
        // `commit` deletes the file unless its row was committed; `Drop`
        // releases the reservation.
        self.storage.commit(
            &self.account,
            self.area,
            &self.key,
            &self.blob,
            self.written,
        )
    }
}

impl UserStorage {
    /// Opens (or creates) the storage under `options.dir`, recovers from an
    /// interrupted run, and starts the expiry sweeper thread (it stops with
    /// the last reference).
    pub fn open(options: StorageOptions) -> Result<Arc<UserStorage>> {
        let dir = options
            .dir
            .clone()
            .ok_or_else(|| Error::Internal("storage directory not set".into()))?;
        for sub in ["blobs", "tmp"] {
            fs::create_dir_all(dir.join(sub))
                .map_err(|e| Error::Internal(format!("storage {}: {e}", dir.display())))?;
        }
        // The orchestrator's alone: sandboxes run as other users (and
        // Landlock gives them no access to the data volume anyway).
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
                .map_err(|e| Error::Internal(format!("storage {}: {e}", dir.display())))?;
        }
        let conn = Connection::open(dir.join("index.sqlite"))?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS items(account TEXT NOT NULL, area TEXT NOT NULL, key TEXT NOT NULL,
              blob TEXT NOT NULL, size INTEGER NOT NULL, written_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
              PRIMARY KEY(account,area,key));
            CREATE INDEX IF NOT EXISTS items_expiry ON items(expires_at);
            CREATE UNIQUE INDEX IF NOT EXISTS items_blob ON items(blob);
            CREATE TABLE IF NOT EXISTS usage(account TEXT NOT NULL, area TEXT NOT NULL,
              bytes INTEGER NOT NULL, items INTEGER NOT NULL, PRIMARY KEY(account,area));
            CREATE TABLE IF NOT EXISTS trash(blob TEXT PRIMARY KEY, account TEXT NOT NULL);",
        )?;
        let used_total: i64 =
            conn.query_row("SELECT COALESCE(SUM(bytes),0) FROM usage", [], |r| r.get(0))?;
        let storage = Arc::new(UserStorage {
            options,
            dir,
            inner: Mutex::new(Inner {
                conn,
                reserved: HashMap::new(),
                reserved_total: 0,
                used_total: used_total.max(0) as u64,
            }),
        });
        storage.recover()?;
        storage.empty_trash()?;
        Self::start_sweeper(Arc::downgrade(&storage), storage.options.sweep_interval_ms);
        Ok(storage)
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn shard(account: &str) -> String {
        sha256_hex(account.as_bytes())[..16].to_string()
    }

    fn blob_path(&self, account: &str, blob: &str) -> PathBuf {
        self.dir.join("blobs").join(Self::shard(account)).join(blob)
    }

    fn tmp_path(&self, blob: &str) -> PathBuf {
        self.dir.join("tmp").join(blob)
    }

    /// Temporary files: renamed into place when their row was committed
    /// (crash between commit and rename), deleted otherwise.
    fn recover(&self) -> Result<()> {
        let tmp = self.dir.join("tmp");
        let entries =
            fs::read_dir(&tmp).map_err(|e| Error::Internal(format!("storage tmp: {e}")))?;
        let inner = self.lock();
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let owner: Option<String> = inner
                .conn
                .query_row(
                    "SELECT account FROM items WHERE blob=?",
                    params![name],
                    |r| r.get(0),
                )
                .optional()?;
            match owner {
                Some(account) => {
                    let target = self.blob_path(&account, &name);
                    if let Some(parent) = target.parent() {
                        let _ = fs::create_dir_all(parent);
                    }
                    fs::rename(entry.path(), &target)
                        .map_err(|e| Error::Internal(format!("storage recover: {e}")))?;
                    log_event("storage_recovered", &[("blob", &name)]);
                }
                None => {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
        Ok(())
    }

    /// Unlinks the files of dropped values and forgets them.
    fn empty_trash(&self) -> Result<()> {
        loop {
            let rows: Vec<(String, String)> = {
                let inner = self.lock();
                let mut stmt = inner
                    .conn
                    .prepare_cached("SELECT blob,account FROM trash LIMIT 1000")?;
                stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect::<rusqlite::Result<_>>()?
            };
            if rows.is_empty() {
                return Ok(());
            }
            for (blob, account) in &rows {
                match fs::remove_file(self.blob_path(account, blob)) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(Error::Internal(format!("storage unlink: {e}"))),
                }
            }
            let mut inner = self.lock();
            let tx = inner.conn.transaction()?;
            for (blob, _) in &rows {
                tx.execute("DELETE FROM trash WHERE blob=?", params![blob])?;
            }
            tx.commit()?;
        }
    }

    fn start_sweeper(storage: Weak<UserStorage>, interval_ms: u64) {
        let spawned = std::thread::Builder::new()
            .name("funrun-storage-sweep".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(Duration::from_millis(interval_ms.max(10)));
                    let Some(storage) = storage.upgrade() else {
                        return;
                    };
                    if let Err(error) = storage.sweep(now_ms()) {
                        log_event("storage_sweep_error", &[("message", &error.to_string())]);
                    }
                }
            });
        if let Err(error) = spawned {
            log_event("storage_sweep_error", &[("message", &error.to_string())]);
        }
    }

    /// Deletes the items expired at `now`, in batches of `sweep_batch` (one
    /// transaction and one index range each), and answers how many.
    pub fn sweep(&self, now: i64) -> Result<u64> {
        let mut total = 0;
        loop {
            let deleted = {
                let mut inner = self.lock();
                let tx = inner.conn.transaction()?;
                let rows: Vec<(i64, String, String, String, i64)> = {
                    let mut stmt = tx.prepare_cached(
                        "SELECT rowid,account,area,blob,size FROM items WHERE expires_at<=?
                           ORDER BY expires_at LIMIT ?",
                    )?;
                    stmt.query_map(params![now, self.options.sweep_batch], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                    })?
                    .collect::<rusqlite::Result<_>>()?
                };
                let mut freed = 0u64;
                for (rowid, account, area, blob, size) in &rows {
                    tx.execute("DELETE FROM items WHERE rowid=?", params![rowid])?;
                    tx.execute(
                        "UPDATE usage SET bytes=bytes-?, items=items-1 WHERE account=? AND area=?",
                        params![size, account, area],
                    )?;
                    tx.execute(
                        "INSERT OR IGNORE INTO trash(blob,account) VALUES(?,?)",
                        params![blob, account],
                    )?;
                    freed += *size as u64;
                }
                tx.execute("DELETE FROM usage WHERE items<=0", [])?;
                tx.commit()?;
                inner.used_total = inner.used_total.saturating_sub(freed);
                rows.len() as u64
            };
            total += deleted;
            if deleted < u64::from(self.options.sweep_batch) {
                break;
            }
        }
        self.empty_trash()?;
        Ok(total)
    }

    /// Drops the expired items of one area of one account (before refusing
    /// a write for its quota: they no longer count for the guest).
    fn drop_expired(&self, inner: &mut Inner, account: &str, area: StorageArea) -> Result<()> {
        let tx = inner.conn.transaction()?;
        let rows: Vec<(i64, String, i64)> = {
            let mut stmt = tx.prepare_cached(
                "SELECT rowid,blob,size FROM items WHERE account=? AND area=? AND expires_at<=?",
            )?;
            stmt.query_map(params![account, area.as_str(), now_ms()], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?
            .collect::<rusqlite::Result<_>>()?
        };
        if rows.is_empty() {
            return Ok(());
        }
        let mut freed = 0u64;
        for (rowid, blob, size) in &rows {
            tx.execute("DELETE FROM items WHERE rowid=?", params![rowid])?;
            tx.execute(
                "UPDATE usage SET bytes=bytes-?, items=items-1 WHERE account=? AND area=?",
                params![size, account, area.as_str()],
            )?;
            tx.execute(
                "INSERT OR IGNORE INTO trash(blob,account) VALUES(?,?)",
                params![blob, account],
            )?;
            freed += (*size).max(0) as u64;
        }
        tx.execute("DELETE FROM usage WHERE items<=0", [])?;
        tx.commit()?;
        inner.used_total = inner.used_total.saturating_sub(freed);
        Ok(())
    }

    fn area_usage(conn: &Connection, account: &str, area: StorageArea) -> Result<AreaUsage> {
        let row: Option<(i64, i64)> = conn
            .query_row(
                "SELECT bytes,items FROM usage WHERE account=? AND area=?",
                params![account, area.as_str()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let (bytes, items) = row.unwrap_or((0, 0));
        Ok(AreaUsage {
            bytes: bytes.max(0) as u64,
            items: items.max(0) as u64,
        })
    }

    fn live(
        conn: &Connection,
        account: &str,
        area: StorageArea,
        key: &str,
    ) -> Result<Option<Stat>> {
        Ok(conn
            .query_row(
                "SELECT blob,size,written_at,expires_at FROM items
                   WHERE account=? AND area=? AND key=? AND expires_at>?",
                params![account, area.as_str(), key, now_ms()],
                |r| {
                    Ok(Stat {
                        key: key.to_string(),
                        version: r.get(0)?,
                        size: r.get::<_, i64>(1)? as u64,
                        written_at: r.get(2)?,
                        expires_at: r.get(3)?,
                    })
                },
            )
            .optional()?)
    }

    /// Free space of the volume, or `None` when it cannot be read.
    fn free_bytes(&self) -> Option<u64> {
        use std::os::unix::ffi::OsStrExt;
        let path = std::ffi::CString::new(self.dir.as_os_str().as_bytes()).ok()?;
        let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: `path` is a valid C string and `stat` a writable statvfs.
        if unsafe { libc::statvfs(path.as_ptr(), &mut stat) } != 0 {
            return None;
        }
        Some(stat.f_bavail.saturating_mul(stat.f_frsize))
    }

    /// Reserves `n` more bytes for an upload that already holds `held` and
    /// replaces a value of `replaced` bytes.
    fn reserve(
        &self,
        account: &str,
        area: StorageArea,
        n: u64,
        held: u64,
        replaced: u64,
    ) -> Result<()> {
        if self
            .free_bytes()
            .is_some_and(|free| free < self.options.min_free_bytes + n)
        {
            return Err(full());
        }
        let mut inner = self.lock();
        let quota = self.options.area(area).quota_bytes;
        let mut used = Self::area_usage(&inner.conn, account, area)?.bytes;
        let reserved = inner
            .reserved
            .get(&(account.to_string(), area))
            .copied()
            .unwrap_or(0);
        // This upload's own value replaces `replaced`: credit it once, against
        // its own bytes only.
        let credit = replaced.min(held + n);
        if used + reserved + n > quota + credit {
            self.drop_expired(&mut inner, account, area)?;
            used = Self::area_usage(&inner.conn, account, area)?.bytes;
            if used + reserved + n > quota + credit {
                return Err(quota_error(area, quota));
            }
        }
        if inner.used_total + inner.reserved_total + n > self.options.disk_cap_bytes {
            return Err(full());
        }
        *inner
            .reserved
            .entry((account.to_string(), area))
            .or_insert(0) += n;
        inner.reserved_total += n;
        Ok(())
    }

    fn release(&self, account: &str, area: StorageArea, n: u64) {
        if n == 0 {
            return;
        }
        let mut inner = self.lock();
        let key = (account.to_string(), area);
        if let Some(r) = inner.reserved.get_mut(&key) {
            *r = r.saturating_sub(n);
            if *r == 0 {
                inner.reserved.remove(&key);
            }
        }
        inner.reserved_total = inner.reserved_total.saturating_sub(n);
    }

    /// The transaction that makes `tmp/<blob>` the value of `key`, then the rename.
    fn commit(
        &self,
        account: &str,
        area: StorageArea,
        key: &str,
        blob: &str,
        size: u64,
    ) -> Result<Stat> {
        let committed = self.commit_row(account, area, key, blob, size);
        if matches!(committed, Err(Uncommitted(_))) {
            let _ = fs::remove_file(self.tmp_path(blob));
        }
        committed.map_err(|e| e.into_inner())
    }

    /// `Err(Uncommitted)`: nothing changed. `Err(Committed)`: the row is
    /// committed but the rename failed (`recover` finishes it at the next start).
    fn commit_row(
        &self,
        account: &str,
        area: StorageArea,
        key: &str,
        blob: &str,
        size: u64,
    ) -> std::result::Result<Stat, CommitError> {
        let ttl = self.options.area(area).ttl_ms;
        let quota = self.options.area(area).quota_bytes;
        let target = self.blob_path(account, blob);
        let parent = target
            .parent()
            .expect("blob paths have a parent")
            .to_path_buf();
        fs::create_dir_all(&parent).map_err(|e| Uncommitted(io_fault("mkdir", e)))?;
        let mut inner = self.lock();
        let now = now_ms();
        let mut usage = Self::area_usage(&inner.conn, account, area).map_err(Uncommitted)?;
        if usage.bytes + size > quota {
            self.drop_expired(&mut inner, account, area)
                .map_err(Uncommitted)?;
            usage = Self::area_usage(&inner.conn, account, area).map_err(Uncommitted)?;
        }
        let old: Option<(String, i64, i64)> = inner
            .conn
            .query_row(
                "SELECT blob,size,expires_at FROM items WHERE account=? AND area=? AND key=?",
                params![account, area.as_str(), key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(|e| Uncommitted(e.into()))?;
        let old_size = old.as_ref().map_or(0, |o| o.1.max(0) as u64);
        // Exact, under the lock: committed bytes never exceed the quota.
        if usage.bytes - old_size.min(usage.bytes) + size > quota {
            return Err(Uncommitted(quota_error(area, quota)));
        }
        let recorded = (|| -> Result<()> {
            let tx = inner.conn.transaction()?;
            let item_delta = if old.is_some() { 0 } else { 1 };
            if let Some((old_blob, _, _)) = &old {
                tx.execute(
                    "INSERT OR IGNORE INTO trash(blob,account) VALUES(?,?)",
                    params![old_blob, account],
                )?;
            }
            tx.execute(
            "INSERT INTO items(account,area,key,blob,size,written_at,expires_at) VALUES(?,?,?,?,?,?,?)
               ON CONFLICT(account,area,key) DO UPDATE SET blob=excluded.blob, size=excluded.size,
               written_at=excluded.written_at, expires_at=excluded.expires_at",
            params![account, area.as_str(), key, blob, size as i64, now, now + ttl],
        )?;
            tx.execute(
            "INSERT INTO usage(account,area,bytes,items) VALUES(?,?,?,?)
               ON CONFLICT(account,area) DO UPDATE SET bytes=bytes+excluded.bytes-?, items=items+excluded.items",
            params![account, area.as_str(), size as i64, item_delta, old_size as i64],
        )?;
            tx.commit()?;
            Ok(())
        })();
        recorded.map_err(Uncommitted)?;
        inner.used_total = inner.used_total.saturating_sub(old_size) + size;
        // Still under the lock: a reader sees the row only with its file.
        let renamed = fs::rename(self.tmp_path(blob), &target);
        if let Ok(dir) = File::open(&parent) {
            let _ = dir.sync_all();
        }
        drop(inner);
        if let Err(error) = renamed {
            // The row is committed: `recover` finishes the rename at the next start.
            return Err(Committed(io_fault("rename", error)));
        }
        if let Some((old_blob, _, _)) = old {
            let _ = fs::remove_file(self.blob_path(account, &old_blob));
        }
        Ok(Stat {
            key: key.to_string(),
            size,
            written_at: now,
            expires_at: now + ttl,
            version: blob.to_string(),
        })
    }

    /// Starts writing `key`; nothing is visible before [`Upload::commit`].
    pub fn upload(self: &Arc<Self>, account: &str, area: StorageArea, key: &str) -> Result<Upload> {
        check_key("key", key, false)?;
        let replaced = {
            let inner = self.lock();
            Self::live(&inner.conn, account, area, key)?.map_or(0, |s| s.size)
        };
        let blob = random_id();
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.tmp_path(&blob))
            .map_err(|e| io_fault("create", e))?;
        Ok(Upload {
            storage: self.clone(),
            account: account.to_string(),
            area,
            key: key.to_string(),
            blob,
            file: Some(file),
            written: 0,
            replaced,
        })
    }

    /// Writes a whole value at once.
    pub fn put(
        self: &Arc<Self>,
        account: &str,
        area: StorageArea,
        key: &str,
        data: &[u8],
    ) -> Result<Stat> {
        let mut upload = self.upload(account, area, key)?;
        for chunk in data.chunks(STORAGE_CHUNK_BYTES as usize) {
            upload.write(chunk)?;
        }
        upload.commit()
    }

    /// `length` bytes from `offset` (fewer at the end), with the stat.
    pub fn get(
        &self,
        account: &str,
        area: StorageArea,
        key: &str,
        offset: u64,
        length: u64,
    ) -> Result<Option<(Stat, Vec<u8>)>> {
        check_key("key", key, false)?;
        // Look up and open under the lock: a commit or a delete cannot slip
        // between (an open file stays readable after its unlink).
        let (stat, file) = {
            let inner = self.lock();
            let Some(stat) = Self::live(&inner.conn, account, area, key)? else {
                return Ok(None);
            };
            let file = match File::open(self.blob_path(account, &stat.version)) {
                Ok(file) => file,
                Err(e) => return Err(io_fault("open", e)),
            };
            (stat, file)
        };
        let start = offset.min(stat.size);
        let n = length.min(stat.size - start).min(STORAGE_CHUNK_BYTES);
        let mut buf = vec![0u8; n as usize];
        let mut file = file;
        file.seek(SeekFrom::Start(start))
            .and_then(|_| file.read_exact(&mut buf))
            .map_err(|e| io_fault("read", e))?;
        Ok(Some((stat, buf)))
    }

    pub fn stat(&self, account: &str, area: StorageArea, key: &str) -> Result<Option<Stat>> {
        check_key("key", key, false)?;
        let inner = self.lock();
        Self::live(&inner.conn, account, area, key)
    }

    /// `true` when a live value was deleted.
    pub fn delete(&self, account: &str, area: StorageArea, key: &str) -> Result<bool> {
        check_key("key", key, false)?;
        let mut inner = self.lock();
        let now = now_ms();
        let old: Option<(String, i64, i64)> = inner
            .conn
            .query_row(
                "SELECT blob,size,expires_at FROM items WHERE account=? AND area=? AND key=?",
                params![account, area.as_str(), key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let Some((blob, size, expires_at)) = old else {
            return Ok(false);
        };
        let tx = inner.conn.transaction()?;
        tx.execute(
            "DELETE FROM items WHERE account=? AND area=? AND key=?",
            params![account, area.as_str(), key],
        )?;
        tx.execute(
            "UPDATE usage SET bytes=bytes-?, items=items-1 WHERE account=? AND area=?",
            params![size, account, area.as_str()],
        )?;
        tx.execute("DELETE FROM usage WHERE items<=0", [])?;
        tx.execute(
            "INSERT OR IGNORE INTO trash(blob,account) VALUES(?,?)",
            params![blob, account],
        )?;
        tx.commit()?;
        inner.used_total = inner.used_total.saturating_sub(size.max(0) as u64);
        drop(inner);
        if fs::remove_file(self.blob_path(account, &blob)).is_ok() {
            let inner = self.lock();
            let _ = inner
                .conn
                .execute("DELETE FROM trash WHERE blob=?", params![blob]);
        }
        Ok(expires_at > now)
    }

    /// One page of live items whose key starts with `prefix`, after `cursor`.
    pub fn list(
        &self,
        account: &str,
        area: StorageArea,
        prefix: &str,
        cursor: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<Stat>, Option<String>)> {
        check_key("prefix", prefix, true)?;
        if let Some(cursor) = cursor {
            check_key("cursor", cursor, false)?;
        }
        let limit = limit.clamp(1, MAX_LIST);
        let inner = self.lock();
        // Keys compare as bytes (BINARY collation), like Rust strings: the
        // keys with `prefix` are one contiguous range from `prefix` on.
        let start = match cursor {
            Some(c) if c > prefix => c,
            _ => prefix,
        };
        let inclusive = cursor.is_none_or(|c| c < prefix);
        let mut stmt = inner.conn.prepare_cached(if inclusive {
            "SELECT key,blob,size,written_at,expires_at FROM items
               WHERE account=? AND area=? AND key>=? AND expires_at>? ORDER BY key LIMIT ?"
        } else {
            "SELECT key,blob,size,written_at,expires_at FROM items
               WHERE account=? AND area=? AND key>? AND expires_at>? ORDER BY key LIMIT ?"
        })?;
        let rows = stmt.query_map(
            params![account, area.as_str(), start, now_ms(), limit + 1],
            |r| {
                Ok(Stat {
                    key: r.get(0)?,
                    version: r.get(1)?,
                    size: r.get::<_, i64>(2)? as u64,
                    written_at: r.get(3)?,
                    expires_at: r.get(4)?,
                })
            },
        )?;
        let mut items = Vec::new();
        let mut more = false;
        for row in rows {
            let stat = row?;
            if !stat.key.starts_with(prefix) {
                break;
            }
            if items.len() as u32 == limit {
                more = true;
                break;
            }
            items.push(stat);
        }
        let next = if more {
            items.last().map(|s| s.key.clone())
        } else {
            None
        };
        Ok((items, next))
    }

    /// Committed bytes and items of one area (expired items count until swept).
    pub fn usage(&self, account: &str, area: StorageArea) -> Result<AreaUsage> {
        let inner = self.lock();
        Self::area_usage(&inner.conn, account, area)
    }

    /// Every account's usage, for operators (admin snapshot hook).
    pub fn usage_all(&self) -> Result<Value> {
        let inner = self.lock();
        let mut stmt = inner
            .conn
            .prepare("SELECT account,area,bytes,items FROM usage ORDER BY account,area")?;
        let rows = stmt.query_map([], |r| {
            Ok(json!({
                "account": r.get::<_, String>(0)?,
                "area": r.get::<_, String>(1)?,
                "bytes": r.get::<_, i64>(2)?,
                "items": r.get::<_, i64>(3)?,
            }))
        })?;
        Ok(json!({
            "usedBytes": inner.used_total,
            "reservedBytes": inner.reserved_total,
            "diskCapBytes": self.options.disk_cap_bytes,
            "accounts": Value::Array(rows.collect::<rusqlite::Result<_>>()?),
        }))
    }

    /// Path of the database (tests).
    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

/// Why a commit failed, and whether its row is in the index.
enum CommitError {
    Uncommitted(Error),
    Committed(Error),
}
use CommitError::{Committed, Uncommitted};

impl CommitError {
    fn into_inner(self) -> Error {
        match self {
            Uncommitted(e) | Committed(e) => e,
        }
    }
}

fn quota_error(area: StorageArea, quota: u64) -> Error {
    limit(
        "storage_quota_exceeded",
        format!(
            "The {} storage area is limited to {quota} bytes per account",
            area.as_str()
        ),
    )
}

fn full() -> Error {
    Error::Fault(Fault(crate::error::Failure::new(
        Kind::Limit,
        "storage_full",
        "User storage is full on this server; try again later",
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open(dir: &Path, f: impl FnOnce(&mut StorageOptions)) -> Arc<UserStorage> {
        let mut options = StorageOptions {
            dir: Some(dir.to_path_buf()),
            min_free_bytes: 0,
            sweep_interval_ms: 3_600_000,
            ..StorageOptions::default()
        };
        f(&mut options);
        UserStorage::open(options).unwrap()
    }

    fn code(e: Error) -> String {
        match e {
            Error::Fault(f) => f.0.code,
            Error::Invalid { what, .. } => format!("invalid:{what}"),
            Error::Internal(m) => format!("internal:{m}"),
        }
    }

    #[test]
    fn put_get_list_delete() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |_| {});
        let a = StorageArea::Short;
        assert!(s.get("acc", a, "k", 0, u64::MAX).unwrap().is_none());
        let st = s.put("acc", a, "bt/1", b"hello").unwrap();
        assert_eq!(st.size, 5);
        s.put("acc", a, "bt/2", b"x").unwrap();
        s.put("acc", a, "other", b"y").unwrap();
        let (stat, data) = s.get("acc", a, "bt/1", 1, 3).unwrap().unwrap();
        assert_eq!((stat.size, data.as_slice()), (5, &b"ell"[..]));
        let (items, next) = s.list("acc", a, "bt/", None, 1).unwrap();
        assert_eq!(items[0].key, "bt/1");
        let (items, next) = s.list("acc", a, "bt/", next.as_deref(), 1).unwrap();
        assert_eq!((items[0].key.as_str(), next), ("bt/2", None));
        assert_eq!(s.usage("acc", a).unwrap(), AreaUsage { bytes: 7, items: 3 });
        // Replacing frees the old value.
        s.put("acc", a, "bt/1", b"hi").unwrap();
        assert_eq!(s.usage("acc", a).unwrap().bytes, 4);
        assert!(s.delete("acc", a, "bt/1").unwrap());
        assert!(!s.delete("acc", a, "bt/1").unwrap());
        assert_eq!(s.usage("acc", a).unwrap(), AreaUsage { bytes: 2, items: 2 });
        // The other area is apart.
        assert!(
            s.get("acc", StorageArea::Long, "other", 0, 10)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn accounts_are_isolated() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |_| {});
        s.put("alice", StorageArea::Long, "secret", b"a").unwrap();
        assert!(
            s.get("bob", StorageArea::Long, "secret", 0, 10)
                .unwrap()
                .is_none()
        );
        assert!(
            s.stat("bob", StorageArea::Long, "secret")
                .unwrap()
                .is_none()
        );
        assert!(!s.delete("bob", StorageArea::Long, "secret").unwrap());
        assert!(
            s.list("bob", StorageArea::Long, "", None, 10)
                .unwrap()
                .0
                .is_empty()
        );
        assert_eq!(s.usage("bob", StorageArea::Long).unwrap().bytes, 0);
        assert!(
            s.get("alice", StorageArea::Long, "secret", 0, 10)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn keys_are_validated_and_never_paths() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |_| {});
        let a = StorageArea::Short;
        for bad in ["", "a\0b", "line\n", &"x".repeat(513)] {
            assert!(code(s.put("acc", a, bad, b"1").unwrap_err()).starts_with("invalid"));
        }
        // Path-like keys are plain strings: they land in blobs/ under a random name.
        for key in ["../../etc/passwd", "/abs", "a/../../b", "..", "é/ü"] {
            s.put("acc", a, key, b"1").unwrap();
            assert_eq!(s.get("acc", a, key, 0, 1).unwrap().unwrap().1, b"1");
        }
        assert!(!dir.path().join("etc").exists());
        assert!(!dir.path().parent().unwrap().join("abs").exists());
        assert!(code(s.list("acc", a, "\u{7f}", None, 1).unwrap_err()).starts_with("invalid"));
    }

    #[test]
    fn quota_is_exact_and_replacing_is_credited() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.long.quota_bytes = 100);
        let a = StorageArea::Long;
        s.put("acc", a, "a", &[0; 60]).unwrap();
        assert_eq!(
            code(s.put("acc", a, "b", &[0; 41]).unwrap_err()),
            "storage_quota_exceeded"
        );
        s.put("acc", a, "b", &[0; 40]).unwrap();
        // Replacing a by a value of the same size fits.
        s.put("acc", a, "a", &[1; 60]).unwrap();
        assert_eq!(s.usage("acc", a).unwrap().bytes, 100);
        // Another account has its own quota.
        s.put("other", a, "a", &[0; 100]).unwrap();
        // Nothing was left behind by the refused write.
        assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
    }

    #[test]
    fn concurrent_writes_never_overshoot() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.short.quota_bytes = 10_000);
        let threads: Vec<_> = (0..16)
            .map(|t| {
                let s = s.clone();
                std::thread::spawn(move || {
                    let mut ok = 0;
                    for i in 0..20 {
                        if s.put("acc", StorageArea::Short, &format!("{t}/{i}"), &[7; 100])
                            .is_ok()
                        {
                            ok += 1;
                        }
                    }
                    ok
                })
            })
            .collect();
        let ok: u64 = threads.into_iter().map(|t| t.join().unwrap()).sum();
        let usage = s.usage("acc", StorageArea::Short).unwrap();
        assert_eq!(ok, 100);
        assert_eq!(
            usage,
            AreaUsage {
                bytes: 10_000,
                items: 100
            }
        );
        let files = fs::read_dir(dir.path().join("blobs"))
            .unwrap()
            .flat_map(|d| fs::read_dir(d.unwrap().path()).unwrap())
            .count();
        assert_eq!(files, 100);
    }

    #[test]
    fn parallel_uploads_reserve_their_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.short.quota_bytes = 100);
        let mut u1 = s.upload("acc", StorageArea::Short, "a").unwrap();
        let mut u2 = s.upload("acc", StorageArea::Short, "b").unwrap();
        u1.write(&[0; 60]).unwrap();
        assert_eq!(
            code(u2.write(&[0; 60]).unwrap_err()),
            "storage_quota_exceeded"
        );
        drop(u2);
        u1.commit().unwrap();
        // The dropped upload released its reservation and its file.
        s.put("acc", StorageArea::Short, "c", &[0; 40]).unwrap();
        assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
    }

    #[test]
    fn disk_cap_refuses_writes() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.disk_cap_bytes = 150);
        s.put("a", StorageArea::Short, "k", &[0; 100]).unwrap();
        assert_eq!(
            code(s.put("b", StorageArea::Short, "k", &[0; 51]).unwrap_err()),
            "storage_full"
        );
        s.delete("a", StorageArea::Short, "k").unwrap();
        s.put("b", StorageArea::Short, "k", &[0; 51]).unwrap();
    }

    #[test]
    fn values_expire_after_last_write_and_reads_do_not_extend() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.short.ttl_ms = 200);
        let a = StorageArea::Short;
        let first = s.put("acc", a, "k", b"v").unwrap();
        assert_eq!(first.expires_at - first.written_at, 200);
        std::thread::sleep(Duration::from_millis(120));
        // A read does not move the expiry.
        let (stat, _) = s.get("acc", a, "k", 0, 1).unwrap().unwrap();
        assert_eq!(stat.expires_at, first.expires_at);
        std::thread::sleep(Duration::from_millis(120));
        assert!(s.get("acc", a, "k", 0, 1).unwrap().is_none());
        assert!(s.list("acc", a, "", None, 10).unwrap().0.is_empty());
        // Until swept, it still counts; the sweep frees it and its file.
        assert_eq!(s.sweep(now_ms()).unwrap(), 1);
        assert_eq!(s.usage("acc", a).unwrap(), AreaUsage::default());
        assert_eq!(
            fs::read_dir(dir.path().join("blobs"))
                .unwrap()
                .flat_map(|d| fs::read_dir(d.unwrap().path()).unwrap())
                .count(),
            0
        );
        // A write restarts the lifetime.
        let w1 = s.put("acc", a, "k", b"1").unwrap();
        std::thread::sleep(Duration::from_millis(120));
        let w2 = s.put("acc", a, "k", b"2").unwrap();
        assert!(w2.expires_at >= w1.expires_at + 100);
        std::thread::sleep(Duration::from_millis(120));
        assert_eq!(s.get("acc", a, "k", 0, 1).unwrap().unwrap().1, b"2");
    }

    #[test]
    fn sweep_works_in_batches() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| {
            o.short.ttl_ms = 1;
            o.sweep_batch = 7;
        });
        for i in 0..30 {
            s.put("acc", StorageArea::Short, &format!("{i}"), b"x")
                .unwrap();
        }
        s.put("acc", StorageArea::Long, "kept", b"x").unwrap();
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(s.sweep(now_ms()).unwrap(), 30);
        assert_eq!(s.usage("acc", StorageArea::Long).unwrap().items, 1);
    }

    #[test]
    fn large_values_in_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.max_value_bytes = 9 * MIB);
        let big: Vec<u8> = (0..9 * MIB).map(|i| (i % 251) as u8).collect();
        let st = s.put("acc", StorageArea::Short, "big", &big).unwrap();
        assert_eq!(st.size, 9 * MIB);
        let mut back = Vec::new();
        while (back.len() as u64) < st.size {
            let (stat, chunk) = s
                .get(
                    "acc",
                    StorageArea::Short,
                    "big",
                    back.len() as u64,
                    u64::MAX,
                )
                .unwrap()
                .unwrap();
            assert_eq!(stat.version, st.version);
            assert!(chunk.len() as u64 <= STORAGE_CHUNK_BYTES);
            back.extend_from_slice(&chunk);
        }
        assert_eq!(back, big);
        let too_big = vec![0u8; (9 * MIB + 1) as usize];
        assert_eq!(
            code(s.put("acc", StorageArea::Short, "x", &too_big).unwrap_err()),
            "storage_value_too_large"
        );
    }

    /// A real `kill -9` while a child process writes in a loop: every
    /// value read back afterwards is whole, and usage matches the files.
    #[test]
    fn kill_9_mid_write_leaves_no_corruption() {
        if let Ok(dir) = std::env::var("FUNRUN_STORAGE_CRASH_CHILD") {
            let s = open(Path::new(&dir), |o| o.max_value_bytes = 64 * MIB);
            for i in 0u64.. {
                let fill = (i % 200) as u8 + 1;
                let size = 1 + (i as usize * 7919) % (6 * MIB as usize);
                let _ = s.put(
                    "acc",
                    StorageArea::Short,
                    &format!("k{}", i % 5),
                    &vec![fill; size],
                );
            }
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let mut seen = 0;
        for round in 0..3 {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "storage::tests::kill_9_mid_write_leaves_no_corruption",
                    "--nocapture",
                ])
                .env("FUNRUN_STORAGE_CRASH_CHILD", dir.path())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap();
            std::thread::sleep(Duration::from_millis(300 + 170 * round));
            // SAFETY: plain kill(2) of our child.
            unsafe { libc::kill(child.id() as i32, libc::SIGKILL) };
            let _ = child.wait();
            let s = open(dir.path(), |_| {});
            let mut total = 0;
            let (items, _) = s.list("acc", StorageArea::Short, "", None, 100).unwrap();
            seen += items.len();
            for item in &items {
                let mut offset = 0;
                let mut first = None;
                while offset < item.size {
                    let (stat, chunk) = s
                        .get("acc", StorageArea::Short, &item.key, offset, u64::MAX)
                        .unwrap()
                        .unwrap();
                    assert_eq!(stat.size, item.size);
                    let f = *first.get_or_insert(chunk[0]);
                    assert!(chunk.iter().all(|&b| b == f), "torn value {}", item.key);
                    offset += chunk.len() as u64;
                }
                total += item.size;
            }
            assert_eq!(s.usage("acc", StorageArea::Short).unwrap().bytes, total);
            assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
        }
        assert!(seen > 0, "the child wrote nothing before it was killed");
    }

    #[test]
    fn recovery_after_a_crash() {
        let dir = tempfile::tempdir().unwrap();
        {
            let s = open(dir.path(), |_| {});
            s.put("acc", StorageArea::Short, "k", b"committed").unwrap();
            // An upload in progress when the process dies.
            let mut u = s.upload("acc", StorageArea::Short, "k").unwrap();
            u.write(b"partial").unwrap();
            std::mem::forget(u);
        }
        // A committed row whose rename did not happen yet.
        let blob = {
            let conn = Connection::open(dir.path().join("index.sqlite")).unwrap();
            let blob: String = conn
                .query_row("SELECT blob FROM items", [], |r| r.get(0))
                .unwrap();
            let shard = UserStorage::shard("acc");
            fs::rename(
                dir.path().join("blobs").join(&shard).join(&blob),
                dir.path().join("tmp").join(&blob),
            )
            .unwrap();
            blob
        };
        let s = open(dir.path(), |_| {});
        let (stat, data) = s
            .get("acc", StorageArea::Short, "k", 0, 100)
            .unwrap()
            .unwrap();
        assert_eq!((stat.version, data.as_slice()), (blob, &b"committed"[..]));
        assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
    }
}
