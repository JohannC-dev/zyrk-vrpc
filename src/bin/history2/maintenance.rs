//! Storage maintenance beside the collector: `wallets.t2` of existing hours,
//! recompression of cold hours (P4), the copy of the index without the old
//! wallet tables, and leftovers in `tmp/`. None of it holds a SQLite write
//! lock for more than one short transaction.
use super::*;
use token_history::thp2::{BlockLoc, HourFiles, HourRow, OLD_WALLET_TABLES, hour_files, hour_row};

/// Blocks file of an hour recompressed at [`COLD_LEVEL`].
pub const COLD_BLOCKS: &str = "blocks-z19.t2";
pub const COLD_LEVEL: i32 = 19;
/// Hours are recompressed once they ended this long ago (no more repairs).
pub const COLD_AFTER_MS: i64 = 48 * HOUR_MS;

/// Lowers the CPU and I/O priority of the calling thread (Linux: per thread).
pub fn lower_priority() {
    // SAFETY: plain syscalls on the calling thread, no memory passed.
    unsafe {
        let tid = libc::syscall(libc::SYS_gettid) as libc::id_t;
        libc::setpriority(libc::PRIO_PROCESS, tid, 19);
        // IOPRIO_WHO_PROCESS = 1, IOPRIO_CLASS_IDLE = 3 << 13.
        libc::syscall(libc::SYS_ioprio_set, 1, tid, 3 << 13);
    }
}

/// `history2 build-wallet-files OUT [--workers N] [--max-hours N] [--force]`:
/// writes `wallets.t2` for every stored hour without a current one, newest
/// first, from its blocks. Reads the index in short transactions only, writes
/// each file through a rename, never blocks readers or the collector; an
/// hour replaced meanwhile is left to its seal. Resumable: hours whose file
/// is current are skipped. Hours older than [`COLD_AFTER_MS`] are written at
/// [`COLD_LEVEL`] directly.
pub fn build_wallet_files(dir: &Path, a: &Args) -> Result<()> {
    let started = Instant::now();
    let workers: usize = a.num("--workers", 2)?;
    ensure!((1..=16).contains(&workers), "--workers must be in 1..=16");
    let max: usize = a.num("--max-hours", usize::MAX)?;
    let force = a.0.iter().any(|x| x == "--force");
    let store = Store::open(dir)?;
    let mut hours: Vec<i64> = store.hours.keys().copied().collect();
    hours.sort_unstable_by(|x, y| y.cmp(x));
    let mut todo = Vec::new();
    let mut current = 0u64;
    for h in hours {
        let done = match store.hour_files(h)? {
            Some(files) => !force && wallet_file::current(&files, dir)?.is_some(),
            None => true,
        };
        if done {
            current += 1;
        } else {
            todo.push(h);
        }
    }
    drop(store);
    todo.truncate(max);
    let next = AtomicUsize::new(0);
    let totals = Mutex::new((0u64, 0u64, 0u64));
    std::thread::scope(|scope| -> Result<()> {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| -> Result<()> {
                    lower_priority();
                    let store = Store::open(dir)?;
                    loop {
                        let i = next.fetch_add(1, Ordering::SeqCst);
                        let Some(&h) = todo.get(i) else {
                            return Ok(());
                        };
                        let t0 = Instant::now();
                        let level = if (h + 1) * HOUR_MS + COLD_AFTER_MS <= now_ms() {
                            COLD_LEVEL
                        } else {
                            wallet_file::LEVEL
                        };
                        let built = wallet_file::build_from_blocks(&store, h, level)
                            .with_context(|| format!("wallet file of {}", hour_name(h * HOUR_MS)))?;
                        let mut t = totals.lock().unwrap();
                        match built {
                            Some(w) => {
                                t.0 += 1;
                                t.1 += w.bytes;
                                eprintln!(
                                    "{}",
                                    json!({"wallet_file": hour_name(h * HOUR_MS), "bytes": w.bytes,
                                    "entries": w.entries, "wallets": w.wallets, "copied_wallets": w.copied_wallets,
                                    "level": level, "seconds": t0.elapsed().as_secs_f64(),
                                    "done": i + 1, "todo": todo.len()})
                                );
                            }
                            None => t.2 += 1,
                        }
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().map_err(|_| anyhow::anyhow!("worker panicked"))??;
        }
        Ok(())
    })?;
    let (built, bytes, changed) = totals.into_inner().unwrap();
    let store = Store::open(dir)?;
    let mut remaining = 0u64;
    for &h in store.hours.keys() {
        if let Some(files) = store.hour_files(h)?
            && wallet_file::current(&files, dir)?.is_none()
        {
            remaining += 1;
        }
    }
    println!(
        "{}",
        json!({"built": built, "bytes": bytes, "already_current": current,
        "hours_changed_during_read": changed, "hours_remaining": remaining,
        "seconds": started.elapsed().as_secs_f64()})
    );
    Ok(())
}

/// Next hour to recompress: ended [`COLD_AFTER_MS`] ago, blocks not cold yet.
fn next_cold_hour(db: &Connection, now: i64) -> Result<Option<i64>> {
    Ok(db
        .query_row(
            "SELECT hour FROM hours WHERE blocks_file!=?1 AND (hour+1)*3600000 <= ?2 ORDER BY hour LIMIT 1",
            params![COLD_BLOCKS, now - COLD_AFTER_MS],
            |r| r.get(0),
        )
        .optional()?)
}

/// CPU part of a recompression, outside any transaction: every block of the
/// planned hour recompressed (checked to decompress to the same bytes) into
/// [`COLD_BLOCKS`], written through a rename. Returns the new locations.
fn recompress_blocks(dir: &Path, files: &HourFiles, level: i32) -> Result<(Vec<BlockLoc>, u64)> {
    let hdir = dir.join("hours").join(&files.name);
    let tmp = hdir.join(format!("{COLD_BLOCKS}.tmp"));
    let mut out = BufWriter::new(File::create(&tmp)?);
    let mut zc = zstd::bulk::Compressor::new(level)?;
    let mut offset = 0u64;
    let mut locs = Vec::with_capacity(files.blocks.len());
    for b in &files.blocks {
        let raw = files.raw_block(b)?;
        let c = zc.compress(&raw)?;
        ensure!(
            zstd::bulk::decompress(&c, raw.len())? == raw,
            "recompressed block differs"
        );
        out.write_all(&c)?;
        locs.push(BlockLoc {
            offset,
            length: c.len() as u64,
            ..b.clone()
        });
        offset += c.len() as u64;
    }
    out.into_inner()?.sync_all()?;
    fs::rename(&tmp, hdir.join(COLD_BLOCKS))?;
    Ok((locs, offset))
}

/// Points the hour at its recompressed blocks in one short transaction, if
/// its row is still `before`; then deletes the old blocks file. A reader that
/// planned the old row either opened the old file already (it keeps reading
/// it) or fails to open it and plans again.
fn commit_recompressed(
    dir: &Path,
    db: &Connection,
    hour: i64,
    before: &HourRow,
    locs: &[BlockLoc],
    data_bytes: u64,
) -> Result<bool> {
    let t = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    if hour_row(&t, hour)?.as_ref() != Some(before) {
        return Ok(false);
    }
    {
        let mut st = t.prepare("UPDATE blocks SET offset=?3, length=?4 WHERE hour=?1 AND id=?2")?;
        for b in locs {
            ensure!(
                st.execute(params![hour, b.id, b.offset, b.length])? == 1,
                "block row"
            );
        }
    }
    t.execute(
        "UPDATE hours SET data_bytes=?2, blocks_file=?3 WHERE hour=?1",
        params![hour, data_bytes, COLD_BLOCKS],
    )?;
    t.commit()?;
    if before.blocks_file != COLD_BLOCKS {
        fs::remove_file(
            dir.join("hours")
                .join(&before.name)
                .join(&before.blocks_file),
        )
        .ok();
    }
    Ok(true)
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Recompressed {
    pub blocks_before: u64,
    pub blocks_after: u64,
    pub wallets_before: u64,
    pub wallets_after: u64,
}

/// Recompresses one stored hour at `level`: its blocks (new file, then the
/// index) and its `wallets.t2` (rewritten in place through a rename). The CPU
/// work runs on a thread of lowered priority. `Ok(None)`: the hour is gone or
/// changed meanwhile.
pub fn recompress_hour(
    dir: &Path,
    db: &Connection,
    hour: i64,
    level: i32,
) -> Result<Option<Recompressed>> {
    let Some(files) = hour_files(db, dir, hour)? else {
        return Ok(None);
    };
    let wallets = dir.join("hours").join(&files.name).join(wallet_file::NAME);
    let work = std::thread::scope(|s| {
        s.spawn(|| -> Result<_> {
            lower_priority();
            let blocks = recompress_blocks(dir, &files, level)?;
            let wf = match wallet_file::current(&files, dir)? {
                Some(f) if f.level < level => Some(wallet_file::recompress(&wallets, level)?),
                _ => None,
            };
            Ok((blocks, wf))
        })
        .join()
        .map_err(|_| anyhow::anyhow!("recompression panicked"))?
    })?;
    let ((locs, data_bytes), wf) = work;
    if !commit_recompressed(dir, db, hour, &files.row, &locs, data_bytes)? {
        fs::remove_file(dir.join("hours").join(&files.name).join(COLD_BLOCKS)).ok();
        return Ok(None);
    }
    let (wallets_before, wallets_after) = wf.unwrap_or_default();
    Ok(Some(Recompressed {
        blocks_before: files.row.data_bytes,
        blocks_after: data_bytes,
        wallets_before,
        wallets_after,
    }))
}

/// True while the index still holds a table of index version 0: the store
/// may still go back to the previous binary, which reads only `blocks.t2`.
fn old_tables_present(db: &Connection) -> Result<bool> {
    let mut st =
        db.prepare("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)")?;
    for t in OLD_WALLET_TABLES {
        if st.query_row([t], |r| r.get::<_, bool>(0))? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// One step of the background recompression (materializer, when caught up):
/// the oldest cold hour not recompressed yet. Returns whether one was done.
/// Waits for `drop-wallet-tables`: until then the store can go back to the
/// previous binary, and the disk is busy with `build-wallet-files`.
pub fn recompress_step(dir: &Path, db: &Connection) -> Result<bool> {
    if old_tables_present(db)? {
        return Ok(false);
    }
    let Some(hour) = next_cold_hour(db, now_ms())? else {
        return Ok(false);
    };
    let t0 = Instant::now();
    match recompress_hour(dir, db, hour, COLD_LEVEL)? {
        Some(r) => eprintln!(
            "{}",
            json!({"recompressed": hour_name(hour * HOUR_MS), "blocks_bytes": [r.blocks_before, r.blocks_after],
            "wallets_bytes": [r.wallets_before, r.wallets_after], "seconds": t0.elapsed().as_secs_f64()})
        ),
        None => eprintln!(
            "{}",
            json!({"recompression_skipped": hour_name(hour * HOUR_MS)})
        ),
    }
    Ok(true)
}

/// The collector's locks (`live/run.lock`, `live/writer.lock`), held until
/// dropped; an error while the collector runs.
fn writer_locks(dir: &Path) -> Result<Vec<File>> {
    let mut locks = Vec::new();
    fs::create_dir_all(dir.join("live"))?;
    for name in ["run.lock", "writer.lock"] {
        let f = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .open(dir.join("live").join(name))?;
        f.try_lock().map_err(|_| {
            anyhow::anyhow!("live/{name} is held: stop the collector (thp2-live) first")
        })?;
        locks.push(f);
    }
    Ok(locks)
}

/// `history2 recompress OUT [--max-hours N]`: the background recompression
/// run by hand, collector stopped (its locks are taken).
pub fn recompress(dir: &Path, a: &Args) -> Result<()> {
    let started = Instant::now();
    let _locks = writer_locks(dir)?;
    let max: usize = a.num("--max-hours", usize::MAX)?;
    let db = Connection::open(dir.join("index.sqlite"))?;
    db.busy_timeout(std::time::Duration::from_secs(60))?;
    migrate_index(&db)?;
    let (mut n, mut before, mut after) = (0usize, 0u64, 0u64);
    while n < max {
        let Some(hour) = next_cold_hour(&db, now_ms())? else {
            break;
        };
        match recompress_hour(dir, &db, hour, COLD_LEVEL)? {
            Some(r) => {
                before += r.blocks_before + r.wallets_before;
                after += r.blocks_after + r.wallets_after;
            }
            None => bail!(
                "hour {} changed during recompression",
                hour_name(hour * HOUR_MS)
            ),
        }
        n += 1;
    }
    println!(
        "{}",
        json!({"hours": n, "bytes_before": before, "bytes_after": after, "seconds": started.elapsed().as_secs_f64()})
    );
    Ok(())
}

/// Removes what an interruption can leave behind: the old blocks file of a
/// recompressed hour, a recompression or a wallet file never installed.
/// Writer only (startup); a running `build-wallet-files` is not affected
/// (its temporary files are recent and it ignores their loss).
pub fn sweep_hours(dir: &Path, db: &Connection) -> Result<u64> {
    let mut removed = 0;
    let hours: Vec<(String, String)> = db
        .prepare("SELECT name,blocks_file FROM hours")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    for (name, file) in hours {
        let hdir = dir.join("hours").join(&name);
        let mut stale = vec![format!("{COLD_BLOCKS}.tmp")];
        if file == COLD_BLOCKS {
            stale.push("blocks.t2".into());
        } else {
            stale.push(COLD_BLOCKS.into());
        }
        for f in stale {
            if fs::remove_file(hdir.join(f)).is_ok() {
                removed += 1;
            }
        }
    }
    Ok(removed)
}

/// Removes entries of `tmp/` (the materializer's staging: archive downloads,
/// seal spills, archive preparations) last modified before `older_than_ms`
/// ago; 0 removes everything (startup, nothing can be in use).
pub fn sweep_tmp(dir: &Path, older_than_ms: i64) -> Result<u64> {
    let tmp = dir.join("tmp");
    let Ok(rd) = fs::read_dir(&tmp) else {
        return Ok(0);
    };
    let mut freed = 0u64;
    for e in rd.flatten() {
        let path = e.path();
        let age_ms = e
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .map_or(i64::MAX, |d| d.as_millis() as i64);
        if older_than_ms > 0 && age_ms < older_than_ms {
            continue;
        }
        freed += du(&path);
        if path.is_dir() {
            fs::remove_dir_all(&path)?;
        } else {
            fs::remove_file(&path)?;
        }
    }
    Ok(freed)
}

fn du(path: &Path) -> u64 {
    match fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => fs::read_dir(path)
            .map(|rd| rd.flatten().map(|e| du(&e.path())).sum())
            .unwrap_or(0),
        Ok(m) => m.len(),
        Err(_) => 0,
    }
}

/// `history2 drop-wallet-tables OUT [--force]`: replaces `index.sqlite` by a
/// compact copy without the index version 0 wallet tables (`wallet_trades`,
/// `wallet_trades_hours`, `wallet_trades_wallets`, `wallet_days`), which
/// `wallets.t2` replaces. The copy is written next to the index under a read
/// transaction (readers are not blocked), then renamed over it: readers that
/// open the index afterwards see the copy. The collector must be stopped (its
/// locks are taken), and every stored hour must have its current wallet file
/// unless `--force`.
pub fn drop_wallet_tables(dir: &Path, a: &Args) -> Result<()> {
    let started = Instant::now();
    let force = a.0.iter().any(|x| x == "--force");
    let locks = writer_locks(dir)?;
    if !force {
        let store = Store::open(dir)?;
        let mut missing = Vec::new();
        for &h in store.hours.keys() {
            if let Some(files) = store.hour_files(h)?
                && wallet_file::current(&files, dir)?.is_none()
            {
                missing.push(hour_name(h * HOUR_MS));
            }
        }
        missing.sort();
        ensure!(
            missing.is_empty(),
            "{} hour(s) without a current wallets.t2 (run build-wallet-files, or --force): {:?}",
            missing.len(),
            &missing[..missing.len().min(10)]
        );
    }
    let path = dir.join("index.sqlite");
    let before = fs::metadata(&path)?.len();
    let copy = dir.join("index.sqlite.compact");
    let _ = fs::remove_file(&copy);
    let db = Connection::open(&copy)?;
    db.execute_batch(
        "PRAGMA journal_mode=DELETE; PRAGMA page_size=4096; PRAGMA cache_size=-262144;",
    )?;
    db.execute(
        "ATTACH DATABASE ?1 AS old",
        [path.to_str().context("path")?],
    )?;
    db.busy_timeout(std::time::Duration::from_secs(60))?;
    let version: i64 = db.query_row("PRAGMA old.user_version", [], |r| r.get(0))?;
    ensure!(
        version == token_history::thp2::INDEX_VERSION,
        "index version {version}: start the collector once to upgrade it"
    );
    // One read transaction over the old index: a consistent copy.
    db.execute_batch("BEGIN")?;
    let schema: Vec<(String, String, String, Option<String>)> = db
        .prepare("SELECT type,name,tbl_name,sql FROM old.sqlite_schema ORDER BY type DESC, rowid")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        .collect::<Result<_, _>>()?;
    let mut tables = Vec::new();
    let mut dropped = Vec::new();
    for (kind, name, table, sql) in &schema {
        if name.starts_with("sqlite_") || table.starts_with("sqlite_") {
            continue;
        }
        if OLD_WALLET_TABLES.contains(&table.as_str()) {
            if kind == "table" {
                dropped.push(name.clone());
            }
            continue;
        }
        let Some(sql) = sql else { continue };
        if kind == "table" {
            db.execute_batch(sql)?;
            db.execute_batch(&format!(
                "INSERT INTO main.\"{name}\" SELECT * FROM old.\"{name}\""
            ))?;
            tables.push(name.clone());
        }
    }
    for (kind, _, table, sql) in &schema {
        if kind == "index"
            && tables.contains(table)
            && let Some(sql) = sql
        {
            db.execute_batch(sql)?;
        }
    }
    for t in &tables {
        let count = |db_name: &str| -> Result<i64> {
            Ok(db.query_row(
                &format!("SELECT count(*) FROM {db_name}.\"{t}\""),
                [],
                |r| r.get(0),
            )?)
        };
        ensure!(count("main")? == count("old")?, "copy of {t} differs");
    }
    db.execute_batch("COMMIT")?;
    db.execute_batch("DETACH DATABASE old")?;
    db.execute_batch(&format!(
        "PRAGMA user_version={}",
        token_history::thp2::INDEX_VERSION
    ))?;
    let ok: String = db.query_row("PRAGMA quick_check", [], |r| r.get(0))?;
    ensure!(ok == "ok", "quick_check of the copy: {ok}");
    drop(db);
    File::open(&copy)?.sync_all()?;
    fs::rename(&copy, &path)?;
    File::open(dir)?.sync_all()?;
    let after = fs::metadata(&path)?.len();
    println!(
        "{}",
        json!({"dropped_tables": dropped, "kept_tables": tables, "bytes_before": before,
        "bytes_after": after, "seconds": started.elapsed().as_secs_f64()})
    );
    drop(locks);
    Ok(())
}
