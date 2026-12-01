use super::*;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::time::Duration;

pub struct Process {
    child: Child,
    input: Option<ChildStdin>,
}

impl Process {
    pub fn spawn(dir: &Path, args: &Args) -> Result<Self> {
        let mut child = Command::new(std::env::current_exe()?)
            .arg("materialize")
            .arg(dir)
            .arg("--archive-workers")
            .arg(archive_workers(args)?.to_string())
            .arg("--level")
            .arg(args.num::<i32>("--level", 9)?.to_string())
            .stdin(Stdio::piped())
            .spawn()?;
        let input = child.stdin.take();
        Ok(Self { child, input })
    }

    pub fn send(&mut self, open: &[i64]) -> Result<()> {
        self.check()?;
        let input = self.input.as_mut().context("materializer input closed")?;
        serde_json::to_writer(&mut *input, open)?;
        writeln!(input)?;
        Ok(())
    }

    pub fn check(&mut self) -> Result<()> {
        if let Some(status) = self.child.try_wait()? {
            bail!("materializer exited: {status}");
        }
        Ok(())
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        self.input.take();
        // Only committed hours are visible. Interrupted work is rebuilt on restart.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The index's WAL kept bounded: after each pass and each published
/// archive hour, a checkpoint ([`token_history::index_file::checkpoint`]:
/// `PASSIVE`, then `TRUNCATE` when nothing still reads from the WAL), its
/// size logged when it changed, a warning past
/// [`token_history::index_file::WAL_WARN_BYTES`] (readers holding snapshots
/// for long keep the copy from completing). Old index generations removed
/// once unused.
#[derive(Default)]
struct WalUpkeep {
    logged: Option<(i64, u64)>,
}
impl WalUpkeep {
    fn step(&mut self, dir: &Path, db: &Connection) {
        use token_history::index_file;
        if !index_file::is_split(dir) {
            return;
        }
        match index_file::checkpoint(db, dir, INDEX_BUSY) {
            Ok(c) => {
                let key = (c.frames, c.wal_bytes);
                if self.logged != Some(key) && (c.frames > 0 || c.truncated) {
                    let mut v = c.json();
                    if c.wal_bytes > index_file::WAL_WARN_BYTES {
                        v["warning"] =
                            "index WAL past 1 GiB: a reader holds a snapshot for long".into();
                    }
                    eprintln!("{v}");
                }
                self.logged = Some(key);
            }
            Err(e) => eprintln!("{}", json!({"index_checkpoint_error": format!("{e:#}")})),
        }
        match index_file::remove_old(dir, index_file::OLD_GENERATION_AGE) {
            Ok(0) => {}
            Ok(n) => eprintln!("{}", json!({"old_index_generations_bytes_removed": n})),
            Err(e) => eprintln!(
                "{}",
                json!({"old_index_generations_error": format!("{e:#}")})
            ),
        }
    }
}

fn missing_hours(db: &Connection, start: i64, end: i64) -> Result<Vec<i64>> {
    let existing = db
        .prepare("SELECT hour FROM hours WHERE hour>=?1 AND hour<?2")?
        .query_map([start, end], |r| r.get::<_, i64>(0))?
        .collect::<Result<std::collections::BTreeSet<_>, _>>()?;
    Ok((start..end)
        .rev()
        .filter(|h| !existing.contains(h))
        .collect())
}

fn archive_workers(args: &Args) -> Result<usize> {
    let workers = args.num("--archive-workers", 5)?;
    ensure!(
        (1..=8).contains(&workers),
        "--archive-workers must be between 1 and 8"
    );
    Ok(workers)
}

fn progress(
    dir: &Path,
    db: &Connection,
    phase: &str,
    current: Option<i64>,
    active: &[i64],
) -> Result<()> {
    let start = token_history::ingestion::retention_start(dir, now_ms());
    let end = (now_ms() - GRACE_MS - 30_000).div_euclid(HOUR_MS);
    let pending = missing_hours(db, start / HOUR_MS, end)?;
    let value = json!({
        "phase": phase, "updatedMs": now_ms(), "targetSinceMs": start,
        "targetUntilMs": end * HOUR_MS, "pendingHours": pending.len(),
        "currentHour": current.map(|h| hour_name(h * HOUR_MS)),
        "activeHours": active.iter().filter(|h| pending.contains(h)).map(|h| hour_name(h * HOUR_MS)).collect::<Vec<_>>()
    });
    let path = dir.join("live/history_status.json");
    fs::write(path.with_extension("tmp"), serde_json::to_vec(&value)?)?;
    fs::rename(path.with_extension("tmp"), path)?;
    Ok(())
}

pub fn run(dir: &Path, args: &Args) -> Result<()> {
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("live/writer.lock"))?;
    lock.try_lock()
        .context("another materializer holds writer.lock")?;
    let workers = archive_workers(args)?;
    // The order, derived, quotes, transfers and burns directories exist before their sidecars mount them.
    fs::create_dir_all(dir.join(token_history::order::ORDER_DIR))?;
    fs::create_dir_all(dir.join(token_history::thp2::DERIVED_DIR))?;
    fs::create_dir_all(dir.join(token_history::quotes::QUOTES_DIR))?;
    fs::create_dir_all(dir.join(token_history::transfers::TRANSFERS_DIR))?;
    fs::create_dir_all(dir.join(token_history::transfers::BURNS_DIR))?;
    // Nothing in tmp/ is in use before this process starts: archive
    // preparations, downloads and seal spills of an interrupted run.
    let freed = maintenance::sweep_tmp(dir, 0)?
        + chain_backfill::sweep_archive_cache(dir, chain_backfill::ARCHIVE_CACHE_KEEP_MS);
    let (db, dict, mut persisted) = open_rw(dir)?;
    let swept = maintenance::sweep_hours(dir, &db)?;
    eprintln!(
        "{}",
        json!({"tmp_bytes_freed": freed, "stale_hour_files_removed": swept.files,
        "orphan_hour_dirs_removed": swept.orphan_dirs, "hours_relocated": swept.relocated,
        "hour_incidents": swept.incidents})
    );
    let mut recompression = maintenance::Background::default();
    let mut wallet_days = maintenance::WalletDays::default();
    let mut hour_bounds = maintenance::BoundsFill::default();
    let fill_bounds = maintenance::BoundsFill::enabled();
    let handoff = fs::read_to_string(dir.join("live/handoff_ms"))?
        .trim()
        .parse()?;
    let opts = Opts {
        block_rows: 512,
        max_block_rows: MAX_BLOCK_ROWS,
        level: args.num("--level", 9)?,
        sig_bytes: SIG,
        workers: 1,
        hours: usize::MAX,
    };
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            let value = line
                .map_err(anyhow::Error::from)
                .and_then(|line| Ok(serde_json::from_str::<Vec<i64>>(&line)?));
            if tx.send(value).is_err() {
                break;
            }
        }
    });
    let mut open = rx
        .recv()
        .context("collector closed before initialization")??;
    let mut failed_until = BTreeMap::new();
    let mut splitting = TokenLayout::of(&db)? == TokenLayout::Splitting;
    let mut wal = WalUpkeep::default();
    loop {
        loop {
            match rx.try_recv() {
                Ok(value) => open = value?,
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => return Ok(()),
            }
        }
        let now = now_ms();
        let start = token_history::ingestion::retention_start(dir, now) / HOUR_MS;
        let end = (now - GRACE_MS - 30_000).div_euclid(HOUR_MS);
        let pending = missing_hours(&db, start, end)?;
        let backlog: Vec<_> = pending
            .iter()
            .copied()
            .filter(|h| {
                !open.contains(h)
                    && !dir
                        .join("live")
                        .join(format!("{}.jsonl.zst", hour_name(h * HOUR_MS)))
                        .exists()
                    && failed_until.get(h).is_none_or(|retry| now >= *retry)
            })
            .collect();
        if !backlog.is_empty() {
            eprintln!(
                "{}",
                json!({"archive_queue":backlog.len(), "workers":workers, "max_in_flight":workers*2})
            );
            live_archives::ordered_stream(
                &backlog,
                workers,
                |h| live_archives::Prepared::fetch(dir, h, &opts, &dict),
                |h, result, active| {
                    match result {
                        Ok(mut prepared) => {
                            progress(dir, &db, "publishing", Some(h), active)?;
                            loop {
                                match prepared.publish(dir, &db, &dict, &mut persisted) {
                                    Ok(()) => break,
                                    Err(error) if live_archives::is_busy(&error) => {
                                        eprintln!(
                                            "{}",
                                            json!({"publication_retry":hour_name(h * HOUR_MS), "error":format!("{error:#}")})
                                        );
                                        progress(dir, &db, "publishing", Some(h), active)?;
                                        std::thread::sleep(Duration::from_secs(1));
                                    }
                                    Err(error) => {
                                        return Err(error.context("publishing prepared archive"));
                                    }
                                }
                            }
                            record_archive_coverage(
                                dir,
                                &db,
                                h,
                                prepared.result.chain_patch.as_deref(),
                            )?;
                            wal.step(dir, &db);
                            // Keep old signatures bounded without pruning the shared dictionary.
                            drop_old_sigs(dir, &db, 2, now_ms())?;
                            failed_until.remove(&h);
                            let remaining = missing_hours(
                                &db,
                                token_history::ingestion::retention_start(dir, now_ms()) / HOUR_MS,
                                (now_ms() - GRACE_MS - 30_000).div_euclid(HOUR_MS),
                            )?
                            .len();
                            eprintln!(
                                "{}",
                                json!({"backfilled":hour_name(h * HOUR_MS), "remaining":remaining})
                            );
                        }
                        Err(error) => {
                            failed_until.insert(h, now_ms() + 60_000);
                            eprintln!(
                                "{}",
                                json!({"backfill_error":hour_name(h * HOUR_MS),"error":format!("{error:#}")})
                            );
                        }
                    }
                    Ok(())
                },
                |h, active| {
                    // Keep collection metadata current while workers prepare files.
                    loop {
                        match rx.try_recv() {
                            Ok(value) => open = value?,
                            Err(mpsc::TryRecvError::Empty) => break,
                            Err(mpsc::TryRecvError::Disconnected) => {
                                bail!("collector closed during archive preparation")
                            }
                        }
                    }
                    progress(dir, &db, "backfilling", Some(h), active)
                },
            )?;
            continue;
        }
        // Historical archives get the workers first. Only after that queue drains
        // do we materialize the journals collected meanwhile and repair live gaps.
        progress(dir, &db, "processing_recent", None, &[])?;
        if let Err(error) = writer_pass(dir, &db, &dict, &mut persisted, &open, handoff, &opts) {
            eprintln!("{}", json!({"writer_error":format!("{error:#}")}));
        }
        wal.step(dir, &db);
        let pending = missing_hours(&db, start, end)?;
        progress(
            dir,
            &db,
            if pending.is_empty() {
                "caught_up"
            } else {
                "waiting"
            },
            None,
            &[],
        )?;
        // Leftovers of a failed preparation, then cold hours one at a time
        // once nothing else is to do: on a thread of its own (lowered
        // priority, never waited for), so a zstd 19 pass of minutes never
        // holds back the next seal.
        if let Err(error) = maintenance::sweep_tmp(dir, 24 * HOUR_MS) {
            eprintln!("{}", json!({"tmp_sweep_error":format!("{error:#}")}));
        }
        chain_backfill::sweep_archive_cache(dir, chain_backfill::ARCHIVE_CACHE_KEEP_MS);
        if pending.is_empty() {
            recompression.start(dir);
            // Per-day wallet indexes of complete days, on their own thread.
            wallet_days.start(dir);
            // Row stats of hours sealed without them (before they existed,
            // or by an older writer): read back at low priority.
            if fill_bounds {
                hour_bounds.start(dir);
            }
        }
        // A version 1 index is split by short transactions, a slice at a
        // time between seals: readers read both places meanwhile.
        if splitting {
            match token_history::thp2::split_for(&db, Duration::from_secs(5)) {
                Ok(done) => {
                    if done {
                        eprintln!("{}", json!({"token_rows_split": "done"}));
                    }
                    splitting = !done;
                }
                Err(error) => {
                    eprintln!("{}", json!({"split_error":format!("{error:#}")}));
                }
            }
        }
        match rx.recv_timeout(Duration::from_secs(if splitting { 1 } else { 10 })) {
            Ok(value) => open = value?,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catch_up_fills_internal_holes_newest_first_after_restart() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(
            "CREATE TABLE hours(hour INTEGER PRIMARY KEY); INSERT INTO hours VALUES(10),(13);",
        )?;
        assert_eq!(missing_hours(&db, 10, 16)?, vec![15, 14, 12, 11]);
        db.execute("INSERT INTO hours VALUES(15)", [])?;
        assert_eq!(missing_hours(&db, 10, 16)?, vec![14, 12, 11]);
        Ok(())
    }

    #[test]
    fn out_of_order_hours_preserve_provider_order_in_overlapping_minutes() -> Result<()> {
        for order in [[2, 1, 0], [0, 2, 1]] {
            let dir = tempfile::tempdir()?;
            let (db, dict, mut persisted) = open_rw(dir.path())?;
            // Exercise SQLite spilling pages while filling an internal history hole.
            db.execute_batch("PRAGMA cache_size=1; PRAGMA cache_spill=ON;")?;
            let opts = Opts {
                block_rows: 512,
                max_block_rows: MAX_BLOCK_ROWS,
                level: 1,
                sig_bytes: SIG,
                workers: 1,
                hours: usize::MAX,
            };
            let mint = bs58::encode([7u8; 32]).into_string();
            let base = 499_992;
            for offset in order {
                let name = hour_name((base + offset) * HOUR_MS);
                let row = json!({"mint":mint,"pool":"pump-amm","quoteMint":"SOL",
                    "timestamp":base*HOUR_MS,"_archiveLine":1,
                    "breakdown":[{"action":"buy","quoteAmount":offset+1,"tokenAmount":1}]});
                let r = seal_hour(
                    dir.path(),
                    &name,
                    "{}".into(),
                    Some(1),
                    &opts,
                    &dict,
                    &mut |emit| emit(row.clone()),
                )?;
                append_hour(dir.path(), &db, &dict, &mut persisted, &r)?;
            }
            // A day's hour rows merged in hour order, as readers do.
            let mut curves = Curves::default();
            for raw in db
                .prepare("SELECT curves FROM token_curves ORDER BY day, hod")?
                .query_map([], |r| r.get::<_, Vec<u8>>(0))?
            {
                curves.merge(Curves::decode(&raw?)?);
            }
            let c = curves
                .series
                .values()
                .next()
                .unwrap()
                .minutes
                .values()
                .next()
                .unwrap();
            assert_eq!(
                (c.open, c.close, c.high, c.low, c.buys),
                (1.0, 3.0, 3.0, 1.0, 3)
            );
        }
        Ok(())
    }
}
