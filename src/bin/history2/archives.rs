use super::*;
use std::{path::PathBuf, time::Duration};

/// Preparation owns only its staging directory. Index/file publication stays on
/// the materializer thread, in newest-first order, regardless of worker timing.
pub(super) struct Prepared {
    stage: PathBuf,
    result: HourResult,
    files_published: bool,
}

impl Prepared {
    pub(super) fn fetch(dir: &Path, hour: i64, opts: &Opts, dict: &Dict) -> Result<Self> {
        let started = Instant::now();
        let stage = dir
            .join("tmp/archive-preparation")
            .join(hour_name(hour * HOUR_MS));
        fs::create_dir_all(&stage)?;
        let mut prepared = Self {
            stage,
            result: HourResult::default(),
            files_published: false,
        };
        let (key, size) = archive_entry(hour)?.context("archive not published yet")?;
        prepared.result = fetch_archive_hour(&prepared.stage, hour, &key, size, opts, dict)?;
        eprintln!(
            "{}",
            json!({"archive_prepared": prepared.result.name,
            "rows": prepared.result.rows, "seconds": started.elapsed().as_secs_f64(),
            "wallet_file_seconds": prepared.result.wallet_file_seconds,
            "wallet_file_bytes": prepared.result.wallet_file.bytes})
        );
        Ok(prepared)
    }

    pub(super) fn publish(
        &mut self,
        dir: &Path,
        db: &Connection,
        dict: &Dict,
        persisted: &mut usize,
    ) -> Result<()> {
        let name = &self.result.name;
        ensure!(
            !hour_present(db, hour_id(name)?)?,
            "hour already published: {name}"
        );
        if !self.files_published {
            let target = dir.join("hours").join(name);
            // Only an unindexed, interrupted publication can exist here.
            if target.exists() {
                fs::remove_dir_all(&target)?;
            }
            token_history::thp2::rename_durable(&self.stage.join("hours").join(name), &target)?;
            self.files_published = true;
        }
        let t = Instant::now();
        append_hour(dir, db, dict, persisted, &self.result)?;
        eprintln!(
            "{}",
            json!({"archive_published": name, "index_seconds": t.elapsed().as_secs_f64()})
        );
        Ok(())
    }
}

impl Drop for Prepared {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.stage);
    }
}

/// Workers claim the next hour as soon as preparation finishes. Credits bound
/// active and completed work to twice the worker count while publication stays
/// ordered. Retention must not prune dictionary entries until this stream ends.
pub(super) fn ordered_stream<T: Send>(
    hours: &[i64],
    workers: usize,
    prepare: impl Fn(i64) -> Result<T> + Sync,
    mut publish: impl FnMut(i64, Result<T>, &[i64]) -> Result<()>,
    mut waiting: impl FnMut(i64, &[i64]) -> Result<()>,
) -> Result<()> {
    struct Queue {
        next: usize,
        consumed: usize,
        stopped: bool,
    }
    struct StopWorkers<'a>(&'a Mutex<Queue>, &'a std::sync::Condvar);
    impl Drop for StopWorkers<'_> {
        fn drop(&mut self) {
            self.0.lock().unwrap().stopped = true;
            self.1.notify_all();
        }
    }
    let queue = Mutex::new(Queue {
        next: 0,
        consumed: 0,
        stopped: false,
    });
    let available = std::sync::Condvar::new();
    std::thread::scope(|scope| {
        let _stop = StopWorkers(&queue, &available);
        let (tx, rx) = mpsc::channel();
        for _ in 0..workers {
            let (queue, available, prepare, tx) = (&queue, &available, &prepare, tx.clone());
            scope.spawn(move || {
                loop {
                    let index = {
                        let mut state = queue.lock().unwrap();
                        while !state.stopped
                            && state.next < hours.len()
                            && state.next >= state.consumed + workers * 2
                        {
                            state = available.wait(state).unwrap();
                        }
                        if state.stopped || state.next == hours.len() {
                            return;
                        }
                        let index = state.next;
                        state.next += 1;
                        index
                    };
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        prepare(hours[index])
                    }))
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("archive worker panicked")));
                    if tx.send((index, result)).is_err() {
                        return;
                    }
                }
            });
        }
        drop(tx);
        let mut ready = BTreeMap::new();
        let mut consumed = 0;
        while consumed < hours.len() {
            if let Some(result) = ready.remove(&consumed) {
                let next = queue.lock().unwrap().next;
                publish(hours[consumed], result, &hours[consumed..next])?;
                consumed += 1;
                queue.lock().unwrap().consumed = consumed;
                available.notify_all();
                continue;
            }
            let next = queue.lock().unwrap().next;
            waiting(hours[consumed], &hours[consumed..next])?;
            match rx.recv_timeout(Duration::from_secs(1)) {
                Ok((index, result)) => {
                    ready.insert(index, result);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    bail!("archive workers stopped before completing the queue")
                }
            }
        }
        Ok(())
    })
}

pub(super) fn is_busy(error: &anyhow::Error) -> bool {
    matches!(error.downcast_ref::<rusqlite::Error>(),
        Some(rusqlite::Error::SqliteFailure(code, _))
        if matches!(code.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn fixture(dir: &Path, hour: i64, dict: &Dict) -> Result<Prepared> {
        let stage = dir
            .join("tmp/archive-preparation")
            .join(hour_name(hour * HOUR_MS));
        let opts = Opts {
            block_rows: 512,
            max_block_rows: MAX_BLOCK_ROWS,
            level: 1,
            sig_bytes: SIG,
            workers: 1,
            hours: usize::MAX,
        };
        let row = json!({"mint":bs58::encode([7u8;32]).into_string(),
            "txSigner":bs58::encode([hour as u8;32]).into_string(),
            "pool":"pump-amm", "quoteMint":"SOL", "timestamp":hour.div_euclid(24)*24*HOUR_MS,
            "_archiveLine":1, "breakdown":[{"action":"buy", "quoteAmount":hour.rem_euclid(24)+1,"tokenAmount":1}]});
        let result = seal_hour(
            &stage,
            &hour_name(hour * HOUR_MS),
            "{}".into(),
            Some(1),
            &opts,
            dict,
            &mut |emit| emit(row.clone()),
        )?;
        Ok(Prepared {
            stage,
            result,
            files_published: false,
        })
    }

    #[test]
    fn parallel_preparation_publishes_newest_first_and_restores_rows() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (db, dict, mut persisted) = open_rw(dir.path())?;
        let base = 499_992;
        let hours = [base + 2, base + 1, base];
        let started = AtomicUsize::new(0);
        let finished = AtomicUsize::new(0);
        let mut published = Vec::new();
        ordered_stream(
            &hours,
            3,
            |hour| {
                started.fetch_add(1, Ordering::SeqCst);
                let deadline = Instant::now() + Duration::from_secs(5);
                while started.load(Ordering::SeqCst) < 3 {
                    ensure!(
                        Instant::now() < deadline,
                        "archive preparation is not concurrent"
                    );
                    std::thread::yield_now();
                }
                let result = fixture(dir.path(), hour, &dict)?;
                if hour == hours[0] {
                    while finished.load(Ordering::SeqCst) < 2 {
                        ensure!(
                            Instant::now() < deadline,
                            "older preparations did not finish"
                        );
                        std::thread::yield_now();
                    }
                }
                ensure!(
                    !dir.path().join("hours").join(&result.result.name).exists(),
                    "preparation wrote into the published store"
                );
                finished.fetch_add(1, Ordering::SeqCst);
                Ok(result)
            },
            |hour, result, _| {
                let mut result = result?;
                result.publish(dir.path(), &db, &dict, &mut persisted)?;
                published.push(hour);
                Ok(())
            },
            |_, _| Ok(()),
        )?;
        assert_eq!(published, hours);
        let mut store = Store::open(dir.path())?;
        for hour in hours {
            let rows = &store.block(hour, 0)?.1;
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0]["txSigner"],
                bs58::encode([hour as u8; 32]).into_string()
            );
        }
        // A day's hour rows merged in hour order, as readers do.
        let mut curves = Curves::default();
        for raw in db
            .prepare("SELECT curves FROM token_days ORDER BY day, hod")?
            .query_map([], |r| r.get::<_, Vec<u8>>(0))?
        {
            curves.merge(Curves::decode(&raw?)?);
        }
        let candle = curves
            .series
            .values()
            .next()
            .unwrap()
            .minutes
            .values()
            .next()
            .unwrap();
        assert_eq!((candle.open, candle.close, candle.buys), (1.0, 3.0, 3));
        assert_eq!(
            fs::read_dir(dir.path().join("tmp/archive-preparation"))?.count(),
            0
        );
        Ok(())
    }

    #[test]
    fn workers_refill_before_slowest_hour_finishes_and_backlog_stays_bounded() -> Result<()> {
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        let started = Mutex::new(Vec::new());
        let released = std::cell::Cell::new(false);
        let mut published = Vec::new();
        ordered_stream(
            &[6, 5, 4, 3, 2, 1],
            2,
            |hour| {
                started.lock().unwrap().push(hour);
                if hour == 6 {
                    release_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))?;
                }
                Ok(hour)
            },
            |hour, result, active| {
                assert!(released.get());
                assert!(active.len() <= 4);
                assert_eq!(result?, hour);
                published.push(hour);
                Ok(())
            },
            |hour, active| {
                assert!(active.len() <= 4);
                let claimed = started.lock().unwrap().clone();
                if !released.get() && claimed.len() == 4 {
                    // With two workers, three later hours have started while the
                    // newest is blocked. A batch barrier would never reach here.
                    assert_eq!(hour, 6);
                    assert!(!claimed.contains(&2));
                    release_tx.send(())?;
                    released.set(true);
                }
                Ok(())
            },
        )?;
        assert_eq!(published, [6, 5, 4, 3, 2, 1]);
        Ok(())
    }

    #[test]
    fn publication_failure_stops_workers_waiting_for_queue_capacity() -> Result<()> {
        let hours: Vec<_> = (0..100).rev().collect();
        let started = AtomicUsize::new(0);
        let error = ordered_stream(
            &hours,
            2,
            |hour| {
                started.fetch_add(1, Ordering::SeqCst);
                Ok(hour)
            },
            |_, _, _| bail!("publication failed"),
            |_, _| Ok(()),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "publication failed");
        assert!(started.load(Ordering::SeqCst) <= 4);
        Ok(())
    }

    #[test]
    fn archived_hour_repairs_only_its_gap_and_marks_it_done() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::create_dir(dir.path().join("live"))?;
        let (db, _, _) = open_rw(dir.path())?;
        let hour = 499_992;
        fs::write(dir.path().join("live/repair_requests"), format!("{hour}\n"))?;
        let start = hour * HOUR_MS;
        let end = start + HOUR_MS;
        db.execute(
            "INSERT INTO gaps VALUES(?1,?2,'disconnect')",
            params![start - 1000, end + 1000],
        )?;
        db.execute(
            "INSERT INTO gaps VALUES(?1,?2,'inside')",
            params![start + 1000, end - 1000],
        )?;
        record_archive_coverage(dir.path(), &db, hour)?;
        record_archive_coverage(dir.path(), &db, hour)?;
        let gaps = db
            .prepare("SELECT from_ms,to_ms FROM gaps ORDER BY from_ms")?
            .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(gaps, [(start - 1000, start), (end, end + 1000)]);
        let done: std::collections::BTreeSet<i64> =
            fs::read_to_string(dir.path().join("live/repaired"))?
                .lines()
                .map(|line| line.parse().unwrap())
                .collect();
        assert_eq!(done, [hour].into());
        Ok(())
    }

    #[test]
    fn failed_commit_rolls_back_addresses_and_retries_prepared_files() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (db, dict, mut persisted) = open_rw(dir.path())?;
        db.busy_timeout(Duration::from_millis(5))?;
        let mut prepared = fixture(dir.path(), 499_992, &dict)?;
        let reader = Store::snapshot(dir.path())?;
        let error = prepared
            .publish(dir.path(), &db, &dict, &mut persisted)
            .unwrap_err();
        assert!(is_busy(&error), "{error:#}");
        assert_eq!(persisted, 0);
        assert_eq!(fs::metadata(dir.path().join("addrs.bin"))?.len(), 0);
        assert!(!hour_present(&db, 499_992)?);
        // The preparation was moved into place, and is retained for this retry.
        assert!(prepared.files_published);
        assert!(
            !prepared
                .stage
                .join("hours")
                .join(&prepared.result.name)
                .exists()
        );
        drop(reader);
        prepared.publish(dir.path(), &db, &dict, &mut persisted)?;
        assert!(hour_present(&db, 499_992)?);
        assert!(persisted > 0);
        assert_eq!(
            fs::metadata(dir.path().join("addrs.bin"))?.len(),
            persisted as u64 * 32
        );
        let mut store = Store::open(dir.path())?;
        assert_eq!(store.block(499_992, 0)?.1.len(), 1);
        Ok(())
    }

    #[test]
    fn preparation_failure_does_not_publish_or_discard_other_results() -> Result<()> {
        let mut consumed = Vec::new();
        ordered_stream(
            &[3, 2, 1],
            2,
            |hour| {
                ensure!(hour != 2, "download failed");
                Ok(hour)
            },
            |hour, result, _| {
                consumed.push((hour, result.is_ok()));
                Ok(())
            },
            |_, _| Ok(()),
        )?;
        assert_eq!(consumed, [(3, true), (2, false), (1, true)]);
        Ok(())
    }

    #[test]
    fn restart_rebuilds_unpublished_files_and_truncates_uncommitted_addresses() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (db, dict, mut persisted) = open_rw(dir.path())?;
        let mut prepared = fixture(dir.path(), 499_992, &dict)?;
        // Simulate a crash after files and dictionary bytes, before SQLite commit.
        let target = dir.path().join("hours").join(&prepared.result.name);
        fs::rename(
            prepared.stage.join("hours").join(&prepared.result.name),
            &target,
        )?;
        fs::write(dir.path().join("addrs.bin"), [9u8; 64])?;
        drop(prepared);
        drop(db);
        let (db, dict, _) = open_rw(dir.path())?;
        assert_eq!(fs::metadata(dir.path().join("addrs.bin"))?.len(), 0);
        prepared = fixture(dir.path(), 499_992, &dict)?;
        prepared.publish(dir.path(), &db, &dict, &mut persisted)?;
        let mut store = Store::open(dir.path())?;
        assert_eq!(store.block(499_992, 0)?.1.len(), 1);
        Ok(())
    }

    #[test]
    fn preparation_never_overwrites_an_indexed_hour() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (db, dict, mut persisted) = open_rw(dir.path())?;
        fixture(dir.path(), 499_992, &dict)?.publish(dir.path(), &db, &dict, &mut persisted)?;
        let path = dir
            .path()
            .join("hours")
            .join(hour_name(499_992 * HOUR_MS))
            .join("blocks.t2");
        let before = fs::read(&path)?;
        let mut duplicate = fixture(dir.path(), 499_992, &dict)?;
        assert!(
            duplicate
                .publish(dir.path(), &db, &dict, &mut persisted)
                .is_err()
        );
        assert_eq!(fs::read(path)?, before);
        Ok(())
    }
}
