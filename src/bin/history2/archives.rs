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
            "rows": prepared.result.rows, "seconds": started.elapsed().as_secs_f64()})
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
            fs::rename(self.stage.join("hours").join(name), target)?;
            self.files_published = true;
        }
        append_hour(dir, db, dict, persisted, &self.result)
    }
}

impl Drop for Prepared {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.stage);
    }
}

/// Bounds both running work and completed results to the supplied batch. The
/// caller does retention/repairs only after all workers have joined, so pruning
/// cannot remove dictionary entries still being used by a prepared hour.
pub(super) fn ordered_batch<T: Send>(
    hours: &[i64],
    prepare: impl Fn(i64) -> Result<T> + Sync,
    mut publish: impl FnMut(i64, Result<T>) -> Result<()>,
    mut waiting: impl FnMut(i64) -> Result<()>,
) -> Result<()> {
    std::thread::scope(|scope| {
        let prepare = &prepare;
        let jobs: Vec<_> = hours
            .iter()
            .map(|&hour| (hour, scope.spawn(move || prepare(hour))))
            .collect();
        for (hour, job) in jobs {
            while !job.is_finished() {
                waiting(hour)?;
                std::thread::sleep(Duration::from_secs(1));
            }
            let result = job
                .join()
                .unwrap_or_else(|_| Err(anyhow::anyhow!("archive worker panicked")));
            publish(hour, result)?;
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
            max_block_rows: 8192,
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
        ordered_batch(
            &hours,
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
            |hour, result| {
                let mut result = result?;
                result.publish(dir.path(), &db, &dict, &mut persisted)?;
                published.push(hour);
                Ok(())
            },
            |_| Ok(()),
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
        let raw: Vec<u8> = db.query_row("SELECT curves FROM token_days", [], |r| r.get(0))?;
        let curves = Curves::decode(&raw)?;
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
        ordered_batch(
            &[3, 2, 1],
            |hour| {
                ensure!(hour != 2, "download failed");
                Ok(hour)
            },
            |hour, result| {
                consumed.push((hour, result.is_ok()));
                Ok(())
            },
            |_| Ok(()),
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
