use super::*;
use std::{path::PathBuf, time::Duration};

/// Preparation owns only its staging directory. Index/file publication stays on
/// the materializer thread, in newest-first order, regardless of worker timing.
pub(super) struct Prepared {
    stage: PathBuf,
    pub(super) result: HourResult,
    files_published: bool,
}

impl Prepared {
    pub(super) fn fetch(dir: &Path, hour: i64, opts: &Opts, dict: &Dict) -> Result<Self> {
        Self::fetch_entry(dir, hour, None, opts, dict)
    }

    /// [`Prepared::fetch`] with the hour's archive entry (key, size) when the
    /// caller read the day manifest already (`None`: read here).
    pub(super) fn fetch_entry(
        dir: &Path,
        hour: i64,
        entry: Option<(String, u64)>,
        opts: &Opts,
        dict: &Dict,
    ) -> Result<Self> {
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
        let (key, size) = match entry {
            Some(e) => e,
            None => archive_entry(hour)?.context("archive not published yet")?,
        };
        prepared.result = fetch_archive_hour(&prepared.stage, dir, hour, &key, size, opts, dict)?;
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
            let staged_transfers = self
                .stage
                .join(token_history::transfers::TRANSFERS_DIR)
                .join(name);
            let target_transfers = dir.join(token_history::transfers::TRANSFERS_DIR).join(name);
            // Transfers of an earlier seal of this hour are never kept, nor
            // its burns (one left by an interrupted retention or repair:
            // `thp2-burns` fetches them again for this seal).
            if target_transfers.exists() {
                fs::remove_dir_all(&target_transfers)?;
            }
            let target_burns = dir.join(token_history::transfers::BURNS_DIR).join(name);
            if target_burns.exists() {
                fs::remove_dir_all(&target_burns)?;
            }
            if staged_transfers.exists() {
                if let Some(p) = target_transfers.parent() {
                    fs::create_dir_all(p)?;
                }
                token_history::thp2::rename_durable(&staged_transfers, &target_transfers)?;
            }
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
    use funrun_proto::columns::{HistoryReader, HourBatch, ReadRequest, Scope, SideFilter};
    use std::collections::BTreeSet;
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
            .prepare("SELECT curves FROM token_curves ORDER BY day, hod")?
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
        record_archive_coverage(dir.path(), &db, hour, None)?;
        record_archive_coverage(dir.path(), &db, hour, None)?;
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
        // A long reader does not make the commit fail (WAL); another
        // writer's transaction does.
        let reader = Store::snapshot(dir.path())?;
        let writer = Connection::open(dir.path().join("index.sqlite"))?;
        writer.execute_batch("BEGIN IMMEDIATE")?;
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
        drop(writer);
        prepared.publish(dir.path(), &db, &dict, &mut persisted)?;
        drop(reader);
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

    /// Real provider lines of the archive 2026/11/06/22.jsonl.zst (one or two
    /// of each row kind, with their line number): trades of both programs,
    /// creations with and without initial buy, migrate, createPool, add,
    /// remove, fee distributions, and a non-Pump row.
    const ARCHIVE_SAMPLE: &str = include_str!("testdata/archive-2026-11-06-22.jsonl");
    const SAMPLE_HOUR: i64 = 498_334;

    fn sample() -> Vec<(u64, Value)> {
        ARCHIVE_SAMPLE
            .lines()
            .map(|l| {
                let v: Value = serde_json::from_str(l).unwrap();
                (v["line"].as_u64().unwrap(), v["row"].clone())
            })
            .collect()
    }

    fn seal_rows(dir: &Path, hour: i64, rows: &[Value]) -> Result<()> {
        let (db, dict, mut persisted) = open_rw(dir)?;
        let opts = Opts {
            block_rows: 4,
            max_block_rows: MAX_BLOCK_ROWS,
            level: 1,
            sig_bytes: SIG,
            workers: 1,
            hours: usize::MAX,
        };
        let r = seal_hour(
            dir,
            &hour_name(hour * HOUR_MS),
            json!({"key": "sample"}).to_string(),
            Some(rows.len() as u64),
            &opts,
            &dict,
            &mut |emit| {
                for row in rows {
                    emit(row.clone())?;
                }
                Ok(())
            },
        )?;
        append_hour(dir, &db, &dict, &mut persisted, &r)?;
        // Archive hours are old: their signatures go at once.
        drop_old_sigs(dir, &db, 2, now_ms())?;
        Ok(())
    }

    /// The rows the live collector would journal for the same events: same
    /// pool filter and projection, provider line and reception time added.
    fn as_live(rows: &[(u64, Value)]) -> Vec<Value> {
        let mut line = 0u64;
        rows.iter()
            .filter(|(_, r)| token_history::pumpapi::accept_row(r))
            .map(|(_, r)| {
                let mut r = r.clone();
                let o = r.as_object_mut().unwrap();
                let _ = token_history::pumpapi::project(o);
                o.remove("localTimestamp");
                let ts = o["timestamp"].as_i64().unwrap();
                o.insert("_liveLine".into(), line.into());
                o.insert("_receivedMs".into(), (ts + 40).into());
                line += 1;
                r
            })
            .collect()
    }

    fn stored_rows(dir: &Path, hour: i64) -> Result<Vec<Value>> {
        let mut s = Store::open(dir)?;
        let n: u32 =
            s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
                r.get(0)
            })?;
        let mut out = Vec::new();
        for b in 0..n {
            out.extend(s.block(hour, b)?.1.iter().cloned());
        }
        Ok(out)
    }

    /// Every row of a `with_events` read, addresses resolved, provenance
    /// (line, reception time) left out.
    /// The non-empty batches of a `with_events` read of the sample hour.
    fn read_events(dir: &Path, scope: &Scope) -> Result<Vec<HourBatch>> {
        let reader = history_columns::ColumnsReader::open(dir, history_columns::Live::Off)?;
        let mut q = ReadRequest {
            scope: scope.clone(),
            since_ms: SAMPLE_HOUR * HOUR_MS,
            until_ms: (SAMPLE_HOUR + 1) * HOUR_MS,
            side: SideFilter::Any,
            with_signatures: false,
            allow_partial: true,
            after_hour: None,
            with_market: true,
            with_events: true,
            with_order: false,
            with_tx: false,
            columns: None,
            market_columns_listed: false,
        };
        let mut out = Vec::new();
        while let Some(b) = reader.read_hour(&q).map_err(|e| anyhow::anyhow!("{e:?}"))? {
            q.after_hour = Some(b.hour);
            // Scopes with fee distributions only: empty batches.
            if b.len > 0 {
                assert_eq!(b.hour, SAMPLE_HOUR);
                out.push(b);
            }
        }
        Ok(out)
    }

    fn event_reads(dir: &Path, scopes: &[Scope]) -> Result<Vec<String>> {
        let mut out = Vec::new();
        for scope in scopes {
            for b in read_events(dir, scope)? {
                let m = b.market.as_ref().context("market columns")?;
                let a = |i: i32| (i >= 0).then(|| b.addresses[i as usize].clone());
                for i in 0..b.len {
                    out.push(format!(
                    "{scope:?} {} {:?} op{} side{} proto{} {:?} {:?} {} {} {} {} {} {} {:?} {:?} {:?} {:?} {:?} {} {} {}",
                    b.addresses[b.mint[i] as usize],
                    a(b.trader[i]),
                    b.op[i],
                    b.side[i],
                    b.protocol[i],
                    a(b.pool[i]),
                    b.time_ms[i],
                    b.token_raw[i],
                    b.quote_raw[i],
                    m.token_reserve[i],
                    m.quote_reserve[i],
                    m.virtual_token_reserve[i],
                    m.virtual_quote_reserve[i],
                    m.pool_fee_bps[i].to_bits(),
                    m.route_fee_bps[i].to_bits(),
                    m.holder_rewards_bps[i].to_bits(),
                    a(m.creator_fee_recipient[i]),
                    a(m.signer[i]),
                    m.priority_fee_raw[i],
                    m.flags[i],
                    m.event[i],
                ));
                }
            }
        }
        out.sort();
        Ok(out)
    }

    /// Names of every token of `hour` in `tokens.t2`: mint → (latest, creation).
    fn names_of(dir: &Path, hour: i64) -> Result<BTreeMap<String, Value>> {
        let hdir = dir.join("hours").join(hour_name(hour * HOUR_MS));
        let f = token_history::token_meta::TokenFile::open(&hdir)?.context("tokens.t2")?;
        Ok(f.all()?
            .into_iter()
            .map(|e| {
                let n = |s: &token_history::token_meta::Seen| {
                    json!([s.names.name, s.names.symbol, s.names.uri, s.time_ms, s.slot])
                };
                (
                    e.mint.clone(),
                    json!([n(&e.latest), e.creation.as_ref().map(n)]),
                )
            })
            .collect())
    }

    #[test]
    fn token_names_survive_the_archive_and_live_paths_and_upgrade_hours() -> Result<()> {
        let rows = sample();
        let archive: Vec<Value> = rows
            .iter()
            .filter_map(|(n, r)| project_archive(*n, r.clone()).unwrap())
            .collect();
        let live = as_live(&rows);
        // The projections keep the names (the live journal serves them).
        assert!(archive.iter().any(|r| r["name"] == "███"));
        assert!(live.iter().any(|r| r["name"] == "LEMON "));
        let (a, l) = (tempfile::tempdir()?, tempfile::tempdir()?);
        seal_rows(a.path(), SAMPLE_HOUR, &archive)?;
        seal_rows(l.path(), SAMPLE_HOUR, &live)?;
        // Blocks never hold them; `tokens.t2` does, the same for both paths.
        for d in [a.path(), l.path()] {
            for r in stored_rows(d, SAMPLE_HOUR)? {
                for k in token_history::token_meta::FIELDS {
                    assert!(r.get(k).is_none(), "{k} stored in {r}");
                }
            }
        }
        let names = names_of(a.path(), SAMPLE_HOUR)?;
        assert_eq!(names, names_of(l.path(), SAMPLE_HOUR)?);
        let with_names: BTreeSet<&str> = archive
            .iter()
            .filter(|r| r["name"].is_string())
            .filter_map(|r| r["mint"].as_str())
            .collect();
        assert_eq!(
            names.keys().map(String::as_str).collect::<BTreeSet<_>>(),
            with_names
        );
        // Unicode and trailing spaces verbatim.
        assert!(names.values().any(|v| v[0][0] == "███"));
        assert!(names.values().any(|v| v[0][0] == "LEMON "));
        // `upgrade-hours` re-cuts the blocks (3 rows each here): the file is untouched.
        let path = a
            .path()
            .join("hours")
            .join(hour_name(SAMPLE_HOUR * HOUR_MS));
        let before = fs::read(path.join(token_history::token_meta::FILE))?;
        maintenance::build_wallet_files(
            a.path(),
            &Args(
                ["history2", "upgrade-hours", "x", "--max-block-rows", "3"]
                    .iter()
                    .map(|x| x.to_string())
                    .collect(),
            ),
        )?;
        let cut = Store::open(a.path())?.hour_files(SAMPLE_HOUR)?.unwrap();
        assert!(
            cut.blocks.len() > 4 && cut.blocks.iter().all(|b| b.rows <= 3),
            "re-cut"
        );
        assert_eq!(
            fs::read(path.join(token_history::token_meta::FILE))?,
            before
        );
        // Read back by the HTTP totals: latest names, and the creation's.
        let created = archive
            .iter()
            .find(|r| r["action"] == "create" && r["name"] == "███")
            .unwrap();
        let mint = created["mint"].as_str().unwrap();
        let mut s = Store::open(a.path())?;
        let t = token_history::serve::query::token_totals(&mut s, mint, &Default::default())?;
        assert_eq!(t["metadata"]["name"], "███");
        assert_eq!(t["metadata"]["symbol"], created["symbol"]);
        assert_eq!(t["metadata"]["uri"], created["uri"]);
        assert_eq!(t["metadata"]["namesTruncated"], false);
        assert_eq!(t["metadata"]["source"], "sealed");
        assert_eq!(t["creation"]["name"], "███");
        Ok(())
    }

    #[test]
    fn names_from_an_archive_file_equal_those_of_its_seal() -> Result<()> {
        let rows = sample();
        let d = tempfile::tempdir()?;
        let archive: Vec<Value> = rows
            .iter()
            .filter_map(|(n, r)| project_archive(*n, r.clone()).unwrap())
            .collect();
        seal_rows(d.path(), SAMPLE_HOUR, &archive)?;
        let sealed = names_of(d.path(), SAMPLE_HOUR)?;
        // The same names rebuilt from the archive file alone (an hour
        // sealed before names were kept): `names-from-archives`.
        let part = d.path().join("hour.archive");
        let mut text = Vec::new();
        let mut next = 1;
        for (n, r) in &rows {
            while next < *n {
                text.push(b'\n');
                next += 1;
            }
            serde_json::to_writer(&mut text, r)?;
            text.push(b'\n');
            next += 1;
        }
        fs::write(&part, zstd::bulk::compress(&text, 3)?)?;
        let hdir = d
            .path()
            .join("hours")
            .join(hour_name(SAMPLE_HOUR * HOUR_MS));
        fs::remove_file(hdir.join(token_history::token_meta::FILE))?;
        let (tokens, bytes) = names_from_archive_file(&part, &hdir)?;
        assert_eq!(tokens, sealed.len());
        assert!(bytes > 0);
        assert_eq!(names_of(d.path(), SAMPLE_HOUR)?, sealed);
        Ok(())
    }

    #[test]
    fn a_token_renamed_after_its_creation_reads_its_new_name() -> Result<()> {
        let archive: Vec<Value> = sample()
            .iter()
            .filter_map(|(n, r)| project_archive(*n, r.clone()).unwrap())
            .collect();
        let created = archive
            .iter()
            .find(|r| r["action"] == "create" && r["name"] == "███")
            .unwrap()
            .clone();
        let mint = created["mint"].as_str().unwrap().to_owned();
        // An hour later, a row of the token under another name, and a
        // name far beyond the limit.
        let mut later = created.clone();
        let o = later.as_object_mut().unwrap();
        o.insert("action".into(), "buy".into());
        o.insert("_archiveLine".into(), 1.into());
        let ts = created["timestamp"].as_i64().unwrap() + HOUR_MS;
        o.insert("timestamp".into(), ts.into());
        o.insert("name".into(), "Renamed ✨".repeat(40).into());
        o.insert("symbol".into(), "NEW".into());
        token_history::token_meta::cap_row(o);
        let d = tempfile::tempdir()?;
        seal_rows(d.path(), SAMPLE_HOUR, &archive)?;
        seal_rows(d.path(), SAMPLE_HOUR + 1, &[later])?;
        let mut s = Store::open(d.path())?;
        let t = token_history::serve::query::token_totals(&mut s, &mint, &Default::default())?;
        let m = &t["metadata"];
        let name = m["name"].as_str().unwrap();
        assert!(name.starts_with("Renamed ✨"));
        assert!(name.len() <= token_history::token_meta::NAME_MAX);
        assert_eq!(m["symbol"], "NEW");
        assert_eq!(m["namesTruncated"], true);
        assert_eq!(m["namesAsOfMs"], ts);
        // The creation keeps the name it was created with.
        assert_eq!(t["creation"]["name"], "███");
        assert_eq!(t["creation"]["symbol"], created["symbol"]);
        Ok(())
    }

    #[test]
    fn an_archive_hour_keeps_the_market_fields_and_events_of_the_live_path() -> Result<()> {
        let rows = sample();
        let archive: Vec<Value> = rows
            .iter()
            .filter_map(|(n, r)| project_archive(*n, r.clone()).unwrap())
            .collect();
        let live = as_live(&rows);
        assert_eq!(archive.len(), rows.len() - 1, "only the non-Pump row goes");
        let (a, l) = (tempfile::tempdir()?, tempfile::tempdir()?);
        seal_rows(a.path(), SAMPLE_HOUR, &archive)?;
        seal_rows(l.path(), SAMPLE_HOUR, &live)?;

        // Blocks: the same rows (fee distributions and events included) with
        // the same fields, provenance and the provider's `localTimestamp` aside.
        let (sa, sl) = (
            stored_rows(a.path(), SAMPLE_HOUR)?,
            stored_rows(l.path(), SAMPLE_HOUR)?,
        );
        assert_eq!(sa.len(), archive.len());
        let keys = |v: &[Value]| -> Result<Vec<[u8; 32]>> {
            let mut k: Vec<_> = v.iter().map(content_key).collect::<Result<_>>()?;
            k.sort_unstable();
            Ok(k)
        };
        assert_eq!(keys(&sa)?, keys(&sl)?);
        let fees = sa
            .iter()
            .filter(|r| r["action"] == "distributeFees")
            .count();
        assert_eq!(fees, 4);
        for r in &sa {
            for f in [
                "txSigner",
                "priorityFee",
                "block",
                "_archiveLine",
                "localTimestamp",
            ] {
                assert!(r.get(f).is_some(), "{f} missing in {r}");
            }
            assert!(r.get("signature").is_none(), "signatures dropped");
        }

        // Reads with events: token reads of every mint, wallet reads
        // (wallets.t2) of every signer and trader, identical in both stores.
        let mut scopes = BTreeSet::new();
        for r in &archive {
            // Creator fee distributions of the AMM name no mint.
            if let Some(m) = r["mint"].as_str() {
                scopes.insert(format!("t{m}"));
            }
            scopes.insert(format!("w{}", r["txSigner"].as_str().unwrap()));
            for o in r["breakdown"].as_array().into_iter().flatten() {
                scopes.insert(format!("w{}", o["trader"].as_str().unwrap()));
            }
        }
        let scopes: Vec<Scope> = scopes
            .into_iter()
            .map(|s| match s.split_at(1) {
                ("t", m) => Scope::Token(m.into()),
                (_, w) => Scope::Wallet(w.into()),
            })
            .collect();
        let (ra, rl) = (
            event_reads(a.path(), &scopes)?,
            event_reads(l.path(), &scopes)?,
        );
        assert_eq!(ra, rl);
        // 18 trades and pool events, plus 2 fee distributions that name their mint.
        assert_eq!(ra.len(), 20, "rows read by token and wallet scopes");
        let store = Store::open(a.path())?;
        let files = store.hour_files(SAMPLE_HOUR)?.unwrap();
        assert!(wallet_file::current(&files, a.path())?.is_some());
        // Every event kind and every market column is there.
        let mut events = BTreeSet::new();
        let mut set = [0usize; 8];
        let tokens = scopes.iter().filter(|s| matches!(s, Scope::Token(_)));
        let batches: Vec<HourBatch> = tokens
            .map(|s| read_events(a.path(), s))
            .collect::<Result<Vec<_>>>()?
            .concat();
        assert!(!batches.is_empty());
        for b in &batches {
            let m = b.market.as_ref().context("market columns")?;
            for i in 0..b.len {
                events.insert(m.event[i]);
                assert!(b.received_ms[i].is_nan(), "no reception time in archives");
                let f = m.flags[i];
                for (k, s) in [
                    f & 1 != 0,
                    f & 2 != 0,
                    !m.pool_fee_bps[i].is_nan(),
                    !m.route_fee_bps[i].is_nan(),
                    !m.holder_rewards_bps[i].is_nan(),
                    m.creator_fee_recipient[i] >= 0,
                    m.signer[i] >= 0,
                    m.priority_fee_raw[i] != u64::MAX,
                ]
                .into_iter()
                .enumerate()
                {
                    set[k] += s as usize;
                }
            }
        }
        // Trades, the five pool events, holder and shareholder fee distributions.
        assert_eq!(events, (0..=7).collect());
        assert!(set.iter().all(|n| *n > 0), "{set:?}");
        Ok(())
    }

    /// The chain of rows: each row its own transaction, numbered backwards
    /// from its provider line, one event per buy/sell operation, or the row's
    /// event.
    struct Chain(Vec<token_history::order::ChainBlock>);
    impl token_history::order::hour::BlockSource for Chain {
        fn blocks(
            &mut self,
            from: u64,
            to: u64,
            f: &mut dyn FnMut(token_history::order::ChainBlock) -> Result<()>,
        ) -> Result<()> {
            for b in self.0.iter().filter(|b| (from..=to).contains(&b.slot)) {
                f(b.clone())?;
            }
            Ok(())
        }
    }
    fn chain(rows: &[Value]) -> Chain {
        use token_history::order::{ChainBlock, ChainEvent, ChainTx, Kind, RowKeys, TradeKey};
        let mut blocks: BTreeMap<u64, ChainBlock> = BTreeMap::new();
        for r in rows {
            let k = RowKeys::of(0, r);
            let (Some(slot), Some(proto), Some(pool)) = (k.slot, k.proto, k.pool) else {
                continue;
            };
            let tx = (3_000_000 - k.line) as u32;
            let b = blocks.entry(slot).or_insert_with(|| ChainBlock {
                slot,
                time: 1_794_000_000 + slot as i64,
                hash: String::new(),
                parent_hash: String::new(),
                txs: vec![],
                events: vec![],
            });
            b.txs.push(ChainTx {
                index: tx,
                signature: None,
                fee_payer: k.signer,
            });
            let mut event = |kind, user, trades| {
                let ordinal = b.events.iter().filter(|e| e.tx == tx).count() as u16;
                b.events.push(ChainEvent {
                    tx,
                    ordinal,
                    kind,
                    proto,
                    pool,
                    mint: k.mint,
                    user,
                    trades,
                });
            };
            if k.ops.is_empty() {
                event(k.kind.unwrap(), k.signer, vec![]);
            }
            for op in &k.ops {
                event(
                    Kind::Trade,
                    op.trader,
                    vec![TradeKey {
                        side: op.side,
                        tokens: vec![op.token],
                        quotes: vec![op.quote],
                    }],
                );
            }
        }
        Chain(blocks.into_values().collect())
    }

    #[test]
    fn order_hours_orders_archive_hours_without_signatures_or_reception_times() -> Result<()> {
        use funrun_proto::columns::order_flags;
        use token_history::order::hour;
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let rows: Vec<Value> = sample()
            .into_iter()
            .filter_map(|(n, r)| project_archive(n, r).unwrap())
            .collect();
        // The previous archive hour ends in the first slot of this one: one
        // trade of that slot, filed by the provider in the previous hour.
        let mut prev = rows[0].clone();
        assert_eq!(prev["block"], rows[1]["block"]);
        prev["_archiveLine"] = 2_100_000.into();
        prev["timestamp"] = (SAMPLE_HOUR * HOUR_MS - 1).into();
        prev["breakdown"][0]["tokenAmount"] = 0.5.into();
        prev["tokenAmount"] = 0.5.into();
        seal_rows(d, SAMPLE_HOUR - 1, std::slice::from_ref(&prev))?;
        seal_rows(d, SAMPLE_HOUR, &rows)?;
        let store = Store::open(d)?;
        for h in [SAMPLE_HOUR - 1, SAMPLE_HOUR] {
            let row = token_history::thp2::hour_row(&store.db, h)?.unwrap();
            assert_eq!(row.sig_bytes, 0, "no sigs.bin");
            assert!(!hour::has_current_order(d, &row, true));
        }
        let mut all = rows.clone();
        all.push(prev.clone());
        let done = hour::order_hour(d, SAMPLE_HOUR, &mut chain(&all))?.unwrap();
        let s = &done.stats;
        let keyed = rows
            .iter()
            .filter(|r| token_history::order::RowKeys::of(0, r).pool.is_some())
            .count() as u64;
        assert_eq!(
            (s.rows, s.known, s.by_signature),
            (rows.len() as u64, keyed, 0)
        );
        assert_eq!(s.trade_ops_known, s.trade_ops);
        let before = hour::order_hour(d, SAMPLE_HOUR - 1, &mut chain(&all))?.unwrap();
        assert_eq!((before.stats.known, before.stats.trade_ops_known), (1, 1));
        let store = Store::open(d)?;
        let row = token_history::thp2::hour_row(&store.db, SAMPLE_HOUR)?.unwrap();
        assert!(hour::has_current_order(d, &row, true));

        // Reads in on-chain order: the boundary slot's trade of each hour
        // gets its own transaction.
        let reader = history_columns::ColumnsReader::open(d, history_columns::Live::Off)?;
        let mint = rows[0]["mint"].as_str().unwrap().to_owned();
        let mut q = ReadRequest {
            scope: Scope::Token(mint),
            since_ms: (SAMPLE_HOUR - 1) * HOUR_MS,
            until_ms: (SAMPLE_HOUR + 1) * HOUR_MS,
            side: SideFilter::Any,
            with_signatures: false,
            allow_partial: true,
            after_hour: None,
            with_market: false,
            with_events: false,
            with_order: true,
            with_tx: false,
            columns: None,
            market_columns_listed: false,
        };
        let mut seen = Vec::new();
        while let Some(b) = reader.read_hour(&q).map_err(|e| anyhow::anyhow!("{e:?}"))? {
            q.after_hour = Some(b.hour);
            let o = b.order.unwrap();
            for i in 0..b.len {
                assert_eq!(o.flags[i], order_flags::KNOWN, "hour {}", b.hour);
                assert!(b.received_ms[i].is_nan());
                seen.push((b.hour, b.line[i], o.tx_index[i]));
            }
        }
        let first = rows[0]["_archiveLine"].as_u64().unwrap() as u32;
        assert!(seen.contains(&(SAMPLE_HOUR - 1, 2_100_000, 3_000_000 - 2_100_000u32)));
        assert!(seen.contains(&(SAMPLE_HOUR, first, 3_000_000 - first)));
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
