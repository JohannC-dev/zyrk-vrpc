//! Exact historical movement intervals. Implemented separately from the daily baseline.
use super::*;

#[path = "packed_intervals.rs"]
pub(super) mod packed;

#[derive(Default, Serialize)]
struct CompactStats {
    intervals: u64,
    dominated: u64,
    equal_end_replacements: u64,
    resets: u64,
    operations: u64,
}

fn flush(
    pending: &mut [Option<Witness>; 20],
    epoch: u32,
    emit: &mut impl FnMut(u32, u8, u64, Witness) -> Result<()>,
    stats: &mut CompactStats,
) -> Result<()> {
    for (slot, witness) in pending.iter_mut().enumerate() {
        if let Some(w) = witness.take() {
            emit(epoch, (slot / 10) as u8, (slot % 10 + 2) as u64, w)?;
            stats.intervals += 1;
        }
    }
    Ok(())
}

// An interval containing an earlier qualifying interval can be discarded:
// replacing it by the contained interval preserves every date/duration/joint-window constraint.
fn compact(
    records: &[Record],
    minimum: u64,
    mut emit: impl FnMut(u32, u8, u64, Witness) -> Result<()>,
) -> Result<CompactStats> {
    let (mut low, mut high) = (VecDeque::<usize>::new(), VecDeque::<usize>::new());
    let mut pending = [None::<Witness>; 20];
    let mut stats = CompactStats::default();
    let mut epoch = 0;
    for (i, &r) in records.iter().enumerate() {
        if i > 0 {
            let p = records[i - 1];
            ensure!(
                (p.hour, p.line, p.op) < (r.hour, r.line, r.op),
                "duplicate or unordered operation"
            );
            if r.time < p.time {
                flush(&mut pending, epoch, &mut emit, &mut stats)?;
                low.clear();
                high.clear();
                epoch += 1;
                stats.resets += 1;
            }
        }
        if r.quote < minimum {
            continue;
        }
        stats.operations += 1;
        while low
            .front()
            .is_some_and(|&j| records[j].time < r.time - HOUR)
        {
            low.pop_front();
        }
        while high
            .front()
            .is_some_and(|&j| records[j].time < r.time - HOUR)
        {
            high.pop_front();
        }
        for (direction, queue) in [&low, &high].into_iter().enumerate() {
            for factor in 2..=11 {
                let Some(j) = latest(queue, records, r, factor, direction == 0) else {
                    continue;
                };
                let w = Witness {
                    start: records[j],
                    end: r,
                    elapsed: r.time - records[j].time,
                };
                let slot = direction * 10 + factor as usize - 2;
                match pending[slot] {
                    Some(old) if w.start.time <= old.start.time => {
                        stats.dominated += 1;
                    }
                    Some(old) if w.end.time == old.end.time => {
                        pending[slot] = Some(w);
                        stats.equal_end_replacements += 1;
                    }
                    old => {
                        if let Some(old) = old {
                            emit(epoch, direction as u8, factor, old)?;
                            stats.intervals += 1;
                        }
                        pending[slot] = Some(w);
                    }
                }
            }
        }
        while low.back().is_some_and(|&j| {
            records[j].quote as u128 * r.token as u128 >= r.quote as u128 * records[j].token as u128
        }) {
            low.pop_back();
        }
        while high.back().is_some_and(|&j| {
            records[j].quote as u128 * r.token as u128 <= r.quote as u128 * records[j].token as u128
        }) {
            high.pop_back();
        }
        low.push_back(i);
        high.push_back(i);
    }
    flush(&mut pending, epoch, &mut emit, &mut stats)?;
    Ok(stats)
}

pub(super) fn build(work: &Path, minimum: u64, name: &str) -> Result<()> {
    ensure!(minimum > 0, "minimum must be positive");
    let clock = Instant::now();
    let m = manifest(work)?;
    let path = work.join(format!("{name}.sqlite"));
    ensure!(!path.exists(), "index already exists");
    let mut db = Connection::open(&path)?;
    db.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA cache_size=-16384; PRAGMA temp_store=FILE; PRAGMA max_page_count=262144;
        CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE series(id INTEGER PRIMARY KEY,definition TEXT NOT NULL);
        CREATE TABLE movements(factor INTEGER,series INTEGER,epoch INTEGER,end_ms INTEGER,direction INTEGER,start_ms INTEGER,start_ref BLOB,end_ref BLOB,
            PRIMARY KEY(factor,series,epoch,end_ms,direction)) WITHOUT ROWID;")?;
    db.execute("INSERT INTO meta VALUES('complete','false')", [])?;
    let tx = db.transaction()?;
    for (key, value) in [
        ("format", "price-movement-intervals-v1".to_owned()),
        ("minimum", minimum.to_string()),
        ("since_ms", m.since_ms.to_string()),
        ("until_ms", m.until_ms.to_string()),
        ("source", m.source.clone()),
        ("revisions", serde_json::to_string(&m.revisions)?),
        ("guard_after_hours", m.guard_after_hours.to_string()),
        (
            "target_ops_in_next_hour",
            m.target_ops_in_next_hour.to_string(),
        ),
        (
            "source_normalization_skipped",
            m.skipped_normalization.to_string(),
        ),
        ("source_coverage_certified", "false".to_owned()),
    ] {
        tx.execute("INSERT INTO meta VALUES(?,?)", params![key, value])?;
    }
    for (id, series) in m.series.iter().enumerate() {
        tx.execute(
            "INSERT INTO series VALUES(?,?)",
            params![id, serde_json::to_string(series)?],
        )?;
    }
    let mut total = CompactStats::default();
    let mut biggest_part = 0;
    for part in 0..PARTS {
        let mut records = read_part(work, part)?;
        biggest_part = biggest_part.max(records.capacity() * std::mem::size_of::<Record>());
        // Queries require every witness point inside this coverage, including partial-day ranges.
        records.retain(|r| r.time >= m.since_ms && r.time < m.until_ms);
        let mut start = 0;
        while start < records.len() {
            let mut end = start + 1;
            while end < records.len() && records[end].series == records[start].series {
                end += 1;
            }
            let stats = compact(
                &records[start..end],
                minimum,
                |epoch, direction, factor, w| {
                    tx.prepare_cached("INSERT INTO movements VALUES(?,?,?,?,?,?,?,?)")?
                        .execute(params![
                            factor,
                            w.end.series,
                            epoch,
                            w.end.time,
                            direction,
                            w.start.time,
                            w.start.location(),
                            w.end.location()
                        ])?;
                    Ok(())
                },
            )?;
            total.intervals += stats.intervals;
            total.dominated += stats.dominated;
            total.equal_end_replacements += stats.equal_end_replacements;
            total.resets += stats.resets;
            total.operations += stats.operations;
            start = end;
        }
        if part % 16 == 0 {
            eprintln!(
                "temporal part={part} intervals={} seconds={:.1}",
                total.intervals,
                clock.elapsed().as_secs_f64()
            );
        }
    }
    tx.execute("UPDATE meta SET value='true' WHERE key='complete'", [])?;
    tx.commit()?;
    let integrity: String = db.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    ensure!(integrity == "ok", "index integrity failure");
    let report = json!({"stage":"temporal_index","statistics":total,"seconds":clock.elapsed().as_secs_f64(),
        "index_bytes":fs::metadata(path)?.len(),"max_partition_allocation_bytes":biggest_part,
        "minimum":minimum,"integrity":integrity,"source_guard_after_hours":m.guard_after_hours,
        "target_ops_in_next_hour":m.target_ops_in_next_hour});
    serde_json::to_writer_pretty(
        File::create(work.join(format!("{name}-build.json")))?,
        &report,
    )?;
    println!("{report}");
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Leg {
    start_ms: i64,
    end_ms: i64,
    start_ref: Vec<u8>,
    end_ref: Vec<u8>,
}
#[derive(Serialize, Deserialize)]
struct Proof {
    series: u32,
    epoch: u32,
    legs: Vec<Leg>,
}

fn meta(db: &Connection, key: &str) -> Result<String> {
    Ok(db.query_row("SELECT value FROM meta WHERE key=?", [key], |r| r.get(0))?)
}

fn open_index(work: &Path, name: &str) -> Result<Connection> {
    let db = Connection::open_with_flags(
        work.join(format!("{name}.sqlite")),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    db.execute_batch("PRAGMA cache_size=-16384; PRAGMA temp_store=FILE")?;
    ensure!(
        meta(&db, "complete")? == "true"
            && matches!(
                meta(&db, "format")?.as_str(),
                "price-movement-intervals-v1" | "price-movement-intervals-packed-v1"
            ),
        "incomplete or unsupported index"
    );
    Ok(db)
}

fn check_revisions(db: &Connection) -> Result<()> {
    let source = Store::open(Path::new(&meta(db, "source")?))?;
    let revisions: BTreeMap<i64, String> = serde_json::from_str(&meta(db, "revisions")?)?;
    for (hour, revision) in revisions {
        ensure!(
            source.hour_revision(hour)? == revision,
            "source revision changed; rebuild the index"
        );
    }
    Ok(())
}

pub(super) fn query(
    work: &Path,
    name: &str,
    factor: u64,
    duration: i64,
    mode: &str,
    bounds: Option<(i64, i64)>,
) -> Result<()> {
    ensure!(
        (2..=11).contains(&factor) && (15_000..=HOUR).contains(&duration),
        "unsupported threshold or duration"
    );
    let direction = match mode {
        "rise" => Some(0u8),
        "fall" => Some(1u8),
        "both" => None,
        _ => bail!("mode must be rise, fall or both"),
    };
    let clock = Instant::now();
    let db = open_index(work, name)?;
    let coverage_since: i64 = meta(&db, "since_ms")?.parse()?;
    let coverage_until: i64 = meta(&db, "until_ms")?.parse()?;
    let (since, until) = bounds.unwrap_or((coverage_since, coverage_until));
    ensure!(
        since >= coverage_since && until <= coverage_until && since < until,
        "query outside index coverage"
    );
    check_revisions(&db)?;
    let mut current = None;
    let mut best: [Option<Leg>; 2] = [None, None];
    let mut proofs = Vec::<Proof>::new();
    let mut matched = BTreeSet::new();
    let mut intervals_read = 0u64;
    let mut accept = |id: u32, epoch: u32, dir: u8, leg: Leg| -> Result<()> {
        intervals_read += 1;
        if current != Some((id, epoch)) {
            best = [None, None];
            current = Some((id, epoch));
        }
        if matched.contains(&id) || direction.is_some_and(|d| d != dir) {
            return Ok(());
        }
        let now = leg.end_ms;
        if best[dir as usize]
            .as_ref()
            .is_none_or(|old| leg.start_ms > old.start_ms)
        {
            best[dir as usize] = Some(leg);
        }
        let ready = direction.is_some()
            || best
                .iter()
                .all(|w| w.as_ref().is_some_and(|w| w.start_ms >= now - duration));
        if ready {
            ensure!(matched.len() < 500_000, "result count exceeds audit budget");
            matched.insert(id);
            proofs.push(Proof {
                series: id,
                epoch,
                legs: best.iter().flatten().cloned().collect(),
            });
        }
        Ok(())
    };
    let read_stats = if meta(&db, "format")? == "price-movement-intervals-packed-v1" {
        packed::visit(&db, factor, duration, since, until, &mut accept)?
    } else {
        let mut statement=db.prepare("SELECT series,epoch,direction,start_ms,end_ms,start_ref,end_ref FROM movements
            WHERE factor=?1 AND start_ms>=?2 AND end_ms<?3 AND end_ms-start_ms<=?4 ORDER BY series,epoch,end_ms,direction")?;
        let mut rows = statement.query(params![factor, since, until, duration])?;
        while let Some(row) = rows.next()? {
            accept(
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                Leg {
                    start_ms: row.get(3)?,
                    end_ms: row.get(4)?,
                    start_ref: row.get(5)?,
                    end_ref: row.get(6)?,
                },
            )?;
        }
        json!({"representation":"rows"})
    };
    drop(accept);
    check_revisions(&db)?;
    let report = json!({"stage":"temporal_query","factor":factor,"duration_ms":duration,"mode":mode,
        "since_ms":since,"until_ms":until,"seconds":clock.elapsed().as_secs_f64(),
        "intervals_read":intervals_read,"index_read":read_stats,"matches":matched.len(),"matched_series":matched,
        "source_blocks_read":0,"source_bytes_read":0,"proofs":proofs,"failures":0,
        "guard_after_hours":meta(&db,"guard_after_hours")?,"source_coverage_certified":false});
    println!("{report}");
    Ok(())
}

pub(super) fn verify_query(work: &Path, name: &str, result: &Path) -> Result<()> {
    let db = open_index(work, name)?;
    check_revisions(&db)?;
    let result: serde_json::Value = serde_json::from_reader(BufReader::new(File::open(result)?))?;
    let proofs: Vec<Proof> = serde_json::from_value(result["proofs"].clone())?;
    let factor = result["factor"].as_u64().context("factor")?;
    let duration = result["duration_ms"].as_i64().context("duration")?;
    let since = result["since_ms"].as_i64().context("since")?;
    let until = result["until_ms"].as_i64().context("until")?;
    let both = result["mode"] == "both";
    let minimum: u64 = meta(&db, "minimum")?.parse()?;
    let mut source = Store::open(Path::new(&meta(&db, "source")?))?;
    let mut checked = 0;
    for proof in &proofs {
        let definition: String = db.query_row(
            "SELECT definition FROM series WHERE id=?",
            [proof.series],
            |r| r.get(0),
        )?;
        let series: Series = serde_json::from_str(&definition)?;
        ensure!(
            proof.legs.len() == if both { 2 } else { 1 },
            "wrong number of legs"
        );
        let (mut first, mut last) = (i64::MAX, i64::MIN);
        for (direction, leg) in proof.legs.iter().enumerate() {
            let start = source_record(&mut source, &leg.start_ref, proof.series, &series, minimum)?;
            let end = source_record(&mut source, &leg.end_ref, proof.series, &series, minimum)?;
            ensure!(
                (start.hour, start.line, start.op) < (end.hour, end.line, end.op),
                "witness order mismatch"
            );
            ensure!(
                start.time == leg.start_ms
                    && end.time == leg.end_ms
                    && start.time >= since
                    && end.time < until,
                "witness timestamp mismatch"
            );
            let up = if both {
                direction == 0
            } else {
                result["mode"] == "rise"
            };
            let (a, b) = if up {
                (
                    end.quote as u128 * start.token as u128,
                    start.quote as u128 * end.token as u128,
                )
            } else {
                (
                    start.quote as u128 * end.token as u128,
                    end.quote as u128 * start.token as u128,
                )
            };
            ensure!(
                b.checked_mul(factor as u128).is_some_and(|rhs| a >= rhs),
                "witness threshold mismatch"
            );
            ensure!(
                start.time <= end.time && end.time - start.time <= duration,
                "witness duration mismatch"
            );
            first = first.min(start.time);
            last = last.max(end.time);
            checked += 1;
        }
        ensure!(last - first <= duration, "combined window mismatch");
    }
    ensure!(
        proofs.len() as u64 == result["matches"].as_u64().context("match count")?,
        "proof count mismatch"
    );
    println!(
        "{}",
        json!({"series_verified":proofs.len(),"legs_verified":checked,"failures":0,"source_blocks_read":source.blocks_read})
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Copy)]
    struct Interval {
        epoch: u32,
        dir: u8,
        factor: u64,
        start: i64,
        end: i64,
    }

    fn all_pairs(records: &[Record], minimum: u64) -> Vec<Interval> {
        let mut result = vec![];
        let mut first = 0;
        let mut epoch = 0;
        for (i, &end) in records.iter().enumerate() {
            if i > 0 && end.time < records[i - 1].time {
                first = i;
                epoch += 1;
            }
            if end.quote < minimum {
                continue;
            }
            for &start in &records[first..i] {
                if start.quote < minimum || end.time - start.time > HOUR {
                    continue;
                }
                let a = end.quote as u128 * start.token as u128;
                let b = start.quote as u128 * end.token as u128;
                for factor in 2..=11 {
                    for (dir, lhs, rhs) in [(0, a, b), (1, b, a)] {
                        if rhs
                            .checked_mul(factor as u128)
                            .is_some_and(|rhs| lhs >= rhs)
                        {
                            result.push(Interval {
                                epoch,
                                dir,
                                factor,
                                start: start.time,
                                end: end.time,
                            });
                        }
                    }
                }
            }
        }
        result
    }

    fn answers(
        intervals: &[Interval],
        factor: u64,
        duration: i64,
        since: i64,
        until: i64,
    ) -> [bool; 3] {
        let selected: Vec<_> = intervals
            .iter()
            .filter(|w| {
                w.factor == factor
                    && w.start >= since
                    && w.end < until
                    && w.end - w.start <= duration
            })
            .collect();
        let up: Vec<_> = selected.iter().filter(|w| w.dir == 0).collect();
        let down: Vec<_> = selected.iter().filter(|w| w.dir == 1).collect();
        [
            !up.is_empty(),
            !down.is_empty(),
            up.iter().any(|a| {
                down.iter().any(|b| {
                    a.epoch == b.epoch && a.end.max(b.end) - a.start.min(b.start) <= duration
                })
            }),
        ]
    }

    #[test]
    fn interval_reduction_preserves_all_queries_including_partial_windows() -> Result<()> {
        for seed in 0..80u64 {
            let mut x = seed + 1;
            let mut records = vec![];
            let mut time = DAY - 20_000;
            for i in 0..35 {
                x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
                time += [0, 1, 1000, 15_000, 60_000, HOUR, HOUR + 1][x as usize % 7];
                if i == 23 {
                    time -= 30_000;
                }
                records.push(Record {
                    line: i,
                    time,
                    quote: if i % 9 == 0 {
                        i64::MAX as u64
                    } else {
                        1 + x % 200
                    },
                    token: 1 + x.rotate_left(11) % 100,
                    ..Default::default()
                });
            }
            let minimum = if seed % 2 == 0 { 1 } else { 50 };
            let expected = all_pairs(&records, minimum);
            let mut reduced = vec![];
            compact(&records, minimum, |epoch, dir, factor, w| {
                reduced.push(Interval {
                    epoch,
                    dir,
                    factor,
                    start: w.start.time,
                    end: w.end.time,
                });
                Ok(())
            })?;
            for factor in [2, 3, 4, 11] {
                for duration in [15_000, 30_000, 60_000, HOUR] {
                    for (since, until) in [
                        (0, i64::MAX),
                        (DAY, DAY + HOUR),
                        (records[5].time, records[25].time),
                        (records[5].time + 1, records[25].time + 1),
                    ] {
                        assert_eq!(
                            answers(&reduced, factor, duration, since, until),
                            answers(&expected, factor, duration, since, until),
                            "seed={seed} factor={factor} duration={duration} bounds={since}..{until}"
                        );
                    }
                }
            }
            for w in &expected {
                assert!(
                    reduced.iter().any(|r| r.epoch == w.epoch
                        && r.dir == w.dir
                        && r.factor == w.factor
                        && r.start >= w.start
                        && r.end <= w.end),
                    "every discarded witness must contain a retained witness"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn equal_timestamps_dust_resets_and_hour_boundaries() -> Result<()> {
        let records: Vec<_> = [
            (DAY - 1, 1, 0),
            (DAY, 11, 0),
            (DAY, 1, 1),
            (DAY + 1, 11, 1),
            (DAY + HOUR + 1, 1, 1),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, (time, quote, hour))| Record {
            hour,
            line: i as u64,
            time,
            quote,
            token: 1,
            ..Default::default()
        })
        .collect();
        let mut retained = vec![];
        compact(&records, 1, |epoch, dir, factor, w| {
            retained.push(Interval {
                epoch,
                dir,
                factor,
                start: w.start.time,
                end: w.end.time,
            });
            Ok(())
        })?;
        assert_eq!(
            answers(&retained, 11, 15_000, DAY, DAY + 2),
            [true, true, true]
        );
        assert_eq!(
            answers(&retained, 11, 15_000, DAY + 1, DAY + 2),
            [false, false, false]
        );
        let mut reset_records = records[..3].to_vec();
        reset_records[2].time = DAY - 2;
        retained.clear();
        compact(&reset_records, 1, |epoch, dir, factor, w| {
            retained.push(Interval {
                epoch,
                dir,
                factor,
                start: w.start.time,
                end: w.end.time,
            });
            Ok(())
        })?;
        assert_eq!(
            answers(&retained, 11, 15_000, 0, DAY + 2),
            [true, false, false]
        );
        Ok(())
    }
}
