//! Local, offline experiment. See audits/price-signals/README.md for scope and limits.
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fs::{self, File},
    io::{BufReader, BufWriter, Read, Write},
    path::Path,
    time::Instant,
};
use token_history::{
    serve::ops,
    thp2::{Store, hour_id},
};

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
const PARTS: usize = 256;
const RECORD_BYTES: usize = 56;
const MAX_PART_BYTES: u64 = 128 << 20;
const MAX_SPOOL_BYTES: u64 = 6 << 30;
const MAX_SERIES: usize = 500_000;

#[path = "price_signal_audit/temporal.rs"]
mod temporal;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
struct Series {
    mint: String,
    pool: String,
    protocol: String,
    decimals: u8,
    quote_decimals: u8,
}

fn series_of(op: &ops::Op) -> Option<Series> {
    let pool = if op.protocol == "pump" && op.pool_id == "pump" {
        // A Pump.fun mint has one bonding curve. Never do this for PumpSwap.
        format!("pump:{}", op.mint)
    } else {
        if op.pool_id == "pump-amm" || op.pool_id.is_empty() {
            return None;
        }
        op.pool_id.clone()
    };
    Some(Series {
        mint: op.mint.clone(),
        pool,
        protocol: op.protocol.clone(),
        decimals: op.decimals,
        quote_decimals: op.quote_decimals,
    })
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Record {
    series: u32,
    op: u32,
    hour: i64,
    line: u64,
    time: i64,
    quote: u64,
    token: u64,
    block: u32,
    row: u32,
}
impl Record {
    fn bytes(self) -> [u8; RECORD_BYTES] {
        let mut b = [0; RECORD_BYTES];
        b[0..4].copy_from_slice(&self.series.to_le_bytes());
        b[4..8].copy_from_slice(&self.op.to_le_bytes());
        b[8..16].copy_from_slice(&self.hour.to_le_bytes());
        b[16..24].copy_from_slice(&self.line.to_le_bytes());
        b[24..32].copy_from_slice(&self.time.to_le_bytes());
        b[32..40].copy_from_slice(&self.quote.to_le_bytes());
        b[40..48].copy_from_slice(&self.token.to_le_bytes());
        b[48..52].copy_from_slice(&self.block.to_le_bytes());
        b[52..56].copy_from_slice(&self.row.to_le_bytes());
        b
    }
    fn decode(b: &[u8; RECORD_BYTES]) -> Self {
        Self {
            series: u32::from_le_bytes(b[0..4].try_into().unwrap()),
            op: u32::from_le_bytes(b[4..8].try_into().unwrap()),
            hour: i64::from_le_bytes(b[8..16].try_into().unwrap()),
            line: u64::from_le_bytes(b[16..24].try_into().unwrap()),
            time: i64::from_le_bytes(b[24..32].try_into().unwrap()),
            quote: u64::from_le_bytes(b[32..40].try_into().unwrap()),
            token: u64::from_le_bytes(b[40..48].try_into().unwrap()),
            block: u32::from_le_bytes(b[48..52].try_into().unwrap()),
            row: u32::from_le_bytes(b[52..56].try_into().unwrap()),
        }
    }
    fn location(self) -> Vec<u8> {
        [
            self.hour.to_le_bytes().as_slice(),
            &self.block.to_le_bytes(),
            &self.row.to_le_bytes(),
            &self.op.to_le_bytes(),
        ]
        .concat()
    }
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    source: String,
    since_ms: i64,
    until_ms: i64,
    series: Vec<Series>,
    rows: u64,
    operations: u64,
    records: u64,
    unsupported_quote: u64,
    unknown_pool: u64,
    invalid_amount: u64,
    skipped_normalization: u64,
    outside_window: u64,
    compressed_read: u64,
    blocks_read: u64,
    spool_bytes: u64,
    revisions: BTreeMap<i64, String>,
    elapsed_seconds: f64,
    #[serde(default)]
    guard_after_hours: i64,
    #[serde(default)]
    target_ops_in_previous_hour: u64,
    #[serde(default)]
    target_ops_in_next_hour: u64,
    #[serde(default)]
    admitted_storage_hour_mismatches: u64,
}

fn manifest(work: &Path) -> Result<Manifest> {
    Ok(serde_json::from_reader(BufReader::new(File::open(
        work.join("manifest.json"),
    )?))?)
}

fn extract(
    source: &Path,
    work: &Path,
    since: i64,
    until: i64,
    guard_after_hours: i64,
) -> Result<()> {
    ensure!(
        (0..=24).contains(&guard_after_hours),
        "guard hours must be 0..24"
    );
    ensure!(!work.exists(), "output must be a new directory");
    fs::create_dir_all(work.join("parts"))?;
    let clock = Instant::now();
    let mut s = Store::open(source)?;
    let mut m = Manifest {
        source: fs::canonicalize(source)?.display().to_string(),
        since_ms: since,
        until_ms: until,
        series: vec![],
        rows: 0,
        operations: 0,
        records: 0,
        unsupported_quote: 0,
        unknown_pool: 0,
        invalid_amount: 0,
        skipped_normalization: 0,
        outside_window: 0,
        compressed_read: 0,
        blocks_read: 0,
        spool_bytes: 0,
        revisions: BTreeMap::new(),
        elapsed_seconds: 0.0,
        guard_after_hours,
        target_ops_in_previous_hour: 0,
        target_ops_in_next_hour: 0,
        admitted_storage_hour_mismatches: 0,
    };
    let mut ids = HashMap::<Series, u32>::new();
    let mut writers = (0..PARTS)
        .map(|p| {
            Ok(BufWriter::with_capacity(
                32768,
                File::create(work.join(format!("parts/{p:03}.bin")))?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    for hour in since / HOUR - 1..until / HOUR + guard_after_hours {
        ensure!(s.hours.contains_key(&hour), "missing source hour {hour}");
        m.revisions.insert(hour, s.hour_revision(hour)?);
        let blocks: Vec<u32> =
            s.db.prepare("SELECT id FROM blocks WHERE hour=? ORDER BY id")?
                .query_map([hour], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
        let expected: u64 =
            s.db.query_row("SELECT rows FROM hours WHERE hour=?", [hour], |r| r.get(0))?;
        let rows_before = m.rows;
        for block in blocks {
            for (row_index, row) in s.block(hour, block)?.1.iter().enumerate() {
                m.rows += 1;
                let line = row
                    .get("_archiveLine")
                    .or_else(|| row.get("_liveLine"))
                    .and_then(|v| v.as_u64())
                    .context("missing provider line")?;
                let mut normalized = Vec::new();
                m.skipped_normalization += ops::row_ops(row, &mut normalized).skipped_ops;
                for op in normalized {
                    m.operations += 1;
                    if op.quote_mint != ops::SOL_MINT {
                        m.unsupported_quote += 1;
                        continue;
                    }
                    if op.quote_raw <= 0
                        || op.token_raw <= 0
                        || op.decimals > 18
                        || op.quote_decimals != 9
                    {
                        m.invalid_amount += 1;
                        continue;
                    }
                    let Some(key) = series_of(&op) else {
                        m.unknown_pool += 1;
                        continue;
                    };
                    if op.ts_ms < since - HOUR || op.ts_ms >= until {
                        m.outside_window += 1;
                        continue;
                    }
                    if op.ts_ms >= since {
                        m.target_ops_in_previous_hour += u64::from(hour < since / HOUR);
                        m.target_ops_in_next_hour += u64::from(hour >= until / HOUR);
                        m.admitted_storage_hour_mismatches += u64::from(op.ts_ms / HOUR != hour);
                    }
                    let id = if let Some(id) = ids.get(&key) {
                        *id
                    } else {
                        ensure!(m.series.len() < MAX_SERIES, "series budget exhausted");
                        let id = m.series.len() as u32;
                        m.series.push(key.clone());
                        ids.insert(key, id);
                        id
                    };
                    let rec = Record {
                        series: id,
                        op: op.op_index,
                        hour,
                        line,
                        time: op.ts_ms,
                        quote: op.quote_raw as u64,
                        token: op.token_raw as u64,
                        block,
                        row: row_index as u32,
                    };
                    m.spool_bytes += RECORD_BYTES as u64;
                    ensure!(
                        m.spool_bytes <= MAX_SPOOL_BYTES,
                        "temporary disk budget exhausted"
                    );
                    writers[id as usize % PARTS].write_all(&rec.bytes())?;
                    m.records += 1;
                }
            }
        }
        ensure!(
            m.rows - rows_before == expected,
            "source row count mismatch at {hour}"
        );
        ensure!(
            s.hour_revision(hour)? == m.revisions[&hour],
            "source changed during extraction"
        );
        eprintln!(
            "extract hour={hour} rows={} records={} seconds={:.1}",
            m.rows,
            m.records,
            clock.elapsed().as_secs_f64()
        );
    }
    for w in writers {
        w.into_inner()?.sync_all()?;
    }
    for (hour, revision) in &m.revisions {
        ensure!(
            &s.hour_revision(*hour)? == revision,
            "source revision changed"
        );
    }
    m.compressed_read = s.compressed_read;
    m.blocks_read = s.blocks_read;
    m.elapsed_seconds = clock.elapsed().as_secs_f64();
    serde_json::to_writer_pretty(File::create(work.join("manifest.json"))?, &m)?;
    println!(
        "{}",
        json!({"stage":"extract","rows":m.rows,"records":m.records,"seconds":m.elapsed_seconds,"spool_bytes":m.spool_bytes})
    );
    Ok(())
}

fn read_part(work: &Path, part: usize) -> Result<Vec<Record>> {
    let path = work.join(format!("parts/{part:03}.bin"));
    let len = fs::metadata(&path)?.len();
    ensure!(
        len <= MAX_PART_BYTES && len % RECORD_BYTES as u64 == 0,
        "partition exceeds budget or is truncated"
    );
    let mut file = BufReader::with_capacity(1 << 20, File::open(path)?);
    let mut records = Vec::with_capacity((len / RECORD_BYTES as u64) as usize);
    let mut bytes = [0; RECORD_BYTES];
    for _ in 0..len / RECORD_BYTES as u64 {
        file.read_exact(&mut bytes)?;
        let r = Record::decode(&bytes);
        records.push(r);
    }
    records.sort_unstable_by_key(|r| (r.series, r.hour, r.line, r.op));
    Ok(records)
}

fn qualifies(start: Record, end: Record, factor: u64, up: bool) -> bool {
    let a = end.quote as u128 * start.token as u128;
    let b = start.quote as u128 * end.token as u128;
    // Integer factors 2..11: division avoids a third multiplication and u128 overflow.
    if up {
        a / b >= factor as u128
    } else {
        b / a >= factor as u128
    }
}

fn latest(
    queue: &VecDeque<usize>,
    records: &[Record],
    end: Record,
    factor: u64,
    up: bool,
) -> Option<usize> {
    let (mut lo, mut hi) = (0, queue.len());
    while lo < hi {
        let mid = (lo + hi) / 2;
        if qualifies(records[queue[mid]], end, factor, up) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    (lo > 0).then(|| queue[lo - 1])
}

#[derive(Clone, Copy, Debug)]
struct Witness {
    elapsed: i64,
    start: Record,
    end: Record,
}
#[derive(Default)]
struct Daily {
    minima: [Option<Witness>; 20],
    operations: u64,
    resets: u64,
}
#[derive(Default)]
struct Scan {
    days: BTreeMap<i64, Daily>,
    max_candidates: usize,
    across_midnight: u64,
}

fn scan(records: &[Record], since: i64, until: i64, minimum: u64) -> Result<Scan> {
    let mut out = Scan::default();
    let (mut low, mut high) = (VecDeque::<usize>::new(), VecDeque::<usize>::new());
    let mut previous: Option<Record> = None;
    for (i, &r) in records.iter().enumerate() {
        if let Some(p) = previous {
            ensure!(
                (p.hour, p.line, p.op) != (r.hour, r.line, r.op),
                "duplicate provider operation"
            );
            if r.time < p.time {
                low.clear();
                high.clear();
                if r.time >= since {
                    out.days.entry(r.time / DAY).or_default().resets += 1;
                }
            }
        }
        previous = Some(r);
        if r.time >= since && r.time < until {
            out.days.entry(r.time / DAY).or_default();
        }
        if r.quote < minimum {
            continue;
        }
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
        if r.time >= since && r.time < until {
            let day = out.days.entry(r.time / DAY).or_default();
            day.operations += 1;
            for (direction, queue) in [&low, &high].into_iter().enumerate() {
                for factor in 2..=11 {
                    if let Some(j) = latest(queue, records, r, factor, direction == 0) {
                        let elapsed = r.time - records[j].time;
                        let slot = &mut day.minima[direction * 10 + factor as usize - 2];
                        if slot.is_none_or(|w| elapsed < w.elapsed) {
                            *slot = Some(Witness {
                                elapsed,
                                start: records[j],
                                end: r,
                            });
                        }
                        if records[j].time / DAY != r.time / DAY {
                            out.across_midnight += 1;
                        }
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
        out.max_candidates = out.max_candidates.max(low.len() + high.len());
    }
    Ok(out)
}

fn oracle(records: &[Record], since: i64, until: i64, minimum: u64, actual: &Scan) -> Result<u64> {
    let mut expected = BTreeMap::<i64, [Option<i64>; 20]>::new();
    let mut epoch = 0;
    let mut pairs = 0;
    for (i, &r) in records.iter().enumerate() {
        if i > 0 && r.time < records[i - 1].time {
            epoch = i;
        }
        if r.time < since || r.time >= until {
            continue;
        }
        let min = expected.entry(r.time / DAY).or_insert([None; 20]);
        if r.quote < minimum {
            continue;
        }
        for &start in &records[epoch..i] {
            if start.quote < minimum {
                continue;
            }
            let elapsed = r.time - start.time;
            if elapsed > HOUR {
                continue;
            }
            pairs += 1;
            for direction in 0..2 {
                for factor in 2..=11 {
                    if qualifies(start, r, factor, direction == 0) {
                        let v = &mut min[direction * 10 + factor as usize - 2];
                        *v = Some(v.map_or(elapsed, |old| old.min(elapsed)));
                    }
                }
            }
        }
    }
    ensure!(
        expected.len() == actual.days.len(),
        "oracle day count mismatch"
    );
    for (day, mins) in expected {
        ensure!(
            mins == actual.days[&day].minima.map(|w| w.map(|w| w.elapsed)),
            "oracle minima mismatch"
        );
    }
    Ok(pairs)
}

fn build(work: &Path, minimum: u64, name: &str) -> Result<()> {
    let m = manifest(work)?;
    let path = work.join(format!("{name}.sqlite"));
    ensure!(!path.exists(), "index already exists");
    let clock = Instant::now();
    let mut db = Connection::open(&path)?;
    db.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA cache_size=-16384; PRAGMA temp_store=FILE;
        CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE series(id INTEGER PRIMARY KEY,definition TEXT NOT NULL);
        CREATE TABLE source_blocks(series INTEGER,hour INTEGER,block INTEGER,PRIMARY KEY(series,hour,block)) WITHOUT ROWID;
        CREATE TABLE coverage(series INTEGER,day INTEGER,operations INTEGER,resets INTEGER,PRIMARY KEY(series,day)) WITHOUT ROWID;
        CREATE TABLE minima(series INTEGER,day INTEGER,direction INTEGER,factor INTEGER,elapsed_ms INTEGER,start BLOB,end BLOB,PRIMARY KEY(series,day,direction,factor)) WITHOUT ROWID;")?;
    db.execute("INSERT INTO meta VALUES('complete','false')", [])?;
    db.execute(
        "INSERT INTO meta VALUES('min_quote_raw',?)",
        [minimum.to_string()],
    )?;
    let tx = db.transaction()?;
    for (id, s) in m.series.iter().enumerate() {
        tx.execute(
            "INSERT INTO series VALUES(?,?)",
            params![id, serde_json::to_string(s)?],
        )?;
    }
    let (
        mut admitted,
        mut minima,
        mut days,
        mut resets,
        mut max_candidates,
        mut max_part,
        mut across_midnight,
    ) = (0u64, 0u64, 0u64, 0u64, 0usize, 0usize, 0u64);
    let (mut oracle_series, mut oracle_pairs) = (0u64, 0u64);
    for part in 0..PARTS {
        let records = read_part(work, part)?;
        max_part = max_part.max(records.capacity() * std::mem::size_of::<Record>());
        admitted += records.iter().filter(|r| r.quote >= minimum).count() as u64;
        let mut start = 0;
        while start < records.len() {
            let mut end = start + 1;
            while end < records.len() && records[end].series == records[start].series {
                end += 1;
            }
            let group = &records[start..end];
            for (hour, block) in group
                .iter()
                .map(|r| (r.hour, r.block))
                .collect::<BTreeSet<_>>()
            {
                tx.prepare_cached("INSERT INTO source_blocks VALUES(?,?,?)")?
                    .execute(params![group[0].series, hour, block])?;
            }
            let result = scan(group, m.since_ms, m.until_ms, minimum)?;
            if group.len() <= 512 && group[0].series % 127 == 0 {
                oracle_pairs += oracle(group, m.since_ms, m.until_ms, minimum, &result)?;
                oracle_series += 1;
            }
            // Also compare a dense prefix of several busy series to the exhaustive oracle.
            if group.len() > 512 && group[0].series % 127 == 0 {
                let prefix = &group[..512];
                oracle_pairs += oracle(
                    prefix,
                    m.since_ms,
                    m.until_ms,
                    minimum,
                    &scan(prefix, m.since_ms, m.until_ms, minimum)?,
                )?;
                oracle_series += 1;
            }
            max_candidates = max_candidates.max(result.max_candidates);
            across_midnight += result.across_midnight;
            for (day, daily) in result.days {
                days += 1;
                resets += daily.resets;
                tx.prepare_cached("INSERT INTO coverage VALUES(?,?,?,?)")?
                    .execute(params![
                        group[0].series,
                        day,
                        daily.operations,
                        daily.resets
                    ])?;
                for (slot, w) in daily.minima.into_iter().enumerate() {
                    if let Some(w) = w {
                        tx.prepare_cached("INSERT INTO minima VALUES(?,?,?,?,?,?,?)")?
                            .execute(params![
                                group[0].series,
                                day,
                                slot / 10,
                                slot % 10 + 2,
                                w.elapsed,
                                w.start.location(),
                                w.end.location()
                            ])?;
                        minima += 1;
                    }
                }
            }
            start = end;
        }
        if part % 16 == 0 {
            eprintln!(
                "index part={part} admitted={admitted} minima={minima} seconds={:.1}",
                clock.elapsed().as_secs_f64()
            );
        }
    }
    tx.execute_batch("CREATE INDEX search ON minima(direction,factor,elapsed_ms,day,series); UPDATE meta SET value='true' WHERE key='complete';")?;
    tx.commit()?;
    let integrity: String = db.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    ensure!(integrity == "ok", "index integrity failure");
    let report = json!({"stage":"index","min_quote_raw":minimum,"admitted_including_context":admitted,
        "filtered_small":m.records-admitted,"series_days":days,"minima":minima,"time_resets":resets,
        "max_candidates_one_series":max_candidates,"max_partition_allocation_bytes":max_part,
        "across_midnight_qualifications":across_midnight,"oracle_series_or_prefixes":oracle_series,
        "oracle_pairs":oracle_pairs,"seconds":clock.elapsed().as_secs_f64(),"index_bytes":fs::metadata(path)?.len(),"integrity":integrity});
    serde_json::to_writer_pretty(
        File::create(work.join(format!("{name}-build.json")))?,
        &report,
    )?;
    println!("{report}");
    Ok(())
}

fn source_record(
    s: &mut Store,
    location: &[u8],
    series_id: u32,
    expected: &Series,
    minimum: u64,
) -> Result<Record> {
    ensure!(location.len() == 20, "bad witness location");
    let hour = i64::from_le_bytes(location[..8].try_into()?);
    let block = u32::from_le_bytes(location[8..12].try_into()?);
    let row_index = u32::from_le_bytes(location[12..16].try_into()?);
    let op_index = u32::from_le_bytes(location[16..20].try_into()?);
    let row = s
        .block(hour, block)?
        .1
        .get(row_index as usize)
        .context("missing witness row")?;
    let line = row
        .get("_archiveLine")
        .or_else(|| row.get("_liveLine"))
        .and_then(|v| v.as_u64())
        .context("line")?;
    let mut normalized = vec![];
    let outcome = ops::row_ops(row, &mut normalized);
    ensure!(
        outcome.skipped_ops == 0,
        "witness row normalization failure"
    );
    let op = normalized
        .iter()
        .find(|o| o.op_index == op_index)
        .context("missing witness op")?;
    ensure!(
        op.quote_mint == ops::SOL_MINT && series_of(op).as_ref() == Some(expected),
        "witness series mismatch"
    );
    ensure!(
        op.quote_raw > 0 && op.token_raw > 0 && op.quote_raw as u64 >= minimum,
        "witness amount invalid"
    );
    Ok(Record {
        series: series_id,
        op: op_index,
        hour,
        line,
        time: op.ts_ms,
        quote: op.quote_raw as u64,
        token: op.token_raw as u64,
        block,
        row: row_index,
    })
}

fn verify_source(work: &Path, name: &str) -> Result<()> {
    let m = manifest(work)?;
    let db = Connection::open_with_flags(
        work.join(format!("{name}.sqlite")),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let minimum: String = db.query_row(
        "SELECT value FROM meta WHERE key='min_quote_raw'",
        [],
        |r| r.get(0),
    )?;
    let minimum = minimum.parse()?;
    let mut source = Store::open(Path::new(&m.source))?;
    for (hour, rev) in &m.revisions {
        ensure!(&source.hour_revision(*hour)? == rev, "source changed");
    }
    let count: u64 = db.query_row("SELECT count(*) FROM minima", [], |r| r.get(0))?;
    let stride = (count / 1000).max(1);
    let mut st = db.prepare("SELECT series,day,direction,factor,elapsed_ms,start,end FROM minima ORDER BY series,day,direction,factor")?;
    let mut rows = st.query([])?;
    let (mut n, mut checked, mut crossing) = (0, 0, 0);
    while let Some(row) = rows.next()? {
        let current = n;
        n += 1;
        if current % stride != 0 {
            continue;
        }
        let id: u32 = row.get(0)?;
        let day: i64 = row.get(1)?;
        let up = row.get::<_, u8>(2)? == 0;
        let factor: u64 = row.get(3)?;
        let elapsed: i64 = row.get(4)?;
        let start = source_record(
            &mut source,
            &row.get::<_, Vec<u8>>(5)?,
            id,
            &m.series[id as usize],
            minimum,
        )?;
        let end = source_record(
            &mut source,
            &row.get::<_, Vec<u8>>(6)?,
            id,
            &m.series[id as usize],
            minimum,
        )?;
        ensure!(
            end.time / DAY == day
                && end.time - start.time == elapsed
                && (0..=HOUR).contains(&elapsed),
            "witness duration mismatch"
        );
        ensure!(
            (start.hour, start.line, start.op) < (end.hour, end.line, end.op),
            "witness ordering mismatch"
        );
        ensure!(
            qualifies(start, end, factor, up),
            "witness threshold mismatch"
        );
        crossing += u64::from(start.time / DAY != end.time / DAY);
        checked += 1;
    }
    ensure!(checked > 0, "no witnesses verified");
    let report = json!({"checked":checked,"sample_crossing_midnight":crossing,"source_blocks_read":source.blocks_read,"source_bytes_read":source.compressed_read,"failures":0});
    serde_json::to_writer_pretty(
        File::create(work.join(format!("{name}-source-check.json")))?,
        &report,
    )?;
    println!("{report}");
    Ok(())
}

fn query_matches(
    records: &[Record],
    factor: u64,
    duration: i64,
    both: bool,
    minimum: u64,
) -> Option<[Option<Witness>; 2]> {
    let (mut low, mut high) = (VecDeque::<usize>::new(), VecDeque::<usize>::new());
    let mut best: [Option<Witness>; 2] = [None, None];
    for (i, &r) in records.iter().enumerate() {
        if i > 0 && r.time < records[i - 1].time {
            low.clear();
            high.clear();
            best = [None, None];
        }
        if r.quote < minimum {
            continue;
        }
        while low
            .front()
            .is_some_and(|&j| records[j].time < r.time - duration)
        {
            low.pop_front();
        }
        while high
            .front()
            .is_some_and(|&j| records[j].time < r.time - duration)
        {
            high.pop_front();
        }
        for (direction, queue) in [&low, &high].into_iter().enumerate() {
            if let Some(j) = latest(queue, records, r, factor, direction == 0) {
                let w = Witness {
                    elapsed: r.time - records[j].time,
                    start: records[j],
                    end: r,
                };
                if !both && direction == 0 {
                    return Some([Some(w), None]);
                }
                if best[direction].is_none_or(|old| {
                    (w.start.time, w.start.hour, w.start.line, w.start.op)
                        > (old.start.time, old.start.hour, old.start.line, old.start.op)
                }) {
                    best[direction] = Some(w);
                }
            }
        }
        if both
            && best
                .iter()
                .all(|w| w.is_some_and(|w| w.start.time >= r.time - duration))
        {
            return Some(best);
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
    None
}

fn query(work: &Path, name: &str, factor: u64, duration: i64, both: bool) -> Result<()> {
    ensure!(
        (2..=11).contains(&factor) && (15_000..=HOUR).contains(&duration),
        "unsupported query parameters"
    );
    let clock = Instant::now();
    let m = manifest(work)?;
    let catalog_seconds = clock.elapsed().as_secs_f64();
    let db = Connection::open_with_flags(
        work.join(format!("{name}.sqlite")),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    db.execute_batch("PRAGMA cache_size=-16384; PRAGMA temp_store=FILE")?;
    let complete: String =
        db.query_row("SELECT value FROM meta WHERE key='complete'", [], |r| {
            r.get(0)
        })?;
    ensure!(complete == "true", "index incomplete");
    let minimum: String = db.query_row(
        "SELECT value FROM meta WHERE key='min_quote_raw'",
        [],
        |r| r.get(0),
    )?;
    let minimum: u64 = minimum.parse()?;
    let sql = if both {
        "SELECT series FROM minima WHERE direction=0 AND factor=?1 AND elapsed_ms<=?2 INTERSECT SELECT series FROM minima WHERE direction=1 AND factor=?1 AND elapsed_ms<=?2 ORDER BY series"
    } else {
        "SELECT DISTINCT series FROM minima WHERE direction=0 AND factor=?1 AND elapsed_ms<=?2 ORDER BY series"
    };
    let prefilter_clock = Instant::now();
    let candidates: Vec<u32> = db
        .prepare(sql)?
        .query_map(params![factor, duration], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let prefilter_seconds = prefilter_clock.elapsed().as_secs_f64();
    let mut source = Store::open(Path::new(&m.source))?;
    for (hour, rev) in &m.revisions {
        ensure!(&source.hour_revision(*hour)? == rev, "source changed");
    }
    let mut matches = vec![];
    let mut witness_examples = vec![];
    let mut decoded_rows = 0u64;
    let mut selected_ops = 0u64;
    let mut source_load_seconds = 0.0;
    let mut match_seconds = 0.0;
    for (n, &id) in candidates.iter().enumerate() {
        let load_clock = Instant::now();
        let expected = &m.series[id as usize];
        let blocks: Vec<(i64, u32)> = db
            .prepare("SELECT hour,block FROM source_blocks WHERE series=? ORDER BY hour,block")?
            .query_map([id], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let mut records = vec![];
        for (hour, block) in blocks {
            for (row_index, row) in source.block(hour, block)?.1.iter().enumerate() {
                decoded_rows += 1;
                if row["mint"].as_str() != Some(expected.mint.as_str()) {
                    continue;
                }
                let line = row
                    .get("_archiveLine")
                    .or_else(|| row.get("_liveLine"))
                    .and_then(|v| v.as_u64())
                    .context("provider line")?;
                let mut normalized = vec![];
                ops::row_ops(row, &mut normalized);
                for op in normalized {
                    if op.quote_mint != ops::SOL_MINT
                        || op.quote_raw <= 0
                        || op.token_raw <= 0
                        || op.ts_ms < m.since_ms
                        || op.ts_ms >= m.until_ms
                        || series_of(&op).as_ref() != Some(expected)
                    {
                        continue;
                    }
                    ensure!(
                        (records.len() + 1) * std::mem::size_of::<Record>()
                            <= MAX_PART_BYTES as usize,
                        "query series exceeds memory budget"
                    );
                    records.push(Record {
                        series: id,
                        op: op.op_index,
                        hour,
                        line,
                        time: op.ts_ms,
                        quote: op.quote_raw as u64,
                        token: op.token_raw as u64,
                        block,
                        row: row_index as u32,
                    });
                }
            }
        }
        records.sort_unstable_by_key(|r| (r.hour, r.line, r.op));
        selected_ops += records.len() as u64;
        source_load_seconds += load_clock.elapsed().as_secs_f64();
        let match_clock = Instant::now();
        if let Some(witnesses) = query_matches(&records, factor, duration, both, minimum) {
            matches.push(id);
            if witness_examples.len() < 5 {
                witness_examples.push(json!({"series":expected,"legs":witnesses.iter().flatten().map(|w|json!({"start_ms":w.start.time,"end_ms":w.end.time,"duration_ms":w.elapsed,"start_quote_raw":w.start.quote,"start_token_raw":w.start.token,"end_quote_raw":w.end.quote,"end_token_raw":w.end.token})).collect::<Vec<_>>()}));
            }
        }
        match_seconds += match_clock.elapsed().as_secs_f64();
        if n % 100 == 0 {
            eprintln!(
                "query candidate={}/{} matches={} seconds={:.1}",
                n + 1,
                candidates.len(),
                matches.len(),
                clock.elapsed().as_secs_f64()
            );
        }
    }
    for (hour, rev) in &m.revisions {
        ensure!(
            &source.hour_revision(*hour)? == rev,
            "source changed during query"
        );
    }
    let report = json!({"factor":factor,"duration_ms":duration,"both":both,"both_window_ms":duration,
        "catalog_seconds":catalog_seconds,"prefilter_seconds":prefilter_seconds,"seconds":clock.elapsed().as_secs_f64(),"candidates":candidates.len(),
        "matches":matches.len(),"matched_series":matches,"source_blocks_read":source.blocks_read,
        "source_bytes_read":source.compressed_read,"decoded_rows":decoded_rows,"selected_operations":selected_ops,
        "source_load_seconds":source_load_seconds,"matching_seconds":match_seconds,
        "witness_examples":witness_examples,"failures":0,"complete_for_admitted_series":true,
        "source_normalization_skipped":m.skipped_normalization,"source_invalid_amount":m.invalid_amount,
        "source_coverage_certified":false,"timestamp_policy":"reset_on_backwards_time"});
    println!("{report}");
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("extract") if args.len() == 5 => extract(
            Path::new(&args[1]),
            Path::new(&args[2]),
            hour_id(&args[3])? * HOUR,
            hour_id(&args[4])? * HOUR,
            0,
        ),
        Some("extract-guarded") if args.len() == 6 => extract(
            Path::new(&args[1]),
            Path::new(&args[2]),
            hour_id(&args[3])? * HOUR,
            hour_id(&args[4])? * HOUR,
            args[5].parse()?,
        ),
        Some("index") if args.len() == 4 => build(Path::new(&args[1]), args[2].parse()?, &args[3]),
        Some("temporal-index") if args.len() == 4 => {
            temporal::build(Path::new(&args[1]), args[2].parse()?, &args[3])
        }
        Some("temporal-pack") if args.len() == 4 => {
            temporal::packed::build(Path::new(&args[1]), &args[2], &args[3])
        }
        Some("temporal-query") if args.len() == 6 || args.len() == 8 => temporal::query(
            Path::new(&args[1]),
            &args[2],
            args[3].parse()?,
            args[4].parse()?,
            &args[5],
            if args.len() == 8 {
                Some((args[6].parse()?, args[7].parse()?))
            } else {
                None
            },
        ),
        Some("temporal-verify") if args.len() == 4 => {
            temporal::verify_query(Path::new(&args[1]), &args[2], Path::new(&args[3]))
        }
        Some("verify") if args.len() == 3 => verify_source(Path::new(&args[1]), &args[2]),
        Some("query") if args.len() == 6 => query(
            Path::new(&args[1]),
            &args[2],
            args[3].parse()?,
            args[4].parse()?,
            match args[5].as_str() {
                "both" => true,
                "rise" => false,
                _ => bail!("mode must be both or rise"),
            },
        ),
        _ => bail!(
            "usage: price_signal_audit extract SOURCE NEW_WORK SINCE_HOUR UNTIL_HOUR | extract-guarded SOURCE NEW_WORK SINCE_HOUR UNTIL_HOUR GUARD_AFTER_HOURS | index WORK MIN_QUOTE_RAW NAME | temporal-index WORK MIN_QUOTE_RAW NAME | temporal-pack WORK SOURCE_INDEX_NAME NEW_PACKED_NAME | verify WORK NAME | query WORK NAME FACTOR DURATION_MS rise|both | temporal-query WORK NAME FACTOR DURATION_MS rise|fall|both [SINCE_MS UNTIL_MS] | temporal-verify WORK NAME QUERY_RESULT_JSON"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guarded_extraction_finds_in_window_trades_stored_in_neighbor_files() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let source = tmp.path().join("source");
        fs::create_dir_all(source.join("hours"))?;
        fs::write(source.join("report.json"), r#"{"format":"THP2"}"#)?;
        File::create(source.join("addrs.bin"))?;
        let db = Connection::open(source.join("index.sqlite"))?;
        db.execute_batch(token_history::thp2::SCHEMA)?;
        let since = hour_id("2026-11-01-00")? * HOUR;
        let until = since + HOUR;
        let mint = bs58::encode([1u8; 32]).into_string();
        for (hour, points) in [
            (since / HOUR - 1, vec![(since + 1, 5)]),
            (since / HOUR, vec![(until - 2000, 1)]),
            (
                until / HOUR,
                vec![(until - 1000, 11), (until - 500, 1), (until, 11)],
            ),
        ] {
            let name = token_history::thp2::hour_name(hour * HOUR);
            let dir = source.join("hours").join(&name);
            fs::create_dir_all(&dir)?;
            let rows:Vec<_>=points.iter().enumerate().map(|(line,(time,quote))|json!({
                "mint":mint,"pool":"pump","quoteMint":ops::SOL_MINT,"decimals":0,"timestamp":time,
                "block":1,"_archiveLine":line,"breakdown":[{"action":"buy","tokenAmount":1,"quoteAmount":quote}]
            })).collect();
            let raw = token_history::packed2::encode(&rows)?;
            let packed = zstd::stream::encode_all(raw.as_slice(), 1)?;
            fs::write(dir.join("blocks.t2"), &packed)?;
            db.execute(
                "INSERT INTO hours(hour,name,rows,blocks,data_bytes,sig_bytes,receipt) VALUES(?,?,?,?,?,?,?)",
                params![hour, name, rows.len(), 1, packed.len(), 0, "{}"],
            )?;
            db.execute(
                "INSERT INTO blocks VALUES(?,?,?,?,?,?)",
                params![hour, 0, 0, packed.len(), rows.len(), 0],
            )?;
        }
        drop(db);
        let old = tmp.path().join("old");
        let guarded = tmp.path().join("guarded");
        extract(&source, &old, since, until, 0)?;
        extract(&source, &guarded, since, until, 1)?;
        let original = read_part(&old, 0)?;
        let extended = read_part(&guarded, 0)?;
        assert!(query_matches(&original, 11, 15_000, true, 1_000_000).is_none());
        assert!(query_matches(&extended, 11, 15_000, true, 1_000_000).is_some());
        assert_eq!(
            extended.len(),
            4,
            "the observation exactly at until must be excluded"
        );
        let report = manifest(&guarded)?;
        assert_eq!(report.target_ops_in_previous_hour, 1);
        assert_eq!(report.target_ops_in_next_hour, 2);
        assert_eq!(report.admitted_storage_hour_mismatches, 3);
        assert!(extract(&source, &tmp.path().join("missing"), since, until, 2).is_err());
        assert!(!tmp.path().join("missing/manifest.json").exists());
        Ok(())
    }

    fn brute_query(
        records: &[Record],
        factor: u64,
        duration: i64,
        both: bool,
        minimum: u64,
    ) -> bool {
        let mut epoch = 0;
        let mut legs = [Vec::<(i64, i64)>::new(), Vec::new()];
        for (i, &end) in records.iter().enumerate() {
            if i > 0 && end.time < records[i - 1].time {
                epoch = i;
                legs = [vec![], vec![]];
            }
            if end.quote < minimum {
                continue;
            }
            for &start in &records[epoch..i] {
                if start.quote < minimum || end.time - start.time > duration {
                    continue;
                }
                for (direction, list) in legs.iter_mut().enumerate() {
                    if qualifies(start, end, factor, direction == 0) {
                        if !both && direction == 0 {
                            return true;
                        }
                        list.push((start.time, end.time));
                    }
                }
            }
            if both
                && legs
                    .iter()
                    .all(|list| list.iter().any(|&(start, _)| start >= end.time - duration))
            {
                return true;
            }
        }
        false
    }

    #[test]
    fn boundaries_resets_and_large_quantities_match_exhaustive_pairs() -> Result<()> {
        for seed in 0..100u64 {
            let mut random = seed + 1;
            let mut records = Vec::new();
            let mut time = DAY - 20_000;
            for i in 0..80 {
                random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
                time += [0, 1000, 15_000, 30_000, HOUR, HOUR + 1][random as usize % 6];
                if i == 45 {
                    time -= 40_000;
                }
                let quote = if i % 7 == 0 {
                    i64::MAX as u64
                } else {
                    1 + random % 100_000
                };
                records.push(Record {
                    line: i,
                    time,
                    quote,
                    token: 1 + random.rotate_left(17) % (i64::MAX as u64),
                    ..Default::default()
                });
            }
            let minimum = if seed % 2 == 0 { 1 } else { 50_000 };
            let result = scan(&records, 0, i64::MAX, minimum)?;
            oracle(&records, 0, i64::MAX, minimum, &result)?;
            for factor in [2, 4, 11] {
                for duration in [15_000, 60_000, HOUR] {
                    for both in [false, true] {
                        assert_eq!(
                            query_matches(&records, factor, duration, both, minimum).is_some(),
                            brute_query(&records, factor, duration, both, minimum)
                        );
                    }
                }
            }
            for r in records {
                assert_eq!(r, Record::decode(&r.bytes()));
            }
        }
        Ok(())
    }

    #[test]
    fn a_dust_extreme_is_excluded_but_an_admitted_peak_qualifies() {
        let mut records = vec![
            Record {
                time: DAY - 1000,
                line: 0,
                quote: 1200,
                token: 1200,
                ..Default::default()
            },
            Record {
                time: DAY,
                line: 1,
                quote: 12,
                token: 1,
                ..Default::default()
            },
            Record {
                time: DAY + 1000,
                line: 2,
                quote: 1200,
                token: 1200,
                ..Default::default()
            },
        ];
        assert!(query_matches(&records, 11, 15_000, true, 1).is_some());
        assert!(query_matches(&records, 11, 15_000, true, 13).is_none());
        records[1].quote = 13;
        assert!(query_matches(&records, 11, 15_000, true, 13).is_some());
        let large = Record {
            quote: i64::MAX as u64,
            token: 1,
            ..Default::default()
        };
        assert!(!qualifies(large, large, 2, true));
        assert!(!qualifies(large, large, 11, false));
    }
}
