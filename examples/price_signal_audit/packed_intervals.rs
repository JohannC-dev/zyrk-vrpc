//! Lossless, bounded chunks of the same temporal proofs, grouped by factor/series/epoch.
use super::*;

const WIDTH: usize = 57;
const CHUNK_RECORDS: usize = 8192;

fn append(bytes: &mut Vec<u8>, direction: u8, leg: &Leg) -> Result<()> {
    ensure!(
        direction < 2 && leg.start_ref.len() == 20 && leg.end_ref.len() == 20,
        "invalid interval"
    );
    bytes.push(direction);
    bytes.extend_from_slice(&leg.start_ms.to_le_bytes());
    bytes.extend_from_slice(&leg.end_ms.to_le_bytes());
    bytes.extend_from_slice(&leg.start_ref);
    bytes.extend_from_slice(&leg.end_ref);
    Ok(())
}

fn decode(bytes: &[u8]) -> Result<(u8, Leg)> {
    ensure!(
        bytes.len() == WIDTH && bytes[0] < 2,
        "invalid encoded interval"
    );
    let leg = Leg {
        start_ms: i64::from_le_bytes(bytes[1..9].try_into()?),
        end_ms: i64::from_le_bytes(bytes[9..17].try_into()?),
        start_ref: bytes[17..37].to_vec(),
        end_ref: bytes[37..57].to_vec(),
    };
    ensure!(
        leg.end_ms >= leg.start_ms && leg.end_ms - leg.start_ms <= HOUR,
        "invalid interval duration"
    );
    Ok((bytes[0], leg))
}

fn flush(
    tx: &rusqlite::Transaction<'_>,
    key: (u64, u32, u32),
    chunk: u32,
    raw: &mut Vec<u8>,
) -> Result<u64> {
    if raw.is_empty() {
        return Ok(0);
    }
    let (mut min_start, mut max_start, mut min_end, mut max_end, mut min_elapsed) =
        (i64::MAX, i64::MIN, i64::MAX, i64::MIN, i64::MAX);
    for bytes in raw.chunks_exact(WIDTH) {
        let (_, leg) = decode(bytes)?;
        min_start = min_start.min(leg.start_ms);
        max_start = max_start.max(leg.start_ms);
        min_end = min_end.min(leg.end_ms);
        max_end = max_end.max(leg.end_ms);
        min_elapsed = min_elapsed.min(leg.end_ms - leg.start_ms);
    }
    let compressed = zstd::bulk::compress(raw, 3)?;
    ensure!(
        zstd::bulk::decompress(&compressed, CHUNK_RECORDS * WIDTH)? == *raw,
        "compressed interval roundtrip mismatch"
    );
    tx.prepare_cached("INSERT INTO chunks VALUES(?,?,?,?,?,?,?,?,?,?,?)")?
        .execute(params![
            key.0,
            key.1,
            key.2,
            chunk,
            min_start,
            max_start,
            min_end,
            max_end,
            min_elapsed,
            raw.len() / WIDTH,
            compressed
        ])?;
    let bytes = compressed.len() as u64;
    raw.clear();
    Ok(bytes)
}

pub(crate) fn build(work: &Path, source_name: &str, name: &str) -> Result<()> {
    let clock = Instant::now();
    let source = open_index(work, source_name)?;
    ensure!(
        meta(&source, "format")? == "price-movement-intervals-v1",
        "packing requires a row index"
    );
    check_revisions(&source)?;
    let path = work.join(format!("{name}.sqlite"));
    ensure!(!path.exists(), "output already exists");
    let mut db = Connection::open(&path)?;
    db.execute_batch("PRAGMA cache_size=-16384; PRAGMA temp_store=FILE; PRAGMA max_page_count=262144;
        CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE series(id INTEGER PRIMARY KEY,definition TEXT NOT NULL);
        CREATE TABLE chunks(factor INTEGER,series INTEGER,epoch INTEGER,chunk INTEGER,min_start INTEGER,max_start INTEGER,min_end INTEGER,max_end INTEGER,min_elapsed INTEGER,records INTEGER,data BLOB,
            PRIMARY KEY(factor,series,epoch,chunk)) WITHOUT ROWID;")?;
    db.execute("INSERT INTO meta VALUES('complete','false')", [])?;
    let tx = db.transaction()?;
    for row in source
        .prepare("SELECT key,value FROM meta WHERE key!='complete'")?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
    {
        let (key, value) = row?;
        tx.execute(
            "INSERT INTO meta VALUES(?,?)",
            params![
                key,
                if key == "format" {
                    "price-movement-intervals-packed-v1".to_owned()
                } else {
                    value
                }
            ],
        )?;
    }
    for row in source
        .prepare("SELECT id,definition FROM series ORDER BY id")?
        .query_map([], |r| Ok((r.get::<_, u32>(0)?, r.get::<_, String>(1)?)))?
    {
        let (id, definition) = row?;
        tx.execute("INSERT INTO series VALUES(?,?)", params![id, definition])?;
    }
    let mut statement=source.prepare("SELECT factor,series,epoch,direction,start_ms,end_ms,start_ref,end_ref FROM movements ORDER BY factor,series,epoch,end_ms,direction")?;
    let mut rows = statement.query([])?;
    let mut current = None;
    let mut chunk = 0;
    let mut raw = Vec::with_capacity(CHUNK_RECORDS * WIDTH);
    let (mut count, mut chunks, mut compressed_bytes) = (0u64, 0u64, 0u64);
    while let Some(row) = rows.next()? {
        let key: (u64, u32, u32) = (row.get(0)?, row.get(1)?, row.get(2)?);
        if let Some(old) = current {
            if key != old || raw.len() == CHUNK_RECORDS * WIDTH {
                compressed_bytes += flush(&tx, old, chunk, &mut raw)?;
                chunks += 1;
                chunk += 1;
            }
        }
        if current != Some(key) {
            current = Some(key);
            chunk = 0;
        }
        append(
            &mut raw,
            row.get(3)?,
            &Leg {
                start_ms: row.get(4)?,
                end_ms: row.get(5)?,
                start_ref: row.get(6)?,
                end_ref: row.get(7)?,
            },
        )?;
        count += 1;
    }
    if let Some(key) = current {
        compressed_bytes += flush(&tx, key, chunk, &mut raw)?;
        chunks += 1;
    }
    tx.execute("UPDATE meta SET value='true' WHERE key='complete'", [])?;
    tx.commit()?;
    let integrity: String = db.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    ensure!(integrity == "ok", "packed index integrity failure");
    check_revisions(&source)?;
    let report = json!({"stage":"pack_intervals","intervals":count,"chunks":chunks,"raw_bytes":count*WIDTH as u64,
        "compressed_payload_bytes":compressed_bytes,"index_bytes":fs::metadata(path)?.len(),"seconds":clock.elapsed().as_secs_f64(),
        "every_chunk_roundtrip_checked":true,"integrity":integrity});
    serde_json::to_writer_pretty(
        File::create(work.join(format!("{name}-build.json")))?,
        &report,
    )?;
    println!("{report}");
    Ok(())
}

pub(super) fn visit(
    db: &Connection,
    factor: u64,
    duration: i64,
    since: i64,
    until: i64,
    emit: &mut impl FnMut(u32, u32, u8, Leg) -> Result<()>,
) -> Result<serde_json::Value> {
    let mut statement=db.prepare("SELECT series,epoch,records,data FROM chunks WHERE factor=?1 AND max_start>=?2 AND min_end<?3 AND min_elapsed<=?4 ORDER BY series,epoch,chunk")?;
    let mut rows = statement.query(params![factor, since, until, duration])?;
    let (mut chunks, mut compressed_bytes, mut decoded) = (0u64, 0u64, 0u64);
    while let Some(row) = rows.next()? {
        let id: u32 = row.get(0)?;
        let epoch: u32 = row.get(1)?;
        let records: usize = row.get(2)?;
        ensure!(records <= CHUNK_RECORDS, "interval chunk exceeds budget");
        let compressed: Vec<u8> = row.get(3)?;
        let raw = zstd::bulk::decompress(&compressed, CHUNK_RECORDS * WIDTH)?;
        ensure!(
            raw.len() == records * WIDTH,
            "interval chunk count mismatch"
        );
        chunks += 1;
        compressed_bytes += compressed.len() as u64;
        decoded += records as u64;
        for bytes in raw.chunks_exact(WIDTH) {
            let (direction, leg) = decode(bytes)?;
            if leg.start_ms >= since && leg.end_ms < until && leg.end_ms - leg.start_ms <= duration
            {
                emit(id, epoch, direction, leg)?;
            }
        }
    }
    Ok(
        json!({"representation":"compressed_intervals","chunks_read":chunks,"compressed_bytes":compressed_bytes,"decoded_intervals":decoded}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_roundtrip_and_truncated_records() -> Result<()> {
        let leg = Leg {
            start_ms: DAY - 1,
            end_ms: DAY + 1,
            start_ref: vec![1; 20],
            end_ref: vec![255; 20],
        };
        let mut bytes = vec![];
        append(&mut bytes, 1, &leg)?;
        let (direction, decoded) = decode(&bytes)?;
        assert_eq!(direction, 1);
        assert_eq!(decoded.start_ms, leg.start_ms);
        assert_eq!(decoded.end_ms, leg.end_ms);
        assert_eq!(decoded.start_ref, leg.start_ref);
        assert_eq!(decoded.end_ref, leg.end_ref);
        assert!(decode(&bytes[..WIDTH - 1]).is_err());
        bytes[0] = 2;
        assert!(decode(&bytes).is_err());
        Ok(())
    }
}
