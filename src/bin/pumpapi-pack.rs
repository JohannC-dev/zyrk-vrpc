//! Repack an audit without dropping fields. Provider order/finality stay unverified.
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, params};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::Instant,
};
use token_history::packed;
const ROWS: usize = 16384;
const INPUT_FRAME: usize = 24 * 1024 * 1024;
const FRAME_LIMIT: u64 = 128 * 1024 * 1024;

struct Writer {
    output: PathBuf,
    file: File,
    db: Connection,
    offset: u64,
    frames: u64,
    rows: u64,
    input_binary_bytes: u64,
    index_rows: u64,
    level: i32,
}
impl Writer {
    fn new(dir: &Path, level: i32) -> Result<Self> {
        fs::create_dir(dir).context("output directory must be new")?;
        let db = Connection::open(dir.join("index.sqlite"))?;
        db.execute_batch("PRAGMA journal_mode=DELETE; CREATE TABLE frames(id INTEGER PRIMARY KEY, offset INTEGER NOT NULL, length INTEGER NOT NULL, rows INTEGER NOT NULL); CREATE TABLE tokens(mint BLOB NOT NULL, frame INTEGER NOT NULL, PRIMARY KEY(mint,frame)) WITHOUT ROWID;")?;
        Ok(Self {
            output: dir.into(),
            file: File::create(dir.join("events.thp.zst"))?,
            db,
            offset: 0,
            frames: 0,
            rows: 0,
            input_binary_bytes: 0,
            index_rows: 0,
            level,
        })
    }
    fn flush(&mut self, rows: &mut Vec<Value>) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        rows.sort_by(|a, b| {
            a["mint"]
                .as_str()
                .cmp(&b["mint"].as_str())
                .then_with(|| a["_archiveLine"].as_u64().cmp(&b["_archiveLine"].as_u64()))
        });
        let encoded = packed::encode(rows)?;
        let compressed = zstd::stream::encode_all(encoded.as_slice(), self.level)?;
        ensure!(
            self.offset + compressed.len() as u64 <= 2 * 1024 * 1024 * 1024,
            "output exceeds 2 GiB"
        );
        // Verify the actual compressed frame, not just the encoder's buffer.
        let decoded = packed::decode(&zstd::stream::decode_all(compressed.as_slice())?)?;
        ensure!(&decoded == rows, "roundtrip changed a value");
        self.file.write_all(&compressed)?;
        let mut mints = BTreeSet::new();
        for row in rows.iter() {
            if let Some(mint) = row["mint"].as_str() {
                let bytes = bs58::decode(mint).into_vec()?;
                ensure!(bytes.len() == 32, "invalid mint");
                mints.insert(bytes);
            }
        }
        let tx = self.db.transaction()?;
        tx.execute(
            "INSERT INTO frames VALUES(?1,?2,?3,?4)",
            params![
                self.frames,
                self.offset,
                compressed.len() as u64,
                rows.len() as u64
            ],
        )?;
        for mint in &mints {
            tx.execute(
                "INSERT INTO tokens VALUES(?1,?2)",
                params![mint, self.frames],
            )?;
        }
        tx.commit()?;
        self.rows += rows.len() as u64;
        self.index_rows += mints.len() as u64;
        self.input_binary_bytes += encoded.len() as u64;
        self.offset += compressed.len() as u64;
        self.frames += 1;
        rows.clear();
        Ok(())
    }
    fn finish(mut self, source: &Path, source_report: &Value, started: Instant) -> Result<()> {
        self.file.flush()?;
        self.file.sync_all()?;
        self.db.close().map_err(|(_, e)| e)?;
        let index_bytes = fs::metadata(self.output.join("index.sqlite"))?.len();
        ensure!(
            source_report["selected_events"].as_u64() == Some(self.rows),
            "row count differs from source audit"
        );
        let report = json!({"format":"THP1","source":source,"rows":self.rows,"frames":self.frames,
            "zstd_level":self.level,"max_rows_per_frame":ROWS,"max_json_bytes_per_frame":INPUT_FRAME,
            "packed_before_zstd_bytes":self.input_binary_bytes,"compressed_bytes":self.offset,"index_bytes":index_bytes,
            "total_bytes":self.offset+index_bytes,"token_frame_index_rows":self.index_rows,
            "source_indexed_bytes":source_report["indexed_compact_bytes"],"source_timestamp_min":source_report["timestamp_min"],"source_timestamp_max":source_report["timestamp_max"],
            "verified_roundtrip_rows":self.rows,"elapsed_seconds_including_verification":started.elapsed().as_secs_f64(),
            "peak_rss_linux":fs::read_to_string("/proc/self/status").ok().and_then(|s|s.lines().find(|s|s.starts_with("VmHWM:")).map(str::to_owned)),
            "all_input_fields_preserved":source_report.get("projection").is_none(),"all_projected_fields_preserved":true,"source_omitted_fields":source_report["omitted_fields"],
            "source_audit":source_report,
            "limitations":["same unverified provider data as source audit", "no new chain order, finality or reserve certification", "local repack, not a resumable history importer"]});
        let report_bytes = serde_json::to_vec_pretty(&report)?;
        let mut marker = File::create(self.output.join("report.json.tmp"))?;
        marker.write_all(&report_bytes)?;
        marker.sync_all()?;
        fs::rename(
            self.output.join("report.json.tmp"),
            self.output.join("report.json"),
        )?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        Ok(())
    }
}
fn pack(source: &Path, out: &Path, level: i32) -> Result<()> {
    ensure!(
        (-7..=22).contains(&level),
        "zstd level outside supported range"
    );
    ensure!(
        source.join("report.json").exists(),
        "source audit incomplete"
    );
    let started = Instant::now();
    let mut decoder = zstd::stream::read::Decoder::new(File::open(source.join("events.zst"))?)?;
    decoder.window_log_max(27)?;
    let mut reader = BufReader::new(decoder);
    let mut writer = Writer::new(out, level)?;
    let mut rows = Vec::new();
    let mut frame_bytes = 0usize;
    let mut total_bytes = 0u64;
    let mut line = Vec::new();
    loop {
        line.clear();
        let n = reader
            .by_ref()
            .take(8 * 1024 * 1024 + 1)
            .read_until(b'\n', &mut line)?;
        if n == 0 {
            break;
        }
        ensure!(n <= 8 * 1024 * 1024, "line exceeds 8 MiB");
        total_bytes += n as u64;
        ensure!(
            total_bytes <= 16 * 1024 * 1024 * 1024,
            "input exceeds 16 GiB"
        );
        let row: Value = serde_json::from_slice(&line)?;
        ensure!(
            row.is_object() && row["_archiveLine"].as_u64().is_some(),
            "expected audit record with archive provenance"
        );
        frame_bytes += n;
        rows.push(row);
        if rows.len() >= ROWS || frame_bytes >= INPUT_FRAME {
            writer.flush(&mut rows)?;
            frame_bytes = 0;
        }
    }
    writer.flush(&mut rows)?;
    let source_report: Value = serde_json::from_slice(&fs::read(source.join("report.json"))?)?;
    writer.finish(source, &source_report, started)
}

fn archive(source: &Path, out: &Path) -> Result<()> {
    let started = Instant::now();
    let input_bytes = fs::metadata(source)?.len();
    let mut decoder = zstd::stream::read::Decoder::new(File::open(source)?)?;
    decoder.window_log_max(27)?;
    let mut reader = BufReader::new(decoder);
    let mut writer = Writer::new(out, 9)?;
    let mut rows = Vec::new();
    let mut line = Vec::new();
    let mut frame_bytes = 0;
    let mut lines = 0u64;
    let mut selected = 0u64;
    let mut decompressed = 0u64;
    let mut first = u64::MAX;
    let mut last = 0;
    let mut slot_min = u64::MAX;
    let mut slot_max = 0;
    let mut actions = std::collections::BTreeMap::<String, u64>::new();
    loop {
        line.clear();
        let n = reader
            .by_ref()
            .take(8 * 1024 * 1024 + 1)
            .read_until(b'\n', &mut line)?;
        if n == 0 {
            break;
        }
        ensure!(n <= 8 * 1024 * 1024, "line exceeds 8 MiB");
        decompressed += n as u64;
        ensure!(
            decompressed <= 16 * 1024 * 1024 * 1024,
            "input exceeds 16 GiB"
        );
        lines += 1;
        let mut row: Value = serde_json::from_slice(&line)
            .with_context(|| format!("invalid source JSON at line {lines}"))?;
        if !matches!(row["pool"].as_str(), Some("pump" | "pump-amm")) {
            continue;
        }
        first = first.min(row["timestamp"].as_u64().context("timestamp")?);
        last = last.max(row["timestamp"].as_u64().context("timestamp")?);
        let slot = row["block"].as_u64().context("slot")?;
        slot_min = slot_min.min(slot);
        slot_max = slot_max.max(slot);
        *actions
            .entry(format!(
                "{}/{}",
                row["pool"].as_str().unwrap(),
                row["action"].as_str().context("action")?
            ))
            .or_default() += 1;
        let object = row.as_object_mut().context("event object")?;
        ensure!(
            !object.contains_key("_archiveLine"),
            "reserved provenance key"
        );
        for key in token_history::pumpapi::OMIT {
            object.remove(*key);
        }
        object.insert("_archiveLine".into(), lines.into());
        selected += 1;
        frame_bytes += n;
        rows.push(row);
        if rows.len() >= ROWS || frame_bytes >= INPUT_FRAME {
            writer.flush(&mut rows)?;
            frame_bytes = 0;
        }
    }
    writer.flush(&mut rows)?;
    let report = json!({"complete_input":true,"input_bytes":input_bytes,"lines":lines,"selected_events":selected,
        "decompressed_bytes":decompressed,"timestamp_min":(selected>0).then_some(first),"timestamp_max":(selected>0).then_some(last),
        "slot_min":(selected>0).then_some(slot_min),"slot_max":(selected>0).then_some(slot_max),"actions":actions,
        "omitted_fields":token_history::pumpapi::OMIT,"projection":"pumpapi-economic-v1"});
    writer.finish(source, &report, started)
}
fn query(dir: &Path, mint: &str) -> Result<()> {
    ensure!(
        dir.join("report.json").exists(),
        "incomplete packed archive"
    );
    let key = bs58::decode(mint).into_vec()?;
    ensure!(key.len() == 32, "invalid mint");
    let db =
        Connection::open_with_flags(dir.join("index.sqlite"), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let mut statement=db.prepare("SELECT offset,length,rows FROM frames JOIN tokens ON tokens.frame=frames.id WHERE mint=?1 ORDER BY frames.id")?;
    let frames = statement.query_map([key], |row| {
        Ok((
            row.get::<_, u64>(0)?,
            row.get::<_, u64>(1)?,
            row.get::<_, usize>(2)?,
        ))
    })?;
    let mut file = File::open(dir.join("events.thp.zst"))?;
    let stdout = std::io::stdout();
    let mut output = std::io::BufWriter::new(stdout.lock());
    for frame in frames {
        let (offset, length, expected_rows) = frame?;
        ensure!(length <= FRAME_LIMIT, "frame length limit");
        file.seek(SeekFrom::Start(offset))?;
        let mut compressed = vec![0; length as usize];
        file.read_exact(&mut compressed)?;
        let mut decoder = zstd::stream::read::Decoder::new(compressed.as_slice())?;
        decoder.window_log_max(27)?;
        let mut bytes = Vec::new();
        decoder.take(FRAME_LIMIT + 1).read_to_end(&mut bytes)?;
        ensure!(bytes.len() as u64 <= FRAME_LIMIT, "frame decode limit");
        let rows = packed::decode(&bytes)?;
        ensure!(rows.len() == expected_rows, "frame row count mismatch");
        for row in rows {
            if row["mint"].as_str() == Some(mint) {
                serde_json::to_writer(&mut output, &row)?;
                output.write_all(b"\n")?;
            }
        }
    }
    output.flush()?;
    Ok(())
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("archive") if args.len() == 4 => archive(Path::new(&args[2]), Path::new(&args[3])),
        Some("pack") if (4..=5).contains(&args.len()) => pack(
            Path::new(&args[2]),
            Path::new(&args[3]),
            args.get(4).map(|s| s.parse()).transpose()?.unwrap_or(9),
        ),
        Some("query") if args.len() == 4 => query(Path::new(&args[2]), &args[3]),
        _ => anyhow::bail!(
            "usage: pumpapi-pack pack AUDIT_DIR NEW_OUTPUT_DIR [ZSTD_LEVEL] | archive INPUT.jsonl.zst NEW_OUTPUT_DIR | query PACKED_DIR MINT"
        ),
    }
}
