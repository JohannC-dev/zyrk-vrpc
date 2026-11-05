//! Bounded, offline source audit. Outputs are experimental, not finalized trades.
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{BufRead, BufReader, Read, Write},
    path::Path,
    time::Instant,
};

const LINE_LIMIT: u64 = 8 * 1024 * 1024;
const CHUNK_LIMIT: usize = 4 * 1024 * 1024;
// Keep unknown fields and all economic fields. These omissions must be reviewed
// before this experimental representation becomes a simulation input.
use token_history::pumpapi::OMIT;

fn text<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or("<missing>")
}
fn increment(m: &mut BTreeMap<String, u64>, k: String) {
    *m.entry(k).or_default() += 1;
}

// Test the decimal literal itself, without an f64 round trip or rounding.
fn on_grid(s: &str, decimals: u64) -> bool {
    let (mantissa, exponent) = s.split_once(['e', 'E']).unwrap_or((s, "0"));
    let Ok(exponent) = exponent.parse::<i64>() else {
        return false;
    };
    let fractional = mantissa
        .split_once('.')
        .map_or(0, |(_, tail)| tail.len() as i64);
    let scale = fractional - exponent - decimals as i64;
    if scale <= 0 {
        return true;
    }
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    if digits.bytes().all(|c| c == b'0') {
        return true;
    }
    scale <= digits.len() as i64 && digits.bytes().rev().take(scale as usize).all(|c| c == b'0')
}

struct Chunks {
    file: File,
    db: Connection,
    full: Vec<u8>,
    compact: Vec<u8>,
    mints: BTreeSet<Vec<u8>>,
    offset: u64,
    full_bytes: u64,
    id: u64,
    index_rows: u64,
}
impl Chunks {
    fn new(dir: &Path) -> Result<Self> {
        fs::create_dir(dir).context("output directory must be new")?;
        let db = Connection::open(dir.join("index.sqlite"))?;
        db.execute_batch("PRAGMA journal_mode=DELETE; CREATE TABLE chunks(id INTEGER PRIMARY KEY, offset INTEGER NOT NULL, length INTEGER NOT NULL); CREATE TABLE tokens(mint BLOB NOT NULL, chunk INTEGER NOT NULL, PRIMARY KEY(mint,chunk)) WITHOUT ROWID;")?;
        Ok(Self {
            file: File::create(dir.join("events.zst"))?,
            db,
            full: Vec::new(),
            compact: Vec::new(),
            mints: BTreeSet::new(),
            offset: 0,
            full_bytes: 0,
            id: 0,
            index_rows: 0,
        })
    }
    fn push(&mut self, raw: &[u8], v: &Value, ordinal: u64) -> Result<()> {
        self.full.extend_from_slice(raw);
        if !raw.ends_with(b"\n") {
            self.full.push(b'\n');
        }
        let mut compact = v.clone();
        let object = compact.as_object_mut().context("event object")?;
        for key in OMIT {
            object.remove(*key);
        }
        // Archive line number is provenance, never an execution index.
        ensure!(
            !object.contains_key("_archiveLine"),
            "reserved provenance key"
        );
        object.insert("_archiveLine".into(), ordinal.into());
        serde_json::to_writer(&mut self.compact, &compact)?;
        self.compact.push(b'\n');
        if let Some(mint) = v["mint"].as_str() {
            let bytes = bs58::decode(mint).into_vec()?;
            ensure!(bytes.len() == 32, "invalid mint");
            self.mints.insert(bytes);
        }
        if self.full.len() >= CHUNK_LIMIT {
            self.flush()?;
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        if self.full.is_empty() {
            return Ok(());
        }
        self.full_bytes += zstd::stream::encode_all(self.full.as_slice(), 3)?.len() as u64;
        let compressed = zstd::stream::encode_all(self.compact.as_slice(), 3)?;
        ensure!(
            self.offset + compressed.len() as u64 <= 2 * 1024 * 1024 * 1024,
            "audit output exceeds 2 GiB"
        );
        self.file.write_all(&compressed)?;
        let tx = self.db.transaction()?;
        tx.execute(
            "INSERT INTO chunks VALUES(?1,?2,?3)",
            params![self.id, self.offset, compressed.len() as u64],
        )?;
        for mint in &self.mints {
            tx.execute("INSERT INTO tokens VALUES(?1,?2)", params![mint, self.id])?;
        }
        tx.commit()?;
        self.index_rows += self.mints.len() as u64;
        self.offset += compressed.len() as u64;
        self.id += 1;
        self.full.clear();
        self.compact.clear();
        self.mints.clear();
        Ok(())
    }
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    ensure!(
        (3..=4).contains(&args.len()),
        "usage: pumpapi-audit INPUT.jsonl[.zst] NEW_OUTPUT_DIR [SQD.jsonl]"
    );
    let started = Instant::now();
    let input = Path::new(&args[1]);
    let dir = Path::new(&args[2]);
    let mut reference = BTreeMap::new();
    if let Some(sqd) = args.get(3) {
        for line in BufReader::new(File::open(sqd)?).lines() {
            let block: Value = serde_json::from_str(&line?)?;
            let slot = block["header"]["number"].as_u64().context("SQD slot")?;
            for tx in block["transactions"]
                .as_array()
                .context("SQD transactions")?
            {
                if let Some(sig) = tx["signatures"][0].as_str() {
                    reference.insert(
                        (slot, sig.to_owned()),
                        tx["transactionIndex"].as_u64().context("SQD tx index")?,
                    );
                }
            }
        }
    }
    let file = File::open(input)?;
    let input_bytes = file.metadata()?.len();
    let reader: Box<dyn Read> = if input.extension().is_some_and(|x| x == "zst") {
        let mut decoder = zstd::stream::read::Decoder::new(file)?;
        decoder.window_log_max(27)?;
        Box::new(decoder)
    } else {
        Box::new(file)
    };
    let mut reader = BufReader::new(reader);
    let mut chunks = Chunks::new(dir)?;
    let mut lines = 0u64;
    let mut selected = 0u64;
    let mut trades = 0u64;
    let mut raw_bytes = 0u64;
    let mut selected_bytes = 0u64;
    let mut counts = BTreeMap::new();
    let mut fields = BTreeMap::new();
    let mut off_grid = BTreeMap::new();
    let mut examples = BTreeMap::<String, Value>::new();
    let mut first_ts = u64::MAX;
    let mut last_ts = 0;
    let mut first_slot = u64::MAX;
    let mut last_slot = 0;
    let mut previous_slot = 0;
    let mut regressions = 0u64;
    let mut multi = 0u64;
    let mut matched = 0u64;
    let mut inversions = 0u64;
    let mut pool_inversions = 0u64;
    let mut previous_pool_reference = BTreeMap::new();
    let mut previous_reference = None;
    let mut buffer = Vec::new();
    loop {
        buffer.clear();
        let n = reader
            .by_ref()
            .take(LINE_LIMIT + 1)
            .read_until(b'\n', &mut buffer)?;
        if n == 0 {
            break;
        }
        ensure!(n as u64 <= LINE_LIMIT, "line exceeds 8 MiB");
        lines += 1;
        raw_bytes += n as u64;
        ensure!(
            raw_bytes <= 16 * 1024 * 1024 * 1024,
            "audit input exceeds 16 GiB decompressed"
        );
        let v: Value = serde_json::from_slice(&buffer)
            .with_context(|| format!("invalid JSON at line {lines}"))?;
        let pool = text(&v, "pool");
        if pool != "pump" && pool != "pump-amm" {
            continue;
        }
        selected += 1;
        selected_bytes += n as u64;
        let action = text(&v, "action");
        increment(&mut counts, format!("{pool}/{action}"));
        let slot = v["block"].as_u64().context("missing slot")?;
        let ts = v["timestamp"].as_u64().context("missing timestamp")?;
        first_ts = first_ts.min(ts);
        last_ts = last_ts.max(ts);
        first_slot = first_slot.min(slot);
        last_slot = last_slot.max(slot);
        if slot < previous_slot {
            regressions += 1;
        }
        previous_slot = slot;
        if let Some(&index) = reference.get(&(slot, text(&v, "signature").to_owned())) {
            matched += 1;
            if let Some((prev_slot, prev_index)) = previous_reference {
                if prev_slot == slot && index < prev_index {
                    inversions += 1;
                }
            }
            previous_reference = Some((slot, index));
            let pool_id = text(&v, "poolId").to_owned();
            if let Some((prev_slot, prev_index)) =
                previous_pool_reference.insert(pool_id, (slot, index))
            {
                if prev_slot == slot && index < prev_index {
                    pool_inversions += 1;
                }
            }
        }
        if v["breakdown"].as_array().is_some_and(|x| x.len() > 1) {
            multi += 1;
            examples
                .entry("multiple_breakdown".into())
                .or_insert_with(|| v.clone());
        }
        if action == "buy" || action == "sell" {
            trades += 1;
            for (key, value) in v.as_object().context("object")? {
                if !value.is_null() {
                    increment(&mut fields, format!("{pool}/{key}"));
                }
            }
            if let Some(decimals) = v["decimals"].as_u64().filter(|d| *d <= 18) {
                for key in [
                    "tokenAmount",
                    "tokensInPool",
                    "vTokensInBondingCurve",
                    "virtualTokensInPool",
                ] {
                    if let Some(number) = v.get(key).and_then(Value::as_number) {
                        if !on_grid(&number.to_string(), decimals) {
                            increment(&mut off_grid, format!("{pool}/{key}"));
                            examples
                                .entry(format!("off_grid/{key}"))
                                .or_insert_with(|| v.clone());
                        }
                    }
                }
            }
        }
        chunks.push(&buffer, &v, lines)?;
    }
    chunks.flush()?;
    chunks.file.sync_all()?;
    let index_bytes = fs::metadata(dir.join("index.sqlite"))?.len();
    let report = json!({"input":args[1], "complete_input":true, "input_bytes":input_bytes,
        "lines":lines,"selected_events":selected,"trade_records":trades,
        "decompressed_bytes":raw_bytes,"selected_json_bytes":selected_bytes,
        "selected_full_zstd_bytes":chunks.full_bytes,"compact_zstd_bytes":chunks.offset,
        "index_bytes":index_bytes,"indexed_compact_bytes":chunks.offset+index_bytes,
        "chunks":chunks.id,"token_chunk_index_rows":chunks.index_rows,
        "timestamp_min":first_ts,"timestamp_max":last_ts,"slot_min":first_slot,"slot_max":last_slot,
        "slot_regressions":regressions,"multiple_breakdown_records":multi,
        "sqd_matched_records":matched,"sqd_adjacent_tx_order_inversions":inversions,
        "sqd_same_pool_tx_order_inversions":pool_inversions,
        "actions":counts,"trade_field_presence":fields,"base_decimal_off_grid":off_grid,
        "seconds":started.elapsed().as_secs_f64(),"omitted_fields":OMIT,
        "limitations":["provider archive order is not chain order", "provider numbers retained as decimal literals; correctness unproven", "full filtered compression measured in memory only", "compact output omits wallet balance context", "no chain completeness or finality certification", "no simulation implemented"]});
    fs::write(
        dir.join("examples.json"),
        serde_json::to_vec_pretty(&examples)?,
    )?;
    fs::write(dir.join("report.json"), serde_json::to_vec_pretty(&report)?)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn checks_decimal_grid_without_float_rounding() {
        assert!(on_grid("3803484.967626", 6));
        assert!(!on_grid("3803484.96762601", 6));
        assert!(on_grid("5.45e-6", 9));
        assert!(!on_grid("5.45e-6", 6));
        assert!(on_grid("18446744073709.551615", 6));
        assert!(on_grid("0.000000000000", 6));
    }
    #[test]
    fn chunks_preserve_numbers_and_index_each_mint_once() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path().join("audit");
        let mut chunks = Chunks::new(&dir)?;
        let raw = br#"{"mint":"So11111111111111111111111111111111111111112","tokenAmount":18446744073709.551615,"name":"omit"}"#;
        let value = serde_json::from_slice(raw)?;
        chunks.push(raw, &value, 1)?;
        chunks.push(raw, &value, 2)?;
        chunks.flush()?;
        let decoded = zstd::stream::decode_all(File::open(dir.join("events.zst"))?)?;
        let content = String::from_utf8(decoded)?;
        assert!(content.contains("18446744073709.551615"));
        assert!(!content.contains("omit"));
        assert_eq!(content.lines().count(), 2);
        assert_eq!(chunks.index_rows, 1);
        Ok(())
    }
}
