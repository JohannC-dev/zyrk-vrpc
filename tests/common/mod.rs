use anyhow::Result;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
};
use token_history::{
    history::{self, Curves},
    packed2,
    thp2::SCHEMA,
};
pub const MINT: &str = "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E";
pub const WALLET: &str = "Ffhmu4ax9KhXoRqLEh4D754XwbpbGtuzCrwZssegrtHe";
pub const QUOTE: &str = "So11111111111111111111111111111111111111112";
pub const HOUR: i64 = 500_000;
pub const START: i64 = HOUR * 3_600_000;
pub fn row(line: u64, buy: bool) -> Value {
    json!({"mint":MINT,"pool":"pump-amm","poolId":MINT,"quoteMint":QUOTE,"decimals":6,
        "signature":bs58::encode([7u8;64]).into_string(),"block":400000000,"timestamp":START+line as i64*1000,
        "_archiveLine":line,"action":if buy{"buy"}else{"sell"},"price":"0.000123000",
        "breakdown":[{"action":if buy{"buy"}else{"sell"},"trader":WALLET,"tokenAmount":1000.5,"quoteAmount":1.25}]})
}
/// A store of one hour (one row per block, without `wallets.t2`: wallet reads
/// scan every block until `with_wallet_files`).
#[allow(dead_code)]
pub fn fixture(rows: &[Value]) -> Result<tempfile::TempDir> {
    store(rows, false)
}

/// [`fixture`] with each row in the hour of its `timestamp` (several hours).
#[allow(dead_code)]
pub fn fixture_hours(rows: &[Value]) -> Result<tempfile::TempDir> {
    store(rows, true)
}

/// [`fixture`] with each row in the hour file given with it (a row can sit
/// in the file of an hour next to its `timestamp`'s).
#[allow(dead_code)]
pub fn fixture_placed(rows: &[(i64, Value)]) -> Result<tempfile::TempDir> {
    let values: Vec<Value> = rows.iter().map(|r| r.1.clone()).collect();
    let mut by_hour: BTreeMap<i64, Vec<&Value>> = BTreeMap::new();
    for ((hour, _), row) in rows.iter().zip(&values) {
        by_hour.entry(*hour).or_default().push(row);
    }
    write_store(&values, by_hour)
}

fn store(rows: &[Value], by_time: bool) -> Result<tempfile::TempDir> {
    // Rows grouped by hour (one hour directory each), in order; without
    // rows, one empty hour.
    let mut by_hour: BTreeMap<i64, Vec<&Value>> = BTreeMap::from([(HOUR, Vec::new())]);
    for row in rows {
        let hour = match row["timestamp"].as_i64() {
            Some(t) if by_time => t.div_euclid(3_600_000),
            _ => HOUR,
        };
        by_hour.entry(hour).or_default().push(row);
    }
    if by_time {
        by_hour.retain(|h, r| *h == HOUR && rows.is_empty() || !r.is_empty());
    }
    write_store(rows, by_hour)
}

fn write_store(rows: &[Value], by_hour: BTreeMap<i64, Vec<&Value>>) -> Result<tempfile::TempDir> {
    let dir = tempfile::tempdir()?;
    fs::create_dir_all(dir.path().join("hours"))?;
    fs::create_dir_all(dir.path().join("live/sealed"))?;
    fs::write(dir.path().join("report.json"), r#"{"format":"THP2"}"#)?;
    fs::write(
        dir.path().join("live/last_rx"),
        token_history::serve::query::now_ms().to_string(),
    )?;
    let db = Connection::open(dir.path().join("index.sqlite"))?;
    db.execute_batch(SCHEMA)?;
    db.execute_batch("CREATE TABLE gaps(from_ms INTEGER,to_ms INTEGER,reason TEXT)")?;
    let mut addresses: BTreeSet<String> = BTreeSet::new();
    for row in rows {
        addresses.insert(row["mint"].as_str().unwrap().into());
        if let Some(ops) = row["breakdown"].as_array() {
            for op in ops {
                if let Some(w) = op["trader"].as_str() {
                    addresses.insert(w.into());
                }
            }
        }
    }
    let mut addrs = Vec::new();
    let mut ids = BTreeMap::new();
    for (i, a) in addresses.iter().enumerate() {
        let bytes = history::address_key(a);
        assert_eq!(bytes.len(), 32);
        addrs.extend_from_slice(&bytes);
        ids.insert(a.clone(), i as u32);
        db.execute("INSERT INTO keys VALUES(?1,?2)", params![bytes, i as u32])?;
    }
    fs::write(dir.path().join("addrs.bin"), addrs)?;
    for (hour, rows) in by_hour {
        let name = token_history::thp2::hour_name(hour * 3_600_000);
        let hdir = dir.path().join("hours").join(&name);
        fs::create_dir_all(&hdir)?;
        let mut blocks = Vec::new();
        let mut sigs = Vec::new();
        let mut tokens: BTreeMap<String, (Vec<u8>, Curves)> = BTreeMap::new();
        for (i, row) in rows.iter().enumerate() {
            let (reduced, sig) = history::reduce((*row).clone())?;
            let compressed = zstd::stream::encode_all(packed2::encode(&[reduced])?.as_slice(), 3)?;
            db.execute(
                "INSERT INTO blocks VALUES(?1,?2,?3,?4,1,?2)",
                params![hour, i as u32, blocks.len(), compressed.len()],
            )?;
            blocks.extend(compressed);
            sigs.extend(sig);
            let entry = tokens
                .entry(row["mint"].as_str().unwrap().into())
                .or_default();
            for x in [hour.rem_euclid(24) as u128, i as u128, 0, 1] {
                packed2::uint(&mut entry.0, x);
            }
            entry.1.add_row(row);
        }
        db.execute(
            "INSERT INTO hours(hour,name,rows,blocks,data_bytes,sig_bytes,receipt) VALUES(?1,?2,?3,?3,?4,?5,'fixture')",
            params![hour, name, rows.len(), blocks.len(), sigs.len()],
        )?;
        for (mint, (b, c)) in tokens {
            db.execute(
                token_history::thp2::TOKEN_DAYS_INSERT,
                params![
                    ids[&mint],
                    hour.div_euclid(24),
                    hour.rem_euclid(24),
                    b,
                    c.encode()?
                ],
            )?;
        }
        fs::write(hdir.join("blocks.t2"), blocks)?;
        fs::write(hdir.join("sigs.bin"), sigs)?;
    }
    Ok(dir)
}
#[allow(dead_code)]
pub fn params() -> token_history::serve::query::Params {
    token_history::serve::http::parse_query(&format!(
        "since_ms={START}&until_ms={}&limit=2",
        START + 3_600_000
    ))
}

/// Builds `wallets.t2` for every stored hour, as `history2 build-wallet-files`.
#[allow(dead_code)]
pub fn with_wallet_files(dir: &std::path::Path) -> Result<()> {
    let s = token_history::thp2::Store::open(dir)?;
    for &h in s.hours.keys() {
        token_history::wallet_file::build_from_blocks(&s, h, 1)?;
    }
    Ok(())
}
