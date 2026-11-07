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
pub fn fixture(rows: &[Value]) -> Result<tempfile::TempDir> {
    let dir = tempfile::tempdir()?;
    let hdir = dir.path().join("hours/2027-01-15-08");
    fs::create_dir_all(&hdir)?;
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
    let mut blocks = Vec::new();
    let mut sigs = Vec::new();
    let mut tokens: BTreeMap<String, (Vec<u8>, Curves)> = BTreeMap::new();
    let mut wallets: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    for (i, row) in rows.iter().enumerate() {
        let (reduced, sig) = history::reduce(row.clone())?;
        let compressed = zstd::stream::encode_all(packed2::encode(&[reduced])?.as_slice(), 3)?;
        db.execute(
            "INSERT INTO blocks VALUES(?1,?2,?3,?4,1,?2)",
            params![HOUR, i as u32, blocks.len(), compressed.len()],
        )?;
        blocks.extend(compressed);
        sigs.extend(sig);
        let entry = tokens
            .entry(row["mint"].as_str().unwrap().into())
            .or_default();
        for x in [HOUR.rem_euclid(24) as u128, i as u128, 0, 1] {
            packed2::uint(&mut entry.0, x);
        }
        entry.1.add_row(row);
        let mut roles = Vec::new();
        history::wallet_roles(row, &mut roles, &mut Default::default());
        for (w, r) in roles {
            if ids.contains_key(&w) {
                let p = wallets.entry(w).or_default();
                packed2::uint(p, HOUR.rem_euclid(24) as u128);
                packed2::uint(p, i as u128);
                p.push(r);
            }
        }
    }
    db.execute(
        "INSERT INTO hours VALUES(?1,'2027-01-15-08',?2,?2,?3,?4,'fixture')",
        params![HOUR, rows.len(), blocks.len(), sigs.len()],
    )?;
    for (mint, (b, c)) in tokens {
        db.execute(
            "INSERT INTO token_days VALUES(?1,?2,?3,?4)",
            params![ids[&mint], HOUR / 24, b, c.encode()?],
        )?;
    }
    for (wallet, p) in wallets {
        db.execute(
            "INSERT INTO wallet_days VALUES(?1,?2,?3)",
            params![ids[&wallet], HOUR / 24, p],
        )?;
    }
    fs::write(hdir.join("blocks.t2"), blocks)?;
    fs::write(hdir.join("sigs.bin"), sigs)?;
    Ok(dir)
}
#[allow(dead_code)]
pub fn params() -> token_history::serve::query::Params {
    token_history::serve::http::parse_query(&format!(
        "since_ms={START}&until_ms={}&limit=2",
        START + 3_600_000
    ))
}
