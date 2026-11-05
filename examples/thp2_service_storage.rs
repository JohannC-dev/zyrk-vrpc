//! Offline synthetic measurement of THP2 plus read-only API storage.
//! cargo build --release --bin history2 --example thp2_service_storage
//! target/release/examples/thp2_service_storage NEW_DIR OPS SEED
use anyhow::{Result, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256, Sha512};
use std::{
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
use token_history::{
    history::dec_text,
    packed,
    serve::{http::parse_query, query},
    thp2::Store,
};
const START: i64 = 1_790_000_040_000;
fn address(kind: &str, i: u64) -> String {
    bs58::encode(Sha256::digest(format!("{kind}/{i}"))).into_string()
}
fn number(n: u64, scale: u32) -> Value {
    serde_json::from_str(&dec_text(n as i128, scale)).unwrap()
}
fn files(dir: &Path) -> Result<Vec<(PathBuf, u64, String)>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            out.extend(files(&path)?);
        } else {
            let b = fs::read(&path)?;
            out.push((path, b.len() as u64, format!("{:x}", Sha256::digest(&b))));
        }
    }
    out.sort();
    Ok(out)
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let root = PathBuf::from(&args[0]);
    let n: u64 = args[1].parse()?;
    let seed: u64 = args[2].parse()?;
    ensure!(
        n > 0 && n <= 200_000 && !root.exists(),
        "use a new directory and 1..=200000 operations"
    );
    let source = root.join("source");
    let hour = source.join("hours/2026-09-21-14");
    fs::create_dir_all(&hour)?;
    let db = rusqlite::Connection::open(hour.join("index.sqlite"))?;
    db.execute_batch(
        "CREATE TABLE frames(id INTEGER PRIMARY KEY,offset INTEGER,length INTEGER,rows INTEGER)",
    )?;
    let mut file = File::create(hour.join("events.thp.zst"))?;
    let mut rows = Vec::new();
    let mut offset = 0;
    let mut frame = 0;
    let mints = (n / 300).max(1);
    let wallets = (n / 25).max(1);
    for i in 0..n {
        let entropy = Sha256::digest(format!("{seed}/{i}"));
        let random = u64::from_le_bytes(entropy[..8].try_into()?);
        let mi = if i % 5 == 0 { 0 } else { random % mints };
        let buy = random % 3 != 0;
        rows.push(json!({"mint":address("mint",mi),"pool":"pump-amm","poolId":address("pool",mi),"quoteMint":token_history::serve::ops::SOL_MINT,
            "signature":bs58::encode(Sha512::digest(format!("signature/{seed}/{i}"))).into_string(),
            "timestamp":START+(i/89*400+i%89*4) as i64,"block":400_000_000+i/89,"_archiveLine":i,"decimals":6,
            "price":number(1+random%10_000_000,12),"action":if buy{"buy"}else{"sell"},
            "breakdown":[{"action":if buy{"buy"}else{"sell"},"trader":address("wallet",random.rotate_left(23)%wallets),
                "tokenAmount":number(1000+random%9_000_000_000_000,6),"quoteAmount":number(1_000_000+random.rotate_left(17)%5_000_000_000,9)}]}));
        if rows.len() == 2000 || i + 1 == n {
            let raw = packed::encode(&rows)?;
            let compressed = zstd::stream::encode_all(raw.as_slice(), 3)?;
            file.write_all(&compressed)?;
            db.execute(
                "INSERT INTO frames VALUES(?1,?2,?3,?4)",
                rusqlite::params![frame, offset, compressed.len(), rows.len()],
            )?;
            frame += 1;
            offset += compressed.len();
            rows.clear();
        }
    }
    fs::write(
        hour.join("receipt.json"),
        r#"{"source":"deterministic synthetic storage sample"}"#,
    )?;
    fs::write(hour.join("report.json"), json!({"rows":n}).to_string())?;
    drop(file);
    drop(db);
    let binary = std::env::current_exe()?
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("history2");
    let thp2 = root.join("thp2");
    let run = |args: Vec<String>| -> Result<()> {
        let result = Command::new(&binary)
            .args(args)
            .stdout(Stdio::null())
            .status()?;
        ensure!(result.success(), "history2 failed");
        Ok(())
    };
    run(vec![
        "build".into(),
        source.display().to_string(),
        thp2.display().to_string(),
        "--workers".into(),
        "1".into(),
        "--block-rows".into(),
        "512".into(),
    ])?;
    run(vec![
        "verify".into(),
        thp2.display().to_string(),
        source.display().to_string(),
    ])?;
    let with_sigs: u64 = files(&thp2)?.iter().map(|v| v.1).sum();
    run(vec![
        "drop-sigs".into(),
        thp2.display().to_string(),
        "--now-ms".into(),
        (START + 4 * 3_600_000).to_string(),
    ])?;
    let before = files(&thp2)?;
    let bytes: u64 = before.iter().map(|v| v.1).sum();
    let p = parse_query(&format!(
        "since_ms={}&until_ms={}&limit=1000",
        START / 3_600_000 * 3_600_000,
        (START / 3_600_000 + 1) * 3_600_000
    ));
    let mut responses = Vec::new();
    for _ in 0..5 {
        let mut store = Store::snapshot(&thp2)?;
        let response = query::token_operations(&mut store, &address("mint", 0), &p)?;
        ensure!(
            !response["items"].as_array().unwrap().is_empty()
                && response["coverage"]["complete"] == true,
            "empty or incomplete token result"
        );
        ensure!(
            response["items"][0]["signature"].is_null(),
            "expired signature"
        );
        let volume = query::volume_search(
            &store,
            &parse_query(&format!(
                "since={}&until={}&limit=1000",
                START / 3_600_000 * 3600,
                (START / 3_600_000 + 1) * 3600
            )),
        )?;
        let operations: u64 = volume["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["buys"].as_u64().unwrap() + v["sells"].as_u64().unwrap())
            .sum();
        ensure!(operations == n, "volume operation count mismatch");
        query::wallet_buys(&mut store, &address("wallet", 0), &p)?;
        query::token_totals(&mut store, &address("mint", 0), &Default::default())?;
        responses.push(format!("{:x}", Sha256::digest(response.to_string())));
    }
    ensure!(
        responses.windows(2).all(|p| p[0] == p[1]),
        "non-repeatable responses"
    );
    ensure!(files(&thp2)? == before, "API changed stored bytes");
    println!(
        "{}",
        json!({"seed":seed,"ops":n,"mints":mints,"wallets":wallets,"thp2_bytes_with_signatures":with_sigs,
        "thp2_bytes_without_signatures":bytes,"thp2_bytes_per_op":bytes as f64/n as f64,"api_additional_bytes":0,
        "query_passes":5,"operation_count_checked":n,"api_response_sha256":responses[0],"files_unchanged":true})
    );
    Ok(())
}
