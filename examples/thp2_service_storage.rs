//! Offline synthetic measurement of THP2 plus read-only API storage.
//! cargo build --release --bin history2 --example thp2_service_storage
//! target/release/examples/thp2_service_storage NEW_DIR OPS SEED [BOT_EVERY]
//! BOT_EVERY=k gives every k-th operation to one bot wallet trading every mint
//! and adds `wallet_trades` measurements (size, migration, page latency).
//! THP2_BLOCK_ROWS overrides the 512-row blocks (production default: 2048).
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
    let bot_every: u64 = args.get(3).map_or(Ok(0), |v| v.parse())?;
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
            "breakdown":[{"action":if buy{"buy"}else{"sell"},"trader":if bot_every > 0 && i % bot_every == 0 {address("bot",0)} else {address("wallet",random.rotate_left(23)%wallets)},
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
        std::env::var("THP2_BLOCK_ROWS").unwrap_or_else(|_| "512".into()),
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
    let wallet_trades = if bot_every > 0 {
        measure_wallet_trades(&thp2, &binary, &p)?
    } else {
        Value::Null
    };
    println!(
        "{}",
        json!({"wallet_trades":wallet_trades,"seed":seed,"ops":n,"mints":mints,"wallets":wallets,"thp2_bytes_with_signatures":with_sigs,
        "thp2_bytes_without_signatures":bytes,"thp2_bytes_per_op":bytes as f64/n as f64,"api_additional_bytes":0,
        "query_passes":5,"operation_count_checked":n,"api_response_sha256":responses[0],"files_unchanged":true})
    );
    Ok(())
}

/// Table size, migration time and bot wallet pages, table versus block scan.
fn measure_wallet_trades(thp2: &Path, binary: &Path, window: &query::Params) -> Result<Value> {
    use std::time::Instant;
    let index = thp2.join("index.sqlite");
    let rows: i64 = rusqlite::Connection::open(&index)?.query_row(
        "SELECT count(*) FROM wallet_trades",
        [],
        |r| r.get(0),
    )?;
    let with_table = fs::metadata(&index)?.len();
    let copy = thp2.with_extension("no-table.sqlite");
    fs::copy(&index, &copy)?;
    let db = rusqlite::Connection::open(&copy)?;
    db.execute_batch("DROP TABLE wallet_trades_wallets; VACUUM;")?;
    let without_wallets = fs::metadata(&copy)?.len();
    db.execute_batch("DROP TABLE wallet_trades; DROP TABLE wallet_trades_hours; VACUUM;")?;
    drop(db);
    let without = fs::metadata(&copy)?.len();
    fs::remove_file(&copy)?;
    let bot = address("bot", 0);
    let mut pages = serde_json::Map::new();
    pages.insert("per_block".into(), measure_blocks(thp2, &bot)?);
    for limit in [200, 1000] {
        let mut p = window.clone();
        p.insert("limit".into(), limit.to_string());
        for path in ["table", "block_scan"] {
            let mut times = Vec::new();
            let mut outcome = Value::Null;
            let mut p = p.clone();
            // first page then the page after it, best of 5
            for page in 0..2 {
                let mut best = f64::MAX;
                let mut v = Value::Null;
                for _ in 0..5 {
                    let mut store = Store::snapshot(thp2)?;
                    let t = Instant::now();
                    let r = query::wallet_operations(&mut store, &bot, &p);
                    best = best.min(t.elapsed().as_secs_f64() * 1000.0);
                    v = match r {
                        Ok(v) => {
                            json!({"items":v["items"].as_array().unwrap().len(),"next":v["nextCursor"],"blocks":store.blocks_read})
                        }
                        Err(e) => json!({"error":e.to_string(),"blocks":store.blocks_read}),
                    };
                }
                times.push(best);
                outcome = v.clone();
                match v["next"].as_str() {
                    Some(c) if page == 0 => p.insert("cursor".into(), c.into()),
                    _ => break,
                };
            }
            outcome.as_object_mut().unwrap().remove("next");
            pages.insert(
                format!("limit_{limit}_{path}"),
                json!({"ms_first_then_next":times,"last":outcome}),
            );
            if path == "table" {
                // Force the block scan: the hour is no longer marked as indexed.
                rusqlite::Connection::open(&index)?
                    .execute("DELETE FROM wallet_trades_hours", [])?;
            }
        }
        // Restore through the real migration command and time it.
        rusqlite::Connection::open(&index)?.execute_batch("DELETE FROM wallet_trades;")?;
        let t = Instant::now();
        let ok = Command::new(binary)
            .args(["index-wallet-trades".into(), thp2.display().to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()?
            .success();
        ensure!(ok, "index-wallet-trades failed");
        pages.insert(
            format!("migration_seconds_run_{limit}"),
            t.elapsed().as_secs_f64().into(),
        );
    }
    let bot_trades: i64 = rusqlite::Connection::open(&index)?.query_row(
        "SELECT count(*) FROM wallet_trades WHERE wallet=(SELECT id FROM keys WHERE addr=?1)",
        [token_history::history::address_key(&bot)],
        |r| r.get(0),
    )?;
    Ok(
        json!({"rows":rows,"bot_trades":bot_trades,"index_bytes_with_table":with_table,"index_bytes_without_table":without,
        "table_bytes":with_table-without,"table_bytes_per_trade":(with_table-without) as f64/rows as f64,"hour_wallets_bytes":with_table-without_wallets,"hour_wallets_bytes_per_trade":(with_table-without_wallets) as f64/rows as f64,"pages":pages}),
    )
}

/// ms per block of the bot: full `block()` versus `block_rows()` on the bot rows
/// of that block, best of 5; also checks both give the same rows.
fn measure_blocks(thp2: &Path, bot: &str) -> Result<Value> {
    use std::{collections::BTreeMap, time::Instant};
    let store = Store::snapshot(thp2)?;
    let mut groups: BTreeMap<(i64, u32), Vec<u32>> = BTreeMap::new();
    {
        let mut st = store.db.prepare(
            "SELECT hour,blk,pos FROM wallet_trades WHERE wallet=(SELECT id FROM keys WHERE addr=?1)",
        )?;
        let mut q = st.query([token_history::history::address_key(bot)])?;
        while let Some(r) = q.next()? {
            groups
                .entry((r.get(0)?, r.get(1)?))
                .or_default()
                .push(r.get(2)?);
        }
    }
    drop(store);
    let (mut full_ms, mut rows_ms, mut one_ms) = (f64::MAX, f64::MAX, f64::MAX);
    for _ in 0..5 {
        let mut s = Store::snapshot(thp2)?;
        let t = Instant::now();
        for (hour, blk) in groups.keys() {
            std::hint::black_box(s.block(*hour, *blk)?);
        }
        full_ms = full_ms.min(t.elapsed().as_secs_f64() * 1000.0);
        let mut s = Store::snapshot(thp2)?;
        let t = Instant::now();
        for ((hour, blk), positions) in &groups {
            std::hint::black_box(s.block_rows(*hour, *blk, positions)?);
        }
        rows_ms = rows_ms.min(t.elapsed().as_secs_f64() * 1000.0);
        let mut s = Store::snapshot(thp2)?;
        let t = Instant::now();
        for ((hour, blk), positions) in &groups {
            std::hint::black_box(s.block_rows(*hour, *blk, &positions[..1])?);
        }
        one_ms = one_ms.min(t.elapsed().as_secs_f64() * 1000.0);
    }
    let mut s = Store::snapshot(thp2)?;
    let mut checked = 0;
    for ((hour, blk), positions) in &groups {
        let part = s.block_rows(*hour, *blk, positions)?;
        let full = s.block(*hour, *blk)?.1;
        ensure!(
            part.iter()
                .zip(positions)
                .all(|(r, p)| *r == full[*p as usize]),
            "block_rows differs from block"
        );
        checked += part.len();
    }
    let n = groups.len() as f64;
    Ok(json!({"blocks":groups.len(),"rows_checked":checked,
        "ms_per_block_full":full_ms/n,"ms_per_block_bot_rows":rows_ms/n,"ms_per_block_one_row":one_ms/n,
        "bot_rows_per_block":checked as f64/n}))
}
