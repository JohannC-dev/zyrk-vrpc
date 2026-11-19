//! Synthetic THP2 stores with several hours, multi-row blocks clustered by
//! mint (as `history2` seals them), signatures, `wallets.t2`, gaps and live
//! journals; and the comparison of `query::page` with `read_hour`.
#![allow(dead_code)]
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, HourBatch, ReadError, ReadRequest, Scope, SideFilter};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::Write,
    path::Path,
};
use token_history::{
    history::{self, Curves},
    packed2,
    serve::{
        http::parse_query,
        open::OpenHours,
        ops::SOL_MINT,
        query::{self, ApiError, Params},
    },
    thp2::{SCHEMA, Store, hour_name},
    wallet_file,
};

pub const H: i64 = 3_600_000;

pub fn address(kind: &str, i: u64) -> String {
    bs58::encode(Sha256::digest(format!("{kind}/{i}"))).into_string()
}
pub fn signature(i: u64) -> String {
    let a = Sha256::digest(format!("sig-a/{i}"));
    let b = Sha256::digest(format!("sig-b/{i}"));
    bs58::encode([a.as_slice(), b.as_slice()].concat()).into_string()
}

/// A trade row as the provider sends it (`_archiveLine`, one or more operations).
pub fn trade(mint: &str, ts: i64, line: u64, ops: &[(&str, &str, &str, &str)]) -> Value {
    let first = ops.first().map_or("buy", |o| o.0);
    json!({"mint":mint,"pool":"pump-amm","poolId":address("pool", line % 3),"quoteMint":SOL_MINT,"decimals":6,
        "signature":signature(line + ts as u64),"block":400_000_000 + line,"timestamp":ts,"_archiveLine":line,
        "txSigner":ops.first().map_or("", |o| o.1),"action":first,"price":"0.000123000",
        "priceSol":serde_json::from_str::<Value>("0.0000001234").unwrap(),"priceUsd":"0.0000183",
        "quotePriceUsd":serde_json::from_str::<Value>("150.5").unwrap(),
        "breakdown":ops.iter().map(|(action, trader, token, quote)| json!({"action":action,"trader":trader,
            "tokenAmount":serde_json::from_str::<Value>(token).unwrap(),"quoteAmount":serde_json::from_str::<Value>(quote).unwrap()})).collect::<Vec<_>>()})
}

pub struct Built {
    pub dir: tempfile::TempDir,
}

/// Seals `hours` (storage hour → rows) into a new store. `block_rows` rows per
/// block after clustering by mint; `width` signature bytes kept per row.
pub fn build(hours: &BTreeMap<i64, Vec<Value>>, block_rows: usize, width: usize) -> Result<Built> {
    build_in(tempfile::tempdir()?, hours, block_rows, width)
}

/// A directory under `target/` (the build's file system): unlike a tmpfs
/// `TMPDIR`, it evicts from the page cache and reads ahead.
pub fn on_disk() -> Result<tempfile::TempDir> {
    Ok(tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?)
}

/// [`build`] in a directory on disk ([`on_disk`]), not `/tmp`: tmpfs refuses
/// `preadv2(RWF_NOWAIT)`, so a reader never finds there what the page cache
/// holds (the per-day wallet indexes are read only from it).
pub fn build_on_disk(
    hours: &BTreeMap<i64, Vec<Value>>,
    block_rows: usize,
    width: usize,
) -> Result<Built> {
    build_in(on_disk()?, hours, block_rows, width)
}

/// [`build`] in `dir`.
pub fn build_in(
    dir: tempfile::TempDir,
    hours: &BTreeMap<i64, Vec<Value>>,
    block_rows: usize,
    width: usize,
) -> Result<Built> {
    let root = dir.path();
    fs::create_dir_all(root.join("live/sealed"))?;
    fs::write(root.join("report.json"), r#"{"format":"THP2"}"#)?;
    let db = Connection::open(root.join("index.sqlite"))?;
    db.execute_batch(SCHEMA)?;
    db.execute_batch("CREATE TABLE gaps(from_ms INTEGER,to_ms INTEGER,reason TEXT)")?;
    // Mints and traders go through the global dictionary; other addresses stay in frames.
    let mut addresses: BTreeSet<String> = BTreeSet::new();
    for row in hours.values().flatten() {
        if let Some(m) = row["mint"].as_str() {
            addresses.insert(m.into());
        }
        for op in row["breakdown"].as_array().into_iter().flatten() {
            if let Some(w) = op["trader"].as_str() {
                addresses.insert(w.into());
            }
        }
        if let Some(s) = row["txSigner"].as_str() {
            addresses.insert(s.into());
        }
    }
    let mut flat = Vec::new();
    let mut ids: BTreeMap<String, u32> = BTreeMap::new();
    let mut by_key: BTreeMap<[u8; 32], u32> = BTreeMap::new();
    for a in &addresses {
        let bytes = history::address_key(a);
        if bytes.len() != 32 {
            continue;
        }
        let id = ids.len() as u32;
        flat.extend_from_slice(&bytes);
        ids.insert(a.clone(), id);
        by_key.insert(bytes.try_into().unwrap(), id);
        db.execute(
            "INSERT INTO keys VALUES(?1,?2)",
            params![history::address_key(a), id],
        )?;
    }
    fs::write(root.join("addrs.bin"), flat)?;
    let mut tokens: BTreeMap<(String, i64, i64), (Vec<u8>, Curves)> = BTreeMap::new();
    for (&hour, rows) in hours {
        let name = hour_name(hour * H);
        let hdir = root.join("hours").join(&name);
        fs::create_dir_all(&hdir)?;
        let (day, hod) = (hour.div_euclid(24), hour.rem_euclid(24) as u128);
        let mut order: Vec<usize> = (0..rows.len()).collect();
        order.sort_by_key(|&i| rows[i]["mint"].as_str().unwrap_or("").to_owned());
        let mut blocks = Vec::new();
        let mut sigs = Vec::new();
        let mut row_start = 0u32;
        for (blk, chunk) in order.chunks(block_rows).enumerate() {
            let mut reduced = Vec::new();
            for &i in chunk {
                let (r, sig) = history::reduce(rows[i].clone())?;
                reduced.push(r);
                sigs.extend_from_slice(&sig[..width]);
            }
            let raw = packed2::encode_with(&reduced, &mut |k| by_key.get(k).copied())?;
            let compressed = zstd::stream::encode_all(raw.as_slice(), 3)?;
            db.execute(
                "INSERT INTO blocks VALUES(?1,?2,?3,?4,?5,?6)",
                params![
                    hour,
                    blk as u32,
                    blocks.len(),
                    compressed.len(),
                    chunk.len(),
                    row_start
                ],
            )?;
            blocks.extend(compressed);
            for &i in chunk {
                let row = &rows[i];
                let mint = history::mint_key(row).to_owned();
                if !mint.is_empty() {
                    let e = tokens.entry((mint, day, hour.rem_euclid(24))).or_default();
                    for x in [hod, blk as u128, 0, 1] {
                        packed2::uint(&mut e.0, x);
                    }
                    e.1.add_row(row);
                }
            }
            row_start += chunk.len() as u32;
        }
        let nblocks = order.chunks(block_rows).count();
        db.execute(
            "INSERT INTO hours(hour,name,rows,blocks,data_bytes,sig_bytes,receipt) VALUES(?1,?2,?3,?4,?5,?6,'fixture')",
            params![hour, name, rows.len(), nblocks, blocks.len(), sigs.len()],
        )?;
        fs::write(hdir.join("blocks.t2"), blocks)?;
        if width > 0 {
            fs::write(hdir.join("sigs.bin"), sigs)?;
        }
    }
    let layout = token_history::thp2::TokenLayout::of(&db)?;
    for ((mint, day, hod), (b, c)) in tokens {
        token_history::thp2::put_token_row(&db, layout, (ids[&mint], day, hod), &b, &c.encode()?)?;
    }
    // As `history2` seals them, then `build-wallet-files` would.
    let store = Store::open(root)?;
    for &hour in hours.keys() {
        wallet_file::build_from_blocks(&store, hour, 1)?;
    }
    Ok(Built { dir })
}

pub fn gap(dir: &Path, from: i64, to: i64) -> Result<()> {
    Connection::open(dir.join("index.sqlite"))?.execute(
        "INSERT INTO gaps VALUES(?1,?2,'collector down')",
        params![from, to],
    )?;
    Ok(())
}

/// Journal row of an open hour: `_liveLine` instead of `_archiveLine`.
pub fn live(mut row: Value, line: u64) -> Value {
    let o = row.as_object_mut().unwrap();
    o.remove("_archiveLine");
    o.insert("_liveLine".into(), line.into());
    let ts = o.get("timestamp").and_then(Value::as_i64).unwrap_or(0);
    o.insert("_receivedMs".into(), (ts + 250).into());
    row
}
pub fn append(dir: &Path, hour: i64, rows: &[Value]) -> Result<()> {
    let text: String = rows.iter().map(|r| format!("{r}\n")).collect();
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join(format!("live/{}.jsonl.zst", hour_name(hour * H))))?
        .write_all(&zstd::stream::encode_all(text.as_bytes(), 0)?)?;
    Ok(())
}
pub fn set_rx(dir: &Path, rx: i64) -> Result<()> {
    fs::write(dir.join("live/last_rx"), rx.to_string())?;
    Ok(())
}

/// Copies the tree `from` into `to` (an existing directory).
pub fn copy_tree(from: &Path, to: &Path) -> Result<()> {
    for e in fs::read_dir(from)? {
        let e = e?;
        let t = to.join(e.file_name());
        if e.file_type()?.is_dir() {
            fs::create_dir_all(&t)?;
            copy_tree(&e.path(), &t)?;
        } else {
            fs::copy(e.path(), t)?;
        }
    }
    Ok(())
}

/// `history2` storage hour directory of `hour`.
pub fn hour_dir(dir: &Path, hour: i64) -> std::path::PathBuf {
    dir.join("hours").join(hour_name(hour * H))
}

/// `remove-hours` of `hour`, then a new seal of it from the same hour of
/// store `src` (same ids), in the writers' real order: rows removed with
/// the invalidation of the day's wallet index (the epoch bumped in that
/// commit when it could not be removed), invalidation again, files; then
/// files, invalidation, rows (epoch bumped with them if needed). With
/// `receipt`, the new `hours` row gets it (another revision); without
/// `invalidate`, the day's index is left alone (a writer that forgot it:
/// only the revision check of the readers then protects them).
pub fn reseal_from(
    dir: &Path,
    src: &Path,
    hour: i64,
    invalidate: bool,
    receipt: Option<&str>,
) -> Result<()> {
    use token_history::wallet_day_index::{Invalidation, invalidate as wallet_days_remove};
    let wallet_days_invalidate = |d: &Path, h: i64| {
        if invalidate {
            wallet_days_remove(d, h)
        } else {
            Invalidation::Removed
        }
    };
    let (day, hod) = (hour.div_euclid(24), hour.rem_euclid(24));
    let db = Connection::open(dir.join("index.sqlite"))?;
    db.busy_timeout(std::time::Duration::from_secs(60))?;
    let t = db.unchecked_transaction()?;
    t.execute("DELETE FROM blocks WHERE hour=?1", [hour])?;
    t.execute("DELETE FROM hours WHERE hour=?1", [hour])?;
    wallet_days_invalidate(dir, hour).commit_with(&t)?;
    t.commit()?;
    token_history::thp2::delete_token_rows(&db, "day=?1 AND hod=?2", [day, hod], usize::MAX)?;
    let _ = wallet_days_invalidate(dir, hour);
    std::fs::remove_dir_all(hour_dir(dir, hour))?;
    // The seal: files first (new inodes), in place before the rows.
    let to = hour_dir(dir, hour);
    std::fs::create_dir_all(&to)?;
    for e in std::fs::read_dir(hour_dir(src, hour))? {
        let e = e?;
        std::fs::copy(e.path(), to.join(e.file_name()))?;
    }
    let s = Connection::open(src.join("index.sqlite"))?;
    let tokens: Vec<(u32, Vec<u8>, Vec<u8>)> = s
        .prepare(&format!(
            "SELECT mint,blocks,curves FROM {} WHERE day=?1 AND hod=?2",
            token_history::thp2::TokenLayout::of(&s)?.rows()
        ))?
        .query_map([day, hod], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<_, _>>()?;
    let layout = token_history::thp2::TokenLayout::of(&db)?;
    for (mint, b, c) in tokens {
        token_history::thp2::put_token_row(&db, layout, (mint, day, hod), &b, &c)?;
    }
    let days = wallet_days_invalidate(dir, hour);
    let row: (String, i64, i64, i64, i64, String) = s.query_row(
        "SELECT name,rows,blocks,data_bytes,sig_bytes,receipt FROM hours WHERE hour=?1",
        [hour],
        |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        },
    )?;
    let blocks: Vec<(i64, i64, i64, i64, i64)> = s
        .prepare("SELECT id,offset,length,rows,row_start FROM blocks WHERE hour=?1")?
        .query_map([hour], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?
        .collect::<Result<_, _>>()?;
    let t = db.unchecked_transaction()?;
    days.commit_with(&t)?;
    t.execute(
        token_history::thp2::HOURS_INSERT,
        params![
            hour,
            row.0,
            row.1,
            row.2,
            row.3,
            row.4,
            receipt.unwrap_or(&row.5),
            // Row stats and content hash unknown for a re-sealed copy:
            // NULL, as an old writer.
            None::<i64>,
            None::<i64>,
            None::<i64>,
            None::<Vec<u8>>
        ],
    )?;
    for b in blocks {
        t.execute(
            "INSERT INTO blocks VALUES(?1,?2,?3,?4,?5,?6)",
            params![hour, b.0, b.1, b.2, b.3, b.4],
        )?;
    }
    t.commit()?;
    Ok(())
}

// ---- Comparison -------------------------------------------------------------

/// One operation, as both paths can express it.
#[derive(Debug, PartialEq)]
pub struct Trade {
    pub ord: String,
    pub mint: String,
    pub pool: String,
    pub protocol: String,
    pub trader: Option<String>,
    pub side: String,
    pub token_raw: String,
    pub token_decimals: u64,
    pub quote_mint: String,
    pub quote_raw: String,
    pub quote_decimals: u64,
    pub ts: i64,
    pub received: Option<i64>,
    pub slot: i64,
    /// f64 bits of amounts and prices (`None` = absent).
    pub token_amount: u64,
    pub quote_amount: u64,
    pub price: Option<u64>,
    pub price_sol: Option<u64>,
    pub price_usd: Option<u64>,
    pub quote_price_usd: Option<u64>,
    pub usd_value: Option<u64>,
    pub signature: Option<String>,
}

fn bits(text: Option<&str>) -> Option<u64> {
    text.map(|t| t.parse::<f64>().unwrap().to_bits())
}
fn nan_bits(v: f64) -> Option<u64> {
    (!v.is_nan()).then_some(v.to_bits())
}

pub fn from_item(i: &Value, signatures: bool) -> Trade {
    let price = |k: &str| bits(i["prices"][k]["value"].as_str());
    Trade {
        ord: i["order"]["ord"].as_str().unwrap().into(),
        mint: i["mint"].as_str().unwrap().into(),
        pool: i["pool"].as_str().unwrap().into(),
        protocol: i["protocol"].as_str().unwrap().into(),
        trader: i["trader"].as_str().map(Into::into),
        side: i["side"].as_str().unwrap().into(),
        token_raw: i["token"]["raw"].as_str().unwrap().into(),
        token_decimals: i["token"]["decimals"].as_u64().unwrap(),
        quote_mint: i["quote"]["mint"].as_str().unwrap().into(),
        quote_raw: i["quote"]["raw"].as_str().unwrap().into(),
        quote_decimals: i["quote"]["decimals"].as_u64().unwrap(),
        ts: i["time"]["ms"].as_i64().unwrap(),
        received: i["time"]["receivedMs"].as_i64(),
        slot: i["order"]["slot"].as_i64().unwrap(),
        token_amount: bits(i["token"]["amount"].as_str()).unwrap(),
        quote_amount: bits(i["quote"]["amount"].as_str()).unwrap(),
        price: price("price"),
        price_sol: price("priceSol"),
        price_usd: price("priceUsd"),
        quote_price_usd: price("quotePriceUsd"),
        usd_value: bits(i["usdValue"]["amount"].as_str()),
        signature: if signatures {
            i["signature"].as_str().map(Into::into)
        } else {
            None
        },
    }
}

pub fn from_batch(b: &HourBatch) -> Vec<Trade> {
    let a = |i: u32| b.addresses[i as usize].clone();
    (0..b.len)
        .map(|k| Trade {
            ord: format!("{}:{}:{}", b.hour, b.line[k], b.op[k]),
            mint: a(b.mint[k]),
            pool: a(b.pool[k] as u32),
            protocol: if b.protocol[k] == 0 {
                "pumpfun"
            } else {
                "pumpswap"
            }
            .into(),
            trader: (b.trader[k] >= 0).then(|| a(b.trader[k] as u32)),
            side: if b.side[k] == 0 { "buy" } else { "sell" }.into(),
            token_raw: b.token_raw[k].to_string(),
            token_decimals: b.token_decimals[k].into(),
            quote_mint: a(b.quote_mint[k]),
            quote_raw: b.quote_raw[k].to_string(),
            quote_decimals: b.quote_decimals[k].into(),
            ts: b.time_ms[k] as i64,
            received: (!b.received_ms[k].is_nan()).then_some(b.received_ms[k] as i64),
            slot: b.slot[k] as i64,
            token_amount: b.token_amount[k].to_bits(),
            quote_amount: b.quote_amount[k].to_bits(),
            price: nan_bits(b.price[k]),
            price_sol: nan_bits(b.price_sol[k]),
            price_usd: nan_bits(b.price_usd[k]),
            quote_price_usd: nan_bits(b.quote_price_usd[k]),
            usd_value: nan_bits(b.usd_value[k]),
            signature: b.signatures.as_ref().and_then(|s| s[k].clone()),
        })
        .collect()
}

#[derive(Debug, PartialEq)]
pub enum Outcome {
    Trades { trades: Vec<Trade>, skipped: u64 },
    Error(String),
}

/// Every page of `query::page` for the scope, through its cursors.
#[allow(clippy::too_many_arguments)]
pub fn paged(
    dir: &Path,
    open: Option<&OpenHours>,
    scope: &Scope,
    side: SideFilter,
    since: i64,
    until: i64,
    allow_partial: bool,
    limit: usize,
    signatures: bool,
) -> Outcome {
    let mut p: Params = parse_query(&format!(
        "since_ms={since}&until_ms={until}&limit={limit}{}",
        if allow_partial {
            "&allow_partial=true"
        } else {
            ""
        }
    ));
    let mut trades = Vec::new();
    let mut skipped = 0;
    loop {
        let mut s = Store::snapshot(dir).unwrap();
        let r = match (scope, side, open) {
            (Scope::Wallet(w), SideFilter::Buy, None) => query::wallet_buys(&mut s, w, &p),
            (Scope::Wallet(w), SideFilter::Buy, Some(o)) => {
                query::wallet_buys_live(&mut s, o, w, &p)
            }
            (Scope::Wallet(w), _, None) => query::wallet_operations(&mut s, w, &p),
            (Scope::Wallet(w), _, Some(o)) => query::wallet_operations_live(&mut s, o, w, &p),
            (Scope::Token(m), _, None) => query::token_operations(&mut s, m, &p),
            (Scope::Token(m), _, Some(o)) => query::token_operations_live(&mut s, o, m, &p),
        };
        let v = match r {
            Ok(v) => v,
            Err(e) => return Outcome::Error(e.downcast::<ApiError>().unwrap().code.into()),
        };
        let n = v["coverage"]["normalizationSkipped"].as_u64().unwrap();
        match scope {
            // Wallet pages count the rejected operations up to their last item.
            Scope::Wallet(_) => skipped += n,
            // Token pages count those of every row read: one page must hold it all.
            Scope::Token(_) => skipped = skipped.max(n),
        }
        for i in v["items"].as_array().unwrap() {
            let t = from_item(i, signatures);
            let keep = match side {
                SideFilter::Any => true,
                SideFilter::Buy => t.side == "buy",
                SideFilter::Sell => t.side == "sell",
            };
            if keep {
                trades.push(t);
            }
        }
        match v["nextCursor"].as_str() {
            Some(c) => {
                assert!(
                    matches!(scope, Scope::Wallet(_)),
                    "token comparison needs one page"
                );
                p.insert("cursor".into(), c.into());
            }
            None => break,
        }
    }
    Outcome::Trades { trades, skipped }
}

pub fn request(
    scope: &Scope,
    side: SideFilter,
    since: i64,
    until: i64,
    allow_partial: bool,
    signatures: bool,
) -> ReadRequest {
    ReadRequest {
        scope: scope.clone(),
        since_ms: since,
        until_ms: until,
        side,
        with_signatures: signatures,
        allow_partial,
        after_hour: None,
        with_market: false,
        with_events: false,
        with_order: false,
        with_tx: false,
        columns: None,
        market_columns_listed: false,
    }
}

/// Every batch of the window, hour after hour, as a guest iterates them.
pub fn batches(
    reader: &dyn HistoryReader,
    mut r: ReadRequest,
) -> Result<Vec<HourBatch>, ReadError> {
    let mut out = Vec::new();
    while let Some(b) = reader.read_hour(&r)? {
        assert!(r.after_hour.is_none_or(|a| b.hour > a), "hours go forward");
        r.after_hour = Some(b.hour);
        out.push(b);
    }
    Ok(out)
}

pub fn columns(reader: &dyn HistoryReader, r: ReadRequest) -> Outcome {
    match batches(reader, r) {
        Ok(bs) => Outcome::Trades {
            trades: bs.iter().flat_map(from_batch).collect(),
            skipped: bs.iter().map(|b| u64::from(b.skipped)).sum(),
        },
        Err(e) => Outcome::Error(e.code),
    }
}

/// Every request flag combination: side × with_signatures × with_market ×
/// with_events × with_order × with_tx.
pub fn every_flag(scope: &Scope, since: i64, until: i64) -> Vec<ReadRequest> {
    let mut out = Vec::new();
    for side in [SideFilter::Any, SideFilter::Buy, SideFilter::Sell] {
        for bits in 0..32u32 {
            let mut r = request(scope, side, since, until, true, bits & 1 != 0);
            r.with_market = bits & 2 != 0;
            r.with_events = bits & 4 != 0;
            r.with_order = bits & 8 != 0;
            r.with_tx = bits & 16 != 0;
            out.push(r);
        }
    }
    out
}

/// Reads every scope with every flag combination with both sealed-frame
/// decoders (`HISTORY_COLUMNS_DECODER`) and checks the batches (or errors)
/// are identical, bit for bit. Returns (batches, operations) compared and
/// the frames the flat decoder read and left to the projection.
///
/// Not vacuous: each run must have decoded on this thread with its decoder
/// (the frame counters are per thread, as `set_flat` is): the tree runs with
/// the old decoder only, the flat runs with the new one (or its fallback),
/// the same frames, and some frames at all.
pub fn decoders_agree(
    reader: &history_columns::ColumnsReader,
    scopes: &[Scope],
    since: i64,
    until: i64,
) -> (usize, usize, (u64, u64)) {
    history_columns::frame_counts();
    let all = |r: &ReadRequest, flat: bool| {
        history_columns::set_flat(Some(flat));
        let mut r = r.clone();
        let mut out = Vec::new();
        loop {
            match reader.read_hour(&r) {
                Ok(Some(b)) => {
                    r.after_hour = Some(b.hour);
                    out.push(Ok(b));
                }
                Ok(None) => break,
                Err(e) => {
                    out.push(Err((e.code, e.message, e.retry_after_ms)));
                    break;
                }
            }
        }
        history_columns::set_flat(None);
        (out, history_columns::frame_counts())
    };
    let (mut batches, mut ops) = (0, 0);
    let (mut tree_frames, mut flat_frames) = (0, history_columns::FrameCounts::default());
    for scope in scopes {
        for r in every_flag(scope, since, until) {
            let ((tree, tn), (flat, fln)) = (all(&r, false), all(&r, true));
            assert_eq!(
                (tn.flat, tn.fallback),
                (0, 0),
                "{r:?}: tree run decoded flat"
            );
            assert_eq!(fln.tree, 0, "{r:?}: flat run decoded with the decoder off");
            assert_eq!(
                tn.tree,
                fln.flat + fln.fallback,
                "{r:?}: not the same frames"
            );
            tree_frames += tn.tree;
            flat_frames.flat += fln.flat;
            flat_frames.fallback += fln.fallback;
            assert_eq!(tree.len(), flat.len(), "{r:?}");
            for (x, y) in tree.iter().zip(&flat) {
                match (x, y) {
                    (Ok(x), Ok(y)) => {
                        if let Some(d) = history_columns::batch_difference(x, y) {
                            panic!("{r:?}: hour {}: {d}", x.hour);
                        }
                        batches += 1;
                        ops += x.len;
                    }
                    (x, y) => assert_eq!(
                        x.as_ref().err(),
                        y.as_ref().err(),
                        "{r:?}: {:?} vs {:?}",
                        x.as_ref().map(|b| b.hour),
                        y.as_ref().map(|b| b.hour)
                    ),
                }
            }
        }
    }
    assert!(tree_frames > 0, "the tree runs decoded no frame");
    assert!(flat_frames.flat > 0, "the flat runs decoded no frame flat");
    (batches, ops, (flat_frames.flat, flat_frames.fallback))
}
