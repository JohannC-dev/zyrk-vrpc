//! Time and bytes of one window read: `query::page` + JSON (pages of 1000,
//! as the HTTP route serves them) versus `read_hour` columns.
//!
//!   cargo build --release --bin history2 --example thp2_service_storage
//!   target/release/examples/thp2_service_storage /tmp/hc 200000 7 10
//!   cargo run --release -p history-columns --example bench -- /tmp/hc/thp2
//!
//! Scopes: the bot wallet (`address("bot", 0)`, every 10th operation) and the
//! busiest mint (`address("mint", 0)`, a fifth of all operations), over every
//! stored hour. Best of 5 runs each; equality of the operations is checked.
//! A last measure indexes a synthetic open hour of N journal rows, as the
//! sandbox does for itself (`OpenHours::tick`), then reads it.
use anyhow::{Result, ensure};
use funrun_proto::columns::{HistoryReader, HourBatch, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live, batch_bytes};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};
use token_history::{
    serve::{http::parse_query, open::OpenHours, ops::SOL_MINT, query},
    thp2::{Store, hour_name},
};

const H: i64 = 3_600_000;

/// Heap in use and its peak, to tell retained memory from transient peaks.
struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            let now = LIVE.fetch_add(l.size(), Ordering::Relaxed) + l.size();
            PEAK.fetch_max(now, Ordering::Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
        LIVE.fetch_sub(l.size(), Ordering::Relaxed);
    }
}
#[global_allocator]
static ALLOC: Counting = Counting;

fn address(kind: &str, i: u64) -> String {
    bs58::encode(Sha256::digest(format!("{kind}/{i}"))).into_string()
}

/// Every page of the window, serialized as the route sends it.
fn pages(
    dir: &Path,
    open: Option<&OpenHours>,
    scope: &Scope,
    since: i64,
    until: i64,
) -> Result<(Vec<String>, usize, usize)> {
    let mut p = parse_query(&format!(
        "since_ms={since}&until_ms={until}&limit=1000&allow_partial=true"
    ));
    let (mut ords, mut bytes, mut n) = (Vec::new(), 0, 0);
    loop {
        let mut s = Store::snapshot(dir)?;
        let v = match (scope, open) {
            (Scope::Wallet(w), None) => query::wallet_operations(&mut s, w, &p)?,
            (Scope::Wallet(w), Some(o)) => query::wallet_operations_live(&mut s, o, w, &p)?,
            (Scope::Token(m), None) => query::token_operations(&mut s, m, &p)?,
            (Scope::Token(m), Some(o)) => query::token_operations_live(&mut s, o, m, &p)?,
        };
        bytes += serde_json::to_vec(&v)?.len();
        n += 1;
        for i in v["items"].as_array().unwrap() {
            ords.push(i["order"]["ord"].as_str().unwrap().to_owned());
        }
        match v["nextCursor"].as_str() {
            Some(c) => p.insert("cursor".into(), c.into()),
            None => break,
        };
    }
    Ok((ords, bytes, n))
}

fn columns(
    reader: &dyn HistoryReader,
    scope: &Scope,
    since: i64,
    until: i64,
    signatures: bool,
) -> Vec<HourBatch> {
    let mut r = ReadRequest {
        scope: scope.clone(),
        since_ms: since,
        until_ms: until,
        side: SideFilter::Any,
        with_signatures: signatures,
        allow_partial: true,
        after_hour: None,
        with_market: false,
        with_events: false,
        with_order: false,
        with_tx: false,
        columns: None,
        market_columns_listed: false,
    };
    let mut out = Vec::new();
    while let Some(b) = reader.read_hour(&r).unwrap() {
        r.after_hour = Some(b.hour);
        out.push(b);
    }
    out
}

fn best<T>(mut f: impl FnMut() -> Result<T>) -> Result<(f64, T)> {
    let mut best = f64::MAX;
    let mut last = None;
    for _ in 0..5 {
        let t = Instant::now();
        let v = f()?;
        best = best.min(t.elapsed().as_secs_f64() * 1000.0);
        last = Some(v);
    }
    Ok((best, last.unwrap()))
}

fn compare(
    dir: &Path,
    open: Option<&Arc<OpenHours>>,
    scope: &Scope,
    since: i64,
    until: i64,
) -> Result<Value> {
    let live = open.map_or(Live::Off, |o| Live::Shared(o.clone()));
    let reader = ColumnsReader::open(dir, live)?;
    let (page_ms, (ords, json_bytes, n)) =
        best(|| pages(dir, open.map(|o| &**o), scope, since, until))?;
    let (cols_ms, bs) = best(|| Ok(columns(&reader, scope, since, until, false)))?;
    let (sig_ms, sbs) = best(|| Ok(columns(&reader, scope, since, until, true)))?;
    let got: Vec<String> = bs
        .iter()
        .flat_map(|b| (0..b.len).map(move |k| format!("{}:{}:{}", b.hour, b.line[k], b.op[k])))
        .collect();
    ensure!(got == ords, "columns differ from pages for {scope:?}");
    let col_bytes: usize = bs.iter().map(batch_bytes).sum();
    let sig_bytes: usize = sbs.iter().map(batch_bytes).sum();
    Ok(json!({"operations": ords.len(), "hours": bs.len(),
        "page_json": {"ms": page_ms, "bytes": json_bytes, "pages": n},
        "columns": {"ms": cols_ms, "bytes": col_bytes},
        "columns_with_signatures": {"ms": sig_ms, "bytes": sig_bytes},
        "speedup": page_ms / cols_ms, "bytes_ratio": json_bytes as f64 / col_bytes as f64}))
}

/// An open hour of `n` journal rows in a copy-free store next to the sealed one.
fn open_hour(dir: &Path, n: u64) -> Result<(i64, Value, Arc<OpenHours>)> {
    let hour = query::bounds(&Store::open(dir)?).1 / H;
    let mints = (n / 300).max(1);
    let mut text = Vec::new();
    let mut frames = Vec::new();
    for i in 0..n {
        let r = u64::from_le_bytes(Sha256::digest(format!("live/{i}"))[..8].try_into()?);
        let m = if i % 5 == 0 { 0 } else { r % mints };
        let buy = r % 3 != 0;
        let trader = if i % 10 == 0 {
            address("bot", 0)
        } else {
            address("wallet", r.rotate_left(23) % (n / 25).max(1))
        };
        let ts = hour * H + (i * 3_600_000 / n) as i64;
        let row = json!({"mint":address("mint",m),"pool":"pump-amm","poolId":address("pool",m),"quoteMint":SOL_MINT,
            "signature":bs58::encode([Sha256::digest(format!("s/{i}")).as_slice(), Sha256::digest(format!("t/{i}")).as_slice()].concat()).into_string(),
            "timestamp":ts,"_receivedMs":ts+300,"block":400_000_000+i/89,"_liveLine":i,"decimals":6,"price":0.0000123,"action":if buy {"buy"} else {"sell"},
            "breakdown":[{"action":if buy {"buy"} else {"sell"},"trader":trader,"tokenAmount":1234.567891,"quoteAmount":0.012345678}]});
        text.extend(serde_json::to_vec(&row)?);
        text.push(b'\n');
        if (i + 1) % 2000 == 0 || i + 1 == n {
            frames.extend(zstd::stream::encode_all(text.as_slice(), 3)?);
            text.clear();
        }
    }
    let journal = dir.join(format!("live/{}.jsonl.zst", hour_name(hour * H)));
    std::fs::create_dir_all(dir.join("live"))?;
    std::fs::write(&journal, &frames)?;
    std::fs::write(dir.join("live/last_rx"), ((hour + 1) * H).to_string())?;
    let rss = || -> Result<u64> {
        let statm = std::fs::read_to_string("/proc/self/statm")?;
        Ok(statm.split(' ').nth(1).unwrap().parse::<u64>()? * 4096)
    };
    let before = rss()?;
    let heap_before = LIVE.load(Ordering::Relaxed);
    PEAK.store(heap_before, Ordering::Relaxed);
    let open = Arc::new(OpenHours::new());
    let t = Instant::now();
    let mut ticks = 0;
    // A tick reads at most 64 MiB of journal: as many ticks as it takes.
    while open.coverage(&Default::default()).until.is_none() {
        open.tick(dir, query::now_ms())?;
        ticks += 1;
    }
    let index_ms = t.elapsed().as_secs_f64() * 1000.0;
    let index = json!({"rows": n, "journal_bytes": frames.len(), "index_ms": index_ms, "ticks": ticks,
        "rss_growth_bytes": rss()?.saturating_sub(before),
        "heap_retained_bytes": LIVE.load(Ordering::Relaxed).saturating_sub(heap_before),
        "heap_peak_bytes": PEAK.load(Ordering::Relaxed).saturating_sub(heap_before)});
    Ok((hour, index, open))
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let dir = Path::new(&args[0]);
    let live_rows: u64 = args.get(1).map_or(Ok(200_000), |v| v.parse())?;
    let s = Store::open(dir)?;
    let (since, until) = query::bounds(&s);
    drop(s);
    let bot = Scope::Wallet(address("bot", 0));
    let mint = Scope::Token(address("mint", 0));
    let mut out = json!({"window": {"sinceMs": since, "untilMs": until}});
    out["bot_wallet"] = compare(dir, None, &bot, since, until)?;
    out["busy_mint"] = compare(dir, None, &mint, since, until)?;
    let (hour, index, open) = open_hour(dir, live_rows)?;
    out["open_hour_index"] = index;
    out["open_hour_bot_wallet"] = compare(dir, Some(&open), &bot, hour * H, (hour + 1) * H)?;
    out["open_hour_busy_mint"] = compare(dir, Some(&open), &mint, hour * H, (hour + 1) * H)?;
    std::fs::remove_file(dir.join(format!("live/{}.jsonl.zst", hour_name(hour * H))))?;
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}
