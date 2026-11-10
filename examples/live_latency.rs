//! Local replay of the live path of pool events, with the production
//! cadences: a collector that flushes one zstd frame a second (`history2
//! live`), token-api's open-hour indexer and publisher ticking every 100 ms,
//! and funrun's scheduler polling the pool event page every 250 ms. For each
//! pool event: time from its reception (`_receivedMs`) until it is readable
//! in the open hour (postings indexed and `until` past it) and until funrun's
//! poll sees it.
//!   cargo run --release --example live_latency -- THP2_COPY SECONDS
//! THP2_COPY must be a writable store (it gets a `live/` journal); trades
//! arrive at 300/s, a pool event every 500 ms.
use anyhow::Result;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs::{self, OpenOptions},
    io::Write,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use token_history::{
    serve::{
        journal::{Filter, Stream},
        open::OpenHours,
        query::now_ms,
    },
    thp2::hour_name,
};

const SOL: &str = "So11111111111111111111111111111111111111112";

fn row(line: u64, rx: i64, mint: &str, action: &str) -> Value {
    let op = if action == "remove" { "remove" } else { action };
    json!({"mint": mint, "pool": "pump-amm", "poolId": mint, "quoteMint": SOL, "decimals": 6,
        "block": 400_000_000 + line, "timestamp": rx - 40, "action": action,
        "tokensInPool": 1000.5, "quoteInPool": 2.5, "txSigner": mint,
        "breakdown": [{"action": op, "trader": mint, "tokenAmount": 1.5, "quoteAmount": 0.25}],
        "_liveLine": line, "_receivedMs": rx})
}

fn percentiles(name: &str, mut v: Vec<i64>) {
    v.sort_unstable();
    let p = |q: f64| v[((v.len() - 1) as f64 * q).round() as usize];
    println!(
        "{name}: n={} min={} p50={} p90={} p99={} max={} ms",
        v.len(),
        v[0],
        p(0.5),
        p(0.9),
        p(0.99),
        v[v.len() - 1]
    );
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = PathBuf::from(&a[1]);
    let seconds: u64 = a[2].parse()?;
    fs::create_dir_all(dir.join("live"))?;
    let journal = dir
        .join("live")
        .join(format!("{}.jsonl.zst", hour_name(now_ms())));
    let _ = fs::remove_file(&journal);
    let stop = Arc::new(AtomicBool::new(false));
    // mint -> (received, open-hour visible, funrun poll)
    type Seen = HashMap<String, (i64, Option<i64>, Option<i64>)>;
    let seen: Arc<Mutex<Seen>> = Arc::default();
    let open = Arc::new(OpenHours::new());
    let stream = Arc::new(Mutex::new(Stream::new(now_ms())));
    let mut threads = Vec::new();
    {
        // token-api: open-hour indexer.
        let (open, stop, dir, seen) = (open.clone(), stop.clone(), dir.clone(), seen.clone());
        threads.push(thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let t0 = Instant::now();
                let _ = open.tick(&dir, now_ms());
                if t0.elapsed().as_millis() > 200 {
                    eprintln!("indexer tick {} ms", t0.elapsed().as_millis());
                }
                let t = now_ms();
                let hour = t.div_euclid(3_600_000);
                let until = open.coverage(&HashMap::new()).until.unwrap_or(0);
                for (mint, s) in seen.lock().unwrap().iter_mut() {
                    if s.1.is_none() && s.0 <= until && open.postings(hour, mint, false).is_some() {
                        s.1 = Some(t);
                    }
                }
                thread::sleep(Duration::from_millis(100));
            }
        }));
    }
    {
        // token-api: publisher.
        let (stream, stop, dir) = (stream.clone(), stop.clone(), dir.clone());
        threads.push(thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let t0 = Instant::now();
                let _ = stream.lock().unwrap().tick(&dir, 30_000);
                if t0.elapsed().as_millis() > 200 {
                    eprintln!("publisher tick {} ms", t0.elapsed().as_millis());
                }
                thread::sleep(Duration::from_millis(100));
            }
        }));
    }
    {
        // funrun: one pool event read per scheduler round.
        let (stream, stop, seen) = (stream.clone(), stop.clone(), seen.clone());
        threads.push(thread::spawn(move || {
            let mut after = 0;
            while !stop.load(Ordering::Relaxed) {
                let page = stream
                    .lock()
                    .unwrap()
                    .page(after, 500, now_ms(), Some(Filter::Pool));
                let t = now_ms();
                for item in page["items"].as_array().unwrap() {
                    if let Some(s) = seen.lock().unwrap().get_mut(item["mint"].as_str().unwrap()) {
                        s.2.get_or_insert(t);
                    }
                }
                after = page["scannedSeq"].as_i64().unwrap_or(after);
                thread::sleep(Duration::from_millis(250));
            }
        }));
    }
    // Warm-up: the first ticks open the index (cold cache), as at a restart.
    while stream.lock().unwrap().heartbeat == 0 || open.coverage(&HashMap::new()).until.is_none() {
        fs::write(dir.join("live/last_rx"), now_ms().to_string())?;
        thread::sleep(Duration::from_millis(100));
    }
    // The collector: rows arrive continuously, one frame flushed per second.
    let started = Instant::now();
    let (mut line, mut buf, mut last_flush) = (1u64, String::new(), Instant::now());
    let mut n = 0u64;
    while started.elapsed().as_secs() < seconds {
        // By the clock (300 rows a second), not by sleeps: a busy host does
        // not slow the arrival rate down.
        let due = (started.elapsed().as_micros() / 3_333) as u64 + 1;
        if line >= due {
            thread::sleep(Duration::from_millis(1));
            continue;
        }
        let rx = now_ms();
        let pool = line.is_multiple_of(150);
        let mint = if pool {
            n += 1;
            format!("Poo1{n:036}")
        } else {
            format!("Trade{:035}", line % 997)
        };
        let action = if pool { "remove" } else { "buy" };
        buf.push_str(&format!("{}\n", row(line, rx, &mint, action)));
        line += 1;
        if pool {
            seen.lock().unwrap().insert(mint, (rx, None, None));
        }
        if last_flush.elapsed().as_secs() >= 1 {
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(&journal)?
                .write_all(&zstd::stream::encode_all(buf.as_bytes(), 3)?)?;
            buf.clear();
            fs::write(dir.join("live/last_rx"), rx.to_string())?;
            last_flush = Instant::now();
        }
    }
    thread::sleep(Duration::from_secs(2));
    stop.store(true, Ordering::Relaxed);
    for t in threads {
        let _ = t.join();
    }
    let s = seen.lock().unwrap();
    eprintln!("pool events sent: {}, rows: {line}", s.len());
    let done: Vec<_> = s.values().filter(|v| v.0 < now_ms() - 3_000).collect();
    percentiles(
        "reception -> open-hour read",
        done.iter().filter_map(|v| Some(v.1? - v.0)).collect(),
    );
    percentiles(
        "reception -> funrun poll",
        done.iter().filter_map(|v| Some(v.2? - v.0)).collect(),
    );
    println!(
        "missed: open {} / poll {} of {}",
        done.iter().filter(|v| v.1.is_none()).count(),
        done.iter().filter(|v| v.2.is_none()).count(),
        done.len()
    );
    fs::remove_file(&journal)?;
    Ok(())
}
