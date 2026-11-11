//! Differential check of the sealed-frame decoders on a real store: every
//! hour batch (or error) of `read_hour` over the window, read once with the
//! tree decoder (`packed2::project`, the reference) and once with the flat
//! one (`HISTORY_COLUMNS_DECODER`), compared column by column, bit for bit.
//!
//!   cargo run --release -p history-columns --example decoder_diff -- \
//!       STORE SINCE_MS UNTIL_MS [busiest:N] [random:N] [wallet:ADDR]... [token:MINT]...
//!
//! Every scope is read with every request flag combination (side any, buy,
//! sell × with_signatures × with_market × with_events × with_order ×
//! with_tx), unless `FLAGS=quick` (side any, all flags off or all on).
//! `THREADS` workers (default: all cores) each read with one decoder at a
//! time, on their own thread (the decoder is chosen per thread). Prints one
//! JSON line per difference and a summary (with the frames the flat decoder
//! read and those it left to the projection); exits with 1 when any differs.
//! `with_signatures` reads restore stored signatures on a store with
//! `sigs.bin` (e.g. `coldbench/store-sigs`).
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live, batch_difference, frame_counts, set_flat};
use rusqlite::Connection;
use serde_json::json;
use std::{
    collections::HashMap,
    os::unix::fs::FileExt,
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Instant,
};
use token_history::thp2::parse_entries;

/// Mints by rows in the window, busiest first.
fn tokens(dir: &Path, since: i64, until: i64) -> Result<Vec<(String, u64)>> {
    let db = Connection::open(dir.join("index.sqlite"))?;
    let (h0, h1) = (since / 3_600_000, until / 3_600_000);
    let mut rows: HashMap<u32, u64> = HashMap::new();
    let mut st = db.prepare("SELECT mint,day,blocks FROM token_days")?;
    let mut q = st.query([])?;
    while let Some(r) = q.next()? {
        let (mint, day, blob): (u32, i64, Vec<u8>) = (r.get(0)?, r.get(1)?, r.get(2)?);
        for e in parse_entries(&blob, 4)? {
            let h = day * 24 + e[0] as i64;
            if (h0..h1).contains(&h) {
                *rows.entry(mint).or_default() += e[3];
            }
        }
    }
    let mut v: Vec<(u32, u64)> = rows.into_iter().collect();
    v.sort_by_key(|x| (std::cmp::Reverse(x.1), x.0));
    let addrs = std::fs::File::open(dir.join("addrs.bin"))?;
    v.iter()
        .map(|&(id, n)| {
            let mut k = [0u8; 32];
            addrs.read_exact_at(&mut k, id as u64 * 32)?;
            Ok((bs58::encode(k).into_string(), n))
        })
        .collect()
}

fn requests(scope: &Scope, since: i64, until: i64, quick: bool) -> Vec<ReadRequest> {
    let mut out = Vec::new();
    for side in [SideFilter::Any, SideFilter::Buy, SideFilter::Sell] {
        for bits in 0..32u32 {
            if quick && (side != SideFilter::Any || (bits != 0 && bits != 31)) {
                continue;
            }
            out.push(ReadRequest {
                scope: scope.clone(),
                since_ms: since,
                until_ms: until,
                side,
                with_signatures: bits & 1 != 0,
                allow_partial: true,
                after_hour: None,
                with_market: bits & 2 != 0,
                with_events: bits & 4 != 0,
                with_order: bits & 8 != 0,
                with_tx: bits & 16 != 0,
            });
        }
    }
    out
}

/// Every batch of a window (or the error that ended it).
type Batches = Vec<Result<funrun_proto::columns::HourBatch, funrun_proto::columns::ReadError>>;

fn read_all(reader: &ColumnsReader, r: &ReadRequest, flat: bool) -> Batches {
    set_flat(Some(flat));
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
                out.push(Err(e));
                break;
            }
        }
    }
    set_flat(None);
    out
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let (since, until): (i64, i64) = (a[2].parse()?, a[3].parse()?);
    let quick = std::env::var("FLAGS").is_ok_and(|v| v == "quick");
    let mut scopes: Vec<Scope> = Vec::new();
    let all = tokens(dir, since, until)?;
    for s in &a[4..] {
        if let Some(n) = s.strip_prefix("busiest:") {
            let n: usize = n.parse()?;
            scopes.extend(all.iter().take(n).map(|t| Scope::Token(t.0.clone())));
        } else if let Some(n) = s.strip_prefix("random:") {
            // Deterministic picks among the others (xorshift).
            let n: usize = n.parse()?;
            let rest: Vec<&(String, u64)> = all.iter().skip(60).collect();
            let mut x = 0x2545_f491_4f6c_dd1du64;
            let mut picked = std::collections::BTreeSet::new();
            while picked.len() < n.min(rest.len()) {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                picked.insert((x % rest.len() as u64) as usize);
            }
            scopes.extend(picked.into_iter().map(|i| Scope::Token(rest[i].0.clone())));
        } else if let Some(w) = s.strip_prefix("wallet:") {
            scopes.push(Scope::Wallet(w.into()));
        } else if let Some(m) = s.strip_prefix("token:") {
            scopes.push(Scope::Token(m.into()));
        }
    }
    let tasks: Vec<ReadRequest> = scopes
        .iter()
        .flat_map(|s| requests(s, since, until, quick))
        .collect();
    let threads: usize = std::env::var("THREADS")
        .ok()
        .and_then(|t| t.parse().ok())
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(4, |n| n.get()));
    eprintln!(
        "{} scopes, {} reads per decoder, {threads} threads",
        scopes.len(),
        tasks.len()
    );
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let next = AtomicUsize::new(0);
    let (batches, ops, errors, differ) = (
        AtomicU64::new(0),
        AtomicU64::new(0),
        AtomicU64::new(0),
        AtomicU64::new(0),
    );
    let (tree_ns, flat_ns) = (AtomicU64::new(0), AtomicU64::new(0));
    let (flat_frames, projected_frames) = (AtomicU64::new(0), AtomicU64::new(0));
    let out = Mutex::new(std::io::stdout());
    let t0 = Instant::now();
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some(r) = tasks.get(i) else { break };
                    let t = Instant::now();
                    let tree = read_all(&reader, r, false);
                    tree_ns.fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    let t = Instant::now();
                    frame_counts();
                    let flat = read_all(&reader, r, true);
                    flat_ns.fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    let (f, p) = frame_counts();
                    flat_frames.fetch_add(f, Ordering::Relaxed);
                    projected_frames.fetch_add(p, Ordering::Relaxed);
                    let mut diff = None;
                    if tree.len() != flat.len() {
                        diff = Some(format!("{} batches != {}", tree.len(), flat.len()));
                    }
                    for (k, (x, y)) in tree.iter().zip(&flat).enumerate() {
                        if diff.is_some() {
                            break;
                        }
                        match (x, y) {
                            (Ok(x), Ok(y)) => {
                                batches.fetch_add(1, Ordering::Relaxed);
                                ops.fetch_add(x.len as u64, Ordering::Relaxed);
                                diff = batch_difference(x, y)
                                    .map(|d| format!("batch {k} (hour {}): {d}", x.hour));
                            }
                            (Err(x), Err(y)) => {
                                errors.fetch_add(1, Ordering::Relaxed);
                                if (&x.code, &x.message, x.retry_after_ms)
                                    != (&y.code, &y.message, y.retry_after_ms)
                                {
                                    diff = Some(format!("errors: {x:?} != {y:?}"));
                                }
                            }
                            _ => diff = Some(format!("batch {k}: {x:?} != {y:?}").chars().take(2000).collect()),
                        }
                    }
                    if let Some(d) = diff {
                        differ.fetch_add(1, Ordering::Relaxed);
                        let line = json!({"scope": format!("{:?}", r.scope), "side": format!("{:?}", r.side),
                            "sigs": r.with_signatures, "market": r.with_market, "events": r.with_events,
                            "order": r.with_order, "tx": r.with_tx, "difference": d});
                        use std::io::Write;
                        let _ = writeln!(out.lock().unwrap(), "{line}");
                    }
                    if i % 200 == 199 {
                        eprintln!(
                            "{}/{} reads, {:.0} s",
                            i + 1,
                            tasks.len(),
                            t0.elapsed().as_secs_f64()
                        );
                    }
                }
            });
        }
    });
    let summary = json!({"store": dir, "scopes": scopes.len(), "reads_per_decoder": tasks.len(),
        "batches_compared": batches.load(Ordering::Relaxed), "ops_compared": ops.load(Ordering::Relaxed),
        "errors_compared": errors.load(Ordering::Relaxed), "reads_differing": differ.load(Ordering::Relaxed),
        "frames_flat": flat_frames.load(Ordering::Relaxed), "frames_projected": projected_frames.load(Ordering::Relaxed),
        "tree_thread_s": tree_ns.load(Ordering::Relaxed) as f64 / 1e9, "flat_thread_s": flat_ns.load(Ordering::Relaxed) as f64 / 1e9,
        "wall_s": t0.elapsed().as_secs_f64()});
    println!("{summary}");
    if differ.load(Ordering::Relaxed) > 0 {
        std::process::exit(1);
    }
    Ok(())
}
