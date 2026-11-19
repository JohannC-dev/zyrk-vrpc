//! What one execution's history reads cost the server, without read limits:
//! one thread reads every scope of MODE over the window, hour by hour
//! (`read_hour` + `after_hour`), as a guest's `for await` loops do in the
//! sandbox (decompression on the calling thread, disk reads through the
//! process's read queue). Prints one JSON line: hours, rows, the bytes the
//! sandbox would charge against `read_bytes` (columns + addresses, no
//! market unless `MARKET=1`), wall and thread CPU time, the read queue's hint thread CPU,
//! bytes read from the disk (`/proc/self/io`), peak and final resident
//! memory, and, per read call, the wall latency (p50, p99, max).
//!
//!   cargo run --release -p history-columns --example read_budget_cost -- \
//!       STORE_DIR SINCE_MS UNTIL_MS MODE
//!
//! MODE: `all` (every token with rows in the window, busiest first; `SKIP=N`
//! and `LIMIT=N` keep a slice), `busiest`, `rank:N` (the N-th busiest token, 0 =
//! busiest), `token:MINT`. `COLD=1` evicts every file of the store from the
//! page cache first (`POSIX_FADV_DONTNEED`, the store must be on a real
//! disk). `MARKET=1` reads the market columns too. `DELAY_MS=N` waits N ms
//! before reading (to start inside another run).
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live};
use rusqlite::Connection;
use serde_json::json;
use std::{collections::HashMap, os::unix::fs::FileExt, path::Path, time::Instant};
use token_history::thp2::parse_entries;

fn tokens(dir: &Path, since: i64, until: i64) -> Result<Vec<(String, u64)>> {
    let db = Connection::open(dir.join("index.sqlite"))?;
    let (h0, h1) = (since / 3_600_000, until / 3_600_000);
    let mut rows: HashMap<u32, u64> = HashMap::new();
    let mut st = db.prepare(&format!(
        "SELECT mint,day,blocks FROM {}",
        token_history::thp2::TokenLayout::of(&db)?.blocks()
    ))?;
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

fn thread_cpu_ms() -> f64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: valid out pointer.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    ts.tv_sec as f64 * 1e3 + ts.tv_nsec as f64 / 1e6
}

/// CPU of the other threads of the process (read queue, hints), ms.
fn other_threads_cpu_ms() -> f64 {
    let me = unsafe { libc::syscall(libc::SYS_gettid) }.to_string();
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return 0.0;
    };
    tasks
        .flatten()
        .filter(|t| t.file_name().to_string_lossy() != me)
        .map(|t| {
            std::fs::read_to_string(t.path().join("schedstat"))
                .ok()
                .and_then(|s| s.split_whitespace().next()?.parse::<f64>().ok())
                .unwrap_or(0.0)
                / 1e6
        })
        .sum()
}

fn proc_field(file: &str, key: &str) -> u64 {
    std::fs::read_to_string(file)
        .unwrap_or_default()
        .lines()
        .find_map(|l| l.strip_prefix(key))
        .and_then(|v| v.split_whitespace().next()?.parse().ok())
        .unwrap_or(0)
}

fn evict(dir: &Path) {
    fn walk(p: &Path) {
        if p.is_dir() {
            for e in std::fs::read_dir(p).into_iter().flatten().flatten() {
                walk(&e.path());
            }
        } else if let Ok(f) = std::fs::File::open(p) {
            use std::os::fd::AsRawFd;
            // SAFETY: valid fd.
            unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        }
    }
    walk(dir);
}

fn percentile(v: &mut [f64], p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(f64::total_cmp);
    v[((v.len() - 1) as f64 * p).round() as usize]
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let (since, until): (i64, i64) = (a[2].parse()?, a[3].parse()?);
    let mode = a[4].as_str();
    let env = |k: &str| std::env::var(k).ok();
    let market = env("MARKET").is_some_and(|v| v == "1");
    let scopes: Vec<(String, u64)> = if let Some(m) = mode.strip_prefix("token:") {
        vec![(m.to_string(), 0)]
    } else {
        let all = tokens(dir, since, until)?;
        match mode {
            "all" => {
                let skip = env("SKIP").and_then(|v| v.parse().ok()).unwrap_or(0);
                let limit = env("LIMIT")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(usize::MAX);
                all.into_iter().skip(skip).take(limit).collect()
            }
            "busiest" => all.into_iter().take(1).collect(),
            m => {
                let n: usize = m.strip_prefix("rank:").expect("MODE").parse()?;
                all.into_iter().skip(n).take(1).collect()
            }
        }
    };
    let index_rows: u64 = scopes.iter().map(|s| s.1).sum();
    if env("COLD").is_some_and(|v| v == "1") {
        evict(dir);
    }
    if let Some(ms) = env("DELAY_MS").and_then(|v| v.parse().ok()) {
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
    let io0 = proc_field("/proc/self/io", "read_bytes:");
    let rss0 = proc_field("/proc/self/status", "VmRSS:");
    let t = Instant::now();
    let cpu = thread_cpu_ms();
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let (mut hours, mut rows, mut charged) = (0u64, 0u64, 0u64);
    let mut lat: Vec<f64> = Vec::new();
    for (mint, _) in &scopes {
        let mut r = ReadRequest {
            scope: Scope::Token(mint.clone()),
            since_ms: since,
            until_ms: until,
            side: SideFilter::Any,
            with_signatures: false,
            allow_partial: true,
            after_hour: None,
            with_market: market,
            with_events: false,
            with_order: false,
            with_tx: false,
            columns: None,
            market_columns_listed: false,
        };
        loop {
            let t0 = Instant::now();
            let b = reader
                .read_hour(&r)
                .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.message))?;
            lat.push(t0.elapsed().as_secs_f64() * 1e3);
            let Some(b) = b else { break };
            r.after_hour = Some(b.hour);
            hours += 1;
            rows += b.len as u64;
            // `funrun_sandbox::natives::batch_bytes` (no order/tx columns).
            let per_row = 4
                + 2
                + 14 * 8
                + 4
                + 4 * 4
                + if market {
                    funrun_proto::columns::MarketColumns::ROW_BYTES
                } else {
                    0
                };
            charged += (b.len * per_row) as u64
                + b.addresses.iter().map(|a| a.len() as u64 + 16).sum::<u64>();
        }
    }
    let wall = t.elapsed().as_secs_f64() * 1e3;
    let cpu = thread_cpu_ms() - cpu;
    let r1 = |x: f64| (x * 10.0).round() / 10.0;
    let calls = lat.len();
    let (p50, p99) = (percentile(&mut lat, 0.5), percentile(&mut lat, 0.99));
    let max = lat.last().copied().unwrap_or(0.0);
    println!(
        "{}",
        json!({
            "mode": mode, "scopes": scopes.len(), "index_rows": index_rows,
            "hours": hours, "rows": rows, "calls": calls,
            "charged_mib": r1(charged as f64 / 1048576.0),
            "wall_ms": r1(wall), "cpu_ms": r1(cpu),
            "other_threads_cpu_ms": r1(other_threads_cpu_ms()),
            "disk_read_mib": r1((proc_field("/proc/self/io", "read_bytes:") - io0) as f64 / 1048576.0),
            "rss_start_mib": r1(rss0 as f64 / 1024.0),
            "rss_peak_mib": r1(proc_field("/proc/self/status", "VmHWM:") as f64 / 1024.0),
            "lat_p50_ms": (p50 * 1000.0).round() / 1000.0,
            "lat_p99_ms": (p99 * 1000.0).round() / 1000.0,
            "lat_max_ms": r1(max),
        })
    );
    Ok(())
}
