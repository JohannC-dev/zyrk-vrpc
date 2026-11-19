//! What a read's read-ahead does to an unrelated cold read: a reader reads
//! the first two hours of a token's window (in the page cache, so that only
//! the read-ahead of the next hours reaches the disk), then the main thread
//! times cold 4 KiB reads of an unrelated file (evicted, 1 MiB apart, one
//! every 2 ms for 48 ms),
//! standing for another execution, account or process. With read-ahead off
//! the same reads give the idle latency.
//!
//!   cargo run --release -p history-columns --example hint_impact -- \
//!       STORE_DIR SINCE_MS UNTIL_MS MINT UNRELATED_FILE [ROUNDS]
//!
//! Prints, per mode, the median, 90th percentile and maximum latency (µs)
//! of every read, and the median of the first read after the trigger.
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live, ReadAhead, ReadOptions};
use std::{
    fs::File,
    os::fd::AsRawFd,
    os::unix::fs::FileExt,
    path::Path,
    time::{Duration, Instant},
};

fn evict(path: &Path) {
    if path.is_dir() {
        for e in std::fs::read_dir(path).into_iter().flatten().flatten() {
            evict(&e.path());
        }
    } else if let Ok(f) = File::open(path) {
        // SAFETY: plain syscall on a valid descriptor.
        unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    }
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() - 1) as f64 * p).round() as usize]
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let (since, until): (i64, i64) = (a[2].parse()?, a[3].parse()?);
    let mint = a[4].clone();
    let target = File::open(&a[5])?;
    let rounds: usize = a.get(6).map_or(Ok(8), |r| r.parse())?;
    let reads = 24usize;
    let request = ReadRequest {
        scope: Scope::Token(mint),
        since_ms: since,
        until_ms: until,
        side: SideFilter::Any,
        with_signatures: false,
        allow_partial: true,
        after_hour: None,
        with_market: false,
        with_events: false,
        with_order: false,
        with_tx: false,
        columns: None,
        market_columns_listed: false,
    };
    let mut all: [Vec<f64>; 2] = [Vec::new(), Vec::new()];
    let mut first: [Vec<f64>; 2] = [Vec::new(), Vec::new()];
    for round in 0..rounds {
        for (m, ahead) in [(0, false), (1, true)] {
            evict(dir);
            evict(Path::new(&a[5]));
            // Index and the first two hours in the cache.
            let warm = ColumnsReader::open(dir, Live::Off)?.with_options(ReadOptions {
                read_ahead: None,
                ..ReadOptions::default()
            });
            let mut r = request.clone();
            for _ in 0..2 {
                let b = warm.read_hour(&r).unwrap().expect("an hour");
                r.after_hour = Some(b.hour);
            }
            drop(warm);
            std::thread::sleep(Duration::from_millis(100));
            let reader = ColumnsReader::open(dir, Live::Off)?.with_options(ReadOptions {
                read_ahead: ahead.then(ReadAhead::default),
                ..ReadOptions::default()
            });
            let mut r = request.clone();
            for _ in 0..2 {
                let b = reader.read_hour(&r).unwrap().expect("an hour");
                r.after_hour = Some(b.hour);
            }
            // The read-ahead of the hours after the second is sent now.
            let mut buf = [0u8; 4096];
            let t0 = Instant::now();
            for k in 0..reads {
                // One read every 2 ms: the whole time the read-ahead runs.
                let at = t0 + Duration::from_millis(2 * k as u64);
                std::thread::sleep(at.saturating_duration_since(Instant::now()));
                let off = ((round * reads + k) as u64 + 1) * (1 << 20) % target.metadata()?.len();
                let t = Instant::now();
                target.read_exact_at(&mut buf, off & !4095)?;
                let us = t.elapsed().as_secs_f64() * 1e6;
                if std::env::var_os("RAW").is_some() {
                    println!("raw {m} {k} {us:.0}");
                }
                all[m].push(us);
                if k == 0 {
                    first[m].push(us);
                }
            }
            // Let the read-ahead settle before the next round.
            std::thread::sleep(Duration::from_millis(300));
        }
    }
    for (m, name) in [(0, "read-ahead off (idle)"), (1, "read-ahead on")] {
        println!(
            "{name}: reads={} median={:.0}us p90={:.0}us max={:.0}us first_read_median={:.0}us",
            all[m].len(),
            pct(&mut all[m], 0.5),
            pct(&mut all[m], 0.9),
            pct(&mut all[m], 1.0),
            pct(&mut first[m], 0.5),
        );
    }
    Ok(())
}
