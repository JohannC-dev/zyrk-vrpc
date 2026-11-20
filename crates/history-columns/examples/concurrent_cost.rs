//! Several guests reading whole windows at once through one reader, as the
//! isolate threads of a sandbox process do: one thread per scope, each
//! reading its window hour by hour (`read_hour` + `after_hour`). Prints, per
//! scope, the time, the CPU time of the reading thread (what `read_ms`
//! charges), hours, operations and a SHA-256 of every batch returned
//! (serialized), so two builds can be compared byte for byte.
//!
//!   cargo run --release -p history-columns --example concurrent_cost -- \
//!       STORE_DIR SINCE_MS UNTIL_MS [wallet:ADDR|token:MINT]...
//!
//! `SIGS=1` reads with signatures. `CYCLE=1`: one thread reads every scope
//! in turn, one hour of each (a guest iterating many scopes at once), and
//! prints one line for all. `SEQ=1` reads the scopes one after the other on
//! the calling thread instead (one pooled connection: the second scope finds
//! what the first left in it). Pair with `research/slowdisk` to count (and
//! slow down) the reads that miss the page cache.
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live};
use serde_json::json;
use sha2::Digest;
use std::{path::Path, sync::Barrier, time::Instant};

/// CPU time of the calling thread, ms.
fn thread_cpu_ms() -> f64 {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: valid out pointer.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut t) };
    t.tv_sec as f64 * 1000.0 + t.tv_nsec as f64 / 1e6
}

/// CPU time of the read queue's hint thread so far, ms (0 without one):
/// `/proc/self/task/*/schedstat`, nanoseconds on the CPU.
fn hint_thread_cpu_ms() -> f64 {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return 0.0;
    };
    for t in tasks.flatten() {
        let comm = std::fs::read_to_string(t.path().join("comm")).unwrap_or_default();
        // `read-queue-hints`, cut to 15 bytes.
        if comm.trim() == "read-queue-hint" {
            let s = std::fs::read_to_string(t.path().join("schedstat")).unwrap_or_default();
            let ns: f64 = s
                .split_whitespace()
                .next()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0.0);
            return ns / 1e6;
        }
    }
    0.0
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let (since, until): (i64, i64) = (a[2].parse()?, a[3].parse()?);
    let sigs = std::env::var("SIGS").is_ok_and(|v| v == "1");
    let scopes: Vec<Scope> = a[4..]
        .iter()
        .filter_map(|s| {
            s.strip_prefix("wallet:")
                .map(|w| Scope::Wallet(w.into()))
                .or_else(|| s.strip_prefix("token:").map(|m| Scope::Token(m.into())))
        })
        .collect();
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let request = |scope: &Scope| ReadRequest {
        scope: scope.clone(),
        since_ms: since,
        until_ms: until,
        side: SideFilter::Any,
        with_signatures: sigs,
        allow_partial: true,
        after_hour: None,
        with_market: false,
        with_events: false,
        with_order: false,
        with_tx: false,
        columns: None,
        market_columns_listed: false,
    };
    if std::env::var("CYCLE").is_ok_and(|v| v == "1") {
        let t = Instant::now();
        let cpu = thread_cpu_ms();
        let mut reqs: Vec<Option<ReadRequest>> = scopes.iter().map(|s| Some(request(s))).collect();
        let mut digests: Vec<sha2::Sha256> = scopes.iter().map(|_| sha2::Sha256::new()).collect();
        let (mut hours, mut ops) = (0, 0);
        while reqs.iter().any(Option::is_some) {
            for (k, slot) in reqs.iter_mut().enumerate() {
                let Some(r) = slot else { continue };
                match reader.read_hour(r).unwrap() {
                    Some(b) => {
                        digests[k].update(serde_json::to_vec(&b).unwrap());
                        r.after_hour = Some(b.hour);
                        hours += 1;
                        ops += b.len;
                    }
                    None => *slot = None,
                }
            }
        }
        let mut all = sha2::Sha256::new();
        for d in digests {
            all.update(d.finalize());
        }
        let hash: String = all
            .finalize()
            .iter()
            .take(12)
            .map(|b| format!("{b:02x}"))
            .collect();
        println!(
            "{}",
            json!({"cycle": scopes.len(), "hours": hours, "ops": ops,
                "ms": (t.elapsed().as_secs_f64() * 10000.0).round() / 10.0,
                "cpu_ms": ((thread_cpu_ms() - cpu) * 10.0).round() / 10.0, "sha": hash,
                "hint_cpu_ms": (hint_thread_cpu_ms() * 10.0).round() / 10.0})
        );
        return Ok(());
    }
    let seq = std::env::var("SEQ").is_ok_and(|v| v == "1");
    let start = Barrier::new(if seq { 1 } else { scopes.len() });
    let t = Instant::now();
    let out: Vec<_> = std::thread::scope(|s| {
        let handles: Vec<_> = scopes
            .iter()
            .map(|scope| {
                let (reader, start) = (&reader, &start);
                let request = &request;
                let read = move || {
                    let mut r = request(scope);
                    start.wait();
                    let t = Instant::now();
                    let cpu = thread_cpu_ms();
                    let d0 = history_columns::testing::day_hints();
                    let (mut hours, mut ops) = (0, 0);
                    let mut digest = sha2::Sha256::new();
                    while let Some(b) = reader.read_hour(&r).unwrap() {
                        digest.update(serde_json::to_vec(&b).unwrap());
                        r.after_hour = Some(b.hour);
                        hours += 1;
                        ops += b.len;
                    }
                    let hash: String = digest
                        .finalize()
                        .iter()
                        .take(12)
                        .map(|b| format!("{b:02x}"))
                        .collect();
                    let d1 = history_columns::testing::day_hints();
                    (
                        format!("{scope:?}"),
                        hours,
                        ops,
                        t.elapsed().as_secs_f64() * 1000.0,
                        thread_cpu_ms() - cpu,
                        hash,
                        [d1.0 - d0.0, d1.1 - d0.1, d1.2 - d0.2],
                    )
                };
                if seq { Ok(read()) } else { Err(s.spawn(read)) }
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.unwrap_or_else(|h| h.join().unwrap()))
            .collect()
    });
    let total = t.elapsed().as_secs_f64() * 1000.0;
    for (scope, hours, ops, ms, cpu, hash, days) in &out {
        println!(
            "{}",
            json!({"scope": scope, "hours": hours, "ops": ops, "ms": (ms * 10.0).round() / 10.0,
                "cpu_ms": (cpu * 10.0).round() / 10.0, "sha": hash,
                "day_hints": {"sent": days[0], "bytes": days[1], "refused": days[2]}})
        );
    }
    if let Some(q) = token_history::read_queue::Queue::global() {
        let st = q.hint_stats();
        println!(
            "{}",
            json!({"hint_queue": {"steps": st.steps, "bytes": st.bytes, "refused": st.refused,
                "evicted": st.evicted, "stale": st.stale, "peak_files": st.peak_files}})
        );
    }
    println!(
        "{}",
        json!({"readers": out.len(), "total_ms": (total * 10.0).round() / 10.0,
            "hint_cpu_ms": (hint_thread_cpu_ms() * 10.0).round() / 10.0})
    );
    Ok(())
}
