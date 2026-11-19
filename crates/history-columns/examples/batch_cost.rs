//! The sequences of `read_hour` calls a guest makes when it reads several
//! scopes at once, without and with the batch hint of the sandbox
//! (`FUNRUN_BATCH_READS`, see `docs/READ_PATH.md`), on one thread as the
//! isolate thread makes them:
//!
//! - `p1`: one hour of each scope (`Promise.all` over the scopes);
//! - `p2`: the first two hours of each;
//! - `p3`: the whole window of each, iterated concurrently (`for await` in
//!   one async task per scope): one hour of each still open per round;
//! - `seq`: each scope's whole window, one scope after another.
//!
//! With `MODE=on`, each round is what the sandbox does with the switch on:
//! the first request read at once, the others handed to
//! `HistoryReader::hint_reads` and then read one by one in call order.
//!
//!   cargo run --release -p history-columns --example batch_cost -- \
//!       STORE_DIR SINCE_MS UNTIL_MS p1|p2|p3|seq [wallet:ADDR|token:MINT]...
//!
//! Prints one JSON line: time, CPU time of the thread (what `read_ms`
//! charges), CPU time of the hint call alone, hours, operations and a
//! SHA-256 of every batch returned (serialized, in order). `PRINT_HOURS=1`
//! prints each hour read (stderr); `HINT_BUDGET_US` sets the hint's CPU
//! budget (default 5,000 µs; `18446744073709551` for none).
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live};
use serde_json::json;
use sha2::Digest;
use std::{path::Path, time::Instant};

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

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let (since, until): (i64, i64) = (a[2].parse()?, a[3].parse()?);
    let pattern = a[4].as_str();
    let on = std::env::var("MODE").is_ok_and(|v| v == "on");
    let sigs = std::env::var("SIGS").is_ok_and(|v| v == "1");
    let scopes: Vec<Scope> = a[5..]
        .iter()
        .filter_map(|s| {
            s.strip_prefix("wallet:")
                .map(|w| Scope::Wallet(w.into()))
                .or_else(|| s.strip_prefix("token:").map(|m| Scope::Token(m.into())))
        })
        .collect();
    let mut reader = ColumnsReader::open(dir, Live::Off)?;
    // `HINT_BUDGET_US`: the hint's CPU budget (default `hint::CPU_BUDGET_NS`).
    if let Some(us) = std::env::var("HINT_BUDGET_US")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        reader = reader.with_hint_budget_ns(us.saturating_mul(1000));
    }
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
    let rounds = match pattern {
        "p1" => 1,
        "p2" => 2,
        _ => usize::MAX,
    };
    let mut digest = sha2::Sha256::new();
    let (mut hours, mut ops, mut hint_cpu, mut hinted) = (0usize, 0usize, 0.0f64, 0usize);
    let t = Instant::now();
    let cpu = thread_cpu_ms();
    // Reads one request, as `N.read` does; `false` at the end of its window.
    let mut read = |r: &mut ReadRequest| -> bool {
        match reader.read_hour(r).unwrap() {
            Some(b) => {
                if std::env::var("PRINT_HOURS").is_ok() {
                    eprintln!("READ {:?} {} {}", r.scope, b.hour, b.len);
                }
                digest.update(serde_json::to_vec(&b).unwrap());
                r.after_hour = Some(b.hour);
                hours += 1;
                ops += b.len;
                true
            }
            None => false,
        }
    };
    if pattern == "seq" {
        for s in &scopes {
            let mut r = request(s);
            while read(&mut r) {}
        }
    } else {
        let mut open: Vec<ReadRequest> = scopes.iter().map(request).collect();
        let mut round = 0;
        while !open.is_empty() && round < rounds {
            round += 1;
            let mut next = Vec::with_capacity(open.len());
            let mut it = open.into_iter();
            // The first request of a turn is read in the call.
            if let Some(mut r) = it.next()
                && read(&mut r)
            {
                next.push(r);
            }
            let rest: Vec<ReadRequest> = it.collect();
            if on && rest.len() > 1 {
                let c = thread_cpu_ms();
                reader.hint_reads(&rest);
                hint_cpu += thread_cpu_ms() - c;
                hinted += rest.len();
            }
            for mut r in rest {
                if read(&mut r) {
                    next.push(r);
                }
            }
            open = next;
        }
    }
    let hash: String = digest
        .finalize()
        .iter()
        .take(12)
        .map(|b| format!("{b:02x}"))
        .collect();
    println!(
        "{}",
        json!({"pattern": pattern, "mode": if on { "on" } else { "off" }, "scopes": scopes.len(),
            "hours": hours, "ops": ops,
            "ms": (t.elapsed().as_secs_f64() * 10000.0).round() / 10.0,
            "cpu_ms": ((thread_cpu_ms() - cpu) * 10.0).round() / 10.0,
            "hint_cpu_ms": (hint_cpu * 100.0).round() / 100.0, "hinted": hinted, "sha": hash})
    );
    Ok(())
}
