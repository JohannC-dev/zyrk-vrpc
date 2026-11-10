//! Replay of real stored trades through the price engine with many leases.
//! On a writable copy of a THP2 directory (its index is upgraded in place):
//! `PRICE_BENCH_THP2=/path/to/copy PRICE_BENCH_HOURS=1 cargo test --release
//! --test price_signals_bench -- --ignored --nocapture`
use std::time::Instant;
use token_history::serve::{
    ops::{self, Op, SOL_MINT},
    price_signals::{Engine, Factor, Mode, RuleSpec},
};

fn load(dir: &std::path::Path, hours: usize) -> Vec<Op> {
    // Local copies may still be index version 0: upgrade the copy (never the original).
    let db = rusqlite::Connection::open(dir.join("index.sqlite")).unwrap();
    token_history::thp2::migrate_index(&db).unwrap();
    drop(db);
    let mut store = token_history::thp2::Store::open(dir).unwrap();
    let mut names: Vec<String> = std::fs::read_dir(dir.join("hours"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    let mut out = Vec::new();
    for name in names.iter().rev().skip(1).take(hours).rev() {
        let hour = token_history::thp2::hour_id(name).unwrap();
        let Some(files) = store.hour_files(hour).unwrap() else {
            continue;
        };
        let ids: Vec<u32> = files.blocks.iter().map(|b| b.id).collect();
        for id in ids {
            let (_, rows) = store.block(hour, id).unwrap();
            for row in rows {
                ops::row_ops(row, &mut out);
            }
        }
    }
    out.retain(|o| o.quote_mint == SOL_MINT);
    out.sort_by_key(|o| o.ts_ms);
    out
}

/// `leases` leases over at most 128 global and 4096 token rules, mixed
/// factors (integer and decimal), modes and durations.
fn leases(n: usize, mints: &[String]) -> Vec<(String, RuleSpec)> {
    let factors = [
        10_100, 10_500, 11_000, 11_112, 12_000, 12_500, 15_000, 20_000, 30_000, 50_000, 110_000,
    ];
    let durations = [15_000, 30_000, 60_000, 300_000, 900_000, 3_600_000];
    let modes = [Mode::Rise, Mode::Fall, Mode::Both];
    let mut random = 7u64;
    (0..n)
        .map(|i| {
            random = random
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let r = (random >> 33) as usize;
            // One lease in ten is global, drawn from a smaller pool so that
            // global rules repeat (at most 128 distinct).
            let global = i % 10 == 0 || std::env::var_os("PRICE_BENCH_GLOBAL").is_some();
            let mint = (!global).then(|| mints[r % mints.len()].clone());
            let spec = RuleSpec {
                scope: if global { "global" } else { "token" }.into(),
                mint,
                mode: modes[(r >> 8) % 3],
                factor: Factor(factors[(r >> 12) % factors.len()]),
                duration_ms: durations[(r >> 16) % durations.len()],
            };
            (format!("lease{i}"), spec)
        })
        .collect()
}

#[test]
#[ignore]
fn replay_real_trades_with_many_leases() {
    let dir = std::env::var("PRICE_BENCH_THP2").expect("PRICE_BENCH_THP2");
    let hours: usize = std::env::var("PRICE_BENCH_HOURS")
        .map(|h| h.parse().unwrap())
        .unwrap_or(1);
    let ops = load(std::path::Path::new(&dir), hours);
    let mut counts = std::collections::HashMap::<&str, usize>::new();
    for o in &ops {
        *counts.entry(&o.mint).or_default() += 1;
    }
    let mut by_count: Vec<_> = counts.into_iter().collect();
    by_count.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
    // Token rules on the 2000 busiest tokens: the expensive case.
    let mints: Vec<String> = by_count
        .iter()
        .take(2000)
        .map(|m| m.0.to_string())
        .collect();
    println!(
        "trades={} tokens={} span_s={}",
        ops.len(),
        by_count.len(),
        (ops.last().unwrap().ts_ms - ops[0].ts_ms) / 1000
    );
    for n in [0usize, 1_000, 10_000] {
        let t0 = ops[0].ts_ms;

        let mut e = Engine::new(t0 - 1);
        let all = leases(n, &mints);
        let mut refused = 0;
        let mut renew = std::time::Duration::ZERO;
        let mut next_renew = t0 - 1;
        let mut cpu = std::time::Duration::ZERO;
        let mut signals = 0u64;
        let mut after = 0;
        for (seq, o) in ops.iter().enumerate() {
            let now = o.ts_ms;
            if now >= next_renew {
                let s = Instant::now();
                refused = all
                    .iter()
                    .filter(|(id, spec)| e.upsert(id, spec.clone(), now).is_err())
                    .count();
                renew += s.elapsed();
                next_renew = now + 20_000;
                let page = e.events(after, 5000, now, Some(&[]));
                signals += page["items"].as_array().unwrap().len() as u64;
                after = page["headSeq"].as_i64().unwrap();
            }
            let mut o = o.clone();
            o.received_ms = Some(o.ts_ms);
            let s = Instant::now();
            e.observe(&o, seq as i64 + 1, now, 30_000);
            cpu += s.elapsed();
        }
        let end = ops.last().unwrap().ts_ms;
        let stats = e.events(after, 5000, end, Some(&[]))["statistics"].clone();
        println!(
            "leases={n} refused={refused} rules={} series={} episodes={} est_state_mib={:.1} \
             cpu_per_trade_us={:.2} trades_per_s_capacity={:.0} searches_per_trade={:.1} renew_ms_per_round={:.2} signals~{} resets={}",
            stats["rules"],
            stats["series"],
            stats["episodeStates"],
            stats["estimatedStateBytes"].as_f64().unwrap() / 1048576.0,
            cpu.as_secs_f64() * 1e6 / ops.len() as f64,
            ops.len() as f64 / cpu.as_secs_f64(),
            stats["factorSearches"].as_f64().unwrap()
                / stats["admittedOperations"].as_f64().unwrap().max(1.0),
            renew.as_secs_f64() * 1000.0 / ((end - t0) / 20_000 + 1) as f64,
            signals,
            stats["resets"],
        );
    }
}
