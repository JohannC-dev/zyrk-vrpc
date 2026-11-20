//! Recycling of isolates near the memory cap (`src/headroom.rs`, step 0):
//! above the threshold an isolate that retains much (or ran many
//! executions there) is replaced after its result, compiled again from the
//! bundle's code cache; far from the cap nothing changes.
//!
//! In process: the memory measured is this test process's, so a cap of
//! 1 MiB is always above the threshold and one of 1 PiB never.
mod common;
use std::sync::Arc;

use common::*;
use funrun_sandbox::headroom::{MemoryConfig, RECYCLE_RUNS, SandboxStats};
use funrun_sandbox::{MemoryHistory, SandboxConfig};
use serde_json::json;

const FUNCTIONS: &str = r#"
    garbage: async (ctx, { rounds }) => {
        let keep = [];
        for (let i = 0; i < rounds; i++) {
            keep.push({ a: i, b: "x" + i, c: [i, i] });
            if (keep.length > 20000) keep = [];
        }
        return keep.length;
    },
    hold: async (ctx, { n }) => {
        // Live until the end: the isolate retains it (no GC runs after).
        const rows = [];
        for (let i = 0; i < n; i++) rows.push({ a: i, b: "x" + i, c: [i, i] });
        return rows.length;
    },
    tiny: async () => 1,
    leak: async () => {
        const before = globalThis.__seen;
        globalThis.__seen = true;
        return before === undefined;
    },
"#;

fn sandbox(cap: u64, recycle: u8, code_cache: bool) -> (Fake, Arc<SandboxStats>) {
    let stats = Arc::new(SandboxStats::default());
    let config = SandboxConfig {
        workers: 1,
        memory: MemoryConfig {
            cap_bytes: cap,
            trim_percent: 0,
            shed_percent: 0,
            recycle_percent: recycle,
        },
        code_cache,
        stats: stats.clone(),
        // These tests count bundle compiles: no Safe copy (`tests/adaptive_safe.rs`).
        tiering: Arc::new(funrun_sandbox::tiering::AdaptiveSafe::new(
            false,
            Default::default(),
        )),
        ..SandboxConfig::default()
    };
    let mut fake = Fake::with_config(Arc::new(MemoryHistory::default()), config);
    fake.load("p", &program(FUNCTIONS)).unwrap();
    (fake, stats)
}

fn get(counter: &std::sync::atomic::AtomicU64) -> u64 {
    SandboxStats::get(counter)
}

/// A recycle runs after the result is sent: `counter` once it reaches
/// `expected` (or after 5 s).
fn settled(counter: &std::sync::atomic::AtomicU64, expected: u64) -> u64 {
    let start = std::time::Instant::now();
    while get(counter) < expected && start.elapsed() < std::time::Duration::from_secs(5) {
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    // A few more ms: nothing more comes.
    std::thread::sleep(std::time::Duration::from_millis(20));
    get(counter)
}

#[test]
fn far_from_the_cap_no_isolate_is_recycled() {
    let (mut fake, stats) = sandbox(1 << 50, 50, true);
    for _ in 0..30 {
        let ran = fake.run("p", "hold", json!({ "n": 600_000 }));
        assert_eq!(ran.ok(), &json!(600_000));
    }
    for _ in 0..(RECYCLE_RUNS + 5) {
        fake.run("p", "tiny", json!(null)).ok();
    }
    assert_eq!(settled(&stats.recycles, 1), 0);
    // The one isolate compiled the bundle once, from the cache of `Load`.
    assert_eq!(get(&stats.cache_hits), 1);
    assert_eq!(get(&stats.cache_refreshed), 0);
    fake.shutdown();
}

#[test]
fn near_the_cap_an_isolate_that_retains_much_is_replaced_after_its_result() {
    let (mut fake, stats) = sandbox(1 << 20, 50, true);
    for i in 1..=6u64 {
        let ran = fake.run("p", "hold", json!({ "n": 600_000 }));
        assert_eq!(ran.ok(), &json!(600_000));
        assert_eq!(settled(&stats.recycles, i), i, "after execution {i}");
    }
    // The new isolates compiled the bundle from a code cache V8 accepted:
    // the first from `Load`, the others from the cache refreshed once
    // from an isolate that ran executions.
    assert_eq!(get(&stats.cache_rejected), 0);
    // Only `Load` compiled without one (it produces it).
    assert_eq!(get(&stats.cache_misses), 1);
    assert_eq!(get(&stats.cache_hits), 1 + 6);
    assert_eq!(get(&stats.cache_refreshed), 1);
    // Nothing of an execution survives into the next one, recycled or not.
    for _ in 0..3 {
        assert_eq!(fake.run("p", "leak", json!(null)).ok(), &json!(true));
    }
    assert!(funrun_sandbox::worker::code_cache_bytes() > 0);
    fake.shutdown();
}

#[test]
fn near_the_cap_a_small_isolate_is_replaced_every_twenty_executions() {
    let (mut fake, stats) = sandbox(1 << 20, 50, true);
    let n = 2 * RECYCLE_RUNS as u64 + 5;
    for _ in 0..n {
        assert_eq!(fake.run("p", "tiny", json!(null)).ok(), &json!(1));
    }
    assert_eq!(settled(&stats.recycles, 2), 2);
    fake.shutdown();
}

#[test]
fn recycling_off_or_code_cache_off() {
    let (mut fake, stats) = sandbox(1 << 20, 0, true);
    for _ in 0..3 {
        fake.run("p", "hold", json!({ "n": 600_000 })).ok();
    }
    assert_eq!(settled(&stats.recycles, 1), 0);
    fake.shutdown();

    let (mut fake, stats) = sandbox(1 << 20, 50, false);
    for _ in 0..3 {
        fake.run("p", "hold", json!({ "n": 600_000 })).ok();
    }
    assert_eq!(settled(&stats.recycles, 3), 3);
    assert_eq!(get(&stats.cache_hits), 0);
    // `Load`, the first isolate, then each new one.
    assert_eq!(get(&stats.cache_misses), 1 + 1 + 3);
    fake.shutdown();
}
