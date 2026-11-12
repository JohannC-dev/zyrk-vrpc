//! Memory headroom of the real binary (`src/headroom.rs`): its isolates give
//! their memory back between executions, and near its cap the process stops
//! the execution that holds the most instead of being killed whole.
//!
//! No cgroup needed: the process measures its own resident memory (`VmRSS`,
//! what the orchestrator's watchdog kills on, crates/funrun/src/sandbox.rs).
mod common;
use std::collections::HashMap;
use std::time::{Duration, Instant};

use common::*;
use funrun_proto::ipc::{FromSandbox, HostOp, Outcome, ToSandbox};
use funrun_proto::limits::ExecLimits;
use funrun_sandbox::frame::read_frame;
use serde_json::{Value, json};

const MIB: u64 = 1 << 20;

const FUNCTIONS: &str = r#"
    hog: async (ctx, { mib }) => {
        await ctx.state.get("go");
        // Grows by 8 MiB steps, as real work does.
        const parts = [];
        for (let i = 0; i < mib / 8; i++) {
            const part = new Float64Array(8 * 131072);
            part.fill(1.5);
            parts.push(part);
            await ctx.state.get("more");
        }
        await ctx.state.get("held");
        return parts.length;
    },
    garbage: async (ctx, { rounds }) => {
        let keep = [];
        for (let i = 0; i < rounds; i++) {
            keep.push({ a: i, b: "x" + i, c: [i, i] });
            if (keep.length > 20000) keep = [];
        }
        return keep.length;
    },
"#;

fn rss(pid: u32) -> u64 {
    let statm = std::fs::read_to_string(format!("/proc/{pid}/statm")).unwrap_or_default();
    let pages: u64 = statm
        .split_whitespace()
        .nth(1)
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    pages * 4096
}

/// The real binary with these thresholds (recycling off: its own tests
/// are `tests/recycling.rs`).
fn sandbox(cap: u64, trim: u8, shed: u8) -> Fake {
    let cap = cap.to_string();
    let (trim, shed) = (trim.to_string(), shed.to_string());
    let mut fake = Fake::process_env(
        &["--no-isolation"],
        &[
            ("FUNRUN_RSS_BYTES", &cap),
            ("FUNRUN_SANDBOX_TRIM_PERCENT", &trim),
            ("FUNRUN_SANDBOX_SHED_PERCENT", &shed),
            ("FUNRUN_SANDBOX_RECYCLE_PERCENT", "0"),
        ],
    );
    fake.load("p", &program(FUNCTIONS)).unwrap();
    fake
}

/// Next frame, `None` after `wait` without one.
fn recv_within(fake: &mut Fake, wait: Duration) -> Option<FromSandbox> {
    fake.stream.set_read_timeout(Some(wait)).unwrap();
    let frame = match read_frame::<FromSandbox>(&mut fake.stream) {
        Ok(frame) => frame,
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
            ) =>
        {
            None
        }
        Err(e) => panic!("{e}"),
    };
    fake.stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .unwrap();
    frame
}

struct Hogs {
    outcomes: HashMap<String, Outcome>,
    /// Process memory after each hog allocated (all still holding).
    steps: Vec<u64>,
    peak: u64,
}

/// Eight executions of one account that each grow to `mib` and hold it,
/// one after the other (each under its own heap limit), then all return.
fn hogs(fake: &mut Fake, mib: u64) -> Hogs {
    let ids: Vec<String> = (0..8)
        .map(|_| {
            let request = fake.request("p", "hog", json!({ "mib": mib }), ExecLimits::default());
            fake.start(request)
        })
        .collect();
    let mut go: HashMap<String, u64> = HashMap::new();
    let mut held: HashMap<String, u64> = HashMap::new();
    let mut outcomes = HashMap::new();
    let mut steps = Vec::new();
    let mut peak = 0;
    let mut released = 0;
    let mut settled_since: Option<Instant> = None;
    loop {
        // Release the next hog once the previous one holds its memory.
        let previous_holds = released == 0
            || held.contains_key(&ids[released - 1])
            || outcomes.contains_key(&ids[released - 1]);
        if released < ids.len()
            && previous_holds
            && let Some(call) = go.remove(&ids[released])
        {
            fake.send(&ToSandbox::OpResult {
                exec: ids[released].clone(),
                call,
                result: Ok(Value::Null),
            });
            released += 1;
        }
        if released == ids.len() && held.len() + outcomes.len() == ids.len() {
            // Every hog holds (or was stopped): leave the headroom time to act.
            let since = *settled_since.get_or_insert_with(Instant::now);
            if since.elapsed() > Duration::from_secs(3) {
                break;
            }
        }
        peak = peak.max(rss(fake.pid));
        match recv_within(fake, Duration::from_millis(50)) {
            Some(FromSandbox::Op {
                exec,
                call,
                op: HostOp::StateGet { key },
            }) => {
                if key == "go" {
                    go.insert(exec, call);
                } else if key == "more" {
                    // At most 8 MiB per 10 ms (~800 MB/s).
                    std::thread::sleep(Duration::from_millis(10));
                    peak = peak.max(rss(fake.pid));
                    fake.send(&ToSandbox::OpResult {
                        exec,
                        call,
                        result: Ok(Value::Null),
                    });
                } else {
                    held.insert(exec, call);
                    std::thread::sleep(Duration::from_millis(30));
                    let now = rss(fake.pid);
                    steps.push(now);
                    peak = peak.max(now);
                }
            }
            Some(FromSandbox::Done { exec, outcome, .. }) => {
                held.remove(&exec);
                outcomes.insert(exec, outcome);
                // A stop resets the wait: no second one may follow.
                settled_since = None;
            }
            Some(other) => panic!("unexpected {other:?}"),
            None => {}
        }
    }
    for (exec, call) in held.drain() {
        fake.send(&ToSandbox::OpResult {
            exec,
            call,
            result: Ok(Value::Null),
        });
    }
    while outcomes.len() < ids.len() {
        match fake.recv() {
            Some(FromSandbox::Done { exec, outcome, .. }) => {
                outcomes.insert(exec, outcome);
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    Hogs {
        outcomes,
        steps,
        peak,
    }
}

#[test]
fn near_its_cap_the_sandbox_stops_the_largest_execution_not_all_of_them() {
    let mib = 128;
    // Today (no headroom): measured to choose a cap between 7 and 8 hogs.
    let mut today = sandbox(0, 0, 0);
    let before = hogs(&mut today, mib);
    today.shutdown();
    assert!(
        before
            .outcomes
            .values()
            .all(|o| matches!(o, Outcome::Ok(_))),
        "{:?}",
        before.outcomes
    );
    assert_eq!(before.steps.len(), 8, "{:?}", before.steps);
    let (seven, eight) = (before.steps[6], before.steps[7]);
    assert!(
        eight > seven + mib * MIB / 2,
        "each hog adds its memory: {:?}",
        before.steps.iter().map(|b| b / MIB).collect::<Vec<_>>()
    );
    // The cap: its shed threshold (95 %) 36 MiB above seven hogs, under
    // eight hogs.
    let cap = (seven + 36 * MIB) * 100 / 95;
    // Without the headroom the process goes over the cap: the orchestrator
    // would kill it and all eight executions would fail.
    assert!(
        before.peak > cap,
        "peak {} MiB, cap {} MiB",
        before.peak / MIB,
        cap / MIB
    );

    let mut fake = sandbox(cap, 75, 95);
    let after = hogs(&mut fake, mib);
    let failed: Vec<_> = after
        .outcomes
        .values()
        .filter_map(|o| match o {
            Outcome::Failed(f) => Some(f.clone()),
            Outcome::Ok(_) => None,
        })
        .collect();
    assert_eq!(
        failed.len(),
        1,
        "one stopped, seven done: {:?} (steps {:?} MiB, cap {} MiB)",
        after.outcomes,
        after.steps.iter().map(|b| b / MIB).collect::<Vec<_>>(),
        cap / MIB
    );
    assert_eq!(failed[0].code, "account_memory_limit");
    assert_eq!(failed[0].kind, funrun_proto::ipc::FailureKind::Limit);
    assert!(
        failed[0].message.contains("held the most"),
        "{}",
        failed[0].message
    );
    assert!(
        after.peak <= cap,
        "the process stayed under its cap: peak {} MiB, cap {} MiB",
        after.peak / MIB,
        cap / MIB
    );
    // The sandbox goes on: its isolates (the stopped one included) still run.
    let ran = fake.run("p", "garbage", json!({ "rounds": 1000 }));
    assert_eq!(ran.ok(), &json!(1000));
    fake.shutdown();
}

#[test]
fn memory_outside_the_isolates_over_the_threshold_stops_at_most_one_execution() {
    // The idle sandbox alone is over the shed threshold: stopping
    // executions cannot bring it under, they must all go on.
    let probe = sandbox(0, 0, 0);
    let idle = rss(probe.pid);
    probe.shutdown();
    let mut fake = sandbox(idle * 9 / 10, 0, 95);
    let after = hogs(&mut fake, 64);
    let failed: Vec<_> = after
        .outcomes
        .values()
        .filter_map(|o| match o {
            Outcome::Failed(f) => Some(f.clone()),
            Outcome::Ok(_) => None,
        })
        .collect();
    assert!(
        failed.len() <= 1,
        "{} stopped: {failed:?} (idle {} MiB, steps {:?} MiB)",
        failed.len(),
        idle / MIB,
        after.steps.iter().map(|b| b / MIB).collect::<Vec<_>>()
    );
    fake.shutdown();
}

/// Eight garbage-heavy executions at once; memory once they are done.
fn garbage_then_rss(fake: &mut Fake) -> u64 {
    let ids: Vec<String> = (0..8)
        .map(|_| {
            let request = fake.request(
                "p",
                "garbage",
                json!({ "rounds": 1_500_000 }),
                ExecLimits::default(),
            );
            fake.start(request)
        })
        .collect();
    for _ in &ids {
        match fake.recv() {
            Some(FromSandbox::Done { outcome, .. }) => {
                assert!(matches!(outcome, Outcome::Ok(_)), "{outcome:?}")
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    // Cleanups run after the replies: the lowest memory within a second.
    let start = Instant::now();
    let mut low = u64::MAX;
    while start.elapsed() < Duration::from_secs(1) {
        low = low.min(rss(fake.pid));
        std::thread::sleep(Duration::from_millis(20));
    }
    low
}

#[test]
fn idle_isolates_give_their_memory_back_above_the_trim_threshold() {
    let mut kept = sandbox(0, 0, 0);
    let without = garbage_then_rss(&mut kept);
    kept.shutdown();
    // A tiny cap: always above the threshold (shedding off).
    let mut fake = sandbox(64 * MIB, 1, 0);
    let with = garbage_then_rss(&mut fake);
    fake.shutdown();
    assert!(
        with < without / 2,
        "after cleanup {} MiB, without {} MiB",
        with / MIB,
        without / MIB
    );
}

#[test]
fn below_the_threshold_nothing_is_cleaned_up() {
    // A cap far above: the isolates keep their memory (no cleanup cost).
    let mut fake = sandbox(1 << 40, 75, 95);
    let kept = garbage_then_rss(&mut fake);
    fake.shutdown();
    let mut off = sandbox(0, 0, 0);
    let without = garbage_then_rss(&mut off);
    off.shutdown();
    assert!(
        kept > without / 2,
        "kept {} MiB, without {} MiB",
        kept / MIB,
        without / MIB
    );
}
