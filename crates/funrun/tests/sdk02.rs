//! SDK 0.2 behaviour and the sandbox pool: parallel executions, grids with
//! `ctx.jobs.wait`, state limits, crashes, unresponsive sandboxes.
mod common;

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::time::Duration;

use common::*;
use funrun::model::{Job, JobStatus, NewJob, derived_id, now_ms};
use serde_json::{Value, json};

#[tokio::test]
async fn an_account_runs_eight_executions_at_once_and_accounts_share_fairly() {
    let h = Harness::new();
    let code = program(json!({"main": [{"sleep": 400}, ret(json!(1))]}));
    h.deploy_ok("alice", "p", &code).await;
    h.deploy_ok("bob", "p", &code).await;
    let mut ids = Vec::new();
    for n in 0..10 {
        ids.push((
            "alice",
            h.launch("alice", "p", "main", json!(n), &format!("a{n}"))
                .id,
        ));
        ids.push((
            "bob",
            h.launch("bob", "p", "main", json!(n), &format!("b{n}")).id,
        ));
    }
    h.engine.tick().await;
    let running = h.db.tx(|s| s.active_jobs()).unwrap();
    let count = |account: &str| {
        running
            .iter()
            .filter(|j| j.account == account && j.status == JobStatus::Running)
            .count()
    };
    assert_eq!(count("alice"), 8, "parallel executions per account");
    assert_eq!(count("bob"), 8);
    for (account, id) in ids {
        assert_eq!(h.settle(account, &id).await.status, JobStatus::Succeeded);
    }
    assert_eq!(
        h.engine.pool.process_count(),
        2,
        "one sandbox process per account"
    );
    h.close().await;
}

#[tokio::test]
async fn the_global_cap_serves_accounts_in_turn() {
    let h = Harness::with(|o| o.max_running = 2);
    let code = program(json!({"main": [{"sleep": 200}, ret(json!(1))]}));
    h.deploy_ok("alice", "p", &code).await;
    h.deploy_ok("bob", "p", &code).await;
    for n in 0..4 {
        h.launch("alice", "p", "main", json!(n), &format!("a{n}"));
    }
    for n in 0..4 {
        h.launch("bob", "p", "main", json!(n), &format!("b{n}"));
    }
    h.engine.tick().await;
    let accounts: BTreeSet<String> =
        h.db.tx(|s| s.active_jobs())
            .unwrap()
            .into_iter()
            .filter(|j| j.status == JobStatus::Running)
            .map(|j| j.account)
            .collect();
    assert_eq!(
        accounts,
        BTreeSet::from(["alice".to_string(), "bob".to_string()])
    );
    h.close().await;
}

#[tokio::test]
async fn a_grid_starts_jobs_and_waits_for_their_results() {
    let h = Harness::new();
    let code = program(json!({
        "main": [
            op_as("JobStart", json!({"function": "cell", "args": 1}), "a"),
            op_as("JobStart", json!({"function": "cell", "args": 2}), "b"),
            op_as("JobStart", json!({"function": "cell", "args": 3}), "c"),
            op_as("JobWait", json!({"ids": [var("a"), var("b"), var("c")]}), "results"),
            ret(json!({
                "statuses": [{"$get": [var("results"), 0]}, {"$get": [var("results"), 2]}],
                "sum": {"$add": [{"$add": [var("results.0.result"), var("results.1.result")]}, var("results.2.result")]},
            })),
        ],
        "cell": [{"sleep": 100}, ret(json!({"$mul": [arg(""), 10]}))],
    }));
    h.deploy_ok("alice", "grid", &code).await;
    let root = h.launch("alice", "grid", "main", json!(null), "grid");
    let done = h.settle_live("alice", &root.id).await;
    assert_eq!(done.status, JobStatus::Succeeded, "{:?}", done.error);
    let result = done.result.unwrap();
    assert_eq!(result["sum"], json!(60));
    assert_eq!(result["statuses"][0]["status"], "succeeded");
    // `JobRecord`: id, status, result | error, nothing else.
    let record = result["statuses"][1].as_object().unwrap();
    assert_eq!(
        record.keys().collect::<Vec<_>>(),
        ["id", "result", "status"]
    );
    assert_eq!(record["result"], json!(30));
    h.close().await;
}

#[tokio::test]
async fn a_wait_follows_continuations_and_times_out_with_a_snapshot() {
    let h = Harness::new();
    let code = program(json!({
        "chained": [
            op_as("JobStart", json!({"function": "step", "args": 0}), "a"),
            op_as("JobWait", json!({"ids": [var("a")]}), "r"),
            ret(var("r.0")),
        ],
        "step": [
            {"if": {"$lt": [arg(""), 2]}, "then": [
                op_as("Continue", json!({"args": {"$add": [arg(""), 1]}}), "n"),
                ret(var("n")),
            ]},
            ret(json!("end")),
        ],
        "impatient": [
            op_as("JobStart", json!({"function": "slow", "args": null}), "a"),
            op_as("JobWait", json!({"ids": [var("a")], "timeout_ms": 50}), "r"),
            ret(var("r.0.status")),
        ],
        "slow": [{"sleep": 1000}, ret(json!(null))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let chained = h.launch("alice", "p", "chained", json!(null), "chained");
    let chained = h.settle_live("alice", &chained.id).await;
    let last = chained.result.unwrap();
    assert_eq!(last["result"], json!("end"));
    assert_eq!(last["status"], "succeeded");
    let impatient = h.launch("alice", "p", "impatient", json!(null), "impatient");
    let impatient = h.settle_live("alice", &impatient.id).await;
    let status = impatient.result.unwrap();
    assert!(
        status == json!("queued") || status == json!("running"),
        "{status}"
    );
    h.close().await;
}

#[tokio::test]
async fn a_failed_parent_cancels_its_active_children() {
    let h = Harness::new();
    let code = program(json!({
        "main": [
            op_as("JobStart", json!({"function": "slow", "args": null}), "a"),
            op("JobWait", json!({"ids": [var("a")], "timeout_ms": 20})),
            {"throw": "nope"},
        ],
        "slow": [{"spin": true}],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let root = h.launch("alice", "p", "main", json!(null), "root");
    let root = h.settle_live("alice", &root.id).await;
    assert_eq!(root.status, JobStatus::Failed);
    h.engine.drain().await;
    let jobs = h.db.tx(|s| s.jobs(Some("alice"), None, 10)).unwrap();
    let child = jobs
        .iter()
        .find(|j| j.parent.as_deref() == Some(root.id.as_str()))
        .unwrap();
    assert_eq!(child.status, JobStatus::Cancelled);
    h.close().await;
}

#[tokio::test]
async fn waits_never_fill_every_slot_of_an_account() {
    let h = Harness::with(|o| o.account.parallel_executions = 2);
    let code = program(json!({
        "parent": [
            {"sleep": arg("delay")},
            {"let": "e", "value": null},
            op_as("JobStart", json!({"function": "child", "args": null}), "c"),
            {"try": [op("JobWait", json!({"ids": [var("c")]}))], "catch": "e"},
            {"if": var("e"), "then": [ret(var("e"))]},
            ret(json!("waited")),
        ],
        "child": [{"sleep": 50}, ret(json!(null))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let first = h.launch("alice", "p", "parent", json!({"delay": 0}), "first");
    let second = h.launch("alice", "p", "parent", json!({"delay": 150}), "second");
    let first = h.settle_live("alice", &first.id).await;
    let second = h.settle_live("alice", &second.id).await;
    assert_eq!(first.result, Some(json!("waited")));
    assert_eq!(second.result, Some(json!("job_wait_limit")));
    h.close().await;
}

#[tokio::test]
async fn state_is_limited_per_value_and_per_program() {
    let h = Harness::with(|o| {
        o.account.state_value_bytes = 1024;
        o.account.state_bytes_per_program = 4096;
    });
    let code = program(json!({
        "big": [op("StateSet", json!({"key": "v", "value": {"$repeat": ["x", 2000]}}))],
        "many": [
            {"repeat": 5, "steps": [
                op("StateSet", json!({"key": {"$concat": ["k", var("i")]}, "value": {"$repeat": ["x", 1000]}})),
            ]},
        ],
        "fits": [
            {"repeat": 3, "steps": [
                op("StateSet", json!({"key": {"$concat": ["k", var("i")]}, "value": {"$repeat": ["x", 1000]}})),
            ]},
            op("StateDelete", json!({"key": "k0"})),
            ret(json!("ok")),
        ],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let big = h.launch("alice", "p", "big", json!(null), "big");
    let big = h.settle("alice", &big.id).await;
    assert_eq!(big.error.unwrap().code, "state_value_too_large");
    let many = h.launch("alice", "p", "many", json!(null), "many");
    let many = h.settle("alice", &many.id).await;
    assert_eq!(many.error.unwrap().code, "state_too_large");
    let fits = h.launch("alice", "p", "fits", json!(null), "fits");
    assert_eq!(h.settle("alice", &fits.id).await.result, Some(json!("ok")));
    let state = h.db.tx(|s| s.state_all("alice", "p")).unwrap();
    assert_eq!(state.keys().cloned().collect::<Vec<_>>(), ["k1", "k2"]);
    let defaults = funrun::model::Options::default();
    assert_eq!(defaults.account.state_bytes_per_program, 32 * 1024 * 1024);
    assert_eq!(defaults.account.state_value_bytes, 1024 * 1024);
    assert_eq!(defaults.account.parallel_executions, 8);
    h.close().await;
}

#[tokio::test]
async fn parallel_executions_of_one_program_merge_their_state_per_key() {
    let h = Harness::new();
    let code = program(json!({
        "write": [{"sleep": 100}, op("StateSet", json!({"key": arg("key"), "value": arg("value")})), ret(json!(null))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let a = h.launch("alice", "p", "write", json!({"key": "a", "value": 1}), "a");
    let b = h.launch("alice", "p", "write", json!({"key": "b", "value": 2}), "b");
    h.engine.tick().await;
    assert_eq!(
        h.engine.running().len(),
        2,
        "same program, two executions at once"
    );
    h.settle("alice", &a.id).await;
    h.settle("alice", &b.id).await;
    let state = h.db.tx(|s| s.state_all("alice", "p")).unwrap();
    assert_eq!(serde_json::Value::Object(state), json!({"a": 1, "b": 2}));
    h.close().await;
}

#[tokio::test]
async fn a_crashed_sandbox_is_restarted_and_its_execution_retried() {
    let h = Harness::with(|o| o.account.retry_backoff_ms = 10);
    let code = program(json!({"main": [{"crashIfAttempt": 1}, ret(json!("second try"))]}));
    h.deploy_ok("alice", "p", &code).await;
    let job = h.launch("alice", "p", "main", json!(null), "crash");
    let job = h.settle("alice", &job.id).await;
    assert_eq!(job.result, Some(json!("second try")));
    assert_eq!(job.attempt, 2);
    assert_eq!(h.engine.pool.spawned.load(Ordering::Relaxed), 2);
    h.close().await;
}

#[tokio::test]
async fn time_spent_waiting_for_history_reads_does_not_count_in_the_wall_limit() {
    let h = Harness::with(|o| {
        o.exec.wall_ms = 300;
        o.kill_grace_ms = 200;
        o.account.retry_backoff_ms = 10;
    });
    let code = program(json!({
        // 1.5 s of reads under a 300 ms wall limit (+ 200 ms of grace).
        "reads": [{"readWait": 1_500}, ret(json!("read"))],
        // Reads, then a wait that counts: stopped ≈ 300 ms after the reads.
        "readsThenHang": [{"readWait": 1_000}, {"hang": true}],
        "sleeps": [{"sleep": 1_500}, ret(json!("late"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let started = std::time::Instant::now();
    let reads = h.launch("alice", "p", "reads", json!(null), "reads");
    let reads = h.settle("alice", &reads.id).await;
    assert_eq!(reads.result, Some(json!("read")), "{reads:?}");
    assert!(started.elapsed() >= Duration::from_millis(1_500));

    let started = std::time::Instant::now();
    let hang = h.launch("alice", "p", "readsThenHang", json!(null), "hang");
    let hang = h.settle("alice", &hang.id).await;
    assert_eq!(hang.error.unwrap().code, "execution_timeout");
    // Killed after 1 s of reads + 300 ms + 200 ms of grace (one attempt:
    // a limit is not retried), not at 500 ms.
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(1_400) && took < Duration::from_secs(4),
        "{took:?}"
    );

    // Any other wait counts, as before (the sandbox stops it itself).
    let started = std::time::Instant::now();
    let sleeps = h.launch("alice", "p", "sleeps", json!(null), "sleeps");
    let sleeps = h.settle("alice", &sleeps.id).await;
    assert_eq!(sleeps.error.unwrap().code, "wall_limit");
    assert!(started.elapsed() < Duration::from_millis(1_200));
    h.close().await;
}

#[tokio::test]
async fn a_flood_of_ops_from_one_execution_does_not_hold_back_the_read_waits_of_another() {
    // One socket per process: while the orchestrator answers the flood of
    // "flood" (paced ops), the reports of "reads" wait behind it.
    let h = Harness::with(|o| {
        o.exec.wall_ms = 1_000;
        o.kill_grace_ms = 300;
        o.ops_per_sec = 20;
    });
    let code = program(json!({
        // Reads 3 s (reported), then 300 unawaited ops: ~14 s to answer.
        "flood": [
            {"readWait": 3_000},
            {"repeat": 300, "steps": [{"fire": {"StateGet": {"key": "k"}}}]},
            ret(json!("fired")),
        ],
        // 0.7 s that counts, then 6 s of reads: it must end by itself at
        // 6.7 s, not be stopped at ≈ 3.6 s (1 s + the 2.3 s of reads known
        // when the flood starts + grace) while the flood holds its reports
        // back.
        "reads": [{"sleep": 700}, {"readWait": 6_000}, ret(json!("read"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let reads = h.launch("alice", "p", "reads", json!(null), "reads");
    let flood = h.launch("alice", "p", "flood", json!(null), "flood");
    let reads = h.settle("alice", &reads.id).await;
    assert_eq!(reads.result, Some(json!("read")), "{reads:?}");
    // The flooder gets no time for the stall it causes (stopped at ≈ 4.3 s).
    let flood = h.settle("alice", &flood.id).await;
    assert_eq!(flood.error.unwrap().code, "execution_timeout");
    h.close().await;
}

#[tokio::test]
async fn read_waits_given_back_to_the_wall_limit_are_capped() {
    let h = Harness::with(|o| {
        o.exec.wall_ms = 300;
        o.exec.read_wait_ms = 400;
        o.kill_grace_ms = 200;
    });
    let code = program(json!({ "reads": [{"readWait": 3_000}, ret(json!("read"))] }));
    h.deploy_ok("alice", "p", &code).await;
    let started = std::time::Instant::now();
    let reads = h.launch("alice", "p", "reads", json!(null), "reads");
    let reads = h.settle("alice", &reads.id).await;
    assert_eq!(reads.error.unwrap().code, "execution_timeout");
    // 300 + 400 + 200 ms, then the cancel's grace.
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(850) && took < Duration::from_millis(2_500),
        "{took:?}"
    );
    h.close().await;
}

#[tokio::test]
async fn an_unresponsive_sandbox_is_killed_past_the_wall_time() {
    let h = Harness::with(|o| {
        o.exec.wall_ms = 300;
        o.kill_grace_ms = 200;
        o.account.retry_backoff_ms = 10;
    });
    let code = program(json!({
        "stuck": [{"hang": true}],
        "spins": [{"spin": true}],
        "fine": [ret(json!("fine"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let stuck = h.launch("alice", "p", "stuck", json!(null), "stuck");
    let started = std::time::Instant::now();
    let stuck = h.settle("alice", &stuck.id).await;
    assert_eq!(stuck.status, JobStatus::Failed);
    assert_eq!(stuck.error.unwrap().code, "execution_timeout");
    assert!(started.elapsed() < Duration::from_secs(5));
    let spins = h.launch("alice", "p", "spins", json!(null), "spins");
    let spins = h.settle("alice", &spins.id).await;
    // The sandbox enforces its own wall limit first; either way it is a limit.
    assert_eq!(spins.error.unwrap().kind, funrun::error::Kind::Limit);
    let fine = h.launch("alice", "p", "fine", json!(null), "fine");
    assert_eq!(
        h.settle("alice", &fine.id).await.result,
        Some(json!("fine"))
    );
    assert!(
        h.engine.pool.spawned.load(Ordering::Relaxed) >= 2,
        "the stuck process was replaced"
    );
    h.close().await;
}

/// A process killed while its execution's `ctx.compute` call runs still
/// charges what the call reported so far (`FromSandbox::Progress`) to the
/// account's day: it no longer goes uncounted with the lost `Done`.
#[tokio::test]
async fn compute_time_reported_before_a_kill_is_charged() {
    let h = Harness::with(|o| {
        o.exec.wall_ms = 300;
        o.kill_grace_ms = 200;
        o.account.retry_backoff_ms = 10;
        o.account.retry_attempts = 0;
    });
    let code = program(json!({
        "stuck": [{"sleep": 100}, {"computeProgress": 250}, {"hang": true}],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let stuck = h.launch("alice", "p", "stuck", json!(null), "stuck");
    let stuck = h.settle("alice", &stuck.id).await;
    assert_eq!(stuck.status, JobStatus::Failed);
    let m = h.engine.db.read(|s| s.measurements("alice")).unwrap();
    assert!(m[0]["computeMs"].as_f64().unwrap() >= 250.0, "{m}");
    assert!(m[0]["computeCalls"].as_u64().unwrap() >= 1, "{m}");
    assert!(h.engine.db.read(|s| s.compute_ms_today("alice")).unwrap() >= 250.0);
    h.close().await;
}

#[tokio::test]
async fn a_sibling_killed_with_a_stuck_execution_is_retried() {
    let h = Harness::with(|o| {
        o.exec.wall_ms = 400;
        o.kill_grace_ms = 200;
        o.account.retry_backoff_ms = 10;
    });
    let code = program(json!({
        "stuck": [{"hang": true}],
        "sibling": [{"if": {"$lt": [{"$exec": "attempt"}, 2]}, "then": [{"sleep": 350}]}, ret(json!("done"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let stuck = h.launch("alice", "p", "stuck", json!(null), "stuck");
    h.until_running("alice", &stuck.id).await;
    let sibling = h.launch("alice", "p", "sibling", json!(null), "sibling");
    let sibling = h.settle("alice", &sibling.id).await;
    assert_eq!(sibling.result, Some(json!("done")));
    h.close().await;
}

#[tokio::test]
async fn a_leased_sandbox_is_never_reaped_and_wait_slots_come_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = pool_config(dir.path());
    config.idle_ms = 0;
    let pool = funrun::sandbox::Pool::new(config);
    let lease = pool.get("alice").await.unwrap();
    pool.reap_idle().await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(lease.is_alive(), "a process handed out is not reaped");
    drop(lease);
    pool.shutdown_all().await;

    // An execution cancelled while it waits gives its wait slot back.
    let h = Harness::with(|o| o.account.parallel_executions = 2);
    let code = program(json!({
        "waits": [
            op_as("JobStart", json!({"function": "slow", "args": arg("")}), "c"),
            op("JobWait", json!({"ids": [var("c")]})),
            ret(json!("waited")),
        ],
        "slow": [{"if": {"$eq": [arg(""), "fast"]}, "then": [ret(json!(null))]}, {"sleep": 3000}, ret(json!(null))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    for n in 0..3 {
        let job = h.launch("alice", "p", "waits", json!(n), &format!("w{n}"));
        h.until_running("alice", &job.id).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        h.engine.cancel("alice", &job.id).unwrap();
        h.engine.drain().await;
    }
    let last = h.launch("alice", "p", "waits", json!("fast"), "last");
    let last = h.settle_live("alice", &last.id).await;
    assert_eq!(last.result, Some(json!("waited")), "{:?}", last.error);
    h.close().await;
}

#[tokio::test]
async fn emit_never_revives_a_cancelled_execution() {
    let h = Harness::new();
    let code = program(json!({
        "main": [
            {"sleep": 300},
            op("Emit", json!({"value": "late"})),
            op("StateSet", json!({"key": "k", "value": 1})),
            ret(json!("done")),
        ],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let job = h.launch("alice", "p", "main", json!(null), "late");
    h.until_running("alice", &job.id).await;
    h.engine.cancel("alice", &job.id).unwrap();
    h.engine.drain().await;
    assert_eq!(
        h.job("alice", &job.id).unwrap().status,
        JobStatus::Cancelled
    );
    assert!(h.db.tx(|s| s.state_all("alice", "p")).unwrap().is_empty());
    h.close().await;
}

#[tokio::test]
async fn idle_sandboxes_are_stopped_and_restarted_on_demand() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = pool_config(dir.path());
    config.idle_ms = 0;
    let pool = funrun::sandbox::Pool::new(config);
    let sandbox = pool.get("alice").await.unwrap().sandbox.clone();
    assert!(sandbox.is_alive());
    pool.reap_idle().await;
    for _ in 0..100 {
        if !sandbox.is_alive() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!sandbox.is_alive());
    let again = pool.get("alice").await.unwrap();
    assert_ne!(again.pid, sandbox.pid);
    pool.shutdown_all().await;
}

fn children_of(h: &Harness, parent: &str) -> Vec<Job> {
    h.db.tx(|s| s.jobs(Some("alice"), None, 100))
        .unwrap()
        .into_iter()
        .filter(|j| j.parent.as_deref() == Some(parent))
        .collect()
}

#[tokio::test]
async fn child_ids_are_stable_across_a_crash_retry_of_the_parent() {
    let h = Harness::with(|o| o.account.retry_backoff_ms = 10);
    let code = program(json!({
        "main": [
            op_as("JobStart", json!({"function": "cell", "args": 1}), "a"),
            op_as("JobStart", json!({"function": "cell", "args": 2}), "b"),
            {"crashIfAttempt": 1},
            ret(json!([var("a"), var("b")])),
        ],
        "cell": [ret(json!({"$mul": [arg(""), 10]}))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let root = h.launch("alice", "p", "main", json!(null), "root");
    let expected = [
        derived_id(&root.id, "child:0"),
        derived_id(&root.id, "child:1"),
    ];
    // First attempt: both children are queued at once, then the sandbox crashes.
    h.engine.tick().await;
    h.engine.drain().await;
    let retried = h.job("alice", &root.id).unwrap();
    assert_eq!(retried.status, JobStatus::Queued, "a retry is pending");
    assert_eq!(retried.attempt, 1);
    let mut children = children_of(&h, &root.id);
    children.sort_by_key(|c| expected.iter().position(|id| *id == c.id));
    assert_eq!(
        children.iter().map(|c| c.id.clone()).collect::<Vec<_>>(),
        expected,
        "ids are parent id + rank, without the attempt"
    );
    assert!(
        children.iter().all(|c| c.status == JobStatus::Queued),
        "a pending retry does not cancel the children"
    );
    // Second attempt: the same calls get the same children back.
    let done = h.settle("alice", &root.id).await;
    assert_eq!(done.status, JobStatus::Succeeded, "{:?}", done.error);
    assert_eq!(done.attempt, 2);
    assert_eq!(done.result, Some(json!(expected)));
    assert_eq!(
        h.db.tx(|s| s.jobs(Some("alice"), None, 100)).unwrap().len(),
        3,
        "no duplicate child"
    );
    for (id, value) in expected.iter().zip([10, 20]) {
        let child = h.settle("alice", id).await;
        assert_eq!(child.result, Some(json!(value)));
        assert_eq!(child.attempt, 1);
    }
    h.close().await;
}

#[tokio::test]
async fn a_retry_starting_a_different_child_at_the_same_rank_gets_child_mismatch() {
    let h = Harness::with(|o| o.account.retry_backoff_ms = 10);
    let code = program(json!({
        "main": [
            {"let": "a", "value": null},
            {"let": "e", "value": null},
            // The args change from one attempt to the next.
            {"try": [op_as("JobStart", json!({"function": "cell", "args": {"$exec": "attempt"}}), "a")], "catch": "e"},
            {"crashIfAttempt": 1},
            ret(json!({"a": var("a"), "e": var("e")})),
        ],
        "cell": [ret(arg(""))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let root = h.launch("alice", "p", "main", json!(null), "root");
    let done = h.settle_live("alice", &root.id).await;
    assert_eq!(done.status, JobStatus::Succeeded, "{:?}", done.error);
    assert_eq!(done.attempt, 2);
    assert_eq!(done.result, Some(json!({"a": null, "e": "child_mismatch"})));
    let children = children_of(&h, &root.id);
    assert_eq!(children.len(), 1, "no second child");
    let child = h.settle("alice", &children[0].id).await;
    assert_eq!(
        child.result,
        Some(json!(1)),
        "the first attempt's child is kept"
    );
    h.close().await;
}

#[tokio::test]
async fn a_finished_child_is_not_rerun_after_the_parent_retries() {
    let h = Harness::with(|o| o.account.retry_backoff_ms = 10);
    let code = program(json!({
        "main": [
            op_as("JobStart", json!({"function": "cell", "args": 7}), "a"),
            op_as("JobWait", json!({"ids": [var("a")]}), "r"),
            {"crashIfAttempt": 1},
            ret(json!({"id": var("a"), "status": var("r.0.status"), "result": var("r.0.result")})),
        ],
        "cell": [ret(json!({"$mul": [arg(""), 10]}))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let root = h.launch("alice", "p", "main", json!(null), "root");
    let done = h.settle_live("alice", &root.id).await;
    assert_eq!(done.status, JobStatus::Succeeded, "{:?}", done.error);
    assert_eq!(done.attempt, 2);
    let child_id = derived_id(&root.id, "child:0");
    assert_eq!(
        done.result,
        Some(json!({"id": child_id, "status": "succeeded", "result": 70}))
    );
    let children = children_of(&h, &root.id);
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].status, JobStatus::Succeeded);
    assert_eq!(
        children[0].attempt, 1,
        "the finished child did not run again"
    );
    h.close().await;
}

#[tokio::test]
async fn children_are_cancelled_when_the_parent_fails_for_good() {
    let h = Harness::with(|o| o.account.retry_backoff_ms = 10);
    let code = program(json!({
        "main": [
            op_as("JobStart", json!({"function": "slow", "args": null}), "a"),
            op("JobWait", json!({"ids": [var("a")], "timeout_ms": 100})),
            {"if": {"$lt": [{"$exec": "attempt"}, 2]}, "then": [{"crash": true}]},
            {"throw": "nope"},
        ],
        "slow": [{"spin": true}],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let root = h.launch("alice", "p", "main", json!(null), "root");
    let failed = h.settle_live("alice", &root.id).await;
    assert_eq!(failed.status, JobStatus::Failed);
    assert_eq!(
        failed.attempt, 2,
        "the crash was retried, the throw was not"
    );
    let children = children_of(&h, &root.id);
    assert_eq!(children.len(), 1, "the retry found the same child");
    assert_eq!(children[0].status, JobStatus::Cancelled);
    // A child still running is stopped at the next round.
    h.engine.tick().await;
    h.engine.drain().await;
    assert!(h.engine.running().is_empty());
    assert_eq!(
        h.job("alice", &children[0].id).unwrap().status,
        JobStatus::Cancelled
    );
    h.close().await;
}

/// Queues a subscription delivery job directly (what `Events` does).
fn batch(h: &Harness, version: &str, subscription: &str, n: i64) -> Job {
    let job = Job::queued(
        NewJob {
            account: "alice".into(),
            program: "p".into(),
            version: version.into(),
            function: "batch".into(),
            args: json!({"n": n}),
            subscription: Some(subscription.into()),
            ..Default::default()
        },
        now_ms(),
    );
    h.db.tx(|s| s.put_job(&job)).unwrap();
    job
}

/// `(executionId, kind)` of the stream events of `ids`, without `queued`.
fn timeline(h: &Harness, ids: &[&str]) -> Vec<(String, String)> {
    let stream = h.db.tx(|s| s.stream("alice", Some(0), 1000)).unwrap();
    stream["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| ids.contains(&e["executionId"].as_str().unwrap()))
        .filter(|e| e["kind"] != "queued")
        .map(|e| {
            (
                e["executionId"].as_str().unwrap().to_string(),
                e["kind"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

#[tokio::test]
async fn subscription_batches_wait_for_each_other_while_other_jobs_stay_parallel() {
    let h = Harness::new();
    let code = program(json!({
        "batch": [{"sleep": 300}, ret(arg("n"))],
        "manual": [{"sleep": 300}, ret(json!(null))],
    }));
    let deployed = h.deploy_ok("alice", "p", &code).await;
    let version = deployed["version"].as_str().unwrap();
    let s0 = batch(&h, version, "s", 0);
    let s1 = batch(&h, version, "s", 1);
    let t0 = batch(&h, version, "t", 0);
    let m0 = h.launch("alice", "p", "manual", json!(0), "m0");
    let m1 = h.launch("alice", "p", "manual", json!(1), "m1");
    h.engine.tick().await;
    let running: BTreeSet<String> = h.engine.running().into_iter().collect();
    assert_eq!(
        running,
        BTreeSet::from([s0.id.clone(), t0.id.clone(), m0.id.clone(), m1.id.clone()]),
        "one batch per subscription; other subscriptions and launches run in parallel"
    );
    let done = h.settle_live("alice", &s1.id).await;
    assert_eq!(done.status, JobStatus::Succeeded);
    assert_eq!(
        timeline(&h, &[&s0.id, &s1.id]),
        [
            (s0.id.clone(), "running".to_string()),
            (s0.id.clone(), "succeeded".to_string()),
            (s1.id.clone(), "running".to_string()),
            (s1.id.clone(), "succeeded".to_string()),
        ]
    );
    for id in [&t0.id, &m0.id, &m1.id] {
        h.settle_live("alice", id).await;
    }
    h.close().await;
}

#[tokio::test]
async fn a_subscription_batch_keeps_its_place_through_retries_and_continuations() {
    let h = Harness::with(|o| o.account.retry_backoff_ms = 100);
    let code = program(json!({
        "batch": [
            {"if": {"$eq": [arg("n"), 0]}, "then": [{"crashIfAttempt": 1}]},
            {"if": {"$eq": [arg("n"), 1]}, "then": [
                op_as("Continue", json!({"args": {"n": 10}}), "c"),
                ret(var("c")),
            ]},
            {"sleep": 50},
            ret(arg("n")),
        ],
    }));
    let deployed = h.deploy_ok("alice", "p", &code).await;
    let version = deployed["version"].as_str().unwrap();
    let j0 = batch(&h, version, "s", 0);
    let j1 = batch(&h, version, "s", 1);
    let j2 = batch(&h, version, "s", 2);
    let c1 = derived_id(&j1.id, "continue");
    let done = h.settle_live("alice", &j2.id).await;
    assert_eq!(done.status, JobStatus::Succeeded);
    let ended: Vec<Value> = [&j0.id, &c1]
        .iter()
        .map(|id| h.job("alice", id).unwrap().result.unwrap())
        .collect();
    assert_eq!(ended, [json!(0), json!(10)]);
    let at = |id: &String, kind: &str| (id.clone(), kind.to_string());
    assert_eq!(
        timeline(&h, &[&j0.id, &j1.id, &c1, &j2.id]),
        [
            at(&j0.id, "running"),
            // Crashed: the retry waits its backoff, and the next batch waits for it.
            at(&j0.id, "running"),
            at(&j0.id, "succeeded"),
            at(&j1.id, "running"),
            at(&j1.id, "continued"),
            // The continuation is created after j2 but runs before it.
            at(&c1, "running"),
            at(&c1, "succeeded"),
            at(&j2.id, "running"),
            at(&j2.id, "succeeded"),
        ]
    );
    h.close().await;
}

/// An execution's share of the daily `ctx.compute` budget is reserved at its
/// first call (`HostOp::ComputeAllowance`), not when it starts: executions
/// that never compute (here sleeping, as in `ctx.jobs.wait` or a
/// subscription handler) hold none, and a compute call gets its full cap.
#[tokio::test]
async fn executions_that_never_compute_hold_no_compute_budget() {
    let h = Harness::with(|o| {
        o.exec.compute_ms = 1_000;
        o.account.compute_daily_ms = 2_000;
        o.account.parallel_executions = 8;
    });
    let code = program(json!({
        "idle": [{"sleep": 1500}, ret(json!("idle"))],
        "computes": [{"op": "ComputeAllowance", "as": "g"}, ret(var("g"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let idle: Vec<_> = (0..3)
        .map(|n| h.launch("alice", "p", "idle", json!(n), &format!("i{n}")))
        .collect();
    for job in &idle {
        h.until_running("alice", &job.id).await;
    }
    // Before: 3 × 1 s held at their start, so nothing left for a computer.
    assert_eq!(h.engine.compute_held("alice"), 0);
    let c = h.launch("alice", "p", "computes", json!(null), "c");
    let c = h.settle_live("alice", &c.id).await;
    assert_eq!(c.result, Some(json!({"ms": 1000})), "{:?}", c.error);
    for job in &idle {
        assert_eq!(
            h.settle_live("alice", &job.id).await.status,
            JobStatus::Succeeded
        );
    }
    assert_eq!(h.engine.compute_held("alice"), 0, "released at the end");
    h.close().await;
}

/// Budget only held by the account's other executions computing: a short
/// retry and a message that says so; the day used up: until 00:00 UTC.
#[tokio::test]
async fn compute_budget_held_by_others_is_not_reported_as_used() {
    let h = Harness::with(|o| {
        o.exec.compute_ms = 1_000;
        o.account.compute_daily_ms = 1_000;
        o.account.parallel_executions = 4;
    });
    let code = program(json!({
        "holds": [{"op": "ComputeAllowance", "as": "g"}, {"sleep": 3000}, ret(var("g"))],
        "computes": [{"op": "ComputeAllowance", "as": "g"}, {"op": "ComputeAllowance", "as": "again"}, ret(json!([var("g"), var("again")]))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let holder = h.launch("alice", "p", "holds", json!(null), "h");
    h.until_running("alice", &holder.id).await;
    for _ in 0..300 {
        if h.engine.compute_held("alice") > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(h.engine.compute_held("alice"), 1_000);
    let c = h.launch("alice", "p", "computes", json!(null), "c1");
    let c = h.settle_live("alice", &c.id).await;
    let got = c.result.expect("result");
    let refused = &got[0]["refused"];
    assert_eq!(got[0]["ms"], 0, "{got}");
    assert_eq!(refused["code"], "compute_limit", "{got}");
    assert_eq!(refused["retry_after_ms"], 5000, "{got}");
    let message = refused["message"].as_str().unwrap();
    assert!(
        message.contains("reserved by its other executions") && !message.contains("00:00"),
        "{got}"
    );
    h.engine.cancel("alice", &holder.id).unwrap();
    h.settle_live("alice", &holder.id).await;
    // Released when its attempt ends (the cancel is recorded first).
    h.engine.drain().await;
    assert_eq!(h.engine.compute_held("alice"), 0);
    // Free again: granted, and the same grant when asked twice.
    let c = h.launch("alice", "p", "computes", json!(null), "c2");
    let got = h.settle_live("alice", &c.id).await.result.unwrap();
    assert_eq!(got, json!([{"ms": 1000}, {"ms": 1000}]));
    // The day used up.
    h.db.tx(|s| s.measure_compute("alice", now_ms(), 1_000.0, 0))
        .unwrap();
    let c = h.launch("alice", "p", "computes", json!(null), "c3");
    let got = h.settle_live("alice", &c.id).await.result.unwrap();
    let refused = &got[0]["refused"];
    assert!(
        refused["message"].as_str().unwrap().contains("00:00 UTC")
            && refused["retry_after_ms"].as_u64().unwrap() > 5000,
        "{got}"
    );
    h.close().await;
}

/// The share is given back however the execution ends: cancelled while it
/// holds it, or its sandbox process crashing.
#[tokio::test]
async fn compute_budget_is_released_on_cancel_and_crash() {
    let h = Harness::with(|o| {
        o.exec.compute_ms = 1_000;
        o.account.compute_daily_ms = 10_000;
        o.account.retry_attempts = 0;
        o.account.retry_backoff_ms = 10;
    });
    let code = program(json!({
        "holds": [{"op": "ComputeAllowance"}, {"sleep": 5000}, ret(json!(null))],
        "crashes": [{"op": "ComputeAllowance"}, {"sleep": 200}, {"crash": true}],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let until_held = || async {
        for _ in 0..300 {
            if h.engine.compute_held("alice") > 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("never reserved");
    };
    let job = h.launch("alice", "p", "holds", json!(null), "h");
    h.until_running("alice", &job.id).await;
    until_held().await;
    h.engine.cancel("alice", &job.id).unwrap();
    assert_eq!(
        h.settle_live("alice", &job.id).await.status,
        JobStatus::Cancelled
    );
    h.engine.drain().await;
    assert_eq!(h.engine.compute_held("alice"), 0, "released on cancel");
    let job = h.launch("alice", "p", "crashes", json!(null), "c");
    h.until_running("alice", &job.id).await;
    until_held().await;
    assert_eq!(
        h.settle_live("alice", &job.id).await.status,
        JobStatus::Failed
    );
    assert_eq!(h.engine.compute_held("alice"), 0, "released on crash");
    h.close().await;
}
