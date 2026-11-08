//! SDK 0.2 behaviour and the sandbox pool: parallel executions, grids with
//! `ctx.jobs.wait`, state limits, crashes, unresponsive sandboxes.
mod common;

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::time::Duration;

use common::*;
use funrun::model::JobStatus;
use serde_json::json;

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
async fn a_failed_parent_cancels_the_children_it_released() {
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
