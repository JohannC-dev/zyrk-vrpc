//! Port of `functions-runtime/src/tests/engine.test.ts`, adapted to SDK 0.2.
mod common;

use common::*;
use funrun::model::{JobStatus, completion_id};
use serde_json::{Value, json};

#[tokio::test]
async fn deployment_reads_composition_and_persistent_state_work_across_calls() {
    let h = Harness::new();
    let code = program(json!({
        "helper": [ret(json!({"$mul": [arg(""), 2]}))],
        "main": [
            {"read": 4096},
            {"invoke": "helper", "args": 7, "as": "value"},
            op("StateSet", json!({"key": "last", "value": var("value")})),
            ret(var("value")),
        ],
        "read": [op_as("StateGet", json!({"key": "last"}), "v"), ret(var("v"))],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let first = h.launch("alice", "analysis", "main", json!(null), "first");
    let again = h.launch("alice", "analysis", "main", json!(null), "first");
    assert_eq!(again.id, first.id, "requestId is idempotent");
    let result = h.settle("alice", &first.id).await;
    assert_eq!(result.status, JobStatus::Succeeded);
    assert_eq!(result.result, Some(json!(14)));
    assert!(result.usage.read_bytes > 0);
    assert_eq!(result.usage.rpc_calls, 1);
    let second = h.launch("alice", "analysis", "read", json!(null), "second");
    let second = h.settle("alice", &second.id).await;
    assert_eq!(second.result, Some(json!(14)));
    h.close().await;
}

#[tokio::test]
async fn state_commits_only_when_the_parent_succeeds_and_a_failed_parent_cancels_its_children() {
    let h = Harness::new();
    let code = program(json!({
        "broken": [
            op("StateSet", json!({"key": "bad", "value": true})),
            op("JobStart", json!({"function": "child", "args": null})),
            {"throw": "bad input"},
        ],
        "main": [
            op_as("JobStart", json!({"function": "child", "args": 21, "on_complete": "complete"}), "id"),
            ret(var("id")),
        ],
        "child": [ret(json!({"$mul": [arg(""), 2]}))],
        "complete": [
            op_as("JobResult", json!({"id": arg("executionId")}), "r"),
            op("StateSet", json!({"key": "answer", "value": var("r.result")})),
            ret(var("r.result")),
        ],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let broken = h.launch("alice", "analysis", "broken", json!(null), "broken");
    let broken = h.settle("alice", &broken.id).await;
    assert_eq!(broken.status, JobStatus::Failed);
    assert_eq!(broken.attempt, 1);
    assert_eq!(broken.error.as_ref().unwrap().code, "user_error");
    let state = h.db.tx(|s| s.state_all("alice", "analysis")).unwrap();
    assert!(state.is_empty());
    // Children are queued at once; a parent that fails for good cancels them.
    let jobs = h.db.tx(|s| s.jobs(Some("alice"), None, 100)).unwrap();
    assert_eq!(jobs.len(), 2);
    let child = jobs.iter().find(|j| j.id != broken.id).unwrap();
    assert_eq!(child.parent.as_deref(), Some(broken.id.as_str()));
    assert_eq!(child.status, JobStatus::Cancelled);

    let parent = h.launch("alice", "analysis", "main", json!(null), "parent");
    let parent = h.settle("alice", &parent.id).await;
    assert_eq!(parent.status, JobStatus::Succeeded);
    let child = parent.result.unwrap().as_str().unwrap().to_string();
    let child_job = h.settle("alice", &child).await;
    assert_eq!(child_job.result, Some(json!(42)));
    assert_eq!(child_job.parent.as_deref(), Some(parent.id.as_str()));
    assert_eq!(child_job.workflow, parent.id);
    let completed = h.settle("alice", &completion_id(&child)).await;
    assert_eq!(completed.status, JobStatus::Succeeded);
    assert_eq!(
        h.db.tx(|s| s.state_get("alice", "analysis", "answer"))
            .unwrap(),
        Some(json!(42))
    );
    h.close().await;
}

#[tokio::test]
async fn infrastructure_failures_retry_twice_while_program_errors_do_not() {
    let h = Harness::with(|o| o.account.retry_backoff_ms = 10);
    let code = program(json!({
        "crashes": [{"crash": true}],
        "throws": [{"throw": "no"}],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let crashing = h.launch("alice", "analysis", "crashes", json!(null), "c");
    let crashed = h.settle("alice", &crashing.id).await;
    assert_eq!(crashed.status, JobStatus::Failed);
    assert_eq!(crashed.attempt, 3);
    let error = crashed.error.unwrap();
    assert_eq!(error.kind, funrun::error::Kind::Infrastructure);
    assert_eq!(error.code, "sandbox_crashed");
    let throwing = h.launch("alice", "analysis", "throws", json!(null), "t");
    let thrown = h.settle("alice", &throwing.id).await;
    assert_eq!(thrown.attempt, 1);
    assert_eq!(thrown.error.unwrap().kind, funrun::error::Kind::Program);
    h.close().await;
}

#[tokio::test]
async fn program_faults_can_be_caught_by_guest_code_and_otherwise_fail_with_their_code() {
    let h = Harness::new();
    let code = program(json!({
        "caught": [
            {"try": [op("JobResult", json!({"id": "missing"}))], "catch": "e"},
            ret(var("e")),
        ],
        "uncaught": [op("JobResult", json!({"id": "missing"}))],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let caught = h.launch("alice", "analysis", "caught", json!(null), "a");
    let caught = h.settle("alice", &caught.id).await;
    assert_eq!(caught.result, Some(json!("execution_not_found")));
    assert_eq!(caught.usage.rpc_calls, 1);
    let uncaught = h.launch("alice", "analysis", "uncaught", json!(null), "b");
    let uncaught = h.settle("alice", &uncaught.id).await;
    assert_eq!(uncaught.status, JobStatus::Failed);
    assert_eq!(uncaught.error.unwrap().code, "execution_not_found");
    h.close().await;
}

#[tokio::test]
async fn output_cap_includes_logs_and_acknowledgement_removes_results_and_inputs() {
    let h = Harness::new();
    let code = program(json!({
        "large": [
            op("Log", json!({"value": {"$repeat": ["x", 40000]}})),
            ret(json!({"$repeat": ["y", 40000]})),
        ],
        "small": [ret(json!({"secret": "result"}))],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let large = h.launch("alice", "analysis", "large", json!(null), "large");
    let large = h.settle("alice", &large.id).await;
    assert_eq!(large.status, JobStatus::Failed);
    assert_eq!(large.error.unwrap().kind, funrun::error::Kind::Limit);
    let small = h.launch(
        "alice",
        "analysis",
        "small",
        json!({"secret": "input"}),
        "small",
    );
    let small = h.settle("alice", &small.id).await;
    h.engine.acknowledge("alice", &small.id).unwrap();
    let stored = h.job("alice", &small.id).unwrap();
    assert_eq!(stored.status, JobStatus::Acknowledged);
    assert!(!stored.to_value().to_string().contains("\"secret\""));
    assert!(h.job("bob", &small.id).is_none());
    assert!(h.engine.acknowledge("bob", &small.id).is_err());
    h.close().await;
}

#[tokio::test]
async fn expiry_removes_results_from_the_persistent_record() {
    let h = Harness::new();
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [ret(json!({"secret": "old"}))]})),
    )
    .await;
    let job = h.launch("alice", "analysis", "main", json!(null), "expiry");
    let job = h.settle("alice", &job.id).await;
    let ttl = h.engine.options.account.result_ttl_ms as i64;
    h.db.tx(|s| s.expire(funrun::model::now_ms() + ttl + 1))
        .unwrap();
    let stored = h.job("alice", &job.id).unwrap();
    assert_eq!(stored.status, JobStatus::Expired);
    assert!(!stored.to_value().to_string().contains("\"secret\""));
    h.close().await;
}

#[tokio::test]
async fn subscriptions_catch_up_with_a_bounded_gap_and_deliver_through_user_code() {
    let h = Harness::new();
    let code = program_with(
        json!({"main": [ret(arg(""))]}),
        json!({"subscriptions": {"trades": {"function": "main", "trigger": {"kind": "trade"}, "recovery": "replay", "maxReplayEvents": 2}}}),
    );
    h.deploy_ok("alice", "analysis", &code).await;
    {
        let mut state = h.upstream.state();
        state.market = (1..=5)
            .map(funrun::testing::FakeUpstream::market_event)
            .collect();
    }
    h.events.tick(funrun::model::now_ms()).await;
    let active = h.db.tx(|s| s.active_jobs()).unwrap();
    assert_eq!(active.len(), 1);
    let result = h.settle("alice", &active[0].id).await;
    assert_eq!(result.status, JobStatus::Succeeded);
    let events = result.result.unwrap()["events"].as_array().unwrap().clone();
    assert_eq!(events.len(), 3);
    assert_eq!(
        events[0],
        json!({"kind": "gap", "reason": "replay_limit", "after": 0, "resumeAfter": 3})
    );
    assert_eq!(result.subscription.as_deref(), Some("trades"));
    let subs = h.db.tx(|s| s.subscriptions("alice", "analysis")).unwrap();
    assert_eq!(subs[0].cursor, 5);
    h.events.tick(funrun::model::now_ms()).await;
    assert_eq!(
        h.db.tx(|s| s.jobs(Some("alice"), None, 100)).unwrap().len(),
        1
    );
    h.close().await;
}

#[tokio::test]
async fn cancellation_rolls_back_state_and_cancels_children() {
    let h = Harness::new();
    let code = program(json!({
        "main": [
            op("StateSet", json!({"key": "bad", "value": true})),
            op("JobStart", json!({"function": "main", "args": null})),
            {"spin": true},
        ],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let job = h.launch("alice", "analysis", "main", json!(null), "cancel");
    h.until_running("alice", &job.id).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    h.engine.cancel("alice", &job.id).unwrap();
    h.engine.drain().await;
    assert_eq!(
        h.job("alice", &job.id).unwrap().status,
        JobStatus::Cancelled
    );
    assert!(
        h.db.tx(|s| s.state_all("alice", "analysis"))
            .unwrap()
            .is_empty()
    );
    let jobs = h.db.tx(|s| s.jobs(Some("alice"), None, 100)).unwrap();
    assert_eq!(jobs.len(), 2);
    assert!(jobs.iter().all(|j| j.status == JobStatus::Cancelled));
    h.close().await;
}

#[tokio::test]
async fn tenant_state_and_results_are_isolated() {
    let h = Harness::new();
    let code = program(json!({
        "main": [ret(arg(""))],
        "get": [op_as("JobResult", json!({"id": arg("")}), "r"), ret(var("r"))],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    h.deploy_ok("bob", "analysis", &code).await;
    let secret = h.launch("alice", "analysis", "main", json!("private"), "secret");
    let secret = h.settle("alice", &secret.id).await;
    let steal = h.launch("bob", "analysis", "get", json!(secret.id), "steal");
    let stolen = h.settle("bob", &steal.id).await;
    assert_eq!(stolen.status, JobStatus::Failed);
    assert!(!stolen.to_value().to_string().contains("private"));
    h.close().await;
}

#[tokio::test]
async fn a_restarted_service_retries_the_interrupted_attempt_with_its_pinned_version() {
    let h = Harness::new();
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [ret(json!(42))]})),
    )
    .await;
    let job = h.launch("alice", "analysis", "main", json!(null), "restart");
    let mut running = job.clone();
    running.status = JobStatus::Running;
    running.started_at = Some(funrun::model::now_ms());
    running.attempt = 1;
    h.db.tx(|s| s.put_job(&running)).unwrap();
    let recovered = h.restart().unwrap();
    let result = settle_on(&recovered, &h.db, "alice", &job.id).await;
    assert_eq!(result.status, JobStatus::Succeeded);
    assert_eq!(result.attempt, 2);
    recovered.stop().await;
    h.close().await;
}

#[tokio::test]
async fn restart_recovery_rolls_back_a_terminal_failure_if_its_completion_cannot_be_queued() {
    let h = Harness::new();
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [ret(json!(42))], "complete": [ret(json!(null))]})),
    )
    .await;
    let job = h
        .engine
        .launch(
            "alice",
            "analysis",
            funrun::engine::Launch {
                function: "main".into(),
                args: json!(null),
                on_complete: Some("complete".into()),
            },
            "restart-failure",
        )
        .unwrap();
    let mut running = job.clone();
    running.status = JobStatus::Running;
    running.started_at = Some(funrun::model::now_ms());
    running.attempt = 3;
    h.db.tx(|s| s.put_job(&running)).unwrap();
    let before = h.db.tx(|s| s.stream("alice", Some(0), 50)).unwrap();
    h.db.exec_batch(
        "CREATE TRIGGER reject_completion BEFORE INSERT ON jobs WHEN NEW.id LIKE '%:completion' BEGIN SELECT RAISE(ABORT, 'completion rejected'); END",
    )
    .unwrap();
    let error = h.restart().err().expect("recovery must fail");
    assert!(error.to_string().contains("completion rejected"));
    assert_eq!(h.job("alice", &job.id).unwrap().status, JobStatus::Running);
    assert_eq!(h.db.tx(|s| s.stream("alice", Some(0), 50)).unwrap(), before);
    h.db.exec_batch("DROP TRIGGER reject_completion").unwrap();
    let recovered = h.restart().unwrap();
    assert_eq!(h.job("alice", &job.id).unwrap().status, JobStatus::Failed);
    assert_eq!(
        h.job("alice", &completion_id(&job.id)).unwrap().status,
        JobStatus::Queued
    );
    recovered.stop().await;
    h.close().await;
}

#[tokio::test]
async fn a_long_search_continues_chunk_by_chunk_while_keeping_only_its_position() {
    let h = Harness::new();
    let code = program(json!({
        "main": [
            {"read": 1000},
            {"if": {"$eq": [arg("cursor"), 4]}, "then": [ret(json!({"exitMs": 86_400_000, "price": 80}))]},
            op_as("Continue", json!({"args": {"cursor": {"$add": [arg("cursor"), 1]}}}), "next"),
            ret(var("next")),
        ],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let root = h.launch(
        "alice",
        "analysis",
        "main",
        json!({"cursor": 0}),
        "long-history",
    );
    let mut result = h.settle("alice", &root.id).await;
    while result.status == JobStatus::Continued {
        let next = result.next_execution_id.clone().unwrap();
        result = h.settle("alice", &next).await;
    }
    assert_eq!(result.status, JobStatus::Succeeded);
    assert_eq!(
        result.result,
        Some(json!({"exitMs": 86_400_000, "price": 80}))
    );
    assert_eq!(result.workflow, root.id);
    let usage = h.db.tx(|s| s.workflow_usage(&root.id)).unwrap();
    assert_eq!(usage.attempts, 5);
    assert_eq!(usage.reads, 5000);
    h.engine.acknowledge("alice", &root.id).unwrap();
    assert_eq!(
        h.job("alice", &result.id).unwrap().status,
        JobStatus::Acknowledged
    );
    h.close().await;
}

#[tokio::test]
async fn continuations_share_the_total_read_budget() {
    let h = Harness::with(|o| o.account.workflow_read_bytes = 150);
    let code = program(json!({
        "main": [{"read": 80}, op_as("Continue", json!({"args": arg("")}), "n"), ret(var("n"))],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let root = h.launch("alice", "analysis", "main", json!(null), "budget");
    let mut result = h.settle("alice", &root.id).await;
    while result.status == JobStatus::Continued {
        let next = result.next_execution_id.clone().unwrap();
        result = h.settle("alice", &next).await;
    }
    assert_eq!(result.status, JobStatus::Failed);
    let error = result.error.unwrap();
    assert_eq!(error.kind, funrun::error::Kind::Limit);
    assert_eq!(error.code, "read_limit");
    assert_eq!(result.attempt, 1);
    assert_eq!(h.db.tx(|s| s.workflow_usage(&root.id)).unwrap().attempts, 2);
    h.close().await;
}

#[tokio::test]
async fn cancelling_the_original_execution_also_stops_its_queued_continuation() {
    let h = Harness::new();
    let code = program(json!({
        "main": [op_as("Continue", json!({"args": arg("")}), "n"), ret(var("n"))],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let root = h.launch(
        "alice",
        "analysis",
        "main",
        json!(null),
        "cancel-continuation",
    );
    let continued = h.settle("alice", &root.id).await;
    assert_eq!(continued.status, JobStatus::Continued);
    h.engine.cancel("alice", &root.id).unwrap();
    h.engine.tick().await;
    let next = continued.next_execution_id.unwrap();
    assert_eq!(h.job("alice", &next).unwrap().status, JobStatus::Cancelled);
    assert_eq!(h.db.tx(|s| s.workflow_usage(&root.id)).unwrap().attempts, 1);
    h.close().await;
}

#[tokio::test]
async fn the_private_stream_carries_events_replay_cursors_and_redaction() {
    let h = Harness::new();
    let code = program(json!({
        "main": [
            op("Emit", json!({"value": {"stage": "sensitive-progress"}})),
            ret(json!({"answer": "sensitive-result"})),
        ],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let root = h.launch("alice", "analysis", "main", json!(null), "stream");
    h.settle("alice", &root.id).await;
    let stream =
        h.db.tx(|s| s.stream("alice", Some(0), 50))
            .unwrap()
            .to_string();
    assert!(stream.contains("sensitive-progress"));
    assert!(stream.contains("sensitive-result"));
    assert!(stream.contains("\"emitted\""));
    let other =
        h.db.tx(|s| s.stream("bob", Some(0), 50))
            .unwrap()
            .to_string();
    assert!(!other.contains("sensitive"));
    h.engine.acknowledge("alice", &root.id).unwrap();
    let stream =
        h.db.tx(|s| s.stream("alice", Some(0), 50))
            .unwrap()
            .to_string();
    assert!(!stream.contains("sensitive"));
    let ttl = h.engine.options.account.result_ttl_ms as i64;
    h.db.tx(|s| s.expire(funrun::model::now_ms() + ttl + 1))
        .unwrap();
    let stream = h.db.tx(|s| s.stream("alice", Some(0), 50)).unwrap();
    assert_eq!(stream["gap"], json!(true));
    h.close().await;
}

#[tokio::test]
async fn small_repeated_stream_messages_cannot_bypass_the_output_cap() {
    let h = Harness::new();
    let code = program(json!({
        "main": [{"repeat": 1000, "steps": [op("Emit", json!({"value": null}))]}, ret(json!(null))],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let job = h.launch("alice", "analysis", "main", json!(null), "stream-limit");
    let job = h.settle("alice", &job.id).await;
    assert_eq!(job.status, JobStatus::Failed);
    assert_eq!(job.error.unwrap().code, "output_limit");
    assert_eq!(job.attempt, 1);
    h.close().await;
}

#[tokio::test]
async fn a_slow_permission_lookup_for_one_account_does_not_stall_the_others() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let h = Harness::with(|o| o.verdict_schedule_ms = 200);
    let code = program(json!({"main": [ret(json!(1))]}));
    h.deploy_ok("alice", "p", &code).await;
    h.deploy_ok("bob", "p", &code).await;
    let a = h.launch("alice", "p", "main", json!(null), "a");
    let b = h.launch("bob", "p", "main", json!(null), "b");
    // The first lookup of the round hangs until released.
    let release = Arc::new(tokio::sync::Notify::new());
    let first = Arc::new(AtomicBool::new(true));
    let (r, f) = (release.clone(), first.clone());
    h.upstream.set_allowed_hook(Some(Arc::new(move || {
        let (r, block) = (r.clone(), f.swap(false, Ordering::SeqCst));
        Box::pin(async move {
            if block {
                r.notified().await;
            }
        })
    })));
    let started = std::time::Instant::now();
    h.engine.tick().await;
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "the round did not wait for the slow lookup"
    );
    h.engine.drain().await;
    let statuses = [
        h.job("alice", &a.id).unwrap().status,
        h.job("bob", &b.id).unwrap().status,
    ];
    assert!(
        statuses.contains(&JobStatus::Succeeded) && statuses.contains(&JobStatus::Queued),
        "{statuses:?}"
    );
    release.notify_one();
    h.upstream.set_allowed_hook(None);
    for (account, id) in [("alice", &a.id), ("bob", &b.id)] {
        assert_eq!(h.settle(account, id).await.status, JobStatus::Succeeded);
    }
    h.close().await;
}
/// Runs scheduling rounds until `ok` or the deadline.
async fn rounds(h: &Harness, secs: u64, mut ok: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(secs);
    while !ok() {
        assert!(tokio::time::Instant::now() < deadline, "not in {secs} s");
        h.engine.tick().await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn an_account_that_keeps_the_only_sandbox_busy_gives_it_up_to_another() {
    let h = Harness::with_pool(
        |o| o.exec.wall_ms = 20_000,
        |p| {
            p.max_processes = 1;
            p.hold_ms = 300;
        },
    );
    let code = program(json!({
        "long": [{"sleep": 1_500}, ret(json!("long"))],
        "quick": [ret(json!("ok"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    h.deploy_ok("bob", "p", &code).await;
    let long = h.launch("alice", "p", "long", json!(null), "long");
    rounds(&h, 5, || h.engine.running().contains(&long.id)).await;
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    let quick = h.launch("bob", "p", "quick", json!(null), "quick");
    // Bob waits: Alice's process drains, starting nothing new of hers.
    rounds(&h, 5, || {
        h.engine
            .monitor
            .incidents()
            .iter()
            .any(|e| e.kind == "sandbox_draining")
    })
    .await;
    let later = h.launch("alice", "p", "quick", json!(null), "later");
    // (Not `settle`: it waits for every running attempt.)
    let job = |a: &str, id: &str| h.db.read(|s| s.job(a, id)).unwrap().unwrap();
    rounds(&h, 10, || !job("bob", &quick.id).status.is_active()).await;
    let bob = job("bob", &quick.id);
    assert_eq!(bob.status, JobStatus::Succeeded, "{bob:?}");
    // Alice's execution was not stopped nor started again: it finished,
    // before Bob got the process.
    let alice = job("alice", &long.id);
    assert_eq!(alice.status, JobStatus::Succeeded, "{alice:?}");
    assert_eq!((alice.attempt, &alice.result), (1, &Some(json!("long"))));
    assert!(alice.ended_at <= bob.ended_at, "{alice:?} {bob:?}");
    // Her next one waited for Bob's.
    rounds(&h, 10, || !job("alice", &later.id).status.is_active()).await;
    let later = job("alice", &later.id);
    assert_eq!(later.status, JobStatus::Succeeded, "{later:?}");
    assert!(bob.ended_at <= later.ended_at, "{bob:?} {later:?}");
    assert!(
        !h.engine
            .monitor
            .incidents()
            .iter()
            .any(|e| e.kind == "sandbox_preempted")
    );
    h.close().await;
}

fn drains_of(h: &Harness, account: &str) -> usize {
    h.engine
        .monitor
        .incidents()
        .iter()
        .filter(|e| e.kind == "sandbox_draining" && e.account.as_deref() == Some(account))
        .count()
}

#[tokio::test]
async fn a_parent_waiting_on_a_draining_process_still_gets_its_child() {
    // A child that returns at once, then one that continues twice (its
    // continuations are what the parent waits for).
    for child in ["child", "chained"] {
        let h = Harness::with_pool(
            |o| o.exec.wall_ms = 4_000,
            |p| {
                p.max_processes = 1;
                p.hold_ms = 300;
            },
        );
        let code = program(json!({
            // Starts and waits for its child once the drain has begun.
            "parent": [
                {"sleep": 1_000},
                op_as("JobStart", json!({"function": child, "args": {"cursor": 0}}), "id"),
                op_as("JobWait", json!({"ids": [var("id")]}), "r"),
                ret(var("r")),
            ],
            "child": [ret(json!("child"))],
            "chained": [
                {"if": {"$eq": [arg("cursor"), 2]}, "then": [ret(json!("child"))]},
                op_as("Continue", json!({"args": {"cursor": {"$add": [arg("cursor"), 1]}}}), "next"),
                ret(var("next")),
            ],
            "quick": [ret(json!("ok"))],
        }));
        h.deploy_ok("alice", "p", &code).await;
        h.deploy_ok("bob", "p", &code).await;
        let parent = h.launch("alice", "p", "parent", json!(null), "parent");
        rounds(&h, 5, || h.engine.running().contains(&parent.id)).await;
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        let quick = h.launch("bob", "p", "quick", json!(null), "quick");
        rounds(&h, 5, || drains_of(&h, "alice") > 0).await;
        let later = h.launch("alice", "p", "quick", json!(null), "later");
        let job = |a: &str, id: &str| h.db.read(|s| s.job(a, id)).unwrap().unwrap();
        rounds(&h, 10, || !job("alice", &parent.id).status.is_active()).await;
        let parent = job("alice", &parent.id);
        assert_eq!(parent.status, JobStatus::Succeeded, "{child}: {parent:?}");
        // The child ran (it used to stay queued to the parent's deadline).
        let waited = parent.result.clone().unwrap();
        assert_eq!(waited[0]["status"], "succeeded", "{child}: {parent:?}");
        assert_eq!(waited[0]["result"], "child", "{child}: {parent:?}");
        rounds(&h, 10, || !job("bob", &quick.id).status.is_active()).await;
        rounds(&h, 10, || !job("alice", &later.id).status.is_active()).await;
        let (bob, later) = (job("bob", &quick.id), job("alice", &later.id));
        assert_eq!(bob.status, JobStatus::Succeeded, "{child}: {bob:?}");
        // Other work of the account still waits for the account waiting.
        assert!(bob.ended_at <= later.ended_at, "{child}: {bob:?} {later:?}");
        h.close().await;
    }
}

#[tokio::test]
async fn executions_waiting_for_each_other_cannot_keep_a_process_from_draining() {
    // A starts B and C; each one waits 300 ms for the next in the ring (A
    // for C, C for B, B for A), then continues: the continuation of one is
    // what another waits for. While the drain let every awaited job start,
    // the process never drained. (B and C start 100 and 200 ms late: one
    // of the three always runs, the process is never idle.)
    let h = Harness::with_pool(
        |o| o.exec.wall_ms = 1_500,
        |p| {
            p.max_processes = 1;
            p.hold_ms = 300;
        },
    );
    let step = |name: &str| {
        json!([
            {"if": {"$eq": [arg("round"), 0]}, "then": [{"sleep": arg("delay")}]},
            op_as("JobWait", json!({"ids": [arg("peer")], "timeout_ms": 300}), "r"),
            {"if": {"$eq": [arg("round"), 30]}, "then": [
                op("StateSet", json!({"key": name, "value": true})),
                ret(json!("done")),
            ]},
            op_as("Continue", json!({"args": {"peer": arg("peer"), "round": {"$add": [arg("round"), 1]}}}), "next"),
            ret(var("next")),
        ])
    };
    let start = |function: &str, peer: Value, delay: u64, var: &str| {
        op_as(
            "JobStart",
            json!({"function": function, "args": {"peer": peer, "round": 0, "delay": delay}}),
            var,
        )
    };
    let code = program(json!({
        "a": [
            {"if": {"$eq": [arg("peer"), null]}, "then": [
                start("b", json!({"$exec": "id"}), 100, "b"),
                start("c", var("b"), 200, "c"),
                op_as("Continue", json!({"args": {"peer": var("c"), "round": 0, "delay": 0}}), "next"),
                ret(var("next")),
            ]},
            {"invoke": "a_step", "args": {"peer": arg("peer"), "round": arg("round"), "delay": 0}, "as": "x"},
            ret(var("x")),
        ],
        "a_step": step("a_done"),
        "b": step("b_done"),
        "c": step("c_done"),
        "quick": [ret(json!("ok"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    h.deploy_ok("bob", "p", &code).await;
    h.launch("alice", "p", "a", json!({}), "a");
    rounds(&h, 5, || h.engine.running().len() == 3).await;
    // (Rounds, not a sleep: the continuations start in them.)
    let busy = std::time::Instant::now();
    rounds(&h, 5, || {
        busy.elapsed() >= std::time::Duration::from_millis(500)
    })
    .await;
    let quick = h.launch("bob", "p", "quick", json!(null), "quick");
    rounds(&h, 5, || drains_of(&h, "alice") > 0).await;
    let job = |a: &str, id: &str| h.db.read(|s| s.job(a, id)).unwrap().unwrap();
    rounds(&h, 30, || !job("bob", &quick.id).status.is_active()).await;
    assert_eq!(job("bob", &quick.id).status, JobStatus::Succeeded);
    // Bob got the process long before the ring (30 rounds of 300 ms) ended.
    let done = |key: &str| h.db.read(|s| s.state_get("alice", "p", key)).unwrap();
    assert_eq!(
        (done("a_done"), done("b_done"), done("c_done")),
        (None, None, None)
    );
    h.close().await;
}

#[tokio::test]
async fn only_the_jobs_of_the_waiting_execution_s_workflow_start_on_a_draining_process() {
    let h = Harness::with_pool(
        |o| o.exec.wall_ms = 5_000,
        |p| {
            p.max_processes = 1;
            p.hold_ms = 300;
        },
    );
    let code = program(json!({
        // Waits for a job of another workflow of the account, whose id it
        // finds in its state once the drain has begun.
        "parent": [
            {"sleep": 1_500},
            op_as("StateGet", json!({"key": "other"}), "id"),
            op_as("JobWait", json!({"ids": [var("id")], "timeout_ms": 1_000}), "r"),
            ret(var("r")),
        ],
        "other": [ret(json!("other"))],
        "quick": [ret(json!("ok"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    h.deploy_ok("bob", "p", &code).await;
    let parent = h.launch("alice", "p", "parent", json!(null), "parent");
    rounds(&h, 5, || h.engine.running().contains(&parent.id)).await;
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    let quick = h.launch("bob", "p", "quick", json!(null), "quick");
    rounds(&h, 5, || drains_of(&h, "alice") > 0).await;
    let other = h.launch("alice", "p", "other", json!(null), "other");
    let delta = std::collections::BTreeMap::from([("other".to_string(), Some(json!(other.id)))]);
    h.db.tx(|s| s.state_apply("alice", "p", &delta)).unwrap();
    let job = |a: &str, id: &str| h.db.read(|s| s.job(a, id)).unwrap().unwrap();
    rounds(&h, 10, || !job("alice", &parent.id).status.is_active()).await;
    let parent = job("alice", &parent.id);
    assert_eq!(parent.status, JobStatus::Succeeded, "{parent:?}");
    // The other workflow's job did not start on the draining process.
    let waited = parent.result.clone().unwrap();
    assert_eq!(waited[0]["status"], "queued", "{parent:?}");
    rounds(&h, 10, || !job("bob", &quick.id).status.is_active()).await;
    rounds(&h, 10, || !job("alice", &other.id).status.is_active()).await;
    let (bob, other) = (job("bob", &quick.id), job("alice", &other.id));
    assert_eq!(other.status, JobStatus::Succeeded, "{other:?}");
    assert!(bob.ended_at <= other.ended_at, "{bob:?} {other:?}");
    h.close().await;
}

#[tokio::test]
async fn a_drain_is_called_off_when_its_account_has_nothing_queued_any_more() {
    let h = Harness::with_pool(
        |o| o.exec.wall_ms = 8_000,
        |p| {
            p.max_processes = 1;
            p.hold_ms = 300;
        },
    );
    let code = program(json!({
        "long": [{"sleep": 4_000}, ret(json!("long"))],
        "quick": [ret(json!("ok"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    h.deploy_ok("bob", "p", &code).await;
    let long = h.launch("alice", "p", "long", json!(null), "long");
    rounds(&h, 5, || h.engine.running().contains(&long.id)).await;
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    let quick = h.launch("bob", "p", "quick", json!(null), "quick");
    rounds(&h, 5, || drains_of(&h, "alice") > 0).await;
    // Bob gives up: Alice's process serves her again.
    h.engine.cancel("bob", &quick.id).unwrap();
    let later = h.launch("alice", "p", "quick", json!(null), "later");
    let job = |a: &str, id: &str| h.db.read(|s| s.job(a, id)).unwrap().unwrap();
    rounds(&h, 10, || !job("alice", &later.id).status.is_active()).await;
    let later = job("alice", &later.id);
    assert_eq!(later.status, JobStatus::Succeeded, "{later:?}");
    assert!(
        h.engine.running().contains(&long.id),
        "{later:?} waited for the long one"
    );
    h.close().await;
}

#[tokio::test]
async fn a_drain_is_called_off_when_its_account_got_another_place() {
    let h = Harness::with_pool(
        |o| o.exec.wall_ms = 8_000,
        |p| {
            p.max_processes = 2;
            p.hold_ms = 300;
        },
    );
    let code = program(json!({
        "long": [{"sleep": 4_000}, ret(json!("long"))],
        "medium": [{"sleep": 1_000}, ret(json!("medium"))],
        "quick": [ret(json!("ok"))],
    }));
    for account in ["alice", "bob", "dave"] {
        h.deploy_ok(account, "p", &code).await;
    }
    let long = h.launch("alice", "p", "long", json!(null), "long");
    rounds(&h, 5, || h.engine.running().contains(&long.id)).await;
    let medium = h.launch("dave", "p", "medium", json!(null), "medium");
    rounds(&h, 5, || h.engine.running().contains(&medium.id)).await;
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    let quick = h.launch("bob", "p", "quick", json!(null), "quick");
    // Alice's executions end first (both have the same limit; hers started
    // first): her process is the one drained.
    rounds(&h, 5, || drains_of(&h, "alice") > 0).await;
    assert_eq!(drains_of(&h, "dave"), 0);
    let job = |a: &str, id: &str| h.db.read(|s| s.job(a, id)).unwrap().unwrap();
    // Dave's process frees first: Bob gets it.
    rounds(&h, 10, || !job("bob", &quick.id).status.is_active()).await;
    assert_eq!(job("bob", &quick.id).status, JobStatus::Succeeded);
    let later = h.launch("alice", "p", "quick", json!(null), "later");
    rounds(&h, 10, || !job("alice", &later.id).status.is_active()).await;
    let later = job("alice", &later.id);
    assert_eq!(later.status, JobStatus::Succeeded, "{later:?}");
    assert!(
        h.engine.running().contains(&long.id),
        "{later:?} waited for the long one"
    );
    h.close().await;
}

#[tokio::test]
async fn an_account_refused_does_not_make_another_drain() {
    let h = Harness::with_pool(
        |o| o.exec.wall_ms = 8_000,
        |p| {
            p.max_processes = 1;
            p.hold_ms = 300;
        },
    );
    let code = program(json!({
        "long": [{"sleep": 1_500}, ret(json!("long"))],
        "quick": [ret(json!("ok"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    h.deploy_ok("bob", "p", &code).await;
    let long = h.launch("alice", "p", "long", json!(null), "long");
    rounds(&h, 5, || h.engine.running().contains(&long.id)).await;
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    h.launch("bob", "p", "quick", json!(null), "quick");
    h.upstream.state().disabled.insert("bob".into());
    for _ in 0..10 {
        h.engine.tick().await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(drains_of(&h, "alice"), 0);
    h.close().await;
}

#[tokio::test]
async fn the_operations_of_one_account_are_paced() {
    let h = Harness::with(|o| o.ops_per_sec = 50);
    let code = program(json!({
        // 150 state reads: 50 at once (the burst), then 100 at 50 per second.
        "many": [
            {"repeat": 150, "steps": [op("StateGet", json!({"key": "k"}))]},
            ret(json!("done")),
        ],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let started = std::time::Instant::now();
    let job = h.launch("alice", "p", "many", json!(null), "many");
    let done = h.settle("alice", &job.id).await;
    assert_eq!(done.status, JobStatus::Succeeded, "{done:?}");
    let took = started.elapsed();
    assert!(took >= std::time::Duration::from_millis(1_600), "{took:?}");
    h.close().await;
}

/// 300 log lines of 100 bytes each (`"x"` × 97, quoted, plus one).
fn log_lines() -> serde_json::Value {
    json!({"repeat": 300, "steps": [op("Log", json!({"value": {"$repeat": ["x", 97]}}))]})
}

#[tokio::test]
async fn log_lines_are_charged_on_the_workflow_without_a_commit_each() {
    let h = Harness::new();
    let code = program(json!({
        "quiet": [ret(json!(null))],
        "chatty": [log_lines(), ret(json!(null))],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let before = h.db.commits();
    let quiet = h.launch("alice", "analysis", "quiet", json!(null), "quiet");
    assert_eq!(
        h.settle("alice", &quiet.id).await.status,
        JobStatus::Succeeded
    );
    let quiet_commits = h.db.commits() - before;
    let before = h.db.commits();
    let chatty = h.launch("alice", "analysis", "chatty", json!(null), "chatty");
    let chatty = h.settle("alice", &chatty.id).await;
    assert_eq!(chatty.status, JobStatus::Succeeded);
    assert_eq!(chatty.logs.len(), 300);
    let chatty_commits = h.db.commits() - before;
    eprintln!("commits: no log {quiet_commits}, 300 log lines {chatty_commits}");
    // One commit per 4 KiB block (30 KB of logs) instead of one per line.
    assert!(
        chatty_commits <= quiet_commits + 10,
        "{quiet_commits} then {chatty_commits}"
    );
    let usage = h.db.read(|s| s.workflow_usage(&chatty.workflow)).unwrap();
    assert_eq!(usage.outputs, 300 * 100 + 4);
    h.close().await;
}

#[tokio::test]
async fn the_output_limit_stops_at_the_same_byte() {
    // 300 lines of 100 bytes and `null` (4 bytes): 30_004 bytes.
    for (limit, ok) in [(30_004, true), (30_003, false)] {
        let h = Harness::with(|o| o.exec.output_bytes = limit);
        let code = program(json!({"main": [log_lines(), ret(json!(null))]}));
        h.deploy_ok("alice", "analysis", &code).await;
        let job = h.launch("alice", "analysis", "main", json!(null), "main");
        let job = h.settle("alice", &job.id).await;
        if ok {
            assert_eq!(job.status, JobStatus::Succeeded, "{limit}: {job:?}");
        } else {
            assert_eq!(job.status, JobStatus::Failed, "{limit}");
            assert_eq!(job.error.unwrap().code, "output_limit");
        }
        let usage = h.db.read(|s| s.workflow_usage(&job.workflow)).unwrap();
        assert_eq!(
            usage.outputs, 30_004,
            "{limit}: the refused bytes stay charged"
        );
        h.close().await;
    }
}

#[tokio::test]
async fn a_parent_holding_a_reservation_does_not_starve_its_child() {
    // The parent logs (and keeps what it reserved) while its child logs to
    // the workflow's limit: 2 × 30_004 bytes, the parent's `null` last.
    for (limit, parent_ok) in [(60_008, true), (60_007, false)] {
        let h = Harness::with(|o| o.exec.output_bytes = limit);
        let code = program(json!({
            "parent": [
                op_as("JobStart", json!({"function": "child", "args": null}), "id"),
                log_lines(),
                op_as("JobWait", json!({"ids": [var("id")]}), "r"),
                ret(json!(null)),
            ],
            "child": [log_lines(), ret(json!(null))],
        }));
        h.deploy_ok("alice", "analysis", &code).await;
        let parent = h.launch("alice", "analysis", "parent", json!(null), "parent");
        let parent = h.settle_live("alice", &parent.id).await;
        let children: Vec<_> =
            h.db.read(|s| s.jobs(Some("alice"), Some("analysis"), 10))
                .unwrap()
                .into_iter()
                .filter(|j| j.id != parent.id)
                .collect();
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].status, JobStatus::Succeeded, "{limit}: child");
        if parent_ok {
            assert_eq!(parent.status, JobStatus::Succeeded, "{limit}: {parent:?}");
        } else {
            assert_eq!(parent.status, JobStatus::Failed, "{limit}");
            assert_eq!(parent.error.unwrap().code, "output_limit");
        }
        let usage = h.db.read(|s| s.workflow_usage(&parent.workflow)).unwrap();
        assert_eq!(usage.outputs, 60_008, "{limit}");
        h.close().await;
    }
}

/// `safe_mode_limit` (the sandbox's efficiency mode ran out of time): billed
/// and measured like any attempt (its reads count in the workflow), but its
/// first one per job is retried at once without counting as an attempt.
#[tokio::test]
async fn a_first_safe_mode_limit_is_retried_without_counting_an_attempt() {
    let h = Harness::with(|o| o.account.retry_backoff_ms = 60_000);
    let code = program(json!({
        "work": [{"read": 1000}, {"safeLimitTimes": 1}, {"return": "done"}],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let launched = h.launch("alice", "analysis", "work", json!(null), "w");
    let done = h.settle("alice", &launched.id).await;
    assert_eq!(done.status, JobStatus::Succeeded);
    assert_eq!(done.attempt, 1);
    assert!(done.safe_retried);
    let usage = h.db.tx(|s| s.workflow_usage(&launched.id)).unwrap();
    assert_eq!(usage.attempts, 1);
    // Both runs read: both billed.
    assert_eq!(usage.reads, 2000);
    h.close().await;
}

/// A second `safe_mode_limit` on the same job follows the usual retry
/// policy: it counts.
#[tokio::test]
async fn a_second_safe_mode_limit_counts_as_an_attempt() {
    let h = Harness::with(|o| o.account.retry_backoff_ms = 10);
    let code = program(json!({
        "work": [{"read": 1000}, {"safeLimitTimes": 2}, {"return": "done"}],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    let launched = h.launch("alice", "analysis", "work", json!(null), "w");
    let done = h.settle("alice", &launched.id).await;
    assert_eq!(done.status, JobStatus::Succeeded);
    assert_eq!(done.attempt, 2);
    let usage = h.db.tx(|s| s.workflow_usage(&launched.id)).unwrap();
    assert_eq!(usage.attempts, 2);
    assert_eq!(usage.reads, 3000);
    h.close().await;
}
