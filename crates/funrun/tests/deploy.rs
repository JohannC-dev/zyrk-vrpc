//! Port of `deploy.test.ts` and `lifecycle.test.ts`.
mod common;

use std::sync::Arc;

use common::*;
use funrun::error::{Error, Kind};
use funrun::model::JobStatus;
use serde_json::json;
use tokio::sync::Notify;

fn code_of(error: &Error) -> String {
    match error {
        Error::Fault(f) => f.code().to_string(),
        other => other.to_string(),
    }
}

#[tokio::test]
async fn a_new_deployment_keeps_the_queued_version_and_force_cancels_old_executions() {
    let h = Harness::new();
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [ret(json!(1))]})),
    )
    .await;
    let old = h.launch("alice", "analysis", "main", json!(null), "old");
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [ret(json!(2))]})),
    )
    .await;
    let done = h.settle("alice", &old.id).await;
    assert_eq!(done.result, Some(json!(1)));
    let cancelled = h.launch("alice", "analysis", "main", json!(null), "cancelled");
    h.engine
        .deploy(
            "alice",
            "analysis",
            &program(json!({"main": [ret(json!(3))]})),
            true,
        )
        .await
        .unwrap();
    assert_eq!(
        h.job("alice", &cancelled.id).unwrap().status,
        JobStatus::Cancelled
    );
    let fresh = h.launch("alice", "analysis", "main", json!(null), "fresh");
    assert_eq!(h.settle("alice", &fresh.id).await.result, Some(json!(3)));
    h.close().await;
}

#[tokio::test]
async fn a_forced_deployment_stops_running_attempts_before_returning() {
    let h = Harness::new();
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [{"spin": true}]})),
    )
    .await;
    let running = h.launch("alice", "analysis", "main", json!(null), "spin");
    h.until_running("alice", &running.id).await;
    h.engine
        .deploy(
            "alice",
            "analysis",
            &program(json!({"main": [ret(json!(3))]})),
            true,
        )
        .await
        .unwrap();
    assert_eq!(
        h.job("alice", &running.id).unwrap().status,
        JobStatus::Cancelled
    );
    assert!(h.engine.running().is_empty());
    h.close().await;
}

#[tokio::test]
async fn invalid_deployments_keep_the_active_version_and_migrations_are_atomic() {
    let h = Harness::new();
    let code = program(
        json!({"main": [op("StateSet", json!({"key": "value", "value": 1})), ret(json!(null))]}),
    );
    h.deploy_ok("alice", "analysis", &code).await;
    let job = h.launch("alice", "analysis", "main", json!(null), "state");
    h.settle("alice", &job.id).await;
    let old =
        h.db.tx(|s| s.program("alice", "analysis"))
            .unwrap()
            .unwrap()
            .version;
    let invalid = h
        .deploy("alice", "analysis", "invalid javascript ?")
        .await
        .unwrap_err();
    assert_eq!(code_of(&invalid), "invalid_program");
    assert_eq!(
        h.db.tx(|s| s.program("alice", "analysis"))
            .unwrap()
            .unwrap()
            .version,
        old
    );
    let unmigrated = program_with(
        json!({"main": [ret(json!(null))]}),
        json!({"stateVersion": 1}),
    );
    let refused = h
        .deploy("alice", "analysis", &unmigrated)
        .await
        .unwrap_err();
    assert_eq!(code_of(&refused), "migration_required");
    let migrating = program_with(
        json!({
            "main": [ret(json!(null))],
            "migrate": [ret(json!({"value": {"$add": [arg("state.value"), 1]}}))],
        }),
        json!({"stateVersion": 1, "migration": "migrate"}),
    );
    h.deploy_ok("alice", "analysis", &migrating).await;
    let state = h.db.tx(|s| s.state_all("alice", "analysis")).unwrap();
    assert_eq!(serde_json::Value::Object(state), json!({"value": 2}));
    assert_eq!(
        h.db.tx(|s| s.program("alice", "analysis"))
            .unwrap()
            .unwrap()
            .state_version,
        1
    );
    h.close().await;
}

#[tokio::test]
async fn migrations_have_no_sdk_access() {
    let h = Harness::new();
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [ret(json!(null))]})),
    )
    .await;
    let impure = program_with(
        json!({
            "main": [ret(json!(null))],
            "migrate": [op("StateGet", json!({"key": "x"})), ret(json!({}))],
        }),
        json!({"stateVersion": 1, "migration": "migrate"}),
    );
    let error = h.deploy("alice", "analysis", &impure).await.unwrap_err();
    assert_eq!(code_of(&error), "migration_must_be_pure");
    h.close().await;
}

async fn state_with(h: &Harness, steps: serde_json::Value) {
    h.deploy_ok("alice", "analysis", &program(json!({"main": steps})))
        .await;
    let job = h.launch("alice", "analysis", "main", json!(null), "state");
    h.settle("alice", &job.id).await;
}

#[tokio::test]
async fn migration_compares_state_structurally_not_by_key_order() {
    let h = Harness::new();
    state_with(
        &h,
        json!([
            op("StateSet", json!({"key": "a", "value": 1})),
            op("StateSet", json!({"key": "b", "value": 2})),
            ret(json!(null)),
        ]),
    )
    .await;
    // While the migration is checked, rewrite the same state in another order.
    let db = h.db.clone();
    h.upstream.set_events_hook(Some(Arc::new(move || {
        let db = db.clone();
        Box::pin(async move {
            let mut state = serde_json::Map::new();
            state.insert("b".into(), json!(2));
            state.insert("a".into(), json!(1));
            db.tx(|s| s.state_replace("alice", "analysis", &state))
                .unwrap();
        })
    })));
    let migrating = program_with(
        json!({"main": [ret(json!(null))], "migrate": [ret(arg("state"))]}),
        json!({"stateVersion": 1, "migration": "migrate"}),
    );
    h.deploy_ok("alice", "analysis", &migrating).await;
    let state = h.db.tx(|s| s.state_all("alice", "analysis")).unwrap();
    assert_eq!(serde_json::Value::Object(state), json!({"a": 1, "b": 2}));
    h.close().await;
}

#[tokio::test]
async fn migration_is_rejected_when_state_changed_while_it_was_checked() {
    let h = Harness::new();
    state_with(
        &h,
        json!([
            op("StateSet", json!({"key": "a", "value": 1})),
            ret(json!(null))
        ]),
    )
    .await;
    let db = h.db.clone();
    h.upstream.set_events_hook(Some(Arc::new(move || {
        let db = db.clone();
        Box::pin(async move {
            let mut state = serde_json::Map::new();
            state.insert("a".into(), json!(2));
            db.tx(|s| s.state_replace("alice", "analysis", &state))
                .unwrap();
        })
    })));
    let migrating = program_with(
        json!({"main": [ret(json!(null))], "migrate": [ret(arg("state"))]}),
        json!({"stateVersion": 1, "migration": "migrate"}),
    );
    let error = h.deploy("alice", "analysis", &migrating).await.unwrap_err();
    assert_eq!(code_of(&error), "state_changed_during_migration");
    h.close().await;
}

#[tokio::test]
async fn revocation_prevents_execution_and_forbids_new_deployments() {
    let h = Harness::new();
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [ret(json!(42))]})),
    )
    .await;
    let job = h.launch("alice", "analysis", "main", json!(null), "blocked");
    h.upstream.state().disabled.insert("alice".into());
    h.engine.tick().await;
    assert_eq!(h.job("alice", &job.id).unwrap().status, JobStatus::Queued);
    let error = h
        .deploy(
            "alice",
            "other",
            &program(json!({"main": [ret(json!(42))]})),
        )
        .await
        .unwrap_err();
    match error {
        Error::Fault(f) => assert_eq!(f.kind(), Kind::Permission),
        other => panic!("{other}"),
    }
    h.close().await;
}

#[tokio::test]
async fn revocation_aborts_running_attempts() {
    let h = Harness::new();
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [{"spin": true}]})),
    )
    .await;
    let job = h.launch("alice", "analysis", "main", json!(null), "running");
    h.until_running("alice", &job.id).await;
    h.upstream.state().disabled.insert("alice".into());
    h.engine.tick().await;
    h.engine.drain().await;
    let job = h.job("alice", &job.id).unwrap();
    assert_eq!(job.status, JobStatus::Failed);
    assert_eq!(job.error.unwrap().code, "functions_disabled");
    h.close().await;
}

#[tokio::test]
async fn top_level_side_effects_and_broken_bundles_are_refused_before_activation() {
    let h = Harness::new();
    let side_effect = program_with(
        json!({"main": [ret(json!(null))]}),
        json!({"initOps": [{"Log": {"value": "at import"}}]}),
    );
    let error = h
        .deploy("alice", "invalid", &side_effect)
        .await
        .unwrap_err();
    // The sandbox refuses ops of top-level code itself (no context at load).
    assert_eq!(code_of(&error), "invalid_program");
    // A v1 bundle has no `__zyrkSdk: "0.2"` mark.
    let v1 = program_with(json!({"main": [ret(json!(null))]}), json!({"sdk": "0.1"}));
    let error = h.deploy("alice", "invalid", &v1).await.unwrap_err();
    assert_eq!(code_of(&error), "sdk_version_unsupported");
    match &error {
        Error::Fault(f) => assert_eq!(f.kind(), Kind::Program),
        other => panic!("{other}"),
    }
    let broken = program_with(
        json!({"main": []}),
        json!({"loadError": "SyntaxError: nope"}),
    );
    let error = h.deploy("alice", "invalid", &broken).await.unwrap_err();
    match &error {
        Error::Fault(f) => assert_eq!(f.kind(), Kind::Program),
        other => panic!("{other}"),
    }
    let lying = program_with(
        json!({"main": []}),
        json!({"manifest": {"functions": ["_bad"]}}),
    );
    assert_eq!(
        code_of(&h.deploy("alice", "invalid", &lying).await.unwrap_err()),
        "invalid_manifest"
    );
    assert!(
        h.db.tx(|s| s.program("alice", "invalid"))
            .unwrap()
            .is_none()
    );
    h.close().await;
}

#[tokio::test]
async fn a_bundle_that_crashes_its_sandbox_at_load_fails_the_deployment_and_the_next_one_works() {
    let h = Harness::new();
    let crashing = program_with(json!({"main": []}), json!({"loadCrash": true}));
    let error = h.deploy("alice", "crash", &crashing).await.unwrap_err();
    assert_eq!(code_of(&error), "sandbox_crashed");
    h.deploy_ok("alice", "fine", &program(json!({"main": [ret(json!(1))]})))
        .await;
    h.close().await;
}

#[tokio::test]
async fn deployment_limits_count_programs_and_stored_code() {
    let h = Harness::with(|o| o.account.max_programs = 1);
    h.deploy_ok("alice", "one", &program(json!({"main": [ret(json!(1))]})))
        .await;
    let error = h
        .deploy("alice", "two", &program(json!({"main": [ret(json!(2))]})))
        .await
        .unwrap_err();
    assert_eq!(code_of(&error), "program_count_limit");
    let big = program(
        json!({"main": [ret(json!({"$repeat": ["x", 10]}))], "pad": [{"let": "x", "value": "y".repeat(1024 * 1024)}]}),
    );
    assert_eq!(
        code_of(&h.deploy("alice", "one", &big).await.unwrap_err()),
        "bundle_too_large"
    );
    h.close().await;
}

// ---- lifecycle.test.ts -------------------------------------------------

#[tokio::test]
async fn cancellation_during_authorization_cannot_restart_a_queued_job() {
    let h = Harness::new();
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [ret(json!(42))]})),
    )
    .await;
    let job = h.launch("alice", "analysis", "main", json!(null), "one");
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let (e, r) = (entered.clone(), release.clone());
    h.upstream.set_allowed_hook(Some(Arc::new(move || {
        let (e, r) = (e.clone(), r.clone());
        Box::pin(async move {
            e.notify_one();
            r.notified().await;
        })
    })));
    let engine = h.engine.clone();
    let tick = tokio::spawn(async move { engine.tick().await });
    entered.notified().await;
    h.engine.cancel("alice", &job.id).unwrap();
    h.upstream.set_allowed_hook(None);
    release.notify_one();
    tick.await.unwrap();
    h.engine.drain().await;
    assert_eq!(
        h.job("alice", &job.id).unwrap().status,
        JobStatus::Cancelled
    );
    h.close().await;
}

#[tokio::test]
async fn a_forced_deployment_rejected_by_quota_keeps_existing_work() {
    let h = Harness::new();
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [ret(json!(42))]})),
    )
    .await;
    let previous = h.db.tx(|s| s.program("alice", "analysis")).unwrap();
    let job = h.launch("alice", "analysis", "main", json!(null), "one");
    let stream = h.db.tx(|s| s.stream("alice", Some(0), 50)).unwrap();
    let manifest =
        h.db.tx(|s| s.manifest("alice", "analysis", &previous.as_ref().unwrap().version))
            .unwrap();
    let filler = format!("/*{}*/", "x".repeat(1024 * 1024 - 4));
    h.db.tx(|s| {
        for n in 0..32 {
            s.put_version("alice", "storage", &n.to_string(), &filler, &manifest)?;
        }
        Ok(())
    })
    .unwrap();
    let error = h
        .engine
        .deploy(
            "alice",
            "analysis",
            &program(json!({"main": [ret(json!(43))]})),
            true,
        )
        .await
        .unwrap_err();
    assert_eq!(code_of(&error), "stored_code_limit");
    assert_eq!(
        h.db.tx(|s| s.program("alice", "analysis")).unwrap(),
        previous
    );
    assert_eq!(h.job("alice", &job.id).unwrap().status, JobStatus::Queued);
    assert_eq!(h.db.tx(|s| s.stream("alice", Some(0), 50)).unwrap(), stream);
    h.close().await;
}

#[tokio::test]
async fn a_forced_deployment_rejected_by_the_database_keeps_existing_work() {
    let h = Harness::new();
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [ret(json!(42))]})),
    )
    .await;
    let previous = h.db.tx(|s| s.program("alice", "analysis")).unwrap();
    let job = h.launch("alice", "analysis", "main", json!(null), "one");
    let stream = h.db.tx(|s| s.stream("alice", Some(0), 50)).unwrap();
    h.db.exec_batch(
        "CREATE TRIGGER reject_activation BEFORE UPDATE ON programs BEGIN SELECT RAISE(ABORT, 'activation rejected'); END",
    )
    .unwrap();
    let error = h
        .engine
        .deploy(
            "alice",
            "analysis",
            &program(json!({"main": [ret(json!(43))]})),
            true,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("activation rejected"), "{error}");
    assert_eq!(
        h.db.tx(|s| s.program("alice", "analysis")).unwrap(),
        previous
    );
    assert_eq!(h.job("alice", &job.id).unwrap().status, JobStatus::Queued);
    assert_eq!(h.db.tx(|s| s.stream("alice", Some(0), 50)).unwrap(), stream);
    h.db.exec_batch("DROP TRIGGER reject_activation").unwrap();
    h.close().await;
}

#[tokio::test]
async fn deliveries_wait_for_the_program_version_that_declared_them() {
    // Old handlers may finish under a compatible deployment, but cannot
    // change the subscriptions of the new version.
    let h = Harness::new();
    let v1 = program(json!({
        "main": [
            {"sleep": 300},
            op("Subscribe", json!({"name": "late", "subscription": {"function": "main", "trigger": {"kind": "interval", "everyMs": 1000}, "recovery": "latest"}})),
            ret(json!(null)),
        ],
    }));
    h.deploy_ok("alice", "analysis", &v1).await;
    let job = h.launch("alice", "analysis", "main", json!(null), "old");
    h.until_running("alice", &job.id).await;
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [ret(json!(2))]})),
    )
    .await;
    let job = h.settle("alice", &job.id).await;
    assert_eq!(job.status, JobStatus::Failed);
    assert_eq!(job.error.unwrap().code, "subscription_version_changed");
    assert!(
        h.db.tx(|s| s.subscriptions("alice", "analysis"))
            .unwrap()
            .is_empty()
    );
    h.close().await;
}
