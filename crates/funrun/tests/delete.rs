//! `DELETE /v1/programs/{name}`: the program and everything bound to it go
//! in one transaction; what still ran of it stops and writes nothing more;
//! its slot and name are free at once; the account's other programs, user
//! storage and measurements stay.
mod common;

use std::time::Duration;

use common::*;
use funrun::model::{JobStatus, now_ms};
use funrun_proto::ipc::StorageArea::Long;
use serde_json::json;

const A: &str = "So11111111111111111111111111111111111111112";

fn storage_harness(change: impl FnOnce(&mut funrun::model::Options)) -> Harness {
    let dir = tempfile::tempdir().unwrap().keep();
    Harness::with(|o| {
        o.storage.dir = Some(dir);
        o.storage.min_free_bytes = 0;
        o.storage.min_object_bytes = 0;
        change(o);
    })
}

/// State, storage, a live subscription, a spinning function, a parent that
/// waits for a spinning child, and one that writes after a sleep.
fn code() -> String {
    program_with(
        json!({
            "setup": [
                op("StateSet", json!({"key": "n", "value": 1})),
                op("StoragePut", json!({"area": "long", "key": "kept", "data": "aGVsbG8="})),
                op("Emit", json!({"value": "setup"})),
                ret(json!(null)),
            ],
            "spin": [{"spin": true}],
            "parent": [
                op_as("JobStart", json!({"function": "spin", "args": null}), "id"),
                op_as("JobWait", json!({"ids": [var("id")]}), "r"),
                ret(json!(null)),
            ],
            "late": [
                {"sleep": 300},
                op("StateSet", json!({"key": "late", "value": 1})),
                op("Emit", json!({"value": "late"})),
                op("JobStart", json!({"function": "spin", "args": null})),
                ret(json!(null)),
            ],
            "onEvents": [{"sleep": 400}, ret(json!(null))],
        }),
        json!({"subscriptions": {"trades": {"function": "onEvents",
            "trigger": {"kind": "trade"}, "recovery": "latest"}}}),
    )
}

fn other() -> String {
    program(json!({
        "main": [
            op("StateSet", json!({"key": "mine", "value": 2})),
            ret(json!(7)),
        ],
    }))
}

/// One number from the store, read on a connection of its own.
fn rows(h: &Harness, sql: &str) -> i64 {
    let conn = rusqlite::Connection::open(h.dir.path().join("funrun.sqlite")).unwrap();
    conn.query_row(sql, [], |r| r.get::<_, Option<i64>>(0))
        .unwrap()
        .unwrap_or(0)
}

fn attempts(h: &Harness) -> i64 {
    rows(
        h,
        "SELECT SUM(attempts) FROM measurements WHERE account='alice'",
    )
}

#[tokio::test]
async fn a_deleted_program_leaves_nothing_running_and_nothing_behind() {
    let h = storage_harness(|o| o.account.parallel_executions = 6);
    h.upstream.state().head = Some(5);
    h.deploy_ok("alice", "p", &code()).await;
    h.deploy_ok("alice", "other", &other()).await;
    let setup = h.launch("alice", "p", "setup", json!(null), "setup");
    assert_eq!(
        h.settle("alice", &setup.id).await.status,
        JobStatus::Succeeded
    );
    let mine = h.launch("alice", "other", "main", json!(null), "mine");
    assert_eq!(h.settle("alice", &mine.id).await.result, Some(json!(7)));

    // Running: a spin, a parent waiting for its spinning child, a late
    // writer; queued: one more (parallel 6, the live delivery takes one).
    let spin = h.launch("alice", "p", "spin", json!(null), "spin");
    let parent = h.launch("alice", "p", "parent", json!(null), "parent");
    let late = h.launch("alice", "p", "late", json!(null), "late");
    h.until_running("alice", &spin.id).await;
    h.until_running("alice", &parent.id).await;
    h.until_running("alice", &late.id).await;
    // A live delivery of the subscription.
    h.upstream.state().market = (6..=8)
        .map(funrun::testing::FakeUpstream::market_event)
        .collect();
    h.upstream.state().head = Some(8);
    h.events.tick(now_ms()).await;
    for _ in 0..50 {
        h.engine.tick().await;
        if h.engine.running().len() >= 5 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        h.engine.running().len(),
        5,
        "spin, parent, child, late, delivery"
    );
    let queued = h.launch("alice", "p", "spin", json!(null), "queued");
    h.engine.tick().await;
    h.engine.tick().await;
    assert_eq!(
        h.job("alice", &queued.id).unwrap().status,
        JobStatus::Running
    );
    let waiting = h.launch("alice", "p", "spin", json!(null), "waiting");
    h.engine.tick().await;
    assert_eq!(
        h.job("alice", &waiting.id).unwrap().status,
        JobStatus::Queued
    );

    let measured = attempts(&h);
    let removed = h
        .engine
        .delete_program("alice", "p")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(removed["deleted"], true);
    assert_eq!(removed["program"], "p");
    let r = &removed["removed"];
    assert_eq!(r["versions"], 1);
    assert_eq!(r["stateKeys"], 1);
    assert_eq!(r["subscriptions"], 1);
    assert_eq!(r["cancelledExecutions"], 7, "{removed}");
    assert_eq!(r["executions"], 8, "{removed}");
    assert!(r["streamEvents"].as_u64().unwrap() > 0, "{removed}");
    // Every attempt stopped before the answer.
    assert!(h.engine.running().is_empty());

    // Nothing of it is left, and nothing comes back.
    for _ in 0..5 {
        h.events.tick(now_ms()).await;
        h.engine.tick().await;
        h.engine.drain().await;
    }
    tokio::time::sleep(Duration::from_millis(400)).await;
    h.engine.tick().await;
    h.engine.drain().await;
    assert!(h.db.read(|s| s.program("alice", "p")).unwrap().is_none());
    for table in [
        "versions",
        "state",
        "subscriptions",
        "idempotency",
        "jobs",
        "replays",
    ] {
        assert_eq!(
            rows(
                &h,
                &format!("SELECT COUNT(*) FROM {table} WHERE account='alice' AND program='p'")
            ),
            0,
            "{table}"
        );
    }
    assert_eq!(
        rows(
            &h,
            "SELECT COUNT(*) FROM events WHERE json_extract(body,'$.program')='p'"
        ),
        0
    );
    assert_eq!(
        rows(
            &h,
            "SELECT COUNT(*) FROM workflows WHERE id NOT IN (SELECT workflow FROM jobs)"
        ),
        0
    );
    assert_eq!(rows(&h, "SELECT COUNT(*) FROM output_holds"), 0);
    assert!(h.job("alice", &late.id).is_none());

    // The other program and the account's storage are untouched.
    assert!(
        h.db.read(|s| s.program("alice", "other"))
            .unwrap()
            .is_some()
    );
    assert_eq!(
        h.db.read(|s| s.state_get("alice", "other", "mine"))
            .unwrap(),
        Some(json!(2))
    );
    assert_eq!(h.job("alice", &mine.id).unwrap().result, Some(json!(7)));
    let storage = h.engine.storage.clone().unwrap();
    assert_eq!(
        storage
            .get("alice", Long, "kept", 0, 10)
            .unwrap()
            .unwrap()
            .1,
        b"hello".to_vec()
    );
    // What ran is still measured for the account (the stopped attempts too).
    assert!(
        attempts(&h) >= measured + 6,
        "{measured} -> {}",
        attempts(&h)
    );

    // The name starts afresh: no state, no executions, subscription at head.
    h.upstream.state().head = Some(40);
    h.deploy_ok("alice", "p", &code()).await;
    assert_eq!(h.db.read(|s| s.state_all("alice", "p")).unwrap().len(), 0);
    assert!(
        h.db.read(|s| s.jobs(Some("alice"), Some("p"), 100))
            .unwrap()
            .is_empty()
    );
    let subs = h.db.read(|s| s.subscriptions("alice", "p")).unwrap();
    assert_eq!(subs.len(), 1);
    assert_eq!(subs[0].cursor, 40);
    h.close().await;
}

#[tokio::test]
async fn deleting_frees_a_slot_and_an_unknown_program_is_not_found() {
    let h = Harness::new();
    assert_eq!(h.engine.options.account.max_programs, 32);
    let code = program(json!({"main": [ret(json!(1))]}));
    for n in 0..32 {
        h.deploy_ok("alice", &format!("p{n}"), &code).await;
    }
    let refused = h.deploy("alice", "p32", &code).await.unwrap_err();
    assert_eq!(refused.failure().code, "program_count_limit");
    assert!(
        h.engine
            .delete_program("alice", "p0")
            .await
            .unwrap()
            .is_some()
    );
    h.deploy_ok("alice", "p32", &code).await;
    // Unknown, already deleted, or another account's: not found.
    assert!(
        h.engine
            .delete_program("alice", "nope")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        h.engine
            .delete_program("alice", "p0")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        h.engine
            .delete_program("bob", "p1")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(h.db.read(|s| s.programs(Some("alice"))).unwrap().len(), 32);
    h.close().await;
}

#[tokio::test]
async fn a_running_replay_of_a_deleted_program_stops_and_writes_nothing() {
    let h = storage_harness(|_| {});
    let code = program(json!({
        "slow": [
            op("StateSet", json!({"key": "n", "value": 1})),
            op("StoragePut", json!({"area": "long", "key": "replayed", "data": "aGVsbG8="})),
            {"sleep": 300},
            ret(json!(null)),
        ],
    }));
    h.deploy_ok("alice", "p", &code).await;
    h.upstream.state().history = (1..=200)
        .map(|n| {
            json!({
                "id": format!("hash{n}"), "mint": A, "pool": "pool", "protocol": "pumpfun",
                "trader": "wallet", "signature": format!("sig{n}"), "side": "buy",
                "token": {"raw": "1000", "amount": "0.001", "decimals": 6},
                "quote": {"mint": "sol", "raw": "10", "amount": "0.00000001", "decimals": 9},
                "time": {"ms": 1_700_000_000_000i64 + n * 1000, "precision": "provider_timestamp_ms",
                    "receivedMs": 1_700_000_000_000i64 + n * 1000 + 300},
                "order": {"slot": 1000 + n, "ord": format!("490000:{n}:0"),
                    "basis": "provider_hour_line_operation", "txIndex": n % 7, "eventIndex": null,
                    "blockTimeMs": null, "flags": []},
                "publishSeq": null, "cumulativeQuoteRawAfter": null, "market": null,
            })
        })
        .collect();
    let since = 1_700_000_000_000i64;
    let record = funrun::replay::start(
        &h.engine,
        "alice",
        "p",
        json!({"subscription": {"function": "slow", "trigger": {"kind": "trade", "mint": A}},
            "sinceMs": since, "untilMs": since + 3_600_000,
            "keepStorage": {"to": "long"}}),
    )
    .unwrap();
    let id = record["id"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(150)).await;
    // Its first delivery runs inline (300 ms) and wrote its replay state.
    assert_eq!(h.engine.running().len(), 1);
    let removed = h
        .engine
        .delete_program("alice", "p")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(removed["removed"]["replays"], 1);
    assert_eq!(removed["removed"]["cancelledReplays"], 1);
    assert!(h.engine.running().is_empty());
    let queries = h.upstream.state().replay_queries.len();
    tokio::time::sleep(Duration::from_millis(800)).await;
    h.engine.tick().await;
    h.engine.drain().await;
    assert!(h.db.read(|s| s.replay("alice", &id)).unwrap().is_none());
    assert_eq!(
        rows(
            &h,
            "SELECT COUNT(*) FROM state WHERE program LIKE 'p#replay:%'"
        ),
        0
    );
    assert!(
        h.upstream.state().replay_queries.len() <= queries + 1,
        "the driver stopped"
    );
    // The replay's own storage space never reached the account's.
    let storage = h.engine.storage.clone().unwrap();
    assert!(
        storage
            .get("alice", Long, "replayed", 0, 10)
            .unwrap()
            .is_none()
    );
    // A replay slot is free and the name deploys afresh.
    h.deploy_ok("alice", "p", &code).await;
    assert!(
        h.db.read(|s| s.replays("alice", Some("p"), 10))
            .unwrap()
            .is_empty()
    );
    h.close().await;
}

#[tokio::test]
async fn two_deletions_at_once_do_not_interleave() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &program(json!({"main": [ret(json!(1))]})))
        .await;
    // A deletion holds the program like a deployment: a second one at the
    // same time is refused, not interleaved.
    let engine = h.engine.clone();
    let queued = h.launch("alice", "p", "main", json!(null), "x");
    let first = tokio::spawn(async move { engine.delete_program("alice", "p").await });
    let second = h.engine.delete_program("alice", "p").await;
    let first = first.await.unwrap();
    let outcomes: Vec<Option<String>> = [first, second]
        .into_iter()
        .map(|r| match r {
            Ok(Some(_)) => Some("deleted".into()),
            Ok(None) => None,
            Err(e) => Some(e.failure().code),
        })
        .collect();
    assert!(outcomes.contains(&Some("deleted".into())), "{outcomes:?}");
    assert!(h.job("alice", &queued.id).is_none());
    h.close().await;
}

/// The guard that refuses the ops of a stopped attempt must not turn a
/// service stop into a cancellation: an execution waiting for its turn to
/// run an op when the service stops is requeued, not failed.
#[tokio::test]
async fn a_service_stop_during_a_paced_op_requeues_the_execution() {
    let h = Harness::with(|o| o.ops_per_sec = 1);
    let code = program(json!({
        "paced": [
            {"repeat": 5, "steps": [op("StateGet", json!({"key": "k"}))]},
            ret(json!(null)),
        ],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let job = h.launch("alice", "p", "paced", json!(null), "paced");
    h.until_running("alice", &job.id).await;
    // The second op waits for its turn (one per second) when the stop lands.
    tokio::time::sleep(Duration::from_millis(300)).await;
    h.engine.stop().await;
    let after = h.job("alice", &job.id).unwrap();
    assert_eq!(after.status, JobStatus::Queued, "{after:?}");
}
