//! The operator's snapshot (`GET /admin/snapshot`): who may read it, and
//! what it counts.
mod common;

use common::*;
use funrun::engine::Launch;
use funrun::model::JobStatus;
use serde_json::{Value, json};

const TOKEN: &str = "test-token-test-token-test-token-test-token-";

async fn serve(h: &Harness) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = funrun::server::router(h.engine.clone(), TOKEN);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}")
}

async fn get(url: &str, token: &str, account: Option<&str>) -> (u16, Value) {
    let mut request = reqwest::Client::new()
        .get(url)
        .header("authorization", format!("Bearer {token}"));
    if let Some(account) = account {
        request = request.header("x-functions-account", account);
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    (status, response.json().await.unwrap_or(Value::Null))
}

#[tokio::test]
async fn only_the_service_token_without_an_account_reads_the_snapshot() {
    let h = Harness::new();
    let url = serve(&h).await;
    let (status, snapshot) = get(&format!("{url}/admin/snapshot"), TOKEN, None).await;
    assert_eq!(status, 200);
    assert_eq!(snapshot["schema"], 1);
    assert_eq!(snapshot["config"]["maxSandboxes"], 8);
    // The fields added for the reworked admin page, always present.
    assert_eq!(snapshot["config"]["heldReadsMax"], 16);
    assert!(snapshot["config"]["sandboxSwitches"].is_object());
    assert_eq!(snapshot["heldReads"]["held"], 0);
    assert_eq!(snapshot["latency"].as_array().map(Vec::len), Some(2));
    assert!(snapshot["capacity"]["sandboxesStarted"].is_u64());
    assert!(snapshot["capacity"].get("oldestReadyAt").is_some());
    // A test double of the data service tracks nothing.
    assert!(snapshot["health"]["upstream"].is_null());
    // What the gateway's user proxy can send: always an account, always /v1/.
    for path in [
        "/admin/snapshot",
        "/v1/admin/snapshot",
        "/v1/../admin/snapshot",
    ] {
        let (status, body) = get(&format!("{url}{path}"), TOKEN, Some("alice")).await;
        assert_eq!(status, 404, "{path}: {body}");
    }
    let (status, _) = get(&format!("{url}/admin/snapshot"), &"x".repeat(44), None).await;
    assert_eq!(status, 401);
    let post = reqwest::Client::new()
        .post(format!("{url}/admin/snapshot"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .send()
        .await
        .unwrap();
    assert_eq!(post.status().as_u16(), 404);
    h.close().await;
}

#[tokio::test]
async fn outcomes_refusals_and_incidents_are_counted_without_guest_content() {
    let h = Harness::with(|o| {
        o.account.retry_backoff_ms = 10;
        o.account.queued_executions = 1;
    });
    let code = program(json!({
        "fine": [ret(json!(1))],
        "throws": [{"throw": "guest-secret-message"}],
        "crashes": [{"crash": true}],
    }));
    h.deploy_ok("alice", "analysis", &code).await;
    for (function, token) in [("throws", "b"), ("crashes", "c"), ("fine", "a")] {
        let job = h.launch("alice", "analysis", function, json!(null), token);
        // The queue holds one job: the next launch is refused, and counted.
        let refused = h.engine.launch(
            "alice",
            "analysis",
            Launch {
                function: "fine".into(),
                args: json!(null),
                on_complete: None,
            },
            &format!("{token}-refused"),
        );
        assert!(
            refused
                .unwrap_err()
                .to_string()
                .contains("service_capacity")
        );
        let job = h.settle("alice", &job.id).await;
        assert_ne!(job.status, JobStatus::Queued);
    }
    let snapshot = funrun::admin::snapshot(&h.engine).unwrap();
    let text = snapshot.to_string();
    assert!(!text.contains("guest-secret-message"), "{text}");
    let alice = &snapshot["accounts"][0];
    assert_eq!(alice["account"], "alice");
    let outcomes = &alice["today"]["outcomes"];
    assert_eq!(outcomes["ok"], 1, "{outcomes}");
    assert_eq!(outcomes["program"], 1, "{outcomes}");
    // Three attempts (two retries) of the crashing execution.
    assert_eq!(outcomes["sandbox"], 3, "{outcomes}");
    assert_eq!(outcomes["refused"], 3, "{outcomes}");
    assert_eq!(alice["today"]["attempts"], 5);
    assert_eq!(alice["month"]["attempts"], 5);
    let daily = alice["daily"].as_array().unwrap();
    assert_eq!(daily.len(), 1, "{daily:?}");
    assert_eq!(daily[0]["outcomes"]["sandbox"], 3);
    assert!(alice["sandbox"]["rssBytes"].as_u64().is_some());
    assert_eq!(snapshot["days"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["totals"]["sandbox"], 3);
    // Collapsed into one entry each.
    let failures = snapshot["failures"].as_array().unwrap();
    let crash = snapshot["serviceFailures"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["code"] == "sandbox_crashed")
        .expect("crash recorded");
    assert_eq!(crash["count"], 3);
    assert_eq!(crash["account"], "alice");
    assert!(failures.iter().any(|f| f["kind"] == "refused"));
    let incidents = snapshot["incidents"].as_array().unwrap();
    assert!(
        incidents.iter().any(|i| i["kind"] == "sandbox_crashed"),
        "{incidents:?}"
    );
    let trend = snapshot["trend"].as_array().unwrap();
    let last = trend.last().unwrap();
    assert!(last["attempts"].as_u64().unwrap() >= 5, "{last}");
    assert!(last["serviceFailed"].as_u64().unwrap() >= 3, "{last}");
    // Attempts that ran have a duration: the 15-minute latency window sees them.
    let window = &snapshot["latency"][0];
    assert_eq!(window["windowMs"], 15 * 60_000);
    assert!(window["samples"].as_u64().unwrap() >= 1, "{window}");
    assert!(window["wallP95Ms"].as_f64().unwrap() >= window["wallP50Ms"].as_f64().unwrap());
    // The public API keeps its shape.
    let public = h.db.read(|s| s.measurements("alice")).unwrap();
    assert_eq!(public[0]["attempts"], 5);
    assert!(public[0].get("ok").is_none());
    h.close().await;
}

#[tokio::test]
async fn busy_accounts_are_listed_and_the_others_summed() {
    let h = Harness::new();
    let usage = funrun::model::Usage::default();
    h.db.tx(|s| {
        for i in 0..(funrun::admin::TOP_ACCOUNTS + 5) {
            for _ in 0..=i {
                s.measure(
                    &format!("acct{i:02}"),
                    &usage,
                    0,
                    funrun::monitor::Ending::Ok,
                )?;
            }
        }
        Ok(())
    })
    .unwrap();
    let snapshot = funrun::admin::snapshot(&h.engine).unwrap();
    let listed = snapshot["accounts"].as_array().unwrap();
    assert_eq!(listed.len(), funrun::admin::TOP_ACCOUNTS);
    assert_eq!(listed[0]["account"], "acct29");
    assert_eq!(snapshot["accountCount"], 30);
    let others = &snapshot["otherAccounts"];
    assert_eq!(others["accounts"], 5);
    // acct00..acct04: 1 + 2 + 3 + 4 + 5 attempts, from the daily totals
    // minus the listed accounts.
    assert_eq!(others["today"]["attempts"], 15);
    assert_eq!(others["month"]["attempts"], 15);
    assert_eq!(others["today"]["outcomes"]["ok"], 15);
    let listed_sum: u64 = listed
        .iter()
        .map(|a| a["today"]["attempts"].as_u64().unwrap())
        .sum();
    let all: u64 = (1..=30).sum();
    assert_eq!(listed_sum + 15, all);
    assert_eq!(snapshot["days"][0]["attempts"], all);
    h.close().await;
}

#[tokio::test]
async fn history_and_restarts_survive_a_restart_of_the_service() {
    let h = Harness::with(|o| o.account.retry_backoff_ms = 10);
    let code = program(json!({"crashes": [{"crash": true}]}));
    h.deploy_ok("alice", "analysis", &code).await;
    let job = h.launch("alice", "analysis", "crashes", json!(null), "c");
    h.settle("alice", &job.id).await;
    h.engine.stop().await;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let restarted = h.restart().unwrap();
    let snapshot = funrun::admin::snapshot(&restarted).unwrap();
    let failures = snapshot["serviceFailures"].as_array().unwrap();
    assert!(
        failures.iter().any(|f| f["code"] == "sandbox_crashed"),
        "{failures:?}"
    );
    let incidents = snapshot["incidents"].as_array().unwrap();
    assert!(incidents.iter().any(|i| i["kind"] == "sandbox_crashed"));
    let trend = snapshot["trend"].as_array().unwrap();
    assert!(trend.last().unwrap()["attempts"].as_u64().unwrap() >= 3);
    // Newest first: this process, then the previous one, stopped cleanly.
    let starts = snapshot["starts"].as_array().unwrap();
    assert_eq!(starts.len(), 2, "{starts:?}");
    assert_eq!(starts[0]["startedAt"], snapshot["startedAt"]);
    assert!(starts[0]["stoppedAt"].is_null());
    assert!(starts[1]["stoppedAt"].as_i64().is_some());
    restarted.stop().await;
}

/// Measure (not run by default): `cargo test --release -p funrun --test admin
/// -- --ignored --nocapture snapshot_cost`. 5,000 accounts × 31 days.
#[tokio::test]
#[ignore]
async fn snapshot_cost_with_5000_accounts() {
    let h = Harness::new();
    let today = funrun::store::utc_day(funrun::model::now_ms());
    let days: Vec<String> = (0..31)
        .map(|d| funrun::store::utc_day(funrun::model::now_ms() - d * 86_400_000))
        .collect();
    let mut sql = String::from("BEGIN;");
    for a in 0..5_000 {
        for day in &days {
            sql.push_str(&format!(
                "INSERT INTO measurements(account,day,attempts,cpu,wall,reads,outputs,read_ms,ok,program)
                 VALUES('acct{a:05}','{day}',{n},{n}.5,1.0,100,10,2.0,{n},0);",
                n = 1 + (a * 7 + day.len()) % 50
            ));
        }
    }
    sql.push_str(
        "INSERT INTO measurement_days(day,attempts,cpu,wall,reads,outputs,read_ms,ok)
           SELECT day,SUM(attempts),SUM(cpu),SUM(wall),SUM(reads),SUM(outputs),SUM(read_ms),SUM(ok)
           FROM measurements GROUP BY day;
         COMMIT;",
    );
    h.db.exec_batch(&sql).unwrap();
    // What the first scheduler round does (`expire`): builds the 30-day ranking.
    h.db.tx(|s| s.roll_recent(funrun::model::now_ms())).unwrap();
    let _ = funrun::admin::snapshot(&h.engine).unwrap();
    let runs = 10;
    let start = std::time::Instant::now();
    let mut snapshot = serde_json::Value::Null;
    for _ in 0..runs {
        snapshot = funrun::admin::snapshot(&h.engine).unwrap();
    }
    let each = start.elapsed() / runs;
    println!(
        "snapshot: {each:?} each, {} bytes, today {today}, accountCount {}",
        snapshot.to_string().len(),
        snapshot["accountCount"]
    );
    assert_eq!(snapshot["accountCount"], 5_000);
    assert_eq!(snapshot["accounts"].as_array().unwrap().len(), 25);
    assert_eq!(snapshot["days"].as_array().unwrap().len(), 31);
    h.close().await;
}

#[tokio::test]
async fn the_route_reuses_a_recent_snapshot() {
    let h = Harness::new();
    let url = serve(&h).await;
    let (_, first) = get(&format!("{url}/admin/snapshot"), TOKEN, None).await;
    h.db.tx(|s| {
        s.measure(
            "late",
            &funrun::model::Usage::default(),
            0,
            funrun::monitor::Ending::Ok,
        )
    })
    .unwrap();
    let (_, second) = get(&format!("{url}/admin/snapshot"), TOKEN, None).await;
    // Same build (within CACHE_MS): the new measurement is not there yet.
    assert_eq!(first["now"], second["now"]);
    assert_eq!(second["accountCount"], 0);
    assert_eq!(
        funrun::admin::snapshot(&h.engine).unwrap()["accountCount"],
        1
    );
    h.close().await;
}

#[tokio::test]
async fn the_snapshot_counts_storage_webhooks_replays_and_exports() {
    use funrun::storage::PutOptions;
    use funrun_proto::ipc::StorageArea;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let h = Harness::with(|o| {
        o.storage.dir = Some(path);
        o.storage.min_free_bytes = 0;
        o.storage.min_object_bytes = 0;
        o.webhook.allow_http = true;
    });
    let storage = h.engine.storage.clone().expect("storage enabled");
    storage
        .put(
            "alice",
            StorageArea::Short,
            "a",
            &[1u8; 100],
            PutOptions::default(),
        )
        .unwrap();
    storage
        .put(
            "alice",
            StorageArea::Durable,
            "b",
            &[1u8; 50],
            PutOptions::default(),
        )
        .unwrap();
    storage
        .put(
            "bob",
            StorageArea::Long,
            "c",
            &[1u8; 10],
            PutOptions::default(),
        )
        .unwrap();
    let now = funrun::model::now_ms();
    let options = h.engine.options.webhook.clone();
    h.db.tx(|s| {
        let body: funrun::webhooks::ConfigBody =
            serde_json::from_value(json!({"url": "http://127.0.0.1:9/hook"})).unwrap();
        s.put_webhook("alice", &body, &options, now)?;
        s.enqueue_webhook(
            "alice",
            "message",
            None,
            None,
            json!({"x": 1}),
            &options,
            now,
        )?;
        s.put_replay(
            "alice",
            &json!({"id": "r1", "program": "p", "status": "running", "createdAt": now}),
        )?;
        s.measure_export("bob", now, 2048, 12.5)
    })
    .unwrap();
    let limits = funrun::export::ExportLimits::default();
    let snapshot = funrun::admin::snapshot_with(&h.engine, Some(&limits)).unwrap();
    let st = &snapshot["storage"];
    assert_eq!(st["enabled"], true);
    assert_eq!(st["accountCount"], 2);
    assert_eq!(st["accounts"][0]["account"], "alice");
    assert_eq!(st["accounts"][0]["areas"]["durable"], 51);
    let w = &snapshot["webhooks"];
    assert_eq!(
        (w["configured"].as_i64(), w["pending"].as_i64()),
        (Some(1), Some(1))
    );
    assert_eq!(w["accounts"][0]["account"], "alice");
    let r = &snapshot["replays"];
    assert_eq!(
        (r["active"].as_i64(), r["startedToday"].as_i64()),
        (Some(1), Some(1))
    );
    assert_eq!(r["limits"]["concurrent"], 2);
    let e = &snapshot["exports"];
    assert_eq!(e["enabled"], true);
    assert_eq!(e["bytes"], 2048);
    assert_eq!(e["top"][0]["account"], "bob");
    assert_eq!(e["limits"]["maxBytes"], limits.max_bytes);
    assert_eq!(e["limits"]["maxHours"], limits.max_hours);
    assert_eq!(e["limits"]["dailyBytes"], Value::Null);
    // Without the export route, its limits are absent.
    let plain = funrun::admin::snapshot(&h.engine).unwrap();
    assert_eq!(plain["exports"]["enabled"], false);
    h.close().await;
}

#[tokio::test]
async fn jobs_held_back_by_their_account_are_not_runnable() {
    // One account runs its single slot and queues more: the service has
    // free slots, so nothing waits because of the service.
    let h = Harness::with(|o| o.account.parallel_executions = 1);
    h.deploy_ok(
        "alice",
        "analysis",
        &program(json!({"main": [{"spin": true}]})),
    )
    .await;
    let running = h.launch("alice", "analysis", "main", json!(null), "spin");
    h.until_running("alice", &running.id).await;
    for i in 0..5 {
        h.launch("alice", "analysis", "main", json!(null), &format!("q{i}"));
    }
    let snapshot = funrun::admin::snapshot(&h.engine).unwrap();
    let capacity = &snapshot["capacity"];
    assert_eq!(capacity["queued"], 5, "{capacity}");
    // The old signal sees them; the runnable one does not.
    assert!(capacity["oldestReadyAt"].is_i64());
    assert_eq!(capacity["runnable"]["jobs"], 0, "{capacity}");
    assert!(capacity["runnable"]["oldestAt"].is_null());
    assert_eq!(capacity["heldBack"]["accountParallel"], 5);
    let alice = snapshot["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["account"] == "alice")
        .unwrap();
    assert_eq!(
        (alice["ready"].as_u64(), alice["heldBy"].as_str()),
        (Some(5), Some("accountParallel"))
    );
    assert!(alice["oldestReadyAt"].is_i64());
    h.close().await;
}
