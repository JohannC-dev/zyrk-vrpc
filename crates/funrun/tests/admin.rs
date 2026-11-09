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
    assert!(alice["sandbox"]["rssBytes"].as_u64().is_some());
    assert_eq!(snapshot["days"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["totals"]["sandbox"], 3);
    // Collapsed into one entry each.
    let failures = snapshot["failures"].as_array().unwrap();
    let crash = failures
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
    // acct00..acct04: 1 + 2 + 3 + 4 + 5 attempts.
    assert_eq!(others["today"]["attempts"], 15);
    h.close().await;
}
