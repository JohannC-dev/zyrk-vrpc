//! Outbound webhooks: configuration over HTTP, `ctx.webhook.send`, the
//! durable queue, signature, ids and order, retries and give-up, restart,
//! per-account isolation and quotas. A small deliverer stands in for the
//! gateway (`gateway/lib/gateway/webhooks`): it leases over the internal
//! routes, POSTs to a local receiver and reports, exactly like the gateway
//! minus the SSRF guard (tested on the gateway side).
mod common;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use common::*;
use funrun::model::{JobStatus, now_ms};
use funrun::webhooks::verify;
use serde_json::{Value, json};

const TOKEN: &str = "test-token-test-token-test-token-test-token-";

// ---- receiver ----------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum Answer {
    Status(u16),
    /// Answers 200 after this long (beyond the delivery timeout: a timeout).
    Slow(u64),
}

#[derive(Clone, Default)]
struct Received {
    at_ms: i64,
    headers: Vec<(String, String)>,
    body: String,
}

impl Received {
    fn header(&self, name: &str) -> &str {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
            .unwrap_or_default()
    }
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap()
    }
}

#[derive(Default)]
struct Receiver {
    script: VecDeque<Answer>,
    /// Answer when the script is empty (default 200).
    otherwise: Option<Answer>,
    received: Vec<Received>,
}

type Shared = Arc<Mutex<Receiver>>;

async fn receive(State(r): State<Shared>, headers: HeaderMap, body: String) -> StatusCode {
    let answer = {
        let mut r = r.lock().unwrap();
        r.received.push(Received {
            at_ms: now_ms(),
            headers: headers
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or_default().to_string()))
                .collect(),
            body,
        });
        r.script
            .pop_front()
            .or(r.otherwise)
            .unwrap_or(Answer::Status(200))
    };
    match answer {
        Answer::Status(s) => StatusCode::from_u16(s).unwrap(),
        Answer::Slow(ms) => {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            StatusCode::OK
        }
    }
}

async fn receiver(script: Vec<Answer>) -> (String, Shared) {
    let shared: Shared = Arc::new(Mutex::new(Receiver {
        script: script.into(),
        ..Default::default()
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = axum::Router::new()
        .fallback(axum::routing::post(receive))
        .with_state(shared.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{address}/hook"), shared)
}

struct Snapshot {
    received: Vec<Received>,
}

/// A copy of what arrived (no lock held across awaits).
fn snapshot(r: &Shared) -> Snapshot {
    Snapshot {
        received: r.lock().unwrap().received.clone(),
    }
}

fn received(r: &Shared) -> usize {
    r.lock().unwrap().received.len()
}

async fn until(what: &str, mut ok: impl FnMut() -> bool) {
    for _ in 0..1000 {
        if ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

// ---- funrun API and the deliverer -------------------------------------------

struct Api {
    url: String,
    client: reqwest::Client,
}

impl Api {
    async fn start(engine: Arc<funrun::engine::Engine>) -> Api {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = funrun::server::router(engine, TOKEN);
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Api {
            url: format!("http://{address}"),
            client: reqwest::Client::new(),
        }
    }

    async fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        account: &str,
    ) -> (u16, Value) {
        let mut request = self
            .client
            .request(method.parse().unwrap(), format!("{}{path}", self.url))
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-functions-account", account);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    async fn configure(&self, account: &str, url: &str, events: Value) -> String {
        let (status, config) = self
            .call(
                "PUT",
                "/v1/webhook",
                Some(json!({"url": url, "events": events})),
                account,
            )
            .await;
        assert_eq!(status, 200, "{config}");
        config["secret"].as_str().unwrap().to_string()
    }

    /// The gateway's loop, without SSRF checks: lease, POST, report.
    fn deliver(&self) -> tokio::task::JoinHandle<()> {
        let url = self.url.clone();
        tokio::spawn(async move {
            let client = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap();
            loop {
                let Ok(response) = client
                    .post(format!("{url}/internal/webhooks/lease"))
                    .bearer_auth(TOKEN)
                    .json(&json!({"waitMs": 2000}))
                    .send()
                    .await
                else {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                };
                let Ok(batch) = response.json::<Value>().await else {
                    continue;
                };
                for message in batch["messages"].as_array().cloned().unwrap_or_default() {
                    let client = client.clone();
                    let url = url.clone();
                    tokio::spawn(async move {
                        let started = std::time::Instant::now();
                        let mut request = client
                            .post(message["url"].as_str().unwrap())
                            .timeout(Duration::from_millis(
                                message["timeoutMs"].as_u64().unwrap(),
                            ))
                            .body(message["body"].as_str().unwrap().to_string());
                        for (k, v) in message["headers"].as_object().unwrap() {
                            request = request.header(k, v.as_str().unwrap());
                        }
                        let (status, error) = match request.send().await {
                            Ok(r) => (Some(r.status().as_u16()), None),
                            Err(e) if e.is_timeout() => (None, Some("timeout")),
                            Err(_) => (None, Some("connect_error")),
                        };
                        let _ = client
                            .post(format!("{url}/internal/webhooks/result"))
                            .bearer_auth(TOKEN)
                            .json(&json!({
                                "id": message["id"],
                                "attempt": message["attempt"],
                                "status": status,
                                "error": error,
                                "latencyMs": started.elapsed().as_millis() as u64,
                            }))
                            .send()
                            .await;
                    });
                }
            }
        })
    }
}

fn fast(o: &mut funrun::model::Options) {
    o.webhook.allow_http = true;
    o.webhook.timeout_ms = 300;
    o.webhook.retry_base_ms = 20;
    o.webhook.retry_max_ms = 100;
}

fn sender(n: u32) -> String {
    program(json!({
        "main": [
            {"repeat": n, "steps": [
                op_as("WebhookSend", json!({"payload": {"decision": "buy", "i": {"$var": "i"}}}), "sent")
            ]},
            {"return": {"$var": "sent"}}
        ],
        "boom": [{"throw": "nope"}],
        "probe": [
            {"let": "e", "value": null},
            {"try": [op("WebhookSend", json!({"payload": {"$arg": "payload"}}))], "catch": "e"},
            {"return": {"$var": "e"}}
        ],
    }))
}

// ---- tests ---------------------------------------------------------------------

#[tokio::test]
async fn function_to_receiver_end_to_end_signed_ordered_and_fast() {
    let h = Harness::with(fast);
    let api = Api::start(h.engine.clone()).await;
    let (url, rx) = receiver(vec![]).await;
    let secret = api.configure("acct", &url, json!([])).await;
    assert!(secret.starts_with("whsec_") && secret.len() == 70);
    let deliverer = api.deliver();
    h.deploy_ok("acct", "bot", &sender(1)).await;

    // Latency: from the send (createdAt) to the arrival, one at a time.
    let mut latencies = Vec::new();
    for round in 0..40 {
        let job = h.launch("acct", "bot", "main", json!(null), &format!("r{round}"));
        assert_eq!(h.settle("acct", &job.id).await.status, JobStatus::Succeeded);
        until("delivery", || received(&rx) == round + 1).await;
        let r = snapshot(&rx);
        let last = r.received.last().unwrap();
        latencies.push(last.at_ms - last.json()["createdAt"].as_i64().unwrap());
    }
    latencies.sort();
    let p50 = latencies[latencies.len() / 2];
    let p99 = latencies[latencies.len() - 1];
    eprintln!("webhook latency send→arrival over 40: p50 {p50} ms, max {p99} ms");
    assert!(p50 < 200, "p50 {p50} ms");

    let r = snapshot(&rx);
    let mut ids = std::collections::HashSet::new();
    for (i, m) in r.received.iter().enumerate() {
        let body = m.json();
        assert_eq!(
            body["seq"],
            json!(i as i64 + 1),
            "seq without holes, in order"
        );
        assert_eq!(m.header("x-zyrk-seq"), (i + 1).to_string());
        assert_eq!(m.header("x-zyrk-id"), body["id"].as_str().unwrap());
        assert!(
            ids.insert(body["id"].as_str().unwrap().to_string()),
            "unique ids"
        );
        assert_eq!(body["type"], "send");
        assert_eq!(body["data"]["decision"], "buy");
        assert_eq!(body["attempt"], 1);
        assert_eq!(body["index"], 0);
        assert!(body["executionId"].is_string());
        let now_s = now_ms() / 1000;
        assert!(verify(
            &secret,
            m.header("x-zyrk-signature"),
            &m.body,
            now_s,
            300
        ));
        assert!(!verify(
            "whsec_wrong",
            m.header("x-zyrk-signature"),
            &m.body,
            now_s,
            300
        ));
        assert!(!verify(
            &secret,
            m.header("x-zyrk-signature"),
            &format!("{} ", m.body),
            now_s,
            300
        ));
    }
    drop(r);
    deliverer.abort();
    h.close().await;
}

#[tokio::test]
async fn several_sends_keep_their_order_behind_a_failing_head() {
    let h = Harness::with(fast);
    let api = Api::start(h.engine.clone()).await;
    let (url, rx) = receiver(vec![Answer::Status(500), Answer::Status(503)]).await;
    api.configure("acct", &url, json!([])).await;
    let deliverer = api.deliver();
    h.deploy_ok("acct", "bot", &sender(5)).await;
    let job = h.launch("acct", "bot", "main", json!(null), "t");
    let done = h.settle("acct", &job.id).await;
    assert_eq!(done.result.unwrap()["seq"], 5);
    until("five deliveries", || received(&rx) == 7).await;
    let r = snapshot(&rx);
    let seqs: Vec<i64> = r
        .received
        .iter()
        .map(|m| m.json()["seq"].as_i64().unwrap())
        .collect();
    // The head is retried twice; nothing overtakes it.
    assert_eq!(seqs, vec![1, 1, 1, 2, 3, 4, 5]);
    let indexes: Vec<i64> = r.received[2..]
        .iter()
        .map(|m| m.json()["index"].as_i64().unwrap())
        .collect();
    assert_eq!(indexes, vec![0, 1, 2, 3, 4]);
    // Same id on every delivery attempt of a message, the attempt number grows.
    assert_eq!(
        r.received[0].header("x-zyrk-id"),
        r.received[2].header("x-zyrk-id")
    );
    assert_eq!(r.received[0].header("x-zyrk-delivery-attempt"), "1");
    assert_eq!(r.received[2].header("x-zyrk-delivery-attempt"), "3");
    drop(r);
    deliverer.abort();
    h.close().await;
}

#[tokio::test]
async fn retries_timeouts_500_and_429_then_the_log_shows_each_attempt() {
    let h = Harness::with(fast);
    let api = Api::start(h.engine.clone()).await;
    let (url, rx) = receiver(vec![
        Answer::Status(500),
        Answer::Status(429),
        Answer::Slow(600),
    ])
    .await;
    api.configure("acct", &url, json!([])).await;
    let deliverer = api.deliver();
    let (status, sent) = api
        .call("POST", "/v1/webhook/test", Some(json!({})), "acct")
        .await;
    assert_eq!(status, 202);
    until("four attempts", || received(&rx) == 4).await;
    until("acknowledged", || {
        h.db.tx(|s| s.webhook_deliveries("acct", 10)).unwrap()["pending"] == 0
    })
    .await;
    let (_, log) = api
        .call("GET", "/v1/webhook/deliveries?limit=10", None, "acct")
        .await;
    let outcomes: Vec<(Value, Value, Value)> = log["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .map(|a| {
            (
                a["outcome"].clone(),
                a["status"].clone(),
                a["error"].clone(),
            )
        })
        .collect();
    assert_eq!(
        outcomes,
        vec![
            (json!("retry"), json!(500), Value::Null),
            (json!("retry"), json!(429), Value::Null),
            (json!("retry"), Value::Null, json!("timeout")),
            (json!("delivered"), json!(200), Value::Null),
        ]
    );
    assert!(log["attempts"][0]["latencyMs"].is_number());
    assert_eq!(log["attempts"][0]["id"], sent["id"]);
    let r = snapshot(&rx);
    assert!(r.received.iter().all(|m| m.json()["type"] == "test"));
    drop(r);
    // A 4xx other than 408/429 fails at once.
    rx.lock().unwrap().script.push_back(Answer::Status(410));
    api.call("POST", "/v1/webhook/test", Some(json!({})), "acct")
        .await;
    until("failed", || {
        h.db.tx(|s| s.webhook_deliveries("acct", 10)).unwrap()["failed"]
            .as_array()
            .unwrap()
            .len()
            == 1
    })
    .await;
    let (_, log) = api
        .call("GET", "/v1/webhook/deliveries", None, "acct")
        .await;
    assert_eq!(log["failed"][0]["error"], "http_410");
    deliverer.abort();
    h.close().await;
}

#[tokio::test]
async fn gives_up_after_the_cap_then_the_next_message_goes_and_the_gap_shows() {
    let h = Harness::with(|o| {
        fast(o);
        o.webhook.give_up_ms = 400;
    });
    let api = Api::start(h.engine.clone()).await;
    let (url, rx) = receiver(vec![]).await;
    rx.lock().unwrap().otherwise = Some(Answer::Status(500));
    api.configure("acct", &url, json!([])).await;
    let deliverer = api.deliver();
    api.call("POST", "/v1/webhook/test", Some(json!({})), "acct")
        .await;
    until("failed for good", || {
        h.db.tx(|s| s.webhook_deliveries("acct", 10)).unwrap()["failed"]
            .as_array()
            .unwrap()
            .len()
            == 1
    })
    .await;
    let attempts = received(&rx);
    assert!(attempts >= 3, "{attempts} attempts in 400 ms");
    let (_, config) = api.call("GET", "/v1/webhook", None, "acct").await;
    assert_eq!(config["failed"], 1);
    assert_eq!(config["pending"], 0);
    rx.lock().unwrap().otherwise = Some(Answer::Status(204));
    api.call("POST", "/v1/webhook/test", Some(json!({})), "acct")
        .await;
    until("next delivered", || {
        rx.lock().unwrap().received.last().unwrap().json()["seq"] == 2
    })
    .await;
    deliverer.abort();
    h.close().await;
}

#[tokio::test]
async fn messages_survive_a_restart_and_a_lost_lease_is_given_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("funrun.sqlite");
    let mut options = test_options();
    fast(&mut options);
    let (url, rx) = receiver(vec![]).await;
    let first_id;
    {
        let db = Arc::new(funrun::store::Db::open(&path).unwrap());
        let engine = funrun::engine::Engine::new(
            db.clone(),
            options.clone(),
            funrun::testing::FakeUpstream::new(),
            funrun::sandbox::Pool::new(pool_config(dir.path())),
        )
        .unwrap();
        let api = Api::start(engine.clone()).await;
        api.configure("acct", &url, json!([])).await;
        let (_, a) = api
            .call("POST", "/v1/webhook/test", Some(json!({})), "acct")
            .await;
        api.call("POST", "/v1/webhook/test", Some(json!({})), "acct")
            .await;
        first_id = a["id"].as_str().unwrap().to_string();
        // A deliverer leased the head and died before reporting.
        let leased = db
            .tx(|s| s.lease_webhooks(10, &options.webhook, now_ms()))
            .unwrap();
        assert_eq!(leased.len(), 1);
        assert_eq!(leased[0]["id"], first_id.as_str());
        engine.stop().await;
    }
    let db = Arc::new(funrun::store::Db::open(&path).unwrap());
    let engine = funrun::engine::Engine::new(
        db,
        options.clone(),
        funrun::testing::FakeUpstream::new(),
        funrun::sandbox::Pool::new(pool_config(dir.path())),
    )
    .unwrap();
    let api = Api::start(engine.clone()).await;
    let deliverer = api.deliver();
    until("both delivered", || received(&rx) == 2).await;
    let r = snapshot(&rx);
    assert_eq!(r.received[0].header("x-zyrk-id"), first_id);
    // Delivery attempt 2: the lost lease counted as one.
    assert_eq!(r.received[0].header("x-zyrk-delivery-attempt"), "2");
    assert_eq!(r.received[1].json()["seq"], 2);
    drop(r);
    deliverer.abort();
    engine.stop().await;
}

#[tokio::test]
async fn accounts_are_isolated() {
    let h = Harness::with(fast);
    let api = Api::start(h.engine.clone()).await;
    let (slow_url, slow) = receiver(vec![]).await;
    slow.lock().unwrap().otherwise = Some(Answer::Status(500));
    let (url, rx) = receiver(vec![]).await;
    let secret_a = api.configure("a", &slow_url, json!([])).await;
    let secret_b = api.configure("b", &url, json!([])).await;
    assert_ne!(secret_a, secret_b);
    let deliverer = api.deliver();
    for _ in 0..3 {
        api.call("POST", "/v1/webhook/test", Some(json!({})), "a")
            .await;
        api.call("POST", "/v1/webhook/test", Some(json!({})), "b")
            .await;
    }
    // b is delivered while a's head keeps failing.
    until("b delivered", || received(&rx) == 3).await;
    let r = snapshot(&rx);
    let now_s = now_ms() / 1000;
    for (i, m) in r.received.iter().enumerate() {
        assert_eq!(m.json()["seq"], i as i64 + 1, "b has its own sequence");
        assert!(verify(
            &secret_b,
            m.header("x-zyrk-signature"),
            &m.body,
            now_s,
            300
        ));
        assert!(!verify(
            &secret_a,
            m.header("x-zyrk-signature"),
            &m.body,
            now_s,
            300
        ));
    }
    drop(r);
    let (_, a) = api.call("GET", "/v1/webhook", None, "a").await;
    let (_, b) = api.call("GET", "/v1/webhook", None, "b").await;
    assert_eq!(a["pending"], 3);
    assert_eq!(b["pending"], 0);
    assert_eq!(b["url"], url.as_str());
    let (_, c) = api.call("GET", "/v1/webhook", None, "c").await;
    assert_eq!(c, json!({"configured": false}));
    let (_, log_c) = api.call("GET", "/v1/webhook/deliveries", None, "c").await;
    assert_eq!(log_c["attempts"], json!([]));
    // Deleting a's webhook drops only a's queue.
    api.call("DELETE", "/v1/webhook", None, "a").await;
    let (_, b) = api.call("GET", "/v1/webhook", None, "b").await;
    assert_eq!(b["lastSeq"], 3);
    deliverer.abort();
    h.close().await;
}

#[tokio::test]
async fn quotas_and_errors_reach_the_function_with_clear_codes() {
    let h = Harness::with(|o| {
        fast(o);
        o.webhook.queue_per_account = 3;
        o.webhook.max_per_execution = 2;
        o.webhook.payload_bytes = 100;
    });
    let api = Api::start(h.engine.clone()).await;
    h.deploy_ok("acct", "bot", &sender(1)).await;
    let h = &h;
    let probe = |payload: Value, token: &str| {
        let job = h.launch("acct", "bot", "probe", json!({"payload": payload}), token);
        async move { h.settle("acct", &job.id).await.result.unwrap() }
    };
    assert_eq!(probe(json!(1), "p0").await, "webhook_not_configured");
    // No receiver at all: nothing is delivered (no deliverer runs).
    api.configure("acct", "http://127.0.0.1:9/hook", json!([]))
        .await;
    assert_eq!(
        probe(json!("x".repeat(200)), "p1").await,
        "webhook_payload_too_large"
    );
    for i in 0..3 {
        assert_eq!(probe(json!(i), &format!("q{i}")).await, Value::Null);
    }
    assert_eq!(probe(json!(4), "q4").await, "webhook_queue_full");
    // Uncaught, it fails the execution as a limit.
    let job = h.launch("acct", "bot", "main", json!(null), "m");
    let failed = h.settle("acct", &job.id).await;
    assert_eq!(failed.error.unwrap().code, "webhook_queue_full");
    let (status, _) = api
        .call("POST", "/v1/webhook/test", Some(json!({})), "acct")
        .await;
    assert_eq!(status, 429);
    // Per execution.
    api.call("DELETE", "/v1/webhook", None, "acct").await;
    api.configure("acct", "http://127.0.0.1:9/hook", json!([]))
        .await;
    h.deploy_ok("acct", "many", &sender(3)).await;
    let job = h.launch("acct", "many", "main", json!(null), "n");
    let failed = h.settle("acct", &job.id).await;
    assert_eq!(failed.error.unwrap().code, "webhook_limit");
    h.engine.stop().await;
}

#[tokio::test]
async fn opt_in_failure_alerts() {
    let h = Harness::with(fast);
    let api = Api::start(h.engine.clone()).await;
    let (url, rx) = receiver(vec![]).await;
    api.configure("acct", &url, json!([])).await;
    let deliverer = api.deliver();
    h.deploy_ok("acct", "bot", &sender(1)).await;
    let job = h.launch("acct", "bot", "boom", json!(null), "b1");
    assert_eq!(h.settle("acct", &job.id).await.status, JobStatus::Failed);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(received(&rx), 0, "not enabled: no alert");
    api.configure("acct", &url, json!(["failed"])).await;
    let job = h.launch("acct", "bot", "boom", json!(null), "b2");
    h.settle("acct", &job.id).await;
    until("alert", || received(&rx) == 1).await;
    let alert = rx.lock().unwrap().received[0].json();
    assert_eq!(alert["type"], "execution.failed");
    assert_eq!(alert["executionId"], job.id.as_str());
    assert_eq!(alert["data"]["error"]["code"], "user_error");
    // `limit` only: a program error is not a limit.
    api.configure("acct", &url, json!(["limit"])).await;
    let job = h.launch("acct", "bot", "boom", json!(null), "b3");
    h.settle("acct", &job.id).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(received(&rx), 1);
    deliverer.abort();
    h.close().await;
}

#[tokio::test]
async fn configuration_https_only_rotation_and_validation() {
    let h = Harness::new();
    let api = Api::start(h.engine.clone()).await;
    let (status, body) = api
        .call(
            "PUT",
            "/v1/webhook",
            Some(json!({"url": "http://bot.example/h"})),
            "acct",
        )
        .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (400, Some("invalid_request"))
    );
    let (status, _) = api
        .call(
            "PUT",
            "/v1/webhook",
            Some(json!({"url": "https://bot.example/h", "events": ["Bad!"]})),
            "acct",
        )
        .await;
    assert_eq!(status, 400);
    let (status, _) = api
        .call("POST", "/v1/webhook/test", Some(json!({})), "acct")
        .await;
    assert_eq!(status, 404);
    let secret = api
        .configure(
            "acct",
            "https://bot.example/h",
            json!(["limit", "cpu_limit"]),
        )
        .await;
    let (_, config) = api.call("GET", "/v1/webhook", None, "acct").await;
    assert_eq!(config["events"], json!(["limit", "cpu_limit"]));
    assert!(
        !config["secret"].as_str().unwrap().contains(&secret[10..60]),
        "masked"
    );
    // Updating keeps the secret and does not show it.
    let (_, updated) = api
        .call(
            "PUT",
            "/v1/webhook",
            Some(json!({"url": "https://bot2.example/h"})),
            "acct",
        )
        .await;
    assert_eq!(updated["secret"], config["secret"]);
    // Rotation: both secrets sign until the old one expires.
    let (_, rotated) = api
        .call("POST", "/v1/webhook/rotate", Some(json!({})), "acct")
        .await;
    let new_secret = rotated["secret"].as_str().unwrap().to_string();
    assert_ne!(new_secret, secret);
    assert!(rotated["previousSecretUntil"].as_i64().unwrap() > now_ms());
    api.call("POST", "/v1/webhook/test", Some(json!({})), "acct")
        .await;
    let leased =
        h.db.tx(|s| s.lease_webhooks(10, &h.engine.options.webhook, now_ms()))
            .unwrap();
    let signature = leased[0]["headers"]["x-zyrk-signature"].as_str().unwrap();
    let body = leased[0]["body"].as_str().unwrap();
    assert_eq!(signature.matches("v1=").count(), 2);
    let now_s = now_ms() / 1000;
    assert!(verify(&new_secret, signature, body, now_s, 300));
    assert!(verify(&secret, signature, body, now_s, 300));
    // A rotation ending at once drops the old secret.
    api.call(
        "POST",
        "/v1/webhook/rotate",
        Some(json!({"keepPreviousMs": 0})),
        "acct",
    )
    .await;
    let (_, config) = api.call("GET", "/v1/webhook", None, "acct").await;
    assert_eq!(config["previousSecret"], Value::Null);
    // The internal routes need the service token and refuse unknown bodies.
    let anonymous = reqwest::Client::new()
        .post(format!("{}/internal/webhooks/lease", api.url))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(anonymous.status().as_u16(), 401);
    let (status, _) = api
        .call("GET", "/v1/webhook/deliveries?limit=1000", None, "acct")
        .await;
    assert_eq!(status, 400);
    let summary = h.db.tx(|s| s.webhook_summary(now_ms())).unwrap();
    assert_eq!(summary[0]["account"], "acct");
    assert_eq!(summary[0]["pending"], 1);
    h.close().await;
}

#[tokio::test]
async fn a_stale_report_is_ignored() {
    let h = Harness::with(fast);
    let api = Api::start(h.engine.clone()).await;
    api.configure("acct", "http://127.0.0.1:9/h", json!([]))
        .await;
    api.call("POST", "/v1/webhook/test", Some(json!({})), "acct")
        .await;
    let options = h.engine.options.webhook.clone();
    let leased =
        h.db.tx(|s| s.lease_webhooks(10, &options, now_ms()))
            .unwrap();
    let id = leased[0]["id"].as_str().unwrap().to_string();
    // Nothing else is leased while the head is out.
    assert!(
        h.db.tx(|s| s.lease_webhooks(10, &options, now_ms()))
            .unwrap()
            .is_empty()
    );
    let report = |attempt: i64, status: u16| funrun::webhooks::Report {
        id: id.clone(),
        attempt,
        status: Some(status),
        ..Default::default()
    };
    assert!(
        !h.db
            .tx(|s| s.record_webhook(&report(7, 200), &options, now_ms()))
            .unwrap()
    );
    assert!(
        h.db.tx(|s| s.record_webhook(&report(1, 200), &options, now_ms()))
            .unwrap()
    );
    assert!(
        !h.db
            .tx(|s| s.record_webhook(&report(1, 200), &options, now_ms()))
            .unwrap()
    );
    h.close().await;
}
