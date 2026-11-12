//! Port of `api.test.ts`: the HTTP API over a real socket.
mod common;

use common::*;
use serde_json::{Value, json};

const TOKEN: &str = "test-token-test-token-test-token-test-token-";

struct Server {
    url: String,
    client: reqwest::Client,
}

impl Server {
    async fn start(h: &Harness) -> Server {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = funrun::server::router(h.engine.clone(), TOKEN);
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Server {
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
        assert_eq!(response.headers()["cache-control"], "no-store");
        let text = response.text().await.unwrap();
        (
            status,
            serde_json::from_str(&text).unwrap_or(Value::String(text)),
        )
    }
}

#[tokio::test]
async fn http_deploy_run_collect_and_acknowledge_enforce_authorization_and_ownership() {
    let h = Harness::new();
    h.upstream.state().disabled.insert("disabled".into());
    let server = Server::start(&h).await;
    let anonymous = reqwest::get(format!("{}/v1/programs", server.url))
        .await
        .unwrap();
    assert_eq!(anonymous.status().as_u16(), 401);
    assert_eq!(
        anonymous.json::<Value>().await.unwrap(),
        json!({"error": "unauthorized"})
    );
    let live = reqwest::get(format!("{}/health/live", server.url))
        .await
        .unwrap();
    assert_eq!(
        live.json::<Value>().await.unwrap(),
        json!({"status": "alive"})
    );

    let (status, body) = server
        .call(
            "PUT",
            "/v1/programs/demo",
            Some(json!({"code": "x".repeat(2 * 1024 * 1024 + 10)})),
            "alice",
        )
        .await;
    assert_eq!(status, 429);
    assert_eq!(body["error"]["code"], "request_too_large");
    assert_eq!(
        server.call("GET", "/v1/programs", None, "disabled").await.0,
        403
    );
    assert_eq!(
        server
            .call("GET", "/v1/programs", None, "bad/account")
            .await
            .0,
        400
    );

    let code = program(json!({"main": [ret(json!({"answer": arg("")}))]}));
    let (status, deployed) = server
        .call(
            "PUT",
            "/v1/programs/demo",
            Some(json!({"code": code})),
            "alice",
        )
        .await;
    assert_eq!(status, 200, "{deployed}");
    assert_eq!(deployed["manifest"]["functions"], json!(["main"]));
    assert_eq!(deployed["version"].as_str().unwrap().len(), 64);
    let (status, unknown_key) = server
        .call(
            "PUT",
            "/v1/programs/demo",
            Some(json!({"code": "{}", "extra": 1})),
            "alice",
        )
        .await;
    assert_eq!(status, 400);
    assert_eq!(unknown_key["error"], "invalid_request");

    let (status, launched) = server
        .call(
            "POST",
            "/v1/programs/demo/invoke",
            Some(json!({"function": "main", "args": 42, "requestId": "one"})),
            "alice",
        )
        .await;
    assert_eq!(status, 202, "{launched}");
    assert_eq!(launched["status"], "queued");
    let id = launched["id"].as_str().unwrap().to_string();
    h.settle("alice", &id).await;
    let (_, collected) = server
        .call("GET", &format!("/v1/executions/{id}"), None, "alice")
        .await;
    assert_eq!(collected["status"], "succeeded");
    assert_eq!(collected["result"]["answer"], 42);
    assert_eq!(
        server
            .call("GET", &format!("/v1/executions/{id}"), None, "bob")
            .await
            .0,
        404
    );
    let (_, list) = server
        .call("GET", "/v1/programs/demo/executions", None, "alice")
        .await;
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert!(!list.to_string().contains("answer"));
    let (_, detail) = server.call("GET", "/v1/programs/demo", None, "alice").await;
    assert_eq!(detail["name"], "demo");
    assert_eq!(detail["subscriptions"], json!([]));
    let (_, programs) = server.call("GET", "/v1/programs", None, "alice").await;
    assert_eq!(programs[0]["name"], "demo");
    let (status, _) = server
        .call(
            "POST",
            &format!("/v1/executions/{id}/ack"),
            Some(json!({})),
            "alice",
        )
        .await;
    assert_eq!(status, 200);
    let (_, acked) = server
        .call("GET", &format!("/v1/executions/{id}"), None, "alice")
        .await;
    assert!(!acked.to_string().contains("answer"));
    let (_, events) = server
        .call("GET", "/v1/events?after_seq=0", None, "alice")
        .await;
    assert!(events["items"].as_array().unwrap().len() >= 3);
    assert_eq!(
        server
            .call("GET", "/v1/events?after_seq=-1", None, "alice")
            .await
            .0,
        400
    );
    let (_, measurements) = server.call("GET", "/v1/measurements", None, "alice").await;
    assert_eq!(measurements[0]["attempts"], 1);
    assert_eq!(
        server
            .call("GET", "/v1/programs/missing", None, "alice")
            .await
            .0,
        404
    );
    assert_eq!(
        server.call("GET", "/v1/nothing", None, "alice").await.0,
        404
    );
    let (status, refused) = server
        .call(
            "POST",
            "/v1/programs/demo/invoke",
            Some(json!({"function": "nope", "args": null, "requestId": "two"})),
            "alice",
        )
        .await;
    assert_eq!(status, 400);
    assert_eq!(refused["error"]["code"], "unknown_function");
    h.close().await;
}

#[tokio::test]
async fn pause_patches_only_paused() {
    let h = Harness::new();
    let server = Server::start(&h).await;
    let code = program(json!({"main": [ret(arg(""))]}));
    assert_eq!(
        server
            .call(
                "PUT",
                "/v1/programs/demo",
                Some(json!({"code": code})),
                "alice"
            )
            .await
            .0,
        200
    );
    let mut before = h.db.tx(|s| s.program("alice", "demo")).unwrap().unwrap();
    before.version = "concurrent-version".into();
    before.state_version += 7;
    h.db.tx(|s| s.put_program(&before)).unwrap();
    let (status, body) = server
        .call(
            "POST",
            "/v1/programs/demo/pause",
            Some(json!({"paused": true})),
            "alice",
        )
        .await;
    assert_eq!((status, body), (200, json!({"paused": true})));
    let after = h.db.tx(|s| s.program("alice", "demo")).unwrap().unwrap();
    assert!(after.paused);
    assert_eq!(after.version, "concurrent-version");
    assert_eq!(after.state_version, before.state_version);
    h.close().await;
}

#[tokio::test]
async fn cancel_route_stops_a_running_execution() {
    let h = Harness::new();
    let server = Server::start(&h).await;
    let code = program(json!({"main": [{"spin": true}]}));
    server
        .call(
            "PUT",
            "/v1/programs/demo",
            Some(json!({"code": code})),
            "alice",
        )
        .await;
    let (_, launched) = server
        .call(
            "POST",
            "/v1/programs/demo/invoke",
            Some(json!({"function": "main", "args": null, "requestId": "r"})),
            "alice",
        )
        .await;
    let id = launched["id"].as_str().unwrap().to_string();
    h.until_running("alice", &id).await;
    let (status, _) = server
        .call(
            "POST",
            &format!("/v1/executions/{id}/cancel"),
            Some(json!({})),
            "alice",
        )
        .await;
    assert_eq!(status, 200);
    h.engine.drain().await;
    let (_, job) = server
        .call("GET", &format!("/v1/executions/{id}"), None, "alice")
        .await;
    assert_eq!(job["status"], "cancelled");
    let (status, refused) = server
        .call(
            "POST",
            &format!("/v1/executions/{id}/ack"),
            Some(json!({})),
            "alice",
        )
        .await;
    assert_eq!(status, 400);
    assert_eq!(refused["error"]["code"], "execution_not_finished");
    h.close().await;
}

#[tokio::test]
async fn a_slow_gateway_cannot_hold_a_request_beyond_its_deadlines() {
    let h = Harness::with(|o| {
        o.authorize_ms = 300;
        o.deploy_ms = 300;
    });
    let server = Server::start(&h).await;
    let delay = std::sync::Arc::new(std::sync::Mutex::new(std::time::Duration::from_secs(5)));
    let d = delay.clone();
    h.upstream
        .set_allowed_hook(Some(std::sync::Arc::new(move || {
            let delay = *d.lock().unwrap();
            Box::pin(tokio::time::sleep(delay))
        })));
    let started = std::time::Instant::now();
    let (status, body) = server.call("GET", "/v1/programs", None, "alice").await;
    assert_eq!(status, 503);
    assert_eq!(body["error"]["code"], "authorization_unavailable");
    assert!(started.elapsed() < std::time::Duration::from_secs(3));

    // Authorization fits its deadline, but the deployment does not.
    *delay.lock().unwrap() = std::time::Duration::from_millis(200);
    let started = std::time::Instant::now();
    let code = program(json!({"main": [ret(json!(1))]}));
    let (status, body) = server
        .call(
            "PUT",
            "/v1/programs/demo",
            Some(json!({"code": code})),
            "alice",
        )
        .await;
    assert_eq!(status, 503, "{body}");
    assert_eq!(body["error"]["code"], "deployment_timeout");
    assert!(started.elapsed() < std::time::Duration::from_secs(3));
    h.upstream.set_allowed_hook(None);
    assert!(h.db.tx(|s| s.program("alice", "demo")).unwrap().is_none());
    h.close().await;
}

#[tokio::test]
async fn http_delete_removes_a_program_and_answers_404_after() {
    let h = Harness::new();
    let server = Server::start(&h).await;
    let code = program(json!({"main": [{"spin": true}]}));
    let (status, _) = server
        .call(
            "PUT",
            "/v1/programs/demo",
            Some(json!({"code": code})),
            "alice",
        )
        .await;
    assert_eq!(status, 200);
    let (_, launched) = server
        .call(
            "POST",
            "/v1/programs/demo/invoke",
            Some(json!({"function": "main", "args": null, "requestId": "one"})),
            "alice",
        )
        .await;
    let id = launched["id"].as_str().unwrap().to_string();
    h.until_running("alice", &id).await;
    // Another account cannot delete it.
    let (status, body) = server
        .call("DELETE", "/v1/programs/demo", None, "bob")
        .await;
    assert_eq!((status, body), (404, json!({"error": "program_not_found"})));
    let (status, body) = server
        .call("DELETE", "/v1/programs/demo", None, "alice")
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["deleted"], true);
    assert_eq!(body["removed"]["executions"], 1);
    assert_eq!(body["removed"]["cancelledExecutions"], 1);
    assert!(h.engine.running().is_empty());
    let (status, body) = server
        .call("DELETE", "/v1/programs/demo", None, "alice")
        .await;
    assert_eq!((status, body), (404, json!({"error": "program_not_found"})));
    let (status, _) = server.call("GET", "/v1/programs/demo", None, "alice").await;
    assert_eq!(status, 404);
    let (status, _) = server
        .call("GET", &format!("/v1/executions/{id}"), None, "alice")
        .await;
    assert_eq!(status, 404);
    let (status, _) = server
        .call("DELETE", "/v1/programs/bad name", None, "alice")
        .await;
    assert_eq!(status, 400);
    h.close().await;
}
