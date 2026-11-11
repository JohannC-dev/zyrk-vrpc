//! User storage through the whole engine: ops sent by a sandbox, served for
//! the attempt's own account, counted in its usage; and the same objects
//! over HTTP (`/v1/storage/*`), for the account of `x-functions-account`.
mod common;

use common::*;
use funrun::model::JobStatus;
use funrun_proto::ipc::StorageArea;
use serde_json::{Value, json};

const TOKEN: &str = "test-token-test-token-test-token-test-token-";

/// The engine and its storage directory (deleted when dropped).
fn with_storage(quota: u64) -> (Harness, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let h = Harness::with(|o| {
        o.storage.dir = Some(path);
        o.storage.min_free_bytes = 0;
        // Exact byte counts in assertions: no least charge per object
        // (its own unit test covers it); keys and metadata still count.
        o.storage.min_object_bytes = 0;
        o.storage.short.quota_bytes = quota;
    });
    (h, dir)
}

/// `{"let": "e", "value": "ok"}` then `try` the steps, catching the code in `e`.
fn attempt(steps: Value) -> Vec<Value> {
    vec![
        json!({"let": "e", "value": "ok"}),
        json!({"try": steps, "catch": "e"}),
    ]
}

#[tokio::test]
async fn objects_are_per_account_and_counted_in_usage_and_measurements() {
    let (h, _dir) = with_storage(1 << 20);
    let code = program(json!({
        "put": [op_as("StoragePut", json!({"area": "long", "key": "../k", "data": "aGVsbG8=",
            "options": {"contentType": "text/plain", "metadata": {"run": "1"}}}), "s"), ret(var("s"))],
        "get": [op_as("StorageGet", json!({"area": "long", "key": "../k"}), "v"), ret(var("v"))],
        "list": [op_as("StorageList", json!({"area": "long", "prefix": ".."}), "v"), ret(var("v"))],
        "usage": [op_as("StorageUsage", json!({"area": "long"}), "v"), ret(var("v"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    h.deploy_ok("bob", "p", &code).await;
    let put = h.launch("alice", "p", "put", json!(null), "put");
    let put = h.settle("alice", &put.id).await;
    let head = put.result.unwrap();
    assert_eq!(
        (&head["size"], &head["contentType"], &head["metadata"]),
        (&json!(5), &json!("text/plain"), &json!({"run": "1"}))
    );
    assert_eq!(put.usage.storage_write_bytes, 5);
    assert_eq!(put.usage.storage_calls, 1);

    let get = h.launch("alice", "p", "get", json!(null), "get");
    let get = h.settle("alice", &get.id).await;
    let value = get.result.unwrap();
    assert_eq!(value["data"], "aGVsbG8=");
    assert_eq!(value["size"], 5);
    assert_eq!(get.usage.storage_read_bytes, 5);

    // Bob's program, same key: nothing.
    for f in ["get", "list", "usage"] {
        let j = h.launch("bob", "p", f, json!(null), f);
        let j = h.settle("bob", &j.id).await;
        assert_eq!(j.status, JobStatus::Succeeded);
        let text = j.result.unwrap().to_string();
        assert!(!text.contains("aGVsbG8="), "{f}: {text}");
        if f == "usage" {
            assert!(text.contains("\"usedBytes\":0"), "{text}");
        }
    }
    let usage = h.launch("alice", "p", "usage", json!(null), "usage");
    let usage = h.settle("alice", &usage.id).await.result.unwrap();
    // 5 bytes + key "../k" + metadata "run"/"1".
    assert_eq!(usage["committedBytes"], 13);
    assert_eq!(usage["usedBytes"], 13);
    assert_eq!(usage["quotaBytes"], 500 * 1024 * 1024);

    let days = h.db.read(|s| s.measurements("alice")).unwrap();
    assert_eq!(days[0]["storageWrittenBytes"], 5);
    assert_eq!(days[0]["storageReadBytes"], 5);
    h.close().await;
}

#[tokio::test]
async fn parallel_executions_of_one_account_never_overshoot_the_quota() {
    // 1000 bytes; 16 executions write 200 bytes (base64 of 200 zero bytes) each.
    // Each object costs 200 bytes + its 3-byte key: room for exactly 5.
    let (h, _dir) = with_storage(1015);
    let data = funrun_proto::b64::encode(&[0u8; 200]);
    let code = program(json!({
        "main": attempt(json!([op("StoragePut", json!({"area": "short", "key": arg(""), "data": data}))]))
            .into_iter()
            .chain([ret(var("e"))])
            .collect::<Vec<_>>(),
    }));
    h.deploy_ok("alice", "p", &code).await;
    let jobs: Vec<_> = (0..16)
        .map(|i| {
            h.launch(
                "alice",
                "p",
                "main",
                json!(format!("k{i:02}")),
                &format!("r{i}"),
            )
        })
        .collect();
    let mut ok = 0;
    for job in jobs {
        let job = h.settle("alice", &job.id).await;
        match job.result {
            Some(Value::String(s)) if s == "ok" => ok += 1,
            Some(Value::String(s)) => assert_eq!(s, "quota_exceeded"),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(ok, 5);
    let usage = h
        .engine
        .storage
        .as_ref()
        .unwrap()
        .usage("alice", StorageArea::Short)
        .unwrap();
    assert_eq!((usage.committed_bytes, usage.used_bytes), (1015, 1015));
    h.close().await;
}

#[tokio::test]
async fn uploads_are_invisible_until_committed_and_cancelled_with_the_execution() {
    let (h, _dir) = with_storage(1 << 20);
    let code = program(json!({
        "left": [
            op_as("StorageUploadStart", json!({"area": "short", "key": "big"}), "u"),
            op("StorageUploadChunk", json!({"upload": var("u"), "data": "AAAA"})),
            ret(json!(null)),
        ],
        "full": [
            op_as("StorageUploadStart", json!({"area": "short", "key": "big"}), "u"),
            op("StorageUploadChunk", json!({"upload": var("u"), "data": "AAAA"})),
            op("StorageUploadChunk", json!({"upload": var("u"), "data": "AQID"})),
            op_as("StorageUploadCommit", json!({"upload": var("u")}), "s"),
            ret(var("s.size")),
        ],
        "head": [op_as("StorageHead", json!({"area": "short", "key": "big"}), "s"), ret(var("s"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let left = h.launch("alice", "p", "left", json!(null), "left");
    assert_eq!(
        h.settle("alice", &left.id).await.status,
        JobStatus::Succeeded
    );
    let head = h.launch("alice", "p", "head", json!(null), "head1");
    assert_eq!(h.settle("alice", &head.id).await.result, Some(json!(null)));
    let storage = h.engine.storage.clone().unwrap();
    assert_eq!(
        std::fs::read_dir(storage.dir().join("tmp"))
            .unwrap()
            .count(),
        0
    );
    // The ledger entry was cancelled with its execution.
    assert_eq!(
        storage
            .usage("alice", StorageArea::Short)
            .unwrap()
            .used_bytes,
        0
    );
    let full = h.launch("alice", "p", "full", json!(null), "full");
    assert_eq!(h.settle("alice", &full.id).await.result, Some(json!(6)));
    h.close().await;
}

#[tokio::test]
async fn invalid_requests_limits_and_disabled_storage_are_clear_errors() {
    let dir = tempfile::tempdir().unwrap();
    let h = Harness::with(|o| {
        o.storage.dir = Some(dir.path().to_path_buf());
        o.storage.min_free_bytes = 0;
        o.exec.storage_bytes = 8;
    });
    let code = program(json!({
        "main": [
            {"try": [op("StoragePut", json!({"area": "short", "key": "a\u{0}b", "data": "AA=="}))], "catch": "badKey"},
            {"try": [op("StoragePut", json!({"area": "short", "key": "k", "data": "not base64"}))], "catch": "badData"},
            {"try": [op("StorageUploadChunk", json!({"upload": "nope", "data": "AA=="}))], "catch": "badUpload"},
            {"try": [op("StoragePut", json!({"area": "short", "key": "k", "data": "PGh0bWw+",
                "options": {"contentType": "text/plain"}}))], "catch": "html"},
            {"try": [op("StoragePut", json!({"area": "short", "key": "k", "data": "AAAAAAAA"}))], "catch": "tooMuch"},
            ret(json!([var("badKey"), var("badData"), var("badUpload"), var("html"), var("tooMuch")])),
        ],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let j = h.launch("alice", "p", "main", json!(null), "m");
    let j = h.settle("alice", &j.id).await;
    assert_eq!(
        j.result,
        Some(json!([
            "invalid_request",
            "invalid_request",
            "invalid_request",
            "blocked_type",
            "io_limit"
        ]))
    );
    h.close().await;

    let h = Harness::new();
    let code = program(json!({
        "main": [op("StorageHead", json!({"area": "long", "key": "k"}))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let j = h.launch("alice", "p", "main", json!(null), "m");
    let j = h.settle("alice", &j.id).await;
    assert_eq!(j.status, JobStatus::Failed);
    assert_eq!(j.error.unwrap().code, "unavailable");
    h.close().await;
}

// ---- HTTP -----------------------------------------------------------------

struct Http {
    url: String,
    client: reqwest::Client,
}

impl Http {
    async fn start(h: &Harness) -> Http {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = funrun::server::router(h.engine.clone(), TOKEN);
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Http {
            url: format!("http://{address}"),
            client: reqwest::Client::new(),
        }
    }

    fn request(&self, method: &str, path: &str, account: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method.parse().unwrap(), format!("{}{path}", self.url))
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-functions-account", account)
    }
}

#[tokio::test]
async fn http_reads_what_functions_wrote_with_ranges_etags_and_metadata() {
    let (h, _dir) = with_storage(1 << 30);
    let http = Http::start(&h).await;
    let code = program(json!({
        "put": [op_as("StoragePut", json!({"area": "short", "key": "bt/run 1.csv", "data": "YSxiCjEsMgo=",
            "options": {"contentType": "text/csv", "metadata": {"strategy": "momentum"}}}), "s"), ret(var("s"))],
        "read": [op_as("StorageHead", json!({"area": "long", "key": "in/data.bin"}), "v"), ret(var("v.metadata"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let put = h.launch("alice", "p", "put", json!(null), "put");
    assert_eq!(
        h.settle("alice", &put.id).await.status,
        JobStatus::Succeeded
    );

    let path = "/v1/storage/short/bt/run%201.csv";
    let r = http.request("GET", path, "alice").send().await.unwrap();
    assert_eq!(r.status(), 200);
    let headers = r.headers().clone();
    assert_eq!(headers["content-type"], "text/csv");
    assert_eq!(headers["content-length"], "8");
    assert_eq!(headers["x-meta-strategy"], "momentum");
    assert_eq!(headers["x-content-type-options"], "nosniff");
    assert!(headers["x-expires-at"].to_str().unwrap().ends_with('Z'));
    assert!(headers.contains_key("last-modified"));
    let etag = headers["etag"].to_str().unwrap().to_string();
    assert_eq!(r.bytes().await.unwrap().as_ref(), b"a,b\n1,2\n");

    let r = http
        .request("GET", path, "alice")
        .header("if-none-match", &etag)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 304);
    let r = http
        .request("GET", path, "alice")
        .header("range", "bytes=4-")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 206);
    assert_eq!(r.headers()["content-range"], "bytes 4-7/8");
    assert_eq!(r.bytes().await.unwrap().as_ref(), b"1,2\n");
    let r = http
        .request("GET", path, "alice")
        .header("range", "bytes=8-")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 416);
    let r = http.request("HEAD", path, "alice").send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["content-length"], "8");
    assert!(r.bytes().await.unwrap().is_empty());

    let list: Value = http
        .request("GET", "/v1/storage/short?prefix=bt%2F&limit=10", "alice")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list["objects"][0]["key"], "bt/run 1.csv");
    assert_eq!(list["objects"][0]["contentType"], "text/csv");
    assert_eq!(list["cursor"], Value::Null);

    // A dataset uploaded over HTTP feeds a function.
    let body = vec![7u8; 3 * 1024 * 1024 + 5];
    let r = http
        .request("PUT", "/v1/storage/long/in/data.bin", "alice")
        .header("content-type", "application/octet-stream")
        .header("x-meta-source", "upload")
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201);
    let created: Value = r.json().await.unwrap();
    assert_eq!(created["size"], body.len());
    let read = h.launch("alice", "p", "read", json!(null), "read");
    let read = h.settle("alice", &read.id).await;
    assert_eq!(read.result, Some(json!({"source": "upload"})));
    // `If-None-Match: *` is Lakebed's `ifAbsent`.
    let r = http
        .request("PUT", "/v1/storage/long/in/data.bin", "alice")
        .header("if-none-match", "*")
        .body("x")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 409);

    let usage: Value = http
        .request("GET", "/v1/storage/usage", "alice")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // Bodies + keys + metadata.
    assert_eq!(usage["short"]["committedBytes"], 8 + 12 + 16);
    assert_eq!(usage["long"]["committedBytes"], body.len() + 11 + 12);
    let days = h.db.read(|s| s.measurements("alice")).unwrap();
    assert!(days[0]["storageWrittenBytes"].as_u64().unwrap() >= body.len() as u64);
    assert!(days[0]["storageReadBytes"].as_u64().unwrap() >= 8);

    let r = http.request("DELETE", path, "alice").send().await.unwrap();
    assert_eq!(r.status(), 204);
    let r = http.request("DELETE", path, "alice").send().await.unwrap();
    assert_eq!(r.status(), 204);
    let r = http.request("GET", path, "alice").send().await.unwrap();
    assert_eq!(r.status(), 404);
    let error: Value = r.json().await.unwrap();
    assert_eq!(error["error"]["code"], "not_found");
    h.close().await;
}

#[tokio::test]
async fn http_is_isolated_per_account_and_refuses_disabled_accounts_and_bad_uploads() {
    let (h, _dir) = with_storage(1 << 20);
    h.upstream.state().disabled.insert("mallory".into());
    let http = Http::start(&h).await;
    let r = http
        .request("PUT", "/v1/storage/short/secret", "alice")
        .body("alice's data")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201);
    // The account is the header, never the path: bob sees nothing of alice.
    for (method, path) in [
        ("GET", "/v1/storage/short/secret"),
        ("HEAD", "/v1/storage/short/secret"),
        ("GET", "/v1/storage/short/alice/secret"),
        ("GET", "/v1/storage/short/..%2Falice%2Fsecret"),
    ] {
        let r = http.request(method, path, "bob").send().await.unwrap();
        assert_eq!(r.status(), 404, "{method} {path}");
    }
    let list: Value = http
        .request("GET", "/v1/storage/short", "bob")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list["objects"], json!([]));
    let r = http
        .request("DELETE", "/v1/storage/short/secret", "bob")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 204);
    let r = http
        .request("GET", "/v1/storage/short/secret", "alice")
        .send()
        .await
        .unwrap();
    assert_eq!(r.bytes().await.unwrap().as_ref(), b"alice's data");

    // Functions disabled for the account: refused before any storage access.
    let r = http
        .request("GET", "/v1/storage/short/secret", "mallory")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    let r = http
        .client
        .get(format!("{}/v1/storage/short/secret", http.url))
        .header("x-functions-account", "alice")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    // Blocked types, quota, size and validation, with Lakebed's statuses.
    let put = |path: &str, body: Vec<u8>, content_type: &str| {
        http.request("PUT", path, "alice")
            .header("content-type", content_type)
            .body(body)
            .send()
    };
    let status = |r: reqwest::Response| r.status().as_u16();
    let cases: [(&str, &[u8], &str, u16); 4] = [
        ("/v1/storage/short/page", b"<html>", "text/plain", 415),
        ("/v1/storage/short/page", b"ok", "text/html", 415),
        ("/v1/storage/short/a.exe", b"MZ\x90\x00", "image/png", 415),
        ("/v1/storage/medium/k", b"1", "x/y", 400),
    ];
    for (path, body, content_type, expected) in cases {
        let got = status(put(path, body.to_vec(), content_type).await.unwrap());
        assert_eq!(got, expected, "{path} {content_type}");
    }
    let over = put("/v1/storage/short/big", vec![0; (1 << 20) + 1], "x/y");
    assert_eq!(status(over.await.unwrap()), 413);
    let r = http
        .request("PUT", "/v1/storage/short/m", "alice")
        .header("x-meta-Bad_Name", "v")
        .body("1")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
    let r = http
        .request("GET", "/v1/storage/short?limit=0", "alice")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
    let storage = h.engine.storage.clone().unwrap();
    assert_eq!(
        std::fs::read_dir(storage.dir().join("tmp"))
            .unwrap()
            .count(),
        0
    );
    let u = storage.usage("alice", StorageArea::Short).unwrap();
    // 12 bytes + key "secret".
    assert_eq!((u.used_bytes, u.committed_bytes), (18, 18));
    h.close().await;
}

#[tokio::test]
async fn http_durable_area_and_conditional_writes() {
    let (h, _dir) = with_storage(1 << 20);
    let http = Http::start(&h).await;
    let path = "/v1/storage/durable/bot/positions.json";
    let put = |body: &'static str, if_match: Option<&str>, account: &str| {
        let mut request = http
            .request("PUT", path, account)
            .header("content-type", "application/json")
            .body(body);
        if let Some(etag) = if_match {
            request = request.header("if-match", etag);
        }
        request.send()
    };
    let r = put("{\"btc\":1}", None, "alice").await.unwrap();
    assert_eq!(r.status(), 201);
    let etag = r.headers()["etag"].to_str().unwrap().to_string();
    let created: Value = r.json().await.unwrap();
    assert_eq!(created["expiresAt"], Value::Null);

    // Durable: no expiry header, `null` in listings, its own usage.
    let r = http.request("GET", path, "alice").send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert!(!r.headers().contains_key("x-expires-at"));
    let list: Value = http
        .request("GET", "/v1/storage/durable?prefix=bot%2F", "alice")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list["objects"][0]["expiresAt"], Value::Null);
    let usage: Value = http
        .request("GET", "/v1/storage/usage", "alice")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(usage["durable"]["committedBytes"], 9 + 18);
    assert_eq!(usage["durable"]["ttlMs"], Value::Null);
    assert_eq!(usage["durable"]["quotaBytes"], 50 * 1024 * 1024);

    // Two writers holding the same etag: exactly one wins, the other gets 412.
    let (a, b) = tokio::join!(
        put("{\"btc\":2}", Some(&etag), "alice"),
        put("{\"btc\":3}", Some(&etag), "alice")
    );
    let mut statuses = [a.unwrap().status().as_u16(), b.unwrap().status().as_u16()];
    statuses.sort();
    assert_eq!(statuses, [201, 412]);
    let r = put("{\"btc\":4}", Some(&etag), "alice").await.unwrap();
    assert_eq!(r.status(), 412);
    let error: Value = r.json().await.unwrap();
    assert_eq!(error["error"]["code"], "precondition_failed");

    // Bob holds alice's etag: it means nothing for his account.
    let current = http.request("HEAD", path, "alice").send().await.unwrap();
    let current = current.headers()["etag"].to_str().unwrap().to_string();
    assert_eq!(
        put("{}", Some(&current), "bob").await.unwrap().status(),
        412
    );
    let r = http
        .request("DELETE", path, "bob")
        .header("if-match", &current)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 412);

    // `If-None-Match: *` is ifAbsent; DELETE with a stale etag is refused.
    let r = http
        .request("PUT", path, "alice")
        .header("if-none-match", "*")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 409);
    let r = http
        .request("DELETE", path, "alice")
        .header("if-match", &etag)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 412);
    let r = http
        .request("DELETE", path, "alice")
        .header("if-match", &current)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 204);
    let r = http.request("GET", path, "alice").send().await.unwrap();
    assert_eq!(r.status(), 404);
    // There is no touch route.
    let r = http
        .request("POST", &format!("{path}?touch"), "alice")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 405);
    h.close().await;
}

#[tokio::test]
async fn http_counts_bytes_sent_serves_xml_as_download_and_refuses_etag_if_none_match() {
    let (h, _dir) = with_storage(1 << 30);
    let http = Http::start(&h).await;
    let svg = "<svg xmlns=\"http://www.w3.org/2000/svg\"><script>alert(1)</script></svg>";
    for (key, content_type) in [
        ("a.svg", "image/svg+xml"),
        ("a.xml", "application/xml"),
        ("b.xml", "text/xml"),
    ] {
        let r = http
            .request("PUT", &format!("/v1/storage/long/{key}"), "alice")
            .header("content-type", content_type)
            .body(svg)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 201, "{key}");
        let r = http
            .request("GET", &format!("/v1/storage/long/{key}"), "alice")
            .send()
            .await
            .unwrap();
        assert_eq!(r.headers()["content-type"], content_type);
        assert_eq!(r.headers()["content-disposition"], "attachment", "{key}");
    }
    let r = http
        .request("PUT", "/v1/storage/long/a.svg", "alice")
        .header("if-none-match", "\"some-etag\"")
        .body("x")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
    let error: Value = r.json().await.unwrap();
    assert_eq!(error["error"]["code"], "invalid_request");

    // Only the bytes actually sent count: a 4-byte range, then a body the
    // client drops after the first chunk.
    let before = |days: &Value| {
        (
            days[0]["storageReadBytes"].as_u64().unwrap(),
            days[0]["storageCalls"].as_u64().unwrap(),
        )
    };
    let (read0, calls0) = before(&h.db.read(|s| s.measurements("alice")).unwrap());
    let r = http
        .request("GET", "/v1/storage/long/a.svg", "alice")
        .header("range", "bytes=0-3")
        .send()
        .await
        .unwrap();
    assert_eq!(r.bytes().await.unwrap().len(), 4);
    let big = vec![1u8; 8 * 1024 * 1024];
    let r = http
        .request("PUT", "/v1/storage/long/big", "alice")
        .body(big)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201);
    let r = http
        .request("GET", "/v1/storage/long/big", "alice")
        .send()
        .await
        .unwrap();
    let mut r = r;
    let first = r.chunk().await.unwrap().unwrap();
    assert!(!first.is_empty());
    drop(r);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let days = h.db.read(|s| s.measurements("alice")).unwrap();
    let (read1, calls1) = before(&days);
    assert!(read1 - read0 >= 4 + first.len() as u64);
    assert!(read1 - read0 < 4 + 8 * 1024 * 1024, "{read0} {read1}");
    assert_eq!(calls1 - calls0, 3);
    assert!(days[0]["storageMs"].as_f64().unwrap() > 0.0);
    h.close().await;
}

#[tokio::test]
async fn http_storage_requests_of_one_account_are_bounded() {
    let (h, _dir) = with_storage(1 << 30);
    let http = Http::start(&h).await;
    let storage = h.engine.storage.clone().unwrap();
    storage
        .put(
            "alice",
            StorageArea::Long,
            "big",
            &vec![7u8; 32 << 20],
            Default::default(),
        )
        .unwrap();
    // Four downloads that the client does not read: they keep their slots.
    let mut held = Vec::new();
    for _ in 0..4 {
        let r = http
            .request("GET", "/v1/storage/long/big", "alice")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        held.push(r);
    }
    let r = http
        .request("GET", "/v1/storage/usage", "alice")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 429);
    let body: Value = r.json().await.unwrap();
    assert_eq!(body["error"]["code"], "storage_busy");
    // Another account is not held back.
    let r = http
        .request("GET", "/v1/storage/usage", "bob")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    drop(held);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let r = http
            .request("GET", "/v1/storage/usage", "alice")
            .send()
            .await
            .unwrap();
        if r.status() == 200 {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "slots never freed");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    h.close().await;
}

#[tokio::test]
async fn a_peer_that_stops_reading_loses_its_connection() {
    use tokio::io::AsyncWriteExt;
    let (near, _far) = tokio::io::duplex(64);
    let mut guarded = funrun::server::StallGuard::new(near, std::time::Duration::from_millis(100));
    let started = std::time::Instant::now();
    let error = guarded.write_all(&[0u8; 4096]).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
    assert!(started.elapsed() < std::time::Duration::from_secs(2));
}
