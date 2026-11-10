//! User storage (`ctx.storage`) through the whole engine: ops sent by a
//! sandbox, served for the attempt's own account, counted in its usage.
mod common;

use common::*;
use funrun::model::JobStatus;
use serde_json::{Value, json};

/// The engine and its storage directory (deleted when dropped).
fn with_storage(quota: u64) -> (Harness, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let h = Harness::with(|o| {
        o.storage.dir = Some(path);
        o.storage.min_free_bytes = 0;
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
async fn values_are_per_account_and_counted_in_usage_and_measurements() {
    let (h, _dir) = with_storage(1 << 20);
    let code = program(json!({
        "put": [op_as("StoragePut", json!({"area": "long", "key": "../k", "data": "aGVsbG8="}), "s"), ret(var("s.size"))],
        "get": [op_as("StorageGet", json!({"area": "long", "key": "../k"}), "v"), ret(var("v"))],
        "list": [op_as("StorageList", json!({"area": "long", "prefix": ".."}), "v"), ret(var("v"))],
        "usage": [op_as("StorageUsage", json!({"area": "long"}), "v"), ret(var("v"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    h.deploy_ok("bob", "p", &code).await;
    let put = h.launch("alice", "p", "put", json!(null), "put");
    let put = h.settle("alice", &put.id).await;
    assert_eq!(put.result, Some(json!(5)));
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
            assert!(text.contains("\"bytesUsed\":0"), "{text}");
        }
    }
    let usage = h.launch("alice", "p", "usage", json!(null), "usage");
    let usage = h.settle("alice", &usage.id).await.result.unwrap();
    assert_eq!(usage["bytesUsed"], 5);
    assert_eq!(usage["quotaBytes"], 500 * 1024 * 1024);

    let days = h.db.read(|s| s.measurements("alice")).unwrap();
    assert_eq!(days[0]["storageWrittenBytes"], 5);
    assert_eq!(days[0]["storageReadBytes"], 5);
    h.close().await;
}

#[tokio::test]
async fn parallel_executions_of_one_account_never_overshoot_the_quota() {
    // 1000 bytes; 16 executions write 200 bytes (base64 of 200 zero bytes) each.
    let (h, _dir) = with_storage(1000);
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
                json!(format!("k{i}")),
                &format!("r{i}"),
            )
        })
        .collect();
    let mut ok = 0;
    for job in jobs {
        let job = h.settle("alice", &job.id).await;
        match job.result {
            Some(Value::String(s)) if s == "ok" => ok += 1,
            Some(Value::String(s)) => assert_eq!(s, "storage_quota_exceeded"),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(ok, 5);
    let usage = h
        .engine
        .storage
        .as_ref()
        .unwrap()
        .usage("alice", funrun_proto::ipc::StorageArea::Short)
        .unwrap();
    assert_eq!(usage.bytes, 1000);
    h.close().await;
}

#[tokio::test]
async fn uploads_are_invisible_until_committed_and_dropped_with_the_execution() {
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
        "stat": [op_as("StorageStat", json!({"area": "short", "key": "big"}), "s"), ret(var("s"))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let left = h.launch("alice", "p", "left", json!(null), "left");
    assert_eq!(
        h.settle("alice", &left.id).await.status,
        JobStatus::Succeeded
    );
    let stat = h.launch("alice", "p", "stat", json!(null), "stat1");
    assert_eq!(h.settle("alice", &stat.id).await.result, Some(json!(null)));
    let storage = h.engine.storage.clone().unwrap();
    assert_eq!(
        std::fs::read_dir(storage.dir().join("tmp"))
            .unwrap()
            .count(),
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
        o.exec.storage_bytes = 4;
    });
    let code = program(json!({
        "main": [
            {"let": "out", "value": []},
            {"try": [op("StoragePut", json!({"area": "short", "key": "a\u{0}b", "data": "AA=="}))], "catch": "badKey"},
            {"try": [op("StoragePut", json!({"area": "short", "key": "k", "data": "not base64"}))], "catch": "badData"},
            {"try": [op("StorageUploadChunk", json!({"upload": "nope", "data": "AA=="}))], "catch": "badUpload"},
            {"try": [op("StoragePut", json!({"area": "short", "key": "k", "data": "AAAAAAAA"}))], "catch": "tooMuch"},
            ret(json!([var("badKey"), var("badData"), var("badUpload"), var("tooMuch")])),
        ],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let j = h.launch("alice", "p", "main", json!(null), "m");
    let j = h.settle("alice", &j.id).await;
    assert_eq!(
        j.result,
        Some(json!([
            "invalid_sdk_request",
            "invalid_sdk_request",
            "invalid_sdk_request",
            "storage_io_limit"
        ]))
    );
    h.close().await;

    let h = Harness::new();
    let code = program(json!({
        "main": [op("StorageStat", json!({"area": "long", "key": "k"}))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let j = h.launch("alice", "p", "main", json!(null), "m");
    let j = h.settle("alice", &j.id).await;
    assert_eq!(j.status, JobStatus::Failed);
    assert_eq!(j.error.unwrap().code, "storage_disabled");
    h.close().await;
}
