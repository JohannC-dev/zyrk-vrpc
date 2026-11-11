//! Replay parity with the SDK's local runner: the service's replay
//! (`crate::replay`) runs the shared fixture `fixtures/replay-parity.json`
//! and must deliver exactly its `expected` deliveries, which
//! `funrun/sdk/test/replay-parity.test.ts` checks against the local runner
//! (`local-replay.ts`). Both passing: both replays deliver the same events.
mod common;

use std::time::Duration;

use common::{Harness, arg, op, program, ret};
use funrun::model::JobStatus;
use serde_json::{Value, json};

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/replay-parity.json")).unwrap()
}

/// A fixture row as token-api's `query::operation_in_order` writes it.
fn operation(f: &Value, r: &Value) -> Value {
    let (hour, line) = (r["hour"].as_i64().unwrap(), r["line"].as_i64().unwrap());
    let ord = format!("{hour}:{line}:0");
    let quote_raw = (r["quote"].as_f64().unwrap() * 1e9).round() as u64;
    let tx = if r["ordered"] == true {
        json!(line % 7)
    } else {
        Value::Null
    };
    json!({
        "id": ord, "mint": f["mint"], "pool": null, "protocol": "pumpfun",
        "trader": f["wallet"], "signature": null, "side": r["side"],
        "token": {"raw": "1000000000", "amount": "1000", "decimals": 6},
        "quote": {"mint": "So11111111111111111111111111111111111111112",
            "raw": quote_raw.to_string(), "amount": r["quote"].to_string(), "decimals": 9},
        "time": {"ms": r["timeMs"], "precision": "provider_timestamp_ms", "receivedMs": null},
        "order": {"slot": 1000 + line, "ord": ord, "basis": "provider_hour_line_operation",
            "txIndex": tx, "eventIndex": null, "blockTimeMs": null, "flags": []},
        "publishSeq": null, "cumulativeQuoteRawAfter": null, "market": null,
    })
}

/// The SDK test's `NORMALIZE`.
fn normalize(delivery: &Value) -> Value {
    delivery["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            if e["kind"] == "gap" {
                json!([
                    "gap",
                    e["reason"],
                    e["fromMs"],
                    e["toMs"],
                    e["after"],
                    e["resumeAfter"],
                    e["missed"]
                ])
            } else {
                let o = &e["operation"];
                json!([
                    e["kind"],
                    o["order"]["ord"],
                    o["publishSeq"],
                    e.get("windowQuoteRaw").cloned().unwrap_or(Value::Null),
                    e["orderFallback"] == true
                ])
            }
        })
        .collect()
}

#[tokio::test]
async fn the_service_replay_delivers_the_local_runners_deliveries() {
    let f = fixture();
    let h = Harness::new();
    h.deploy_ok(
        "alice",
        "p",
        &program(json!({"on": [
            op("Emit", json!({"value": {"$len": arg("events")}})),
            ret(arg("")),
        ]})),
    )
    .await;
    {
        let mut s = h.upstream.state();
        s.history = f["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| operation(&f, r))
            .collect();
        s.history_coverage = Some(json!({"complete": false, "gaps": f["gaps"]}));
        s.history_sealed_until = f["sealedUntilMs"].as_i64();
    }
    let mut got = serde_json::Map::new();
    let sizes: Vec<Value> = std::iter::once(Value::Null)
        .chain(f["batchSizes"].as_array().cloned().unwrap_or_default())
        .collect();
    let runs = f["subscriptions"]
        .as_object()
        .unwrap()
        .iter()
        .flat_map(|(name, trigger)| sizes.iter().map(move |size| (name, trigger, size)));
    for (name, trigger, size) in runs {
        let name = match size {
            Value::Null => name.clone(),
            size => format!("{name}@{size}"),
        };
        let r = funrun::replay::start(
            &h.engine,
            "alice",
            "p",
            json!({"subscription": {"function": "on", "trigger": trigger},
                "sinceMs": f["sinceMs"], "untilMs": f["untilMs"], "speed": "max",
                "batchSize": size}),
        )
        .expect("replay starts");
        let id = r["id"].as_str().unwrap().to_string();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            h.engine.tick().await;
            h.engine.drain().await;
            let rec = h.db.read(|s| s.replay("alice", &id)).unwrap().unwrap();
            if rec["status"] != "running" && rec["status"] != "cancelling" {
                h.engine.drain().await;
                assert_eq!(rec["status"], "succeeded", "{name}: {rec}");
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "{name} did not end");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // What the user receives (the feed), as the SDK test checks the
        // local runner's: seq 1, 2, 3…, per delivery its emit (its number
        // of events) then its record.
        let feed = h.engine.feeds.read("alice", &id, 0, usize::MAX).unwrap();
        for (n, item) in feed.iter().enumerate() {
            assert_eq!(item["seq"], n as i64 + 1, "{name}");
        }
        for pair in feed.chunks(2) {
            assert_eq!(pair[0]["kind"], "emitted", "{name}");
            assert_eq!(pair[1]["kind"], "execution", "{name}");
            let events = pair[1]["execution"]["result"]["events"].as_array().unwrap();
            assert_eq!(pair[0]["data"], events.len(), "{name}");
        }
        let deliveries: Vec<Value> = feed
            .into_iter()
            .filter(|e| e["kind"] == "execution")
            .map(|e| serde_json::from_value::<funrun::model::Job>(e["execution"].clone()).unwrap())
            .map(|j| {
                assert_eq!(j.status, JobStatus::Succeeded, "{j:?}");
                normalize(&j.result.unwrap())
            })
            .collect();
        got.insert(name, Value::Array(deliveries));
    }
    assert_eq!(
        Value::Object(got),
        f["expected"],
        "the service's replay differs from the local runner's (fixtures/replay-parity.json)"
    );
    h.close().await;
}
