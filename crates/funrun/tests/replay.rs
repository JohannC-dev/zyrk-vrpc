//! History replays: same deliveries as live, in replay order, batched, with
//! gaps, isolated from live state, subscriptions and the account stream,
//! cancellable and bounded.
mod common;

use std::time::Duration;

use common::{Harness, arg, op, op_as, program, ret, var};
use funrun::model::{Job, JobStatus, now_ms};
use serde_json::{Value, json};

const A: &str = "So11111111111111111111111111111111111111112";
const B: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const T0: i64 = 1_700_000_000_000;

/// A trade as token-api's `query::operation_in_order` writes it (no
/// `publishSeq` yet: the replay numbers its events).
fn trade(n: i64, mint: &str, ordered: bool) -> Value {
    json!({
        "id": format!("hash{n}"), "mint": mint, "pool": "pool", "protocol": "pumpfun",
        "trader": "wallet", "signature": format!("sig{n}"), "side": "buy",
        "token": {"raw": "1000", "amount": "0.001", "decimals": 6},
        "quote": {"mint": "sol", "raw": "10", "amount": "0.00000001", "decimals": 9},
        "time": {"ms": T0 + n * 1000, "precision": "provider_timestamp_ms", "receivedMs": T0 + n * 1000 + 300},
        "order": {"slot": 1000 + n, "ord": format!("490000:{n}:0"), "basis": "provider_hour_line_operation",
            "txIndex": if ordered { json!(n % 7) } else { Value::Null }, "eventIndex": null,
            "blockTimeMs": null, "flags": []},
        "publishSeq": null, "cumulativeQuoteRawAfter": null, "market": null,
    })
}

fn pool_event(n: i64, mint: &str, kind: &str) -> Value {
    json!({
        "type": "poolEvent", "kind": kind, "code": 1, "id": format!("hash{n}"), "mint": mint,
        "pool": "pool", "protocol": "pumpfun", "trader": null,
        "token": {"raw": "0"}, "quote": {"mint": "sol", "raw": "0"},
        "time": {"ms": T0 + n * 1000, "receivedMs": null},
        "order": {"slot": 1000 + n, "ord": format!("490000:{n}:65535"), "basis": "provider_hour_line_operation",
            "txIndex": 0, "eventIndex": null, "blockTimeMs": null, "flags": []},
        "publishSeq": null, "market": {"tokenReserveRaw": "1"},
    })
}

fn sub(trigger: Value) -> Value {
    json!({"function": "onEvents", "trigger": trigger})
}

/// Returns its delivery (so tests read what the function got), keeps a
/// counter in its state and emits the number of events.
fn code() -> String {
    program(json!({
        "onEvents": [
            op_as("StateGet", json!({"key": "n"}), "n"),
            {"if": {"$eq": [var("n"), null]}, "then": [
                op("StateSet", json!({"key": "n", "value": 1})),
            ], "else": [
                op("StateSet", json!({"key": "n", "value": {"$add": [var("n"), 1]}})),
            ]},
            op("Emit", json!({"value": {"$len": arg("events")}})),
            ret(arg("")),
        ],
        "slow": [{"sleep": 400}, ret(json!(null))],
        "subscribes": [
            op("Subscribe", json!({"name": "x", "subscription": {"function": "onEvents",
                "trigger": {"kind": "interval", "everyMs": 1000}, "recovery": "latest"}})),
            ret(json!(null)),
        ],
    }))
}

async fn start(h: &Harness, body: Value) -> Value {
    funrun::replay::start(&h.engine, "alice", "p", body).expect("replay starts")
}

fn record(h: &Harness, id: &str) -> Value {
    h.db.read(|s| s.replay("alice", id)).unwrap().unwrap()
}

/// Runs scheduling rounds until the replay ends.
async fn finish(h: &Harness, id: &str) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        h.engine.tick().await;
        h.engine.drain().await;
        let r = record(h, id);
        if r["status"] != "running" {
            // Let the last attempt record itself.
            h.engine.drain().await;
            return record(h, id);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "replay {id} did not end: {r}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn jobs(h: &Harness, id: &str) -> Vec<Job> {
    h.db.read(|s| s.replay_jobs("alice", id, 0, 1000)).unwrap()
}

/// The deliveries, as the function received them (its results).
fn deliveries(h: &Harness, id: &str) -> Vec<Value> {
    jobs(h, id)
        .into_iter()
        .map(|j| {
            assert_eq!(j.status, JobStatus::Succeeded, "{j:?}");
            j.result.unwrap()
        })
        .collect()
}

fn events(deliveries: &[Value]) -> Vec<Value> {
    deliveries
        .iter()
        .flat_map(|d| d["events"].as_array().unwrap().clone())
        .collect()
}

fn window() -> (i64, i64) {
    (T0, T0 + 3_600_000)
}

#[tokio::test]
async fn replays_deliver_in_order_batched_and_deterministically() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    {
        let mut s = h.upstream.state();
        for n in 1..=70 {
            s.history.push(trade(n, A, n % 10 != 0));
        }
        s.history.push(trade(71, B, true));
    }
    let (since, until) = window();
    let body = json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
        "sinceMs": since, "untilMs": until, "speed": "max"});
    let first = start(&h, body.clone()).await;
    let done = finish(&h, first["id"].as_str().unwrap()).await;
    assert_eq!(done["status"], "succeeded", "{done}");
    let one = deliveries(&h, first["id"].as_str().unwrap());
    assert_eq!(
        one.iter()
            .map(|d| d["events"].as_array().unwrap().len())
            .collect::<Vec<_>>(),
        [32, 32, 6],
        "at most 32 events per delivery"
    );
    let all = events(&one);
    let seqs: Vec<i64> = all
        .iter()
        .map(|e| e["operation"]["publishSeq"].as_i64().unwrap())
        .collect();
    assert_eq!(
        seqs,
        (1..=70).collect::<Vec<_>>(),
        "replay order, consecutive"
    );
    assert!(all.iter().all(|e| e["operation"]["mint"] == A));
    // Unknown chain position (txIndex null): flagged.
    let flagged: Vec<i64> = all
        .iter()
        .filter(|e| e["orderFallback"] == true)
        .map(|e| e["operation"]["publishSeq"].as_i64().unwrap())
        .collect();
    assert_eq!(flagged, [10, 20, 30, 40, 50, 60, 70]);
    assert_eq!(one[0]["kind"], "events");
    assert_eq!(one[0]["replay"]["simulated"], true);
    assert_eq!(
        one[2]["replay"]["clockMs"],
        T0 + 70_000,
        "the clock is the event time"
    );
    assert_eq!(done["progress"]["deliveries"], 3);
    assert_eq!(done["progress"]["eventsDelivered"], 70);
    assert_eq!(done["progress"]["fraction"], 1.0);
    // Same input, same deliveries (ids and clocks of the replay aside).
    let second = start(&h, body).await;
    finish(&h, second["id"].as_str().unwrap()).await;
    let two = deliveries(&h, second["id"].as_str().unwrap());
    let strip = |d: &[Value]| {
        d.iter()
            .map(|d| (d["events"].clone(), d["replay"]["clockMs"].clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(strip(&one), strip(&two));
    h.close().await;
}

#[tokio::test]
async fn replay_deliveries_equal_live_deliveries_of_the_same_events() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    let history: Vec<Value> = (1..=5).map(|n| trade(n, A, true)).collect();
    {
        let mut s = h.upstream.state();
        s.history = history.clone();
        // Live: the same operations, as token-api publishes them.
        s.market = history
            .iter()
            .enumerate()
            .map(|(i, e)| {
                let mut e = e.clone();
                e["publishSeq"] = json!(i as i64 + 1);
                e["cumulativeQuoteRawAfter"] = Value::Null;
                e["signalEligible"] = true.into();
                e["sinceCreationComplete"] = false.into();
                e
            })
            .collect();
        s.head = Some(0);
    }
    let trigger = json!({"kind": "trade", "mint": A});
    // A live subscription at cursor 0, the market at 5.
    h.db.tx(|s| {
        s.put_subscription(
            "alice",
            "p",
            &funrun::model::StoredSubscription {
                spec: funrun::model::decode_subscription(&json!({"function": "onEvents",
                    "trigger": trigger, "recovery": "replay"}))
                .unwrap(),
                name: "live".into(),
                cursor: 0,
                instance: None,
                next_at: now_ms(),
                paused: false,
                revision: String::new(),
            },
        )
    })
    .unwrap();
    h.upstream.state().head = None;
    h.events.tick(now_ms()).await;
    let live: Vec<Job> =
        h.db.read(|s| s.jobs(Some("alice"), Some("p"), 100))
            .unwrap()
            .into_iter()
            .filter(|j| j.subscription.as_deref() == Some("live"))
            .collect();
    assert_eq!(live.len(), 1);
    let live_events = live[0].args["events"].clone();
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": sub(trigger), "sinceMs": since, "untilMs": until}),
    )
    .await;
    finish(&h, r["id"].as_str().unwrap()).await;
    let replayed = events(&deliveries(&h, r["id"].as_str().unwrap()));
    assert_eq!(Value::Array(replayed), live_events, "same delivery as live");
    h.close().await;
}

#[tokio::test]
async fn history_gaps_are_delivered_in_place() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    {
        let mut s = h.upstream.state();
        s.history = (1..=6).map(|n| trade(n, A, true)).collect();
        s.history_coverage = Some(json!({"complete": false,
            "gaps": [{"fromMs": T0 + 3_500, "toMs": T0 + 4_500}]}));
    }
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "trade"})), "mints": [A],
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    let done = finish(&h, r["id"].as_str().unwrap()).await;
    let all = events(&deliveries(&h, r["id"].as_str().unwrap()));
    let kinds: Vec<&str> = all.iter().map(|e| e["kind"].as_str().unwrap()).collect();
    assert_eq!(
        kinds,
        ["trade", "trade", "trade", "gap", "trade", "trade", "trade"]
    );
    assert_eq!(all[3]["reason"], "history_gap");
    assert_eq!(all[3]["fromMs"], T0 + 3_500);
    assert_eq!(done["progress"]["gaps"], 1);
    // The tokens listed are the tokens read.
    assert_eq!(
        h.upstream.state().replay_queries[0].mints,
        Some(vec![A.to_string()])
    );
    h.close().await;
}

#[tokio::test]
async fn several_tokens_merge_in_replay_order_with_pool_events_and_volume_windows() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    {
        let mut s = h.upstream.state();
        s.history = vec![
            pool_event(1, B, "create"),
            trade(2, A, true),
            trade(3, B, true),
            trade(4, A, true),
            pool_event(5, A, "migrate"),
            trade(6, B, true),
        ];
    }
    let (since, until) = window();
    let pools = start(
        &h,
        json!({"subscription": sub(json!({"kind": "poolEvent"})), "mints": [A, B],
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    finish(&h, pools["id"].as_str().unwrap()).await;
    let got = events(&deliveries(&h, pools["id"].as_str().unwrap()));
    assert_eq!(
        got.iter()
            .map(|e| (e["event"]["mint"].clone(), e["event"]["kind"].clone()))
            .collect::<Vec<_>>(),
        [(json!(B), json!("create")), (json!(A), json!("migrate"))]
    );
    // Every token (no `mints`, no trigger mint), merged.
    let trades = start(
        &h,
        json!({"subscription": sub(json!({"kind": "trade"})),
            "sinceMs": since, "untilMs": since + 3_600_000}),
    )
    .await;
    finish(&h, trades["id"].as_str().unwrap()).await;
    let got = events(&deliveries(&h, trades["id"].as_str().unwrap()));
    assert_eq!(
        got.iter()
            .map(|e| e["operation"]["mint"].clone())
            .collect::<Vec<_>>(),
        [json!(A), json!(B), json!(A), json!(B)]
    );
    assert_eq!(
        h.upstream.state().replay_queries.last().unwrap().mints,
        None
    );
    // A windowed volume: fires once the window is observed and crossed.
    {
        let mut s = h.upstream.state();
        s.history = (1..=80).map(|n| trade(n, A, true)).collect();
    }
    let volume = start(
        &h,
        json!({"subscription": sub(json!({"kind": "volume", "mint": A, "thresholdRaw": "100",
            "windowMs": 10_000})), "sinceMs": since, "untilMs": until}),
    )
    .await;
    finish(&h, volume["id"].as_str().unwrap()).await;
    let got = events(&deliveries(&h, volume["id"].as_str().unwrap()));
    assert!(!got.is_empty());
    assert!(
        got.iter()
            .all(|e| e["kind"] == "volume" && e["windowMs"] == 10_000)
    );
    h.close().await;
}

#[tokio::test]
async fn intervals_tick_on_the_simulated_clock() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "interval", "everyMs": 1_000})),
            "sinceMs": T0, "untilMs": T0 + 40_000}),
    )
    .await;
    finish(&h, r["id"].as_str().unwrap()).await;
    let d = deliveries(&h, r["id"].as_str().unwrap());
    let at: Vec<i64> = events(&d)
        .iter()
        .map(|e| e["scheduledAt"].as_i64().unwrap())
        .collect();
    assert_eq!(at, (0..40).map(|i| T0 + i * 1_000).collect::<Vec<_>>());
    assert_eq!(d.len(), 2);
    assert!(
        h.upstream.state().replay_queries.is_empty(),
        "no history read"
    );
    h.close().await;
}

#[tokio::test]
async fn replays_never_touch_live_state_subscriptions_or_the_account_stream() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    h.db.tx(|s| {
        s.state_apply(
            "alice",
            "p",
            &[("n".to_string(), Some(json!(100)))].into_iter().collect(),
        )
    })
    .unwrap();
    let head = |h: &Harness| {
        h.db.read(|s| s.stream("alice", Some(0), 1000)).unwrap()["items"]
            .as_array()
            .unwrap()
            .len()
    };
    let before = head(&h);
    h.upstream.state().history = (1..=40).map(|n| trade(n, A, true)).collect();
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    let id = r["id"].as_str().unwrap();
    finish(&h, id).await;
    // The sandboxed state started empty: 2 deliveries counted 1, 2.
    let live = h.db.read(|s| s.state_get("alice", "p", "n")).unwrap();
    assert_eq!(live, Some(json!(100)), "live state unchanged");
    let sandboxed =
        h.db.read(|s| s.state_get("alice", &funrun::replay::state_owner("p", id), "n"))
            .unwrap();
    assert_eq!(sandboxed, Some(json!(2)));
    assert_eq!(head(&h), before, "nothing on the account stream");
    let emits = h.db.read(|s| s.replay_emits("alice", id, 0, 100)).unwrap();
    assert_eq!(
        emits
            .iter()
            .filter(|e| e["kind"] == "emitted")
            .map(|e| e["data"].clone())
            .collect::<Vec<_>>(),
        [json!(32), json!(8)]
    );
    // A replayed function that tries to subscribe fails, live is untouched.
    let r = start(
        &h,
        json!({"subscription": {"function": "subscribes", "trigger": {"kind": "trade", "mint": A}},
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    let done = finish(&h, r["id"].as_str().unwrap()).await;
    assert_eq!(done["status"], "failed");
    assert_eq!(done["error"]["code"], "delivery_failed");
    assert!(
        done["error"]["message"]
            .as_str()
            .unwrap()
            .contains("replay_isolated")
    );
    assert!(
        h.db.read(|s| s.subscriptions("alice", "p"))
            .unwrap()
            .is_empty()
    );
    h.close().await;
}

#[tokio::test]
async fn a_cancelled_replay_stops_and_cancels_its_execution() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    h.upstream.state().history = (1..=200).map(|n| trade(n, A, true)).collect();
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": {"function": "slow", "trigger": {"kind": "trade", "mint": A}},
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    let id = r["id"].as_str().unwrap();
    for _ in 0..200 {
        h.engine.tick().await;
        if jobs(&h, id).iter().any(|j| j.status == JobStatus::Running) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let cancelled = funrun::replay::cancel(&h.engine, "alice", id)
        .unwrap()
        .unwrap();
    assert_eq!(cancelled["status"], "cancelled");
    h.engine.drain().await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    h.engine.tick().await;
    h.engine.drain().await;
    let all = jobs(&h, id);
    assert_eq!(all.len(), 1, "no delivery after the cancel");
    assert_eq!(all[0].status, JobStatus::Cancelled);
    assert_eq!(record(&h, id)["status"], "cancelled");
    h.close().await;
}

#[tokio::test]
async fn replays_are_bounded_per_account_and_per_replay() {
    let h = Harness::with(|o| {
        o.replay.concurrent = 2;
        o.replay.per_day = 3;
        o.replay.max_deliveries = 1;
    });
    h.deploy_ok("alice", "p", &code()).await;
    h.upstream.state().history = (1..=100).map(|n| trade(n, A, true)).collect();
    let (since, until) = window();
    let body = json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
        "sinceMs": since, "untilMs": until});
    let a = start(&h, body.clone()).await;
    let _b = start(&h, body.clone()).await;
    let third = funrun::replay::start(&h.engine, "alice", "p", body.clone()).unwrap_err();
    assert_eq!(third.failure().code, "replay_concurrency_limit");
    let done = finish(&h, a["id"].as_str().unwrap()).await;
    assert_eq!(done["status"], "failed");
    assert_eq!(done["error"]["code"], "replay_delivery_limit");
    assert_eq!(done["progress"]["deliveries"], 1);
    assert!(done["usage"]["attempts"].as_u64().unwrap() >= 1, "{done}");
    let _c = start(&h, body.clone()).await;
    for id in [_b["id"].as_str().unwrap(), _c["id"].as_str().unwrap()] {
        finish(&h, id).await;
    }
    let fourth = funrun::replay::start(&h.engine, "alice", "p", body.clone()).unwrap_err();
    assert_eq!(fourth.failure().code, "replay_daily_limit");
    // Windows: one hour without a token list, 24 h with one.
    let all_tokens = json!({"subscription": sub(json!({"kind": "trade"})),
        "sinceMs": since, "untilMs": since + 2 * 3_600_000});
    let error = funrun::replay::start(&h.engine, "bob", "p", all_tokens).unwrap_err();
    assert_eq!(error.failure().code, "invalid_sdk_request", "{error:?}");
    let future = json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
        "sinceMs": now_ms(), "untilMs": now_ms() + 60_000});
    assert!(funrun::replay::start(&h.engine, "alice", "p", future).is_err());
    // The history read by replays counts in the account's reads.
    let reads = h.db.read(|s| s.measurements("alice")).unwrap()[0]["readBytes"]
        .as_i64()
        .unwrap();
    assert!(reads > 0);
    h.close().await;
}

#[tokio::test]
async fn a_restart_fails_running_replays() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    h.upstream.state().history = (1..=10).map(|n| trade(n, A, true)).collect();
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    let restarted = h.restart().unwrap();
    let after = record(&h, r["id"].as_str().unwrap());
    assert_eq!(after["status"], "failed");
    assert_eq!(after["error"]["code"], "service_restarted");
    restarted.stop().await;
    h.close().await;
}

/// Orchestrator side of a replay: deliveries per second with the test
/// sandbox (the function's own CPU comes on top). Run with
/// `cargo test --release -p funrun --test replay -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn throughput() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    let n = 32_000;
    h.upstream.state().history = (1..=n).map(|i| trade(i, A, true)).collect();
    let started = std::time::Instant::now();
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
            "sinceMs": T0, "untilMs": T0 + n * 1000 + 1}),
    )
    .await;
    let run = tokio::spawn({
        let engine = h.engine.clone();
        let events = h.events.clone();
        async move { engine.run_loop(events).await }
    });
    let id = r["id"].as_str().unwrap().to_string();
    loop {
        let r = record(&h, &id);
        if r["status"] != "running" {
            assert_eq!(r["status"], "succeeded", "{r}");
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let secs = started.elapsed().as_secs_f64();
    let deliveries = record(&h, &id)["progress"]["deliveries"].as_f64().unwrap();
    println!(
        "{n} events, {deliveries} deliveries in {secs:.2} s: {:.0} events/s, {:.0} deliveries/s",
        n as f64 / secs,
        deliveries / secs
    );
    run.abort();
}
