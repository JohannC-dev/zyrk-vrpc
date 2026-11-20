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
        // Starts children (they sleep), reads a live execution whose id is
        // the signature of the first trade, writes state.
        "spawns": [
            {"repeat": 4, "steps": [op("JobStart", json!({"function": "child", "args": null}))]},
            {"try": [op("JobResult", json!({"id": arg("events.0.operation.signature")}))], "catch": "e"},
            ret(var("e")),
        ],
        "child": [
            op("StateSet", json!({"key": "child", "value": 1})),
            op("Emit", json!({"value": "from child"})),
            {"sleep": 150},
            ret(json!(null)),
        ],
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
        if r["status"] != "running" && r["status"] != "cancelling" {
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

/// What the replay sent its user so far (`GET /replays/{id}/emits`), not
/// read yet (reading after 0 frees nothing).
fn feed(h: &Harness, id: &str) -> Vec<Value> {
    h.engine
        .feeds
        .read("alice", id, 0, usize::MAX)
        .unwrap_or_default()
}

/// `ctx.emit` values of the replay, as its feed sent them.
fn emits(h: &Harness, id: &str) -> Vec<Value> {
    feed(h, id)
        .into_iter()
        .filter(|e| e["kind"] == "emitted")
        .collect()
}

/// Executions of the replay: final records from its feed, then the jobs
/// still in the store.
fn jobs(h: &Harness, id: &str) -> Vec<Job> {
    let mut out: Vec<Job> = feed(h, id)
        .into_iter()
        .filter(|e| e["kind"] == "execution")
        .map(|e| serde_json::from_value(e["execution"].clone()).unwrap())
        .collect();
    out.extend(h.db.read(|s| s.replay_jobs("alice", id, 0, 1000)).unwrap());
    out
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
    let fired: Vec<&Value> = got.iter().filter(|e| e["kind"] == "volume").collect();
    assert!(!fired.is_empty());
    assert!(fired.iter().all(|e| e["windowMs"] == 10_000));
    // As live: the trades seen before the window was observed are reported once.
    let unobserved: Vec<&Value> = got.iter().filter(|e| e["kind"] == "gap").collect();
    assert_eq!(unobserved.len(), 1, "{got:?}");
    assert_eq!(unobserved[0]["reason"], "window_not_observed");
    h.close().await;
}

#[tokio::test]
async fn intervals_tick_on_the_simulated_clock() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "interval", "everyMs": 1_000})),
            "sinceMs": T0, "untilMs": T0 + 10_000}),
    )
    .await;
    finish(&h, r["id"].as_str().unwrap()).await;
    let d = deliveries(&h, r["id"].as_str().unwrap());
    let at: Vec<i64> = events(&d)
        .iter()
        .map(|e| e["scheduledAt"].as_i64().unwrap())
        .collect();
    assert_eq!(at, (0..10).map(|i| T0 + i * 1_000).collect::<Vec<_>>());
    assert_eq!(d.len(), 10, "one tick per delivery, as live");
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
    let emits = emits(&h, id);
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
    // Inline deliveries: the first one (400 ms) is running.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let cancelled = funrun::replay::cancel(&h.engine, "alice", id)
        .unwrap()
        .unwrap();
    assert_eq!(cancelled["status"], "cancelling", "until the driver stops");
    h.engine.drain().await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    h.engine.tick().await;
    h.engine.drain().await;
    let all = jobs(&h, id);
    assert_eq!(all.len(), 1, "no delivery after the cancel");
    assert_eq!(all[0].status, JobStatus::Cancelled);
    assert_eq!(record(&h, id)["progress"]["deliveries"], 1);
    assert_eq!(record(&h, id)["status"], "cancelled");
    h.close().await;
}

#[tokio::test]
async fn replays_are_bounded_per_account_and_per_replay() {
    let h = Harness::with(|o| {
        o.replay.concurrent = 2;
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
    // No daily quota: a fourth replay of the day starts.
    let fourth = start(&h, body.clone()).await;
    finish(&h, fourth["id"].as_str().unwrap()).await;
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

/// Every page classified to nothing: the replay reads page after page.
fn quiet_history(h: &Harness, n: i64) {
    h.upstream.state().history = (1..=n).map(|i| trade(i, A, true)).collect();
}

fn quiet_trigger() -> Value {
    // No trade of this trader: no delivery, the source is read on and on.
    sub(json!({"kind": "trade", "mint": A, "wallet": B}))
}

fn slow_source(h: &Harness, ms: u64) {
    h.upstream
        .set_events_hook(Some(std::sync::Arc::new(move || {
            Box::pin(tokio::time::sleep(Duration::from_millis(ms)))
        })));
}

#[tokio::test]
async fn a_cancel_stops_the_history_reads_and_keeps_the_slot_until_then() {
    let h = Harness::with(|o| {
        o.replay.concurrent = 1;
        o.replay.page = 10;
    });
    h.deploy_ok("alice", "p", &code()).await;
    quiet_history(&h, 2_000);
    slow_source(&h, 100);
    let (since, until) = window();
    let body = json!({"subscription": quiet_trigger(), "sinceMs": since, "untilMs": until});
    let r = start(&h, body.clone()).await;
    let id = r["id"].as_str().unwrap();
    while h.upstream.state().replay_queries.len() < 2 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let c = funrun::replay::cancel(&h.engine, "alice", id)
        .unwrap()
        .unwrap();
    assert_eq!(c["status"], "cancelling");
    // The slot is held while the driver still runs.
    let refused = funrun::replay::start(&h.engine, "alice", "p", body.clone()).unwrap_err();
    assert_eq!(refused.failure().code, "replay_concurrency_limit");
    let done = finish(&h, id).await;
    assert_eq!(done["status"], "cancelled");
    let read = h.upstream.state().replay_queries.len();
    assert!(
        read <= 4,
        "stopped within a page or two of the cancel: {read} pages"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        h.upstream.state().replay_queries.len(),
        read,
        "no read after the stop"
    );
    // Now free.
    let again = start(&h, body).await;
    funrun::replay::cancel(&h.engine, "alice", again["id"].as_str().unwrap()).unwrap();
    finish(&h, again["id"].as_str().unwrap()).await;
    h.upstream.set_events_hook(None);
    h.close().await;
}

#[tokio::test]
async fn the_read_budget_is_checked_between_history_pages() {
    let h = Harness::with(|o| {
        o.replay.page = 50;
        o.replay.read_bytes = 30_000;
    });
    h.deploy_ok("alice", "p", &code()).await;
    quiet_history(&h, 5_000);
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": quiet_trigger(), "sinceMs": since, "untilMs": until}),
    )
    .await;
    let done = finish(&h, r["id"].as_str().unwrap()).await;
    assert_eq!(done["status"], "failed");
    assert_eq!(done["error"]["code"], "replay_budget_exhausted");
    let pages = h.upstream.state().replay_queries.len();
    let read = done["progress"]["historyReadBytes"].as_u64().unwrap();
    assert!(read >= 30_000 && pages < 5, "{pages} pages, {read} bytes");
    assert_eq!(done["progress"]["deliveries"], 0);
    h.close().await;
}

#[tokio::test]
async fn price_variation_replays_deliver_the_signals_of_the_source() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    let signal = |seq: i64, t: i64| {
        json!({"type": "signal", "publishSeq": seq, "ruleId": "1", "instance": "replay",
            "series": {"mint": A}, "observedAtMs": T0 + t, "legs": [{"direction": "rise"}]})
    };
    h.upstream.state().replay_prices = Some(json!({"items": [
        signal(1, 10_000),
        {"type": "coverage_gap", "publishSeq": 2, "mint": A, "coverageSinceMs": T0 + 20_000,
            "reason": "stale_or_future_operation"},
        signal(3, 30_000),
    ], "truncated": false, "coverage": {"complete": true, "gaps": []}}));
    let trigger =
        json!({"kind": "priceVariation", "mode": "rise", "factor": 2, "durationMs": 15000});
    let r = start(
        &h,
        json!({"subscription": sub(trigger.clone()), "mints": [A],
            "sinceMs": T0, "untilMs": T0 + 3_600_000}),
    )
    .await;
    let done = finish(&h, r["id"].as_str().unwrap()).await;
    assert_eq!(done["status"], "succeeded", "{done}");
    let got = events(&deliveries(&h, r["id"].as_str().unwrap()));
    assert_eq!(
        got.iter().map(|e| e["kind"].clone()).collect::<Vec<_>>(),
        [
            json!("priceVariation"),
            json!("gap"),
            json!("priceVariation")
        ]
    );
    assert!(got[0]["signal"].get("type").is_none());
    assert_eq!(got[0]["signal"]["series"]["mint"], A);
    assert_eq!(got[1]["reason"], "price_coverage");
    assert_eq!(
        h.upstream.state().replay_queries[0].mints,
        Some(vec![A.to_string()])
    );
    // Every token: refused (one engine over every token does not fit a request).
    let error = funrun::replay::start(
        &h.engine,
        "alice",
        "p",
        json!({"subscription": sub(trigger), "sinceMs": T0, "untilMs": T0 + 3_600_000}),
    )
    .unwrap_err();
    assert_eq!(error.failure().code, "invalid_sdk_request");
    h.close().await;
}

#[tokio::test]
async fn replay_children_are_isolated_and_share_two_slots() {
    let h = Harness::with(|o| o.replay.parallel = 2);
    h.deploy_ok("alice", "p", &code()).await;
    let live = h.launch("alice", "p", "onEvents", json!({"events": []}), "live-1");
    h.settle("alice", &live.id).await;
    let mut first = trade(1, A, true);
    first["signature"] = live.id.clone().into();
    h.upstream.state().history = vec![first];
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": {"function": "spawns", "trigger": {"kind": "trade", "mint": A}},
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    let id = r["id"].as_str().unwrap().to_string();
    let mut most = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        h.engine.tick().await;
        let running: Vec<String> = h.engine.running();
        let replaying = jobs(&h, &id)
            .iter()
            .filter(|j| running.contains(&j.id))
            .count();
        most = most.max(replaying);
        if record(&h, &id)["status"] != "running" {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    h.engine.drain().await;
    assert!(most <= 2, "{most} replay executions at once");
    let all = jobs(&h, &id);
    assert_eq!(
        all.len(),
        5,
        "the delivery and its 4 children belong to the replay"
    );
    assert!(all.iter().all(|j| j.replay.as_deref() == Some(id.as_str())));
    let delivery = all.iter().find(|j| j.function == "spawns").unwrap();
    assert_eq!(
        delivery.result,
        Some(json!("execution_not_found")),
        "a live execution is invisible from a replay"
    );
    assert_eq!(
        h.db.read(|s| s.state_get("alice", "p", "child")).unwrap(),
        None
    );
    let emits = emits(&h, &id);
    assert_eq!(emits.iter().filter(|e| e["kind"] == "emitted").count(), 4);
    let stream = h.db.read(|s| s.stream("alice", Some(0), 1000)).unwrap();
    assert!(
        stream["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["data"] != "from child")
    );
    h.close().await;
}

#[tokio::test]
async fn gaps_follow_a_monotone_clock_when_times_are_out_of_order() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    // Chain order, times not monotone: the trade at 5 s comes before one at 3 s.
    let mut ahead = trade(2, A, true);
    ahead["time"]["ms"] = json!(T0 + 5_000);
    h.upstream.state().history = vec![
        trade(1, A, true),
        ahead,
        trade(3, A, true),
        trade(6, A, true),
    ];
    h.upstream.state().history_coverage = Some(json!({"complete": false,
        "gaps": [{"fromMs": T0 + 4_000, "toMs": T0 + 4_500}]}));
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "trade", "mint": A})), "sinceMs": since, "untilMs": until}),
    )
    .await;
    finish(&h, r["id"].as_str().unwrap()).await;
    let d = deliveries(&h, r["id"].as_str().unwrap());
    let got = events(&d);
    let kinds: Vec<&str> = got.iter().map(|e| e["kind"].as_str().unwrap()).collect();
    assert_eq!(
        kinds,
        ["trade", "trade", "trade", "gap", "trade"],
        "the gap after the 3 s trade"
    );
    assert_eq!(d.last().unwrap()["replay"]["clockMs"], T0 + 6_000);
    h.close().await;
}

/// Counts deliveries in state, emits the count, and starts a child at the
/// third: the replay goes on with queued jobs from there, with the state of
/// the inline deliveries.
fn counter() -> String {
    program(json!({
        "count": [
            op_as("StateGet", json!({"key": "n"}), "n"),
            {"if": {"$eq": [var("n"), null]}, "then": [{"let": "m", "value": 1}],
                "else": [{"let": "m", "value": {"$add": [var("n"), 1]}}]},
            op("StateSet", json!({"key": "n", "value": var("m")})),
            op("Emit", json!({"value": var("m")})),
            {"if": {"$eq": [var("m"), 3]}, "then": [
                op("JobStart", json!({"function": "child", "args": null})),
            ]},
            ret(json!({"n": var("m"), "events": {"$len": arg("events")}})),
        ],
        "child": [ret(json!(null))],
        "flaky": [{"crashIfAttempt": 1}, ret(json!("ok"))],
        "safeFlaky": [{"safeLimitTimes": 1}, ret(json!("ok"))],
    }))
}

/// An inline delivery's first `safe_mode_limit`: measured (the replay's
/// usage counts both runs), retried at once with the same attempt number.
#[tokio::test]
async fn inline_deliveries_retry_a_first_safe_mode_limit_without_an_attempt() {
    let h = Harness::with(|o| o.account.retry_backoff_ms = 60_000);
    h.deploy_ok("alice", "p", &counter()).await;
    h.upstream.state().history = vec![trade(1, A, true)];
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": {"function": "safeFlaky", "trigger": {"kind": "trade", "mint": A}},
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    let done = finish(&h, r["id"].as_str().unwrap()).await;
    assert_eq!(done["status"], "succeeded", "{done}");
    let all = jobs(&h, r["id"].as_str().unwrap());
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].attempt, 1, "{:?}", all[0]);
    assert!(all[0].safe_retried);
    assert_eq!(all[0].result, Some(json!("ok")));
    assert_eq!(done["usage"]["attempts"], 2, "both runs measured");
    h.close().await;
}

#[tokio::test]
async fn inline_deliveries_hand_their_state_to_queued_jobs() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &counter()).await;
    h.upstream.state().history = (1..=5).map(|n| trade(n, A, true)).collect();
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": {"function": "count", "trigger": {"kind": "trade", "mint": A}},
            "sinceMs": since, "untilMs": until, "batchSize": 1}),
    )
    .await;
    let id = r["id"].as_str().unwrap().to_string();
    let done = finish(&h, &id).await;
    assert_eq!(done["status"], "succeeded", "{done}");
    assert_eq!(done["progress"]["deliveries"], 5);
    let all = jobs(&h, &id);
    let deliveries: Vec<Value> = all
        .iter()
        .filter(|j| j.function == "count")
        .map(|j| {
            assert_eq!(j.status, JobStatus::Succeeded, "{j:?}");
            j.result.clone().unwrap()
        })
        .collect();
    assert_eq!(
        deliveries,
        (1..=5)
            .map(|n| json!({"n": n, "events": 1}))
            .collect::<Vec<_>>()
    );
    assert_eq!(all.iter().filter(|j| j.function == "child").count(), 1);
    // The inline attempt stopped at `ctx.jobs.start` left no emit behind.
    let emits = emits(&h, &id);
    assert_eq!(
        emits.iter().map(|e| e["data"].clone()).collect::<Vec<_>>(),
        (1..=5).map(|n| json!(n)).collect::<Vec<_>>()
    );
    let owner = funrun::replay::state_owner("p", &id);
    assert_eq!(
        h.db.read(|s| s.state_get("alice", &owner, "n")).unwrap(),
        Some(json!(5))
    );
    h.close().await;
}

#[tokio::test]
async fn inline_deliveries_persist_their_state_and_retry_outages() {
    let h = Harness::with(|o| o.account.retry_backoff_ms = 10);
    h.deploy_ok("alice", "p", &counter()).await;
    h.upstream.state().history = (1..=2).map(|n| trade(n, A, true)).collect();
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": {"function": "flaky", "trigger": {"kind": "trade", "mint": A}},
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    let done = finish(&h, r["id"].as_str().unwrap()).await;
    assert_eq!(done["status"], "succeeded", "{done}");
    let all = jobs(&h, r["id"].as_str().unwrap());
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].attempt, 2, "the sandbox crash was retried");
    assert_eq!(all[0].result, Some(json!("ok")));
    assert_eq!(done["usage"]["attempts"], 2);
    // Larger batches are opt-in and bounded.
    let r = funrun::replay::start(
        &h.engine,
        "alice",
        "p",
        json!({"subscription": {"function": "flaky", "trigger": {"kind": "trade", "mint": A}},
            "sinceMs": since, "untilMs": until, "batchSize": 1001}),
    );
    assert!(r.unwrap_err().to_string().contains("batchSize"));
    h.close().await;
}

#[tokio::test]
async fn the_events_a_replay_delivers_are_bounded() {
    let h = Harness::with(|o| o.replay.max_events = 40);
    h.deploy_ok("alice", "p", &code()).await;
    h.upstream.state().history = (1..=100).map(|n| trade(n, A, true)).collect();
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    let done = finish(&h, r["id"].as_str().unwrap()).await;
    assert_eq!(done["error"]["code"], "replay_event_limit", "{done}");
    assert_eq!(done["progress"]["eventsDelivered"], 64);
    assert_eq!(done["limits"]["maxEvents"], 40);
    h.close().await;
}

/// A trade the size of a real one (~1.9 KB of JSON): pool reserves,
/// market data and token metadata as token-api sends them.
fn real_size_trade(n: i64) -> Value {
    let mut e = trade(n, A, true);
    e["id"] = format!("{n:0>64}").into();
    e["signature"] = format!("{n:0>88}").into();
    e["trader"] = "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU".into();
    e["pool"] = "8sLbNZoA1cfnvMJLPfp98ZLAnFSYCFApfJKMbiXNLwxj".into();
    e["market"] = json!({
        "tokenReserveRaw": "793100000000000", "quoteReserveRaw": "30000000000",
        "virtualTokenReserveRaw": "1073000000000000", "virtualQuoteReserveRaw": "30000000000",
        "realTokenReserveRaw": "793100000000000", "realQuoteReserveRaw": "0",
        "priceQuote": "0.0000000279589934762348555452003727865796831314072693383038210624",
        "priceUsd": "0.00000412345678901234", "marketCapQuote": "27.958993476234855545",
        "marketCapUsd": "4123.4567890123456789", "bondingCurveProgress": "0.0123456789",
        "feeBps": 95, "creatorFeeBps": 5, "complete": false,
        "creator": "CreatorWa11etAddre55xxxxxxxxxxxxxxxxxxxxxxxxx",
        "bondingCurve": "BondingCurveAddre55xxxxxxxxxxxxxxxxxxxxxxxxxx",
        "associatedBondingCurve": "AssociatedBondingCurveAddre55xxxxxxxxxxxxxxx",
    });
    e["metadata"] = json!({
        "name": "Some Token Name That Is Fairly Long", "symbol": "SOMETKN",
        "uri": "https://ipfs.io/ipfs/bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku",
        "createdMs": T0, "creationSignature": format!("{:x>88}", ""),
    });
    e["fees"] = json!({"protocolRaw": "950000", "creatorRaw": "50000", "lpRaw": "0", "totalRaw": "1000000"});
    e["balances"] =
        json!({"traderTokenRawAfter": "123456789012", "traderQuoteRawAfter": "9876543210"});
    e["tx"] = json!({"id": 490_000_000 + n, "index": 0, "flags": []});
    e
}

/// Counts the events of its delivery (a small result, a large argument).
fn count_code() -> String {
    program(json!({"onEvents": [ret(json!({"$len": arg("events")}))]}))
}

#[tokio::test]
async fn deliveries_of_32_real_size_events_fit_live_and_replay() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &count_code()).await;
    let history: Vec<Value> = (1..=64).map(real_size_trade).collect();
    let size = serde_json::to_vec(&history[0]).unwrap().len();
    assert!(
        (1800..2200).contains(&size),
        "a real trade is ~1.9 KB: {size}"
    );
    // 32 of them do not fit the 32 KiB of a direct call.
    assert!(32 * size > 32 << 10);
    {
        let mut s = h.upstream.state();
        s.history = history.clone();
        s.market = history
            .iter()
            .enumerate()
            .map(|(i, e)| {
                let mut e = e.clone();
                e["publishSeq"] = json!(i as i64 + 1);
                e["signalEligible"] = true.into();
                e["sinceCreationComplete"] = false.into();
                e
            })
            .collect();
        s.head = Some(0);
    }
    let trigger = json!({"kind": "trade", "mint": A});
    // Live.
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
    assert!(!live.is_empty());
    for j in live {
        assert_eq!(j.args["events"].as_array().unwrap().len(), 32);
        let done = h.settle_live("alice", &j.id).await;
        assert_eq!(done.status, JobStatus::Succeeded, "{done:?}");
        assert_eq!(done.result, Some(json!(32)));
    }
    // Replay, default batches and batchSize 64.
    let (since, until) = window();
    for batch in [None, Some(64)] {
        let mut body =
            json!({"subscription": sub(trigger.clone()), "sinceMs": since, "untilMs": until});
        if let Some(b) = batch {
            body["batchSize"] = b.into();
        }
        let r = start(&h, body).await;
        let id = r["id"].as_str().unwrap();
        let done = finish(&h, id).await;
        assert_eq!(done["status"], "succeeded", "batch {batch:?}: {done}");
        let counts = deliveries(&h, id);
        let want = if batch.is_some() {
            vec![json!(64)]
        } else {
            vec![json!(32), json!(32)]
        };
        assert_eq!(counts, want);
    }
    h.close().await;
}

// ---- review: storage space, live feed, duration, restart, fallback ------------

fn storage_harness(change: impl FnOnce(&mut funrun::model::Options)) -> Harness {
    let dir = tempfile::tempdir().unwrap().keep();
    Harness::with(|o| {
        o.storage.dir = Some(dir);
        o.storage.min_free_bytes = 0;
        o.storage.min_object_bytes = 0;
        change(o);
    })
}

#[tokio::test]
async fn a_replay_writes_its_own_storage_space_dropped_or_kept_at_the_end() {
    use funrun_proto::ipc::StorageArea::{Long, Short};
    let h = storage_harness(|_| {});
    let storage = h.engine.storage.clone().unwrap();
    storage
        .put("alice", Short, "k", b"live", Default::default())
        .unwrap();
    h.deploy_ok(
        "alice",
        "p",
        &program(json!({"onEvents": [
            op_as("StorageGet", json!({"area": "short", "key": "k"}), "before"),
            // "replay", base64.
            op("StoragePut", json!({"area": "short", "key": "k", "data": "cmVwbGF5"})),
            op_as("StorageUsage", json!({"area": "short"}), "u"),
            ret(json!({"before": {"$get": [var("before"), "data"]}, "quota": {"$get": [var("u"), "quotaBytes"]}})),
        ]})),
    )
    .await;
    h.upstream.state().history = (1..=40).map(|n| trade(n, A, true)).collect();
    let (since, until) = window();
    let body = json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
        "sinceMs": since, "untilMs": until});
    let r = start(&h, body.clone()).await;
    let id = r["id"].as_str().unwrap().to_string();
    let done = finish(&h, &id).await;
    assert_eq!(done["status"], "succeeded", "{done}");
    let d = deliveries(&h, &id);
    // The first delivery finds an empty space (not the account's "live"),
    // the second what the first wrote; the quota is the account's short one.
    assert_eq!(d[0]["before"], Value::Null);
    assert_eq!(d[1]["before"], "cmVwbGF5");
    assert_eq!(d[0]["quota"], 1u64 << 30);
    // The account's object is untouched, the replay's space is gone.
    assert_eq!(
        storage.get("alice", Short, "k", 0, 10).unwrap().unwrap().1,
        b"live"
    );
    let scratch = funrun::storage::scratch_account("alice", &id);
    assert!(
        storage
            .list(&scratch, Short, "", None, 10)
            .unwrap()
            .0
            .is_empty()
    );
    assert_eq!(
        storage.usage_json("alice", Short).unwrap()["replayBytes"],
        0
    );
    // keepStorage copies it to the account's long area.
    let mut kept = body.clone();
    kept["keepStorage"] = json!({"to": "long", "from": "short"});
    let r = start(&h, kept).await;
    let done = finish(&h, r["id"].as_str().unwrap()).await;
    assert_eq!(done["status"], "succeeded", "{done}");
    assert_eq!(done["keptStorage"]["copied"], true, "{done}");
    assert_eq!(done["keptStorage"]["objects"], 1);
    assert_eq!(
        storage.get("alice", Long, "k", 0, 10).unwrap().unwrap().1,
        b"replay"
    );
    // A bad keepStorage is refused at start.
    let mut bad = body.clone();
    bad["keepStorage"] = json!({"to": "short"});
    let e = funrun::replay::start(&h.engine, "alice", "p", bad).unwrap_err();
    assert!(e.to_string().contains("keepStorage.to"), "{e}");
    h.close().await;
}

#[tokio::test]
async fn a_replay_kept_storage_that_does_not_fit_is_refused_as_a_whole() {
    use funrun_proto::ipc::StorageArea::Durable;
    let h = storage_harness(|o| o.storage.durable.quota_bytes = 10);
    h.deploy_ok(
        "alice",
        "p",
        &program(json!({"onEvents": [
            op("StoragePut", json!({"area": "durable", "key": "big", "data": "cmVwbGF5cmVwbGF5"})),
            ret(json!(null)),
        ]})),
    )
    .await;
    h.upstream.state().history = vec![trade(1, A, true)];
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
            "sinceMs": since, "untilMs": until, "keepStorage": {"to": "durable"}}),
    )
    .await;
    let done = finish(&h, r["id"].as_str().unwrap()).await;
    assert_eq!(done["status"], "succeeded", "{done}");
    assert_eq!(done["keptStorage"]["copied"], false);
    assert_eq!(done["keptStorage"]["error"]["code"], "quota_exceeded");
    let storage = h.engine.storage.clone().unwrap();
    assert!(storage.head("alice", Durable, "big").unwrap().is_none());
    h.close().await;
}

/// Emits a ~1 KB value per delivery.
fn chatty() -> String {
    program(json!({"onEvents": [
        op("Emit", json!({"value": {"$repeat": ["x", 1000]}})),
        ret(json!({"$len": arg("events")})),
    ]}))
}

#[tokio::test]
async fn emits_and_results_go_to_the_user_live_bounded_by_what_waits() {
    let h = Harness::with(|o| {
        o.replay.feed.replay_bytes = 8_000;
        o.replay.feed.wait_ms = 400;
    });
    h.deploy_ok("alice", "p", &chatty()).await;
    h.upstream.state().history = (1..=40).map(|n| trade(n, A, true)).collect();
    let (since, until) = window();
    let body = json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
        "sinceMs": since, "untilMs": until, "batchSize": 1});
    // Nobody reads: the replay waits, then fails clearly; what waited stays
    // bounded and nothing went to the store.
    let r = start(&h, body.clone()).await;
    let id = r["id"].as_str().unwrap().to_string();
    let done = finish(&h, &id).await;
    assert_eq!(done["status"], "failed", "{done}");
    assert_eq!(done["error"]["code"], "replay_feed_full");
    let waiting: u64 = feed(&h, &id)
        .iter()
        .map(|v| v.to_string().len() as u64)
        .sum();
    assert!(waiting < 8_000 + (1 << 20), "{waiting} bytes waited");
    assert!(done["progress"]["deliveries"].as_u64().unwrap() < 40);
    assert!(
        h.db.read(|s| s.replay_jobs("alice", &id, 0, 1000))
            .unwrap()
            .is_empty()
    );
    // A reader that keeps up gets everything, in order, and frees it.
    let r = start(&h, body).await;
    let id = r["id"].as_str().unwrap().to_string();
    let (mut after, mut emitted, mut records) = (0i64, 0, 0);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        h.engine.tick().await;
        for item in h.engine.feeds.read("alice", &id, after, 50).unwrap() {
            let seq = item["seq"].as_i64().unwrap();
            assert_eq!(seq, after + 1, "in order, nothing lost");
            after = seq;
            match item["kind"].as_str() {
                Some("emitted") => emitted += 1,
                Some("execution") => records += 1,
                other => panic!("{other:?}"),
            }
        }
        let status = record(&h, &id)["status"].clone();
        if status != "running" && feed(&h, &id).is_empty() {
            assert_eq!(status, "succeeded");
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    h.engine.feeds.read("alice", &id, after, 50);
    assert_eq!((emitted, records), (40, 40));
    h.close().await;
}

#[tokio::test]
async fn a_replay_has_a_wall_clock_limit_and_frees_its_place() {
    let h = Harness::with(|o| {
        o.replay.concurrent = 1;
        o.replay.max_duration_ms = 300;
        o.replay.page = 10;
    });
    h.deploy_ok("alice", "p", &code()).await;
    quiet_history(&h, 2_000);
    slow_source(&h, 100);
    let (since, until) = window();
    let body = json!({"subscription": quiet_trigger(), "sinceMs": since, "untilMs": until});
    let r = start(&h, body.clone()).await;
    let done = finish(&h, r["id"].as_str().unwrap()).await;
    assert_eq!(done["status"], "failed", "{done}");
    assert_eq!(done["error"]["code"], "replay_duration_limit");
    assert_eq!(done["limits"]["maxDurationMs"], 300);
    // Its place is free again.
    slow_source(&h, 0);
    funrun::replay::start(&h.engine, "alice", "p", body).expect("a new replay starts");
    h.close().await;
}

/// The first delivery starts a sleeping child (the replay goes on with
/// queued jobs).
fn spawner() -> String {
    program(json!({
        "onEvents": [
            op("JobStart", json!({"function": "child", "args": null})),
            ret(json!({"input": {"$limits": "input_bytes"}, "output": {"$limits": "output_bytes"},
                "ops": {"$limits": "host_ops"}, "events": {"$len": arg("events")}})),
        ],
        "child": [{"sleep": 300}, ret(json!({"input": {"$limits": "input_bytes"}}))],
    }))
}

#[tokio::test]
async fn a_restart_cancels_the_queued_jobs_of_the_replays_it_fails() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &spawner()).await;
    h.upstream.state().history = (1..=40).map(|n| trade(n, A, true)).collect();
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    let id = r["id"].as_str().unwrap().to_string();
    // Until the replay has queued jobs (it went on with the queue).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !h.db.read(|s| s.replay_busy(&id)).unwrap() {
        h.engine.tick().await;
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let restarted = h.restart().unwrap();
    assert_eq!(record(&h, &id)["status"], "failed");
    let left: Vec<Job> = h.db.read(|s| s.replay_jobs("alice", &id, 0, 1000)).unwrap();
    assert!(!left.is_empty());
    assert!(
        left.iter()
            .all(|j| !matches!(j.status, JobStatus::Queued | JobStatus::Running)),
        "{left:?}"
    );
    restarted.stop().await;
    h.close().await;
}

#[tokio::test]
async fn a_job_of_a_replay_that_no_longer_runs_is_cancelled_at_admission() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &spawner()).await;
    let (since, until) = window();
    h.upstream.state().history = vec![trade(1, A, true)];
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    let id = r["id"].as_str().unwrap().to_string();
    finish(&h, &id).await;
    let version =
        h.db.read(|s| s.program("alice", "p"))
            .unwrap()
            .unwrap()
            .version;
    let job = Job::queued(
        funrun::model::NewJob {
            account: "alice".into(),
            program: "p".into(),
            version,
            function: "child".into(),
            replay: Some(id.clone()),
            ..Default::default()
        },
        now_ms(),
    );
    h.db.tx(|s| s.put_job(&job)).unwrap();
    h.engine.tick().await;
    h.engine.drain().await;
    let after = h.db.read(|s| s.job("alice", &job.id)).unwrap().unwrap();
    assert_eq!(after.status, JobStatus::Cancelled);
    assert_eq!(after.attempt, 1, "claimed, never run");
    h.close().await;
}

#[tokio::test]
async fn a_large_batch_keeps_its_limits_when_it_goes_on_with_queued_jobs() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &spawner()).await;
    // 128 real-size trades (~240 KB): over 128 KiB, under 4 × 128 KiB.
    h.upstream.state().history = (1..=128).map(real_size_trade).collect();
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
            "sinceMs": since, "untilMs": until, "batchSize": 128}),
    )
    .await;
    let id = r["id"].as_str().unwrap().to_string();
    let done = finish(&h, &id).await;
    assert_eq!(done["status"], "succeeded", "{done}");
    let all = jobs(&h, &id);
    let delivery = all.iter().find(|j| j.function == "onEvents").unwrap();
    let exec = funrun_proto::limits::ExecLimits::default();
    let k = 4; // ⌈128 / 32⌉
    assert_eq!(delivery.scale, k as u32);
    assert_eq!(
        delivery.result,
        Some(
            json!({"input": exec.event_input_bytes * k, "output": exec.output_bytes * k,
            "ops": exec.host_ops * k, "events": 128})
        )
    );
    // The child keeps live's limits.
    let child = all.iter().find(|j| j.function == "child").unwrap();
    assert_eq!(child.result, Some(json!({"input": exec.input_bytes})));
    h.close().await;
}

#[tokio::test]
async fn the_abandoned_inline_attempt_costs_the_workflow_nothing() {
    let h = Harness::new();
    // ~40 KB of logs before ctx.jobs.start: twice would be over the
    // workflow's 64 KiB of output.
    h.deploy_ok(
        "alice",
        "p",
        &program(json!({
            "onEvents": [
                op("Log", json!({"value": {"$repeat": ["x", 40_000]}})),
                op("JobStart", json!({"function": "child", "args": null})),
                ret(json!("ok")),
            ],
            "child": [ret(json!(null))],
        })),
    )
    .await;
    h.upstream.state().history = vec![trade(1, A, true)];
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    let done = finish(&h, r["id"].as_str().unwrap()).await;
    assert_eq!(done["status"], "succeeded", "{done}");
    // Still measured for the account: two attempts of the delivery, one child.
    let days = h.db.read(|s| s.measurements("alice")).unwrap();
    assert_eq!(days[0]["attempts"], 3, "{days}");
    h.close().await;
}

#[tokio::test]
async fn a_state_version_change_keeps_the_measurements_of_what_ran() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    h.upstream.state().history = (1..=8).map(|n| trade(n, A, true)).collect();
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": {"function": "slow", "trigger": {"kind": "trade", "mint": A}},
            "sinceMs": since, "untilMs": until, "batchSize": 1}),
    )
    .await;
    let id = r["id"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    h.db.exec_batch("UPDATE programs SET state_version=state_version+1")
        .unwrap();
    let done = finish(&h, &id).await;
    assert_eq!(done["status"], "failed", "{done}");
    assert_eq!(done["error"]["code"], "state_version_changed");
    let ran = done["progress"]["deliveries"].as_u64().unwrap();
    assert!(ran >= 3, "{ran}");
    // Every delivery that ran is measured and charged to the replay.
    let days = h.db.read(|s| s.measurements("alice")).unwrap();
    assert_eq!(days[0]["attempts"].as_u64(), Some(ran), "{days}");
    assert_eq!(done["usage"]["attempts"].as_u64(), Some(ran));
    h.close().await;
}

#[tokio::test]
async fn a_replay_whose_last_checkpoint_fails_is_failed() {
    let h = Harness::new();
    h.deploy_ok("alice", "p", &code()).await;
    h.upstream.state().history = vec![trade(1, A, true)];
    // Every measurement write fails from now on.
    h.db.exec_batch(
        "CREATE TRIGGER no_measure BEFORE INSERT ON measurements
           BEGIN SELECT RAISE(ABORT, 'disk full'); END;",
    )
    .unwrap();
    let (since, until) = window();
    let r = start(
        &h,
        json!({"subscription": sub(json!({"kind": "trade", "mint": A})),
            "sinceMs": since, "untilMs": until}),
    )
    .await;
    let done = finish(&h, r["id"].as_str().unwrap()).await;
    assert_eq!(done["status"], "failed", "{done}");
    h.db.exec_batch("DROP TRIGGER no_measure").unwrap();
    h.close().await;
}
