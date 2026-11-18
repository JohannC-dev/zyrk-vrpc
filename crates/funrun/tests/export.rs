//! `GET /v1/history/{token|wallet}/{key}` (exports for local runs) over a
//! real socket, on a synthetic THP2 store: authorization, parameters, the
//! binary frame, cursors over empty hours, the deadline between hours, the
//! daily budget and its measurements, one read at a time per account.
mod common;
#[path = "../../history-columns/tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use funrun::export::{ExportLimits, HistoryExport};
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use support::{Built, H, address, build, trade};

const TOKEN: &str = "test-token-test-token-test-token-test-token-";
const H0: i64 = 500_000;

/// Six hours of trades of one mint; the wallet trades only in the first and the last.
fn store() -> Built {
    let mut hours = BTreeMap::new();
    for h in H0..H0 + 6 {
        let mut rows: Vec<Value> = (0..6)
            .map(|i| {
                trade(
                    &address("mint", 0),
                    h * H + i as i64 * 60_000,
                    i,
                    &[("buy", &address("bot", 0), "1", "0.5")],
                )
            })
            .collect();
        if h == H0 || h == H0 + 5 {
            rows.push(trade(
                &address("mint", 0),
                h * H + 30 * 60_000,
                50,
                &[("sell", &address("bot", 1), "2", "0.75")],
            ));
        }
        hours.insert(h, rows);
    }
    build(&hours, 4, 64).unwrap()
}

struct Server {
    url: String,
    client: reqwest::Client,
}

async fn serve(h: &Harness, export: Option<Arc<HistoryExport>>) -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = funrun::server::router_with_history(
        h.engine.clone(),
        TOKEN,
        Duration::from_secs(15),
        export,
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Server {
        url: format!("http://{address}"),
        client: reqwest::Client::new(),
    }
}

/// `(status, meta or JSON error, file bytes, usage header)`.
struct Answer {
    status: u16,
    meta: Value,
    file: Vec<u8>,
    usage: Option<String>,
}

impl Server {
    async fn get(&self, path: &str, account: &str, token: Option<&str>) -> Answer {
        let mut r = self
            .client
            .get(format!("{}{path}", self.url))
            .header("x-functions-account", account);
        if let Some(t) = token {
            r = r.header("authorization", format!("Bearer {t}"));
        }
        let response = r.send().await.unwrap();
        let status = response.status().as_u16();
        let usage = response
            .headers()
            .get("x-zyrk-export-usage")
            .map(|v| v.to_str().unwrap().to_string());
        let binary = response
            .headers()
            .get("content-type")
            .is_some_and(|v| v == "application/vnd.zyrk.hour");
        let bytes = response.bytes().await.unwrap().to_vec();
        if !binary {
            return Answer {
                status,
                meta: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
                file: vec![],
                usage,
            };
        }
        assert_eq!(&bytes[..4], b"ZXH1");
        let n = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        Answer {
            status,
            meta: serde_json::from_slice(&bytes[8..8 + n]).unwrap(),
            file: bytes[8 + n..].to_vec(),
            usage,
        }
    }
}

fn export(built: &Built, limits: ExportLimits) -> Arc<HistoryExport> {
    let reader = ColumnsReader::open(built.dir.path(), Live::Off).unwrap();
    HistoryExport::new(Arc::new(reader), limits)
}

fn path(scope: &str, key: &str, after: Option<i64>) -> String {
    let mut p = format!(
        "/v1/history/{scope}/{key}?since_ms={}&until_ms={}&with_market=true",
        H0 * H,
        (H0 + 6) * H
    );
    if let Some(a) = after {
        p.push_str(&format!("&after_hour={a}"));
    }
    p
}

#[tokio::test]
async fn authorization_parameters_and_a_disabled_export() {
    let built = store();
    let h = Harness::new();
    let mint = address("mint", 0);
    let disabled = serve(&h, None).await;
    let a = disabled
        .get(&path("token", &mint, None), "acct", Some(TOKEN))
        .await;
    assert_eq!(a.status, 503);
    assert_eq!(a.meta["error"]["code"], "history_unavailable");

    let s = serve(&h, Some(export(&built, ExportLimits::default()))).await;
    assert_eq!(
        s.get(&path("token", &mint, None), "acct", None)
            .await
            .status,
        401
    );
    assert_eq!(
        s.get(
            &path("token", &mint, None),
            "acct",
            Some("wrong-token-wrong-token-wrong-token-xx")
        )
        .await
        .status,
        401
    );
    let bad_account = s
        .get(&path("token", &mint, None), "not an account!", Some(TOKEN))
        .await;
    assert_eq!(bad_account.status, 400);
    let cases = [
        (
            format!("/v1/history/token/{mint}?since_ms=0"),
            "invalid_window",
        ),
        (
            format!("/v1/history/token/{mint}?since_ms=10&until_ms=5"),
            "invalid_window",
        ),
        (
            format!("/v1/history/token/{mint}?since_ms=0&until_ms=3000000000"),
            "invalid_window",
        ),
        (
            format!("/v1/history/token/{mint}?since_ms=0&until_ms=1&side=both"),
            "invalid_argument",
        ),
        (
            format!("/v1/history/pool/{mint}?since_ms=0&until_ms=1"),
            "invalid_argument",
        ),
        (
            "/v1/history/token/0OIl?since_ms=0&until_ms=1".to_string(),
            "invalid_argument",
        ),
    ];
    for (p, code) in cases {
        let a = s.get(&p, "acct", Some(TOKEN)).await;
        assert_eq!(a.status, 400, "{p}: {}", a.meta);
        assert_eq!(a.meta["error"]["code"], code, "{p}");
    }
    h.close().await;
}

#[tokio::test]
async fn frames_cursors_and_measurements() {
    let built = store();
    let h = Harness::new();
    let limits = ExportLimits {
        max_hours: 2,
        ..ExportLimits::default()
    };
    let s = serve(&h, Some(export(&built, limits))).await;
    let wallet = address("bot", 1);
    // A wallet read probes every stored hour: two per request at most.
    let mut after = None;
    let mut hours = Vec::new();
    let mut cursors = 0;
    loop {
        let a = s
            .get(&path("wallet", &wallet, after), "acct", Some(TOKEN))
            .await;
        assert_eq!(a.status, 200, "{}", a.meta);
        assert_eq!(a.meta["format"], "zyrk-hour/2");
        if let Some(b) = a.meta["batch"].as_object() {
            let hour = b["hour"].as_i64().unwrap();
            assert_eq!(a.file.len() as u64, b["zstdBytes"].as_u64().unwrap());
            let raw = zstd::stream::decode_all(&a.file[..]).unwrap();
            assert_eq!(&raw[..4], b"ZHB1");
            let usage = a.usage.as_deref().unwrap();
            assert!(
                usage.starts_with("bytes=") && usage.contains(";readMs="),
                "{usage}"
            );
            assert!(!usage.contains("dayBytes"), "no daily budget: {usage}");
            hours.push(hour);
            after = Some(hour);
        } else if let Some(c) = a.meta["resumeAfterHour"].as_i64() {
            assert_eq!(a.meta["done"], false);
            cursors += 1;
            after = Some(c);
        } else {
            assert_eq!(a.meta["done"], true);
            break;
        }
    }
    assert_eq!(hours, vec![H0, H0 + 5]);
    assert!(cursors >= 1, "empty hours were scanned in bounded steps");
    let m = h.engine.db.read(|st| st.measurements("acct")).unwrap();
    assert!(m[0]["exportRequests"].as_i64().unwrap() >= 4, "{m}");
    assert!(m[0]["exportBytes"].as_i64().unwrap() > 0, "{m}");
    assert!(m[0]["exportReadMs"].as_f64().is_some(), "{m}");
    h.close().await;
}

#[tokio::test]
async fn a_read_stops_between_hours_at_its_deadline() {
    let built = store();
    let h = Harness::new();
    let limits = ExportLimits {
        read_ms: 0,
        ..ExportLimits::default()
    };
    let s = serve(&h, Some(export(&built, limits))).await;
    // Past its deadline at once: one hour per request, then a cursor.
    let a = s
        .get(
            &path("wallet", &address("bot", 1), Some(H0)),
            "acct",
            Some(TOKEN),
        )
        .await;
    assert_eq!(a.status, 200);
    assert_eq!(a.meta["batch"], Value::Null);
    assert_eq!(a.meta["resumeAfterHour"], json!(H0 + 1));
    h.close().await;
}

/// No daily budget: an account that already exported a lot today (far more
/// than the old 4 GiB / 30 min budget, in its measurements) still exports.
#[tokio::test]
async fn there_is_no_daily_budget() {
    let built = store();
    let h = Harness::new();
    let s = serve(&h, Some(export(&built, ExportLimits::default()))).await;
    let now = funrun::model::now_ms();
    h.engine
        .db
        .tx(|st| st.measure_export("acct", now, 1 << 40, 86_400_000.0))
        .unwrap();
    let mint = address("mint", 0);
    for after in [None, Some(H0)] {
        let r = s
            .get(&path("token", &mint, after), "acct", Some(TOKEN))
            .await;
        assert_eq!(r.status, 200, "{}", r.meta);
    }
    let (status, _, _, _) = s.json(&format!("/v1/info/{mint}"), "acct").await;
    assert_eq!(status, 200);
    h.close().await;
}

#[tokio::test]
async fn one_read_at_a_time_per_account_and_a_few_in_all() {
    let built = store();
    let h = Harness::new();
    let limits = ExportLimits {
        global: 2,
        ..ExportLimits::default()
    };
    let e = export(&built, limits);
    let held = e.try_slot("acct").expect("a free slot");
    assert!(e.try_slot("acct").is_none(), "one per account");
    let other = e.try_slot("b").expect("a second account");
    assert!(e.try_slot("c").is_none(), "global cap");
    let s = serve(&h, Some(e.clone())).await;
    let mint = address("mint", 0);
    let busy = s
        .get(&path("token", &mint, None), "acct", Some(TOKEN))
        .await;
    assert_eq!(busy.status, 429);
    assert_eq!(busy.meta["error"]["code"], "export_busy");
    drop(held);
    drop(other);
    let ok = s
        .get(&path("token", &mint, None), "acct", Some(TOKEN))
        .await;
    assert_eq!(ok.status, 200);
    // The slot is released once the read ends.
    assert!(e.try_slot("acct").is_some());
    h.close().await;
}

#[tokio::test]
async fn an_hour_over_the_size_cap_is_refused() {
    let built = store();
    let h = Harness::new();
    let limits = ExportLimits {
        max_bytes: 64,
        ..ExportLimits::default()
    };
    let s = serve(&h, Some(export(&built, limits))).await;
    let a = s
        .get(
            &path("token", &address("mint", 0), None),
            "acct",
            Some(TOKEN),
        )
        .await;
    assert_eq!(a.status, 413);
    assert_eq!(a.meta["error"]["code"], "export_too_large");
    h.close().await;
}

/// Same JSON once `coverage.ingestion` (ages measured at each call) is set aside.
fn steady(mut v: Value) -> Value {
    if v["coverage"].is_object() {
        v["coverage"]["ingestion"] = Value::Null;
    }
    v
}

impl Server {
    /// `(status, JSON, raw body, usage header)` of a JSON route.
    async fn json(&self, path: &str, account: &str) -> (u16, Value, String, Option<String>) {
        let response = self
            .client
            .get(format!("{}{path}", self.url))
            .header("x-functions-account", account)
            .header("authorization", format!("Bearer {TOKEN}"))
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        assert_eq!(
            response.headers()["content-type"],
            "application/json",
            "{path}"
        );
        let usage = response
            .headers()
            .get("x-zyrk-export-usage")
            .map(|v| v.to_str().unwrap().to_string());
        let text = response.text().await.unwrap();
        (status, serde_json::from_str(&text).unwrap(), text, usage)
    }
}

/// The calls of `ctx.data.tokenTotals`, `tokenInfo` and `volumeSearch`, as
/// the sandbox makes them (`HistoryReader` on the same reader), and the
/// query of the route that answers each for local runs.
fn data_calls(
    built: &Built,
    mint: &str,
) -> Vec<(String, Result<Value, funrun_proto::columns::ReadError>)> {
    use funrun_proto::columns::HistoryReader;
    let reader = ColumnsReader::open(built.dir.path(), Live::Off).unwrap();
    let (since, until) = (
        (H0 * H / 1000).to_string(),
        ((H0 + 6) * H / 1000).to_string(),
    );
    let v = |p: &[(&str, &str)]| -> Vec<(String, String)> {
        p.iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    };
    let search = |p: Vec<(String, String)>| {
        let q: Vec<String> = p
            .iter()
            .map(|(k, v)| format!("{k}={}", v.replace('+', "%2B").replace(' ', "+")))
            .collect();
        (
            format!("/v1/volume/search?{}", q.join("&")),
            reader.volume_search(&p),
        )
    };
    let so = "So11111111111111111111111111111111111111112";
    vec![
        (
            format!("/v1/totals/{mint}"),
            reader.token_totals(mint, None),
        ),
        (
            format!("/v1/totals/{mint}?quote={so}"),
            reader.token_totals(mint, Some(so)),
        ),
        (
            format!("/v1/totals/{}", address("mint", 9)),
            reader.token_totals(&address("mint", 9), None),
        ),
        (format!("/v1/info/{mint}"), reader.token_info(mint)),
        search(v(&[("since", &since), ("until", &until)])),
        search(v(&[("since", &since), ("until", &until), ("limit", "1")])),
        // Limits and parameter errors: the reader's, word for word.
        search(v(&[
            ("since", &since),
            ("until", &until),
            ("limit", "1001"),
        ])),
        search(v(&[("since", "7"), ("until", "60")])),
        search(v(&[("since", "0"), ("until", "3000000")])),
        search(v(&[
            ("since", &since),
            ("until", &until),
            ("currency", "usd"),
        ])),
        search(v(&[
            ("since", &since),
            ("until", &until),
            ("cursor", "a b+c"),
        ])),
        search(v(&[
            ("since", &since),
            ("until", &until),
            ("minVolume", "-1"),
        ])),
    ]
}

#[tokio::test]
async fn data_routes_answer_what_the_sandbox_reads() {
    let built = store();
    let h = Harness::new();
    let s = serve(&h, Some(export(&built, ExportLimits::default()))).await;
    let mint = address("mint", 0);
    let calls = data_calls(&built, &mint);
    assert_eq!(calls[0].1.as_ref().unwrap()["known"], true);
    assert_eq!(calls[3].1.as_ref().unwrap()["known"], true);
    let (mut errors, mut same_text) = (0, 0);
    for (path, expected) in &calls {
        let (status, body, text, usage) = s.json(path, "acct").await;
        match expected {
            Ok(v) => {
                assert_eq!(status, 200, "{path}: {body}");
                assert_eq!(steady(body.clone()), steady(v.clone()), "{path}");
                // The text the sandbox parses (keys and numbers as written).
                if v["coverage"].is_null() || v["coverage"]["ingestion"].is_null() {
                    assert_eq!(text, v.to_string(), "{path}");
                    same_text += 1;
                }
                assert!(
                    usage
                        .unwrap()
                        .starts_with(&format!("bytes={};", text.len()))
                );
            }
            Err(e) => {
                errors += 1;
                assert_eq!(status, 400, "{path}: {body}");
                assert_eq!(body["error"]["code"], json!(e.code), "{path}");
                assert_eq!(body["error"]["message"], json!(e.message), "{path}");
                assert_eq!(body["error"]["kind"], "program", "{path}");
                assert_eq!(body["retryAfterMs"], json!(e.retry_after_ms), "{path}");
            }
        }
    }
    assert!(errors >= 5, "the error cases fail in the reader too");
    eprintln!("{errors} errors, {same_text} answers byte-identical");
    // A page with items, followed by its cursor as `ctx.data.volumeSearch` does.
    let (_, first, _, _) = s
        .json(
            &format!(
                "/v1/volume/search?since={}&until={}&limit=1",
                H0 * H / 1000,
                (H0 + 6) * H / 1000
            ),
            "acct",
        )
        .await;
    assert_eq!(first["items"][0]["mint"], json!(mint), "{first}");
    // Each call counts in the account's export measurements.
    let m = h.engine.db.read(|st| st.measurements("acct")).unwrap();
    assert_eq!(
        m[0]["exportRequests"].as_u64().unwrap(),
        calls.len() as u64 + 1,
        "{m}"
    );
    assert!(m[0]["exportBytes"].as_u64().unwrap() > 0, "{m}");
    // Not a route: funrun's 404, as before.
    let (status, body, _, _) = s.json("/v1/volume/other", "acct").await;
    assert_eq!((status, body), (404, json!({"error": "not_found"})));
    h.close().await;
}

#[tokio::test]
async fn data_routes_have_the_guards_of_the_export() {
    let built = store();
    let h = Harness::new();
    let mint = address("mint", 0);
    let totals = format!("/v1/totals/{mint}");
    // Not enabled on this server.
    let off = serve(&h, None).await;
    for p in [
        &totals,
        &format!("/v1/info/{mint}"),
        &"/v1/volume/search".to_string(),
    ] {
        let (status, body, _, _) = off.json(p, "acct").await;
        assert_eq!(status, 503, "{p}");
        assert_eq!(body["error"]["code"], "history_unavailable");
    }
    // The funrun token.
    let limits = ExportLimits {
        global: 2,
        ..ExportLimits::default()
    };
    let e = export(&built, limits);
    let s = serve(&h, Some(e.clone())).await;
    assert_eq!(s.get(&totals, "acct", None).await.status, 401);
    // One read at a time per account, shared with the hours.
    let held = e.try_slot("acct").unwrap();
    let (status, body, _, _) = s.json(&totals, "acct").await;
    assert_eq!(
        (status, body["error"]["code"].clone()),
        (429, json!("export_busy"))
    );
    drop(held);
    // No daily budget: the reads that follow all pass.
    assert_eq!(s.json(&totals, "acct").await.0, 200);
    let (status, _, _, _) = s.json(&format!("/v1/info/{mint}"), "acct").await;
    assert_eq!(status, 200);
    let hour = s
        .get(&path("token", &mint, None), "acct", Some(TOKEN))
        .await;
    assert_eq!(hour.status, 200, "{}", hour.meta);
    assert_eq!(s.json(&totals, "other").await.0, 200);
    // Not URL-encoded UTF-8.
    let (status, body, _, _) = s.json("/v1/volume/search?since=%ff", "other").await;
    assert_eq!(
        (status, body["error"]["code"].clone()),
        (400, json!("invalid_argument"))
    );
    h.close().await;
}

/// A read the request gave up on (its deadline passed: `history_timeout`)
/// still does its work on its blocking thread: it is counted in the day's
/// measurements when it ends, as any other read.
#[tokio::test]
async fn a_read_the_request_gave_up_on_is_charged_all_the_same() {
    use funrun::export::DataCall;
    use std::time::Instant;
    let built = store();
    let h = Harness::new();
    let e = export(&built, ExportLimits::default());
    let mint = address("mint", 0);
    let today = || {
        h.engine
            .db
            .read(|st| st.export_today("acct", funrun::model::now_ms()))
            .unwrap()
    };
    // The slot is given back once the read (and its measurement) ended.
    let ended = || async {
        loop {
            if let Some(slot) = e.try_slot("acct") {
                drop(slot);
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    // Well in the past: tokio's timer rounds a deadline up to its next
    // millisecond, so `Instant::now()` would leave an optimized build that
    // long to finish the read (the CI's opt-level 1 did, on every call).
    let past = || Instant::now() - Duration::from_secs(1);
    let (mut calls, mut timeouts) = (0u64, 0);
    for i in 0..40 {
        // A deadline already past: the handler answers without waiting.
        let r = if i % 2 == 0 {
            let call = DataCall::Volume {
                params: vec![
                    ("since".into(), (H0 * H / 1000).to_string()),
                    ("until".into(), ((H0 + 6) * H / 1000).to_string()),
                ],
            };
            e.data(&h.engine, "acct", call, past()).await
        } else {
            let query = format!("since_ms={}&until_ms={}", H0 * H, (H0 + 6) * H);
            e.handle(&h.engine, "acct", "token", &mint, &query, past())
                .await
        };
        calls += 1;
        if r.status() == 503 {
            timeouts += 1;
        }
        ended().await;
        assert_eq!(
            today().requests,
            calls,
            "call {i} ({} timeouts)",
            r.status()
        );
        if timeouts >= 4 {
            break;
        }
    }
    assert!(timeouts >= 4, "only {timeouts} of {calls} calls timed out");
    assert!(today().read_ms > 0.0);
    h.close().await;
}

#[test]
fn without_the_open_hours_index_the_start_says_so() {
    let (live, warning) = funrun::export::reader_live(None);
    assert!(matches!(live, Live::Off));
    assert!(
        warning.unwrap().contains("exclude the open hours"),
        "{warning:?}"
    );
    let (live, warning) = funrun::export::reader_live(Some("/run/live".into()));
    assert!(matches!(live, Live::Snapshot(_)));
    assert_eq!(warning, None);
}

impl Server {
    async fn post(&self, path: &str, account: &str, body: Value) -> (u16, Value) {
        let response = self
            .client
            .post(format!("{}{path}", self.url))
            .header("x-functions-account", account)
            .header("authorization", format!("Bearer {TOKEN}"))
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let text = response.text().await.unwrap();
        (status, serde_json::from_str(&text).unwrap_or(Value::Null))
    }
}

fn compute_plan() -> Value {
    json!({"range": {"since": H0 * H, "until": (H0 + 6) * H}, "groupBy": ["token"], "allowPartial": true,
        "measures": {"n": {"count": true}, "v": {"sum": "quoteAmount"}, "buyers": {"countDistinct": "trader"}}})
}

/// Without the timings of a run.
fn timeless(mut v: Value) -> Value {
    if let Some(a) = v.as_array_mut() {
        return Value::Array(a.drain(..).map(timeless).collect());
    }
    v["stats"]["cpuMs"] = Value::Null;
    v["stats"]["wallMs"] = Value::Null;
    v
}

/// `POST /v1/compute`: what `ctx.compute` answers (same reader and engine),
/// its errors with their codes and kinds, the account's daily budget (less
/// what its running executions hold), the request's deadline, and the
/// measurements of a day with only compute calls.
#[tokio::test]
async fn compute_route_answers_charges_and_refuses() {
    use funrun_proto::columns::HistoryReader;
    use funrun_proto::compute::{self as pc, Budget, Control};
    use std::sync::atomic::AtomicU64;
    let built = store();
    let h = Harness::with(|o| o.account.compute_daily_ms = 60_000);
    let e = export(&built, ExportLimits::default());
    let s = serve(&h, Some(e.clone())).await;
    // The answer, as the engine gives it to a function.
    let now = (H0 + 7) * H;
    let reader = ColumnsReader::open(built.dir.path(), Live::Off).unwrap();
    let want = {
        let (cpu, trades) = (AtomicU64::new(0), AtomicU64::new(0));
        let never = || false;
        let plans = pc::parse(&compute_plan(), now).unwrap();
        let control = Control {
            budget: Budget::default(),
            cancelled: &never,
            cpu_ns: &cpu,
            trades: &trades,
            now_ms: now,
        };
        reader.compute(&plans, &control).unwrap()[0].to_json()
    };
    let (status, got) = s
        .post("/v1/compute", "acct", json!({"plan": compute_plan()}))
        .await;
    assert_eq!(status, 200, "{got}");
    assert_eq!(timeless(got.clone()), timeless(want), "{got}");
    assert_eq!(got["length"], 1);
    // An array of plans answers an array.
    let (status, got) = s
        .post(
            "/v1/compute",
            "acct",
            json!({"plan": [compute_plan(), compute_plan()]}),
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(got.as_array().unwrap().len(), 2);
    // Errors: a plan the parser refuses, plans spanning more than 31 days.
    let (status, got) = s
        .post(
            "/v1/compute",
            "acct",
            json!({"plan": {"range": {"last": "1h"}}}),
        )
        .await;
    assert_eq!(
        (
            status,
            got["error"]["code"].clone(),
            got["error"]["kind"].clone()
        ),
        (400, json!("invalid_plan"), json!("program")),
        "{got}"
    );
    let far = json!({"range": {"since": H0 * H - 40 * 24 * H, "until": H0 * H - 39 * 24 * H},
        "measures": {"n": {"count": true}}});
    let (status, got) = s
        .post(
            "/v1/compute",
            "acct",
            json!({"plan": [far, compute_plan()]}),
        )
        .await;
    assert_eq!(
        (status, got["error"]["code"].clone()),
        (400, json!("invalid_window")),
        "{got}"
    );
    // Not a JSON body of {plan}.
    let (status, _) = s.post("/v1/compute", "acct", json!({"plans": 1})).await;
    assert_eq!(status, 400);
    // A day with only compute calls shows in the measurements (the calls
    // that ran: refused plans are not charged).
    let m = h.engine.db.read(|st| st.measurements("acct")).unwrap();
    assert_eq!(m[0]["attempts"], 0, "{m}");
    assert_eq!(m[0]["computeCalls"], 2, "{m}");
    // The request's deadline: answered history_timeout, charged all the same.
    let past = std::time::Instant::now() - Duration::from_secs(1);
    let r = e.compute(&h.engine, "acct", compute_plan(), past).await;
    assert_eq!(r.status(), 503);
    let body: Value =
        serde_json::from_slice(&axum::body::to_bytes(r.into_body(), 1 << 20).await.unwrap())
            .unwrap();
    assert_eq!(body["error"]["code"], "history_timeout", "{body}");
    let m = h.engine.db.read(|st| st.measurements("acct")).unwrap();
    assert_eq!(m[0]["computeCalls"], 3, "{m}");
    // One read at a time per account (shared with exports).
    let held = e.try_slot("acct").unwrap();
    let (status, got) = s
        .post("/v1/compute", "acct", json!({"plan": compute_plan()}))
        .await;
    assert_eq!(
        (status, got["error"]["code"].clone()),
        (429, json!("export_busy"))
    );
    drop(held);
    // What the account's running executions hold is not given again.
    let all = h.engine.reserve_compute("acct", u64::MAX).unwrap();
    assert!(all.ms > 0 && all.ms <= 60_000);
    let (status, got) = s
        .post("/v1/compute", "acct", json!({"plan": compute_plan()}))
        .await;
    assert_eq!(
        (status, got["error"]["code"].clone()),
        (429, json!("compute_limit")),
        "{got}"
    );
    // Only held, not used: a retry in seconds, not at midnight.
    assert_eq!(got["retryAfterMs"], 5000, "{got}");
    let message = got["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("reserved by its other executions") && !message.contains("00:00"),
        "{got}"
    );
    // Another account is not affected; released, the account computes again.
    assert_eq!(
        s.post("/v1/compute", "other", json!({"plan": compute_plan()}))
            .await
            .0,
        200
    );
    drop(all);
    assert_eq!(
        s.post("/v1/compute", "acct", json!({"plan": compute_plan()}))
            .await
            .0,
        200
    );
    // The day's budget used up: refused until midnight.
    h.engine
        .db
        .tx(|st| st.measure_compute("acct", funrun::model::now_ms(), 60_000.0, 0))
        .unwrap();
    let (status, got) = s
        .post("/v1/compute", "acct", json!({"plan": compute_plan()}))
        .await;
    assert_eq!(
        (
            status,
            got["error"]["code"].clone(),
            got["error"]["kind"].clone()
        ),
        (429, json!("compute_limit"), json!("limit"))
    );
    assert!(
        got["error"]["message"]
            .as_str()
            .unwrap()
            .contains("00:00 UTC")
            && got["retryAfterMs"].as_i64().unwrap() > 5000,
        "{got}"
    );
    // Without an export on this server.
    let off = serve(&h, None).await;
    let (status, got) = off
        .post("/v1/compute", "acct", json!({"plan": compute_plan()}))
        .await;
    assert_eq!(
        (status, got["error"]["code"].clone()),
        (503, json!("history_unavailable"))
    );
    h.close().await;
}

/// Reservations taken while others end (usage recorded, then released) never
/// give out more than the day's budget: the usage is read under the
/// reservations' lock (the window it closes is too short to hit reliably
/// from here: this checks the sum, not the old race).
#[test]
fn compute_reservations_racing_with_releases_stay_within_the_day() {
    const DAY_MS: u64 = 2_000;
    let h = Harness::with(|o| o.account.compute_daily_ms = DAY_MS);
    let granted = std::sync::atomic::AtomicU64::new(0);
    std::thread::scope(|threads| {
        for _ in 0..6 {
            threads.spawn(|| {
                for _ in 0..3_000 {
                    if let Ok(r) = h.engine.reserve_compute("acct", 3) {
                        granted.fetch_add(r.ms, std::sync::atomic::Ordering::Relaxed);
                        // The whole share used, recorded, then released.
                        h.engine
                            .db
                            .tx(|st| {
                                st.measure_compute("acct", funrun::model::now_ms(), r.ms as f64, 0)
                            })
                            .unwrap();
                        drop(r);
                    }
                }
            });
        }
    });
    let granted = granted.into_inner();
    assert!(granted <= DAY_MS, "{granted} ms granted out of {DAY_MS}");
    assert!(granted >= DAY_MS - 3, "{granted}");
}

/// The header of an exported hour (`ZHB1`).
fn hour_header(file: &[u8]) -> Value {
    let raw = zstd::stream::decode_all(file).unwrap();
    assert_eq!(&raw[..4], b"ZHB1");
    let n = u32::from_le_bytes(raw[4..8].try_into().unwrap()) as usize;
    serde_json::from_slice(&raw[8..8 + n]).unwrap()
}

#[tokio::test]
async fn an_export_with_columns_holds_those_columns() {
    let built = store();
    let h = Harness::new();
    let s = serve(&h, Some(export(&built, ExportLimits::default()))).await;
    let mint = address("mint", 0);
    let base = path("token", &mint, None);
    let full = s.get(&base, "acct", Some(TOKEN)).await;
    assert_eq!(full.status, 200, "{}", full.meta);
    let all = hour_header(&full.file);
    assert!(all.get("columnSet").is_none());
    let some = s
        .get(
            &format!("{base}&columns=timeMs,trader,market.flags"),
            "acct",
            Some(TOKEN),
        )
        .await;
    assert_eq!(some.status, 200, "{}", some.meta);
    let head = hour_header(&some.file);
    // `with_market=true` in the path: every market column comes too.
    let names: Vec<&str> = head["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c[0].as_str().unwrap())
        .collect();
    assert_eq!(&names[..2], ["timeMs", "trader"]);
    assert!(
        names
            .iter()
            .all(|n| *n == "timeMs" || *n == "trader" || n.starts_with("market."))
    );
    assert_eq!(head["columnSet"].as_array().unwrap().len(), 2 + 12);
    assert_eq!(head["length"], all["length"]);
    assert!(some.file.len() < full.file.len());
    let without_market = s
        .get(
            &format!("{}&columns=timeMs", base.replace("&with_market=true", "")),
            "acct",
            Some(TOKEN),
        )
        .await;
    assert_eq!(
        hour_header(&without_market.file)["columnSet"],
        json!(["timeMs"])
    );
    let bad = s
        .get(&format!("{base}&columns=nope"), "acct", Some(TOKEN))
        .await;
    assert_eq!(bad.status, 400, "{}", bad.meta);
    h.close().await;
}

/// `POST /v1/snapshots`: what `ctx.data.tokenSnapshots` answers (same
/// reader), and its errors.
#[tokio::test]
async fn snapshots_route_answers_as_the_reader() {
    use funrun_proto::columns::HistoryReader;
    let built = store();
    let mut b = history_columns::token_snap::build::Builder::open(built.dir.path()).unwrap();
    b.pass(i64::MAX / 4, u64::MAX, &mut |_| {}).unwrap();
    let h = Harness::new();
    let e = export(&built, ExportLimits::default());
    let s = serve(&h, Some(e.clone())).await;
    let query = json!({"created": {"sinceMs": H0 * H, "untilMs": (H0 + 6) * H}, "latest": true});
    let reader = ColumnsReader::open(built.dir.path(), Live::Off).unwrap();
    let want = funrun_proto::snapshots::Control::free(|c| {
        reader.token_snapshots(&funrun_proto::snapshots::parse(&query, 0).unwrap(), c)
    })
    .unwrap()
    .to_json();
    let (status, got) = s
        .post("/v1/snapshots", "acct", json!({ "query": query }))
        .await;
    assert_eq!(status, 200, "{got}");
    assert_eq!(want["coverage"]["snapshotsUntilMs"], json!((H0 + 6) * H));
    assert_eq!(timeless(got), timeless(want));
    // Marked so that the gateway passes it on undecoded.
    let raw = s
        .client
        .post(format!("{}/v1/snapshots", s.url))
        .header("x-functions-account", "acct")
        .header("authorization", format!("Bearer {TOKEN}"))
        .json(&json!({ "query": query }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        raw.headers()["content-type"],
        funrun::export::SNAPSHOTS_CONTENT_TYPE
    );
    // Several accounts at once: they wait for their turn (one answer built
    // at a time), none is refused.
    let many = futures_util::future::join_all((0..4).map(|i| {
        let s = &s;
        let query = query.clone();
        async move {
            s.post(
                "/v1/snapshots",
                &format!("acct{i}"),
                json!({ "query": query }),
            )
            .await
            .0
        }
    }))
    .await;
    assert_eq!(many, vec![200; 4]);
    let (status, got) = s
        .post("/v1/snapshots", "acct", json!({"query": {"mints": []}}))
        .await;
    assert_eq!(
        (status, got["error"]["code"].clone()),
        (400, json!("invalid_argument")),
        "{got}"
    );
    h.close().await;
}
