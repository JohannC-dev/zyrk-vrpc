//! `ctx.compute` through a real sandbox: the same computation written in
//! JavaScript over `ctx.data` (as a function would do it today) gives the
//! same answer, over sealed hours and an open hour, in process and in the
//! isolated binary (seccomp, Landlock: its worker threads, its reads of
//! derived files); a result written to storage as JSON lines; errors.
mod common;
#[path = "../../history-columns/tests/support/mod.rs"]
mod support;
use common::*;
use funrun_proto::columns::HistoryReader;
use funrun_proto::ipc::{HostOp, OpError};
use funrun_proto::limits::ExecLimits;
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use support::{H, address, append, build, live, set_rx, trade};
use token_history::serve::ops::SOL_MINT;

const H0: i64 = 500_000;

fn rows(hour: i64, journal: bool) -> Vec<Value> {
    (0..60u64)
        .map(|i| {
            let m = address("mint", i % 4);
            let (a, b) = (address("w", i % 5), address("w", (i * 3) % 7));
            let tok = format!("{}.{:06}", 100 + i * 13, i * 7);
            let q = format!("0.{:09}", 1 + i * 104_729);
            let ops: Vec<(&str, &str, &str, &str)> = if i % 3 == 0 {
                vec![("buy", &a, &tok, &q), ("sell", &b, "10", "0.01")]
            } else {
                vec![(if i % 2 == 0 { "buy" } else { "sell" }, &a, &tok, &q)]
            };
            let r = trade(&m, hour * H + 30_000 + i as i64 * 50_000, i, &ops);
            if journal { live(r, i) } else { r }
        })
        .collect()
}

/// Two sealed hours, an open one (journal, shared index published).
fn store() -> (support::Built, tempfile::TempDir) {
    let hours: BTreeMap<i64, Vec<Value>> = (H0..H0 + 2).map(|h| (h, rows(h, false))).collect();
    let built = build(&hours, 8, 64).unwrap();
    let dir = built.dir.path();
    append(dir, H0 + 2, &rows(H0 + 2, true)).unwrap();
    set_rx(dir, (H0 + 2) * H + 55 * 60_000).unwrap();
    let index = tempfile::tempdir().unwrap();
    history_columns::snapshot::Publisher::new(dir, index.path())
        .unwrap()
        .tick(token_history::serve::query::now_ms())
        .unwrap();
    (built, index)
}

/// `ctx.compute` and the same in JavaScript over `ctx.data.tokenTrades`.
fn bundle() -> String {
    let mints: Vec<String> = (0..4).map(|i| address("mint", i)).collect();
    program(&format!(
        r#"both: async (ctx, a) => {{
            const plan = {{ range: {{ since: a.since, until: a.until }}, allowPartial: true, groupBy: ["token"],
              measures: {{ n: {{ count: true }}, raw: {{ sum: "quoteRaw" }}, buyers: {{ countDistinct: "trader", where: {{ side: "buy" }} }},
                           open: {{ first: "execPrice" }}, close: {{ last: "execPrice" }} }} }};
            const r = await ctx.compute(plan);
            const got = {{}};
            for (let i = 0; i < r.length; i++)
              got[r.columns.token[i]] = [r.columns.n[i], String(r.columns.raw[i]), r.columns.buyers[i], r.columns.open[i], r.columns.close[i]];
            const want = {{}};
            for (const m of {mints:?}) {{
              let n = 0, raw = 0n, buyers = new Set(), open = null, close = null;
              for await (const b of ctx.data.tokenTrades(m, {{ sinceMs: a.since, untilMs: a.until, allowPartial: true, withOrder: true }})) {{
                for (let i = 0; i < b.length; i++) {{
                  if (b.addresses[b.quoteMint[i]] !== "{SOL_MINT}") continue;
                  n++; raw += b.quoteRaw[i];
                  if (b.side[i] === 0 && b.trader[i] >= 0) buyers.add(b.addresses[b.trader[i]]);
                  const p = b.quoteAmount[i] / b.tokenAmount[i];
                  if (open === null) open = p;
                  close = p;
                }}
              }}
              if (n > 0) want[m] = [n, String(raw), buyers.size, open, close];
            }}
            return {{ got, want, stats: r.stats, hours: r.stats.hours }};
        }},
        out: async (ctx, a) => {{
            const r = await ctx.compute({{ range: {{ since: a.since, until: a.until }}, allowPartial: true, groupBy: ["token", "trader"],
              measures: {{ n: {{ count: true }}, raw: {{ sum: "quoteRaw" }} }} }}, {{ output: {{ area: "short", key: "r.jsonl" }} }});
            return r;
        }},
        bad: async (ctx) => {{
            const out = [];
            for (const p of [{{ range: {{ last: "1h" }} }}, {{ range: {{ last: "1h" }}, measures: {{ x: {{ sum: "nope" }} }} }}, {{ range: {{ last: "40d" }}, measures: {{ n: {{ count: true }} }} }}])
              try {{ await ctx.compute(p); out.push("ok"); }} catch (e) {{ out.push(e.code + ": " + e.message); }}
            return out;
        }}"#
    ))
}

fn check_both(fake: &mut Fake, since: i64, until: i64) {
    let r = fake.run("p", "both", json!({"since": since, "until": until}));
    let v = r.ok();
    assert_eq!(v["got"], v["want"], "{v}");
    assert!(v["got"].as_object().unwrap().len() == 4, "{v}");
    assert!(
        r.usage.compute_calls == 1 && r.usage.compute_ms > 0.0,
        "{:?}",
        r.usage
    );
}

#[test]
fn compute_equals_javascript_over_ctx_data() {
    let (built, index) = store();
    let dir = built.dir.path();
    let reader: Arc<dyn HistoryReader> =
        Arc::new(ColumnsReader::open(dir, Live::Snapshot(index.path().to_owned())).unwrap());
    let mut fake = Fake::with_reader(reader, 2);
    fake.load("p", &bundle()).unwrap();
    // Sealed hours, then sealed and open.
    check_both(&mut fake, H0 * H, (H0 + 2) * H);
    check_both(&mut fake, H0 * H + 600_000, (H0 + 2) * H + 50 * 60_000);
    // Derived files written: the same answers.
    let mut b = history_columns::derived::Builder::open(dir).unwrap();
    for h in [H0, H0 + 1] {
        b.build(h, false).unwrap();
    }
    check_both(&mut fake, H0 * H, (H0 + 2) * H + 50 * 60_000);
    // Plan errors name the field.
    let r = fake.run("p", "bad", json!({}));
    let e = r.ok().as_array().unwrap().clone();
    assert!(
        e[0].as_str()
            .unwrap()
            .starts_with("invalid_plan: measures is required"),
        "{e:?}"
    );
    assert!(e[1].as_str().unwrap().contains("measures.x.sum"), "{e:?}");
    assert!(
        e[2].as_str().unwrap().starts_with("invalid_window"),
        "{e:?}"
    );
    // The compute budget of an execution.
    let limits = ExecLimits {
        compute_ms: 0,
        ..ExecLimits::default()
    };
    let r = fake.run_limited(
        "p",
        "both",
        json!({"since": H0 * H, "until": (H0 + 2) * H}),
        limits,
    );
    assert_eq!(r.failure().code, "compute_limit");
    fake.shutdown();
}

/// The execution's share of the account's daily budget is asked for at its
/// first `ctx.compute` call only (`HostOp::ComputeAllowance`, not counted
/// as a context operation), never by an execution that does not compute; a
/// refusal reaches the guest as `compute_limit` with its message and
/// `retryAfterMs`, and a later call asks again.
#[test]
fn compute_time_is_asked_for_at_the_first_call() {
    let (built, index) = store();
    let dir = built.dir.path();
    let reader: Arc<dyn HistoryReader> =
        Arc::new(ColumnsReader::open(dir, Live::Snapshot(index.path().to_owned())).unwrap());
    let mut fake = Fake::with_reader(reader, 2);
    fake.load(
        "p",
        &program(
            r#"none: async (ctx) => { await ctx.state.get("k"); return 1; },
            bad: async (ctx) => {
                try { await ctx.compute({ range: { last: "15m" }, measures: { n: { nope: true } } }); }
                catch (e) { return e.code; }
                return "ran";
            },
            twice: async (ctx, a) => {
                const plan = { range: { since: a.since, until: a.until }, allowPartial: true, measures: { n: { count: true } } };
                const out = [];
                for (let i = 0; i < 3; i++)
                  try { const r = await ctx.compute(plan); out.push(r.columns.n[0]); }
                  catch (e) { out.push([e.code, e.message, e.retryAfterMs]); }
                return out;
            }"#,
        ),
    )
    .unwrap();
    let asks = |r: &Ran| {
        r.ops
            .iter()
            .filter(|o| matches!(o, HostOp::ComputeAllowance))
            .count()
    };
    let r = fake.run("p", "none", json!({}));
    assert_eq!(r.ok(), &json!(1));
    assert_eq!(asks(&r), 0, "no compute, no reservation");
    assert_eq!(r.usage.host_ops, 1);
    // An invalid plan says so and reserves nothing.
    let r = fake.run("p", "bad", json!({}));
    assert_eq!(r.ok(), &json!("invalid_plan"));
    assert_eq!(asks(&r), 0, "an invalid plan asks for no share");
    let args = json!({"since": H0 * H, "until": (H0 + 2) * H});
    let r = fake.run("p", "twice", args.clone());
    let v = r.ok().as_array().unwrap().clone();
    assert!(v.iter().all(|n| n.as_u64().unwrap() > 0), "{v:?}");
    assert_eq!(asks(&r), 1, "asked once per execution");
    assert_eq!(r.usage.host_ops, 0, "not a context operation");
    // Refused (held by the account's other executions), then granted.
    let request = fake.request("p", "twice", args, ExecLimits::default());
    let exec = fake.start(request);
    let mut n = 0;
    let r = fake.finish_with(&exec, |op| {
        Some(match op {
            HostOp::ComputeAllowance => {
                n += 1;
                Ok(if n == 1 {
                    json!({"ms": 0, "refused": {"code": "compute_limit", "message": "held by others", "retry_after_ms": 5000}})
                } else {
                    json!({"ms": 60_000})
                })
            }
            other => default_answer(other),
        })
    });
    let v = r.ok().as_array().unwrap().clone();
    assert_eq!(
        v[0],
        json!(["compute_limit", "held by others", 5000]),
        "{v:?}"
    );
    assert!(
        v[1].as_u64().unwrap() > 0 && v[2].as_u64().unwrap() > 0,
        "{v:?}"
    );
    assert_eq!(asks(&r), 2);
    fake.shutdown();
}

#[test]
fn a_result_is_written_to_storage_as_json_lines() {
    let (built, index) = store();
    let dir = built.dir.path();
    let reader: Arc<dyn HistoryReader> =
        Arc::new(ColumnsReader::open(dir, Live::Snapshot(index.path().to_owned())).unwrap());
    let mut fake = Fake::with_reader(reader, 2);
    fake.load("p", &bundle()).unwrap();
    let request = fake.request(
        "p",
        "out",
        json!({"since": H0 * H, "until": (H0 + 2) * H}),
        ExecLimits::default(),
    );
    let exec = fake.start(request);
    let mut body = Vec::new();
    let mut content_type = None;
    let r = fake.finish_with(&exec, |op| {
        Some(match op {
            HostOp::StorageUploadStart { area, key, options } => {
                assert_eq!(
                    (format!("{area:?}").to_lowercase(), key.as_str()),
                    ("short".to_string(), "r.jsonl")
                );
                content_type = options.content_type.clone();
                Ok(json!("u1"))
            }
            HostOp::StorageUploadChunk { data, .. } => {
                body.extend(funrun_proto::b64::decode(data).unwrap());
                Ok(Value::Null)
            }
            HostOp::StorageUploadCommit { .. } => Ok(
                json!({"key": "r.jsonl", "size": body.len(), "contentType": "application/x-ndjson",
                "metadata": {}, "lastModified": "x", "writtenAt": 1, "expiresAt": 2, "etag": "e1"}),
            ),
            HostOp::ComputeAllowance => default_answer(op),
            other => Err(OpError {
                kind: funrun_proto::ipc::FailureKind::User,
                code: "unexpected".into(),
                message: format!("{other:?}"),
            }),
        })
    });
    let v = r.ok().clone();
    let text = String::from_utf8(body).unwrap();
    let lines: Vec<Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(content_type.as_deref(), Some("application/x-ndjson"));
    assert_eq!(v["output"]["rows"], json!(lines.len()), "{v}");
    assert_eq!(v["output"]["bytes"], json!(text.len()));
    assert_eq!(v["output"]["etag"], "e1");
    assert!(lines.len() > 10);
    for l in &lines {
        assert!(
            l["token"].is_string() && l["n"].is_number() && l["raw"].is_string(),
            "{l}"
        );
    }
    fake.shutdown();
}

/// The isolated binary runs compute: worker threads under seccomp, reads
/// of blocks, derived files and the shared open-hours index under Landlock.
#[test]
fn the_isolated_binary_runs_compute() {
    let (built, index) = store();
    let dir = built.dir.path();
    let mut b = history_columns::derived::Builder::open(dir).unwrap();
    b.build(H0, false).unwrap();
    let probe = std::process::Command::new(env!("CARGO_BIN_EXE_funrun-sandbox"))
        .args(["--probe", "--history-dir", dir.to_str().unwrap()])
        .output()
        .unwrap();
    if !probe.status.success() {
        eprintln!("SKIP: no isolation here");
        return;
    }
    let mut fake = Fake::process(&[
        "--workers",
        "2",
        "--history-dir",
        dir.to_str().unwrap(),
        "--live-index",
        index.path().to_str().unwrap(),
    ]);
    fake.load("p", &bundle()).unwrap();
    check_both(&mut fake, H0 * H, (H0 + 2) * H + 50 * 60_000);
    fake.shutdown();
}
