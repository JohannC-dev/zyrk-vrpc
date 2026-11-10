//! Parity of local runs (`zyrk export` + `zyrk dev`) with the service.
//!
//! The same bundle runs on the same hours twice:
//! - in the real sandbox (V8, `funrun_sandbox::serve`), reading a copy of a
//!   real THP2 store through `history_columns::ColumnsReader`;
//! - in the local runner of the SDK (`funrun/sdk/test/parity-driver.mjs`),
//!   reading files written by its export loop from the answers of the export
//!   route (`history_columns::export::hour_response` on the same reader).
//!
//! Results are compared as JSON. The program hashes every column of every
//! batch (FNV-1a over the bytes of each typed array), its address
//! dictionary, signatures and scalars, so equal results mean byte-identical
//! batches; a backtest-like function checks the values a strategy reads.
//!
//! Needs a THP2 store with the hours of 2026-11-07 12:00 to 15:59 UTC
//! (`ZYRK_PARITY_THP2`, default `/home/johann/wrc-data/thp2`, only read: the
//! four hours and the index are copied to a temporary directory) and a built
//! SDK (`cd funrun/sdk && npm run build`). Skipped, with a message, without
//! them.
mod common;
use common::*;
use funrun_proto::columns::HistoryReader;
use funrun_proto::ipc::Outcome;
use history_columns::{ColumnsReader, Live, export};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

const H: i64 = 3_600_000;
const HOURS: [&str; 4] = [
    "2026-11-07-12",
    "2026-11-07-13",
    "2026-11-07-14",
    "2026-11-07-15",
];
/// 2026-11-07 13:00 UTC: the window is 13:00 to 15:00, its neighbours are read too.
const H13: i64 = 498_349;
/// Busy tokens of that day in the index (largest `token_days` rows).
const MINTS: [&str; 4] = [
    "DKtofLM6bhb54GQy5YFSWQjQmGiZqAkjzkQJ1LTopump",
    "oCZHH8HnEBCPipEGdEcP3f45pQAaM7nh7P6EkRPpump",
    "8UQdy5sHMVWUWSHeA5B3ZuuAVNumjSLPXdf19MXcpump",
    "41WpXn15fxQXEGhiKnkqHcoJn14tNXXgmymLKE57pump",
];

const BUNDLE: &str = r#"var __app = (() => {
  const SOL = "So11111111111111111111111111111111111111112";
  const fnv = (h, bytes) => {
    for (let i = 0; i < bytes.length; i++) h = Math.imul(h ^ bytes[i], 16777619) >>> 0;
    return h;
  };
  const text = (s) => fnv(2166136261, new TextEncoder().encode(s));
  const bytes = (v) => new Uint8Array(v.buffer, v.byteOffset, v.byteLength);
  const read = (ctx, a) =>
    a.scope === "token" ? ctx.data.tokenTrades(a.key, a.q) : ctx.data.walletTrades(a.key, a.q);
  const functions = {
    digest: async (ctx, a) => {
      const batches = [];
      try {
        for await (const b of read(ctx, a)) {
          const columns = {};
          for (const k of Object.keys(b)) if (ArrayBuffer.isView(b[k])) columns[k] = fnv(2166136261, bytes(b[k]));
          for (const part of ["market", "order"])
            if (b[part]) for (const k of Object.keys(b[part])) columns[part + "." + k] = fnv(2166136261, bytes(b[part][k]));
          batches.push({
            hour: b.hour, source: b.source, complete: b.complete, skipped: b.skipped, length: b.length,
            keys: Object.keys(b).join(","),
            addresses: text(JSON.stringify(b.addresses)),
            signatures: b.signatures ? text(JSON.stringify(b.signatures)) : null,
            columns,
          });
        }
      } catch (e) {
        return { batches, error: e.code };
      }
      return { batches };
    },
    backtest: async (ctx, a) => {
      let n = 0, buys = 0, sells = 0, events = 0, vol = 0n, pnl = 0, pos = 0, vwap = 0, first = null, last = null;
      const traders = new Set();
      for await (const b of read(ctx, a)) {
        for (let i = 0; i < b.length; i++) {
          if (b.side[i] === 2) { events++; continue; }
          if (b.addresses[b.quoteMint[i]] !== SOL) continue;
          const id = b.hour + ":" + b.line[i] + ":" + b.op[i];
          first ??= id;
          last = id;
          n++;
          vol += b.quoteRaw[i];
          if (b.trader[i] >= 0) traders.add(b.addresses[b.trader[i]]);
          vwap += (b.quoteAmount[i] / b.tokenAmount[i]) * b.quoteAmount[i];
          if (b.side[i] === 0) { buys++; pos += b.tokenAmount[i]; pnl -= b.quoteAmount[i]; }
          else { sells++; pos -= b.tokenAmount[i]; pnl += b.quoteAmount[i]; }
        }
      }
      await ctx.state.set("last", last);
      await ctx.log({ n });
      return { n, buys, sells, events, vol: vol.toString(), pnl, pos, vwap, traders: traders.size, first, last };
    },
  };
  return { default: { __zyrkSdk: "0.2", functions } };
})();"#;

fn source() -> Option<PathBuf> {
    let dir = std::env::var("ZYRK_PARITY_THP2")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/home/johann/wrc-data/thp2"));
    (dir.join("index.sqlite").exists() && HOURS.iter().all(|h| dir.join("hours").join(h).is_dir()))
        .then_some(dir)
}

fn sdk() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../funrun/sdk")
}

/// The index and the four hours, copied: the source is never opened.
fn copy_store(src: &Path, dst: &Path) {
    for name in ["index.sqlite", "addrs.bin", "report.json"] {
        if src.join(name).exists() {
            std::fs::copy(src.join(name), dst.join(name)).unwrap();
        }
    }
    for h in HOURS {
        let to = dst.join("hours").join(h);
        std::fs::create_dir_all(&to).unwrap();
        for f in std::fs::read_dir(src.join("hours").join(h)).unwrap() {
            let f = f.unwrap();
            std::fs::copy(f.path(), to.join(f.file_name())).unwrap();
        }
    }
}

/// The query `zyrk export` sends (funrun/sdk/src/export.ts).
fn query(read: &Value, after: Option<i64>) -> Vec<(String, String)> {
    let flag = |k: &str| read[k].as_bool().unwrap_or(false);
    let events = flag("withEvents");
    let mut q = vec![
        ("since_ms".into(), read["sinceMs"].to_string()),
        ("until_ms".into(), read["untilMs"].to_string()),
        ("side".into(), read["side"].as_str().unwrap_or("any").into()),
        ("allow_partial".into(), "true".into()),
        ("with_signatures".into(), flag("withSignatures").to_string()),
        (
            "with_market".into(),
            (flag("withMarket") || events).to_string(),
        ),
        ("with_events".into(), events.to_string()),
        ("with_order".into(), flag("withOrder").to_string()),
    ];
    if let Some(h) = after {
        q.push(("after_hour".into(), h.to_string()));
    }
    q
}

/// Every answer of the export route for one read, in the order the CLI asks.
fn answers(reader: &ColumnsReader, read: &Value) -> Vec<String> {
    let scope = read["scope"].as_str().unwrap();
    let key = read["key"].as_str().unwrap();
    let mut out = Vec::new();
    let mut after = None;
    loop {
        let request = export::request_from_query(scope, key, &query(read, after)).unwrap();
        let (status, body) = export::hour_response(reader, &request);
        assert_eq!(status, 200, "{body}");
        out.push(body.to_string());
        match body["batch"]["hour"].as_i64() {
            Some(h) => after = Some(h),
            None => return out,
        }
    }
}

fn rows(
    reader: &ColumnsReader,
    scope: &str,
    key: &str,
    since: i64,
    until: i64,
) -> Vec<funrun_proto::columns::HourBatch> {
    let mut out = Vec::new();
    let mut after = None;
    let r = |after| {
        let q = query(
            &json!({"scope": scope, "key": key, "sinceMs": since, "untilMs": until}),
            after,
        );
        export::request_from_query(scope, key, &q).unwrap()
    };
    while let Some(b) = reader.read_hour(&r(after)).unwrap() {
        after = Some(b.hour);
        out.push(b);
    }
    out
}

#[test]
fn local_runs_match_the_sandbox_on_real_hours() {
    let Some(src) = source() else {
        eprintln!(
            "skipped: no THP2 store with the hours of 2026-11-07 12:00-15:59 (ZYRK_PARITY_THP2)"
        );
        return;
    };
    if !sdk().join("dist/local.js").exists() {
        eprintln!("skipped: build the SDK first (cd funrun/sdk && npm run build)");
        return;
    }
    let work = tempfile::tempdir().unwrap();
    let store = work.path().join("thp2");
    std::fs::create_dir_all(&store).unwrap();
    copy_store(&src, &store);
    // An old local copy has index version 0: upgraded on the copy, as the
    // collector does at start.
    let db = rusqlite::Connection::open(store.join("index.sqlite")).unwrap();
    token_history::thp2::migrate_index(&db).unwrap();
    drop(db);
    let reader = Arc::new(ColumnsReader::open(&store, Live::Off).unwrap());
    let (since, until) = (H13 * H, (H13 + 2) * H);

    // The busiest of the candidate tokens, and its most active trader.
    let (mint, batches) = MINTS
        .iter()
        .map(|m| (*m, rows(&reader, "token", m, since, until)))
        .max_by_key(|(_, b)| b.iter().map(|b| b.len).sum::<usize>())
        .unwrap();
    let total: usize = batches.iter().map(|b| b.len).sum();
    assert!(total > 100, "{mint}: only {total} trades in the window");
    let mut count = std::collections::HashMap::<String, usize>::new();
    for b in &batches {
        for i in 0..b.len {
            if b.trader[i] >= 0 {
                *count
                    .entry(b.addresses[b.trader[i] as usize].clone())
                    .or_default() += 1;
            }
        }
    }
    let wallet = count
        .into_iter()
        .max_by_key(|(w, n)| (*n, w.clone()))
        .unwrap()
        .0;
    eprintln!(
        "token {mint}: {total} trades in {} batches; wallet {wallet}",
        batches.len()
    );

    let read = |scope: &str, key: &str, opts: Value| {
        let mut r = json!({"scope": scope, "key": key, "sinceMs": since, "untilMs": until});
        for (k, v) in opts.as_object().unwrap() {
            r[k] = v.clone();
        }
        r
    };
    let q = |read: &Value, since: i64, until: i64, partial: bool| {
        let mut q = json!({"sinceMs": since, "untilMs": until, "allowPartial": partial});
        for k in [
            "side",
            "withSignatures",
            "withMarket",
            "withEvents",
            "withOrder",
        ] {
            if !read[k].is_null() {
                q[k] = read[k].clone();
            }
        }
        q
    };
    // Inside the window, off the hour boundaries: the edge hours are cut locally.
    let (sub_since, sub_until) = (since + 20 * 60_000, until - 20 * 60_000);
    let cases = vec![
        ("token", read("token", mint, json!({}))),
        (
            "token-full",
            read(
                "token",
                mint,
                json!({"withSignatures": true, "withMarket": true, "withEvents": true, "withOrder": true}),
            ),
        ),
        (
            "token-buys",
            read("token", mint, json!({"side": "buy", "withMarket": true})),
        ),
        (
            "wallet",
            read(
                "wallet",
                &wallet,
                json!({"withEvents": true, "withOrder": true}),
            ),
        ),
    ];
    let mut spec = Vec::new();
    let mut expected = Vec::new();
    let mut fake = Fake::with_reader(reader.clone(), 2);
    fake.load("p", BUNDLE).unwrap();
    for (name, r) in &cases {
        let file = format!("{name}.jsonl");
        std::fs::write(work.path().join(&file), answers(&reader, r).join("\n")).unwrap();
        let key = r["key"].clone();
        let scope = r["scope"].clone();
        let mut runs = Vec::new();
        for (f, s, u, partial) in [
            ("digest", since, until, true),
            ("digest", since, until, false),
            ("backtest", since, until, true),
            ("digest", sub_since, sub_until, true),
            ("backtest", sub_since, sub_until, true),
        ] {
            if f == "backtest" && scope != "token" {
                continue;
            }
            let args = json!({"scope": scope, "key": key, "q": q(r, s, u, partial)});
            let ran = fake.run("p", f, args.clone());
            let outcome = match &ran.outcome {
                Outcome::Ok(v) => json!({"ok": v}),
                Outcome::Failed(e) => json!({"failed": e.code}),
            };
            expected.push((name.to_string(), f, args.clone(), outcome));
            runs.push(json!({"fn": f, "args": args}));
        }
        spec.push(json!({"name": name, "read": r, "responses": file, "runs": runs}));
    }
    fake.shutdown();
    std::fs::write(work.path().join("program.js"), BUNDLE).unwrap();
    std::fs::write(
        work.path().join("cases.json"),
        json!({"bundle": "program.js", "cases": spec}).to_string(),
    )
    .unwrap();

    let output = Command::new("node")
        .arg(sdk().join("test/parity-driver.mjs"))
        .arg(work.path())
        .output()
        .expect("node on PATH");
    assert!(
        output.status.success(),
        "parity driver failed:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let local: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(local.len(), expected.len());

    let mut report = Vec::new();
    let mut same = 0;
    for ((name, f, args, sandbox), local) in expected.iter().zip(&local) {
        assert_eq!(local["case"], json!(name));
        let local_outcome = match local["resultText"].as_str() {
            Some(text) => json!({"ok": serde_json::from_str::<Value>(text).unwrap()}),
            None => json!({"failed": local["error"]["code"]}),
        };
        let window = if args["q"]["sinceMs"] == json!(since) {
            "window"
        } else {
            "sub-window"
        };
        let partial = args["q"]["allowPartial"] == json!(true);
        let label = format!(
            "{name} {f} {window}{}",
            if partial { "" } else { " strict" }
        );
        // Byte for byte: the same JSON (serde_json `arbitrary_precision` keeps
        // each number as V8 wrote it), with columns hashed over their bytes.
        if *sandbox == local_outcome {
            same += 1;
            report.push(format!("same  {label}"));
            continue;
        }
        // Differences are accepted only where docs/FUNCTIONS.md says a cut hour
        // may differ: the dictionary and what indexes it, chain flags.
        let allowed = [
            "mint",
            "pool",
            "trader",
            "quoteMint",
            "market.signer",
            "market.creatorFeeRecipient",
            "market.flags",
        ];
        let diff = differences(sandbox, &local_outcome);
        let documented = window == "sub-window"
            && *f == "digest"
            && diff
                .iter()
                .all(|d| allowed.contains(&d.as_str()) || d == "addresses");
        report.push(format!("DIFF  {label}: {diff:?}"));
        assert!(
            documented,
            "{label}: sandbox {sandbox}\nlocal {local_outcome}"
        );
    }
    eprintln!("{}", report.join("\n"));
    eprintln!("{same}/{} results byte-identical", expected.len());
    // Every read of the exported window itself is identical.
    assert!(
        report
            .iter()
            .filter(|l| l.contains(" window"))
            .all(|l| l.starts_with("same"))
    );
}

/// Columns (or `addresses`) whose digest differs between two `digest` results.
fn differences(a: &Value, b: &Value) -> Vec<String> {
    let (Some(x), Some(y)) = (a["ok"]["batches"].as_array(), b["ok"]["batches"].as_array()) else {
        return vec!["result".into()];
    };
    if x.len() != y.len() {
        return vec!["batches".into()];
    }
    let mut out = std::collections::BTreeSet::new();
    for (p, q) in x.iter().zip(y) {
        for k in [
            "hour",
            "source",
            "complete",
            "skipped",
            "length",
            "keys",
            "signatures",
        ] {
            if p[k] != q[k] {
                out.insert(k.to_string());
            }
        }
        if p["addresses"] != q["addresses"] {
            out.insert("addresses".into());
        }
        for (k, v) in p["columns"].as_object().unwrap() {
            if q["columns"][k] != *v {
                out.insert(k.clone());
            }
        }
    }
    out.into_iter().collect()
}
