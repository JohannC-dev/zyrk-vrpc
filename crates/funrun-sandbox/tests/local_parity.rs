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
//! SDK (`cd funrun/sdk && npm ci && npm run build`). Without them the test
//! prints `SKIP`; `FUNRUN_E2E=1` (CI, which builds the SDK first) turns a
//! missing SDK into a failure, and `ZYRK_PARITY_THP2` set a missing store.
mod common;
use common::*;
use funrun_proto::columns::{HistoryReader, ReadError};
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

const BUNDLE_TEMPLATE: &str = r#"var __app = (() => {
  const MINT = "%MINT%";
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
  // Several iterators of one read at once, mixed with other microtasks:
  // the order a program sees (the same locally, with FUNRUN_BATCH_READS on
  // or off: docs/READ_PATH.md, "Lectures en lot").
  functions.orders = async (ctx, a) => {
    const out = [];
    const iterable = { [Symbol.asyncIterator]: () => read(ctx, a)[Symbol.asyncIterator]() };
    const tasks = [0, 1, 2].map(async (k) => {
      let n = 0;
      for await (const b of iterable) {
        out.push(k + ":" + b.hour + ":" + b.length);
        if (++n === 2) break;
      }
    });
    const other = (async () => { await null; out.push("other"); })();
    Promise.resolve().then(() => out.push("micro"));
    const won = await Promise.race([iterable[Symbol.asyncIterator]().next().then(() => "read"), Promise.resolve("resolved")]);
    await Promise.all([...tasks, other]);
    return { out, won };
  };
  // ctx.data.tokenTotals, tokenInfo, volumeSearch: each result hashed over
  // its JSON text (ingestion ages, measured at each call, set aside), the
  // info in clear, errors as all a program sees of them.
  functions.data = async (ctx, a) => {
    const out = {};
    const steady = (v) => {
      if (v && v.coverage && typeof v.coverage === "object") v.coverage.ingestion = null;
      return text(JSON.stringify(v));
    };
    const take = async (k, f) => {
      try { out[k] = await f(); } catch (e) {
        out[k] = { error: e instanceof Error, name: e.name, code: e.code, message: e.message,
          retryAfterMs: e.retryAfterMs ?? null, own: Object.keys(e).sort() };
      }
    };
    await take("totals", async () => steady(await ctx.data.tokenTotals(a.mint)));
    await take("totalsQuoted", async () => steady(await ctx.data.tokenTotals(a.mint, { quote: a.quote })));
    await take("info", () => ctx.data.tokenInfo(a.mint));
    await take("pages", async () => { const pages = []; for await (const p of ctx.data.volumeSearch(a.search)) pages.push(steady(p)); return pages; });
    for (const [i, bad] of (a.bad ?? []).entries())
      await take("bad" + i, async () => { const pages = []; for await (const p of ctx.data.volumeSearch(bad)) pages.push(steady(p)); return pages; });
    return out;
  };
  // An error of a call, not caught: the execution fails with it.
  functions.dataUncaught = async (ctx, a) => {
    for await (const p of ctx.data.volumeSearch(a.bad[0])) return p;
  };
  // Replay parity: what a handler sees of each delivery.
  functions.onEvents = async (ctx, d) => {
    const kinds = {};
    let first = null, last = null;
    for (const e of d.events) {
      kinds[e.kind] = (kinds[e.kind] ?? 0) + 1;
      const seq = (e.operation ?? e.event)?.publishSeq;
      if (seq != null) { first ??= seq; last = seq; }
    }
    return { delivery: d.replay.delivery, clock: d.replay.clockMs, n: d.events.length, kinds, first, last,
      // Keys sorted: the sandbox receives args through serde_json, which
      // orders object keys; the content is what is compared.
      events: text(JSON.stringify(d.events, (k, v) =>
        v && typeof v === "object" && !Array.isArray(v)
          ? Object.fromEntries(Object.keys(v).sort().map((x) => [x, v[x]]))
          : v)) };
  };
  const subscriptions = {
    trades: { function: "onEvents", recovery: "replay", trigger: { kind: "trade", mint: MINT } },
    window: { function: "onEvents", recovery: "replay", trigger: { kind: "volume", mint: MINT, thresholdRaw: "20000000000", windowMs: 60000 } },
    pools: { function: "onEvents", recovery: "replay", trigger: { kind: "poolEvent", mint: MINT } },
  };
  return { default: { __zyrkSdk: "0.2", functions, subscriptions } };
})();"#;

/// A prerequisite is missing: a `SKIP` line, or a failure when `required`.
fn skip(why: &str, required: bool) {
    assert!(!required, "local parity prerequisites missing: {why}");
    eprintln!("SKIP local parity: {why}");
}

/// A call of the reader stops after 5 s of work (`query_work_limit`): a
/// search on these hours takes 1 to 5 s in a debug build on a loaded
/// machine. That answer measures the machine, not the data: the call is made
/// again, at most this many times, and never taken for a result.
const WORK_ATTEMPTS: usize = 6;

/// `f()`, made again while it answers `query_work_limit`.
fn retry_work<T>(what: &str, f: impl Fn() -> Result<T, ReadError>) -> Result<T, ReadError> {
    for attempt in 1.. {
        match f() {
            Err(e) if e.code == "query_work_limit" && attempt < WORK_ATTEMPTS => {
                eprintln!("{what}: query_work_limit (attempt {attempt}), again")
            }
            other => return other,
        }
    }
    unreachable!()
}

/// Whether a result of the `data` function holds a `query_work_limit`.
fn hit_work_limit(v: &Value) -> bool {
    match v {
        Value::Object(o) => {
            o.get("code") == Some(&json!("query_work_limit")) || o.values().any(hit_work_limit)
        }
        Value::Array(a) => a.iter().any(hit_work_limit),
        _ => false,
    }
}

/// `[key, String(value)]`, as the sandbox passes search parameters.
fn flat(p: &Value) -> Vec<(String, String)> {
    p.as_object()
        .unwrap()
        .iter()
        .filter(|(_, v)| !v.is_null())
        .map(|(k, v)| {
            (
                k.clone(),
                v.as_str().map_or_else(|| v.to_string(), str::to_owned),
            )
        })
        .collect()
}

/// Every page of a search, following the cursor as `ctx.data.volumeSearch`
/// does.
fn search_pages(reader: &ColumnsReader, search: &Value) -> Vec<(Vec<(String, String)>, Value)> {
    let mut p = search.clone();
    let mut pages = Vec::new();
    loop {
        let page = retry_work("search page", || reader.volume_search(&flat(&p))).unwrap();
        pages.push((flat(&p), page.clone()));
        let Some(next) = page["nextCursor"].as_str() else {
            return pages;
        };
        p["since"] = page["window"]["since"].clone();
        p["until"] = page["window"]["until"].clone();
        p["cursor"] = json!(next);
    }
}

/// The JSON a data route answers for a reader error (`funrun::export`):
/// 503 for outages, else 400, with the kind the sandbox gives the code.
fn refused(e: &ReadError) -> (u16, String) {
    let (status, kind) = match e.code.as_str() {
        "storage_busy" | "history_preparing" | "history_unavailable" => (503, "infrastructure"),
        "query_work_limit" => (400, "limit"),
        _ => (400, "program"),
    };
    let body = json!({"error": {"kind": kind, "code": e.code, "message": e.message},
        "retryAfterMs": e.retry_after_ms});
    (status, body.to_string())
}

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
fn answers(reader: &ColumnsReader, read: &Value) -> Vec<Vec<u8>> {
    let scope = read["scope"].as_str().unwrap();
    let key = read["key"].as_str().unwrap();
    let mut out = Vec::new();
    let mut after = None;
    loop {
        let request = export::request_from_query(scope, key, &query(read, after)).unwrap();
        let bounds = export::ExportBounds {
            max_hours: 48,
            max_bytes: 1 << 30,
            deadline: std::time::Instant::now() + std::time::Duration::from_secs(60),
        };
        let answer = export::hour_response(reader, &request, bounds);
        assert_eq!(answer.status, 200, "{}", answer.meta);
        out.push(answer.body.unwrap());
        let m = &answer.meta;
        match (m["batch"]["hour"].as_i64(), m["resumeAfterHour"].as_i64()) {
            (Some(h), _) | (None, Some(h)) => after = Some(h),
            (None, None) => return out,
        }
    }
}

/// Answers one after the other, each prefixed by its u32 LE length.
fn frames(answers: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for a in answers {
        out.extend_from_slice(&(a.len() as u32).to_le_bytes());
        out.extend_from_slice(a);
    }
    out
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
    if !["dist/local.js", "dist/export.js", "node_modules"]
        .iter()
        .all(|f| sdk().join(f).exists())
    {
        return skip(
            "the SDK is not built (cd funrun/sdk && npm ci && npm run build)",
            std::env::var("FUNRUN_E2E").as_deref() == Ok("1"),
        );
    }
    let Some(src) = source() else {
        return skip(
            "no THP2 store with the hours of 2026-11-07 12:00-15:59 (ZYRK_PARITY_THP2)",
            std::env::var_os("ZYRK_PARITY_THP2").is_some(),
        );
    };
    let work = tempfile::tempdir().unwrap();
    let store = work.path().join("thp2");
    std::fs::create_dir_all(&store).unwrap();
    copy_store(&src, &store);
    // An old local copy has index version 0: upgraded on the copy, as the
    // collector does at start.
    let db = rusqlite::Connection::open(store.join("index.sqlite")).unwrap();
    token_history::thp2::migrate_index(&db).unwrap();
    // Only the copied hours are retained in the copy: whole-retention reads
    // (tokenTotals, tokenInfo) see a store without missing files.
    let names = HOURS.map(|h| format!("'{h}'")).join(",");
    db.execute_batch(&format!(
        "DELETE FROM hours WHERE name NOT IN ({names});
         DELETE FROM blocks WHERE hour NOT IN (SELECT hour FROM hours);"
    ))
    .unwrap();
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
    let bundle = BUNDLE_TEMPLATE.replace("%MINT%", mint);
    let mut fake = Fake::with_reader(reader.clone(), 2);
    fake.load("p", &bundle).unwrap();
    for (name, r) in &cases {
        let file = format!("{name}.bin");
        std::fs::write(work.path().join(&file), frames(&answers(&reader, r))).unwrap();
        let key = r["key"].clone();
        let scope = r["scope"].clone();
        let mut runs = Vec::new();
        for (f, s, u, partial) in [
            ("digest", since, until, true),
            ("orders", since, until, true),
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
    // Replays over 20 minutes of the full export (chain order, events).
    let (replay_since, replay_until) = (since + 30 * 60_000, since + 50 * 60_000);
    let replays: Vec<Value> = ["trades", "window", "pools"]
        .iter()
        .map(|s| json!({"subscription": s, "sinceMs": replay_since, "untilMs": replay_until}))
        .collect();
    // ctx.data calls: the answers of the JSON routes for local runs are the
    // reader's JSON text (`funrun::export::HistoryExport::data`), recorded
    // here for the calls `zyrk export --totals/--volume-search` makes.
    let so = "So11111111111111111111111111111111111111112";
    // Half an hour: a few pages, each one a whole search of the hours (the
    // sandbox makes them again).
    let search = json!({"since": since / 1000, "until": since / 1000 + 1800,
        "limit": 50, "min": "20"});
    let pages = search_pages(&reader, &search);
    assert!(pages.len() > 1, "the search spans several pages");
    let searched: Vec<String> = pages
        .iter()
        .flat_map(|(_, page)| page["items"].as_array().unwrap().clone())
        .map(|item| item["mint"].as_str().unwrap().to_string())
        .collect();
    let page_count = pages.len();
    // A token created in the copied hours (its info has a creation time),
    // whose totals fit in one call (a busy token's may read too many blocks:
    // that limit holds whatever the machine). Only a choice: its answers
    // are read again below.
    let mint: &str = searched
        .iter()
        .find(|m| {
            reader
                .token_info(m)
                .is_ok_and(|i| i["createdMs"].is_i64() && i["creation"].is_object())
                && reader.token_totals(m, None).is_ok()
                && reader.token_totals(m, Some(so)).is_ok()
        })
        .expect("a token created in the window, whose totals fit in one call");
    eprintln!(
        "ctx.data on {mint}, a search over {} s",
        search["until"].as_i64().unwrap() - search["since"].as_i64().unwrap()
    );
    let mut data_answers = vec![
        (
            format!("/v1/functions/totals/{mint}"),
            vec![],
            retry_work("totals", || reader.token_totals(mint, None)),
        ),
        (
            format!("/v1/functions/totals/{mint}"),
            vec![("quote".to_string(), so.to_string())],
            retry_work("totals", || reader.token_totals(mint, Some(so))),
        ),
        (
            format!("/v1/functions/info/{mint}"),
            vec![],
            reader.token_info(mint),
        ),
    ];
    for (query, page) in pages {
        data_answers.push(("/v1/functions/volume/search".into(), query, Ok(page)));
    }
    // Searches the reader refuses for their arguments: exported as errors,
    // thrown by the same calls in local runs.
    let (s0, s1) = (search["since"].clone(), search["until"].clone());
    let bad = vec![
        json!({"since": 7, "until": 60}),
        json!({"since": s0, "until": s1, "limit": 1001}),
        json!({"since": s0, "until": s1, "currency": "usd"}),
        json!({"since": s0, "until": s1, "cursor": "zzz"}),
        json!({"since": "x", "until": s1}),
    ];
    for b in &bad {
        let e = retry_work("refused search", || reader.volume_search(&flat(b))).unwrap_err();
        assert_ne!(refused(&e).0, 503, "{b}: {e:?}");
        data_answers.push(("/v1/functions/volume/search".into(), flat(b), Err(e)));
    }
    let data_args = json!({"mint": mint, "quote": so, "search": search, "bad": bad});
    let answers_json: Vec<Value> = data_answers
        .iter()
        .map(|(path, query, r)| {
            let (status, body) = match r {
                Ok(v) => (200, v.to_string()),
                Err(e) => refused(e),
            };
            json!({"path": path, "query": query, "status": status, "body": body})
        })
        .collect();
    // Read time raised for a debug build (the limit changes no result).
    let slow = funrun_proto::limits::ExecLimits {
        read_ms: 600_000,
        wall_ms: 600_000,
        cpu_ms: 600_000,
        ..Default::default()
    };
    // The same calls in the sandbox: made again while one hit the work
    // limit (the recorded answers never do).
    let mut hosted_data = Value::Null;
    for attempt in 1..=WORK_ATTEMPTS {
        hosted_data = fake
            .run_limited("p", "data", data_args.clone(), slow.clone())
            .ok()
            .clone();
        if !hit_work_limit(&hosted_data) {
            break;
        }
        eprintln!("sandbox data run: query_work_limit (attempt {attempt}), again");
    }
    assert!(
        !hit_work_limit(&hosted_data),
        "the sandbox's calls hit the work limit {WORK_ATTEMPTS} times: machine too loaded"
    );
    let hosted_uncaught = fake.run_limited("p", "dataUncaught", data_args.clone(), slow);
    let Outcome::Failed(f) = &hosted_uncaught.outcome else {
        panic!("dataUncaught: {:?}", hosted_uncaught.outcome);
    };
    let kind = match f.kind {
        funrun_proto::ipc::FailureKind::User => "program",
        funrun_proto::ipc::FailureKind::Limit => "limit",
        funrun_proto::ipc::FailureKind::Infrastructure => "infrastructure",
        funrun_proto::ipc::FailureKind::Cancelled => "permission",
    };
    let hosted_uncaught = json!({"kind": kind, "code": f.code, "message": f.message});
    std::fs::write(work.path().join("program.js"), &bundle).unwrap();
    std::fs::write(
        work.path().join("cases.json"),
        json!({"bundle": "program.js", "cases": spec, "replays": replays,
            "data": {"answers": answers_json, "search": search, "mint": mint, "quote": so,
                     "bad": bad, "args": data_args}})
        .to_string(),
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
    let printed: Value = serde_json::from_slice(&output.stdout).unwrap();
    let local = printed["runs"].as_array().unwrap();
    assert_eq!(local.len(), expected.len());
    // Each delivery of a local replay, run by the real sandbox: the handler
    // sees the same events (hashed over their JSON) and replay fields.
    let mut replay_report = Vec::new();
    for r in printed["replays"].as_array().unwrap() {
        let deliveries = r["deliveries"].as_array().unwrap();
        let mut events = 0;
        for d in deliveries {
            let ran = fake.run("p", "onEvents", d["args"].clone());
            let local: Value = serde_json::from_str(d["resultText"].as_str().unwrap()).unwrap();
            assert_eq!(
                *ran.ok(),
                local,
                "replay {} delivery {}",
                r["subscription"],
                d["args"]["replay"]
            );
            events += local["n"].as_u64().unwrap();
        }
        replay_report.push(format!(
            "same  replay {}: {} deliveries, {events} events, {} order fallbacks",
            r["subscription"],
            deliveries.len(),
            r["progress"]["orderFallbacks"]
        ));
    }
    fake.shutdown();
    assert!(
        printed["replays"][0]["deliveries"]
            .as_array()
            .unwrap()
            .len()
            > 1,
        "the trade replay spans several deliveries"
    );

    // ctx.data: the local results equal the sandbox's, errors included,
    // once the ingestion status (ages measured at each call) is set aside.
    let local_data: Value = serde_json::from_str(
        printed["data"]["resultText"]
            .as_str()
            .expect("local data run"),
    )
    .unwrap();
    assert_eq!(local_data, hosted_data, "ctx.data results");
    let refusals = &data_answers[data_answers.len() - bad.len()..];
    for (i, (_, _, r)) in refusals.iter().enumerate() {
        let e = r.as_ref().unwrap_err();
        let thrown = &hosted_data[format!("bad{i}")];
        assert_eq!(thrown["error"], true, "bad{i}: {thrown}");
        assert_eq!(thrown["code"], json!(e.code), "bad{i}");
        assert_eq!(thrown["message"], json!(e.message), "bad{i}");
        assert_eq!(thrown["retryAfterMs"], json!(e.retry_after_ms), "bad{i}");
    }
    assert_eq!(
        printed["data"]["uncaught"], hosted_uncaught,
        "uncaught error"
    );
    assert!(hosted_data["info"]["createdMs"].is_i64());
    // An older export (totals only): tokenInfo fails, never derived from
    // the totals (the service's info is not).
    let older = &printed["data"]["olderInfo"];
    assert_eq!(older["code"], "local_data_missing", "{older}");
    eprintln!(
        "same  ctx.data (totals, quoted totals, info, {page_count} volume pages, {} refused searches, an uncaught error); info.createdMs {}",
        bad.len(),
        hosted_data["info"]["createdMs"],
    );

    let mut report = Vec::new();
    let mut same = 0;
    for ((name, f, args, sandbox), local) in expected.iter().zip(local) {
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
    eprintln!("{}", replay_report.join("\n"));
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
