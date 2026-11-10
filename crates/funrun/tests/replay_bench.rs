//! Replay throughput on real history with the real sandbox.
//!
//! Pages come from a dump of token-api's replay source
//! (`REPLAY_DUMP=FILE cargo run --release --example replay_cost -- ...`,
//! one page JSON per line); each page is parsed again when it is served, as
//! the HTTP client does. Two functions: `empty` (returns null) and `copy` (a
//! copy-trading bot: state per token, a decision emitted per followed buy).
//!
//!   REPLAY_BENCH=FILE[,FILE...] cargo test --release -p funrun --test replay_bench -- --ignored --nocapture
//!
//! Options: `REPLAY_BENCH_FN=empty|copy` (one function), `REPLAY_BENCH_BATCH=N`
//! (`batchSize`), `REPLAY_BENCH_PAGES=N` (the first N pages),
//! `REPLAY_BENCH_PARSE=1` (the JSON cost of the pages alone). It prints the
//! wall time, events and deliveries per second, the function's CPU, and the
//! CPU of the orchestrator (this process, page parsing included) and of the
//! account sandbox process.
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use funrun::engine::Engine;
use funrun::error::Fault;
use funrun::events::Events;
use funrun::model::Options;
use funrun::sandbox::{Pool, PoolConfig};
use funrun::store::Db;
use funrun::testing::FakeUpstream;
use funrun::upstream::{EventPage, LeaseResult, PricePage, PriceRule, ReplayQuery, Upstream};
use serde_json::{Value, json};

/// The dumped pages, served in order (cursor = index of the next page).
struct Dump {
    fake: Arc<FakeUpstream>,
    pages: Mutex<Vec<Vec<u8>>>,
}

#[async_trait]
impl Upstream for Dump {
    async fn allowed(&self, a: &str) -> Result<bool, Fault> {
        self.fake.allowed(a).await
    }
    async fn events(&self, after: i64, limit: u32) -> Result<EventPage, Fault> {
        self.fake.events(after, limit).await
    }
    async fn pool_events(&self, after: i64, limit: u32) -> Result<EventPage, Fault> {
        self.fake.pool_events(after, limit).await
    }
    async fn renew_price_leases(
        &self,
        l: &[(String, PriceRule)],
    ) -> Result<Vec<LeaseResult>, Fault> {
        self.fake.renew_price_leases(l).await
    }
    async fn release_price_leases(&self, ids: &[String]) -> Result<(), Fault> {
        self.fake.release_price_leases(ids).await
    }
    async fn price_events(&self, a: i64, l: u32, r: Option<&str>) -> Result<PricePage, Fault> {
        self.fake.price_events(a, l, r).await
    }
    async fn replay_events(&self, query: &ReplayQuery) -> Result<Value, Fault> {
        let i: usize = query.cursor.as_deref().map_or(0, |c| c.parse().unwrap());
        let pages = self.pages.lock().unwrap();
        let mut page: Value = serde_json::from_slice(&pages[i]).unwrap();
        page["nextCursor"] = if i + 1 < pages.len() {
            (i + 1).to_string().into()
        } else {
            Value::Null
        };
        Ok(page)
    }
}

const EMPTY: &str =
    r#"var __app = { default: { __zyrkSdk: "0.2", functions: { onEvents: async () => null } } };"#;

/// Follows wallets that buy more than 1 SOL; keeps a position per token in
/// `ctx.state` (one key per token touched by the delivery) and emits a
/// decision per followed trade.
const COPY: &str = r#"var __app = { default: { __zyrkSdk: "0.2", functions: { onEvents: async (ctx, d) => {
  const touched = new Map();
  let decisions = 0;
  for (const e of d.events) {
    if (e.kind !== "trade") continue;
    const t = e.operation;
    const key = "t" + t.mint;
    let pos = touched.get(key);
    if (pos === undefined) pos = (await ctx.state.get(key)) ?? { qty: 0, cost: 0, n: 0 };
    const sol = Number(t.quote.raw) / 1e9;
    if (t.side === "buy" && sol > 1) {
      pos.qty += Number(t.token.raw); pos.cost += sol; pos.n++;
      decisions++;
      await ctx.emit({ mint: t.mint, side: "buy", at: e.operation.time.ms, sol });
    } else if (t.side === "sell" && pos.qty > 0 && pos.n > 3) {
      pos.qty = 0; pos.n = 0;
      decisions++;
      await ctx.emit({ mint: t.mint, side: "sell", at: e.operation.time.ms });
    }
    touched.set(key, pos);
  }
  for (const [k, v] of touched) await ctx.state.set(k, v);
  return { decisions };
} } } };"#;

/// CPU time (user + system) of a process so far.
fn cpu_ms(pid: u32) -> f64 {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .map_or("", |(_, rest)| rest)
        .split_whitespace()
        .collect();
    let ticks: f64 = [11, 12]
        .iter()
        .filter_map(|&i| fields.get(i).and_then(|f| f.parse::<f64>().ok()))
        .sum();
    ticks * 10.0
}

fn sandbox() -> PathBuf {
    let bin = PathBuf::from(env!("CARGO_BIN_EXE_funrun"));
    bin.parent().unwrap().join("funrun-sandbox")
}

async fn run(file: &str, name: &str, code: &str) {
    let text = std::fs::read(file).unwrap();
    // `REPLAY_BENCH_PAGES=N`: the first N pages only (slow versions).
    let max_pages: usize = std::env::var("REPLAY_BENCH_PAGES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(usize::MAX);
    let pages: Vec<Vec<u8>> = text
        .split(|b| *b == b'\n')
        .filter(|l| !l.is_empty())
        .take(max_pages)
        .map(<[u8]>::to_vec)
        .collect();
    // The JSON cost of the pages alone (the HTTP client parses them).
    if std::env::var("REPLAY_BENCH_PARSE").is_ok() {
        let t = Instant::now();
        let parsed: Vec<Value> = pages
            .iter()
            .map(|p| serde_json::from_slice(p).unwrap())
            .collect();
        let parse = t.elapsed();
        let t = Instant::now();
        let bytes: usize = parsed
            .iter()
            .map(|p| serde_json::to_vec(p).unwrap().len())
            .sum();
        let ser = t.elapsed();
        let n: usize = parsed
            .iter()
            .map(|p| p["items"].as_array().unwrap().len())
            .sum();
        eprintln!(
            "{n} items {bytes} bytes: parse {:.1} us/item, serialize {:.1} us/item",
            parse.as_secs_f64() * 1e6 / n as f64,
            ser.as_secs_f64() * 1e6 / n as f64
        );
    }
    let first: Value = serde_json::from_slice(&pages[0]).unwrap();
    let total: usize = pages
        .iter()
        .map(|p| {
            serde_json::from_slice::<Value>(p).unwrap()["items"]
                .as_array()
                .map_or(0, Vec::len)
        })
        .sum();
    let since = first["window"]["sinceMs"]
        .as_i64()
        .or_else(|| first["sinceMs"].as_i64())
        .expect("window of the dump");
    let until = first["window"]["untilMs"]
        .as_i64()
        .or_else(|| first["untilMs"].as_i64())
        .unwrap();
    let mut mints: Vec<String> = Vec::new();
    for p in &pages {
        let p: Value = serde_json::from_slice(p).unwrap();
        for i in p["items"].as_array().unwrap() {
            if let Some(m) = i["mint"].as_str()
                && !mints.iter().any(|x| x == m)
                && mints.len() < 101
            {
                mints.push(m.to_string());
            }
        }
    }
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    // Unix socket paths are short: the run directory only goes to /tmp.
    let run_dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(&dir.path().join("funrun.sqlite")).unwrap());
    let fake = FakeUpstream::new();
    let upstream = Arc::new(Dump {
        fake: fake.clone(),
        pages: Mutex::new(pages),
    });
    let mut options = Options::default();
    options.exec.cpu_ms = 2_000;
    options.exec.wall_ms = 30_000;
    options.verdict_ttl_ms = 0;
    options.replay.max_deliveries = u64::MAX;
    options.replay.max_events = u64::MAX;
    options.replay.cpu_ms = u64::MAX / 4;
    options.replay.read_bytes = u64::MAX / 4;
    // Nobody reads the feed here: room for every emit and record.
    options.replay.feed.replay_bytes = u64::MAX / 4;
    options.replay.feed.account_bytes = u64::MAX / 4;
    let pool = Pool::new(PoolConfig {
        command: sandbox(),
        args: vec!["--netns".into(), "best-effort".into()],
        run_dir: run_dir.path().join("run"),
        env: Vec::new(),
        max_processes: 8,
        parallel: options.account.parallel_executions,
        rss_bytes: options.account.sandbox_rss_bytes,
        idle_ms: 60_000,
        hold_ms: 0,
        start_timeout_ms: funrun_proto::ipc::READY_TIMEOUT_MS,
        rss_sample_ms: 50,
        allow_weak_isolation: true,
        accounts: None,
    });
    let engine = Engine::new(db.clone(), options, upstream.clone(), pool).unwrap();
    let deploying = engine.clone();
    let events = Arc::new(Events::new(
        db.clone(),
        engine.options.clone(),
        upstream.clone(),
        Arc::new(move |a: &str, p: &str| deploying.is_deploying(a, p)),
        engine.wake.clone(),
    ));
    engine.deploy("alice", "p", code, false).await.unwrap();
    let loop_ = tokio::spawn(engine.clone().run_loop(events));
    let scope = if mints.len() == 1 {
        json!([mints[0]])
    } else if mints.len() <= 100 {
        json!(mints)
    } else {
        Value::Null
    };
    let batch: Value = std::env::var("REPLAY_BENCH_BATCH")
        .ok()
        .and_then(|b| b.parse::<u64>().ok())
        .map_or(Value::Null, Value::from);
    let cpu0 = cpu_ms(std::process::id());
    let started = Instant::now();
    let mut body = json!({"subscription": {"function": "onEvents", "trigger": {"kind": "trade"}},
        "sinceMs": since, "untilMs": until, "mints": scope});
    if !batch.is_null() {
        body["batchSize"] = batch;
    }
    let r = funrun::replay::start(&engine, "alice", "p", body).unwrap();
    let id = r["id"].as_str().unwrap().to_string();
    let record = loop {
        let r = db.read(|s| s.replay("alice", &id)).unwrap().unwrap();
        if r["status"] != "running" {
            break r;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let secs = started.elapsed().as_secs_f64();
    let host_cpu = cpu_ms(std::process::id()) - cpu0;
    let sandbox_cpu = engine.pool.current("alice").map_or(0.0, |s| cpu_ms(s.pid));
    assert_eq!(record["status"], "succeeded", "{record}");
    let p = &record["progress"];
    let emits = engine
        .feeds
        .read("alice", &id, 0, usize::MAX)
        .map_or(0, |e| e.iter().filter(|e| e["kind"] == "emitted").count());
    println!(
        "{file} {name}: {total} items, {} delivered, {} deliveries, {emits} emits, {secs:.2} s, \
         {:.0} events/s, {:.0} deliveries/s, function cpu {:.0} ms, \
         orchestrator cpu {host_cpu:.0} ms, sandbox process cpu {sandbox_cpu:.0} ms",
        p["eventsDelivered"],
        p["deliveries"],
        p["eventsDelivered"].as_f64().unwrap() / secs,
        p["deliveries"].as_f64().unwrap() / secs,
        record["usage"]["cpuMs"].as_f64().unwrap_or(0.0),
    );
    loop_.abort();
    engine.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn replay_bench() {
    let files = std::env::var("REPLAY_BENCH").expect("REPLAY_BENCH=FILE[,FILE]");
    let only = std::env::var("REPLAY_BENCH_FN").ok();
    for file in files.split(',') {
        for (name, code) in [("empty", EMPTY), ("copy", COPY)] {
            if only.as_deref().is_none_or(|o| o == name) {
                run(file, name, code).await;
            }
        }
    }
}
