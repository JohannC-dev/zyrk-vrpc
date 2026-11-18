//! End to end: the real orchestrator (engine, scheduler loop, HTTP API on a
//! socket) runs the real `funrun-sandbox` binary, which reads a synthetic
//! THP2 store (`examples/thp2_service_storage.rs`) through `history-columns`.
//! Programs are built with the real SDK 0.2 build (`tests/e2e/build.mjs`):
//! the three examples of `funrun/sdk/examples` and `tests/e2e/e2e.ts`.
//!
//! Needs the workspace binaries (`cargo test --workspace` builds them; or
//! `cargo build -p funrun-sandbox --bins && cargo build --bin history2
//! --example thp2_service_storage`), Node 24 and a built SDK
//! (`cd funrun/sdk && npm ci && npm run build`). Without them the tests print
//! `SKIP`; `FUNRUN_E2E=1` turns that into a failure (CI).
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use funrun::engine::Engine;
use funrun::events::Events;
use funrun::model::{Job, JobStatus, Options, derived_id};
use funrun::sandbox::{Pool, PoolConfig};
use funrun::store::Db;
use funrun::testing::FakeUpstream;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use token_history::serve::{http::parse_query, query};
use token_history::thp2::Store;

const TOKEN: &str = "e2e-token-e2e-token-e2e-token-e2e-token-";
const H: i64 = 3_600_000;
/// First operation of the synthetic store (`thp2_service_storage::START`).
const START: i64 = 1_790_000_040_000;
const SINCE: i64 = START / H * H;
const UNTIL: i64 = SINCE + H;

fn address(kind: &str, i: u64) -> String {
    bs58::encode(Sha256::digest(format!("{kind}/{i}"))).into_string()
}

struct Fixture {
    _dir: tempfile::TempDir,
    thp2: PathBuf,
    sandbox: PathBuf,
    bundles: PathBuf,
}

fn skip(why: &str) -> Option<&'static Fixture> {
    assert!(
        std::env::var("FUNRUN_E2E").as_deref() != Ok("1"),
        "end-to-end prerequisites missing: {why}"
    );
    eprintln!("SKIP end-to-end: {why}");
    None
}

/// Built once per test binary: the store (20,000 operations, a bot wallet
/// trading every 25th one) and the bundles.
fn fixture() -> Option<&'static Fixture> {
    static FIXTURE: OnceLock<Option<Fixture>> = OnceLock::new();
    FIXTURE
        .get_or_init(|| {
            let bin = PathBuf::from(env!("CARGO_BIN_EXE_funrun"));
            let target = bin.parent().unwrap().to_path_buf();
            let sandbox = target.join("funrun-sandbox");
            let builder = target.join("examples/thp2_service_storage");
            for path in [&sandbox, &builder, &target.join("history2")] {
                if !path.exists() {
                    skip(&format!("{} is not built", path.display()));
                    return None;
                }
            }
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
            let sdk = root.join("funrun/sdk");
            if !sdk.join("dist/build.js").exists() {
                skip("funrun/sdk is not built (npm ci && npm run build)");
                return None;
            }
            let dir = tempfile::tempdir().unwrap();
            let store = dir.path().join("store");
            let built = Command::new(&builder)
                .args([store.to_str().unwrap(), "20000", "7", "25"])
                .output()
                .unwrap();
            assert!(
                built.status.success(),
                "store: {}",
                String::from_utf8_lossy(&built.stderr)
            );
            let bundles = dir.path().join("bundles");
            let node = Command::new("node")
                .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/e2e/build.mjs"))
                .arg(&sdk)
                .arg(&bundles)
                .output();
            match node {
                Ok(out) if out.status.success() => {}
                Ok(out) => panic!("bundles: {}", String::from_utf8_lossy(&out.stderr)),
                Err(e) => {
                    skip(&format!("node: {e}"));
                    return None;
                }
            }
            Some(Fixture {
                thp2: store.join("thp2"),
                _dir: dir,
                sandbox,
                bundles,
            })
        })
        .as_ref()
}

struct Service {
    _dir: tempfile::TempDir,
    db: Arc<Db>,
    engine: Arc<Engine>,
    upstream: Arc<FakeUpstream>,
    url: String,
    http: reqwest::Client,
    bundles: PathBuf,
}

fn options() -> Options {
    let mut options = Options::default();
    options.exec.cpu_ms = 2_000;
    options.exec.wall_ms = 30_000;
    options.kill_grace_ms = 500;
    options
}

impl Service {
    async fn start(f: &Fixture, options: Options, isolation: &[&str], strict: bool) -> Service {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open(&dir.path().join("funrun.sqlite")).unwrap());
        let upstream = FakeUpstream::new();
        let pool = Pool::new(PoolConfig {
            command: f.sandbox.clone(),
            args: isolation.iter().map(|s| s.to_string()).collect(),
            run_dir: dir.path().join("run"),
            env: vec![(
                funrun_proto::ipc::env::THP2_DIR.into(),
                f.thp2.display().to_string(),
            )],
            max_processes: 8,
            parallel: options.account.parallel_executions,
            rss_bytes: options.account.sandbox_rss_bytes,
            idle_ms: 60_000,
            hold_ms: 0,
            start_timeout_ms: funrun_proto::ipc::READY_TIMEOUT_MS,
            rss_sample_ms: 50,
            allow_weak_isolation: !strict,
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
        tokio::spawn(engine.clone().run_loop(events));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = funrun::server::router(engine.clone(), TOKEN);
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Service {
            _dir: dir,
            db,
            engine,
            upstream,
            url,
            http: reqwest::Client::new(),
            bundles: f.bundles.clone(),
        }
    }

    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let mut request = self
            .http
            .request(method.parse().unwrap(), format!("{}{path}", self.url))
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-functions-account", "alice");
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        let text = response.text().await.unwrap();
        (
            status,
            serde_json::from_str(&text).unwrap_or(Value::String(text)),
        )
    }

    async fn deploy(&self, program: &str, bundle: &str) -> (u16, Value) {
        let code = std::fs::read_to_string(self.bundles.join(format!("{bundle}.js"))).unwrap();
        self.call(
            "PUT",
            &format!("/v1/programs/{program}"),
            Some(json!({ "code": code })),
        )
        .await
    }

    async fn deploy_ok(&self, program: &str, bundle: &str) {
        let (status, body) = self.deploy(program, bundle).await;
        assert_eq!(status, 200, "{body}");
    }

    async fn start_job(&self, program: &str, function: &str, args: Value) -> String {
        let (status, body) = self
            .call(
                "POST",
                &format!("/v1/programs/{program}/invoke"),
                Some(json!({"function": function, "args": args, "requestId": uuid()})),
            )
            .await;
        assert_eq!(status, 202, "{body}");
        body["id"].as_str().unwrap().to_string()
    }

    fn job(&self, id: &str) -> Job {
        self.db.tx(|s| s.job("alice", id)).unwrap().expect("job")
    }

    async fn until(&self, what: &str, mut done: impl FnMut(&Service) -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while !done(self) {
            assert!(tokio::time::Instant::now() < deadline, "timeout: {what}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Waits for the end of a job and returns it, through the HTTP API.
    async fn settle(&self, id: &str) -> Value {
        self.until(id, |s| !s.job(id).status.is_active()).await;
        let (status, body) = self
            .call("GET", &format!("/v1/executions/{id}"), None)
            .await;
        assert_eq!(status, 200, "{body}");
        body
    }

    async fn run(&self, program: &str, function: &str, args: Value) -> Value {
        let id = self.start_job(program, function, args).await;
        self.settle(&id).await
    }

    fn kill_sandbox(&self) {
        let pid = self.engine.pool.current("alice").expect("live sandbox").pid;
        let status = Command::new("kill").args(["-9", &pid.to_string()]).status();
        assert!(status.unwrap().success());
    }

    async fn close(self) {
        self.engine.stop().await;
    }
}

fn uuid() -> String {
    format!(
        "{:x}",
        Sha256::digest(format!("{:?}", std::time::Instant::now()))
    )[..32]
        .to_string()
}

/// What `token-api` returns for the same token and window, all pages.
fn expected_token(thp2: &Path, mint: &str) -> (u64, String, String, String) {
    let mut store = Store::snapshot(thp2).unwrap();
    let (mut n, mut raw, mut first, mut last) = (0u64, 0u128, String::new(), String::new());
    let mut cursor: Option<String> = None;
    loop {
        let mut q = format!("since_ms={SINCE}&until_ms={UNTIL}&limit=1000");
        if let Some(c) = &cursor {
            q += &format!("&cursor={c}");
        }
        let page = query::token_operations(&mut store, mint, &parse_query(&q)).unwrap();
        for item in page["items"].as_array().unwrap() {
            n += 1;
            raw += item["token"]["raw"]
                .as_str()
                .unwrap()
                .parse::<u128>()
                .unwrap();
            let ord = item["order"]["ord"].as_str().unwrap().to_string();
            if first.is_empty() {
                first = ord.clone();
            }
            last = ord;
        }
        match page["nextCursor"].as_str() {
            Some(c) => cursor = Some(c.to_string()),
            None => return (n, raw.to_string(), first, last),
        }
    }
}

macro_rules! fixture_or_skip {
    () => {
        match fixture() {
            Some(f) => f,
            None => return,
        }
    };
}

const ISOLATED: &[&str] = &["--netns", "best-effort"];

#[tokio::test(flavor = "multi_thread")]
async fn sdk_examples_deploy_and_read_the_store_in_columns() {
    let f = fixture_or_skip!();
    let s = Service::start(f, options(), ISOLATED, false).await;
    for (name, bundle) in [
        ("history", "wallet-history"),
        ("grid", "backtest-grid"),
        ("watch", "volume-subscription"),
        ("e2e", "e2e"),
    ] {
        s.deploy_ok(name, bundle).await;
    }
    // Columns, hour by hour: the same trades as the paginated HTTP route.
    let mint = address("mint", 0);
    let counted = s
        .run(
            "e2e",
            "count",
            json!({"mint": mint, "sinceMs": SINCE, "untilMs": UNTIL}),
        )
        .await;
    assert_eq!(counted["status"], "succeeded", "{counted}");
    let (n, raw, first, last) = expected_token(&f.thp2, &mint);
    let r = &counted["result"];
    assert!(n > 1000, "the store holds {n} trades of mint 0");
    assert_eq!(r["trades"], n);
    assert_eq!(r["tokenRaw"], raw);
    assert_eq!(
        (r["first"].as_str().unwrap(), r["last"].as_str().unwrap()),
        (first.as_str(), last.as_str())
    );
    assert_eq!(r["complete"], true);
    assert_eq!(r["sources"], json!(["sealed"]));
    assert!(counted["usage"]["readBytes"].as_u64().unwrap() > 0);
    // ctx.compute in the real sandbox: its share of the day is reserved at
    // the call (none while a busy execution that never computes runs), and
    // given back when it ends.
    let busy = s.start_job("e2e", "busy", json!({"ms": 2_000})).await;
    s.until("busy running", |s| {
        s.job(&busy).status == JobStatus::Running
    })
    .await;
    assert_eq!(s.engine.compute_held("alice"), 0);
    let computed = s
        .run(
            "e2e",
            "computeCount",
            json!({"mint": mint, "sinceMs": SINCE, "untilMs": UNTIL}),
        )
        .await;
    assert_eq!(computed["status"], "succeeded", "{computed}");
    assert_eq!(computed["result"]["n"], n, "{computed}");
    s.settle(&busy).await;
    s.until("compute share released", |s| {
        s.engine.compute_held("alice") == 0
    })
    .await;
    // The wallet example on the bot wallet (every 25th operation).
    let summary = s
        .run(
            "history",
            "summarize",
            json!({"wallet": address("bot", 0), "days": 1, "untilMs": UNTIL}),
        )
        .await;
    assert_eq!(summary["status"], "succeeded", "{summary}");
    let text = summary["result"].to_string();
    assert!(text.contains("\"trades\":800"), "{text}");
    // The grid example: 9 cells in parallel, `jobs.start` + `jobs.wait`.
    let grid = s
        .run(
            "grid",
            "grid",
            json!({"mint": mint, "sinceMs": SINCE, "untilMs": UNTIL}),
        )
        .await;
    assert_eq!(grid["status"], "succeeded", "{grid}");
    let cells = grid["result"].as_array().unwrap();
    assert_eq!(cells.len(), 9, "{grid}");
    s.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_volume_subscription_receives_a_live_trade_and_reads_columns() {
    let f = fixture_or_skip!();
    let s = Service::start(f, options(), ISOLATED, false).await;
    s.deploy_ok("watch", "volume-subscription").await;
    // An operation of the store as token-api publishes it, crossing 100 SOL.
    let mint = address("mint", 0);
    let mut store = Store::snapshot(&f.thp2).unwrap();
    let page = query::token_operations(
        &mut store,
        &mint,
        &parse_query(&format!("since_ms={SINCE}&until_ms={UNTIL}&limit=5")),
    )
    .unwrap();
    let mut event = page["items"][4].clone();
    let quote: u128 = event["quote"]["raw"].as_str().unwrap().parse().unwrap();
    let ord = event["order"]["ord"].as_str().unwrap().to_string();
    let time_ms = event["time"]["ms"].as_i64().unwrap();
    event["publishSeq"] = json!(1);
    event["cumulativeQuoteRawAfter"] = json!((100_000_000_000u128 + quote / 2).to_string());
    event["signalEligible"] = json!(true);
    event["sinceCreationComplete"] = json!(true);
    s.upstream.state().market = vec![event];
    s.engine.wake.notify_one();
    let mut delivered: Option<Job> = None;
    s.until("delivery", |s| {
        let jobs = s.db.tx(|st| st.jobs(Some("alice"), None, 100)).unwrap();
        delivered = jobs
            .into_iter()
            .find(|j| j.subscription.as_deref() == Some("crossings") && !j.status.is_active());
        delivered.is_some()
    })
    .await;
    let job = delivered.unwrap();
    assert_eq!(job.status, JobStatus::Succeeded, "{:?}", job.error);
    assert_eq!(job.result, Some(json!({"handled": 1})));
    let (_, stream) = s.call("GET", "/v1/events?after_seq=0", None).await;
    let emitted: Vec<&Value> = stream["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["kind"] == "emitted")
        .collect();
    assert_eq!(emitted.len(), 1, "{stream}");
    let data = &emitted[0]["data"];
    assert_eq!(data["mint"], mint);
    assert_eq!(data["atMs"], time_ms);
    assert!(data["lastHourBuys"].as_u64().unwrap() > 0, "{data}");
    // The operation reached guest code with the columns' trade id.
    assert!(ord.split(':').count() == 3 && ord.starts_with(&(time_ms / H).to_string()));
    s.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn continuations_children_after_a_parent_restart_and_crashes() {
    let f = fixture_or_skip!();
    let s = Service::start(f, options(), ISOLATED, false).await;
    s.deploy_ok("e2e", "e2e").await;

    // `continue`: a chain of 4 executions in one workflow.
    let id = s
        .start_job("e2e", "cont", json!({"n": 0, "until": 3}))
        .await;
    s.until("chain", |s| {
        let mut job = s.job(&id);
        while job.status == JobStatus::Continued {
            job = s.job(job.next_execution_id.as_deref().unwrap());
        }
        !job.status.is_active()
    })
    .await;
    let mut chain = vec![s.job(&id)];
    while let Some(next) = chain.last().unwrap().next_execution_id.clone() {
        chain.push(s.job(&next));
    }
    assert_eq!(chain.len(), 4);
    assert_eq!(chain[3].result, Some(json!({"n": 3, "workflow": id})));

    // Children: the parent is killed after they finished, then retried.
    let parent = s.start_job("e2e", "parent", json!({"k": 3})).await;
    let children: Vec<String> = (0..3)
        .map(|n| derived_id(&parent, &format!("child:{n}")))
        .collect();
    s.until("children done", |s| {
        children.iter().all(|c| {
            s.db.tx(|st| st.job("alice", c))
                .unwrap()
                .is_some_and(|j| j.status == JobStatus::Succeeded)
        })
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(s.job(&parent).status, JobStatus::Running);
    s.kill_sandbox();
    let done = s.settle(&parent).await;
    assert_eq!(done["status"], "succeeded", "{done}");
    assert_eq!(done["attempt"], 2);
    assert_eq!(done["result"]["ids"], json!(children));
    assert_eq!(
        done["result"]["statuses"],
        json!(["succeeded", "succeeded", "succeeded"])
    );
    let all = s.db.tx(|st| st.jobs(Some("alice"), None, 1000)).unwrap();
    assert_eq!(
        all.iter().filter(|j| j.function == "child").count(),
        3,
        "no duplicate child"
    );
    for n in 0..3 {
        let runs =
            s.db.tx(|st| st.state_get("alice", "e2e", &format!("runs{n}")))
                .unwrap();
        assert_eq!(runs, Some(json!(1)), "child {n} ran once");
    }

    // A crash in the middle of a run: infrastructure, retried, succeeds.
    let busy = s.start_job("e2e", "busy", json!({"ms": 1500})).await;
    s.until("busy running", |s| {
        s.job(&busy).status == JobStatus::Running
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    s.kill_sandbox();
    let done = s.settle(&busy).await;
    assert_eq!(done["status"], "succeeded", "{done}");
    assert_eq!(done["attempt"], 2);
    s.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn limits_and_cancellation() {
    let f = fixture_or_skip!();
    let s = Service::start(f, options(), ISOLATED, false).await;
    s.deploy_ok("e2e", "e2e").await;
    for (function, code) in [
        ("spin", "cpu_limit"),
        ("hog", "memory_limit"),
        ("big", "output_limit"),
    ] {
        let done = s.run("e2e", function, json!(null)).await;
        assert_eq!(done["status"], "failed", "{done}");
        assert_eq!(
            (
                done["error"]["kind"].as_str(),
                done["error"]["code"].as_str()
            ),
            (Some("limit"), Some(code)),
            "{function}: {done}"
        );
        assert_eq!(done["attempt"], 1, "limits are not retried");
    }
    // Cancelled while busy in JavaScript: the isolate is stopped.
    let busy = s.start_job("e2e", "busy", json!({"ms": 25_000})).await;
    s.until("busy running", |s| {
        s.job(&busy).status == JobStatus::Running
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = std::time::Instant::now();
    let (status, body) = s
        .call("POST", &format!("/v1/executions/{busy}/cancel"), None)
        .await;
    assert!(status < 300, "{body}");
    let done = s.settle(&busy).await;
    assert_eq!(done["status"], "cancelled", "{done}");
    s.until("attempt stopped", |s| !s.engine.running().contains(&busy))
        .await;
    assert!(started.elapsed() < Duration::from_secs(5));
    // The sandbox survived all of it.
    let echo = s.run("e2e", "echo", json!({"still": "alive"})).await;
    assert_eq!(echo["result"], json!({"still": "alive"}));
    s.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn user_storage_keeps_values_between_executions() {
    let f = fixture_or_skip!();
    let storage = tempfile::tempdir().unwrap();
    let mut options = options();
    options.storage.dir = Some(storage.path().to_path_buf());
    options.storage.min_free_bytes = 0;
    let s = Service::start(f, options, ISOLATED, false).await;
    s.deploy_ok("e2e", "e2e").await;
    let put = s.run("e2e", "storagePut", json!({"mb": 9})).await;
    assert_eq!(put["status"], "succeeded", "{put}");
    let size = 9 * 1024 * 1024;
    assert_eq!(
        put["result"],
        json!({"size": size, "ttl": 24 * 3_600_000, "type": "application/x-pattern"})
    );
    assert!(put["usage"]["storageWriteBytes"].as_u64().unwrap() > size);
    let get = s.run("e2e", "storageGet", json!(null)).await;
    assert_eq!(get["status"], "succeeded", "{get}");
    assert_eq!(
        get["result"],
        json!({
            "size": size, "ok": true, "metadata": {"mb": "9"}, "summary": {"mb": 9, "size": size},
            // Charged: the bytes, key "cache/big" and metadata "mb"/"9".
            "keys": ["cache/big"], "usage": size + 9 + 3, "missing": null,
        })
    );
    // The same object over HTTP, as the gateway asks for it.
    let r = s
        .http
        .get(format!("{}/v1/storage/short/cache/big", s.url))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("x-functions-account", "alice")
        .header("range", "bytes=0-3")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 206);
    assert_eq!(r.headers()["x-meta-mb"], "9");
    assert_eq!(r.bytes().await.unwrap().as_ref(), &[0, 31, 62, 93]);
    // The value and the JSON summary.
    assert!(get["usage"]["storageReadBytes"].as_u64().unwrap() > size);
    s.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn v1_bundles_and_weak_sandboxes_are_refused() {
    let f = fixture_or_skip!();
    let s = Service::start(f, options(), ISOLATED, false).await;
    // What the 0.1 SDK built: the same IIFE, without the 0.2 mark.
    let v1 = "var __app = (() => { const functions = { main: async (ctx) => ctx.data.pages({}) }; return { default: { functions } }; })();";
    let (status, body) = s
        .call("PUT", "/v1/programs/old", Some(json!({"code": v1})))
        .await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["error"]["code"], "sdk_version_unsupported");
    assert_eq!(body["error"]["kind"], "program");
    s.close().await;

    // A sandbox started without isolation is refused by a strict pool.
    let s = Service::start(f, options(), &["--no-isolation"], true).await;
    let (status, body) = s.deploy("e2e", "e2e").await;
    assert_eq!(status, 503, "{body}");
    assert_eq!(body["error"]["code"], "sandbox_isolation");
    s.close().await;
}
