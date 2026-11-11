//! The walletBacktest benchmark through the real service: the orchestrator
//! (engine, scheduler loop, HTTP API on a socket) starts the real
//! `funrun-sandbox` with OS isolation, the program is deployed and launched
//! over HTTP, and each run is timed from `POST …/invoke` to the result read
//! back with `GET /v1/executions/{id}`.
//!
//! ```text
//! bench_service <fixture.json> <bundle.js> <wallet> <sinceMs> <untilMs> [runs]
//! ```
//! Driven by `funrun/bench/service.mjs` (which builds the bundle with the SDK
//! and the fixture from the captured pages). History comes from the fixture
//! (`--history-fixture`): the captured data is not a THP2 store.
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use funrun::engine::Engine;
use funrun::events::Events;
use funrun::model::Options;
use funrun::sandbox::{Pool, PoolConfig};
use funrun::store::Db;
use funrun::testing::FakeUpstream;
use serde_json::{Value, json};

const TOKEN: &str = "bench-token-bench-token-bench-token-bench";

struct Client {
    url: String,
    http: reqwest::Client,
}

impl Client {
    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let mut request = self
            .http
            .request(method.parse().unwrap(), format!("{}{path}", self.url))
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-functions-account", "bench");
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    /// Launch over HTTP, poll every 2 ms, return (wall ms, execution).
    async fn run(&self, args: &Value, n: usize) -> (f64, Value) {
        let started = Instant::now();
        let (status, body) = self
            .call(
                "POST",
                "/v1/programs/bench/invoke",
                Some(json!({"function": "walletBacktest", "args": args, "requestId": format!("run-{n}")})),
            )
            .await;
        assert_eq!(status, 202, "{body}");
        let id = body["id"].as_str().unwrap().to_string();
        loop {
            let (_, execution) = self
                .call("GET", &format!("/v1/executions/{id}"), None)
                .await;
            match execution["status"].as_str() {
                Some("queued" | "running") => tokio::time::sleep(Duration::from_millis(2)).await,
                _ => return (started.elapsed().as_secs_f64() * 1e3, execution),
            }
        }
    }
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let (fixture, bundle, wallet) = (&a[0], &a[1], &a[2]);
    let (since, until): (i64, i64) = (a[3].parse().unwrap(), a[4].parse().unwrap());
    let runs: usize = a.get(5).and_then(|r| r.parse().ok()).unwrap_or(5);
    let sandbox = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("funrun-sandbox");
    let dir = tempfile::tempdir().unwrap();
    let thp2 = dir.path().join("thp2");
    std::fs::create_dir_all(&thp2).unwrap();
    let db = Arc::new(Db::open(&dir.path().join("funrun.sqlite")).unwrap());
    let options = Options::default();
    let upstream = FakeUpstream::new();
    let pool = Pool::new(PoolConfig {
        command: sandbox,
        args: vec![
            "--netns".into(),
            "best-effort".into(),
            "--history-fixture".into(),
            fixture.clone(),
        ],
        run_dir: dir.path().join("run"),
        env: vec![(
            funrun_proto::ipc::env::THP2_DIR.into(),
            thp2.display().to_string(),
        )],
        max_processes: 4,
        parallel: options.account.parallel_executions,
        rss_bytes: options.account.sandbox_rss_bytes,
        idle_ms: 600_000,
        hold_ms: 0,
        start_timeout_ms: funrun_proto::ipc::READY_TIMEOUT_MS,
        rss_sample_ms: 50,
        allow_weak_isolation: true,
        accounts: None,
    });
    let engine = Engine::new(db.clone(), options, upstream.clone(), pool).unwrap();
    let deploying = engine.clone();
    let events = Arc::new(Events::new(
        db,
        engine.options.clone(),
        upstream,
        Arc::new(move |a: &str, p: &str| deploying.is_deploying(a, p)),
        engine.wake.clone(),
    ));
    tokio::spawn(engine.clone().run_loop(events));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = funrun::server::router(engine.clone(), TOKEN);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = Client {
        url,
        http: reqwest::Client::new(),
    };

    let code = std::fs::read_to_string(PathBuf::from(bundle)).unwrap();
    let t = Instant::now();
    let (status, body) = client
        .call("PUT", "/v1/programs/bench", Some(json!({"code": code})))
        .await;
    assert_eq!(status, 200, "{body}");
    let deploy_ms = t.elapsed().as_secs_f64() * 1e3;
    let args = json!({"wallet": wallet, "sinceMs": since, "untilMs": until});

    let mut walls = Vec::new();
    let mut cpus = Vec::new();
    let mut inside = Vec::new();
    let mut result = Value::Null;
    for n in 0..=runs {
        let (wall, execution) = client.run(&args, n).await;
        assert_eq!(execution["status"], "succeeded", "{execution}");
        if n == 0 {
            // First run: compiles the bundle in a worker; reported apart.
            result = execution["result"]["result"].clone();
            eprintln!("first run: {wall:.1} ms");
            continue;
        }
        assert_eq!(
            execution["result"]["result"], result,
            "same result every run"
        );
        walls.push(wall);
        cpus.push(execution["usage"]["cpuMs"].as_f64().unwrap_or(f64::NAN));
        inside.push(
            execution["result"]["timings"]["totalMs"]
                .as_f64()
                .unwrap_or(f64::NAN),
        );
    }
    // 8 at once: one per worker of the account process.
    let t = Instant::now();
    let parallel = futures_join(&client, &args, runs + 1).await;
    let parallel_ms = t.elapsed().as_secs_f64() * 1e3;
    let pid = engine.pool.current("bench").map(|s| s.pid).unwrap_or(0);
    let rss_mb = funrun::sandbox::rss_bytes(pid) as f64 / 1e6;
    println!(
        "{}",
        json!({
            "deployMs": deploy_ms.round(),
            "runs": runs,
            "httpMedianMs": median(walls.clone()).round(),
            "httpMinMs": walls.iter().cloned().fold(f64::INFINITY, f64::min).round(),
            "programMedianMs": median(inside),
            "cpuMedianMs": median(cpus).round(),
            "eightAtOnceMs": parallel_ms.round(),
            "eightAtOnceSlowestHttpMs": parallel.round(),
            "sandboxRssMb": rss_mb.round(),
            "result": result,
        })
    );
    engine.stop().await;
}

/// Launches 8 runs at once; returns the slowest one's HTTP wall time.
async fn futures_join(client: &Client, args: &Value, first: usize) -> f64 {
    let client = Arc::new(Client {
        url: client.url.clone(),
        http: client.http.clone(),
    });
    let mut set = tokio::task::JoinSet::new();
    for n in 0..8 {
        let (client, args) = (client.clone(), args.clone());
        set.spawn(async move { client.run(&args, first + n).await });
    }
    let mut slowest: f64 = 0.0;
    while let Some(done) = set.join_next().await {
        let (wall, execution) = done.unwrap();
        assert_eq!(execution["status"], "succeeded", "{execution}");
        slowest = slowest.max(wall);
    }
    slowest
}
