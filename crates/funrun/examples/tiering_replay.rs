//! Replays a plan of executions through the real service (orchestrator,
//! scheduler, HTTP API, the real `funrun-sandbox` with its worker isolates
//! kept and recycled as in production) and records each execution's CPU
//! (`usage.cpuMs`, thread CPU of the worker) and the sandbox's RSS. Used to
//! compare V8 tiering settings, which reach the sandbox through
//! ``FUNRUN_ADAPTIVE_SAFE` in `env`.
//!
//! ```text
//! tiering_replay <plan.json> <out.jsonl>
//! ```
//! Plan (no bundle or argument is part of this file: they come from the plan):
//! ```json
//! {"account": "a", "store": "/path/thp2", "env": {"K": "V"},
//!  "programs": {"name": "/path/bundle.js"},
//!  "phases": [{"name": "p", "seed": [{"area": "short", "key": "k", "json": {}}],
//!              "lanes": [{"program": "name", "repeat": 3,
//!                         "calls": [{"label": "l", "function": "f", "args": {}}]}]}]}
//! ```
//! Lanes of a phase run at once, each one call after the other; phases run in
//! order. Each line of `out.jsonl` is one execution (children included, with
//! the label of their parent's call); the last line is the RSS summary.
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use funrun::engine::Engine;
use funrun::events::Events;
use funrun::model::Options;
use funrun::sandbox::{Pool, PoolConfig};
use funrun::store::Db;
use funrun::testing::FakeUpstream;
use serde_json::{Value, json};

/// Root execution id -> (phase, label, call number).
type Labels = HashMap<String, (String, String, u64)>;

const TOKEN: &str = "replay-token-replay-token-replay-token-re";

struct Client {
    url: String,
    account: String,
    http: reqwest::Client,
}

impl Client {
    async fn send(
        &self,
        method: &str,
        path: &str,
        body: Option<Vec<u8>>,
        content_type: &str,
    ) -> (u16, Value) {
        let mut request = self
            .http
            .request(method.parse().unwrap(), format!("{}{path}", self.url))
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-functions-account", &self.account);
        if let Some(body) = body {
            request = request.header("content-type", content_type).body(body);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        let text = response.text().await.unwrap_or_default();
        (
            status,
            serde_json::from_str(&text).unwrap_or(Value::String(text)),
        )
    }

    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let body = body.map(|b| serde_json::to_vec(&b).unwrap());
        self.send(method, path, body, "application/json").await
    }

    /// Invokes and waits for the end; returns the execution id.
    async fn run(&self, program: &str, function: &str, args: &Value, n: u64) -> String {
        let (status, body) = self
            .call(
                "POST",
                &format!("/v1/programs/{program}/invoke"),
                Some(json!({"function": function, "args": args, "requestId": format!("r-{n}")})),
            )
            .await;
        assert_eq!(status, 202, "{body}");
        let id = body["id"].as_str().unwrap().to_string();
        loop {
            let (_, execution) = self
                .call("GET", &format!("/v1/executions/{id}"), None)
                .await;
            match execution["status"].as_str() {
                Some("queued" | "running") => tokio::time::sleep(Duration::from_millis(5)).await,
                _ => return id,
            }
        }
    }
}

fn status_kib(pid: u32, field: &str) -> u64 {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .unwrap_or_default()
        .lines()
        .find_map(|l| l.strip_prefix(field))
        .and_then(|v| v.split_whitespace().next()?.parse().ok())
        .unwrap_or(0)
}

/// A few result fields that say what an execution did (no customer data).
fn shape(result: &Value) -> Value {
    let Some(o) = result.as_object() else {
        return Value::Null;
    };
    let keys: Vec<&String> = o
        .keys()
        .filter(|k| k.ends_with("_units") || *k == "units" || *k == "errors" || *k == "rows")
        .collect();
    let mut out = serde_json::Map::new();
    for k in keys {
        out.insert(k.clone(), o[k].clone());
    }
    Value::Object(out)
}

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let plan: Value = serde_json::from_str(&std::fs::read_to_string(&a[0]).unwrap()).unwrap();
    let out_path = PathBuf::from(&a[1]);
    let account = plan["account"].as_str().unwrap_or("replay").to_string();
    let sandbox = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("funrun-sandbox");
    // Short paths for the sockets (SUN_LEN).
    let dir = tempfile::Builder::new()
        .prefix("ptr-")
        .tempdir_in(plan["tmp"].as_str().unwrap_or("/tmp"))
        .unwrap();
    let db = Arc::new(Db::open(&dir.path().join("funrun.sqlite")).unwrap());
    let mut options = Options::default();
    options.storage.dir = Some(dir.path().join("storage"));
    // The dev disk is smaller than production's cap.
    options.storage.disk_cap_bytes = 2 << 30;
    options.storage.durable_reserve_bytes = 256 << 20;
    options.storage.min_free_bytes = 512 << 20;
    std::fs::create_dir_all(dir.path().join("storage")).unwrap();
    let upstream = FakeUpstream::new();
    let mut env = vec![(
        funrun_proto::ipc::env::THP2_DIR.to_string(),
        plan["store"].as_str().unwrap().to_string(),
    )];
    if let Some(extra) = plan["env"].as_object() {
        for (k, v) in extra {
            env.push((k.clone(), v.as_str().unwrap().to_string()));
        }
    }
    let pool = Pool::new(PoolConfig {
        command: sandbox,
        args: vec!["--netns".into(), "best-effort".into(), "--no-live".into()],
        run_dir: dir.path().join("run"),
        env,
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
        db.clone(),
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
    let client = Arc::new(Client {
        url,
        account: account.clone(),
        http: reqwest::Client::new(),
    });

    for (name, bundle) in plan["programs"].as_object().unwrap() {
        let code = std::fs::read_to_string(bundle.as_str().unwrap()).unwrap();
        let (status, body) = client
            .call(
                "PUT",
                &format!("/v1/programs/{name}"),
                Some(json!({"code": code})),
            )
            .await;
        assert_eq!(status, 200, "deploy {name}: {body}");
        // Subscriptions off: only the plan's executions run.
        let (status, body) = client
            .call(
                "POST",
                &format!("/v1/programs/{name}/pause"),
                Some(json!({"paused": true})),
            )
            .await;
        assert_eq!(status, 200, "pause {name}: {body}");
    }

    // RSS of the account's sandbox, sampled.
    let stop = Arc::new(AtomicBool::new(false));
    let peak_rss = Arc::new(AtomicU64::new(0));
    let sampler = {
        let (engine, account, stop, peak) = (
            engine.clone(),
            account.clone(),
            stop.clone(),
            peak_rss.clone(),
        );
        tokio::spawn(async move {
            let mut hwm = 0u64;
            let mut pids = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                if let Some(s) = engine.pool.current(&account) {
                    peak.fetch_max(status_kib(s.pid, "VmRSS:"), Ordering::Relaxed);
                    hwm = hwm.max(status_kib(s.pid, "VmHWM:"));
                    if !pids.contains(&s.pid) {
                        pids.push(s.pid);
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            (hwm, pids.len())
        })
    };

    let labels: Arc<std::sync::Mutex<Labels>> = Arc::default();
    let counter = Arc::new(AtomicU64::new(0));
    let started = Instant::now();
    for phase in plan["phases"].as_array().unwrap() {
        let phase_name = phase["name"].as_str().unwrap_or("").to_string();
        for s in phase["seed"].as_array().into_iter().flatten() {
            let path = format!(
                "/v1/storage/{}/{}",
                s["area"].as_str().unwrap(),
                s["key"].as_str().unwrap()
            );
            let (status, body) = client
                .send(
                    "PUT",
                    &path,
                    Some(serde_json::to_vec(&s["json"]).unwrap()),
                    "application/json",
                )
                .await;
            assert!(status < 300, "seed {path}: {status} {body}");
        }
        let mut tasks = Vec::new();
        for lane in phase["lanes"].as_array().unwrap() {
            let (client, labels, counter, lane, phase_name) = (
                client.clone(),
                labels.clone(),
                counter.clone(),
                lane.clone(),
                phase_name.clone(),
            );
            tasks.push(tokio::spawn(async move {
                let program = lane["program"].as_str().unwrap();
                let repeat = lane["repeat"].as_u64().unwrap_or(1);
                for _ in 0..repeat {
                    for call in lane["calls"].as_array().unwrap() {
                        let n = counter.fetch_add(1, Ordering::Relaxed);
                        let id = client
                            .run(
                                program,
                                call["function"].as_str().unwrap(),
                                &call["args"],
                                n,
                            )
                            .await;
                        labels.lock().unwrap().insert(
                            id,
                            (
                                phase_name.clone(),
                                call["label"].as_str().unwrap_or("").to_string(),
                                n,
                            ),
                        );
                    }
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        eprintln!(
            "phase {phase_name} done at {:.1} s",
            started.elapsed().as_secs_f64()
        );
    }
    // Children still running end before the summary.
    for _ in 0..600 {
        let busy = db
            .read(|s| s.jobs(Some(&account), None, 1_000_000))
            .unwrap()
            .iter()
            .any(|j| {
                matches!(
                    serde_json::to_value(j.status).unwrap().as_str(),
                    Some("queued" | "running")
                )
            });
        if !busy {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.store(true, Ordering::Relaxed);
    let (hwm, processes) = sampler.await.unwrap();

    let jobs = db
        .read(|s| s.jobs(Some(&account), None, 1_000_000))
        .unwrap();
    let labels = labels.lock().unwrap().clone();
    let by_id: HashMap<&str, &funrun::model::Job> =
        jobs.iter().map(|j| (j.id.as_str(), j)).collect();
    let mut lines = String::new();
    for j in &jobs {
        let v = serde_json::to_value(j).unwrap();
        // A child takes the label of its root call.
        let mut root = j;
        while let Some(parent) = root.parent.as_deref().and_then(|p| by_id.get(p)) {
            root = parent;
        }
        let (phase, label, n) = labels
            .get(&root.id)
            .cloned()
            .unwrap_or_else(|| ("?".into(), "unplanned".into(), u64::MAX));
        lines.push_str(
            &json!({
                "phase": phase,
                "label": label,
                "n": n,
                "child": j.parent.is_some(),
                "program": j.program,
                "function": j.function,
                "status": j.status,
                "cpuMs": v["usage"]["cpuMs"],
                "wallMs": v["usage"]["wallMs"],
                "readBytes": v["usage"]["readBytes"],
                "peakMemoryBytes": v["usage"]["peakMemoryBytes"],
                "error": v["error"]["code"],
                "shape": shape(&v["result"]),
            })
            .to_string(),
        );
        lines.push('\n');
    }
    lines.push_str(
        &json!({
            "summary": true,
            "sandboxPeakRssKiB": peak_rss.load(Ordering::Relaxed),
            "sandboxVmHwmKiB": hwm,
            "sandboxProcesses": processes,
            "jobs": jobs.len(),
            "wallS": started.elapsed().as_secs_f64(),
        })
        .to_string(),
    );
    lines.push('\n');
    std::fs::write(out_path, lines).unwrap();
    engine.stop().await;
}
