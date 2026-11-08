//! `funrun`: the orchestrator service. Configuration comes from the
//! environment (see `docs/FUNRUN_V2.md`, section Deployment).
use std::path::PathBuf;
use std::sync::Arc;

use funrun::engine::Engine;
use funrun::error::log_event;
use funrun::events::Events;
use funrun::model::Options;
use funrun::sandbox::{Pool, PoolConfig};
use funrun::store::Db;
use funrun::upstream::{HttpUpstream, Upstream, UpstreamConfig};

fn var(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

fn secret(name: &str, minimum: usize) -> String {
    let value = std::env::var(name).unwrap_or_default();
    if value.len() < minimum {
        log_event(
            "fatal",
            &[(
                "message",
                &format!("{name} must contain at least {minimum} bytes"),
            )],
        );
        std::process::exit(1);
    }
    value
}

fn number<T: std::str::FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(text) => text.parse().unwrap_or_else(|_| {
            log_event("fatal", &[("message", &format!("{name} must be a number"))]);
            std::process::exit(1);
        }),
        Err(_) => default,
    }
}

#[tokio::main]
async fn main() {
    let token = secret("FUNCTIONS_TOKEN", 32);
    let upstream: Arc<dyn Upstream> = Arc::new(HttpUpstream::new(UpstreamConfig {
        rust_url: var("RUST_API_URL", "http://127.0.0.1:8787"),
        rust_token: secret("INTERNAL_TOKEN", 16),
        gateway_url: var("GATEWAY_URL", "http://127.0.0.1:4000"),
        service_token: token.clone(),
    }));
    let database = PathBuf::from(var("FUNRUN_DB", "./funrun.sqlite"));
    if let Some(parent) = database.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let db = match Db::open(&database) {
        Ok(db) => Arc::new(db),
        Err(error) => {
            log_event("fatal", &[("message", &error.to_string())]);
            std::process::exit(1);
        }
    };
    let options = Options {
        max_running: number("FUNRUN_MAX_RUNNING", 32),
        ..Options::default()
    };
    let mut sandbox_env = vec![(
        "FUNRUN_THP2_DIR".to_string(),
        var("FUNRUN_THP2_DIR", "/data/thp2"),
    )];
    for key in ["RUST_BACKTRACE", "FUNRUN_SANDBOX_LOG"] {
        if let Ok(value) = std::env::var(key) {
            sandbox_env.push((key.to_string(), value));
        }
    }
    let pool = Pool::new(PoolConfig {
        command: PathBuf::from(var("FUNRUN_SANDBOX_BIN", "/usr/local/bin/funrun-sandbox")),
        args: Vec::new(),
        run_dir: PathBuf::from(var("FUNRUN_RUN_DIR", "/tmp/funrun")),
        env: sandbox_env,
        max_processes: number("FUNRUN_MAX_SANDBOXES", 16),
        parallel: options.account.parallel_executions,
        rss_bytes: options.account.sandbox_rss_bytes,
        idle_ms: number("FUNRUN_SANDBOX_IDLE_MS", 300_000),
        start_timeout_ms: funrun_proto::ipc::READY_TIMEOUT_MS,
        rss_sample_ms: 50,
        allow_weak_isolation: var("FUNRUN_ALLOW_WEAK_ISOLATION", "") == "1",
        accounts: None,
    });
    let engine = match Engine::new(db.clone(), options, upstream.clone(), pool) {
        Ok(engine) => engine,
        Err(error) => {
            log_event("fatal", &[("message", &error.to_string())]);
            std::process::exit(1);
        }
    };
    let deploying = engine.clone();
    let events = Arc::new(Events::new(
        db,
        engine.options.clone(),
        upstream,
        Arc::new(move |account: &str, program: &str| deploying.is_deploying(account, program)),
        engine.wake.clone(),
    ));
    let address = format!(
        "{}:{}",
        var("HOST", "127.0.0.1"),
        number::<u16>("PORT", 8790)
    );
    let listener = match tokio::net::TcpListener::bind(&address).await {
        Ok(listener) => listener,
        Err(error) => {
            log_event("fatal", &[("message", &format!("{address}: {error}"))]);
            std::process::exit(1);
        }
    };
    log_event("listening", &[("address", &address)]);
    let scheduler = tokio::spawn(engine.clone().run_loop(events));
    let app = funrun::server::router(engine.clone(), &token);
    let shutdown = async {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    };
    if let Err(error) = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await
    {
        log_event("fatal", &[("message", &error.to_string())]);
    }
    // Running attempts are aborted and recorded (and retried after restart).
    engine.stop().await;
    scheduler.abort();
    log_event("stopped", &[]);
}
