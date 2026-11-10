//! Harness of the integration tests: a real engine, SQLite store and sandbox
//! pool running `funrun-fake-sandbox` processes, with an in-memory upstream.
#![allow(dead_code)]
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use funrun::engine::{Engine, Launch};
use funrun::error::Result;
use funrun::events::Events;
use funrun::model::{Job, Options};
use funrun::sandbox::{Pool, PoolConfig};
use funrun::store::Db;
use funrun::testing::FakeUpstream;
use serde_json::{Value, json};

pub struct Harness {
    pub dir: tempfile::TempDir,
    pub db: Arc<Db>,
    pub engine: Arc<Engine>,
    pub upstream: Arc<FakeUpstream>,
    pub events: Arc<Events>,
}

pub fn test_options() -> Options {
    let mut options = Options::default();
    options.exec.cpu_ms = 1000;
    options.exec.wall_ms = 5000;
    options.kill_grace_ms = 300;
    // Revocations in the tests take effect at once (the cache has its own tests).
    options.verdict_ttl_ms = 0;
    options.verdict_error_ttl_ms = 0;
    options
}

pub fn pool_config(dir: &std::path::Path) -> PoolConfig {
    PoolConfig {
        command: PathBuf::from(env!("CARGO_BIN_EXE_funrun-fake-sandbox")),
        args: Vec::new(),
        run_dir: dir.join("run"),
        env: Vec::new(),
        max_processes: 8,
        parallel: 8,
        rss_bytes: 1 << 30,
        idle_ms: 60_000,
        hold_ms: 0,
        start_timeout_ms: 5_000,
        rss_sample_ms: 50,
        allow_weak_isolation: false,
        accounts: None,
    }
}

impl Harness {
    pub fn new() -> Harness {
        Harness::with(|_| {})
    }

    pub fn with(change: impl FnOnce(&mut Options)) -> Harness {
        Harness::with_pool(change, |_| {})
    }

    /// [`Harness::with`], with the sandbox pool changed too.
    pub fn with_pool(
        change: impl FnOnce(&mut Options),
        pool: impl FnOnce(&mut PoolConfig),
    ) -> Harness {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open(&dir.path().join("funrun.sqlite")).unwrap());
        let mut options = test_options();
        change(&mut options);
        let upstream = FakeUpstream::new();
        Harness::assemble(dir, db, options, upstream, pool)
    }

    fn assemble(
        dir: tempfile::TempDir,
        db: Arc<Db>,
        options: Options,
        upstream: Arc<FakeUpstream>,
        change_pool: impl FnOnce(&mut PoolConfig),
    ) -> Harness {
        let mut config = pool_config(dir.path());
        config.parallel = options.account.parallel_executions;
        change_pool(&mut config);
        let pool = Pool::new(config);
        let engine = Engine::new(db.clone(), options, upstream.clone(), pool).unwrap();
        let deploying = engine.clone();
        let events = Arc::new(Events::new(
            db.clone(),
            engine.options.clone(),
            upstream.clone(),
            Arc::new(move |a: &str, p: &str| deploying.is_deploying(a, p)),
            engine.wake.clone(),
        ));
        Harness {
            dir,
            db,
            engine,
            upstream,
            events,
        }
    }

    /// A second engine on the same database (a restarted service).
    pub fn restart(&self) -> Result<Arc<Engine>> {
        let pool = Pool::new(pool_config(self.dir.path()));
        Engine::new(
            self.db.clone(),
            (*self.engine.options).clone(),
            self.upstream.clone(),
            pool,
        )
    }

    pub async fn deploy(&self, account: &str, program: &str, code: &str) -> Result<Value> {
        self.engine.deploy(account, program, code, false).await
    }

    pub async fn deploy_ok(&self, account: &str, program: &str, code: &str) -> Value {
        self.deploy(account, program, code).await.expect("deploy")
    }

    pub fn launch(
        &self,
        account: &str,
        program: &str,
        function: &str,
        args: Value,
        token: &str,
    ) -> Job {
        self.engine
            .launch(
                account,
                program,
                Launch {
                    function: function.into(),
                    args,
                    on_complete: None,
                },
                token,
            )
            .expect("launch")
    }

    pub fn job(&self, account: &str, id: &str) -> Option<Job> {
        self.db.tx(|s| s.job(account, id)).unwrap()
    }

    /// v1 `settle`: scheduling rounds, each followed by a drain, until the job ends.
    pub async fn settle(&self, account: &str, id: &str) -> Job {
        settle_on(&self.engine, &self.db, account, id).await
    }

    /// Rounds without draining (for executions that wait on other jobs).
    pub async fn settle_live(&self, account: &str, id: &str) -> Job {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let job = self.job(account, id).expect("job exists");
            if !job.status.is_active() {
                return job;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "execution {id} did not settle"
            );
            self.engine.tick().await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Waits until the job is running (its attempt was claimed).
    pub async fn until_running(&self, account: &str, id: &str) {
        for _ in 0..500 {
            if self.job(account, id).map(|j| j.status) == Some(funrun::model::JobStatus::Running) {
                return;
            }
            self.engine.tick().await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("execution {id} never started");
    }

    pub async fn close(self) {
        self.engine.stop().await;
    }
}

pub async fn settle_on(engine: &Arc<Engine>, db: &Db, account: &str, id: &str) -> Job {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        engine.tick().await;
        engine.drain().await;
        let job = db.tx(|s| s.job(account, id)).unwrap().expect("job exists");
        if !job.status.is_active() {
            return job;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "execution {id} did not settle"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A fake-sandbox bundle: `functions` maps names to step lists.
pub fn program(functions: Value) -> String {
    json!({ "functions": functions }).to_string()
}

pub fn program_with(functions: Value, extra: Value) -> String {
    let mut value = json!({ "functions": functions });
    for (k, v) in extra.as_object().unwrap() {
        value[k] = v.clone();
    }
    value.to_string()
}

/// A host op step: `op("StateSet", json!({"key": "k", "value": 1}))`.
pub fn op(name: &str, body: Value) -> Value {
    json!({ "op": { name: body } })
}

pub fn op_as(name: &str, body: Value, var: &str) -> Value {
    json!({ "op": { name: body }, "as": var })
}

pub fn arg(path: &str) -> Value {
    json!({ "$arg": path })
}

pub fn var(path: &str) -> Value {
    json!({ "$var": path })
}

pub fn ret(value: Value) -> Value {
    json!({ "return": value })
}
