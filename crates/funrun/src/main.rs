//! `funrun`: the orchestrator service. Configuration comes from the
//! environment (see `docs/FUNRUN_V2.md`, section Deployment).
use std::path::PathBuf;
use std::sync::Arc;

use funrun::engine::Engine;
use funrun::error::log_event;
use funrun::events::Events;
use funrun::isolation::{self, AccountUsers, MemoryCgroups};
use funrun::model::Options;
use funrun::monitor::Monitor;
use funrun::sandbox::{AccountIsolation, Pool, PoolConfig};
use funrun::server::HttpLimits;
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

fn fatal(message: &str) -> ! {
    log_event("fatal", &[("message", message)]);
    std::process::exit(1);
}

/// Names of the `(bit, name)` capabilities absent from the effective set.
fn missing_capabilities(wanted: &[(u32, &'static str)]) -> Vec<&'static str> {
    let effective = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status
                .lines()
                .find_map(|l| l.strip_prefix("CapEff:"))
                .and_then(|hex| u64::from_str_radix(hex.trim(), 16).ok())
        })
        .unwrap_or(0);
    wanted
        .iter()
        .filter(|(bit, _)| effective & (1 << bit) == 0)
        .map(|(_, name)| *name)
        .collect()
}

/// Each account's process gets its own user (and, when the container allows
/// it, its own memory cgroup). See `funrun::isolation`.
fn account_users(
    max_processes: usize,
    rss_bytes: u64,
    allow_weak: bool,
) -> Option<Arc<AccountUsers>> {
    let base = number("FUNRUN_SANDBOX_UID_BASE", isolation::DEFAULT_UID_BASE);
    let count = number("FUNRUN_SANDBOX_UID_COUNT", isolation::DEFAULT_UID_COUNT);
    if count == 0 {
        if !allow_weak {
            fatal(
                "FUNRUN_SANDBOX_UID_COUNT=0 (no user per account) needs FUNRUN_ALLOW_WEAK_ISOLATION=1",
            );
        }
        log_event(
            "warning",
            &[(
                "message",
                "sandboxes run as the orchestrator's user (FUNRUN_SANDBOX_UID_COUNT=0)",
            )],
        );
        log_event(
            "memory_cap",
            &[("mode", "rss_watchdog"), ("reason", "no user per account")],
        );
        return None;
    }
    // Evicted processes may still be stopping while their successor starts.
    if (count as usize) <= max_processes * 2 {
        fatal(&format!(
            "FUNRUN_SANDBOX_UID_COUNT ({count}) must exceed twice FUNRUN_MAX_SANDBOXES ({max_processes})"
        ));
    }
    // SAFETY: plain getter.
    let own = unsafe { libc::getuid() };
    if own >= base && own - base < count {
        fatal(&format!(
            "the orchestrator's uid {own} is inside the sandbox range {base}+{count}"
        ));
    }
    // SETUID/SETGID start each sandbox as its uid; KILL stops one (another
    // uid). Without KILL a stuck or oversized sandbox could not be killed.
    let missing = missing_capabilities(&[(5, "KILL"), (6, "SETGID"), (7, "SETUID")]);
    if !missing.is_empty() {
        let message = format!(
            "missing capabilities {} (cap_add in deploy/funrun.compose.yml)",
            missing.join(", ")
        );
        if !allow_weak {
            fatal(&message);
        }
        log_event("warning", &[("message", &message)]);
    }
    let cgroup_root = var("FUNRUN_CGROUP_ROOT", "/sys/fs/cgroup");
    let memory = if cgroup_root == "off" {
        Err("FUNRUN_CGROUP_ROOT=off".to_string())
    } else {
        MemoryCgroups::setup(std::path::Path::new(&cgroup_root))
    };
    let memory = match memory {
        Ok(memory) => {
            log_event(
                "memory_cap",
                &[
                    ("mode", "cgroup"),
                    (
                        "message",
                        &format!("memory.max = {rss_bytes} per sandbox, plus the RSS watchdog"),
                    ),
                ],
            );
            Some(memory)
        }
        Err(reason) => {
            log_event(
                "memory_cap",
                &[
                    ("mode", "rss_watchdog"),
                    (
                        "message",
                        "no cgroup per sandbox: only the RSS watchdog caps memory (sampled, can overshoot)",
                    ),
                    ("reason", &reason),
                ],
            );
            None
        }
    };
    match AccountUsers::new(base, count, memory, rss_bytes) {
        Ok(users) => {
            log_event(
                "sandbox_users",
                &[
                    ("first_uid", &base.to_string()),
                    ("count", &count.to_string()),
                ],
            );
            Some(Arc::new(users))
        }
        Err(error) => fatal(&error),
    }
}

#[tokio::main]
async fn main() {
    let token = secret("FUNCTIONS_TOKEN", 32);
    // The image tag (deploy/funrun.compose.yml sets it from FUNRUN_SHA).
    let version = var("FUNRUN_VERSION", env!("CARGO_PKG_VERSION"));
    let cgroup_root = var("FUNRUN_CGROUP_ROOT", "/sys/fs/cgroup");
    let monitor = Arc::new(Monitor::new(
        &version,
        (cgroup_root != "off").then(|| PathBuf::from(&cgroup_root)),
    ));
    log_event("starting", &[("version", &monitor.version)]);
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
    let mut options = Options {
        max_running: number("FUNRUN_MAX_RUNNING", 32),
        ..Options::default()
    };
    options.account.sandbox_rss_bytes = number(
        "FUNRUN_SANDBOX_RSS_BYTES",
        options.account.sandbox_rss_bytes,
    );
    // Per-account and per-execution limits, tunable without a rebuild.
    let replay = &mut options.replay;
    replay.concurrent = number("FUNRUN_REPLAY_CONCURRENT", replay.concurrent);
    replay.global = number("FUNRUN_REPLAY_GLOBAL", replay.global);
    replay.max_window_ms = number("FUNRUN_REPLAY_MAX_WINDOW_MS", replay.max_window_ms);
    replay.all_tokens_window_ms = number(
        "FUNRUN_REPLAY_ALL_TOKENS_WINDOW_MS",
        replay.all_tokens_window_ms,
    );
    replay.max_mints = number("FUNRUN_REPLAY_MAX_MINTS", replay.max_mints);
    replay.cpu_ms = number("FUNRUN_REPLAY_CPU_MS", replay.cpu_ms);
    replay.read_bytes = number("FUNRUN_REPLAY_READ_MB", replay.read_bytes >> 20) << 20;
    replay.max_deliveries = number("FUNRUN_REPLAY_MAX_DELIVERIES", replay.max_deliveries);
    replay.max_events = number("FUNRUN_REPLAY_MAX_EVENTS", replay.max_events);
    replay.parallel = number("FUNRUN_REPLAY_PARALLEL", replay.parallel);
    replay.source_wait_ms = number("FUNRUN_REPLAY_SOURCE_WAIT_MS", replay.source_wait_ms);
    replay.max_duration_ms = number("FUNRUN_REPLAY_MAX_DURATION_MS", replay.max_duration_ms);
    // Emits and results waiting to be read: per replay, per account (MiB).
    replay.feed.replay_bytes =
        number("FUNRUN_REPLAY_FEED_MB", replay.feed.replay_bytes >> 20) << 20;
    replay.feed.account_bytes = number(
        "FUNRUN_REPLAY_FEED_ACCOUNT_MB",
        replay.feed.account_bytes >> 20,
    ) << 20;
    replay.feed.wait_ms = number("FUNRUN_REPLAY_FEED_WAIT_MS", replay.feed.wait_ms);
    if replay.max_duration_ms == 0 || replay.feed.replay_bytes == 0 {
        fatal("FUNRUN_REPLAY_MAX_DURATION_MS and FUNRUN_REPLAY_FEED_MB must be > 0");
    }
    if replay.feed.account_bytes < replay.feed.replay_bytes {
        fatal("FUNRUN_REPLAY_FEED_ACCOUNT_MB must be >= FUNRUN_REPLAY_FEED_MB");
    }
    options.ops_per_sec = number("FUNRUN_ACCOUNT_OPS_PER_SEC", options.ops_per_sec);
    // Held `GET /v1/executions/{id}?waitMs=` (beyond: answered at once).
    options.wait.max_held = number("FUNRUN_WAIT_MAX_HELD", options.wait.max_held);
    options.wait.max_held_per_account = number(
        "FUNRUN_WAIT_MAX_HELD_PER_ACCOUNT",
        options.wait.max_held_per_account,
    );
    if options.wait.max_held > funrun::exec_wait::MAX_HELD_LIMIT {
        fatal(&format!(
            "FUNRUN_WAIT_MAX_HELD must be at most {} (each held read keeps a connection)",
            funrun::exec_wait::MAX_HELD_LIMIT
        ));
    }
    let account = &mut options.account;
    account.parallel_executions = number("FUNRUN_ACCOUNT_PARALLEL", account.parallel_executions);
    account.queued_executions = number("FUNRUN_ACCOUNT_QUEUED", account.queued_executions);
    // Programs per account (deployment answers `program_count_limit` beyond).
    account.max_programs = number("FUNRUN_MAX_PROGRAMS", account.max_programs);
    account.workflow_cpu_ms = number("FUNRUN_WORKFLOW_CPU_MS", account.workflow_cpu_ms);
    account.workflow_read_ms = number("FUNRUN_WORKFLOW_READ_MS", account.workflow_read_ms);
    account.workflow_read_bytes =
        number("FUNRUN_WORKFLOW_READ_MB", account.workflow_read_bytes >> 20) << 20;
    // ctx.compute: server time per account and UTC day, and per execution.
    account.compute_daily_ms =
        number("FUNRUN_COMPUTE_DAILY_S", account.compute_daily_ms / 1000) * 1000;
    let live_batch = options.delivery_batch;
    let exec = &mut options.exec;
    exec.cpu_ms = number("FUNRUN_EXEC_CPU_MS", exec.cpu_ms);
    exec.wall_ms = number("FUNRUN_EXEC_WALL_MS", exec.wall_ms);
    exec.read_ms = number("FUNRUN_EXEC_READ_MS", exec.read_ms);
    exec.compute_ms = number("FUNRUN_EXEC_COMPUTE_MS", exec.compute_ms);
    exec.read_wait_ms = number("FUNRUN_EXEC_READ_WAIT_MS", exec.read_wait_ms);
    exec.read_call_wait_ms = number("FUNRUN_EXEC_READ_CALL_WAIT_MS", exec.read_call_wait_ms);
    exec.event_input_bytes =
        number("FUNRUN_EXEC_EVENT_INPUT_KB", exec.event_input_bytes >> 10) << 10;
    // A replay delivery multiplies it by up to ⌈1000 / 32⌉ = 32: it must
    // still fit in one sandbox frame (`MAX_FRAME_BYTES`).
    let event_input_max = funrun::replay::max_event_input_bytes(live_batch);
    if exec.event_input_bytes == 0 || exec.event_input_bytes > event_input_max {
        fatal(&format!(
            "FUNRUN_EXEC_EVENT_INPUT_KB must be between 1 and {} (a replay batch of {} events \
             multiplies it, and must fit in one {} MiB sandbox frame)",
            event_input_max >> 10,
            funrun::replay::MAX_BATCH,
            funrun_proto::ipc::MAX_FRAME_BYTES >> 20
        ));
    }
    exec.heap_bytes = number("FUNRUN_EXEC_HEAP_MB", exec.heap_bytes >> 20) << 20;
    // History read limits: `strict` (default) or `meter` (safety caps only).
    let Some(read_mode) = funrun::model::ReadLimitMode::parse(&var("FUNRUN_READ_LIMIT_MODE", ""))
    else {
        fatal("FUNRUN_READ_LIMIT_MODE must be strict or meter");
    };
    let caps = funrun::model::MeterCaps::default();
    let caps = funrun::model::MeterCaps {
        exec_read_bytes: number("FUNRUN_METER_EXEC_READ_MB", caps.exec_read_bytes >> 20) << 20,
        exec_read_ms: number("FUNRUN_METER_EXEC_READ_MS", caps.exec_read_ms),
        workflow_read_bytes: number(
            "FUNRUN_METER_WORKFLOW_READ_MB",
            caps.workflow_read_bytes >> 20,
        ) << 20,
        workflow_read_ms: number("FUNRUN_METER_WORKFLOW_READ_MS", caps.workflow_read_ms),
    };
    options.set_read_limits(read_mode, &caps);
    log_event(
        "read_limits",
        &[
            ("mode", read_mode.as_str()),
            ("execReadBytes", &options.exec.read_bytes.to_string()),
            ("execReadMs", &options.exec.read_ms.to_string()),
            (
                "workflowReadBytes",
                &options.account.workflow_read_bytes.to_string(),
            ),
            (
                "workflowReadMs",
                &options.account.workflow_read_ms.to_string(),
            ),
            ("execReadWaitMs", &options.exec.read_wait_ms.to_string()),
            (
                "execReadCallWaitMs",
                &options.exec.read_call_wait_ms.to_string(),
            ),
        ],
    );
    // User storage (`ctx.storage`): one directory on the data volume, only
    // the orchestrator's (sandboxes never see it). Empty: disabled.
    let storage = &mut options.storage;
    let storage_dir = var("FUNRUN_STORAGE_DIR", "");
    storage.dir = (!storage_dir.is_empty()).then(|| PathBuf::from(storage_dir));
    storage.short.quota_bytes = number(
        "FUNRUN_STORAGE_SHORT_QUOTA_MB",
        storage.short.quota_bytes >> 20,
    ) << 20;
    storage.long.quota_bytes = number(
        "FUNRUN_STORAGE_LONG_QUOTA_MB",
        storage.long.quota_bytes >> 20,
    ) << 20;
    storage.short.ttl_ms = Some(number::<i64>("FUNRUN_STORAGE_SHORT_TTL_HOURS", 24) * 3_600_000);
    storage.long.ttl_ms = Some(number::<i64>("FUNRUN_STORAGE_LONG_TTL_HOURS", 168) * 3_600_000);
    storage.durable.quota_bytes = number(
        "FUNRUN_STORAGE_DURABLE_MB",
        storage.durable.quota_bytes >> 20,
    ) << 20;
    let max_objects = number("FUNRUN_STORAGE_MAX_OBJECTS", storage.short.max_objects);
    for area in [&mut storage.short, &mut storage.long, &mut storage.durable] {
        area.max_objects = max_objects;
    }
    storage.min_object_bytes = number("FUNRUN_STORAGE_MIN_OBJECT_BYTES", storage.min_object_bytes);
    storage.max_object_bytes = number(
        "FUNRUN_STORAGE_MAX_OBJECT_MB",
        storage.max_object_bytes >> 20,
    ) << 20;
    storage.disk_cap_bytes =
        number("FUNRUN_STORAGE_DISK_CAP_GB", storage.disk_cap_bytes >> 30) << 30;
    storage.min_free_bytes =
        number("FUNRUN_STORAGE_MIN_FREE_GB", storage.min_free_bytes >> 30) << 30;
    storage.durable_reserve_bytes = number(
        "FUNRUN_STORAGE_DURABLE_RESERVE_GB",
        storage.durable_reserve_bytes >> 30,
    ) << 30;
    storage.account_io_bytes_per_sec = number(
        "FUNRUN_STORAGE_ACCOUNT_IO_MBPS",
        storage.account_io_bytes_per_sec >> 20,
    ) << 20;
    storage.http_per_account = number("FUNRUN_STORAGE_HTTP_PER_ACCOUNT", storage.http_per_account);
    storage.http_global = number("FUNRUN_STORAGE_HTTP_GLOBAL", storage.http_global);
    storage.http_min_bytes_per_sec = number(
        "FUNRUN_STORAGE_HTTP_MIN_KBPS",
        storage.http_min_bytes_per_sec >> 10,
    ) << 10;
    if storage.durable_reserve_bytes >= storage.disk_cap_bytes {
        fatal("FUNRUN_STORAGE_DURABLE_RESERVE_GB must be below FUNRUN_STORAGE_DISK_CAP_GB");
    }
    // Storage requests never take every connection (64): others get the rest.
    if storage.http_per_account == 0
        || storage.http_global == 0
        || storage.http_global >= HttpLimits::default().max_connections
    {
        fatal(
            "FUNRUN_STORAGE_HTTP_PER_ACCOUNT must be > 0 and FUNRUN_STORAGE_HTTP_GLOBAL between 1 and 63",
        );
    }
    options.exec.storage_bytes =
        number("FUNRUN_EXEC_STORAGE_MB", options.exec.storage_bytes >> 20) << 20;
    let storage = &options.storage;
    if storage.short.ttl_ms.is_none_or(|t| t <= 0)
        || storage.long.ttl_ms.is_none_or(|t| t <= 0)
        || storage.max_object_bytes == 0
        || options.exec.storage_bytes == 0
    {
        fatal(
            "FUNRUN_STORAGE_*_TTL_HOURS, FUNRUN_STORAGE_MAX_OBJECT_MB and FUNRUN_EXEC_STORAGE_MB must be > 0",
        );
    }
    // jobs.wait keeps at most parallel - 1 executions waiting: 2 is the floor.
    if !(2..=64).contains(&options.account.parallel_executions) {
        fatal("FUNRUN_ACCOUNT_PARALLEL must be between 2 and 64");
    }
    // Replays never take every slot of an account: live work keeps the rest.
    if options.replay.parallel == 0
        || options.replay.parallel >= options.account.parallel_executions
    {
        fatal("FUNRUN_REPLAY_PARALLEL must be between 1 and FUNRUN_ACCOUNT_PARALLEL - 1");
    }
    if options.exec.cpu_ms == 0 || options.exec.wall_ms < options.exec.cpu_ms {
        fatal("FUNRUN_EXEC_CPU_MS must be > 0 and FUNRUN_EXEC_WALL_MS >= FUNRUN_EXEC_CPU_MS");
    }
    if options.exec.read_ms == 0
        || options.account.workflow_read_ms == 0
        || options.account.workflow_read_bytes == 0
    {
        fatal(
            "FUNRUN_EXEC_READ_MS, FUNRUN_WORKFLOW_READ_MS and FUNRUN_WORKFLOW_READ_MB must be > 0",
        );
    }
    if options.exec.heap_bytes < 16 << 20
        || options.exec.heap_bytes >= options.account.sandbox_rss_bytes
    {
        fatal("FUNRUN_EXEC_HEAP_MB must be >= 16 and below FUNRUN_SANDBOX_RSS_BYTES");
    }
    let allow_weak = var("FUNRUN_ALLOW_WEAK_ISOLATION", "") == "1";
    if allow_weak {
        log_event(
            "warning",
            &[(
                "message",
                "FUNRUN_ALLOW_WEAK_ISOLATION=1: sandboxes without full OS isolation or without \
                 their own user are accepted and a failed probe does not stop the service. \
                 DEVELOPMENT ONLY, never in production",
            )],
        );
    }
    let thp2_dir = PathBuf::from(var("FUNRUN_THP2_DIR", "/data/thp2"));
    // The store is mounted read-only and this process (uid 0 without
    // CAP_DAC_OVERRIDE) cannot write the index's -shm (owned by the
    // collector): SQLite's read-only -shm mode, as the sandboxes.
    history_columns::allow_readonly_index_shm();
    let mut sandbox_env = vec![(
        "FUNRUN_THP2_DIR".to_string(),
        thp2_dir.to_string_lossy().into_owned(),
    )];
    // `HISTORY_COLUMNS_DECODER`: the sealed-frame decoder of the sandboxes'
    // history reads, as of this process (a value not understood selects the
    // old decoder, in every sandbox: said here once).
    if let Err(warning) =
        history_columns::decoder_choice(std::env::var_os(history_columns::DECODER_ENV).as_deref())
    {
        log_event("warning", &[("message", &warning)]);
    }
    // Passed on to every sandbox (whose environment is cleared): the
    // decoder, batched reads, the read path switches (docs/READ_PATH.md).
    let forwarded = funrun::sandbox::forwarded_env(|key| std::env::var(key).ok());
    let switches: Vec<String> = forwarded
        .iter()
        .filter(|(k, _)| k.starts_with("TOKEN_HISTORY_") || k == "FUNRUN_BATCH_READS")
        .map(|(k, v)| format!("{k}={v}"))
        .collect();
    let batch = forwarded
        .iter()
        .any(|(k, v)| k == "FUNRUN_BATCH_READS" && matches!(v.trim(), "on" | "1" | "true"));
    // Said once: the state the sandboxes run in. The SDK's local runner
    // follows the same variable of its own process (docs/READ_PATH.md).
    log_event(
        "sandbox_read_switches",
        &[
            ("batch_reads", if batch { "on" } else { "off" }),
            ("set", &switches.join(" ")),
        ],
    );
    sandbox_env.extend(forwarded);
    // One publisher of the open live hours for every sandbox (instead of
    // ~200 MB and ~16 s of catch-up per account process); kept alive with
    // the service.
    let live_index = funrun::live_index::start_from_env(&thp2_dir, monitor.clone());
    match &live_index {
        Some(index) => sandbox_env.push(index.sandbox_env()),
        None => log_event(
            "warning",
            &[(
                "message",
                "FUNRUN_LIVE_INDEX_DIR unset: every sandbox indexes the live hours itself",
            )],
        ),
    }
    let max_processes = number("FUNRUN_MAX_SANDBOXES", 16usize);
    let rss_bytes = options.account.sandbox_rss_bytes;
    // Every sandbox at its cap, the tmpfs mounts and the orchestrator fit
    // the container's memory, or the service does not start.
    if cgroup_root != "off"
        && let Some(limit) = isolation::memory_limit(std::path::Path::new(&cgroup_root))
    {
        let tmpfs: u64 = [
            var("FUNRUN_LIVE_INDEX_DIR", ""),
            var("FUNRUN_RUN_DIR", "/tmp/funrun"),
        ]
        .iter()
        .filter(|d| !d.is_empty())
        .map(|d| {
            let dir = PathBuf::from(d);
            isolation::tmpfs_bytes(dir.parent().filter(|_| !dir.exists()).unwrap_or(&dir))
        })
        .sum();
        if let Err(message) = isolation::check_memory_budget(limit, max_processes, rss_bytes, tmpfs)
        {
            if allow_weak {
                log_event("warning", &[("message", &message)]);
            } else {
                fatal(&message);
            }
        }
    }
    let accounts = account_users(max_processes, rss_bytes, allow_weak);
    // Production: no sandbox without its network namespace.
    let netns = if allow_weak {
        "best-effort"
    } else {
        "required"
    };
    let config = PoolConfig {
        command: PathBuf::from(var("FUNRUN_SANDBOX_BIN", "/usr/local/bin/funrun-sandbox")),
        args: vec!["--netns".into(), netns.into()],
        run_dir: PathBuf::from(var("FUNRUN_RUN_DIR", "/tmp/funrun")),
        env: sandbox_env,
        max_processes,
        parallel: options.account.parallel_executions,
        rss_bytes,
        idle_ms: number("FUNRUN_SANDBOX_IDLE_MS", 300_000),
        hold_ms: number("FUNRUN_SANDBOX_HOLD_MS", 120_000),
        start_timeout_ms: funrun_proto::ipc::READY_TIMEOUT_MS,
        rss_sample_ms: 50,
        allow_weak_isolation: allow_weak,
        accounts: accounts.map(|a| a as Arc<dyn AccountIsolation>),
    };
    // The deployment is checked once, as a real sandbox, before serving.
    match isolation::probe(&config, &thp2_dir).await {
        Ok(result) => {
            log_event("sandbox_probe", &[("result", &result.to_string())]);
            monitor.set_probe(true, "isolation complete");
        }
        Err(error) if allow_weak => {
            log_event(
                "warning",
                &[(
                    "message",
                    &format!(
                        "sandbox probe failed (ignored, FUNRUN_ALLOW_WEAK_ISOLATION=1): {error}"
                    ),
                )],
            );
            monitor.set_probe(false, &error);
        }
        Err(error) => {
            log_event(
                "fatal",
                &[("message", &format!("sandbox probe failed: {error}"))],
            );
            std::process::exit(1);
        }
    }
    let pool = Pool::new(config);
    let engine =
        match Engine::with_monitor(db.clone(), options, upstream.clone(), pool, monitor.clone()) {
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
    // Hours served to `zyrk export` (local runs), read like a sandbox reads them.
    let history = {
        let (live, warning) = funrun::export::reader_live(
            live_index
                .as_ref()
                .map(|index| index.sandbox_env().1.into()),
        );
        if let Some(message) = warning {
            log_event("warning", &[("message", message)]);
        }
        match history_columns::ColumnsReader::open(&thp2_dir, live) {
            Ok(reader) => Some(funrun::export::HistoryExport::new(
                std::sync::Arc::new(reader),
                funrun::export::ExportLimits::from_env(),
            )),
            Err(error) => {
                log_event(
                    "warning",
                    &[("message", &format!("history export disabled: {error:#}"))],
                );
                None
            }
        }
    };
    let app = funrun::server::router_with_history(
        engine.clone(),
        &token,
        funrun::server::HttpLimits::default().request_timeout,
        history,
    );
    let watchers = engine.db.watchers().clone();
    let shutdown = async move {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        // Held reads answer now: they never delay the drain.
        watchers.close();
    };
    // Held reads have their own room: the other calls keep their 64.
    let limits = HttpLimits::default().with_held_reads(engine.options.wait);
    funrun::server::serve_monitored(listener, app, limits, shutdown, Some(monitor)).await;
    // Running attempts are aborted and recorded (and retried after restart).
    engine.stop().await;
    drop(live_index);
    scheduler.abort();
    log_event("stopped", &[]);
}
