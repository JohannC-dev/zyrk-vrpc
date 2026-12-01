//! `funrun-sandbox`: one account sandbox process, spawned by the orchestrator.
//!
//! ```text
//! funrun-sandbox [--fd N | --connect PATH] [--workers N] [--history-dir DIR]
//!                [--live-index DIR | --live-tick-ms MS | --no-live]
//!                [--history-fixture FILE]
//!                [--netns required|best-effort|off] [--address-space BYTES]
//!                [--open-files N] [--no-isolation] [--probe]
//! ```
//! Without `--fd`/`--connect`, the launch convention of `funrun_proto::ipc`
//! applies: connect to `$FUNRUN_SOCKET`, `$FUNRUN_PARALLEL` workers,
//! history in `$FUNRUN_THP2_DIR`, the shared open-hours index in
//! `$FUNRUN_LIVE_INDEX_DIR` (flags win over the environment).
//!
//! Open live hours: with a live index (published once for every sandbox by
//! `funrun-live-index`), the sandbox maps it read-only; otherwise it indexes
//! the journals itself every `--live-tick-ms` (default 100), which costs each
//! process the whole index (~200 MB and ~16 s of CPU at startup for a full
//! hour of the pump.fun firehose, see `history-columns/examples/live_cost.rs`).
//! See `README.md` for the deployment requirements.
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;

use std::time::Duration;

use funrun_proto::columns::HistoryReader;
use funrun_proto::ipc::env;
use funrun_sandbox::isolation::{self, Isolation, NetNs};
use funrun_sandbox::memory::{MemoryHistory, Unavailable};
use funrun_sandbox::{SandboxConfig, Workers};
use history_columns::{ColumnsReader, Live};

/// Directory of the shared open-hours index (not in `funrun_proto::ipc::env`:
/// optional, and only between the orchestrator and this binary).
const LIVE_INDEX_DIR: &str = env::LIVE_INDEX_DIR;

struct Args {
    fd: Option<i32>,
    connect: Option<PathBuf>,
    workers: usize,
    history_dir: Option<PathBuf>,
    history_fixture: Option<PathBuf>,
    /// Interval of the open-hours index of this process; `None` = sealed only.
    live_tick: Option<Duration>,
    /// Shared open-hours index (`Live::Snapshot`), preferred over `live_tick`.
    live_index: Option<PathBuf>,
    netns: NetNs,
    address_space: Option<u64>,
    open_files: u64,
    isolation: bool,
    probe: bool,
}

fn parse() -> Result<Args, String> {
    let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    let mut args = Args {
        fd: None,
        connect: var(env::SOCKET).map(PathBuf::from),
        workers: var(env::PARALLEL)
            .and_then(|v| v.parse::<usize>().ok())
            .map_or(8, |n| n.clamp(1, 64)),
        history_dir: var(env::THP2_DIR).map(PathBuf::from),
        history_fixture: None,
        live_tick: Some(Duration::from_millis(100)),
        live_index: var(LIVE_INDEX_DIR).map(PathBuf::from),
        netns: NetNs::Required,
        address_space: None,
        open_files: 256,
        isolation: true,
        probe: false,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = || it.next().ok_or(format!("{flag} needs a value"));
        let number = |v: String| v.parse::<u64>().map_err(|e| format!("{v}: {e}"));
        match flag.as_str() {
            "--fd" => args.fd = Some(number(value()?)? as i32),
            "--connect" => args.connect = Some(value()?.into()),
            "--workers" => args.workers = number(value()?)?.clamp(1, 64) as usize,
            "--history-dir" => args.history_dir = Some(value()?.into()),
            "--history-fixture" => args.history_fixture = Some(value()?.into()),
            "--live-tick-ms" => {
                args.live_tick = Some(Duration::from_millis(number(value()?)?.max(10)))
            }
            "--live-index" => args.live_index = Some(value()?.into()),
            "--no-live" => args.live_tick = None,
            "--netns" => {
                args.netns = match value()?.as_str() {
                    "required" => NetNs::Required,
                    "best-effort" => NetNs::BestEffort,
                    "off" => NetNs::Off,
                    other => return Err(format!("unknown --netns {other}")),
                }
            }
            "--address-space" => args.address_space = Some(number(value()?)?),
            "--open-files" => args.open_files = number(value()?)?,
            "--no-isolation" => args.isolation = false,
            "--probe" => args.probe = true,
            other => return Err(format!("unknown argument {other}")),
        }
    }
    if args.fd.is_none() && args.connect.is_none() && !args.probe {
        return Err(format!("--fd, --connect or ${} is required", env::SOCKET));
    }
    Ok(args)
}

fn main() {
    // A panicking thread would leave its executions hanging: stop the whole
    // process instead, the orchestrator sees the end of stream and retries.
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        default_hook(info);
        std::process::abort();
    }));
    let args = match parse() {
        Ok(args) => args,
        Err(e) => {
            eprintln!("funrun-sandbox: {e}");
            std::process::exit(2);
        }
    };
    if let Err(e) = run(args) {
        eprintln!("funrun-sandbox: {e}");
        std::process::exit(1);
    }
}

fn run(args: Args) -> std::io::Result<()> {
    // No file lookup for the time zone (Landlock forbids /usr/share/zoneinfo).
    // SAFETY: single-threaded at this point.
    unsafe { std::env::set_var("TZ", "UTC0") };
    let stream = match (args.fd, &args.connect) {
        // SAFETY: the orchestrator passes us this descriptor.
        (Some(fd), _) => Some(unsafe { UnixStream::from_raw_fd(fd) }),
        (None, Some(path)) => Some(UnixStream::connect(path)?),
        (None, None) => None,
    };
    // Opened before Landlock: the fixture may live anywhere.
    let fixture: Option<Arc<dyn HistoryReader>> = match &args.history_fixture {
        Some(path) => Some(Arc::new(
            MemoryHistory::from_fixture_json(&std::fs::read_to_string(path)?)
                .map_err(std::io::Error::other)?,
        )),
        None => None,
    };
    // Before Landlock, which refuses to open `/proc/self` afterwards.
    funrun_sandbox::headroom::open_probe();
    let mut report = if args.isolation {
        Some(isolation::before_threads(&Isolation {
            history_dir: args.history_dir.clone(),
            live_index_dir: args.live_index.clone(),
            netns: args.netns,
            address_space_bytes: args.address_space,
            open_files: args.open_files,
            // The memory probe is kept open like the socket.
            keep_fds: stream
                .iter()
                .map(|s| s.as_raw_fd())
                .chain(funrun_sandbox::headroom::probe_fd())
                .collect(),
        })?)
    } else {
        None
    };
    // Opened after Landlock (read-only on the THP2 directory and the live
    // index, which is all it needs) and before seccomp (a live ticker is a
    // thread).
    let reader: Arc<dyn HistoryReader> = match (fixture, &args.history_dir) {
        (Some(fixture), _) => fixture,
        (None, Some(dir)) if !args.probe => {
            // Landlock read-only: the index's -shm is read, never written.
            history_columns::allow_readonly_index_shm();
            let live = match (&args.live_index, args.live_tick) {
                (_, None) => Live::Off,
                (Some(index), _) => Live::Snapshot(index.clone()),
                (None, Some(every)) => Live::Ticker(every),
            };
            match ColumnsReader::open(dir, live) {
                Ok(reader) => Arc::new(reader),
                Err(e) => {
                    // Reads fail with `history_unavailable` (retried).
                    eprintln!("funrun-sandbox: history unavailable: {e:#}");
                    Arc::new(Unavailable)
                }
            }
        }
        (None, _) => Arc::new(Unavailable),
    };
    let config = SandboxConfig {
        workers: args.workers,
        ..SandboxConfig::default()
    };
    let workers = match &stream {
        Some(stream) => Some(Workers::start(stream, reader, &config)?),
        None => {
            funrun_sandbox::engine::init_v8();
            None
        }
    };
    if let Some(report) = report.as_mut() {
        isolation::after_threads(report)?;
        eprintln!(
            "funrun-sandbox: isolation {}",
            serde_json::to_string(report).unwrap_or_default()
        );
    }
    if args.probe {
        let result = isolation::probe(args.history_dir.as_ref(), args.live_index.as_ref());
        println!(
            "{}",
            serde_json::json!({ "report": report, "probe": result })
        );
        return Ok(());
    }
    match workers {
        Some(workers) => workers.serve(
            &config,
            report.unwrap_or_else(funrun_sandbox::isolation::unisolated),
        ),
        None => Ok(()),
    }
}
