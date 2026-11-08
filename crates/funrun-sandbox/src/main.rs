//! `funrun-sandbox`: one account sandbox process, spawned by the orchestrator.
//!
//! ```text
//! funrun-sandbox (--fd N | --connect PATH) [--workers N] [--history-dir DIR]
//!                [--history-fixture FILE] [--netns required|best-effort|off]
//!                [--address-space BYTES] [--open-files N] [--no-isolation] [--probe]
//! ```
//! See `README.md` for the deployment requirements.
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;

use funrun_proto::columns::HistoryReader;
use funrun_sandbox::isolation::{self, Isolation, NetNs};
use funrun_sandbox::memory::{MemoryHistory, Unavailable};
use funrun_sandbox::{SandboxConfig, Workers};

struct Args {
    fd: Option<i32>,
    connect: Option<PathBuf>,
    workers: usize,
    history_dir: Option<PathBuf>,
    history_fixture: Option<PathBuf>,
    netns: NetNs,
    address_space: Option<u64>,
    open_files: u64,
    isolation: bool,
    probe: bool,
}

fn parse() -> Result<Args, String> {
    let mut args = Args {
        fd: None,
        connect: None,
        workers: 8,
        history_dir: None,
        history_fixture: None,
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
        return Err("--fd or --connect is required".into());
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
    let reader: Arc<dyn HistoryReader> = match &args.history_fixture {
        Some(path) => Arc::new(
            MemoryHistory::from_fixture_json(&std::fs::read_to_string(path)?)
                .map_err(std::io::Error::other)?,
        ),
        // TODO(integration): `history_columns::Reader::open(dir)` once the
        // columns thread lands; the sandbox already allows reading `dir`.
        None => Arc::new(Unavailable),
    };
    let mut report = if args.isolation {
        Some(isolation::before_threads(&Isolation {
            history_dir: args.history_dir.clone(),
            netns: args.netns,
            address_space_bytes: args.address_space,
            open_files: args.open_files,
            keep_fds: stream.iter().map(|s| s.as_raw_fd()).collect(),
        })?)
    } else {
        None
    };
    let config = SandboxConfig {
        workers: args.workers,
        ..SandboxConfig::default()
    };
    let workers = match &stream {
        Some(stream) => Some(Workers::start(stream, reader, &config)?),
        None => {
            funrun_sandbox::engine::init_v8(2);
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
        let result = isolation::probe(args.history_dir.as_ref());
        println!(
            "{}",
            serde_json::json!({ "report": report, "probe": result })
        );
        return Ok(());
    }
    match workers {
        Some(workers) => workers.serve(&config),
        None => Ok(()),
    }
}
