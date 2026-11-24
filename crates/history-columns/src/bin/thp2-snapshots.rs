//! `thp2-snapshots`: token snapshots at fixed ages since creation
//! (`history_columns::token_snap`, `derived/<name>/snap.t2`), read by
//! `ctx.data.tokenSnapshots` and `ctx.data.creatorHistory`.
//!
//! ```text
//! thp2-snapshots fill DIR [--max-hours N] [--loop SECS] [--idle-hours H]
//!                         [--order-wait-min M] [--cols-wait-min M]
//!                         [--burns-wait-min M]
//! thp2-snapshots status DIR
//! ```
//!
//! - `fill`: builds the hours due, oldest first (each depends on the
//!   ones before it), at most `--max-hours` per pass; with `--loop`, a pass
//!   every SECS, keeping the tokens' state in memory between passes. Run as
//!   its own service beside `thp2-derived` (store read-only, only
//!   `derived/` written): sealing never waits for it. An hour waits for its
//!   `order.t2` (at most `--order-wait-min`, 180) and its `cols.t2` (at
//!   most `--cols-wait-min`, 20; read from its blocks after) and its
//!   `burns/<name>/burns.t2` (at most `--burns-wait-min`, 20; built
//!   without after, rebuilt when it arrives). Low CPU and
//!   I/O priority, one thread; one fill at a time (`derived/snap.lock`).
//!   A token idle for `--idle-hours` (6) leaves memory; its state comes
//!   back from its token reads when it trades again (and after a restart).
//! - `status`: hours current and bytes (JSON).
use anyhow::{Context, Result, bail};
use history_columns::token_snap::build::Builder;
use serde_json::json;
use std::path::Path;
use std::time::Instant;

fn lower_priority() {
    // SAFETY: plain syscalls on the calling thread, no memory passed.
    unsafe {
        let tid = libc::syscall(libc::SYS_gettid) as libc::id_t;
        libc::setpriority(libc::PRIO_PROCESS, tid, 19);
        // IOPRIO_WHO_PROCESS = 1, IOPRIO_CLASS_IDLE = 3 << 13.
        libc::syscall(libc::SYS_ioprio_set, 1, tid, 3 << 13);
    }
}

fn opt<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .map(String::as_str)
}
fn num(args: &[String], name: &str, default: u64) -> Result<u64> {
    opt(args, name).map_or(Ok(default), |v| {
        v.parse().with_context(|| format!("{name} {v}"))
    })
}

/// Resident memory of the process now and at its peak (MiB).
fn rss_mb() -> [Option<u64>; 2] {
    let s = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let get = |k: &str| {
        s.lines()
            .find_map(|l| l.strip_prefix(k))
            .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
            .map(|kb| kb / 1024)
    };
    [get("VmRSS:"), get("VmHWM:")]
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn fill(dir: &Path, args: &[String]) -> Result<()> {
    lower_priority();
    let derived = dir.join(token_history::thp2::DERIVED_DIR);
    std::fs::create_dir_all(&derived)?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(derived.join("snap.lock"))?;
    lock.try_lock()
        .map_err(|_| anyhow::anyhow!("another thp2-snapshots fill holds derived/snap.lock"))?;
    let max = num(args, "--max-hours", u64::MAX)?;
    let every = opt(args, "--loop").map(str::parse::<u64>).transpose()?;
    let mut b = Builder::open(dir)?;
    b.idle_hours = num(args, "--idle-hours", 6)? as i64;
    b.order_wait_ms = num(args, "--order-wait-min", 180)? as i64 * 60_000;
    b.cols_wait_ms = num(args, "--cols-wait-min", 20)? as i64 * 60_000;
    b.burns_wait_ms = num(args, "--burns-wait-min", 20)? as i64 * 60_000;
    loop {
        let t = Instant::now();
        let r = b.pass(now_ms(), max, &mut |mut line| {
            line["rssMb"] = json!(rss_mb());
            eprintln!("{line}")
        });
        match r {
            Ok(st) => println!(
                "{}",
                json!({"snapshots_fill": st, "seconds": t.elapsed().as_secs_f64(),
                    "memory": b.tracker_stats()})
            ),
            Err(e) => eprintln!("{}", json!({"snapshots_error": format!("{e:#}")})),
        }
        match every {
            Some(s) => std::thread::sleep(std::time::Duration::from_secs(s.max(1))),
            None => return Ok(()),
        }
    }
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let (Some(cmd), Some(dir)) = (args.get(1), args.get(2)) else {
        bail!("usage: thp2-snapshots fill|status DIR [options]");
    };
    let dir = Path::new(dir);
    match cmd.as_str() {
        "fill" => fill(dir, &args[3..]),
        "status" => {
            println!("{}", Builder::open(dir)?.status()?);
            Ok(())
        }
        _ => bail!("unknown command {cmd}"),
    }
}
