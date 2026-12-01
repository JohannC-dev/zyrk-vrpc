//! `thp2-derived`: the pre-decoded columns of sealed hours
//! (`history_columns::derived`, `derived/<name>/cols.t2`), read by
//! `ctx.compute` instead of the hours' blocks.
//!
//! ```text
//! thp2-derived fill DIR [--max-hours N] [--signals-max-hours N] [--checks-max-hours N] [--oldest-first] [--loop SECS] [--check-hours N]
//! thp2-derived build DIR --hours NAME,... [--force]
//! thp2-derived status DIR [--verbose] [--full]
//! thp2-derived verify DIR [--hours NAME,...] [--sample N]
//! thp2-derived signals-status DIR [--verbose]
//! thp2-derived signals-build DIR --hours NAME,... [--force]
//! thp2-derived checks-status DIR [--verbose]
//! thp2-derived checks-build DIR --hours NAME,... [--force]
//! ```
//!
//! Each `fill` pass then writes the completeness checks of the sealed
//! hours (`history_columns::checks`, `derived/<name>/checks.t2`, read by
//! `coverage.checks`), oldest first (an hour's file needs the one of the
//! hour before), at most `--checks-max-hours` per pass (default 24);
//! `checks-status` and `checks-build` are its `status` and `build`.
//!
//! Each `fill` pass also writes the manipulation signals of the sealed
//! hours whose next hour is sealed (`history_columns::signals`,
//! `derived/<name>/signals.t2`, at most `--signals-max-hours` per pass,
//! default 8, so a backfill never holds up new hours' derived files), after the derived
//! files; `signals-status` and `signals-build` are its `status` and
//! `build`.
//!
//! - `fill`: writes the file of every sealed hour without a current one,
//!   newest first (the hour just sealed, then the backlog), at most
//!   `--max-hours` per pass; with `--loop`, a pass every SECS. Run as its own
//!   service (`deploy/rust.compose.yml`, `thp2-derived`: the store mounted
//!   read-only, only `derived/` writable, as `thp2-order`): sealing is never
//!   delayed, and an hour is read from its blocks until its file exists.
//!   Low CPU and I/O priority (nice 19, idle I/O class), one thread, about
//!   300 MB; one fill at a time (`derived/fill.lock`). A file current by
//!   its footer is also read whole (every CRC) once per cycle,
//!   `--check-hours` (4) per pass, newest first: a file whose chunks went
//!   bad after it was written is rebuilt (`derived_rebuild` logged), within
//!   a few hours of a 60 s loop for 60 days of hours (≈ 10 MB read per
//!   check). Readers that meet a corrupt file log it (`derived_corrupt`)
//!   and read the hour from its blocks meanwhile. Hours older than 3 hours
//!   leave the page cache once read (a backfill does not evict what
//!   token-api reads).
//! - `build`: those hours (`--force`: even when current).
//! - `status`: files current, missing, stale or corrupt, and their bytes
//!   (JSON on stdout), from each file's footer; `--full` reads every file
//!   whole (every CRC).
//! - `verify`: reads hours from their blocks and compares with their files
//!   (all, or `--sample N` hours drawn evenly); exit status 1 on a
//!   difference.
//!
//! Safe beside the collector and readers: reads the index in short
//! transactions, writes `cols.build.t2` then renames it only if the hour
//! still has the revision and content hash it was read at (checked before
//! and after). A file that went stale meanwhile is never used: readers
//! check the same things. Writers remove `derived/<name>/` with the hour.
use anyhow::{Context, Result, bail};
use history_columns::derived::{Builder, Built, Unusable, Verified};
use serde_json::json;
use std::path::Path;
use std::time::Instant;
use token_history::thp2::{hour_id, hour_name};

const HOUR_MS: i64 = 3_600_000;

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
fn flag(args: &[String], name: &str) -> bool {
    args.iter().any(|a| a == name)
}
fn hours_of(args: &[String]) -> Result<Option<Vec<i64>>> {
    opt(args, "--hours")
        .map(|v| v.split(',').map(hour_id).collect::<Result<Vec<_>>>())
        .transpose()
}

/// `derived/fill.lock`, held until dropped: one writer at a time (the
/// service's fill and a manual fill or signals-build).
fn fill_lock(dir: &Path) -> Result<std::fs::File> {
    let derived = dir.join(token_history::thp2::DERIVED_DIR);
    std::fs::create_dir_all(&derived)?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(derived.join("fill.lock"))?;
    lock.try_lock()
        .map_err(|_| anyhow::anyhow!("another thp2-derived fill holds derived/fill.lock"))?;
    Ok(lock)
}

fn fill(dir: &Path, args: &[String]) -> Result<()> {
    lower_priority();
    let _lock = fill_lock(dir)?;
    let max = num(args, "--max-hours", u64::MAX)?;
    let signals_max = num(args, "--signals-max-hours", 8)?;
    let checks_max = num(args, "--checks-max-hours", 24)?;
    let oldest = flag(args, "--oldest-first");
    let every = opt(args, "--loop").map(str::parse::<u64>).transpose()?;
    let check = num(args, "--check-hours", 4)?;
    // Hours read whole this cycle (a new cycle once all were).
    let mut checked: std::collections::HashSet<i64> = Default::default();
    // Kept across passes: it keeps the last hours it read.
    let mut signals = history_columns::signals::Builder::open(dir)?;
    loop {
        let t = Instant::now();
        let mut b = Builder::open(dir)?;
        let now_hour = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis() as i64
            / HOUR_MS;
        b.set_cold_before(now_hour - 3);
        let mut hours = b.hours()?;
        if oldest {
            hours.reverse();
        }
        checked.retain(|h| hours.contains(h));
        if checked.len() >= hours.len() {
            checked.clear();
        }
        let (mut built, mut current, mut failed, mut bytes) = (0u64, 0u64, 0u64, 0u64);
        let mut checks = 0u64;
        for h in hours {
            if built >= max {
                break;
            }
            if matches!(b.status(h)?, Some(Ok(()))) {
                if checks >= check || checked.contains(&h) {
                    current += 1;
                    continue;
                }
                checks += 1;
                checked.insert(h);
                match b.check_full(h)? {
                    Some(Ok(())) | None => {
                        current += 1;
                        continue;
                    }
                    Some(Err(u)) => eprintln!(
                        "{}",
                        json!({"derived_rebuild": hour_name(h * HOUR_MS), "why": u.to_string()})
                    ),
                }
            }
            let t0 = Instant::now();
            match b.build(h, false) {
                Ok(Built::Written(st)) => {
                    built += 1;
                    bytes += st.bytes;
                    eprintln!(
                        "{}",
                        json!({"derived": hour_name(h * HOUR_MS), "trades": st.trades, "bytes": st.bytes,
                            "duplicates": st.duplicates, "seconds": t0.elapsed().as_secs_f64()})
                    );
                }
                Ok(Built::Current) => current += 1,
                Ok(Built::Skipped(why)) => {
                    eprintln!(
                        "{}",
                        json!({"derived_skipped": hour_name(h * HOUR_MS), "why": why})
                    )
                }
                Err(e) => {
                    failed += 1;
                    eprintln!(
                        "{}",
                        json!({"derived_error": hour_name(h * HOUR_MS), "error": format!("{e:#}")})
                    );
                }
            }
        }
        println!(
            "{}",
            json!({"derived_fill": {"built": built, "current": current, "failed": failed,
                "checked": checks, "bytes": bytes, "seconds": t.elapsed().as_secs_f64()}})
        );
        signals_pass(&mut signals, now_hour, signals_max);
        checks_pass(dir, checks_max);
        match every {
            Some(s) => std::thread::sleep(std::time::Duration::from_secs(s.max(1))),
            None => return Ok(()),
        }
    }
}

/// The signals files due (`fill`): errors are logged, never fatal.
fn signals_pass(b: &mut history_columns::signals::Builder, now_hour: i64, max: u64) {
    use history_columns::signals::Built as S;
    let t = Instant::now();
    b.set_cold_before(now_hour - 3);
    let r = b.fill(max, &mut |h, r| {
        let name = hour_name(h * HOUR_MS);
        match r {
            Ok(S::Written { .. }) => {
                eprintln!("{}", json!({"signals": name, "result": r.as_ref().ok()}))
            }
            Ok(S::Skipped(why)) => eprintln!("{}", json!({"signals_skipped": name, "why": why})),
            Ok(_) => {}
            Err(e) => eprintln!(
                "{}",
                json!({"signals_error": name, "error": format!("{e:#}")})
            ),
        }
    });
    match r {
        Ok(st) => println!(
            "{}",
            json!({"signals_fill": st, "seconds": t.elapsed().as_secs_f64()})
        ),
        Err(e) => eprintln!("{}", json!({"signals_error": format!("{e:#}")})),
    }
}

/// The checks files due (`fill`): errors are logged, never fatal.
fn checks_pass(dir: &Path, max: u64) {
    use history_columns::checks::{Builder, Built};
    let t = Instant::now();
    let r = Builder::open(dir).and_then(|mut b| {
        b.fill(max, &mut |h, r| {
            let name = hour_name(h * HOUR_MS);
            match r {
                Ok(Built::Written { .. }) => {
                    eprintln!("{}", json!({"checks": name, "result": r.as_ref().ok()}))
                }
                Ok(Built::Skipped(why)) => {
                    eprintln!("{}", json!({"checks_skipped": name, "why": why}))
                }
                Ok(_) => {}
                Err(e) => eprintln!(
                    "{}",
                    json!({"checks_error": name, "error": format!("{e:#}")})
                ),
            }
        })
    });
    match r {
        Ok(st) => println!(
            "{}",
            json!({"checks_fill": st, "seconds": t.elapsed().as_secs_f64()})
        ),
        Err(e) => eprintln!("{}", json!({"checks_error": format!("{e:#}")})),
    }
}

fn checks_status(dir: &Path, args: &[String]) -> Result<()> {
    use history_columns::checks::{Builder, Status};
    let verbose = flag(args, "--verbose");
    let b = Builder::open(dir)?;
    let (mut current, mut due, mut waiting, mut bytes) = (0u64, 0u64, 0u64, 0u64);
    for h in b.hours()? {
        let st = b.status(h)?;
        let name = hour_name(h * HOUR_MS);
        match &st {
            Status::Current => {
                current += 1;
                bytes += std::fs::metadata(history_columns::checks::path(dir, &name))
                    .map_or(0, |m| m.len());
            }
            Status::Due(_) => due += 1,
            Status::Waiting(_) => waiting += 1,
            Status::NotStored => continue,
        }
        if verbose {
            println!("{}", json!({"hour": name, "state": st}));
        }
    }
    println!(
        "{}",
        json!({"current": current, "due": due, "waiting": waiting, "bytes": bytes,
            "bytes_per_current_hour": if current > 0 { bytes / current } else { 0 }})
    );
    Ok(())
}

fn checks_build(dir: &Path, args: &[String]) -> Result<()> {
    let hours = hours_of(args)?.context("--hours NAME,... is required")?;
    let force = flag(args, "--force");
    let _lock = fill_lock(dir)?;
    let mut b = history_columns::checks::Builder::open(dir)?;
    for h in hours {
        let t = Instant::now();
        let r = b.build(h, force)?;
        println!(
            "{}",
            json!({"hour": hour_name(h * HOUR_MS), "result": r, "seconds": t.elapsed().as_secs_f64()})
        );
    }
    Ok(())
}

fn signals_status(dir: &Path, args: &[String]) -> Result<()> {
    use history_columns::signals::Status;
    let verbose = flag(args, "--verbose");
    let b = history_columns::signals::Builder::open(dir)?;
    let (mut current, mut due, mut waiting, mut bytes) = (0u64, 0u64, 0u64, 0u64);
    for h in b.hours()? {
        let st = b.status(h)?;
        match &st {
            Status::Current => {
                current += 1;
                let name = hour_name(h * HOUR_MS);
                bytes += std::fs::metadata(history_columns::signals::path(dir, &name))
                    .map_or(0, |m| m.len());
            }
            Status::Due(_) => due += 1,
            Status::Waiting => waiting += 1,
            Status::NotStored => continue,
        }
        if verbose {
            println!("{}", json!({"hour": hour_name(h * HOUR_MS), "state": st}));
        }
    }
    println!(
        "{}",
        json!({"current": current, "due": due, "waiting": waiting, "bytes": bytes})
    );
    Ok(())
}

fn signals_build(dir: &Path, args: &[String]) -> Result<()> {
    let hours = hours_of(args)?.context("--hours NAME,... is required")?;
    let force = flag(args, "--force");
    let _lock = fill_lock(dir)?;
    let mut b = history_columns::signals::Builder::open(dir)?;
    for h in hours {
        let t = Instant::now();
        let r = b.build(h, force)?;
        println!(
            "{}",
            json!({"hour": hour_name(h * HOUR_MS), "result": r, "seconds": t.elapsed().as_secs_f64()})
        );
    }
    Ok(())
}

fn build(dir: &Path, args: &[String]) -> Result<()> {
    let hours = hours_of(args)?.context("--hours NAME,... is required")?;
    let force = flag(args, "--force");
    let mut b = Builder::open(dir)?;
    for h in hours {
        let t = Instant::now();
        let r = b.build(h, force)?;
        println!(
            "{}",
            json!({"hour": hour_name(h * HOUR_MS), "result": r, "seconds": t.elapsed().as_secs_f64()})
        );
    }
    Ok(())
}

fn status(dir: &Path, args: &[String]) -> Result<()> {
    let verbose = flag(args, "--verbose");
    let full = flag(args, "--full");
    let b = Builder::open(dir)?;
    let (mut current, mut missing, mut stale, mut corrupt, mut bytes) =
        (0u64, 0u64, 0u64, 0u64, 0u64);
    let hours = b.hours()?;
    for &h in &hours {
        let st = if full { b.check_full(h)? } else { b.status(h)? };
        let Some(st) = st else { continue };
        let name = b.name(h)?.unwrap_or_default();
        let state = match &st {
            Ok(()) => {
                current += 1;
                bytes += b.bytes(&name);
                "current".to_string()
            }
            Err(Unusable::Missing) => {
                missing += 1;
                "missing".into()
            }
            Err(u @ Unusable::Stale(_)) => {
                stale += 1;
                u.to_string()
            }
            Err(u @ Unusable::Corrupt(_)) => {
                corrupt += 1;
                u.to_string()
            }
            // Not a fault of the file (an I/O error now): neither counted
            // corrupt nor rebuilt.
            Err(u @ Unusable::Unreadable(_)) => u.to_string(),
        };
        if verbose {
            println!("{}", json!({"hour": name, "state": state}));
        }
    }
    println!(
        "{}",
        json!({"hours": hours.len(), "current": current, "missing": missing, "stale": stale,
            "corrupt": corrupt, "bytes": bytes,
            "bytes_per_current_hour": if current > 0 { bytes / current } else { 0 }})
    );
    Ok(())
}

fn verify(dir: &Path, args: &[String]) -> Result<()> {
    let mut b = Builder::open(dir)?;
    let mut hours = match hours_of(args)? {
        Some(h) => h,
        None => b.hours()?,
    };
    if let Some(n) = opt(args, "--sample") {
        let n: usize = n.parse()?;
        if n > 0 && n < hours.len() {
            let step = hours.len() as f64 / n as f64;
            hours = (0..n).map(|i| hours[(i as f64 * step) as usize]).collect();
        }
    }
    let mut bad = 0;
    for h in hours {
        let t = Instant::now();
        let v = b.verify(h)?;
        if matches!(v, Verified::Differs(_)) {
            bad += 1;
        }
        println!(
            "{}",
            json!({"hour": hour_name(h * HOUR_MS), "verified": v, "seconds": t.elapsed().as_secs_f64()})
        );
    }
    if bad > 0 {
        bail!("{bad} hour(s) differ from their blocks");
    }
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let dir = args.get(2).map(Path::new);
    match (args.get(1).map(String::as_str), dir) {
        (Some("fill"), Some(d)) => fill(d, &args[3..]),
        (Some("build"), Some(d)) => build(d, &args[3..]),
        (Some("status"), Some(d)) => status(d, &args[3..]),
        (Some("verify"), Some(d)) => verify(d, &args[3..]),
        (Some("signals-status"), Some(d)) => signals_status(d, &args[3..]),
        (Some("signals-build"), Some(d)) => signals_build(d, &args[3..]),
        (Some("checks-status"), Some(d)) => checks_status(d, &args[3..]),
        (Some("checks-build"), Some(d)) => checks_build(d, &args[3..]),
        _ => bail!(
            "usage: thp2-derived fill DIR [--max-hours N] [--signals-max-hours N] [--checks-max-hours N] [--oldest-first] [--loop SECS] [--check-hours N]\n\
             | build DIR --hours NAME,... [--force]\n\
             | status DIR [--verbose] [--full]\n\
             | verify DIR [--hours NAME,...] [--sample N]\n\
             | signals-status DIR [--verbose]\n\
             | signals-build DIR --hours NAME,... [--force]\n\
             | checks-status DIR [--verbose]\n\
             | checks-build DIR --hours NAME,... [--force]"
        ),
    }
}
