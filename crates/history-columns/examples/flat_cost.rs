//! Cost of the sealed-frame decoders alone on the blocks of one token,
//! decompressed in memory: `packed2::project` (tree), the flat decoder, and
//! a bare parse of every byte (the floor), best of RUNS.
//!
//!   cargo run --release -p history-columns --example flat_cost -- STORE MINT RUNS
//!
//! With `SAMPLE=plain` (or `market`) it instead runs the flat decoder RUNS
//! times under a `SIGPROF` sampler (no `perf` or ptrace on the bench
//! machine) and writes the instruction pointers to `/tmp/cd_samples.txt`,
//! with the load address printed, for `addr2line` (build with
//! `CARGO_PROFILE_RELEASE_DEBUG=line-tables-only`).
use anyhow::Result;
use rusqlite::{Connection, params};
use std::{path::Path, time::Instant};
use token_history::thp2::{Store, parse_entries};

/// Instruction pointers sampled by `SIGPROF` (`SAMPLE`).
static SAMPLES: [std::sync::atomic::AtomicU64; 1 << 20] =
    [const { std::sync::atomic::AtomicU64::new(0) }; 1 << 20];
static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

extern "C" fn on_prof(_: libc::c_int, _: *mut libc::siginfo_t, ctx: *mut libc::c_void) {
    // SAFETY: the kernel passes a ucontext_t to an SA_SIGINFO handler.
    let rip =
        unsafe { (*(ctx as *const libc::ucontext_t)).uc_mcontext.gregs[libc::REG_RIP as usize] };
    let i = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    if let Some(s) = SAMPLES.get(i) {
        s.store(rip as u64, std::sync::atomic::Ordering::Relaxed);
    }
}

fn sample(on: bool) {
    // SAFETY: plain signal and timer setup.
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = on_prof as usize;
        sa.sa_flags = libc::SA_SIGINFO | libc::SA_RESTART;
        libc::sigaction(libc::SIGPROF, &sa, std::ptr::null_mut());
        let us = if on { 200 } else { 0 };
        let t = libc::itimerval {
            it_interval: libc::timeval {
                tv_sec: 0,
                tv_usec: us,
            },
            it_value: libc::timeval {
                tv_sec: 0,
                tv_usec: us,
            },
        };
        libc::setitimer(libc::ITIMER_PROF, &t, std::ptr::null_mut());
    }
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let runs: usize = a[3].parse()?;
    let store = Store::open(dir)?;
    let id = store.id(&a[2])?.expect("mint");
    let db = Connection::open(dir.join("index.sqlite"))?;
    let mut st = db.prepare(&format!(
        "SELECT day,hod,blocks FROM {} WHERE mint=?1",
        token_history::thp2::TokenLayout::of(&db)?.blocks()
    ))?;
    let mut q = st.query(params![id])?;
    let mut want: std::collections::BTreeSet<(i64, u32)> = Default::default();
    while let Some(r) = q.next()? {
        let (day, hod, blob): (i64, i64, Vec<u8>) = (r.get(0)?, r.get(1)?, r.get(2)?);
        for e in parse_entries(&blob, 4)? {
            if hod == -1 || hod as u64 == e[0] {
                want.insert((day * 24 + e[0] as i64, e[1] as u32));
            }
        }
    }
    let mut raws = Vec::new();
    for hour in want
        .iter()
        .map(|w| w.0)
        .collect::<std::collections::BTreeSet<_>>()
    {
        let Some(files) = store.hour_files(hour)? else {
            continue;
        };
        for b in &files.blocks {
            if want.contains(&(hour, b.id)) {
                raws.push(files.raw_block(b)?);
            }
        }
    }
    let rows: usize = raws
        .iter()
        .map(|r| token_history::packed2::row_count(r).unwrap())
        .sum();
    let bytes: usize = raws.iter().map(Vec::len).sum();
    println!(
        "{} frames, {rows} rows, {} MB decompressed",
        raws.len(),
        bytes >> 20
    );
    if std::env::var("SAMPLE").is_ok() {
        let market = std::env::var("SAMPLE").unwrap() == "market";
        sample(true);
        for _ in 0..runs {
            for r in &raws {
                assert!(history_columns::profile::flat_decode(r, market).is_some());
            }
        }
        sample(false);
        let n = NEXT
            .load(std::sync::atomic::Ordering::Relaxed)
            .min(SAMPLES.len());
        let mut f = std::io::BufWriter::new(std::fs::File::create("/tmp/cd_samples.txt")?);
        use std::io::Write;
        for s in &SAMPLES[..n] {
            writeln!(f, "{:#x}", s.load(std::sync::atomic::Ordering::Relaxed))?;
        }
        let exe = std::fs::read_link("/proc/self/exe")?;
        let maps = std::fs::read_to_string("/proc/self/maps")?;
        let base = maps
            .lines()
            .find(|l| l.ends_with(exe.to_str().unwrap()))
            .and_then(|l| u64::from_str_radix(l.split('-').next()?, 16).ok())
            .unwrap_or(0);
        println!("{n} samples, base {base:#x}");
        return Ok(());
    }
    for market in [false, true] {
        let spec = if market { "market" } else { "plain" };
        let mut best = (f64::MAX, f64::MAX);
        for _ in 0..runs {
            let t = Instant::now();
            for r in &raws {
                std::hint::black_box(history_columns::profile::project_rows(r, market)?);
            }
            let tree = t.elapsed().as_secs_f64() * 1e3;
            let t = Instant::now();
            for r in &raws {
                assert!(history_columns::profile::flat_decode(r, market).is_some());
            }
            let flat = t.elapsed().as_secs_f64() * 1e3;
            best = (best.0.min(tree), best.1.min(flat));
        }
        let t = Instant::now();
        for _ in 0..runs {
            for r in &raws {
                assert!(history_columns::profile::flat_skip(r));
            }
        }
        println!(
            "skip only: {:.1} ms",
            t.elapsed().as_secs_f64() * 1e3 / runs as f64
        );
        println!(
            "{spec}: project {:.1} ms, flat {:.1} ms ({:.0} ns/row)",
            best.0,
            best.1,
            best.1 * 1e6 / rows as f64
        );
    }
    Ok(())
}
