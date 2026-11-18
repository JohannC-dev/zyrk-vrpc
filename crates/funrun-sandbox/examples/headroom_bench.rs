//! Memory headroom of the sandbox (`src/headroom.rs`), measured.
//!
//! ```text
//! cargo build --release -p funrun-sandbox --bins --examples
//! target/release/examples/headroom_bench rss [seconds] [runs] [steady|spiky]  # 8 busy slots
//! target/release/examples/headroom_bench cost [runs]            # one cleanup / squeeze
//! ```
//! `rss` spawns the release binary (`--no-isolation`, cap 2 GiB) and keeps
//! its 8 workers busy with a garbage-heavy function, sampling its resident
//! memory every 100 ms; once with the headroom off, once with the defaults.
//! `cost` runs, in a fresh process each time, an isolate that held N MiB
//! (50/150/250) and measures one cleanup (`low_memory_notification`, the
//! context gone, as between executions) and one squeeze (critical memory
//! pressure, the data still live, as during an execution).
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::time::{Duration, Instant};

use funrun_proto::ipc::{ExecutionMeta, FromSandbox, Outcome, RunRequest, ToSandbox};
use funrun_proto::limits::ExecLimits;
use funrun_sandbox::frame::{read_frame, write_frame};
use serde_json::json;

const MIB: f64 = (1 << 20) as f64;

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(|a, b| a.total_cmp(b));
    if values.is_empty() {
        return f64::NAN;
    }
    values[values.len() / 2]
}

fn percentile(values: &mut [f64], p: f64) -> f64 {
    values.sort_by(|a, b| a.total_cmp(b));
    values[((values.len() - 1) as f64 * p) as usize]
}

fn rss(pid: u32) -> f64 {
    let statm = std::fs::read_to_string(format!("/proc/{pid}/statm")).unwrap_or_default();
    let pages: f64 = statm
        .split_whitespace()
        .nth(1)
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.0);
    pages * 4096.0 / MIB
}

const PROGRAM: &str = r#"var __app = (() => { const functions = {
    churn: async (ctx, { live, rounds }) => {
        const hold = [];
        for (let i = 0; i < live; i++) hold.push({ a: i, b: "v" + i });
        let keep = [];
        for (let i = 0; i < rounds; i++) {
            keep.push({ a: i, b: "x" + i, c: [i, i] });
            if (keep.length > 20000) keep = [];
        }
        return hold.length + keep.length;
    },
}; return { default: { __zyrkSdk: "0.2", functions } }; })();"#;

struct Run {
    rss: Vec<f64>,
    done: u64,
    failed: u64,
    cpu_ms: Vec<f64>,
    wall_ms: Vec<f64>,
}

fn busy(binary: &str, env: &[(&str, &str)], seconds: u64, spiky: bool) -> Run {
    let (mut ours, theirs) = UnixStream::pair().unwrap();
    let fd = std::os::fd::AsRawFd::as_raw_fd(&theirs);
    let mut command = Command::new(binary);
    command
        .args(["--fd", "3", "--no-isolation"])
        .env_clear()
        .envs(env.iter().copied());
    // SAFETY: dup2 is async-signal-safe.
    unsafe {
        command.pre_exec(move || {
            if libc::dup2(fd, 3) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = command.spawn().unwrap();
    drop(theirs);
    let pid = match read_frame::<FromSandbox>(&mut ours).unwrap() {
        Some(FromSandbox::Ready { pid, .. }) => pid,
        other => panic!("{other:?}"),
    };
    write_frame(
        &mut ours,
        &ToSandbox::Load {
            code_hash: "p".into(),
            code: PROGRAM.into(),
        },
    )
    .unwrap();
    assert!(matches!(
        read_frame::<FromSandbox>(&mut ours).unwrap(),
        Some(FromSandbox::Loaded { result: Ok(_), .. })
    ));
    let mut next = 0u64;
    let mut start = |stream: &mut UnixStream| {
        next += 1;
        // `steady`: live data of ~60 to ~170 MiB per execution, then
        // garbage; `spiky`: ~170 MiB once in 8, ~7 MiB otherwise.
        let live = if spiky {
            // One large execution in 8, the others small.
            if next.is_multiple_of(8) {
                2_600_000
            } else {
                100_000
            }
        } else {
            1_000_000 + (next % 5) * 400_000
        };
        let request = RunRequest {
            execution: ExecutionMeta {
                id: format!("e{next}"),
                workflow: "w".into(),
                program: "p".into(),
                version: "v".into(),
                attempt: 1,
            },
            code_hash: "p".into(),
            function: "churn".into(),
            args: json!({ "live": live, "rounds": 2_000_000 }),
            limits: ExecLimits::default(),
        };
        write_frame(stream, &ToSandbox::Run(Box::new(request))).unwrap();
    };
    for _ in 0..8 {
        start(&mut ours);
    }
    let sampler = std::thread::spawn(move || {
        let mut samples = Vec::new();
        let t = Instant::now();
        while t.elapsed() < Duration::from_secs(seconds) {
            std::thread::sleep(Duration::from_millis(100));
            samples.push(rss(pid));
        }
        samples
    });
    let t = Instant::now();
    let mut run = Run {
        rss: Vec::new(),
        done: 0,
        failed: 0,
        cpu_ms: Vec::new(),
        wall_ms: Vec::new(),
    };
    let mut in_flight = 8;
    while in_flight > 0 {
        match read_frame::<FromSandbox>(&mut ours).unwrap() {
            Some(FromSandbox::Done { outcome, usage, .. }) => {
                in_flight -= 1;
                match outcome {
                    Outcome::Ok(_) => run.done += 1,
                    Outcome::Failed(f) => {
                        run.failed += 1;
                        eprintln!("failed: {} {}", f.code, f.message);
                    }
                }
                run.cpu_ms.push(usage.cpu_ms);
                run.wall_ms.push(usage.wall_ms);
                if t.elapsed() < Duration::from_secs(seconds) {
                    start(&mut ours);
                    in_flight += 1;
                }
            }
            Some(other) => panic!("{other:?}"),
            None => panic!("sandbox gone"),
        }
    }
    run.rss = sampler.join().unwrap();
    let _ = write_frame(&mut ours, &ToSandbox::Shutdown);
    while let Ok(Some(_)) = read_frame::<FromSandbox>(&mut ours) {}
    let _ = child.wait();
    run
}

fn rss_bench(seconds: u64, runs: usize, spiky: bool) {
    let binary = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("funrun-sandbox");
    let binary = binary.to_str().unwrap();
    let cap = (2048u64 << 20).to_string();
    let trim = std::env::var("FUNRUN_SANDBOX_TRIM_PERCENT").ok();
    let recycle = std::env::var("FUNRUN_SANDBOX_RECYCLE_PERCENT").ok();
    for (name, env) in [
        (
            "off",
            vec![
                ("FUNRUN_RSS_BYTES", cap.as_str()),
                ("FUNRUN_SANDBOX_TRIM_PERCENT", "0"),
                ("FUNRUN_SANDBOX_SHED_PERCENT", "0"),
                ("FUNRUN_SANDBOX_RECYCLE_PERCENT", "0"),
            ],
        ),
        // `FUNRUN_SANDBOX_TRIM_PERCENT` and `FUNRUN_SANDBOX_RECYCLE_PERCENT`
        // of the bench apply to `on` (recycling at its default otherwise).
        ("on", {
            let mut env = vec![("FUNRUN_RSS_BYTES", cap.as_str())];
            if let Some(trim) = trim.as_deref() {
                env.push(("FUNRUN_SANDBOX_TRIM_PERCENT", trim));
            }
            if let Some(recycle) = recycle.as_deref() {
                env.push(("FUNRUN_SANDBOX_RECYCLE_PERCENT", recycle));
            }
            env
        }),
    ] {
        let (mut medians, mut p95s, mut maxes, mut rates, mut cpus, mut walls) =
            (vec![], vec![], vec![], vec![], vec![], vec![]);
        let mut failed = 0;
        for _ in 0..runs {
            let mut run = busy(binary, &env, seconds, spiky);
            // The first 3 s grow the isolates: the steady state is after.
            let mut steady: Vec<f64> = run.rss.iter().skip(30).copied().collect();
            medians.push(median(&mut steady));
            p95s.push(percentile(&mut steady, 0.95));
            maxes.push(steady.iter().copied().fold(0.0, f64::max));
            rates.push(run.done as f64 / seconds as f64);
            cpus.push(median(&mut run.cpu_ms));
            walls.push(median(&mut run.wall_ms));
            failed += run.failed;
        }
        println!(
            "{}",
            json!({
                "headroom": name,
                "mix": if spiky { "spiky" } else { "steady" },
                "runs": runs,
                "seconds": seconds,
                "rssMedianMiB": median(&mut medians).round(),
                "rssP95MiB": median(&mut p95s).round(),
                "rssMaxMiB": median(&mut maxes).round(),
                "rssMedianPerRun": medians.iter().map(|v| v.round()).collect::<Vec<_>>(),
                "execPerSecond": (median(&mut rates) * 10.0).round() / 10.0,
                "cpuMsMedian": (median(&mut cpus) * 10.0).round() / 10.0,
                "wallMsMedian": (median(&mut walls) * 10.0).round() / 10.0,
                "failed": failed,
            })
        );
    }
}

fn thread_cpu_ms() -> f64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: valid out pointer.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    ts.tv_sec as f64 * 1e3 + ts.tv_nsec as f64 / 1e6
}

fn eval(scope: &mut v8::PinScope<'_, '_>, code: &str) {
    let source = v8::String::new(scope, code).unwrap();
    v8::Script::compile(scope, source, None)
        .unwrap()
        .run(scope)
        .unwrap();
}

/// One measure in this process: `method` is `clean` or `squeeze`.
fn cost_one(method: &str, mib: usize) {
    funrun_sandbox::engine::init_v8();
    let base = rss(std::process::id());
    // 512 MiB: 250 MiB live plus garbage stays under the limit.
    let mut isolate = v8::Isolate::new(v8::CreateParams::default().heap_limits(0, 512 << 20));
    let fill =
        "globalThis.hold ??= []; for (let i = 0; i < 100000; i++) hold.push({ a: i, b: 'v' + i });";
    let garbage = "let k = []; for (let i = 0; i < 1000000; i++) { k.push({a: i, b: 'x' + i}); if (k.length > 20000) k = []; }";
    let (before, wall, cpu, after) = {
        v8::scope!(let scope, &mut isolate);
        let context = v8::Context::new(scope, Default::default());
        let scope = &mut v8::ContextScope::new(scope, context);
        // Live data until the heap holds `mib` MiB.
        while scope.get_heap_statistics().used_heap_size() < mib << 20 {
            eval(scope, fill);
        }
        eval(scope, garbage);
        if method == "squeeze" {
            let before = rss(std::process::id()) - base;
            let (t, c) = (Instant::now(), thread_cpu_ms());
            scope.memory_pressure_notification(v8::MemoryPressureLevel::Critical);
            let (wall, cpu) = (t.elapsed().as_secs_f64() * 1e3, thread_cpu_ms() - c);
            (before, wall, cpu, rss(std::process::id()) - base)
        } else {
            (0.0, 0.0, 0.0, 0.0)
        }
    };
    let (before, wall, cpu, after) = if method == "clean" {
        // The context is gone, as between executions.
        let before = rss(std::process::id()) - base;
        let (t, c) = (Instant::now(), thread_cpu_ms());
        isolate.low_memory_notification();
        let (wall, cpu) = (t.elapsed().as_secs_f64() * 1e3, thread_cpu_ms() - c);
        (before, wall, cpu, rss(std::process::id()) - base)
    } else {
        (before, wall, cpu, after)
    };
    println!(
        "{}",
        json!({ "rssBefore": before, "rssAfter": after, "wallMs": wall, "cpuMs": cpu })
    );
}

fn cost_bench(runs: usize) {
    let me = std::env::current_exe().unwrap();
    for method in ["clean", "squeeze"] {
        for mib in [50, 150, 250] {
            let (mut before, mut after, mut wall, mut cpu) = (vec![], vec![], vec![], vec![]);
            for _ in 0..runs {
                let output = Command::new(&me)
                    .args(["cost-one", method, &mib.to_string()])
                    .output()
                    .unwrap();
                let line = String::from_utf8_lossy(&output.stdout);
                let v: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
                before.push(v["rssBefore"].as_f64().unwrap());
                after.push(v["rssAfter"].as_f64().unwrap());
                wall.push(v["wallMs"].as_f64().unwrap());
                cpu.push(v["cpuMs"].as_f64().unwrap());
            }
            println!(
                "{}",
                json!({
                    "method": method,
                    "heldMiB": mib,
                    "runs": runs,
                    "rssBeforeMiB": median(&mut before).round(),
                    "rssAfterMiB": median(&mut after).round(),
                    "wallMs": (median(&mut wall) * 10.0).round() / 10.0,
                    "cpuMs": (median(&mut cpu) * 10.0).round() / 10.0,
                })
            );
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let arg = |i: usize, default: u64| args.get(i).and_then(|v| v.parse().ok()).unwrap_or(default);
    match args.first().map(String::as_str) {
        Some("rss") => rss_bench(
            arg(1, 20),
            arg(2, 5) as usize,
            args.get(3).is_some_and(|m| m == "spiky"),
        ),
        Some("cost") => cost_bench(arg(1, 5) as usize),
        Some("cost-one") => cost_one(&args[1], args[2].parse().unwrap()),
        _ => eprintln!("usage: headroom_bench rss [seconds] [runs] [steady|spiky] | cost [runs]"),
    }
}
