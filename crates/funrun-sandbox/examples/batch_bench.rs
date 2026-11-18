//! Guest functions reading many scopes at once, in the real sandbox process
//! on a real THP2 store: the measure of the batched history reads
//! (`FUNRUN_BATCH_READS`, docs/READ_PATH.md "Lectures en lot").
//!
//! ```text
//! cargo build --release -p funrun-sandbox --bins --examples
//! target/release/examples/batch_bench STORE SINCE_MS UNTIL_MS PATTERN SCOPES_FILE...
//! ```
//! Spawns `funrun-sandbox --no-isolation --history-dir STORE --no-live`
//! (`ISOLATION=1`: isolated as in production)
//! (with `LD_PRELOAD=$SANDBOX_PRELOAD` when set, e.g. `research/slowdisk`;
//! the child inherits `FUNRUN_BATCH_READS`), loads the program below and
//! runs PATTERN once per SCOPES_FILE, all at once (one execution each; one
//! file: P1-P5, eight files: P6). `WARM=1`: each execution is run twice and
//! the second one is measured. PATTERN:
//!
//! - `p1`: `Promise.all` over the scopes, one hour each;
//! - `p2`: the same, the first two hours of each;
//! - `p3`: the whole window of each, `for await` in one task per scope;
//! - `seq`: each scope's whole window, one scope after the other.
//!
//! Prints one JSON line: wall time (all executions), each execution's
//! wall time, usage and result (hours, operations, checksum of the batches).
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::time::Instant;

use funrun_proto::ipc::{ExecutionMeta, FromSandbox, Outcome, RunRequest, ToSandbox};
use funrun_proto::limits::ExecLimits;
use funrun_sandbox::frame::{read_frame, write_frame};
use serde_json::{Value, json};

const PROGRAM: &str = r#"var __app = (() => {
  const window = (a) => ({ sinceMs: a.since, untilMs: a.until, allowPartial: true });
  const scope = (ctx, a, s) => {
    const [kind, key] = s.split(":");
    return (kind === "wallet" ? ctx.data.walletTrades : ctx.data.tokenTrades)(key, window(a));
  };
  // Per scope: hours, operations and a checksum of its batches, in order.
  const fresh = () => ({ hours: 0, ops: 0, sum: 0 });
  const add = (acc, b) => {
    acc.hours++;
    acc.ops += b.length;
    const edge = b.length ? b.slot[0] + b.slot[b.length - 1] + b.priceUsd[0] : 0;
    acc.sum = (acc.sum * 31 + b.hour + b.length * 7 + Math.round(edge)) % 1e12;
  };
  const total = (all) => {
    const out = fresh();
    for (const a of all) {
      out.hours += a.hours;
      out.ops += a.ops;
      out.sum = (out.sum * 131 + a.sum) % 1e12;
    }
    return out;
  };
  const hours = async (ctx, a, s, n) => {
    const acc = fresh();
    const it = scope(ctx, a, s)[Symbol.asyncIterator]();
    for (let i = 0; i < n; i++) {
      const r = await it.next();
      if (r.done) break;
      add(acc, r.value);
    }
    return acc;
  };
  const all = async (ctx, a, s) => {
    const acc = fresh();
    for await (const b of scope(ctx, a, s)) add(acc, b);
    return acc;
  };
  const functions = {
    p1: async (ctx, a) => total(await Promise.all(a.scopes.map((s) => hours(ctx, a, s, 1)))),
    p2: async (ctx, a) => total(await Promise.all(a.scopes.map((s) => hours(ctx, a, s, 2)))),
    p3: async (ctx, a) => total(await Promise.all(a.scopes.map((s) => all(ctx, a, s)))),
    seq: async (ctx, a) => {
      const out = [];
      for (const s of a.scopes) out.push(await all(ctx, a, s));
      return total(out);
    },
  };
  return { default: { __zyrkSdk: "0.2", functions } };
})();"#;

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (store, since, until, pattern) = (
        &a[1],
        a[2].parse::<i64>().unwrap(),
        a[3].parse::<i64>().unwrap(),
        &a[4],
    );
    let groups: Vec<Vec<String>> = a[5..]
        .iter()
        .map(|f| {
            std::fs::read_to_string(f)
                .unwrap()
                .split_whitespace()
                .map(String::from)
                .collect()
        })
        .collect();
    let warm = std::env::var("WARM").is_ok_and(|v| v == "1");
    let binary = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("funrun-sandbox");
    let (ours, theirs) = UnixStream::pair().unwrap();
    let fd = std::os::fd::AsRawFd::as_raw_fd(&theirs);
    let mut command = Command::new(&binary);
    command.args([
        "--fd",
        "3",
        "--workers",
        "8",
        "--no-live",
        "--history-dir",
        store,
    ]);
    // `ISOLATION=1`: the sandbox's full isolation (seccomp, Landlock, netns).
    if std::env::var("ISOLATION").is_ok_and(|v| v == "1") {
        command.args(["--netns", "best-effort"]);
    } else {
        command.arg("--no-isolation");
    }
    if let Ok(so) = std::env::var("SANDBOX_PRELOAD") {
        command.env("LD_PRELOAD", so);
    }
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
    let mut stream = ours;
    let Some(FromSandbox::Ready { .. }) = read_frame(&mut stream).unwrap() else {
        panic!("no Ready")
    };
    write_frame(
        &mut stream,
        &ToSandbox::Load {
            code_hash: "bench".into(),
            code: PROGRAM.into(),
        },
    )
    .unwrap();
    let Some(FromSandbox::Loaded { result: Ok(_), .. }) = read_frame(&mut stream).unwrap() else {
        panic!("load failed")
    };
    let limits = ExecLimits {
        wall_ms: 600_000,
        cpu_ms: 600_000,
        read_ms: 600_000,
        read_bytes: u64::MAX / 4,
        heap_bytes: 1 << 30,
        ..ExecLimits::default()
    };
    let mut round = |label: &str| -> Value {
        let started = Instant::now();
        let mut sent = Vec::new();
        for (i, scopes) in groups.iter().enumerate() {
            let id = format!("{label}{i}");
            let request = RunRequest {
                execution: ExecutionMeta {
                    id: id.clone(),
                    workflow: "w".into(),
                    program: "bench".into(),
                    version: "1".into(),
                    attempt: 1,
                },
                code_hash: "bench".into(),
                function: pattern.clone(),
                args: json!({ "since": since, "until": until, "scopes": scopes }),
                limits: limits.clone(),
            };
            write_frame(&mut stream, &ToSandbox::Run(Box::new(request))).unwrap();
            sent.push(id);
        }
        let mut done = Vec::new();
        while done.len() < sent.len() {
            match read_frame::<FromSandbox>(&mut stream).unwrap() {
                Some(FromSandbox::Done {
                    exec,
                    outcome,
                    usage,
                    ..
                }) => {
                    let result = match outcome {
                        Outcome::Ok(v) => v,
                        other => json!({ "failed": format!("{other:?}") }),
                    };
                    done.push(json!({ "exec": exec, "ms": started.elapsed().as_secs_f64() * 1e3,
                        "cpu_ms": usage.cpu_ms, "read_ms": usage.read_ms, "read_calls": usage.read_calls,
                        "read_bytes": usage.read_bytes, "host_ops": usage.host_ops, "result": result }));
                }
                Some(FromSandbox::Op { exec, call, .. }) => {
                    write_frame(
                        &mut stream,
                        &ToSandbox::OpResult {
                            exec,
                            call,
                            result: Ok(Value::Null),
                        },
                    )
                    .unwrap();
                }
                Some(_) => {}
                None => panic!("sandbox gone"),
            }
        }
        json!({ "ms": started.elapsed().as_secs_f64() * 1e3, "runs": done })
    };
    if warm {
        round("w");
    }
    let out = round("m");
    write_frame(&mut stream, &ToSandbox::Shutdown).unwrap();
    while let Ok(Some(_)) = read_frame::<FromSandbox>(&mut stream) {}
    child.wait().unwrap();
    let batch = std::env::var("FUNRUN_BATCH_READS").unwrap_or_default();
    println!(
        "{}",
        json!({ "pattern": pattern, "batch": batch, "warm": warm, "out": out })
    );
}
