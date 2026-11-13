//! walletBacktest of zyrk in the sandbox, on the captured pages of
//! `/tmp/zyrk-perf/data/pages.json` (see `bench/`).
//!
//! ```text
//! node crates/funrun-sandbox/bench/build.mjs <zyrk checkout> /tmp/bundle.js
//! cargo build --release -p funrun-sandbox --bins --examples
//! target/release/examples/zyrk_bench /tmp/zyrk-perf/data/pages.json /tmp/bundle.js [runs]
//! ```
//! Spawns the release binary with full isolation and a history fixture built
//! from the pages, then measures a context start (`noop`), the backtest and
//! the sandbox memory. `zyrk_bench pages.json --write-fixture out.json` only
//! writes the history fixture (used by `funrun/bench/service.mjs`).
use std::collections::BTreeMap;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::time::Instant;

use funrun_proto::columns::{BatchSource, HourBatch};
use funrun_proto::ipc::{ExecutionMeta, FromSandbox, Outcome, RunRequest, ToSandbox, Usage};
use funrun_proto::limits::ExecLimits;
use funrun_sandbox::MemoryHistory;
use funrun_sandbox::frame::{read_frame, write_frame};
use serde_json::{Value, json};

fn number(v: &Value) -> f64 {
    match v {
        Value::Number(n) => n.as_f64().unwrap_or(f64::NAN),
        Value::String(s) => s.parse().unwrap_or(f64::NAN),
        Value::Object(o) => o.get("value").map_or(f64::NAN, number),
        _ => f64::NAN,
    }
}

/// Columns of one hour, built from the JSON items of a page.
#[derive(Default)]
struct Builder {
    batch: HourBatch,
    index: BTreeMap<String, u32>,
}

impl Builder {
    fn address(&mut self, a: &str) -> u32 {
        if let Some(&i) = self.index.get(a) {
            return i;
        }
        let i = self.batch.addresses.len() as u32;
        self.batch.addresses.push(a.to_string());
        self.index.insert(a.to_string(), i);
        i
    }

    fn push(&mut self, item: &Value) {
        let ord = item["order"]["ord"].as_str().unwrap();
        let mut parts = ord.split(':').map(|p| p.parse::<u64>().unwrap());
        let (_hour, line, op) = (
            parts.next().unwrap(),
            parts.next().unwrap(),
            parts.next().unwrap(),
        );
        let optional = |b: &mut Self, v: &Value| v.as_str().map_or(-1, |s| b.address(s) as i32);
        let b = &mut self.batch;
        b.len += 1;
        b.line.push(line as u32);
        b.op.push(op as u16);
        b.slot.push(number(&item["order"]["slot"]));
        b.time_ms.push(number(&item["time"]["ms"]));
        b.received_ms.push(number(&item["time"]["receivedMs"]));
        b.side.push(u8::from(item["side"] == "sell"));
        b.protocol.push(u8::from(item["protocol"] == "pumpswap"));
        b.token_raw
            .push(item["token"]["raw"].as_str().unwrap().parse().unwrap());
        b.token_decimals
            .push(item["token"]["decimals"].as_u64().unwrap() as u8);
        b.quote_raw
            .push(item["quote"]["raw"].as_str().unwrap().parse().unwrap());
        b.quote_decimals
            .push(item["quote"]["decimals"].as_u64().unwrap() as u8);
        b.token_amount.push(number(&item["token"]["amount"]));
        b.quote_amount.push(number(&item["quote"]["amount"]));
        b.price_sol.push(number(&item["prices"]["priceSol"]));
        b.price_usd.push(number(&item["prices"]["priceUsd"]));
        b.quote_price_usd
            .push(number(&item["prices"]["quotePriceUsd"]));
        b.usd_value.push(number(&item["usdValue"]));
        let mint = self.address(item["mint"].as_str().unwrap());
        let quote = self.address(item["quote"]["mint"].as_str().unwrap());
        let pool = optional(self, &item["pool"]);
        let trader = optional(self, &item["trader"]);
        let b = &mut self.batch;
        b.mint.push(mint);
        b.quote_mint.push(quote);
        b.pool.push(pool);
        b.trader.push(trader);
    }
}

fn hour_of(item: &Value) -> i64 {
    item["order"]["ord"]
        .as_str()
        .unwrap()
        .split(':')
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

fn fixture(pages: &Value) -> (MemoryHistory, usize) {
    let mut scopes: BTreeMap<(bool, String, i64), Builder> = BTreeMap::new();
    let wallet = pages["wallet"].as_str().unwrap().to_string();
    let mut rows = 0;
    for (is_wallet, list) in [
        (true, &pages["walletPages"]),
        (false, &pages["marketPages"]),
    ] {
        for text in list.as_array().unwrap() {
            let page: Value = serde_json::from_str(text.as_str().unwrap()).unwrap();
            for item in page["items"].as_array().unwrap() {
                let key = if is_wallet {
                    wallet.clone()
                } else {
                    item["mint"].as_str().unwrap().to_string()
                };
                let builder = scopes.entry((is_wallet, key, hour_of(item))).or_default();
                builder.batch.hour = hour_of(item);
                builder.push(item);
                rows += 1;
            }
        }
    }
    let mut history = MemoryHistory::default();
    for ((is_wallet, key, _), mut builder) in scopes {
        builder.batch.source = BatchSource::Sealed;
        builder.batch.complete = true;
        if is_wallet {
            history.add_wallet(&key, builder.batch);
        } else {
            history.add_token(&key, builder.batch);
        }
    }
    (history, rows)
}

fn status_kib(pid: u32, field: &str) -> u64 {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    status
        .lines()
        .find(|l| l.starts_with(field))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

struct Sandbox {
    stream: UnixStream,
    pid: u32,
    next: u64,
}

impl Sandbox {
    fn run(&mut self, function: &str, args: Value) -> (f64, Outcome, Usage) {
        self.next += 1;
        let request = RunRequest {
            execution: ExecutionMeta {
                id: format!("e{}", self.next),
                workflow: "w".into(),
                program: "zyrk".into(),
                version: "1".into(),
                attempt: 1,
            },
            code_hash: "zyrk".into(),
            function: function.into(),
            args,
            limits: ExecLimits::default(),
        };
        let started = Instant::now();
        write_frame(&mut self.stream, &ToSandbox::Run(Box::new(request))).unwrap();
        loop {
            match read_frame::<FromSandbox>(&mut self.stream).unwrap() {
                Some(FromSandbox::Done { outcome, usage, .. }) => {
                    return (started.elapsed().as_secs_f64() * 1e3, outcome, usage);
                }
                Some(FromSandbox::Op { exec, call, .. }) => {
                    write_frame(
                        &mut self.stream,
                        &ToSandbox::OpResult {
                            exec,
                            call,
                            result: Ok(Value::Null),
                        },
                    )
                    .unwrap();
                }
                other => panic!("{other:?}"),
            }
        }
    }
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let pages_path = args
        .get(1)
        .map_or("/tmp/zyrk-perf/data/pages.json", String::as_str);
    let bundle_path = args
        .get(2)
        .map_or("/tmp/zyrk-perf/bench/sandbox-bundle.js", String::as_str);
    let runs: usize = args.get(3).and_then(|r| r.parse().ok()).unwrap_or(5);

    let pages: Value = serde_json::from_str(&std::fs::read_to_string(pages_path).unwrap()).unwrap();
    let (history, rows) = fixture(&pages);
    // `zyrk_bench pages.json --write-fixture out.json`: only the columns, for
    // `funrun/bench/service.mjs` (the same backtest through the service).
    if bundle_path == "--write-fixture" {
        let out = args.get(3).expect("--write-fixture <file>");
        std::fs::write(out, history.to_fixture_json().unwrap()).unwrap();
        println!(
            "{}",
            json!({"rows": rows, "wallet": pages["wallet"], "sinceMs": pages["sinceMs"], "untilMs": pages["untilMs"]})
        );
        return;
    }
    let column_bytes: u64 = history
        .wallets
        .values()
        .chain(history.tokens.values())
        .flatten()
        .map(funrun_sandbox_batch_bytes)
        .sum();
    let dir = tempfile::tempdir().unwrap();
    let fixture_path = dir.path().join("fixture.json");
    std::fs::write(&fixture_path, history.to_fixture_json().unwrap()).unwrap();
    let thp2 = tempfile::tempdir().unwrap();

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
        "--history-dir",
        thp2.path().to_str().unwrap(),
    ]);
    command.arg("--history-fixture").arg(&fixture_path);
    // SAFETY: dup2 is async-signal-safe.
    unsafe {
        command.pre_exec(move || {
            if libc::dup2(fd, 3) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let spawned = Instant::now();
    let mut child = command.spawn().unwrap();
    drop(theirs);
    let mut stream = ours;
    let Some(FromSandbox::Ready { pid, .. }) = read_frame(&mut stream).unwrap() else {
        panic!("no Ready")
    };
    let ready_ms = spawned.elapsed().as_secs_f64() * 1e3;
    let rss_idle = status_kib(pid, "VmRSS:");

    let code = std::fs::read_to_string(bundle_path).unwrap();
    let started = Instant::now();
    write_frame(
        &mut stream,
        &ToSandbox::Load {
            code_hash: "zyrk".into(),
            code: code.clone(),
        },
    )
    .unwrap();
    let Some(FromSandbox::Loaded { result: Ok(_), .. }) = read_frame(&mut stream).unwrap() else {
        panic!("load failed")
    };
    let load_ms = started.elapsed().as_secs_f64() * 1e3;
    let mut sandbox = Sandbox {
        stream,
        pid,
        next: 0,
    };

    let (first_noop, _, _) = sandbox.run("noop", json!(null));
    let noop: Vec<f64> = (0..50)
        .map(|_| sandbox.run("noop", json!(null)).0)
        .collect();
    let noop_inside: Vec<f64> = (0..50)
        .map(|_| sandbox.run("noop", json!(null)).2.wall_ms)
        .collect();

    let input = json!({ "wallet": pages["wallet"], "sinceMs": pages["sinceMs"], "untilMs": pages["untilMs"] });
    let mut totals = Vec::new();
    let mut last = None;
    for run in 0..runs {
        let (wall, outcome, usage) = sandbox.run("walletBacktest", input.clone());
        let Outcome::Ok(value) = outcome else {
            panic!("{outcome:?}")
        };
        eprintln!(
            "run {run}: {wall:.1} ms end to end, guest {}, {usage:?}",
            value["timings"]
        );
        totals.push(wall);
        last = Some((value, usage));
    }
    let (value, usage) = last.unwrap();

    // Eight at once: every worker of the account busy.
    let started = Instant::now();
    for i in 0..8 {
        let request = RunRequest {
            execution: ExecutionMeta {
                id: format!("par{i}"),
                workflow: "w".into(),
                program: "zyrk".into(),
                version: "1".into(),
                attempt: 1,
            },
            code_hash: "zyrk".into(),
            function: "walletBacktest".into(),
            args: input.clone(),
            limits: ExecLimits::default(),
        };
        write_frame(&mut sandbox.stream, &ToSandbox::Run(Box::new(request))).unwrap();
    }
    let mut parallel_cpu = Vec::new();
    while parallel_cpu.len() < 8 {
        if let Some(FromSandbox::Done {
            outcome: Outcome::Ok(_),
            usage,
            ..
        }) = read_frame(&mut sandbox.stream).unwrap()
        {
            parallel_cpu.push(usage.cpu_ms);
        }
    }
    let parallel_ms = started.elapsed().as_secs_f64() * 1e3;
    let report = json!({
        "data": { "rows": rows, "columnMB": column_bytes as f64 / 1e6, "bundleKB": code.len() / 1024 },
        "processReadyMs": ready_ms,
        "loadMs": load_ms,
        "contextStart": {
            "firstNoopMs": first_noop,
            "noopEndToEndMedianMs": median(noop),
            "noopInsideSandboxMedianMs": median(noop_inside),
        },
        "walletBacktest": {
            "endToEndMedianMs": median(totals.clone()),
            "endToEndFirstMs": totals[0],
            "guestTimingsLast": value["timings"],
            "result": value["result"],
            "walletOps": value["walletOps"], "marketOps": value["marketOps"],
            "usageLast": usage,
        },
        "parallel8": { "wallMs": parallel_ms, "cpuMsMedian": median(parallel_cpu) },
        "memory": {
            "rssIdleMB": rss_idle as f64 / 1024.0,
            "rssAfterMB": status_kib(sandbox.pid, "VmRSS:") as f64 / 1024.0,
            "rssPeakMB": status_kib(sandbox.pid, "VmHWM:") as f64 / 1024.0,
            "peakHeapMB": usage.peak_heap_bytes as f64 / 1e6,
        },
    });
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
    write_frame(&mut sandbox.stream, &ToSandbox::Shutdown).unwrap();
    while let Ok(Some(_)) = read_frame::<FromSandbox>(&mut sandbox.stream) {}
    child.wait().unwrap();
}

fn funrun_sandbox_batch_bytes(b: &HourBatch) -> u64 {
    // Same accounting as `ExecLimits::read_bytes`.
    let per_row = 4 + 2 + 13 * 8 + 4 + 4 * 4;
    (b.len * per_row + b.addresses.iter().map(|a| a.len() + 16).sum::<usize>()) as u64
}
