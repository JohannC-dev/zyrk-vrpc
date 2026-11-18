//! The real binary: OS isolation and one process per account.
//!
//! Kernels or containers without user namespaces or Landlock skip the
//! isolation checks with a message; set `FUNRUN_REQUIRE_ISOLATION=1` (as on
//! the production host) to make them fail instead.
mod common;
use std::process::Command;
use std::time::{Duration, Instant};

use common::*;
use funrun_proto::ipc::FromSandbox;
use funrun_proto::limits::ExecLimits;
use funrun_sandbox::MemoryHistory;
use funrun_sandbox::memory::sample_batch;
use serde_json::{Value, json};

fn probe(dir: &std::path::Path, netns: &str) -> Option<Value> {
    let output = Command::new(env!("CARGO_BIN_EXE_funrun-sandbox"))
        .args([
            "--probe",
            "--netns",
            netns,
            "--history-dir",
            dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() {
        if std::env::var("FUNRUN_REQUIRE_ISOLATION").is_ok_and(|v| v == "1") {
            panic!("isolation unavailable: {stderr}");
        }
        eprintln!("SKIP: isolation unavailable here: {stderr}");
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    Some(serde_json::from_str(stdout.lines().last().unwrap()).unwrap())
}

#[test]
fn isolation_probe_refuses_everything_but_reading_history() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("2026-11-08.thp2"), b"hour data").unwrap();
    let Some(result) = probe(dir.path(), "required") else {
        return;
    };
    let report = &result["report"];
    assert_eq!(report["netns"], true);
    assert_eq!(report["seccomp"], true);
    assert_eq!(report["landlock"], "FullyEnforced");
    let p = &result["probe"];
    assert_eq!(p["read_history"], "ok");
    // Cold history reads: a cache-only pread and a readahead hint pass,
    // the other variants (other flags, page eviction) stay refused.
    assert_eq!(p["preadv2_nowait"], "ok");
    assert_eq!(p["fadvise_willneed"], "ok");
    // The read queue's I/O threads start under seccomp and read.
    assert_eq!(p["read_queue"], "ok");
    // The memory headroom reads its own resident memory, opened before.
    assert_eq!(p["read_own_memory"], "ok");
    for denied in [
        "preadv2_other_flags",
        "fadvise_dontneed",
        "write_history",
        "read_etc_passwd",
        "read_proc_self",
        "write_tmp",
        "socket_inet",
        "socket_inet6",
        "socket_unix",
        "fork",
        "exec",
        "ptrace",
        "unshare",
        "kill_other",
    ] {
        assert!(
            p[denied].as_str().unwrap().starts_with("permission denied"),
            "{denied}: {}",
            p[denied]
        );
    }
    assert_eq!(p["core_limit"], "0");
    assert_eq!(p["dumpable"], "0");
    assert!(!dir.path().join("probe-write").exists());
}

#[test]
fn without_a_network_namespace_seccomp_still_refuses_sockets() {
    let dir = tempfile::tempdir().unwrap();
    let Some(result) = probe(dir.path(), "off") else {
        return;
    };
    assert_eq!(result["report"]["netns"], false);
    assert!(
        result["probe"]["socket_inet"]
            .as_str()
            .unwrap()
            .starts_with("permission denied")
    );
}

fn isolated(dir: &std::path::Path, fixture: Option<&std::path::Path>) -> Option<Fake> {
    probe(dir, "required")?;
    let mut args = vec!["--workers", "2", "--history-dir", dir.to_str().unwrap()];
    if let Some(f) = fixture {
        args.extend(["--history-fixture", f.to_str().unwrap()]);
    }
    Some(Fake::process(&args))
}

#[test]
fn accounts_are_separate_processes() {
    let dir = tempfile::tempdir().unwrap();
    let Some(mut a) = isolated(dir.path(), None) else {
        return;
    };
    let Some(mut b) = isolated(dir.path(), None) else {
        return;
    };
    assert_ne!(a.pid, b.pid);
    let code = program(
        r#"set: async (_ctx, v) => { globalThis.shared = v; return v; },
           get: async () => typeof globalThis.shared,
           spin: async () => { for (;;) {} }"#,
    );
    a.load("p", &code).unwrap();
    b.load("p", &code).unwrap();
    assert_eq!(a.run("p", "set", json!("from-a")).ok(), &json!("from-a"));
    assert_eq!(b.run("p", "get", json!({})).ok(), &json!("undefined"));

    // A busy account does not slow another one down.
    let limits = ExecLimits {
        cpu_ms: 2_000,
        ..ExecLimits::default()
    };
    let spin = a.request("p", "spin", json!({}), limits);
    a.start(spin);
    let started = Instant::now();
    assert_eq!(b.run("p", "get", json!({})).ok(), &json!("undefined"));
    assert!(started.elapsed() < Duration::from_millis(500));

    // A crashed sandbox only takes its own account down.
    a.child().kill().unwrap();
    a.child().wait().unwrap();
    a.stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut buf = [0u8; 1];
    assert_eq!(
        std::io::Read::read(&mut a.stream, &mut buf).unwrap(),
        0,
        "end of stream"
    );
    assert_eq!(b.run("p", "get", json!({})).ok(), &json!("undefined"));
    b.shutdown();
}

#[test]
fn isolated_binary_reads_history_in_process() {
    let dir = tempfile::tempdir().unwrap();
    let mut history = MemoryHistory::default();
    history.add_wallet("W", sample_batch(498_192, 10, "W", "M"));
    let fixture = dir.path().join("fixture.json");
    std::fs::write(&fixture, history.to_fixture_json().unwrap()).unwrap();
    let thp2 = tempfile::tempdir().unwrap();
    let Some(mut fake) = isolated(thp2.path(), Some(&fixture)) else {
        return;
    };
    fake.load(
        "p",
        &program(
            r#"sum: async (ctx) => {
                let n = 0, nan = 0;
                for await (const b of ctx.data.walletTrades("W", { sinceMs: 498192 * 3600000, untilMs: 498193 * 3600000 })) {
                    for (let i = 0; i < b.length; i++) { n += b.tokenAmount[i]; if (Number.isNaN(b.priceUsd[i])) nan++; }
                }
                return [n, nan];
            }"#,
        ),
    )
    .unwrap();
    assert_eq!(fake.run("p", "sum", json!({})).ok(), &json!([55, 10]));
    fake.shutdown();
}

/// An empty THP2 store whose open hour `hour` holds `n` trades of wallet W.
fn store_with_open_hour(dir: &std::path::Path, hour: i64, n: u64) {
    use token_history::{serve::ops::SOL_MINT, thp2};
    std::fs::create_dir_all(dir.join("live/sealed")).unwrap();
    std::fs::write(dir.join("report.json"), r#"{"format":"THP2"}"#).unwrap();
    let db = rusqlite::Connection::open(dir.join("index.sqlite")).unwrap();
    db.execute_batch(thp2::SCHEMA).unwrap();
    db.execute_batch("CREATE TABLE gaps(from_ms INTEGER,to_ms INTEGER,reason TEXT)")
        .unwrap();
    std::fs::write(dir.join("addrs.bin"), []).unwrap();
    let h = 3_600_000;
    let mut text = String::new();
    for i in 0..n {
        let ts = hour * h + i as i64 * 1000;
        text += &json!({"mint":"M","pool":"pump","quoteMint":SOL_MINT,"decimals":6,"block":1,
            "timestamp":ts,"txSigner":"W","action":"buy","_liveLine":i,"_receivedMs":ts,
            "breakdown":[{"action":"buy","trader":"W","tokenAmount":2,"quoteAmount":0.5}]})
        .to_string();
        text.push('\n');
    }
    let journal = dir.join(format!("live/{}.jsonl.zst", thp2::hour_name(hour * h)));
    std::fs::write(
        journal,
        zstd::stream::encode_all(text.as_bytes(), 3).unwrap(),
    )
    .unwrap();
    std::fs::write(dir.join("live/last_rx"), (hour * h + 1_800_000).to_string()).unwrap();
}

/// The open hour comes from the index published by `funrun-live-index`,
/// mapped read-only under Landlock and seccomp; the sandbox cannot write it.
#[test]
fn isolated_binary_reads_open_hours_from_the_shared_index() {
    let thp2 = tempfile::tempdir().unwrap();
    let index = tempfile::tempdir().unwrap();
    let hour = 500_000;
    store_with_open_hour(thp2.path(), hour, 12);
    history_columns::snapshot::Publisher::new(thp2.path(), index.path())
        .unwrap()
        .tick(token_history::serve::query::now_ms())
        .unwrap();
    let Some(_) = probe(thp2.path(), "required") else {
        return;
    };
    let output = Command::new(env!("CARGO_BIN_EXE_funrun-sandbox"))
        .args(["--probe", "--history-dir", thp2.path().to_str().unwrap()])
        .args(["--live-index", index.path().to_str().unwrap()])
        .output()
        .unwrap();
    let result: Value = serde_json::from_str(
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .last()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(result["probe"]["read_live_index"], "ok");
    assert!(
        result["probe"]["write_live_index"]
            .as_str()
            .unwrap()
            .starts_with("permission denied")
    );
    let mut fake = Fake::process(&[
        "--workers",
        "2",
        "--history-dir",
        thp2.path().to_str().unwrap(),
        "--live-index",
        index.path().to_str().unwrap(),
    ]);
    let window = format!(
        "{{ sinceMs: {}, untilMs: {}, allowPartial: true }}",
        hour * 3_600_000,
        hour * 3_600_000 + 1_800_000
    );
    fake.load(
        "p",
        &program(&format!(
            r#"sum: async (ctx) => {{
                let n = 0, live = 0;
                for await (const b of ctx.data.walletTrades("W", {window})) {{
                    for (let i = 0; i < b.length; i++) n += b.tokenAmount[i];
                    if (b.source === "live") live++;
                }}
                return [n, live];
            }}"#
        )),
    )
    .unwrap();
    assert_eq!(fake.run("p", "sum", json!({})).ok(), &json!([24, 1]));
    fake.shutdown();
}

#[test]
fn the_orchestrator_can_always_kill_a_stuck_sandbox() {
    // The orchestrator's own wall limit is the last resort: SIGKILL works on
    // a sandbox whose JavaScript never yields.
    let dir = tempfile::tempdir().unwrap();
    let Some(mut fake) = isolated(dir.path(), None) else {
        return;
    };
    fake.load("p", &program("spin: async () => { for (;;) {} }"))
        .unwrap();
    let limits = ExecLimits {
        cpu_ms: 60_000,
        wall_ms: 60_000,
        ..ExecLimits::default()
    };
    let r = fake.request("p", "spin", json!({}), limits);
    fake.start(r);
    std::thread::sleep(Duration::from_millis(100));
    fake.child().kill().unwrap();
    let status = fake.child().wait().unwrap();
    assert!(!status.success());
    // Nothing but the end of stream comes back.
    fake.stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    assert!(matches!(
        funrun_sandbox::frame::read_frame::<FromSandbox>(&mut fake.stream),
        Ok(None)
    ));
}
