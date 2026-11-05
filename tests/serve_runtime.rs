use std::{
    fs,
    io::Read,
    net::TcpListener,
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tempfile::tempdir;
use token_history::serve::{
    db::Writer,
    http::{HttpConfig, route},
    journal::{journal_files, tail_once},
};

#[test]
fn sealed_journal_wins_and_bad_line_records_gap() {
    let dir = tempdir().unwrap();
    let live = dir.path().join("live");
    fs::create_dir_all(live.join("sealed")).unwrap();
    fs::write(live.join("hour.jsonl.zst"), b"wrong copy").unwrap();
    let sealed = live.join("sealed/hour.jsonl.zst");
    fs::write(
        &sealed,
        zstd::stream::encode_all(&b"not json\n"[..], 0).unwrap(),
    )
    .unwrap();
    assert_eq!(journal_files(dir.path()).unwrap()[0].1, sealed);
    let mut writer = Writer::open(&dir.path().join("data")).unwrap();
    assert_eq!(tail_once(&mut writer, dir.path(), 1024).unwrap(), 0);
    let gap: (i64, i64) = writer
        .db
        .query_row("SELECT from_ms,to_ms FROM gaps", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert_eq!(gap.0, 0);
    assert!(gap.1 > 0 && gap.1 <= token_history::serve::db::now_ms() + 1);
    let future = token_history::serve::query::coverage(
        &writer.db,
        gap.1,
        gap.1 + 60_000,
        token_history::serve::query::Scope::All,
    )
    .unwrap();
    assert_eq!(serde_json::to_value(future).unwrap()["complete"], true);
    assert_eq!(tail_once(&mut writer, dir.path(), 1024).unwrap(), 0);
    assert_eq!(
        writer
            .db
            .query_row("SELECT COUNT(*) FROM gaps", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[test]
fn readiness_reports_database_error() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    let cfg = HttpConfig {
        db_path: Default::default(),
        token: String::new(),
        threads: 1,
        heartbeat_max_ms: 15000,
        signal_max_lag_ms: 30000,
    };
    let (status, body) = route(&db, &cfg, false, "/health/ready", &Default::default());
    assert_eq!(status, 503);
    assert_eq!(body["error"], "storage_unavailable");
}

#[test]
fn shutdown_does_not_wait_for_stalled_rpc() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicBool::new(false));
    let flag = accepted.clone();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buf = [0; 1024];
        let _ = stream.read(&mut buf);
        flag.store(true, Ordering::SeqCst);
        thread::sleep(Duration::from_secs(4));
    });
    let dir = tempdir().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_token-api"))
        .args([
            "run",
            "--data",
            dir.path().to_str().unwrap(),
            "--thp2",
            dir.path().to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--drain-ms",
            "0",
        ])
        .env("INTERNAL_TOKEN", "01234567890123456789012345678901")
        .env("TOKEN_HISTORY_RPC", format!("http://{addr}"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !accepted.load(Ordering::SeqCst) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(accepted.load(Ordering::SeqCst));
    let start = Instant::now();
    Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    while child.try_wait().unwrap().is_none() && start.elapsed() < Duration::from_secs(3) {
        thread::sleep(Duration::from_millis(20));
    }
    let status = child.try_wait().unwrap().unwrap_or_else(|| {
        child.kill().unwrap();
        child.wait().unwrap()
    });
    assert!(
        status.success(),
        "shutdown exceeded deadline or failed: {status}"
    );
    server.join().unwrap();
}
