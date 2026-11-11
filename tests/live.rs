use anyhow::Result;
use serde_json::json;
use std::{
    fs,
    io::Read,
    net::TcpListener,
    process::{Command, Stdio},
    time::Duration,
};

#[test]
fn one_live_connection_survives_materialization_and_duplicate_start_is_rejected() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::create_dir(dir.path().join("live"))?;
    fs::write(dir.path().join("live/retention_days"), "0")?;
    let now = token_history::serve::query::now_ms();
    let hour = now.div_euclid(3_600_000);
    fs::write(
        dir.path().join("live/handoff_ms"),
        (hour * 3_600_000).to_string(),
    )?;
    let init = Command::new(env!("CARGO_BIN_EXE_history2"))
        .arg("live")
        .arg(dir.path())
        .args(["--max-seconds", "0"])
        .output()?;
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    for h in (hour.div_euclid(24) * 24)..hour {
        db.execute(
            "INSERT INTO hours(hour,name,rows,blocks,data_bytes,sig_bytes,receipt) VALUES(?1,?2,0,0,0,0,'{}')",
            rusqlite::params![h, token_history::thp2::hour_name(h * 3_600_000)],
        )?;
    }
    drop(db);
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let url = format!("ws://{}", listener.local_addr()?);
    let (connected_tx, connected_rx) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || -> Result<()> {
        let (socket, _) = listener.accept()?;
        socket.set_read_timeout(Some(Duration::from_secs(10)))?;
        let mut ws = tungstenite::accept(socket)?;
        let row = json!({"pool":"pump","mint":"test","timestamp":now,"action":"buy"});
        ws.send(tungstenite::Message::Text(
            json!([row.clone(), row]).to_string().into(),
        ))?;
        connected_tx.send(())?;
        let _ = ws.read();
        listener.set_nonblocking(true)?;
        assert!(
            listener.accept().is_err(),
            "a second WSS connection was opened"
        );
        Ok(())
    });
    let child = Command::new(env!("CARGO_BIN_EXE_history2"))
        .arg("live")
        .arg(dir.path())
        .args(["--url", &url, "--max-seconds", "3"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    connected_rx.recv_timeout(Duration::from_secs(10))?;
    let children = fs::read_to_string(format!("/proc/{0}/task/{0}/children", child.id()))?;
    let writer_pid = children
        .split_whitespace()
        .next()
        .expect("separate materializer")
        .to_string();
    let duplicate = Command::new(env!("CARGO_BIN_EXE_history2"))
        .arg("live")
        .arg(dir.path())
        .args(["--url", &url, "--max-seconds", "0"])
        .output()?;
    assert!(!duplicate.status.success());
    assert!(String::from_utf8_lossy(&duplicate.stderr).contains("another live ingester"));
    let out = child.wait_with_output()?;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let totals: serde_json::Value = serde_json::from_slice(&out.stdout)?;
    assert_eq!(totals["kept"], 1);
    assert_eq!(totals["duplicates"], 1);
    assert!(!std::path::Path::new(&format!("/proc/{writer_pid}")).exists());
    server.join().unwrap()?;
    let path = dir.path().join("live").join(format!(
        "{}.jsonl.zst",
        token_history::thp2::hour_name(hour * 3_600_000)
    ));
    let mut raw = String::new();
    zstd::stream::read::Decoder::new(fs::File::open(path)?)?.read_to_string(&mut raw)?;
    assert_eq!(raw.lines().count(), 1);
    assert!(dir.path().join("live/history_status.json").exists());
    Ok(())
}
