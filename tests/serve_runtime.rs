mod common;
use anyhow::Result;
use common::*;
use serde_json::json;
use std::{
    fs::{self, OpenOptions},
    io::Write,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use token_history::serve::{
    http::{HttpConfig, route},
    journal::{Stream, journal_files},
    query::now_ms,
};
use token_history::thp2::Store;
fn live(line: u64, now: i64) -> serde_json::Value {
    let mut r = row(line, true);
    r.as_object_mut().unwrap().remove("_archiveLine");
    r["_liveLine"] = line.into();
    r["timestamp"] = now.into();
    r["_receivedMs"] = now.into();
    r
}
fn frame(rows: &[serde_json::Value]) -> Vec<u8> {
    zstd::stream::encode_all(
        rows.iter()
            .map(|r| format!("{r}\n"))
            .collect::<String>()
            .as_bytes(),
        0,
    )
    .unwrap()
}
#[test]
fn live_publication_restart_partial_frame_and_signature_expiry() -> Result<()> {
    let now = now_ms();
    let dir = fixture(&[row(1, true)])?;
    let path = dir.path().join(format!(
        "live/{}.jsonl.zst",
        token_history::thp2::hour_name(now)
    ));
    let old = frame(&[live(1, now - 10)]);
    fs::write(&path, old)?;
    let mut creation = live(2, now);
    creation["action"] = "create".into();
    creation["breakdown"] = json!([]);
    let appended = frame(&[creation, live(3, now)]);
    let split = appended.len() / 2;
    OpenOptions::new()
        .append(true)
        .open(&path)?
        .write_all(&appended[..split])?;
    let mut stream = Stream::new(now);
    stream.initialize(dir.path())?;
    stream.tick(dir.path(), 30_000)?;
    assert!(
        stream.events(0, 100, now)["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    OpenOptions::new()
        .append(true)
        .open(&path)?
        .write_all(&appended[split..])?;
    stream.tick(dir.path(), 30_000)?;
    let result = stream.events(0, 100, now);
    assert_eq!(result["items"].as_array().unwrap().len(), 1);
    assert_eq!(result["items"][0]["cumulativeQuoteRawAfter"], "1250000000");
    assert_eq!(result["items"][0]["sinceCreationComplete"], true);
    stream.tick(dir.path(), 30_000)?;
    assert_eq!(stream.events(0, 100, now), result);
    assert!(stream.events(0, 100, now + 4 * 3_600_000)["items"][0]["signature"].is_null());
    let head = result["headSeq"].as_i64().unwrap();
    let mut restarted = Stream::new(now + 1);
    restarted.initialize(dir.path())?;
    restarted.tick(dir.path(), 30_000)?;
    assert!(
        restarted.events(head, 100, now + 1)["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(restarted.events(head, 100, now + 1)["gap"], true);
    Ok(())
}
#[test]
fn gaps_rewrites_and_untracked_tokens_never_fire_complete_signals() -> Result<()> {
    let now = now_ms();
    let dir = fixture(&[row(1, true)])?;
    let mut stream = Stream::new(now - 1);
    stream.initialize(dir.path())?;
    stream.publish_row(&live(1, now), now / 3_600_000, now, 30_000)?;
    assert_eq!(
        stream.events(0, 10, now)["items"][0]["sinceCreationComplete"],
        false
    );
    let mut c = live(2, now);
    c["action"] = "create".into();
    c["breakdown"] = json!([]);
    stream.publish_row(&c, now / 3_600_000, now, 30_000)?;
    stream.publish_row(&live(3, now), now / 3_600_000, now, 30_000)?;
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    db.execute(
        "INSERT INTO gaps VALUES(?1,?2,'disconnect')",
        [now, now + 1],
    )?;
    drop(db);
    stream.tick(dir.path(), 30_000)?;
    assert_eq!(
        stream.events(0, 10, now)["items"][1]["sinceCreationComplete"],
        false
    );
    let path = dir.path().join(format!(
        "live/{}.jsonl.zst",
        token_history::thp2::hour_name(now)
    ));
    fs::write(&path, frame(&[live(4, now)]))?;
    stream.tick(dir.path(), 30_000)?;
    let head = stream.events(0, 10, now)["headSeq"].clone();
    fs::write(path.with_extension("new"), frame(&[live(4, now)]))?;
    fs::rename(path.with_extension("new"), path)?;
    stream.tick(dir.path(), 30_000)?;
    assert_eq!(stream.events(0, 10, now)["headSeq"], head);
    assert!(stream.losses > 0);
    Ok(())
}
#[test]
fn sealed_journal_wins_and_readiness_requires_collector() -> Result<()> {
    let dir = fixture(&[row(1, true)])?;
    fs::write(dir.path().join("live/a.jsonl.zst"), b"ignored")?;
    fs::write(dir.path().join("live/sealed/a.jsonl.zst"), frame(&[]))?;
    assert!(
        journal_files(dir.path())?[0]
            .1
            .to_str()
            .unwrap()
            .contains("sealed")
    );
    let stream = Arc::new(Mutex::new(Stream::default()));
    stream.lock().unwrap().initialize(dir.path())?;
    let cfg = HttpConfig {
        thp2_path: dir.path().into(),
        stream,
        open: Default::default(),
        token: String::new(),
        threads: 1,
        heartbeat_max_ms: 30_000,
    };
    let mut store = Store::snapshot(dir.path())?;
    assert_eq!(
        route(
            &mut store,
            &cfg,
            false,
            "/health/ready",
            &Default::default()
        )
        .0,
        200
    );
    assert_eq!(
        route(
            &mut store,
            &cfg,
            false,
            &format!("/internal/v1/tokens/{MINT}/operations"),
            &params()
        )
        .0,
        200
    );
    fs::write(dir.path().join("live/last_rx"), "0")?;
    assert_eq!(
        route(
            &mut store,
            &cfg,
            false,
            "/health/ready",
            &Default::default()
        )
        .0,
        503
    );
    Ok(())
}
#[test]
fn process_runs_read_only_and_shuts_down_without_network_dependencies() -> Result<()> {
    let dir = fixture(&[row(1, true)])?;
    let mut child = Command::new(env!("CARGO_BIN_EXE_token-api"))
        .args([
            "run",
            "--thp2",
            dir.path().to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--drain-ms",
            "0",
        ])
        .env("INTERNAL_TOKEN", "01234567890123456789012345678901")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    // The SIGTERM handler is installed before the "listening" line: wait for
    // that line instead of a fixed delay, then keep draining stderr.
    let stderr = child.stderr.take().expect("piped stderr");
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut lines = Vec::new();
        for line in std::io::BufRead::lines(std::io::BufReader::new(stderr)) {
            let Ok(line) = line else { break };
            if line.contains("\"listening\"") {
                let _ = ready_tx.send(());
            }
            lines.push(line);
        }
        lines.join("\n")
    });
    let listening = ready_rx.recv_timeout(Duration::from_secs(10)).is_ok();
    if !listening {
        child.kill()?;
    }
    let start = Instant::now();
    Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()?;
    while child.try_wait()?.is_none() && start.elapsed() < Duration::from_secs(3) {
        std::thread::sleep(Duration::from_millis(20));
    }
    if child.try_wait()?.is_none() {
        child.kill()?;
    }
    let status = child.wait()?;
    let stderr = reader.join().expect("stderr reader");
    assert!(listening, "no listening line within 10 s: {stderr}");
    assert!(status.success(), "{stderr}");
    assert!(!dir.path().join("serve.sqlite").exists());
    Ok(())
}

#[test]
fn bounded_ring_reports_loss_and_bad_frames_publish_nothing() -> Result<()> {
    let now = now_ms();
    let mut stream = Stream::new(now);
    for i in 0..10_001 {
        stream.publish_row(&live(i, now), now / 3_600_000, now, 30_000)?;
    }
    let all = stream.events(now * 1000, 20_000, now);
    assert_eq!(all["items"].as_array().unwrap().len(), 10_000);
    assert_eq!(all["gap"], true);
    assert_eq!(all["oldestSeq"], now * 1000 + 2);
    let dir = fixture(&[row(1, true)])?;
    let mut stream = Stream::new(now);
    stream.initialize(dir.path())?;
    let raw = format!("{}\ninvalid json\n", live(0, now));
    fs::write(
        dir.path().join(format!(
            "live/{}.jsonl.zst",
            token_history::thp2::hour_name(now)
        )),
        zstd::stream::encode_all(raw.as_bytes(), 0)?,
    )?;
    assert!(stream.tick(dir.path(), 30_000).is_err());
    assert!(
        stream.events(0, 10, now)["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(stream.error.is_some());
    Ok(())
}

#[test]
fn late_live_row_uses_its_journal_hour_for_identity() -> Result<()> {
    let now = now_ms();
    let mut stream = Stream::new(now);
    let mut r = live(7, now);
    r["timestamp"] = (now - 2 * 3_600_000).into();
    stream.publish_row(&r, now / 3_600_000, now, 30_000)?;
    let events = stream.events(0, 1, now);
    assert_eq!(
        events["items"][0]["order"]["ord"],
        format!("{}:7:0", now / 3_600_000)
    );
    assert!(events["items"][0]["signature"].is_string());
    Ok(())
}

#[test]
fn pool_events_share_the_sequence_and_stay_out_of_the_trade_page() -> Result<()> {
    use token_history::serve::journal::Filter;
    let now = now_ms();
    let mut stream = Stream::new(now - 1);
    let hour = now / 3_600_000;
    let mut remove = live(2, now);
    remove["action"] = "remove".into();
    remove["breakdown"] =
        json!([{"action":"remove","trader":WALLET,"tokenAmount":500.25,"quoteAmount":0.5}]);
    remove["tokensInPool"] = json!(206900000.5);
    remove["quoteInPool"] = json!(84.99);
    let mut migrate = live(4, now);
    migrate["action"] = "migrate".into();
    migrate["poolId"] = QUOTE.into();
    migrate.as_object_mut().unwrap().remove("breakdown");
    for r in [live(1, now), remove, live(3, now), migrate] {
        stream.publish_row(&r, hour, now, 30_000)?;
    }
    let seqs = |v: &serde_json::Value| -> Vec<i64> {
        v["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["publishSeq"].as_i64().unwrap())
            .collect()
    };
    let start = (now - 1) * 1000;
    // Contract-2 readers: trades only, in their shape.
    let trades = stream.events(0, 10, now);
    assert_eq!(seqs(&trades), vec![start + 1, start + 3]);
    assert!(
        trades["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|i| i.get("type").is_none())
    );
    let all = stream.page(0, 10, now, Some(Filter::All));
    assert_eq!(seqs(&all), (1..=4).map(|i| start + i).collect::<Vec<_>>());
    let pool = stream.page(0, 10, now, Some(Filter::Pool));
    assert_eq!(seqs(&pool), vec![start + 2, start + 4]);
    assert_eq!(pool["scannedSeq"], start + 4);
    assert_eq!(pool["oldestSeq"], start + 1);
    let r = &pool["items"][0];
    assert_eq!(
        (r["type"].clone(), r["kind"].clone(), r["code"].clone()),
        (json!("poolEvent"), json!("remove"), json!(4))
    );
    assert_eq!(r["trader"], WALLET);
    assert_eq!(r["token"]["raw"], "500250000");
    assert_eq!(r["quote"]["raw"], "500000000");
    assert_eq!(r["order"]["ord"], format!("{hour}:2:65535"));
    assert_eq!(r["market"]["tokenReserveRaw"], "206900000500000");
    assert_eq!(r["market"]["quoteReserveRaw"], "84990000000");
    let m = &pool["items"][1];
    assert_eq!(
        (m["kind"].clone(), m["pool"].clone()),
        (json!("migrate"), json!(QUOTE))
    );
    assert_eq!(
        (m["trader"].clone(), m["token"]["raw"].clone()),
        (json!(null), json!("0"))
    );
    // A full filtered page resumes after its last item.
    let first = stream.page(0, 1, now, Some(Filter::Pool));
    assert_eq!(first["scannedSeq"], start + 2);
    assert_eq!(
        seqs(&stream.page(start + 2, 1, now, Some(Filter::Pool))),
        vec![start + 4]
    );
    // A liquidity change is not a lost trade: volume totals stay complete.
    assert_eq!(stream.losses, 0);
    let mut created = Stream::new(now - 1);
    let mut c = live(1, now);
    c["action"] = "create".into();
    c["breakdown"] = json!([]);
    created.publish_row(&c, hour, now, 30_000)?;
    let mut remove = live(2, now);
    remove["action"] = "remove".into();
    remove["breakdown"] =
        json!([{"action":"remove","trader":WALLET,"tokenAmount":1.0,"quoteAmount":0.5}]);
    created.publish_row(&remove, hour, now, 30_000)?;
    created.publish_row(&live(3, now), hour, now, 30_000)?;
    assert_eq!(
        created.events(0, 10, now)["items"][0]["sinceCreationComplete"],
        true
    );
    assert_eq!(created.losses, 0);
    Ok(())
}
