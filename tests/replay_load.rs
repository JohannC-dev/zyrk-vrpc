//! Replays under load on the real HTTP server: slow preparations (3 s each)
//! run on the replay pool, never on the HTTP threads. Many clients hammering
//! the replay routes get 200, 503 replay_preparing or 429 replay_busy at
//! once, and live reads keep a low latency.
mod common;
use anyhow::Result;
use common::*;
use serde_json::Value;
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use token_history::serve::{
    http::{HttpConfig, serve},
    journal::Stream,
    replay,
};

fn archive() -> Vec<Value> {
    let text = include_str!("../src/bin/history2/testdata/archive-2026-11-06-22.jsonl");
    text.lines()
        .map(|l| {
            let v: Value = serde_json::from_str(l).unwrap();
            let line = v["line"].as_u64().unwrap();
            let mut row = v["row"].clone();
            for k in token_history::pumpapi::OMIT_V2 {
                row.as_object_mut().unwrap().remove(*k);
            }
            row["_archiveLine"] = line.into();
            row["timestamp"] = (START + line as i64).into();
            row
        })
        .filter(|r: &Value| r["mint"].is_string())
        .collect()
}

/// The shared fixtures this file does not need.
#[allow(dead_code)]
fn unused() -> (Value, [&'static str; 3]) {
    (row(1, true), [MINT, WALLET, QUOTE])
}

const TOKEN: &str = "replay-load";

/// One GET: (status, latency, body).
fn get(address: &str, path: &str) -> Result<(u16, Duration, String)> {
    let t0 = Instant::now();
    let mut socket = TcpStream::connect(address)?;
    socket.set_read_timeout(Some(Duration::from_secs(10)))?;
    write!(
        socket,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAuthorization: Bearer {TOKEN}\r\n\r\n"
    )?;
    let mut text = String::new();
    socket.read_to_string(&mut text)?;
    let status = text
        .split(' ')
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body = text.split_once("\r\n\r\n").map_or("", |x| x.1).to_owned();
    Ok((status, t0.elapsed(), body))
}

fn percentile(v: &mut [Duration], q: f64) -> Duration {
    v.sort();
    v[((v.len() as f64 - 1.0) * q).round() as usize]
}

#[test]
fn slow_preparations_never_hold_http_threads() -> Result<()> {
    // A few seconds in CI; REPLAY_LOAD_SECS for a longer flood by hand.
    let run_for = Duration::from_secs(
        std::env::var("REPLAY_LOAD_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(3),
    );
    replay::PREPARE_DELAY_MS.store(1500, Ordering::Relaxed);
    let rows = archive();
    let mut mints: Vec<String> = rows
        .iter()
        .filter_map(|r| r["mint"].as_str().map(str::to_owned))
        .collect();
    mints.sort();
    mints.dedup();
    let dir = fixture(&rows)?;
    let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
    let address = format!("127.0.0.1:{port}");
    let cfg = HttpConfig {
        thp2_path: dir.path().into(),
        stream: Arc::new(Mutex::new(Stream::default())),
        open: Default::default(),
        token: TOKEN.into(),
        threads: 4,
        heartbeat_max_ms: 30_000,
    };
    let stop = Arc::new(AtomicBool::new(false));
    struct Stop(Arc<AtomicBool>, Option<thread::JoinHandle<()>>);
    impl Drop for Stop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
            if let Some(h) = self.1.take() {
                h.join().unwrap();
            }
        }
    }
    let _server = {
        let (stop, addr) = (stop.clone(), address.clone());
        Stop(
            stop.clone(),
            Some(thread::spawn(move || {
                serve(&addr, cfg, stop, Arc::new(AtomicBool::new(false))).unwrap()
            })),
        )
    };
    for _ in 0..200 {
        if TcpStream::connect(&address).is_ok() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    let window = format!("since_ms={START}&until_ms={}", START + 3_600_000);
    let some = mints[..3].join(",");
    // Replay requests: every token, a token set, single tokens (more hours
    // than the queue holds), price replays of the set.
    let mut replays: Vec<String> = vec![
        format!("/internal/v1/replay/events?{window}"),
        format!("/internal/v1/replay/events?{window}&mints={some}&limit=5"),
        format!(
            "/internal/v1/replay/price-signals?{window}&mints={some}&mode=both&factor=1.01&duration_ms=15000"
        ),
        format!(
            "/internal/v1/replay/price-signals?{window}&mints={some}&mode=rise&factor=1.5&duration_ms=60000"
        ),
    ];
    for m in &mints {
        replays.push(format!("/internal/v1/replay/events?{window}&mints={m}"));
    }
    let live = [
        format!(
            "/internal/v1/tokens/{}/operations?{window}&limit=50",
            mints[0]
        ),
        "/internal/v1/events?after_seq=0&limit=100".to_owned(),
        "/health/ready".to_owned(),
    ];
    let t0 = Instant::now();
    let replay_results = Arc::new(Mutex::new(Vec::<(String, u16, Duration)>::new()));
    let live_results = Arc::new(Mutex::new(Vec::<(String, u16, Duration)>::new()));
    let mut clients = Vec::new();
    for c in 0..10 {
        let (address, replays, out) = (address.clone(), replays.clone(), replay_results.clone());
        clients.push(thread::spawn(move || {
            let mut i = c;
            while t0.elapsed() < run_for {
                let path = &replays[i % replays.len()];
                i += 1;
                let (status, took, _) = get(&address, path).unwrap();
                out.lock().unwrap().push((path.clone(), status, took));
                thread::sleep(Duration::from_millis(20));
            }
        }));
    }
    for c in 0..3 {
        let (address, live, out) = (address.clone(), live.clone(), live_results.clone());
        clients.push(thread::spawn(move || {
            let mut i = c;
            while t0.elapsed() < run_for {
                let path = &live[i % live.len()];
                i += 1;
                let (status, took, _) = get(&address, path).unwrap();
                out.lock().unwrap().push((path.clone(), status, took));
                thread::sleep(Duration::from_millis(5));
            }
        }));
    }
    for c in clients {
        c.join().unwrap();
    }
    let replay_results = replay_results.lock().unwrap().clone();
    let live_results = live_results.lock().unwrap().clone();
    let count = |s: u16| replay_results.iter().filter(|r| r.1 == s).count();
    let mut replay_lat: Vec<Duration> = replay_results.iter().map(|r| r.2).collect();
    let mut live_lat: Vec<Duration> = live_results.iter().map(|r| r.2).collect();
    let (rp50, rp99, rmax) = (
        percentile(&mut replay_lat, 0.5),
        percentile(&mut replay_lat, 0.99),
        percentile(&mut replay_lat, 1.0),
    );
    let (lp50, lp99, lmax) = (
        percentile(&mut live_lat, 0.5),
        percentile(&mut live_lat, 0.99),
        percentile(&mut live_lat, 1.0),
    );
    eprintln!(
        "replay requests: {} (200: {}, 503: {}, 429: {}), p50 {rp50:?} p99 {rp99:?} max {rmax:?}; \
         live reads: {} p50 {lp50:?} p99 {lp99:?} max {lmax:?}",
        replay_results.len(),
        count(200),
        count(503),
        count(429),
        live_results.len(),
    );
    for (path, status, _) in &replay_results {
        assert!(matches!(status, 200 | 429 | 503), "{status} {path}");
    }
    assert!(count(503) > 0 && count(429) > 0, "the pool was not loaded");
    assert!(
        rmax < Duration::from_secs(1),
        "a replay request waited {rmax:?}"
    );
    assert!(lp99 < Duration::from_millis(300), "live p99 {lp99:?}");
    let ops = live_results
        .iter()
        .filter(|r| r.0.contains("/operations"))
        .collect::<Vec<_>>();
    assert!(!ops.is_empty() && ops.iter().all(|r| r.1 == 200));
    // Once the flood stops, every token and the price replay complete.
    for path in [&replays[0], &replays[2]] {
        let started = Instant::now();
        loop {
            let (status, took, body) = get(&address, path)?;
            assert!(took < Duration::from_secs(1));
            if status == 200 {
                let v: Value = serde_json::from_str(&body)?;
                let items = v["items"].as_array().unwrap();
                assert!(path.contains("price") || !items.is_empty(), "{path}");
                break;
            }
            assert!(matches!(status, 429 | 503), "{status}: {body}");
            assert!(started.elapsed() < Duration::from_secs(120), "{path}");
            thread::sleep(Duration::from_millis(200));
        }
    }
    Ok(())
}
