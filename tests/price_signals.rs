mod common;
use anyhow::Result;
use common::*;
use serde_json::json;
use std::sync::{Arc, Mutex};
use tiny_http::Method;
use token_history::{
    serve::{
        http::{HttpConfig, price_control, route},
        journal::Stream,
        query::now_ms,
    },
    thp2::Store,
};

#[test]
fn normalized_journal_operations_reach_the_separate_signal_api() -> Result<()> {
    let now = now_ms();
    let start = now - 20_000;
    let dir = fixture(&[row(1, true)])?;
    let mut stream = Stream::new(start);
    stream.initialize(dir.path())?;
    let shared = Arc::new(Mutex::new(stream));
    let cfg = HttpConfig {
        thp2_path: dir.path().into(),
        stream: shared.clone(),
        open: Default::default(),
        token: "test".into(),
        threads: 1,
        heartbeat_max_ms: 30_000,
    };
    let spec = json!({"scope":"global","mode":"rise","factor":2,"durationMs":15000});
    let lease = "/internal/v1/price-signals/leases/first";
    let (code, sub) = price_control(
        &cfg,
        &Method::Put,
        lease,
        spec.to_string().as_bytes(),
        start,
    );
    assert_eq!(code, 200);
    assert_eq!(sub["status"]["state"], "warming_up");
    assert_eq!(price_control(&cfg, &Method::Get, lease, b"", now).0, 405);
    let bad = json!({"scope":"global","mode":"rise","factor":1,"durationMs":15000});
    assert_eq!(
        price_control(&cfg, &Method::Put, lease, bad.to_string().as_bytes(), start).0,
        400
    );
    for (line, time, quote) in [
        (1, start + 15_000, 1),
        (2, start + 15_001, 2),
        (3, start + 15_002, 2),
    ] {
        let mut r = row(line, true);
        r["_liveLine"] = line.into();
        r["_receivedMs"] = time.into();
        r["timestamp"] = time.into();
        r["breakdown"][0]["quoteAmount"] = quote.into();
        shared
            .lock()
            .unwrap()
            .publish_row(&r, time / 3_600_000, time, 30_000)?;
    }
    let mut store = Store::open(dir.path())?;
    let (code, body) = route(
        &mut store,
        &cfg,
        false,
        "/internal/v1/price-signals/events",
        &Default::default(),
    );
    assert_eq!(code, 200);
    assert_eq!(body["items"].as_array().unwrap().len(), 1);
    assert_eq!(body["items"][0]["legs"][0]["proof"]["elapsedMs"], 1);
    assert_eq!(body["items"][0]["ruleId"], sub["ruleId"]);
    let volume = route(
        &mut store,
        &cfg,
        false,
        "/internal/v1/events",
        &Default::default(),
    )
    .1;
    assert_eq!(volume["items"].as_array().unwrap().len(), 3);
    assert!(volume["items"][0]["metric"].is_null());
    let mut broken = row(4, true);
    broken["_liveLine"] = 4.into();
    broken["_receivedMs"] = now.into();
    broken["timestamp"] = serde_json::Value::Null;
    shared
        .lock()
        .unwrap()
        .publish_row(&broken, now / 3_600_000, now, 30_000)?;
    let body = route(
        &mut store,
        &cfg,
        false,
        "/internal/v1/price-signals/events",
        &Default::default(),
    )
    .1;
    assert!(
        body["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|v| v["invalidated"] == true || v["type"] == "coverage_gap")
    );
    assert_eq!(body["gap"], false);
    assert_eq!(body["rules"][0]["warmingMints"], 1);
    assert_eq!(price_control(&cfg, &Method::Delete, lease, b"", now).0, 200);
    assert_eq!(
        shared.lock().unwrap().prices.events(0, 100, now, None)?["statistics"]["leases"],
        0
    );
    Ok(())
}

#[test]
fn http_leases_require_auth_and_keep_hosted_queries_read_only() -> Result<()> {
    use std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        sync::atomic::{AtomicBool, Ordering},
        thread,
        time::Duration,
    };
    let dir = fixture(&[row(1, true)])?;
    let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
    let address = format!("127.0.0.1:{port}");
    let cfg = HttpConfig {
        thp2_path: dir.path().into(),
        stream: Arc::new(Mutex::new(Stream::default())),
        open: Default::default(),
        token: "test-price-wire".into(),
        threads: 1,
        heartbeat_max_ms: 30_000,
    };
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = stop.clone();
    let addr = address.clone();
    struct Stop(Arc<AtomicBool>, Option<thread::JoinHandle<()>>);
    impl Drop for Stop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
            if let Some(h) = self.1.take() {
                h.join().unwrap();
            }
        }
    }
    let _guard = Stop(
        stop,
        Some(thread::spawn(move || {
            token_history::serve::http::serve(&addr, cfg, stopped, Arc::new(AtomicBool::new(false)))
                .unwrap()
        })),
    );
    for _ in 0..100 {
        if TcpStream::connect(&address).is_ok() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    let send = |method: &str, path: &str, extra: &str, body: &str| -> Result<String> {
        let mut socket = TcpStream::connect(&address)?;
        socket.set_read_timeout(Some(Duration::from_secs(3)))?;
        write!(
            socket,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra}\r\n{body}",
            body.len()
        )?;
        let mut text = String::new();
        socket.read_to_string(&mut text)?;
        Ok(text)
    };
    let path = "/internal/v1/price-signals/leases/wire";
    let body = r#"{"scope":"global","mode":"both","factor":11,"durationMs":15000}"#;
    assert!(send("PUT", path, "", body)?.starts_with("HTTP/1.1 401"));
    let auth = "Authorization: Bearer test-price-wire\r\n";
    assert!(
        send(
            "PUT",
            path,
            &format!("{auth}X-Functions-Query: 1\r\n"),
            body
        )?
        .starts_with("HTTP/1.1 403")
    );
    let response = send("PUT", path, auth, body)?;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.contains("warming_up"));
    assert!(send("DELETE", path, auth, "")?.starts_with("HTTP/1.1 200"));
    let batch_path = "/internal/v1/price-signals/leases/batch";
    let batch=json!({"leases":[{"id":"batch-wire","rule":serde_json::from_str::<serde_json::Value>(body)?}]}).to_string();
    assert!(send("POST", batch_path, "", &batch)?.starts_with("HTTP/1.1 401"));
    assert!(
        send(
            "POST",
            batch_path,
            &format!("{auth}X-Functions-Query: 1\r\n"),
            &batch
        )?
        .starts_with("HTTP/1.1 403")
    );
    assert!(send("POST", batch_path, auth, &batch)?.starts_with("HTTP/1.1 200"));
    assert!(
        send(
            "POST",
            "/internal/v1/price-signals/leases/release",
            auth,
            r#"{"ids":["batch-wire"]}"#
        )?
        .starts_with("HTTP/1.1 200")
    );
    Ok(())
}

#[test]
fn batch_leases_are_bounded_and_return_individual_errors() -> Result<()> {
    let now = now_ms();
    let dir = fixture(&[row(1, true)])?;
    let cfg = HttpConfig {
        thp2_path: dir.path().into(),
        stream: Arc::new(Mutex::new(Stream::new(now))),
        open: Default::default(),
        token: "test".into(),
        threads: 1,
        heartbeat_max_ms: 30_000,
    };
    let spec = json!({"scope":"global","mode":"rise","factor":2,"durationMs":15000});
    let path = "/internal/v1/price-signals/leases/batch";
    let request = |body: serde_json::Value| {
        price_control(&cfg, &Method::Post, path, body.to_string().as_bytes(), now)
    };
    let (code, body) = request(
        json!({"leases":[{"id":"a","rule":spec},{"id":"b","rule":spec},{"id":"bad/id","rule":spec}]}),
    );
    assert_eq!(code, 200);
    assert_eq!(
        body["results"][0]["body"]["ruleId"],
        body["results"][1]["body"]["ruleId"]
    );
    assert_eq!(body["results"][2]["status"], 400);
    let conflicting = json!({"scope":"global","mode":"fall","factor":2,"durationMs":15000});
    assert_eq!(
        request(json!({"leases":[{"id":"a","rule":conflicting}]})).1["results"][0]["status"],
        409
    );
    assert_eq!(request(json!({"leases":[]})).0, 400);
    assert_eq!(request(json!({"leases":(0..257).map(|i|json!({"id":format!("overflow{i}"),"rule":spec})).collect::<Vec<_>>()})).0,400);
    assert_eq!(
        price_control(&cfg, &Method::Post, path, &vec![b' '; 131073], now).0,
        413
    );
    let prices = cfg.stream.lock().unwrap().prices.clone();
    assert_eq!(prices.events(0, 10, now, None)?["statistics"]["leases"], 2);
    let release = "/internal/v1/price-signals/leases/release";
    assert_eq!(
        price_control(&cfg, &Method::Post, release, br#"{"ids":["a","b"]}"#, now).0,
        200
    );
    let stats = prices.events(0, 10, now, None)?;
    assert_eq!(stats["statistics"]["leases"], 0);
    assert_eq!(stats["statistics"]["rules"], 0);
    Ok(())
}
