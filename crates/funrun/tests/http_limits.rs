//! The HTTP limits of v1 (deleted `functions-runtime/src/server.ts`): connection cap,
//! header timeout, request (body) timeout.
mod common;

use std::time::Duration;

use common::*;
use funrun::server::{HttpLimits, router_with, serve};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const TOKEN: &str = "test-token-test-token-test-token-test-token-";

async fn start(h: &Harness, limits: HttpLimits) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let app = router_with(h.engine.clone(), TOKEN, limits.request_timeout);
    tokio::spawn(serve(listener, app, limits, std::future::pending()));
    address
}

/// Reads until the end of the response head.
async fn read_head(stream: &mut TcpStream) -> String {
    let mut bytes = Vec::new();
    let mut byte = [0u8; 1];
    while !bytes.ends_with(b"\r\n\r\n") {
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut byte))
            .await
            .expect("response in time")
            .expect("read");
        if n == 0 {
            break;
        }
        bytes.push(byte[0]);
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

/// A health request on a keep-alive connection; returns the status line.
async fn health(stream: &mut TcpStream) -> String {
    stream
        .write_all(b"GET /health/live HTTP/1.1\r\nhost: x\r\n\r\n")
        .await
        .unwrap();
    let head = read_head(stream).await;
    let length: usize = head
        .lines()
        .find_map(|l| {
            l.to_ascii_lowercase()
                .strip_prefix("content-length: ")
                .map(|v| v.trim().parse().unwrap())
        })
        .unwrap_or(0);
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body).await.unwrap();
    head.lines().next().unwrap_or_default().to_string()
}

/// Whether the server closed the connection (EOF or reset) within `within`.
async fn closed(stream: &mut TcpStream, within: Duration) -> bool {
    let mut byte = [0u8; 1];
    match tokio::time::timeout(within, stream.read(&mut byte)).await {
        Ok(Ok(0)) | Ok(Err(_)) => true,
        Ok(Ok(_)) => false,
        Err(_) => false,
    }
}

#[test]
fn defaults_are_those_of_v1() {
    let limits = HttpLimits::default();
    assert_eq!(limits.max_connections, 64); // server.maxConnections
    assert_eq!(limits.request_timeout, Duration::from_secs(15)); // server.requestTimeout
    assert_eq!(limits.header_timeout, Duration::from_secs(10)); // server.headersTimeout
}

#[tokio::test]
async fn connections_beyond_the_cap_are_closed_at_once() {
    let h = Harness::new();
    let address = start(
        &h,
        HttpLimits {
            max_connections: 2,
            ..HttpLimits::default()
        },
    )
    .await;
    let mut first = TcpStream::connect(&address).await.unwrap();
    let mut second = TcpStream::connect(&address).await.unwrap();
    assert!(health(&mut first).await.contains(" 200 "));
    assert!(health(&mut second).await.contains(" 200 "));
    // Both stay open (keep-alive): a third connection is closed unanswered.
    let mut third = TcpStream::connect(&address).await.unwrap();
    let _ = third
        .write_all(b"GET /health/live HTTP/1.1\r\nhost: x\r\n\r\n")
        .await;
    assert!(closed(&mut third, Duration::from_secs(2)).await);
    // Once one closes, a new connection is served again.
    drop(first);
    let mut served = false;
    for _ in 0..50 {
        let mut next = TcpStream::connect(&address).await.unwrap();
        let _ = next
            .write_all(b"GET /health/live HTTP/1.1\r\nhost: x\r\n\r\n")
            .await;
        let head = read_head(&mut next).await;
        if head.contains(" 200 ") {
            served = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(served, "a freed slot is reused");
    assert!(health(&mut second).await.contains(" 200 "));
    h.close().await;
}

#[tokio::test]
async fn a_silent_connection_is_closed_after_the_header_timeout() {
    let h = Harness::new();
    let address = start(
        &h,
        HttpLimits {
            header_timeout: Duration::from_millis(300),
            ..HttpLimits::default()
        },
    )
    .await;
    let mut silent = TcpStream::connect(&address).await.unwrap();
    let _ = silent.write_all(b"GET /health/live HTTP/1.1\r\n").await;
    assert!(!closed(&mut silent, Duration::from_millis(100)).await);
    assert!(closed(&mut silent, Duration::from_secs(3)).await);
    h.close().await;
}

#[tokio::test]
async fn a_body_that_does_not_arrive_in_time_is_answered_408() {
    let h = Harness::new();
    let address = start(
        &h,
        HttpLimits {
            request_timeout: Duration::from_millis(300),
            ..HttpLimits::default()
        },
    )
    .await;
    let mut slow = TcpStream::connect(&address).await.unwrap();
    let head = format!(
        "PUT /v1/programs/slow HTTP/1.1\r\nhost: x\r\nauthorization: Bearer {TOKEN}\r\n\
         x-functions-account: alice\r\ncontent-type: application/json\r\ncontent-length: 1000\r\n\r\n{{\"code\":"
    );
    slow.write_all(head.as_bytes()).await.unwrap();
    let started = std::time::Instant::now();
    let response = read_head(&mut slow).await;
    assert!(response.starts_with("HTTP/1.1 408"), "{response}");
    assert!(started.elapsed() >= Duration::from_millis(250));
    assert!(
        response.to_ascii_lowercase().contains("connection: close"),
        "{response}"
    );
    let mut rest = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(2), slow.read_to_end(&mut rest)).await;
    let rest = String::from_utf8_lossy(&rest);
    assert!(rest.contains("request_timeout"), "{rest}");
    h.close().await;
}

/// A queued job written straight to the store (nothing runs it).
fn queued(h: &Harness, account: &str, id: &str) {
    let job = funrun::model::Job::queued(
        funrun::model::NewJob {
            account: account.into(),
            program: "p".into(),
            version: "v".into(),
            workflow: None,
            function: "main".into(),
            args: serde_json::json!(null),
            depth: 0,
            id: Some(id.into()),
            parent: None,
            on_complete: None,
            subscription: None,
            replay: None,
        },
        funrun::model::now_ms(),
    );
    h.db.tx(|s| s.put_job(&job)).unwrap();
}

#[tokio::test]
async fn held_reads_leave_the_other_calls_their_64_connections() {
    use funrun::exec_wait::{OPT_IN_HEADER, WaitLimits};
    let h = Harness::new();
    let wait = h.engine.options.wait;
    assert_eq!(wait, WaitLimits::default());
    // What `main` serves with: derived from the setting.
    let limits = HttpLimits::default().with_held_reads(wait);
    assert_eq!(limits.max_connections, 64 + wait.max_held);
    let address = start(&h, limits).await;
    // Every held slot in use (4 accounts x 4), each on its own connection.
    let mut held = Vec::new();
    for a in 0..wait.max_held / wait.max_held_per_account {
        let account = format!("acct{a}");
        for k in 0..wait.max_held_per_account {
            let id = format!("j{a}-{k}");
            queued(&h, &account, &id);
            let mut stream = TcpStream::connect(&address).await.unwrap();
            stream
                .write_all(
                    format!(
                        "GET /v1/executions/{id}?waitMs=10000 HTTP/1.1\r\nhost: x\r\n\
                         authorization: Bearer {TOKEN}\r\nx-functions-account: {account}\r\n\
                         {OPT_IN_HEADER}: 1\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            held.push(stream);
        }
    }
    for _ in 0..500 {
        if h.db.watchers().held() == wait.max_held {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(h.db.watchers().held(), wait.max_held);
    // 64 ordinary connections, all open at once, each served.
    let mut ordinary = Vec::new();
    for k in 0..64 {
        let mut stream = TcpStream::connect(&address).await.unwrap();
        assert!(
            health(&mut stream).await.contains(" 200 "),
            "connection {k}"
        );
        ordinary.push(stream);
    }
    // And not one more: the room of the held reads is exactly theirs.
    let mut extra = TcpStream::connect(&address).await.unwrap();
    let _ = extra
        .write_all(b"GET /health/live HTTP/1.1\r\nhost: x\r\n\r\n")
        .await;
    assert!(closed(&mut extra, Duration::from_secs(2)).await);
    for stream in &mut ordinary {
        assert!(health(stream).await.contains(" 200 "));
    }
    assert_eq!(h.db.watchers().held(), wait.max_held, "still held");
    drop(held);
    h.close().await;
}
