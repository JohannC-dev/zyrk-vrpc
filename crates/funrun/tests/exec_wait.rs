//! Held reads of executions (`crate::exec_wait`): `GET /v1/executions/{id}
//! ?waitMs=` and `POST /v1/executions/wait`, over a real socket served with
//! funrun's HTTP limits.
mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use funrun::exec_wait::{OPT_IN_HEADER, WAITED_HEADER, WaitLimits};
use funrun::model::{Job, JobStatus, NewJob, now_ms};
use funrun::server::{HttpLimits, router_with, serve};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TOKEN: &str = "test-token-test-token-test-token-test-token-";

struct Server {
    url: String,
    address: String,
    client: reqwest::Client,
}

async fn start(h: &Harness) -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let limits = HttpLimits {
        // Room for the thousands of held reads of `one_change_wakes_only_its_waiters`.
        max_connections: 4096,
        ..HttpLimits::default()
    };
    let app = router_with(h.engine.clone(), TOKEN, limits.request_timeout);
    tokio::spawn(serve(listener, app, limits, std::future::pending()));
    Server {
        url: format!("http://{address}"),
        address,
        client: reqwest::Client::builder()
            .pool_max_idle_per_host(0)
            .build()
            .unwrap(),
    }
}

struct Answer {
    status: u16,
    waited: bool,
    headers: Vec<String>,
    body: Value,
    took: Duration,
}

impl Server {
    async fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        account: &str,
        opt_in: bool,
    ) -> Answer {
        let started = Instant::now();
        let mut request = self
            .client
            .request(method.parse().unwrap(), format!("{}{path}", self.url))
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-functions-account", account);
        if opt_in {
            request = request.header(OPT_IN_HEADER, "1");
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        let waited = response.headers().get(WAITED_HEADER).is_some();
        let mut headers: Vec<String> = response
            .headers()
            .iter()
            .filter(|(name, _)| *name != "date")
            .map(|(name, value)| format!("{name}: {}", value.to_str().unwrap()))
            .collect();
        headers.sort();
        let text = response.text().await.unwrap();
        Answer {
            status,
            waited,
            headers,
            body: serde_json::from_str(&text).unwrap_or(Value::String(text)),
            took: started.elapsed(),
        }
    }

    async fn get(&self, id: &str, query: &str) -> Answer {
        self.call(
            "GET",
            &format!("/v1/executions/{id}{query}"),
            None,
            "alice",
            true,
        )
        .await
    }
}

/// A queued job written straight to the store (nothing runs it).
fn queued(h: &Harness, account: &str, id: &str) -> Job {
    let job = Job::queued(
        NewJob {
            account: account.into(),
            program: "p".into(),
            version: "v".into(),
            workflow: None,
            function: "main".into(),
            args: json!(null),
            depth: 0,
            id: Some(id.into()),
            parent: None,
            on_complete: None,
            subscription: None,
            replay: None,
        },
        now_ms(),
    );
    h.db.tx(|s| s.put_job(&job)).unwrap();
    job
}

/// Changes a stored job the way the engine would.
fn set(h: &Harness, account: &str, id: &str, change: impl FnOnce(&mut Job)) {
    h.db.tx(|s| {
        let mut job = s.job(account, id)?.unwrap();
        change(&mut job);
        s.put_job(&job)
    })
    .unwrap();
}

/// Up to 10 s: 2000 waiters register in well under a second, except on a
/// loaded CI runner (1892 of 2000 after 2.5 s seen).
async fn until_held(h: &Harness, n: usize) {
    for _ in 0..2000 {
        if h.db.watchers().held() == n {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("expected {n} held, got {}", h.db.watchers().held());
}

#[tokio::test]
async fn without_the_parameter_or_the_opt_in_the_answer_is_unchanged() {
    let h = Harness::new();
    let server = start(&h).await;
    queued(&h, "alice", "j1");
    let plain = server
        .call("GET", "/v1/executions/j1", None, "alice", false)
        .await;
    let opted_in = server.get("j1", "").await;
    let not_opted_in = server
        .call("GET", "/v1/executions/j1?waitMs=5000", None, "alice", false)
        .await;
    for other in [&opted_in, &not_opted_in] {
        assert_eq!(other.status, plain.status);
        assert_eq!(other.headers, plain.headers);
        assert_eq!(other.body, plain.body);
        assert!(other.took < Duration::from_secs(1));
    }
    assert!(!plain.waited);
    assert_eq!(
        plain.headers,
        [
            "cache-control: no-store".to_string(),
            format!("content-length: {}", plain.body.to_string().len()),
            "content-type: application/json".into(),
        ]
    );
    // Malformed values hold nothing either.
    for query in ["?waitMs=", "?waitMs=-5", "?waitMs=x"] {
        let answer = server.get("j1", query).await;
        assert!(!answer.waited && answer.took < Duration::from_secs(1));
    }
    // Unknown id: today's 404.
    let missing = server.get("nope", "?waitMs=5000").await;
    assert_eq!(missing.status, 404);
    assert_eq!(missing.body, json!({"error": "execution_not_found"}));
    assert_eq!(h.db.watchers().held(), 0);
}

#[tokio::test]
async fn a_settled_execution_answers_at_once() {
    let h = Harness::new();
    let server = start(&h).await;
    for (id, status) in [
        ("s", JobStatus::Succeeded),
        ("f", JobStatus::Failed),
        ("c", JobStatus::Cancelled),
        ("e", JobStatus::Expired),
        ("a", JobStatus::Acknowledged),
        ("n", JobStatus::Continued),
    ] {
        queued(&h, "alice", id);
        set(&h, "alice", id, |j| {
            j.status = status;
            if status == JobStatus::Continued {
                j.next_execution_id = Some("next".into());
            }
        });
        let answer = server.get(id, "?waitMs=10000").await;
        assert_eq!(answer.status, 200);
        assert_eq!(answer.body["status"], status.as_str());
        assert!(answer.took < Duration::from_millis(500), "{id}");
        assert!(answer.waited);
    }
}

#[tokio::test]
async fn each_settling_change_wakes_the_held_read() {
    let h = Harness::new();
    let server = Arc::new(start(&h).await);
    let changes: [(&str, JobStatus); 4] = [
        ("succeeded", JobStatus::Succeeded),
        ("failed", JobStatus::Failed),
        ("cancelled", JobStatus::Cancelled),
        ("continued", JobStatus::Continued),
    ];
    for (id, status) in changes {
        queued(&h, "alice", id);
        let s = server.clone();
        let held = tokio::spawn(async move { s.get(id, "?waitMs=10000").await });
        until_held(&h, 1).await;
        // A change that settles nothing keeps it held.
        set(&h, "alice", id, |j| j.status = JobStatus::Running);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!held.is_finished(), "{id}: woken by running");
        let changed = Instant::now();
        set(&h, "alice", id, |j| {
            j.status = status;
            if status == JobStatus::Continued {
                j.next_execution_id = Some("next".into());
            }
        });
        let answer = held.await.unwrap();
        assert_eq!(answer.body["status"], status.as_str(), "{id}");
        assert!(answer.waited);
        assert!(changed.elapsed() < Duration::from_millis(200), "{id}");
        assert_eq!(h.db.watchers().held(), 0);
    }
    // Expired and acknowledged follow a final state, answered at once
    // (above). In a multi-id read they keep it held (nothing to act on),
    // and the answer, when the running one settles, reports them.
    for (status, expiring) in [("acknowledged", false), ("expired", true)] {
        let (done, busy) = (format!("done-{status}"), format!("busy-{status}"));
        queued(&h, "alice", &done);
        set(&h, "alice", &done, |j| {
            j.status = JobStatus::Succeeded;
            j.expires_at = Some(now_ms() + if expiring { 300 } else { 60_000 });
        });
        queued(&h, "alice", &busy);
        let s = server.clone();
        let body = json!({"ids": [done, busy], "waitMs": 10_000});
        let held = tokio::spawn(async move {
            s.call("POST", "/v1/executions/wait", Some(body), "alice", true)
                .await
        });
        until_held(&h, 1).await;
        if expiring {
            tokio::time::sleep(Duration::from_millis(400)).await;
            h.db.tx(|s| s.expire(now_ms())).unwrap();
        } else {
            set(&h, "alice", &done, |j| j.status = JobStatus::Acknowledged);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!held.is_finished(), "{status}");
        assert_eq!(
            h.job("alice", &done).map(|j| j.status.as_str()),
            Some(status)
        );
        let changed = Instant::now();
        set(&h, "alice", &busy, |j| j.status = JobStatus::Succeeded);
        let answer = held.await.unwrap();
        assert!(answer.waited && changed.elapsed() < Duration::from_millis(200));
        assert_eq!(answer.body["executions"][0]["status"], status);
        assert_eq!(answer.body["executions"][1]["status"], "succeeded");
    }
}

#[tokio::test]
async fn a_real_execution_is_reported_as_it_ends() {
    let h = Harness::new();
    let server = Arc::new(start(&h).await);
    let scheduler = tokio::spawn(h.engine.clone().run_loop(h.events.clone()));
    let code = program(json!({
        "slow": [{"sleep": 400}, ret(json!("late"))],
        "boom": [{"sleep": 200}, {"throw": "bad"}],
    }));
    h.deploy_ok("alice", "p", &code).await;
    for (function, status) in [("slow", "succeeded"), ("boom", "failed")] {
        let job = h.launch("alice", "p", function, json!(null), function);
        let answer = server.get(&job.id, "?waitMs=10000").await;
        assert_eq!(answer.body["status"], status);
        assert!(answer.waited);
        assert!(answer.took < Duration::from_secs(5));
    }
    scheduler.abort();
}

#[tokio::test]
async fn the_wait_elapses_with_the_current_record() {
    let h = Harness::new();
    let server = start(&h).await;
    queued(&h, "alice", "q");
    let answer = server.get("q", "?waitMs=300").await;
    assert_eq!(answer.body["status"], "queued");
    assert!(answer.waited);
    assert!(answer.took >= Duration::from_millis(300));
    assert!(answer.took < Duration::from_millis(1000));
    // Capped at 10 s whatever is asked (checked on the parser), and 0 holds nothing.
    let zero = server.get("q", "?waitMs=0").await;
    assert!(zero.waited && zero.took < Duration::from_millis(300));
    assert_eq!(h.db.watchers().held(), 0);
}

#[tokio::test]
async fn over_a_cap_the_read_answers_at_once() {
    let h = Harness::with(|o| {
        o.wait = WaitLimits {
            max_held: 2,
            max_held_per_account: 1,
        }
    });
    let server = Arc::new(start(&h).await);
    queued(&h, "alice", "a1");
    queued(&h, "bob", "b1");
    queued(&h, "carol", "c1");
    let s = server.clone();
    let alice = tokio::spawn(async move { s.get("a1", "?waitMs=2000").await });
    until_held(&h, 1).await;
    // Per account.
    let again = server.get("a1", "?waitMs=2000").await;
    assert!(!again.waited && again.took < Duration::from_millis(500));
    assert_eq!(again.body["status"], "queued");
    let multi = server
        .call(
            "POST",
            "/v1/executions/wait",
            Some(json!({"ids": ["a1"], "waitMs": 2000})),
            "alice",
            true,
        )
        .await;
    assert_eq!(multi.body["waited"], false);
    assert!(!multi.waited && multi.took < Duration::from_millis(500));
    // Global.
    let s = server.clone();
    let bob = tokio::spawn(async move {
        s.call("GET", "/v1/executions/b1?waitMs=2000", None, "bob", true)
            .await
    });
    until_held(&h, 2).await;
    let carol = server
        .call("GET", "/v1/executions/c1?waitMs=2000", None, "carol", true)
        .await;
    assert!(!carol.waited && carol.took < Duration::from_millis(500));
    assert!(alice.await.unwrap().waited);
    assert!(bob.await.unwrap().waited);
    assert_eq!(h.db.watchers().held(), 0);
}

#[tokio::test]
async fn a_held_read_takes_no_lock_from_other_requests() {
    let h = Harness::new();
    let server = Arc::new(start(&h).await);
    queued(&h, "alice", "q");
    let mut held = Vec::new();
    for _ in 0..4 {
        let s = server.clone();
        held.push(tokio::spawn(
            async move { s.get("q", "?waitMs=3000").await },
        ));
    }
    until_held(&h, 4).await;
    let started = Instant::now();
    let other = server
        .call("GET", "/v1/programs", None, "alice", false)
        .await;
    assert_eq!(other.status, 200);
    let write = h.db.tx(|s| s.expire(now_ms()));
    assert!(write.is_ok());
    let plain = server
        .call("GET", "/v1/executions/q", None, "alice", false)
        .await;
    assert_eq!(plain.status, 200);
    assert!(started.elapsed() < Duration::from_millis(500));
    for held in held {
        assert!(held.await.unwrap().waited);
    }
}

#[tokio::test]
async fn shutdown_releases_held_reads() {
    let h = Harness::new();
    let server = Arc::new(start(&h).await);
    queued(&h, "alice", "q");
    let s = server.clone();
    let single = tokio::spawn(async move { s.get("q", "?waitMs=10000").await });
    let s = server.clone();
    let many = tokio::spawn(async move {
        s.call(
            "POST",
            "/v1/executions/wait",
            Some(json!({"ids": ["q"], "waitMs": 10_000})),
            "alice",
            true,
        )
        .await
    });
    until_held(&h, 2).await;
    let closed = Instant::now();
    h.db.watchers().close();
    let (single, many) = (single.await.unwrap(), many.await.unwrap());
    assert!(closed.elapsed() < Duration::from_millis(300));
    assert_eq!(single.body["status"], "queued");
    assert!(!single.waited, "released, not waited");
    assert_eq!(many.body["waited"], false);
    // Once stopping, nothing is held.
    let after = server.get("q", "?waitMs=10000").await;
    assert!(!after.waited && after.took < Duration::from_millis(300));
}

#[tokio::test]
async fn a_client_that_leaves_releases_its_waiter() {
    let h = Harness::new();
    let server = start(&h).await;
    queued(&h, "alice", "q");
    let mut stream = tokio::net::TcpStream::connect(&server.address)
        .await
        .unwrap();
    stream
        .write_all(
            format!(
                "GET /v1/executions/q?waitMs=10000 HTTP/1.1\r\nhost: x\r\n\
                 authorization: Bearer {TOKEN}\r\nx-functions-account: alice\r\n\
                 {OPT_IN_HEADER}: 1\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    until_held(&h, 1).await;
    drop(stream);
    let left = Instant::now();
    until_held(&h, 0).await;
    assert!(left.elapsed() < Duration::from_millis(500));
    // Half-closed (the client stops writing but still reads): same.
    let mut stream = tokio::net::TcpStream::connect(&server.address)
        .await
        .unwrap();
    stream
        .write_all(
            format!(
                "GET /v1/executions/q?waitMs=10000 HTTP/1.1\r\nhost: x\r\n\
                 authorization: Bearer {TOKEN}\r\nx-functions-account: alice\r\n\
                 {OPT_IN_HEADER}: 1\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    until_held(&h, 1).await;
    stream.shutdown().await.unwrap();
    until_held(&h, 0).await;
    let mut rest = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(1), stream.read_to_end(&mut rest)).await;
}

#[tokio::test]
async fn one_change_wakes_only_its_waiters() {
    const WAITERS: usize = 2000;
    let h = Harness::with(|o| {
        o.wait = WaitLimits {
            max_held: 10_000,
            max_held_per_account: 10_000,
        }
    });
    let server = Arc::new(start(&h).await);
    queued(&h, "alice", "watched");
    queued(&h, "alice", "other");
    let mut held = Vec::new();
    for _ in 0..WAITERS {
        let s = server.clone();
        held.push(tokio::spawn(async move {
            s.get("watched", "?waitMs=10000").await
        }));
    }
    until_held(&h, WAITERS).await;
    let watchers = h.db.watchers();
    let (notified, rereads) = (watchers.notified(), watchers.rereads());
    // Unrelated: another job settles, and the watched one starts running.
    set(&h, "alice", "other", |j| j.status = JobStatus::Succeeded);
    set(&h, "alice", "watched", |j| j.status = JobStatus::Running);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(watchers.notified(), notified, "nobody notified");
    assert_eq!(watchers.rereads(), rereads, "no read of the store");
    assert_eq!(watchers.held(), WAITERS);
    // Its own change: every waiter, one keyed read each.
    let changed = Instant::now();
    set(&h, "alice", "watched", |j| j.status = JobStatus::Succeeded);
    for held in held {
        let answer = held.await.unwrap();
        assert_eq!(answer.body["status"], "succeeded");
    }
    eprintln!(
        "{WAITERS} held reads answered {:?} after their change",
        changed.elapsed()
    );
    assert_eq!(watchers.notified() - notified, WAITERS as u64);
    assert_eq!(watchers.rereads() - rereads, WAITERS as u64);
}

#[tokio::test]
async fn the_multi_id_read() {
    let h = Harness::new();
    let server = Arc::new(start(&h).await);
    queued(&h, "alice", "x");
    queued(&h, "alice", "y");
    queued(&h, "bob", "theirs");
    let call = |body: Value| {
        let s = server.clone();
        async move {
            s.call("POST", "/v1/executions/wait", Some(body), "alice", true)
                .await
        }
    };
    // Order and duplicates kept; another account's id is unknown: at once.
    let answer = call(json!({"ids": ["y", "x", "y", "theirs"], "waitMs": 5000})).await;
    assert!(answer.took < Duration::from_millis(500));
    let ids: Vec<&Value> = answer.body["executions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| &e["id"])
        .collect();
    assert_eq!(
        ids,
        [&json!("y"), &json!("x"), &json!("y"), &json!("theirs")]
    );
    assert_eq!(answer.body["executions"][3]["error"], "execution_not_found");
    // Held until one of them settles; the others are read again then.
    let s = server.clone();
    let held = tokio::spawn(async move {
        s.call(
            "POST",
            "/v1/executions/wait",
            Some(json!({"ids": ["x", "y"], "waitMs": 5000})),
            "alice",
            true,
        )
        .await
    });
    until_held(&h, 1).await;
    set(&h, "alice", "x", |j| j.status = JobStatus::Running);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!held.is_finished());
    set(&h, "alice", "y", |j| j.status = JobStatus::Failed);
    let answer = held.await.unwrap();
    assert!(answer.waited);
    assert_eq!(answer.body["waited"], true);
    let statuses: Vec<&Value> = answer.body["executions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| &e["status"])
        .collect();
    assert_eq!(statuses, [&json!("running"), &json!("failed")]);
    // Nothing running: at once. Without the opt-in: at once, not waited.
    let done = call(json!({"ids": ["y"], "waitMs": 5000})).await;
    assert!(done.waited && done.took < Duration::from_millis(500));
    let s = server.clone();
    let plain = s
        .call(
            "POST",
            "/v1/executions/wait",
            Some(json!({"ids": ["x"], "waitMs": 5000})),
            "alice",
            false,
        )
        .await;
    assert_eq!(plain.body["waited"], false);
    assert!(!plain.waited && plain.took < Duration::from_millis(500));
    // A continued one needs the client: at once.
    set(&h, "alice", "y", |j| {
        j.status = JobStatus::Continued;
        j.next_execution_id = Some("z".into());
    });
    let cont = call(json!({"ids": ["x", "y"], "waitMs": 5000})).await;
    assert!(cont.took < Duration::from_millis(500));
    // Bounds.
    for bad in [
        json!({"ids": []}),
        json!({"ids": vec!["a"; 101]}),
        json!({"ids": ["bad/id"]}),
        json!({"ids": ["x"], "other": 1}),
    ] {
        assert_eq!(call(bad).await.status, 400);
    }
    // The single route under the same path stays what it was.
    let get = server
        .call("GET", "/v1/executions/wait", None, "alice", false)
        .await;
    assert_eq!(get.status, 404);
    assert_eq!(get.body, json!({"error": "execution_not_found"}));
}

/// How a client waits: `Poll` is the SDK before held reads (a check, then
/// 1 s, again); `Held` is the SDK now (`waitMs`, re-asked at once after a
/// hold of at least 1 s, else 1 s after the previous start).
#[derive(Clone, Copy, Debug)]
enum Client {
    Poll,
    Held,
}

/// Waits for `id` the way `client` does: (requests, ms from `endedAt` to
/// the answer that reported it).
async fn wait_as(server: &Server, client: Client, id: &str) -> (u32, i64) {
    let mut requests = 0;
    loop {
        let sent = Instant::now();
        let query = match client {
            Client::Poll => String::new(),
            Client::Held => "?waitMs=10000".into(),
        };
        let answer = server.get(id, &query).await;
        requests += 1;
        let status = answer.body["status"].as_str().unwrap().to_string();
        if status != "queued" && status != "running" {
            let ended = answer.body["endedAt"].as_i64().unwrap();
            return (requests, now_ms() - ended);
        }
        let held = sent.elapsed();
        let delay = match client {
            Client::Held if answer.waited && held >= Duration::from_secs(1) => Duration::ZERO,
            Client::Held if answer.waited => Duration::from_secs(1) - held,
            _ => Duration::from_secs(1),
        };
        tokio::time::sleep(delay).await;
    }
}

fn median(mut values: Vec<i64>) -> i64 {
    values.sort();
    values[values.len() / 2]
}

/// `cargo test -p funrun --test exec_wait -- --ignored --nocapture measure`
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn measure_report_latency() {
    let h = Harness::with(|o| o.exec.wall_ms = 70_000);
    let server = Arc::new(start(&h).await);
    let scheduler = tokio::spawn(h.engine.clone().run_loop(h.events.clone()));
    let code = program(json!({
        "noop": [ret(json!(1))],
        "slow": [{"sleep": 1500}, ret(json!(2))],
        "minute": [{"sleep": 60_000}, ret(json!(3))],
    }));
    h.deploy_ok("alice", "p", &code).await;
    let mut n = 0;
    let mut launch = |function: &str| {
        n += 1;
        h.launch("alice", "p", function, json!(null), &format!("m{n}"))
            .id
    };
    eprintln!("function  client  requests(median)  ended->reported ms (median, max) over 15 runs");
    for function in ["noop", "slow"] {
        for client in [Client::Poll, Client::Held] {
            let (mut requests, mut late) = (Vec::new(), Vec::new());
            for _ in 0..15 {
                let id = launch(function);
                let (r, ms) = wait_as(&server, client, &id).await;
                requests.push(r as i64);
                late.push(ms);
            }
            eprintln!(
                "{function:8}  {client:?}  {:>4}  {:>5} {:>5}",
                median(requests),
                median(late.clone()),
                late.iter().max().unwrap()
            );
        }
    }
    let (a, b) = (launch("minute"), launch("minute"));
    let (poll, held) = tokio::join!(
        wait_as(&server, Client::Poll, &a),
        wait_as(&server, Client::Held, &b)
    );
    eprintln!("60 s execution: Poll {poll:?}, Held {held:?} (requests, late ms)");
    scheduler.abort();
}

/// A change committed between a held read's first read of the store and
/// its wait still wakes it: the waiter registers before that read. (Moved
/// after it, the change is missed and the read held for its whole wait.)
#[tokio::test]
async fn a_change_right_after_the_first_read_is_not_missed() {
    use funrun::exec_wait::Pause;
    let h = Harness::new();
    let server = Arc::new(start(&h).await);
    let pause = Arc::new(Pause::default());
    h.db.watchers().pause_after_first_read(Some(pause.clone()));
    // Single id.
    queued(&h, "alice", "one");
    let s = server.clone();
    let single = tokio::spawn(async move { s.get("one", "?waitMs=3000").await });
    pause.reached.notified().await;
    set(&h, "alice", "one", |j| j.status = JobStatus::Succeeded);
    pause.release.notify_one();
    let answer = single.await.unwrap();
    assert_eq!(answer.body["status"], "succeeded");
    assert!(answer.waited);
    assert!(answer.took < Duration::from_secs(1), "{:?}", answer.took);
    // Several ids.
    queued(&h, "alice", "m1");
    queued(&h, "alice", "m2");
    let s = server.clone();
    let many = tokio::spawn(async move {
        s.call(
            "POST",
            "/v1/executions/wait",
            Some(json!({"ids": ["m1", "m2"], "waitMs": 3000})),
            "alice",
            true,
        )
        .await
    });
    pause.reached.notified().await;
    set(&h, "alice", "m2", |j| j.status = JobStatus::Failed);
    pause.release.notify_one();
    let answer = many.await.unwrap();
    assert_eq!(answer.body["waited"], true);
    assert_eq!(answer.body["executions"][1]["status"], "failed");
    assert!(answer.took < Duration::from_secs(1), "{:?}", answer.took);
    h.db.watchers().pause_after_first_read(None);
    assert_eq!(h.db.watchers().held(), 0);
}

/// `FUNRUN_WAIT_MAX_HELD` above [`funrun::exec_wait::MAX_HELD_LIMIT`] stops
/// the service at startup with a clear message (it used to panic in the
/// semaphore, or exceed the descriptors of the compose file).
#[test]
fn a_huge_max_held_is_refused_at_startup() {
    let dir = tempfile::tempdir().unwrap();
    let run = |value: &str| {
        std::process::Command::new(env!("CARGO_BIN_EXE_funrun"))
            .env_clear()
            .env("FUNCTIONS_TOKEN", "t".repeat(32))
            .env("INTERNAL_TOKEN", "i".repeat(16))
            .env("FUNRUN_DB", dir.path().join("funrun.sqlite"))
            .env("FUNRUN_WAIT_MAX_HELD", value)
            .output()
            .unwrap()
    };
    for value in ["4097", "18446744073709551615"] {
        let out = run(value);
        let text = String::from_utf8_lossy(&out.stdout).to_string()
            + &String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{value}: {text}");
        assert!(
            text.contains("FUNRUN_WAIT_MAX_HELD must be at most 4096"),
            "{value}: {text}"
        );
    }
}
