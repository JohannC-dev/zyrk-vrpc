//! Protocol, isolation between executions, cancellation, guest crashes.
mod common;
use std::time::{Duration, Instant};

use common::*;
use funrun_proto::ipc::{FailureKind, FromSandbox, HostOp, Outcome, ToSandbox};
use funrun_proto::limits::ExecLimits;
use funrun_sandbox::MemoryHistory;
use serde_json::{Value, json};

fn sandbox(workers: usize, functions: &str) -> Fake {
    let mut fake = Fake::in_process(MemoryHistory::default(), workers);
    fake.load("p", &program(functions)).unwrap();
    fake
}

#[test]
fn nothing_leaks_from_one_execution_to_the_next() {
    // One worker: every execution runs on the same isolate.
    let mut fake = Fake::in_process(MemoryHistory::default(), 1);
    // Module state lives in the bundle's top-level scope: also per execution.
    let code = "var moduleCounter = { n: 0 };".to_string()
        + &program(
            r#"dirty: async () => {
            globalThis.secret = "s3cr3t";
            Object.prototype.polluted = true;
            Array.prototype.push = () => { throw new Error("hijacked"); };
            JSON.stringify = () => "hijacked";
            Math.random = () => 4;
            moduleCounter.n++;
            return moduleCounter.n;
        },
        clean: async () => {
            const a = [];
            a.push(1);
            return {
                secret: typeof globalThis.secret, polluted: ({}).polluted ?? null, push: a.length,
                json: JSON.stringify({ a: 1 }), random: Math.random() < 1, counter: moduleCounter.n,
            };
        }"#,
        );
    fake.load("leaky", &code).unwrap();
    assert_eq!(fake.run("leaky", "dirty", json!({})).ok(), &json!(1));
    assert_eq!(fake.run("leaky", "dirty", json!({})).ok(), &json!(1));
    assert_eq!(
        fake.run("leaky", "clean", json!({})).ok(),
        &json!({ "secret": "undefined", "polluted": null, "push": 1, "json": "{\"a\":1}", "random": true, "counter": 0 })
    );
}

#[test]
fn work_left_by_a_stopped_execution_never_runs_later() {
    let mut fake = sandbox(
        1,
        r#"leave: async (ctx) => {
            // Queued microtasks and a pending operation when the CPU limit hits.
            for (let i = 0; i < 100; i++) Promise.resolve().then(() => console.log("late " + i));
            ctx.state.get("x").then(() => console.log("late op"));
            for (;;) {}
        },
        next: async () => "clean""#,
    );
    let ran = fake.run_limited("p", "leave", json!({}), small_limits());
    assert_eq!(ran.failure().code, "cpu_limit");
    // `finish` asserts that every op belongs to the running execution.
    let next = fake.run("p", "next", json!({}));
    assert_eq!(next.ok(), &json!("clean"));
    assert!(next.ops.is_empty(), "{:?}", next.ops);
}

#[test]
fn executions_run_in_parallel_with_their_own_state() {
    let mut fake = sandbox(
        2,
        r#"hold: async (ctx, args) => { globalThis.mine = args.id; const v = await ctx.state.get(args.id); return [globalThis.mine, v]; }"#,
    );
    let a = fake.request("p", "hold", json!({ "id": "a" }), ExecLimits::default());
    let b = fake.request("p", "hold", json!({ "id": "b" }), ExecLimits::default());
    let (ea, eb) = (fake.start(a), fake.start(b));
    // Both are waiting at once (two workers), then answered in reverse order.
    let mut calls = Vec::new();
    while calls.len() < 2 {
        match fake.recv() {
            Some(FromSandbox::Op {
                exec,
                call,
                op: HostOp::StateGet { key },
            }) => calls.push((exec, call, key)),
            other => panic!("{other:?}"),
        }
    }
    for (exec, call, key) in calls.into_iter().rev() {
        fake.send(&ToSandbox::OpResult {
            exec,
            call,
            result: Ok(json!(format!("value-{key}"))),
        });
    }
    let mut done = std::collections::HashMap::new();
    while done.len() < 2 {
        if let Some(FromSandbox::Done { exec, outcome, .. }) = fake.recv() {
            done.insert(exec, outcome);
        }
    }
    assert_eq!(done[&ea], Outcome::Ok(json!(["a", "value-a"])));
    assert_eq!(done[&eb], Outcome::Ok(json!(["b", "value-b"])));
}

#[test]
fn runs_queue_when_every_worker_is_busy() {
    let mut fake = sandbox(1, r#"n: async (_ctx, n) => n * 2"#);
    let ids: Vec<String> = (0..5)
        .map(|n| {
            let r = fake.request("p", "n", json!(n), ExecLimits::default());
            fake.start(r)
        })
        .collect();
    for (n, id) in ids.iter().enumerate() {
        match fake.recv() {
            Some(FromSandbox::Done { exec, outcome, .. }) => {
                assert_eq!(&exec, id, "FIFO order");
                assert_eq!(outcome, Outcome::Ok(json!(n * 2)));
            }
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn cancel_stops_waiting_busy_and_queued_executions() {
    let mut fake = sandbox(
        1,
        r#"wait: async (ctx) => ctx.state.get("never"), spin: async () => { for (;;) {} }"#,
    );
    // Waiting on an operation.
    let r = fake.request("p", "wait", json!({}), ExecLimits::default());
    let exec = fake.start(r);
    assert!(matches!(fake.recv(), Some(FromSandbox::Op { .. })));
    fake.send(&ToSandbox::Cancel { exec: exec.clone() });
    let ran = fake.finish_with(&exec, |_| None);
    assert_eq!(
        (ran.failure().kind, ran.failure().code.as_str()),
        (FailureKind::Cancelled, "cancelled")
    );

    // Busy in JavaScript, with another run queued behind it.
    let spin = fake.request("p", "spin", json!({}), ExecLimits::default());
    let queued = fake.request("p", "wait", json!({}), ExecLimits::default());
    let (spin, queued) = (fake.start(spin), fake.start(queued));
    std::thread::sleep(Duration::from_millis(50));
    let started = Instant::now();
    fake.send(&ToSandbox::Cancel {
        exec: queued.clone(),
    });
    fake.send(&ToSandbox::Cancel { exec: spin.clone() });
    let mut done = Vec::new();
    while done.len() < 2 {
        if let Some(FromSandbox::Done {
            exec,
            outcome: Outcome::Failed(f),
            ..
        }) = fake.recv()
        {
            assert_eq!(f.code, "cancelled");
            done.push(exec);
        }
    }
    assert_eq!(done, [queued, spin], "the queued one is answered at once");
    assert!(started.elapsed() < Duration::from_millis(500));
    // Cancelling an unknown or finished execution is a no-op.
    fake.send(&ToSandbox::Cancel {
        exec: "nope".into(),
    });
    let after = fake.run_limited("p", "spin", json!({}), small_limits());
    assert_eq!(after.failure().code, "cpu_limit");
}

#[test]
fn guest_crashes_are_user_failures_and_the_sandbox_survives() {
    let mut fake = sandbox(
        1,
        r#"throws: async () => { throw new TypeError("bad thing"); },
           rejects: async () => Promise.reject("plain string"),
           syncThrow() { null.x; },
           weird: async () => { throw { get stack() { for (;;) {} } }; },
           ok: async () => "ok""#,
    );
    let ran = fake.run("p", "throws", json!({}));
    assert_eq!(
        (ran.failure().kind, ran.failure().code.as_str()),
        (FailureKind::User, "program_error")
    );
    assert!(
        ran.failure().message.starts_with("TypeError: bad thing"),
        "{:?}",
        ran.failure()
    );
    assert!(
        ran.failure().message.contains("program.js"),
        "stack trace with the bundle name"
    );
    assert_eq!(
        fake.run("p", "rejects", json!({})).failure().message,
        "plain string"
    );
    assert!(
        fake.run("p", "syncThrow", json!({}))
            .failure()
            .message
            .contains("Cannot read properties of null")
    );
    // Reading `stack` runs guest code: still under the CPU limit.
    let weird = fake.run_limited("p", "weird", json!({}), small_limits());
    assert_eq!(weird.failure().code, "cpu_limit");
    assert_eq!(fake.run("p", "ok", json!({})).ok(), &json!("ok"));
}

#[test]
fn bundles_are_validated_at_load() {
    let mut fake = Fake::in_process(MemoryHistory::default(), 1);
    for (i, (code, needle)) in [
        ("this is not javascript", "SyntaxError"),
        ("var __app = { default: {} };", "defineProgram"),
        (
            "var __app = { default: { functions: { f: 1 } } };",
            "Invalid function: f",
        ),
        ("throw new Error('top level')", "top level"),
    ]
    .into_iter()
    .enumerate()
    {
        let hash = format!("bad-{i}");
        let failure = fake.load(&hash, code).expect_err(code);
        assert_eq!(failure.kind, FailureKind::User);
        assert_eq!(failure.code, "invalid_program");
        assert!(failure.message.contains(needle), "{needle}: {failure:?}");
        let r = fake.request(&hash, "f", json!({}), ExecLimits::default());
        let exec = fake.start(r);
        assert_eq!(fake.finish(&exec).failure().code, "invalid_program");
    }
    // A run for a bundle never loaded.
    let r = fake.request("unknown", "f", json!({}), ExecLimits::default());
    let exec = fake.start(r);
    let ran = fake.finish(&exec);
    assert_eq!(
        (ran.failure().kind, ran.failure().code.as_str()),
        (FailureKind::Infrastructure, "unknown_bundle")
    );
}

#[test]
fn oversized_program_declarations_fail_the_load() {
    // A declaration larger than a frame used to be dropped: `Loaded` was
    // never sent and runs waiting for it hung.
    let mut fake = Fake::in_process(MemoryHistory::default(), 1);
    for (hash, size) in [("big", 2usize << 20), ("huge", 50 << 20)] {
        let code = format!(
            "var __app = {{ default: {{ __zyrkSdk: \"0.2\", subscriptions: {{ s: \"x\".repeat({size}) }},
            functions: {{ f: async () => 1 }} }} }};"
        );
        let request = fake.request(hash, "f", json!({}), ExecLimits::default());
        fake.send(&ToSandbox::Load {
            code_hash: hash.into(),
            code,
        });
        let exec = fake.start(request);
        match fake.recv() {
            Some(FromSandbox::Loaded { code_hash, result }) => {
                assert_eq!(code_hash, hash);
                let f = result.expect_err(hash);
                assert_eq!(
                    (f.kind, f.code.as_str()),
                    (FailureKind::User, "invalid_program")
                );
                assert!(f.message.contains("larger than"), "{f:?}");
            }
            other => panic!("expected Loaded, got {other:?}"),
        }
        assert_eq!(fake.finish(&exec).failure().code, "invalid_program");
    }
}

#[test]
fn load_answers_the_manifest() {
    let mut fake = Fake::in_process(MemoryHistory::default(), 1);
    let code = "var __app = { default: { __zyrkSdk: \"0.2\", stateVersion: 3, migration: \"up\",
        subscriptions: { s: { function: \"f\", trigger: { kind: \"interval\", everyMs: 1000 } } },
        functions: { f: async () => 1, up: async (ctx, a) => a.state } } };";
    let manifest = fake.load("m", code).unwrap();
    assert_eq!(manifest.sdk, "0.2");
    assert_eq!(manifest.functions, ["f", "up"]);
    assert_eq!(manifest.state_version, 3);
    assert_eq!(manifest.migration.as_deref(), Some("up"));
    assert_eq!(
        manifest.subscriptions["s"],
        json!({ "function": "f", "trigger": { "kind": "interval", "everyMs": 1000 } })
    );
    // From the cache, the same manifest.
    assert_eq!(fake.load("m", code).unwrap(), manifest);
}

#[test]
fn bundles_without_the_sdk_02_mark_are_refused() {
    let mut fake = Fake::in_process(MemoryHistory::default(), 1);
    for (i, code) in [
        // A v1 bundle: defineProgram of 0.1 did not mark anything.
        "var __app = { default: { functions: { f: async () => 1 } } };",
        "var __app = { default: { __zyrkSdk: \"0.1\", functions: { f: async () => 1 } } };",
    ]
    .into_iter()
    .enumerate()
    {
        let failure = fake.load(&format!("v1-{i}"), code).unwrap_err();
        assert_eq!(
            (failure.kind, failure.code.as_str()),
            (FailureKind::User, "sdk_version_unsupported"),
            "{code}"
        );
    }
}

#[test]
fn an_unloaded_bundle_is_forgotten() {
    let mut fake = Fake::in_process(MemoryHistory::default(), 1);
    fake.load("p", &program("f: async () => 7")).unwrap();
    assert_eq!(fake.run("p", "f", json!({})).ok(), &json!(7));
    fake.send(&ToSandbox::Unload {
        code_hash: "p".into(),
    });
    let r = fake.request("p", "f", json!({}), ExecLimits::default());
    let exec = fake.start(r);
    assert_eq!(fake.finish(&exec).failure().code, "unknown_bundle");
}

#[test]
fn a_run_sent_right_after_load_waits_for_it() {
    let mut fake = Fake::in_process(MemoryHistory::default(), 1);
    fake.send(&ToSandbox::Load {
        code_hash: "p".into(),
        code: program("f: async () => 7"),
    });
    let r = fake.request("p", "f", json!({}), ExecLimits::default());
    let exec = fake.start(r);
    assert!(matches!(
        fake.recv(),
        Some(FromSandbox::Loaded { result: Ok(_), .. })
    ));
    assert_eq!(fake.finish(&exec).ok(), &json!(7));
    // Loading the same hash again is answered from the cache.
    fake.load("p", "ignored: the hash names the code").unwrap();
}

#[test]
fn duplicate_execution_ids_are_refused() {
    let mut fake = sandbox(1, r#"wait: async (ctx) => ctx.state.get("k")"#);
    let r = fake.request("p", "wait", json!({}), ExecLimits::default());
    let exec = fake.start(r.clone());
    assert!(matches!(fake.recv(), Some(FromSandbox::Op { .. })));
    fake.send(&ToSandbox::Run(Box::new(r)));
    match fake.recv() {
        Some(FromSandbox::Done {
            exec: e,
            outcome: Outcome::Failed(f),
            ..
        }) => {
            assert_eq!(e, exec);
            assert_eq!(f.code, "duplicate_execution");
        }
        other => panic!("{other:?}"),
    }
    fake.send(&ToSandbox::Cancel { exec: exec.clone() });
    fake.finish_with(&exec, |_| None);
}

#[test]
fn shutdown_ends_running_executions_as_retryable() {
    let mut fake = sandbox(1, r#"wait: async (ctx) => ctx.state.get("k")"#);
    let r = fake.request("p", "wait", json!({}), ExecLimits::default());
    let queued = fake.request("p", "wait", json!({}), ExecLimits::default());
    let exec = fake.start(r);
    let queued = fake.start(queued);
    assert!(matches!(fake.recv(), Some(FromSandbox::Op { .. })));
    fake.send(&ToSandbox::Shutdown);
    let mut failures = Vec::new();
    while let Some(frame) = fake.recv() {
        if let FromSandbox::Done {
            exec,
            outcome: Outcome::Failed(f),
            ..
        } = frame
        {
            failures.push((exec, f.kind, f.code));
        }
    }
    failures.sort_by(|a, b| a.0.cmp(&b.0));
    let mut expected = vec![
        (
            exec,
            FailureKind::Infrastructure,
            "sandbox_shutdown".to_string(),
        ),
        (
            queued,
            FailureKind::Infrastructure,
            "sandbox_shutdown".to_string(),
        ),
    ];
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(failures, expected);
}

#[test]
fn lost_orchestrator_stops_the_sandbox() {
    let (ours, theirs) = std::os::unix::net::UnixStream::pair().unwrap();
    let thread = std::thread::spawn(move || {
        funrun_sandbox::serve(
            theirs,
            std::sync::Arc::new(MemoryHistory::default()),
            Default::default(),
        )
    });
    drop(ours);
    thread.join().unwrap().unwrap();
}

#[test]
fn late_and_foreign_op_results_are_ignored() {
    let mut fake = sandbox(1, r#"get: async (ctx) => ctx.state.get("k")"#);
    let r = fake.request("p", "get", json!({}), ExecLimits::default());
    let exec = fake.start(r);
    let Some(FromSandbox::Op { call, .. }) = fake.recv() else {
        panic!()
    };
    fake.send(&ToSandbox::OpResult {
        exec: "other".into(),
        call,
        result: Ok(json!("wrong")),
    });
    fake.send(&ToSandbox::OpResult {
        exec: exec.clone(),
        call: call + 7,
        result: Ok(json!("wrong")),
    });
    fake.send(&ToSandbox::OpResult {
        exec: exec.clone(),
        call,
        result: Ok(json!("right")),
    });
    fake.send(&ToSandbox::OpResult {
        exec: exec.clone(),
        call,
        result: Ok(json!("twice")),
    });
    assert_eq!(fake.finish(&exec).ok(), &Value::String("right".into()));
}

#[test]
fn cancel_right_after_run_is_not_lost() {
    // The cancel can reach the sandbox before the worker starts the run.
    let mut fake = sandbox(4, r#"spin: async () => { for (;;) {} }"#);
    for _ in 0..20 {
        let r = fake.request("p", "spin", json!({}), ExecLimits::default());
        let exec = fake.start(r);
        fake.send(&ToSandbox::Cancel { exec: exec.clone() });
        let started = Instant::now();
        let ran = fake.finish(&exec);
        assert_eq!(ran.failure().code, "cancelled");
        assert!(started.elapsed() < Duration::from_millis(500));
    }
}
