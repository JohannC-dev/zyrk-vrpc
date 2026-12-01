//! The `ctx` of SDK 0.2 and the guest globals.
mod common;
use common::*;
use funrun_proto::columns::{BatchSource, ReadError};
use funrun_proto::ipc::{FailureKind, HostOp, Outcome};
use funrun_sandbox::MemoryHistory;
use funrun_sandbox::memory::sample_batch;
use serde_json::{Value, json};

const WALLET: &str = "Wallet111111111111111111111111111111111111";
const MINT: &str = "Mint1111111111111111111111111111111111111pump";
const H0: i64 = 498_192;

fn history() -> MemoryHistory {
    let mut h = MemoryHistory::default();
    for (i, rows) in [3usize, 0, 4, 5].into_iter().enumerate() {
        if rows > 0 {
            h.add_wallet(WALLET, sample_batch(H0 + i as i64, rows, WALLET, MINT));
            h.add_token(MINT, sample_batch(H0 + i as i64, rows * 2, WALLET, MINT));
        }
    }
    let mut partial = sample_batch(H0 + 10, 2, WALLET, MINT);
    partial.complete = false;
    partial.skipped = 1;
    partial.source = BatchSource::Live;
    h.add_wallet(WALLET, partial);
    h.totals
        .insert(MINT.into(), json!({ "mint": MINT, "trades": 42 }));
    h.volume = Some(json!({ "items": [{ "mint": MINT }], "nextCursor": null }));
    h
}

fn window(hours: i64) -> String {
    let since = H0 * 3_600_000;
    format!(
        "{{ sinceMs: {since}, untilMs: {} }}",
        since + hours * 3_600_000
    )
}

fn sandbox(functions: &str) -> Fake {
    let mut fake = Fake::in_process(history(), 2);
    fake.load("p", &program(functions)).unwrap();
    fake
}

#[test]
fn only_documented_globals_exist() {
    let mut fake = sandbox(
        r#"globals: async () => {
            const names = Object.getOwnPropertyNames(globalThis).sort();
            const probes = ["fetch", "require", "process", "Deno", "Bun", "setTimeout", "setInterval",
              "queueMicrotask", "WebAssembly", "SharedArrayBuffer", "FinalizationRegistry", "XMLHttpRequest",
              "WebSocket", "importScripts", "performance", "navigator", "gc", "d8", "print", "read", "load"];
            return { names, present: probes.filter((n) => typeof globalThis[n] !== "undefined") };
        }"#,
    );
    let ran = fake.run("p", "globals", json!({}));
    assert_eq!(ran.ok()["present"], json!([]));
    let names: Vec<String> = serde_json::from_value(ran.ok()["names"].clone()).unwrap();
    // Everything beyond ECMAScript built-ins is listed in docs/FUNRUN_V2.md.
    let ecmascript = [
        "AggregateError",
        "Array",
        "ArrayBuffer",
        "AsyncDisposableStack",
        "Atomics",
        "BigInt",
        "BigInt64Array",
        "BigUint64Array",
        "Boolean",
        "DataView",
        "Date",
        "DisposableStack",
        "Error",
        "EvalError",
        "Float16Array",
        "Float32Array",
        "Float64Array",
        "Function",
        "Infinity",
        "Int16Array",
        "Int32Array",
        "Int8Array",
        "Intl",
        "Iterator",
        "JSON",
        "Map",
        "Math",
        "NaN",
        "Number",
        "Object",
        "Promise",
        "Proxy",
        "RangeError",
        "ReferenceError",
        "Reflect",
        "RegExp",
        "Set",
        "String",
        "SuppressedError",
        "Symbol",
        "SyntaxError",
        "Temporal",
        "TypeError",
        "URIError",
        "Uint16Array",
        "Uint32Array",
        "Uint8Array",
        "Uint8ClampedArray",
        "WeakMap",
        "WeakRef",
        "WeakSet",
        "decodeURI",
        "decodeURIComponent",
        "encodeURI",
        "encodeURIComponent",
        "escape",
        "eval",
        "globalThis",
        "isFinite",
        "isNaN",
        "parseFloat",
        "parseInt",
        "undefined",
        "unescape",
    ];
    let extra: Vec<&str> = names
        .iter()
        .map(String::as_str)
        .filter(|n| !ecmascript.contains(n))
        .collect();
    assert_eq!(
        extra,
        [
            "TextDecoder",
            "TextEncoder",
            "__app",
            "console",
            "crypto",
            "structuredClone"
        ]
    );
}

#[test]
fn web_assembly_is_refused() {
    let mut fake = sandbox(
        r#"wasm: async () => {
            // The global is removed; the isolate also refuses compilation.
            return typeof WebAssembly;
        }"#,
    );
    assert_eq!(fake.run("p", "wasm", json!({})).ok(), &json!("undefined"));
}

#[test]
fn context_has_the_sdk_shape() {
    let mut fake = sandbox(
        r#"shape: async (ctx) => {
            const shape = (o) => Object.fromEntries(Object.entries(o).map(([k, v]) => [k, typeof v === "object" ? shape(v) : typeof v]));
            return { shape: shape(ctx), execution: ctx.execution, frozen: Object.isFrozen(ctx) && Object.isFrozen(ctx.data) };
        }"#,
    );
    let ran = fake.run("p", "shape", json!({}));
    let storage_area = json!({
        "put": "function", "get": "function", "head": "function", "delete": "function",
        "list": "function", "usage": "function", "getText": "function", "getJSON": "function",
        "putJSON": "function", "writer": "function"
    });
    assert_eq!(
        ran.ok()["shape"],
        json!({
            "execution": { "id": "string", "workflow": "string", "program": "string", "version": "string", "attempt": "number" },
            "data": { "walletTrades": "function", "tokenTrades": "function", "tokenTotals": "function", "tokenInfo": "function", "volumeSearch": "function",
                      "tokenSnapshots": "function", "creatorHistory": "function", "tokenTradesMany": "function" },
            "state": { "get": "function", "set": "function", "delete": "function" },
            "jobs": { "start": "function", "wait": "function", "result": "function", "continue": "function" },
            "subscriptions": { "set": "function", "remove": "function", "replay": "function" },
            "storage": { "short": storage_area, "long": storage_area, "durable": storage_area },
            "compute": "function",
            "invoke": "function", "log": "function", "emit": "function",
            "webhook": { "send": "function" }
        })
    );
    assert_eq!(
        ran.ok()["execution"],
        json!({ "id": "exec-1", "workflow": "wf-1", "program": "prog", "version": "v1", "attempt": 1 })
    );
    assert_eq!(ran.ok()["frozen"], true);
}

#[test]
fn context_methods_become_host_operations() {
    let mut fake = sandbox(
        r#"ops: async (ctx) => {
            const got = await ctx.state.get("a");
            await ctx.state.set("a", { n: 1 });
            await ctx.state.delete("a");
            const job = await ctx.jobs.start({ function: "child", args: [1], onComplete: "done" });
            await ctx.jobs.wait(job, { timeoutMs: 5 });
            await ctx.jobs.wait(["x", "y"]);
            await ctx.jobs.result(job);
            await ctx.subscriptions.set("s", { kind: "interval", everyMs: 1000 });
            await ctx.subscriptions.remove("s");
            await ctx.subscriptions.replay({ subscription: { function: "f", trigger: { kind: "interval", everyMs: 1000 } }, sinceMs: 1, untilMs: 2 });
            await ctx.log("hello");
            await ctx.emit({ e: 1 });
            return { got, job };
        }"#,
    );
    let ran = fake.run("p", "ops", json!({}));
    assert_eq!(ran.ok(), &json!({ "got": null, "job": "job-1" }));
    assert_eq!(
        ran.ops,
        vec![
            HostOp::StateGet { key: "a".into() },
            HostOp::StateSet {
                key: "a".into(),
                value: json!({ "n": 1 })
            },
            HostOp::StateDelete { key: "a".into() },
            HostOp::JobStart {
                function: "child".into(),
                args: json!([1]),
                on_complete: Some("done".into())
            },
            HostOp::JobWait {
                ids: vec!["job-1".into()],
                timeout_ms: Some(5)
            },
            HostOp::JobWait {
                ids: vec!["x".into(), "y".into()],
                timeout_ms: None
            },
            HostOp::JobResult { id: "job-1".into() },
            HostOp::Subscribe {
                name: "s".into(),
                subscription: json!({ "kind": "interval", "everyMs": 1000 })
            },
            HostOp::Unsubscribe { name: "s".into() },
            HostOp::Replay {
                request: json!({ "subscription": { "function": "f", "trigger": { "kind": "interval", "everyMs": 1000 } }, "sinceMs": 1, "untilMs": 2 })
            },
            HostOp::Log {
                value: json!("hello")
            },
            HostOp::Emit {
                value: json!({ "e": 1 })
            },
        ]
    );
    assert_eq!(ran.usage.host_ops, 12);
}

#[test]
fn continue_is_an_op_and_the_run_ends_normally() {
    let mut fake = sandbox(
        r#"step: async (ctx, args) => { const id = await ctx.jobs.continue({ next: args.n + 1 }); return id; }"#,
    );
    let ran = fake.run("p", "step", json!({ "n": 1 }));
    // The orchestrator knows from the answered op that it continued.
    assert_eq!(ran.outcome, Outcome::Ok(json!("job-next")));
    assert_eq!(
        ran.ops,
        vec![HostOp::Continue {
            args: json!({ "next": 2 })
        }]
    );
}

#[test]
fn invoke_stays_local_and_is_bounded() {
    let mut fake = sandbox(
        r#"outer: async (ctx) => ({ inner: await ctx.invoke("inner", { x: 2 }) }),
           inner: async (_ctx, args) => args.x * 21,
           deep: async (ctx, n) => ctx.invoke("deep", n + 1),
           missing: async (ctx) => ctx.invoke("nope", null)"#,
    );
    let ran = fake.run("p", "outer", json!({}));
    assert_eq!(ran.ok(), &json!({ "inner": 42 }));
    assert!(ran.ops.is_empty(), "invoke must not cross the socket");
    let deep = fake.run("p", "deep", json!(0));
    assert_eq!(deep.failure().code, "invocation_depth");
    assert_eq!(deep.failure().kind, FailureKind::User);
    let missing = fake.run("p", "missing", json!({}));
    assert_eq!(missing.failure().code, "unknown_function");
    let top = fake.run("p", "notAFunction", json!({}));
    assert_eq!(top.failure().code, "unknown_function");
}

#[test]
fn console_is_fire_and_forget_logging() {
    let mut fake = sandbox(
        r#"talk: async () => { console.log("a", 1); console.error(new Error("boom")); console.info(10n); return 1; }"#,
    );
    let request = fake.request("p", "talk", json!({}), Default::default());
    let exec = fake.start(request);
    // Never answered: console calls must not wait.
    let ran = fake.finish_with(&exec, |_| None);
    assert_eq!(ran.ok(), &json!(1));
    assert_eq!(
        ran.ops[0],
        HostOp::Log {
            value: json!(["a", 1])
        }
    );
    let HostOp::Log {
        value: Value::String(stack),
    } = &ran.ops[1]
    else {
        panic!()
    };
    assert!(stack.starts_with("Error: boom"), "{stack}");
    assert_eq!(ran.ops[2], HostOp::Log { value: json!("10") });
}

#[test]
fn operation_errors_are_catchable_with_a_code() {
    let mut fake = sandbox(
        r#"catchIt: async (ctx) => { try { await ctx.state.get("missing"); return "no"; } catch (e) { return { code: e.code, message: e.message, error: e instanceof Error }; } },
           leave: async (ctx) => ctx.state.get("missing"),
           quota: async (ctx) => ctx.state.get("quota"),
           rethrown: async (ctx) => { try { await ctx.state.get("quota"); } catch (e) { throw e; } },
           forged: async () => { const e = new Error("fake"); e.code = "storage_busy"; throw e; }"#,
    );
    let ran = fake.run("p", "catchIt", json!({}));
    assert_eq!(
        ran.ok(),
        &json!({ "code": "state_missing", "message": "no such key", "error": true })
    );
    let left = fake.run("p", "leave", json!({}));
    assert_eq!(left.failure().code, "state_missing");
    assert_eq!(left.failure().kind, FailureKind::User);
    // An uncaught op error keeps the kind the orchestrator gave it.
    for f in ["quota", "rethrown"] {
        let ran = fake.run("p", f, json!({}));
        assert_eq!(
            (ran.failure().kind, ran.failure().code.as_str()),
            (FailureKind::Limit, "state_too_large"),
            "{f}"
        );
    }
    // A guest cannot pass its own errors off as infrastructure (retried) ones.
    let forged = fake.run("p", "forged", json!({}));
    assert_eq!(forged.failure().code, "program_error");
    assert!(forged.failure().message.contains("fake"));
}

#[test]
fn wallet_trades_iterate_hours_as_typed_arrays() {
    let mut fake = sandbox(&format!(
        r#"read: async (ctx) => {{
            const out = [];
            for await (const b of ctx.data.walletTrades("{WALLET}", {w})) {{
                out.push({{
                    hour: b.hour, length: b.length, source: b.source, complete: b.complete,
                    types: [b.line, b.op, b.slot, b.timeMs, b.side, b.mint, b.pool, b.trader, b.tokenRaw, b.tokenAmount].map((a) => a.constructor.name),
                    trader: b.addresses[b.trader[0]], mint: b.addresses[b.mint[0]], pool: b.pool[0],
                    raw: typeof b.tokenRaw[0], firstRaw: String(b.tokenRaw[0]), ownBuffers: b.line.buffer !== b.op.buffer,
                    sigs: b.signatures === undefined, nan: Number.isNaN(b.priceUsd[0]),
                }});
            }}
            return out;
        }}"#,
        w = window(4)
    ));
    let ran = fake.run("p", "read", json!({}));
    let batches = ran.ok().as_array().unwrap();
    assert_eq!(batches.len(), 3, "empty hours are skipped");
    assert_eq!(
        batches
            .iter()
            .map(|b| b["hour"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [H0, H0 + 2, H0 + 3]
    );
    assert_eq!(batches[0]["length"], 3);
    assert_eq!(batches[0]["source"], "sealed");
    assert_eq!(
        batches[0]["types"],
        json!([
            "Uint32Array",
            "Uint16Array",
            "Float64Array",
            "Float64Array",
            "Uint8Array",
            "Uint32Array",
            "Int32Array",
            "Int32Array",
            "BigUint64Array",
            "Float64Array"
        ])
    );
    assert_eq!(batches[0]["trader"], WALLET);
    assert_eq!(batches[0]["mint"], MINT);
    assert_eq!(batches[0]["pool"], -1);
    assert_eq!(batches[0]["raw"], "bigint");
    assert_eq!(batches[0]["firstRaw"], "1000000");
    assert_eq!(batches[0]["ownBuffers"], true);
    assert_eq!(batches[0]["sigs"], true);
    assert_eq!(batches[0]["nan"], true);
    assert_eq!(ran.usage.read_calls, 4, "three batches and the end");
    assert!(ran.usage.read_bytes > 0);
}

#[test]
fn token_trades_filter_side_and_signatures() {
    let mut fake = sandbox(&format!(
        r#"read: async (ctx) => {{
            const w = {w};
            let sells = 0, sigs = [];
            for await (const b of ctx.data.tokenTrades("{MINT}", {{ ...w, side: "sell", withSignatures: true }})) {{
                for (let i = 0; i < b.length; i++) if (b.side[i] !== 1) throw new Error("not a sell");
                sells += b.length;
                sigs.push(b.signatures.length === b.length);
            }}
            return {{ sells, sigs }};
        }}"#,
        w = window(4)
    ));
    let ran = fake.run("p", "read", json!({}));
    assert_eq!(
        ran.ok(),
        &json!({ "sells": 3 + 4 + 5, "sigs": [true, true, true] })
    );
}

#[test]
fn market_columns_only_when_asked() {
    let mut fake = sandbox(&format!(
        r#"read: async (ctx) => {{
            const w = {w};
            const out = [];
            for await (const b of ctx.data.tokenTrades("{MINT}", w)) out.push({{ market: b.market === undefined }});
            for await (const b of ctx.data.tokenTrades("{MINT}", {{ ...w, withMarket: true }})) {{
                const m = b.market;
                out.push({{
                    reserve: typeof m.tokenReserve[0], first: String(m.tokenReserve[0]),
                    fee: m.poolFeeBps[0], signer: b.addresses[m.signer[0]], priority: String(m.priorityFeeRaw[0]),
                    flags: m.flags[0], event: m.event[0], len: m.flags.length === b.length,
                    kinds: [m.tokenReserve, m.flags, m.event, m.signer].map((a) => a.constructor.name),
                }});
            }}
            return out;
        }}"#,
        w = window(4)
    ));
    let ran = fake.run("p", "read", json!({}));
    let out = ran.ok().as_array().unwrap();
    assert!(out[..3].iter().all(|b| b["market"] == true), "{out:?}");
    assert_eq!(out[3]["reserve"], "bigint");
    assert_eq!(out[3]["first"], "800000000000000");
    assert_eq!(out[3]["fee"], 125.0);
    assert_eq!(out[3]["signer"], WALLET);
    assert_eq!(out[3]["priority"], "21004");
    assert_eq!(out[3]["flags"], 35 | 1024 | 2048);
    assert_eq!(out[3]["event"], 0);
    assert_eq!(out[3]["len"], true);
    assert_eq!(
        out[3]["kinds"],
        json!(["BigUint64Array", "Uint16Array", "Uint8Array", "Int32Array"])
    );
}

#[test]
fn signed_virtual_reserves_only_when_named() {
    let mut fake = sandbox(&format!(
        r#"read: async (ctx) => {{
            const w = {w};
            const out = [];
            for await (const b of ctx.data.tokenTrades("{MINT}", {{ ...w, withMarket: true, columns: ["line"] }}))
                out.push({{ signed: b.market.virtualQuoteReserveSigned === undefined, plain: b.market.virtualQuoteReserve.constructor.name }});
            for await (const b of ctx.data.tokenTrades("{MINT}", {{ ...w, withMarket: true, columns: ["line", "market.virtualQuoteReserveSigned"] }})) {{
                const m = b.market;
                out.push({{
                    kind: m.virtualQuoteReserveSigned.constructor.name, first: String(m.virtualQuoteReserveSigned[0]),
                    token: m.virtualTokenReserveSigned === undefined, flags: m.flags[0],
                    len: m.virtualQuoteReserveSigned.length === b.length,
                }});
            }}
            return out;
        }}"#,
        w = window(4)
    ));
    let ran = fake.run("p", "read", json!({}));
    let out = ran.ok().as_array().unwrap();
    assert!(
        out[..3]
            .iter()
            .all(|b| b["signed"] == true && b["plain"] == "BigUint64Array"),
        "{out:?}"
    );
    assert_eq!(out[3]["kind"], "BigInt64Array");
    assert_eq!(out[3]["first"], "30000000000");
    assert_eq!(out[3]["token"], true, "only the column named");
    assert_eq!(out[3]["len"], true);
}

#[test]
fn quote_price_sol_only_when_named() {
    let mut h = history();
    let mut b = sample_batch(H0, 2, WALLET, MINT);
    b.quote_price_sol = vec![0.00675, f64::NAN];
    h.add_token(MINT, b);
    let mut fake = Fake::in_process(h, 2);
    fake.load(
        "p",
        &program(&format!(
            r#"read: async (ctx) => {{
                const w = {w};
                const out = [];
                for await (const b of ctx.data.tokenTrades("{MINT}", w))
                    out.push({{ absent: b.quotePriceSol === undefined }});
                for await (const b of ctx.data.tokenTrades("{MINT}", {{ ...w, columns: ["line", "quotePriceSol"] }}))
                    out.push({{
                        kind: b.quotePriceSol.constructor.name,
                        len: b.quotePriceSol.length === b.length,
                        first: b.quotePriceSol[0],
                        secondIsNaN: Number.isNaN(b.quotePriceSol[1]),
                    }});
                return out;
            }}"#,
            w = window(1)
        )),
    )
    .unwrap();
    let ran = fake.run("p", "read", json!({}));
    let out = ran.ok().as_array().unwrap();
    assert_eq!(out[0]["absent"], true);
    assert_eq!(out[1]["kind"], "Float64Array");
    assert_eq!(out[1]["len"], true);
    assert!((out[1]["first"].as_f64().unwrap() - 0.00675).abs() < 1e-12);
    assert_eq!(out[1]["secondIsNaN"], true);
}

/// `tokenOwner`: an `Int32Array` of addresses (`-1` none), only when named.
#[test]
fn token_owner_only_when_named() {
    const OWNER: &str = "44gphomgwHFbjcMLdP2T8RjaDp4RaAHvFnom9cUURs63";
    let mut h = history();
    let mut b = sample_batch(H0, 2, WALLET, MINT);
    b.addresses.push(OWNER.into());
    b.token_owner = vec![b.addresses.len() as i32 - 1, -1];
    h.add_token(MINT, b);
    let mut fake = Fake::in_process(h, 2);
    fake.load(
        "p",
        &program(&format!(
            r#"read: async (ctx) => {{
                const w = {w};
                const out = [];
                for await (const b of ctx.data.tokenTrades("{MINT}", w))
                    out.push({{ absent: b.tokenOwner === undefined }});
                for await (const b of ctx.data.tokenTrades("{MINT}", {{ ...w, columns: ["trader", "tokenOwner"] }}))
                    out.push({{
                        kind: b.tokenOwner.constructor.name,
                        first: b.addresses[b.tokenOwner[0]],
                        second: b.tokenOwner[1],
                        trader: b.addresses[b.trader[0]],
                    }});
                return out;
            }}"#,
            w = window(1)
        )),
    )
    .unwrap();
    let ran = fake.run("p", "read", json!({}));
    let out = ran.ok().as_array().unwrap();
    assert_eq!(out[0]["absent"], true);
    assert_eq!(out[1]["kind"], "Int32Array");
    assert_eq!(out[1]["first"], OWNER);
    assert_eq!(out[1]["second"], -1);
    assert_eq!(out[1]["trader"], WALLET);
}

#[test]
fn partial_hours_need_allow_partial() {
    let since = H0 * 3_600_000;
    let mut fake = sandbox(&format!(
        r#"strict: async (ctx) => {{
            try {{ for await (const b of ctx.data.walletTrades("{WALLET}", {{ sinceMs: {since}, untilMs: {until} }})) {{}} }}
            catch (e) {{ return e.code; }}
        }},
        lax: async (ctx) => {{
            const out = [];
            for await (const b of ctx.data.walletTrades("{WALLET}", {{ sinceMs: {since}, untilMs: {until}, allowPartial: true }}))
                out.push([b.complete, b.skipped, b.source]);
            return out.at(-1);
        }},
        bad: async (ctx) => {{ for await (const b of ctx.data.walletTrades("{WALLET}", {{ sinceMs: 5, untilMs: 1 }})) {{}} }}"#,
        until = since + 11 * 3_600_000
    ));
    assert_eq!(
        fake.run("p", "strict", json!({})).ok(),
        &json!("partial_coverage")
    );
    assert_eq!(
        fake.run("p", "lax", json!({})).ok(),
        &json!([false, 1, "live"])
    );
    let bad = fake.run("p", "bad", json!({}));
    assert_eq!(bad.failure().code, "invalid_window");
    assert_eq!(bad.failure().kind, FailureKind::User);
}

#[test]
fn early_break_stops_reading() {
    let mut fake = sandbox(&format!(
        r#"first: async (ctx) => {{ for await (const b of ctx.data.walletTrades("{WALLET}", {w})) return b.hour; }}"#,
        w = window(4)
    ));
    let ran = fake.run("p", "first", json!({}));
    assert_eq!(ran.ok(), &json!(H0));
    assert_eq!(ran.usage.read_calls, 1);
}

#[test]
fn totals_and_volume_search_keep_json() {
    let mut fake = sandbox(&format!(
        r#"small: async (ctx) => {{
            const totals = await ctx.data.tokenTotals("{MINT}");
            const pages = [];
            for await (const page of ctx.data.volumeSearch({{ since: 1, until: 2, minVolume: 10 }})) pages.push(page);
            return {{ totals, pages }};
        }}"#
    ));
    let ran = fake.run("p", "small", json!({}));
    assert_eq!(ran.ok()["totals"], json!({ "mint": MINT, "trades": 42 }));
    assert_eq!(
        ran.ok()["pages"],
        json!([{ "items": [{ "mint": MINT }], "nextCursor": null }])
    );
}

#[test]
fn token_info_returns_metadata_and_creation() {
    let mut h = history();
    let metadata = json!({ "name": "Coin", "symbol": "C", "decimals": 6, "source": "sealed" });
    h.totals.insert(
        MINT.into(),
        json!({ "mint": MINT, "known": true, "sinceCreation": { "createdMs": 5 },
            "creation": { "timeMs": 5 }, "metadata": metadata }),
    );
    let mut fake = Fake::in_process(h, 1);
    let code = program(&format!(
        r#"info: async (ctx) => [await ctx.data.tokenInfo("{MINT}"), await ctx.data.tokenInfo("other")],
           bad: async (ctx) => {{ try {{ await ctx.data.tokenInfo(1); }} catch (e) {{ return e.code; }} }}"#
    ));
    fake.load("p", &code).unwrap();
    let ran = fake.run("p", "info", json!({}));
    assert_eq!(
        ran.ok()[0],
        json!({ "mint": MINT, "known": true, "createdMs": 5, "creation": { "timeMs": 5 }, "metadata": metadata })
    );
    assert_eq!(
        ran.ok()[1],
        json!({ "mint": "other", "known": false, "createdMs": null, "creation": null, "metadata": null })
    );
    assert_eq!(ran.usage.read_calls, 2);
    assert_eq!(
        fake.run("p", "bad", json!({})).ok(),
        &json!("invalid_argument")
    );
}

#[test]
fn storage_errors_are_retryable_failures() {
    let mut h = history();
    h.fail_with = Some(ReadError {
        code: "storage_busy".into(),
        message: "index locked".into(),
        retry_after_ms: Some(250),
    });
    let mut fake = Fake::in_process(h, 1);
    let code = program(&format!(
        r#"caught: async (ctx) => {{ try {{ for await (const b of ctx.data.walletTrades("{WALLET}", {w})) {{}} }} catch (e) {{ return [e.code, e.retryAfterMs]; }} }},
           uncaught: async (ctx) => {{ for await (const b of ctx.data.walletTrades("{WALLET}", {w})) {{}} }}"#,
        w = window(2)
    ));
    fake.load("p", &code).unwrap();
    assert_eq!(
        fake.run("p", "caught", json!({})).ok(),
        &json!(["storage_busy", 250])
    );
    let ran = fake.run("p", "uncaught", json!({}));
    assert_eq!(ran.failure().code, "storage_busy");
    assert_eq!(ran.failure().kind, FailureKind::Infrastructure);
}

#[test]
fn sdk_errors_cannot_be_relabelled_by_the_guest() {
    let mut h = history();
    h.fail_with = Some(ReadError {
        code: "storage_busy".into(),
        message: "index locked".into(),
        retry_after_ms: None,
    });
    let mut fake = Fake::in_process(h, 1);
    let code = program(&format!(
        r#"relabel: async (ctx) => {{
            try {{ for await (const b of ctx.data.walletTrades("{WALLET}", {w})) {{}} }}
            catch (e) {{ e.code = "chosen_code"; e.message = "chosen message"; throw e; }}
        }},
           userError: async (ctx) => {{
            try {{ await ctx.state.get("missing"); }}
            catch (e) {{ e.code = "storage_busy"; throw e; }}
        }}"#,
        w = window(2)
    ));
    fake.load("p", &code).unwrap();
    let ran = fake.run("p", "relabel", json!({}));
    let f = ran.failure();
    assert_eq!(
        (f.kind, f.code.as_str(), f.message.as_str()),
        (FailureKind::Infrastructure, "storage_busy", "index locked")
    );
    let ran = fake.run("p", "userError", json!({}));
    let f = ran.failure();
    assert_eq!(
        (f.kind, f.code.as_str()),
        (FailureKind::User, "state_missing")
    );
}

#[test]
fn guest_getters_and_value_of_cannot_reenter_natives() {
    // A getter that answers a number when checked, then an object whose
    // `valueOf` calls `console.log` (a native) when used: it used to run
    // inside `N.read` while the execution state was borrowed (panic, the
    // whole account process aborted).
    let mut fake = sandbox(&format!(
        r#"reenter: async (ctx) => {{
            const out = [];
            const evil = {{ valueOf() {{ console.log("valueOf"); return 0; }}, toString() {{ console.log("toString"); return "x"; }} }};
            let n = 0;
            const since = {H0} * 3600000;
            const w = {{ get sinceMs() {{ return n++ === 0 ? since : evil; }}, untilMs: since + 2 * 3600000,
                         get side() {{ return n++ === 1 ? "any" : evil; }} }};
            let rows = 0;
            for await (const b of ctx.data.walletTrades("{WALLET}", w)) rows += b.length;
            out.push(rows);
            for (const bad of [{{ sinceMs: evil, untilMs: 1 }}, {{ sinceMs: 0, untilMs: 1, side: evil }}]) {{
              try {{ for await (const b of ctx.data.walletTrades("{WALLET}", bad)) {{}} out.push("read"); }}
              catch (e) {{ out.push(e.code); }}
            }}
            const totals = await ctx.data.tokenTotals("{MINT}", {{ quote: evil }});
            out.push(totals.trades);
            out.push(new TextEncoder().encode(evil).length);
            return out;
        }},
        after: async () => "alive""#
    ));
    let ran = fake.run("p", "reenter", json!({}));
    assert_eq!(
        ran.ok(),
        &json!([3, "invalid_argument", "invalid_argument", 42, 1])
    );
    assert_eq!(fake.run("p", "after", json!({})).ok(), &json!("alive"));
}

#[test]
fn web_helpers_work() {
    let mut fake = sandbox(
        r#"helpers: async () => {
            const bytes = new TextEncoder().encode("héllo €");
            const into = new Uint8Array(4);
            const partial = new TextEncoder().encodeInto("€€", into);
            let fatal;
            try { new TextDecoder("utf-8", { fatal: true }).decode(new Uint8Array([0xff])); } catch (e) { fatal = e instanceof TypeError; }
            const original = { d: new Date(5), m: new Map([[1, { a: [1, 2] }]]), s: new Set([1]), t: new Float64Array([1.5]), big: 10n };
            original.self = original;
            const copy = structuredClone(original);
            let cloneError;
            try { structuredClone({ f() {} }); } catch (e) { cloneError = e.name; }
            const random = crypto.getRandomValues(new Uint32Array(8));
            let quota;
            try { crypto.getRandomValues(new Uint8Array(70000)); } catch (e) { quota = true; }
            let floats;
            try { crypto.getRandomValues(new Float64Array(2)); } catch (e) { floats = e instanceof TypeError; }
            return {
                bytes: bytes.length, text: new TextDecoder().decode(bytes), bom: new TextDecoder().decode(new Uint8Array([0xef, 0xbb, 0xbf, 0x61])),
                partial, fatal, lossy: new TextDecoder().decode(new Uint8Array([0x61, 0xff])),
                clone: [copy !== original, copy.self === copy, copy.d.getTime(), copy.m.get(1).a[1], copy.s.has(1), copy.t[0], typeof copy.big, copy.t !== original.t],
                cloneError, randomNonZero: random.some((x) => x !== 0), quota, floats,
            };
        }"#,
    );
    let ran = fake.run("p", "helpers", json!({}));
    assert_eq!(
        ran.ok(),
        &json!({
            "bytes": 10, "text": "héllo €", "bom": "a", "partial": { "read": 1, "written": 3 }, "fatal": true,
            "lossy": "a\u{fffd}", "clone": [true, true, 5, 2, true, 1.5, "bigint", true],
            "cloneError": "DataCloneError", "randomNonZero": true, "quota": true, "floats": true
        })
    );
}

#[test]
fn programs_must_await_their_operations() {
    let mut fake = sandbox(
        r#"forget: async (ctx) => { ctx.state.set("a", 1); return 1; },
           hang: async () => { await new Promise(() => {}); },
           bigint: async () => 1n,
           nothing: async () => undefined"#,
    );
    let request = fake.request("p", "forget", json!({}), Default::default());
    let exec = fake.start(request);
    let ran = fake.finish_with(&exec, |_| None);
    assert_eq!(ran.failure().code, "unawaited_operation");
    assert_eq!(
        fake.run("p", "hang", json!({})).failure().code,
        "program_stalled"
    );
    assert_eq!(
        fake.run("p", "bigint", json!({})).failure().code,
        "invalid_result"
    );
    assert_eq!(fake.run("p", "nothing", json!({})).ok(), &json!(null));
}

#[test]
fn bad_arguments_are_catchable() {
    let mut fake = sandbox(
        r#"bad: async (ctx) => {
            const codes = [];
            for (const f of [
              () => ctx.data.walletTrades(1, { sinceMs: 0, untilMs: 1 }),
              () => ctx.data.walletTrades("w", null),
              () => ctx.data.walletTrades("w", { sinceMs: 0, untilMs: 1, side: "both" }),
            ]) { try { f(); } catch (e) { codes.push(e.code); } }
            try { await ctx.state.set("k", 1n); } catch (e) { codes.push(e.code); }
            try { await ctx.state.set("k", "x".repeat(7 * 1024 * 1024)); } catch (e) { codes.push(e.code); }
            return codes;
        }"#,
    );
    let ran = fake.run("p", "bad", json!({}));
    assert_eq!(ran.ok(), &json!(vec!["invalid_argument"; 5]));
    assert!(ran.ops.is_empty());
}
