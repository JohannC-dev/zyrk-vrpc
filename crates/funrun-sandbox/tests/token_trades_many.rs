//! `ctx.data.tokenTradesMany`: each token's batches are those of its own
//! `tokenTrades` read (same columns, same read bytes), tagged with `token`
//! and `tokenIndex`, in increasing hour then token order; with batched
//! reads too. Bad requests are refused at the call; a read is closed at its
//! end, on `break` and on an error (at most 8 open at once).
mod common;
use common::*;
use funrun_proto::ipc::Outcome;
use funrun_sandbox::memory::sample_batch;
use funrun_sandbox::{MemoryHistory, SandboxConfig};
use serde_json::{Value, json};
use std::sync::Arc;

const H0: i64 = 498_192;

fn reader() -> Arc<MemoryHistory> {
    let mut m = MemoryHistory::default();
    for (k, mint) in ["MintA", "MintB", "MintC"].iter().enumerate() {
        for h in 0..4 {
            // MintB skips hour 1, MintC starts at hour 2.
            if (k == 1 && h == 1) || (k == 2 && h < 2) {
                continue;
            }
            m.add_token(
                mint,
                sample_batch(H0 + h, 2 + h as usize + k, "Wallet1", mint),
            );
        }
    }
    Arc::new(m)
}

fn program_text() -> String {
    program(
        r#"
        own: async (ctx, a) => {
          const out = [];
          for (const [i, w] of a.tokens.entries()) {
            for await (const b of ctx.data.tokenTrades(w.mint, { sinceMs: w.sinceMs, untilMs: w.untilMs, columns: a.columns, side: a.side }))
              out.push([i, rowsOf(b)]);
          }
          return out;
        },
        many: async (ctx, a) => {
          const out = [];
          for await (const b of ctx.data.tokenTradesMany({ tokenWindows: a.tokens, columns: a.columns, side: a.side })) {
            if (b.token !== a.tokens[b.tokenIndex].mint) throw new Error("token");
            out.push([b.tokenIndex, rowsOf(b), b.hour]);
          }
          return out;
        },
        shared: async (ctx, a) => {
          const out = [];
          for await (const b of ctx.data.tokenTradesMany({ tokens: a.mints, sinceMs: a.sinceMs, untilMs: a.untilMs }))
            out.push([b.tokenIndex, b.token, b.hour, b.length]);
          return out;
        },
        bad: async (ctx, a) => {
          try {
            for await (const b of ctx.data.tokenTradesMany(a.q)) {}
            return "ok";
          } catch (e) { return e.code; }
        },
        breaks: async (ctx, a) => {
          let n = 0;
          for (let k = 0; k < 20; k++)
            for await (const b of ctx.data.tokenTradesMany({ tokens: ["MintA", "MintB"], sinceMs: a.sinceMs, untilMs: a.untilMs })) { n++; break; }
          return n;
        },
        leaks: async (ctx, a) => {
          const its = [];
          try {
            for (let k = 0; k < 9; k++) {
              const it = ctx.data.tokenTradesMany({ tokens: ["MintA"], sinceMs: a.sinceMs, untilMs: a.untilMs })[Symbol.asyncIterator]();
              await it.next();
              its.push(it);
            }
            return "ok";
          } catch (e) { return e.code; }
        },
        "#,
    )
}

fn run(batch: bool, function: &str, args: Value) -> (Value, u64) {
    let mut fake = Fake::with_config(
        reader(),
        SandboxConfig {
            workers: 1,
            batch_reads: batch,
            ..SandboxConfig::default()
        },
    );
    let text = format!(
        "{}\n{}",
        r#"globalThis.rowsOf = (b) => JSON.stringify({ hour: b.hour, keys: Object.keys(b).filter((k) => k !== "token" && k !== "tokenIndex"),
          length: b.length, complete: b.complete, addresses: b.addresses, time: b.timeMs ? Array.from(b.timeMs) : null,
          side: b.side ? Array.from(b.side) : null, line: b.line ? Array.from(b.line) : null });"#,
        program_text()
    );
    fake.load("p", &text).unwrap();
    let ran = fake.run("p", function, args);
    let v = match &ran.outcome {
        Outcome::Ok(v) => v.clone(),
        Outcome::Failed(f) => json!({ "failed": f.code, "message": f.message }),
    };
    (v, ran.usage.read_bytes)
}

const H: i64 = 3_600_000;

#[test]
fn each_tokens_batches_are_those_of_its_own_read() {
    let w = |m: &str, a: i64, b: i64| json!({ "mint": m, "sinceMs": (H0 + a) * H, "untilMs": (H0 + b) * H });
    let lists = vec![
        vec![
            w("MintA", 0, 4),
            w("MintB", 0, 4),
            w("MintC", 0, 4),
            w("Nope", 0, 4),
        ],
        vec![
            w("MintC", 0, 4),
            w("MintA", 1, 3),
            w("MintA", 0, 2),
            w("MintB", 2, 4),
        ],
        // More tokens than one call reads (`STEP_READS`): turns given back.
        (0..150)
            .map(|i| match i % 50 {
                0 => w("MintA", 0, 4),
                17 => w("MintB", 1, 4),
                33 => w("MintC", 0, 3),
                _ => w(&format!("Nope{i}"), 0, 4),
            })
            .collect(),
    ];
    for batch in [false, true] {
        for tokens in &lists {
            for (columns, side) in [
                (json!(null), "any"),
                (json!(["timeMs", "side", "line"]), "any"),
                (json!(["timeMs"]), "buy"),
            ] {
                let args = json!({ "tokens": tokens, "columns": columns, "side": side });
                let (own, own_bytes) = run(batch, "own", args.clone());
                let (many, many_bytes) = run(batch, "many", args);
                let own = own.as_array().unwrap_or_else(|| panic!("{own}"));
                let many = many.as_array().unwrap_or_else(|| panic!("{many}"));
                assert!(!many.is_empty());
                // Increasing hour, then token order.
                let keys: Vec<(i64, i64)> = many
                    .iter()
                    .map(|v| (v[2].as_i64().unwrap(), v[0].as_i64().unwrap()))
                    .collect();
                assert!(keys.windows(2).all(|k| k[0] < k[1]), "{keys:?}");
                for i in 0..tokens.len() as i64 {
                    let a: Vec<&Value> = own.iter().filter(|v| v[0] == i).map(|v| &v[1]).collect();
                    let b: Vec<&Value> = many.iter().filter(|v| v[0] == i).map(|v| &v[1]).collect();
                    assert_eq!(a, b, "token {i} batch {batch}");
                }
                assert_eq!(own_bytes, many_bytes);
            }
        }
    }
}

#[test]
fn a_shared_window_reads_every_token() {
    let (v, _) = run(
        false,
        "shared",
        json!({ "mints": ["MintB", "MintA"], "sinceMs": H0 * H, "untilMs": (H0 + 2) * H }),
    );
    assert_eq!(
        v,
        json!([
            [0, "MintB", H0, 3],
            [1, "MintA", H0, 2],
            [1, "MintA", H0 + 1, 3]
        ])
    );
}

#[test]
fn bad_requests_are_refused() {
    let (since, until) = (H0 * H, (H0 + 2) * H);
    for (q, want) in [
        (json!(null), "invalid_argument"),
        (
            json!({ "sinceMs": since, "untilMs": until }),
            "invalid_argument",
        ),
        (
            json!({ "tokens": [], "sinceMs": since, "untilMs": until }),
            "invalid_argument",
        ),
        (
            json!({ "tokens": ["MintA"], "tokenWindows": [], "sinceMs": since, "untilMs": until }),
            "invalid_argument",
        ),
        (
            json!({ "tokens": ["MintA", 3], "sinceMs": since, "untilMs": until }),
            "invalid_argument",
        ),
        (
            json!({ "tokens": ["Mint\nA"], "sinceMs": since, "untilMs": until }),
            "invalid_argument",
        ),
        (
            json!({ "tokens": ["MintA"], "sinceMs": since }),
            "invalid_argument",
        ),
        (
            json!({ "tokenWindows": [{ "mint": "MintA", "sinceMs": since }] }),
            "invalid_argument",
        ),
        (
            json!({ "tokenWindows": ["MintA"], "sinceMs": since, "untilMs": until }),
            "invalid_argument",
        ),
        (
            json!({ "tokens": ["MintA"], "sinceMs": since, "untilMs": until, "columns": ["nope"] }),
            "invalid_argument",
        ),
        (
            json!({ "tokens": ["MintA"], "sinceMs": since, "untilMs": until, "side": "up" }),
            "invalid_argument",
        ),
        (
            json!({ "tokens": ["MintA"], "sinceMs": since, "untilMs": until, "marketColumns": "listed" }),
            "invalid_argument",
        ),
        (
            json!({ "tokens": ["MintA"], "sinceMs": until, "untilMs": since }),
            "invalid_window",
        ),
        (
            json!({ "tokens": ["MintA"], "sinceMs": since, "untilMs": until }),
            "ok",
        ),
    ] {
        let (v, _) = run(false, "bad", json!({ "q": q }));
        assert_eq!(v, json!(want), "{q}");
    }
}

#[test]
fn reads_are_closed_on_break_and_bounded() {
    let args = json!({ "sinceMs": H0 * H, "untilMs": (H0 + 2) * H });
    assert_eq!(run(false, "breaks", args.clone()).0, json!(20));
    assert_eq!(run(false, "leaks", args).0, json!("invalid_argument"));
}
