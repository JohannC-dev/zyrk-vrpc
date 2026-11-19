//! `ctx.data` trade reads with `columns`: the batch holds only those
//! columns (and `market.flags` alone without `withMarket`), the request
//! reaches the reader with its column set, an unknown name or a non-array is
//! refused, fewer columns count fewer read bytes; batched reads (hints)
//! carry the set too (a hint goes out for two waiting reads or more).
mod common;
use common::*;
use funrun_proto::columns::{HistoryReader, ReadError, ReadRequest, ReadResult, column};
use funrun_proto::ipc::Outcome;
use funrun_sandbox::memory::sample_batch;
use funrun_sandbox::{MemoryHistory, SandboxConfig};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

const H0: i64 = 498_192;
const W: &str = "sinceMs: 498192 * 3600000, untilMs: 498195 * 3600000";

#[derive(Default)]
struct Seen {
    inner: MemoryHistory,
    requests: Mutex<Vec<Option<u64>>>,
    hinted: Mutex<Vec<Option<u64>>>,
}
impl HistoryReader for Seen {
    fn read_hour(&self, r: &ReadRequest) -> ReadResult {
        self.requests.lock().unwrap().push(r.columns);
        self.inner.read_hour(r)
    }
    fn hint_reads(&self, requests: &[ReadRequest]) {
        self.hinted
            .lock()
            .unwrap()
            .extend(requests.iter().map(|r| r.columns));
    }
    fn token_totals(&self, _: &str, _: Option<&str>) -> Result<Value, ReadError> {
        Ok(Value::Null)
    }
    fn volume_search(&self, _: &[(String, String)]) -> Result<Value, ReadError> {
        Ok(Value::Null)
    }
}

fn reader() -> Arc<Seen> {
    let mut inner = MemoryHistory::default();
    for m in ["MintA", "MintB", "MintC"] {
        for h in 0..3 {
            inner.add_token(m, sample_batch(H0 + h, 3 + h as usize, "Wallet1", m));
        }
    }
    Arc::new(Seen {
        inner,
        ..Seen::default()
    })
}

fn code() -> String {
    program(&format!(
        r#"
        read: async (ctx, a) => {{
          const out = [];
          for await (const b of ctx.data.tokenTrades(a.mint, {{ {W}, columns: a.columns }})) {{
            out.push({{ keys: Object.keys(b), market: b.market ? Object.keys(b.market) : null,
              addresses: b.addresses, trader: b.trader ? Array.from(b.trader) : null,
              time: b.timeMs ? Array.from(b.timeMs) : null, length: b.length }});
          }}
          return out;
        }},
        both: async (ctx, a) => Promise.all(["MintA", "MintB", "MintC"].map(async (m) => {{
          const r = await ctx.data.tokenTrades(m, {{ {W}, columns: a.columns }})[Symbol.asyncIterator]().next();
          return Object.keys(r.value).length;
        }})),
        bad: async (ctx, a) => {{
          try {{ for await (const b of ctx.data.tokenTrades("MintA", {{ {W}, columns: a.columns }})) {{}} return "ok"; }}
          catch (e) {{ return e.code; }}
        }},
        listed: async (ctx, a) => {{
          const out = [];
          for await (const b of ctx.data.tokenTrades(a.mint, {{
            {W},
            withMarket: !!a.withMarket,
            withEvents: !!a.withEvents,
            columns: a.columns,
            marketColumns: a.marketColumns,
          }})) {{
            out.push({{
              keys: Object.keys(b),
              market: b.market ? Object.keys(b.market) : null,
              length: b.length,
            }});
          }}
          return out;
        }},
        badMarketCols: async (ctx, a) => {{
          try {{
            for await (const b of ctx.data.tokenTrades("MintA", {{ {W}, columns: ["line"], marketColumns: a.mc }})) {{}}
            return "ok";
          }} catch (e) {{ return e.code; }}
        }},
        "#
    ))
}

fn run(r: Arc<Seen>, batch: bool, function: &str, args: Value) -> (Value, u64) {
    let mut fake = Fake::with_config(
        r,
        SandboxConfig {
            workers: 1,
            batch_reads: batch,
            ..SandboxConfig::default()
        },
    );
    fake.load("p", &code()).unwrap();
    let ran = fake.run("p", function, args);
    let v = match &ran.outcome {
        Outcome::Ok(v) => v.clone(),
        Outcome::Failed(f) => json!({ "failed": f.code, "message": f.message }),
    };
    (v, ran.usage.read_bytes)
}

const SCALARS: [&str; 6] = [
    "hour",
    "source",
    "complete",
    "skipped",
    "length",
    "addresses",
];

#[test]
fn a_read_with_columns_gets_those_columns_only() {
    let r = reader();
    let (all, all_bytes) = run(
        r.clone(),
        false,
        "read",
        json!({ "mint": "MintA", "columns": null }),
    );
    assert_eq!(r.requests.lock().unwrap()[0], None);
    let (some, some_bytes) = run(
        r.clone(),
        false,
        "read",
        json!({ "mint": "MintA", "columns": ["timeMs", "trader", "market.flags"] }),
    );
    assert_eq!(
        r.requests.lock().unwrap().last().unwrap(),
        &Some(column::TIME_MS | column::TRADER | column::M_FLAGS)
    );
    let (all, some) = (all.as_array().unwrap(), some.as_array().unwrap());
    assert_eq!(all.len(), 3);
    assert_eq!(all.len(), some.len());
    for (a, s) in all.iter().zip(some) {
        let mut want: Vec<&str> = SCALARS.to_vec();
        want.extend(["timeMs", "trader", "market"]);
        let keys: Vec<&str> = s["keys"]
            .as_array()
            .unwrap()
            .iter()
            .map(|k| k.as_str().unwrap())
            .collect();
        assert_eq!(keys, want);
        assert_eq!(s["market"], json!(["flags"]));
        assert_eq!(s["time"], a["time"]);
        assert_eq!(s["length"], a["length"]);
        // The same traders, a dictionary of traders only.
        let names = |b: &Value| -> Vec<Value> {
            b["trader"]
                .as_array()
                .unwrap()
                .iter()
                .map(|i| b["addresses"][i.as_u64().unwrap() as usize].clone())
                .collect()
        };
        assert_eq!(names(a), names(s));
        assert_eq!(s["addresses"], json!(["Wallet1"]));
        assert_eq!(a["keys"].as_array().unwrap().len(), SCALARS.len() + 22);
    }
    assert!(some_bytes * 3 < all_bytes, "{some_bytes} vs {all_bytes}");
    // No column at all: lengths only.
    let (none, _) = run(r, false, "read", json!({ "mint": "MintA", "columns": [] }));
    assert_eq!(none[0]["keys"].as_array().unwrap().len(), SCALARS.len());
    assert_eq!(none[0]["addresses"], json!([]));
}

#[test]
fn unknown_columns_and_non_arrays_are_refused() {
    for bad in [
        json!(["timeMs", "nope"]),
        json!("timeMs"),
        json!([1]),
        json!({ "0": "line" }),
    ] {
        let (v, _) = run(reader(), false, "bad", json!({ "columns": bad }));
        assert_eq!(v, json!("invalid_argument"), "{bad}");
    }
}

#[test]
fn batched_reads_and_their_hints_carry_the_columns() {
    let mask = column::LINE | column::OP;
    for batch in [false, true] {
        let r = reader();
        let (v, _) = run(
            r.clone(),
            batch,
            "both",
            json!({ "columns": ["line", "op"] }),
        );
        assert_eq!(v, json!(vec![SCALARS.len() + 2; 3]));
        assert!(r.requests.lock().unwrap().iter().all(|c| *c == Some(mask)));
        let hinted = r.hinted.lock().unwrap();
        assert!(hinted.iter().all(|c| *c == Some(mask)));
        assert_eq!(hinted.is_empty(), !batch);
    }
}

#[test]
fn market_columns_listed_keeps_only_listed_market_columns() {
    let r = reader();
    // Default (`marketColumns` omitted / "all"): `withEvents` keeps all 12 non-signed market columns.
    let (all, _) = run(
        r.clone(),
        false,
        "listed",
        json!({ "mint": "MintA", "withEvents": true, "columns": ["line", "market.event", "market.flags"] }),
    );
    assert_eq!(all[0]["market"].as_array().unwrap().len(), 12);

    // Opt-in `marketColumns: "listed"`: keeps ONLY the listed market columns.
    let (listed, _) = run(
        r.clone(),
        false,
        "listed",
        json!({
            "mint": "MintA",
            "withEvents": true,
            "columns": ["line", "market.event", "market.flags"],
            "marketColumns": "listed"
        }),
    );
    assert_eq!(listed[0]["market"], json!(["flags", "event"]));

    // Invalid `marketColumns` value is refused with `invalid_argument`.
    for bad in [json!("none"), json!(true), json!(1)] {
        let (v, _) = run(r.clone(), false, "badMarketCols", json!({ "mc": bad }));
        assert_eq!(v, json!("invalid_argument"), "{bad}");
    }
}
