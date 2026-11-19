//! `ctx.data.tokenSnapshots` and `ctx.data.creatorHistory` through a real
//! sandbox: the state at 5 minutes of every token created in a window
//! equals the same computation written in JavaScript over
//! `ctx.data.tokenTrades` (`withOrder`, sequence time); errors.
mod common;
#[path = "../../history-columns/tests/support/mod.rs"]
mod support;
use common::*;
use funrun_proto::columns::HistoryReader;
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use support::{H, address, build_on_disk, trade};

const H0: i64 = 510_000;

fn rows(hour: i64) -> Vec<Value> {
    let mut v = Vec::new();
    let k = (hour - H0) as u64;
    for c in 0..3u64 {
        let m = address("smint", k * 3 + c);
        let creator = address("screator", c);
        let mut r = trade(
            &m,
            hour * H + 60_000 * c as i64,
            0,
            &[("buy", &creator, "1000000", "0.5")],
        );
        r["action"] = "create".into();
        r["pool"] = "pump".into();
        r.as_object_mut().unwrap().remove("poolId");
        v.push(r);
    }
    for i in 0..90u64 {
        let m = address("smint", k * 3 + i % 3);
        let w = address("sw", i % 7);
        let side = if i % 4 == 3 { "sell" } else { "buy" };
        let tok = format!("{}.{:06}", 10 + i * 3, i * 7);
        let q = format!("0.{:09}", 1 + i * 104_729);
        v.push(trade(
            &m,
            hour * H + 20_000 + i as i64 * 15_000,
            0,
            &[(side, &w, &tok, &q)],
        ));
    }
    // A creator sells at 4 minutes.
    v.push(trade(
        &address("smint", k * 3),
        hour * H + 240_000,
        0,
        &[("sell", &address("screator", 0), "400000", "0.2")],
    ));
    for (line, r) in v.iter_mut().enumerate() {
        r["_archiveLine"] = (line as u64).into();
    }
    v
}

fn bundle(mints: &[String]) -> String {
    program(&format!(
        r#"both: async (ctx, a) => {{
            const r = await ctx.data.tokenSnapshots({{ created: {{ sinceMs: a.since, untilMs: a.until }}, ages: [300000] }});
            const got = {{}};
            for (let i = 0; i < r.length; i++)
              got[r.columns.token[i]] = [r.columns.ageMs[i], r.columns.buys[i], r.columns.sells[i], r.columns.buyers[i],
                String(r.columns.buyQuoteRaw[i]), String(r.columns.creatorSoldRaw[i]), r.columns.lastPrice[i], r.columns.holders[i]];
            const want = {{}};
            for (const m of {mints:?}) {{
              let created = null, creator = null;
              for await (const b of ctx.data.tokenTrades(m, {{ sinceMs: a.since - 3600000, untilMs: a.until + 7200000, withEvents: true, allowPartial: true }}))
                for (let i = 0; i < b.length; i++)
                  if (b.side[i] === 2 && b.market.event[i] === 5 && created === null) {{
                    created = b.timeMs[i]; creator = b.addresses[b.market.signer[i]];
                  }}
              let eff = -Infinity, buys = 0, sells = 0, buyQ = 0n, crSold = 0n, last = NaN, lived = false;
              const buyers = new Set(), net = new Map();
              seq: for await (const b of ctx.data.tokenTrades(m, {{ sinceMs: a.since - 3600000, untilMs: a.until + 7200000, withOrder: true, allowPartial: true }}))
                for (let i = 0; i < b.length; i++) {{
                  eff = Math.max(eff, b.timeMs[i]);
                  if (eff >= created + 300000) {{ lived = true; break seq; }}
                  const w = b.trader[i] >= 0 ? b.addresses[b.trader[i]] : null;
                  const t = b.tokenRaw[i];
                  if (w !== null) net.set(w, (net.get(w) ?? 0n) + (b.side[i] === 0 ? t : -t));
                  if (b.side[i] === 0) {{ buys++; buyQ += b.quoteRaw[i]; if (w !== null) buyers.add(w); }}
                  else {{ sells++; if (w === creator) crSold += t; }}
                  if (t > 0n) last = b.quoteAmount[i] / b.tokenAmount[i];
                }}
              const holders = [...net.values()].filter((x) => x > 0n).length;
              if (lived) want[m] = [300000, buys, sells, buyers.size, String(buyQ), String(crSold), last, holders];
            }}
            const creator = await ctx.data.creatorHistory(a.creator, {{ sinceMs: a.since, untilMs: a.until }});
            return {{ got, want, creator: [...creator.columns.token], kinds: [...creator.columns.kind] }};
        }},
        creatorOnly: async (ctx, a) => {{
            const r = await ctx.data.creatorHistory(a.creator, {{ sinceMs: a.since, untilMs: a.until }});
            return [...r.columns.token];
        }},
        mintsOnly: async (ctx, a) => {{
            const r = await ctx.data.tokenSnapshots({{ mints: a.mints, ages: [], latest: true }});
            return [...r.columns.token];
        }},
        walletOnly: async (ctx, a) => {{
            let n = 0;
            for await (const b of ctx.data.walletTrades(a.creator, {{ sinceMs: a.since, untilMs: a.until, withMarket: true, withEvents: true, allowPartial: true }}))
              n += b.length;
            return n;
        }},
        bad: async (ctx) => {{
            const out = [];
            for (const q of [null, {{}}, {{ mints: ["x"], ages: [180000] }}, {{ creator: "w" }}])
              try {{ await ctx.data.tokenSnapshots(q); out.push("ok"); }} catch (e) {{ out.push(e.code); }}
            try {{ await ctx.data.creatorHistory(5); }} catch (e) {{ out.push(e.code); }}
            return out;
        }}"#
    ))
}

#[test]
fn snapshots_equal_javascript_over_ctx_data() {
    let hours: BTreeMap<i64, Vec<Value>> = (H0..H0 + 3).map(|h| (h, rows(h))).collect();
    // On disk: wallet reads (the creator's tokens) need the page cache.
    let built = build_on_disk(&hours, 8, 64).unwrap();
    let dir = built.dir.path();
    let mut b = history_columns::token_snap::build::Builder::open(dir).unwrap();
    assert_eq!(
        b.pass(i64::MAX / 4, u64::MAX, &mut |_| {}).unwrap().built,
        3
    );
    let reader: Arc<dyn HistoryReader> = Arc::new(ColumnsReader::open(dir, Live::Off).unwrap());
    let mut fake = Fake::with_reader(reader, 2);
    let mints: Vec<String> = (0..9).map(|i| address("smint", i)).collect();
    fake.load("p", &bundle(&mints)).unwrap();
    let r = fake.run(
        "p",
        "both",
        json!({"since": H0 * H, "until": (H0 + 3) * H, "creator": address("screator", 1)}),
    );
    let v = r.ok();
    assert_eq!(v["got"], v["want"], "{v}");
    assert_eq!(v["got"].as_object().unwrap().len(), 9, "{v}");
    // Creator 1 made one token an hour.
    let mut created: Vec<String> = (0..3).map(|k| address("smint", k * 3 + 1)).collect();
    created.sort();
    let mut got: Vec<String> = v["creator"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap().to_string())
        .collect();
    got.sort();
    assert_eq!(got, created);
    assert!(v["kinds"].as_array().unwrap().iter().all(|k| k == "latest"));
    // A creator's tokens cost the read of its wallet, as walletTrades
    // would read it, plus the answer.
    let args = json!({"since": H0 * H, "until": (H0 + 3) * H, "creator": address("screator", 1), "mints": created});
    let creator = fake.run("p", "creatorOnly", args.clone());
    let mints = fake.run("p", "mintsOnly", args.clone());
    assert_eq!(creator.ok(), mints.ok());
    let wallet = fake.run("p", "walletOnly", args.clone());
    assert!(wallet.ok().as_u64().unwrap() > 0);
    assert_eq!(
        creator.usage.read_bytes - mints.usage.read_bytes,
        wallet.usage.read_bytes
    );
    let r = fake.run("p", "bad", json!({}));
    assert_eq!(
        r.ok(),
        &json!([
            "invalid_argument",
            "invalid_argument",
            "invalid_argument",
            "invalid_argument",
            "invalid_argument"
        ])
    );
    fake.shutdown();
}
