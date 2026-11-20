//! `ctx.compute` against the same computation done over `ctx.data` reads:
//! a reference that reads each token as a function would
//! (`HistoryReader::read_hour`, hour after hour, `withEvents`), then
//! filters, groups and measures trade by trade, written apart from the
//! engine. Random plans over a synthetic store (several hours, a token
//! spanning blocks, rejected operations, other quotes, creations, trades
//! filed in a neighbouring hour, an open hour), then the same with derived
//! files, then derived files stale, corrupt or missing (same results).
mod reference;
mod support;
use anyhow::Result;
use funrun_proto::compute::{
    self as pc, Budget, Column, ComputeResult, Control, GroupKey, Kind, Plan,
};
use history_columns::derived::{Builder, Built, Verified};
use history_columns::{ColumnsReader, Live};
use reference::*;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use support::*;
use token_history::serve::{
    open::OpenHours,
    ops::{SOL_MINT, USDC_MINT},
};

const H0: i64 = 500_000;
/// Sealed hours `H0..OPEN`, then one open hour.
const OPEN: i64 = H0 + 5;
const MIN: i64 = 60_000;

fn mint(i: u64) -> String {
    address("mint", i)
}
fn wallet(i: u64) -> String {
    address("wallet", i)
}

fn n(s: &str) -> Value {
    serde_json::from_str(s).unwrap()
}

/// A trade row (`trade`), quoted in `quote`.
fn row(m: &str, ts: i64, line: u64, quote: &str, ops: &[(&str, &str, &str, &str)]) -> Value {
    let mut r = trade(m, ts, line, ops);
    r["quoteMint"] = quote.into();
    if quote == USDC_MINT {
        r["quoteDecimals"] = 6.into();
    }
    r
}

/// The rows stored in `hour`. Mints: 0 busy (spans blocks), 1..=4 created
/// in the window (creator `wallet(10 + k)`, who buys at creation and sells
/// later), 5 quoted in USDC only, 6 in SOL and USDC, 7 quiet.
fn rows(hour: i64, journal: bool) -> Vec<Value> {
    let mut v = Vec::new();
    let mut line = 0u64;
    let mut push = |v: &mut Vec<Value>, mut r: Value| {
        if journal {
            r = live(r, line);
        } else {
            r["_archiveLine"] = line.into();
        }
        line += 1;
        v.push(r);
    };
    let k = (hour - H0) as u64;
    // A creation per sealed hour (mints 1..=4), in the hour's first minutes.
    if (1..=4).contains(&(k + 1)) && !journal {
        let m = mint(k + 1);
        let creator = wallet(10 + k + 1);
        let mut r = row(
            &m,
            hour * H + 30_000,
            0,
            SOL_MINT,
            &[("buy", &creator, "1000000", "0.5")],
        );
        r["action"] = "create".into();
        r["txSigner"] = creator.clone().into();
        r["pool"] = "pump".into();
        r["initialBuy"] = n("1000000");
        push(&mut v, r);
        // Snipers, seconds after the creation.
        for (j, w) in [wallet(20), wallet(21 + k % 2)].iter().enumerate() {
            let r = row(
                &m,
                hour * H + 38_000 + j as i64 * 4_000,
                0,
                SOL_MINT,
                &[("buy", w, "50000", "0.05")],
            );
            push(&mut v, r);
        }
    }
    for i in 0..120u64 {
        let ts = hour * H + 45_000 + i as i64 * 29_000 + (i as i64 % 7) * 13;
        let (m, quote) = match i % 12 {
            0..=4 => (mint(0), SOL_MINT),
            5 => (mint(1 + i % 4), SOL_MINT),
            6 => (mint(1 + (i / 12) % 4), SOL_MINT),
            7 => (mint(5), USDC_MINT),
            8 => (mint(6), if i % 24 == 8 { USDC_MINT } else { SOL_MINT }),
            9 => (mint(7), SOL_MINT),
            _ => (mint(i % 8), SOL_MINT),
        };
        let (a, b) = (wallet(i % 9), wallet((i * 7 + 3) % 9));
        let tok = format!("{}.{:06}", 1000 + i * 37, i * 101 % 1_000_000);
        let q = format!("0.{:09}", 1 + i * 7_919 % 999_999_999);
        let q2 = format!("{}.{:09}", i % 3, 17 * i + 1);
        let ops: Vec<(&str, &str, &str, &str)> = match i % 10 {
            0 => vec![("buy", &a, &tok, &q), ("sell", &b, "20", &q2)],
            1 => vec![("sell", &a, &tok, &q)],
            // Not exact at 6 decimals: rejected.
            2 if i % 20 == 2 => vec![("buy", &a, "1.0000001", "0.1")],
            // Not a trade: rejected for the token.
            3 if i % 30 == 3 => vec![("add", &a, "1", "1")],
            _ => vec![("buy", &b, &tok, &q)],
        };
        let mut r = row(&m, ts, 0, quote, &ops);
        if m == mint(7) {
            r["mayhemMode"] = true.into();
        }
        if i % 13 == 4 {
            r["pool"] = "pump".into();
            r.as_object_mut().unwrap().remove("poolId");
        }
        push(&mut v, r);
    }
    // The creators sell back part (mints 1 and 3) or most (2 and 4) of
    // their initial buy, minutes after creation.
    for c in 1..=4u64 {
        let created_hour = H0 + c as i64 - 1;
        if hour == created_hour && !journal {
            let amount = if c % 2 == 0 { "900000" } else { "100000" };
            let r = row(
                &mint(c),
                hour * H + 4 * MIN,
                0,
                SOL_MINT,
                &[("sell", &wallet(10 + c), amount, "0.4")],
            );
            push(&mut v, r);
        }
    }
    // A migration whose row carries a buy: a trade for a plain read (an
    // event, not a trade, for a read with events).
    let mut r = row(
        &mint(6),
        hour * H + 33 * MIN,
        0,
        SOL_MINT,
        &[("buy", &wallet(4), "11457801.717386", "4.982561036")],
    );
    r["action"] = "migrate".into();
    push(&mut v, r);
    // Filed here, timestamped in the neighbouring hours.
    push(
        &mut v,
        row(
            &mint(0),
            hour * H - 20_000,
            0,
            SOL_MINT,
            &[("buy", &wallet(1), "5", "0.25")],
        ),
    );
    push(
        &mut v,
        row(
            &mint(7),
            (hour + 1) * H + 5_000,
            0,
            SOL_MINT,
            &[("sell", &wallet(2), "7", "0.5")],
        ),
    );
    // A row with a big raw amount (exact sums beyond 2^53).
    push(
        &mut v,
        row(
            &mint(0),
            hour * H + 50 * MIN,
            0,
            SOL_MINT,
            &[("buy", &wallet(3), "9999999999.999999", "123.456789012")],
        ),
    );
    v
}

struct Fixture {
    _built: support::Built,
    dir: std::path::PathBuf,
    open: Arc<OpenHours>,
}

fn fixture() -> Result<Fixture> {
    let hours: BTreeMap<i64, Vec<Value>> = (H0..OPEN).map(|h| (h, rows(h, false))).collect();
    // Small blocks: mint 0 spans several in every hour.
    let built = build(&hours, 16, 64)?;
    let dir = built.dir.path().to_owned();
    append(&dir, OPEN, &rows(OPEN, true))?;
    set_rx(&dir, OPEN * H + 50 * MIN)?;
    order_file(&dir, H0 + 1)?;
    let open = Arc::new(OpenHours::new());
    open.tick(&dir, token_history::serve::query::now_ms())?;
    Ok(Fixture {
        _built: built,
        dir,
        open,
    })
}

/// An on-chain order for `hour`: transactions in an order unlike the
/// provider's, some rows of abandoned blocks (`notFinalized`).
fn order_file(dir: &std::path::Path, hour: i64) -> Result<()> {
    use token_history::order::{RowOrder, flags, order_hour_dir, order_revision, write_order_file};
    let name = token_history::thp2::hour_name(hour * H);
    let rows = token_history::thp2::Store::open(dir)?
        .hour_files(hour)?
        .unwrap()
        .row
        .rows as u32;
    let orders: Vec<RowOrder> = (0..rows)
        .map(|r| RowOrder {
            flags: if r % 11 == 3 {
                flags::NOT_FINALIZED
            } else {
                flags::KNOWN | flags::BY_SIGNATURE
            },
            // Reversed within each group of 7 rows.
            tx: (r / 7) * 7 + (6 - r % 7),
            events: vec![1, 0],
        })
        .collect();
    let hdir = order_hour_dir(dir, &name);
    std::fs::create_dir_all(&hdir)?;
    write_order_file(
        &hdir,
        order_revision(&name, rows as u64, "fixture"),
        &orders,
        &[],
        &[],
        &json!({}),
    )?;
    Ok(())
}

fn every_mint() -> Vec<String> {
    (0..8).map(mint).collect()
}

// ---- running and comparing -------------------------------------------------------

fn run(
    reader: &ColumnsReader,
    plans: &[Plan],
    threads: usize,
) -> Result<Vec<ComputeResult>, funrun_proto::columns::ReadError> {
    let (cpu, trades) = (AtomicU64::new(0), AtomicU64::new(0));
    let never = || false;
    let control = Control {
        budget: Budget {
            threads,
            ..Budget::default()
        },
        cancelled: &never,
        cpu_ns: &cpu,
        trades: &trades,
        now_ms: OPEN * H + 50 * MIN,
    };
    reader.compute_plans(plans, &control)
}

/// Columns equal, floats bit for bit (NaN equals NaN).
fn bits(a: &[(String, Column)], b: &[(String, Column)]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|((n, x), (m, y))| {
            n == m
                && match (x, y) {
                    (Column::F64(x), Column::F64(y)) => {
                        x.len() == y.len()
                            && x.iter().zip(y).all(|(p, q)| p.to_bits() == q.to_bits())
                    }
                    _ => x == y,
                }
        })
}

fn close(a: f64, b: f64) -> bool {
    (a.is_nan() && b.is_nan()) || a == b || ((a - b).abs() <= 1e-9 * a.abs().max(b.abs()))
}

/// The engine's result equals the reference's.
fn same(plan: &Plan, r: &ComputeResult, (want, skipped): &(Vec<reference::Row>, u64), what: &str) {
    assert_eq!(r.length, want.len(), "{what}: rows; plan {plan:?}");
    assert_eq!(r.skipped, *skipped, "{what}: skipped; plan {plan:?}");
    for (j, k) in plan.group_by.iter().enumerate() {
        let col = &r.columns[j].1;
        for (i, (kv, _)) in want.iter().enumerate() {
            let ok = match (col, &kv[j]) {
                (Column::Text(v), KV::Text(t)) => &v[i] == t,
                (Column::Text(v), KV::Code(c)) => {
                    let names: &[&str] = if *k == GroupKey::Side {
                        &["buy", "sell"]
                    } else {
                        &["pumpfun", "pumpswap"]
                    };
                    v[i].as_deref() == Some(names[*c as usize])
                }
                (Column::F64(v), KV::Num(n)) => v[i] == *n as f64,
                _ => false,
            };
            assert!(
                ok,
                "{what}: key {} row {i}: {:?} vs {:?}; plan {plan:?}",
                k.name(),
                col,
                kv[j]
            );
        }
    }
    let nk = plan.group_by.len();
    for (mi, m) in plan.measures.iter().enumerate() {
        let col = &r.columns[nk + mi].1;
        for (i, (_, vals)) in want.iter().enumerate() {
            let w = vals[mi];
            let ok = match (col, m.agg.kind(), w) {
                (Column::F64(v), Kind::Count, V::Count(n)) => v[i] == n as f64,
                (Column::Int(v), Kind::Int, V::Int(x)) => v[i].map(u128::from) == x,
                (Column::F64(v), Kind::Float, V::F(x)) => close(v[i], x),
                _ => false,
            };
            assert!(
                ok,
                "{what}: measure {} row {i}: {:?} vs {:?}; plan {plan:?}",
                m.name, col, w
            );
        }
    }
}

// ---- random plans ----------------------------------------------------------------

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pick<'a, T>(&mut self, v: &'a [T]) -> &'a T {
        &v[self.below(v.len() as u64) as usize]
    }
}

fn random_filter(g: &mut Rng, depth: u32, with_stage: bool) -> Value {
    if depth > 0 && g.below(4) == 0 {
        let a = random_filter(g, depth - 1, with_stage);
        let b = random_filter(g, depth - 1, with_stage);
        return match g.below(3) {
            0 => json!({"and": [a, b]}),
            1 => json!({"or": [a, b]}),
            _ => json!({"not": a}),
        };
    }
    match g.below(if with_stage { 11 } else { 10 }) {
        0 => json!({"side": g.pick(&["buy", "sell"])}),
        1 => json!({"protocol": {"in": [g.pick(&["pumpfun", "pumpswap"])]}}),
        2 => match g.below(4) {
            0 => json!({"trader": wallet(g.below(9))}),
            1 => json!({"trader": {"ne": wallet(g.below(9))}}),
            2 => json!({"trader": {"in": [wallet(g.below(9)), wallet(g.below(12))]}}),
            _ => json!({"trader": {"notIn": [wallet(g.below(9))]}}),
        },
        3 => json!({"token": {"in": [mint(g.below(8)), mint(g.below(8))]}}),
        4 => {
            let v = [0.001, 0.05, 0.3, 1.0][g.below(4) as usize];
            json!({"quoteAmount": {g.pick(&["gt", "lt", "gte"]).to_string(): v}})
        }
        5 => {
            let v = ["1500000000", "3000000000", "20000000"][g.below(3) as usize];
            json!({"tokenRaw": {g.pick(&["gt", "lte"]).to_string(): v}})
        }
        6 => {
            let v = [60_000, 300_000, 3_600_000, 7_200_000][g.below(4) as usize];
            json!({"ageMs": {"lt": v}})
        }
        7 => json!({"isCreator": g.below(2) == 0}),
        8 => json!({"timeMs": {"gte": (H0 + g.below(5) as i64) * H + 20 * MIN}}),
        9 if g.below(2) == 0 => json!({"marketFlags": {"hasNone": g.pick(&[8, 16, 128])}}),
        9 => json!({"execPrice": {"gt": 1e-6}}),
        _ => {
            let v = [0.0, 0.5, 2.0][g.below(3) as usize];
            json!({"s.vol": {"gt": v}})
        }
    }
}

fn random_plan(g: &mut Rng) -> Value {
    let start = H0 * H + g.below(4) as i64 * H + g.below(60) as i64 * MIN - H / 2;
    let len = [MIN * 15, H, 3 * H, 6 * H][g.below(4) as usize];
    let range =
        json!({"since": start.max(H0 * H - H), "until": (start + len).min(OPEN * H + 50 * MIN)});
    let mut plan = json!({"range": range, "allowPartial": true});
    let keys = ["token", "trader", "quoteMint", "side", "protocol"];
    let mut gb: Vec<Value> = Vec::new();
    for _ in 0..g.below(3) {
        let k = match g.below(7) {
            5 => json!({"time": g.pick(&["1m", "5m", "1h"])}),
            6 => json!({"age": g.pick(&["1m", "10m"])}),
            i => json!(keys[i as usize]),
        };
        let name = k
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| k.as_object().unwrap().keys().next().unwrap().clone());
        if !gb.iter().any(|x| {
            x.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| x.as_object().unwrap().keys().next().unwrap().clone())
                == name
        }) {
            gb.push(k);
        }
    }
    let by_token = gb.iter().any(|k| k == "token");
    let by_quote = gb.iter().any(|k| k == "quoteMint");
    let quote = match g.below(5) {
        0 if by_token => json!("auto"),
        1 => json!(USDC_MINT),
        2 => json!("any"),
        _ => json!("SOL"),
    };
    let fields_any = ["tokenRaw", "tokenAmount", "timeMs", "ageMs"];
    let fields_q = [
        "quoteRaw",
        "quoteAmount",
        "execPrice",
        "tokenRaw",
        "tokenAmount",
        "timeMs",
        "ageMs",
    ];
    let any = quote == "any" && !by_quote;
    let mut measures = serde_json::Map::new();
    let nm = 1 + g.below(4);
    for i in 0..nm {
        let f = if any {
            *g.pick(&fields_any)
        } else {
            *g.pick(&fields_q)
        };
        let mut m = match g.below(9) {
            0 => json!({"count": true}),
            1 => json!({"countDistinct": g.pick(&["trader", "token", "quoteMint"])}),
            2 => json!({"sum": f}),
            3 => json!({"min": f}),
            4 => json!({"max": f}),
            5 => json!({"avg": f}),
            6 => json!({"first": f}),
            7 => json!({"last": f}),
            _ => json!({"sum": if any { "tokenRaw" } else { "quoteRaw" }}),
        };
        if g.below(3) == 0 {
            m["where"] = random_filter(g, 1, false);
        }
        measures.insert(format!("m{i}"), m);
    }
    if nm >= 2 && g.below(3) == 0 {
        measures.insert("r".into(), json!({"ratio": ["m0", "m1"]}));
    }
    plan["measures"] = Value::Object(measures);
    if !gb.is_empty() {
        plan["groupBy"] = json!(gb);
    }
    plan["quote"] = quote;
    if g.below(2) == 0 {
        plan["where"] = random_filter(g, 2, false);
    }
    if g.below(4) == 0 {
        plan["tokens"] = json!([mint(g.below(8)), mint(g.below(8)), mint(0)]);
    }
    if g.below(5) == 0 {
        plan["created"] = json!({"since": H0 * H, "until": OPEN * H});
    }
    // Order and top on exact measures only (ties then by keys).
    match g.below(4) {
        0 => plan["having"] = json!({"m0": {"gte": 2}}),
        1 => {
            plan["measures"]["n"] = json!({"count": true});
            plan["top"] = json!({"by": "n", "n": 1 + g.below(5)});
        }
        2 => {
            plan["measures"]["n"] = json!({"count": true});
            plan["orderBy"] = json!([{"by": "n", "desc": true}]);
            plan["limit"] = json!(1 + g.below(10));
        }
        _ => {}
    }
    if g.below(6) == 0 {
        plan["with"] = json!({"s": {"measures": {"vol": {"sum": "quoteAmount"}}}});
        plan["quote"] = json!("SOL");
        let f = random_filter(g, 0, true);
        plan["where"] = json!({"or": [f, {"s.vol": {"gt": 1.0}}]});
    }
    plan
}

#[test]
fn random_plans_equal_the_same_computation_over_token_reads() -> Result<()> {
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let all = every_mint();
    let mut g = Rng(0x9e37_79b9_7f4a_7c15);
    let mut checked = 0;
    for i in 0..300 {
        let v = random_plan(&mut g);
        let plans = match pc::parse(&v, OPEN * H + 50 * MIN) {
            Ok(p) => p,
            Err(e) => panic!("plan {i} does not parse: {e}: {v}"),
        };
        let want = reference(&reader, &plans[0], &all, 2)?;
        for threads in [1, 3] {
            let got =
                run(&reader, &plans, threads).unwrap_or_else(|e| panic!("plan {i}: {e:?}: {v}"));
            same(
                &plans[0],
                &got[0],
                &want,
                &format!("plan {i} ({threads} threads): {v}"),
            );
        }
        checked += 1;
    }
    assert_eq!(checked, 300);
    Ok(())
}

/// Derived files read the same pieces as the blocks, and compute gives
/// the same results (bit for bit) from them, from stale, corrupt or missing
/// ones (read from the blocks), and from an old index without seal ids.
#[test]
fn derived_files_give_the_same_results_and_fall_back() -> Result<()> {
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let mut g = Rng(0x2545_f491_4f6c_dd1d);
    let plans: Vec<Vec<Plan>> = (0..60)
        .map(|_| pc::parse(&random_plan(&mut g), OPEN * H + 50 * MIN).unwrap())
        .collect();
    let before: Vec<_> = plans.iter().map(|p| run(&reader, p, 2).unwrap()).collect();
    assert!(before.iter().all(|r| r[0].stats.derived_hours == 0));
    let mut b = Builder::open(&f.dir)?;
    for h in H0..OPEN {
        assert!(matches!(b.build(h, false)?, Built::Written(_)));
        assert!(matches!(b.build(h, false)?, Built::Current));
        assert_eq!(b.verify(h)?, Verified::Same, "hour {h}");
    }
    for (p, want) in plans.iter().zip(&before) {
        let got = run(&reader, p, 2).unwrap();
        assert!(
            bits(&got[0].columns, &want[0].columns),
            "{p:?}: {:?} vs {:?}",
            got[0].columns,
            want[0].columns
        );
        assert_eq!(got[0].skipped, want[0].skipped);
        if p[0].tokens.is_none() {
            assert!(got[0].stats.derived_hours > 0, "{:?}", got[0].stats);
        }
    }
    // Corrupt one, make one stale (a new seal id), remove one.
    let name = |h: i64| token_history::thp2::hour_name(h * H);
    let corrupt = f.dir.join("derived").join(name(H0)).join("cols.t2");
    let mut bytes = std::fs::read(&corrupt)?;
    bytes[100] ^= 0x55;
    std::fs::write(&corrupt, bytes)?;
    let db = rusqlite::Connection::open(f.dir.join("index.sqlite"))?;
    db.execute(
        "UPDATE hours SET content_hash=randomblob(32) WHERE hour=?1",
        [H0 + 1],
    )?;
    std::fs::remove_file(f.dir.join("derived").join(name(H0 + 2)).join("cols.t2"))?;
    assert!(matches!(b.verify(H0)?, Verified::Unusable(_)));
    assert!(matches!(b.verify(H0 + 1)?, Verified::Unusable(_)));
    for (p, want) in plans.iter().zip(&before) {
        let got = run(&reader, p, 3).unwrap();
        assert!(bits(&got[0].columns, &want[0].columns), "{p:?}");
    }
    // Rebuilt: current again.
    for h in H0..OPEN {
        b.build(h, false)?;
        assert_eq!(b.verify(h)?, Verified::Same);
    }
    Ok(())
}

/// A byte flipped in the creations section of a derived file (read alone
/// by the creations pass) never gives other creations: the section's own
/// CRC sends the hour to its blocks (zstd frames carry no checksum: most
/// flips decoded to other addresses before). A chunk gone bad is not seen
/// by the footer alone: the full check sees it, and a build rebuilds it.
#[test]
fn corrupt_derived_sections_fall_back_and_are_rebuilt() -> Result<()> {
    use std::sync::atomic::Ordering::Relaxed;
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let now = OPEN * H + 50 * MIN;
    let plan = pc::parse(
        &json!({"range": {"since": H0 * H, "until": now}, "created": {"since": H0 * H, "until": OPEN * H},
            "groupBy": ["token"], "allowPartial": true,
            "measures": {"early": {"sum": "quoteAmount", "where": {"ageMs": {"lt": 300_000}}},
                "creatorTrades": {"count": true, "where": {"isCreator": true}}}}),
        now,
    )?;
    let want = run(&reader, &plan, 2).unwrap();
    assert!(want[0].length > 0);
    let mut b = Builder::open(&f.dir)?;
    for h in H0..OPEN {
        b.build(h, false)?;
    }
    let name = token_history::thp2::hour_name(H0 * H);
    let file = f.dir.join("derived").join(&name).join("cols.t2");
    let clean = std::fs::read(&file)?;
    let secs = history_columns::derived::sections(&f.dir, &name).unwrap();
    let (_, off, len) = secs.iter().find(|s| s.0 == "creates").copied().unwrap();
    assert!(len > 16, "{len}");
    let mut g = Rng(0x5eed_c0de);
    let seen = history_columns::derived::CORRUPT_SEEN.load(Relaxed);
    for _ in 0..24 {
        let mut bytes = clean.clone();
        let at = off as usize + g.below(len as u64) as usize;
        bytes[at] ^= 1 << g.below(8);
        std::fs::write(&file, &bytes)?;
        let got = run(&reader, &plan, 2).unwrap();
        assert!(bits(&got[0].columns, &want[0].columns), "flip at {at}");
    }
    assert!(history_columns::derived::CORRUPT_SEEN.load(Relaxed) >= seen + 24);
    // A chunk gone bad: current by its footer, corrupt read whole, rebuilt.
    let mut bytes = clean.clone();
    bytes[10] ^= 0x10;
    std::fs::write(&file, &bytes)?;
    assert!(matches!(b.status(H0)?, Some(Ok(()))));
    assert!(matches!(
        b.check_full(H0)?,
        Some(Err(history_columns::derived::Unusable::Corrupt(_)))
    ));
    assert!(matches!(b.build(H0, false)?, Built::Written(_)));
    assert!(matches!(b.check_full(H0)?, Some(Ok(()))));
    Ok(())
}

/// The six use cases, as plans, against the reference.
#[test]
fn use_cases() -> Result<()> {
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let all = every_mint();
    let now = OPEN * H + 50 * MIN;
    let cases = [
        // 1. Strong start: volume in the first 5 minutes after creation vs the next hour.
        json!({"range": {"since": H0 * H, "until": now}, "created": {"since": H0 * H, "until": OPEN * H},
            "groupBy": ["token"], "allowPartial": true,
            "measures": {"early": {"sum": "quoteAmount", "where": {"ageMs": {"lt": 300_000}}},
                         "next": {"sum": "quoteAmount", "where": {"ageMs": {"gte": 300_000, "lt": 3_900_000}}},
                         "earlyBuyers": {"countDistinct": "trader", "where": {"side": "buy", "ageMs": {"lt": 300_000}}}},
            "orderBy": [{"by": "earlyBuyers", "desc": true}]}),
        // 2. Hot tokens: top 20 by 15-minute volume with at least 3 distinct buyers.
        json!({"range": {"last": "15m"}, "groupBy": ["token"], "allowPartial": true,
            "measures": {"volume": {"sum": "quoteRaw"}, "buyers": {"countDistinct": "trader", "where": {"side": "buy"}}, "trades": {"count": true}},
            "having": {"buyers": {"gte": 3}}, "top": {"by": "volume", "n": 20}}),
        // 3. Snipers: buys within 30 s of creation, and how many of those tokens did > 0.5 SOL in their first hour.
        json!({"range": {"since": H0 * H, "until": now}, "created": {"since": H0 * H, "until": OPEN * H}, "allowPartial": true,
            "with": {"outcome": {"measures": {"vol1h": {"sum": "quoteAmount", "where": {"ageMs": {"lt": 3_600_000}}}}}},
            "where": {"side": "buy", "ageMs": {"lt": 30_000}}, "groupBy": ["trader"],
            "measures": {"sniped": {"countDistinct": "token"}, "winners": {"countDistinct": "token", "where": {"outcome.vol1h": {"gt": 0.5}}}},
            "orderBy": [{"by": "winners", "desc": true}, {"by": "sniped", "desc": true}]}),
        // 4. One-minute candles of a token since its creation.
        json!({"range": {"since": H0 * H + 30_000, "until": now}, "tokens": [mint(1)], "groupBy": [{"time": "1m"}], "allowPartial": true,
            "measures": {"open": {"first": "execPrice"}, "high": {"max": "execPrice"}, "low": {"min": "execPrice"},
                         "close": {"last": "execPrice"}, "volume": {"sum": "quoteAmount"}, "trades": {"count": true}},
            "orderBy": ["time"]}),
        // 5. Rugs: the creator sold 80 % or more of what it bought within 10 minutes.
        json!({"range": {"since": H0 * H, "until": now}, "created": {"since": H0 * H, "until": OPEN * H}, "allowPartial": true,
            "where": {"isCreator": true, "ageMs": {"lt": 600_000}}, "groupBy": ["token"],
            "measures": {"bought": {"sum": "tokenRaw", "where": {"side": "buy"}}, "sold": {"sum": "tokenRaw", "where": {"side": "sell"}},
                         "soldShare": {"ratio": ["sold", "bought"]}},
            "having": {"soldShare": {"gte": 0.8}}}),
    ];
    let mut results = Vec::new();
    for (i, c) in cases.iter().enumerate() {
        let plans = pc::parse(c, now).unwrap();
        let want = reference(&reader, &plans[0], &all, 2)?;
        let mut got = run(&reader, &plans, 2).unwrap();
        same(&plans[0], &got[0], &want, &format!("case {}", i + 1));
        assert!(got[0].length > 0, "case {} is empty: {:?}", i + 1, got[0]);
        results.push(got.remove(0));
    }
    // Rugs: mints 2 and 4 (their creators sold 90 %), not 1 and 3.
    let Column::Text(rugs) = &results[4].columns[0].1 else {
        panic!()
    };
    let mut rugs: Vec<_> = rugs.iter().flatten().cloned().collect();
    rugs.sort();
    let mut want = vec![mint(2), mint(4)];
    want.sort();
    assert_eq!(rugs, want);
    // 6. A parameter grid: one read, several thresholds.
    let grid: Vec<Value> = [0.1, 0.5, 1.0, 5.0]
        .iter()
        .map(|t| json!({"range": {"since": H0 * H, "until": now}, "allowPartial": true, "groupBy": ["token"],
            "measures": {"volume": {"sum": "quoteAmount"}, "big": {"count": true, "where": {"quoteAmount": {"gte": t}}}},
            "having": {"big": {"gte": 1}}}))
        .collect();
    let plans = pc::parse(&Value::Array(grid), now).unwrap();
    let got = run(&reader, &plans, 2).unwrap();
    assert_eq!(got.len(), 4);
    for (p, r) in plans.iter().zip(&got) {
        same(p, r, &reference(&reader, p, &all, 2)?, "grid");
    }
    // One read for the four plans: as many hours as one plan alone.
    let one = run(&reader, &plans[..1], 2).unwrap();
    assert_eq!(got[0].stats.hours, one[0].stats.hours);
    assert_eq!(got[0].stats.trades, one[0].stats.trades);
    Ok(())
}

/// Rejected operations fail a plan without `allowPartial`, as a read does;
/// limits answer their codes.
#[test]
fn errors_and_limits() -> Result<()> {
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let now = OPEN * H + 50 * MIN;
    let p = pc::parse(
        &json!({"range": {"since": H0 * H, "until": now}, "measures": {"n": {"count": true}}}),
        now,
    )
    .unwrap();
    let e = run(&reader, &p, 2).unwrap_err();
    assert_eq!(e.code, "partial_coverage", "{e:?}");
    // Too many rows.
    let p = pc::parse(
        &json!({"range": {"since": H0 * H, "until": now}, "allowPartial": true, "groupBy": [{"time": "1s"}], "measures": {"n": {"count": true}}}),
        now,
    )
    .unwrap();
    let (cpu, trades) = (AtomicU64::new(0), AtomicU64::new(0));
    let never = || false;
    let small = |b: Budget| Control {
        budget: b,
        cancelled: &never,
        cpu_ns: &cpu,
        trades: &trades,
        now_ms: now,
    };
    let e = reader
        .compute_plans(
            &p,
            &small(Budget {
                result_rows: 10,
                ..Budget::default()
            }),
        )
        .unwrap_err();
    assert_eq!(e.code, pc::codes::RESULT_LIMIT);
    let e = reader
        .compute_plans(
            &p,
            &small(Budget {
                memory_bytes: 1000,
                ..Budget::default()
            }),
        )
        .unwrap_err();
    assert_eq!(e.code, pc::codes::MEMORY_LIMIT);
    let e = reader
        .compute_plans(
            &p,
            &small(Budget {
                trades: 10,
                ..Budget::default()
            }),
        )
        .unwrap_err();
    assert_eq!(e.code, pc::codes::LIMIT);
    let yes = || true;
    let c = Control {
        budget: Budget::default(),
        cancelled: &yes,
        cpu_ns: &cpu,
        trades: &trades,
        now_ms: now,
    };
    assert_eq!(reader.compute_plans(&p, &c).unwrap_err().code, "cancelled");
    // Exact sums beyond 64 bits are an error, not a wrong number.
    let p = pc::parse(
        &json!({"range": {"since": H0 * H, "until": now}, "allowPartial": true, "quote": "any", "measures": {"t": {"sum": "tokenRaw"}}}),
        now,
    )
    .unwrap();
    let r = run(&reader, &p, 1).unwrap();
    let Column::Int(v) = &r[0].columns[0].1 else {
        panic!()
    };
    assert!(v[0].unwrap() > 1 << 53, "{v:?}");
    Ok(())
}

fn random_anchored(g: &mut Rng) -> Value {
    let start = H0 * H + g.below(3) as i64 * H + g.below(60) as i64 * MIN - H / 2;
    let len = [H, 3 * H, 6 * H][g.below(3) as usize];
    let range =
        json!({"since": start.max(H0 * H - H), "until": (start + len).min(OPEN * H + 50 * MIN)});
    let by = match g.below(3) {
        0 => json!(["trader", "token"]),
        1 => json!(["token"]),
        _ => json!(["token", "side"]),
    };
    let mut anchors = json!({"by": by});
    if g.below(2) == 0 {
        anchors["where"] = random_filter(g, 1, false);
    }
    let quote = *g.pick(&["SOL", "SOL", USDC_MINT]);
    let mut measures = serde_json::Map::new();
    measures.insert("t".into(), json!({"anchor": "timeMs"}));
    measures.insert(
        "q".into(),
        json!({"anchor": g.pick(&["quoteAmount", "tokenRaw", "execPrice", "ageMs"])}),
    );
    let mut offs: Vec<i64> = (0..1 + g.below(3))
        .map(|_| [3_000, 10_000, 30_000, 60_000, 120_000, -30_000, -90_000][g.below(7) as usize])
        .collect();
    // Each offset once: two would name one column twice (refused).
    let mut seen = Vec::new();
    offs.retain(|o| {
        !seen.contains(o) && {
            seen.push(*o);
            true
        }
    });
    let mut p = json!({"asOf": g.pick(&["execPrice", "quoteRaw", "timeMs"]), "offsetMs": offs});
    if g.below(3) == 0 {
        p["direction"] = json!("after");
    }
    if g.below(3) == 0 {
        p["withinMs"] = json!([20_000, 60_000, 600_000][g.below(3) as usize]);
    }
    if g.below(4) == 0 {
        p["where"] = random_filter(g, 0, false);
    }
    measures.insert("p".into(), p);
    let (a, b) = [
        (0, 10_000),
        (0, 60_000),
        (-60_000, 60_000),
        (30_000, 120_000),
        (-120_000, 0),
    ][g.below(5) as usize];
    let mut w = match g.below(5) {
        0 => json!({"count": true}),
        1 => json!({"sum": "quoteAmount"}),
        2 => json!({"countDistinct": "trader"}),
        3 => json!({"last": "execPrice"}),
        _ => json!({"max": "tokenRaw"}),
    };
    w["window"] = json!([a, b]);
    if g.below(3) == 0 {
        w["where"] = random_filter(g, 0, false);
    }
    measures.insert("w".into(), w);
    measures.insert("n".into(), json!({"count": true, "window": [0, 3_600_000]}));
    let mut plan = json!({"range": range, "allowPartial": true, "quote": quote, "anchors": anchors, "measures": measures});
    if g.below(2) == 0 {
        plan["where"] = json!({"orderFlags": {"hasNone": 128}, "marketFlags": {"hasNone": 128}});
    }
    if g.below(3) == 0 {
        plan["orderBy"] = json!([{"by": "n", "desc": true}]);
        plan["limit"] = json!(1 + g.below(20));
    }
    if g.below(5) == 0 {
        plan["tokens"] = json!([mint(g.below(8)), mint(0)]);
    }
    plan
}

/// Anchored plans equal their definition computed over token reads, with
/// and without derived files.
#[test]
fn anchored_plans_equal_their_definition() -> Result<()> {
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let all = every_mint();
    let mut g = Rng(0x0dd_ba11_cafe_f00d);
    let plans: Vec<(Value, Vec<Plan>)> = (0..120)
        .map(|_| {
            let v = random_anchored(&mut g);
            let p = pc::parse(&v, OPEN * H + 50 * MIN).unwrap_or_else(|e| panic!("{e}: {v}"));
            (v, p)
        })
        .collect();
    let mut before = Vec::new();
    for (i, (v, p)) in plans.iter().enumerate() {
        let want = reference(&reader, &p[0], &all, 2)?;
        let got = run(&reader, p, 1 + i % 3).unwrap_or_else(|e| panic!("anchored {i}: {e:?}: {v}"));
        same(&p[0], &got[0], &want, &format!("anchored {i}: {v}"));
        before.push(got);
    }
    // The plans do find anchors and values around them.
    let with_rows = before.iter().filter(|r| r[0].length > 0).count();
    let mut known = (0usize, 0usize);
    for r in &before {
        for (n, c) in &r[0].columns {
            if n.starts_with('p') {
                match c {
                    Column::F64(v) => {
                        known.0 += v.iter().filter(|x| !x.is_nan()).count();
                        known.1 += v.len();
                    }
                    Column::Int(v) => {
                        known.0 += v.iter().filter(|x| x.is_some()).count();
                        known.1 += v.len();
                    }
                    _ => {}
                }
            }
        }
    }
    assert!(with_rows > 50, "{with_rows} of 120 plans with rows");
    assert!(
        known.0 > known.1 / 4 && known.0 < known.1,
        "as-of values known: {known:?}"
    );
    let mut b = Builder::open(&f.dir)?;
    for h in H0..OPEN {
        b.build(h, false)?;
    }
    for ((v, p), want) in plans.iter().zip(&before) {
        let got = run(&reader, p, 2).unwrap();
        assert!(bits(&got[0].columns, &want[0].columns), "derived: {v}");
    }
    Ok(())
}

/// Copy trading: each wallet's first buy of a token, the price 3 s and
/// 10 s later and the volume of the next 10 s, without trades of abandoned
/// blocks nor mayhem tokens, SOL only; and the same first buy as plain
/// first measures of (trader, token) groups (the same trade).
#[test]
fn copy_trading() -> Result<()> {
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let all = every_mint();
    let now = OPEN * H + 50 * MIN;
    let range = json!({"since": H0 * H, "until": now});
    let clean = json!({"orderFlags": {"hasNone": 128}, "marketFlags": {"hasNone": 128}});
    let anchored = json!({"range": range, "quote": "SOL", "allowPartial": true, "where": clean,
        "anchors": {"by": ["trader", "token"], "where": {"side": "buy"}},
        "measures": {"buyTime": {"anchor": "timeMs"}, "buyQuote": {"anchor": "quoteAmount"},
                     "buyTokens": {"anchor": "tokenAmount"}, "buyPrice": {"anchor": "execPrice"},
                     "price": {"asOf": "execPrice", "offsetMs": [3000, 10000]},
                     "volume10s": {"sum": "quoteAmount", "window": [0, 10000]}}});
    let plain = json!({"range": range, "quote": "SOL", "allowPartial": true, "where": clean,
        "groupBy": ["trader", "token"],
        "measures": {"buyTime": {"first": "timeMs", "where": {"side": "buy"}},
                     "buyQuote": {"first": "quoteAmount", "where": {"side": "buy"}},
                     "buyTokens": {"first": "tokenAmount", "where": {"side": "buy"}},
                     "buys": {"count": true, "where": {"side": "buy"}}},
        "having": {"buys": {"gte": 1}}});
    let plans = pc::parse(&json!([anchored, plain]), now).unwrap();
    let got = run(&reader, &plans, 3).unwrap();
    for (p, r) in plans.iter().zip(&got) {
        same(p, r, &reference(&reader, p, &all, 2)?, "copy trading");
        assert!(r.length > 0);
    }
    // One row per (trader, token) with a buy, in both; the same first buy.
    assert_eq!(got[0].length, got[1].length);
    let col = |r: &ComputeResult, n: &str| r.columns.iter().find(|c| c.0 == n).unwrap().1.clone();
    for n in ["trader", "token", "buyTime", "buyQuote", "buyTokens"] {
        assert_eq!(col(&got[0], n), col(&got[1], n), "{n}");
    }
    // The filters drop something: abandoned blocks (hour H0 + 1), mayhem (mint 7).
    let count = |w: Value| -> f64 {
        let p = pc::parse(&json!({"range": range, "quote": "any", "allowPartial": true, "where": w, "measures": {"n": {"count": true}}}), now).unwrap();
        let r = run(&reader, &p, 2).unwrap();
        let Column::F64(v) = &r[0].columns[0].1 else {
            panic!()
        };
        v[0]
    };
    let total = count(json!({"timeMs": {"gte": 0}}));
    assert!(count(json!({"orderFlags": {"hasNone": 128}})) < total);
    assert!(count(json!({"marketFlags": {"hasNone": 128}})) < total);
    assert!(
        count(json!({"orderFlags": {"hasAny": 32}})) < total,
        "hours without order: unknownNotCovered"
    );
    Ok(())
}

/// A token whose rows sit in blocks that are not next to each other (blocks
/// 0 and 5 of its hour, other tokens between): the chain check of its pool
/// runs over the whole hour, as a plain read of the token does. Reading the
/// blocks one after the other restarted it at block 5 (a real hour's
/// `chainUnchecked` counts differed so).
#[test]
fn chain_bits_span_blocks_that_are_not_adjacent() -> Result<()> {
    let a = mint(100);
    let mut v = Vec::new();
    for i in 0..48u64 {
        let ts = H0 * H + 10_000 + i as i64 * 60_000;
        let r = if i < 4 || (40..44).contains(&i) {
            // A buys 10 tokens per row: its pool's reserve after each row
            // follows from the one before.
            let k = if i < 4 { i } else { i - 36 };
            let mut r = trade(&a, ts, i, &[("buy", &wallet(i % 5), "10", "0.01")]);
            r["poolId"] = address("pool", 99).into();
            r["tokensInPool"] = json!(1_000_000 - 10 * (k + 1));
            r["quoteInPool"] = json!(30 + k);
            r
        } else {
            trade(
                &mint(101 + i % 9),
                ts,
                i,
                &[("sell", &wallet(7), "3", "0.002")],
            )
        };
        v.push(r);
    }
    let hours: BTreeMap<i64, Vec<Value>> = [(H0, v)].into_iter().collect();
    let built = build(&hours, 8, 64)?;
    let dir = built.dir.path();
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let plan = json!({"range": {"since": H0 * H, "until": (H0 + 1) * H}, "quote": "any", "allowPartial": true,
        "groupBy": ["token"],
        "measures": {"all": {"count": true}, "breaks": {"count": true, "where": {"marketFlags": {"hasAny": 8}}},
                     "unchecked": {"count": true, "where": {"marketFlags": {"hasAny": 16}}}}});
    let plans = pc::parse(&plan, OPEN * H + 50 * MIN).unwrap();
    let all: Vec<String> = std::iter::once(a.clone())
        .chain((101..110).map(mint))
        .collect();
    let want = reference(&reader, &plans[0], &all, 2)?;
    // The reference checks A's chain: only its first row is unchecked.
    let row = want
        .0
        .iter()
        .find(|(k, _)| k[0] == KV::Text(Some(a.clone())))
        .expect("A in the result");
    assert_eq!(
        row.1,
        vec![V::Count(8), V::Count(0), V::Count(1)],
        "{row:?}"
    );
    let got = run(&reader, &plans, 2).unwrap();
    same(&plans[0], &got[0], &want, "from blocks");
    let mut b = Builder::open(dir)?;
    assert!(matches!(b.build(H0, false)?, Built::Written(_)));
    let got = run(&reader, &plans, 2).unwrap();
    assert_eq!(got[0].stats.derived_hours, 1);
    same(&plans[0], &got[0], &want, "from the derived file");
    Ok(())
}

/// A token read over the whole window counts its memory as it reads, hour
/// after hour: the memory limit stops it part of the way, not after every
/// hour is in memory. Over budgets from 1 KiB up, some budget stops the
/// call after it read some of the token's trades but not all of them
/// (before, a refused call had read either none or all).
#[test]
fn a_token_read_counts_its_memory_as_it_reads() -> Result<()> {
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let now = OPEN * H + 50 * MIN;
    let p = pc::parse(
        &json!({"range": {"since": H0 * H, "until": now}, "allowPartial": true, "tokens": [mint(0)],
            "measures": {"n": {"count": true}}}),
        now,
    )
    .unwrap();
    let never = || false;
    let call = |memory_bytes: u64| {
        let (cpu, trades) = (AtomicU64::new(0), AtomicU64::new(0));
        let c = Control {
            budget: Budget {
                memory_bytes,
                threads: 1,
                ..Budget::default()
            },
            cancelled: &never,
            cpu_ns: &cpu,
            trades: &trades,
            now_ms: now,
        };
        let r = reader.compute_plans(&p, &c).map(|_| ());
        (r, trades.into_inner())
    };
    let (ok, total) = call(u64::MAX);
    ok.unwrap();
    assert!(total > 0);
    let mut budget = 1024u64;
    let mut part_way = Vec::new();
    loop {
        let (r, read) = call(budget);
        match r {
            Ok(()) => break,
            Err(e) => {
                assert_eq!(e.code, pc::codes::MEMORY_LIMIT, "{e:?}");
                if read > 0 && read < total {
                    part_way.push((budget, read));
                }
            }
        }
        budget = budget * 5 / 4;
        assert!(budget < 1 << 30, "never fits");
    }
    assert!(
        !part_way.is_empty(),
        "stopped only before or after reading all {total} trades"
    );
    Ok(())
}

/// The same results, bit for bit, on one thread and on several: anchored
/// streams cut into more shards, the finishing (texts, order, columns) cut
/// across threads (forced here on small results).
#[test]
fn one_thread_and_several_give_the_same_bits() -> Result<()> {
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    history_columns::compute::PARALLEL_FINISH_MIN_ROWS
        .store(0, std::sync::atomic::Ordering::Relaxed);
    let mut g = Rng(0x05ee_d0f5_ca1e);
    let mut calls: Vec<Value> = (0..60).map(|_| random_anchored(&mut g)).collect();
    calls.extend((0..100).map(|_| random_plan(&mut g)));
    // Anchored and grouped plans in one call (one dictionary).
    calls.push(json!([
        calls[0].clone(),
        calls[61].clone(),
        calls[1].clone()
    ]));
    let mut rows = 0;
    for (i, v) in calls.iter().enumerate() {
        let plans = pc::parse(v, OPEN * H + 50 * MIN).unwrap_or_else(|e| panic!("{e}: {v}"));
        let one = run(&reader, &plans, 1).unwrap_or_else(|e| panic!("call {i}: {e:?}: {v}"));
        for threads in [2, 3] {
            let got = run(&reader, &plans, threads).unwrap();
            for (a, b) in one.iter().zip(&got) {
                assert_eq!(a.length, b.length, "call {i}, {threads} threads: {v}");
                assert_eq!(a.skipped, b.skipped, "call {i}, {threads} threads: {v}");
                assert!(
                    bits(&a.columns, &b.columns),
                    "call {i}, {threads} threads: {v}"
                );
            }
        }
        rows += one.iter().map(|r| r.length).sum::<usize>();
    }
    assert!(rows > 500, "{rows}");
    Ok(())
}

/// Everything a call returns but its timings (and, without `sources`, the
/// hours by source), for comparisons.
fn outcome(
    r: &Result<Vec<ComputeResult>, funrun_proto::columns::ReadError>,
    sources: bool,
) -> Value {
    match r {
        Err(e) => json!({"error": e.code}),
        Ok(v) => json!(
            v.iter()
                .map(|x| {
                    let s = &x.stats;
                    let by_source =
                        sources.then_some([s.derived_hours, s.sealed_hours, s.open_hours]);
                    json!([
                        x.length, x.skipped, x.complete, x.coverage, x.keys, x.measures, s.hours,
                        by_source, s.passes, s.trades, s.groups
                    ])
                })
                .collect::<Vec<_>>()
        ),
    }
}

/// The reads that spare the disk give what whole reads give, bit for bit:
/// token reads from the derived files (`derived_reads`), and hour scans of
/// plans whose mints are known (`tokens`, `created`) that read only the
/// chunks of the blocks those mints' postings name and the pages of keys
/// those chunks name (`compute_blocks`); plans alone and together, with
/// and without traders, and once a chunk or a page of keys is corrupt
/// (that hour then read from its blocks).
#[test]
fn partial_reads_give_the_same_results() -> Result<()> {
    use history_columns::ReadOptions;
    use std::sync::atomic::Ordering::Relaxed;
    let f = fixture()?;
    let mut b = Builder::open(&f.dir)?;
    for h in H0..OPEN {
        b.build(h, false)?;
    }
    let new = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?
        .with_options(ReadOptions::default());
    let old =
        ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?.with_options(ReadOptions {
            derived_reads: false,
            compute_blocks: false,
            ..ReadOptions::default()
        });
    let now = OPEN * H + 50 * MIN;
    let many: Vec<String> = (0..70).map(|k| mint(k * 3 % 70)).collect();
    let mut g = Rng(0x0dd_ba11_cafe);
    let mut sets: Vec<Vec<Plan>> = Vec::new();
    for i in 0..160 {
        let mut v = random_plan(&mut g);
        match i % 5 {
            // More than `TOKEN_READS_MAX` tokens (most not in the store):
            // hours scanned over the blocks of the few that are.
            1 => v["tokens"] = json!(many),
            2 => {
                v.as_object_mut().unwrap().remove("tokens");
                v["created"] = json!({"since": H0 * H + H / 2, "until": OPEN * H});
            }
            3 => {
                v["tokens"] = json!([mint(g.below(8)), mint(3)]);
                if g.below(2) == 0 {
                    v["created"] = json!({"since": H0 * H, "until": OPEN * H});
                }
            }
            4 => v["tokens"] = json!([mint(1), mint(g.below(8))]),
            _ => {}
        }
        let mut plans = pc::parse(&v, now).unwrap_or_else(|e| panic!("plan {i}: {e}: {v}"));
        if i % 7 == 0
            && let Some(last) = sets.last()
        {
            // With another plan: the call's mints are their union.
            plans.push(last[0].clone());
        }
        sets.push(plans);
    }
    // A hour whose file is corrupt where a partial read does not read is
    // still read from it (the whole read falls back): same results, other
    // hours by source.
    let compare = |what: &str, sources: bool| -> Result<()> {
        for (i, plans) in sets.iter().enumerate() {
            for threads in [1, 3] {
                let (a, w) = (run(&new, plans, threads), run(&old, plans, threads));
                assert_eq!(
                    outcome(&a, sources),
                    outcome(&w, sources),
                    "{what}, plans {i}: {plans:?}"
                );
                if let (Ok(a), Ok(w)) = (&a, &w) {
                    for (x, y) in a.iter().zip(w) {
                        assert!(bits(&x.columns, &y.columns), "{what}, plans {i}: {plans:?}");
                    }
                }
            }
        }
        Ok(())
    };
    let (slim, opened) = (
        new.derived_hours(),
        history_columns::derived::OPENED_BLOCKS.load(Relaxed),
    );
    compare("current files", true)?;
    // Both new ways were taken.
    assert!(new.derived_hours() > slim, "token reads from derived files");
    assert!(
        history_columns::derived::OPENED_BLOCKS.load(Relaxed) > opened,
        "hours read for some blocks"
    );
    assert_eq!(old.derived_hours(), 0);
    // A byte of the first chunk, then of the first page of keys, flipped.
    let name = token_history::thp2::hour_name((H0 + 1) * H);
    let file = f.dir.join("derived").join(&name).join("cols.t2");
    let clean = std::fs::read(&file)?;
    let secs = history_columns::derived::sections(&f.dir, &name).unwrap();
    let (_, keys_at, _) = secs.iter().find(|s| s.0 == "keys").copied().unwrap();
    for at in [5usize, keys_at as usize + 3] {
        let mut bytes = clean.clone();
        bytes[at] ^= 0x20;
        std::fs::write(&file, &bytes)?;
        compare(&format!("byte {at} flipped"), false)?;
    }
    std::fs::write(&file, &clean)?;
    Ok(())
}
