//! The flat sealed-frame decoder (`HISTORY_COLUMNS_DECODER`, the default)
//! gives exactly the batches of the tree decoder (`packed2::project`, kept
//! as the reference), with every request flag combination, on hours of
//! unusual rows: every number spelling, elided and missing fields, creates,
//! fee distributions (dense and sparse recipients), pool events, operations
//! that are not objects, rejected rows, duplicated lines; read through
//! `wallets.t2` (positions and copies), by scanning every block when it is
//! missing, with full and prefix signatures.
mod support;
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, Scope};
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use support::*;
use token_history::serve::ops::{SOL_MINT, USDC_MINT};

const H0: i64 = 510_000;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn pick<T: Copy>(&mut self, v: &[T]) -> T {
        v[(self.next() % v.len() as u64) as usize]
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }
}

fn n(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn mint(i: u64) -> String {
    address("mint", i)
}
fn wallet(i: u64) -> String {
    address("wallet", i)
}

/// Number spellings of amounts: plain, exponent, beyond i64 and i128,
/// negative, strings, and values that are not numbers.
const AMOUNTS: &[&str] = &[
    "1000.5",
    "20",
    "0.125",
    "0.000000001",
    "1e3",
    "2.5E-3",
    "1.0000001",
    "-5",
    "0",
    "-0.0",
    "18446744073709.551615",
    "123456789012345678901234567890",
    "85070591730234615865843651857942052863",
    "170141183460469231731687303715884105727",
    "\"7.5\"",
    "\"x\"",
    "null",
    "true",
    "[1]",
    "{}",
];
/// Spellings of prices.
const PRICES: &[&str] = &[
    "0.000018918543928733615",
    "0.0017016013516987115",
    "6.501723931820178e-8",
    "150.5",
    "0.0000183",
    "\"0.5\"",
    "\"abc\"",
    "0",
    "-1.5",
    "1e400",
    "123456789012345678901234567890.123",
    "null",
];

fn rows(hour: i64, count: u64, seed: u64) -> Vec<Value> {
    let mut g = Rng(seed);
    let mut out = Vec::new();
    for i in 0..count {
        let line = i % 97 + if g.chance(3) { 0 } else { 1000 * (i / 97) };
        let ts = hour * H + (i as i64 * 7919) % H - if g.chance(3) { 40_000 } else { 0 };
        let m = mint(g.next() % 4);
        // Fee distributions, most of them on mint 3 (sparse recipients).
        if g.chance(12) {
            let recipients: serde_json::Map<String, Value> = (0..1 + g.next() % 3)
                .map(|_| {
                    let w = address("recipient", g.next() % 40);
                    let v = match g.next() % 6 {
                        0 => json!({"share": "100%"}),
                        1 => n(g.pick(AMOUNTS)),
                        _ => json!({"amount": n(g.pick(AMOUNTS))}),
                    };
                    (w, v)
                })
                .collect();
            let mut r = json!({"action": "distributeFees",
                "type": g.pick(&["holders", "shareholders", "creator", "social", "other"]),
                "pool": g.pick(&["pump", "pump-amm", "raydium"]),
                "mint": if g.chance(80) { Value::from(mint(3)) } else { Value::Null },
                "feeMint": g.pick(&["sol", "11111111111111111111111111111111",
                    "pumpCmXqMfrsAkQ5r49WcJnRayYRqmXz6ae8H7H9Dfn", &mint(1), &mint(9)]),
                "txSigner": wallet(g.next() % 6), "timestamp": ts, "block": 400_000_000 + i,
                "_archiveLine": line, "recipients": recipients});
            if g.chance(30) {
                r["recipients"] = json!({"x": 1});
            }
            if g.chance(10) {
                r["recipients"] = n(g.pick(&["[1,2]", "5", "null", "{}"]));
            }
            if g.chance(20) {
                r["decimals"] = 6.into();
            }
            out.push(r);
            continue;
        }
        let nops = g.next() % 4;
        let ops: Vec<(String, String, String, String)> = (0..nops)
            .map(|_| {
                let action = g.pick(&[
                    "buy", "sell", "buy", "sell", "buy", "add", "remove", "weird",
                ]);
                // A sealed hour holds no negative trade volume (`Curves`).
                let amount = |g: &mut Rng| loop {
                    let a = g.pick(AMOUNTS);
                    if !(a.starts_with('-') && a != "-0.0" && matches!(action, "buy" | "sell")) {
                        break a;
                    }
                };
                (
                    action.to_string(),
                    if g.chance(10) {
                        address("rare", g.next() % 3)
                    } else {
                        wallet(g.next() % 6)
                    },
                    if g.chance(70) {
                        format!("{}.{:06}", g.next() % 100_000, g.next() % 1_000_000)
                    } else {
                        amount(&mut g).to_string()
                    },
                    if g.chance(70) {
                        format!("0.{:09}", g.next() % 1_000_000_000)
                    } else {
                        amount(&mut g).to_string()
                    },
                )
            })
            .collect();
        let refs: Vec<(&str, &str, &str, &str)> = ops
            .iter()
            .map(|(a, b, c, d)| (a.as_str(), b.as_str(), c.as_str(), d.as_str()))
            .collect();
        let mut r = trade(&m, ts, line, &refs);
        let o = r.as_object_mut().unwrap();
        if ops.is_empty() {
            o.insert("txSigner".into(), wallet(g.next() % 6).into());
        }
        o.insert("block".into(), (400_000_000 + i).into());
        if g.chance(50) {
            o.insert("_receivedMs".into(), (ts + 250).into());
        }
        for k in ["price", "priceSol", "priceUsd"] {
            if g.chance(40) {
                o.insert(k.into(), n(g.pick(PRICES)));
            }
        }
        if g.chance(50) {
            // The same value as `priceSol`.
            let p = o["priceSol"].clone();
            o.insert("price".into(), p);
        }
        match g.next() % 4 {
            0 => {
                o.remove("quotePriceUsd");
            }
            1 => {
                o.insert("quotePriceUsd".into(), n(g.pick(PRICES)));
            }
            _ => {}
        }
        // Row amounts equal to the first operation's: elided there.
        if g.chance(40)
            && let Some(op) = ops.first()
        {
            o.insert("tokenAmount".into(), n(&op.2));
            o.insert("quoteAmount".into(), n(&op.3));
        }
        if g.chance(30) {
            o.insert("txSigner".into(), address("router", g.next() % 2).into());
        }
        if g.chance(30) {
            // Market fields.
            for k in [
                "tokensInPool",
                "quoteInPool",
                "vTokensInBondingCurve",
                "vQuoteInBondingCurve",
                "virtualTokensInPool",
                "virtualQuoteInPool",
            ] {
                if g.chance(70) {
                    o.insert(k.into(), n(g.pick(AMOUNTS)));
                }
            }
            for k in ["poolFeeRate", "solRouteFeeRate", "holderRewardsRate"] {
                if g.chance(70) {
                    o.insert(
                        k.into(),
                        n(g.pick(&["0.0125", "0.003", "0", "\"x\"", "1e-3"])),
                    );
                }
            }
            o.insert(
                "creatorFeeAddress".into(),
                if g.chance(70) {
                    wallet(g.next() % 6).into()
                } else {
                    Value::Null
                },
            );
            o.insert("cashbackEnabled".into(), g.chance(50).into());
            o.insert("mayhemMode".into(), n(g.pick(&["true", "false", "1"])));
            o.insert(
                "priorityFee".into(),
                n(g.pick(&["0.000021004", "0", "\"x\"", "1e-9"])),
            );
            o.insert(
                "tokenExtensions".into(),
                json!({"metadataPointer": {}, "tokenMetadata": {"a": [1, {"b": null}]}}),
            );
        }
        match g.next() % 40 {
            0 => {
                o.remove("timestamp");
            }
            1 => {
                o.remove("_archiveLine");
            }
            2 => {
                o.insert("_archiveLine".into(), Value::Null);
                o.insert("_liveLine".into(), (line + 5).into());
            }
            3 => {
                o.remove("_archiveLine");
                o.insert("_liveLine".into(), (line + 7).into());
            }
            4 => {
                o.remove("block");
            }
            5 => {
                o.insert("decimals".into(), 300.into());
            }
            6 => {
                o.remove("decimals");
            }
            7 => {
                o.insert("quoteMint".into(), USDC_MINT.into());
            }
            8 => {
                o.insert("quoteMint".into(), address("quote", 0).into());
                o.insert("quoteDecimals".into(), 9.into());
            }
            9 => {
                o.insert("quoteMint".into(), address("quote", 1).into());
            }
            10 => {
                o.insert("quoteDecimals".into(), 300.into());
            }
            11 => {
                o.insert("pool".into(), "pump".into());
                o.remove("poolId");
            }
            12 => {
                o.insert("pool".into(), "raydium".into());
            }
            13 => {
                o.insert("pool".into(), 5.into());
            }
            14 => {
                let mut b = o["breakdown"].as_array().cloned().unwrap_or_default();
                b.insert(0, n(g.pick(&["7", "null", "\"x\"", "[1]", "true"])));
                o.insert("breakdown".into(), b.into());
            }
            15 => {
                o.insert(
                    "breakdown".into(),
                    n(g.pick(&["{}", "\"x\"", "[]", "null", "{\"a\":1}"])),
                );
            }
            16 => {
                o.remove("breakdown");
            }
            17 | 18 => {
                o.insert("action".into(), "create".into());
                o.insert(
                    "initialBuy".into(),
                    n(g.pick(&["0", "5", "\"x\"", "0.0", "null"])),
                );
                if g.chance(50) {
                    o.remove("breakdown");
                }
            }
            19 | 20 => {
                o.insert(
                    "action".into(),
                    g.pick(&["add", "remove", "migrate", "createPool"])
                        .to_string()
                        .into(),
                );
            }
            21 => {
                o.insert("signature".into(), "not-base58-0OIl".into());
            }
            22 => {
                o.remove("signature");
            }
            23 => {
                o.insert(
                    "timestamp".into(),
                    n(g.pick(&["\"5\"", "1.5", "1e3", "-1"])),
                );
            }
            24 => {
                o.insert("mint".into(), n(g.pick(&["null", "5"])));
            }
            25 => {
                o.insert("quoteMint".into(), SOL_MINT.into());
                o.insert("quoteDecimals".into(), "9".into());
            }
            26 => {
                o.insert("_receivedMs".into(), n(g.pick(&["\"x\"", "1.5", "-3"])));
            }
            27 => {
                o.insert("action".into(), 7.into());
            }
            // Meteora DBC and DAMM v2 trades (protocols 2 and 3), with and
            // without a `poolId`.
            28 => {
                o.insert("pool".into(), "meteora-launchpad".into());
            }
            29 => {
                o.insert("pool".into(), "meteora-damm-v2".into());
                if g.chance(50) {
                    o.remove("poolId");
                }
            }
            _ => {}
        }
        out.push(r);
    }
    out
}

/// Rows with many keys of their own: their block stores them as sparse
/// objects, a layout the flat decoder leaves to the projection (then to the
/// full decode: `SparseProjection`).
fn wide_rows(hour: i64) -> Vec<Value> {
    (0..20u64)
        .map(|i| {
            let mut r = trade(
                &mint(8),
                hour * H + i as i64 * 60_000,
                5000 + i,
                &[("buy", &wallet(i % 6), "10", "0.5")],
            );
            for k in 0..60 {
                r[format!("k{i}_{k}")] = k.into();
            }
            r
        })
        .collect()
}

fn hours(seed: u64, count: u64) -> BTreeMap<i64, Vec<Value>> {
    (0..3)
        .map(|h| {
            let mut rows = rows(H0 + h, count, seed + h as u64);
            if h == 2 {
                rows.extend(wide_rows(H0 + h));
            }
            (H0 + h, rows)
        })
        .collect()
}

fn scopes() -> Vec<Scope> {
    let mut s: Vec<Scope> = (0..4)
        .chain([8, 9])
        .map(|i| Scope::Token(mint(i)))
        .collect();
    s.extend((0..6).step_by(2).map(|i| Scope::Wallet(wallet(i))));
    s.extend([
        Scope::Wallet(address("rare", 1)),
        Scope::Wallet(address("router", 0)),
        Scope::Wallet(address("recipient", 3)),
    ]);
    s
}

#[test]
fn flat_decoder_gives_the_tree_decoders_batches() -> Result<()> {
    let scopes = scopes();
    let (since, until) = (H0 * H - 3_600_000, (H0 + 3) * H);
    let mut total = (0, 0, (0, 0));
    let mut add = |(b, o, (f, p)): (usize, usize, (u64, u64))| {
        total = (total.0 + b, total.1 + o, (total.2.0 + f, total.2.1 + p));
    };
    for (seed, block_rows, width, without_wallet_files) in
        [(7u64, 7usize, 64usize, true), (99, 31, 8, false)]
    {
        let built = build(&hours(seed, 90), block_rows, width)?;
        let dir = built.dir.path();
        let reader = ColumnsReader::open(dir, Live::Off)?;
        add(decoders_agree(&reader, &scopes, since, until));
        if !without_wallet_files {
            continue;
        }
        // Without `wallets.t2`: wallets scan every block.
        for h in 0..3 {
            let name = token_history::thp2::hour_name((H0 + h) * H);
            std::fs::remove_file(dir.join("hours").join(name).join("wallets.t2"))?;
        }
        let reader = ColumnsReader::open(dir, Live::Off)?;
        let wallets: Vec<Scope> = scopes
            .iter()
            .filter(|s| matches!(s, Scope::Wallet(_)))
            .cloned()
            .collect();
        add(decoders_agree(&reader, &wallets, since, until));
    }
    // Enough to mean something; the wide rows' blocks (only them) projected.
    let (batches, ops, (flat, projected)) = total;
    assert!(batches > 500 && ops > 10_000, "{total:?}");
    assert!(flat > 5 * projected && projected > 0, "{total:?}");
    Ok(())
}

/// Meteora DBC and DAMM v2 trades read with their protocol codes (2, 3),
/// by both decoders, beside PumpSwap's (1).
#[test]
fn meteora_trades_read_with_their_protocol_codes() -> Result<()> {
    let m = mint(0);
    let mut rows = Vec::new();
    for (i, pool) in ["pump-amm", "meteora-launchpad", "meteora-damm-v2"]
        .iter()
        .enumerate()
    {
        let mut r = trade(
            &m,
            H0 * H + i as i64 * 1000,
            i as u64 + 1,
            &[("buy", &wallet(i as u64), "10.5", "0.25")],
        );
        r["pool"] = (*pool).into();
        rows.push(r);
    }
    let built = build(&BTreeMap::from([(H0, rows)]), 8, 64)?;
    let reader = ColumnsReader::open(built.dir.path(), Live::Off)?;
    decoders_agree(&reader, &[Scope::Token(m.clone())], H0 * H, (H0 + 1) * H);
    for flat in [false, true] {
        history_columns::set_flat(Some(flat));
        let r = funrun_proto::columns::ReadRequest {
            scope: Scope::Token(m.clone()),
            since_ms: H0 * H,
            until_ms: (H0 + 1) * H,
            side: funrun_proto::columns::SideFilter::Any,
            with_signatures: false,
            allow_partial: false,
            after_hour: None,
            with_market: false,
            with_events: false,
            with_order: false,
            with_tx: false,
            columns: None,
            market_columns_listed: false,
        };
        let b = reader.read_hour(&r).unwrap().unwrap();
        history_columns::set_flat(None);
        let mut p = b.protocol.clone();
        p.sort_unstable();
        assert_eq!(p, vec![1, 2, 3], "flat {flat}");
    }
    Ok(())
}
