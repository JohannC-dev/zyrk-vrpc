//! The derived files are a copy of what the reader gives (`allhours`): if
//! that changes, every file written before is wrong unless
//! `derived::RULES` changes too (files of other rules are stale, read from
//! the blocks, rewritten). This test pins what the reader gives on a fixed
//! store to the current rules: when it fails, the reader's output changed;
//! bump `RULES` and add its digest below (never edit an old line).
mod support;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use support::*;
use token_history::serve::ops::{SOL_MINT, USDC_MINT};

/// `(RULES, digest of the reader's output on the store below)`.
/// Rules 2 added a row quoted in a mint of the decimals table to the store
/// (rules 1's digest is of the store without it). Rules 3: the quote chain
/// bits of `market.flags`. Rules 4: the `add` operations of the store are no
/// longer rejected (`ops::pool_event_op`). Rules 5 added `changeLiquidity`
/// rows and an old `add` copy (`serviceMessage`) to the store: events and
/// not rejected since rules 5. Rules 6 added an hour of rows sent before
/// the provider's real-amount rule ([`old_rows`]): converted since rules 6.
const DIGESTS: &[(u32, &str)] = &[
    (
        1,
        "50771dd5bb3664180dfe5f98c4a2fb1f12139d8b70545c59b9385c9e58d0b3d4",
    ),
    (
        2,
        "8826d87163e3578fd63262f8c084ddb08f6d9668c31c675fa8bade629eaf48df",
    ),
    (
        3,
        "a64d8109da75966133ca8858a39792ce9f82e95051b8e270d4b63f49d12eb417",
    ),
    (
        4,
        "aaf1a8072bc7569c8cd98fc6ebca3ebc9b1bc2b90a005a756fae88e677139459",
    ),
    (
        5,
        "1c76ba3bb31df10f2fd31f5f309be04e062d26e9cd59e9f38a7acc3922c5a335",
    ),
    (
        6,
        "4dda75955c38bf035108a05b3a6d012d5ab05b13f142f3f1b0a4a29af63ea8a8",
    ),
];

fn rows(hour: i64) -> Vec<Value> {
    let mut v = Vec::new();
    for i in 0..48u64 {
        let m = address("mint", i % 5);
        let (a, b) = (address("w", i % 7), address("w", (i * 5) % 11));
        let tok = format!("{}.{:06}", 10 + i * 17, i * 31 % 1_000_000);
        let q = format!("0.{:09}", 1 + i * 7_717);
        let ops: Vec<(&str, &str, &str, &str)> = match i % 6 {
            0 => vec![("buy", &a, &tok, &q), ("sell", &b, "3", "0.001")],
            1 => vec![("sell", &a, &tok, &q)],
            2 => vec![("buy", &a, "1.0000001", "0.1")],
            3 => vec![("add", &a, "1", "1")],
            _ => vec![("buy", &b, &tok, &q)],
        };
        let mut r = trade(&m, hour * H + 1_000 + i as i64 * 70_000, i, &ops);
        match i % 9 {
            1 => r["quoteMint"] = USDC_MINT.into(),
            2 => {
                r["action"] = "create".into();
                r["pool"] = "pump".into();
            }
            3 => r["mayhemMode"] = true.into(),
            4 => {
                r["tokensInPool"] = json!(1_000_000 - i);
                r["quoteInPool"] = json!(30 + i);
            }
            // A quote of the decimals table, without `quoteDecimals` (rows
            // before 2026-10-29): read at the table's decimals since rules 2.
            5 => r["quoteMint"] = "2tAnnadRwufRnXY56LgJmNQbojoa37TNLY8EPjNwpump".into(),
            _ => r["quoteMint"] = SOL_MINT.into(),
        }
        v.push(r);
    }
    // A withdrawal in the new format, then its old copy.
    let (m, a) = (address("mint", 1), address("w", 3));
    let mut c = trade(&m, hour * H + 3_500_000, 60, &[("add", &a, "2", "0.5")]);
    c["action"] = "changeLiquidity".into();
    c["breakdown"] = json!([{"action": "changeLiquidity", "trader": a,
        "tokenChange": serde_json::from_str::<Value>("-2").unwrap(),
        "quoteChange": serde_json::from_str::<Value>("-0.5").unwrap()}]);
    let mut copy = trade(&m, hour * H + 3_500_000, 61, &[("remove", &a, "2", "0.5")]);
    copy["serviceMessage"] = "'add' and 'remove' events will be turned off".into();
    v.extend([c, copy]);
    v
}

/// Rows of 2026-11-21 13h, under the provider's old amounts: a pump.fun
/// curve, a PumpSwap pool with reserves, an inverted one.
fn old_rows() -> (i64, Vec<Value>) {
    let hour = token_history::serve::amounts::REAL_SINCE_MS / H - 1;
    let (m, a) = (address("mint", 9), address("w", 1));
    let n = |s: &str| serde_json::from_str::<Value>(s).unwrap();
    let mut v = Vec::new();
    for i in 0..6u64 {
        let side = if i % 2 == 0 { "buy" } else { "sell" };
        let mut r = trade(
            &m,
            hour * H + i as i64 * 1000,
            70 + i,
            &[(side, &a, "1000", "0.5")],
        );
        r["poolFeeRate"] = n("0.0125");
        r["tokensInPool"] = n("1000000000");
        r["quoteInPool"] = n("30");
        match i / 2 {
            0 => r["pool"] = "pump".into(),
            1 => r["virtualQuoteInPool"] = n("0"),
            _ => {
                r["poolFeeRate"] = n("0.003");
                r["virtualTokensInPool"] = n("0");
            }
        }
        v.push(r);
    }
    (hour, v)
}

#[test]
fn the_reader_output_is_pinned_to_the_rules() {
    let mut hours: BTreeMap<i64, Vec<Value>> = (500_000..500_002).map(|h| (h, rows(h))).collect();
    let (old, rows) = old_rows();
    hours.insert(old, rows);
    // Small blocks: tokens over several blocks (chain checks across them).
    let built = build(&hours, 6, 64).unwrap();
    let digest = history_columns::testing::derived_rules_digest(built.dir.path()).unwrap();
    let rules = history_columns::derived::RULES;
    let pinned = DIGESTS.iter().find(|(r, _)| *r == rules).map(|(_, d)| *d);
    assert_eq!(
        pinned,
        Some(digest.as_str()),
        "what the reader gives the derived files changed (rules {rules}, digest {digest}): bump derived::RULES and add (RULES, digest) to DIGESTS"
    );
    // Every rules version has its own digest.
    let mut seen = std::collections::HashSet::new();
    assert!(DIGESTS.iter().all(|(_, d)| seen.insert(*d)));
}
