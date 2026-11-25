//! Liquidity rows of the provider's two formats, as the live stream sent them
//! on 2026-11-25 (`tests/fixtures/change_liquidity_2026-11-25.jsonl`: the
//! PumpSwap and Meteora DAMM v2 liquidity rows of 3 minutes, in arrival
//! order, market-cap and token-program fields dropped). Each liquidity change
//! came twice: its `changeLiquidity` row (signed `tokenChange` /
//! `quoteChange`), then the old `add` / `remove` row of the same transaction
//! (`serviceMessage`). Both read as the same pool event; the copy as none.
use serde_json::Value;
use token_history::{
    order::{Kind, RowKeys},
    pumpapi::LiquidityTwins,
    serve::{
        ops::{self, SERVICE_MESSAGE},
        query::pool_event,
    },
};

fn rows() -> Vec<Value> {
    include_str!("fixtures/change_liquidity_2026-11-25.jsonl")
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// (`changeLiquidity` row, its old copy) of each transaction.
fn pairs() -> Vec<(Value, Value)> {
    let rows = rows();
    let mut out = Vec::new();
    for (i, r) in rows.iter().enumerate() {
        if r["action"] != "changeLiquidity" {
            continue;
        }
        let copy = rows[i + 1..]
            .iter()
            .find(|c| c["signature"] == r["signature"] && c["poolId"] == r["poolId"])
            .expect("its old copy");
        out.push((r.clone(), copy.clone()));
    }
    assert_eq!(out.len() * 2, rows.len());
    out
}

#[test]
fn a_change_liquidity_row_is_the_event_of_its_old_copy() {
    let (mut adds, mut removes) = (0, 0);
    for (new, old) in pairs() {
        let mut plain = old.clone();
        plain.as_object_mut().unwrap().remove(SERVICE_MESSAGE);
        // Same hour and line: the same event, id included.
        let (n, o) = (
            pool_event(&new, 1, 7, "live").expect("an event"),
            pool_event(&plain, 1, 7, "live").expect("an event"),
        );
        assert_eq!(n, o, "{}", new["signature"]);
        assert!(matches!(n["kind"].as_str(), Some("add" | "remove")));
        assert_eq!(n["kind"], old["action"]);
        adds += usize::from(n["kind"] == "add");
        removes += usize::from(n["kind"] == "remove");
        assert_ne!(n["token"]["raw"], "0");
        // The old copy beside it: no event, nothing rejected.
        assert_eq!(pool_event(&old, 1, 8, "live"), None);
        for r in [&new, &old] {
            assert_eq!(ops::rejected_ops(r), 0, "{r}");
            let mut out = Vec::new();
            assert_eq!(ops::row_ops(r, &mut out).skipped_ops, 0);
            assert!(out.is_empty());
        }
        // The chain-order key: a deposit or a withdrawal, the copy nothing.
        let kind = |r: &Value| RowKeys::of(0, r).kind;
        let expected = if old["action"] == "add" {
            Kind::Deposit
        } else {
            Kind::Withdraw
        };
        assert_eq!(kind(&new), Some(expected));
        assert_eq!(kind(&plain), Some(expected));
        assert_eq!(kind(&old), None);
    }
    assert!(adds > 0 && removes > 0, "{adds} {removes}");
}

/// The live ingester drops each copy, nothing else.
#[test]
fn the_live_ingester_drops_the_old_copies() {
    let mut twins = LiquidityTwins::default();
    let kept: Vec<Value> = rows().into_iter().filter(|r| !twins.is_copy(r)).collect();
    assert!(kept.iter().all(|r| r["action"] == "changeLiquidity"));
    assert_eq!(kept.len(), pairs().len());
    // Unmarked (no `serviceMessage`): dropped after its `changeLiquidity`
    // row only; an old row alone (an archive, the stream before November) is
    // kept.
    let (new, mut old) = pairs().remove(0);
    old.as_object_mut().unwrap().remove(SERVICE_MESSAGE);
    let mut twins = LiquidityTwins::default();
    assert!(!twins.is_copy(&old));
    assert!(!twins.is_copy(&new));
    assert!(twins.is_copy(&old));
}

/// One-sided changes and mixed signs: the kind follows the token side, or
/// the quote side when the token side is zero; amounts are unsigned.
#[test]
fn one_sided_and_mixed_changes() {
    let row = |t: &str, q: &str| -> Value {
        let n = |s: &str| serde_json::from_str::<Value>(s).unwrap();
        serde_json::json!({"action": "changeLiquidity", "pool": "pump-amm", "mint": "M",
            "quoteMint": ops::SOL_MINT, "decimals": 6, "timestamp": 3_600_000, "block": 5,
            "tokenChange": n(t), "quoteChange": n(q),
            "breakdown": [{"action": "changeLiquidity", "trader": "T", "tokenChange": n(t), "quoteChange": n(q)}]})
    };
    for (t, q, kind, token, quote) in [
        ("12.5", "0.25", "add", "12500000", "250000000"),
        ("-12.5", "-0.25", "remove", "12500000", "250000000"),
        ("0", "0.25", "add", "0", "250000000"),
        ("0.0", "-0.25", "remove", "0", "250000000"),
        ("-12.5", "0", "remove", "12500000", "0"),
        ("12.5", "0.0", "add", "12500000", "0"),
        ("-12.5", "0.25", "remove", "12500000", "250000000"),
        ("12.5", "-0.25", "add", "12500000", "250000000"),
        ("0", "0", "add", "0", "0"),
    ] {
        let r = row(t, q);
        let e = pool_event(&r, 1, 1, "live").unwrap();
        assert_eq!(
            (
                e["kind"].as_str(),
                e["token"]["raw"].as_str(),
                e["quote"]["raw"].as_str()
            ),
            (Some(kind), Some(token), Some(quote)),
            "{t} {q}"
        );
        assert_eq!(ops::rejected_ops(&r), 0);
    }
}

/// A row with several liquidity operations (a Meteora DAMM v2 zap lists two
/// deposits): the event is their total, its trader only when they share it;
/// a trade in the same breakdown is not part of it.
#[test]
fn an_event_is_the_total_of_its_liquidity_operations() {
    let n = |s: &str| serde_json::from_str::<Value>(s).unwrap();
    let row = |ops: &[(&str, &str, &str, &str)]| -> Value {
        let breakdown: Vec<Value> = ops
            .iter()
            .map(|(a, w, t, q)| {
                if *a == "changeLiquidity" {
                    serde_json::json!({"action": a, "trader": w, "tokenChange": n(t), "quoteChange": n(q)})
                } else {
                    serde_json::json!({"action": a, "trader": w, "tokenAmount": n(t), "quoteAmount": n(q)})
                }
            })
            .collect();
        serde_json::json!({"action": "changeLiquidity", "pool": "meteora-damm-v2", "mint": "M",
            "quoteMint": ops::SOL_MINT, "decimals": 6, "timestamp": 3_600_000, "block": 5,
            "breakdown": breakdown})
    };
    let event = |r: &Value| {
        let e = pool_event(r, 1, 1, "live").unwrap();
        (
            e["kind"].as_str().map(str::to_owned),
            e["trader"].as_str().map(str::to_owned),
            e["token"]["raw"].as_str().map(str::to_owned),
            e["quote"]["raw"].as_str().map(str::to_owned),
        )
    };
    let s = |v: &str| Some(v.to_owned());
    let zap = row(&[
        ("changeLiquidity", "L", "100", "0"),
        ("changeLiquidity", "L", "50.5", "0.004"),
    ]);
    assert_eq!(
        event(&zap),
        (s("add"), s("L"), s("150500000"), s("4000000"))
    );
    let mixed = row(&[
        ("changeLiquidity", "A", "1", "0.001"),
        ("changeLiquidity", "B", "2", "0.002"),
    ]);
    assert_eq!(event(&mixed), (s("add"), None, s("3000000"), s("3000000")));
    let after_trade = row(&[
        ("buy", "X", "500", "1"),
        ("changeLiquidity", "L", "-20", "-0.01"),
        ("changeLiquidity", "L", "-5", "-0.005"),
    ]);
    assert_eq!(
        event(&after_trade),
        (s("remove"), s("L"), s("25000000"), s("15000000"))
    );
}
