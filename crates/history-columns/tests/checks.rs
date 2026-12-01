//! Completeness checks (`history_columns::checks`, `checks.t2`) on a
//! synthetic store of three sealed hours: a curve token whose reserve
//! chain follows across hours, then loses a trade (a break), then moves the
//! wrong way (a sign flip); a token created in the first hour whose first
//! row of the second hour does not follow its last of the first (a break
//! across the hour); a token first seen without its creation (no prior);
//! `coverage.checks` of windows per token and market-wide; staleness.
mod support;
use anyhow::Result;
use history_columns::checks::{Builder, Built, Status};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use support::*;
use token_history::coverage_checks::window;
use token_history::thp2::Store;

const H0: i64 = 521_000;
const SLOT0: u64 = 310_000_000;

fn n(s: &str) -> Value {
    serde_json::from_str(s).unwrap()
}

/// A curve row of `m`: `side` of `tokens` (whole tokens, 6 decimals), the
/// real token reserve after it `reserve` (whole tokens).
fn row(m: &str, ts: i64, line: u64, side: &str, tokens: &str, reserve: &str) -> Value {
    let curve = address(
        "chk-curve",
        m.as_bytes().iter().map(|&b| u64::from(b)).sum(),
    );
    let w = address("chk-wallet", line);
    let mut r = trade(m, ts, line, &[(side, w.as_str(), tokens, "0.5")]);
    r["block"] = (SLOT0 + line * 10).into();
    r["pool"] = "pump".into();
    r["action"] = side.into();
    // The bonding curve: one per mint.
    r["poolId"] = curve.into();
    r["vTokensInBondingCurve"] = n("1000000000.0");
    r["vQuoteInBondingCurve"] = n("31.0");
    r["tokensInPool"] = n(reserve);
    r["quoteInPool"] = n("1.0");
    r
}

fn hours() -> BTreeMap<i64, Vec<Value>> {
    let (a, c, d) = (
        address("chk-mint", 1),
        address("chk-mint", 2),
        address("chk-mint", 3),
    );
    let t = |h: i64, s: i64| h * H + s * 1000;
    let mut out: BTreeMap<i64, Vec<Value>> = BTreeMap::new();
    let mut line = 0u64;
    let mut add = |h: i64, r: Value| {
        out.entry(h).or_default().push(r);
    };
    let mut next = || {
        line += 1;
        line
    };
    // Token A: created in H0, follows into H1, then a trade lost, then a
    // sign flip in H2.
    let mut cr = row(&a, t(H0, 10), next(), "buy", "20000000", "773100000.0");
    cr["action"] = "create".into();
    cr["initialBuy"] = n("20000000");
    add(H0, cr);
    add(
        H0,
        row(&a, t(H0, 20), next(), "buy", "1000000", "772100000.0"),
    );
    add(
        H0 + 1,
        row(&a, t(H0 + 1, 5), next(), "buy", "1000000", "771100000.0"),
    );
    add(
        H0 + 1,
        row(&a, t(H0 + 1, 50), next(), "buy", "1000000", "769100000.0"),
    );
    add(
        H0 + 2,
        row(&a, t(H0 + 2, 5), next(), "sell", "500000", "769600000.0"),
    );
    add(
        H0 + 2,
        row(&a, t(H0 + 2, 9), next(), "buy", "300000", "769900000.0"),
    );
    // Token C: created in H0; its first row of H1 does not follow.
    let mut cr = row(&c, t(H0, 30), next(), "buy", "20000000", "773100000.0");
    cr["action"] = "create".into();
    cr["initialBuy"] = n("20000000");
    add(H0, cr);
    add(
        H0 + 1,
        row(&c, t(H0 + 1, 7), next(), "buy", "1000000", "760000000.0"),
    );
    // Token D: first seen in H1, without its creation.
    add(
        H0 + 1,
        row(&d, t(H0 + 1, 8), next(), "buy", "1000000", "700000000.0"),
    );
    add(
        H0 + 1,
        row(&d, t(H0 + 1, 9), next(), "buy", "1000000", "699000000.0"),
    );
    out
}

fn fill(dir: &std::path::Path) -> Result<history_columns::checks::FillStats> {
    let mut b = Builder::open(dir)?;
    b.fill(u64::MAX, &mut |_, r| {
        if let Err(e) = r {
            panic!("{e:#}");
        }
    })
}

fn checks(dir: &std::path::Path, mint: Option<u64>, from: i64, to: i64) -> Result<Value> {
    let s = Store::open(dir)?;
    let key = mint.map(|i| token_history::history::address_key(&address("chk-mint", i)));
    window(dir, &s.db, &s.hours, key.as_deref(), from * H, to * H, true)
}

fn pick(v: &Value) -> Value {
    json!([
        v["reserveBreaks"],
        v["directionFlips"],
        v["unverified"]["noPrior"],
        v["checkedHours"],
        v["verified"]
    ])
}

#[test]
fn breaks_flips_and_priors_across_hours() -> Result<()> {
    let built = build(&hours(), 4, 64)?;
    let dir = built.dir.path();
    // Without the files: no hour checked, not verified.
    let v = checks(dir, Some(1), H0, H0 + 3)?;
    assert_eq!(v["hoursWithoutChecks"], 3);
    assert_eq!(v["verified"], false);
    // The checks wait for `cols.t2`.
    assert_eq!(Builder::open(dir)?.status(H0)?, Status::Waiting("cols.t2"));
    let mut d = history_columns::derived::Builder::open(dir)?;
    for h in H0..H0 + 3 {
        d.build(h, false)?;
    }
    let st = fill(dir)?;
    assert_eq!((st.written, st.waiting), (3, 0));
    assert_eq!(fill(dir)?.current, 3);

    // Token A: H0 verified; H1 one break; H2 one sign flip.
    assert_eq!(
        pick(&checks(dir, Some(1), H0, H0 + 1)?),
        json!([0, 0, 0, 1, true])
    );
    assert_eq!(
        pick(&checks(dir, Some(1), H0 + 1, H0 + 2)?),
        json!([1, 0, 0, 1, false])
    );
    assert_eq!(
        pick(&checks(dir, Some(1), H0 + 2, H0 + 3)?),
        json!([0, 1, 0, 1, true])
    );
    // Token C: its first row of H1 breaks against its last of H0.
    assert_eq!(
        pick(&checks(dir, Some(2), H0 + 1, H0 + 2)?),
        json!([1, 0, 0, 1, false])
    );
    // Token D: no state before its first row.
    assert_eq!(
        pick(&checks(dir, Some(3), H0, H0 + 3)?),
        json!([0, 0, 1, 3, false])
    );
    // The market: everything.
    let m = checks(dir, None, H0, H0 + 3)?;
    assert_eq!(pick(&m), json!([2, 1, 1, 3, false]), "{m}");
    assert_eq!(m["scope"], "market");
    assert_eq!(m["reasons"], json!(["reserveBreaks", "unverifiedPools"]));

    // A file removed: its hour is not checked, the next waits for it.
    let name = token_history::thp2::hour_name(H0 * H);
    std::fs::remove_file(history_columns::checks::path(dir, &name))?;
    let v = checks(dir, Some(1), H0, H0 + 3)?;
    assert_eq!(
        (v["hoursWithoutChecks"].clone(), v["verified"].clone()),
        (json!(1), json!(false))
    );
    let b = Builder::open(dir)?;
    assert!(matches!(b.status(H0)?, Status::Due(_)));
    // The next hour waits for it (readers still use the next hour's file:
    // they check the hours' identities only).
    assert_eq!(b.status(H0 + 1)?, Status::Waiting("previous hour"));
    // Rebuilt the same: the next hours stay current (same chain digest).
    assert!(matches!(
        Builder::open(dir)?.build(H0, false)?,
        Built::Written { .. }
    ));
    assert_eq!(fill(dir)?.current, 3);

    // A file of format v1 (before `unverifiedLinks`): not read, its hour
    // without checks; `fill` rewrites it.
    let file = history_columns::checks::path(dir, &name);
    let mut bytes = std::fs::read(&file)?;
    assert_eq!(&bytes[..4], b"THCK");
    bytes[4..8].copy_from_slice(&1u32.to_le_bytes());
    std::fs::write(&file, &bytes)?;
    let v = checks(dir, Some(1), H0, H0 + 3)?;
    assert_eq!(v["hoursWithoutChecks"], 1, "{v}");
    assert_eq!(v["reasons"][0], "hoursWithoutChecks", "{v}");
    assert!(matches!(Builder::open(dir)?.status(H0)?, Status::Due(_)));
    let st = fill(dir)?;
    assert_eq!((st.written, st.current), (1, 2));
    let v = checks(dir, Some(1), H0, H0 + 3)?;
    assert_eq!(v["hoursWithoutChecks"], 0, "{v}");
    assert_eq!(pick(&v), json!([1, 1, 0, 3, false]), "{v}");
    Ok(())
}

/// A PumpSwap row of mint `chk-amm/i` on its pool: `ops` (action, tokens,
/// quote), the token reserve after it; `inverted`: the provider's
/// inverted-pool fields.
fn amm_row(
    i: u64,
    ts: i64,
    line: u64,
    action: &str,
    ops: &[(&str, &str, &str)],
    reserve: &str,
    inverted: bool,
) -> Value {
    let m = address("chk-amm", i);
    let w = address("chk-wallet", line);
    let mut r = json!({"mint": m, "pool": "pump-amm", "poolId": address("chk-amm-pool", i),
        "quoteMint": token_history::serve::ops::SOL_MINT, "decimals": 6,
        "signature": signature(line + ts as u64), "block": SLOT0 + line * 10, "timestamp": ts,
        "_archiveLine": line, "action": action, "txSigner": w, "price": n("0.00000003"),
        "tokensInPool": n(reserve), "quoteInPool": n("30.0"), "poolFeeRate": n("0.003")});
    if inverted {
        r["virtualTokensInPool"] = n("0");
    } else {
        r["virtualQuoteInPool"] = n("0");
    }
    if action == "createPool" {
        r["poolCreatedBy"] = "custom".into();
    }
    if !ops.is_empty() {
        r["breakdown"] = ops
            .iter()
            .map(|(a, tok, q)| json!({"action": a, "trader": w, "tokenAmount": n(tok), "quoteAmount": n(q)}))
            .collect();
    }
    r
}

/// PumpSwap pools in one hour: a plain pool that loses a trade (a break);
/// an inverted pool whose single-operation row breaks (that link
/// unverified, the pool checked, no break); an inverted pool with a
/// multi-operation row (not judged: the pool unchecked); inverted pools
/// with a sign flip and a reorder pair (direction flips, as on any pool).
#[test]
fn pumpswap_and_inverted_pools() -> Result<()> {
    let h0 = H0 + 100;
    let t = |s: i64| h0 * H + s * 1000;
    let rows = vec![
        // Plain pool: Ok, then 1000 tokens missing.
        amm_row(1, t(1), 1, "createPool", &[], "1000000.0", false),
        amm_row(
            1,
            t(2),
            2,
            "buy",
            &[("buy", "1000", "0.03")],
            "999000.0",
            false,
        ),
        amm_row(
            1,
            t(3),
            3,
            "buy",
            &[("buy", "1000", "0.03")],
            "997000.0",
            false,
        ),
        // Inverted pool, one single-operation row off the rule.
        amm_row(2, t(4), 4, "createPool", &[], "1000000.0", true),
        amm_row(
            2,
            t(5),
            5,
            "sell",
            &[("sell", "1000", "0.03")],
            "5000000.0",
            true,
        ),
        // Inverted pool, a multi-operation row.
        amm_row(3, t(6), 6, "createPool", &[], "1000000.0", true),
        amm_row(
            3,
            t(7),
            7,
            "buy",
            &[("buy", "1000", "0.03"), ("sell", "500", "0.015")],
            "999500.0",
            true,
        ),
        // Inverted pool, a sign flip: a direction flip, not unverified.
        amm_row(4, t(8), 8, "createPool", &[], "1000000.0", true),
        amm_row(
            4,
            t(9),
            9,
            "sell",
            &[("sell", "1000", "0.03")],
            "999000.0",
            true,
        ),
    ];
    // Inverted pool, two single-operation rows within 4 slots whose
    // breaks cancel (the second sell's reserve takes the provider's
    // token fee of the row before, 2.75 tokens): a reorder pair (2 flips),
    // not unverified.
    let mut rows = rows;
    for (line, action, ops, reserve) in [
        (10, "createPool", &[][..], "1000000.0"),
        (11, "sell", &[("sell", "1000", "0.03")][..], "1000000.0"),
        (12, "sell", &[("sell", "1000", "0.03")][..], "1002002.75"),
    ] {
        let mut r = amm_row(5, t(line as i64), line, action, ops, reserve, true);
        r["block"] = (SLOT0 + 1000 + line).into();
        rows.push(r);
    }
    let built = build(&BTreeMap::from([(h0, rows)]), 64, 64)?;
    let dir = built.dir.path();
    history_columns::derived::Builder::open(dir)?.build(h0, false)?;
    assert_eq!(fill(dir)?.written, 1);
    let s = Store::open(dir)?;
    let of = |i: u64| -> Result<Value> {
        let key = token_history::history::address_key(&address("chk-amm", i));
        window(dir, &s.db, &s.hours, Some(&key), h0 * H, (h0 + 1) * H, true)
    };
    let pick = |v: &Value| {
        json!([
            v["reserveBreaks"],
            v["unverifiedLinks"],
            v["unverified"]["unchecked"],
            v["unverified"]["noPrior"],
            v["verified"]
        ])
    };
    let plain = of(1)?;
    assert_eq!(pick(&plain), json!([1, 0, 0, 0, false]), "{plain}");
    let single = of(2)?;
    assert_eq!(pick(&single), json!([0, 1, 0, 0, false]), "{single}");
    assert_eq!(single["reasons"], json!(["unverifiedLinks"]));
    let multi = of(3)?;
    assert_eq!(pick(&multi), json!([0, 0, 1, 0, false]), "{multi}");
    assert_eq!(multi["reasons"], json!(["unverifiedPools"]));
    for i in [4, 5] {
        let v = of(i)?;
        let flips = if i == 4 { 1 } else { 2 };
        assert_eq!(pick(&v), json!([0, 0, 0, 0, true]), "{i} {v}");
        assert_eq!(v["directionFlips"], flips, "{v}");
    }
    Ok(())
}

/// An hour that cannot get a file (no `cols.t2`) does not hold the next
/// hours back: they are written with the pools' state before them unknown
/// (`noPrior`), stay current while it has no file, and are rewritten once
/// it has one.
#[test]
fn a_failed_hour_does_not_block_the_next() -> Result<()> {
    let built = build(&hours(), 4, 64)?;
    let dir = built.dir.path();
    let mut d = history_columns::derived::Builder::open(dir)?;
    for h in H0 + 1..H0 + 3 {
        d.build(h, false)?;
    }
    let st = fill(dir)?;
    assert_eq!((st.written, st.waiting), (2, 1));
    // Token A: its first row of H1 without prior state, then a break.
    let a = checks(dir, Some(1), H0 + 1, H0 + 2)?;
    assert_eq!(pick(&a), json!([1, 0, 1, 1, false]), "{a}");
    // Token C: its first row of H1 unknown, not a break.
    let c = checks(dir, Some(2), H0 + 1, H0 + 2)?;
    assert_eq!(pick(&c), json!([0, 0, 1, 1, false]), "{c}");
    // Nothing rewritten while H0 still has no file.
    let st = fill(dir)?;
    assert_eq!((st.written, st.current, st.waiting), (0, 2, 1));
    // H0 gets its file: the next hours are rewritten, as if never blocked.
    d.build(H0, false)?;
    let st = fill(dir)?;
    assert_eq!((st.written, st.current), (3, 0));
    let m = checks(dir, None, H0, H0 + 3)?;
    assert_eq!(pick(&m), json!([2, 1, 1, 3, false]), "{m}");
    assert_eq!(fill(dir)?.current, 3);
    Ok(())
}
