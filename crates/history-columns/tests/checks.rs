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
    Ok(())
}
