//! The one amount rule on real rows of both provider eras
//! (`token_history::serve::amounts`): pumpapi rows of 2026-11-21 around
//! 14:44:57 UTC, when the provider switched to real amounts. Older rows are
//! converted at read; the chain checks then find the pools' reserves
//! chaining on both sides of the switch, as they did before it.
//!
//! `TA_ROWS=<rows.jsonl>` measures another set of rows (provider JSON lines
//! with `_archiveLine`) and prints the break rates per pool kind, side and
//! era (`cargo test --test real_amounts -- --nocapture`).
mod support;
use anyhow::Result;
use funrun_proto::columns::{HourBatch, Scope, SideFilter, market_flags as mf};
use history_columns::{ColumnsReader, Live};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use support::*;
use token_history::serve::amounts::REAL_SINCE_MS;

const FIXTURE: &str = include_str!("data/trader_amounts.jsonl");

fn rows(text: &str) -> BTreeMap<i64, Vec<Value>> {
    let mut hours: BTreeMap<i64, Vec<Value>> = BTreeMap::new();
    for l in text.lines().filter(|l| !l.is_empty()) {
        let r: Value = serde_json::from_str(l).unwrap();
        let hour = r["timestamp"].as_i64().unwrap().div_euclid(H);
        hours.entry(hour).or_default().push(r);
    }
    hours
}

/// (kind, side, era) → (trades, token checked, token breaks, quote checked,
/// quote breaks).
type Rates = BTreeMap<(&'static str, &'static str, &'static str), [u64; 5]>;

fn kind(protocol: u8, flags: u16) -> &'static str {
    match (protocol, flags & mf::INVERTED_POOL != 0) {
        (0, _) => "curve",
        (1, false) => "pumpswap",
        (1, true) => "pumpswap-inverted",
        _ => "other",
    }
}

fn rates(bs: &[HourBatch], out: &mut Rates) {
    for b in bs {
        let Some(m) = b.market.as_ref() else { continue };
        for i in 0..b.len {
            if b.side[i] > 1 {
                continue;
            }
            let f = m.flags[i];
            let era = if (b.time_ms[i] as i64) < REAL_SINCE_MS {
                "old"
            } else {
                "new"
            };
            let side = if b.side[i] == 0 { "buy" } else { "sell" };
            if std::env::var("TA_DEBUG").is_ok()
                && f & (mf::CHAIN_BREAK | mf::QUOTE_CHAIN_BREAK) != 0
            {
                eprintln!(
                    "break {} line {} op {} {side} {era} token {} quote {} reserves {} {} flags {f:#x}",
                    b.addresses[b.mint[i] as usize],
                    b.line[i],
                    b.op[i],
                    b.token_raw[i],
                    b.quote_raw[i],
                    m.token_reserve[i],
                    m.quote_reserve[i]
                );
            }
            let e = out.entry((kind(b.protocol[i], f), side, era)).or_default();
            e[0] += 1;
            e[1] += u64::from(f & mf::CHAIN_UNCHECKED == 0);
            e[2] += u64::from(f & mf::CHAIN_BREAK != 0);
            e[3] += u64::from(f & mf::QUOTE_CHAIN_UNCHECKED == 0);
            e[4] += u64::from(f & mf::QUOTE_CHAIN_BREAK != 0);
        }
    }
}

fn read_all(hours: &BTreeMap<i64, Vec<Value>>) -> Result<(Rates, Vec<HourBatch>)> {
    let built = build(hours, 2048, 64)?;
    let reader = ColumnsReader::open(built.dir.path(), Live::Off)?;
    let mints: BTreeSet<String> = hours
        .values()
        .flatten()
        .filter_map(|r| r["mint"].as_str().map(str::to_owned))
        .collect();
    let since = hours.keys().next().unwrap() * H;
    let until = (hours.keys().last().unwrap() + 1) * H;
    let mut out = Rates::new();
    let mut all = Vec::new();
    for m in mints {
        let mut r = request(&Scope::Token(m), SideFilter::Any, since, until, true, false);
        r.with_market = true;
        let bs = batches(&reader, r).unwrap();
        rates(&bs, &mut out);
        all.extend(bs);
    }
    Ok((out, all))
}

fn print(rates: &Rates) {
    for ((k, s, e), v) in rates {
        let pct = |a: u64, b: u64| 100.0 * a as f64 / b.max(1) as f64;
        eprintln!(
            "{k:18} {s:4} {e}: {:6} trades, token breaks {:5.2} % of {:6}, quote breaks {:5.2} % of {:6}",
            v[0],
            pct(v[2], v[1]),
            v[1],
            pct(v[4], v[3]),
            v[3]
        );
    }
}

/// Rows of pump.fun curves, PumpSwap pools (pump.fun's, custom ones) and
/// inverted pools around the switch: their reserves chain on both sides of
/// it with the amounts read under the one rule.
#[test]
fn real_rows_of_both_eras_chain() -> Result<()> {
    let text = std::env::var("TA_ROWS")
        .map(|p| std::fs::read_to_string(p).unwrap())
        .unwrap_or_else(|_| FIXTURE.to_owned());
    let hours = rows(&text);
    let (rates, _) = read_all(&hours)?;
    print(&rates);
    if std::env::var("TA_ROWS").is_ok() {
        return Ok(());
    }
    for ((k, s, e), v) in &rates {
        assert!(v[1] > 0 && v[3] > 0, "{k} {s} {e}: checked {v:?}");
        assert_eq!((v[2], v[4]), (0, 0), "{k} {s} {e}: breaks {v:?}");
    }
    for k in ["curve", "pumpswap", "pumpswap-inverted"] {
        for s in ["buy", "sell"] {
            for e in ["old", "new"] {
                assert!(rates.contains_key(&(k, s, e)), "{k} {s} {e} in the fixture");
            }
        }
    }
    Ok(())
}

/// The columns give what the HTTP route gives, converted amounts and USD
/// values included.
#[test]
fn real_rows_read_the_same_through_http() -> Result<()> {
    let hours = rows(FIXTURE);
    let built = build(&hours, 2048, 64)?;
    let dir = built.dir.path();
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let since = hours.keys().next().unwrap() * H;
    let until = (hours.keys().last().unwrap() + 1) * H;
    let mints: BTreeSet<String> = hours
        .values()
        .flatten()
        .filter_map(|r| r["mint"].as_str().map(str::to_owned))
        .collect();
    for m in mints {
        let scope = Scope::Token(m);
        let want = paged(
            dir,
            None,
            &scope,
            SideFilter::Any,
            since,
            until,
            true,
            1000,
            false,
        );
        let got = columns(
            &reader,
            request(&scope, SideFilter::Any, since, until, true, false),
        );
        assert_eq!(got, want, "{scope:?}");
    }
    Ok(())
}

/// Old-rule rows get the real amounts: a curve buy pays its fees on top of
/// what entered the curve, a sell gets them taken off, an inverted pool's
/// buyer gets the tokens net of the token fee; new-rule rows are unchanged.
#[test]
fn old_rows_are_converted_new_ones_kept() -> Result<()> {
    use token_history::serve::amounts::{MAYHEM_AGENT, curve_fee, inverted_token_fee, pool_fee};
    let hours = rows(FIXTURE);
    let (_, bs) = read_all(&hours)?;
    let provider: BTreeMap<u64, &Value> = hours
        .values()
        .flatten()
        .map(|r| (r["_archiveLine"].as_u64().unwrap(), r))
        .collect();
    let raw =
        |v: &Value, d: u8| -> u64 { token_history::serve::ops::raw_units(v, d).unwrap() as u64 };
    let mut seen = BTreeSet::new();
    for b in &bs {
        let m = b.market.as_ref().unwrap();
        for i in 0..b.len {
            let r = provider[&u64::from(b.line[i])];
            let op = &r["breakdown"][b.op[i] as usize];
            if op["trader"] == MAYHEM_AGENT {
                continue;
            }
            let q = raw(&op["quoteAmount"], b.quote_decimals[i]);
            let t = raw(&op["tokenAmount"], b.token_decimals[i]);
            let old = (b.time_ms[i] as i64) < REAL_SINCE_MS;
            let bps = m.pool_fee_bps[i].round() as u32;
            let k = kind(b.protocol[i], m.flags[i]);
            let (want_t, want_q) = match (old, k, b.side[i]) {
                (false, ..) => (t, q),
                (true, "curve", 0) => (t, q + curve_fee(q, bps)),
                (true, "curve", _) => (t, q - curve_fee(q, bps)),
                (true, "pumpswap-inverted", 0) => (t - inverted_token_fee(t, bps), q),
                (true, "pumpswap-inverted", _) => (t, q),
                // PumpSwap buys: the instruction guessed from the reserves
                // (`amounts` unit tests): either reading.
                (true, _, 0) if b.quote_raw[i] == q + pool_fee(q, bps) => (t, b.quote_raw[i]),
                (true, _, 0) => (t, q),
                (true, _, _) => (t, q - pool_fee(q, bps)),
            };
            assert_eq!(
                (b.token_raw[i], b.quote_raw[i]),
                (want_t, want_q),
                "line {} op {}",
                b.line[i],
                b.op[i]
            );
            seen.insert((k, b.side[i], old));
        }
    }
    assert!(seen.len() >= 10, "{seen:?}");
    Ok(())
}

/// The slow decoder (`Row::ops`, used when the fast one cannot read a frame)
/// converts the old rows exactly as the fast path: both read every flag
/// combination of the fixture's mints the same.
#[test]
fn both_decoders_convert_old_rows_alike() -> Result<()> {
    let hours = rows(FIXTURE);
    let built = build(&hours, 2048, 64)?;
    let reader = ColumnsReader::open(built.dir.path(), Live::Off)?;
    let scopes: Vec<Scope> = hours
        .values()
        .flatten()
        .filter_map(|r| r["mint"].as_str().map(str::to_owned))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(Scope::Token)
        .collect();
    let since = hours.keys().next().unwrap() * H;
    let until = (hours.keys().last().unwrap() + 1) * H;
    let (batches, ops, _) = decoders_agree(&reader, &scopes, since, until);
    assert!(batches > 0 && ops > 0, "nothing compared");
    Ok(())
}
