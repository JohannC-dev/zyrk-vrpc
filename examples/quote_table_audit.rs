//! Measures and extends `src/serve/quote_decimals.txt`, the decimals of the
//! quotes other than SOL/USDC for provider rows sent without `quoteDecimals`.
//!
//! `measure OBSERVED`: reads one provider hour (zstd JSONL on stdin, e.g.
//! `curl -s https://replay.pumpapi.io/2026/10/15/12.jsonl.zst | ...`), counts
//! the operations `ops::rejected_ops` rejects on pump/pump-amm rows quoted
//! outside SOL/USDC, split into: quote missing from the table, liquidity
//! (operations neither buy nor sell), other; and appends to OBSERVED the
//! decimals the provider itself gives for quote mints (`quoteDecimals` of a
//! row, `decimals` of the quote's own rows), one `mint decimals` per line.
//!
//! `merge TABLE OBSERVED...`: prints TABLE plus the observed mints, sorted;
//! fails on any mint seen with two values (in the table or the
//! observations).
use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Write};

use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use token_history::serve::ops;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("measure") if args.len() == 2 => measure(&args[1]),
        Some("merge") if args.len() >= 2 => merge(&args[1], &args[2..]),
        _ => bail!("usage: measure OBSERVED < hour.jsonl.zst | merge TABLE OBSERVED..."),
    }
}

fn measure(observed: &str) -> Result<()> {
    let mut d = zstd::stream::read::Decoder::new(std::io::stdin().lock())?;
    d.window_log_max(token_history::lines::ZSTD_WINDOW_LOG_MAX)?;
    let (mut rows, mut other_quote_rows, mut ops_total) = (0u64, 0u64, 0u64);
    let (mut missing, mut liquidity, mut other) = (0u64, 0u64, 0u64);
    let mut actions: BTreeMap<String, u64> = BTreeMap::new();
    let mut missing_mints: HashMap<String, u64> = HashMap::new();
    let mut seen: HashMap<String, u8> = HashMap::new();
    let (mut first_ts, mut last_ts) = (i64::MAX, i64::MIN);
    for line in BufReader::new(d).split(b'\n') {
        let line = line?;
        if line.is_empty() {
            continue;
        }
        let row: Value = serde_json::from_slice(&line)?;
        if !matches!(row["pool"].as_str(), Some("pump" | "pump-amm")) {
            continue;
        }
        rows += 1;
        if let Some(t) = row["timestamp"].as_i64() {
            first_ts = first_ts.min(t);
            last_ts = last_ts.max(t);
        }
        // Decimals the provider gives for a quote mint.
        if let (Some(m), Some(dq)) = (row["quoteMint"].as_str(), row["quoteDecimals"].as_u64()) {
            note(&mut seen, m, dq)?;
        }
        if let (Some(m), Some(dt)) = (row["mint"].as_str(), row["decimals"].as_u64()) {
            note(&mut seen, m, dt)?;
        }
        let Some(quote) = row["quoteMint"].as_str() else {
            continue;
        };
        if ops::known_quote_decimals(quote).is_some() {
            continue;
        }
        other_quote_rows += 1;
        let ops_list = row["breakdown"].as_array().map_or(&[][..], |v| v);
        ops_total += ops_list.len() as u64;
        let rejected = ops::rejected_ops(&row);
        if rejected == 0 {
            continue;
        }
        if ops::quote_decimals(&row, quote).is_none() {
            missing += rejected;
            *missing_mints.entry(quote.to_owned()).or_default() += rejected;
            continue;
        }
        let mut liq = 0;
        for op in ops_list {
            let a = op["action"].as_str().unwrap_or("?");
            if a != "buy" && a != "sell" {
                liq += 1;
                *actions.entry(a.to_owned()).or_default() += 1;
            }
        }
        let liq = liq.min(rejected);
        liquidity += liq;
        other += rejected - liq;
    }
    // Only quote mints are kept (a mint quoting no row is of no use).
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(observed)?;
    let mut n = 0;
    for (m, d) in &seen {
        if missing_mints.contains_key(m) || ops::archived_quote_decimals(m).is_some() {
            writeln!(f, "{m} {d}")?;
            n += 1;
        }
    }
    let resolvable = missing_mints
        .iter()
        .filter(|(m, _)| seen.contains_key(*m))
        .map(|(_, c)| c)
        .sum::<u64>();
    let mut top: Vec<_> = missing_mints.iter().collect();
    top.sort_by(|a, b| b.1.cmp(a.1));
    println!(
        "{}",
        serde_json::json!({
            "first_ms": first_ts, "last_ms": last_ts, "pump_rows": rows,
            "rows_quoted_outside_sol_usdc": other_quote_rows,
            "their_operations": ops_total,
            "rejected": {"quote_missing_from_table": missing, "liquidity": liquidity,
                         "other": other},
            "liquidity_actions": actions,
            "missing_quote_mints": missing_mints.len(),
            "missing_rejects_with_decimals_in_this_hour": resolvable,
            "top_missing": top.iter().take(10).map(|(m, c)| (m.as_str(), **c)).collect::<Vec<_>>(),
            "observed_lines_written": n,
        })
    );
    Ok(())
}

fn note(seen: &mut HashMap<String, u8>, mint: &str, d: u64) -> Result<()> {
    let d = u8::try_from(d)
        .ok()
        .filter(|d| *d <= 18)
        .context("decimals > 18")?;
    match seen.insert(mint.to_owned(), d) {
        Some(old) if old != d => bail!("{mint}: decimals {old} and {d}"),
        _ => Ok(()),
    }
}

fn merge(table: &str, observed: &[String]) -> Result<()> {
    let mut all: BTreeMap<String, u8> = BTreeMap::new();
    for path in std::iter::once(table).chain(observed.iter().map(String::as_str)) {
        for l in std::fs::read_to_string(path)?.lines() {
            let (m, d) = l.split_once(' ').context("bad line")?;
            let d: u8 = d.parse()?;
            ensure!(d <= 18, "{l}");
            if ops::known_quote_decimals(m).is_some() {
                continue;
            }
            if let Some(old) = all.insert(m.to_owned(), d) {
                ensure!(old == d, "{m}: decimals {old} and {d} ({path})");
            }
        }
    }
    let mut out = std::io::stdout().lock();
    for (m, d) in &all {
        writeln!(out, "{m} {d}")?;
    }
    Ok(())
}
