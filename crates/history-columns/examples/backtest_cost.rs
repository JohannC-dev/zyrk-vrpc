//! End-to-end cost of a copy-trade backtest of one wallet, as a funrun guest
//! runs it: read the wallet's trades over the window (`read_hour` loop), read
//! the history of every token it traded (same loop) and their curves
//! (`token_totals`), then run a simple strategy. Prints the time of each part
//! (first run, and the best of N).
//!
//! Strategy: for each token, enter at the first market trade after the
//! wallet's first buy; exit at the wallet's first later sell, at -30 % or
//! +100 % on the market price, or at the end of the window.
//!
//!   cargo run --release -p history-columns --example backtest_cost -- \
//!       STORE_DIR SINCE_MS UNTIL_MS RUNS WALLET...
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, HourBatch, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live};
use serde_json::json;
use std::{collections::BTreeMap, path::Path, time::Instant};
use token_history::{serve::query, thp2::Store};

fn read(reader: &ColumnsReader, scope: Scope, since: i64, until: i64) -> Result<Vec<HourBatch>> {
    let mut r = ReadRequest {
        scope,
        since_ms: since,
        until_ms: until,
        side: SideFilter::Any,
        with_signatures: false,
        allow_partial: true,
        after_hour: None,
        with_market: false,
        with_events: false,
        with_order: false,
        with_tx: false,
        columns: None,
        market_columns_listed: false,
    };
    let mut out = Vec::new();
    while let Some(b) = reader.read_hour(&r).map_err(|e| anyhow::anyhow!("{e:?}"))? {
        r.after_hour = Some(b.hour);
        out.push(b);
    }
    Ok(out)
}

/// (time, price, side) per row of the batches, for one mint or all.
fn trades(batches: &[HourBatch], mint: Option<&str>) -> BTreeMap<String, Vec<(f64, f64, u8)>> {
    let mut out: BTreeMap<String, Vec<(f64, f64, u8)>> = BTreeMap::new();
    for b in batches {
        for i in 0..b.len {
            let m = &b.addresses[b.mint[i] as usize];
            if mint.is_some_and(|x| x != m) || b.token_amount[i] <= 0.0 {
                continue;
            }
            let price = b.quote_amount[i] / b.token_amount[i];
            out.entry(m.clone())
                .or_default()
                .push((b.time_ms[i], price, b.side[i]));
        }
    }
    for v in out.values_mut() {
        v.sort_by(|a, b| a.0.total_cmp(&b.0));
    }
    out
}

struct Run {
    wallet_ms: f64,
    token_ms: f64,
    compute_ms: f64,
    wallet_rows: usize,
    tokens: usize,
    token_rows: usize,
    trades: usize,
    pnl: f64,
}

fn backtest(dir: &Path, wallet: &str, since: i64, until: i64) -> Result<Run> {
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let t = Instant::now();
    let wb = read(&reader, Scope::Wallet(wallet.into()), since, until)?;
    let wallet_ms = t.elapsed().as_secs_f64() * 1000.0;

    let t = Instant::now();
    let mine = trades(&wb, None);
    let wallet_rows = wb.iter().map(|b| b.len).sum();
    let mut markets = Vec::new();
    let mut store = Store::snapshot(dir)?;
    let p = Default::default();
    for mint in mine.keys() {
        let tb = read(&reader, Scope::Token(mint.clone()), since, until)?;
        let curves = query::token_totals(&mut store, mint, &p)?;
        markets.push((tb, curves));
    }
    let token_ms = t.elapsed().as_secs_f64() * 1000.0;

    let t = Instant::now();
    let (mut token_rows, mut n, mut pnl) = (0, 0, 0.0);
    for ((mint, own), (tb, _curves)) in mine.iter().zip(&markets) {
        token_rows += tb.iter().map(|b| b.len).sum::<usize>();
        let market = trades(tb, Some(mint)).remove(mint).unwrap_or_default();
        let Some(buy) = own.iter().find(|x| x.2 == 0) else {
            continue;
        };
        let sell = own.iter().find(|x| x.2 == 1 && x.0 > buy.0).map(|x| x.0);
        let mut it = market.iter().filter(|x| x.0 > buy.0);
        let Some(entry) = it.next() else { continue };
        let mut exit = entry.1;
        for x in it {
            exit = x.1;
            let r = x.1 / entry.1 - 1.0;
            if sell.is_some_and(|s| x.0 >= s) || !(-0.3..1.0).contains(&r) {
                break;
            }
        }
        n += 1;
        pnl += exit / entry.1 - 1.0;
    }
    let compute_ms = t.elapsed().as_secs_f64() * 1000.0;
    Ok(Run {
        wallet_ms,
        token_ms,
        compute_ms,
        wallet_rows,
        tokens: mine.len(),
        token_rows,
        trades: n,
        pnl,
    })
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let (since, until): (i64, i64) = (a[2].parse()?, a[3].parse()?);
    let runs: usize = a[4].parse()?;
    for wallet in &a[5..] {
        let first = backtest(dir, wallet, since, until)?;
        let mut best = backtest(dir, wallet, since, until)?;
        for _ in 1..runs {
            let r = backtest(dir, wallet, since, until)?;
            if r.wallet_ms + r.token_ms + r.compute_ms
                < best.wallet_ms + best.token_ms + best.compute_ms
            {
                best = r;
            }
        }
        let ms = |r: &Run| {
            json!({"total": r.wallet_ms + r.token_ms + r.compute_ms, "wallet": r.wallet_ms,
                "tokens": r.token_ms, "compute": r.compute_ms})
        };
        println!(
            "{}",
            json!({"wallet": wallet, "wallet_rows": best.wallet_rows, "tokens": best.tokens,
                "token_rows": best.token_rows, "trades": best.trades, "pnl": best.pnl,
                "first_ms": ms(&first), "best_ms": ms(&best)})
        );
    }
    Ok(())
}
