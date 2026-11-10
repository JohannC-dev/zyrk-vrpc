//! Cost and content of `with_market` reads on a real store: for each scope,
//! the read time without and with the market columns (best of N), the bytes
//! sent, and how the reserve flags are spread.
//!
//!   cargo run --release -p history-columns --example market_cost -- \
//!       STORE_DIR SINCE_MS UNTIL_MS RUNS [wallet:ADDR|token:MINT]...
use anyhow::Result;
use funrun_proto::columns::{
    HistoryReader, HourBatch, ReadRequest, Scope, SideFilter, market_flags as mf,
};
use history_columns::{ColumnsReader, Live, batch_bytes};
use serde_json::json;
use std::{path::Path, time::Instant};

fn read(
    r: &ColumnsReader,
    scope: &Scope,
    since: i64,
    until: i64,
    market: bool,
) -> Result<(f64, Vec<HourBatch>)> {
    let mut q = ReadRequest {
        scope: scope.clone(),
        since_ms: since,
        until_ms: until,
        side: SideFilter::Any,
        with_signatures: false,
        allow_partial: true,
        after_hour: None,
        with_market: market,
        with_events: false,
        with_order: false,
    };
    let t = Instant::now();
    let mut out = Vec::new();
    while let Some(b) = r.read_hour(&q).map_err(|e| anyhow::anyhow!("{e:?}"))? {
        q.after_hour = Some(b.hour);
        out.push(b);
    }
    Ok((t.elapsed().as_secs_f64() * 1000.0, out))
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let (since, until): (i64, i64) = (a[2].parse()?, a[3].parse()?);
    let runs: usize = a[4].parse()?;
    let reader = ColumnsReader::open(dir, Live::Off)?;
    for s in &a[5..] {
        let scope = match s.split_once(':') {
            Some(("wallet", w)) => Scope::Wallet(w.into()),
            Some(("token", m)) => Scope::Token(m.into()),
            _ => continue,
        };
        let mut best = [f64::MAX; 2];
        let mut batches = Vec::new();
        for _ in 0..runs {
            for (k, market) in [false, true].into_iter().enumerate() {
                let (ms, b) = read(&reader, &scope, since, until, market)?;
                best[k] = best[k].min(ms);
                if market {
                    batches = b;
                }
            }
        }
        let (plain, _) = read(&reader, &scope, since, until, false)?;
        let _ = plain;
        let rows: usize = batches.iter().map(|b| b.len).sum();
        let bytes: usize = batches.iter().map(batch_bytes).sum();
        let count = |bit: u16| -> usize {
            batches
                .iter()
                .filter_map(|b| b.market.as_ref())
                .flat_map(|m| m.flags.iter())
                .filter(|f| *f & bit != 0)
                .count()
        };
        let flags = json!({
            "reserves": count(mf::RESERVES), "virtual": count(mf::VIRTUAL_RESERVES),
            "multi_op_row": count(mf::MULTI_OP_ROW), "chain_break": count(mf::CHAIN_BREAK),
            "chain_unchecked": count(mf::CHAIN_UNCHECKED), "creator_initial_buy": count(mf::CREATOR_INITIAL_BUY),
        });
        println!(
            "{}",
            json!({"scope": s, "rows": rows, "ms_plain": best[0], "ms_market": best[1],
                "bytes_market": bytes, "flags": flags})
        );
    }
    Ok(())
}
