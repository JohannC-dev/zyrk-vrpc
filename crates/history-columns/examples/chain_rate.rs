//! Reserve chain checks over every mint of one hour (token reads, every
//! side, with events), one count per provider row with reserves: rows
//! checked and `CHAIN_BREAK` (token side), `QUOTE_CHAIN_BREAK` (quote side),
//! by protocol, inverted pool (audits/custom-pools) and multi-operation row;
//! and trades whose provider virtual reserve is negative.
//!
//!   cargo run --release -p history-columns --example chain_rate -- STORE HOUR...
use anyhow::Result;
use funrun_proto::columns::{
    HistoryReader, ReadRequest, Scope, SideFilter, column, market_flags as mf,
};
use history_columns::{ColumnsReader, Live};
use rusqlite::Connection;
use serde_json::json;
use std::{collections::BTreeSet, os::unix::fs::FileExt, path::Path};
use token_history::{packed2, thp2::Store};

fn mints(dir: &Path, hour: i64) -> Result<BTreeSet<String>> {
    let store = Store::open(dir)?;
    let db = Connection::open(dir.join("index.sqlite"))?;
    let blocks_file: String =
        db.query_row("SELECT blocks_file FROM hours WHERE hour=?1", [hour], |r| {
            r.get(0)
        })?;
    let file = std::fs::File::open(
        dir.join("hours")
            .join(&store.hours[&hour])
            .join(blocks_file),
    )?;
    let mut st = db.prepare("SELECT offset,length FROM blocks WHERE hour=?1 ORDER BY id")?;
    let blocks: Vec<(u64, u64)> = st
        .query_map([hour], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let mut out = BTreeSet::new();
    for (off, len) in blocks {
        let mut c = vec![0; len as usize];
        file.read_exact_at(&mut c, off)?;
        let raw = zstd::stream::decode_all(c.as_slice())?;
        for r in packed2::decode_with(&raw, &|e| store.address(e))? {
            if let Some(m) = r["mint"].as_str() {
                out.insert(m.to_owned());
            }
        }
    }
    Ok(out)
}

/// Counts of one group of provider rows: rows checked on the token side,
/// `CHAIN_BREAK`, checked on the quote side, `QUOTE_CHAIN_BREAK`.
#[derive(Default, Clone, Copy)]
struct Count {
    rows: u64,
    token_checked: u64,
    token_break: u64,
    quote_checked: u64,
    quote_break: u64,
}

impl Count {
    fn json(&self) -> serde_json::Value {
        let pct = |a: u64, b: u64| (a as f64 * 1e6 / b.max(1) as f64).round() / 1e4;
        json!({
            "rows": self.rows,
            "token_checked": self.token_checked,
            "chainBreak_pct": pct(self.token_break, self.token_checked),
            "quote_checked": self.quote_checked,
            "quoteChainBreak_pct": pct(self.quote_break, self.quote_checked),
        })
    }
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let reader = ColumnsReader::open(dir, Live::Off)?;
    for h in &a[2..] {
        let hour: i64 = h.parse()?;
        let mut groups: std::collections::BTreeMap<&str, Count> = Default::default();
        // Trades whose provider virtual reserve is negative, by side.
        let (mut neg_token, mut neg_quote, mut trades) = (0u64, 0u64, 0u64);
        for m in &mints(dir, hour)? {
            let q = ReadRequest {
                scope: Scope::Token(m.clone()),
                since_ms: hour * 3_600_000 - 600_000,
                until_ms: (hour + 1) * 3_600_000 + 600_000,
                side: SideFilter::Any,
                with_signatures: false,
                allow_partial: true,
                after_hour: Some(hour - 1),
                with_market: true,
                with_events: true,
                with_order: false,
                with_tx: false,
                columns: Some(
                    column::LINE | column::SIDE | column::PROTOCOL | column::MARKET_SIGNED,
                ),
                market_columns_listed: false,
            };
            let Some(b) = reader.read_hour(&q).map_err(|e| anyhow::anyhow!("{e:?}"))? else {
                continue;
            };
            if b.hour != hour {
                continue;
            }
            let Some(mk) = b.market.as_ref() else {
                continue;
            };
            for i in 0..b.len {
                if b.side[i] > 1 {
                    continue;
                }
                trades += 1;
                neg_token += u64::from(mk.virtual_token_reserve_signed[i] < 0);
                neg_quote += u64::from(mk.virtual_quote_reserve_signed[i] < 0);
                // One count per provider row: its first trade.
                if i > 0 && b.line[i - 1] == b.line[i] {
                    continue;
                }
                let f = mk.flags[i];
                if f & mf::RESERVES == 0 {
                    continue;
                }
                let multi = f & mf::MULTI_OP_ROW != 0;
                let group = match (b.protocol[i], f & mf::INVERTED_POOL != 0, multi) {
                    (0, _, _) => "pumpfun",
                    (_, false, false) => "amm_normal_single",
                    (_, false, true) => "amm_normal_multi",
                    (_, true, false) => "amm_inverted_single",
                    (_, true, true) => "amm_inverted_multi",
                };
                for g in [group, "all"] {
                    let c = groups.entry(g).or_default();
                    c.rows += 1;
                    if f & mf::CHAIN_UNCHECKED == 0 {
                        c.token_checked += 1;
                        c.token_break += u64::from(f & mf::CHAIN_BREAK != 0);
                    }
                    if f & mf::QUOTE_CHAIN_UNCHECKED == 0 {
                        c.quote_checked += 1;
                        c.quote_break += u64::from(f & mf::QUOTE_CHAIN_BREAK != 0);
                    }
                }
            }
        }
        println!(
            "{}",
            json!({"hour": hour, "trades": trades,
                "negative_virtual_token": neg_token, "negative_virtual_quote": neg_quote,
                "groups": groups.iter().map(|(k, c)| (k.to_string(), c.json())).collect::<serde_json::Map<_, _>>()})
        );
    }
    Ok(())
}
