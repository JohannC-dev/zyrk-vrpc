//! Reserve chain rate of PumpSwap trades over every mint of one hour (token
//! reads, every side): rows checked, `CHAIN_BREAK`, split by
//! `INVERTED_POOL` (audits/custom-pools).
//!
//!   cargo run --release -p history-columns --example chain_rate -- STORE HOUR...
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter, market_flags as mf};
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

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let reader = ColumnsReader::open(dir, Live::Off)?;
    for h in &a[2..] {
        let hour: i64 = h.parse()?;
        // [inverted, other] x [checked, break]; pumpfun separately.
        let mut amm = [[0u64; 2]; 2];
        let mut pump = [0u64; 2];
        let mut by_fee: std::collections::BTreeMap<String, [u64; 2]> = Default::default();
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
                with_events: false,
                with_order: false,
                with_tx: false,
                columns: None,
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
                let f = mk.flags[i];
                if f & mf::CHAIN_UNCHECKED != 0 || f & mf::RESERVES == 0 {
                    continue;
                }
                let broke = u64::from(f & mf::CHAIN_BREAK != 0);
                if f & mf::INVERTED_POOL != 0 {
                    let k = format!(
                        "fee{}_side{}_multi{}",
                        mk.pool_fee_bps[i],
                        b.side[i],
                        f & mf::MULTI_OP_ROW != 0
                    );
                    let c = by_fee.entry(k).or_default();
                    c[0] += 1;
                    c[1] += broke;
                }
                let c = if b.protocol[i] == 0 {
                    &mut pump
                } else {
                    &mut amm[usize::from(f & mf::INVERTED_POOL == 0)]
                };
                c[0] += 1;
                c[1] += broke;
            }
        }
        let rate = |c: [u64; 2]| 1.0 - c[1] as f64 / c[0].max(1) as f64;
        let all = [amm[0][0] + amm[1][0], amm[0][1] + amm[1][1]];
        println!(
            "{}",
            json!({"hour": hour, "pumpfun": {"checked": pump[0], "chain": rate(pump)},
                "amm_inverted": {"checked": amm[0][0], "chain": rate(amm[0])},
                "amm_other": {"checked": amm[1][0], "chain": rate(amm[1])},
                "amm_all": {"checked": all[0], "chain": rate(all)},
                "inverted_by_fee_side": by_fee.iter().filter(|(_, c)| c[0] > 500).map(|(k, c)| (k.clone(), json!([c[0], rate(*c)]))).collect::<serde_json::Map<_, _>>()})
        );
    }
    Ok(())
}
