//! Coverage of the `with_events` market columns over every mint of one hour:
//! per row kind (trade per protocol, each pool event), the share of rows with
//! each column set. Compares an archive-built hour with live-built ones.
//!
//!   cargo run --release -p history-columns --example market_coverage -- STORE HOUR...
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter, market_flags as mf};
use history_columns::{ColumnsReader, Live};
use rusqlite::Connection;
use serde_json::json;
use std::{collections::BTreeMap, collections::BTreeSet, os::unix::fs::FileExt, path::Path};
use token_history::{packed2, thp2::Store};

const COLS: [&str; 14] = [
    "rows",
    "reserves",
    "virtual_reserves",
    "virtual_token_reserve",
    "virtual_quote_reserve",
    "pool_fee",
    "route_fee",
    "holder_rewards",
    "creator_fee_recipient",
    "signer",
    "priority_fee",
    "cashback",
    "mayhem",
    "received_ms",
];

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
        let mut count: BTreeMap<String, [u64; COLS.len()]> = BTreeMap::new();
        let ms = mints(dir, hour)?;
        for m in &ms {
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
                columns: None,
                market_columns_listed: false,
            };
            let Some(b) = reader.read_hour(&q).map_err(|e| anyhow::anyhow!("{e:?}"))? else {
                continue;
            };
            if b.hour != hour {
                continue;
            }
            let mk = b.market.as_ref().expect("market columns");
            for i in 0..b.len {
                let kind = match mk.event[i] {
                    mf::EVENT_NONE => format!("trade/{}", b.protocol[i]),
                    mf::EVENT_MIGRATE => "migrate".into(),
                    mf::EVENT_CREATE_POOL => "createPool".into(),
                    mf::EVENT_ADD => "add".into(),
                    mf::EVENT_REMOVE => "remove".into(),
                    mf::EVENT_CREATE => "create".into(),
                    e => format!("event{e}"),
                };
                let f = mk.flags[i];
                let c = count.entry(kind).or_default();
                let set = [
                    true,
                    f & mf::RESERVES != 0,
                    f & mf::VIRTUAL_RESERVES != 0,
                    f & mf::VIRTUAL_TOKEN_RESERVE != 0,
                    f & mf::VIRTUAL_QUOTE_RESERVE != 0,
                    !mk.pool_fee_bps[i].is_nan(),
                    !mk.route_fee_bps[i].is_nan(),
                    !mk.holder_rewards_bps[i].is_nan(),
                    mk.creator_fee_recipient[i] >= 0,
                    mk.signer[i] >= 0,
                    mk.priority_fee_raw[i] != u64::MAX,
                    f & mf::CASHBACK != 0,
                    f & mf::MAYHEM != 0,
                    !b.received_ms[i].is_nan(),
                ];
                for (k, s) in set.into_iter().enumerate() {
                    c[k] += s as u64;
                }
            }
        }
        let out: BTreeMap<_, _> = count
            .iter()
            .map(|(k, c)| {
                let pct: BTreeMap<_, _> = COLS
                    .iter()
                    .enumerate()
                    .skip(1)
                    .map(|(i, n)| (*n, (c[i] as f64 * 10_000.0 / c[0] as f64).round() / 100.0))
                    .collect();
                (k.clone(), json!({"rows": c[0], "pct": pct}))
            })
            .collect();
        println!("{}", json!({"hour": hour, "mints": ms.len(), "kinds": out}));
    }
    Ok(())
}
