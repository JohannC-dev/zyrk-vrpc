//! Banc synthétique de la base de service (pas une preuve de production).
//! usage: cargo run --release --example serve_bench -- OPS MINTS HOT_OPS
//! Génère OPS opérations sur 7 jours, dont HOT_OPS sur un même mint et un même
//! wallet, vérifie tout via une source finalisée factice, puis mesure les requêtes.
use anyhow::Result;
use serde_json::{Value, json};
use std::{collections::HashMap, time::Instant};
use token_history::model::{FinalizedBlock, Instrument, Trade};
use token_history::serve::{
    db::{Writer, open_read},
    finality::{FinalizedSource, verify_pass},
    http::parse_query,
    ops::{Origin, SOL_MINT},
    query,
};

struct Src(HashMap<u64, Vec<Trade>>);
impl FinalizedSource for Src {
    fn finalized_slot(&mut self) -> Result<u64> {
        Ok(u64::MAX >> 30)
    }
    fn finalized_block(&mut self, s: u64) -> Result<Option<FinalizedBlock>> {
        Ok(Some(FinalizedBlock {
            slot: s,
            parent_slot: s - 1,
            hash: "11111111111111111111111111111111".into(),
            parent_hash: "11111111111111111111111111111111".into(),
            time: 0,
            trades: self.0.remove(&s).unwrap_or_default(),
        }))
    }
}

fn mint(i: usize) -> String {
    format!("Mint{:040}", i)
}

fn main() -> Result<()> {
    let a: Vec<usize> = std::env::args()
        .skip(1)
        .map(|s| s.parse().unwrap())
        .collect();
    let (n, mints, hot) = (a[0], a[1], a[2]);
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    let t0 = 1_790_000_000_000i64;
    let span = 7 * 86_400_000i64;
    let mut trades: HashMap<u64, Vec<Trade>> = HashMap::new();
    let mut rows = Vec::with_capacity(10_000);
    let start = Instant::now();
    for i in 0..n {
        let slot = 400_000_000 + (i / 40) as u64;
        let (m, trader) = if i % (n / hot.max(1)).max(1) == 0 {
            (mint(0), "HotWallet".to_owned())
        } else {
            (mint(1 + i % mints), format!("W{}", i % 50_000))
        };
        let buy = i % 3 != 0;
        let q = 1_000_000 + (i as u64 * 7919) % 5_000_000_000;
        let t = 1_000 + (i as u64 * 104_729) % 9_000_000_000;
        let sig = format!("sig{i}");
        let ts = t0 + (i as i64 * span) / n as i64;
        let row: Value = json!({"pool":"pump-amm","mint":m,"signature":sig,"timestamp":ts,"block":slot,"quoteMint":SOL_MINT,
            "decimals":6,"action": if buy {"buy"} else {"sell"},
            "breakdown":[{"action": if buy {"buy"} else {"sell"}, "trader": trader,
                "quoteAmount": serde_json::from_str::<Value>(&token_history::history::dec_text(q as i128, 9))?,
                "tokenAmount": serde_json::from_str::<Value>(&token_history::history::dec_text(t as i128, 6))?}]});
        rows.push(row);
        let v = trades.entry(slot).or_default();
        let txi = v.len() as u32;
        v.push(Trade {
            tx_index: txi,
            event_index: 0,
            signature: sig,
            buy,
            base_raw: t,
            quote_raw: q,
            instrument: Instrument {
                program: "pump-amm".into(),
                pool: "p".into(),
                mint: m,
                quote: SOL_MINT.into(),
                base_decimals: 6,
                quote_decimals: 9,
            },
        });
        if rows.len() == 10_000 {
            w.ingest_rows(rows.iter(), Origin::Catchup, None)?;
            rows.clear();
        }
    }
    w.ingest_rows(rows.iter(), Origin::Catchup, None)?;
    let ingest = start.elapsed().as_secs_f64();
    let start = Instant::now();
    let mut src = Src(trades);
    loop {
        let st = verify_pass(&mut w, &mut src, 5_000)?;
        if st.slots == 0 {
            break;
        }
    }
    let verify = start.elapsed().as_secs_f64();
    let db = open_read(&w.path)?;
    let time = |f: &dyn Fn() -> Result<Value>| -> Result<(f64, usize)> {
        let s = Instant::now();
        let v = f()?;
        Ok((
            s.elapsed().as_secs_f64(),
            v["items"].as_array().map_or(0, |x| x.len()),
        ))
    };
    let win = format!("since_ms={}&until_ms={}&limit=1000", t0, t0 + span);
    let hot_first = time(&|| query::token_operations(&db, &mint(0), &parse_query(&win)))?;
    // dernière page : curseur au milieu de l'historique
    let mid = query::token_operations(&db, &mint(0), &parse_query(&format!("{win}")))?;
    let c = mid["nextCursor"].as_str().unwrap_or("").to_owned();
    let hot_next = time(&|| {
        query::token_operations(&db, &mint(0), &parse_query(&format!("{win}&cursor={c}")))
    })?;
    let wallet = time(&|| query::wallet_buys(&db, "HotWallet", &parse_query(&win)))?;
    let m0 = t0 / 60_000 * 60;
    let vol7 = time(&|| {
        query::volume_search(
            &db,
            &parse_query(&format!("since={}&until={}&limit=100", m0, m0 + 7 * 86_400)),
        )
    })?;
    let vol1h = time(&|| {
        query::volume_search(
            &db,
            &parse_query(&format!("since={}&until={}&limit=100", m0, m0 + 3_600)),
        )
    })?;
    let size = std::fs::metadata(&w.path)?.len();
    println!(
        "{}",
        json!({"ops": n, "mints": mints, "hot_ops": hot, "ingest_s": ingest, "verify_publish_s": verify,
        "db_bytes": size,
        "token_hot_first_page_1000": hot_first, "token_hot_next_page_1000": hot_next,
        "wallet_hot_buys_page_1000": wallet, "volume_search_7d_top100": vol7, "volume_search_1h_top100": vol1h})
    );
    Ok(())
}
