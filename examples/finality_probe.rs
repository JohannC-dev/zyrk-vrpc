//! Rapproche des lignes PumpAPI (NDJSON) d'un bloc finalisé getBlock (JSON brut)
//! via la vérification de finalité de token-api, sans réseau.
//! usage: cargo run --example finality_probe -- BLOCK.json ROWS.ndjson
use anyhow::{Context, Result};
use serde_json::Value;
use token_history::model::FinalizedBlock;
use token_history::serve::{
    db::Writer,
    finality::{FinalizedSource, verify_pass},
    ops::Origin,
};

struct One(FinalizedBlock);
impl FinalizedSource for One {
    fn finalized_slot(&mut self) -> Result<u64> {
        Ok(self.0.slot)
    }
    fn finalized_block(&mut self, slot: u64) -> Result<Option<FinalizedBlock>> {
        Ok((slot == self.0.slot).then(|| self.0.clone()))
    }
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let v: Value = serde_json::from_str(&std::fs::read_to_string(&a[1])?)?;
    let r = v.get("result").unwrap_or(&v);
    let slot = r["parentSlot"].as_u64().context("parentSlot")? + 1;
    let slot = std::env::var("SLOT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(slot);
    let b = token_history::decode::block(slot, r)?;
    let rows: Vec<Value> = std::fs::read_to_string(&a[2])?
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let sigs: std::collections::HashSet<&str> = rows
        .iter()
        .filter_map(|r| r["signature"].as_str())
        .collect();
    for t in b
        .trades
        .iter()
        .filter(|t| sigs.contains(t.signature.as_str()))
    {
        println!(
            "canonical: tx={} ev={} mint={} buy={} base_raw={} quote_raw={} quote={}",
            t.tx_index,
            t.event_index,
            t.instrument.mint,
            t.buy,
            t.base_raw,
            t.quote_raw,
            t.instrument.quote
        );
    }
    println!("block trades decoded: {}", b.trades.len());
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    w.ingest_rows(rows.iter(), Origin::Catchup, None)?;
    let st = verify_pass(&mut w, &mut One(b), 10)?;
    println!("{st:?}");
    let mut q = w.db.prepare("SELECT slot,event_index,signature,mint,buy,base_raw,quote_raw FROM canonical_trades WHERE signature IN (SELECT signature FROM operations)")?;
    let r: Vec<String> = q
        .query_map([], |r| {
            Ok(format!(
                "{:?}",
                (
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, bool>(4)?,
                    r.get::<_, i64>(5)?,
                    r.get::<_, i64>(6)?
                )
            ))
        })?
        .collect::<Result<_, _>>()?;
    println!("{r:?}");
    let mut q =
        w.db.prepare("SELECT slot,mint,side,token_raw,quote_raw FROM operations")?;
    let r: Vec<String> = q
        .query_map([], |r| {
            Ok(format!(
                "{:?}",
                (
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?
                )
            ))
        })?
        .collect::<Result<_, _>>()?;
    println!("{r:?}");
    Ok(())
}
