//! Wallet pages read through `wallet_trades`: the order and filters come from the
//! table, then only the blocks holding the page rows are decoded, each once.
use super::{
    ops,
    query::{
        HOUR, Params, check_work, cursor, generation, operation, provider_line, require_coverage,
    },
};
use crate::{
    thp2::Store,
    wallet_trades::{self, BUY, SKIPPED},
};
use anyhow::{Context, Result, bail};
use rusqlite::params;
use serde_json::{Value, json};
use std::time::Instant;

pub(super) struct Request<'a> {
    pub key: &'a str,
    pub buys: bool,
    pub since: i64,
    pub until: i64,
    pub lim: usize,
    pub scope: &'a str,
    pub after: Option<(i64, u64, u64)>,
    pub start: Instant,
}

/// `None` while the table does not cover every stored hour (migration pending).
pub(super) fn page(
    s: &mut Store,
    r: Request<'_>,
    mut cov: Value,
    p: &Params,
) -> Result<Option<Value>> {
    // Same hour range as the day postings of the block scan.
    let lo = (r.since / HOUR / 24 - 1) * 24;
    let hi = (r.until / HOUR / 24 + 2) * 24;
    if !wallet_trades::ready_range(&s.db, lo, hi)? {
        return Ok(None);
    }
    let mut found: Vec<(i64, u64, u64, u32, usize)> = Vec::new();
    let mut skipped = 0u64;
    let mut more = false;
    if let Some(id) = s.id(r.key)? {
        let (h, line, op) = match r.after {
            Some(a) if a.0 >= lo => (a.0, a.1 as i64, a.2 as i64),
            _ => (lo, i64::MIN, -1),
        };
        let mut st = s.db.prepare_cached(
            "SELECT hour,line,op,ts,side,blk,pos FROM wallet_trades
             WHERE wallet=?1 AND (hour,line,op)>(?2,?3,?4) AND hour<?5 ORDER BY hour,line,op",
        )?;
        let mut q = st.query(params![id, h, line, op, hi])?;
        while let Some(row) = q.next()? {
            let hour: i64 = row.get(0)?;
            let ts = row.get::<_, Option<i64>>(3)?.map(|o| hour * HOUR + o);
            let side: i64 = row.get(4)?;
            let in_window = |t: i64| t >= r.since && t < r.until;
            if side == SKIPPED {
                skipped += u64::from(ts.is_none_or(in_window));
                continue;
            }
            if !ts.is_some_and(in_window) || (r.buys && side != BUY) {
                continue;
            }
            if found.len() == r.lim {
                more = true;
                break;
            }
            found.push((
                hour,
                row.get::<_, i64>(1)? as u64,
                row.get::<_, i64>(2)? as u64,
                row.get(5)?,
                row.get::<_, u32>(6)? as usize,
            ));
        }
    }
    // Decode each block once, in (hour, block) order.
    let mut order: Vec<usize> = (0..found.len()).collect();
    order.sort_by_key(|&i| (found[i].0, found[i].3));
    let mut items = vec![Value::Null; found.len()];
    let mut ops = Vec::new();
    for i in order {
        let (hour, line, op, blk, pos) = found[i];
        check_work(r.start, s.blocks_read)?;
        let row = s
            .block(hour, blk)?
            .1
            .get(pos)
            .context("wallet_trades row out of block")?;
        if provider_line(row) != Some(line) {
            bail!("wallet_trades out of sync with blocks");
        }
        ops.clear();
        ops::row_ops(row, &mut ops);
        let o = ops
            .iter()
            .find(|o| o.op_index as u64 == op && o.trader.as_deref() == Some(r.key))
            .context("wallet_trades out of sync with blocks")?;
        let source = if row.get("_liveLine").is_some() {
            "live"
        } else {
            "catchup"
        };
        items[i] = operation(o, hour, line, source);
    }
    if skipped > 0 {
        cov["complete"] = false.into();
        cov["normalizationSkipped"] = skipped.into();
    }
    let partial = require_coverage(&cov, p)?;
    let next = match found.last() {
        Some(&(h, line, op, _, _)) if more => Some(cursor(
            &json!({"v":2,"scope":r.scope,"h":h,"line":line,"op":op,"generation":generation(s,h)?}),
        )),
        _ => None,
    };
    Ok(Some(
        json!({"items":items,"nextCursor":next,"coverage":cov,"partial":partial,"retentionHorizonMs":super::query::bounds(s).0,"window":{"sinceMs":r.since,"untilMs":r.until}}),
    ))
}
