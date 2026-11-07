//! Sealed wallet hours read through `wallet_trades`: the order and filters come
//! from the table, then only the blocks holding the page rows are decoded, each
//! once. `query::page` drives the hours, so open hours, limits and cursors stay
//! those of the block scan.
use super::{
    ops,
    query::{HOUR, check_work, operation, provider_line},
};
use crate::{
    thp2::Store,
    wallet_trades::{self, BUY, SKIPPED},
};
use anyhow::{Context, Result, bail};
use rusqlite::params;
use serde_json::Value;
use std::{collections::BTreeMap, time::Instant};

pub(super) struct Index<'a> {
    key: &'a str,
    id: Option<u32>,
    buys: bool,
    since: i64,
    until: i64,
}

impl<'a> Index<'a> {
    /// `None` while the table does not cover every stored hour around the window
    /// at its current revision (migration pending, repair not yet indexed).
    pub(super) fn new(
        s: &mut Store,
        key: &'a str,
        buys: bool,
        since: i64,
        until: i64,
    ) -> Result<Option<Self>> {
        // Same hour range as the day postings of the block scan.
        let lo = (since / HOUR / 24 - 1) * 24;
        let hi = (until / HOUR / 24 + 2) * 24;
        if !wallet_trades::ready_range(&s.db, lo, hi)? {
            return Ok(None);
        }
        Ok(Some(Self {
            key,
            id: s.id(key)?,
            buys,
            since,
            until,
        }))
    }

    /// Adds to `out` the first `need` operations of one sealed hour after
    /// `after`, in (line, op) order; `need` counts the row past the page end,
    /// which `query::page` never returns. Returns the wallet's rejected operations
    /// met before the page end.
    pub(super) fn hour(
        &self,
        s: &mut Store,
        hour: i64,
        after: Option<(i64, u64, u64)>,
        need: usize,
        start: Instant,
        out: &mut BTreeMap<(i64, u64, u64), Value>,
    ) -> Result<u64> {
        let Some(id) = self.id else { return Ok(0) };
        let (line, op) = match after {
            Some(a) if a.0 == hour => (a.1 as i64, a.2 as i64),
            _ => (i64::MIN, -1),
        };
        let mut found: Vec<(u64, u64, u32, usize)> = Vec::new();
        let mut skipped = 0u64;
        {
            let mut st = s.db.prepare_cached(
                "SELECT line,op,ts,side,blk,pos FROM wallet_trades
                 WHERE wallet=?1 AND hour=?2 AND (line,op)>(?3,?4) ORDER BY line,op",
            )?;
            let mut q = st.query(params![id, hour, line, op])?;
            let in_window = |t: i64| t >= self.since && t < self.until;
            while let Some(row) = q.next()? {
                let ts = row.get::<_, Option<i64>>(2)?.map(|o| hour * HOUR + o);
                let side: i64 = row.get(3)?;
                if side == SKIPPED {
                    skipped += u64::from(ts.is_none_or(in_window));
                    continue;
                }
                if !ts.is_some_and(in_window) || (self.buys && side != BUY) {
                    continue;
                }
                if found.len() == need {
                    break;
                }
                found.push((
                    row.get::<_, i64>(0)? as u64,
                    row.get::<_, i64>(1)? as u64,
                    row.get(4)?,
                    row.get::<_, u32>(5)? as usize,
                ));
            }
        }
        // `query::page` asks for one row past the page: it only marks `more` and
        // is never returned, so it is not decoded.
        if found.len() == need {
            let (line, op, ..) = found.pop().context("empty page request")?;
            out.insert((hour, line, op), Value::Null);
        }
        // Decode each block once, in block order.
        found.sort_by_key(|f| f.2);
        let mut ops = Vec::new();
        for (line, op, blk, pos) in found {
            check_work(start, s.blocks_read)?;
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
                .find(|o| o.op_index as u64 == op && o.trader.as_deref() == Some(self.key))
                .context("wallet_trades out of sync with blocks")?;
            let source = if row.get("_liveLine").is_some() {
                "live"
            } else {
                "catchup"
            };
            out.insert((hour, line, op), operation(o, hour, line, source));
        }
        Ok(skipped)
    }
}
