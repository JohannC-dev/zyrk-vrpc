//! Sealed wallet hours read through `wallet_trades`: the order and filters come
//! from the table, then only the blocks holding the page rows are decoded, each
//! once. `query::page` drives the hours, so open hours, limits and cursors stay
//! those of the block scan.
use super::{
    ops,
    query::{HOUR, SkipKey, check_work, operation, provider_line, wallet_skip},
};
use crate::{
    thp2::{RowOutOfBlock, Store},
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
    after: Option<(i64, u64, u64)>,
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
        after: Option<(i64, u64, u64)>,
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
            after,
        }))
    }

    /// Adds to `out` the first `need` operations of one sealed hour after
    /// the page cursor, in (line, op) order; `need` counts the row past the page end,
    /// which `query::page` never returns. Adds to `skipped` the wallet's rejected
    /// operations met before that row; `query::page` keeps those up to the page end.
    /// `work` is the start time and the journal frames already decoded.
    pub(super) fn hour(
        &self,
        s: &mut Store,
        hour: i64,
        need: usize,
        (start, frames_read): (Instant, u64),
        out: &mut BTreeMap<(i64, u64, u64), Value>,
        skipped: &mut Vec<SkipKey>,
    ) -> Result<()> {
        let Some(id) = self.id else { return Ok(()) };
        let (line, op) = match self.after {
            Some(a) if a.0 == hour => (a.1 as i64, a.2 as i64),
            _ => (i64::MIN, -1),
        };
        let mut found: Vec<(u64, u64, u32, u32)> = Vec::new();
        {
            let mut st = s.db.prepare_cached(
                "SELECT line,op,ts,side,blk,pos FROM wallet_trades
                 WHERE wallet=?1 AND hour=?2 AND (line,op)>(?3,?4) ORDER BY line,op",
            )?;
            let mut q = st.query(params![id, hour, line, op])?;
            while found.len() < need
                && let Some(row) = q.next()?
            {
                let offset = row.get::<_, Option<i64>>(2)?;
                let side: i64 = row.get(3)?;
                if side == SKIPPED {
                    let (line, op) = (row.get::<_, i64>(0)?, row.get::<_, i64>(1)? as u64);
                    skipped.extend(wallet_skip(
                        self.since, self.until, self.after, hour, line, op, offset,
                    ));
                    continue;
                }
                let in_window = offset
                    .map(|o| hour * HOUR + o)
                    .is_some_and(|t| t >= self.since && t < self.until);
                if !in_window || (self.buys && side != BUY) {
                    continue;
                }
                found.push((
                    row.get::<_, i64>(0)? as u64,
                    row.get::<_, i64>(1)? as u64,
                    row.get(4)?,
                    row.get::<_, u32>(5)?,
                ));
            }
        }
        // `query::page` asks for one row past the page: it only marks `more` and
        // is never returned, so it is not decoded.
        if found.len() == need {
            let (line, op, ..) = found.pop().context("empty page request")?;
            out.insert((hour, line, op), Value::Null);
        }
        // Decode each block once, in block order, and only the page rows of it.
        found.sort_by_key(|f| (f.2, f.3));
        let mut ops = Vec::new();
        for group in found.chunk_by(|a, b| a.2 == b.2) {
            check_work(start, s.blocks_read + frames_read)?;
            let positions: Vec<u32> = group.iter().map(|f| f.3).collect();
            let rows = s.block_rows(hour, group[0].2, &positions).map_err(|e| {
                if e.is::<RowOutOfBlock>() {
                    e.context("wallet_trades row out of block")
                } else {
                    e
                }
            })?;
            for (&(line, op, ..), row) in group.iter().zip(&rows) {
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
        }
        Ok(())
    }
}
