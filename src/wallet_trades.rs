//! Per-wallet trade index stored in `index.sqlite` next to `wallet_days`.
//!
//! One row per buy/sell breakdown operation of a trader: the order key
//! (hour, provider line, operation index), the timestamp offset in the hour for
//! the window filter, the side for `buys`, and the position of the provider row
//! (block, rank in block). Text fields (prices, signature, …) stay in the blocks
//! and are read only for the rows of a page.
//!
//! A buy/sell operation that normalization rejects is kept with `side = 2` so a
//! wallet page can still report `normalizationSkipped`.
//!
//! `wallet_trades_hours` lists the indexed hours. Readers use the table only when
//! every stored hour is listed; before the migration they keep the block scan.
use crate::{
    serve::{ops, query::provider_line},
    thp2::Store,
};
use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{path::Path, time::Instant};

pub const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS wallet_trades(wallet INTEGER NOT NULL, hour INTEGER NOT NULL, line INTEGER NOT NULL, op INTEGER NOT NULL, ts INTEGER, side INTEGER NOT NULL, blk INTEGER NOT NULL, pos INTEGER NOT NULL, PRIMARY KEY(wallet,hour,line,op)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS wallet_trades_hours(hour INTEGER PRIMARY KEY);";
pub const BUY: i64 = 0;
pub const SELL: i64 = 1;
pub const SKIPPED: i64 = 2;
const HOUR_MS: i64 = 3_600_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Trade {
    /// Provider line; negative only for a skipped row without one.
    pub line: i64,
    pub op: u32,
    /// `timestamp - hour start` in ms, `None` when the row has no timestamp.
    pub ts_offset: Option<i64>,
    pub side: i64,
    pub blk: u32,
    pub pos: u32,
}

/// Trades of one provider row, keyed by trader address.
pub fn row_trades(row: &Value, hour: i64, blk: u32, pos: u32, out: &mut Vec<(String, Trade)>) {
    let Some(breakdown) = row.get("breakdown").and_then(Value::as_array) else {
        return;
    };
    let ts = row.get("timestamp").and_then(Value::as_i64);
    let line = provider_line(row);
    let mut parsed = Vec::new();
    if ts.is_some() && line.is_some() {
        ops::row_ops(row, &mut parsed);
    }
    for (i, op) in breakdown.iter().enumerate() {
        let Some(trader) = op.get("trader").and_then(Value::as_str) else {
            continue;
        };
        if !matches!(
            op.get("action").and_then(Value::as_str),
            Some("buy" | "sell")
        ) {
            continue;
        }
        let side = parsed
            .iter()
            .find(|o| o.op_index as usize == i)
            .map_or(SKIPPED, |o| o.side as i64);
        out.push((
            trader.to_owned(),
            Trade {
                line: line.map_or(-1 - ((blk as i64) << 24 | pos as i64), |l| l as i64),
                op: i as u32,
                ts_offset: ts.map(|t| t - hour * HOUR_MS),
                side,
                blk,
                pos,
            },
        ));
    }
}

/// Writes the trades of one hour and marks it indexed (inside the caller's transaction).
pub fn insert_hour<'a>(
    db: &Connection,
    hour: i64,
    trades: impl IntoIterator<Item = (u32, &'a Trade)>,
) -> Result<u64> {
    let mut st =
        db.prepare_cached("INSERT OR REPLACE INTO wallet_trades VALUES(?1,?2,?3,?4,?5,?6,?7,?8)")?;
    let mut n = 0;
    for (w, t) in trades {
        st.execute(params![
            w,
            hour,
            t.line,
            t.op,
            t.ts_offset,
            t.side,
            t.blk,
            t.pos
        ])?;
        n += 1;
    }
    db.execute(
        "INSERT OR REPLACE INTO wallet_trades_hours VALUES(?1)",
        [hour],
    )?;
    Ok(n)
}

/// Removes hours `[from, to)` for the wallets posted in `wallet_days` on those
/// days. Must run before the `wallet_days` rows are deleted.
pub fn delete_hours(db: &Connection, from: i64, to: i64) -> Result<()> {
    db.execute(
        "DELETE FROM wallet_trades WHERE wallet IN (SELECT DISTINCT wallet FROM wallet_days WHERE day>=?1 AND day<=?2) AND hour>=?3 AND hour<?4",
        params![from.div_euclid(24), (to - 1).div_euclid(24), from, to],
    )?;
    db.execute(
        "DELETE FROM wallet_trades_hours WHERE hour>=?1 AND hour<?2",
        [from, to],
    )?;
    Ok(())
}

/// True once every stored hour is indexed.
pub fn ready(db: &Connection) -> Result<bool> {
    let has: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='wallet_trades_hours')",
        [],
        |r| r.get(0),
    )?;
    Ok(has
        && db.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM hours WHERE hour NOT IN (SELECT hour FROM wallet_trades_hours))",
            [],
            |r| r.get(0),
        )?)
}

/// Trades of a stored hour, read from its blocks, with dictionary wallet ids.
pub fn hour_trades(s: &mut Store, hour: i64) -> Result<Vec<(u32, Trade)>> {
    let nblocks: u32 =
        s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
            r.get(0)
        })?;
    let mut found = Vec::new();
    let mut out = Vec::new();
    for blk in 0..nblocks {
        let rows = s.block(hour, blk)?.1.to_vec();
        for (pos, row) in rows.iter().enumerate() {
            row_trades(row, hour, blk, pos as u32, &mut found);
        }
        for (w, t) in found.drain(..) {
            let id = s
                .id(&w)?
                .with_context(|| format!("trader {w} missing from keys"))?;
            out.push((id, t));
        }
    }
    Ok(out)
}

type Revision = (String, i64, i64, i64, String);
fn revision(db: &Connection, hour: i64) -> Result<Option<Revision>> {
    Ok(db
        .query_row(
            "SELECT name,rows,blocks,data_bytes,receipt FROM hours WHERE hour=?1",
            [hour],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()?)
}

/// Builds the table on an existing store, one transaction per hour, most recent
/// hour first. Indexed hours are skipped, so the command is idempotent and can be
/// interrupted and rerun. Safe beside the live writer: an hour replaced or
/// removed while it was being read is left to the writer, which indexes it.
pub fn migrate(dir: &Path, max_hours: Option<usize>) -> Result<Value> {
    let started = Instant::now();
    let db = Connection::open(dir.join("index.sqlite"))?;
    db.busy_timeout(std::time::Duration::from_secs(60))?;
    db.execute_batch(SCHEMA)?;
    let todo: Vec<i64> = db
        .prepare("SELECT hour FROM hours WHERE hour NOT IN (SELECT hour FROM wallet_trades_hours) ORDER BY hour DESC")?
        .query_map([], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    let (mut hours, mut trades, mut raced) = (0u64, 0u64, 0u64);
    for &hour in todo.iter().take(max_hours.unwrap_or(usize::MAX)) {
        let Some(before) = revision(&db, hour)? else {
            continue;
        };
        let t0 = Instant::now();
        let rows = {
            let mut s = Store::open(dir)?;
            if !s.hours.contains_key(&hour) {
                continue;
            }
            hour_trades(&mut s, hour)?
        };
        let tx =
            rusqlite::Transaction::new_unchecked(&db, rusqlite::TransactionBehavior::Immediate)?;
        let done: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM wallet_trades_hours WHERE hour=?1)",
            [hour],
            |r| r.get(0),
        )?;
        if done || revision(&tx, hour)? != Some(before.clone()) {
            raced += 1;
            continue;
        }
        trades += insert_hour(&tx, hour, rows.iter().map(|(w, t)| (*w, t)))?;
        tx.commit()?;
        hours += 1;
        eprintln!(
            "{}",
            json!({"wallet_trades_indexed": before.0, "trades": rows.len(), "seconds": t0.elapsed().as_secs_f64()})
        );
    }
    let remaining: i64 = db.query_row(
        "SELECT count(*) FROM hours WHERE hour NOT IN (SELECT hour FROM wallet_trades_hours)",
        [],
        |r| r.get(0),
    )?;
    Ok(
        json!({"hours_indexed": hours, "trades": trades, "hours_changed_during_read": raced,
        "hours_remaining": remaining, "ready": ready(&db)?, "seconds": started.elapsed().as_secs_f64()}),
    )
}
