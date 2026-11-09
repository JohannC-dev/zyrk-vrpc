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
//! `wallet_trades_hours` stores, per indexed hour, the revision of its `hours`
//! row (name, rows, blocks, data_bytes, receipt) at indexing time, and
//! `wallet_trades_wallets` the wallets present in each hour, so an hour can be
//! deleted without a secondary index on `hour`. Readers use the table only when
//! every stored hour of the requested range carries its current revision;
//! otherwise (migration pending, or an hour rewritten by a binary that does not
//! maintain the table) they keep the block scan. Every writer must run a binary
//! that maintains the table for the revision check to stay meaningful.
use crate::{
    serve::{ops, query::provider_line},
    thp2::Store,
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{path::Path, time::Instant};

pub const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS wallet_trades(wallet INTEGER NOT NULL, hour INTEGER NOT NULL, line INTEGER NOT NULL, op INTEGER NOT NULL, ts INTEGER, side INTEGER NOT NULL, blk INTEGER NOT NULL, pos INTEGER NOT NULL, PRIMARY KEY(wallet,hour,line,op)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS wallet_trades_hours(hour INTEGER PRIMARY KEY, revision TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS wallet_trades_wallets(hour INTEGER NOT NULL, wallet INTEGER NOT NULL, PRIMARY KEY(hour,wallet)) WITHOUT ROWID;";
/// Revision of an `hours` row, as stored in `wallet_trades_hours.revision`.
const REVISION: &str = "h.name||':'||h.rows||':'||h.blocks||':'||h.data_bytes||':'||h.receipt";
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

/// Replaces the trades of one hour and records its current revision. Runs inside
/// the caller's transaction, after the `hours` row of the hour is written.
/// A duplicate (hour, line, op) for a wallet is an error, never an overwrite.
pub fn insert_hour<'a>(
    db: &Connection,
    hour: i64,
    trades: impl IntoIterator<Item = (u32, &'a Trade)>,
) -> Result<u64> {
    delete_hours(db, hour, hour + 1)?;
    let n = insert_rows(db, hour, trades)?;
    mark_hour(db, hour)?;
    Ok(n)
}

/// Adds rows of one hour without marking it: until `mark_hour`, readers ignore them.
fn insert_rows<'a>(
    db: &Connection,
    hour: i64,
    trades: impl IntoIterator<Item = (u32, &'a Trade)>,
) -> Result<u64> {
    let mut st = db.prepare_cached("INSERT INTO wallet_trades VALUES(?1,?2,?3,?4,?5,?6,?7,?8)")?;
    let mut present =
        db.prepare_cached("INSERT OR IGNORE INTO wallet_trades_wallets VALUES(?1,?2)")?;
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
        ])
        .with_context(|| format!("wallet_trades hour {hour} line {} op {}", t.line, t.op))?;
        present.execute(params![hour, w])?;
        n += 1;
    }
    Ok(n)
}

fn mark_hour(db: &Connection, hour: i64) -> Result<()> {
    let marked = db.execute(
        &format!(
            "INSERT INTO wallet_trades_hours SELECT h.hour,{REVISION} FROM hours h WHERE h.hour=?1"
        ),
        [hour],
    )?;
    ensure!(marked == 1, "wallet_trades: hour {hour} is not stored");
    Ok(())
}

/// Removes every indexed row of hours `[from, to)`, whatever wrote them.
pub fn delete_hours(db: &Connection, from: i64, to: i64) -> Result<()> {
    db.execute(
        "DELETE FROM wallet_trades WHERE (wallet,hour) IN (SELECT wallet,hour FROM wallet_trades_wallets WHERE hour>=?1 AND hour<?2)",
        [from, to],
    )?;
    for t in ["wallet_trades_wallets", "wallet_trades_hours"] {
        db.execute(
            &format!("DELETE FROM {t} WHERE hour>=?1 AND hour<?2"),
            [from, to],
        )?;
    }
    Ok(())
}

/// True when every stored hour in `[from, to)` is indexed at its current revision.
/// Bounded by the hours of the range (primary-key lookups), not by the store.
pub fn ready_range(db: &Connection, from: i64, to: i64) -> Result<bool> {
    let has: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='wallet_trades_wallets')",
        [],
        |r| r.get(0),
    )?;
    Ok(has
        && db.query_row(
            &format!(
                "SELECT NOT EXISTS(SELECT 1 FROM hours h LEFT JOIN wallet_trades_hours w ON w.hour=h.hour
                 WHERE h.hour>=?1 AND h.hour<?2 AND (w.revision IS NULL OR w.revision!={REVISION}))"
            ),
            [from, to],
            |r| r.get(0),
        )?)
}

/// True once every stored hour is indexed at its current revision.
pub fn ready(db: &Connection) -> Result<bool> {
    ready_range(db, i64::MIN, i64::MAX)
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
/// hour first. Hours already indexed at their current revision are skipped, so the
/// command is idempotent and can be interrupted and rerun; an hour whose revision
/// changed (rewritten by a binary that does not maintain the table) is reindexed.
/// About an hour of 10 s waits behind seals holding the write lock.
const MAX_BUSY_RETRIES: u32 = 360;
/// Rows per migration write transaction (well under a second of lock).
const BATCH_ROWS: usize = 5_000;
/// Pause between batches so the live writer and readers get the lock in between.
const BATCH_PAUSE: std::time::Duration = std::time::Duration::from_millis(200);

fn is_busy(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        matches!(cause.downcast_ref::<rusqlite::Error>(),
            Some(rusqlite::Error::SqliteFailure(code, _))
                if matches!(code.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked))
    })
}

/// Indexes one hour if its revision holds; `None` when it changed twice while being read.
fn index_one(
    dir: &Path,
    db: &Connection,
    store: &mut Store,
    hour: i64,
) -> Result<Option<(String, u64)>> {
    let mut indexed = None;
    for attempt in 0..2 {
        if attempt > 0 {
            *store = Store::open(dir)?;
        }
        let Some(before) = revision(db, hour)? else {
            break;
        };
        if !store.hours.contains_key(&hour) || revision(&store.db, hour)? != Some(before.clone()) {
            continue;
        }
        let rows = hour_trades(store, hour)?;
        // Short write transactions so the live writer is never blocked for long:
        // clear the hour, add rows in batches, then mark it. An interruption leaves
        // an unmarked hour, which readers ignore and the next run rewrites.
        let step = |f: &dyn Fn(&Connection) -> Result<()>| -> Result<bool> {
            let tx =
                rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
            if revision(&tx, hour)? != Some(before.clone()) {
                return Ok(false);
            }
            f(&tx)?;
            tx.commit()?;
            std::thread::sleep(BATCH_PAUSE);
            Ok(true)
        };
        if !step(&|t| delete_hours(t, hour, hour + 1))? {
            continue;
        }
        let mut complete = true;
        for chunk in rows.chunks(BATCH_ROWS) {
            if !step(&|t| insert_rows(t, hour, chunk.iter().map(|(w, tr)| (*w, tr))).map(|_| ()))? {
                complete = false;
                break;
            }
        }
        if !complete || !step(&|t| mark_hour(t, hour))? {
            continue;
        }
        indexed = Some((before.0, rows.len() as u64));
        break;
    }
    Ok(indexed)
}

/// Beside the live writer, an hour replaced or removed while it was being read is
/// retried once on a fresh snapshot, then left to the next run or to the writer.
pub fn migrate(dir: &Path, max_hours: Option<usize>) -> Result<Value> {
    let started = Instant::now();
    let db = Connection::open(dir.join("index.sqlite"))?;
    db.busy_timeout(std::time::Duration::from_secs(60))?;
    // Rollback-journal store: a write that spills its cache takes the exclusive lock
    // early and blocks readers. Keep a batch in memory until its commit.
    db.execute_batch("PRAGMA cache_size=-262144")?;
    db.execute_batch(SCHEMA)?;
    let todo: Vec<i64> = db
        .prepare(&format!(
            "SELECT h.hour FROM hours h LEFT JOIN wallet_trades_hours w ON w.hour=h.hour
             WHERE w.revision IS NULL OR w.revision!={REVISION} ORDER BY h.hour DESC"
        ))?
        .query_map([], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    let (mut hours, mut trades, mut raced) = (0u64, 0u64, 0u64);
    let mut store = Store::open(dir)?;
    for &hour in todo.iter().take(max_hours.unwrap_or(usize::MAX)) {
        let t0 = Instant::now();
        // A seal can hold the write lock longer than busy_timeout: wait for it, the hour stays to do.
        let mut waited = 0u32;
        let indexed = loop {
            match index_one(dir, &db, &mut store, hour) {
                Err(e) if is_busy(&e) && waited < MAX_BUSY_RETRIES => {
                    waited += 1;
                    eprintln!(
                        "{}",
                        json!({"wallet_trades_busy_retry": waited, "hour": hour})
                    );
                    std::thread::sleep(std::time::Duration::from_secs(10));
                }
                other => break other?,
            }
        };
        let Some((name, n)) = indexed else {
            raced += 1;
            continue;
        };
        hours += 1;
        trades += n;
        eprintln!(
            "{}",
            json!({"wallet_trades_indexed": name, "trades": n, "seconds": t0.elapsed().as_secs_f64()})
        );
    }
    let remaining: i64 = db.query_row(
        &format!(
            "SELECT count(*) FROM hours h LEFT JOIN wallet_trades_hours w ON w.hour=h.hour
             WHERE w.revision IS NULL OR w.revision!={REVISION}"
        ),
        [],
        |r| r.get(0),
    )?;
    Ok(
        json!({"hours_indexed": hours, "trades": trades, "hours_changed_during_read": raced,
        "hours_remaining": remaining, "ready": ready(&db)?, "seconds": started.elapsed().as_secs_f64()}),
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_held_write_lock_is_reported_busy() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("i.sqlite");
        let a = rusqlite::Connection::open(&path).unwrap();
        a.execute_batch(
            "PRAGMA journal_mode=WAL; CREATE TABLE t(x); BEGIN IMMEDIATE; INSERT INTO t VALUES(1);",
        )
        .unwrap();
        let b = rusqlite::Connection::open(&path).unwrap();
        b.busy_timeout(std::time::Duration::from_millis(1)).unwrap();
        let e = anyhow::Error::from(b.execute_batch("BEGIN IMMEDIATE").unwrap_err())
            .context("indexing");
        assert!(super::is_busy(&e));
        assert!(!super::is_busy(&anyhow::anyhow!("other")));
    }
}
