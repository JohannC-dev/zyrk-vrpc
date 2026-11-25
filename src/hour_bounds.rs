//! What a stored hour file holds for replays, recorded with its `hours` row:
//! the smallest and largest row timestamp (`ts_min`, `ts_max`) and the
//! operations a replay of every token rejects in it (`norm_skips`, the
//! `normalizationSkipped` of that preparation).
//!
//! A replay window lists its hours and one neighbour on each side, because a
//! row can sit in the file of a neighbouring hour. With these columns
//! token-api leaves out a neighbour whose rows all lie outside the window
//! (`src/serve/replay.rs`, `plan_hours`); NULL means unknown: the neighbour is
//! read as before.
//!
//! Exactness. A replay keeps an item when its `time.ms` is in
//! `[since, until)`, and `time.ms` is always the row's `timestamp` (integer)
//! for operations and pool events alike (`query::operation`,
//! `query::pool_event`); a row without an integer timestamp gives no item.
//! [`Acc`] sees the rows as stored (what readers decode, checked by the
//! seal), takes that same field, and leaves the bounds NULL if any row lacks
//! it. `norm_skips` is counted by the same rule as the replay's scan
//! (`Scan::row`: a row without timestamp or provider line counts 1, else its
//! operations rejected by `ops::row_ops`, counted by `ops::rejected_ops`).
//!
//! Who writes them. Every writer that inserts an `hours` row (a seal, a
//! re-seal after `remove-hours`, a repair, an archive import) writes them in
//! the same statement ([`crate::thp2::HOURS_INSERT`]). Rewrites that keep the
//! rows (recompression, block cuts, dropped signatures, the index copy of
//! `drop-wallet-tables`) leave them: the rows, hence the bounds, are the
//! same. A writer of an older version inserts without these columns: they are
//! NULL for the hours it seals or re-seals (the columns have no default), and
//! [`fill_hour`] fills them later by reading the hour, checking it did not
//! change meanwhile. The index version does not change: the columns are
//! additive and nullable ([`ensure_columns`]), readers that do not know them
//! never select them, and readers that do accept an index without them.
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use crate::serve::{ops, query};
use crate::thp2::{BlockLoc, Store, hour_row};

/// The columns, after the others of `hours`.
pub const COLUMNS: [&str; 3] = ["ts_min", "ts_max", "norm_skips"];

/// Adds the columns to an index without them (one short transaction,
/// idempotent). Called by `migrate_index`.
pub fn ensure_columns(db: &Connection) -> Result<()> {
    if has_columns(db)? {
        return Ok(());
    }
    let tx = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    for c in COLUMNS {
        let has: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('hours') WHERE name=?1)",
            [c],
            |r| r.get(0),
        )?;
        if !has {
            tx.execute_batch(&format!("ALTER TABLE hours ADD COLUMN {c} INTEGER"))?;
        }
    }
    tx.commit()?;
    Ok(())
}

/// Version of the rule `norm_skips` is counted with, in `meta`
/// (`norm_skips_rules`). 2: liquidity operations (`add`, `remove`) and the
/// other pool-event operations are no longer rejected
/// (`ops::pool_event_op`); before, every hour with one counted it. 3: the
/// operations of `changeLiquidity` rows (pumpapi, since November 2026) are
/// not rejected either.
pub const NORM_SKIPS_RULES: &str = "3";

/// Makes the counts written by an older rule unknown again, once (one short
/// transaction, idempotent; called by `migrate_index`, before any seal of
/// this binary): `norm_skips` NULL where it is above 0 (a count of 0 stays
/// 0: the rule only rejects less), `ts_min`/`ts_max` kept (same rows). The
/// collector's fill ([`pending`], [`fill_hour`]) then counts them again,
/// newest first; meanwhile a replay reads those neighbours as for an hour
/// never filled. Returns the hours reset.
pub fn reset_stale_norm_skips(db: &Connection) -> Result<usize> {
    if !has_columns(db)? {
        return Ok(0);
    }
    let rules = |db: &Connection| -> Result<Option<String>> {
        Ok(db
            .query_row(
                "SELECT value FROM meta WHERE key='norm_skips_rules'",
                [],
                |r| r.get(0),
            )
            .optional()?)
    };
    if rules(db)?.as_deref() == Some(NORM_SKIPS_RULES) {
        return Ok(0);
    }
    let tx = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    if rules(&tx)?.as_deref() == Some(NORM_SKIPS_RULES) {
        return Ok(0);
    }
    let n = tx.execute("UPDATE hours SET norm_skips=NULL WHERE norm_skips>0", [])?;
    tx.execute(
        "INSERT OR REPLACE INTO meta(key,value) VALUES('norm_skips_rules',?1)",
        [NORM_SKIPS_RULES],
    )?;
    tx.commit()?;
    Ok(n)
}

/// The index has the columns (all of them).
pub fn has_columns(db: &Connection) -> Result<bool> {
    let n: i64 = db.query_row(
        "SELECT count(*) FROM pragma_table_info('hours') WHERE name IN ('ts_min','ts_max','norm_skips')",
        [],
        |r| r.get(0),
    )?;
    Ok(n == COLUMNS.len() as i64)
}

/// What is recorded of an hour file's rows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HourStats {
    /// `(ts_min, ts_max)`, both included; `None` (NULL) without rows, or when
    /// a row has no integer `timestamp`.
    pub bounds: Option<(i64, i64)>,
    /// Operations a replay of every token rejects; `None` (NULL): unknown.
    pub norm_skips: Option<u64>,
}

impl HourStats {
    /// Values of the columns, in [`COLUMNS`] order.
    pub fn columns(&self) -> (Option<i64>, Option<i64>, Option<i64>) {
        (
            self.bounds.map(|b| b.0),
            self.bounds.map(|b| b.1),
            self.norm_skips
                .map(|n| i64::try_from(n).unwrap_or(i64::MAX)),
        )
    }

    /// The file holds no row whose timestamp is in `[since, until)` (the
    /// replay's interval): every timestamp is before `since`, or at or after
    /// `until`. False when unknown.
    pub fn none_in(&self, (since, until): (i64, i64)) -> bool {
        self.bounds
            .is_some_and(|(lo, hi)| hi < since || lo >= until)
    }
}

/// [`HourStats`] of rows, one row at a time (the seal's pass over its rows,
/// [`fill_hour`]'s over the stored blocks).
#[derive(Default)]
pub struct Acc {
    bounds: Option<(i64, i64)>,
    untimed: u64,
    skips: u64,
}

impl Acc {
    /// Adds one row, as readers decode it.
    pub fn add(&mut self, row: &Value) {
        let Some(ts) = row["timestamp"].as_i64() else {
            self.untimed += 1;
            self.skips += 1;
            return;
        };
        self.bounds = Some(match self.bounds {
            None => (ts, ts),
            Some((lo, hi)) => (lo.min(ts), hi.max(ts)),
        });
        if query::provider_line(row).is_none() {
            self.skips += 1;
            return;
        }
        self.skips += ops::rejected_ops(row);
    }

    pub fn finish(&self) -> HourStats {
        HourStats {
            bounds: self.bounds.filter(|_| self.untimed == 0),
            norm_skips: Some(self.skips),
        }
    }
}

/// An hour as a replay plans it: its content revision and its stats, read
/// in one statement (the stats always describe the content of that
/// revision, whatever the caller's transaction).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Planned {
    pub revision: [u8; 32],
    pub stats: HourStats,
}

/// [`Planned`] of a stored hour; `with_columns`: [`has_columns`] (else the
/// stats are unknown).
pub fn planned(db: &Connection, hour: i64, with_columns: bool) -> Result<Option<Planned>> {
    let sql = if with_columns {
        "SELECT name,rows,blocks,receipt,ts_min,ts_max,norm_skips FROM hours WHERE hour=?1"
    } else {
        "SELECT name,rows,blocks,receipt,NULL,NULL,NULL FROM hours WHERE hour=?1"
    };
    Ok(db
        .prepare_cached(sql)?
        .query_row([hour], |r| {
            let (name, rows, blocks, receipt): (String, u64, u64, String) =
                (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?);
            let (lo, hi, skips): (Option<i64>, Option<i64>, Option<i64>) =
                (r.get(4)?, r.get(5)?, r.get(6)?);
            Ok(Planned {
                revision: crate::thp2::content_revision(&name, rows, blocks, &receipt),
                stats: HourStats {
                    bounds: lo.zip(hi).filter(|(lo, hi)| lo <= hi),
                    norm_skips: skips.and_then(|n| u64::try_from(n).ok()),
                },
            })
        })
        .optional()?)
}

/// Hours whose stats are unknown (never filled), newest first.
pub fn pending(db: &Connection) -> Result<Vec<i64>> {
    if !has_columns(db)? {
        return Ok(Vec::new());
    }
    Ok(db
        .prepare("SELECT hour FROM hours WHERE norm_skips IS NULL ORDER BY hour DESC")?
        .query_map([], |r| r.get(0))?
        .collect::<Result<_, _>>()?)
}

/// What [`fill_hour`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fill {
    /// Written: the stats of the hour read.
    Written(HourStats),
    /// Known already (sealed with them, or filled meanwhile): unchanged.
    Known,
    /// The hour is gone, or changed while it was read: nothing written.
    Changed,
}

/// Identity of the blocks file a plan opened: a rewrite in place (a seal
/// truncates `blocks.t2`) changes its size or modification time, a new file
/// its inode.
fn file_identity(m: &std::fs::Metadata) -> (u64, u64, u64, i64, i64) {
    (m.dev(), m.ino(), m.len(), m.mtime(), m.mtime_nsec())
}

/// Blocks of an hour, in id order, as in the index now.
fn blocks_of(db: &Connection, hour: i64) -> Result<Vec<BlockLoc>> {
    Ok(db
        .prepare_cached(
            "SELECT id,offset,length,rows,row_start FROM blocks WHERE hour=?1 ORDER BY id",
        )?
        .query_map([hour], |r| {
            Ok(BlockLoc {
                id: r.get(0)?,
                offset: r.get(1)?,
                length: r.get(2)?,
                rows: r.get(3)?,
                row_start: r.get(4)?,
            })
        })?
        .collect::<Result<_, _>>()?)
}

/// Fills the stats of one stored hour whose stats are unknown: reads every
/// block with the readers' decoding ([`Store::read_blocks`], what the seal
/// checks its blocks against), then, in one short transaction, writes them
/// only if the hour is still the one read (same `hours` row, same block
/// locations, same blocks file) and its stats still unknown. `store` reads
/// (outside any transaction); `db` writes (busy timeout set by the caller).
pub fn fill_hour(store: &mut Store, db: &Connection, hour: i64) -> Result<Fill> {
    Ok(fill_hour_with(store, db, hour, None)?.0)
}

/// [`fill_hour`] with a hook called once the blocks are read, before the
/// write transaction (tests: a change of the hour meanwhile); also returns
/// how long the write transaction took (zero without one).
#[doc(hidden)]
pub fn fill_hour_with(
    store: &mut Store,
    db: &Connection,
    hour: i64,
    before_commit: Option<&dyn Fn() -> Result<()>>,
) -> Result<(Fill, std::time::Duration)> {
    let none = std::time::Duration::ZERO;
    anyhow::ensure!(
        has_columns(db)?,
        "index without the hour bound columns: start the collector once to add them"
    );
    let known = |db: &Connection| -> Result<Option<bool>> {
        Ok(db
            .query_row(
                "SELECT norm_skips IS NOT NULL FROM hours WHERE hour=?1",
                [hour],
                |r| r.get(0),
            )
            .optional()?)
    };
    match known(&store.db)? {
        None => return Ok((Fill::Changed, none)),
        Some(true) => return Ok((Fill::Known, none)),
        Some(false) => {}
    }
    let files = match store.hour_blocks(hour) {
        Ok(f) => f,
        Err(e) if e.is::<crate::thp2::Changed>() || hour_row(&store.db, hour)?.is_none() => {
            return Ok((Fill::Changed, none));
        }
        Err(e) => return Err(e),
    };
    let (row, blocks) = (files.files().row.clone(), files.files().blocks.clone());
    let opened = file_identity(&files.files().file.metadata()?);
    let path = store
        .directory()
        .join("hours")
        .join(&row.name)
        .join(&row.blocks_file);
    let ids: Vec<u32> = blocks.iter().map(|b| b.id).collect();
    let mut acc = Acc::default();
    store.read_blocks(&files, &ids, &mut |_, rows| {
        for r in rows {
            acc.add(r);
        }
        Ok(())
    })?;
    let stats = acc.finish();
    if let Some(h) = before_commit {
        h()?;
    }
    let t = std::time::Instant::now();
    let tx = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    let same = hour_row(&tx, hour)?.as_ref() == Some(&row)
        && blocks_of(&tx, hour)? == blocks
        && file_identity(&files.files().file.metadata()?) == opened
        && std::fs::metadata(&path).is_ok_and(|m| file_identity(&m) == opened);
    if !same {
        return Ok((Fill::Changed, t.elapsed()));
    }
    if known(&tx)? != Some(false) {
        return Ok((Fill::Known, t.elapsed()));
    }
    let (lo, hi, skips) = stats.columns();
    tx.execute(
        "UPDATE hours SET ts_min=?2, ts_max=?3, norm_skips=?4 WHERE hour=?1",
        params![hour, lo, hi, skips],
    )?;
    tx.commit()?;
    Ok((Fill::Written(stats), t.elapsed()))
}

/// What [`fill_hours`] logs of an hour: its outcome, the seconds it took
/// (read and commit), those of its write transaction.
pub type FillLog<'a> = dyn Fn(i64, &Result<Fill>, f64, f64) + 'a;

/// Summary of a [`fill_hours`] run.
#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct FillRun {
    pub written: u64,
    pub known: u64,
    pub changed: u64,
    pub failed: Vec<String>,
    /// Written without bounds (a row without integer timestamp).
    pub without_bounds: u64,
    /// Longest write transaction, seconds.
    pub longest_commit_s: f64,
}

/// Fills the stats of hours one after another, as long as `next` gives one
/// (`history2 fill-hour-bounds`, and the collector's background thread):
/// one short write transaction per hour, then a pause
/// ([`crate::thp2::split_pause`]) so that readers and the collector get the
/// index between two. `log` sees each outcome, its duration (read and
/// commit) and that of its write transaction, in seconds.
pub fn fill_hours(dir: &Path, next: &dyn Fn() -> Option<i64>, log: &FillLog) -> Result<FillRun> {
    let mut store = Store::open(dir)?;
    let db = Connection::open(dir.join("index.sqlite"))?;
    db.busy_timeout(std::time::Duration::from_secs(60))?;
    let mut run = FillRun::default();
    while let Some(h) = next() {
        let t = std::time::Instant::now();
        let (r, took) = match fill_hour_with(&mut store, &db, h, None) {
            Ok((f, took)) => (Ok(f), took),
            Err(e) => (Err(e), std::time::Duration::ZERO),
        };
        log(h, &r, t.elapsed().as_secs_f64(), took.as_secs_f64());
        match &r {
            Ok(Fill::Written(s)) => {
                run.written += 1;
                run.without_bounds += u64::from(s.bounds.is_none());
            }
            Ok(Fill::Known) => run.known += 1,
            Ok(Fill::Changed) => run.changed += 1,
            Err(e) => run.failed.push(format!("{h}: {e:#}")),
        }
        run.longest_commit_s = run.longest_commit_s.max(took.as_secs_f64());
        std::thread::sleep(crate::thp2::split_pause(took));
    }
    Ok(run)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn bounds_take_the_integer_timestamp_and_are_unknown_without_one() {
        let row = |ts: Value| json!({"timestamp": ts, "_archiveLine": 1, "pool": "pump"});
        let mut a = Acc::default();
        for t in [json!(5), json!(-3), json!(9)] {
            a.add(&row(t));
        }
        assert_eq!(a.finish().bounds, Some((-3, 9)));
        assert_eq!(a.finish().norm_skips, Some(0));
        a.add(&row(json!(7.5)));
        assert_eq!(a.finish().bounds, None);
        assert_eq!(a.finish().norm_skips, Some(1));
        assert_eq!(Acc::default().finish().bounds, None);
        let s = HourStats {
            bounds: Some((10, 20)),
            norm_skips: Some(0),
        };
        // [since, until): after the last row, at it, at the first, before it.
        assert!(s.none_in((21, 30)));
        assert!(!s.none_in((20, 30)));
        assert!(!s.none_in((0, 11)));
        assert!(s.none_in((0, 10)));
        assert!(!HourStats::default().none_in((0, 1)));
    }

    /// Counts above 0 of an older rule become unknown once (refilled by the
    /// collector), 0 and NULL stay; the bounds are kept.
    #[test]
    fn stale_norm_skips_are_reset_once() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(
            "CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
             CREATE TABLE hours(hour INTEGER PRIMARY KEY, ts_min INTEGER, ts_max INTEGER, norm_skips INTEGER);
             INSERT INTO hours VALUES(1,10,20,0),(2,30,40,144),(3,NULL,NULL,NULL);",
        )?;
        assert_eq!(reset_stale_norm_skips(&db)?, 1);
        let rows: Vec<(i64, Option<i64>, Option<i64>)> = db
            .prepare("SELECT hour,ts_min,norm_skips FROM hours ORDER BY hour")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<Result<_, _>>()?;
        assert_eq!(
            rows,
            [(1, Some(10), Some(0)), (2, Some(30), None), (3, None, None)]
        );
        assert_eq!(pending(&db)?, [3, 2]);
        // Filled again by the new rule: never reset a second time.
        db.execute("UPDATE hours SET norm_skips=1 WHERE hour=2", [])?;
        assert_eq!(reset_stale_norm_skips(&db)?, 0);
        assert_eq!(pending(&db)?, [3]);
        Ok(())
    }
}
