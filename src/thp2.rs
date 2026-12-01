//! Read-only access to the existing THP2 index and compressed blocks.
use crate::wallet_file::{self, WalletFile};
use crate::{history::*, packed2};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;
use sha2::Digest;
use std::{
    collections::HashMap,
    fs::File,
    os::unix::fs::{FileExt, MetadataExt},
    path::{Path, PathBuf},
};
const FRAME_LIMIT: u64 = 256 << 20;
/// Day index of an index version 1 `token_days` (market-wide reads; the
/// primary key is per mint). Version 1 stores created before it existed gain
/// it when the collector upgrades them.
const TOKEN_DAYS_DAY_INDEX: &str = "CREATE INDEX IF NOT EXISTS token_days_day ON token_days(day);";
/// Rows a wallet page decodes at once from `wallets.t2` before checking
/// whether it is full.
pub const WALLET_ROWS_STEP: usize = 256;
/// Index format: 1 = THP2 storage v2 (`wallets.t2` per hour instead of the
/// wallet tables, `hours.blocks_file`); 2 = token rows split in two tables of
/// the same key, `token_blocks` (what plans a read) and `token_curves`, so
/// that planning never walks pages filled with curves (see [`TokenLayout`]).
/// `migrate_index` upgrades a version 0 or 1 index in place; the old wallet
/// tables are then dead weight until `history2 drop-wallet-tables` copies the
/// index without them. The row stats of `hours` (`ts_min`, `ts_max`,
/// `norm_skips`, [`crate::hour_bounds`]) are additive nullable columns of
/// any version, not a version of their own.
pub const INDEX_VERSION: i64 = 2;
/// Oldest index version readers accept: a version 1 index until the
/// collector starts its split (readers are deployed first).
pub const MIN_READ_VERSION: i64 = 1;
/// The schema of a new index (no journal mode: the collector makes it in
/// `index/`, in WAL mode, [`crate::index_file::create`]).
pub const SCHEMA: &str = "PRAGMA page_size=4096; PRAGMA user_version=2;
CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE hours(hour INTEGER PRIMARY KEY, name TEXT NOT NULL, rows INTEGER NOT NULL, blocks INTEGER NOT NULL, data_bytes INTEGER NOT NULL, sig_bytes INTEGER NOT NULL, receipt TEXT NOT NULL, blocks_file TEXT NOT NULL DEFAULT 'blocks.t2', ts_min INTEGER, ts_max INTEGER, norm_skips INTEGER, content_hash BLOB);
CREATE TABLE blocks(hour INTEGER NOT NULL, id INTEGER NOT NULL, offset INTEGER NOT NULL, length INTEGER NOT NULL, rows INTEGER NOT NULL, row_start INTEGER NOT NULL, PRIMARY KEY(hour,id)) WITHOUT ROWID;
CREATE TABLE keys(addr BLOB PRIMARY KEY, id INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE token_blocks(mint INTEGER NOT NULL, day INTEGER NOT NULL, hod INTEGER NOT NULL, blocks BLOB NOT NULL, PRIMARY KEY(mint,day,hod)) WITHOUT ROWID;
CREATE TABLE token_curves(mint INTEGER NOT NULL, day INTEGER NOT NULL, hod INTEGER NOT NULL, curves BLOB NOT NULL, PRIMARY KEY(mint,day,hod)) WITHOUT ROWID;
CREATE INDEX token_blocks_day ON token_blocks(day);
INSERT OR IGNORE INTO meta(key,value) VALUES('store_id', lower(hex(randomblob(16))));
INSERT OR IGNORE INTO meta(key,value) VALUES('wallet_days_epoch', CAST(random() AS TEXT));";
/// The tables and index of index version 2 that version 1 lacks.
const SPLIT_TABLES: &str = "CREATE TABLE token_blocks(mint INTEGER NOT NULL, day INTEGER NOT NULL, hod INTEGER NOT NULL, blocks BLOB NOT NULL, PRIMARY KEY(mint,day,hod)) WITHOUT ROWID;
CREATE TABLE token_curves(mint INTEGER NOT NULL, day INTEGER NOT NULL, hod INTEGER NOT NULL, curves BLOB NOT NULL, PRIMARY KEY(mint,day,hod)) WITHOUT ROWID;
CREATE INDEX token_blocks_day ON token_blocks(day);";
/// Gives the store its id ([`store_id`]) unless it has one. Part of
/// [`SCHEMA`] (a new store gets one with its index); applied again by every
/// read-write open (`history2`), so that a store made before the id existed
/// gets one at the collector's next start.
pub const STORE_ID: &str =
    "INSERT OR IGNORE INTO meta(key,value) VALUES('store_id', lower(hex(randomblob(16))))";

/// The id of the store (`meta` row `store_id`: 16 random bytes, made once
/// with the store, kept by copies of `index.sqlite`; a store rebuilt from
/// the same archives gets another). Wallet ids are offsets in the store's
/// `addrs.bin`, which only grows: they keep their meaning exactly as long as
/// the store keeps its id. Derived files that hold wallet ids (the per-day
/// wallet indexes) record it, and are ignored by a store of another id.
/// `None`: no id yet (or unreadable).
pub fn store_id(db: &Connection) -> Option<[u8; 16]> {
    let hex: String = db
        .query_row("SELECT value FROM meta WHERE key='store_id'", [], |r| {
            r.get(0)
        })
        .ok()?;
    let b = hex.as_bytes();
    if b.len() != 32 {
        return None;
    }
    let digit = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    let mut id = [0u8; 16];
    for (i, v) in id.iter_mut().enumerate() {
        *v = digit(b[2 * i])? << 4 | digit(b[2 * i + 1])?;
    }
    Some(id)
}
/// Columns of an `hours` row as the writers insert it, its row stats
/// ([`crate::hour_bounds`]: `ts_min`, `ts_max`, `norm_skips`, NULL when
/// unknown) in the same statement. Writers of an older version name only
/// the first seven columns: their rows get NULL stats.
///
/// `content_hash` (?11): SHA-256 of the hour's rows as stored, in stored
/// order (each row's `sha256(JSON)` as the seal verifies it, block after
/// block), computed by the seal ([`content_hash`]); kept by the rewrites
/// that keep the rows (recompression, block cuts, dropped signatures). Files
/// derived from an hour's rows (`derived/<name>/cols.t2`, the pre-decoded
/// columns of `history-columns`) record it: they are stale once the hour's
/// content changes, which [`content_revision`] alone does not tell (two seals
/// with the same name, rows, blocks and receipt share it). NULL for rows of
/// older writers.
pub const HOURS_INSERT: &str = "INSERT INTO hours(hour,name,rows,blocks,data_bytes,sig_bytes,receipt,ts_min,ts_max,norm_skips,content_hash) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)";

/// [`HOURS_INSERT`]'s `content_hash` of rows given in stored order by
/// their `sha256(JSON)` (the seal's own check of each block row).
#[derive(Default)]
pub struct ContentHash(sha2::Sha256);
impl ContentHash {
    pub fn row(&mut self, row_sha256: &[u8; 32]) {
        use sha2::Digest;
        self.0.update(row_sha256);
    }
    pub fn finish(self, rows: u64) -> [u8; 32] {
        use sha2::Digest;
        let mut h = self.0;
        h.update(rows.to_le_bytes());
        h.finalize().into()
    }
}
/// Directory of the files derived from the hours' rows by `thp2-derived`
/// (`history_columns::derived`): `derived/<name>/`, written by its own
/// service (the store read-only, this directory writable, as `order/`).
pub const DERIVED_DIR: &str = "derived";
/// A derived file being written (`derived/<name>/cols.build.t2`, renamed
/// once synced): the collector's start sweep removes one left over.
pub const DERIVED_BUILDING: &str = "cols.build.t2";
/// `derived/<name>/signals.t2` being written (`history_columns::signals`).
pub const SIGNALS_BUILDING: &str = "signals.build.t2";

/// Removes what `thp2-derived` derived from an hour's rows: every writer
/// that replaces or removes the hour does (seal, repair, `remove-hours`,
/// retention), as it removes `order.t2`. Readers also check the hour's
/// `content_hash`, so a file written in between is never used.
pub fn remove_derived(dir: &Path, name: &str) {
    std::fs::remove_dir_all(dir.join(DERIVED_DIR).join(name)).ok();
}
/// Removes the hour's SPL transfers (`transfers/<name>`) and burns
/// (`burns/<name>`): only where the hour itself is removed or sealed again
/// (retention, `remove-hours`, seal, archive publish), never when only its
/// block files move (the transfers come from no other source). The seal
/// writes the new transfers, `thp2-burns` refetches the burns.
pub fn remove_hour_sidecars(dir: &Path, name: &str) {
    std::fs::remove_dir_all(dir.join(crate::transfers::TRANSFERS_DIR).join(name)).ok();
    std::fs::remove_dir_all(dir.join(crate::transfers::BURNS_DIR).join(name)).ok();
}
/// `derived/<name>/snap.t2` being written (`thp2-snapshots`,
/// `history_columns::token_snap`): swept as [`DERIVED_BUILDING`].
pub const SNAP_BUILDING: &str = "snap.build.t2";
/// Tables of index version 0 that `wallets.t2` replaces.
pub const OLD_WALLET_TABLES: [&str; 4] = [
    "wallet_trades",
    "wallet_trades_hours",
    "wallet_trades_wallets",
    "wallet_days",
];

/// Where the token rows of an index are. A token row is keyed by
/// `(mint, day, hod)`: one per (mint, day, hour of day) since index version
/// 1, so that sealing an hour inserts its rows instead of rewriting the
/// day's; `hod = -1` is a whole day written by index version 0. Readers
/// merge a day's rows in `hod` order, which is provider order, and ignore the
/// rows of an hour absent from `hours`: the writer inserts them, in short
/// transactions, before the `hours` row that publishes them.
///
/// Readers determine the layout in the read transaction of their query
/// ([`in_read_tx`]) and read through [`TokenLayout::blocks`],
/// [`TokenLayout::curves`] or [`TokenLayout::rows`]. Every layout change
/// renames the tables a reader of the previous layout queries, so a query
/// built for a stale layout fails ("no such table") instead of reading part
/// of the rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenLayout {
    /// Index version 1: `token_days(mint,day,hod,blocks,curves)`.
    Inline,
    /// Index version 2 while the collector splits a version 1 index, by short
    /// transactions ([`split_step`]): the rows not moved yet are in
    /// `token_days_v1` (the version 1 table renamed, with its day index),
    /// the others (moved, and every row written since) in `token_blocks` and
    /// `token_curves`. Each transaction keeps every key in exactly one of the
    /// two places.
    Splitting,
    /// Index version 2: `token_blocks(mint,day,hod,blocks)`, with its day
    /// index, and `token_curves(mint,day,hod,curves)`, same keys.
    Split,
}

/// Tables of one place of the token rows ([`TokenLayout::places`]): the
/// table of `mint,day,hod,blocks` and its index on `day` (which also holds
/// `mint` and `hod`, the rest of the primary key), the table of
/// `mint,day,hod,curves` (the same table when inline).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TokenPlace {
    pub blocks: &'static str,
    pub curves: &'static str,
    pub day_index: &'static str,
}

/// Key of a token row: `(mint, day, hod)`.
pub type TokenKey = (u32, i64, i64);

/// A column of the token rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenCol {
    Blocks,
    Curves,
}
impl TokenCol {
    pub fn name(self) -> &'static str {
        match self {
            TokenCol::Blocks => "blocks",
            TokenCol::Curves => "curves",
        }
    }
}

impl TokenLayout {
    /// The layout of the index `db` is connected to, as of the current
    /// transaction (call it inside the transaction of the query).
    pub fn of(db: &Connection) -> Result<TokenLayout> {
        let mut st = db.prepare_cached(
            "SELECT name FROM sqlite_schema WHERE type='table' AND name IN ('token_days','token_days_v1','token_blocks')",
        )?;
        let names: Vec<String> = st.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?;
        let has = |n: &str| names.iter().any(|x| x == n);
        Ok(
            match (has("token_days"), has("token_days_v1"), has("token_blocks")) {
                (true, false, false) => TokenLayout::Inline,
                (false, true, true) => TokenLayout::Splitting,
                (false, false, true) => TokenLayout::Split,
                _ => anyhow::bail!("unknown token tables {names:?}"),
            },
        )
    }

    /// Source (table or subquery, for `FROM`) of `mint,day,hod,blocks`.
    /// Constraints on `mint` (and `day`) use the primary keys, on `day`
    /// alone the day indexes.
    pub fn blocks(self) -> &'static str {
        match self {
            TokenLayout::Inline => "token_days",
            TokenLayout::Splitting => {
                "(SELECT mint,day,hod,blocks FROM token_blocks UNION ALL SELECT mint,day,hod,blocks FROM token_days_v1)"
            }
            TokenLayout::Split => "token_blocks",
        }
    }

    /// Source of `mint,day,hod,curves`, for constraints on `mint` (or the
    /// whole key): `token_curves` has no day index; [`TokenLayout::rows`]
    /// serves a constraint on `day` alone.
    pub fn curves(self) -> &'static str {
        match self {
            TokenLayout::Inline => "token_days",
            TokenLayout::Splitting => {
                "(SELECT mint,day,hod,curves FROM token_curves UNION ALL SELECT mint,day,hod,curves FROM token_days_v1)"
            }
            TokenLayout::Split => "token_curves",
        }
    }

    /// Source of `mint,day,hod,blocks,curves`: the rows of the blocks table
    /// (its indexes), each with its curves looked up by key.
    pub fn rows(self) -> &'static str {
        match self {
            TokenLayout::Inline => "token_days",
            TokenLayout::Splitting => {
                "(SELECT b.mint AS mint,b.day AS day,b.hod AS hod,b.blocks AS blocks,c.curves AS curves FROM token_blocks b CROSS JOIN token_curves c ON c.mint=b.mint AND c.day=b.day AND c.hod=b.hod UNION ALL SELECT mint,day,hod,blocks,curves FROM token_days_v1)"
            }
            TokenLayout::Split => {
                "(SELECT b.mint AS mint,b.day AS day,b.hod AS hod,b.blocks AS blocks,c.curves AS curves FROM token_blocks b CROSS JOIN token_curves c ON c.mint=b.mint AND c.day=b.day AND c.hod=b.hod)"
            }
        }
    }

    /// Where the rows are: one place, two while splitting (each key is in
    /// exactly one of them). For readers that look rows up by key, place by
    /// place, instead of through the `UNION ALL` of [`TokenLayout::blocks`].
    pub fn places(self) -> &'static [TokenPlace] {
        const INLINE: TokenPlace = TokenPlace {
            blocks: "token_days",
            curves: "token_days",
            day_index: "token_days_day",
        };
        const SPLIT: TokenPlace = TokenPlace {
            blocks: "token_blocks",
            curves: "token_curves",
            day_index: "token_blocks_day",
        };
        const V1: TokenPlace = TokenPlace {
            blocks: "token_days_v1",
            curves: "token_days_v1",
            day_index: "token_days_day",
        };
        match self {
            TokenLayout::Inline => &[INLINE],
            TokenLayout::Splitting => &[SPLIT, V1],
            TokenLayout::Split => &[SPLIT],
        }
    }

    pub fn source(self, col: TokenCol) -> &'static str {
        match col {
            TokenCol::Blocks => self.blocks(),
            TokenCol::Curves => self.curves(),
        }
    }
}

/// Runs `f` in a read transaction: the caller's, or one of its own when `db`
/// is in autocommit mode (several statements then see one state of the
/// index, its token layout included).
pub fn in_read_tx<T>(db: &Connection, f: impl FnOnce() -> Result<T>) -> Result<T> {
    if !db.is_autocommit() {
        return f();
    }
    db.execute_batch("BEGIN")?;
    let r = f();
    let end = db.execute_batch(if r.is_ok() { "COMMIT" } else { "ROLLBACK" });
    let v = r?;
    end?;
    Ok(v)
}

/// Writes a token row, replacing the row of its key (wherever the layout
/// holds it). Inside the caller's write transaction, `layout` read in it.
pub fn put_token_row(
    db: &Connection,
    layout: TokenLayout,
    (mint, day, hod): TokenKey,
    blocks: &[u8],
    curves: &[u8],
) -> Result<()> {
    if layout == TokenLayout::Inline {
        db.prepare_cached(
            "INSERT OR REPLACE INTO token_days(mint,day,hod,blocks,curves) VALUES(?1,?2,?3,?4,?5)",
        )?
        .execute(params![mint, day, hod, blocks, curves])?;
        return Ok(());
    }
    if layout == TokenLayout::Splitting {
        db.prepare_cached("DELETE FROM token_days_v1 WHERE mint=?1 AND day=?2 AND hod=?3")?
            .execute(params![mint, day, hod])?;
    }
    db.prepare_cached(
        "INSERT OR REPLACE INTO token_blocks(mint,day,hod,blocks) VALUES(?1,?2,?3,?4)",
    )?
    .execute(params![mint, day, hod, blocks])?;
    db.prepare_cached(
        "INSERT OR REPLACE INTO token_curves(mint,day,hod,curves) VALUES(?1,?2,?3,?4)",
    )?
    .execute(params![mint, day, hod, curves])?;
    Ok(())
}

/// Replaces the blocks of an existing token row, its curves unchanged.
pub fn set_token_blocks(
    db: &Connection,
    layout: TokenLayout,
    (mint, day, hod): TokenKey,
    blocks: &[u8],
) -> Result<()> {
    let tables: &[&str] = match layout {
        TokenLayout::Inline => &["token_days"],
        TokenLayout::Splitting => &["token_blocks", "token_days_v1"],
        TokenLayout::Split => &["token_blocks"],
    };
    for t in tables {
        db.prepare_cached(&format!(
            "UPDATE {t} SET blocks=?4 WHERE mint=?1 AND day=?2 AND hod=?3"
        ))?
        .execute(params![mint, day, hod, blocks])?;
    }
    Ok(())
}

/// Replaces the curves of an existing token row, its blocks unchanged.
pub fn set_token_curves(
    db: &Connection,
    layout: TokenLayout,
    (mint, day, hod): TokenKey,
    curves: &[u8],
) -> Result<()> {
    let tables: &[&str] = match layout {
        TokenLayout::Inline => &["token_days"],
        TokenLayout::Splitting => &["token_curves", "token_days_v1"],
        TokenLayout::Split => &["token_curves"],
    };
    for t in tables {
        db.prepare_cached(&format!(
            "UPDATE {t} SET curves=?4 WHERE mint=?1 AND day=?2 AND hod=?3"
        ))?
        .execute(params![mint, day, hod, curves])?;
    }
    Ok(())
}

/// Deletes a token row (blocks and curves).
pub fn delete_token_row(
    db: &Connection,
    layout: TokenLayout,
    (mint, day, hod): TokenKey,
) -> Result<()> {
    let tables: &[&str] = match layout {
        TokenLayout::Inline => &["token_days"],
        TokenLayout::Splitting => &["token_blocks", "token_curves", "token_days_v1"],
        TokenLayout::Split => &["token_blocks", "token_curves"],
    };
    for t in tables {
        db.prepare_cached(&format!(
            "DELETE FROM {t} WHERE mint=?1 AND day=?2 AND hod=?3"
        ))?
        .execute(params![mint, day, hod])?;
    }
    Ok(())
}

/// Deletes at most `limit` token rows matching `filter` (a condition on
/// `mint`, `day`, `hod`, with parameters `p`), blocks and curves, in one
/// transaction of its own. The number of rows deleted (0: none left).
pub fn delete_token_rows(
    db: &Connection,
    filter: &str,
    p: impl rusqlite::Params,
    limit: usize,
) -> Result<usize> {
    let tx = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    let layout = TokenLayout::of(&tx)?;
    let keys: Vec<TokenKey> = tx
        .prepare_cached(&format!(
            "SELECT mint,day,hod FROM {} WHERE {filter} LIMIT {}",
            layout.blocks(),
            limit.min(i64::MAX as usize)
        ))?
        .query_map(p, |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<_, _>>()?;
    for &k in &keys {
        delete_token_row(&tx, layout, k)?;
    }
    tx.commit()?;
    Ok(keys.len())
}

/// Upgrades an index to [`INDEX_VERSION`] in place. Idempotent. Version 0
/// becomes version 1 in one transaction: `hours.blocks_file`, and
/// `token_days` copied with `hod = -1` for its whole days (readers are
/// blocked meanwhile: seconds to a minute, once). The old wallet tables are
/// left in place. Version 1 becomes version 2 by one short transaction that
/// only renames `token_days` to `token_days_v1` and creates the empty split
/// tables ([`TokenLayout::Splitting`]); [`split_step`] then moves the rows.
/// Any version gains the row stats columns of `hours`
/// ([`crate::hour_bounds::ensure_columns`], NULL until sealed or filled).
pub fn migrate_index(db: &Connection) -> Result<()> {
    migrate_version(db)?;
    crate::hour_bounds::ensure_columns(db)?;
    let reset = crate::hour_bounds::reset_stale_norm_skips(db)?;
    if reset > 0 {
        eprintln!(
            "{}",
            serde_json::json!({"norm_skips_reset": reset, "rules": crate::hour_bounds::NORM_SKIPS_RULES})
        );
    }
    ensure_content_hash(db)
}

/// Adds `hours.content_hash` ([`HOURS_INSERT`]) to an index without it (one
/// short transaction, idempotent): additive and nullable, readers that do
/// not know it never select it.
pub fn ensure_content_hash(db: &Connection) -> Result<()> {
    let has = |db: &Connection| -> Result<bool> {
        Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('hours') WHERE name='content_hash')",
            [],
            |r| r.get(0),
        )?)
    };
    if has(db)? {
        return Ok(());
    }
    let tx = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    if !has(&tx)? {
        tx.execute_batch("ALTER TABLE hours ADD COLUMN content_hash BLOB")?;
    }
    tx.commit()?;
    Ok(())
}

fn migrate_version(db: &Connection) -> Result<()> {
    let version: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if version == INDEX_VERSION {
        return Ok(());
    }
    ensure!(
        version == 0 || version == 1,
        "unsupported THP2 index version {version}"
    );
    if version == 0 {
        let tx =
            rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
        let has: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('hours') WHERE name='blocks_file')",
            [],
            |r| r.get(0),
        )?;
        if !has {
            tx.execute_batch(
                "ALTER TABLE hours ADD COLUMN blocks_file TEXT NOT NULL DEFAULT 'blocks.t2'",
            )?;
        }
        let hod: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('token_days') WHERE name='hod')",
            [],
            |r| r.get(0),
        )?;
        if !hod {
            tx.execute_batch(
                "ALTER TABLE token_days RENAME TO token_days_v0;
                 DROP INDEX IF EXISTS token_days_day;
                 CREATE TABLE token_days(mint INTEGER NOT NULL, day INTEGER NOT NULL, hod INTEGER NOT NULL, blocks BLOB NOT NULL, curves BLOB NOT NULL, PRIMARY KEY(mint,day,hod)) WITHOUT ROWID;
                 INSERT INTO token_days SELECT mint, day, -1, blocks, curves FROM token_days_v0;
                 DROP TABLE token_days_v0;",
            )?;
        }
        tx.execute_batch("PRAGMA user_version=1")?;
        tx.commit()?;
    }
    let tx = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    // Another process (`history2 split-token-rows` next to the collector)
    // may have started the split since the version was read above.
    let version: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if version == INDEX_VERSION {
        return Ok(());
    }
    // The day index of `token_days_v1` serves market-wide reads until the
    // split ends.
    tx.execute_batch(TOKEN_DAYS_DAY_INDEX)?;
    tx.execute_batch("ALTER TABLE token_days RENAME TO token_days_v1;")?;
    tx.execute_batch(SPLIT_TABLES)?;
    tx.execute_batch(&format!("PRAGMA user_version={INDEX_VERSION}"))?;
    tx.commit()?;
    Ok(())
}

/// One transaction of [`split_step`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SplitBatch {
    /// Rows moved.
    pub rows: usize,
    /// Bytes of blocks and curves moved.
    pub bytes: u64,
    /// The split is over (`token_days_v1` dropped, or no split under way).
    pub done: bool,
}

/// Token rows [`split_step`] moves per transaction at most.
pub const SPLIT_ROWS_PER_COMMIT: usize = 500;
/// Bytes of token rows [`split_step`] moves per transaction, about (at least
/// one row): a commit stays short with the rows of the busiest tokens too.
pub const SPLIT_BYTES_PER_COMMIT: u64 = 1 << 20;

/// Moves the first rows of `token_days_v1` (key order) to `token_blocks` and
/// `token_curves`, at most `max_rows` rows and about `max_bytes` bytes, in
/// one transaction; once `token_days_v1` is empty, drops it, which ends the
/// split. Readers read both places meanwhile ([`TokenLayout::Splitting`]);
/// a row the collector wrote since (in the new tables already) is newer and
/// wins over the old one. Moved rows are written to compact new pages; the
/// pages they leave go to the free list, which the next batches reuse: the
/// file grows by about one batch at most. A no-op on another layout.
pub fn split_step(db: &Connection, max_rows: usize, max_bytes: u64) -> Result<SplitBatch> {
    let tx = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    if TokenLayout::of(&tx)? != TokenLayout::Splitting {
        return Ok(SplitBatch {
            done: true,
            ..SplitBatch::default()
        });
    }
    let mut batch = SplitBatch::default();
    let mut rows: Vec<(TokenKey, Vec<u8>, Vec<u8>)> = Vec::new();
    {
        let mut st = tx.prepare_cached(
            "SELECT mint,day,hod,blocks,curves FROM token_days_v1 ORDER BY mint,day,hod LIMIT ?1",
        )?;
        let mut q = st.query([max_rows.max(1) as i64])?;
        while let Some(r) = q.next()? {
            let (blocks, curves): (Vec<u8>, Vec<u8>) = (r.get(3)?, r.get(4)?);
            batch.bytes += (blocks.len() + curves.len()) as u64;
            rows.push(((r.get(0)?, r.get(1)?, r.get(2)?), blocks, curves));
            if batch.bytes >= max_bytes {
                break;
            }
        }
    }
    batch.rows = rows.len();
    if rows.is_empty() {
        tx.execute_batch("DROP TABLE token_days_v1;")?;
        tx.commit()?;
        batch.done = true;
        return Ok(batch);
    }
    {
        let mut blocks = tx.prepare_cached(
            "INSERT OR IGNORE INTO token_blocks(mint,day,hod,blocks) VALUES(?1,?2,?3,?4)",
        )?;
        let mut curves = tx.prepare_cached(
            "INSERT OR IGNORE INTO token_curves(mint,day,hod,curves) VALUES(?1,?2,?3,?4)",
        )?;
        let mut old =
            tx.prepare_cached("DELETE FROM token_days_v1 WHERE mint=?1 AND day=?2 AND hod=?3")?;
        for ((mint, day, hod), b, c) in &rows {
            blocks.execute(params![mint, day, hod, b])?;
            curves.execute(params![mint, day, hod, c])?;
            old.execute(params![mint, day, hod])?;
        }
    }
    tx.commit()?;
    Ok(batch)
}

/// How long the split stays off the index after a transaction that took
/// `took`: at least as long as it held the lock, and longer than SQLite's
/// longest busy-handler sleep (100 ms). Batches run back to back would leave
/// the write lock free for microseconds only: a waiting reader or writer
/// (a seal, retention, a repair) would then wait for the whole split rather
/// than for one transaction.
pub fn split_pause(took: std::time::Duration) -> std::time::Duration {
    took.max(std::time::Duration::from_millis(150))
}

/// Runs [`split_step`] batches, each followed by its [`split_pause`], until
/// the split is over or `budget` has elapsed; whether it is over.
pub fn split_for(db: &Connection, budget: std::time::Duration) -> Result<bool> {
    let t0 = std::time::Instant::now();
    loop {
        let t = std::time::Instant::now();
        if split_step(db, SPLIT_ROWS_PER_COMMIT, SPLIT_BYTES_PER_COMMIT)?.done {
            return Ok(true);
        }
        std::thread::sleep(split_pause(t.elapsed()));
        if t0.elapsed() >= budget {
            return Ok(false);
        }
    }
}

/// What identifies the content of a stored hour: its rows and their positions
/// `(blk, pos)`. A repair or a new seal changes it; recompressing the files
/// (`history2 recompress`) does not. `wallets.t2` carries the revision it was
/// built from, and list cursors a prefix of it.
pub fn content_revision(name: &str, rows: u64, blocks: u64, receipt: &str) -> [u8; 32] {
    sha2::Sha256::digest(format!("{name}:{rows}:{blocks}:{receipt}")).into()
}

/// The hour changed (repair, retention, recompression) while being read.
#[derive(Debug)]
pub struct Changed;
impl std::fmt::Display for Changed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("hour changed while being read")
    }
}
impl std::error::Error for Changed {}

/// One `hours` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HourRow {
    pub name: String,
    pub rows: u64,
    pub blocks: u64,
    pub data_bytes: u64,
    pub sig_bytes: u64,
    pub receipt: String,
    pub blocks_file: String,
}
impl HourRow {
    pub fn revision(&self) -> [u8; 32] {
        content_revision(&self.name, self.rows, self.blocks, &self.receipt)
    }
}

pub fn hour_row(db: &Connection, hour: i64) -> Result<Option<HourRow>> {
    Ok(db
        .prepare_cached(
            "SELECT name,rows,blocks,data_bytes,sig_bytes,receipt,blocks_file FROM hours WHERE hour=?1",
        )?
        .query_row([hour], |r| {
            Ok(HourRow {
                name: r.get(0)?,
                rows: r.get(1)?,
                blocks: r.get(2)?,
                data_bytes: r.get(3)?,
                sig_bytes: r.get(4)?,
                receipt: r.get(5)?,
                blocks_file: r.get(6)?,
            })
        })
        .optional()?)
}

/// A block of a stored hour.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockLoc {
    pub id: u32,
    pub offset: u64,
    pub length: u64,
    pub rows: u32,
    pub row_start: u32,
}

/// A stored hour planned in a short read transaction, with its blocks file
/// opened and checked to belong to that plan (see [`Store::hour_files`]).
pub struct HourFiles {
    pub hour: i64,
    pub row: HourRow,
    pub name: String,
    pub revision: [u8; 32],
    pub blocks: Vec<BlockLoc>,
    pub file: File,
}
impl HourFiles {
    /// Decompressed packed2 frame of a block of this hour.
    pub fn raw_block(&self, b: &BlockLoc) -> Result<Vec<u8>> {
        ensure!(b.length <= FRAME_LIMIT, "block length");
        let mut c = vec![0; b.length as usize];
        self.file.read_exact_at(&mut c, b.offset)?;
        decompress_frame(&c)
    }
}

/// Compressed bytes of blocks [`Store::read_blocks`] reads together at most
/// (a larger block alone).
pub const BLOCK_GROUP_BYTES: u64 = 2 << 20;
/// Test hook: [`BLOCK_GROUP_BYTES`] instead (0: default).
#[doc(hidden)]
pub static TEST_BLOCK_GROUP_BYTES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// A stored hour's blocks located, its files opened ([`Store::hour_blocks`]).
pub struct HourBlocks {
    files: HourFiles,
    /// Index in `files.blocks` of each block id.
    at: HashMap<u32, usize>,
    sigs: Option<File>,
    width: usize,
}
impl HourBlocks {
    /// The plan: the hour's row, its blocks, the blocks file opened.
    pub fn files(&self) -> &HourFiles {
        &self.files
    }
}

/// Plans a stored hour (its row and blocks) in a short read transaction,
/// then opens its blocks file and checks the row did not change meanwhile:
/// the file read is the one of the plan (writers write an hour's files
/// before committing its row and delete them after committing its
/// removal or replacement). `Ok(None)` when the hour is not stored;
/// [`Changed`] after a few attempts. Inside a snapshot, the snapshot is
/// the transaction.
pub fn hour_files(db: &Connection, dir: &Path, hour: i64) -> Result<Option<HourFiles>> {
    for _ in 0..3 {
        let own = db.is_autocommit();
        if own {
            db.execute_batch("BEGIN")?;
        }
        let planned = (|| -> Result<Option<(HourRow, Vec<BlockLoc>)>> {
            let Some(row) = hour_row(db, hour)? else {
                return Ok(None);
            };
            let mut st = db.prepare_cached(
                "SELECT id,offset,length,rows,row_start FROM blocks WHERE hour=?1 ORDER BY id",
            )?;
            let blocks = st
                .query_map([hour], |r| {
                    Ok(BlockLoc {
                        id: r.get(0)?,
                        offset: r.get(1)?,
                        length: r.get(2)?,
                        rows: r.get(3)?,
                        row_start: r.get(4)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Some((row, blocks)))
        })();
        if own {
            let end = db.execute_batch(if planned.is_ok() {
                "COMMIT"
            } else {
                "ROLLBACK"
            });
            end?;
        }
        let Some((row, blocks)) = planned? else {
            return Ok(None);
        };
        ensure!(blocks.len() as u64 == row.blocks, "blocks of hour {hour}");
        let path = dir.join("hours").join(&row.name).join(&row.blocks_file);
        let file = match File::open(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if hour_row(db, hour)?.as_ref() != Some(&row) {
            continue;
        }
        return Ok(Some(HourFiles {
            hour,
            name: row.name.clone(),
            revision: row.revision(),
            row,
            blocks,
            file,
        }));
    }
    Err(Changed.into())
}

/// Syncs a directory: its entries (created, renamed, removed files) survive a
/// power loss.
pub fn sync_dir(dir: &Path) -> Result<()> {
    File::open(dir)
        .and_then(|d| d.sync_all())
        .with_context(|| format!("sync {}", dir.display()))
}

/// Renames `from` (already synced) to `to`, then syncs the directory of `to`:
/// after a power loss, `to` is the new file, never a missing one.
pub fn rename_durable(from: &Path, to: &Path) -> Result<()> {
    std::fs::rename(from, to)?;
    sync_dir(to.parent().context("rename target without directory")?)
}

/// zstd frame of a block, decompressed within `FRAME_LIMIT`.
pub fn decompress_frame(c: &[u8]) -> Result<Vec<u8>> {
    decompress_within(c, FRAME_LIMIT)
}

/// A zstd frame decompressed within `limit` bytes. A frame that records its
/// size (recompressed blocks, `wallets.t2`) is decoded in one call into a
/// buffer of that size: no window buffer, which a streaming decoder would
/// allocate per frame (8 MiB at level 19). Both ways reuse this thread's
/// zstd contexts (`zstd_ctx`); the streaming one keeps its window buffer.
pub fn decompress_within(c: &[u8], limit: u64) -> Result<Vec<u8>> {
    if let Ok(Some(n)) = zstd::zstd_safe::get_frame_content_size(c)
        && n <= limit
    {
        let raw = crate::zstd_ctx::decompress(c, n as usize)?;
        ensure!(raw.len() as u64 == n, "zstd frame size");
        return Ok(raw);
    }
    let raw = crate::zstd_ctx::stream_take(c, limit + 1, 27)?;
    ensure!(raw.len() as u64 <= limit, "block decode limit");
    Ok(raw)
}

/// A requested position past the rows of the block (`Store::block_rows`).
#[derive(Debug)]
pub struct RowOutOfBlock {
    pub position: u32,
    pub rows: u32,
}
impl std::fmt::Display for RowOutOfBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "row {} out of block ({} rows)", self.position, self.rows)
    }
}
impl std::error::Error for RowOutOfBlock {}
pub struct Store {
    dir: PathBuf,
    pub db: Connection,
    /// Inode of `index.sqlite` when opened: a pooled connection is dropped
    /// once the index was replaced (`history2 drop-wallet-tables`).
    pub index_ino: u64,
    pub hours: HashMap<i64, String>,
    // signature bytes per row of each hour (0 = signatures dropped)
    pub widths: HashMap<i64, usize>,
    pub addrs: File,
    /// Files of the last hour read: (hour, blocks file name) → blocks, signatures.
    files: Option<((i64, String), File, Option<File>)>,
    cache: Option<((i64, u32), u32, Vec<Value>)>,
    pub blocks_read: u64,
    /// Copy frames of `wallets.t2` decoded.
    pub wallet_frames_read: u64,
    /// Sealed hours whose wallet rows came from `wallets.t2`.
    pub wallet_file_hours: u64,
    pub compressed_read: u64,
    /// Reads of blocks and signatures issued (a coalesced run counts once;
    /// dictionary words of `addrs.bin` not counted).
    pub block_preads: u64,
}
impl Store {
    pub fn directory(&self) -> &Path {
        &self.dir
    }

    /// Hex of the content revision of a stored hour (see [`content_revision`]).
    pub fn hour_revision(&self, hour: i64) -> Result<String> {
        let row = hour_row(&self.db, hour)?.context("hour")?;
        Ok(row.revision().iter().map(|b| format!("{b:02x}")).collect())
    }
    pub fn address(&self, id: u32) -> Result<String> {
        let mut bytes = [0; 32];
        self.addrs.read_exact_at(&mut bytes, id as u64 * 32)?;
        Ok(bs58::encode(bytes).into_string())
    }
    /// Addresses of global ids `ids`, read overlapped ([`crate::pread::records`]):
    /// one per distinct id, in id order.
    pub fn addresses(&self, ids: &[u32]) -> Result<Vec<(u32, String)>> {
        Ok(crate::pread::records::<32>(&self.addrs, ids)?
            .into_iter()
            .map(|(id, k)| (id, bs58::encode(k).into_string()))
            .collect())
    }
    pub fn open(dir: &Path) -> Result<Store> {
        Self::open_inner(dir, false)
    }

    /// A bounded API request holds this snapshot until the store is dropped.
    /// CLI audits use `open`, statement-level reads: in WAL mode a snapshot
    /// held for long does not block the collector's commits, but keeps its
    /// checkpoints from emptying the WAL (and blocks commits in a store of
    /// the old layout).
    pub fn snapshot(dir: &Path) -> Result<Store> {
        Self::open_inner(dir, true)
    }

    /// Inode of the index file of a store.
    pub fn index_inode(dir: &Path) -> Result<u64> {
        Ok(std::fs::metadata(dir.join("index.sqlite"))?.ino())
    }

    fn open_inner(dir: &Path, snapshot: bool) -> Result<Store> {
        ensure!(dir.join("report.json").exists(), "incomplete THP2 store");
        // The index can be replaced by a rename: the inode is the one opened
        // when it did not change across the open.
        let (db, index_ino) = loop {
            let before = Self::index_inode(dir)?;
            // Read-only; in WAL mode it writes the `-shm` of the index
            // (`index/`, the one directory readers write: `index_file`).
            let db = crate::index_file::open_read(&dir.join("index.sqlite"))?;
            if Self::index_inode(dir)? == before {
                break (db, before);
            }
        };
        // In WAL mode a reader never waits for the collector's commits (only
        // for a recovery or a checkpoint's short locks); a store of the old
        // layout (rollback journal) makes it wait for a commit. API snapshots
        // fail fast (503 storage_busy); CLI tools wait longer.
        db.busy_timeout(std::time::Duration::from_secs(if snapshot {
            5
        } else {
            60
        }))?;
        let report: Value = serde_json::from_slice(&std::fs::read(dir.join("report.json"))?)?;
        ensure!(report["format"] == "THP2", "unsupported THP2 format");
        let version: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        ensure!(
            (MIN_READ_VERSION..=INDEX_VERSION).contains(&version),
            "unsupported THP2 index version {version} (the collector upgrades version 0 at start)"
        );
        if snapshot {
            db.execute_batch("BEGIN")?;
        }
        let mut hours = HashMap::new();
        let mut widths = HashMap::new();
        let mut st = db.prepare("SELECT hour,name,rows,sig_bytes FROM hours")?;
        let mut q = st.query([])?;
        while let Some(r) = q.next()? {
            let (hour, name, rows, sig): (i64, String, u64, u64) =
                (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?);
            let w = if rows == 0 { 0 } else { sig / rows };
            ensure!(
                w <= SIG as u64 && w * rows == sig,
                "signature width of {name}"
            );
            hours.insert(hour, name);
            widths.insert(hour, w as usize);
        }
        drop(q);
        drop(st);
        let addrs = File::open(dir.join("addrs.bin"))?;
        Ok(Store {
            dir: dir.into(),
            db,
            index_ino,
            hours,
            widths,
            addrs,
            files: None,
            cache: None,
            blocks_read: 0,
            wallet_frames_read: 0,
            wallet_file_hours: 0,
            compressed_read: 0,
            block_preads: 0,
        })
    }

    /// A store reused for a new request (a reader's pooled connection) as
    /// [`Store::open`] leaves it: work counters at zero (requests bound
    /// their work by them), no hour's files or block kept from before.
    pub fn begin_request(&mut self) {
        self.files = None;
        self.cache = None;
        self.blocks_read = 0;
        self.wallet_frames_read = 0;
        self.wallet_file_hours = 0;
        self.compressed_read = 0;
        self.block_preads = 0;
    }

    pub fn id(&self, addr: &str) -> Result<Option<u32>> {
        Ok(self
            .db
            .query_row(
                "SELECT id FROM keys WHERE addr=?1",
                [address_key(addr)],
                |r| r.get(0),
            )
            .optional()?)
    }
    /// [`hour_files`] on this store's connection.
    pub fn hour_files(&self, hour: i64) -> Result<Option<HourFiles>> {
        hour_files(&self.db, &self.dir, hour)
    }

    /// The blocks of a stored hour, located in one query ([`hour_files`]),
    /// with its blocks and signatures files opened: what [`Store::read_blocks`]
    /// reads, whatever the index becomes after.
    pub fn hour_blocks(&self, hour: i64) -> Result<HourBlocks> {
        let files = self.hour_files(hour)?.context("hour")?;
        let width = *self.widths.get(&hour).context("hour")?;
        let sigs = match width {
            0 => None,
            _ => Some(File::open(
                self.dir.join("hours").join(&files.name).join("sigs.bin"),
            )?),
        };
        let at = files
            .blocks
            .iter()
            .enumerate()
            .map(|(i, b)| (b.id, i))
            .collect();
        Ok(HourBlocks {
            files,
            at,
            sigs,
            width,
        })
    }

    /// Ends the read snapshot of [`Store::snapshot`] (a no-op without one):
    /// a long job that planned its reads (files opened, locations known)
    /// stops holding the index's shared lock. Queries after it see the
    /// index as it is then.
    pub fn end_snapshot(&self) -> Result<()> {
        if !self.db.is_autocommit() {
            self.db.execute_batch("COMMIT")?;
        }
        Ok(())
    }

    /// `each(id, rows)` of blocks `ids` of `h`, in that order, the rows as
    /// [`Store::block`] gives them. No query: the blocks (and their
    /// signatures) are read [`BLOCK_GROUP_BYTES`] at a time, adjacent ones
    /// with one pread ([`crate::pread::read_batches`]), the next group hinted
    /// to the kernel while one is decoded; the dictionary words of a group in
    /// one batch. Memory: one group, compressed and decompressed.
    pub fn read_blocks(
        &mut self,
        h: &HourBlocks,
        ids: &[u32],
        each: &mut dyn FnMut(u32, &[Value]) -> Result<()>,
    ) -> Result<()> {
        use crate::pread::{Batch, GAP, read_batches, will_need};
        let locs = ids
            .iter()
            .map(|id| {
                let b = h.at.get(id).map(|&i| &h.files.blocks[i]);
                let b = b.with_context(|| format!("block {id} of hour {}", h.files.hour))?;
                ensure!(b.length <= FRAME_LIMIT, "block length");
                Ok(b)
            })
            .collect::<Result<Vec<&BlockLoc>>>()?;
        let w = h.width as u64;
        let limit = match TEST_BLOCK_GROUP_BYTES.load(std::sync::atomic::Ordering::Relaxed) {
            0 => BLOCK_GROUP_BYTES,
            n => n,
        };
        let mut groups: Vec<std::ops::Range<usize>> = Vec::new();
        let (mut start, mut bytes) = (0, 0u64);
        for (i, b) in locs.iter().enumerate() {
            if i > start && bytes + b.length > limit {
                groups.push(start..i);
                (start, bytes) = (i, 0);
            }
            bytes += b.length;
        }
        if start < locs.len() {
            groups.push(start..locs.len());
        }
        let hint = |group: &[&BlockLoc]| {
            for b in group {
                will_need(&h.files.file, b.offset, b.length);
                if let Some(sigs) = &h.sigs {
                    will_need(sigs, u64::from(b.row_start) * w, u64::from(b.rows) * w);
                }
            }
        };
        for (g, range) in groups.iter().enumerate() {
            let group = &locs[range.clone()];
            let blocks: Vec<(u64, u64)> = group.iter().map(|b| (b.offset, b.length)).collect();
            let sig_ranges: Vec<(u64, u64)> = group
                .iter()
                .map(|b| (u64::from(b.row_start) * w, u64::from(b.rows) * w))
                .collect();
            let mut batches = vec![Batch {
                file: &h.files.file,
                ranges: &blocks,
                gap: GAP,
            }];
            if let Some(sigs) = &h.sigs {
                batches.push(Batch {
                    file: sigs,
                    ranges: &sig_ranges,
                    gap: GAP,
                });
            }
            let read = read_batches(&batches)?;
            self.block_preads += read.iter().map(|r| r.runs() as u64).sum::<u64>();
            if let Some(next) = groups.get(g + 1) {
                hint(&locs[next.clone()]);
            }
            let raws = (0..group.len())
                .map(|k| decompress_frame(read[0].get(k)))
                .collect::<Result<Vec<_>>>()?;
            let ids: Vec<u32> = raws
                .iter()
                .filter_map(|raw| packed2::external_ids(raw).ok())
                .flatten()
                .collect();
            let resolve = Self::resolver(&self.addrs, &ids);
            for (k, b) in group.iter().enumerate() {
                let s: &[u8] = match read.get(1) {
                    Some(sigs) => sigs.get(k),
                    None => &[],
                };
                let decoded = packed2::decode_with(&raws[k], &resolve)?;
                ensure!(decoded.len() == b.rows as usize, "block rows");
                let w = h.width;
                let v = decoded
                    .into_iter()
                    .enumerate()
                    .map(|(i, r)| expand_stored(r, &s[i * w..(i + 1) * w]))
                    .collect::<Result<Vec<_>>>()?;
                self.blocks_read += 1;
                self.compressed_read += b.length + s.len() as u64;
                each(b.id, &v)?;
            }
        }
        Ok(())
    }

    /// Compressed frame of a block, decompressed: (rows, row_start, raw, compressed length).
    fn frame(&mut self, hour: i64, id: u32) -> Result<(u32, u32, Vec<u8>, u64)> {
        let (offset, length, rows, row_start, file): (u64, u64, u32, u32, String) = self.db.query_row(
            "SELECT b.offset,b.length,b.rows,b.row_start,h.blocks_file FROM blocks b JOIN hours h ON h.hour=b.hour WHERE b.hour=?1 AND b.id=?2",
            params![hour, id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )?;
        ensure!(length <= FRAME_LIMIT, "block length");
        self.open_files(hour, file)?;
        self.block_preads += 1;
        let mut c = vec![0; length as usize];
        self.files
            .as_ref()
            .unwrap()
            .1
            .read_exact_at(&mut c, offset)?;
        Ok((rows, row_start, decompress_frame(&c)?, length))
    }
    /// Opens (or keeps) the blocks file `file` and the signatures of `hour`.
    fn open_files(&mut self, hour: i64, file: String) -> Result<()> {
        let key = (hour, file);
        if self.files.as_ref().is_none_or(|f| f.0 != key) {
            let h = self
                .dir
                .join("hours")
                .join(self.hours.get(&hour).context("hour")?);
            let blocks = File::open(h.join(&key.1))?;
            let sigs = match self.widths[&hour] {
                0 => None,
                _ => Some(File::open(h.join("sigs.bin"))?),
            };
            self.files = Some((key, blocks, sigs));
        }
        Ok(())
    }
    fn sigs(&self) -> Option<&File> {
        self.files.as_ref().and_then(|f| f.2.as_ref())
    }
    /// The global words of frame `raw`, fetched in one overlapped batch, as
    /// the resolver of `decode_with`. A word the batch could not read (bad
    /// frame, id past `addrs.bin`) is read alone when asked for, as before.
    fn external<'f>(addrs: &'f File, raw: &[u8]) -> Result<impl Fn(u32) -> Result<String> + 'f> {
        let ids = packed2::external_ids(raw).unwrap_or_default();
        Ok(Self::resolver(addrs, &ids))
    }
    /// Words `ids` fetched in one overlapped batch, as the resolver of
    /// `decode_with`; a word the batch could not read (id past `addrs.bin`)
    /// is read alone when asked for.
    fn resolver<'f>(addrs: &'f File, ids: &[u32]) -> impl Fn(u32) -> Result<String> + use<'f> {
        let known: HashMap<u32, String> = crate::pread::records::<32>(addrs, ids)
            .map(|v| {
                v.into_iter()
                    .map(|(id, k)| (id, bs58::encode(k).into_string()))
                    .collect()
            })
            .unwrap_or_default();
        move |id| match known.get(&id) {
            Some(s) => Ok(s.clone()),
            None => {
                let mut k = [0u8; 32];
                addrs.read_exact_at(&mut k, id as u64 * 32)?;
                Ok(bs58::encode(k).into_string())
            }
        }
    }
    /// Expanded rows of one block (row_start of the block returned too).
    pub fn block(&mut self, hour: i64, id: u32) -> Result<(u32, &[Value])> {
        if self.cache.as_ref().map(|c| c.0) != Some((hour, id)) {
            let (rows, row_start, raw, length) = self.frame(hour, id)?;
            let w = self.widths[&hour];
            let mut s = vec![0; rows as usize * w];
            if let Some(sigs) = self.sigs() {
                sigs.read_exact_at(&mut s, row_start as u64 * w as u64)?;
                self.block_preads += 1;
            }
            let decoded = packed2::decode_with(&raw, &Self::external(&self.addrs, &raw)?)?;
            ensure!(decoded.len() == rows as usize, "block rows");
            let v = decoded
                .into_iter()
                .enumerate()
                .map(|(k, r)| expand_stored(r, &s[k * w..(k + 1) * w]))
                .collect::<Result<Vec<_>>>()?;
            self.blocks_read += 1;
            self.compressed_read += length + s.len() as u64;
            self.cache = Some(((hour, id), row_start, v));
        }
        let c = self.cache.as_ref().unwrap();
        Ok((c.1, &c.2))
    }
    /// Expanded rows `positions` of one block, in that order (duplicates allowed),
    /// equal to `block(hour, id)?.1[p]`: one decompression, and values,
    /// dictionary words, signatures and expansion only for these rows. Served
    /// from the `block` cache when it holds this block; never fills it.
    pub fn block_rows(&mut self, hour: i64, id: u32, positions: &[u32]) -> Result<Vec<Value>> {
        if let Some(c) = self.cache.as_ref().filter(|c| c.0 == (hour, id)) {
            return positions
                .iter()
                .map(|&p| {
                    c.2.get(p as usize).cloned().ok_or_else(|| {
                        RowOutOfBlock {
                            position: p,
                            rows: c.2.len() as u32,
                        }
                        .into()
                    })
                })
                .collect();
        }
        let (rows, row_start, raw, length) = self.frame(hour, id)?;
        if let Some(&p) = positions.iter().find(|p| **p >= rows) {
            return Err(RowOutOfBlock { position: p, rows }.into());
        }
        ensure!(packed2::row_count(&raw)? == rows as usize, "block rows");
        let decoded = packed2::decode_rows(&raw, positions, &Self::external(&self.addrs, &raw)?)?;
        let w = self.widths[&hour];
        let mut s = vec![0; w];
        let v = decoded
            .into_iter()
            .zip(positions)
            .map(|(r, &p)| {
                if let Some(sigs) = self.sigs() {
                    sigs.read_exact_at(&mut s, (row_start as u64 + p as u64) * w as u64)?;
                }
                expand_stored(r, &s)
            })
            .collect::<Result<Vec<_>>>()?;
        self.blocks_read += 1;
        self.compressed_read += length + (positions.len() * w) as u64;
        Ok(v)
    }
    /// Rows of a wallet in a sealed hour, from the hour's `wallets.t2`, in
    /// provider line order (rows without line first): `each((blk, pos),
    /// expanded row)` for each row where `key` (dictionary id `id`) trades,
    /// with its signature as `block` restores it, until `each` returns true.
    /// With `from_line`, rows before that line (and rows without line) are
    /// skipped: a page starts at its cursor. Rows whose timestamp is outside
    /// `window` (ms) are skipped without being decoded. An active wallet's rows come from
    /// its copy, another wallet's from their blocks (`block_rows`), decoded by
    /// groups of [`WALLET_ROWS_STEP`] rows. `Ok(false)`: the hour has no wallet
    /// file at its current revision; the caller scans its blocks.
    pub fn wallet_rows(
        &mut self,
        hour: i64,
        id: u32,
        key: &str,
        window: (i64, i64),
        from_line: Option<u64>,
        each: &mut dyn FnMut((u32, u32), &Value) -> bool,
    ) -> Result<bool> {
        let Some(row) = hour_row(&self.db, hour)? else {
            return Ok(true);
        };
        let path = self
            .dir
            .join("hours")
            .join(&row.name)
            .join(wallet_file::NAME);
        let wf = match WalletFile::open(&path) {
            Ok(f) if f.revision() == &row.revision() => f,
            Ok(_) => return Ok(false),
            Err(e) if wallet_file::not_found(&e) => return Ok(false),
            Err(e) => return Err(e),
        };
        self.wallet_file_hours += 1;
        let Some(p) = wf.lookup(id)? else {
            return Ok(true);
        };
        // Entries are in line order already.
        let order: Vec<usize> = (0..p.entries.len())
            .filter(|&i| from_line.is_none_or(|f| p.lines[i].is_some_and(|l| l >= f)))
            .filter(|&i| p.in_window(i, hour, window.0, window.1))
            .collect();
        if p.copy.is_some() {
            self.open_files(hour, row.blocks_file.clone())?;
        }
        let w = self.widths[&hour];
        let mut frames: HashMap<u32, Vec<u8>> = HashMap::new();
        for step in order.chunks(WALLET_ROWS_STEP) {
            // Decoded by frame or block, then visited in line order.
            let mut rows: HashMap<usize, Value> = HashMap::with_capacity(step.len());
            let mut by_group: Vec<(u32, u32, usize)> = step
                .iter()
                .map(|&i| match p.copied(i) {
                    Some((frame, pos)) => (frame, pos, i),
                    None => (p.entries[i].0, p.entries[i].1, i),
                })
                .collect();
            by_group.sort_unstable();
            for group in by_group.chunk_by(|a, b| a.0 == b.0) {
                let positions: Vec<u32> = group.iter().map(|g| g.1).collect();
                let decoded = if p.copy.is_some() {
                    if !frames.contains_key(&group[0].0) {
                        frames.clear();
                        frames.insert(group[0].0, wf.frame(group[0].0)?);
                        self.wallet_frames_read += 1;
                    }
                    let raw = &frames[&group[0].0];
                    let decoded =
                        packed2::decode_rows(raw, &positions, &Self::external(&self.addrs, raw)?)?;
                    let mut v = Vec::with_capacity(group.len());
                    for (r, g) in decoded.into_iter().zip(group) {
                        let sig = self.signature(hour, p.entries[g.2], w)?;
                        v.push(expand_stored(r, &sig)?);
                    }
                    v
                } else {
                    self.block_rows(hour, group[0].0, &positions)?
                };
                for (r, g) in decoded.into_iter().zip(group) {
                    rows.insert(g.2, r);
                }
            }
            for &i in step {
                let r = &rows[&i];
                ensure!(
                    wallet_file::traders(r).contains(&key),
                    "wallets.t2 out of sync with blocks (hour {hour}, row {:?})",
                    p.entries[i]
                );
                if each(p.entries[i], r) {
                    return Ok(true);
                }
            }
        }
        Ok(true)
    }

    /// Stored signature bytes of row `pos` of block `blk` (empty without sidecar).
    fn signature(&mut self, hour: i64, (blk, pos): (u32, u32), w: usize) -> Result<Vec<u8>> {
        let mut s = vec![0; w];
        if let Some(sigs) = self.sigs() {
            let row_start: u64 = self
                .db
                .prepare_cached("SELECT row_start FROM blocks WHERE hour=?1 AND id=?2")?
                .query_row(params![hour, blk], |r| r.get(0))?;
            sigs.read_exact_at(&mut s, (row_start + pos as u64) * w as u64)?;
        }
        Ok(s)
    }

    /// Token rows of a mint over days `[since_day, until_day]`, in provider
    /// order (day, hour): `(day, column)`, read in one read transaction
    /// whatever the layout. A row of an hour not published in `hours`
    /// (written ahead of its hour, see `append_hour`) is left out.
    pub fn token_days(
        &self,
        mint: u32,
        col: TokenCol,
        since_day: i64,
        until_day: i64,
    ) -> Result<Vec<(i64, Vec<u8>)>> {
        in_read_tx(&self.db, || {
            let layout = TokenLayout::of(&self.db)?;
            let mut st = self.db.prepare_cached(&format!(
                "SELECT day,hod,{} FROM {} WHERE mint=?1 AND day>=?2 AND day<=?3 ORDER BY day, hod",
                col.name(),
                layout.source(col)
            ))?;
            let mut v = Vec::new();
            let mut q = st.query(params![mint, since_day, until_day])?;
            while let Some(r) = q.next()? {
                let (day, hod): (i64, i64) = (r.get(0)?, r.get(1)?);
                if self.published(day, hod) {
                    v.push((day, r.get(2)?));
                }
            }
            Ok(v)
        })
    }

    /// Whether a `token_days` row is visible: a whole day (`hod = -1`), or
    /// an hour present in `hours`.
    pub fn published(&self, day: i64, hod: i64) -> bool {
        hod < 0 || self.hours.contains_key(&(day * 24 + hod))
    }
}

pub fn parse_entries(blob: &[u8], width: usize) -> Result<Vec<Vec<u64>>> {
    let mut c = Cursor { data: blob };
    let mut v = Vec::new();
    while !c.data.is_empty() {
        let mut e = Vec::with_capacity(width);
        for _ in 0..width {
            e.push(c.uint()? as u64);
        }
        v.push(e);
    }
    Ok(v)
}
pub fn hour_id(name: &str) -> Result<i64> {
    // YYYY-MM-DD-HH -> hours since Unix epoch (days_from_civil).
    let p: Vec<i64> = name
        .split('-')
        .map(|x| x.parse())
        .collect::<Result<_, _>>()?;
    ensure!(p.len() == 4, "hour name {name}");
    let (y, m, d) = (if p[1] <= 2 { p[0] - 1 } else { p[0] }, p[1], p[2]);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Ok((era * 146097 + doe - 719468) * 24 + p[3])
}

pub fn hour_name(ms: i64) -> String {
    // Inverse of hour_id: civil_from_days.
    let h = ms.div_euclid(3_600_000);
    let z = h.div_euclid(24) + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}-{:02}", h.rem_euclid(24))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::OpenFlags;

    /// Index version 0 as stores were created before THP2 storage v2.
    const SCHEMA_V0: &str = "CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE hours(hour INTEGER PRIMARY KEY, name TEXT NOT NULL, rows INTEGER NOT NULL, blocks INTEGER NOT NULL, data_bytes INTEGER NOT NULL, sig_bytes INTEGER NOT NULL, receipt TEXT NOT NULL);
CREATE TABLE blocks(hour INTEGER NOT NULL, id INTEGER NOT NULL, offset INTEGER NOT NULL, length INTEGER NOT NULL, rows INTEGER NOT NULL, row_start INTEGER NOT NULL, PRIMARY KEY(hour,id)) WITHOUT ROWID;
CREATE TABLE keys(addr BLOB PRIMARY KEY, id INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE token_days(mint INTEGER NOT NULL, day INTEGER NOT NULL, blocks BLOB NOT NULL, curves BLOB NOT NULL, PRIMARY KEY(mint,day)) WITHOUT ROWID;
CREATE TABLE wallet_days(wallet INTEGER NOT NULL, day INTEGER NOT NULL, postings BLOB NOT NULL, PRIMARY KEY(wallet,day)) WITHOUT ROWID;
CREATE INDEX token_days_day ON token_days(day);";

    #[test]
    fn a_version_0_index_is_upgraded_in_place() -> Result<()> {
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("report.json"), r#"{"format":"THP2"}"#)?;
        std::fs::write(dir.path().join("addrs.bin"), [])?;
        let db = Connection::open(dir.path().join("index.sqlite"))?;
        db.execute_batch(SCHEMA_V0)?;
        db.execute(
            "INSERT INTO hours VALUES(480000,'2024-10-04-00',1,1,10,0,'r')",
            [],
        )?;
        db.execute(
            "INSERT INTO token_days VALUES(7,20000,x'00000001',x'0102')",
            [],
        )?;
        db.execute("INSERT INTO wallet_days VALUES(1,20000,x'00')", [])?;
        // Readers refuse it until the writer upgrades it.
        assert!(Store::open(dir.path()).is_err());
        let before = hour_row(&db, 480000).is_err();
        assert!(before, "no blocks_file column yet");
        migrate_index(&db)?;
        migrate_index(&db)?; // idempotent
        let v: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        assert_eq!(v, INDEX_VERSION);
        let row = hour_row(&db, 480000)?.unwrap();
        assert_eq!(row.blocks_file, "blocks.t2");
        // Version 1 rows, in `token_days_v1` until the split moves them.
        assert_eq!(TokenLayout::of(&db)?, TokenLayout::Splitting);
        let hod: i64 = db.query_row("SELECT hod FROM token_days_v1", [], |r| r.get(0))?;
        assert_eq!(hod, -1);
        let s = Store::open(dir.path())?;
        let read = |s: &Store| -> Result<_> {
            Ok((
                s.token_days(7, TokenCol::Blocks, 19999, 20001)?,
                s.token_days(7, TokenCol::Curves, 19999, 20001)?,
            ))
        };
        let want = (vec![(20000, vec![0, 0, 0, 1])], vec![(20000, vec![1, 2])]);
        assert_eq!(read(&s)?, want);
        while !split_step(&db, 1, 1)?.done {}
        assert_eq!(TokenLayout::of(&db)?, TokenLayout::Split);
        assert_eq!(read(&s)?, want);
        let index = |name: &str| -> Result<bool> {
            Ok(db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name=?1)",
                [name],
                |r| r.get(0),
            )?)
        };
        assert!(index("token_blocks_day")?);
        assert!(!index("token_days_day")?, "dropped with token_days_v1");
        // The old wallet tables stay until drop-wallet-tables.
        let n: i64 = db.query_row("SELECT count(*) FROM wallet_days", [], |r| r.get(0))?;
        assert_eq!(n, 1);
        Ok(())
    }

    /// Index version 1 as stores were created before the token rows split.
    const SCHEMA_V1: &str = "PRAGMA user_version=1;
CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE hours(hour INTEGER PRIMARY KEY, name TEXT NOT NULL, rows INTEGER NOT NULL, blocks INTEGER NOT NULL, data_bytes INTEGER NOT NULL, sig_bytes INTEGER NOT NULL, receipt TEXT NOT NULL, blocks_file TEXT NOT NULL DEFAULT 'blocks.t2');
CREATE TABLE blocks(hour INTEGER NOT NULL, id INTEGER NOT NULL, offset INTEGER NOT NULL, length INTEGER NOT NULL, rows INTEGER NOT NULL, row_start INTEGER NOT NULL, PRIMARY KEY(hour,id)) WITHOUT ROWID;
CREATE TABLE keys(addr BLOB PRIMARY KEY, id INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE token_days(mint INTEGER NOT NULL, day INTEGER NOT NULL, hod INTEGER NOT NULL, blocks BLOB NOT NULL, curves BLOB NOT NULL, PRIMARY KEY(mint,day,hod)) WITHOUT ROWID;
CREATE INDEX token_days_day ON token_days(day);";

    const DAY: i64 = 20_000;

    /// A store directory with an index made by `schema`, its hours of days
    /// `DAY` and `DAY + 1` published except hour 5 of `DAY + 1`.
    fn store(schema: &str) -> Result<(tempfile::TempDir, Connection)> {
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("report.json"), r#"{"format":"THP2"}"#)?;
        std::fs::write(dir.path().join("addrs.bin"), [])?;
        let db = Connection::open(dir.path().join("index.sqlite"))?;
        db.execute_batch(schema)?;
        for h in (DAY * 24..(DAY + 2) * 24).filter(|h| *h != (DAY + 1) * 24 + 5) {
            // As writers of these versions insert (no row stats).
            db.execute(
                "INSERT INTO hours(hour,name,rows,blocks,data_bytes,sig_bytes,receipt) VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![h, hour_name(h * 3_600_000), 0, 0, 0, 0, "r"],
            )?;
        }
        Ok((dir, db))
    }

    /// Token rows of mints 1..=6 over two days: hour rows, a whole day,
    /// a row of the unpublished hour, curves of every size class (inline,
    /// overflow pages, empty).
    fn rows() -> Vec<(TokenKey, Vec<u8>, Vec<u8>)> {
        let mut v = Vec::new();
        for mint in 1..=6u32 {
            for day in [DAY, DAY + 1] {
                let hods: Vec<i64> = match mint {
                    1 => vec![-1],
                    _ => (0..24).filter(|h| (h + mint as i64) % 3 != 0).collect(),
                };
                for hod in hods {
                    let n = (mint as usize * 37 + (hod + 1) as usize * 311) % 9_000;
                    let curves = vec![(mint as u8) ^ (hod as u8); if mint == 6 { 0 } else { n }];
                    let blocks = vec![hod as u8, mint as u8, day as u8];
                    v.push(((mint, day, hod), blocks, curves));
                }
            }
        }
        v
    }

    /// `mint, day, hod, blocks, curves`.
    type DayRow = (u32, i64, i64, Vec<u8>, Vec<u8>);

    /// Everything readers read of the token rows: per mint, both columns
    /// (`Store::token_days`); market-wide, the rows of each day (volume
    /// search) and each row's curves by key.
    #[derive(Debug, PartialEq, Eq)]
    struct Reads {
        blocks: Vec<Vec<(i64, Vec<u8>)>>,
        curves: Vec<Vec<(i64, Vec<u8>)>>,
        days: Vec<DayRow>,
        by_key: Vec<Option<Vec<u8>>>,
    }

    fn reads(dir: &Path) -> Result<Reads> {
        let s = Store::snapshot(dir)?;
        let layout = TokenLayout::of(&s.db)?;
        let mut r = Reads {
            blocks: Vec::new(),
            curves: Vec::new(),
            days: Vec::new(),
            by_key: Vec::new(),
        };
        for mint in 0..=7 {
            r.blocks
                .push(s.token_days(mint, TokenCol::Blocks, DAY - 1, DAY + 1)?);
            r.curves
                .push(s.token_days(mint, TokenCol::Curves, DAY, DAY + 3)?);
        }
        let mut st = s.db.prepare(&format!(
            "SELECT mint,day,hod,blocks,curves FROM {} WHERE day>=?1 AND day<=?2",
            layout.rows()
        ))?;
        r.days = st
            .query_map([DAY, DAY + 1], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect::<Result<_, _>>()?;
        r.days.sort();
        let mut st = s.db.prepare(&format!(
            "SELECT curves FROM {} WHERE mint=?1 AND day=?2 AND hod=?3",
            layout.curves()
        ))?;
        for ((m, d, h), _, _) in rows() {
            r.by_key
                .push(st.query_row(params![m, d, h], |r| r.get(0)).optional()?);
        }
        Ok(r)
    }

    fn count(db: &Connection, table: &str) -> Result<i64> {
        Ok(db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?)
    }

    #[test]
    fn a_fresh_index_keeps_blocks_and_curves_apart() -> Result<()> {
        let (dir, db) = store(SCHEMA)?;
        assert_eq!(TokenLayout::of(&db)?, TokenLayout::Split);
        for (k, b, c) in rows() {
            put_token_row(&db, TokenLayout::Split, k, &b, &c)?;
        }
        let r = reads(dir.path())?;
        // Mint 1's whole days, mint 2's hours but the unpublished one.
        assert_eq!(
            r.blocks[1],
            vec![(DAY, vec![255, 1, 32]), (DAY + 1, vec![255, 1, 33])]
        );
        let want: Vec<i64> = rows()
            .iter()
            .filter(|((m, d, h), _, _)| *m == 2 && !(*d == DAY + 1 && *h == 5))
            .map(|((_, d, _), _, _)| *d)
            .collect();
        assert_eq!(r.curves[2].iter().map(|x| x.0).collect::<Vec<_>>(), want);
        assert_eq!(r.days.len(), rows().len());
        assert!(r.by_key.iter().all(Option::is_some));
        assert_eq!(count(&db, "token_blocks")?, count(&db, "token_curves")?);
        Ok(())
    }

    #[test]
    fn a_version_1_index_reads_the_same_before_during_and_after_its_split() -> Result<()> {
        let (dir, db) = store(SCHEMA_V1)?;
        for (k, b, c) in rows() {
            put_token_row(&db, TokenLayout::Inline, k, &b, &c)?;
        }
        // New readers read a version 1 index (they are deployed first).
        let want = reads(dir.path())?;
        assert_eq!(want.days.len(), rows().len());
        // A reader of the old layout fails instead of reading part of the rows.
        let old = Connection::open_with_flags(
            dir.path().join("index.sqlite"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let stale = "SELECT count(*) FROM token_days WHERE mint=2";
        assert!(old.query_row(stale, [], |r| r.get::<_, i64>(0))? > 0);
        migrate_index(&db)?;
        assert_eq!(TokenLayout::of(&db)?, TokenLayout::Splitting);
        assert!(old.query_row(stale, [], |r| r.get::<_, i64>(0)).is_err());
        assert_eq!(reads(dir.path())?, want);
        // Small batches; after each commit, every key is in one place and
        // every read is the same.
        let total = rows().len() as i64;
        let mut batches = 0;
        loop {
            let b = split_step(&db, 7, 20_000)?;
            if b.done {
                break;
            }
            assert!(b.rows >= 1 && b.rows <= 7);
            batches += 1;
            let (moved, left) = (count(&db, "token_blocks")?, count(&db, "token_days_v1")?);
            assert_eq!(moved + left, total);
            assert_eq!(count(&db, "token_curves")?, moved);
            let both: i64 = db.query_row(
                "SELECT count(*) FROM token_blocks b JOIN token_days_v1 o USING(mint,day,hod)",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(both, 0);
            assert_eq!(reads(dir.path())?, want, "after batch {batches}");
        }
        assert!(batches >= total / 7, "{batches} batches");
        assert_eq!(TokenLayout::of(&db)?, TokenLayout::Split);
        assert_eq!(reads(dir.path())?, want);
        assert_eq!(
            split_step(&db, 7, 20_000)?,
            SplitBatch {
                done: true,
                ..Default::default()
            }
        );
        Ok(())
    }

    #[test]
    fn rows_written_during_the_split_win_over_the_old_ones() -> Result<()> {
        let (dir, db) = store(SCHEMA_V1)?;
        for (k, b, c) in rows() {
            put_token_row(&db, TokenLayout::Inline, k, &b, &c)?;
        }
        migrate_index(&db)?;
        split_step(&db, 10, u64::MAX)?;
        // A rewrite of a row not moved yet (mint 5), and of a moved one (mint 1).
        let layout = TokenLayout::of(&db)?;
        let moved: i64 = db.query_row(
            "SELECT count(*) FROM token_blocks WHERE mint IN (1, 5)",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(moved, 2, "mint 1 moved, mint 5 not");
        put_token_row(&db, layout, (5, DAY, 0), b"new", b"curves5")?;
        put_token_row(&db, layout, (1, DAY, -1), b"one", b"curves1")?;
        set_token_blocks(&db, layout, (5, DAY, 2), b"cut")?;
        set_token_blocks(&db, layout, (1, DAY + 1, -1), b"cut1")?;
        let check = || -> Result<()> {
            let s = Store::open(dir.path())?;
            let b5 = s.token_days(5, TokenCol::Blocks, DAY, DAY)?;
            assert_eq!(b5[0].1, b"new");
            assert_eq!(b5[1].1, b"cut");
            assert_eq!(
                s.token_days(5, TokenCol::Curves, DAY, DAY)?[0].1,
                b"curves5"
            );
            assert_eq!(
                s.token_days(1, TokenCol::Blocks, DAY, DAY + 1)?,
                vec![(DAY, b"one".to_vec()), (DAY + 1, b"cut1".to_vec())]
            );
            assert_eq!(
                s.token_days(1, TokenCol::Curves, DAY, DAY)?[0].1,
                b"curves1"
            );
            Ok(())
        };
        check()?;
        while !split_step(&db, 10, u64::MAX)?.done {}
        check()?;
        assert_eq!(count(&db, "token_blocks")?, rows().len() as i64);
        Ok(())
    }

    #[test]
    fn deleting_token_rows_removes_their_curves_in_every_layout() -> Result<()> {
        for (schema, split) in [(SCHEMA, None), (SCHEMA_V1, None), (SCHEMA_V1, Some(40))] {
            let (dir, db) = store(schema)?;
            let layout = TokenLayout::of(&db)?;
            for (k, b, c) in rows() {
                put_token_row(&db, layout, k, &b, &c)?;
            }
            if let Some(n) = split {
                migrate_index(&db)?;
                split_step(&db, n, u64::MAX)?;
                assert_eq!(TokenLayout::of(&db)?, TokenLayout::Splitting);
            }
            // An hour, then (by batches of 4) a whole day.
            delete_token_rows(&db, "day=?1 AND hod=?2", params![DAY + 1, 4], 1000)?;
            while delete_token_rows(&db, "day < ?1", [DAY + 1], 4)? > 0 {}
            let left = |db: &Connection| -> Result<Vec<TokenKey>> {
                let layout = TokenLayout::of(db)?;
                let mut keys = Vec::new();
                for src in [layout.blocks(), layout.curves()] {
                    let mut st =
                        db.prepare(&format!("SELECT mint,day,hod FROM {src} ORDER BY 1,2,3"))?;
                    keys.push(
                        st.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                            .collect::<Result<Vec<TokenKey>, _>>()?,
                    );
                }
                assert_eq!(
                    keys[0], keys[1],
                    "curves without blocks or blocks without curves"
                );
                Ok(keys.pop().unwrap())
            };
            let want: Vec<TokenKey> = rows()
                .into_iter()
                .map(|x| x.0)
                .filter(|(_, d, h)| *d == DAY + 1 && *h != 4)
                .collect();
            assert_eq!(left(&db)?, want);
            if split.is_some() {
                while !split_step(&db, 7, u64::MAX)?.done {}
                assert_eq!(left(&db)?, want);
            }
            drop(dir);
        }
        Ok(())
    }

    /// Readers' queries use the primary keys and day indexes in every layout:
    /// no scan of a token table.
    #[test]
    fn token_reads_never_scan_a_token_table() -> Result<()> {
        let (_dir, db) = store(SCHEMA_V1)?;
        let mut layouts = vec![(TokenLayout::Inline, db)];
        let (_dir2, db2) = store(SCHEMA_V1)?;
        migrate_index(&db2)?;
        layouts.push((TokenLayout::Splitting, db2));
        let (_dir3, db3) = store(SCHEMA)?;
        layouts.push((TokenLayout::Split, db3));
        for (layout, db) in &layouts {
            assert_eq!(TokenLayout::of(db)?, *layout);
            let queries = [
                format!(
                    "SELECT day,hod,blocks FROM {} WHERE mint=?1 AND day>=?2 AND day<=?3 ORDER BY day, hod",
                    layout.blocks()
                ),
                format!(
                    "SELECT day,hod,curves FROM {} WHERE mint=?1 AND day>=?2 AND day<=?3 ORDER BY day, hod",
                    layout.curves()
                ),
                format!(
                    "SELECT blocks FROM {} WHERE mint=?1 AND day=?2 AND hod IN (-1, ?3)",
                    layout.blocks()
                ),
                format!(
                    "SELECT curves FROM {} WHERE mint=?1 AND day=?2 AND hod=?3",
                    layout.curves()
                ),
                format!(
                    "SELECT mint,day,hod,blocks FROM {} WHERE day>=?1 AND day<=?2",
                    layout.blocks()
                ),
                format!(
                    "SELECT mint,day,hod,curves FROM {} WHERE day>=?1 AND day<=?2",
                    layout.rows()
                ),
                format!(
                    "SELECT mint,day,hod FROM {} WHERE day=?1 AND hod=?2 LIMIT 500",
                    layout.blocks()
                ),
                format!(
                    "SELECT mint,day,hod FROM {} WHERE day < ?1 LIMIT 500",
                    layout.blocks()
                ),
            ];
            for q in &queries {
                let n = q.matches('?').count();
                let mut st = db.prepare(&format!("EXPLAIN QUERY PLAN {q}"))?;
                let plan: Vec<String> = st
                    .query_map(rusqlite::params_from_iter(vec![1i64; n]), |r| r.get(3))?
                    .collect::<Result<_, _>>()?;
                if std::env::var_os("THP2_PRINT_PLANS").is_some() {
                    eprintln!("{layout:?}: {q}\n  {plan:?}");
                }
                assert!(
                    !plan.iter().any(|p| p.starts_with("SCAN")),
                    "{layout:?}: {q}: {plan:?}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn content_revision_ignores_the_physical_layout() {
        let a = content_revision("2026-11-07-00", 10, 2, "r");
        assert_eq!(a, content_revision("2026-11-07-00", 10, 2, "r"));
        assert_ne!(a, content_revision("2026-11-07-00", 10, 2, "repaired"));
        assert_ne!(a, content_revision("2026-11-07-00", 10, 3, "r"));
    }
}
