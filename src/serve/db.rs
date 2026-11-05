//! Base de service (SQLite WAL) : opérations, finalité, agrégats, couverture.
//!
//! Un seul écrivain (verrou fichier exclusif), lecteurs multiples en WAL.
//! Chaque lot d'écriture est une transaction : un crash laisse soit l'état
//! précédent, soit l'état suivant, jamais un mélange.
use super::ops::{Op, Origin, RowOutcome, row_ops, sql_enum};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, params};
use serde_json::Value;
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

/// Version du schéma.
pub const SCHEMA_VERSION: i64 = 3;

const MIGRATIONS: &[&str] = &[
    // v1
    "CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
     CREATE TABLE operations(
       op_id BLOB PRIMARY KEY, mint TEXT NOT NULL, pool_id TEXT NOT NULL, protocol TEXT NOT NULL,
       quote_mint TEXT NOT NULL, trader TEXT, side INTEGER NOT NULL,
       token_raw INTEGER NOT NULL, quote_raw INTEGER NOT NULL,
       decimals INTEGER NOT NULL, quote_decimals INTEGER NOT NULL,
       ts_ms INTEGER NOT NULL, slot INTEGER NOT NULL, op_index INTEGER NOT NULL, ops_in_row INTEGER NOT NULL,
       signature TEXT NOT NULL, provider_line INTEGER, received_ms INTEGER,
       price TEXT, price_sol TEXT, price_usd TEXT, quote_price_usd TEXT, usd_micro INTEGER,
       origin INTEGER NOT NULL, ingested_ms INTEGER NOT NULL,
       finality INTEGER NOT NULL DEFAULT 0,
       tx_index INTEGER, event_index INTEGER, ord INTEGER UNIQUE,
       pub_seq INTEGER UNIQUE, published_ms INTEGER, cum_quote_after INTEGER);
     CREATE INDEX op_pending ON operations(slot) WHERE finality=0;
     CREATE INDEX op_mint ON operations(mint, ord) WHERE pub_seq IS NOT NULL;
     CREATE INDEX op_trader ON operations(trader, side, ord) WHERE pub_seq IS NOT NULL;
     CREATE INDEX op_ts ON operations(ts_ms);
     CREATE TABLE canonical_trades(
       slot INTEGER NOT NULL, event_index INTEGER NOT NULL, tx_index INTEGER NOT NULL,
       signature TEXT NOT NULL, mint TEXT NOT NULL, buy INTEGER NOT NULL,
       base_raw INTEGER NOT NULL, quote_raw INTEGER NOT NULL, op_id BLOB,
       PRIMARY KEY(slot, tx_index, event_index)) WITHOUT ROWID;
     CREATE INDEX ct_sig ON canonical_trades(signature);
     CREATE TABLE slot_proofs(slot INTEGER PRIMARY KEY, block_hash TEXT, parent_hash TEXT,
       status INTEGER NOT NULL, trades INTEGER NOT NULL, checked_ms INTEGER NOT NULL);
     CREATE TABLE minute_volume(mint TEXT NOT NULL, quote_mint TEXT NOT NULL, minute INTEGER NOT NULL,
       buy_raw INTEGER NOT NULL, sell_raw INTEGER NOT NULL, buys INTEGER NOT NULL, sells INTEGER NOT NULL,
       buy_usd_micro INTEGER NOT NULL, sell_usd_micro INTEGER NOT NULL, usd_missing INTEGER NOT NULL,
       PRIMARY KEY(mint, quote_mint, minute)) WITHOUT ROWID;
     CREATE INDEX mv_minute ON minute_volume(quote_mint, minute);
     CREATE TABLE token_totals(mint TEXT NOT NULL, quote_mint TEXT NOT NULL,
       buy_raw INTEGER NOT NULL, sell_raw INTEGER NOT NULL, buys INTEGER NOT NULL, sells INTEGER NOT NULL,
       PRIMARY KEY(mint, quote_mint)) WITHOUT ROWID;
     CREATE TABLE token_coverage(mint TEXT PRIMARY KEY, created_ms INTEGER, created_slot INTEGER,
       complete INTEGER NOT NULL, reason TEXT);
     CREATE TABLE gaps(from_ms INTEGER NOT NULL, to_ms INTEGER NOT NULL, reason TEXT NOT NULL, source TEXT NOT NULL,
       UNIQUE(from_ms, to_ms, source));
     CREATE TABLE sources(name TEXT PRIMARY KEY, position INTEGER NOT NULL);",
    "ALTER TABLE canonical_trades ADD COLUMN quote_mint TEXT;
     ALTER TABLE canonical_trades ADD COLUMN base_decimals INTEGER;
     ALTER TABLE canonical_trades ADD COLUMN quote_decimals INTEGER;
     ALTER TABLE canonical_trades ADD COLUMN ts_ms INTEGER;
     INSERT INTO meta(key,value) SELECT 'publication_high_water', CAST(IFNULL(MAX(pub_seq),0) AS TEXT) FROM operations;",
    // Existing v1 proofs did not retain the quote instrument. Withdraw all
    // prior publications and re-fetch proofs; retained aggregates cannot be
    // reconstructed after retention, so lifetime coverage stays conservative.
    "UPDATE meta SET value=CAST(MAX(CAST(value AS INTEGER), (SELECT IFNULL(MAX(pub_seq),0) FROM operations)) AS TEXT) WHERE key='publication_high_water';
     INSERT OR IGNORE INTO gaps(from_ms,to_ms,reason,source)
       SELECT 0,MAX(COALESCE((SELECT MAX(ts_ms) FROM operations),0),CAST(unixepoch('subsec')*1000 AS INTEGER))+1,'legacy proofs require re-verification','schema migration'
       WHERE EXISTS(SELECT 1 FROM slot_proofs);
     UPDATE token_coverage SET complete=0, reason='legacy proofs require re-verification';
     DELETE FROM minute_volume;
     DELETE FROM token_totals;
     DELETE FROM canonical_trades;
     DELETE FROM slot_proofs;
     UPDATE operations SET finality=0, tx_index=NULL, event_index=NULL, ord=NULL,
       pub_seq=NULL, published_ms=NULL, cum_quote_after=NULL;",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i64)]
pub enum Finality {
    Pending = 0,
    Verified = 1,
    Mismatch = 2,
    Unverifiable = 3,
}
sql_enum!(
    Finality,
    Finality::Pending = 0,
    Finality::Verified = 1,
    Finality::Mismatch = 2,
    Finality::Unverifiable = 3
);
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Ordre canonique : slot, index de transaction dans le bloc, puis index
/// d'événement du décodeur dans la transaction. 14 bits tx, 10 bits événement.
pub fn ord_of(slot: i64, tx_index: i64, event_index: i64) -> Option<i64> {
    ((0..1 << 14).contains(&tx_index) && (0..1 << 10).contains(&event_index) && slot < 1 << 39)
        .then_some((slot << 24) | (tx_index << 10) | event_index)
}

pub fn migrate(db: &Connection) -> Result<i64> {
    let v: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    ensure!(
        v <= SCHEMA_VERSION,
        "base au schéma {v}, binaire au schéma {SCHEMA_VERSION} : rollback d'image sans rollback de données impossible"
    );
    for (i, m) in MIGRATIONS.iter().enumerate().skip(v as usize) {
        let tx = db.unchecked_transaction()?;
        tx.execute_batch(m)?;
        tx.pragma_update(None, "user_version", (i + 1) as i64)?;
        tx.commit()?;
    }
    Ok(SCHEMA_VERSION)
}

pub fn open_read(path: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    let v: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    ensure!(
        v == SCHEMA_VERSION,
        "schéma {v} non supporté : migration requise"
    );
    Ok(db)
}

/// Sauvegarde cohérente à chaud (VACUUM INTO depuis une connexion lecture
/// seule) : instantané transactionnel, sans arrêter ni bloquer l'écrivain.
pub fn backup(db_path: &Path, to: &Path) -> Result<()> {
    ensure!(!to.exists(), "la cible de sauvegarde existe déjà");
    let db = open_read(db_path)?;
    db.execute("VACUUM INTO ?1", [to.to_str().context("chemin non UTF-8")?])?;
    Ok(())
}

pub struct Writer {
    pub db: Connection,
    _lock: File,
    pub path: PathBuf,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct IngestStats {
    pub rows: u64,
    pub ops_new: u64,
    pub ops_dup: u64,
    pub skipped_ops: u64,
}

impl Writer {
    /// Ouvre la base en écrivain unique ; échoue si un autre écrivain tient le verrou.
    pub fn open(dir: &Path) -> Result<Writer> {
        fs::create_dir_all(dir)?;
        let lock = File::create(dir.join("writer.lock"))?;
        if lock.try_lock().is_err() {
            bail!("un autre écrivain tient {}/writer.lock", dir.display());
        }
        let path = dir.join("serve.sqlite");
        let db = Connection::open(&path)?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        db.pragma_update(None, "synchronous", "FULL")?;
        db.busy_timeout(std::time::Duration::from_secs(5))?;
        migrate(&db)?;
        Ok(Writer {
            db,
            _lock: lock,
            path,
        })
    }

    pub fn ingest_rows<'a>(
        &mut self,
        rows: impl IntoIterator<Item = &'a Value>,
        origin: Origin,
        source: Option<(&str, i64)>,
    ) -> Result<IngestStats> {
        let tx = self.db.transaction()?;
        let mut st = IngestStats::default();
        let mut ops = Vec::new();
        let now = now_ms();
        for row in rows {
            st.rows += 1;
            ops.clear();
            let o: RowOutcome = row_ops(row, origin, &mut ops);
            st.skipped_ops += o.skipped_ops;
            if o.is_create
                && let (Some(m), Some(ts)) = (
                    row.get("mint").and_then(Value::as_str),
                    row.get("timestamp").and_then(Value::as_i64),
                )
            {
                tx.execute(
                    "INSERT INTO token_coverage(mint,created_ms,created_slot,complete,reason)
                     VALUES(?1,?2,?3,NOT EXISTS(SELECT 1 FROM gaps WHERE to_ms>?2),CASE WHEN EXISTS(SELECT 1 FROM gaps WHERE to_ms>?2) THEN 'collection gap' END) ON CONFLICT(mint) DO UPDATE SET
                       created_ms=excluded.created_ms, created_slot=excluded.created_slot",
                    params![m, ts, row.get("block").and_then(Value::as_i64)],
                )?;
            }
            if o.skipped_ops > 0 {
                let (from, to) = row
                    .get("timestamp")
                    .and_then(Value::as_i64)
                    .and_then(|ts| ts.checked_add(1).map(|to| (ts, to)))
                    .unwrap_or((0, i64::MAX));
                tx.execute(
                    "INSERT OR IGNORE INTO gaps VALUES(?1,?2,'provider operations skipped','provider normalization')",
                    params![from, to],
                )?;
                if let Some(mint) = row.get("mint").and_then(Value::as_str) {
                    tx.execute("INSERT INTO token_coverage(mint,complete,reason) VALUES(?1,0,'provider operations skipped') ON CONFLICT(mint) DO UPDATE SET complete=0, reason='provider operations skipped'", [mint])?;
                } else {
                    tx.execute("UPDATE token_coverage SET complete=0, reason='unattributed provider operations skipped' WHERE created_ms < ?1", [to])?;
                }
            }
            for op in &ops {
                if insert_op(&tx, op, now)? {
                    st.ops_new += 1;
                } else {
                    st.ops_dup += 1;
                }
            }
        }
        if let Some((name, pos)) = source {
            tx.execute(
                "INSERT INTO sources(name,position) VALUES(?1,?2)
                 ON CONFLICT(name) DO UPDATE SET position=excluded.position",
                params![name, pos],
            )?;
        }
        tx.commit()?;
        Ok(st)
    }

    pub fn source_position(&self, name: &str) -> Result<Option<i64>> {
        Ok(self
            .db
            .query_row("SELECT position FROM sources WHERE name=?1", [name], |r| {
                r.get(0)
            })
            .optional()?)
    }

    /// Trou de collecte : tout token créé avant sa fin et dont l'historique
    /// le chevauche perd la garantie de cumul complet.
    pub fn record_gap(
        &mut self,
        from_ms: i64,
        to_ms: i64,
        reason: &str,
        source: &str,
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        tx.execute(
            "INSERT OR IGNORE INTO gaps VALUES(?1,?2,?3,?4)",
            params![from_ms, to_ms, reason, source],
        )?;
        tx.execute(
            "UPDATE token_coverage SET complete=0, reason='collection gap'
             WHERE complete=1 AND created_ms < ?1",
            [to_ms],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Purge des opérations hors rétention. Les cumuls depuis création sont
    /// conservés ; les opérations jamais vérifiées rendent le cumul incomplet.
    pub fn purge(&mut self, retention_days: i64, now: i64) -> Result<(u64, u64)> {
        ensure!(retention_days >= 1, "rétention minimale 1 jour");
        let horizon = now - retention_days * 86_400_000;
        let tx = self.db.transaction()?;
        tx.execute(
            "UPDATE token_coverage SET complete=0, reason='unverified operations purged'
             WHERE complete=1 AND mint IN (SELECT mint FROM operations WHERE ts_ms < ?1 AND finality=0)",
            [horizon],
        )?;
        let ops = tx.execute("DELETE FROM operations WHERE ts_ms < ?1", [horizon])?;
        let mv = tx.execute(
            "DELETE FROM minute_volume WHERE minute < ?1",
            [horizon / 60_000],
        )?;
        tx.execute(
            "DELETE FROM canonical_trades WHERE op_id IS NOT NULL AND slot < (SELECT IFNULL(MIN(slot),0) FROM operations)",
            [],
        )?;
        tx.execute(
            "INSERT INTO meta VALUES('retention_horizon_ms',?1)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            [horizon.to_string()],
        )?;
        tx.commit()?;
        Ok((ops as u64, mv as u64))
    }

    pub fn set_meta(&self, k: &str, v: &str) -> Result<()> {
        self.db.execute(
            "INSERT INTO meta VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![k, v],
        )?;
        Ok(())
    }

    pub fn verifier_ok(&self) -> Result<()> {
        self.db.execute(
            "INSERT INTO meta(key,value) VALUES('verifier_last_ok_ms',?1),('verifier_error','')
             ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            [now_ms().to_string()],
        )?;
        Ok(())
    }
}

fn insert_op(tx: &Transaction, op: &Op, now: i64) -> Result<bool> {
    let n = tx.execute(
        "INSERT OR IGNORE INTO operations(op_id,mint,pool_id,protocol,quote_mint,trader,side,token_raw,quote_raw,
           decimals,quote_decimals,ts_ms,slot,op_index,ops_in_row,signature,provider_line,received_ms,
           price,price_sol,price_usd,quote_price_usd,usd_micro,origin,ingested_ms)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25)",
        params![
            &op.id[..],
            op.mint,
            op.pool_id,
            op.protocol,
            op.quote_mint,
            op.trader,
            op.side,
            op.token_raw,
            op.quote_raw,
            op.decimals,
            op.quote_decimals,
            op.ts_ms,
            op.slot,
            op.op_index,
            op.ops_in_row,
            op.signature,
            op.provider_line,
            op.received_ms,
            op.price,
            op.price_sol,
            op.price_usd,
            op.quote_price_usd,
            op.usd_micro,
            op.origin,
            now
        ],
    )?;
    if n == 1 {
        // Premier contact sans création observée : cumul depuis création inconnu.
        tx.execute(
            "INSERT OR IGNORE INTO token_coverage(mint,complete,reason) VALUES(?1,0,'creation not covered')",
            [&op.mint],
        )?;
    }
    Ok(n == 1)
}
