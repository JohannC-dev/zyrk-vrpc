use std::path::Path;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::Serialize;
use serde_json::{Value, json};

use crate::model::{FinalizedBlock, Instrument, key};

pub struct Store {
    connection: Connection,
}

#[derive(Debug, Clone, Serialize)]
pub struct Cursor {
    pub genesis: String,
    pub start_slot: u64,
    pub next_slot: u64,
    pub last_slot: Option<u64>,
    pub last_hash: Option<String>,
    pub last_time: Option<i64>,
    pub blocks: u64,
    pub trades: u64,
}

fn cursor(connection: &Connection) -> Result<Option<Cursor>> {
    Ok(connection.query_row("SELECT genesis,start_slot,next_slot,last_slot,last_hash,last_time,blocks,trades FROM progress WHERE id=1", [], |row| {
        Ok(Cursor { genesis: row.get(0)?, start_slot: row.get(1)?, next_slot: row.get(2)?, last_slot: row.get(3)?,
            last_hash: row.get(4)?, last_time: row.get(5)?, blocks: row.get(6)?, trades: row.get(7)? })
    }).optional()?)
}

impl Store {
    pub fn open(path: &Path, max_bytes: u64) -> Result<Self> {
        ensure!(
            max_bytes >= 16 * 1024 * 1024,
            "database budget must be at least 16 MiB"
        );
        let connection = Connection::open(path)?;
        connection.busy_timeout(std::time::Duration::from_secs(5))?;
        let version: u32 = connection.pragma_query_value(None, "user_version", |r| r.get(0))?;
        ensure!(version <= 1, "unsupported database version {version}");
        if version == 0 {
            connection.execute_batch("PRAGMA auto_vacuum=INCREMENTAL;")?;
        }
        connection.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
            PRAGMA cache_size=-32768; PRAGMA temp_store=FILE; PRAGMA wal_autocheckpoint=1000;",
        )?;
        let page_size: u64 = connection.pragma_query_value(None, "page_size", |r| r.get(0))?;
        let pages: u64 = connection.pragma_query_value(None, "page_count", |r| r.get(0))?;
        ensure!(
            pages <= max_bytes / page_size,
            "existing database exceeds configured size budget"
        );
        connection.pragma_update(None, "max_page_count", max_bytes / page_size)?;
        connection.execute_batch("BEGIN;
            CREATE TABLE IF NOT EXISTS progress (
                id INTEGER PRIMARY KEY CHECK(id=1), genesis TEXT NOT NULL, start_slot INTEGER NOT NULL,
                next_slot INTEGER NOT NULL, last_slot INTEGER, last_hash TEXT, last_time INTEGER,
                blocks INTEGER NOT NULL DEFAULT 0, trades INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS blocks (
                slot INTEGER PRIMARY KEY, hash TEXT NOT NULL, time INTEGER NOT NULL, trade_count INTEGER NOT NULL);
            CREATE INDEX IF NOT EXISTS blocks_time ON blocks(time);
            CREATE TABLE IF NOT EXISTS instruments (
                id INTEGER PRIMARY KEY, program BLOB NOT NULL, pool BLOB NOT NULL, mint BLOB NOT NULL,
                quote BLOB NOT NULL, base_decimals INTEGER NOT NULL, quote_decimals INTEGER NOT NULL,
                UNIQUE(program,pool,mint,quote));
            CREATE INDEX IF NOT EXISTS instruments_mint ON instruments(mint,quote);
            CREATE TABLE IF NOT EXISTS trades (
                slot INTEGER NOT NULL REFERENCES blocks(slot) ON DELETE CASCADE,
                tx_index INTEGER NOT NULL, event_index INTEGER NOT NULL, instrument INTEGER NOT NULL REFERENCES instruments(id),
                signature BLOB NOT NULL CHECK(length(signature)=64), buy INTEGER NOT NULL,
                base_raw BLOB NOT NULL CHECK(length(base_raw)=8), quote_raw BLOB NOT NULL CHECK(length(quote_raw)=8),
                PRIMARY KEY(slot,tx_index,event_index)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS trades_instrument ON trades(instrument,slot,tx_index,event_index);
            CREATE TABLE IF NOT EXISTS candles (
                instrument INTEGER NOT NULL REFERENCES instruments(id), minute INTEGER NOT NULL,
                open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
                base_volume REAL NOT NULL, quote_volume REAL NOT NULL, trades INTEGER NOT NULL,
                PRIMARY KEY(instrument,minute)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS candles_time ON candles(minute,instrument);
            PRAGMA user_version=1;
            COMMIT;")?;
        Ok(Self { connection })
    }

    pub fn cursor(&self) -> Result<Option<Cursor>> {
        cursor(&self.connection)
    }

    pub fn initialize(&mut self, genesis: &str, start: u64) -> Result<Cursor> {
        key(genesis)?;
        ensure!(start <= i64::MAX as u64, "start slot too large");
        self.connection.execute(
            "INSERT OR IGNORE INTO progress(id,genesis,start_slot,next_slot) VALUES(1,?1,?2,?2)",
            params![genesis, start],
        )?;
        let c = self.cursor()?.context("missing cursor")?;
        ensure!(
            c.genesis == genesis,
            "RPC network differs from database genesis"
        );
        ensure!(
            c.start_slot == start,
            "start slot differs from existing history; omit --start-slot to resume"
        );
        Ok(c)
    }

    /// expected_next makes concurrent writers fail instead of moving the cursor backwards.
    pub fn commit(&mut self, block: &FinalizedBlock, expected_next: u64) -> Result<bool> {
        block.validate()?;
        let tx = self
            .connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let c = cursor(&tx)?.context("initialize history before importing blocks")?;
        if block.slot < c.next_slot {
            let existing: Option<String> = tx
                .query_row("SELECT hash FROM blocks WHERE slot=?1", [block.slot], |r| {
                    r.get(0)
                })
                .optional()?;
            ensure!(
                existing.as_deref() == Some(&block.hash),
                "replay is outside retained history or block hash differs"
            );
            tx.commit()?;
            return Ok(false);
        }
        ensure!(
            c.next_slot == expected_next,
            "cursor changed; another collector is writing"
        );
        if let (Some(last), Some(hash)) = (c.last_slot, c.last_hash) {
            ensure!(
                block.parent_slot == last && block.parent_hash == hash,
                "block chain gap or fork before slot {}",
                block.slot
            );
        } else {
            ensure!(
                block.parent_slot < c.start_slot,
                "initial manifest omitted a produced block inside the requested window"
            );
        }
        tx.execute(
            "INSERT INTO blocks(slot,hash,time,trade_count) VALUES(?1,?2,?3,?4)",
            params![
                block.slot,
                block.hash,
                block.time,
                block.trades.len() as u64
            ],
        )?;
        for trade in &block.trades {
            let id = instrument(&tx, &trade.instrument)?;
            tx.prepare_cached("INSERT INTO trades VALUES(?1,?2,?3,?4,?5,?6,?7,?8)")?
                .execute(params![
                    block.slot,
                    trade.tx_index,
                    trade.event_index,
                    id,
                    bs58::decode(&trade.signature).into_vec()?,
                    trade.buy,
                    trade.base_raw.to_le_bytes().as_slice(),
                    trade.quote_raw.to_le_bytes().as_slice()
                ])?;
            let base = trade.base_raw as f64 / 10f64.powi(trade.instrument.base_decimals.into());
            let quote = trade.quote_raw as f64 / 10f64.powi(trade.instrument.quote_decimals.into());
            let price = quote / base;
            tx.prepare_cached("INSERT INTO candles VALUES(?1,?2,?3,?3,?3,?3,?4,?5,1)
                ON CONFLICT(instrument,minute) DO UPDATE SET high=MAX(high,excluded.high),low=MIN(low,excluded.low),
                close=excluded.close,base_volume=base_volume+excluded.base_volume,quote_volume=quote_volume+excluded.quote_volume,trades=trades+1")?
                .execute(params![id,block.time / 60 * 60,price,base,quote])?;
        }
        tx.execute("UPDATE progress SET next_slot=?1,last_slot=?2,last_hash=?3,last_time=?4,blocks=blocks+1,trades=trades+?5 WHERE id=1",
            params![block.slot+1,block.slot,block.hash,block.time,block.trades.len() as u64])?;
        tx.commit()?;
        Ok(true)
    }

    pub fn status(&self) -> Result<Value> {
        let pragma = |name| {
            self.connection
                .pragma_query_value(None, name, |r| r.get::<_, u64>(0))
        };
        let page_size = pragma("page_size")?;
        let oldest: Option<i64> =
            self.connection
                .query_row("SELECT MIN(time) FROM blocks", [], |r| r.get(0))?;
        Ok(
            json!({"cursor":self.cursor()?,"oldest_retained_block_time":oldest,
            "database_bytes":pragma("page_count")?*page_size,"reusable_bytes":pragma("freelist_count")?*page_size,
            "max_database_bytes":pragma("max_page_count")?*page_size,
            "instruments":self.connection.query_row("SELECT COUNT(*) FROM instruments",[],|r| r.get::<_,u64>(0))?}),
        )
    }

    pub fn top(
        &self,
        quote: &str,
        since: i64,
        until: i64,
        minimum: f64,
        limit: u32,
    ) -> Result<Value> {
        window(since, until)?;
        ensure!(
            minimum.is_finite() && minimum >= 0.0 && (1..=1000).contains(&limit),
            "invalid minimum or limit"
        );
        let mut query = self.connection.prepare(
            "SELECT i.mint,SUM(c.quote_volume),SUM(c.base_volume),SUM(c.trades)
            FROM candles c JOIN instruments i ON i.id=c.instrument
            WHERE c.minute>=?1 AND c.minute<?2 AND i.quote=?3 GROUP BY i.mint
            HAVING SUM(c.quote_volume)>=?4 ORDER BY SUM(c.quote_volume) DESC,i.mint LIMIT ?5",
        )?;
        let rows = query.query_map(params![since,until,key(quote)?,minimum,limit], |r| {
            Ok(json!({"mint":bs58::encode(r.get::<_,Vec<u8>>(0)?).into_string(), "quote":quote,
                "quote_volume":r.get::<_,f64>(1)?,"base_volume":r.get::<_,f64>(2)?,"trades":r.get::<_,u64>(3)?}))
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(json!({"since":since,"until":until,"tokens":rows}))
    }

    pub fn curve(
        &self,
        mint: &str,
        quote: &str,
        since: i64,
        until: i64,
        bucket: i64,
    ) -> Result<Value> {
        window(since, until)?;
        ensure!(
            bucket >= 60 && bucket % 60 == 0 && bucket <= 86400,
            "bucket must be a multiple of 60, at most 86400 seconds"
        );
        ensure!(
            since % bucket == 0 && until % bucket == 0,
            "curve boundaries must align with the bucket"
        );
        let mut query = self.connection.prepare("WITH source AS (
            SELECT c.*,i.pool,i.program FROM candles c JOIN instruments i ON i.id=c.instrument
            WHERE i.mint=?1 AND i.quote=?2 AND c.minute>=?3 AND c.minute<?4),
            grouped AS (SELECT instrument,minute / ?5 * ?5 AS bucket,MIN(minute) AS first,MAX(minute) AS last,
                MAX(high) AS high,MIN(low) AS low,SUM(base_volume) AS base_volume,SUM(quote_volume) AS quote_volume,SUM(trades) AS trades
                FROM source GROUP BY instrument,bucket)
            SELECT g.bucket,a.pool,a.program,a.open,g.high,g.low,z.close,g.base_volume,g.quote_volume,g.trades
            FROM grouped g JOIN source a ON a.instrument=g.instrument AND a.minute=g.first
            JOIN source z ON z.instrument=g.instrument AND z.minute=g.last ORDER BY g.bucket,g.instrument LIMIT 10001")?;
        let rows = query.query_map(params![key(mint)?,key(quote)?,since,until,bucket], |r| {
            Ok(json!({"time":r.get::<_,i64>(0)?,"pool":bs58::encode(r.get::<_,Vec<u8>>(1)?).into_string(),
                "program":bs58::encode(r.get::<_,Vec<u8>>(2)?).into_string(),"open":r.get::<_,f64>(3)?,
                "high":r.get::<_,f64>(4)?,"low":r.get::<_,f64>(5)?,"close":r.get::<_,f64>(6)?,
                "base_volume":r.get::<_,f64>(7)?,"quote_volume":r.get::<_,f64>(8)?,"trades":r.get::<_,u64>(9)?}))
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        ensure!(
            rows.len() <= 10000,
            "more than 10000 candles; increase bucket size or shorten the window"
        );
        Ok(
            json!({"mint":mint,"quote":quote,"since":since,"until":until,"bucket_seconds":bucket,"candles":rows}),
        )
    }

    /// Delete in bounded chunks. Freed pages are reused; no full-file VACUUM during ingestion.
    pub fn prune(&mut self, before: i64) -> Result<usize> {
        ensure!(
            before >= 0 && before % 60 == 0,
            "retention cutoff must align to a minute"
        );
        let tx = self.connection.transaction()?;
        let count = tx.execute("DELETE FROM blocks WHERE slot IN (SELECT slot FROM blocks WHERE time<?1 ORDER BY time LIMIT 500)", [before])?;
        let oldest: Option<i64> = tx.query_row("SELECT MIN(time) FROM blocks", [], |r| r.get(0))?;
        let candle_cutoff = oldest.unwrap_or(before).min(before) / 60 * 60;
        let candles = tx.execute("DELETE FROM candles WHERE (instrument,minute) IN (SELECT instrument,minute FROM candles WHERE minute<?1 LIMIT 10000)", [candle_cutoff])?;
        if count > 0 || candles > 0 {
            tx.execute(
                "DELETE FROM instruments WHERE id IN (SELECT i.id FROM instruments i
                WHERE NOT EXISTS(SELECT 1 FROM trades t WHERE t.instrument=i.id)
                AND NOT EXISTS(SELECT 1 FROM candles c WHERE c.instrument=i.id) LIMIT 500)",
                [],
            )?;
        }
        tx.commit()?;
        Ok(count)
    }
}

fn window(since: i64, until: i64) -> Result<()> {
    ensure!(
        since >= 0 && until > since && until - since <= 31 * 86400,
        "query window must be positive and at most 31 days"
    );
    ensure!(
        since % 60 == 0 && until % 60 == 0,
        "query boundaries must align to UTC minutes"
    );
    Ok(())
}

fn instrument(tx: &Transaction<'_>, i: &Instrument) -> Result<i64> {
    let (program, pool, mint, quote) = (
        key(&i.program)?,
        key(&i.pool)?,
        key(&i.mint)?,
        key(&i.quote)?,
    );
    tx.prepare_cached("INSERT OR IGNORE INTO instruments(program,pool,mint,quote,base_decimals,quote_decimals) VALUES(?1,?2,?3,?4,?5,?6)")?
        .execute(params![program,pool,mint,quote,i.base_decimals,i.quote_decimals])?;
    let (id,base,quote): (i64,u8,u8) = tx.prepare_cached("SELECT id,base_decimals,quote_decimals FROM instruments WHERE program=?1 AND pool=?2 AND mint=?3 AND quote=?4")?
        .query_row(params![program,pool,mint,quote], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    ensure!(
        base == i.base_decimals && quote == i.quote_decimals,
        "instrument decimals changed"
    );
    Ok(id)
}
