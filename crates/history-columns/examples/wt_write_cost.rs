//! Collector cost of `wallet_trades` at production scale: a local index whose
//! table holds HOURS hours (the real wallets and positions of the local hours,
//! cycled; line/op/ts/side synthetic), then one more hour inserted the way
//! `append_hour` does (one transaction, provider row order, default cache), and
//! the oldest hour removed the way retention does. Reports time, rollback
//! journal peak and file size.
//!
//!   cargo run --release -p history-columns --example wt_write_cost -- STORE OUT.sqlite HOURS
use anyhow::Result;
use rusqlite::{Connection, params};
use serde_json::json;
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};
use token_history::{
    thp2::Store,
    wallet_file::{NAME, WalletFile},
    wallet_trades::{self, Trade},
};

fn journal_watch(
    path: std::path::PathBuf,
) -> (Arc<AtomicBool>, Arc<AtomicU64>, std::thread::JoinHandle<()>) {
    let stop = Arc::new(AtomicBool::new(false));
    let peak = Arc::new(AtomicU64::new(0));
    let (s, p) = (stop.clone(), peak.clone());
    let h = std::thread::spawn(move || {
        while !s.load(Ordering::Relaxed) {
            if let Ok(m) = std::fs::metadata(&path) {
                p.fetch_max(m.len(), Ordering::Relaxed);
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    });
    (stop, peak, h)
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let out = Path::new(&a[2]);
    let n: i64 = a[3].parse()?;
    let store = Store::open(dir)?;
    let mut hours: Vec<(i64, String)> = store.hours.iter().map(|(h, s)| (*h, s.clone())).collect();
    hours.sort();
    let mut entries = Vec::new();
    for (_, name) in &hours {
        entries.push(WalletFile::open(&dir.join("hours").join(name).join(NAME))?.all_entries()?);
    }
    let trade = |e: &(u32, u32, u32), k: u64| Trade {
        line: (e.1 as i64) * 16384 + e.2 as i64,
        op: 0,
        ts_offset: Some(((k * 2_654_435_761) % 3_600_000) as i64),
        side: (k % 2) as i64,
        blk: e.1,
        pos: e.2,
    };
    let fresh = !out.exists();
    let db = Connection::open(out)?;
    db.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA page_size=4096;")?;
    db.execute_batch(wallet_trades::SCHEMA)?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS hours(hour INTEGER PRIMARY KEY, name TEXT NOT NULL, rows INTEGER NOT NULL, blocks INTEGER NOT NULL, data_bytes INTEGER NOT NULL, sig_bytes INTEGER NOT NULL, receipt TEXT NOT NULL);")?;
    let base = 400_000i64;
    if fresh {
        // Bulk fill in key order, as a long-lived table would be (fast path).
        let t = Instant::now();
        db.execute_batch(
            "PRAGMA cache_size=-1048576; PRAGMA synchronous=OFF; PRAGMA journal_mode=OFF;",
        )?;
        let mut rows = 0u64;
        // wallet-major order across hours is too much memory: insert hour by hour
        // (still per-hour random by wallet: B-tree pages fill like in production).
        for h in 0..n {
            let es = &entries[(h as usize) % entries.len()];
            let tx = db.unchecked_transaction()?;
            {
                let mut st =
                    tx.prepare_cached("INSERT INTO wallet_trades VALUES(?1,?2,?3,?4,?5,?6,?7,?8)")?;
                let mut pr =
                    tx.prepare_cached("INSERT OR IGNORE INTO wallet_trades_wallets VALUES(?1,?2)")?;
                for (k, e) in es.iter().enumerate() {
                    let t = trade(e, k as u64);
                    st.execute(params![
                        e.0,
                        base + h,
                        t.line,
                        t.op,
                        t.ts_offset,
                        t.side,
                        t.blk,
                        t.pos
                    ])?;
                    pr.execute(params![base + h, e.0])?;
                    rows += 1;
                }
                tx.execute("INSERT INTO hours VALUES(?1,'x',0,0,0,0,'r')", [base + h])?;
                tx.execute(
                    "INSERT INTO wallet_trades_hours VALUES(?1,'x:0:0:0:r')",
                    [base + h],
                )?;
            }
            tx.commit()?;
            if h % 20 == 0 {
                eprintln!(
                    "{}",
                    json!({"filled_hours": h + 1, "rows": rows, "s": t.elapsed().as_secs()})
                );
            }
        }
        db.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;")?;
        drop(db);
        println!(
            "{}",
            json!({"filled_hours": n, "rows": rows, "fill_s": t.elapsed().as_secs_f64(), "bytes": std::fs::metadata(out)?.len()})
        );
    } else {
        drop(db);
    }
    // One more hour, as append_hour: one transaction, provider row order (block, pos), default cache.
    for (label, cache) in [("default_cache_2MB", None), ("cache_256MB", Some(-262144))] {
        let db = Connection::open(out)?;
        if let Some(c) = cache {
            db.execute_batch(&format!("PRAGMA cache_size={c}"))?;
        }
        let h = base + n + if cache.is_some() { 1 } else { 0 };
        let mut es: Vec<(u32, u32, u32)> = entries[0].clone();
        es.sort_by_key(|e| (e.1, e.2));
        let trades: Vec<(u32, Trade)> = es
            .iter()
            .enumerate()
            .map(|(k, e)| (e.0, trade(e, k as u64)))
            .collect();
        let jpath = out.with_extension("sqlite-journal");
        let (stop, peak, th) = journal_watch(jpath.clone());
        let t = Instant::now();
        let tx = db.unchecked_transaction()?;
        tx.execute("INSERT INTO hours VALUES(?1,'x',0,0,0,0,'r')", [h])?;
        let k = wallet_trades::insert_hour(&tx, h, trades.iter().map(|(w, t)| (*w, t)))?;
        let insert_s = t.elapsed().as_secs_f64();
        tx.commit()?;
        let total_s = t.elapsed().as_secs_f64();
        stop.store(true, Ordering::Relaxed);
        th.join().unwrap();
        println!(
            "{}",
            json!({"append_hour": label, "trades": k, "insert_s": insert_s, "with_commit_s": total_s, "journal_peak_bytes": peak.load(Ordering::Relaxed), "bytes": std::fs::metadata(out)?.len()})
        );
        // retention of the oldest hour
        let (stop, peak, th) = journal_watch(jpath);
        let t = Instant::now();
        let tx = db.unchecked_transaction()?;
        let oldest: i64 = tx.query_row("SELECT min(hour) FROM wallet_trades_hours", [], |r| {
            r.get(0)
        })?;
        wallet_trades::delete_hours(&tx, oldest, oldest + 1)?;
        tx.execute("DELETE FROM hours WHERE hour=?1", [oldest])?;
        tx.commit()?;
        stop.store(true, Ordering::Relaxed);
        th.join().unwrap();
        println!(
            "{}",
            json!({"delete_hour": label, "s": t.elapsed().as_secs_f64(), "journal_peak_bytes": peak.load(Ordering::Relaxed)})
        );
    }
    Ok(())
}
