//! token-api : écrivain unique de la base de service + API HTTP privée.
//!
//! Lit les journaux live THP2, vérifie la finalité contre les blocs finalisés
//! (RPC `TOKEN_HISTORY_RPC`), publie dans l'ordre canonique et sert Phoenix.
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use token_history::serve::{
    db::{Writer, now_ms},
    finality::{FinalizedSource, RpcSource, SLOT_SKIPPED, reconcile, store_block, verify_pass},
    http::{HttpConfig, serve},
    journal::{import_gaps, tail_once},
    ops::Origin,
};

struct Args(Vec<String>);
impl Args {
    fn opt(&self, k: &str) -> Option<&str> {
        self.0
            .iter()
            .position(|a| a == k)
            .and_then(|i| self.0.get(i + 1))
            .map(String::as_str)
    }
    fn req(&self, k: &str) -> Result<&str> {
        self.opt(k).with_context(|| format!("missing {k}"))
    }
    fn num<T: std::str::FromStr>(&self, k: &str, d: T) -> Result<T>
    where
        T::Err: std::error::Error + Send + Sync + 'static,
    {
        Ok(match self.opt(k) {
            Some(v) => v.parse()?,
            None => d,
        })
    }
}

fn rpc_source() -> Result<Option<RpcSource>> {
    match std::env::var("TOKEN_HISTORY_RPC") {
        Ok(u) if !u.is_empty() => {
            let ms: u64 = std::env::var("TOKEN_HISTORY_RPC_INTERVAL_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(100);
            Ok(Some(RpcSource(token_history::rpc::Rpc::new(
                u,
                Duration::from_millis(ms),
            )?)))
        }
        _ => Ok(None),
    }
}

fn run(a: &Args) -> Result<()> {
    let data = PathBuf::from(a.req("--data")?);
    let thp2 = PathBuf::from(a.req("--thp2")?);
    let listen = a.opt("--listen").unwrap_or("127.0.0.1:8787").to_owned();
    let retention: i64 = a.num("--retention-days", 30)?;
    let token = std::env::var("INTERNAL_TOKEN").context("INTERNAL_TOKEN must be set")?;
    if token.len() < 32 {
        bail!("INTERNAL_TOKEN must have at least 32 characters");
    }
    let mut w = Writer::open(&data)?;
    let stop = Arc::new(AtomicBool::new(false));
    let term = Arc::new(AtomicBool::new(false));
    let draining = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGTERM, term.clone())?;
    signal_hook::flag::register(signal_hook::consts::SIGINT, term.clone())?;
    let cfg = HttpConfig {
        db_path: w.path.clone(),
        token,
        threads: a.num("--threads", 8)?,
        heartbeat_max_ms: 15_000,
        signal_max_lag_ms: a.num("--signal-max-lag-ms", 30_000)?,
    };
    let (s2, d2) = (stop.clone(), draining.clone());
    let http = thread::spawn(move || serve(&listen, cfg, s2, d2));
    let src = rpc_source()?;
    let (request_tx, request_rx) = std::sync::mpsc::sync_channel::<Option<u64>>(1);
    let (result_tx, result_rx) = std::sync::mpsc::sync_channel(1);
    let worker = src.map(|RpcSource(rpc)| {
        let cancel = term.clone();
        thread::spawn(move || {
            let mut source = RpcSource(rpc.cancellable(cancel.clone()));
            while !cancel.load(Ordering::Relaxed) {
                let Ok(request) = request_rx.recv_timeout(Duration::from_millis(100)) else {
                    continue;
                };
                let result = match request {
                    None => source.finalized_slot().map(|head| (head, None)),
                    Some(slot) => source
                        .finalized_block(slot)
                        .map(|block| (slot, Some(block))),
                };
                if result_tx.send(result).is_err() {
                    break;
                }
            }
        })
    });
    if worker.is_none() {
        w.set_meta(
            "verifier_error",
            "no finality source configured (TOKEN_HISTORY_RPC)",
        )?;
    }
    let mut in_flight = false;
    let mut head: Option<u64> = None;
    let mut last_gaps = Instant::now() - Duration::from_secs(3600);
    let mut last_purge = Instant::now() - Duration::from_secs(86_400);
    let mut fatal = None;
    while !term.load(Ordering::Relaxed) {
        let cycle = (|| -> Result<()> {
            w.set_meta("writer_heartbeat_ms", &now_ms().to_string())?;
            tail_once(&mut w, &thp2, 64 << 20)?;
            reconcile(&mut w)?;
            if last_gaps.elapsed() > Duration::from_secs(60) {
                import_gaps(&mut w, &thp2)?;
                last_gaps = Instant::now();
            }
            let result = match result_rx.try_recv() {
                Ok(result) => Some(result),
                Err(std::sync::mpsc::TryRecvError::Disconnected) if worker.is_some() => {
                    bail!("finality worker stopped unexpectedly");
                }
                Err(_) => None,
            };
            if let Some(result) = result {
                in_flight = false;
                match result {
                    Ok((value, None)) => {
                        head = Some(value);
                        w.verifier_ok()?;
                    }
                    Ok((slot, Some(block))) => {
                        if let Some(block) = block {
                            store_block(&mut w, &block)?;
                        } else {
                            w.db.execute(
                                "INSERT OR REPLACE INTO slot_proofs VALUES(?1,NULL,NULL,?2,0,?3)",
                                rusqlite::params![slot as i64, SLOT_SKIPPED, now_ms()],
                            )?;
                        }
                        reconcile(&mut w)?;
                        w.verifier_ok()?;
                    }
                    Err(e) => {
                        w.set_meta("verifier_error", &format!("{e:#}"))?;
                        head = None;
                    }
                }
            }
            if worker.is_some() && !in_flight {
                let slot = if let Some(h) = head {
                    w.db.query_row("SELECT MIN(o.slot) FROM operations o LEFT JOIN slot_proofs p ON p.slot=o.slot WHERE o.finality=0 AND p.slot IS NULL AND o.slot<=?1", [h as i64], |r| r.get::<_, Option<i64>>(0))?.map(|s| s as u64)
                } else {
                    None
                };
                if slot.is_none() {
                    head = None;
                }
                request_tx.send(slot)?;
                in_flight = true;
            }
            if last_purge.elapsed() > Duration::from_secs(3600) {
                w.purge(retention, now_ms())?;
                last_purge = Instant::now();
            }
            Ok(())
        })();
        if let Err(e) = cycle {
            eprintln!("{}", json!({"writer_error": format!("{e:#}")}));
            let _ = w.set_meta("writer_error", &format!("{e:#}"));
            let transient = e.chain().any(|cause| matches!(cause.downcast_ref::<rusqlite::Error>(), Some(rusqlite::Error::SqliteFailure(code, _)) if matches!(code.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)));
            if !transient {
                fatal = Some(e);
                term.store(true, Ordering::Relaxed);
            }
        } else {
            let _ = w.set_meta("writer_error", "");
        }
        thread::sleep(Duration::from_millis(100));
    }
    drop(request_tx);
    if let Some(worker) = worker {
        let _ = worker.join();
    }
    // Arrêt : la dernière transaction est commitée ; on draine l'HTTP (borné).
    eprintln!("{}", json!({"shutdown": "draining"}));
    draining.store(true, Ordering::Relaxed);
    w.db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
    thread::sleep(Duration::from_millis(a.num("--drain-ms", 2000)?));
    stop.store(true, Ordering::Relaxed);
    let _ = http.join();
    eprintln!("{}", json!({"shutdown": "clean"}));
    if let Some(e) = fatal {
        return Err(e);
    }
    Ok(())
}

fn ingest_ndjson(a: &Args, file: &str) -> Result<()> {
    let mut w = Writer::open(Path::new(a.req("--data")?))?;
    let origin = match a.opt("--origin").unwrap_or("catchup") {
        "catchup" => Origin::Catchup,
        "live" => Origin::Live,
        o => bail!("unknown origin {o}"),
    };
    let r: Box<dyn BufRead> = if file == "-" {
        Box::new(BufReader::new(std::io::stdin()))
    } else {
        Box::new(BufReader::new(std::fs::File::open(file)?))
    };
    let mut batch = Vec::new();
    let mut total = token_history::serve::db::IngestStats::default();
    let mut flush = |b: &mut Vec<Value>, w: &mut Writer| -> Result<()> {
        let s = w.ingest_rows(b.iter(), origin, None)?;
        total.rows += s.rows;
        total.ops_new += s.ops_new;
        total.ops_dup += s.ops_dup;
        total.skipped_ops += s.skipped_ops;
        b.clear();
        Ok(())
    };
    for l in r.lines() {
        let l = l?;
        if l.trim().is_empty() {
            continue;
        }
        batch.push(serde_json::from_str(&l)?);
        if batch.len() >= 5000 {
            flush(&mut batch, &mut w)?;
        }
    }
    flush(&mut batch, &mut w)?;
    println!(
        "{}",
        json!({"rows": total.rows, "ops_new": total.ops_new, "ops_dup": total.ops_dup, "skipped_ops": total.skipped_ops})
    );
    Ok(())
}

fn main() -> Result<()> {
    let v: Vec<String> = std::env::args().collect();
    let a = Args(v.clone());
    match v.get(1).map(String::as_str) {
        Some("run") => run(&a),
        Some("ingest-ndjson") if v.len() >= 3 => ingest_ndjson(&a, &v[2]),
        Some("verify") => {
            let mut w = Writer::open(Path::new(a.req("--data")?))?;
            let mut s = rpc_source()?.context("TOKEN_HISTORY_RPC must be set")?;
            let st = verify_pass(&mut w, &mut s, a.num("--max-slots", 50)?)?;
            println!("{}", json!({"stats": format!("{st:?}")}));
            Ok(())
        }
        Some("purge") => {
            let mut w = Writer::open(Path::new(a.req("--data")?))?;
            let (o, m) = w.purge(a.num("--retention-days", 30)?, now_ms())?;
            println!("{}", json!({"purged_ops": o, "purged_minutes": m}));
            Ok(())
        }
        Some("backup") => {
            // Lecture seule : possible pendant que l'écrivain tourne (instantané WAL cohérent).
            token_history::serve::db::backup(
                &Path::new(a.req("--data")?).join("serve.sqlite"),
                Path::new(a.req("--to")?),
            )?;
            println!("{}", json!({"backup": a.req("--to")?}));
            Ok(())
        }
        Some("migrate") => {
            let w = Writer::open(Path::new(a.req("--data")?))?;
            let v: i64 = w.db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
            println!("{}", json!({"schema": v}));
            Ok(())
        }
        Some("status") => {
            let db = token_history::serve::db::open_read(
                &Path::new(a.req("--data")?).join("serve.sqlite"),
            )?;
            let c = |sql: &str| -> Result<i64> { Ok(db.query_row(sql, [], |r| r.get(0))?) };
            println!(
                "{}",
                json!({
                    "operations": c("SELECT COUNT(*) FROM operations")?,
                    "pending": c("SELECT COUNT(*) FROM operations WHERE finality=0")?,
                    "published": c("SELECT COUNT(*) FROM operations WHERE pub_seq IS NOT NULL")?,
                    "mismatch": c("SELECT COUNT(*) FROM operations WHERE finality=2")?,
                    "unverifiable": c("SELECT COUNT(*) FROM operations WHERE finality=3")?,
                    "provider_missing_canonical": c("SELECT COUNT(*) FROM canonical_trades WHERE op_id IS NULL")?,
                    "gaps": c("SELECT COUNT(*) FROM gaps")?,
                })
            );
            Ok(())
        }
        _ => bail!(
            "usage: token-api run --data DIR --thp2 THP2_DIR [--listen 127.0.0.1:8787] [--retention-days 30] [--threads 8]\n\
             | ingest-ndjson FILE|- --data DIR [--origin catchup|live]\n\
             | verify --data DIR [--max-slots 50]     (TOKEN_HISTORY_RPC)\n\
             | purge --data DIR --retention-days N\n\
             | backup --data DIR --to NEW_FILE\n\
             | migrate --data DIR | status --data DIR"
        ),
    }
}
