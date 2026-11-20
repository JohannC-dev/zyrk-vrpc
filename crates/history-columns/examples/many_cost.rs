//! `ctx.data.tokenTradesMany` against a `tokenTrades` loop, on a real store
//! with derived files (read only, in place):
//!
//!   many_cost DIR SINCE_MS UNTIL_MS TOKENS loop|many RUNS cold|warm
//!
//! The TOKENS tokens with the most SOL volume of the window, read with a
//! backtest's columns (`timeMs`, `side`, `trader`, `tokenRaw`, `quoteRaw`,
//! `quoteMint`: all pre-decoded) on one thread, as one guest reads them:
//! `loop` token after token, hour by hour (`read_hour`), `many` with one
//! `read_many` read of every token. `cold` drops the page cache of the
//! store before each run (`POSIX_FADV_DONTNEED` on every file). One JSON
//! line per run: wall and CPU time, bytes the process read from the disk
//! (`/proc/self/io` `read_bytes`: its threads, readahead included), the CPU
//! pressure, and a digest of every token's batches (the same both ways).
//! `MINTS=FILE` keeps the token list in FILE (chosen once, warm).
use anyhow::{Context, Result};
use funrun_proto::columns::{HistoryReader, HourBatch, ReadRequest, Scope, SideFilter, column};
use funrun_proto::many::{ManyCursor, ManyRequest, ManyToken};
use history_columns::{ColumnsReader, Live};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::time::Instant;

fn process_cpu_ms() -> f64 {
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: plain call into a local.
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    let t = |v: libc::timeval| v.tv_sec as f64 * 1e3 + v.tv_usec as f64 / 1e3;
    t(u.ru_utime) + t(u.ru_stime)
}

fn psi() -> f64 {
    std::fs::read_to_string("/proc/pressure/cpu")
        .ok()
        .and_then(|s| {
            s.lines()
                .next()?
                .split_whitespace()
                .find_map(|w| w.strip_prefix("avg10=")?.parse().ok())
        })
        .unwrap_or(f64::NAN)
}

/// `read_bytes` of `/proc/self/io`: bytes this process had read from storage.
fn disk_read_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/io")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("read_bytes: ")?.trim().parse().ok())
        })
        .unwrap_or(0)
}

/// Drops the page cache of every file under `dir`, symlinks followed.
fn drop_cache(dir: &Path) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd.flatten() {
        let p = e.path();
        if std::fs::metadata(&p).is_ok_and(|m| m.is_dir()) {
            drop_cache(&p);
        } else if let Ok(f) = std::fs::File::open(&p) {
            // SAFETY: valid descriptor, whole file; advice only.
            unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        }
    }
}

/// What a backtest uses of a batch.
fn hash_batch(h: &mut Sha256, b: &HourBatch) {
    h.update(b.hour.to_le_bytes());
    h.update([b.complete as u8]);
    h.update(b.skipped.to_le_bytes());
    for k in 0..b.len {
        h.update(b.time_ms[k].to_le_bytes());
        h.update(b.quote_raw[k].to_le_bytes());
        h.update(b.token_raw[k].to_le_bytes());
        h.update([b.side[k]]);
        let tr = b.trader[k];
        if tr >= 0 {
            h.update(b.addresses[tr as usize].as_bytes());
        }
        h.update(b.addresses[b.quote_mint[k] as usize].as_bytes());
    }
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let usage = "many_cost DIR SINCE_MS UNTIL_MS TOKENS loop|many RUNS cold|warm";
    let dir = Path::new(a.get(1).context(usage)?);
    let since: i64 = a.get(2).context(usage)?.parse()?;
    let until: i64 = a.get(3).context(usage)?.parse()?;
    let tokens: usize = a.get(4).context(usage)?.parse()?;
    let mode = a.get(5).context(usage)?.as_str();
    let runs: usize = a.get(6).context(usage)?.parse()?;
    let cold = a.get(7).context(usage)? == "cold";
    // The tokens with the most SOL volume of the window, pages followed
    // (`MINTS=FILE`: read from FILE when it exists, else written there, so
    // that every run reads the same list).
    let saved = std::env::var("MINTS").ok();
    let known: Option<Vec<String>> = saved
        .as_ref()
        .and_then(|f| std::fs::read_to_string(f).ok())
        .map(|t| t.lines().map(String::from).collect());
    let mints: Vec<String> = if let Some(m) = known {
        m
    } else {
        use token_history::serve::query;
        let s = token_history::thp2::Store::open(dir)?;
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        while out.len() < tokens {
            let mut p = query::Params::new();
            p.insert("since".into(), (since / 1000).to_string());
            p.insert("until".into(), (until / 1000).to_string());
            p.insert("allowPartial".into(), "true".into());
            p.insert("limit".into(), (tokens - out.len()).min(1000).to_string());
            if let Some(c) = &cursor {
                p.insert("cursor".into(), c.clone());
            }
            let v = query::volume_search(&s, &p)?;
            let items = v["items"].as_array().context("items")?;
            out.extend(
                items
                    .iter()
                    .filter_map(|i| i["mint"].as_str().map(String::from)),
            );
            match v["nextCursor"].as_str() {
                Some(c) if !items.is_empty() => cursor = Some(c.to_owned()),
                _ => break,
            }
        }
        out.truncate(tokens);
        if let Some(f) = &saved {
            std::fs::write(f, out.join("\n"))?;
        }
        out
    };
    let columns = column::TIME_MS
        | column::SIDE
        | column::TRADER
        | column::TOKEN_RAW
        | column::QUOTE_RAW
        | column::QUOTE_MINT;
    let request = |m: &str| ReadRequest {
        scope: Scope::Token(m.to_owned()),
        since_ms: since,
        until_ms: until,
        side: SideFilter::Any,
        with_signatures: false,
        allow_partial: true,
        after_hour: None,
        with_market: false,
        with_events: false,
        with_order: false,
        with_tx: false,
        columns: Some(columns),
        market_columns_listed: false,
    };
    for run in 0..runs {
        if cold {
            drop_cache(dir);
        }
        let reader = ColumnsReader::open(dir, Live::Off)?;
        let p0 = psi();
        let (io0, t, c) = (disk_read_bytes(), Instant::now(), process_cpu_ms());
        let mut hashes: Vec<Sha256> = mints.iter().map(|_| Sha256::new()).collect();
        let (mut trades, mut batches, mut counted) = (0u64, 0u64, 0u64);
        let mut each = |i: usize, b: &HourBatch| {
            trades += b.len as u64;
            batches += 1;
            counted += history_columns::batch_bytes(b) as u64;
            hash_batch(&mut hashes[i], b);
        };
        match mode {
            "loop" => {
                for (i, m) in mints.iter().enumerate() {
                    let mut r = request(m);
                    while let Some(b) = reader.read_hour(&r).expect("read") {
                        r.after_hour = Some(b.hour);
                        each(i, &b);
                    }
                }
            }
            "many" => {
                let mut cursor = ManyCursor::new(ManyRequest {
                    tokens: mints
                        .iter()
                        .map(|m| ManyToken {
                            mint: m.clone(),
                            since_ms: since,
                            until_ms: until,
                        })
                        .collect(),
                    side: SideFilter::Any,
                    allow_partial: true,
                    with_signatures: false,
                    with_market: false,
                    with_events: false,
                    with_order: false,
                    with_tx: false,
                    columns: Some(columns),
                })
                .expect("request");
                while let Some(b) = cursor.next_batch(&reader).expect("read") {
                    each(b.token, &b.batch);
                }
            }
            _ => anyhow::bail!("{usage}"),
        }
        let (ms, cpu) = (t.elapsed().as_secs_f64() * 1e3, process_cpu_ms() - c);
        let io = disk_read_bytes() - io0;
        let mut all = Sha256::new();
        for h in hashes {
            all.update(h.finalize());
        }
        let digest: String = all.finalize()[..8]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        println!(
            "{}",
            json!({"mode":mode,"cold":cold,"run":run,"tokens":mints.len(),"hours":(until-since)/3_600_000,
                "wall_ms":ms.round(),"cpu_ms":cpu.round(),"disk_read_mb":(io as f64/1048576.0*10.0).round()/10.0,
                "psi_before":p0,"psi_after":psi(),"trades":trades,"batches":batches,"counted_bytes":counted,
                "derived_hours":reader.derived_hours(),"digest":digest})
        );
    }
    Ok(())
}
