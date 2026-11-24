//! SQD Portal SPL Token / Token-2022 burn sidecar (`burns/<hour>/burns.t2`).
//!
//! Fetches only committed `Burn` (`0x08`) and `BurnChecked` (`0x0f`)
//! instructions from SQD Portal `/finalized-stream` for each sealed hour
//! (the two newest pending hours first, then the backlog oldest first, the
//! order `thp2-snapshots` builds in), filters them to token mints of the
//! store (a mint with token rows in `index.sqlite`, looked up by primary key
//! per distinct mint), and writes `burns/<hour>/burns.t2` atomically. An
//! hour's burns are those whose block time is in the hour: the slots fetched
//! are the hour's trade slots widened by [`SLOT_MARGIN`] on each side, so
//! hours never overlap nor leave gaps. A failing hour is retried with a
//! growing delay and never blocks the other hours.
//!
//! Designed for shared-IP polite usage on the free public SQD Portal:
//! - Default pacing: 2 000 ms between requests (`BURNS_MIN_INTERVAL_MS`).
//! - Respects `Retry-After` on HTTP 429 / 503 / 529.
//! - Mounts `/data` read-only and `/data/thp2/burns` read-write.
use anyhow::{Context, Result, bail, ensure};
use rusqlite::OptionalExtension;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::Read;
use std::path::PathBuf;
use std::time::{Duration, Instant};
use token_history::thp2::{Store, TokenLayout, hour_name};
use token_history::transfers::{
    BURNS_DIR, BurnRow, SPL_TOKEN_PROGRAM, TOKEN_2022_PROGRAM, burns_path, burns_valid,
    decode_sqd_burn_instruction, write_burns_file,
};

const DEFAULT_PORTAL: &str = "https://portal.sqd.dev/datasets/solana-mainnet";
const BODY_LIMIT: u64 = 128 << 20;
const LINE_LIMIT: usize = 32 << 20;
/// Slots fetched past an hour's first and last trade slots (~100 s each
/// side): burns of the hour between its trades and its edges.
const SLOT_MARGIN: u64 = 250;
const HOUR_MS: i64 = token_history::quotes::HOUR_MS;

struct Config {
    dir: PathBuf,
    portal: String,
    min_interval_ms: u64,
    loop_secs: Option<u64>,
    level: i32,
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| default.to_owned())
}

fn parse_args() -> Result<Config> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        bail!("usage: thp2-burns <thp2-dir> [--loop SECS] [--portal URL] [--level N]");
    }
    let mut dir = None;
    let mut loop_secs = None;
    let mut portal = env_or("BURNS_SQD_URL", DEFAULT_PORTAL);
    let mut level = 9i32;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--loop" => {
                i += 1;
                loop_secs = Some(args.get(i).context("--loop value")?.parse()?);
            }
            "--portal" => {
                i += 1;
                portal = args.get(i).context("--portal value")?.clone();
            }
            "--level" => {
                i += 1;
                level = args.get(i).context("--level value")?.parse()?;
            }
            s if s.starts_with('-') => bail!("unknown flag: {s}"),
            s => {
                ensure!(dir.is_none(), "unexpected positional arg: {s}");
                dir = Some(PathBuf::from(s));
            }
        }
        i += 1;
    }
    let min_interval_ms = env_or("BURNS_MIN_INTERVAL_MS", "2000")
        .parse()
        .unwrap_or(2000);
    Ok(Config {
        dir: dir.context("missing <thp2-dir>")?,
        portal: portal.trim_end_matches('/').to_owned(),
        min_interval_ms,
        loop_secs,
        level,
    })
}

fn retry_after(r: &ureq::http::Response<ureq::Body>, default: u64) -> u64 {
    r.headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok()?.trim().parse::<f64>().ok())
        .filter(|s| s.is_finite())
        .map_or(default, |s| s.ceil() as u64)
        .clamp(1, 60)
}

fn finalized_head(agent: &ureq::Agent, portal: &str) -> Result<u64> {
    let url = format!("{portal}/finalized-head");
    for _ in 0..8 {
        match agent.get(&url).call() {
            Ok(mut r) if r.status().as_u16() == 200 => {
                let v: Value = serde_json::from_str(&r.body_mut().read_to_string()?)?;
                return v["number"].as_u64().context("finalized-head number");
            }
            Ok(r) if matches!(r.status().as_u16(), 429 | 500 | 502 | 503 | 504 | 529) => {
                std::thread::sleep(Duration::from_secs(retry_after(&r, 5)));
            }
            Ok(r) => bail!("portal finalized-head: HTTP {}", r.status().as_u16()),
            Err(e) => {
                eprintln!("{}", json!({"burns_portal_err": format!("{e}")}));
                std::thread::sleep(Duration::from_secs(5));
            }
        }
    }
    bail!("portal finalized-head retries exhausted")
}

/// The slots to fetch for `hour` from its rows' `(slot, timestamp)`: the
/// slots of the rows timed in the hour (all rows when none is), widened by
/// [`SLOT_MARGIN`] on each side. `None` without rows.
fn slot_window(rows: &[(u64, Option<i64>)], hour: i64) -> Option<(u64, u64)> {
    let span = hour * HOUR_MS..(hour + 1) * HOUR_MS;
    let range = |in_hour: bool| {
        rows.iter()
            .filter(|r| !in_hour || r.1.is_some_and(|t| span.contains(&t)))
            .fold(None, |acc: Option<(u64, u64)>, &(s, _)| {
                Some(acc.map_or((s, s), |(lo, hi)| (lo.min(s), hi.max(s))))
            })
    };
    let (lo, hi) = range(true).or_else(|| range(false))?;
    Some((
        lo.saturating_sub(SLOT_MARGIN),
        hi.saturating_add(SLOT_MARGIN),
    ))
}

/// The burns of `hour`: those whose block time is in it (each burn in
/// exactly one hour, whatever the slots fetched).
fn retain_hour(burns: &mut Vec<BurnRow>, hour: i64) {
    let span = hour * HOUR_MS..(hour + 1) * HOUR_MS;
    burns.retain(|b| span.contains(&b.block_time_ms));
}

/// Scans an hour's stored blocks for the slots to fetch ([`slot_window`]).
fn hour_slot_range(store: &mut Store, hour: i64) -> Result<Option<(u64, u64)>> {
    let nblocks: u32 =
        store
            .db
            .query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
                r.get(0)
            })?;
    let mut slots = Vec::new();
    for blk in 0..nblocks {
        let (_, rows) = store.block(hour, blk)?;
        for row in rows {
            if let Some(s) = row.get("block").and_then(Value::as_u64) {
                slots.push((s, row.get("timestamp").and_then(Value::as_i64)));
            }
        }
    }
    Ok(slot_window(&slots, hour))
}

/// What identifies the hour's current seal in `index.sqlite`: changed by a
/// repair or a reseal while its burns were fetched (`None`: gone).
type HourIdentity = (Option<Vec<u8>>, String, i64, i64);
fn hour_identity(store: &Store, hour: i64) -> Result<Option<HourIdentity>> {
    Ok(store
        .db
        .query_row(
            "SELECT content_hash, receipt, rows, blocks FROM hours WHERE hour=?1",
            [hour],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?)
}

/// One response body of `/finalized-stream`: the last block read, and the
/// error that cut the body (after which the stream resumes past that block).
struct Body {
    last_slot: Option<u64>,
    broken: Option<anyhow::Error>,
}

/// Reads one response body into `out`. A block's burns go in only once the
/// whole block is read. `Err`: an index error (not retried here).
fn read_body(
    reader: Box<dyn Read>,
    store: &Store,
    tracked: &mut Tracked,
    out: &mut Vec<BurnRow>,
) -> Result<Body> {
    let mut last_slot = None;
    let mut block_burns = Vec::new();
    for line in token_history::lines::capped(std::io::BufReader::new(reader), LINE_LIMIT) {
        let parsed = (|| -> Result<Option<(u64, i64, Value)>> {
            let line = line?;
            if line.is_empty() {
                return Ok(None);
            }
            let b: Value = serde_json::from_slice(&line)?;
            let slot = b["header"]["number"].as_u64().context("block number")?;
            // A burn's time is its block's: never guessed.
            let ts_ms = b["header"]["timestamp"]
                .as_i64()
                .with_context(|| format!("block {slot}: no timestamp"))?
                .saturating_mul(1000);
            Ok(Some((slot, ts_ms, b)))
        })();
        let (slot, ts_ms, b) = match parsed {
            Ok(Some(p)) => p,
            Ok(None) => continue,
            Err(e) => {
                return Ok(Body {
                    last_slot,
                    broken: Some(e),
                });
            }
        };
        block_burns.clear();
        if let Some(ixs) = b["instructions"].as_array() {
            for ix in ixs {
                if let Some(burn) = decode_sqd_burn_instruction(slot, ts_ms, ix)
                    && tracked.contains(store, &burn.mint)?
                {
                    block_burns.push(burn);
                }
            }
        }
        out.append(&mut block_burns);
        last_slot = Some(slot);
    }
    Ok(Body {
        last_slot,
        broken: None,
    })
}

/// Which mints are token mints of the store, looked up once per distinct
/// mint: its id in `keys` (primary key), then any token row of that id
/// (primary key prefix). Wallets and other addresses are in `keys` too, so
/// an id alone is not enough.
#[derive(Default)]
struct Tracked {
    seen: HashMap<String, bool>,
}

impl Tracked {
    fn contains(&mut self, store: &Store, mint: &str) -> Result<bool> {
        if let Some(&t) = self.seen.get(mint) {
            return Ok(t);
        }
        if self.seen.len() > 1 << 20 {
            self.seen.clear();
        }
        let t = match store.id(mint)? {
            None => false,
            Some(id) => {
                let layout = TokenLayout::of(&store.db)?;
                let mut found = false;
                for place in layout.places() {
                    let hit: Option<i64> = store
                        .db
                        .prepare_cached(&format!(
                            "SELECT 1 FROM {} WHERE mint=?1 LIMIT 1",
                            place.blocks
                        ))?
                        .query_row([id], |r| r.get(0))
                        .optional()?;
                    if hit.is_some() {
                        found = true;
                        break;
                    }
                }
                found
            }
        };
        self.seen.insert(mint.to_owned(), t);
        Ok(t)
    }
}

fn fetch_burns(
    agent: &ureq::Agent,
    portal: &str,
    from: u64,
    to: u64,
    store: &Store,
    tracked: &mut Tracked,
    min_interval_ms: u64,
) -> Result<(Vec<BurnRow>, u64, u64)> {
    let url = format!("{portal}/finalized-stream");
    let mut cur = from;
    let mut out = Vec::new();
    let mut reqs = 0u64;
    let mut retries = 0u64;
    let mut last_req = Instant::now() - Duration::from_millis(min_interval_ms);
    // Since the last progress: a slow but healthy hour never times out.
    let max_wait = Duration::from_secs(900);
    let mut started = Instant::now();

    while cur <= to {
        let elapsed = last_req.elapsed();
        if elapsed < Duration::from_millis(min_interval_ms) {
            std::thread::sleep(Duration::from_millis(min_interval_ms) - elapsed);
        }
        let q = json!({
            "type": "solana",
            "fromBlock": cur,
            "toBlock": to,
            "includeAllBlocks": false,
            "fields": {
                "block": {"number": true, "timestamp": true},
                "instruction": {"transactionIndex": true, "programId": true, "accounts": true, "data": true}
            },
            "instructions": [{
                "programId": [SPL_TOKEN_PROGRAM, TOKEN_2022_PROGRAM],
                "d1": ["0x08", "0x0f"],
                "isCommitted": true
            }]
        });
        reqs += 1;
        last_req = Instant::now();
        let wait_secs = match agent
            .post(&url)
            .header("Accept-Encoding", "zstd")
            .send_json(&q)
        {
            Ok(r) => match r.status().as_u16() {
                200 => {
                    let is_zstd = r
                        .headers()
                        .get("content-encoding")
                        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"zstd"));
                    let raw = r.into_body().into_with_config().limit(BODY_LIMIT).reader();
                    let reader: Box<dyn Read> = if is_zstd {
                        let mut d = zstd::stream::read::Decoder::new(raw)?;
                        d.window_log_max(token_history::lines::ZSTD_WINDOW_LOG_MAX)?;
                        Box::new(d)
                    } else {
                        Box::new(raw)
                    };
                    let body = read_body(reader, store, tracked, &mut out)?;
                    if let Some(s) = body.last_slot {
                        // Progress kept, even when the body broke after it.
                        cur = s.saturating_add(1);
                        started = Instant::now();
                    }
                    match (body.broken, body.last_slot) {
                        (None, Some(_)) => continue,
                        (None, None) => break,
                        (Some(e), _) => {
                            eprintln!(
                                "{}",
                                json!({"burns_stream_err": format!("{e:#}"), "resume_from": cur})
                            );
                            5
                        }
                    }
                }
                204 => break,
                429 | 500 | 502 | 503 | 504 | 529 => retry_after(&r, 5),
                code => bail!("portal finalized-stream HTTP {code}"),
            },
            Err(e) => {
                eprintln!("{}", json!({"burns_stream_err": format!("{e}")}));
                5
            }
        };
        retries += 1;
        ensure!(
            started.elapsed() < max_wait,
            "portal overloaded for > {:?}",
            max_wait
        );
        std::thread::sleep(Duration::from_secs(wait_secs));
    }
    Ok((out, reqs, retries))
}

/// Fetches and writes one hour's burns: the log line, `None` when nothing
/// was fetched (no rows, or not finalized yet).
fn burn_hour(
    cfg: &Config,
    agent: &ureq::Agent,
    store: &mut Store,
    tracked: &mut Tracked,
    head: u64,
    hour: i64,
    name: &str,
) -> Result<Option<Value>> {
    let t0 = Instant::now();
    let Some(seal) = hour_identity(store, hour)? else {
        return Ok(None);
    };
    let Some((slot_min, slot_max)) = hour_slot_range(store, hour)? else {
        write_burns_file(&burns_path(&cfg.dir, hour), 0, 0, Vec::new(), cfg.level)?;
        return Ok(None);
    };
    // Only once the hour's slots are safely finalized on SQD Portal.
    if slot_max.saturating_add(32) > head {
        return Ok(None);
    }
    let (mut burns, reqs, retries) = fetch_burns(
        agent,
        &cfg.portal,
        slot_min,
        slot_max,
        store,
        tracked,
        cfg.min_interval_ms,
    )?;
    retain_hour(&mut burns, hour);
    // Resealed or repaired meanwhile (its slots may differ), or removed:
    // never a file for another seal; the next pass fetches the new one.
    if hour_identity(store, hour)?.as_ref() != Some(&seal) {
        return Ok(Some(json!({"burns_hour_changed": name})));
    }
    let count = burns.len();
    let bytes = write_burns_file(
        &burns_path(&cfg.dir, hour),
        slot_min,
        slot_max,
        burns,
        cfg.level,
    )?;
    Ok(Some(json!({
        "burns_hour": name,
        "slot_min": slot_min,
        "slot_max": slot_max,
        "burns": count,
        "bytes": bytes,
        "reqs": reqs,
        "retries": retries,
        "seconds": t0.elapsed().as_secs_f64()
    })))
}

/// Per-hour retry state of failing hours: `(failures, next attempt)`.
type Backoff = HashMap<i64, (u32, Instant)>;

fn pass(cfg: &Config, agent: &ureq::Agent, backoff: &mut Backoff) -> Result<()> {
    let mut store = Store::open(&cfg.dir)?;
    let hours: Vec<i64> = store
        .db
        .prepare("SELECT hour FROM hours ORDER BY hour DESC")?
        .query_map([], |r| r.get(0))?
        .collect::<Result<Vec<_>, _>>()?;
    backoff.retain(|h, _| hours.contains(h));
    let now = Instant::now();
    let pending = order_pending(
        hours
            .into_iter()
            .filter(|&h| !burns_valid(&cfg.dir, h))
            .filter(|h| backoff.get(h).is_none_or(|(_, next)| *next <= now))
            .collect(),
    );
    if pending.is_empty() {
        return Ok(());
    }
    let head = finalized_head(agent, &cfg.portal)?;
    let mut tracked = Tracked::default();

    for hour in pending {
        let name = hour_name(hour * token_history::quotes::HOUR_MS);
        let r = burn_hour(cfg, agent, &mut store, &mut tracked, head, hour, &name);
        match r {
            Ok(log) => {
                backoff.remove(&hour);
                if let Some(log) = log {
                    eprintln!("{log}");
                }
            }
            Err(e) => {
                let n = backoff.get(&hour).map_or(0, |(n, _)| *n) + 1;
                // 1, 2, 4, ... minutes, at most an hour.
                let wait =
                    Duration::from_secs(60u64 << (n - 1).min(6)).min(Duration::from_secs(3600));
                backoff.insert(hour, (n, Instant::now() + wait));
                eprintln!(
                    "{}",
                    json!({"burns_hour_error": name, "failures": n,
                        "retry_s": wait.as_secs(), "error": format!("{e:#}")})
                );
            }
        }
    }
    Ok(())
}

/// `newest_first` (pending hours, newest first) in fetch order: the two
/// newest (recent hours stay fresh), then the rest oldest first, the order
/// `thp2-snapshots` builds in (a burns file appearing before the snapshots
/// built after it invalidates them; oldest first rebuilds each hour once).
fn order_pending(mut newest_first: Vec<i64>) -> Vec<i64> {
    let rest = newest_first.split_off(newest_first.len().min(2));
    newest_first.extend(rest.into_iter().rev());
    newest_first
}

fn main() -> Result<()> {
    let cfg = parse_args()?;
    std::fs::create_dir_all(cfg.dir.join(BURNS_DIR))?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(cfg.dir.join(BURNS_DIR).join("burns.lock"))?;
    lock.try_lock()
        .context("another thp2-burns holds burns.lock")?;
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(180)))
        .user_agent("token-history-burns/0.1")
        .build()
        .into();

    let mut backoff = Backoff::new();
    loop {
        if let Err(e) = pass(&cfg, &agent, &mut backoff) {
            eprintln!("{}", json!({"burns_pass_error": format!("{e:#}")}));
        }
        match cfg.loop_secs {
            Some(secs) => std::thread::sleep(Duration::from_secs(secs)),
            None => return Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn burn(slot: u64, t: i64) -> BurnRow {
        BurnRow {
            slot,
            block_time_ms: t,
            tx_index: 0,
            mint: "M".into(),
            owner: "O".into(),
            amount_raw: 1,
        }
    }

    /// Two adjacent hours whose widened slot windows overlap: each burn
    /// lands in exactly one hour, by its block time.
    #[test]
    fn hours_split_burns_by_block_time() {
        let h = 500_000i64;
        let (a, b) = (h * HOUR_MS, (h + 1) * HOUR_MS);
        // Hour h: trades at slots 1000..=1900, one late row timed in h + 1.
        let rows_h = [
            (1000, Some(a + 5)),
            (1900, Some(b - 5)),
            (5000, Some(b + 1)),
        ];
        assert_eq!(slot_window(&rows_h, h), Some((750, 2150)));
        let rows_h1 = [(1950, Some(b + 10)), (2800, Some(b + HOUR_MS - 1))];
        assert_eq!(slot_window(&rows_h1, h + 1), Some((1700, 3050)));
        // No row timed in the hour: all rows.
        assert_eq!(slot_window(&[(10, None)], h), Some((0, 260)));
        assert_eq!(slot_window(&[], h), None);
        let fetched = |lo: u64, hi: u64| {
            [
                burn(800, a - 1),
                burn(1500, a + 1),
                burn(1910, b - 1),
                burn(1920, b),
                burn(2100, b + 7),
                burn(3000, b + HOUR_MS),
            ]
            .into_iter()
            .filter(|x| (lo..=hi).contains(&x.slot))
            .collect::<Vec<_>>()
        };
        let mut in_h = fetched(750, 2150);
        retain_hour(&mut in_h, h);
        let mut in_h1 = fetched(1700, 3050);
        retain_hour(&mut in_h1, h + 1);
        assert_eq!(
            in_h.iter().map(|x| x.slot).collect::<Vec<_>>(),
            [1500, 1910]
        );
        assert_eq!(
            in_h1.iter().map(|x| x.slot).collect::<Vec<_>>(),
            [1920, 2100]
        );
    }

    #[test]
    fn pending_newest_two_then_oldest_first() {
        assert_eq!(order_pending(vec![9, 8, 7, 6, 5]), [9, 8, 5, 6, 7]);
        assert_eq!(order_pending(vec![9]), [9]);
        assert_eq!(order_pending(vec![]), Vec::<i64>::new());
    }
}
