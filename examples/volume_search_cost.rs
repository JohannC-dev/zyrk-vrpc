//! Cost and results of `volume/search` on a real (or synthetic) store.
//!
//!   cargo run --release --example volume_search_cost -- hourly SRC DST FILLER_DAYS [LEGACY_DAY...]
//!     A version 1 store DST (index written, the rest symlinked to SRC) whose
//!     token rows are per hour, as an index version 1 collector writes them:
//!     each whole-day row of SRC cut by hour, the cut hours also copied
//!     FILLER_DAYS days earlier (fake `hours` rows) so that the table spans
//!     as many days as production, all inserted hour after hour (oldest
//!     first), each hour's rows in mint order. Days LEGACY_DAY keep whole-day
//!     rows (`hod = -1`).
//!   ... -- split DIR [MAX_BATCHES]   index version 2 (`Splitting` while MAX_BATCHES < all)
//!   ... -- stats DIR                 token rows per day
//!   ... -- bench DIR SINCE UNTIL [k=v...]
//!     One search (a fresh snapshot): status, ms, work counters, SQLite
//!     page reads (cache misses of the connection), items; JSON line.
//!   ... -- diff DIR SEED WINDOWS [SMALL_PAGES]
//!     Random windows (1 minute to 24 h, aligned or not, min/max, quotes,
//!     limits 1/2/100/1000), pages followed by their cursor (every page at
//!     limit 1000, SMALL_PAGES (25) at most otherwise): one JSON line per
//!     page (request and full response). Run with two builds and compare.
//!     `DIFF_SINCE`, `DIFF_UNTIL` (seconds) narrow where windows are drawn.
use anyhow::{Context, Result, bail};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
    time::Instant,
};
use token_history::{
    history::Curves,
    packed2,
    serve::query::{self, Params},
    thp2::{self, Store, TokenLayout, parse_entries},
};

type HourRows = BTreeMap<i64, Vec<(u32, Vec<u8>, Vec<u8>)>>;
/// Rows of one copy, by hour: (mint, hod, blocks, curves).
type CopyRows<'a> = BTreeMap<i64, Vec<(u32, i64, &'a [u8], &'a [u8])>>;

fn put(out: &mut Vec<u8>, n: u64) {
    packed2::uint(out, n as u128)
}

/// Each whole-day row of `db` cut by hour: hour → (mint, blocks, curves).
/// Entries of hours absent from `hours` are left out (and minutes more than
/// an hour away from the hours kept).
fn cut_by_hour(db: &Connection, legacy: &HashSet<i64>) -> Result<(HourRows, HourRows)> {
    let (mut hourly, mut whole) = (HourRows::new(), HourRows::new());
    let published: HashSet<i64> = db
        .prepare("SELECT hour FROM hours")?
        .query_map([], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    let mut st = db.prepare("SELECT mint,day,hod,blocks,curves FROM token_days ORDER BY mint")?;
    let mut q = st.query([])?;
    while let Some(r) = q.next()? {
        let (mint, day, hod): (u32, i64, i64) = (r.get(0)?, r.get(1)?, r.get(2)?);
        let (blocks, curves): (Vec<u8>, Vec<u8>) = (r.get(3)?, r.get(4)?);
        if hod >= 0 || legacy.contains(&day) {
            // Kept as is, inserted with the day's last hour.
            let at = if hod >= 0 {
                day * 24 + hod
            } else {
                day * 24 + 23
            };
            let rows = if hod >= 0 { &mut hourly } else { &mut whole };
            rows.entry(at).or_default().push((mint, blocks, curves));
            continue;
        }
        let mut by_hod: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
        for e in parse_entries(&blocks, 4)? {
            if !published.contains(&(day * 24 + e[0] as i64)) {
                continue;
            }
            let b = by_hod.entry(e[0]).or_default();
            for x in &e {
                put(b, *x);
            }
        }
        let hods: Vec<u64> = by_hod.keys().copied().collect();
        if hods.is_empty() {
            continue;
        }
        let c = Curves::decode(&curves)?;
        let mut parts: BTreeMap<u64, Curves> = BTreeMap::new();
        for (k, s) in &c.series {
            for (&m, candle) in &s.minutes {
                let want = (m as i64 / 60 - day * 24).clamp(0, 23) as u64;
                // The nearest hour with blocks.
                let h = *hods
                    .iter()
                    .min_by_key(|&&h| (h as i64 - want as i64).abs())
                    .context("row without blocks")?;
                if (m as i64 / 60 - (day * 24 + h as i64)).abs() > 1 {
                    continue;
                }
                let p = parts.entry(h).or_default();
                let ser = p.series.entry(k.clone()).or_insert_with(|| {
                    let mut x = s.clone();
                    x.minutes.clear();
                    x
                });
                ser.minutes.insert(m, candle.clone());
            }
        }
        parts.entry(hods[0]).or_default().skipped_ops += c.skipped_ops;
        for (h, b) in by_hod {
            let cv = parts.remove(&h).unwrap_or_default().encode()?;
            hourly
                .entry(day * 24 + h as i64)
                .or_default()
                .push((mint, b, cv));
        }
    }
    Ok((hourly, whole))
}

fn hourly(src: &Path, dst: &Path, filler: i64, legacy: &[i64]) -> Result<()> {
    std::fs::create_dir_all(dst)?;
    for f in ["addrs.bin", "hours", "live", "report.json"] {
        let to = dst.join(f);
        if !to.exists() {
            std::os::unix::fs::symlink(src.join(f), to)?;
        }
    }
    let index = dst.join("index.sqlite");
    let status = std::process::Command::new("cp")
        .arg("--reflink=auto")
        .arg(src.join("index.sqlite"))
        .arg(&index)
        .status()?;
    anyhow::ensure!(status.success(), "cp");
    let db = Connection::open(&index)?;
    db.execute_batch("PRAGMA cache_size=-524288; PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF")?;
    anyhow::ensure!(
        TokenLayout::of(&db)? == TokenLayout::Inline,
        "a version 1 index"
    );
    let legacy: HashSet<i64> = legacy.iter().copied().collect();
    let t = Instant::now();
    let (hourly, whole) = cut_by_hour(&db, &legacy)?;
    eprintln!(
        "cut: {} hourly rows, {} whole-day rows, {:.0}s",
        hourly.values().map(Vec::len).sum::<usize>(),
        whole.values().map(Vec::len).sum::<usize>(),
        t.elapsed().as_secs_f64()
    );
    let hours: Vec<(i64, String, i64, i64, i64, i64, String)> = db
        .prepare("SELECT hour,name,rows,blocks,data_bytes,sig_bytes,receipt FROM hours")?
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
            ))
        })?
        .collect::<Result<_, _>>()?;
    db.execute_batch(
        "DROP TABLE token_days;
         CREATE TABLE token_days(mint INTEGER NOT NULL, day INTEGER NOT NULL, hod INTEGER NOT NULL, blocks BLOB NOT NULL, curves BLOB NOT NULL, PRIMARY KEY(mint,day,hod)) WITHOUT ROWID;
         CREATE INDEX token_days_day ON token_days(day);",
    )?;
    // Oldest filler copy first, the real hours last, each hour in mint order.
    for k in (0..=filler).rev() {
        let shift = k * 24;
        let tx = db.unchecked_transaction()?;
        if k > 0 {
            for h in &hours {
                let hour = h.0 - shift;
                tx.execute(
                    thp2::HOURS_INSERT,
                    params![
                        hour,
                        thp2::hour_name(hour * 3_600_000),
                        h.2,
                        h.3,
                        h.4,
                        h.5,
                        h.6
                    ],
                )?;
            }
        }
        let mut st = tx
            .prepare("INSERT INTO token_days(mint,day,hod,blocks,curves) VALUES(?1,?2,?3,?4,?5)")?;
        let mut all: CopyRows<'_> = BTreeMap::new();
        for (&hour, rows) in &hourly {
            let h = hour - shift;
            for (m, b, c) in rows {
                all.entry(h).or_default().push((*m, h.rem_euclid(24), b, c));
            }
        }
        for (&hour, rows) in &whole {
            let h = hour - shift;
            for (m, b, c) in rows {
                all.entry(h).or_default().push((*m, -1, b, c));
            }
        }
        for (hour, mut rows) in all {
            rows.sort_by_key(|r| (r.0, r.1));
            for (m, hod, b, c) in rows {
                st.execute(params![m, hour.div_euclid(24), hod, b, c])?;
            }
        }
        drop(st);
        tx.commit()?;
        eprintln!("copy -{k} days done, {:.0}s", t.elapsed().as_secs_f64());
    }
    Ok(())
}

fn split(dir: &Path, max_batches: u64) -> Result<()> {
    let db = Connection::open(dir.join("index.sqlite"))?;
    db.execute_batch("PRAGMA cache_size=-524288")?;
    thp2::migrate_index(&db)?;
    let mut n = 0;
    while n < max_batches {
        let b = thp2::split_step(
            &db,
            thp2::SPLIT_ROWS_PER_COMMIT,
            thp2::SPLIT_BYTES_PER_COMMIT,
        )?;
        n += 1;
        if b.done {
            break;
        }
    }
    eprintln!("{n} batches, layout {:?}", TokenLayout::of(&db)?);
    Ok(())
}

fn stats(dir: &Path) -> Result<()> {
    let db = Connection::open_with_flags(
        dir.join("index.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let layout = TokenLayout::of(&db)?;
    let mut st = db.prepare(&format!(
        "SELECT day,count(*),sum(hod=-1),sum(length(blocks)) FROM {} GROUP BY day",
        layout.blocks()
    ))?;
    let mut q = st.query([])?;
    while let Some(r) = q.next()? {
        let (d, n, w, b): (i64, i64, i64, i64) = (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?);
        println!("{}", json!({"day":d,"rows":n,"wholeDay":w,"blocksBytes":b}));
    }
    let pages: i64 = db.query_row("PRAGMA page_count", [], |r| r.get(0))?;
    println!("{}", json!({"layout":format!("{layout:?}"),"pages":pages}));
    Ok(())
}

/// Page reads SQLite issued for the connection (its page cache misses).
fn cache_misses(db: &Connection) -> i64 {
    let (mut cur, mut hi) = (0, 0);
    // SAFETY: a valid open connection; out-parameters are local.
    unsafe {
        rusqlite::ffi::sqlite3_db_status(
            db.handle(),
            rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
            &mut cur,
            &mut hi,
            0,
        );
    }
    cur as i64
}

fn run(s: &Store, p: &Params) -> Value {
    match query::volume_search(s, p) {
        Ok(v) => json!({"status":200,"body":v}),
        Err(e) => match e.downcast_ref::<query::ApiError>() {
            Some(a) => json!({"status":a.status,"error":a.code,"detail":a.detail}),
            None => json!({"status":500,"error":e.to_string()}),
        },
    }
}

fn bench(dir: &Path, since: i64, until: i64, extra: &[String]) -> Result<()> {
    let mut p = Params::new();
    p.insert("since".into(), since.to_string());
    p.insert("until".into(), until.to_string());
    p.insert("limit".into(), "2".into());
    for kv in extra {
        let (k, v) = kv.split_once('=').context("k=v")?;
        p.insert(k.into(), v.into());
    }
    let s = Store::snapshot(dir)?;
    let m0 = cache_misses(&s.db);
    let t = Instant::now();
    let out = run(&s, &p);
    let ms = t.elapsed().as_secs_f64() * 1000.0;
    let w = query::last_search_work();
    println!(
        "{}",
        json!({"since":since,"until":until,"status":out["status"],"error":out["error"],"ms":(ms*10.0).round()/10.0,
            "rowsScanned":w.rows_scanned,"rowsDecoded":w.rows_decoded,"sqlitePageReads":cache_misses(&s.db)-m0,
            "items":out["body"]["items"].as_array().map(|a|a.len()),
            "first":out["body"]["items"][0]["mint"]})
    );
    Ok(())
}

/// xorshift64*: a reproducible stream without a dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

fn diff(dir: &Path, seed: u64, windows: usize, small_pages: usize) -> Result<()> {
    let s = Store::snapshot(dir)?;
    let (lo, hi) = query::bounds(&s);
    // `DIFF_SINCE` / `DIFF_UNTIL` (seconds): windows drawn there instead.
    let env = |k: &str, d: i64| {
        std::env::var(k)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(d)
    };
    let (lo, hi) = (env("DIFF_SINCE", lo / 1000), env("DIFF_UNTIL", hi / 1000));
    let mut rng = Rng(seed.max(1));
    let quotes = [
        None,
        Some("So11111111111111111111111111111111111111112"),
        Some("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"),
    ];
    let (mut pages, mut capped) = (0, 0);
    for w in 0..windows {
        let len = match rng.below(6) {
            0 => 60 * (1 + rng.below(59)),
            1 => 3600,
            2 => 3600 * (1 + rng.below(23)),
            3 => 86400,
            4 => 60 * (1 + rng.below(24 * 60)),
            _ => 3600 * (2 + rng.below(5)),
        } as i64;
        // Aligned on the hour half the time; up to an hour outside the data.
        let span = (hi - lo + 7200 - len).max(1) as u64;
        let mut since = lo - 3600 + rng.below(span) as i64;
        since = if rng.below(2) == 0 {
            since.div_euclid(3600) * 3600
        } else {
            since.div_euclid(60) * 60
        };
        let since = since.max(0);
        let mut p = Params::new();
        p.insert("since".into(), since.to_string());
        p.insert("until".into(), (since + len).to_string());
        let lim = [1u64, 2, 100, 1000][rng.below(4) as usize];
        p.insert("limit".into(), lim.to_string());
        if let Some(q) = quotes[rng.below(3) as usize] {
            p.insert("quote".into(), q.into());
        }
        match rng.below(5) {
            0 => {
                p.insert(
                    "min".into(),
                    ["0.5", "10", "0.000001", "100"][rng.below(4) as usize].into(),
                );
            }
            1 => {
                p.insert("max".into(), ["1", "100"][rng.below(2) as usize].into());
            }
            2 => {
                p.insert("min".into(), "0.01".into());
                p.insert("max".into(), "50".into());
            }
            3 => {
                p.insert(
                    "min".into(),
                    ["25", "200", "1000"][rng.below(3) as usize].into(),
                );
            }
            _ => {}
        }
        if rng.below(3) > 0 {
            p.insert("allow_partial".into(), "true".into());
        }
        let mut page = 0;
        loop {
            let out = run(&s, &p);
            pages += 1;
            let req: BTreeMap<_, _> = p.iter().collect();
            println!(
                "{}",
                json!({"window":w,"page":page,"request":req,"response":out})
            );
            match out["body"]["nextCursor"].as_str() {
                // Every page at limit 1000; at most `small_pages` otherwise.
                Some(c) if lim == 1000 || page + 1 < small_pages => {
                    p.insert("cursor".into(), c.into());
                    page += 1;
                }
                Some(_) => {
                    capped += 1;
                    break;
                }
                None => break,
            }
        }
    }
    eprintln!("{windows} windows, {pages} pages, {capped} windows stopped at {small_pages} pages");
    Ok(())
}

/// CPU of decoding the curves of a day: whole decode, zstd alone, zstd with
/// one reused context.
fn decode_cost(dir: &Path, day: i64) -> Result<()> {
    let db = Connection::open_with_flags(
        dir.join("index.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let layout = TokenLayout::of(&db)?;
    let blobs: Vec<Vec<u8>> = db
        .prepare(&format!(
            "SELECT curves FROM {} WHERE day=?1",
            layout.rows()
        ))?
        .query_map([day], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    let t = Instant::now();
    let mut n = 0usize;
    for b in &blobs {
        n += Curves::decode(b)?.series.len();
    }
    let full = t.elapsed();
    let t = Instant::now();
    for b in &blobs {
        n += zstd::stream::decode_all(b.as_slice())?.len();
    }
    let z = t.elapsed();
    let t = Instant::now();
    let mut ctx = zstd::zstd_safe::DCtx::create();
    let mut out = Vec::new();
    for b in &blobs {
        out.clear();
        let mut d = zstd::stream::read::Decoder::with_context(b.as_slice(), &mut ctx);
        std::io::Read::read_to_end(&mut d, &mut out)?;
        n += out.len();
    }
    let zc = t.elapsed();
    println!(
        "{} blobs: decode {:?}, zstd {:?}, zstd+ctx {:?} ({n})",
        blobs.len(),
        full,
        z,
        zc
    );
    Ok(())
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let path = |i: usize| -> Result<&Path> { Ok(Path::new(a.get(i).context("argument")?)) };
    let num = |i: usize| -> Result<i64> { Ok(a.get(i).context("argument")?.parse()?) };
    match a.get(1).map(String::as_str) {
        Some("hourly") => hourly(
            path(2)?,
            path(3)?,
            num(4)?,
            &a[5..]
                .iter()
                .map(|d| d.parse())
                .collect::<Result<Vec<i64>, _>>()?,
        ),
        Some("split") => split(path(2)?, a.get(3).map_or(Ok(u64::MAX), |v| v.parse())?),
        Some("stats") => stats(path(2)?),
        Some("decode") => decode_cost(path(2)?, num(3)?),
        Some("bench") => bench(path(2)?, num(3)?, num(4)?, &a[5..]),
        Some("diff") => diff(
            path(2)?,
            num(3)? as u64,
            num(4)? as usize,
            a.get(5).map_or(Ok(25), |v| v.parse())?,
        ),
        _ => bail!("usage: see the file's header"),
    }
}
