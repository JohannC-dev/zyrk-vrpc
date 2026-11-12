//! Replay pages with the neighbours' row bounds against pages reading every
//! neighbour, on a real store (`/internal/v1/replay/events`).
//!
//!   replay_diff gen STORE N SEED > windows.jsonl
//!   replay_diff compare STORE windows.jsonl
//!   replay_diff digest STORE windows.jsonl
//!
//! `gen`: N random windows (start and end at the millisecond, 1 ms to 6 h,
//! 1, 3, 100 tokens (one set of 100) or every token, page sizes 1 to 1000), plus windows at
//! the edges of the rows stored outside their file's hour, with their
//! tokens. Every token and 100 tokens: windows inside `DIFF_HEAVY=A,B` hours
//! only (their preparations take minutes).
//! `compare`: each window paged with the bounds off and on in this process
//! (`replay::HOUR_BOUNDS_OFF`; the same prepared hours), pages waiting for
//! their hours (`replay::WAIT_PREPARED`), every page compared but `hours`
//! and `workCost`, each chain followed from every cursor (at most
//! `maxPages` pages); one JSON line per window, then the totals.
//! `digest`: public API only (also builds on a branch without the bounds):
//! each window paged twice, the second time from prepared hours, a SHA-256
//! of its pages but `hours` and `workCost`.
//! Set `TOKEN_API_REPLAY_DIR` (not a tmpfs) and `TOKEN_API_REPLAY_CACHE_HOURS`.
use anyhow::{Context, Result};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, io::BufRead, path::Path, time::Duration};
use token_history::{
    serve::{http::parse_query, replay},
    thp2::{Store, TokenLayout},
};

const H: i64 = 3_600_000;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

fn params(w: &Value, cursor: Option<&str>) -> token_history::serve::query::Params {
    let mut q = format!(
        "since_ms={}&until_ms={}&limit={}",
        w["since"], w["until"], w["limit"]
    );
    if let Some(m) = w["mints"].as_str() {
        q += &format!("&mints={m}");
    }
    let mut p = parse_query(&q);
    if let Some(c) = cursor {
        p.insert("cursor".into(), c.to_owned());
    }
    p
}

/// A page without its informational parts.
fn strip(mut v: Value) -> Value {
    let o = v.as_object_mut().unwrap();
    o.remove("hours");
    o.remove("workCost");
    v
}

/// One page, asking again while its hours are prepared (public API).
fn page(dir: &Path, p: &token_history::serve::query::Params) -> Result<Value> {
    loop {
        let mut s = Store::snapshot(dir)?;
        match replay::events(&mut s, p) {
            Ok(v) => return Ok(v),
            Err(e)
                if e.downcast_ref::<token_history::serve::query::ApiError>()
                    .is_some_and(|a| a.code == "replay_preparing" || a.code == "replay_busy") =>
            {
                std::thread::sleep(Duration::from_millis(200));
            }
            Err(e) => return Err(e),
        }
    }
}

/// Mints with the most postings in `hour`'s token rows (or its day's, for a
/// whole-day row).
fn busiest(s: &Store, hour: i64, n: usize) -> Result<Vec<String>> {
    let layout = TokenLayout::of(&s.db)?;
    let ids: Vec<u32> = s
        .db
        .prepare(&format!(
            "SELECT mint FROM {} WHERE day=?1 AND hod IN (-1, ?2) ORDER BY length(blocks) DESC, mint LIMIT ?3",
            layout.blocks()
        ))?
        .query_map(
            rusqlite::params![hour.div_euclid(24), hour.rem_euclid(24), n as i64],
            |r| r.get(0),
        )?
        .collect::<Result<_, _>>()?;
    ids.into_iter().map(|id| s.address(id)).collect()
}

fn generate(dir: &Path, n: usize, seed: u64) -> Result<()> {
    let mut s = Store::open(dir)?;
    let mut hours: Vec<i64> = s.hours.keys().copied().collect();
    hours.sort();
    let (first, last) = (hours[0], *hours.last().unwrap());
    let heavy: (i64, i64) = match std::env::var("DIFF_HEAVY") {
        Ok(v) => {
            let (a, b) = v.split_once(',').context("DIFF_HEAVY=A,B")?;
            (a.parse()?, b.parse()?)
        }
        Err(_) => (first, last),
    };
    // Rows outside their file's hour: their tokens and times.
    let mut outside: Vec<(i64, i64, String)> = Vec::new();
    for &h in &hours {
        let lo: Option<i64> =
            s.db.query_row("SELECT ts_min FROM hours WHERE hour=?1", [h], |r| r.get(0))?;
        let hi: Option<i64> =
            s.db.query_row("SELECT ts_max FROM hours WHERE hour=?1", [h], |r| r.get(0))?;
        if lo.is_some_and(|l| l >= h * H) && hi.is_some_and(|x| x < (h + 1) * H) {
            continue;
        }
        let nb: u32 =
            s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [h], |r| r.get(0))?;
        for b in 0..nb {
            for r in s.block(h, b)?.1 {
                if let Some(t) = r["timestamp"].as_i64()
                    && t.div_euclid(H) != h
                {
                    outside.push((h, t, r["mint"].as_str().unwrap_or("").to_owned()));
                }
            }
        }
    }
    eprintln!(
        "{}",
        json!({"rowsOutsideTheirHour": outside.len(), "rows": outside})
    );
    let mut rng = Rng(seed | 1);
    let mut picked: std::collections::HashMap<i64, Vec<String>> = Default::default();
    let mut tokens = |h: i64, k: usize, rng: &mut Rng| -> Result<String> {
        if let std::collections::hash_map::Entry::Vacant(e) = picked.entry(h) {
            e.insert(busiest(&s, h, 300)?);
        }
        let pool = &picked[&h];
        let mut set = BTreeSet::new();
        while set.len() < k.min(pool.len()) {
            // Busy tokens mostly, some from the long tail.
            let i = if rng.below(4) == 0 {
                rng.below(pool.len() as u64)
            } else {
                rng.below(20)
            };
            set.insert(pool[i as usize].clone());
        }
        anyhow::ensure!(set.len() == k, "{} tokens found for hour {h}", set.len());
        Ok(set.into_iter().collect::<Vec<_>>().join(","))
    };
    let limit = |rng: &mut Rng| match rng.below(3) {
        0 => 1 + rng.below(5),
        1 => 1 + rng.below(100),
        _ => 1 + rng.below(1000),
    };
    let hundred = busiest(&s, (heavy.0 + heavy.1) / 2, 100)?;
    anyhow::ensure!(hundred.len() == 100, "100 tokens");
    let hundred = hundred.join(",");
    let mut out = Vec::new();
    // Every token, and the tokens of the rows outside their hour, at the
    // edges of those rows' hours.
    let mut edge = BTreeSet::new();
    for (h, t, m) in &outside {
        let file = h * H;
        for (a, b) in [
            (file - H, file),
            (file - 1, file + 1),
            (*t, *t + 1),
            (*t - 1, *t),
            (*t, file),
            (file - H + 1, file - 15),
            (file, file + H),
            ((t.div_euclid(H)) * H, (t.div_euclid(H) + 1) * H),
        ] {
            edge.insert((a, b, Some(m.clone())));
            edge.insert((a, b, None));
        }
    }
    for (a, b, m) in edge {
        for lim in [1, 7, 1000] {
            out.push(json!({"since": a, "until": b, "mints": m, "limit": lim, "maxPages": 400, "edge": true}));
        }
    }
    for _ in 0..n {
        let k = [1usize, 3, 100, 0][rng.below(4) as usize];
        let (lo, hi) = if k == 0 || k == 100 {
            heavy
        } else {
            (first, last)
        };
        let span = (hi + 2 - lo) * H;
        let since = (lo - 1) * H + rng.below(span as u64) as i64;
        let len = match rng.below(4) {
            0 => 1 + rng.below(1000) as i64,
            1 => 1 + rng.below(H as u64) as i64,
            2 => 1 + rng.below(6 * H as u64) as i64,
            _ => H,
        };
        let until = since + len;
        let until = if k == 0 || k == 100 {
            until.min((hi + 1) * H + H / 2)
        } else {
            until
        };
        let since = since.min(until - 1).max(0);
        let h = since.div_euclid(H).clamp(first, last);
        // One set of 100 (its preparations take a minute an hour: shared
        // by every window of 100 tokens).
        let mints = match k {
            0 => Value::Null,
            100 => hundred.clone().into(),
            k => tokens(h, k, &mut rng)?.into(),
        };
        out.push(json!({"since": since, "until": until, "mints": mints, "limit": limit(&mut rng), "maxPages": 300}));
    }
    for w in out {
        println!("{w}");
    }
    Ok(())
}

fn windows(path: &str) -> Result<Vec<Value>> {
    std::io::BufReader::new(std::fs::File::open(path)?)
        .lines()
        .map(|l| Ok(serde_json::from_str(&l?)?))
        .collect()
}

fn compare(dir: &Path, path: &str) -> Result<()> {
    replay::WAIT_PREPARED.store(true, std::sync::atomic::Ordering::Relaxed);
    let set = |off: bool| replay::HOUR_BOUNDS_OFF.store(off, std::sync::atomic::Ordering::Relaxed);
    let (mut pages, mut items, mut diffs, mut truncated, mut left_out, mut listed) =
        (0u64, 0u64, 0u64, 0u64, 0u64, 0u64);
    let ws = windows(path)?;
    for (i, w) in ws.iter().enumerate() {
        let (mut cursor, mut n, mut wi, mut wd) = (None::<String>, 0u64, 0u64, 0u64);
        let mut left = BTreeSet::new();
        let t = std::time::Instant::now();
        loop {
            let p = params(w, cursor.as_deref());
            let run = |off: bool| -> Result<Value> {
                set(off);
                let mut s = Store::snapshot(dir)?;
                replay::events(&mut s, &p)
            };
            let off = run(true)?;
            let on = run(false)?;
            set(false);
            for h in on["hours"].as_array().unwrap() {
                if h["prepared"] == false {
                    left.insert(h["hour"].as_i64().unwrap());
                }
            }
            listed += on["hours"].as_array().unwrap().len() as u64;
            let next = off["nextCursor"].as_str().map(str::to_owned);
            wi += off["items"].as_array().unwrap().len() as u64;
            let (off, on) = (strip(off), strip(on));
            if off != on {
                wd += 1;
                eprintln!("{}", json!({"window": w, "page": n, "off": off, "on": on}));
            }
            n += 1;
            match next {
                Some(c) if n < w["maxPages"].as_u64().unwrap_or(300) => cursor = Some(c),
                Some(_) => {
                    truncated += 1;
                    break;
                }
                None => break,
            }
        }
        pages += n;
        items += wi;
        diffs += wd;
        left_out += left.len() as u64;
        println!(
            "{}",
            json!({"i": i, "window": w, "pages": n, "items": wi, "differences": wd,
            "leftOut": left, "seconds": t.elapsed().as_secs_f64()})
        );
    }
    println!(
        "{}",
        json!({"windows": ws.len(), "pages": pages, "items": items, "differences": diffs,
        "chainsCut": truncated, "neighboursLeftOut": left_out, "hoursEntries": listed})
    );
    Ok(())
}

fn digest(dir: &Path, path: &str) -> Result<()> {
    for (i, w) in windows(path)?.iter().enumerate() {
        let mut out = None;
        for pass in 0..2 {
            let (mut cursor, mut n, mut d) = (None::<String>, 0u64, Sha256::new());
            loop {
                let v = page(dir, &params(w, cursor.as_deref()))?;
                let next = v["nextCursor"].as_str().map(str::to_owned);
                d.update(strip(v).to_string());
                n += 1;
                match next {
                    Some(c) if n < w["maxPages"].as_u64().unwrap_or(300) => cursor = Some(c),
                    _ => break,
                }
            }
            if pass == 1 {
                out = Some(json!({"i": i, "pages": n, "digest": format!("{:x}", d.finalize())}));
            }
        }
        println!("{}", out.unwrap());
    }
    Ok(())
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[2]);
    match a[1].as_str() {
        "gen" => generate(dir, a[3].parse()?, a[4].parse()?),
        "compare" => compare(dir, &a[3]),
        "digest" => digest(dir, &a[3]),
        m => anyhow::bail!("unknown mode {m}"),
    }
}
