//! The replay cache contract: an hour is prepared once per (store, hour,
//! revision, tokens), whatever the window, under the key
//! `{store}|{hour}|{revision}|{sidecars}|{tokens}`. A window needs its own
//! hours and one neighbour on each side (stored hours only); each of them
//! not cached yet is prepared once, and is then served to every later
//! window that needs it. So, for the sequences below, the preparations are
//! counted from that rule alone (the numbers in the comments), with the
//! pool's defaults (one thread, a cache of 12 hours: no sequence here needs
//! more). Its own process: the preparation delay is global.
//!
//! With row bounds (`hours.ts_min`, `ts_max`), a neighbour that holds no row
//! of the window is left out: the counts can only go down, for any sequence
//! (checked prefix by prefix on random sequences that overflow the cache),
//! and the keys stay the same.
mod common;
use anyhow::Result;
use common::*;
use serde_json::{Value, json};
use std::sync::{Mutex, atomic::Ordering};
use std::time::{Duration, Instant};
use token_history::{
    serve::{http::parse_query, query, replay},
    thp2::Store,
};

const H: i64 = 3_600_000;
const M: i64 = 60_000;
/// The window's hour `HOUR` starts at `S`.
const S: i64 = START;

/// Rows every 5 minutes over hours `HOUR-3 ..= HOUR+4`, each in the file of
/// its hour: 8 stored hours, the windows below and their neighbours inside.
fn store() -> Result<tempfile::TempDir> {
    let rows: Vec<Value> = (0..8 * 12)
        .map(|i| {
            let mut r = row(i as u64 + 1, i % 2 == 0);
            r["timestamp"] = (S - 3 * H + i as i64 * 5 * M + 1000).into();
            r
        })
        .collect();
    fixture_hours(&rows)
}

/// The tests share the pool: one at a time, so that a sequence's counts
/// and timing are its own.
static SERIAL: Mutex<()> = Mutex::new(());

fn code(e: &anyhow::Error) -> Option<&'static str> {
    e.downcast_ref::<query::ApiError>().map(|a| a.code)
}

fn query_of((since, until): (i64, i64), extra: &str) -> query::Params {
    parse_query(&format!(
        "since_ms={since}&until_ms={until}&limit=1000{extra}"
    ))
}

/// Every page of a window, asking again while its hours are prepared.
fn replay_all(s: &mut Store, w: (i64, i64), extra: &str) -> Result<usize> {
    let mut p = query_of(w, extra);
    let (t0, mut items) = (Instant::now(), 0);
    loop {
        match replay::events(s, &p) {
            Err(e)
                if matches!(code(&e), Some("replay_preparing" | "replay_busy"))
                    && t0.elapsed() < Duration::from_secs(60) =>
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(e) => return Err(e),
            Ok(r) => {
                items += r["items"].as_array().unwrap().len();
                match r["nextCursor"].as_str() {
                    Some(c) => p.insert("cursor".into(), c.to_owned()),
                    None => return Ok(items),
                };
            }
        }
    }
}

/// Row bounds of a fresh store: none, every hour's, or these hours'.
#[derive(Clone, Copy)]
enum Bounds<'a> {
    None,
    All,
    Some(&'a [i64]),
}

fn with_bounds(dir: &std::path::Path, b: Bounds) -> Result<()> {
    match b {
        Bounds::None => Ok(()),
        Bounds::All => fill_bounds(dir, None),
        Bounds::Some(h) => fill_bounds(dir, Some(h)),
    }
}

/// Preparations of each window of `seq` in turn, on a fresh store; the
/// cache keys checked to be one per hour of main's form.
fn counts(seq: &[(i64, i64)], extra: &str, scope: &str) -> Result<Vec<u64>> {
    counts_with(seq, extra, scope, Bounds::None)
}

fn counts_with(seq: &[(i64, i64)], extra: &str, scope: &str, b: Bounds) -> Result<Vec<u64>> {
    let dir = store()?;
    with_bounds(dir.path(), b)?;
    let mut s = Store::snapshot(dir.path())?;
    let mut out = Vec::new();
    for &w in seq {
        let before = replay::prepare_count(dir.path());
        assert!(replay_all(&mut s, w, extra)? > 0, "{w:?}");
        out.push(replay::prepare_count(dir.path()) - before);
    }
    check_ids(dir.path(), scope);
    Ok(out)
}

/// Every key is `{store}|{hour}|{revision}|{sidecars}|{tokens}`, one per
/// hour prepared: no window or other suffix in it.
fn check_ids(dir: &std::path::Path, scope: &str) {
    let ids = replay::hour_ids(dir);
    let mut hours = Vec::new();
    for id in &ids {
        let f: Vec<&str> = id.split('|').collect();
        assert_eq!(f.len(), 5, "{id}");
        assert_eq!(f[0], dir.display().to_string());
        assert_eq!(f[2].len(), 16, "{id}");
        if !scope.is_empty() {
            assert_eq!(f[4], scope, "{id}");
        }
        hours.push(f[1].parse::<i64>().unwrap());
    }
    let n = hours.len();
    hours.dedup();
    if !scope.is_empty() {
        assert_eq!(hours.len(), n, "{ids:?}");
        assert_eq!(n as u64, replay::prepare_count(dir), "{ids:?}");
    }
}

fn mint_scope() -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(MINT))[..24].to_owned()
}

#[test]
fn consecutive_windows_forward_reuse_the_neighbour() -> Result<()> {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let seq = [(S, S + H), (S + H, S + 2 * H), (S + 2 * H, S + 3 * H)];
    // [S, S+1h): hours S-1h, S, S+1h. Then S+2h, then S+3h: the hour before
    // and the window's own hour were prepared by the window before.
    assert_eq!(counts(&seq, "", "all")?, [3, 1, 1]);
    assert_eq!(
        counts(&seq, &format!("&mints={MINT}"), &mint_scope())?,
        [3, 1, 1]
    );
    Ok(())
}

#[test]
fn consecutive_windows_backward_reuse_the_neighbour() -> Result<()> {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let seq = [(S + H, S + 2 * H), (S, S + H), (S - H, S)];
    // S..S+2h, then S-1h, then S-2h.
    assert_eq!(counts(&seq, "", "all")?, [3, 1, 1]);
    Ok(())
}

#[test]
fn a_shifted_window_prepares_only_hours_not_cached() -> Result<()> {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let seq = [
        (S, S + H),
        // S-1h..S+1h again: nothing.
        (S + 15 * M, S + 45 * M),
        // S-1h..S+2h: S+2h.
        (S + 30 * M, S + 90 * M),
        // S-2h..S+1h: S-2h.
        (S - 30 * M, S + 30 * M),
        // The first again: nothing.
        (S, S + H),
    ];
    assert_eq!(counts(&seq, "", "all")?, [3, 0, 1, 1, 0]);
    Ok(())
}

#[test]
fn short_windows_inside_the_same_hours_prepare_once() -> Result<()> {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let seq = [
        (S + 5 * M, S + 10 * M),
        (S + 20 * M, S + 30 * M),
        (S + 40 * M, S + 55 * M),
        (S + 55 * M, S + 60 * M),
        (S, S + 15 * M),
    ];
    // S-1h..S+1h for each: prepared by the first only.
    assert_eq!(counts(&seq, "", "all")?, [3, 0, 0, 0, 0]);
    Ok(())
}

/// A window asked while another one's preparation of the same hour is
/// queued or running waits for it: nothing more is queued for that hour,
/// and both windows together prepare each hour once.
#[test]
fn a_pending_preparation_serves_every_window_of_its_hour() -> Result<()> {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = store()?;
    let mut s = Store::snapshot(dir.path())?;
    let (a, b) = ((S, S + H), (S + 10 * M, S + 20 * M));
    replay::PREPARE_DELAY_MS.store(300, Ordering::Relaxed);
    let first = replay::events(&mut s, &query_of(a, "")).unwrap_err();
    assert_eq!(code(&first), Some("replay_preparing"));
    let ids = replay::hour_ids(dir.path());
    // The window's first hour, S-1h, queued; and S prefetched (the pool
    // idles as S-1h is taken).
    assert!(!ids.is_empty() && ids.len() <= 2, "{ids:?}");
    let second = replay::events(&mut s, &query_of(b, "")).unwrap_err();
    assert_eq!(code(&second), Some("replay_preparing"));
    let detail = second.downcast_ref::<query::ApiError>().map(|a| &a.detail);
    assert_eq!(detail.map(|d| &d["hour"]), Some(&json!(HOUR - 1)));
    // Nothing queued for the second window that the first had not.
    let after = replay::hour_ids(dir.path());
    assert!(
        after.len() <= 2 && ids.iter().all(|i| after.contains(i)),
        "{after:?}"
    );
    replay::PREPARE_DELAY_MS.store(0, Ordering::Relaxed);
    replay_all(&mut s, b, "")?;
    replay_all(&mut s, a, "")?;
    // S-1h, S, S+1h: once each.
    assert_eq!(replay::prepare_count(dir.path()), 3);
    check_ids(dir.path(), "all");
    Ok(())
}

/// The sequences above, every hour with bounds: the rows of an hour are all
/// in its own file, so a window never needs a neighbour; with some hours
/// only, those without bounds are read as before. Never more than without.
#[test]
fn with_bounds_neighbours_holding_no_row_of_the_window_are_not_prepared() -> Result<()> {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mint = format!("&mints={MINT}");
    let forward = [(S, S + H), (S + H, S + 2 * H), (S + 2 * H, S + 3 * H)];
    let backward = [(S + H, S + 2 * H), (S, S + H), (S - H, S)];
    let shifted = [
        (S, S + H),
        (S + 15 * M, S + 45 * M),
        (S + 30 * M, S + 90 * M),
        (S - 30 * M, S + 30 * M),
        (S, S + H),
    ];
    let short = [
        (S + 5 * M, S + 10 * M),
        (S + 20 * M, S + 30 * M),
        (S + 40 * M, S + 55 * M),
        (S + 55 * M, S + 60 * M),
        (S, S + 15 * M),
    ];
    for (extra, scope) in [("", "all".to_string()), (mint.as_str(), mint_scope())] {
        assert_eq!(
            counts_with(&forward, extra, &scope, Bounds::All)?,
            [1, 1, 1]
        );
        assert_eq!(
            counts_with(&backward, extra, &scope, Bounds::All)?,
            [1, 1, 1]
        );
        assert_eq!(
            counts_with(&shifted, extra, &scope, Bounds::All)?,
            [1, 0, 1, 1, 0]
        );
        assert_eq!(
            counts_with(&short, extra, &scope, Bounds::All)?,
            [1, 0, 0, 0, 0]
        );
        // Mixed: bounds of HOUR-1 and HOUR+2 only (the others read as
        // before). Forward: HOUR, HOUR+1 (HOUR-1 left out); nothing (HOUR+2
        // left out); HOUR+2, HOUR+3.
        let some = Bounds::Some(&[HOUR - 1, HOUR + 2]);
        assert_eq!(counts_with(&forward, extra, &scope, some)?, [2, 0, 2]);
        // HOUR, HOUR+1; nothing (HOUR-1 left out); HOUR-2, HOUR-1.
        assert_eq!(counts_with(&backward, extra, &scope, some)?, [2, 0, 2]);
        // HOUR, HOUR+1; nothing; nothing (HOUR+2 left out); HOUR-2, HOUR-1.
        assert_eq!(counts_with(&shifted, extra, &scope, some)?, [2, 0, 0, 2, 0]);
        assert_eq!(counts_with(&short, extra, &scope, some)?, [2, 0, 0, 0, 0]);
        // A preparation left out may come later (by a window that needs
        // the hour), never more of them: every prefix prepares at most as
        // many hours.
        let sums = |v: Vec<u64>| -> Vec<u64> {
            v.iter()
                .scan(0, |t, x| {
                    *t += x;
                    Some(*t)
                })
                .collect()
        };
        for seq in [&forward[..], &backward, &shifted, &short] {
            let none = sums(counts_with(seq, extra, &scope, Bounds::None)?);
            for b in [Bounds::All, some] {
                let with = sums(counts_with(seq, extra, &scope, b)?);
                assert!(
                    with.iter().zip(&none).all(|(w, n)| w <= n),
                    "{with:?} {none:?}"
                );
            }
        }
    }
    Ok(())
}

/// A small xorshift: random sequences without a dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// 30 hours, rows every 20 minutes in their own file, and in some files a
/// row of the hour before (7 ms before the file's hour) or after.
fn long_store() -> Result<tempfile::TempDir> {
    let mut rows = Vec::new();
    let mut line = 0;
    for h in HOUR - 3..HOUR + 27 {
        for k in 0..3 {
            line += 1;
            let mut r = row(line, k % 2 == 0);
            r["timestamp"] = (h * H + 1000 + k * 20 * M).into();
            rows.push((h, r));
        }
        if h % 4 == 0 {
            line += 1;
            let mut r = row(line, true);
            r["timestamp"] = (h * H - 7).into();
            rows.push((h, r));
        }
        if h % 5 == 0 {
            line += 1;
            let mut r = row(line, false);
            r["timestamp"] = ((h + 1) * H + 3).into();
            rows.push((h, r));
        }
    }
    fixture_placed(&rows)
}

/// Every page of a window, waiting for its hours (no `503`, no prefetch:
/// the cache after it depends on the requests only); its items.
fn replay_items(dir: &std::path::Path, w: (i64, i64), extra: &str) -> Result<Vec<Value>> {
    let mut p = query_of(w, extra);
    let mut items = Vec::new();
    loop {
        let mut s = Store::snapshot(dir)?;
        let r = replay::events(&mut s, &p)?;
        items.extend(r["items"].as_array().unwrap().iter().cloned());
        match r["nextCursor"].as_str() {
            Some(c) => p.insert("cursor".into(), c.to_owned()),
            None => return Ok(items),
        };
    }
}

/// Random sequences of windows (any start, 1 ms to 20 h, every token or
/// one), over more hours than the cache keeps: with bounds (all, or some
/// hours), the preparations of every prefix of the sequence are at most
/// those without, the items are the same, the keys of the same form.
#[test]
fn random_sequences_never_prepare_more_with_bounds() -> Result<()> {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    replay::WAIT_PREPARED.store(true, Ordering::Relaxed);
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let mint = format!("&mints={MINT}");
    let (mut fewer, mut total_on, mut total_off) = (0u64, 0u64, 0u64);
    let result = (|| -> Result<()> {
        for round in 0..24 {
            let n = 6 + rng.below(10) as usize;
            let seq: Vec<((i64, i64), bool)> = (0..n)
                .map(|_| {
                    let since = S - 3 * H + rng.below(30 * H as u64) as i64;
                    let len = match rng.below(4) {
                        0 => 1 + rng.below(1000) as i64,
                        1 => 1 + rng.below(H as u64) as i64,
                        2 => H,
                        _ => 1 + rng.below(20 * H as u64) as i64,
                    };
                    ((since, since + len), rng.below(2) == 0)
                })
                .collect();
            let some: Vec<i64> = (HOUR - 3..HOUR + 27)
                .filter(|_| rng.below(2) == 0)
                .collect();
            let bounds = if round % 3 == 2 {
                Bounds::Some(&some)
            } else {
                Bounds::All
            };
            // One store after the other: the cache is the pool's, shared by
            // the stores (the entries of the first, older, go first).
            let run = |off: bool| -> Result<(Vec<Vec<Value>>, Vec<u64>)> {
                let dir = long_store()?;
                if !off {
                    with_bounds(dir.path(), bounds)?;
                }
                replay::HOUR_BOUNDS_OFF.store(off, Ordering::Relaxed);
                let (mut items, mut prefixes) = (Vec::new(), Vec::new());
                for &(w, all) in &seq {
                    let extra = if all { "" } else { mint.as_str() };
                    items.push(replay_items(dir.path(), w, extra)?);
                    prefixes.push(replay::prepare_count(dir.path()));
                }
                check_ids(dir.path(), "");
                Ok((items, prefixes))
            };
            let (a, offs) = run(true)?;
            let (b, ons) = run(false)?;
            for i in 0..seq.len() {
                assert_eq!(a[i], b[i], "round {round} window {i} {:?}", seq[i]);
                assert!(
                    ons[i] <= offs[i],
                    "round {round} prefix {i}: {ons:?} > {offs:?} ({seq:?})"
                );
            }
            let (on, off) = (ons[seq.len() - 1], offs[seq.len() - 1]);
            fewer += u64::from(on < off);
            total_on += on;
            total_off += off;
        }
        Ok(())
    })();
    replay::WAIT_PREPARED.store(false, Ordering::Relaxed);
    replay::HOUR_BOUNDS_OFF.store(false, Ordering::Relaxed);
    result?;
    assert!(fewer >= 12, "{fewer} sequences prepared fewer hours");
    eprintln!("preparations: {total_on} with bounds, {total_off} without");
    Ok(())
}

/// A prepared neighbour left out is marked used, as reading it would: the
/// cache evicts what it would have evicted, so a later window finds it.
/// Bounds of `HOUR+1` only; without the mark, the last window prepares it
/// again (one more than without bounds).
#[test]
fn a_ready_neighbour_left_out_stays_as_recent_as_if_read() -> Result<()> {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    replay::WAIT_PREPARED.store(true, Ordering::Relaxed);
    let n = HOUR + 1;
    let seq: Vec<(i64, i64)> = [(12, 24), (-1, 5), (24, 26), (1, 7), (-1, 5)]
        .iter()
        .map(|&(a, b)| ((n + a) * H, (n + b) * H))
        .collect();
    let run = |off: bool| -> Result<u64> {
        let dir = long_store()?;
        if !off {
            fill_bounds(dir.path(), Some(&[n]))?;
        }
        replay::HOUR_BOUNDS_OFF.store(off, Ordering::Relaxed);
        for &w in &seq {
            replay_items(dir.path(), w, "")?;
        }
        Ok(replay::prepare_count(dir.path()))
    };
    let r = run(true).and_then(|off| Ok((off, run(false)?)));
    replay::WAIT_PREPARED.store(false, Ordering::Relaxed);
    replay::HOUR_BOUNDS_OFF.store(false, Ordering::Relaxed);
    let (off, on) = r?;
    assert_eq!((off, on), (27, 27));
    Ok(())
}
