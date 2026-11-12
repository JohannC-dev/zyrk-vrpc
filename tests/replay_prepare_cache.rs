//! The replay cache contract: an hour is prepared once per (store, hour,
//! revision, tokens), whatever the window, under the key
//! `{store}|{hour}|{revision}|{sidecars}|{tokens}`. A window needs its own
//! hours and one neighbour on each side (stored hours only); each of them
//! not cached yet is prepared once, and is then served to every later
//! window that needs it. So, for the sequences below, the preparations are
//! counted from that rule alone (the numbers in the comments), with the
//! pool's defaults (one thread, a cache of 12 hours: no sequence here needs
//! more). Its own process: the preparation delay is global.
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

/// Preparations of each window of `seq` in turn, on a fresh store; the
/// cache keys checked to be one per hour of main's form.
fn counts(seq: &[(i64, i64)], extra: &str, scope: &str) -> Result<Vec<u64>> {
    let dir = store()?;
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
        assert_eq!(f[4], scope, "{id}");
        hours.push(f[1].parse::<i64>().unwrap());
    }
    let n = hours.len();
    hours.dedup();
    assert_eq!(hours.len(), n, "{ids:?}");
    assert_eq!(n as u64, replay::prepare_count(dir), "{ids:?}");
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
