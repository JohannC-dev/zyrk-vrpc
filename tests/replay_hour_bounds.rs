//! Replay windows leave out a neighbour hour whose row bounds prove it holds
//! no row of the window (`hours.ts_min`, `ts_max`): the pages (items, order,
//! cursors, coverage) are those of reading every neighbour, for rows at the
//! exact edges of the window in the neighbours' files, hours without bounds,
//! hours re-sealed between two requests. Pages are compared with the bounds
//! off (`replay::HOUR_BOUNDS_OFF`) and on, in one process: the keys are the
//! same. Pages wait for their hours (`replay::WAIT_PREPARED`), so that a
//! page depends on its request only. Its own process: the hooks are global.
mod common;
use anyhow::Result;
use common::*;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::{Mutex, atomic::Ordering};
use token_history::{
    serve::{http::parse_query, replay},
    thp2::Store,
};

const H: i64 = 3_600_000;
/// Hour `HOUR` starts at `S`.
const S: i64 = START;
const OTHER: &str = "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin";

static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    let g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    replay::WAIT_PREPARED.store(true, Ordering::Relaxed);
    replay::HOUR_BOUNDS_OFF.store(false, Ordering::Relaxed);
    g
}

/// A row of `mint` with timestamp `ts`, received 5 s later (a bound taken
/// from the reception time instead would be wrong at the edges).
fn at(line: u64, mint: &str, ts: i64) -> Value {
    let mut r = row(line, line.is_multiple_of(2));
    r["mint"] = mint.into();
    r["poolId"] = mint.into();
    r["timestamp"] = ts.into();
    r["_receivedMs"] = (ts + 5000).into();
    r
}

/// Hours `HOUR-2 ..= HOUR+3`, rows every 10 minutes in their own file
/// (alternately of `MINT` and `OTHER`), plus `extra` rows `(file hour, ts)`.
fn store(extra: &[(i64, i64)]) -> Result<tempfile::TempDir> {
    let mut rows = Vec::new();
    let mut line = 0;
    for h in HOUR - 2..=HOUR + 3 {
        for k in 0..6 {
            line += 1;
            let mint = if k % 2 == 0 { MINT } else { OTHER };
            rows.push((h, at(line, mint, h * H + 1000 + k * 600_000)));
        }
    }
    for (i, &(h, ts)) in extra.iter().enumerate() {
        line += 1;
        let mint = if i % 2 == 0 { MINT } else { OTHER };
        rows.push((h, at(line, mint, ts)));
    }
    fixture_blocks(&rows, &[2, 1, 3])
}

fn query(
    (since, until): (i64, i64),
    extra: &str,
    limit: usize,
) -> token_history::serve::query::Params {
    parse_query(&format!(
        "since_ms={since}&until_ms={until}&limit={limit}{extra}"
    ))
}

/// Every page of a window (each on a fresh snapshot, as token-api serves
/// them), without their informational parts (`hours`, `workCost`).
fn pages(
    dir: &std::path::Path,
    w: (i64, i64),
    extra: &str,
    limit: usize,
    off: bool,
) -> Result<(Vec<Value>, Vec<Value>)> {
    replay::HOUR_BOUNDS_OFF.store(off, Ordering::Relaxed);
    let mut p = query(w, extra, limit);
    let (mut out, mut hours) = (Vec::new(), Vec::new());
    loop {
        let mut s = Store::snapshot(dir)?;
        let mut v = replay::events(&mut s, &p)?;
        let o = v.as_object_mut().unwrap();
        o.remove("workCost");
        hours.extend(o.remove("hours").unwrap().as_array().unwrap().clone());
        let next = v["nextCursor"].as_str().map(str::to_owned);
        out.push(v);
        match next {
            Some(c) => p.insert("cursor".into(), c),
            None => break,
        };
        assert!(out.len() < 10_000, "{w:?}");
    }
    replay::HOUR_BOUNDS_OFF.store(false, Ordering::Relaxed);
    Ok((out, hours))
}

/// Hours of `hours` entries left out (`prepared: false`) and read.
fn split(hours: &[Value]) -> (BTreeSet<i64>, BTreeSet<i64>) {
    let (mut left, mut read) = (BTreeSet::new(), BTreeSet::new());
    for h in hours {
        let hour = h["hour"].as_i64().unwrap();
        if h["prepared"] == false {
            left.insert(hour);
        } else {
            read.insert(hour);
        }
    }
    (left, read)
}

const SCOPES: [&str; 3] = [
    "",
    "&mints=78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E",
    "&mints=78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E,9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin",
];

/// Pages with the bounds on equal those with them off, for every scope and
/// a few page sizes; returns the hours left out and the hours read (the
/// bounds on), the same for every scope and size.
fn same_pages(
    dir: &std::path::Path,
    w: (i64, i64),
) -> Result<(BTreeSet<i64>, BTreeSet<i64>, BTreeSet<i64>)> {
    let mut seen = None;
    let mut times = BTreeSet::new();
    for scope in SCOPES {
        for limit in [1, 2, 5, 1000] {
            let (off, off_hours) = pages(dir, w, scope, limit, true)?;
            let (on, on_hours) = pages(dir, w, scope, limit, false)?;
            assert_eq!(on, off, "{w:?} {scope} limit {limit}");
            assert!(split(&off_hours).0.is_empty());
            let (left, read) = split(&on_hours);
            // The hours read are those of reading every neighbour, minus the
            // ones left out.
            let all: BTreeSet<i64> = split(&off_hours).1;
            assert!(left.iter().all(|h| all.contains(h)), "{left:?} {all:?}");
            assert_eq!(
                read,
                all.difference(&left).copied().collect(),
                "{w:?} {scope}"
            );
            for p in &on {
                for i in p["items"].as_array().unwrap() {
                    times.insert(i["time"]["ms"].as_i64().unwrap());
                }
            }
            match &seen {
                None => seen = Some((left, read)),
                Some(s) => assert_eq!(s, &(left, read), "{w:?} {scope} limit {limit}"),
            }
        }
    }
    let (left, read) = seen.unwrap();
    Ok((left, read, times))
}

/// The window `[S, S+1h)` and rows at its edges in the neighbours' files:
/// at `since - 1` and `until` (outside: the neighbours are left out), or at
/// `since` and `until - 1` (inside: they are read).
#[test]
fn neighbours_are_left_out_exactly_at_the_edges_of_the_window() -> Result<()> {
    let _g = serial();
    let w = (S, S + H);
    // Outside the window, at 1 ms: both neighbours left out.
    let own: BTreeSet<i64> = (0..6).map(|k| S + 1000 + k * 600_000).collect();
    let with = |t: &[i64]| -> BTreeSet<i64> { own.iter().chain(t).copied().collect() };
    let dir = store(&[(HOUR - 1, S - 1), (HOUR + 1, S + H)])?;
    fill_bounds(dir.path(), None)?;
    let (left, read, times) = same_pages(dir.path(), w)?;
    assert_eq!(left, BTreeSet::from([HOUR - 1, HOUR + 1]), "{read:?}");
    assert_eq!(read, BTreeSet::from([HOUR]));
    assert_eq!(times, own);
    // Inside, at the edges: both read, their row in the pages.
    let dir = store(&[(HOUR - 1, S), (HOUR + 1, S + H - 1)])?;
    fill_bounds(dir.path(), None)?;
    let (left, read, times) = same_pages(dir.path(), w)?;
    assert!(left.is_empty(), "{left:?}");
    assert_eq!(read, BTreeSet::from([HOUR - 1, HOUR, HOUR + 1]));
    assert_eq!(times, with(&[S, S + H - 1]));
    // One of each.
    let dir = store(&[(HOUR - 1, S), (HOUR + 1, S + H)])?;
    fill_bounds(dir.path(), None)?;
    let (left, _, times) = same_pages(dir.path(), w)?;
    assert_eq!(left, BTreeSet::from([HOUR + 1]));
    assert_eq!(times, with(&[S]));
    let dir = store(&[(HOUR - 1, S - 1), (HOUR + 1, S + H - 1)])?;
    fill_bounds(dir.path(), None)?;
    let (left, _, times) = same_pages(dir.path(), w)?;
    assert_eq!(left, BTreeSet::from([HOUR - 1]));
    assert_eq!(times, with(&[S + H - 1]));
    Ok(())
}

/// Windows not aligned on hours, short ones, ones of several hours; rows in
/// a neighbour's file well inside the window; no bounds, some bounds.
#[test]
fn every_window_pages_as_with_every_neighbour_read() -> Result<()> {
    let _g = serial();
    let m = 60_000;
    let extra = [
        (HOUR - 1, S + 30 * m),
        (HOUR - 1, S + 30 * m - 1),
        (HOUR + 2, S + 2 * H - 1),
        (HOUR + 1, S + H - 16),
        (HOUR, S - 16),
        (HOUR + 2, S + 3 * H + 7),
    ];
    let windows = [
        (S, S + H),
        (S + 30 * m, S + 90 * m),
        (S + 30 * m - 1, S + 30 * m),
        (S + 30 * m, S + 30 * m + 1),
        (S - 1, S + 1),
        (S + H - 16, S + H - 15),
        (S + H - 17, S + 2 * H),
        (S + 1000, S + 2 * H + 1000),
        (S - H, S + 3 * H),
        (S + 5 * m, S + 10 * m),
    ];
    for fill in [
        None,
        Some(&[HOUR - 1, HOUR + 2][..]),
        Some(&[HOUR, HOUR + 1][..]),
    ] {
        let dir = store(&extra)?;
        let filled = fill.is_some();
        if let Some(h) = fill {
            fill_bounds(dir.path(), Some(h))?;
        }
        for &w in &windows {
            let (left, _, _) = same_pages(dir.path(), w)?;
            if !filled {
                assert!(left.is_empty());
            }
        }
    }
    // Every hour filled: something is left out, never a row.
    let dir = store(&extra)?;
    fill_bounds(dir.path(), None)?;
    let mut left_out = 0;
    for &w in &windows {
        left_out += same_pages(dir.path(), w)?.0.len();
    }
    assert!(left_out >= 5, "{left_out}");
    Ok(())
}

/// A replay of every token lists a neighbour left out after the window with
/// the `normalizationSkipped` its preparation reports (funrun marks
/// since-creation totals incomplete on it); for tokens, it is left out only
/// when that count is known (zero).
#[test]
fn a_neighbour_after_the_window_keeps_its_normalization_count() -> Result<()> {
    let _g = serial();
    let w = (S, S + H);
    let mut rows = Vec::new();
    for (i, h) in [HOUR - 1, HOUR, HOUR + 1].into_iter().enumerate() {
        for k in 0..3 {
            rows.push((
                h,
                at(
                    i as u64 * 10 + k + 1,
                    MINT,
                    h * H + 1000 + k as i64 * 60_000,
                ),
            ));
        }
    }
    // Hour HOUR+1: an operation without amounts (rejected).
    rows[7].1["breakdown"][0]["quoteAmount"] = "x".into();
    let dir = fixture_blocks(&rows, &[1])?;
    fill_bounds(dir.path(), None)?;
    let (on, hours) = pages(dir.path(), w, "", 1000, false)?;
    let (off, off_hours) = pages(dir.path(), w, "", 1000, true)?;
    assert_eq!(on, off);
    let after = |hs: &[Value]| hs.iter().find(|h| h["hour"] == HOUR + 1).cloned().unwrap();
    assert_eq!(
        after(&hours),
        json!({"hour": HOUR + 1, "prepared": false, "normalizationSkipped": 1})
    );
    assert_eq!(after(&off_hours)["normalizationSkipped"], 1);
    let before = hours.iter().find(|h| h["hour"] == HOUR - 1).cloned();
    assert_eq!(
        before,
        Some(json!({"hour": HOUR - 1, "prepared": false, "normalizationSkipped": 0}))
    );
    // A token: its count unknown without preparing it: read.
    let (_, hours) = pages(dir.path(), w, &format!("&mints={MINT}"), 1000, false)?;
    assert_eq!(after(&hours)["normalizationSkipped"], 1);
    assert!(after(&hours).get("prepared").is_none(), "{hours:?}");
    Ok(())
}

/// An hour re-sealed between two requests is judged by its new content:
/// without bounds (an older writer re-sealed it), read; filled again, by its
/// new bounds.
#[test]
fn a_re_sealed_neighbour_is_judged_by_its_new_content() -> Result<()> {
    let _g = serial();
    let w = (S, S + H);
    let dir = store(&[(HOUR + 1, S + H)])?;
    fill_bounds(dir.path(), None)?;
    let (left, _, times) = same_pages(dir.path(), w)?;
    assert_eq!(left, BTreeSet::from([HOUR - 1, HOUR + 1]));
    assert!(!times.contains(&(S + H - 1)));
    // Repaired: a row at `until - 1` in it now.
    let new = vec![at(900, MINT, S + H - 1), at(901, OTHER, S + H + 5)];
    reseal_hour(dir.path(), HOUR + 1, &new, "repaired")?;
    let (left, read, times) = same_pages(dir.path(), w)?;
    assert_eq!(left, BTreeSet::from([HOUR - 1]));
    assert!(read.contains(&(HOUR + 1)));
    assert!(times.contains(&(S + H - 1)));
    fill_bounds(dir.path(), Some(&[HOUR + 1]))?;
    let (left, _, times) = same_pages(dir.path(), w)?;
    assert_eq!(left, BTreeSet::from([HOUR - 1]));
    assert!(times.contains(&(S + H - 1)));
    // Repaired again, its rows after the window: left out again.
    reseal_hour(
        dir.path(),
        HOUR + 1,
        &[at(902, MINT, S + H)],
        "repaired twice",
    )?;
    fill_bounds(dir.path(), Some(&[HOUR + 1]))?;
    let (left, _, times) = same_pages(dir.path(), w)?;
    assert_eq!(left, BTreeSet::from([HOUR - 1, HOUR + 1]));
    assert!(!times.contains(&(S + H - 1)));
    Ok(())
}

/// The bounds a page uses are those of the revision of the hour's key: an
/// hour re-sealed after its bounds were read (here between the plan and the
/// keys, on a store read outside a snapshot) is read, not left out.
#[test]
fn bounds_count_only_for_the_revision_they_were_read_with() -> Result<()> {
    let _g = serial();
    let w = (S, S + H);
    let dir = store(&[(HOUR + 1, S + H)])?;
    fill_bounds(dir.path(), None)?;
    let path = dir.path().to_owned();
    *replay::AFTER_PLAN.lock().unwrap() = Some(Box::new(move || {
        reseal_hour(&path, HOUR + 1, &[at(900, MINT, S + H - 1)], "repaired").unwrap();
    }));
    let mut s = Store::open(dir.path())?;
    let v = replay::events(&mut s, &query(w, "", 1000));
    *replay::AFTER_PLAN.lock().unwrap() = None;
    let v = v?;
    let times: Vec<i64> = v["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["time"]["ms"].as_i64().unwrap())
        .collect();
    assert!(times.contains(&(S + H - 1)), "{times:?}");
    assert!(
        v["hours"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["hour"] == HOUR + 1 && h.get("prepared").is_none())
    );
    Ok(())
}

/// An hour of rows sent before 2026-10-29 18:15 UTC (no `quoteDecimals`)
/// may have been sealed when its trades quoted outside SOL/USDC were all
/// rejected: its stored count (`hours.norm_skips`) then overstates what a
/// read rejects now (`ops::archived_quote_decimals`). Such an hour, left out
/// after the window, is read instead (its count recomputed); a count of 0
/// stays trusted. Before: the stale count was reported.
#[test]
fn a_stale_normalization_count_of_an_october_hour_is_recomputed() -> Result<()> {
    let _g = serial();
    // 2026-10-24 00h UTC.
    const OLD: i64 = 498_000;
    let w = (OLD * H, (OLD + 1) * H);
    let mut rows = Vec::new();
    for (i, h) in [OLD - 1, OLD, OLD + 1].into_iter().enumerate() {
        for k in 0..3 {
            rows.push((
                h,
                at(
                    i as u64 * 10 + k + 1,
                    MINT,
                    h * H + 1000 + k as i64 * 60_000,
                ),
            ));
        }
    }
    // Hour OLD+1: a trade without amounts (rejected) and one quoted in ZEC
    // without `quoteDecimals` (read now, rejected by the seal of then).
    rows[7].1["breakdown"][0]["quoteAmount"] = "x".into();
    rows[8].1["quoteMint"] = "A7bdiYdS5GjqGFtxf17ppRHtDKPkkRqbKtR27dxvQXaS".into();
    let dir = fixture_blocks(&rows, &[1])?;
    fill_bounds(dir.path(), None)?;
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    let stored = |h: i64| -> Result<i64> {
        Ok(
            db.query_row("SELECT norm_skips FROM hours WHERE hour=?1", [h], |r| {
                r.get(0)
            })?,
        )
    };
    assert_eq!(stored(OLD + 1)?, 1);
    db.execute("UPDATE hours SET norm_skips=2 WHERE hour=?1", [OLD + 1])?;
    let (on, hours) = pages(dir.path(), w, "", 1000, false)?;
    let (off, _) = pages(dir.path(), w, "", 1000, true)?;
    assert_eq!(on, off);
    let of = |h: i64| hours.iter().find(|x| x["hour"] == h).cloned().unwrap();
    assert_eq!(of(OLD + 1)["normalizationSkipped"], 1, "{hours:?}");
    assert!(of(OLD + 1).get("prepared").is_none(), "{hours:?}");
    // The hour before (count 0) is still left out.
    assert_eq!(
        of(OLD - 1),
        json!({"hour": OLD - 1, "prepared": false, "normalizationSkipped": 0})
    );
    Ok(())
}
