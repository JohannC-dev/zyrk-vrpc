#![allow(dead_code)]
//! Replay preparation: filtering rows outside the window and reading blocks
//! in groups give the same pages as preparing every row block by block (the
//! previous way, [`replay::LEGACY_PREPARE`]): same items, order, cursors and
//! hour entries, for every token, a few, or one, over windows aligned on
//! hours or not, with rows sitting in the file of a neighbouring hour, an
//! hour in chain order and one with its `tx.t2`. Its own process: the
//! legacy switch is global.
mod common;
use anyhow::Result;
use common::*;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use token_history::{
    order::{self, RowOrder, flags},
    serve::{http::parse_query, query, replay},
    thp2::{self, Store},
};

const H: i64 = 3_600_000;

fn archive() -> Vec<Value> {
    let text = include_str!("../src/bin/history2/testdata/archive-2026-11-06-22.jsonl");
    text.lines()
        .map(|l| {
            let v: Value = serde_json::from_str(l).unwrap();
            let mut row = v["row"].clone();
            for k in token_history::pumpapi::OMIT_V2 {
                row.as_object_mut().unwrap().remove(*k);
            }
            row
        })
        .filter(|r: &Value| r["mint"].is_string())
        .collect()
}

/// `N` rows over hours `HOUR-1 ..= HOUR+1` (by timestamp), in the file of
/// their hour, but every 4th in the file of the hour before and every 7th
/// in the file of the hour after.
const N: usize = 240;
fn rows() -> Vec<(i64, Value)> {
    let base = archive();
    (0..N)
        .map(|i| {
            let mut row = base[i % base.len()].clone();
            let line = i as u64 + 1;
            let ts = START - H + (i as i64 * 3 * H / N as i64) + (i as i64 * 7919) % 1000;
            row["_archiveLine"] = line.into();
            row["timestamp"] = ts.into();
            row["block"] = (400_000_000 + i as u64 / 3).into();
            let mut hour = ts.div_euclid(H);
            if i % 4 == 0 {
                hour -= 1;
            } else if i % 7 == 0 {
                hour += 1;
            }
            (hour, row)
        })
        .collect()
}

/// A chain order for hour `HOUR` (transactions out of line order, some
/// unknown) and the `tx.t2` of hour `HOUR + 1`.
fn sidecars(dir: &std::path::Path, rows: &[(i64, Value)]) -> Result<()> {
    let name = thp2::hour_name(HOUR * H);
    let mine: Vec<&Value> = rows.iter().filter(|r| r.0 == HOUR).map(|r| &r.1).collect();
    let orders: Vec<RowOrder> = (0..mine.len())
        .map(|i| match i % 5 {
            3 => RowOrder::unknown(flags::UNKNOWN_NO_MATCH),
            _ => RowOrder {
                flags: flags::KNOWN,
                tx: ((i * 7) % 11) as u32,
                events: vec![(i % 3) as u16],
            },
        })
        .collect();
    let slots: Vec<u64> = mine.iter().map(|r| r["block"].as_u64().unwrap()).collect();
    let (lo, hi) = (*slots.iter().min().unwrap(), *slots.iter().max().unwrap());
    let times: Vec<(u64, i64)> = (lo..=hi).map(|s| (s, 1_800_000_000 + s as i64)).collect();
    order::write_order_file(
        &dir.join("hours").join(&name),
        order::order_revision(&name, mine.len() as u64, "fixture"),
        &orders,
        &times,
        &[(lo, hi + 1)],
        &json!({}),
    )?;
    token_history::tx::derive_hour(dir, HOUR + 1)?;
    Ok(())
}

fn setup() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        unsafe { std::env::set_var("TOKEN_API_REPLAY_CACHE_HOURS", "512") };
        replay::TEST_RUN_ITEMS.store(7, Ordering::Relaxed);
        // Several groups per hour (blocks of one row, a few hundred bytes).
        thp2::TEST_BLOCK_GROUP_BYTES.store(3000, Ordering::Relaxed);
    });
}

fn code(e: &anyhow::Error) -> Option<&'static str> {
    e.downcast_ref::<query::ApiError>().map(|a| a.code)
}

fn ready(s: &mut Store, p: &query::Params) -> Result<Value> {
    let t0 = Instant::now();
    loop {
        match replay::events(s, p) {
            Err(e)
                if matches!(code(&e), Some("replay_preparing" | "replay_busy"))
                    && t0.elapsed() < Duration::from_secs(60) =>
            {
                std::thread::sleep(Duration::from_millis(5))
            }
            r => return r,
        }
    }
}

/// Every page of a window, as text; only the timing (`pageMs`, and the
/// bytes of the runs written, `preparedBytes`) left out.
fn pages(
    s: &mut Store,
    (since, until): (i64, i64),
    extra: &str,
    limit: usize,
) -> Result<Vec<String>> {
    let mut p = parse_query(&format!(
        "since_ms={since}&until_ms={until}&limit={limit}{extra}"
    ));
    let mut out = Vec::new();
    loop {
        let mut r = ready(s, &p)?;
        let next = r["nextCursor"].as_str().map(str::to_owned);
        r["workCost"].as_object_mut().unwrap().remove("pageMs");
        for h in r["hours"].as_array_mut().unwrap() {
            h.as_object_mut().unwrap().remove("preparedBytes");
        }
        out.push(serde_json::to_string(&r)?);
        match next {
            Some(c) => p.insert("cursor".into(), c),
            None => break,
        };
    }
    Ok(out)
}

/// Pages of each case, the hours prepared first (a warm pass), so that
/// readiness never splits pages differently.
fn all_pages(s: &mut Store, cases: &[((i64, i64), String, usize)]) -> Result<Vec<Vec<String>>> {
    cases
        .iter()
        .map(|(w, extra, limit)| {
            pages(s, *w, extra, *limit)?;
            pages(s, *w, extra, *limit)
        })
        .collect()
}

fn windows() -> Vec<(i64, i64)> {
    vec![
        // Inside hour HOUR, under a quarter of it: filtered.
        (START + 1_000_000, START + 1_500_000),
        // Thin edges (5 min, 200 s) around a full hour.
        (START + H - 300_000, START + 2 * H + 200_000),
        // Not aligned, edges over a quarter.
        (START + 1_234_567, START + H + 2_777_777),
        // Aligned: its neighbours are filtered.
        (START, START + H),
        (START - H, START + 2 * H),
        // The first again: hour HOUR is now prepared in full (served).
        (START + 1_000_000, START + 1_500_000),
    ]
}

#[test]
fn filtered_grouped_preparation_gives_the_pages_of_the_full_one() -> Result<()> {
    setup();
    let placed = rows();
    let dir = fixture_placed(&placed)?;
    sidecars(dir.path(), &placed)?;
    let mut s = Store::snapshot(dir.path())?;
    let mints: Vec<String> = {
        let set: HashSet<&str> = placed.iter().filter_map(|r| r.1["mint"].as_str()).collect();
        let mut v: Vec<String> = set.into_iter().map(str::to_owned).collect();
        v.sort();
        v
    };
    assert!(mints.len() >= 3);
    let scopes = [
        String::new(),
        format!("&mints={}", mints[0]),
        format!("&mints={}", mints[..3].join(",")),
    ];
    let mut cases = Vec::new();
    for w in windows() {
        for scope in &scopes {
            for limit in [1000, 7, 1] {
                cases.push((w, scope.clone(), limit));
            }
        }
    }
    replay::LEGACY_PREPARE.store(true, Ordering::Relaxed);
    let before = all_pages(&mut s, &cases)?;
    replay::LEGACY_PREPARE.store(false, Ordering::Relaxed);
    let after = all_pages(&mut s, &cases)?;
    for ((case, b), a) in cases.iter().zip(&before).zip(&after) {
        assert_eq!(b, a, "{case:?}");
    }
    // Not vacuous: windows hold items from a neighbouring hour's file, the
    // chain-ordered hour and transactions show up.
    let all: Vec<Value> = before
        .iter()
        .flatten()
        .map(|p| serde_json::from_str::<Value>(p).unwrap())
        .collect();
    let items: Vec<&Value> = all
        .iter()
        .flat_map(|p| p["items"].as_array().unwrap())
        .collect();
    let file_hour = |i: &Value| -> i64 {
        i["order"]["ord"]
            .as_str()
            .unwrap()
            .split(':')
            .next()
            .unwrap()
            .parse()
            .unwrap()
    };
    assert!(
        items
            .iter()
            .any(|i| file_hour(i) != i["time"]["ms"].as_i64().unwrap().div_euclid(H))
    );
    assert!(items.iter().any(|i| i["order"]["txIndex"].is_number()));
    assert!(items.iter().any(|i| i["tx"]["id"].is_number()));
    assert!(items.iter().any(|i| i["type"] == "poolEvent"));
    assert!(
        all.iter()
            .flat_map(|p| p["hours"].as_array().unwrap())
            .any(|h| h["normalizationSkipped"].as_u64() > Some(0))
    );
    Ok(())
}

/// Hour by hour: the items a window merges, the operation count and the
/// rejected operations are those of the full preparation; neighbours and
/// thin edges build only the rows of the window.
#[test]
fn each_prepared_hour_merges_the_same_items() -> Result<()> {
    setup();
    let placed = rows();
    let dir = fixture_placed(&placed)?;
    sidecars(dir.path(), &placed)?;
    let mints: HashSet<String> = placed
        .iter()
        .filter_map(|r| r.1["mint"].as_str().map(str::to_owned))
        .collect();
    let one: HashSet<String> = mints.iter().take(1).cloned().collect();
    let (mut filtered, mut fewer) = (0, 0);
    for w in windows() {
        for scope in [None, Some(one.clone()), Some(mints.clone())] {
            for hour in HOUR - 2..=HOUR + 2 {
                let old = replay::prepare_stats(dir.path(), hour, scope.clone(), w, true)?;
                let new = replay::prepare_stats(dir.path(), hour, scope.clone(), w, false)?;
                for k in [
                    "digest",
                    "itemsInWindow",
                    "operations",
                    "normalizationSkipped",
                    "ordered",
                    "rowsRead",
                    "blocksRead",
                ] {
                    assert_eq!(old[k], new[k], "{k} of hour {hour}, window {w:?}");
                }
                assert!(new["blockPreads"].as_u64() <= old["blockPreads"].as_u64());
                if new["filtered"] == true {
                    filtered += 1;
                    assert!(new["itemsWritten"].as_u64() <= old["itemsWritten"].as_u64());
                    fewer += u64::from(new["rowsBuilt"].as_u64() < old["rowsBuilt"].as_u64());
                }
            }
        }
    }
    assert!(filtered > 0 && fewer > 0, "{filtered} {fewer}");
    Ok(())
}

/// The index snapshot of a store blocks writers (rollback journal: the
/// read lock is held) until it ends: what a preparation does once planned.
#[test]
fn ending_the_snapshot_lets_a_writer_commit() -> Result<()> {
    let dir = fixture(&archive())?;
    let s = Store::snapshot(dir.path())?;
    let w = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    w.busy_timeout(Duration::ZERO)?;
    let write = || w.execute_batch("BEGIN IMMEDIATE; DELETE FROM gaps; COMMIT;");
    assert!(write().is_err());
    let _ = w.execute_batch("ROLLBACK");
    s.end_snapshot()?;
    write()?;
    // Ending twice, or without a snapshot, is harmless.
    s.end_snapshot()?;
    Store::open(dir.path())?.end_snapshot()?;
    Ok(())
}
