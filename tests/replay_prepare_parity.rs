#![allow(dead_code)]
//! Replay preparation: reading an hour's blocks in groups (one query for
//! their locations, adjacent blocks in one read) gives the same pages as
//! reading them one query and one read at a time (the previous way,
//! [`replay::LEGACY_PREPARE`]): same items, order, cursors and hour entries
//! (`preparedBytes` included), for every token, a few, or one, over windows
//! aligned on hours or not, page sizes 1000, 7 and 1, with rows sitting in
//! the file of a neighbouring hour, an hour in chain order and one with its
//! `tx.t2`, blocks of one row or several, some larger than a read group.
//! Each case and way runs on a store of its own, so that no preparation
//! cached by one is served to the other. Its own process: the legacy switch
//! is global.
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
/// Compressed bytes of a read group in these tests: several groups per
/// hour, and blocks larger than one.
const GROUP: u64 = 3000;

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
            // A few buys not exact at the token's decimals: rejected
            // operations (the archive's other ones, `add` and `remove`, are
            // pool events, never rejected).
            if i % 37 == 5 && row["breakdown"][0]["action"] == "buy" {
                row["breakdown"][0]["tokenAmount"] = "0.0000001".into();
            }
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
    // One modification time for every store: it is part of the hour's
    // preparation key, and of the cursors compared.
    for (hour, file) in [(HOUR, "order.t2"), (HOUR + 1, "tx.t2")] {
        let path = dir.join("hours").join(thp2::hour_name(hour * H)).join(file);
        std::fs::File::options()
            .write(true)
            .open(path)?
            .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_800_000_000))?;
    }
    Ok(())
}

/// Blocks of one row; blocks of 1, 3, 25 and 2 rows in turn (25 archive
/// rows compress to more than [`GROUP`]).
const LAYOUTS: [&[usize]; 2] = [&[1], &[1, 3, 25, 2]];

/// A fresh store of [`rows`] in blocks of `sizes`, with its sidecars.
fn store(sizes: &[usize]) -> Result<tempfile::TempDir> {
    let placed = rows();
    let dir = fixture_blocks(&placed, sizes)?;
    sidecars(dir.path(), &placed)?;
    Ok(dir)
}

fn setup() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        unsafe { std::env::set_var("TOKEN_API_REPLAY_CACHE_HOURS", "512") };
        replay::TEST_RUN_ITEMS.store(7, Ordering::Relaxed);
        thp2::TEST_BLOCK_GROUP_BYTES.store(GROUP, Ordering::Relaxed);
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

/// Every page of a window, as text; only the timing (`pageMs`) left out.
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
        // `prepareMs` is a duration; `hoursPrepared` and `blocksRead` stay.
        r["workCost"].as_object_mut().unwrap().remove("prepareMs");
        out.push(serde_json::to_string(&r)?);
        match next {
            Some(c) => p.insert("cursor".into(), c),
            None => break,
        };
    }
    Ok(out)
}

/// The pages of a case on a fresh store, its hours prepared by a first
/// pass, so that readiness never splits the compared pages differently.
fn case_pages(
    sizes: &[usize],
    legacy: bool,
    (w, extra, limit): &((i64, i64), String, usize),
) -> Result<Vec<String>> {
    replay::LEGACY_PREPARE.store(legacy, Ordering::Relaxed);
    let dir = store(sizes)?;
    let mut s = Store::snapshot(dir.path())?;
    pages(&mut s, *w, extra, *limit)?;
    let warm = pages(&mut s, *w, extra, *limit)?;
    drop(s);
    replay::LEGACY_PREPARE.store(false, Ordering::Relaxed);
    Ok(warm)
}

fn windows() -> Vec<(i64, i64)> {
    vec![
        // Inside hour HOUR.
        (START + 1_000_000, START + 1_500_000),
        // Thin edges (5 min, 200 s) around a full hour.
        (START + H - 300_000, START + 2 * H + 200_000),
        // Not aligned.
        (START + 1_234_567, START + H + 2_777_777),
        // Aligned: one hour, three hours.
        (START, START + H),
        (START - H, START + 2 * H),
    ]
}

fn mints() -> Vec<String> {
    let set: HashSet<String> = rows()
        .into_iter()
        .filter_map(|r| r.1["mint"].as_str().map(str::to_owned))
        .collect();
    let mut v: Vec<String> = set.into_iter().collect();
    v.sort();
    v
}

fn cases() -> Vec<((i64, i64), String, usize)> {
    let mints = mints();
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
    cases
}

#[test]
fn grouped_reads_give_the_pages_of_block_by_block_reads() -> Result<()> {
    setup();
    let cases = cases();
    let mut seen: Vec<Value> = Vec::new();
    for sizes in LAYOUTS {
        // The layout is what the test says: blocks of several rows, some
        // larger than a group, several groups per hour.
        let dir = store(sizes)?;
        let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
        let (max_rows, max_len, blocks): (u32, u64, u64) = db.query_row(
            "SELECT max(rows), max(length), count(*) FROM blocks WHERE hour=?1",
            [HOUR],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let data: u64 =
            db.query_row("SELECT data_bytes FROM hours WHERE hour=?1", [HOUR], |r| {
                r.get(0)
            })?;
        assert!(data > 3 * GROUP, "{data}");
        if sizes.len() > 1 {
            assert!(max_rows > 1 && max_len > GROUP, "{max_rows} {max_len}");
            assert!(blocks > 4);
        }
        for case in &cases {
            let old = case_pages(sizes, true, case)?;
            let new = case_pages(sizes, false, case)?;
            assert_eq!(old, new, "{sizes:?} {case:?}");
            for p in &old {
                seen.push(serde_json::from_str(p)?);
            }
        }
    }
    // Not vacuous: windows hold items from a neighbouring hour's file, the
    // chain-ordered hour and transactions show up, rejected operations are
    // counted, and the last rows of each hour file (its last block, the
    // last group read) are served.
    let items: Vec<&Value> = seen
        .iter()
        .flat_map(|p| p["items"].as_array().unwrap())
        .collect();
    let ord = |i: &Value| -> (i64, u64) {
        let o = i["order"]["ord"].as_str().unwrap();
        let mut f = o.split(':');
        (
            f.next().unwrap().parse().unwrap(),
            f.next().unwrap().parse().unwrap(),
        )
    };
    assert!(
        items
            .iter()
            .any(|i| ord(i).0 != i["time"]["ms"].as_i64().unwrap().div_euclid(H))
    );
    assert!(items.iter().any(|i| i["order"]["txIndex"].is_number()));
    assert!(items.iter().any(|i| i["tx"]["id"].is_number()));
    assert!(items.iter().any(|i| i["type"] == "poolEvent"));
    assert!(
        seen.iter()
            .flat_map(|p| p["hours"].as_array().unwrap())
            .any(|h| h["normalizationSkipped"].as_u64() > Some(0))
    );
    let placed = rows();
    for hour in HOUR - 1..=HOUR + 1 {
        // Its last 3 rows (one may be rejected by normalization).
        let lines: Vec<u64> = placed
            .iter()
            .filter(|r| r.0 == hour)
            .map(|r| r.1["_archiveLine"].as_u64().unwrap())
            .collect();
        let last = &lines[lines.len() - 3..];
        assert!(
            items
                .iter()
                .any(|i| ord(i).0 == hour && last.contains(&ord(i).1)),
            "hour {hour}"
        );
    }
    Ok(())
}

/// Hour by hour: the items a window merges, the operation count, the
/// rejected operations and the bytes written are those of block-by-block
/// reads, with fewer reads issued.
#[test]
fn each_prepared_hour_merges_the_same_items() -> Result<()> {
    setup();
    let mints: HashSet<String> = mints().into_iter().collect();
    let one: HashSet<String> = mints.iter().take(1).cloned().collect();
    let mut fewer = 0;
    for sizes in LAYOUTS {
        let dir = store(sizes)?;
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
                        "blocksRead",
                        "preparedBytes",
                    ] {
                        assert_eq!(old[k], new[k], "{k} of hour {hour}, window {w:?}");
                    }
                    let (o, n) = (old["blockPreads"].as_u64(), new["blockPreads"].as_u64());
                    assert!(n <= o, "{n:?} {o:?}");
                    fewer += u64::from(n < o);
                }
            }
        }
    }
    assert!(fewer > 0);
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
