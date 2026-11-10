//! The replay source of hosted functions (`/internal/v1/replay/events`) on
//! real provider rows: live publication JSON, every token or a list, one
//! merged order, pages that resume exactly, pool events after the trades of
//! their line, creation trades marked.
mod common;
use anyhow::Result;
use common::*;
use serde_json::Value;
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use token_history::{
    serve::{http::parse_query, query, replay},
    thp2::Store,
};

fn archive() -> Vec<Value> {
    let text = include_str!("../src/bin/history2/testdata/archive-2026-11-06-22.jsonl");
    text.lines()
        .map(|l| {
            let v: Value = serde_json::from_str(l).unwrap();
            let line = v["line"].as_u64().unwrap();
            let mut row = v["row"].clone();
            for k in token_history::pumpapi::OMIT_V2 {
                row.as_object_mut().unwrap().remove(*k);
            }
            row["_archiveLine"] = line.into();
            row["timestamp"] = (START + line as i64).into();
            row
        })
        .filter(|r: &Value| r["mint"].is_string())
        .collect()
}

/// The shared fixtures this file does not need.
#[allow(dead_code)]
fn unused() -> (Value, [&'static str; 3]) {
    (row(1, true), [MINT, WALLET, QUOTE])
}

/// Small runs (several per hour: the merge is exercised) and a cache large
/// enough for every test of this file.
fn setup() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        unsafe { std::env::set_var("TOKEN_API_REPLAY_CACHE_HOURS", "64") };
        replay::TEST_RUN_ITEMS.store(7, Ordering::Relaxed);
    });
}

fn code(e: &anyhow::Error) -> Option<&'static str> {
    e.downcast_ref::<query::ApiError>().map(|a| a.code)
}

/// Asks again while the hour is being prepared (or the merges are busy).
fn ready(
    f: fn(&mut Store, &query::Params) -> Result<Value>,
    s: &mut Store,
    p: &query::Params,
) -> Result<Value> {
    let t0 = Instant::now();
    loop {
        match f(s, p) {
            Err(e)
                if matches!(code(&e), Some("replay_preparing" | "replay_busy"))
                    && t0.elapsed() < Duration::from_secs(60) =>
            {
                std::thread::sleep(Duration::from_millis(10))
            }
            r => return r,
        }
    }
}

fn page_all(s: &mut Store, extra: &str, limit: usize) -> Result<Vec<Value>> {
    let mut p = parse_query(&format!(
        "since_ms={START}&until_ms={}&limit={limit}{extra}",
        START + 3_600_000
    ));
    let mut items = Vec::new();
    loop {
        let r = ready(replay::events, s, &p)?;
        items.extend(r["items"].as_array().unwrap().iter().cloned());
        match r["nextCursor"].as_str() {
            Some(c) => p.insert("cursor".into(), c.to_owned()),
            None => break,
        };
    }
    Ok(items)
}

fn ord(item: &Value) -> (u64, u64) {
    let p: Vec<u64> = item["order"]["ord"]
        .as_str()
        .unwrap()
        .split(':')
        .map(|x| x.parse().unwrap())
        .collect();
    (p[1], p[2])
}

#[test]
fn every_token_merged_paged_exactly_with_pool_events_and_live_json() -> Result<()> {
    setup();
    let dir = fixture(&archive())?;
    let mut s = Store::snapshot(dir.path())?;
    let all = page_all(&mut s, "", 1000)?;
    // Small pages resume exactly where the previous one stopped.
    assert_eq!(page_all(&mut s, "", 3)?, all);
    assert_eq!(page_all(&mut s, "", 1)?, all);
    // No `order.t2` here: provider order (line, operation), the fallback.
    let keys: Vec<(u64, u64)> = all.iter().map(ord).collect();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(keys, sorted);
    assert!(all.iter().all(|i| i["order"]["txIndex"].is_null()));
    // Pool events come after the trades of their line (op 65535).
    let events: Vec<&Value> = all.iter().filter(|i| i["type"] == "poolEvent").collect();
    assert!(!events.is_empty());
    assert!(events.iter().all(|e| ord(e).1 == 65535));
    // Creation trades are marked for funrun's since-creation totals.
    let mints: HashSet<&str> = all.iter().filter_map(|i| i["mint"].as_str()).collect();
    assert!(mints.len() > 3);
    let created: HashSet<&str> = all
        .iter()
        .filter(|i| i["type"] == "poolEvent" && i["kind"] == "create")
        .filter_map(|i| i["mint"].as_str())
        .collect();
    for i in all.iter().filter(|i| i["replayCreate"] == true) {
        assert!(created.contains(i["mint"].as_str().unwrap()));
    }
    // Trades are the items of the token reads (same JSON as live), mint by mint.
    for mint in &mints {
        let mut p = params();
        p.insert("limit".into(), "1000".into());
        p.insert("allow_partial".into(), "true".into());
        let read = query::token_operations(&mut s, mint, &p)?;
        let ours: Vec<Value> = all
            .iter()
            .filter(|i| i["mint"] == *mint && i.get("type").is_none())
            .map(|i| {
                let mut i = i.clone();
                i.as_object_mut().unwrap().remove("replayCreate");
                i
            })
            .collect();
        assert_eq!(&ours, read["items"].as_array().unwrap(), "{mint}");
    }
    Ok(())
}

#[test]
fn a_token_list_reads_only_its_tokens_and_cursors_are_bound() -> Result<()> {
    let rows = archive();
    setup();
    let dir = fixture(&rows)?;
    let mut s = Store::snapshot(dir.path())?;
    let all = page_all(&mut s, "", 1000)?;
    let two: Vec<&str> = {
        let mut m: Vec<&str> = all.iter().filter_map(|i| i["mint"].as_str()).collect();
        m.dedup();
        m.into_iter().take(2).collect()
    };
    let listed = page_all(&mut s, &format!("&mints={}", two.join(",")), 2)?;
    let expected: Vec<Value> = all
        .iter()
        .filter(|i| two.contains(&i["mint"].as_str().unwrap()))
        .cloned()
        .collect();
    assert_eq!(listed, expected);
    // A cursor of one scope is refused by another.
    let mut p = parse_query(&format!(
        "since_ms={START}&until_ms={}&limit=1",
        START + 3_600_000
    ));
    let first = ready(replay::events, &mut s, &p)?;
    p.insert(
        "cursor".into(),
        first["nextCursor"].as_str().unwrap().into(),
    );
    p.insert("mints".into(), two[0].into());
    let e = replay::events(&mut s, &p)
        .unwrap_err()
        .downcast::<query::ApiError>()?;
    assert_eq!(e.code, "invalid_cursor");
    // More than 100 tokens, or a window over 7 days: refused.
    let many: Vec<String> = (0..101).map(|i| format!("m{i}")).collect();
    let p = parse_query(&format!(
        "since_ms={START}&until_ms={}&mints={}",
        START + 1,
        many.join(",")
    ));
    assert!(replay::events(&mut s, &p).is_err());
    let p = parse_query(&format!("since_ms=0&until_ms={}", 8 * 24 * 3_600_000i64));
    assert!(replay::events(&mut s, &p).is_err());
    Ok(())
}

fn window_params(since: i64, until: i64, extra: &str) -> query::Params {
    parse_query(&format!(
        "since_ms={since}&until_ms={until}&limit=1000{extra}"
    ))
}

#[test]
fn a_page_never_waits_and_a_prepared_hour_serves_every_window() -> Result<()> {
    setup();
    let dir = fixture(&archive())?;
    let mut s = Store::snapshot(dir.path())?;
    let p = window_params(START, START + 3_600_000, "");
    // First request: queued, answered at once.
    let t0 = Instant::now();
    let e = replay::events(&mut s, &p).unwrap_err();
    assert!(t0.elapsed() < Duration::from_millis(500));
    let a = e.downcast_ref::<query::ApiError>().unwrap();
    assert_eq!((a.status, a.code), (503, "replay_preparing"));
    assert_eq!(a.detail["hour"], 500_000);
    assert!(a.detail["retryAfterMs"].as_u64().unwrap() >= 1000);
    assert!(a.detail["retryAfterSeconds"].as_u64().unwrap() >= 1);
    // Then the same pages as paging from scratch, cursors resuming exactly.
    let first = ready(replay::events, &mut s, &p)?;
    assert_eq!(first["workCost"]["hoursPrepared"], 1);
    let all = page_all(&mut s, "", 1000)?;
    assert_eq!(first["items"].as_array().unwrap(), &all);
    assert_eq!(page_all(&mut s, "", 4)?, all);
    assert_eq!(replay::prepare_count(dir.path()), 1);
    // Other windows over the same hour: no new preparation, items filtered
    // by their time.
    let mut times: Vec<i64> = all
        .iter()
        .map(|i| i["time"]["ms"].as_i64().unwrap())
        .collect();
    times.sort();
    let n = times.len();
    for (since, until) in [
        (times[n / 4], times[3 * n / 4]),
        (START - 3_600_000, times[n / 2]),
    ] {
        let r = replay::events(&mut s, &window_params(since, until, ""))?;
        let expected: Vec<&Value> = all
            .iter()
            .filter(|i| (since..until).contains(&i["time"]["ms"].as_i64().unwrap()))
            .collect();
        assert!(!expected.is_empty());
        assert_eq!(
            r["items"].as_array().unwrap().iter().collect::<Vec<_>>(),
            expected
        );
        assert_eq!(r["workCost"]["hoursPrepared"], 0);
    }
    assert_eq!(replay::prepare_count(dir.path()), 1);
    Ok(())
}

#[test]
fn a_failed_preparation_is_reported_once_and_leaves_no_run() -> Result<()> {
    setup();
    let dir = fixture(&archive())?;
    // The last blocks cannot be read (runs were written before).
    let blocks = dir.path().join("hours/2027-01-15-08/blocks.t2");
    let data = std::fs::read(&blocks)?;
    std::fs::write(&blocks, &data[..data.len() * 4 / 5])?;
    let mut s = Store::snapshot(dir.path())?;
    let p = window_params(START, START + 3_600_000, "");
    let e = ready(replay::events, &mut s, &p).unwrap_err();
    let a = e.downcast_ref::<query::ApiError>().unwrap();
    assert_eq!((a.status, a.code), (502, "replay_prepare_failed"));
    assert!(a.detail["message"].as_str().is_some());
    let runs = replay::runs_dir(dir.path());
    let left = std::fs::read_dir(&runs).map_or(0, |d| d.count());
    assert_eq!(left, 0, "{}", runs.display());
    // Forgotten once reported: the next request prepares again.
    let e = replay::events(&mut s, &p).unwrap_err();
    assert_eq!(code(&e), Some("replay_preparing"));
    let e = ready(replay::events, &mut s, &p).unwrap_err();
    assert_eq!(code(&e), Some("replay_prepare_failed"));
    Ok(())
}

#[test]
fn price_replays_are_jobs_deterministic_and_need_tokens() -> Result<()> {
    setup();
    let dir = fixture(&archive())?;
    let mut s = Store::snapshot(dir.path())?;
    let base = format!(
        "since_ms={START}&until_ms={}&mode=both&factor=1.01&duration_ms=15000",
        START + 3_600_000
    );
    let e = replay::price_signals(&mut s, &parse_query(&base)).unwrap_err();
    let a = e.downcast_ref::<query::ApiError>().unwrap();
    assert_eq!((a.status, a.code), (400, "invalid_parameter"));
    assert_eq!(a.detail["parameter"], "mints");
    let mints: HashSet<String> = archive()
        .iter()
        .filter_map(|r| r["mint"].as_str().map(str::to_owned))
        .collect();
    let mints: Vec<String> = mints.into_iter().collect();
    let p = parse_query(&format!("{base}&mints={}", mints.join(",")));
    let t0 = Instant::now();
    let e = replay::price_signals(&mut s, &p).unwrap_err();
    assert!(t0.elapsed() < Duration::from_millis(500));
    assert_eq!(code(&e), Some("replay_preparing"));
    let a = ready(replay::price_signals, &mut s, &p)?;
    // Served once: asking again runs it again, with the same result.
    let e = replay::price_signals(&mut s, &p).unwrap_err();
    assert_eq!(code(&e), Some("replay_preparing"));
    let b = ready(replay::price_signals, &mut s, &p)?;
    assert_eq!(a["items"], b["items"]);
    assert_eq!(a["rules"][0]["scope"], "token");
    assert_eq!(a["rules"].as_array().unwrap().len(), mints.len());
    assert!(a["workCost"]["operations"].as_i64().unwrap() > 0);
    // The price job prepared its hour through the shared cache.
    assert_eq!(replay::prepare_count(dir.path()), 1);
    Ok(())
}
