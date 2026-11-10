//! The replay source of hosted functions (`/internal/v1/replay/events`) on
//! real provider rows: live publication JSON, every token or a list, one
//! merged order, pages that resume exactly, pool events after the trades of
//! their line, creation trades marked.
mod common;
use anyhow::Result;
use common::*;
use serde_json::Value;
use std::collections::HashSet;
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

fn page_all(s: &mut Store, extra: &str, limit: usize) -> Result<Vec<Value>> {
    let mut p = parse_query(&format!(
        "since_ms={START}&until_ms={}&limit={limit}{extra}",
        START + 3_600_000
    ));
    let mut items = Vec::new();
    loop {
        let r = replay::events(s, &p)?;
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
    let dir = fixture(&archive())?;
    unsafe { std::env::set_var("TOKEN_API_REPLAY_DIR", dir.path().join("tmp")) };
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
    let dir = fixture(&rows)?;
    unsafe { std::env::set_var("TOKEN_API_REPLAY_DIR", dir.path().join("tmp")) };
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
    let first = replay::events(&mut s, &p)?;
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

#[test]
fn price_replays_are_deterministic() -> Result<()> {
    let dir = fixture(&archive())?;
    unsafe { std::env::set_var("TOKEN_API_REPLAY_DIR", dir.path().join("tmp")) };
    let mut s = Store::snapshot(dir.path())?;
    let p = parse_query(&format!(
        "since_ms={START}&until_ms={}&mode=both&factor=1.01&duration_ms=15000",
        START + 3_600_000
    ));
    let a = replay::price_signals(&mut s, &p)?;
    let b = replay::price_signals(&mut s, &p)?;
    assert_eq!(a["items"], b["items"]);
    assert_eq!(a["rules"][0]["scope"], "global");
    assert!(a["workCost"]["operations"].as_i64().unwrap() > 0);
    Ok(())
}
