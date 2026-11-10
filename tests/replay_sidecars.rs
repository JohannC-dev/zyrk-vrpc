#![allow(dead_code)]
//! Replay determinism with the hour's side files (`order.t2`, `tx.t2`): its
//! own process, so no other test shares its replay queue.
mod common;
use anyhow::Result;
use common::*;
use serde_json::Value;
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

/// Two identical replays give the same items; an hour that gains its
/// `tx.t2` (or `order.t2`) after a replay prepared it is prepared again:
/// the cache never serves what the hour was before.
#[test]
fn identical_replays_match_and_a_new_sidecar_is_not_hidden_by_the_cache() -> Result<()> {
    setup();
    let dir = fixture(&archive())?;
    let mut s = Store::snapshot(dir.path())?;
    let before = page_all(&mut s, "", 1000)?;
    assert_eq!(page_all(&mut s, "", 1000)?, before);
    assert!(before.iter().all(|i| i["tx"]["id"].is_null()));
    let st = token_history::tx::derive_hour(dir.path(), common::HOUR)?.expect("signatures");
    assert!(st.transactions > 0);
    let after = page_all(&mut s, "", 1000)?;
    assert_eq!(page_all(&mut s, "", 7)?, after);
    assert_eq!(after.len(), before.len());
    assert!(after.iter().all(|i| i["tx"]["id"].is_number()));
    // The id is the provider line of the transaction's first row.
    for i in &after {
        assert!(
            i["tx"]["id"].as_u64().unwrap() <= i["provenance"]["providerLine"].as_u64().unwrap()
        );
        assert_eq!(
            i["tx"]["flags"],
            serde_json::json!(["bySignature", "providerIndex"])
        );
    }
    // Same items otherwise.
    let strip = |v: &[Value]| -> Vec<Value> {
        v.iter()
            .map(|i| {
                let mut i = i.clone();
                i.as_object_mut().unwrap().remove("tx");
                i
            })
            .collect()
    };
    assert_eq!(strip(&after), strip(&before));
    Ok(())
}
