//! A replay window whose tokens are quiet for more hours than the replay
//! cache keeps: every page makes progress (a page without items carries a
//! cursor past the quiet hours read), the replay ends.
mod common;
use anyhow::Result;
use common::*;
use serde_json::Value;
use std::time::{Duration, Instant};
use token_history::{
    serve::{http::parse_query, query, replay},
    thp2::Store,
};

#[test]
fn quiet_hours_beyond_the_cache_never_stall_a_replay() -> Result<()> {
    // Two prepared hours kept; the token trades in the first and last of 7.
    unsafe { std::env::set_var("TOKEN_API_REPLAY_CACHE_HOURS", "2") };
    const OTHER: &str = "So11111111111111111111111111111111111111112";
    let rows: Vec<Value> = (0..7i64)
        .map(|h| {
            let mut r = row(h as u64, true);
            r["timestamp"] = (START + h * 3_600_000 + 1_000).into();
            if (1..6).contains(&h) {
                r["mint"] = OTHER.into();
                r["poolId"] = OTHER.into();
            }
            r
        })
        .collect();
    let dir = fixture_hours(&rows)?;
    let mut s = Store::snapshot(dir.path())?;
    let mut p = parse_query(&format!(
        "since_ms={START}&until_ms={}&limit=10&mints={MINT}",
        START + 7 * 3_600_000
    ));
    let t0 = Instant::now();
    let mut items = Vec::new();
    loop {
        assert!(t0.elapsed() < Duration::from_secs(60), "the replay stalls");
        match replay::events(&mut s, &p) {
            Ok(r) => {
                items.extend(r["items"].as_array().unwrap().iter().cloned());
                match r["nextCursor"].as_str() {
                    Some(c) => p.insert("cursor".into(), c.to_owned()),
                    None => break,
                };
            }
            Err(e)
                if e.downcast_ref::<query::ApiError>()
                    .is_some_and(|a| matches!(a.code, "replay_preparing" | "replay_busy")) =>
            {
                std::thread::sleep(Duration::from_millis(10))
            }
            Err(e) => return Err(e),
        }
    }
    let trades: Vec<&Value> = items.iter().filter(|i| i.get("type").is_none()).collect();
    assert_eq!(trades.len(), 2, "{items:?}");
    assert!(trades.iter().all(|t| t["mint"] == MINT));
    Ok(())
}
