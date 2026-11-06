//! Collection metadata shared by the materializer and read-only API.
use serde_json::Value;
use std::{fs, path::Path};

pub fn retention_start(dir: &Path, now: i64) -> i64 {
    let days = fs::read_to_string(dir.join("live/retention_days"))
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .filter(|d| (0..=3650).contains(d))
        .unwrap_or(30);
    (now.div_euclid(86_400_000) - days) * 86_400_000
}

pub fn status(dir: &Path) -> Option<Value> {
    serde_json::from_slice(&fs::read(dir.join("live/history_status.json")).ok()?).ok()
}
