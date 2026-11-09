//! Collection metadata shared by the materializer and read-only API.
use serde_json::Value;
use std::{fs, path::Path};

/// Default retention in whole UTC days (THP2 storage v2 fits 90 days in
/// about 140 GB, see docs/WALLET_READ_COST.md).
pub const DEFAULT_RETENTION_DAYS: i64 = 90;

/// `live/retention_days`, or [`DEFAULT_RETENTION_DAYS`].
pub fn retention_days(dir: &Path) -> i64 {
    fs::read_to_string(dir.join("live/retention_days"))
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .filter(|d| (0..=3650).contains(d))
        .unwrap_or(DEFAULT_RETENTION_DAYS)
}

pub fn retention_start(dir: &Path, now: i64) -> i64 {
    (now.div_euclid(86_400_000) - retention_days(dir)) * 86_400_000
}

pub fn status(dir: &Path) -> Option<Value> {
    serde_json::from_slice(&fs::read(dir.join("live/history_status.json")).ok()?).ok()
}
