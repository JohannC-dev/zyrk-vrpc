//! Collection metadata shared by the materializer and read-only API.
use serde_json::Value;
use std::{fs, path::Path};

/// Default retention in whole UTC days (production runs with 30 days).
pub const DEFAULT_RETENTION_DAYS: i64 = 30;

/// Largest retention the storage is designed for (disk budget, see
/// docs/WALLET_READ_COST.md § 9.6): a larger `live/retention_days` is capped.
pub const MAX_RETENTION_DAYS: i64 = 60;

/// `live/retention_days` capped at [`MAX_RETENTION_DAYS`], or
/// [`DEFAULT_RETENTION_DAYS`].
pub fn retention_days(dir: &Path) -> i64 {
    fs::read_to_string(dir.join("live/retention_days"))
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .filter(|d| (0..=3650).contains(d))
        .map_or(DEFAULT_RETENTION_DAYS, |d| d.min(MAX_RETENTION_DAYS))
}

pub fn retention_start(dir: &Path, now: i64) -> i64 {
    (now.div_euclid(86_400_000) - retention_days(dir)) * 86_400_000
}

pub fn status(dir: &Path) -> Option<Value> {
    serde_json::from_slice(&fs::read(dir.join("live/history_status.json")).ok()?).ok()
}
