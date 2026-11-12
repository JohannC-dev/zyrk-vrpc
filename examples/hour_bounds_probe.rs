//! Probe of the hours of a store (read only): per hour, the row timestamp
//! bounds, rows without an integer timestamp, rows outside the file's hour,
//! and the operations a replay of every token rejects (`normalizationSkipped`).
//!
//!   cargo run --release --example hour_bounds_probe -- STORE
use anyhow::Result;
use serde_json::json;
use std::path::Path;
use token_history::{serve::ops, thp2::Store};

const HOUR: i64 = 3_600_000;

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let mut s = Store::open(dir)?;
    let mut hours: Vec<i64> = s.hours.keys().copied().collect();
    hours.sort();
    for h in hours {
        let files = s.hour_blocks(h)?;
        let n: u32 =
            s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [h], |r| r.get(0))?;
        let ids: Vec<u32> = (0..n).collect();
        let (mut lo, mut hi, mut missing, mut rows, mut skips) =
            (i64::MAX, i64::MIN, 0u64, 0u64, 0u64);
        let mut outside = Vec::new();
        let mut mints_with_skips = std::collections::HashSet::new();
        let mut out = Vec::new();
        s.read_blocks(&files, &ids, &mut |_, block| {
            for r in block {
                rows += 1;
                match r["timestamp"].as_i64() {
                    Some(t) => {
                        lo = lo.min(t);
                        hi = hi.max(t);
                        if t.div_euclid(HOUR) != h {
                            outside.push(t - h * HOUR);
                        }
                        out.clear();
                        let k = ops::row_ops(r, &mut out).skipped_ops;
                        if k > 0 {
                            skips += k;
                            mints_with_skips.insert(r["mint"].as_str().unwrap_or("").to_owned());
                        }
                    }
                    None => missing += 1,
                }
            }
            Ok(())
        })?;
        outside.sort();
        println!(
            "{}",
            json!({"hour": h, "rows": rows, "tsMinOffset": lo - h * HOUR, "tsMaxOffset": hi - h * HOUR,
            "noTimestamp": missing, "outside": outside.len(), "outsideOffsets": &outside[..outside.len().min(20)],
            "normalizationSkipped": skips, "mintsWithSkips": mints_with_skips.len()})
        );
    }
    Ok(())
}
