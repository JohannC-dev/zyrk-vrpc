//! `history2 order-hours`: the on-chain order (`order.t2`) of stored hours.
//!
//! Beside the collector, never inside it: it only reads the index and blocks,
//! and writes one new file per hour (temporary name, synced, renamed, then
//! checked against the hour's current rows). Live use: `--loop SECS` orders
//! each newly sealed hour, newest first; without it, a backfill of the
//! hours missing an order.
use super::*;
use token_history::order::{hour, sqd};

/// The lock `order-hours` holds for its whole run.
pub const ORDER_LOCK: &str = "live/order-hours.lock";

pub fn order_hours(dir: &Path, a: &Args) -> Result<()> {
    fs::create_dir_all(dir.join("live"))?;
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(ORDER_LOCK))?;
    ensure!(lock.try_lock().is_ok(), "another order-hours is running");
    let max: usize = a.num("--max-hours", usize::MAX)?;
    let every: u64 = a.num("--loop", 0)?;
    let force = a.0.iter().any(|x| x == "--force");
    let oldest_first = a.0.iter().any(|x| x == "--oldest-first");
    let only: Option<Vec<i64>> = a
        .opt("--hours")
        .map(|s| s.split(',').map(hour_id).collect::<Result<_>>())
        .transpose()?;
    let mut source: Box<dyn hour::BlockSource> = match a.opt("--saved") {
        Some(files) => Box::new(hour::SavedBlocks(
            files.split(',').map(Into::into).collect(),
        )),
        None => Box::new(sqd::Portal::new(
            a.opt("--portal").unwrap_or(sqd::DEFAULT_URL),
        )?),
    };
    let mut done = 0usize;
    loop {
        let store = Store::open(dir)?;
        let mut hours: Vec<i64> = store.hours.keys().copied().collect();
        hours.retain(|h| only.as_ref().is_none_or(|o| o.contains(h)));
        hours.sort_unstable();
        if !oldest_first {
            hours.reverse();
        }
        let mut pending = Vec::new();
        for h in hours {
            if let Some(row) = token_history::thp2::hour_row(&store.db, h)? {
                if force || !hour::has_current_order(dir, &row) {
                    pending.push(h);
                }
            }
        }
        drop(store);
        let mut failed = 0;
        for h in pending {
            if done >= max {
                break;
            }
            match hour::order_hour(dir, h, source.as_mut()) {
                Ok(Some(r)) => {
                    done += 1;
                    println!("{}", serde_json::to_string(&r)?);
                }
                Ok(None) => eprintln!(
                    "order-hours: {} changed or removed, skipped",
                    hour_name(h * HOUR_MS)
                ),
                Err(e) => {
                    failed += 1;
                    eprintln!("order-hours: {}: {e:#}", hour_name(h * HOUR_MS));
                }
            }
        }
        if every == 0 || done >= max {
            println!("{}", json!({"ordered_hours": done, "failed": failed}));
            ensure!(failed == 0, "{failed} hours failed");
            return Ok(());
        }
        std::thread::sleep(std::time::Duration::from_secs(every));
    }
}
