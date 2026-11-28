//! `funrun-live-index THP2_DIR OUT_DIR [TICK_MS]`: indexes the open live hours
//! of a THP2 store once (`OpenHours::tick` every `TICK_MS`, default 100) and
//! publishes them into `OUT_DIR` for every sandbox (`Live::Snapshot`, see
//! `history_columns::snapshot`). Reads the store only; `OUT_DIR` should be a
//! tmpfs (a full hour is rewritten about once a minute). Runs until killed,
//! or until its parent (the orchestrator) is gone.
use history_columns::snapshot::Publisher;
use std::{path::PathBuf, time::Duration};
use token_history::serve::query::now_ms;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() < 2 || args.len() > 3 {
        eprintln!("usage: funrun-live-index THP2_DIR OUT_DIR [TICK_MS]");
        std::process::exit(2);
    }
    let every = Duration::from_millis(
        args.get(2)
            .map_or(Ok(100), |v| v.parse::<u64>())
            .unwrap_or_else(|e| {
                eprintln!("funrun-live-index: TICK_MS: {e}");
                std::process::exit(2)
            })
            .max(10),
    );
    let (thp2, out) = (PathBuf::from(&args[0]), PathBuf::from(&args[1]));
    // In funrun's container: the store read-only, the index's -shm not ours.
    history_columns::allow_readonly_index_shm();
    let mut p = match Publisher::new(&thp2, &out) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("funrun-live-index: {e:#}");
            std::process::exit(1);
        }
    };
    let parent = std::os::unix::process::parent_id();
    let mut last_error = None;
    while std::os::unix::process::parent_id() == parent {
        // Errors stay in the published state; log each new one once.
        let error = p.tick(now_ms()).err().map(|e| format!("{e:#}"));
        if error.is_some() && error != last_error {
            eprintln!(
                "funrun-live-index: {}",
                error.as_deref().unwrap_or_default()
            );
        }
        last_error = error;
        std::thread::sleep(every);
    }
}
