//! Read-only THP2 API and volatile live publication. The collector runs separately.
use anyhow::{Context, Result, bail, ensure};
use serde_json::json;
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};
use token_history::{
    serve::{
        http::{HttpConfig, serve},
        journal::Stream,
        open::OpenHours,
        query,
    },
    thp2::Store,
};

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let option = |k: &str| {
        args.iter()
            .position(|v| v == k)
            .and_then(|i| args.get(i + 1))
            .map(String::as_str)
    };
    let thp2 = PathBuf::from(option("--thp2").context("--thp2 DIR required")?);
    let number = |k, default| -> Result<i64> {
        option(k)
            .map(|v| v.parse().map_err(Into::into))
            .unwrap_or(Ok(default))
    };
    match args.get(1).map(String::as_str) {
        Some("status") => {
            let s = Store::snapshot(&thp2)?;
            let (first, last) = query::bounds(&s);
            println!(
                "{}",
                json!({"storage":"THP2","hours":s.hours.len(),"retentionHorizonMs":first,"sealedUntilMs":last,"additionalStorageBytes":0})
            );
            Ok(())
        }
        Some("run") => {
            ensure!(
                option("--data").is_none() && option("--retention-days").is_none(),
                "--data and --retention-days were removed; retention belongs to history2"
            );
            let token = std::env::var("INTERNAL_TOKEN").context("INTERNAL_TOKEN must be set")?;
            ensure!(
                token.len() >= 32,
                "INTERNAL_TOKEN must have at least 32 characters"
            );
            let max_lag = number("--signal-max-lag-ms", 30_000)?;
            let threads = number("--threads", 8)?;
            ensure!(
                (1..=64).contains(&threads) && max_lag >= 0,
                "invalid threads or signal lag"
            );
            // Register before the publisher's initial scan so a SIGTERM during
            // startup triggers a clean shutdown instead of the default kill.
            let term = Arc::new(AtomicBool::new(false));
            let stop = Arc::new(AtomicBool::new(false));
            let draining = Arc::new(AtomicBool::new(false));
            signal_hook::flag::register(signal_hook::consts::SIGTERM, term.clone())?;
            signal_hook::flag::register(signal_hook::consts::SIGINT, term.clone())?;
            let mut publisher = Stream::default();
            publisher.initialize(&thp2)?;
            let stream = Arc::new(Mutex::new(publisher));
            // Indexes unsealed journals on its own thread: a startup catch-up of
            // a full hour must not delay the live publication tick.
            let open = Arc::new(OpenHours::new());
            let indexer = {
                let (open, stop, dir) = (open.clone(), stop.clone(), thp2.clone());
                thread::spawn(move || {
                    let mut last = None;
                    while !stop.load(Ordering::Relaxed) {
                        let error = open
                            .tick(&dir, query::now_ms())
                            .err()
                            .map(|e| format!("{e:#}"));
                        if error != last {
                            eprintln!("{}", json!({"open_hours_error":error}));
                            last = error;
                        }
                        thread::sleep(Duration::from_millis(100));
                    }
                })
            };
            let cfg = HttpConfig {
                thp2_path: thp2.clone(),
                stream: stream.clone(),
                open,
                token,
                threads: threads as usize,
                heartbeat_max_ms: 30_000,
            };
            let listen = option("--listen").unwrap_or("127.0.0.1:8787").to_owned();
            let (s, d) = (stop.clone(), draining.clone());
            let http = thread::spawn(move || serve(&listen, cfg, s, d));
            let mut last_error = None;
            while !term.load(Ordering::Relaxed) {
                if http.is_finished() {
                    return http
                        .join()
                        .map_err(|_| anyhow::anyhow!("HTTP thread panicked"))?;
                }
                let error = stream
                    .lock()
                    .unwrap()
                    .tick(&thp2, max_lag)
                    .err()
                    .map(|e| format!("{e:#}"));
                if error != last_error {
                    eprintln!("{}", json!({"publisher_error":error}));
                    last_error = error;
                }
                thread::sleep(Duration::from_millis(100));
            }
            draining.store(true, Ordering::Relaxed);
            thread::sleep(Duration::from_millis(
                number("--drain-ms", 2000)?.clamp(0, 10_000) as u64,
            ));
            stop.store(true, Ordering::Relaxed);
            http.join()
                .map_err(|_| anyhow::anyhow!("HTTP thread panicked"))??;
            let _ = indexer.join();
            Ok(())
        }
        _ => bail!(
            "usage: token-api run --thp2 DIR [--listen 127.0.0.1:8787] [--threads 8] | status --thp2 DIR; ingest/verify/migrate/purge/backup were removed"
        ),
    }
}
