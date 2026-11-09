//! The shared open-hours index: one `funrun-live-index` child process indexes
//! the live journals of the THP2 store once and publishes them into a
//! directory every sandbox maps read-only (`history_columns::Live::Snapshot`),
//! instead of each account process indexing the whole open hour itself
//! (~200 MB and ~16 s of CPU per process for a full hour, measured by
//! `crates/history-columns/examples/live_cost.rs`).
//!
//! Hook (in `main.rs`, inside the runtime, before building the pool):
//!
//! ```ignore
//! let live_index = funrun::live_index::start_from_env(&thp2_dir);
//! if let Some(index) = &live_index {
//!     sandbox_env.push(index.sandbox_env());
//! }
//! // keep `live_index` alive as long as the pool
//! ```
//!
//! Environment: `FUNRUN_LIVE_INDEX_DIR` (unset: disabled, sandboxes index for
//! themselves), `FUNRUN_LIVE_INDEX_BIN` (default
//! `/usr/local/bin/funrun-live-index`), `FUNRUN_LIVE_INDEX_TICK_MS` (100).
//! The directory should be a tmpfs: about 80 MB per full open hour, up to
//! twice that while an hour is compacted, one or two open hours.
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use crate::model::now_ms;
use crate::monitor::Monitor;

/// Read by `funrun-sandbox` (not part of `funrun_proto::ipc::env`).
pub const ENV_DIR: &str = funrun_proto::ipc::env::LIVE_INDEX_DIR;

#[derive(Clone, Debug)]
pub struct LiveIndexConfig {
    pub command: PathBuf,
    pub thp2_dir: PathBuf,
    pub out_dir: PathBuf,
    pub tick_ms: u64,
}

/// The supervised publisher; dropping it stops it.
pub struct LiveIndex {
    out_dir: PathBuf,
    task: tokio::task::JoinHandle<()>,
}

impl LiveIndex {
    /// The variable to pass to every sandbox.
    pub fn sandbox_env(&self) -> (String, String) {
        (ENV_DIR.to_string(), self.out_dir.display().to_string())
    }
}

impl Drop for LiveIndex {
    fn drop(&mut self) {
        // The child is `kill_on_drop`: aborting the task kills it.
        self.task.abort();
    }
}

/// `None` when `FUNRUN_LIVE_INDEX_DIR` is unset or empty.
pub fn start_from_env(thp2_dir: &Path, monitor: Arc<Monitor>) -> Option<LiveIndex> {
    let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    let out_dir = PathBuf::from(var(ENV_DIR)?);
    Some(start(
        LiveIndexConfig {
            command: var("FUNRUN_LIVE_INDEX_BIN")
                .unwrap_or_else(|| "/usr/local/bin/funrun-live-index".into())
                .into(),
            thp2_dir: thp2_dir.to_owned(),
            out_dir,
            tick_ms: var("FUNRUN_LIVE_INDEX_TICK_MS")
                .and_then(|v| v.parse().ok())
                .unwrap_or(100),
        },
        monitor,
    ))
}

/// Runs the publisher and restarts it when it exits (1 s, doubling to 30 s).
/// Until it has caught up, sandboxes see no open hour (`history_preparing`
/// on the live edge), as after a token-api restart.
/// Its state and restarts are reported to `monitor` (each restart is an
/// incident).
pub fn start(config: LiveIndexConfig, monitor: Arc<Monitor>) -> LiveIndex {
    let out_dir = config.out_dir.clone();
    monitor.live_index(|s| s.enabled = true);
    let task = tokio::spawn(async move {
        let mut backoff = Duration::from_secs(1);
        loop {
            let started = std::time::Instant::now();
            let spawned = tokio::process::Command::new(&config.command)
                .arg(&config.thp2_dir)
                .arg(&config.out_dir)
                .arg(config.tick_ms.to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .kill_on_drop(true)
                .spawn();
            let outcome = match spawned {
                Ok(mut child) => {
                    monitor.live_index(|s| {
                        s.running = true;
                        s.started_at = Some(now_ms());
                    });
                    match child.wait().await {
                        Ok(status) => format!("exited: {status}"),
                        Err(e) => format!("wait failed: {e}"),
                    }
                }
                Err(e) => format!("spawn failed: {e}"),
            };
            monitor.live_index(|s| {
                s.running = false;
                s.restarts += 1;
                s.last_exit_at = Some(now_ms());
                s.last_exit = outcome.clone();
            });
            monitor.incident(
                "live_index_restart",
                None,
                &[
                    ("message", &outcome),
                    ("retry_ms", &backoff.as_millis().to_string()),
                ],
            );
            if started.elapsed() > Duration::from_secs(60) {
                backoff = Duration::from_secs(1);
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    });
    LiveIndex { out_dir, task }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A publisher that exits at once is restarted, and dropping the handle
    /// stops the loop.
    #[tokio::test]
    async fn restarts_the_publisher_and_stops_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("publisher.sh");
        let count = dir.path().join("count");
        std::fs::write(
            &script,
            format!("#!/bin/sh\necho x >> {}\n", count.display()),
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let monitor = Arc::new(Monitor::default());
        let index = start(
            LiveIndexConfig {
                command: script,
                thp2_dir: dir.path().into(),
                out_dir: dir.path().join("out"),
                tick_ms: 100,
            },
            monitor.clone(),
        );
        assert_eq!(
            index.sandbox_env(),
            (
                ENV_DIR.to_string(),
                dir.path().join("out").display().to_string()
            )
        );
        let runs = || {
            std::fs::read_to_string(&count)
                .map(|s| s.lines().count())
                .unwrap_or(0)
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while runs() < 2 {
            assert!(std::time::Instant::now() < deadline, "not restarted");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let report = monitor.report();
        assert_eq!(report["liveIndex"]["enabled"], true);
        assert!(report["liveIndex"]["restarts"].as_u64().unwrap() >= 1);
        assert_eq!(monitor.incidents()[0].kind, "live_index_restart");
        drop(index);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let n = runs();
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(runs(), n);
    }
}
