//! Held reads of executions: `GET /v1/executions/{id}?waitMs=N` and
//! `POST /v1/executions/wait {ids, waitMs}` answer as soon as an execution
//! the client waits for is **settled** (final, or `continued`: a state the
//! client must act on), or when the wait (at most [`MAX_WAIT_MS`]) elapses.
//!
//! - Only honoured with the gateway's [`OPT_IN_HEADER`]: an older gateway
//!   forwards every query parameter over its shared connection pool, so
//!   without the header nothing is held and the answer is today's.
//! - [`WAITED_HEADER`] tells the client the wait was honoured; it is absent
//!   when the request was answered at once instead (cap reached, stopping).
//! - Waking: [`crate::store::Store::put_job`] notes the jobs that become
//!   settled; after the transaction commits, [`Watchers::wake`] notifies the
//!   waiters registered under that `(account, id)` and no other. A woken
//!   waiter re-reads its own records with keyed queries; waiters of other
//!   jobs do nothing. No lock of the store is held while waiting.
//! - Bounded: at most [`WaitLimits::max_held`] held requests, and
//!   [`WaitLimits::max_held_per_account`] per account; beyond, the request
//!   answers at once (today's behaviour), never an error. A waiter holds at
//!   most [`MAX_IDS`] keys. Dropping the request (client gone) unregisters
//!   it; [`Watchers::close`] (shutdown) releases every waiter at once.
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;

/// The longest hold. Under every HTTP timeout on the path: funrun's own
/// 15 s request limit (`HttpLimits::request_timeout` bounds receiving the
/// body only), the gateway's receive timeout for held requests (15 s), the
/// HTTPS proxy in front of the gateway (none shorter than 60 s).
pub const MAX_WAIT_MS: u64 = 10_000;
/// Ids accepted by one `POST /v1/executions/wait`.
pub const MAX_IDS: usize = 100;
/// Sent by the gateway when it lets this request be held (its own pool and
/// caps). Without it, `waitMs` is ignored.
pub const OPT_IN_HEADER: &str = "x-functions-wait";
/// In the answer when the wait was honoured.
pub const WAITED_HEADER: &str = "x-functions-waited";
/// The largest [`WaitLimits::max_held`] accepted (`FUNRUN_WAIT_MAX_HELD`):
/// each held read keeps a connection (one file descriptor) on top of the
/// 64 of the other calls, far under the 65,536 descriptors of the compose
/// file, and under the largest semaphore tokio accepts.
pub const MAX_HELD_LIMIT: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WaitLimits {
    /// Requests held at once, every account together.
    pub max_held: usize,
    /// Requests held at once by one account.
    pub max_held_per_account: usize,
}

impl Default for WaitLimits {
    fn default() -> Self {
        // Each held read keeps a connection: the service accepts this many
        // more (`HttpLimits::with_held_reads`), so live event polls,
        // invokes and storage keep their 64.
        WaitLimits {
            max_held: 16,
            max_held_per_account: 4,
        }
    }
}

type Key = (String, String);

#[derive(Default)]
struct Inner {
    closed: bool,
    held: usize,
    /// Most requests held at once since start (admin snapshot).
    peak: usize,
    per_account: HashMap<String, usize>,
    /// Waiters by job: `(token, notify)`.
    by_job: HashMap<Key, Vec<(u64, Arc<Notify>)>>,
    /// Every waiter, for [`Watchers::close`].
    all: HashMap<u64, Arc<Notify>>,
    next: u64,
}

/// The waiters of one store ([`crate::store::Db::watchers`]).
#[derive(Default)]
pub struct Watchers {
    inner: Mutex<Inner>,
    /// Notifications delivered to a waiter (tests, admin).
    notified: AtomicU64,
    /// Re-reads of the store by woken waiters (tests).
    rereads: AtomicU64,
    /// Holds granted, and refused because a cap was reached (answered at
    /// once instead), since start (admin snapshot).
    granted: AtomicU64,
    refused: AtomicU64,
    /// See [`Watchers::pause_after_first_read`].
    #[cfg(feature = "test-hooks")]
    pause: Mutex<Option<Arc<Pause>>>,
}

/// Tests: holds a held read right after its first read of the store
/// ([`Watchers::pause_after_first_read`]). Only with the `test-hooks`
/// feature, which only this crate's tests enable.
#[cfg(feature = "test-hooks")]
#[derive(Default)]
pub struct Pause {
    /// Notified when a held read reaches the pause.
    pub reached: Notify,
    /// Notify to let it go on.
    pub release: Notify,
}

/// A registered waiter; dropping it unregisters it.
pub struct Hold {
    watchers: Arc<Watchers>,
    token: u64,
    account: String,
    keys: Vec<Key>,
    notify: Arc<Notify>,
}

impl Watchers {
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Registers a waiter on `ids` of `account`, before the caller reads
    /// them (so that no change between the read and the wait is missed).
    /// `None` when a cap is reached or the service is stopping: the caller
    /// then answers at once.
    pub fn hold(self: &Arc<Self>, account: &str, ids: &[&str], limits: WaitLimits) -> Option<Hold> {
        let mut inner = self.lock();
        let mine = inner.per_account.get(account).copied().unwrap_or(0);
        if inner.closed {
            return None;
        }
        if inner.held >= limits.max_held || mine >= limits.max_held_per_account {
            self.refused.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        self.granted.fetch_add(1, Ordering::Relaxed);
        inner.held += 1;
        inner.peak = inner.peak.max(inner.held);
        *inner.per_account.entry(account.to_string()).or_insert(0) += 1;
        inner.next += 1;
        let token = inner.next;
        let notify = Arc::new(Notify::new());
        let mut keys: Vec<Key> = Vec::with_capacity(ids.len().min(MAX_IDS));
        for id in ids.iter().take(MAX_IDS) {
            let key = (account.to_string(), (*id).to_string());
            if keys.contains(&key) {
                continue;
            }
            inner
                .by_job
                .entry(key.clone())
                .or_default()
                .push((token, notify.clone()));
            keys.push(key);
        }
        inner.all.insert(token, notify.clone());
        Some(Hold {
            watchers: self.clone(),
            token,
            account: account.to_string(),
            keys,
            notify,
        })
    }

    /// Wakes the waiters of these jobs (called once their change committed).
    pub fn wake(&self, jobs: &[Key]) {
        if jobs.is_empty() {
            return;
        }
        let inner = self.lock();
        if inner.by_job.is_empty() {
            return;
        }
        for key in jobs {
            if let Some(waiters) = inner.by_job.get(key) {
                for (_, notify) in waiters {
                    // A permit is kept if the waiter is not polling yet.
                    notify.notify_one();
                    self.notified.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    /// Releases every waiter and refuses new ones (shutdown).
    pub fn close(&self) {
        let mut inner = self.lock();
        inner.closed = true;
        for notify in inner.all.values() {
            notify.notify_one();
        }
    }

    pub fn is_closed(&self) -> bool {
        self.lock().closed
    }

    /// Requests held now.
    pub fn held(&self) -> usize {
        self.lock().held
    }

    /// What the admin snapshot shows: held now, the peak, the accounts
    /// holding, and holds granted or refused (cap reached) since start.
    pub fn admin(&self) -> serde_json::Value {
        let inner = self.lock();
        serde_json::json!({
            "held": inner.held,
            "peak": inner.peak,
            "accounts": inner.per_account.values().filter(|n| **n > 0).count(),
            "granted": self.granted.load(Ordering::Relaxed),
            "refused": self.refused.load(Ordering::Relaxed),
        })
    }

    pub fn notified(&self) -> u64 {
        self.notified.load(Ordering::Relaxed)
    }

    pub fn rereads(&self) -> u64 {
        self.rereads.load(Ordering::Relaxed)
    }

    pub(crate) fn count_reread(&self) {
        self.rereads.fetch_add(1, Ordering::Relaxed);
    }

    /// Tests: from now on, each held read stops right after its first read
    /// of the store until `pause.release` (`None`: no pause). A change
    /// committed during the pause must still wake it: it does because the
    /// waiter registers before that read; registered after it, the change
    /// would be missed and the read held to the end of its wait.
    #[cfg(feature = "test-hooks")]
    pub fn pause_after_first_read(&self, pause: Option<Arc<Pause>>) {
        *self.pause.lock().unwrap_or_else(|e| e.into_inner()) = pause;
    }

    /// The pause of [`Watchers::pause_after_first_read`], if set.
    #[cfg(feature = "test-hooks")]
    pub(crate) async fn after_first_read(&self) {
        let pause = self.pause.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(pause) = pause {
            pause.reached.notify_one();
            pause.release.notified().await;
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let mut inner = self.watchers.lock();
        inner.held -= 1;
        if let Some(n) = inner.per_account.get_mut(&self.account) {
            *n -= 1;
            if *n == 0 {
                inner.per_account.remove(&self.account);
            }
        }
        for key in &self.keys {
            if let Some(waiters) = inner.by_job.get_mut(key) {
                waiters.retain(|(token, _)| *token != self.token);
                if waiters.is_empty() {
                    inner.by_job.remove(key);
                }
            }
        }
        inner.all.remove(&self.token);
    }
}

/// How a wait ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Woken {
    /// Notified: something the waiter listens to settled (or a rolled back
    /// write, which the re-read shows unchanged).
    Changed,
    /// The wait elapsed.
    Elapsed,
    /// The service is stopping.
    Released,
}

impl Hold {
    /// Waits for a notification, at most until `deadline`.
    pub async fn wait(&self, deadline: tokio::time::Instant) -> Woken {
        tokio::select! {
            _ = self.notify.notified() => {
                if self.watchers.is_closed() { Woken::Released } else { Woken::Changed }
            }
            _ = tokio::time::sleep_until(deadline) => Woken::Elapsed,
        }
    }

    pub fn watchers(&self) -> &Watchers {
        &self.watchers
    }
}

/// `waitMs` of a query string, capped at [`MAX_WAIT_MS`]; `None` when
/// absent or not a non-negative integer (then nothing is held).
pub fn query_wait(query: &str) -> Option<Duration> {
    let value = query
        .split('&')
        .find_map(|pair| pair.strip_prefix("waitMs="))?;
    let ms: u64 = value.parse().ok()?;
    Some(Duration::from_millis(ms.min(MAX_WAIT_MS)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits(max_held: usize, max_held_per_account: usize) -> WaitLimits {
        WaitLimits {
            max_held,
            max_held_per_account,
        }
    }

    #[test]
    fn caps_and_release() {
        let w = Arc::new(Watchers::default());
        let a1 = w.hold("a", &["x"], limits(3, 2)).unwrap();
        let a2 = w.hold("a", &["y"], limits(3, 2)).unwrap();
        assert!(w.hold("a", &["z"], limits(3, 2)).is_none(), "per account");
        let b1 = w.hold("b", &["x"], limits(3, 2)).unwrap();
        assert!(w.hold("c", &["x"], limits(3, 2)).is_none(), "global");
        drop(a1);
        assert_eq!(w.held(), 2);
        let a3 = w.hold("a", &["z"], limits(3, 2)).unwrap();
        let admin = w.admin();
        assert_eq!(
            (admin["held"].as_u64(), admin["peak"].as_u64()),
            (Some(3), Some(3))
        );
        assert_eq!(admin["accounts"], 2);
        assert_eq!(
            (admin["granted"].as_u64(), admin["refused"].as_u64()),
            (Some(4), Some(2))
        );
        drop((a2, a3, b1));
        assert_eq!(w.held(), 0);
        assert_eq!(w.admin()["accounts"], 0);
        assert!(w.lock().by_job.is_empty() && w.lock().all.is_empty());
        w.close();
        assert!(w.hold("a", &["x"], limits(3, 2)).is_none(), "closed");
    }

    #[tokio::test]
    async fn wakes_only_the_waiters_of_the_job() {
        let w = Arc::new(Watchers::default());
        let x = w.hold("a", &["x", "x"], limits(9, 9)).unwrap();
        let y = w.hold("a", &["y"], limits(9, 9)).unwrap();
        let other_account = w.hold("b", &["x"], limits(9, 9)).unwrap();
        w.wake(&[("a".into(), "x".into())]);
        assert_eq!(w.notified(), 1);
        let soon = tokio::time::Instant::now() + Duration::from_millis(50);
        assert_eq!(x.wait(soon).await, Woken::Changed);
        assert_eq!(y.wait(soon).await, Woken::Elapsed);
        assert_eq!(other_account.wait(soon).await, Woken::Elapsed);
        w.close();
        let later = tokio::time::Instant::now() + Duration::from_secs(5);
        assert_eq!(y.wait(later).await, Woken::Released);
    }

    #[test]
    fn query() {
        assert_eq!(query_wait("waitMs=250"), Some(Duration::from_millis(250)));
        assert_eq!(
            query_wait("a=1&waitMs=99999"),
            Some(Duration::from_secs(10))
        );
        assert_eq!(query_wait("waitMs=0"), Some(Duration::ZERO));
        assert_eq!(query_wait("waitMs=-1"), None);
        assert_eq!(query_wait("waitMs="), None);
        assert_eq!(query_wait(""), None);
    }
}
