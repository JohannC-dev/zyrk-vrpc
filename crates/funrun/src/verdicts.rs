//! Shared cache of the gateway's "may this account use functions" answer.
//!
//! The scheduler, every finishing attempt and every HTTP request ask it; the
//! gateway is called at most once per account at a time (concurrent askers
//! wait for the same lookup) and an answer is reused for a few seconds. A
//! failure (gateway down, timeout) is kept only briefly, so a recovered
//! gateway is seen at once. A revocation takes effect within the TTL.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::Mutex as AsyncMutex;

use crate::error::{Fault, Kind, fault};
use crate::upstream::Upstream;

/// Beyond this many accounts, entries no longer fresh are dropped.
const PRUNE_ABOVE: usize = 1024;

pub type Verdict = Result<bool, Fault>;

struct Cached {
    at: Instant,
    verdict: Verdict,
}

type Slot = Arc<AsyncMutex<Option<Cached>>>;

pub struct Verdicts {
    upstream: Arc<dyn Upstream>,
    /// How long an answer (allowed or not) is reused.
    ttl: Duration,
    /// How long a failed lookup is reused.
    error_ttl: Duration,
    slots: Mutex<HashMap<String, Slot>>,
}

fn timed_out() -> Fault {
    fault(Kind::Infrastructure, "authorization_unavailable")
}

impl Verdicts {
    pub fn new(upstream: Arc<dyn Upstream>, ttl: Duration, error_ttl: Duration) -> Arc<Verdicts> {
        Arc::new(Verdicts {
            upstream,
            ttl,
            error_ttl,
            slots: Mutex::new(HashMap::new()),
        })
    }

    fn fresh(&self, cached: &Cached) -> bool {
        let ttl = if cached.verdict.is_ok() {
            self.ttl
        } else {
            self.error_ttl
        };
        cached.at.elapsed() < ttl
    }

    fn slot(&self, account: &str) -> Slot {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        if slots.len() > PRUNE_ABOVE && !slots.contains_key(account) {
            slots.retain(|_, slot| {
                Arc::strong_count(slot) > 1
                    || slot
                        .try_lock()
                        .map(|c| c.as_ref().is_some_and(|c| self.fresh(c)))
                        .unwrap_or(true)
            });
        }
        slots.entry(account.to_string()).or_default().clone()
    }

    /// The account's verdict, from the cache or the gateway (one lookup per
    /// account at a time).
    pub async fn get(&self, account: &str) -> Verdict {
        let slot = self.slot(account);
        let mut cached = slot.lock().await;
        if let Some(c) = cached.as_ref()
            && self.fresh(c)
        {
            return c.verdict.clone();
        }
        let verdict = self.upstream.allowed(account).await;
        *cached = Some(Cached {
            at: Instant::now(),
            verdict: verdict.clone(),
        });
        verdict
    }

    /// The cached answer, if any and not being looked up right now (the
    /// admin snapshot: never calls the gateway, never waits).
    pub fn peek(&self, account: &str) -> Option<Verdict> {
        let slot = self
            .slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(account)?
            .clone();
        let cached = slot.try_lock().ok()?;
        cached.as_ref().map(|c| c.verdict.clone())
    }

    /// Like [`Verdicts::get`], answered `authorization_unavailable` after
    /// `limit`. The lookup goes on in the background and fills the cache.
    pub async fn within(self: &Arc<Self>, account: &str, limit: Duration) -> Verdict {
        let this = self.clone();
        let account = account.to_string();
        let lookup = tokio::spawn(async move { this.get(&account).await });
        match tokio::time::timeout(limit, lookup).await {
            Ok(Ok(verdict)) => verdict,
            Ok(Err(_)) | Err(_) => Err(timed_out()),
        }
    }

    /// Verdicts of several accounts, looked up concurrently; an account not
    /// answered within `limit` is `None` (unknown for now).
    pub async fn resolve(
        self: &Arc<Self>,
        accounts: impl IntoIterator<Item = String>,
        limit: Duration,
    ) -> HashMap<String, Option<Verdict>> {
        let deadline = tokio::time::Instant::now() + limit;
        let lookups: Vec<_> = accounts
            .into_iter()
            .map(|account| {
                let this = self.clone();
                let key = account.clone();
                (key, tokio::spawn(async move { this.get(&account).await }))
            })
            .collect();
        let mut out = HashMap::with_capacity(lookups.len());
        for (account, lookup) in lookups {
            let verdict = match tokio::time::timeout_at(deadline, lookup).await {
                Ok(Ok(verdict)) => Some(verdict),
                Ok(Err(_)) => Some(Err(timed_out())),
                Err(_) => None,
            };
            out.insert(account, verdict);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::FakeUpstream;
    use std::sync::atomic::{AtomicU32, Ordering};

    fn counting(fake: &Arc<FakeUpstream>) -> Arc<AtomicU32> {
        let calls = Arc::new(AtomicU32::new(0));
        let c = calls.clone();
        fake.set_allowed_hook(Some(Arc::new(move || {
            c.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        })));
        calls
    }

    #[tokio::test]
    async fn answers_are_reused_within_the_ttl_and_failures_only_briefly() {
        let fake = FakeUpstream::new();
        let calls = counting(&fake);
        let verdicts = Verdicts::new(
            fake.clone(),
            Duration::from_secs(60),
            Duration::from_millis(30),
        );
        assert_eq!(verdicts.get("a").await, Ok(true));
        fake.state().disabled.insert("a".into());
        assert_eq!(verdicts.get("a").await, Ok(true), "cached");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        fake.state().allowed_error = Some(fault(Kind::Infrastructure, "upstream_unavailable"));
        assert!(verdicts.get("b").await.is_err());
        fake.state().allowed_error = None;
        assert!(verdicts.get("b").await.is_err(), "failure kept briefly");
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(verdicts.get("b").await, Ok(true), "failure not kept long");
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_slow_account_does_not_hold_back_the_others() {
        let fake = FakeUpstream::new();
        let release = Arc::new(tokio::sync::Notify::new());
        let r = release.clone();
        let slow = Arc::new(Mutex::new(true));
        let s = slow.clone();
        fake.set_allowed_hook(Some(Arc::new(move || {
            let r = r.clone();
            let block = std::mem::replace(&mut *s.lock().unwrap(), false);
            Box::pin(async move {
                if block {
                    r.notified().await;
                }
            })
        })));
        let verdicts = Verdicts::new(fake.clone(), Duration::from_secs(60), Duration::ZERO);
        // The first lookup (account "slow") hangs; the second one answers.
        let slow_lookup = verdicts.clone();
        let pending = tokio::spawn(async move { slow_lookup.get("slow").await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let started = Instant::now();
        let out = verdicts
            .resolve(
                ["slow".to_string(), "fast".to_string()],
                Duration::from_millis(100),
            )
            .await;
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(out["fast"], Some(Ok(true)));
        assert_eq!(out["slow"], None, "unknown, not refused");
        assert_eq!(
            verdicts.within("slow", Duration::from_millis(20)).await,
            Err(timed_out())
        );
        release.notify_one();
        assert_eq!(pending.await.unwrap(), Ok(true));
        assert_eq!(verdicts.get("slow").await, Ok(true));
    }
}
