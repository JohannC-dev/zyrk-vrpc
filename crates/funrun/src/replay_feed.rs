//! What a running replay sends to its user, live: the `ctx.emit` values of
//! its executions and the final record of each execution (docs/FUNCTIONS.md,
//! *Replay*). Like the account stream that the gateway reads for live work
//! (`/v1/events`, pushed to the WebSocket), it is read with a cursor
//! (`GET /v1/replays/{id}/emits?after_seq=N`); unlike it, nothing goes to
//! the database: items wait in memory until the user has read them, and
//! reading after `N` frees everything up to `N`.
//!
//! What waits is bounded per replay and per account ([`FeedLimits`]): when
//! the bound is reached the replay waits for its user (its deliveries stop,
//! its execution slot is freed), and after [`FeedLimits::wait_ms`] without
//! room it fails with `replay_feed_full`. A finished replay's items stay
//! readable for [`FeedLimits::keep_ms`] (they make room for a running
//! replay of the same account before that, oldest first).
use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::error::{Kind, Result, fault_msg};
use crate::model::{json_bytes, now_ms};

/// Bounds of what waits to be read (`FUNRUN_REPLAY_FEED_*`).
#[derive(Clone, Debug, PartialEq)]
pub struct FeedLimits {
    /// Bytes (JSON) waiting in one replay's feed.
    pub replay_bytes: u64,
    /// Bytes waiting in all the feeds of one account.
    pub account_bytes: u64,
    /// Longest wait of a replay for room before it fails.
    pub wait_ms: u64,
    /// A finished replay's feed stays readable this long.
    pub keep_ms: i64,
}

impl Default for FeedLimits {
    fn default() -> Self {
        Self {
            replay_bytes: 16 << 20,
            account_bytes: 32 << 20,
            wait_ms: 120_000,
            keep_ms: 15 * 60_000,
        }
    }
}

struct Item {
    seq: i64,
    value: Value,
    bytes: u64,
}

struct Feed {
    account: String,
    items: VecDeque<Item>,
    next_seq: i64,
    bytes: u64,
    /// When the replay ended (its feed is then only read, then dropped).
    ended_at: Option<i64>,
}

/// Every replay feed of the process (`Engine::feeds`).
#[derive(Default)]
pub struct Feeds {
    pub limits: FeedLimits,
    feeds: Mutex<HashMap<String, Feed>>,
    /// Woken when items are read (room) or a feed is dropped.
    room: Notify,
}

impl Feeds {
    pub fn new(limits: FeedLimits) -> Feeds {
        Feeds {
            limits,
            ..Feeds::default()
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Feed>> {
        self.feeds.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Opens the (empty) feed of a replay that starts.
    pub fn open(&self, account: &str, replay: &str) {
        self.lock().insert(
            replay.to_string(),
            Feed {
                account: account.to_string(),
                items: VecDeque::new(),
                next_seq: 1,
                bytes: 0,
                ended_at: None,
            },
        );
    }

    /// Appends items (each gets the next `seq`). Never refused: the driver
    /// waits for room before each delivery ([`Feeds::wait_room`]), so a
    /// feed exceeds its bound by at most what one checkpoint carries.
    pub fn push(&self, replay: &str, items: impl IntoIterator<Item = Value>) {
        let mut feeds = self.lock();
        let Some(feed) = feeds.get_mut(replay) else {
            return;
        };
        for mut value in items {
            let seq = feed.next_seq;
            feed.next_seq += 1;
            value["seq"] = seq.into();
            let bytes = json_bytes(&value);
            feed.bytes += bytes;
            feed.items.push_back(Item { seq, value, bytes });
        }
    }

    /// Whether the replay may produce more: its feed and its account's
    /// feeds are under their bounds. Finished feeds of the account make
    /// room first (oldest first).
    pub fn has_room(&self, account: &str, replay: &str) -> bool {
        let mut feeds = self.lock();
        let own = feeds.get(replay).map_or(0, |f| f.bytes);
        if own >= self.limits.replay_bytes {
            return false;
        }
        loop {
            let total: u64 = feeds
                .values()
                .filter(|f| f.account == account)
                .map(|f| f.bytes)
                .sum();
            if total < self.limits.account_bytes {
                return true;
            }
            let oldest = feeds
                .iter()
                .filter(|(_, f)| f.account == account && f.ended_at.is_some())
                .min_by_key(|(_, f)| f.ended_at)
                .map(|(id, _)| id.clone());
            match oldest {
                Some(id) => {
                    feeds.remove(&id);
                }
                None => return false,
            }
        }
    }

    /// Waits until the replay may produce more ([`Feeds::has_room`]);
    /// `check` runs between waits (cancellation, duration). After
    /// `wait_ms` without room: `replay_feed_full`.
    pub async fn wait_room(
        &self,
        account: &str,
        replay: &str,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let started = tokio::time::Instant::now();
        loop {
            let notified = self.room.notified();
            if self.has_room(account, replay) {
                return Ok(());
            }
            check()?;
            if started.elapsed() >= Duration::from_millis(self.limits.wait_ms) {
                return Err(fault_msg(
                    Kind::Limit,
                    "replay_feed_full",
                    &format!(
                        "The emits and results of this replay were not read for {} s: \
                         read GET /v1/functions/replays/{replay}/emits?after_seq=N while it runs",
                        self.limits.wait_ms / 1000
                    ),
                )
                .into());
            }
            let _ = tokio::time::timeout(Duration::from_millis(500), notified).await;
        }
    }

    /// Items after `after`, at most `limit`; everything up to `after` is
    /// freed (the user has it). `None`: no feed for this replay (unknown,
    /// another account's, or dropped).
    pub fn read(
        &self,
        account: &str,
        replay: &str,
        after: i64,
        limit: usize,
    ) -> Option<Vec<Value>> {
        let mut feeds = self.lock();
        let feed = feeds.get_mut(replay).filter(|f| f.account == account)?;
        let mut freed = false;
        while feed.items.front().is_some_and(|i| i.seq <= after) {
            let item = feed.items.pop_front().expect("front exists");
            feed.bytes -= item.bytes;
            freed = true;
        }
        let out = feed
            .items
            .iter()
            .take(limit)
            .map(|i| i.value.clone())
            .collect();
        drop(feeds);
        if freed {
            self.room.notify_waiters();
        }
        Some(out)
    }

    /// The replay ended: its feed is kept for reading, `keep_ms`.
    pub fn end(&self, replay: &str) {
        if let Some(feed) = self.lock().get_mut(replay) {
            feed.ended_at = Some(now_ms());
        }
        self.room.notify_waiters();
    }

    /// Drops the feeds of replays ended more than `keep_ms` ago.
    pub fn purge(&self, now: i64) {
        let keep = self.limits.keep_ms;
        let mut feeds = self.lock();
        let before = feeds.len();
        feeds.retain(|_, f| f.ended_at.is_none_or(|e| now - e < keep));
        if feeds.len() != before {
            drop(feeds);
            self.room.notify_waiters();
        }
    }

    /// Bytes waiting, for the admin snapshot.
    pub fn usage(&self) -> Value {
        let feeds = self.lock();
        let running = feeds.values().filter(|f| f.ended_at.is_none()).count();
        let bytes: u64 = feeds.values().map(|f| f.bytes).sum();
        let items: usize = feeds.values().map(|f| f.items.len()).sum();
        json!({"feeds": feeds.len(), "running": running, "bytes": bytes, "items": items,
            "replayBytesLimit": self.limits.replay_bytes,
            "accountBytesLimit": self.limits.account_bytes})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn feeds(replay_bytes: u64, account_bytes: u64) -> Feeds {
        Feeds::new(FeedLimits {
            replay_bytes,
            account_bytes,
            wait_ms: 200,
            keep_ms: 1_000,
        })
    }

    #[test]
    fn reading_frees_what_was_read() {
        let f = feeds(1 << 20, 1 << 20);
        f.open("a", "r");
        f.push("r", (0..5).map(|i| json!({"kind": "emitted", "data": i})));
        let all = f.read("a", "r", 0, 100).unwrap();
        assert_eq!(
            all.iter()
                .map(|v| v["seq"].as_i64().unwrap())
                .collect::<Vec<_>>(),
            [1, 2, 3, 4, 5]
        );
        // Another account sees nothing.
        assert!(f.read("b", "r", 0, 100).is_none());
        let rest = f.read("a", "r", 3, 100).unwrap();
        assert_eq!(rest.len(), 2);
        assert_eq!(f.lock()["r"].items.len(), 2);
        f.read("a", "r", 5, 100).unwrap();
        assert_eq!(f.lock()["r"].bytes, 0);
    }

    #[tokio::test]
    async fn a_full_feed_waits_for_its_reader_then_fails() {
        let f = std::sync::Arc::new(feeds(100, 1 << 20));
        f.open("a", "r");
        f.push("r", [json!({"data": "x".repeat(200)})]);
        assert!(!f.has_room("a", "r"));
        // Never read: fails after wait_ms with a clear code.
        let error = f.wait_room("a", "r", || Ok(())).await.unwrap_err();
        assert_eq!(error.failure().code, "replay_feed_full");
        // Read meanwhile: the wait ends.
        let reader = f.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            reader.read("a", "r", 1, 10);
        });
        f.wait_room("a", "r", || Ok(())).await.unwrap();
    }

    #[test]
    fn the_account_bound_drops_finished_feeds_first_then_holds() {
        let f = feeds(1 << 20, 300);
        f.open("a", "old");
        f.push("old", [json!({"data": "x".repeat(200)})]);
        f.end("old");
        f.open("a", "new");
        f.push("new", [json!({"data": "y".repeat(100)})]);
        // Over the account bound: the finished feed goes, the running one stays.
        assert!(f.has_room("a", "new"));
        assert!(f.read("a", "old", 0, 10).is_none());
        f.push("new", [json!({"data": "z".repeat(250)})]);
        assert!(!f.has_room("a", "new"));
        // Other accounts are apart.
        f.open("b", "other");
        assert!(f.has_room("b", "other"));
    }

    #[test]
    fn finished_feeds_are_purged_after_keep_ms() {
        let f = feeds(1 << 20, 1 << 20);
        f.open("a", "r");
        f.end("r");
        f.purge(now_ms());
        assert!(f.read("a", "r", 0, 1).is_some());
        f.purge(now_ms() + 2_000);
        assert!(f.read("a", "r", 0, 1).is_none());
    }
}
