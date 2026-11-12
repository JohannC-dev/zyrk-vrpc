//! `poolEvent` triggers. Pool events are rare (a few thousand an hour, most
//! of them creations) against hundreds of trades a second, so they are not
//! drained per subscription: one round reads the pool event publication once
//! (`Upstream::pool_events`, filtered by token-api), from the lowest cursor
//! of the subscriptions ready for a delivery, indexes it by mint, and each
//! subscription takes the events of its mint. A round reads at most
//! `MAX_PAGES * PAGE` events and touches, per subscription, only the events
//! of its token (every event for a subscription without `mint`).
//!
//! Cursors are `publishSeq` values of the market publication (trades and
//! pool events share it), so a subscription can switch between `trade` and
//! `poolEvent` and keep its cursor.
use std::collections::HashMap;

use serde_json::{Value, json};

use crate::error::Fault;
use crate::model::{Options, Recovery, StoredSubscription, Trigger};
use crate::prices::{Polled, Progress};
use crate::upstream::{EventPage, MarketEvent, Upstream};

/// Pool events per upstream page (about 1.5 kB each: under the 2 MB page cap).
const PAGE: u32 = 500;
const MAX_PAGES: usize = 4;

/// The pool events of one round.
pub struct PoolFeed {
    head: i64,
    oldest: i64,
    /// Every pool event numbered in `(from, scanned]` is in `events`.
    scanned: i64,
    events: Vec<MarketEvent>,
    by_mint: HashMap<String, Vec<usize>>,
}

/// Reports a gap after the cursor and moves the cursor to `to`.
fn gap(events: &mut Vec<Value>, cursor: &mut i64, reason: &str, to: i64, field: &str) {
    let mut gap = json!({"kind": "gap", "reason": reason, "after": *cursor});
    gap[field] = json!(to);
    events.push(gap);
    *cursor = to;
}

/// Where a filtered page lets the next one resume. A token-api without
/// `scannedSeq` (no filter either) gives every publication: same rule.
pub(crate) fn scanned(page: &EventPage, after: i64, limit: u32) -> i64 {
    page.scanned_seq.unwrap_or_else(|| {
        if page.items.len() < limit as usize {
            page.head_seq
        } else {
            page.items.last().map_or(after, |e| e.publish_seq)
        }
    })
}

impl PoolFeed {
    /// Reads the pool events after `from` (the lowest cursor of the
    /// subscriptions to poll), up to the head or `MAX_PAGES` pages.
    pub async fn read(upstream: &dyn Upstream, from: i64) -> Result<PoolFeed, Fault> {
        let mut page = upstream.pool_events(from.max(0), PAGE).await?;
        let (head, oldest) = (page.head_seq, page.oldest_seq);
        let mut feed = PoolFeed {
            head,
            oldest,
            scanned: from,
            events: Vec::new(),
            by_mint: HashMap::new(),
        };
        // A source reset (head behind the cursor) is reported per subscription.
        if head < from {
            feed.scanned = head;
            return Ok(feed);
        }
        let mut after = from.max(0);
        for n in 1.. {
            let next = scanned(&page, after, PAGE).min(head);
            for event in page.items.drain(..) {
                // A token-api without the filter sends trades too.
                if event.pool_kind().is_none()
                    || event.publish_seq <= after
                    || event.publish_seq > next
                {
                    continue;
                }
                feed.by_mint
                    .entry(event.mint().to_string())
                    .or_default()
                    .push(feed.events.len());
                feed.events.push(event);
            }
            if next <= after {
                break;
            }
            after = next;
            feed.scanned = next;
            if next >= head || n == MAX_PAGES {
                break;
            }
            page = upstream.pool_events(after, PAGE).await?;
        }
        Ok(feed)
    }

    /// The delivery of one `poolEvent` subscription: the gaps of its cursor
    /// (as `MarketFeed::poll` reports them), then up to `delivery_batch` of its
    /// events. `maxReplayEvents` counts the subscription's own events.
    pub fn poll(&self, sub: &StoredSubscription, options: &Options, now: i64) -> Option<Polled> {
        let Trigger::PoolEvent {
            mint,
            events: kinds,
        } = &sub.spec.trigger
        else {
            return None;
        };
        let mut cursor = sub.cursor;
        let mut events = Vec::new();
        if self.head < cursor {
            gap(&mut events, &mut cursor, "source_reset", self.head, "head");
        }
        if self.oldest > cursor + 1 {
            gap(
                &mut events,
                &mut cursor,
                "retention",
                self.oldest - 1,
                "resumeAfter",
            );
        }
        if sub.spec.recovery == Recovery::Latest
            && sub.next_at < now - options.recovery_stale_ms
            && cursor < self.head
        {
            gap(
                &mut events,
                &mut cursor,
                "recovery_disabled",
                self.head,
                "resumeAfter",
            );
        }
        let wanted = |e: &MarketEvent| {
            e.publish_seq > cursor
                && kinds.as_ref().is_none_or(|k| {
                    e.pool_kind()
                        .is_some_and(|kind| k.iter().any(|w| w == kind))
                })
        };
        let matched: Vec<&MarketEvent> = match mint {
            Some(m) => self
                .by_mint
                .get(m)
                .map(|ix| {
                    ix.iter()
                        .map(|i| &self.events[*i])
                        .filter(|e| wanted(e))
                        .collect()
                })
                .unwrap_or_default(),
            None => self.events.iter().filter(|e| wanted(e)).collect(),
        };
        let maximum = sub.spec.max_replay_events.min(options.max_replay_events) as usize;
        let mut matched = &matched[..];
        if matched.len() > maximum {
            let skip = matched.len() - maximum;
            let to = matched[skip - 1].publish_seq;
            gap(&mut events, &mut cursor, "replay_limit", to, "resumeAfter");
            matched = &matched[skip..];
        }
        let batch = options.delivery_batch.max(1) as usize;
        let taken = &matched[..matched.len().min(batch)];
        events.extend(
            taken
                .iter()
                .map(|e| json!({"kind": "poolEvent", "event": e.operation()})),
        );
        cursor = if taken.len() < matched.len() {
            taken.last().map_or(cursor, |e| e.publish_seq)
        } else {
            cursor.max(self.scanned)
        };
        Some(Polled {
            progress: Progress {
                cursor,
                next_at: now,
                instance: sub.instance.clone(),
            },
            events,
            ack: None,
        })
    }
}
