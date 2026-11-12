//! `trade` and `volume` triggers. The market publication runs at hundreds of
//! trades a second, most of which a filtered trigger drops, so it is not
//! drained per subscription: one round reads what was published since the
//! last round once (`Upstream::events`, at most `MAX_PAGES * PAGE`
//! publications), keeps the recent publications in memory, and each
//! subscription classifies those after its own cursor.
//!
//! A publication is kept as its JSON text plus the few fields triggers look
//! at (measured: about 4.5 kB kept per publication, against about 13 kB
//! parsed): only the delivered ones are parsed again. [`MAX_KEPT`] then
//! bounds the feed near 60-70 MB with real trades (~2.4 kB of text with
//! `market`), up to `MAX_PAGES * PAGE` more within a round.
//!
//! `maxReplayEvents` and the delivery batch count the subscription's own
//! events, not the publications it scanned: a subscription whose trigger
//! matches rarely keeps up with the head whatever the market rate, and gets
//! no delivery while nothing matches.
use std::collections::VecDeque;
use std::sync::Mutex;

use serde_json::{Value, json};

use crate::error::{Fault, Kind, fault};
use crate::events::{Publication, classify_page, owns};
use crate::model::{Options, Recovery, StoredSubscription, Trigger};
use crate::pool_events::scanned;
use crate::prices::{Polled, Progress};
use crate::upstream::{MarketEvent, Upstream};
use crate::windows::VolumeWindows;

/// Publications per upstream page (about 2.4 kB each with `market`: under
/// the 2 MB page cap with room for larger ones).
pub const PAGE: u32 = 400;
/// Pages a round reads at most: a round normally needs one.
pub const MAX_PAGES: usize = 10;
/// Publications kept for subscriptions behind the head: a little more than
/// token-api keeps (10 000 trades, plus the pool events among them).
pub const MAX_KEPT: usize = 12_000;

/// The fields of a publication that triggers and the window index read.
const LITE: [&str; 10] = [
    "publishSeq",
    "type",
    "kind",
    "mint",
    "trader",
    "quote",
    "cumulativeQuoteRawAfter",
    "signalEligible",
    "sinceCreationComplete",
    "time",
];

/// One kept publication.
pub struct Kept {
    /// What triggers look at (`LITE`), as a [`MarketEvent`].
    lite: MarketEvent,
    /// The whole publication, as token-api sent it.
    text: Box<str>,
}

impl Kept {
    fn new(event: MarketEvent) -> Kept {
        let text = serde_json::to_string(&event.raw)
            .expect("a JSON value serializes")
            .into_boxed_str();
        let mut lite = serde_json::Map::new();
        if let Value::Object(mut raw) = event.raw {
            for key in LITE {
                if let Some(value) = raw.remove(key) {
                    lite.insert(key.into(), value);
                }
            }
        }
        Kept {
            lite: MarketEvent {
                publish_seq: event.publish_seq,
                raw: Value::Object(lite),
            },
            text,
        }
    }

    fn seq(&self) -> i64 {
        self.lite.publish_seq
    }
}

impl Publication for &Kept {
    fn event(&self) -> &MarketEvent {
        &self.lite
    }
    fn into_operation(self) -> Value {
        let raw = serde_json::from_str(&self.text).expect("kept publication");
        MarketEvent {
            publish_seq: self.lite.publish_seq,
            raw,
        }
        .into_operation()
    }
}

/// The recent market publications, shared by every `trade` and `volume`
/// subscription.
#[derive(Default)]
pub struct MarketFeed {
    /// No page read yet.
    started: bool,
    head: i64,
    oldest: i64,
    /// Every publication numbered in `(start, scanned]` is in `events`,
    /// except those token-api left out (reported as `missing_events`).
    start: i64,
    scanned: i64,
    events: VecDeque<Kept>,
}

/// Reports a gap after the cursor and moves the cursor to `to`.
fn gap(events: &mut Vec<Value>, cursor: &mut i64, reason: &str, to: i64, field: &str) {
    let mut gap = json!({"kind": "gap", "reason": reason, "after": *cursor});
    gap[field] = json!(to);
    events.push(gap);
    *cursor = to;
}

impl MarketFeed {
    pub fn scanned(&self) -> i64 {
        self.scanned
    }

    pub fn head(&self) -> i64 {
        self.head
    }

    pub fn kept(&self) -> usize {
        self.events.len()
    }

    fn restart(&mut self, at: i64) {
        self.events.clear();
        self.start = at;
        self.scanned = at;
    }

    /// Forgets the publications at or before `floor` (the lowest cursor of
    /// the subscriptions still to serve) and beyond [`MAX_KEPT`].
    fn trim(&mut self, floor: i64) {
        while self
            .events
            .front()
            .is_some_and(|e| e.seq() <= floor || self.events.len() > MAX_KEPT)
        {
            let e = self.events.pop_front().expect("front");
            self.start = self.start.max(e.seq());
        }
        self.start = self.start.max(floor.min(self.scanned));
    }

    /// Reads what was published since the last round. `from`: the lowest
    /// cursor of the subscriptions to poll; `floor`: the lowest cursor of
    /// every subscription the feed serves, ready or not (kept for them). A
    /// cursor older than what is kept is read again when token-api still
    /// has it and one round reaches the head from there; otherwise its
    /// subscription gets a `retention` gap. Pages also go to
    /// `windows` (the volume window index) when they follow its cursor. A
    /// failed page keeps what the earlier ones brought.
    pub async fn read(
        &mut self,
        upstream: &dyn Upstream,
        from: i64,
        floor: i64,
        windows: Option<&Mutex<VolumeWindows>>,
    ) -> Result<(), Fault> {
        let floor = floor.min(from).max(0);
        if !self.started {
            self.restart(floor);
        } else {
            self.trim(floor);
            let target = floor.max(self.oldest - 1);
            let budget = MAX_PAGES as i64 * i64::from(PAGE);
            // As far back as token-api keeps (about MAX_KEPT): a subscription
            // resumed after a few seconds gets its events, and the ones at
            // the head wait the few rounds of that read at most.
            if target < self.start && self.head - target <= 3 * budget {
                self.restart(target);
            }
        }
        let mut after = self.scanned;
        for _ in 0..MAX_PAGES {
            let page = upstream.events(after, PAGE).await?;
            self.started = true;
            self.head = page.head_seq;
            self.oldest = page.oldest_seq;
            if let Some(windows) = windows {
                let mut w = windows.lock().unwrap();
                if w.cursor() >= after {
                    w.ingest(&page);
                }
            }
            // A source reset (head behind what was read) is reported per subscription.
            if page.head_seq < after {
                self.restart(page.head_seq);
                break;
            }
            // Published and dropped since: lost for every subscription behind.
            if page.oldest_seq > after + 1 {
                self.restart(page.oldest_seq - 1);
                after = self.scanned;
            }
            let next = scanned(&page, after, PAGE).min(page.head_seq);
            // A cursor taken from out-of-order numbers could go back and
            // deliver twice: refuse the page, as the per-subscription drain did.
            let mut previous = self.events.back().map_or(after, Kept::seq).max(after);
            for e in page.items.iter().filter(|e| e.publish_seq > after) {
                if e.publish_seq <= previous {
                    return Err(fault(Kind::Infrastructure, "non_monotonic_feed"));
                }
                previous = e.publish_seq;
            }
            self.events.extend(
                page.items
                    .into_iter()
                    .filter(|e| e.publish_seq > after && e.publish_seq <= next)
                    .map(Kept::new),
            );
            if next <= after {
                break;
            }
            after = next;
            self.scanned = next;
            if next >= page.head_seq {
                break;
            }
        }
        while self.events.len() > MAX_KEPT {
            let e = self.events.pop_front().expect("front");
            self.start = self.start.max(e.seq());
        }
        Ok(())
    }

    /// The delivery of one `trade` or `volume` subscription: the gaps of its
    /// cursor, then up to `delivery_batch` of its own events. `index`: the
    /// volume window index, for a `volume` with `windowMs` (publications it
    /// does not cover yet wait for the next round).
    pub fn poll(
        &self,
        sub: &StoredSubscription,
        options: &Options,
        now: i64,
        index: Option<&VolumeWindows>,
    ) -> Polled {
        let trigger = &sub.spec.trigger;
        let mut cursor = sub.cursor;
        let mut events = Vec::new();
        if self.head < cursor {
            gap(&mut events, &mut cursor, "source_reset", self.head, "head");
        }
        // Before `retention`: one gap only.
        // nextAt records the last successful poll, including across restarts.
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
        if cursor < self.start {
            gap(
                &mut events,
                &mut cursor,
                "retention",
                self.start,
                "resumeAfter",
            );
        }
        let end = match index {
            Some(w) => self.scanned.min(w.cursor()),
            None => self.scanned,
        };
        let first = self.events.partition_point(|e| e.seq() <= cursor);
        let last = self.events.partition_point(|e| e.seq() <= end);
        let own: Vec<usize> = (first.min(last)..last)
            .filter(|&i| owns(trigger, &self.events[i].lite, index))
            .collect();
        let mut own = &own[..];
        let mut first = first;
        let maximum = sub.spec.max_replay_events.min(options.max_replay_events) as usize;
        if own.len() > maximum {
            let skip = own.len() - maximum;
            let to = self.events[own[skip - 1]].seq();
            gap(&mut events, &mut cursor, "replay_limit", to, "resumeAfter");
            first = own[skip - 1] + 1;
            own = &own[skip..];
        }
        let batch = options.delivery_batch.max(1) as usize;
        let saturated = own.len() > batch;
        let stop = if saturated { own[batch - 1] + 1 } else { last };
        if first < stop {
            let items = classify_page(trigger, self.events.range(first..stop), index);
            for (seq, out) in items {
                if seq > cursor + 1 {
                    gap(
                        &mut events,
                        &mut cursor,
                        "missing_events",
                        seq - 1,
                        "resumeAfter",
                    );
                }
                cursor = seq;
                events.extend(out);
            }
        }
        if !saturated {
            cursor = cursor.max(end);
        }
        Polled {
            progress: Progress {
                cursor,
                next_at: now,
                instance: sub.instance.clone(),
            },
            events,
            ack: None,
        }
    }
}

/// Whether the feed serves this trigger.
pub fn serves(trigger: &Trigger) -> bool {
    matches!(trigger, Trigger::Trade { .. } | Trigger::Volume { .. })
}

/// Whether a `volume` trigger needs the window index.
pub fn windowed(trigger: &Trigger) -> bool {
    matches!(
        trigger,
        Trigger::Volume {
            window_ms: Some(_),
            ..
        }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Memory of a full feed of trades shaped like token-api's (about
    /// 2.4 kB of JSON each): `cargo test --release -p funrun
    /// market_feed::tests::memory -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn memory() {
        fn rss_kib() -> i64 {
            let status = std::fs::read_to_string("/proc/self/status").unwrap();
            let line = status.lines().find(|l| l.starts_with("VmRSS:")).unwrap();
            line.split_whitespace().nth(1).unwrap().parse().unwrap()
        }
        let address = |i: usize| format!("{:0>44}", i);
        let trade = |seq: i64| {
            let raw = json!({
                "id": format!("{:0>64}", seq), "publishSeq": seq, "mint": address(seq as usize % 4000),
                "pool": address(7), "protocol": "pumpswap", "trader": address(seq as usize),
                "signature": format!("{:0>88}", seq), "side": "buy",
                "token": {"raw": "123456789012", "amount": "123456.789012", "decimals": 6},
                "quote": {"mint": "So11111111111111111111111111111111111111112", "raw": "1234567890",
                    "amount": "1.23456789", "decimals": 9},
                "time": {"ms": 1_700_000_000_000i64 + seq, "receivedMs": 1_700_000_000_007i64 + seq},
                "order": {"slot": 312_000_000 + seq, "ord": format!("490000:{seq}:0"),
                    "basis": "provider_hour_line_operation"},
                "tx": {"id": seq, "index": 3, "flags": ["bySignature"]},
                "prices": {"priceSol": {"value": "0.0000000123456789", "kind": "provider_reported_unvalidated"},
                    "priceUsd": {"value": "0.00000234567", "kind": "derived"}},
                "usdValue": {"amount": "234.5678", "validated": false},
                "market": {"tokenReserveRaw": "987654321098765", "quoteReserveRaw": "98765432109",
                    "virtualTokenReserveRaw": "1073000000000000", "virtualQuoteReserveRaw": "30000000000",
                    "reserveConvention": "after_row", "poolFeeBps": "25", "routeFeeBps": "5",
                    "signer": address(seq as usize + 1)},
                "cumulativeQuoteRawAfter": "123456789012345", "sinceCreationComplete": true,
                "signalEligible": true, "source": "live", "durable": false,
                "hour": 490_000, "line": seq, "op": 0, "creator": address(9), "coinCreatorFeeBps": "30",
                "protocolFeeBps": "20", "lpFeeBps": "20", "creatorFeeBps": "5",
            });
            MarketEvent::decode(raw).unwrap()
        };
        let bytes = serde_json::to_vec(&trade(1).raw).unwrap().len();
        let before = rss_kib();
        let feed: VecDeque<Kept> = (1..=MAX_KEPT as i64).map(|s| Kept::new(trade(s))).collect();
        let after = rss_kib();
        println!(
            "json_bytes_per_trade={bytes} kept={} rss_mib={:.1} per_trade_bytes={}",
            feed.len(),
            (after - before) as f64 / 1024.0,
            (after - before) * 1024 / feed.len() as i64,
        );
    }
}
