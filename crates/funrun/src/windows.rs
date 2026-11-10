//! Sliding-window volume for `volume` subscriptions with `windowMs`.
//!
//! One shared, bounded index of recent market publications, fed in sequence
//! order and read by every subscription at its own cursor: per token and
//! quote, the running quote volume after each trade. The volume of
//! `(t - windowMs, t]` is two lookups, whatever the number of subscriptions.
//! Volatile: after a restart, a gap in the market stream or a reported loss,
//! a window fires only once it has been observed entirely again.
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use crate::error::{Fault, log_event};
use crate::upstream::{EventPage, MarketEvent, Upstream};

/// Kept beyond the largest window, for subscriptions that read behind the head.
pub const SLACK_MS: i64 = 600_000;
/// Provider timestamps may be this late: the first `LAG_MS` after coverage
/// starts may miss earlier trades published before it.
pub const LAG_MS: i64 = 30_000;
/// The largest window (1 h) plus [`SLACK_MS`] at ~1.4 times the measured peak
/// rate (~2.5 M trades an hour): ~32 bytes each, ≤ ~130 MiB. Beyond, the index
/// resets and the windows it covered are reported as not observed.
pub const MAX_ENTRIES: usize = 4_000_000;
/// A provider timestamp later than its reception by this much is clamped: one
/// far-future timestamp would otherwise prune every series.
pub const FUTURE_MS: i64 = 60_000;
const PAGE: u32 = 500;
const MAX_PAGES: usize = 200;

struct Entry {
    time: i64,
    seq: i64,
    cum: u128,
}

struct Series {
    /// Volume of the dropped entries, all at or before `base_time`.
    base: u128,
    base_time: i64,
    points: VecDeque<Entry>,
}

/// Volume of one window around one publication.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    /// Before this trade: trades of `(t - windowMs, t)` published earlier.
    pub before: u128,
    /// After this trade.
    pub after: u128,
}

#[derive(Default)]
pub struct VolumeWindows {
    cursor: i64,
    losses: Option<i64>,
    /// Windows starting before this are not trusted (`None`: nothing seen yet).
    covered_since: Option<i64>,
    retention: i64,
    head_time: i64,
    /// Every series removed so far had only trades before this time.
    floor: i64,
    series: HashMap<(String, String), Series>,
    entries: usize,
    pub resets: u64,
}

impl VolumeWindows {
    pub fn cursor(&self) -> i64 {
        self.cursor
    }

    pub fn entries(&self) -> usize {
        self.entries
    }

    /// Keeps `max_window + SLACK_MS` of history; `None` frees everything.
    pub fn retain_for(&mut self, max_window: Option<i64>) {
        match max_window {
            None => *self = VolumeWindows::default(),
            Some(w) => self.retention = w + SLACK_MS,
        }
    }

    fn reset(&mut self, reason: &str) {
        if self.cursor > 0 {
            log_event("volume_window_reset", &[("reason", reason)]);
        }
        self.series.clear();
        self.entries = 0;
        self.covered_since = None;
        self.floor = 0;
        self.head_time = 0;
        self.resets += 1;
    }

    /// Adds one page read after [`Self::cursor`]. Gaps and losses reset.
    pub fn ingest(&mut self, page: &EventPage) {
        if self.cursor > 0 && page.head_seq < self.cursor {
            self.reset("source_reset");
            self.cursor = 0;
        }
        if self.cursor > 0 && page.oldest_seq > self.cursor + 1 {
            self.reset("retention");
            self.cursor = page.oldest_seq - 1;
        }
        if page.stream_losses.is_some() && self.losses != page.stream_losses {
            if self.losses.is_some() {
                self.reset("stream_loss");
            }
            self.losses = page.stream_losses;
        }
        for event in &page.items {
            if event.publish_seq <= self.cursor {
                continue;
            }
            if self.cursor > 0 && event.publish_seq != self.cursor + 1 {
                self.reset("missing_events");
            }
            // Pool events share the sequence (`type=all`): their amounts are
            // liquidity, not volume.
            if event.is_trade() {
                self.push(event);
            }
            self.cursor = event.publish_seq;
        }
        self.prune();
    }

    fn push(&mut self, event: &MarketEvent) {
        let key = (event.mint().to_string(), event.quote_mint().to_string());
        let floor = self.floor;
        let series = self.series.entry(key).or_insert_with(|| Series {
            base: 0,
            base_time: floor,
            points: VecDeque::new(),
        });
        let (last_time, last_cum) = series
            .points
            .back()
            .map_or((series.base_time, series.base), |e| (e.time, e.cum));
        // Provider order is not time order: times are made monotonic per series.
        let latest = event
            .received_ms()
            .unwrap_or_else(crate::model::now_ms)
            .saturating_add(FUTURE_MS);
        let time = event
            .time_ms()
            .unwrap_or(self.head_time)
            .min(latest)
            .max(last_time)
            .max(0);
        series.points.push_back(Entry {
            time,
            seq: event.publish_seq,
            cum: last_cum.saturating_add(event.quote_raw()),
        });
        self.entries += 1;
        self.head_time = self.head_time.max(time);
        self.covered_since.get_or_insert(time + LAG_MS);
        if self.entries > MAX_ENTRIES {
            self.reset("capacity");
        }
    }

    fn prune(&mut self) {
        let cutoff = self.head_time - self.retention;
        if cutoff <= self.floor {
            return;
        }
        self.floor = cutoff;
        let mut dropped = 0;
        self.series.retain(|_, s| {
            while s.points.front().is_some_and(|e| e.time < cutoff) {
                let e = s.points.pop_front().unwrap();
                s.base = e.cum;
                s.base_time = e.time;
                dropped += 1;
            }
            !s.points.is_empty()
        });
        self.entries -= dropped;
    }

    /// The window of `window_ms` ending at `event`, if it was observed entirely.
    /// `None` for a trade the index does not cover: before coverage started
    /// (restart, reset, gap, capacity), or pruned (a subscription more than the
    /// largest window + [`SLACK_MS`] behind the head).
    pub fn lookup(&self, event: &MarketEvent, window_ms: i64) -> Option<Window> {
        let s = self
            .series
            .get(&(event.mint().to_string(), event.quote_mint().to_string()))?;
        let i = s
            .points
            .binary_search_by_key(&event.publish_seq, |e| e.seq)
            .ok()?;
        let entry = &s.points[i];
        let start = entry.time - window_ms;
        if start < self.covered_since? || start < s.base_time {
            return None;
        }
        let j = s.points.partition_point(|e| e.time <= start);
        let at_start = if j == 0 { s.base } else { s.points[j - 1].cum };
        let previous = if i == 0 { s.base } else { s.points[i - 1].cum };
        Some(Window {
            before: previous - at_start,
            after: entry.cum - at_start,
        })
    }
}

/// Reads the market stream into `windows` until its head, or `until`.
pub async fn advance(
    windows: &Mutex<VolumeWindows>,
    upstream: &dyn Upstream,
    until: Option<i64>,
) -> Result<(), Fault> {
    for _ in 0..MAX_PAGES {
        let after = windows.lock().unwrap().cursor;
        let page = upstream.events(after, PAGE).await?;
        let mut w = windows.lock().unwrap();
        w.ingest(&page);
        if page.items.is_empty()
            || w.cursor >= page.head_seq
            || until.is_some_and(|u| w.cursor >= u)
        {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn event(seq: i64, mint: &str, time: i64, raw: u64) -> MarketEvent {
        MarketEvent::decode(json!({
            "publishSeq": seq, "mint": mint, "trader": null,
            "quote": {"mint": "sol", "raw": raw.to_string()},
            "cumulativeQuoteRawAfter": null, "signalEligible": true,
            "sinceCreationComplete": false, "time": {"ms": time},
            "order": {"ord": format!("1:{seq}:0")},
        }))
        .unwrap()
    }

    fn page(items: Vec<MarketEvent>, losses: i64) -> EventPage {
        EventPage {
            head_seq: items.last().map_or(0, |e| e.publish_seq),
            oldest_seq: items.first().map_or(1, |e| e.publish_seq),
            items,
            scanned_seq: None,
            stream_losses: Some(losses),
        }
    }

    /// Brute force over the events seen since `covered`, same clamped times.
    fn oracle(events: &[(i64, &str, i64, u64)], i: usize, w: i64) -> Window {
        let (_, mint, _, _) = events[i];
        let mut time = HashMap::new();
        let mut clamped = vec![];
        for (_, m, t, _) in events {
            let last = time.entry(*m).or_insert(i64::MIN);
            *last = (*last).max(*t);
            clamped.push(*last);
        }
        let end = clamped[i];
        let sum = |upto: usize| {
            (0..upto)
                .filter(|&k| events[k].1 == mint && clamped[k] > end - w)
                .map(|k| events[k].3 as u128)
                .sum::<u128>()
        };
        Window {
            before: sum(i),
            after: sum(i + 1),
        }
    }

    #[test]
    fn windows_match_a_brute_force_sum_with_pruning_and_disorder() {
        let mut random = 3u64;
        let mut events = vec![];
        let mut t = 0;
        for seq in 1..=3000 {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            t += (random >> 40) as i64 % 700;
            // Occasional late provider timestamps.
            let time = if random.is_multiple_of(11) {
                t - 5_000
            } else {
                t
            };
            let mint = ["a", "b", "c"][(random >> 20) as usize % 3];
            events.push((seq, mint, time, 1 + (random >> 50) % 1000));
        }
        let mut w = VolumeWindows::default();
        w.retain_for(Some(60_000));
        for chunk in events.chunks(97) {
            w.ingest(&page(
                chunk.iter().map(|e| event(e.0, e.1, e.2, e.3)).collect(),
                0,
            ));
        }
        assert!(w.entries() < 3000, "old entries are pruned");
        let mut checked = 0;
        for (i, e) in events.iter().enumerate() {
            for window in [1_000, 15_000, 60_000] {
                if let Some(got) = w.lookup(&event(e.0, e.1, e.2, e.3), window) {
                    assert_eq!(
                        got,
                        oracle(&events, i, window),
                        "seq {} window {window}",
                        e.0
                    );
                    checked += 1;
                }
            }
        }
        assert!(checked > 1000, "{checked}");
        // The first LAG_MS + window after coverage starts is never trusted.
        assert!(w.lookup(&event(1, "a", 0, 1), 1_000).is_none());
    }

    /// Synthetic hour at the measured real rate (925 000 SOL trades, 4 660
    /// tokens, skewed): `cargo test --release -p funrun windows::tests::bench -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn bench() {
        let (n, tokens) = (925_000i64, 4_660u64);
        let mints: Vec<String> = (0..tokens).map(|i| format!("mint{i}")).collect();
        let mut random = 9u64;
        let events: Vec<MarketEvent> = (1..=n)
            .map(|seq| {
                random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
                // Squared draw: a few tokens carry most trades, like the real hour.
                let u = (random >> 11) as f64 / (1u64 << 53) as f64;
                let m = &mints[((u * u) * tokens as f64) as usize];
                event(seq, m, seq * 3_600_000 / n, 1 + (random >> 44))
            })
            .collect();
        let mut w = VolumeWindows::default();
        w.retain_for(Some(3_600_000));
        let started = std::time::Instant::now();
        for chunk in events.chunks(PAGE as usize) {
            w.ingest(&page(chunk.to_vec(), 0));
        }
        let ingest = started.elapsed();
        let bytes = w.entries * std::mem::size_of::<Entry>()
            + w.series.len() * (std::mem::size_of::<((String, String), Series)>() + 32);
        let windows = [60_000, 300_000, 900_000, 3_600_000];
        let started = std::time::Instant::now();
        let mut hits = 0u64;
        let sample = &events[events.len() - 100_000..];
        for (i, e) in sample.iter().enumerate() {
            hits += u64::from(w.lookup(e, windows[i % 4]).is_some());
        }
        let lookup = started.elapsed();
        println!(
            "events={n} series={} entries={} est_mib={:.1} ingest_us_per_event={:.2} lookup_us={:.3} hits={hits}",
            w.series.len(),
            w.entries,
            bytes as f64 / 1048576.0,
            ingest.as_secs_f64() * 1e6 / n as f64,
            lookup.as_secs_f64() * 1e6 / sample.len() as f64,
        );
    }

    #[test]
    fn gaps_losses_and_restarts_reset_coverage() {
        let mut w = VolumeWindows::default();
        w.retain_for(Some(10_000));
        let at = |seq: i64| event(seq, "a", seq * 1000, 5);
        w.ingest(&page((1..=60).map(at).collect(), 0));
        assert!(w.lookup(&at(60), 10_000).is_some());
        // A reported loss: everything before is forgotten.
        w.ingest(&page(vec![at(61)], 1));
        assert!(w.lookup(&at(60), 10_000).is_none());
        assert!(w.lookup(&at(61), 10_000).is_none());
        // Missing publications: same.
        w.ingest(&page((63..=120).map(at).collect(), 1));
        assert_eq!(w.resets, 2);
        assert_eq!(
            w.lookup(&at(120), 10_000),
            Some(Window {
                before: 45,
                after: 50
            })
        );
        w.retain_for(None);
        assert_eq!((w.cursor(), w.entries()), (0, 0));
    }

    #[test]
    fn pool_events_in_the_sequence_are_neither_volume_nor_gaps() {
        let mut w = VolumeWindows::default();
        w.retain_for(Some(10_000));
        let at = |seq: i64| event(seq, "a", seq * 1000, 5);
        let pool = |seq: i64| {
            MarketEvent::decode(json!({
                "publishSeq": seq, "type": "poolEvent", "kind": "remove", "mint": "a",
                "quote": {"mint": "sol", "raw": "1000000"}, "time": {"ms": seq * 1000},
                "order": {"ord": format!("1:{seq}:65535")},
            }))
            .unwrap()
        };
        let items = (1..=60)
            .map(|s| if s % 10 == 0 { pool(s) } else { at(s) })
            .collect();
        w.ingest(&page(items, 0));
        assert_eq!((w.resets, w.cursor()), (0, 60));
        // Seconds 50..59: nine trades of 5, the pool event at 50 is not volume.
        assert_eq!(
            w.lookup(&at(59), 10_000),
            Some(Window {
                before: 40,
                after: 45
            })
        );
    }

    #[test]
    fn a_far_future_timestamp_is_clamped_to_its_reception() {
        let mut w = VolumeWindows::default();
        w.retain_for(Some(10_000));
        let at = |seq: i64| event(seq, "a", seq * 1000, 5);
        let mut items: Vec<MarketEvent> = (1..=60).map(at).collect();
        // A bogus timestamp a year ahead, received at 60.5 s.
        let mut far = event(61, "b", 365 * 86_400_000, 5).raw;
        far["time"]["receivedMs"] = json!(60_500);
        items.push(MarketEvent::decode(far).unwrap());
        w.ingest(&page(items, 0));
        // Token `a` is still indexed: its window is intact.
        assert_eq!(
            w.lookup(&at(60), 10_000),
            Some(Window {
                before: 45,
                after: 50
            })
        );
    }
}
