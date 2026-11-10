//! Test doubles shared by unit and integration tests: an in-memory
//! `token-api` + gateway ([`FakeUpstream`]). Not used by the service itself.
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::error::Fault;
use crate::upstream::{
    EventPage, LeaseResult, MarketEvent, PriceBinding, PriceItem, PricePage, PriceRule,
    ReplayQuery, Upstream,
};

pub type Hook = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// What the fake answers. Tests mutate it through [`FakeUpstream::state`].
#[derive(Default)]
pub struct FakeState {
    /// Accounts the gateway reports as disabled.
    pub disabled: HashSet<String>,
    /// When set, `allowed` fails with this fault.
    pub allowed_error: Option<Fault>,
    /// Market publications (`publishSeq` must increase).
    pub market: Vec<Value>,
    /// Overrides the head reported by `events` (default: last `publishSeq`).
    pub head: Option<i64>,
    /// Overrides `oldestSeq` (default: first `publishSeq`, or head + 1).
    pub oldest: Option<i64>,
    /// `streamLosses` reported by `events`.
    pub stream_losses: Option<i64>,
    pub events_calls: u64,
    pub price_instance: String,
    /// Price buffer items (`{type: "signal"|"coverage_gap", publishSeq, ...}`).
    pub price_items: Vec<Value>,
    /// Leases Rust currently holds.
    pub leases: BTreeMap<String, PriceRule>,
    pub renewals: Vec<Vec<(String, PriceRule)>>,
    pub released: Vec<String>,
    /// Lease ids Rust refuses, with their error code.
    pub refuse: HashMap<String, String>,
    /// When set, renewals fail with this fault.
    pub renew_error: Option<Fault>,
    /// History of `replay_events`, in replay order (live publication JSON
    /// without `publishSeq`), filtered by window and `mints`.
    pub history: Vec<Value>,
    /// `coverage` of the first replay page (default: complete).
    pub history_coverage: Option<Value>,
    /// `sealedUntilMs` of every replay page (default: far in the future).
    pub history_sealed_until: Option<i64>,
    /// `hours` of every replay page.
    pub history_hours: Vec<Value>,
    /// Answer of `replay_prices`.
    pub replay_prices: Option<Value>,
    /// Queries received by `replay_events`.
    pub replay_queries: Vec<ReplayQuery>,
    /// When set, `replay_events` fails with this fault.
    pub replay_error: Option<Fault>,
}

#[derive(Default)]
pub struct FakeUpstream {
    state: Mutex<FakeState>,
    /// Awaited at the start of `allowed` (to interleave a cancellation).
    pub allowed_hook: Mutex<Option<Hook>>,
    /// Awaited at the start of `events` (to hold a poll in flight).
    pub events_hook: Mutex<Option<Hook>>,
}

impl FakeUpstream {
    pub fn new() -> Arc<FakeUpstream> {
        let fake = FakeUpstream::default();
        fake.state().price_instance = "a".into();
        Arc::new(fake)
    }

    pub fn state(&self) -> MutexGuard<'_, FakeState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn set_allowed_hook(&self, hook: Option<Hook>) {
        *self.allowed_hook.lock().unwrap() = hook;
    }

    pub fn set_events_hook(&self, hook: Option<Hook>) {
        *self.events_hook.lock().unwrap() = hook;
    }

    /// A market publication matching every trigger of the v1 tests.
    pub fn market_event(seq: i64) -> Value {
        json!({
            "publishSeq": seq,
            "mint": "token",
            "trader": "wallet",
            "quote": {"mint": "sol", "raw": "10"},
            "cumulativeQuoteRawAfter": (seq * 10).to_string(),
            "signalEligible": true,
            "sinceCreationComplete": true,
            "id": format!("hash{seq}"),
            "order": {"slot": seq, "ord": format!("490000:{seq}:0"), "basis": "provider_hour_line_operation"},
        })
    }

    /// A pool event publication of `mint` (shape of token-api's `query::pool_event`).
    pub fn pool_event(seq: i64, mint: &str, kind: &str) -> Value {
        json!({
            "publishSeq": seq, "type": "poolEvent", "kind": kind, "code": 1,
            "mint": mint, "pool": "pool", "trader": null,
            "id": format!("hash{seq}"),
            "token": {"raw": "0"}, "quote": {"mint": "sol", "raw": "0"},
            "order": {"slot": seq, "ord": format!("490000:{seq}:65535"), "basis": "provider_hour_line_operation"},
            "market": {"tokenReserveRaw": "1", "quoteReserveRaw": "2"},
        })
    }

    /// A page of the publications `keep` selects, as token-api filters them.
    fn page(&self, after: i64, limit: u32, keep: fn(&Value) -> bool) -> EventPage {
        let mut state = self.state();
        state.events_calls += 1;
        let last = state
            .market
            .last()
            .and_then(|e| e["publishSeq"].as_i64())
            .unwrap_or(0);
        let head = state.head.unwrap_or(last);
        let oldest = state.oldest.unwrap_or_else(|| {
            state
                .market
                .first()
                .and_then(|e| e["publishSeq"].as_i64())
                .unwrap_or(head + 1)
        });
        let items: Vec<MarketEvent> = state
            .market
            .iter()
            .filter(|e| keep(e) && e["publishSeq"].as_i64().unwrap_or(0) > after)
            .take(limit as usize)
            .cloned()
            .map(|e| MarketEvent::decode(e).expect("fake market event"))
            .collect();
        let scanned_seq = if items.len() == limit as usize {
            items.last().map(|e| e.publish_seq)
        } else {
            Some(head)
        };
        EventPage {
            head_seq: head,
            oldest_seq: oldest.min(head + 1).max(0),
            items,
            scanned_seq,
            stream_losses: state.stream_losses,
        }
    }

    fn price_head(state: &FakeState) -> i64 {
        state
            .price_items
            .last()
            .and_then(|i| i["publishSeq"].as_i64())
            .unwrap_or(0)
    }

    /// The rule status Rust reports for a lease.
    pub fn rule_status(rule: &PriceRule) -> Value {
        json!({"ruleId": "1", "state": "ready", "coverageSinceMs": 0, "rule": rule})
    }

    /// Appends a price signal for `rule` (plus `extra` fields).
    pub fn signal(&self, rule: &PriceRule, extra: Value) {
        let mut state = self.state();
        let seq = Self::price_head(&state) + 1;
        let mut item = json!({
            "type": "signal", "publishSeq": seq, "ruleId": "1", "rule": rule,
            "series": {"mint": "So11111111111111111111111111111111111111112"},
        });
        if let (Some(item), Some(extra)) = (item.as_object_mut(), extra.as_object()) {
            for (k, v) in extra {
                item.insert(k.clone(), v.clone());
            }
        }
        state.price_items.push(item);
    }

    pub fn coverage_gap(&self, mint: &str, coverage_since_ms: i64, reason: &str) {
        let mut state = self.state();
        let seq = Self::price_head(&state) + 1;
        state.price_items.push(json!({
            "type": "coverage_gap", "publishSeq": seq, "mint": mint,
            "coverageSinceMs": coverage_since_ms, "reason": reason,
        }));
    }
}

async fn run_hook(hook: &Mutex<Option<Hook>>) {
    let hook = hook.lock().unwrap().clone();
    if let Some(hook) = hook {
        hook().await;
    }
}

#[async_trait]
impl Upstream for FakeUpstream {
    async fn allowed(&self, account: &str) -> Result<bool, Fault> {
        run_hook(&self.allowed_hook).await;
        let state = self.state();
        if let Some(error) = &state.allowed_error {
            return Err(error.clone());
        }
        Ok(!state.disabled.contains(account))
    }

    async fn events(&self, after: i64, limit: u32) -> Result<EventPage, Fault> {
        run_hook(&self.events_hook).await;
        Ok(self.page(after, limit, |_| true))
    }

    async fn pool_events(&self, after: i64, limit: u32) -> Result<EventPage, Fault> {
        run_hook(&self.events_hook).await;
        Ok(self.page(after, limit, |e| e["type"] == "poolEvent"))
    }

    async fn renew_price_leases(
        &self,
        leases: &[(String, PriceRule)],
    ) -> Result<Vec<LeaseResult>, Fault> {
        let mut state = self.state();
        if let Some(error) = &state.renew_error {
            return Err(error.clone());
        }
        state.renewals.push(leases.to_vec());
        let head = Self::price_head(&state);
        let instance = state.price_instance.clone();
        let mut out = Vec::new();
        for (id, rule) in leases {
            if let Some(error) = state.refuse.get(id) {
                out.push(LeaseResult::Refused {
                    id: id.clone(),
                    error: error.clone(),
                });
                continue;
            }
            state.leases.insert(id.clone(), rule.clone());
            out.push(LeaseResult::Bound {
                id: id.clone(),
                binding: PriceBinding {
                    rule_id: "1".into(),
                    instance: instance.clone(),
                    after_seq: head,
                    status: Self::rule_status(rule),
                },
            });
        }
        Ok(out)
    }

    async fn replay_events(&self, query: &ReplayQuery) -> Result<Value, Fault> {
        run_hook(&self.events_hook).await;
        let mut state = self.state();
        state.replay_queries.push(query.clone());
        if let Some(error) = &state.replay_error {
            return Err(error.clone());
        }
        let from: usize = query
            .cursor
            .as_deref()
            .map_or(0, |c| c.parse().expect("fake replay cursor"));
        let keep = |e: &Value| {
            let t = e["time"]["ms"].as_i64().unwrap_or(0);
            (query.since_ms..query.until_ms).contains(&t)
                && query
                    .mints
                    .as_ref()
                    .is_none_or(|m| m.iter().any(|m| e["mint"] == m.as_str()))
        };
        let selected: Vec<&Value> = state.history.iter().filter(|e| keep(e)).collect();
        let to = (from + query.limit as usize).min(selected.len());
        let items: Vec<Value> = selected[from..to].iter().map(|v| (*v).clone()).collect();
        let next = (to < selected.len()).then(|| to.to_string());
        let coverage = if query.cursor.is_none() {
            state
                .history_coverage
                .clone()
                .unwrap_or_else(|| json!({"complete": true, "gaps": []}))
        } else {
            Value::Null
        };
        Ok(
            json!({"items": items, "nextCursor": next, "coverage": coverage,
            "hours": state.history_hours, "retentionHorizonMs": 0,
            "sealedUntilMs": state.history_sealed_until.unwrap_or(i64::MAX / 2)}),
        )
    }

    async fn replay_prices(&self, query: &ReplayQuery, _rule: &Value) -> Result<Value, Fault> {
        let mut state = self.state();
        state.replay_queries.push(query.clone());
        Ok(state
            .replay_prices
            .clone()
            .unwrap_or_else(|| json!({"items": [], "truncated": false})))
    }

    async fn release_price_leases(&self, ids: &[String]) -> Result<(), Fault> {
        let mut state = self.state();
        for id in ids {
            state.leases.remove(id);
        }
        state.released.extend(ids.iter().cloned());
        Ok(())
    }

    async fn price_events(
        &self,
        after: i64,
        limit: u32,
        _rule: Option<&str>,
    ) -> Result<PricePage, Fault> {
        let state = self.state();
        let head = Self::price_head(&state);
        let oldest = state
            .price_items
            .first()
            .and_then(|i| i["publishSeq"].as_i64())
            .unwrap_or(head + 1);
        let items = state
            .price_items
            .iter()
            .filter(|i| i["publishSeq"].as_i64().unwrap_or(0) > after)
            .take(limit as usize)
            .cloned()
            .map(|i| PriceItem::decode(i).expect("fake price item"))
            .collect();
        Ok(PricePage {
            instance: state.price_instance.clone(),
            head_seq: head,
            oldest_seq: oldest,
            items,
            rules: state
                .leases
                .values()
                .take(1)
                .map(Self::rule_status)
                .collect(),
        })
    }
}
