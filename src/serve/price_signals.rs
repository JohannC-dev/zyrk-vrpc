//! Bounded volatile live price detection; historical indexes are never loaded.
use super::ops::{Op, SOL_MINT};
use anyhow::Result;
use serde_json::{Value, json};
mod coverage;
mod model;
mod registry;
pub mod service;
mod wire;
use coverage::Coverage;
pub use model::Mode;
use model::{Point, SeriesKey, SeriesStore};
use registry::Registry;
pub use registry::{Factor, RuleSpec};
use wire::EventBuffer;
const LEASE_MS: i64 = 60_000;
pub const MIN_QUOTE_RAW: i64 = 1_000_000;
pub struct Engine {
    registry: Registry,
    coverage: Coverage,
    series: SeriesStore,
    delivery: EventBuffer,
    last_maintenance: i64,
    max_lag: i64,
    admitted: u64,
    factor_searches: u64,
}
impl Engine {
    pub fn new(now: i64) -> Self {
        Self {
            registry: Registry::default(),
            coverage: Coverage::new(now),
            series: SeriesStore::default(),
            delivery: EventBuffer::new(),
            last_maintenance: now,
            max_lag: 30_000,
            admitted: 0,
            factor_searches: 0,
        }
    }
    pub fn invalidate(&mut self, now: i64, reason: &'static str) {
        self.series.clear();
        self.coverage.reset(now, reason);
        self.delivery.invalidate();
    }
    pub fn invalidate_row(&mut self, row: &Value, now: i64) {
        if row["quoteMint"].as_str().is_some_and(|q| q != SOL_MINT) {
            return;
        }
        if let Some(mint) = row["mint"]
            .as_str()
            .filter(|m| m.len() <= 44 && bs58::decode(m).into_vec().is_ok_and(|b| b.len() == 32))
        {
            self.invalidate_mint(mint, now, "source_gap");
        } else {
            self.invalidate(now, "source_gap");
        }
    }
    fn invalidate_mint(&mut self, mint: &str, now: i64, reason: &'static str) {
        if !self.registry.applies(mint, now) {
            return;
        }
        if !self.coverage.record(mint, now, reason) {
            self.capacity_limit(now);
            return;
        }
        self.series.remove_mint(mint);
        self.delivery
            .invalidate_mint(mint, now, reason, self.coverage.epoch);
    }
    fn capacity_limit(&mut self, now: i64) {
        self.invalidate(now, "capacity_limited");
        self.coverage.paused_until = now + LEASE_MS;
    }
    pub fn upsert(&mut self, lease: &str, spec: RuleSpec, now: i64) -> Result<Value> {
        self.maintain(now);
        let id = self.registry.upsert(lease, spec, now)?;
        Ok(
            json!({"ruleId":id.to_string(),"instance":self.delivery.instance,"afterSeq":self.delivery.head,"leaseMs":LEASE_MS,"status":self.rule_status(id,now),"quoteMint":SOL_MINT,"minimumQuoteRaw":MIN_QUOTE_RAW.to_string()}),
        )
    }
    pub fn release(&mut self, lease: &str, now: i64) -> Value {
        self.release_many(&[lease.to_owned()], now)
    }
    pub fn release_many(&mut self, leases: &[String], now: i64) -> Value {
        for id in leases {
            self.registry.release(id);
        }
        self.last_maintenance = now - 1000;
        self.maintain(now);
        json!({"released":true})
    }
    fn rule_status(&self, id: u64, now: i64) -> Value {
        let r = &self.registry.rules[&id];
        let since = self.coverage.since(r.spec.mint.as_deref()).max(r.since);
        let state = if now < self.coverage.paused_until {
            "capacity_limited"
        } else if now - since < r.spec.duration_ms {
            "warming_up"
        } else {
            "ready"
        };
        json!({"ruleId":id.to_string(),"state":state,"coverageSinceMs":since,"readyAtMs":since+r.spec.duration_ms,"epoch":self.coverage.epoch,"reason":self.coverage.reason,"rule":r.spec,"warmingMints":self.coverage.warming(r.spec.mint.as_deref(),now,r.spec.duration_ms)})
    }
    pub fn maintain(&mut self, now: i64) {
        if now < self.last_maintenance {
            self.invalidate(now, "clock_reversal");
            self.last_maintenance = now - 1000;
        }
        if now - self.last_maintenance < 1000 {
            return;
        }
        self.last_maintenance = now;
        self.registry.expire(now);
        if self.coverage.paused_until > 0 && now >= self.coverage.paused_until {
            self.coverage.paused_until = 0;
            self.invalidate(now, "capacity_recovery");
        }
        self.coverage.expire(now, self.max_lag);
        self.series.maintain(now, self.max_lag, &self.registry);
    }
    pub fn observe(&mut self, op: &Op, seq: i64, now: i64, max_lag: i64) {
        self.max_lag = max_lag.max(0);
        self.maintain(now);
        if now < self.coverage.paused_until || op.quote_mint != SOL_MINT || op.quote_decimals != 9 {
            return;
        }
        if !self.registry.applies(&op.mint, now) {
            return;
        }
        if op.ts_ms > now
            || now.saturating_sub(op.ts_ms) > max_lag
            || op
                .received_ms
                .is_none_or(|rx| rx > now || now.saturating_sub(rx) > max_lag)
        {
            self.invalidate_mint(&op.mint, now, "stale_or_future_operation");
            return;
        }
        if op.token_raw <= 0 || op.quote_raw <= 0 || op.decimals > 18 {
            return;
        }
        if (op.pool_id == op.protocol && op.protocol != "pump")
            || op.pool_id.is_empty()
            || op.mint.len() > 64
            || op.pool_id.len() > 64
            || op.protocol.len() > 32
        {
            self.invalidate_mint(&op.mint, now, "unknown_price_series");
            return;
        }
        let key = SeriesKey::of(op);
        if !self.series.record_time(&key, op.ts_ms) {
            self.invalidate_mint(&op.mint, now, "timestamp_reversal");
            return;
        }
        let since = self.coverage.since(Some(&op.mint));
        if op.quote_raw < MIN_QUOTE_RAW || op.ts_ms < since {
            return;
        }
        let point = Point {
            time: op.ts_ms,
            quote: op.quote_raw as u64,
            token: op.token_raw as u64,
            seq,
        };
        let Some(result) = self
            .series
            .advance(key.clone(), point, now, since, &self.registry)
        else {
            self.capacity_limit(now);
            return;
        };
        self.admitted += 1;
        self.factor_searches += result.searches;
        if result.over_budget {
            self.capacity_limit(now);
            return;
        }
        for found in result.matches {
            self.delivery
                .signal(&key, point, now, self.coverage.epoch, found);
        }
    }
    /// `only`: the rules whose status the page reports (all of them when `None`).
    pub fn events(&mut self, after: i64, limit: usize, now: i64, only: Option<&[u64]>) -> Value {
        self.maintain(now);
        let statuses = self
            .registry
            .rules
            .keys()
            .filter(|id| only.is_none_or(|o| o.contains(id)))
            .map(|id| self.rule_status(*id, now))
            .collect();
        let stats = json!({"series":self.series.len(),"rules":self.registry.rules.len(),"leases":self.registry.len(),"episodeStates":self.series.episodes,"estimatedStateBytes":self.series.bytes,"mintCoverageExceptions":self.coverage.len(),"eventBytes":self.delivery.event_bytes,"resets":self.coverage.resets,"admittedOperations":self.admitted,"factorSearches":self.factor_searches});
        self.delivery.page(after, limit, statuses, stats)
    }
}
#[cfg(test)]
mod tests;
