//! Price leases of hosted `priceVariation` subscriptions (`prices.ts`).
//!
//! funrun holds one Rust price lease per active subscription, renews it every
//! 20 s, and delivers the signals of its rule from the bound Rust instance.
//! New in v2: lease entries are persisted (`price_leases` table), so an
//! orchestrator restart does not report a spurious `lease_recovery` gap for a
//! lease that was still live.
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::future::Future;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::Fault;
use crate::model::{Trigger, sha256_hex};
use crate::upstream::{
    LeaseResult, PriceBinding, PriceItem, PricePage, PriceRule, RuleScope, Upstream,
};

/// Rust leases last 60 s; renewing every 20 s tolerates two failed rounds.
pub const LEASE_MS: i64 = 60_000;
pub const RENEW_MS: i64 = 20_000;
pub const RETRY_MS: i64 = 1_000;
const BATCH: usize = 256;

/// A subscription's delivery progress.
#[derive(Clone, Debug, PartialEq)]
pub struct Progress {
    pub cursor: i64,
    pub next_at: i64,
    pub instance: Option<String>,
}

/// What one poll produced: the new cursor state and the work it implies.
#[derive(Debug)]
pub struct Polled {
    pub progress: Progress,
    pub events: Vec<Value>,
    /// Applied once `progress` and `events` are durably committed.
    pub ack: Option<PriceAck>,
}

/// Why a drain produced nothing to commit.
#[derive(Debug)]
pub enum DrainError {
    Fault(Fault),
    /// An upstream sequence went backwards; the poll is abandoned and retried.
    NonMonotonic,
    /// The Rust price buffer restarted mid-read. Never leaves a delivery.
    InstanceChanged,
}

impl fmt::Display for DrainError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DrainError::Fault(fault) => write!(f, "{}: {}", fault.code(), fault.0.message),
            DrainError::NonMonotonic => f.write_str("Non-monotonic upstream event sequence"),
            DrainError::InstanceChanged => f.write_str("price instance changed"),
        }
    }
}

impl From<Fault> for DrainError {
    fn from(value: Fault) -> Self {
        DrainError::Fault(value)
    }
}

pub fn price_rule(trigger: &Trigger) -> Option<PriceRule> {
    match trigger {
        Trigger::PriceVariation {
            mint,
            mode,
            factor,
            duration_ms,
        } => Some(PriceRule {
            scope: if mint.is_some() {
                RuleScope::Token
            } else {
                RuleScope::Global
            },
            mint: mint.clone(),
            mode: *mode,
            factor: *factor,
            duration_ms: *duration_ms as i64,
        }),
        _ => None,
    }
}

/// Changing the rule changes the lease: Rust refuses a new rule under a live lease.
pub fn lease_id(account: &str, program: &str, name: &str, rule: &PriceRule) -> String {
    let text = serde_json::to_string(&(account, program, name, rule)).unwrap_or_default();
    format!("fn_{}", sha256_hex(text.as_bytes()))
}

pub fn subscription_key(account: &str, program: &str, name: &str) -> String {
    [account, program, name].join("\0")
}

#[derive(Clone, Debug)]
pub struct LeaseCandidate {
    pub account: String,
    pub program: String,
    pub name: String,
    pub rule: PriceRule,
}

/// The lease of one subscription: its id and the rule Rust holds under it.
#[derive(Clone, Debug, PartialEq)]
pub struct PlannedLease {
    pub id: String,
    pub rule: PriceRule,
}

#[derive(Clone, Debug, Default)]
pub struct LeasePlan {
    pub desired: BTreeMap<String, PriceRule>,
    /// Rejected locally, without reaching Rust.
    pub refused: BTreeMap<String, String>,
    /// Every candidate's lease, desired or refused, by [`subscription_key`].
    pub leases: HashMap<String, PlannedLease>,
}

/// Rust shares its rules and leases with WebSocket clients, so each account
/// gets a bounded share, assigned deterministically.
pub fn plan_leases(candidates: &[LeaseCandidate], max_per_account: u32) -> LeasePlan {
    let mut plan = LeasePlan::default();
    let mut counts: HashMap<&str, u32> = HashMap::new();
    let key = |c: &LeaseCandidate| subscription_key(&c.account, &c.program, &c.name);
    let mut sorted: Vec<&LeaseCandidate> = candidates.iter().collect();
    sorted.sort_by_key(|c| key(c));
    for c in sorted {
        let lease = PlannedLease {
            id: lease_id(&c.account, &c.program, &c.name, &c.rule),
            rule: c.rule.clone(),
        };
        let count = counts.entry(&c.account).or_insert(0);
        if *count < max_per_account {
            plan.desired.insert(lease.id.clone(), lease.rule.clone());
        } else {
            plan.refused
                .insert(lease.id.clone(), "price_subscription_limit".into());
        }
        *count += 1;
        plan.leases.insert(key(c), lease);
    }
    plan
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
enum LeaseState {
    /// Sent to Rust without a usable answer yet; it may exist there.
    Pending,
    Bound {
        binding: PriceBinding,
        expires: i64,
        /// Set when the lease was (re)acquired; cleared once a delivery reporting it commits.
        recovered: bool,
    },
    /// Never delivers. `local` leases were refused by [`plan_leases`]: Rust
    /// never saw them, so there is nothing to release.
    Unavailable { reason: String, local: bool },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Entry {
    state: LeaseState,
    /// Last status reported. Survives state transitions on purpose: statuses
    /// report changes, so a rebind to the same status is silent.
    #[serde(default)]
    announced: Option<Value>,
    /// Bumped by every state change (stands for v1's object identity).
    #[serde(skip)]
    generation: u64,
}

/// The lease state a delivery consumes once it commits.
#[derive(Debug)]
pub struct PriceAck {
    id: String,
    /// The status reported, if it was new.
    status: Option<Value>,
    /// Generation of the bound state read, whose recovery gap was delivered.
    bound: Option<u64>,
}

impl PriceAck {
    pub fn apply(&self, leases: &mut PriceLeases) {
        let Some(entry) = leases.entries.get_mut(&self.id) else {
            return;
        };
        // A renewal since the read replaced the state and re-flags it.
        if let (Some(generation), LeaseState::Bound { recovered, .. }) =
            (self.bound, &mut entry.state)
            && entry.generation == generation
        {
            *recovered = false;
        }
        if let Some(status) = &self.status {
            entry.announced = Some(status.clone());
        }
    }
}

/// The events drained from the bound Rust instance, and the rule statuses of the last page.
#[derive(Clone, Debug, Default)]
pub struct PriceDrain {
    pub cursor: i64,
    pub events: Vec<Value>,
    pub rules: Vec<Value>,
}

/// Reads the price buffer for one lease: pages pinned to the bound Rust
/// instance, and the events a page item means for the lease's rule.
#[derive(Clone)]
pub struct PriceSource {
    upstream: Arc<dyn Upstream>,
    rule: PriceRule,
    rule_id: String,
    instance: String,
}

impl PriceSource {
    pub async fn page(&self, after: i64, limit: u32) -> Result<PricePage, DrainError> {
        // Only this rule's status: a page with every rule grows with all users.
        let page = self
            .upstream
            .price_events(after, limit, Some(&self.rule_id))
            .await?;
        if page.instance != self.instance {
            return Err(DrainError::InstanceChanged);
        }
        Ok(page)
    }

    pub fn classify(&self, item: &PriceItem) -> Vec<Value> {
        match item {
            PriceItem::Signal {
                rule,
                invalidated,
                raw,
                ..
            } => {
                // Invalidated signals advance the cursor but are never delivered.
                if *invalidated || *rule != self.rule {
                    return vec![];
                }
                let mut signal = raw.clone();
                if let Some(object) = signal.as_object_mut() {
                    object.remove("type");
                    object.remove("invalidated");
                }
                vec![json!({"kind": "priceVariation", "signal": signal})]
            }
            PriceItem::CoverageGap {
                publish_seq,
                mint,
                coverage_since_ms,
                reason,
            } => {
                if self.rule.mint.as_ref().is_some_and(|m| m != mint) {
                    return vec![];
                }
                vec![json!({
                    "kind": "gap",
                    "reason": "price_coverage",
                    "after": publish_seq - 1,
                    "mint": mint,
                    "coverageSinceMs": coverage_since_ms,
                    "cause": reason,
                })]
            }
        }
    }
}

enum Prepared {
    Bound {
        binding: PriceBinding,
        generation: u64,
        cursor: i64,
        preamble: Vec<Value>,
    },
    Unavailable(String),
    Unknown,
}

/// Owns the Rust price leases of every active hosted subscription.
pub struct PriceLeases {
    upstream: Arc<dyn Upstream>,
    entries: HashMap<String, Entry>,
    renew_at: i64,
    generation: u64,
}

impl PriceLeases {
    pub fn new(upstream: Arc<dyn Upstream>) -> PriceLeases {
        PriceLeases {
            upstream,
            entries: HashMap::new(),
            renew_at: 0,
            generation: 0,
        }
    }

    /// Restores persisted entries ([`Self::snapshot`]); unreadable rows are dropped.
    pub fn load(upstream: Arc<dyn Upstream>, rows: Vec<(String, Value)>) -> PriceLeases {
        let mut leases = PriceLeases::new(upstream);
        for (id, body) in rows {
            if let Ok(mut entry) = serde_json::from_value::<Entry>(body) {
                leases.generation += 1;
                entry.generation = leases.generation;
                leases.entries.insert(id, entry);
            }
        }
        leases
    }

    /// The entries to persist.
    pub fn snapshot(&self) -> Vec<(String, Value)> {
        let mut rows: Vec<(String, Value)> = self
            .entries
            .iter()
            .map(|(id, e)| (id.clone(), serde_json::to_value(e).unwrap_or(Value::Null)))
            .collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    }

    /// Releases dropped leases, then renews every desired lease when due. Never fails.
    pub async fn sync(&mut self, plan: &LeasePlan, now: i64) {
        self.release(plan).await;
        self.renew(&plan.desired, now).await;
    }

    async fn release(&mut self, plan: &LeasePlan) {
        let dropped: Vec<String> = self
            .entries
            .keys()
            .filter(|id| !plan.desired.contains_key(*id) && !plan.refused.contains_key(*id))
            .cloned()
            .collect();
        let mut released = Vec::new();
        for id in dropped {
            if let Some(entry) = self.entries.remove(&id)
                && !matches!(entry.state, LeaseState::Unavailable { local: true, .. })
            {
                released.push(id);
            }
        }
        for (id, reason) in &plan.refused {
            self.set(
                id,
                LeaseState::Unavailable {
                    reason: reason.clone(),
                    local: true,
                },
            );
        }
        // Lease expiry covers a failed release.
        for chunk in released.chunks(BATCH) {
            let _ = self.upstream.release_price_leases(chunk).await;
        }
    }

    async fn renew(&mut self, desired: &BTreeMap<String, PriceRule>, now: i64) {
        let unbound = desired.keys().any(|id| {
            matches!(
                self.entries.get(id).map(|e| &e.state),
                None | Some(LeaseState::Pending)
            )
        });
        if desired.is_empty() || (now < self.renew_at && !unbound) {
            return;
        }
        self.renew_at = now + RETRY_MS;
        let mut complete = true;
        let all: Vec<(String, PriceRule)> = desired
            .iter()
            .map(|(id, r)| (id.clone(), r.clone()))
            .collect();
        for chunk in all.chunks(BATCH) {
            for (id, _) in chunk {
                if !self.entries.contains_key(id) {
                    self.set(id, LeaseState::Pending);
                }
            }
            let Ok(results) = self.upstream.renew_price_leases(chunk).await else {
                complete = false;
                continue;
            };
            for result in results {
                if !desired.contains_key(result.id()) {
                    continue;
                }
                match result {
                    LeaseResult::Refused { id, error } => self.set(
                        &id,
                        LeaseState::Unavailable {
                            // Rust codes are non-empty; guard the wire boundary anyway.
                            reason: if error.is_empty() {
                                "price_lease_failed".into()
                            } else {
                                error
                            },
                            local: false,
                        },
                    ),
                    LeaseResult::Bound { id, binding } => self.recover(&id, binding, now),
                }
            }
        }
        if complete {
            self.renew_at = now + RENEW_MS;
        }
    }

    /// Binds a renewed lease; one that was not held, or had expired, is flagged as recovered.
    fn recover(&mut self, id: &str, binding: PriceBinding, now: i64) {
        let recovered = match self.entries.get(id).map(|e| &e.state) {
            Some(LeaseState::Bound {
                recovered, expires, ..
            }) => *recovered || *expires <= now,
            _ => true,
        };
        self.set(
            id,
            LeaseState::Bound {
                binding,
                expires: now + LEASE_MS,
                recovered,
            },
        );
    }

    fn set(&mut self, id: &str, state: LeaseState) {
        self.generation += 1;
        let generation = self.generation;
        match self.entries.get_mut(id) {
            Some(entry) => {
                entry.state = state;
                entry.generation = generation;
            }
            None => {
                self.entries.insert(
                    id.to_string(),
                    Entry {
                        state,
                        announced: None,
                        generation,
                    },
                );
            }
        }
    }

    /// Delivers one subscription's pending price work: `read` drains events
    /// from the bound Rust instance through the [`PriceSource`], starting at
    /// the reconciled cursor. `None` when there is nothing to commit (unknown
    /// lease, unchanged status, or a Rust restart mid-read, which drops the
    /// binding so the next round rebinds). Delivering is read-only: the
    /// recovery gap and the reported status are consumed by the result's
    /// [`PriceAck`] once it commits.
    pub async fn deliver<F, Fut>(
        &mut self,
        lease: &PlannedLease,
        sub: &Progress,
        now: i64,
        read: F,
    ) -> Result<Option<Polled>, DrainError>
    where
        F: FnOnce(i64, PriceSource) -> Fut,
        Fut: Future<Output = Result<PriceDrain, DrainError>>,
    {
        match self.prepare(&lease.id, sub, now) {
            Prepared::Unknown => Ok(None),
            Prepared::Unavailable(reason) => {
                let status = json!({"state": "unavailable", "reason": reason});
                if !self.is_new_status(&lease.id, &status) {
                    return Ok(None);
                }
                Ok(Some(Polled {
                    progress: sub.clone(),
                    events: vec![json!({"kind": "priceStatus", "status": status})],
                    ack: Some(PriceAck {
                        id: lease.id.clone(),
                        status: Some(status),
                        bound: None,
                    }),
                }))
            }
            Prepared::Bound {
                binding,
                generation,
                cursor,
                preamble,
            } => {
                let source = PriceSource {
                    upstream: self.upstream.clone(),
                    rule: lease.rule.clone(),
                    rule_id: binding.rule_id.clone(),
                    instance: binding.instance.clone(),
                };
                let drained = match read(cursor, source).await {
                    Ok(drained) => drained,
                    Err(DrainError::InstanceChanged) => {
                        self.set(&lease.id, LeaseState::Pending);
                        self.renew_at = 0;
                        return Ok(None);
                    }
                    Err(error) => return Err(error),
                };
                let mut status = drained
                    .rules
                    .iter()
                    .find(|r| r["ruleId"].as_str() == Some(binding.rule_id.as_str()))
                    .cloned()
                    .unwrap_or_else(|| binding.status.clone());
                if let Some(object) = status.as_object_mut() {
                    object.remove("ruleId");
                    object.remove("rule");
                }
                let mut events = preamble;
                events.extend(drained.events);
                let fresh = self.is_new_status(&lease.id, &status);
                if fresh {
                    events.push(json!({"kind": "priceStatus", "status": status}));
                }
                Ok(Some(Polled {
                    progress: Progress {
                        cursor: drained.cursor,
                        next_at: now,
                        instance: Some(binding.instance.clone()),
                    },
                    events,
                    ack: Some(PriceAck {
                        id: lease.id.clone(),
                        status: fresh.then_some(status),
                        bound: Some(generation),
                    }),
                }))
            }
        }
    }

    /// Reconciles a subscription's cursor with the live binding. A cursor only
    /// means something within one Rust instance, so a new instance restarts at
    /// the binding and a recovered lease reports a gap.
    fn prepare(&self, id: &str, sub: &Progress, now: i64) -> Prepared {
        let Some(entry) = self.entries.get(id) else {
            return Prepared::Unknown;
        };
        let (binding, recovered) = match &entry.state {
            LeaseState::Unavailable { reason, .. } => return Prepared::Unavailable(reason.clone()),
            LeaseState::Pending => return Prepared::Unknown,
            LeaseState::Bound { expires, .. } if *expires <= now => {
                return Prepared::Unavailable("lease_expired".into());
            }
            LeaseState::Bound {
                binding, recovered, ..
            } => (binding, *recovered),
        };
        let mut preamble = Vec::new();
        let mut cursor = sub.cursor;
        if sub.instance.as_deref() != Some(binding.instance.as_str()) {
            if let Some(from) = &sub.instance {
                preamble.push(json!({
                    "kind": "gap",
                    "reason": "source_reset",
                    "after": cursor,
                    "fromInstance": from,
                    "toInstance": binding.instance,
                    "resumeAfter": binding.after_seq,
                }));
            }
            cursor = binding.after_seq;
        } else if recovered {
            // A new lease may have recreated the rule and lost its episodes or coverage.
            preamble.push(json!({"kind": "gap", "reason": "lease_recovery", "after": cursor}));
        }
        Prepared::Bound {
            binding: binding.clone(),
            generation: entry.generation,
            cursor,
            preamble,
        }
    }

    /// Whether `status` differs from the last announced one, whatever its key order.
    fn is_new_status(&self, id: &str, status: &Value) -> bool {
        match self.entries.get(id) {
            None => false,
            Some(entry) => entry.announced.as_ref() != Some(status),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::PriceMode;
    use crate::testing::FakeUpstream;

    fn global() -> PriceRule {
        PriceRule {
            scope: RuleScope::Global,
            mint: None,
            mode: PriceMode::Rise,
            factor: crate::model::PriceFactor::whole(2),
            duration_ms: 15000,
        }
    }

    fn candidate(account: &str, program: &str, name: &str) -> LeaseCandidate {
        LeaseCandidate {
            account: account.into(),
            program: program.into(),
            name: name.into(),
            rule: global(),
        }
    }

    fn sub(cursor: i64, instance: Option<&str>) -> Progress {
        Progress {
            cursor,
            next_at: 0,
            instance: instance.map(str::to_string),
        }
    }

    fn drained(
        cursor: i64,
        rules: Vec<Value>,
    ) -> impl FnOnce(i64, PriceSource) -> std::future::Ready<Result<PriceDrain, DrainError>> {
        move |_, _| {
            std::future::ready(Ok(PriceDrain {
                cursor,
                events: vec![],
                rules,
            }))
        }
    }

    fn never(_: i64, _: PriceSource) -> std::future::Ready<Result<PriceDrain, DrainError>> {
        panic!("unexpected drain")
    }

    #[test]
    fn lease_planning_caps_each_account_deterministically() {
        let plan = plan_leases(
            &[
                candidate("a", "p", "z"),
                candidate("b", "p", "x"),
                candidate("a", "p", "y"),
                candidate("a", "o", "w"),
            ],
            2,
        );
        assert_eq!(plan.desired.len(), 3);
        assert_eq!(plan.refused.len(), 1);
        let refused = plan_leases(&[candidate("a", "p", "z")], 0);
        assert_eq!(
            refused.refused.keys().collect::<Vec<_>>(),
            plan.refused.keys().collect::<Vec<_>>()
        );
    }

    #[test]
    fn same_rule_compares_every_field_and_ignores_key_order() {
        let mint = "So11111111111111111111111111111111111111112";
        let token = PriceRule {
            scope: RuleScope::Token,
            mint: Some(mint.into()),
            ..global()
        };
        let reordered: PriceRule = serde_json::from_value(json!({
            "durationMs": 15000, "factor": 2, "mint": mint, "mode": "rise", "scope": "token"
        }))
        .unwrap();
        assert_eq!(token, reordered);
        assert_ne!(
            token,
            PriceRule {
                mint: Some("11111111111111111111111111111111".into()),
                ..token.clone()
            }
        );
        assert_ne!(global(), token);
        assert_ne!(
            global(),
            PriceRule {
                mode: PriceMode::Fall,
                ..global()
            }
        );
    }

    #[tokio::test]
    async fn lease_delivery_is_tagged_and_status_ignores_key_order() {
        let fake = FakeUpstream::new();
        let mut leases = PriceLeases::new(fake.clone());
        let s = sub(0, None);
        let unknown = PlannedLease {
            id: "x".into(),
            rule: global(),
        };
        assert!(
            leases
                .deliver(&unknown, &s, 0, never)
                .await
                .unwrap()
                .is_none()
        );

        let plan = plan_leases(&[candidate("a", "p", "n")], 0);
        leases.sync(&plan, 0).await;
        let refused = plan.leases.values().next().unwrap().clone();
        assert_eq!(plan.refused.keys().collect::<Vec<_>>(), vec![&refused.id]);
        let unavailable = vec![json!({
            "kind": "priceStatus",
            "status": {"state": "unavailable", "reason": "price_subscription_limit"}
        })];
        let attempt = leases
            .deliver(&refused, &s, 0, never)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(attempt.events, unavailable);
        // An uncommitted status is reported again.
        let again = leases
            .deliver(&refused, &s, 0, never)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(again.events, unavailable);
        attempt.ack.unwrap().apply(&mut leases);
        assert!(
            leases
                .deliver(&refused, &s, 0, never)
                .await
                .unwrap()
                .is_none()
        );
        assert!(fake.state().released.is_empty());
        leases.sync(&LeasePlan::default(), 1).await;
        assert!(
            fake.state().released.is_empty(),
            "locally refused entries are never released"
        );

        let bound = plan_leases(&[candidate("a", "p", "m")], 1)
            .leases
            .into_values()
            .next()
            .unwrap();
        assert_eq!(bound.rule, global());
        let desired = BTreeMap::from([(bound.id.clone(), bound.rule.clone())]);
        leases
            .sync(
                &LeasePlan {
                    desired,
                    ..Default::default()
                },
                2,
            )
            .await;
        // Only changed statuses are reported, whatever their key order.
        let mut count = async |status: Value| {
            let mut rule = json!({"ruleId": "1"});
            for (k, v) in status.as_object().unwrap() {
                rule[k] = v.clone();
            }
            let polled = leases
                .deliver(&bound, &s, 2, drained(0, vec![rule]))
                .await
                .unwrap()
                .unwrap();
            let n = polled.events.len();
            polled.ack.unwrap().apply(&mut leases);
            n
        };
        assert_eq!(
            count(json!({"state": "ready", "a": 1, "b": [1, {"c": 2, "d": 3}]})).await,
            1
        );
        assert_eq!(
            count(json!({"b": [1, {"d": 3, "c": 2}], "a": 1, "state": "ready"})).await,
            0
        );
        assert_eq!(
            count(json!({"state": "ready", "a": 2, "b": [1, {"c": 2, "d": 3}]})).await,
            1
        );
    }

    #[tokio::test]
    async fn a_recovered_lease_reports_its_gap_until_a_delivery_commits() {
        let fake = FakeUpstream::new();
        let mut leases = PriceLeases::new(fake.clone());
        let plan = plan_leases(&[candidate("a", "p", "n")], 1);
        let lease = plan.leases.values().next().unwrap().clone();
        leases.sync(&plan, 0).await;
        // Same Rust instance as the binding, so only the recovery gap applies.
        let s = sub(7, Some("a"));
        let gap = json!({"kind": "gap", "reason": "lease_recovery", "after": 7});
        let ready = || vec![json!({"ruleId": "1", "state": "ready"})];

        // A failed drain commits nothing: the gap must survive it.
        let failed = leases
            .deliver(&lease, &s, 1, |_, _| async {
                Err(DrainError::Fault(crate::error::fault(
                    crate::error::Kind::Infrastructure,
                    "upstream down",
                )))
            })
            .await;
        assert!(matches!(failed, Err(DrainError::Fault(f)) if f.code() == "upstream down"));

        // So must a Rust restart between the binding and the page read.
        fake.state().price_instance = "b".into();
        let restarted = leases
            .deliver(&lease, &s, 1, |_, source| async move {
                source.page(7, 1).await?;
                Ok(PriceDrain {
                    cursor: 7,
                    ..Default::default()
                })
            })
            .await
            .unwrap();
        assert!(restarted.is_none(), "restart mid-read yields nothing");
        fake.state().price_instance = "a".into();
        leases.sync(&plan, 2).await;

        let first = leases
            .deliver(&lease, &s, 3, drained(8, ready()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.events[0], gap);
        // Delivered but never committed: still owed.
        let retry = leases
            .deliver(&lease, &s, 3, drained(8, ready()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retry.events[0], gap);
        retry.ack.unwrap().apply(&mut leases);
        let after = leases
            .deliver(&lease, &sub(8, Some("a")), 4, drained(9, ready()))
            .await
            .unwrap()
            .unwrap();
        assert!(
            !after.events.iter().any(|e| e["kind"] == "gap"),
            "a committed delivery consumes the gap"
        );
    }

    #[tokio::test]
    async fn persisted_live_leases_are_not_recovered_after_a_restart() {
        let fake = FakeUpstream::new();
        let plan = plan_leases(&[candidate("a", "p", "n")], 1);
        let lease = plan.leases.values().next().unwrap().clone();
        let s = sub(0, Some("a"));
        let ready = || vec![json!({"ruleId": "1", "state": "ready"})];
        let mut leases = PriceLeases::new(fake.clone());
        leases.sync(&plan, 0).await;
        let polled = leases
            .deliver(&lease, &s, 1, drained(0, ready()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(polled.events[0]["reason"], "lease_recovery");
        polled.ack.unwrap().apply(&mut leases);
        let rows = leases.snapshot();

        // Restart within the lease lifetime: renewed silently, status not re-announced.
        let mut restarted = PriceLeases::load(fake.clone(), rows.clone());
        restarted.sync(&plan, 10_000).await;
        assert!(
            restarted
                .deliver(&lease, &s, 10_001, drained(0, ready()))
                .await
                .unwrap()
                .unwrap()
                .events
                .is_empty()
        );

        // Restart after expiry: the lease may have been recreated, so the gap is reported.
        let mut late = PriceLeases::load(fake.clone(), rows);
        late.sync(&plan, LEASE_MS + 5).await;
        let events = late
            .deliver(&lease, &s, LEASE_MS + 6, drained(0, ready()))
            .await
            .unwrap()
            .unwrap()
            .events;
        assert_eq!(events[0]["reason"], "lease_recovery");
    }
}
