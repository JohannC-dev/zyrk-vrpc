use super::{LEASE_MS, Mode};
use crate::serve::query::{HOUR, api_err};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuleSpec {
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mint: Option<String>,
    pub mode: Mode,
    pub factor: u8,
    pub duration_ms: i64,
}
impl RuleSpec {
    pub(super) fn validate(&self) -> Result<()> {
        let address = self.mint.as_ref().is_some_and(|s| {
            s.len() <= 44 && bs58::decode(s).into_vec().is_ok_and(|b| b.len() == 32)
        });
        if !((self.scope == "global" && self.mint.is_none()) || (self.scope == "token" && address))
            || !(2..=11).contains(&self.factor)
            || !(15_000..=HOUR).contains(&self.duration_ms)
        {
            return Err(api_err(400, "invalid_price_rule", json!({})));
        }
        Ok(())
    }
    pub(super) fn applies(&self, mint: &str) -> bool {
        self.mint.as_deref().is_none_or(|m| m == mint)
    }
}

pub(super) struct Rule {
    pub spec: RuleSpec,
    pub since: i64,
    pub expires: i64,
}
struct Lease {
    rule: u64,
    expires: i64,
}
#[derive(Default)]
pub(super) struct Registry {
    pub rules: BTreeMap<u64, Rule>,
    leases: HashMap<String, Lease>,
    pub next: u64,
}
impl Registry {
    pub fn upsert(&mut self, id: &str, spec: RuleSpec, now: i64) -> Result<u64> {
        spec.validate()?;
        if id.is_empty()
            || id.len() > 96
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(api_err(400, "invalid_lease", json!({})));
        }
        if let Some(old) = self.leases.get(id) {
            if old.expires > now && self.rules.get(&old.rule).is_some_and(|r| r.spec != spec) {
                return Err(api_err(409, "lease_rule_conflict", json!({})));
            }
        }
        if !self.leases.contains_key(id) && self.leases.len() >= 4096 {
            return Err(api_err(429, "price_lease_limit", json!({})));
        }
        let existing = self
            .rules
            .iter()
            .find(|(_, r)| r.spec == spec && r.expires > now)
            .map(|(&id, _)| id);
        let rule = if let Some(id) = existing {
            id
        } else {
            if self.rules.len() >= 128 {
                return Err(api_err(429, "price_rule_limit", json!({})));
            }
            self.next += 1;
            self.rules.insert(
                self.next,
                Rule {
                    spec,
                    since: now,
                    expires: now + LEASE_MS,
                },
            );
            self.next
        };
        self.leases.insert(
            id.to_owned(),
            Lease {
                rule,
                expires: now + LEASE_MS,
            },
        );
        self.rules.get_mut(&rule).unwrap().expires = now + LEASE_MS;
        Ok(rule)
    }
    pub fn release(&mut self, id: &str) {
        self.leases.remove(id);
    }
    pub fn len(&self) -> usize {
        self.leases.len()
    }
    pub fn expire(&mut self, now: i64) {
        self.leases.retain(|_, l| l.expires > now);
        for r in self.rules.values_mut() {
            r.expires = 0;
        }
        for l in self.leases.values() {
            if let Some(r) = self.rules.get_mut(&l.rule) {
                r.expires = r.expires.max(l.expires);
            }
        }
        self.rules.retain(|_, r| r.expires > now);
    }
    pub fn applies(&self, mint: &str, now: i64) -> bool {
        self.rules
            .values()
            .any(|r| r.expires > now && r.spec.applies(mint))
    }
}
