use super::{LEASE_MS, Mode};
use crate::serve::query::{HOUR, api_err};
use anyhow::Result;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};

/// Leases (WebSocket clients and hosted subscriptions together).
pub const MAX_LEASES: usize = 16_384;
/// Distinct rules over every token: each one is evaluated on every SOL trade.
pub const MAX_GLOBAL_RULES: usize = 128;
/// Distinct rules on one token, over all tokens: each touches its own token only.
pub const MAX_TOKEN_RULES: usize = 4_096;

/// A price factor in ten-thousandths: `2` is 20 000, `1.25` is 12 500.
/// Integers serialize as integers, so rules written before decimals keep their JSON.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Factor(pub u32);
impl Factor {
    pub const SCALE: u32 = 10_000;
    pub const MIN: Factor = Factor(10_100);
    pub const MAX: Factor = Factor(110_000);
    pub const fn whole(f: u32) -> Self {
        Self(f * Self::SCALE)
    }
    /// Exact decimal text: digits, optionally `.` and at most four decimals
    /// (trailing zeros beyond are accepted). No exponent, no sign.
    pub fn parse(text: &str) -> Option<Self> {
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        let fraction = fraction.trim_end_matches('0');
        if whole.is_empty()
            || whole.len() > 6
            || fraction.len() > 4
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
            || (text.contains('.') && text.ends_with('.'))
        {
            return None;
        }
        let mut units: u32 = whole.parse().ok()?;
        units *= Self::SCALE;
        let mut scale = Self::SCALE / 10;
        for b in fraction.bytes() {
            units += u32::from(b - b'0') * scale;
            scale /= 10;
        }
        Some(Self(units))
    }
}
impl Serialize for Factor {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if self.0.is_multiple_of(Self::SCALE) {
            s.serialize_u32(self.0 / Self::SCALE)
        } else {
            s.serialize_f64(f64::from(self.0) / f64::from(Self::SCALE))
        }
    }
}
impl<'de> Deserialize<'de> for Factor {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let n = serde_json::Number::deserialize(d)?;
        Self::parse(&n.to_string())
            .ok_or_else(|| serde::de::Error::custom("factor: at most four decimals"))
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuleSpec {
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mint: Option<String>,
    pub mode: Mode,
    pub factor: Factor,
    pub duration_ms: i64,
}
impl RuleSpec {
    pub(super) fn validate(&self) -> Result<()> {
        let address = self.mint.as_ref().is_some_and(|s| {
            s.len() <= 44 && bs58::decode(s).into_vec().is_ok_and(|b| b.len() == 32)
        });
        if !((self.scope == "global" && self.mint.is_none()) || (self.scope == "token" && address))
            || !(Factor::MIN..=Factor::MAX).contains(&self.factor)
            || !(15_000..=HOUR).contains(&self.duration_ms)
        {
            return Err(api_err(400, "invalid_price_rule", json!({})));
        }
        Ok(())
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
/// Rules are shared by every lease with the same spec, and indexed by token so
/// that a trade only visits the global rules and the rules of its own token.
#[derive(Default)]
pub(super) struct Registry {
    pub rules: BTreeMap<u64, Rule>,
    leases: HashMap<String, Lease>,
    by_spec: HashMap<RuleSpec, u64>,
    global: Vec<u64>,
    by_mint: HashMap<String, Vec<u64>>,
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
        if let Some(old) = self.leases.get(id)
            && old.expires > now
            && self.rules.get(&old.rule).is_some_and(|r| r.spec != spec)
        {
            return Err(api_err(409, "lease_rule_conflict", json!({})));
        }
        if !self.leases.contains_key(id) && self.leases.len() >= MAX_LEASES {
            return Err(api_err(429, "price_lease_limit", json!({})));
        }
        let existing = self
            .by_spec
            .get(&spec)
            .copied()
            .filter(|id| self.rules.get(id).is_some_and(|r| r.expires > now));
        let rule = if let Some(id) = existing {
            id
        } else {
            let (used, cap) = match spec.mint {
                None => (self.global.len(), MAX_GLOBAL_RULES),
                Some(_) => (self.rules.len() - self.global.len(), MAX_TOKEN_RULES),
            };
            if used >= cap {
                return Err(api_err(429, "price_rule_limit", json!({})));
            }
            self.next += 1;
            self.insert(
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
    fn insert(&mut self, id: u64, rule: Rule) {
        // An expired rule with the same spec may still be indexed until the next expiry.
        if let Some(old) = self.by_spec.insert(rule.spec.clone(), id) {
            self.rules.remove(&old);
            self.reindex();
        }
        match &rule.spec.mint {
            None => self.global.push(id),
            Some(m) => self.by_mint.entry(m.clone()).or_default().push(id),
        }
        self.rules.insert(id, rule);
    }
    fn reindex(&mut self) {
        self.global.clear();
        self.by_mint.clear();
        self.by_spec.clear();
        for (&id, r) in &self.rules {
            match &r.spec.mint {
                None => self.global.push(id),
                Some(m) => self.by_mint.entry(m.clone()).or_default().push(id),
            }
            self.by_spec.insert(r.spec.clone(), id);
        }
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
        let before = self.rules.len();
        self.rules.retain(|_, r| r.expires > now);
        if self.rules.len() != before {
            self.reindex();
        }
    }
    /// The live rules that see a trade of `mint`: global ones, then the token's own.
    pub fn applicable<'a>(
        &'a self,
        mint: &str,
        now: i64,
    ) -> impl Iterator<Item = (u64, &'a Rule)> + 'a {
        self.global
            .iter()
            .chain(self.by_mint.get(mint).into_iter().flatten())
            .filter_map(move |id| {
                self.rules
                    .get(id)
                    .filter(|r| r.expires > now)
                    .map(|r| (*id, r))
            })
    }
    pub fn applies(&self, mint: &str, now: i64) -> bool {
        self.applicable(mint, now).next().is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn factors_parse_exact_decimals_and_keep_integer_json() {
        for (text, units) in [
            ("2", 20_000),
            ("11", 110_000),
            ("1.01", 10_100),
            ("1.2", 12_000),
            ("1.1112", 11_112),
            ("1.25000", 12_500),
        ] {
            assert_eq!(Factor::parse(text), Some(Factor(units)), "{text}");
        }
        for bad in ["", ".5", "1.", "1.00001", "-2", "1e1", "2.5.1", "1234567"] {
            assert_eq!(Factor::parse(bad), None, "{bad}");
        }
        let spec: RuleSpec = serde_json::from_str(
            r#"{"scope":"global","mode":"rise","factor":1.25,"durationMs":15000}"#,
        )
        .unwrap();
        assert_eq!(spec.factor, Factor(12_500));
        assert!(
            serde_json::to_string(&spec)
                .unwrap()
                .contains(r#""factor":1.25"#)
        );
        let old: RuleSpec = serde_json::from_str(
            r#"{"scope":"global","mode":"rise","factor":3,"durationMs":15000}"#,
        )
        .unwrap();
        assert!(
            serde_json::to_string(&old)
                .unwrap()
                .contains(r#""factor":3,"#)
        );
        for f in ["1", "1.0099", "11.0001", "12"] {
            let mut s = old.clone();
            s.factor = Factor::parse(f).unwrap();
            assert!(s.validate().is_err(), "{f}");
        }
        assert!(
            serde_json::from_str::<RuleSpec>(
                r#"{"scope":"global","mode":"rise","factor":1.23456,"durationMs":15000}"#
            )
            .is_err()
        );
    }
    #[test]
    fn global_and_token_rules_have_separate_caps_and_indexes() {
        let mut r = Registry::default();
        let spec = |mint: Option<String>, units: u32| RuleSpec {
            scope: if mint.is_some() { "token" } else { "global" }.into(),
            mint,
            mode: Mode::Rise,
            factor: Factor(units),
            duration_ms: 15_000,
        };
        for i in 0..MAX_GLOBAL_RULES as u32 {
            r.upsert(&format!("g{i}"), spec(None, 10_100 + i), 0)
                .unwrap();
        }
        assert!(r.upsert("over", spec(None, 50_000), 0).is_err());
        let mint = "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E".to_string();
        let token = r.upsert("t", spec(Some(mint.clone()), 20_000), 0).unwrap();
        assert_eq!(r.applicable(&mint, 1).count(), MAX_GLOBAL_RULES + 1);
        assert_eq!(r.applicable("other", 1).count(), MAX_GLOBAL_RULES);
        assert_eq!(
            r.upsert("t2", spec(Some(mint.clone()), 20_000), 1).unwrap(),
            token
        );
        r.release("t");
        r.release("t2");
        r.expire(1);
        assert_eq!(r.applicable(&mint, 1).count(), MAX_GLOBAL_RULES);
        r.expire(LEASE_MS);
        assert!(!r.applies(&mint, LEASE_MS));
        assert!(r.by_spec.is_empty() && r.global.is_empty() && r.by_mint.is_empty());
    }
}
