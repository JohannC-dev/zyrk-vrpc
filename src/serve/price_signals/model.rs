//! Price arithmetic and episodes: no leases, delivery queues, JSON values or clocks.
use super::registry::{Registry, RuleSpec};
use crate::serve::{ops::Op, query::HOUR};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Rise,
    Fall,
    Both,
}
impl Mode {
    fn directions(self) -> [bool; 2] {
        [self != Self::Fall, self != Self::Rise]
    }
}
#[derive(Clone, Debug, Hash, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SeriesKey {
    pub mint: String,
    pub pool: String,
    pub protocol: String,
    pub decimals: u8,
    pub quote_decimals: u8,
}
impl SeriesKey {
    pub fn of(op: &Op) -> Self {
        Self {
            mint: op.mint.clone(),
            pool: if op.protocol == "pump" && op.pool_id == "pump" {
                format!("pump:{}", op.mint)
            } else {
                op.pool_id.clone()
            },
            protocol: op.protocol.clone(),
            decimals: op.decimals,
            quote_decimals: op.quote_decimals,
        }
    }
}
#[derive(Clone, Copy, Debug)]
pub(super) struct Point {
    pub time: i64,
    pub quote: u64,
    pub token: u64,
    pub seq: i64,
}
#[derive(Clone, Copy, Debug)]
pub(super) struct Proof {
    pub start: Point,
    pub end: Point,
}
#[derive(Default)]
pub(super) struct Episode {
    pub best: [Option<Proof>; 2],
    pub active: bool,
}
impl Episode {
    fn satisfied(&self, mode: Mode) -> bool {
        mode.directions()
            .iter()
            .enumerate()
            .all(|(i, wanted)| !wanted || self.best[i].is_some())
    }
    pub fn expire(&mut self, time: i64, duration: i64, mode: Mode) {
        for p in &mut self.best {
            if p.is_some_and(|p| p.start.time < time - duration) {
                *p = None;
            }
        }
        self.active &= self.satisfied(mode);
    }
    fn observe(
        &mut self,
        rule: &RuleSpec,
        proofs: [Option<Proof>; 2],
        time: i64,
        since: i64,
    ) -> Option<[Option<Proof>; 2]> {
        self.expire(time, rule.duration_ms, rule.mode);
        let old = self.active;
        for (dir, wanted) in rule.mode.directions().into_iter().enumerate() {
            let new = proofs[dir].filter(|p| {
                wanted && p.end.time - p.start.time <= rule.duration_ms && p.start.time >= since
            });
            if rule.mode == Mode::Both {
                if let Some(p) = new {
                    if self.best[dir].is_none_or(|old| p.start.time > old.start.time) {
                        self.best[dir] = Some(p);
                    }
                }
            } else {
                self.best[dir] = new;
            }
        }
        self.active = self.satisfied(rule.mode);
        (self.active && !old && time - since >= rule.duration_ms).then_some(self.best)
    }
}
pub(super) struct Match {
    pub rule: u64,
    pub spec: RuleSpec,
    pub legs: [Option<Proof>; 2],
    pub since: i64,
}
pub(super) struct Calculation {
    pub matches: Vec<Match>,
    pub searches: u64,
    pub over_budget: bool,
}
pub(super) struct Series {
    low: VecDeque<Point>,
    high: VecDeque<Point>,
    pub episodes: HashMap<u64, Episode>,
    since: i64,
    last_time: i64,
    last_seen: i64,
}
impl Series {
    fn new(time: i64, now: i64, since: i64) -> Self {
        Self {
            low: VecDeque::new(),
            high: VecDeque::new(),
            episodes: HashMap::new(),
            since,
            last_time: time,
            last_seen: now,
        }
    }
    fn expire(&mut self, time: i64) {
        for q in [&mut self.low, &mut self.high] {
            while q.front().is_some_and(|p| p.time < time - HOUR) {
                q.pop_front();
            }
        }
    }
    fn bytes(&self, key: &SeriesKey) -> usize {
        std::mem::size_of::<Self>()
            + std::mem::size_of::<SeriesKey>()
            + 64
            + key.mint.capacity()
            + key.pool.capacity()
            + key.protocol.capacity()
            + (self.low.capacity() + self.high.capacity()) * std::mem::size_of::<Point>()
            + self.episodes.capacity() * (std::mem::size_of::<(u64, Episode)>() + 16)
    }
    fn advance(
        &mut self,
        key: &SeriesKey,
        point: Point,
        now: i64,
        rules: &Registry,
    ) -> Calculation {
        self.expire(point.time);
        self.last_time = point.time;
        self.last_seen = now;
        let applicable: Vec<_> = rules
            .rules
            .iter()
            .filter(|(_, r)| r.expires > now && r.spec.applies(&key.mint))
            .collect();
        let mut wanted = [[false; 10]; 2];
        for (_, r) in &applicable {
            for (dir, yes) in r.spec.mode.directions().into_iter().enumerate() {
                wanted[dir][(r.spec.factor - 2) as usize] |= yes;
            }
        }
        let mut proofs = [[None; 10]; 2];
        let mut searches = 0;
        for (dir, q) in [&self.low, &self.high].into_iter().enumerate() {
            for f in 0..10 {
                if wanted[dir][f] {
                    searches += 1;
                    proofs[dir][f] = latest(q, point, f as u8 + 2, dir == 0);
                }
            }
        }
        let mut matches = vec![];
        for (&id, r) in applicable {
            let f = (r.spec.factor - 2) as usize;
            let since = r.since.max(self.since);
            if let Some(legs) = self.episodes.entry(id).or_default().observe(
                &r.spec,
                [proofs[0][f], proofs[1][f]],
                point.time,
                since,
            ) {
                matches.push(Match {
                    rule: id,
                    spec: r.spec.clone(),
                    legs,
                    since,
                });
            }
        }
        for (q, low) in [(&mut self.low, true), (&mut self.high, false)] {
            while q.back().is_some_and(|p| {
                if low {
                    price_ge(*p, point)
                } else {
                    price_ge(point, *p)
                }
            }) {
                q.pop_back();
            }
            q.push_back(point);
        }
        Calculation {
            matches,
            searches,
            over_budget: self.low.capacity() + self.high.capacity() > 16_384,
        }
    }
}
#[derive(Default)]
pub(super) struct SeriesStore {
    entries: HashMap<SeriesKey, Series>,
    pub bytes: usize,
    pub episodes: usize,
}
impl SeriesStore {
    pub fn clear(&mut self) {
        *self = Self::default();
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    #[cfg(test)]
    pub fn values(&self) -> impl Iterator<Item = &Series> {
        self.entries.values()
    }
    pub fn record_time(&mut self, key: &SeriesKey, time: i64) -> bool {
        if let Some(s) = self.entries.get_mut(key) {
            if time < s.last_time {
                return false;
            }
            s.last_time = time;
        }
        true
    }
    pub fn advance(
        &mut self,
        key: SeriesKey,
        point: Point,
        now: i64,
        since: i64,
        rules: &Registry,
    ) -> Option<Calculation> {
        if !self.entries.contains_key(&key) && self.entries.len() >= 20_000 {
            return None;
        }
        let existing = self.entries.get(&key);
        let old_bytes = existing.map_or(0, |s| s.bytes(&key));
        let old_states = existing.map_or(0, |s| s.episodes.len());
        let s = self
            .entries
            .entry(key.clone())
            .or_insert_with(|| Series::new(point.time, now, since));
        let mut result = s.advance(&key, point, now, rules);
        self.bytes = self.bytes - old_bytes + s.bytes(&key);
        self.episodes = self.episodes - old_states + s.episodes.len();
        result.over_budget |= self.bytes > (64 << 20) || self.episodes > 200_000;
        Some(result)
    }
    fn retain(&mut self, mut keep: impl FnMut(&SeriesKey, &mut Series) -> bool) {
        self.bytes = 0;
        self.episodes = 0;
        self.entries.retain(|k, s| {
            if !keep(k, s) {
                return false;
            }
            self.bytes += s.bytes(k);
            self.episodes += s.episodes.len();
            true
        });
    }
    pub fn remove_mint(&mut self, mint: &str) {
        self.retain(|k, _| k.mint != mint);
    }
    pub fn maintain(&mut self, now: i64, lag: i64, rules: &Registry) {
        self.retain(|k, s| {
            if now - s.last_seen > HOUR + lag || !rules.applies(&k.mint, now) {
                return false;
            }
            s.expire(now.saturating_sub(lag));
            s.episodes.retain(|id, e| {
                if let Some(r) = rules.rules.get(id) {
                    e.expire(now.saturating_sub(lag), r.spec.duration_ms, r.spec.mode);
                    true
                } else {
                    false
                }
            });
            true
        });
    }
}
fn price_ge(a: Point, b: Point) -> bool {
    a.quote as u128 * b.token as u128 >= b.quote as u128 * a.token as u128
}
pub(super) fn qualifies(a: Point, b: Point, f: u8, up: bool) -> bool {
    let (lhs, rhs) = if up {
        (
            b.quote as u128 * a.token as u128,
            a.quote as u128 * b.token as u128,
        )
    } else {
        (
            a.quote as u128 * b.token as u128,
            b.quote as u128 * a.token as u128,
        )
    };
    lhs / rhs >= f as u128
}
fn latest(q: &VecDeque<Point>, end: Point, f: u8, up: bool) -> Option<Proof> {
    let (mut lo, mut hi) = (0, q.len());
    while lo < hi {
        let mid = (lo + hi) / 2;
        if qualifies(q[mid], end, f, up) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo.checked_sub(1).map(|i| Proof { start: q[i], end })
}
