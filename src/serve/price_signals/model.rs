//! Price arithmetic and episodes: no leases, delivery queues, JSON values or clocks.
use super::registry::{Factor, Registry, RuleSpec};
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
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Point {
    pub time: i64,
    pub quote: u64,
    pub token: u64,
    pub seq: i64,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Proof {
    pub start: Point,
    pub end: Point,
}
/// Episode of one rule on one series. Only non-idle episodes are stored.
pub(super) enum Episode {
    /// `rise` or `fall`: the start time of the proof that keeps it active.
    Single { start: Option<i64>, active: bool },
    /// `both`: the latest admissible proof in each direction.
    Both(Box<([Option<Proof>; 2], bool)>),
}
impl Episode {
    fn new(mode: Mode) -> Self {
        match mode {
            Mode::Both => Self::Both(Box::new(([None, None], false))),
            _ => Self::Single {
                start: None,
                active: false,
            },
        }
    }
    #[cfg(test)]
    pub fn active(&self) -> bool {
        match self {
            Self::Single { active, .. } => *active,
            Self::Both(b) => b.1,
        }
    }
    /// Equivalent to a fresh episode: nothing to remember.
    pub fn idle(&self) -> bool {
        match self {
            Self::Single { start, active } => start.is_none() && !active,
            Self::Both(b) => b.0 == [None, None] && !b.1,
        }
    }
    pub fn expire(&mut self, time: i64, duration: i64) {
        match self {
            Self::Single { start, active } => {
                if start.is_some_and(|s| s < time - duration) {
                    *start = None;
                }
                *active &= start.is_some();
            }
            Self::Both(b) => {
                for p in &mut b.0 {
                    if p.is_some_and(|p| p.start.time < time - duration) {
                        *p = None;
                    }
                }
                b.1 &= b.0[0].is_some() && b.0[1].is_some();
            }
        }
    }
    fn observe(
        &mut self,
        rule: &RuleSpec,
        proofs: [Option<Proof>; 2],
        time: i64,
        since: i64,
    ) -> Option<[Option<Proof>; 2]> {
        self.expire(time, rule.duration_ms);
        let admissible = |p: Option<Proof>| {
            p.filter(|p| p.end.time - p.start.time <= rule.duration_ms && p.start.time >= since)
        };
        let ready = time - since >= rule.duration_ms;
        match self {
            Self::Single { start, active } => {
                let dir = usize::from(rule.mode == Mode::Fall);
                let new = admissible(proofs[dir]);
                let old = *active;
                *start = new.map(|p| p.start.time);
                *active = new.is_some();
                let mut legs = [None, None];
                legs[dir] = new;
                (*active && !old && ready).then_some(legs)
            }
            Self::Both(b) => {
                let old = b.1;
                for (dir, p) in proofs.into_iter().enumerate() {
                    if let Some(p) = admissible(p)
                        && b.0[dir].is_none_or(|old| p.start.time > old.start.time)
                    {
                        b.0[dir] = Some(p);
                    }
                }
                b.1 = b.0[0].is_some() && b.0[1].is_some();
                (b.1 && !old && ready).then_some(b.0)
            }
        }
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
            + self
                .episodes
                .values()
                .filter(|e| matches!(e, Episode::Both(_)))
                .count()
                * std::mem::size_of::<([Option<Proof>; 2], bool)>()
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
            .applicable(&key.mint, now)
            .map(|(id, r)| (id, r, r.spec.mode.directions()))
            .collect();
        // One search per distinct (direction, factor), however many rules share it.
        let mut wanted: Vec<(usize, Factor)> = applicable
            .iter()
            .flat_map(|(_, r, dirs)| {
                (0..2)
                    .filter(|d| dirs[*d])
                    .map(|d| (d, r.spec.factor))
                    .collect::<Vec<_>>()
            })
            .collect();
        wanted.sort_unstable();
        wanted.dedup();
        let proofs: Vec<Option<Proof>> = wanted
            .iter()
            .map(|&(dir, f)| latest([&self.low, &self.high][dir], point, f, dir == 0))
            .collect();
        let searches = wanted.len() as u64;
        let proof =
            |dir: usize, f: Factor| wanted.binary_search(&(dir, f)).ok().and_then(|i| proofs[i]);
        let mut matches = vec![];
        for (id, r, dirs) in applicable {
            let f = r.spec.factor;
            let legs = [0, 1].map(|d| if dirs[d] { proof(d, f) } else { None });
            let since = r.since.max(self.since);
            let episode = self
                .episodes
                .entry(id)
                .or_insert_with(|| Episode::new(r.spec.mode));
            let found = episode.observe(&r.spec, legs, point.time, since);
            if episode.idle() {
                self.episodes.remove(&id);
            }
            if let Some(legs) = found {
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
/// Above either budget the engine pauses (`capacity_limited`).
pub(super) const MAX_STATE_BYTES: usize = 128 << 20;
pub(super) const MAX_EPISODES: usize = 1_000_000;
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
        result.over_budget |= self.bytes > MAX_STATE_BYTES || self.episodes > MAX_EPISODES;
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
                    e.expire(now.saturating_sub(lag), r.spec.duration_ms);
                    !e.idle()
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
/// `x * m` as a 256-bit `(high, low)` pair.
fn widen(x: u128, m: u32) -> (u128, u128) {
    let m = u128::from(m);
    let lo = (x as u64 as u128) * m;
    let hi = (x >> 64) * m;
    let (low, carry) = lo.overflowing_add(hi << 64);
    ((hi >> 64) + u128::from(carry), low)
}
/// Exact: `end / start >= f` for a rise, `start / end >= f` for a fall.
pub(super) fn qualifies(a: Point, b: Point, f: Factor, up: bool) -> bool {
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
    widen(lhs, Factor::SCALE) >= widen(rhs, f.0)
}
fn latest(q: &VecDeque<Point>, end: Point, f: Factor, up: bool) -> Option<Proof> {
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
