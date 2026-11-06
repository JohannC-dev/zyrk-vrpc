use crate::serve::query::HOUR;
use std::collections::HashMap;

pub(super) struct Coverage {
    pub since: i64,
    pub epoch: u64,
    pub reason: &'static str,
    pub paused_until: i64,
    pub resets: u64,
    mints: HashMap<String, i64>,
    times: Vec<i64>,
}
impl Coverage {
    pub fn new(now: i64) -> Self {
        Self {
            since: now,
            epoch: 0,
            reason: "startup",
            paused_until: 0,
            resets: 0,
            mints: HashMap::new(),
            times: vec![],
        }
    }
    pub fn reset(&mut self, now: i64, reason: &'static str) {
        self.since = now;
        self.reason = reason;
        self.epoch += 1;
        self.resets += 1;
        self.mints.clear();
        self.times.clear();
    }
    pub fn record(&mut self, mint: &str, now: i64, reason: &'static str) -> bool {
        if !self.mints.contains_key(mint) && self.mints.len() >= 20_000 {
            return false;
        }
        if let Some(old) = self.mints.insert(mint.to_owned(), now) {
            let i = self.times.binary_search(&old).unwrap();
            self.times.remove(i);
        }
        let i = self.times.partition_point(|t| *t <= now);
        self.times.insert(i, now);
        self.reason = reason;
        self.epoch += 1;
        self.resets += 1;
        true
    }
    pub fn since(&self, mint: Option<&str>) -> i64 {
        self.since
            .max(mint.and_then(|m| self.mints.get(m)).copied().unwrap_or(0))
    }
    // One lookup for a token, one binary search for a global rule, independent of rule count.
    pub fn warming(&self, mint: Option<&str>, now: i64, duration: i64) -> usize {
        match mint {
            Some(m) => usize::from(self.mints.get(m).is_some_and(|t| now - *t < duration)),
            None => self.times.len() - self.times.partition_point(|t| *t <= now - duration),
        }
    }
    pub fn expire(&mut self, now: i64, lag: i64) {
        let cutoff = now - HOUR - lag;
        self.mints.retain(|_, t| *t >= cutoff);
        let end = self.times.partition_point(|t| *t < cutoff);
        self.times.drain(..end);
    }
    pub fn len(&self) -> usize {
        self.mints.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn indexed_counts_match_scan_at_capacity_after_replacement_and_expiry() {
        let mut c = Coverage::new(0);
        for i in 0..20_000 {
            assert!(c.record(&i.to_string(), i % 1234, "source_gap"));
        }
        assert!(!c.record("overflow", 0, "source_gap"));
        for i in (0..20_000).step_by(7) {
            assert!(c.record(&i.to_string(), 2000, "source_gap"));
        }
        for now in [2000, HOUR + 30_001, HOUR + 32_001] {
            c.expire(now, 30_000);
            for d in 1..=128 {
                let duration = d * 100;
                let expected = c.mints.values().filter(|&&t| now - t < duration).count();
                assert_eq!(c.warming(None, now, duration), expected);
                for mint in ["0", "1", "missing"] {
                    assert_eq!(
                        c.warming(Some(mint), now, duration),
                        usize::from(c.mints.get(mint).is_some_and(|&t| now - t < duration))
                    );
                }
            }
        }
        c.reset(10, "source_gap");
        assert_eq!(c.warming(None, 10, 15_000), 0);
    }
}
