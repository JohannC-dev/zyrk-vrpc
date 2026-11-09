//! Fair round-robin over per-owner queues (`roundRobin.ts`): each pick serves
//! the next owner after the last one served (sorted order, wrapping around),
//! taking that owner's first eligible item. The cursor persists across rounds.
use std::collections::BTreeMap;

#[derive(Debug, Default)]
pub struct RoundRobin {
    last: String,
}

impl RoundRobin {
    /// Removes and returns the next eligible item, or `None` when no owner has
    /// one. Owners with no eligible item are dropped from `queues` for the
    /// round, so eligibility may only shrink while a round lasts.
    pub fn next<T>(
        &mut self,
        queues: &mut BTreeMap<String, Vec<T>>,
        mut eligible: impl FnMut(&T) -> bool,
    ) -> Option<(String, T)> {
        loop {
            let owner = queues
                .range::<String, _>((
                    std::ops::Bound::Excluded(&self.last),
                    std::ops::Bound::Unbounded,
                ))
                .next()
                .or_else(|| queues.iter().next())
                .map(|(owner, _)| owner.clone())?;
            let queue = queues.get_mut(&owner).expect("owner");
            let Some(index) = queue.iter().position(&mut eligible) else {
                queues.remove(&owner);
                continue;
            };
            let item = queue.remove(index);
            if queue.is_empty() {
                queues.remove(&owner);
            }
            self.last = owner.clone();
            return Some((owner, item));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pick_all(
        rr: &mut RoundRobin,
        queues: &mut BTreeMap<String, Vec<&'static str>>,
        eligible: impl Fn(&&str) -> bool,
    ) -> Vec<&'static str> {
        let mut out = Vec::new();
        while let Some((_, item)) = rr.next(queues, &eligible) {
            out.push(item);
        }
        out
    }

    #[test]
    fn alternates_owners_in_sorted_order() {
        let mut queues = BTreeMap::from([
            ("b".to_string(), vec!["b1", "b2"]),
            ("a".to_string(), vec!["a1", "a2", "a3"]),
        ]);
        let out = pick_all(&mut RoundRobin::default(), &mut queues, |_| true);
        assert_eq!(out, ["a1", "b1", "a2", "b2", "a3"]);
        assert!(queues.is_empty());
    }

    #[test]
    fn resumes_after_the_last_owner_and_skips_ineligible_items() {
        let mut rr = RoundRobin::default();
        let mut first = BTreeMap::from([("b".to_string(), vec!["b1"])]);
        assert_eq!(
            rr.next(&mut first, |_| true).map(|(o, _)| o),
            Some("b".to_string())
        );
        let mut queues = BTreeMap::from([
            ("a".to_string(), vec!["a1"]),
            ("b".to_string(), vec!["b-blocked", "b2"]),
            ("c".to_string(), vec!["c-blocked"]),
        ]);
        let out = pick_all(&mut rr, &mut queues, |item| !item.ends_with("blocked"));
        assert_eq!(out, ["a1", "b2"]);
        assert!(
            queues.is_empty(),
            "owners with nothing eligible are dropped"
        );
    }
}
