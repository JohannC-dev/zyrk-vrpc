//! How a (re)declared subscription is stored (`subscriptions.ts`).
use crate::error::Result;
use crate::model::{Manifest, Program, StoredSubscription, Subscription};
use crate::store::Store;

/// Plans the subscription a (re)declaration produces. Cursors are reusable
/// only within the same source (market publications or price signals);
/// otherwise a market subscription starts at the market head.
pub struct SubscriptionPlan<'a> {
    old: Option<&'a StoredSubscription>,
    name: String,
    spec: Subscription,
    next_at: i64,
}

impl<'a> SubscriptionPlan<'a> {
    pub fn new(
        old: Option<&'a StoredSubscription>,
        name: &str,
        spec: Subscription,
        next_at: i64,
    ) -> Self {
        Self {
            old,
            name: name.to_string(),
            spec,
            next_at,
        }
    }

    fn reuse(&self) -> Option<&StoredSubscription> {
        self.old
            .filter(|old| old.spec.trigger.is_price() == self.spec.trigger.is_price())
    }

    /// Whether [`Self::build`] needs the current market head.
    pub fn needs_head(&self) -> bool {
        self.reuse().is_none() && !self.spec.trigger.is_price()
    }

    pub fn build(&self, head: i64) -> StoredSubscription {
        let reuse = self.reuse();
        let price = self.spec.trigger.is_price();
        StoredSubscription {
            spec: self.spec.clone(),
            name: self.name.clone(),
            cursor: match reuse {
                Some(old) => old.cursor,
                None if price => 0,
                None => head,
            },
            instance: reuse.and_then(|old| old.instance.clone()),
            next_at: self.next_at,
            paused: false,
            revision: String::new(),
        }
    }
}

/// Transaction body of a deployment: drops static subscriptions the new
/// manifest no longer declares, pauses those whose function disappeared and
/// (re)declares every static subscription of the manifest.
pub fn reconcile(
    store: &Store,
    account: &str,
    program: &str,
    manifest: &Manifest,
    previous: Option<&Program>,
    head: i64,
    now: i64,
) -> Result<()> {
    let existing = store.subscriptions(account, program)?;
    if let Some(previous) = previous {
        let prior = store.manifest(account, program, &previous.version)?;
        for name in prior.subscriptions.keys() {
            if !manifest.subscriptions.contains_key(name) {
                store.remove_subscription(account, program, name)?;
            }
        }
    }
    for old in &existing {
        if !manifest.has(&old.spec.function) {
            let mut paused = old.clone();
            paused.paused = true;
            store.put_subscription(account, program, &paused)?;
        }
    }
    for (name, spec) in &manifest.subscriptions {
        let old = existing.iter().find(|s| &s.name == name);
        let plan = SubscriptionPlan::new(
            old,
            name,
            spec.clone(),
            old.map(|o| o.next_at).unwrap_or(now),
        );
        store.put_subscription(account, program, &plan.build(head))?;
    }
    Ok(())
}
