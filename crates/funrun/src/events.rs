//! Subscription polling (`events.ts`): market publications (`trade`,
//! `volume`, `poolEvent`), price signals (`priceVariation`) and `interval` triggers become
//! queued delivery jobs. The cursor and the work it implies commit in one
//! transaction; one delivery per subscription is pending at a time.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::error::{Error, log_event};
use crate::market_feed::{self, MarketFeed};
use crate::model::{
    Job, NewJob, Options, Program, Recovery, StoredSubscription, Trigger, random_id,
};
use crate::policy::check_queue;
use crate::pool_events::PoolFeed;
use crate::prices::{
    DrainError, LeaseCandidate, PlannedLease, Polled, PriceDrain, PriceLeases, PriceSource,
    Progress, plan_leases, price_rule, subscription_key,
};
use crate::store::Db;
use crate::upstream::{MarketEvent, Upstream};
use crate::windows::{self, VolumeWindows};

pub type Deploying = Arc<dyn Fn(&str, &str) -> bool + Send + Sync>;

pub struct Events {
    db: Arc<Db>,
    options: Arc<Options>,
    upstream: Arc<dyn Upstream>,
    deploying: Deploying,
    wake: Arc<tokio::sync::Notify>,
    /// Held for a whole round: an overlapping round is skipped, not queued.
    round: tokio::sync::Mutex<PriceLeases>,
    /// Shared by every `volume` subscription with a `windowMs`.
    windows: std::sync::Mutex<VolumeWindows>,
    /// Recent market publications, shared by every `trade` and `volume`
    /// subscription. Only a round (under `round`) touches it.
    market: std::sync::Mutex<MarketFeed>,
    /// The lease rows last read from or written to the store (`None`:
    /// unknown): a round whose snapshot is the same writes nothing.
    saved_leases: std::sync::Mutex<Option<Vec<(String, Value)>>>,
}

/// One page of the price signal buffer, already classified for the subscription.
struct Page {
    head_seq: i64,
    oldest_seq: i64,
    items: Vec<(i64, Vec<Value>)>,
    rules: Vec<Value>,
}

async fn price_page(source: &PriceSource, after: i64, limit: u32) -> Result<Page, DrainError> {
    let page = source.page(after, limit).await?;
    Ok(Page {
        head_seq: page.head_seq,
        oldest_seq: page.oldest_seq,
        items: page
            .items
            .iter()
            .map(|item| (item.publish_seq(), source.classify(item)))
            .collect(),
        rules: page.rules,
    })
}

/// Reports a gap after the cursor and moves the cursor to `to`.
fn gap_to(events: &mut Vec<Value>, cursor: &mut i64, reason: &str, to: i64, field: &str) {
    let mut gap = json!({"kind": "gap", "reason": reason, "after": *cursor});
    gap[field] = json!(to);
    events.push(gap);
    *cursor = to;
}

/// The deliveries of a run of market publications, in sequence order, for a
/// `trade`, `volume` or `poolEvent` trigger (`windows`: the shared index, for
/// a `volume` with `windowMs`; a run of trades whose window it does not cover
/// ends with one `window_not_observed` gap). Live polling and replays share it.
pub(crate) fn classify_page<P: Publication>(
    trigger: &Trigger,
    events: impl IntoIterator<Item = P>,
    windows: Option<&VolumeWindows>,
) -> Vec<(i64, Vec<Value>)> {
    let events = events.into_iter();
    let mut items: Vec<(i64, Vec<Value>)> = Vec::with_capacity(events.size_hint().0);
    let mut unobserved: Option<(i64, u64)> = None;
    for event in events {
        let seq = event.event().publish_seq;
        let out = match (trigger, trigger_kind(trigger), windows) {
            (
                Trigger::PoolEvent {
                    mint,
                    events: kinds,
                },
                _,
                _,
            ) => match event.event().pool_kind() {
                Some(kind)
                    if mint.as_deref().is_none_or(|m| m == event.event().mint())
                        && kinds.as_ref().is_none_or(|k| k.iter().any(|w| w == kind)) =>
                {
                    vec![tagged("poolEvent", "event", event.into_operation())]
                }
                _ => vec![],
            },
            (_, Some(_), Some(index)) => match windowed_volume(trigger, event.event(), index) {
                Windowed::Fire(after) => vec![fire_json(trigger, event.into_operation(), after)],
                Windowed::Nothing => vec![],
                Windowed::Quiet => {
                    if let Some(gap) = unobserved.take().and_then(|r| close_run(r, &items)) {
                        items.last_mut().expect("run item").1.push(gap);
                    }
                    vec![]
                }
                Windowed::NotObserved => {
                    let run = unobserved.get_or_insert((seq, 0));
                    run.1 += 1;
                    vec![]
                }
            },
            (_, Some(kind), None) if matches(trigger, event.event()) => {
                vec![tagged(kind, "operation", event.into_operation())]
            }
            _ => vec![],
        };
        if !out.is_empty()
            && let Some(gap) = unobserved.take().and_then(|r| close_run(r, &items))
        {
            items.last_mut().expect("run item").1.push(gap);
        }
        items.push((seq, out));
    }
    if let Some(gap) = unobserved.take().and_then(|r| close_run(r, &items)) {
        items.last_mut().expect("run item").1.push(gap);
    }
    items
}

/// A publication to classify: owned (moved into the delivery) or borrowed
/// from the shared feed (copied only when delivered).
pub(crate) trait Publication {
    fn event(&self) -> &MarketEvent;
    fn into_operation(self) -> Value;
}

impl Publication for MarketEvent {
    fn event(&self) -> &MarketEvent {
        self
    }
    fn into_operation(self) -> Value {
        MarketEvent::into_operation(self)
    }
}

impl Publication for &MarketEvent {
    fn event(&self) -> &MarketEvent {
        self
    }
    fn into_operation(self) -> Value {
        self.operation()
    }
}

/// Whether `event` brings `trigger` an event of its own (not a gap): what
/// `maxReplayEvents` and the delivery batch count. Same rules as [`classify_page`].
pub(crate) fn owns(
    trigger: &Trigger,
    event: &MarketEvent,
    windows: Option<&VolumeWindows>,
) -> bool {
    match (trigger_kind(trigger), windows) {
        (Some(_), Some(index)) => {
            matches!(windowed_volume(trigger, event, index), Windowed::Fire(_))
        }
        (Some(_), None) => matches(trigger, event),
        _ => false,
    }
}

/// `{"kind": kind, field: value}`, `value` moved (`json!` would copy it).
fn tagged(kind: &str, field: &str, value: Value) -> Value {
    let mut object = serde_json::Map::with_capacity(2);
    object.insert("kind".into(), kind.into());
    object.insert(field.into(), value);
    Value::Object(object)
}

fn trigger_kind(trigger: &Trigger) -> Option<&'static str> {
    match trigger {
        Trigger::Trade { .. } => Some("trade"),
        Trigger::Volume { .. } => Some("volume"),
        _ => None,
    }
}

fn matches(trigger: &Trigger, event: &MarketEvent) -> bool {
    // Pool events (and later kinds) share the publication: never a trade.
    if !event.is_trade() {
        return false;
    }
    match trigger {
        Trigger::Trade { mint, wallet } => {
            mint.as_deref().is_none_or(|m| m == event.mint())
                && wallet.as_deref().is_none_or(|w| Some(w) == event.trader())
        }
        Trigger::Volume {
            threshold_raw,
            mint,
            quote,
            window_ms: None,
        } => {
            if mint.as_deref().is_some_and(|m| m != event.mint())
                || quote.as_deref().is_some_and(|q| q != event.quote_mint())
                || !event.signal_eligible()
                || !event.since_creation_complete()
            {
                return false;
            }
            let Some(total) = event.cumulative_quote_raw_after() else {
                return false;
            };
            let Ok(threshold) = threshold_raw.parse::<u128>() else {
                return false;
            };
            let amount = event.quote_raw();
            // total - amount < threshold, without going negative.
            total < threshold.saturating_add(amount) && threshold <= total
        }
        _ => false,
    }
}

enum Windowed {
    /// Crosses the threshold: the window volume after the trade.
    Fire(u128),
    /// Not a trade this trigger looks at.
    Nothing,
    /// A matching trade, its window observed, below the threshold.
    Quiet,
    /// A matching trade whose window the shared index does not cover.
    NotObserved,
}

/// The `window_not_observed` gap of a run of unobserved trades `(first, n)`,
/// put on the last item read so far.
fn close_run((first, missed): (i64, u64), items: &[(i64, Vec<Value>)]) -> Option<Value> {
    let last = items.last()?.0;
    Some(json!({
        "kind": "gap", "reason": "window_not_observed",
        "after": first - 1, "resumeAfter": last, "missed": missed,
    }))
}

/// A `volume` trigger with `windowMs` fires on the trade that brings the
/// volume of `(t - windowMs, t]` from below the threshold to at least it. It
/// fires again only after the window volume fell back below the threshold
/// (older trades left the window) and a later trade crosses it again.
fn windowed_volume(trigger: &Trigger, event: &MarketEvent, index: &VolumeWindows) -> Windowed {
    let Trigger::Volume {
        threshold_raw,
        mint,
        quote,
        window_ms: Some(window),
    } = trigger
    else {
        return Windowed::Nothing;
    };
    if !event.is_trade()
        || mint.as_deref().is_some_and(|m| m != event.mint())
        || quote.as_deref().is_some_and(|q| q != event.quote_mint())
        || !event.signal_eligible()
    {
        return Windowed::Nothing;
    }
    let Ok(threshold) = threshold_raw.parse::<u128>() else {
        return Windowed::Nothing;
    };
    let Some(w) = index.lookup(event, *window as i64) else {
        return Windowed::NotObserved;
    };
    if w.before < threshold && threshold <= w.after {
        Windowed::Fire(w.after)
    } else {
        Windowed::Quiet
    }
}

fn fire_json(trigger: &Trigger, operation: Value, after: u128) -> Value {
    let window = match trigger {
        Trigger::Volume { window_ms, .. } => *window_ms,
        _ => None,
    };
    json!({
        "kind": "volume",
        "operation": operation,
        "windowMs": window,
        "windowQuoteRaw": after.to_string(),
    })
}

struct Active {
    program: Program,
    sub: StoredSubscription,
    deploying: bool,
}

impl Events {
    pub fn new(
        db: Arc<Db>,
        options: Arc<Options>,
        upstream: Arc<dyn Upstream>,
        deploying: Deploying,
        wake: Arc<tokio::sync::Notify>,
    ) -> Events {
        let (rows, saved) = match db.read(|s| s.price_leases()) {
            Ok(rows) => (rows.clone(), Some(rows)),
            Err(error) => {
                log_event("price_lease_error", &[("message", &error.to_string())]);
                (Vec::new(), None)
            }
        };
        Events {
            round: tokio::sync::Mutex::new(PriceLeases::load(upstream.clone(), rows)),
            windows: Default::default(),
            market: Default::default(),
            saved_leases: std::sync::Mutex::new(saved),
            db,
            options,
            upstream,
            deploying,
            wake,
        }
    }

    /// One polling round over every active subscription; an overlapping round is skipped.
    pub async fn tick(&self, now: i64) {
        let Ok(mut leases) = self.round.try_lock() else {
            return;
        };
        if let Err(error) = self.round_body(&mut leases, now).await {
            log_event("scheduler_error", &[("message", &error.to_string())]);
        }
    }

    /// Persists the leases, unless they are what the store already holds
    /// (most rounds: an idle round writes nothing). A failed write is
    /// retried by the next round.
    fn save_leases(&self, leases: &PriceLeases) {
        let rows = leases.snapshot();
        let mut saved = self.saved_leases.lock().unwrap_or_else(|e| e.into_inner());
        if saved.as_ref() == Some(&rows) {
            return;
        }
        match self.db.tx(|s| s.save_price_leases(&rows)) {
            Ok(()) => *saved = Some(rows),
            Err(error) => {
                *saved = None;
                log_event("price_lease_error", &[("message", &error.to_string())]);
            }
        }
    }

    async fn round_body(&self, leases: &mut PriceLeases, now: i64) -> Result<(), Error> {
        let mut active = Vec::new();
        // Errors propagate: a failed permission lookup aborts the round.
        let mut permitted: HashMap<String, bool> = HashMap::new();
        for program in self.db.read(|s| s.programs(None))? {
            if program.paused {
                continue;
            }
            let allowed = match permitted.get(&program.account) {
                Some(allowed) => *allowed,
                None => {
                    let allowed = self
                        .upstream
                        .allowed(&program.account)
                        .await
                        .map_err(Error::Fault)?;
                    permitted.insert(program.account.clone(), allowed);
                    allowed
                }
            };
            if !allowed {
                continue;
            }
            let deploying = (self.deploying)(&program.account, &program.name);
            let subs = self
                .db
                .read(|s| s.subscriptions(&program.account, &program.name))?;
            for sub in subs {
                if !sub.paused {
                    active.push(Active {
                        program: program.clone(),
                        sub,
                        deploying,
                    });
                }
            }
        }
        // Price leases stay renewed while a delivery is pending or a deployment runs.
        let candidates: Vec<LeaseCandidate> = active
            .iter()
            .filter_map(|a| {
                price_rule(&a.sub.spec.trigger).map(|rule| LeaseCandidate {
                    account: a.program.account.clone(),
                    program: a.program.name.clone(),
                    name: a.sub.name.clone(),
                    rule,
                })
            })
            .collect();
        let plan = plan_leases(&candidates, self.options.account.max_price_subscriptions);
        // The shared window index keeps the largest window in use, or nothing.
        let largest = active
            .iter()
            .filter_map(|a| match &a.sub.spec.trigger {
                Trigger::Volume { window_ms, .. } => window_ms.map(|w| w as i64),
                _ => None,
            })
            .max();
        self.windows.lock().unwrap().retain_for(largest);
        let market = self.market_feed(&active, largest.is_some()).await?;
        // The index covers the head, also when no market subscription polls.
        let feed_head = self.market.lock().unwrap().head();
        let index_behind = market.is_none() || self.windows.lock().unwrap().cursor() < feed_head;
        if largest.is_some()
            && index_behind
            && let Err(error) = windows::advance(&self.windows, self.upstream.as_ref(), None).await
        {
            log_event("volume_window_error", &[("message", &error.0.message)]);
        }
        leases.sync(&plan, now).await;
        self.save_leases(leases);
        let pool = self.pool_feed(&active).await?;
        for Active {
            program,
            sub,
            deploying,
        } in &active
        {
            // Backpressure keeps one pending delivery per subscription.
            if *deploying {
                continue;
            }
            if matches!(sub.spec.trigger, Trigger::PoolEvent { .. }) {
                // Ready subscriptions only: `pool_feed` checked the backlog.
                if let Some((feed, ready)) = &pool
                    && ready.contains(&(
                        program.account.as_str(),
                        program.name.as_str(),
                        sub.name.as_str(),
                    ))
                    && let Some(polled) = feed.poll(sub, &self.options, now)
                {
                    self.deliver(program, sub, polled, leases)
                        .unwrap_or_else(|message| self.poll_error(program, sub, &message));
                }
                continue;
            }
            if market_feed::serves(&sub.spec.trigger) {
                // Ready subscriptions only: `market_feed` checked the backlog.
                if let Some(ready) = &market
                    && ready.contains(&(
                        program.account.as_str(),
                        program.name.as_str(),
                        sub.name.as_str(),
                    ))
                {
                    let polled = {
                        let feed = self.market.lock().unwrap();
                        let index = market_feed::windowed(&sub.spec.trigger)
                            .then(|| self.windows.lock().unwrap());
                        feed.poll(sub, &self.options, now, index.as_deref())
                    };
                    self.deliver(program, sub, polled, leases)
                        .unwrap_or_else(|message| self.poll_error(program, sub, &message));
                }
                continue;
            }
            let backlogged = self.db.read(|s| {
                s.has_active_subscription_job(&program.account, &program.name, &sub.name)
            })?;
            if backlogged {
                continue;
            }
            // One failing source must not stall the others.
            let lease = plan.leases.get(&subscription_key(
                &program.account,
                &program.name,
                &sub.name,
            ));
            if let Err(message) = self.poll(leases, program, sub, lease, now).await {
                self.poll_error(program, sub, &message);
            }
        }
        Ok(())
    }

    fn poll_error(&self, program: &Program, sub: &StoredSubscription, message: &str) {
        log_event(
            "subscription_poll_error",
            &[
                ("account", &program.account),
                ("program", &program.name),
                ("subscription", &sub.name),
                ("message", message),
            ],
        );
    }

    /// The pool events of this round, read once from the lowest cursor of
    /// the `poolEvent` subscriptions ready for a delivery, with those
    /// subscriptions. `None` when there is none, or the read failed (logged:
    /// they wait for the next round).
    async fn pool_feed<'a>(
        &self,
        active: &'a [Active],
    ) -> Result<Option<(PoolFeed, HashSet<(&'a str, &'a str, &'a str)>)>, Error> {
        let mut ready = HashSet::new();
        let mut from = i64::MAX;
        for a in active {
            if a.deploying || !matches!(a.sub.spec.trigger, Trigger::PoolEvent { .. }) {
                continue;
            }
            let (account, program) = (&a.program.account, &a.program.name);
            if self
                .db
                .read(|s| s.has_active_subscription_job(account, program, &a.sub.name))?
            {
                continue;
            }
            from = from.min(a.sub.cursor);
            ready.insert((account.as_str(), program.as_str(), a.sub.name.as_str()));
        }
        if ready.is_empty() {
            return Ok(None);
        }
        match PoolFeed::read(self.upstream.as_ref(), from).await {
            Ok(feed) => Ok(Some((feed, ready))),
            Err(fault) => {
                log_event(
                    "pool_event_poll_error",
                    &[("code", &fault.0.code), ("message", &fault.0.message)],
                );
                Ok(None)
            }
        }
    }

    /// Reads the market publications of this round once, from the lowest
    /// cursor of the `trade` and `volume` subscriptions ready for a
    /// delivery, and returns those subscriptions. `None` when there is
    /// none, or the read failed (logged: they wait for the next round).
    async fn market_feed<'a>(
        &self,
        active: &'a [Active],
        windowed: bool,
    ) -> Result<Option<HashSet<(&'a str, &'a str, &'a str)>>, Error> {
        let mut ready = HashSet::new();
        let (mut from, mut floor) = (i64::MAX, i64::MAX);
        for a in active {
            if !market_feed::serves(&a.sub.spec.trigger) {
                continue;
            }
            // Kept for the subscriptions that wait too.
            floor = floor.min(a.sub.cursor);
            if a.deploying {
                continue;
            }
            let (account, program) = (&a.program.account, &a.program.name);
            if self
                .db
                .read(|s| s.has_active_subscription_job(account, program, &a.sub.name))?
            {
                continue;
            }
            from = from.min(a.sub.cursor);
            ready.insert((account.as_str(), program.as_str(), a.sub.name.as_str()));
        }
        if floor == i64::MAX {
            // No market subscription left: nothing to keep.
            *self.market.lock().unwrap() = MarketFeed::default();
            return Ok(None);
        }
        if ready.is_empty() {
            return Ok(None);
        }
        let mut feed = std::mem::take(&mut *self.market.lock().unwrap());
        let read = feed
            .read(
                self.upstream.as_ref(),
                from,
                floor,
                windowed.then_some(&self.windows),
            )
            .await;
        *self.market.lock().unwrap() = feed;
        match read {
            Ok(()) => Ok(Some(ready)),
            Err(fault) => {
                log_event(
                    "market_poll_error",
                    &[("code", &fault.0.code), ("message", &fault.0.message)],
                );
                Ok(None)
            }
        }
    }

    async fn poll(
        &self,
        leases: &mut PriceLeases,
        program: &Program,
        sub: &StoredSubscription,
        lease: Option<&PlannedLease>,
        now: i64,
    ) -> Result<(), String> {
        let polled = match &sub.spec.trigger {
            Trigger::Interval { every_ms } => self.interval(sub, *every_ms as i64, now),
            Trigger::PriceVariation { .. } => {
                let lease = lease.ok_or_else(|| {
                    format!("price subscription {} has no planned lease", sub.name)
                })?;
                let progress = Progress {
                    cursor: sub.cursor,
                    next_at: sub.next_at,
                    instance: sub.instance.clone(),
                };
                leases
                    .deliver(lease, &progress, now, |cursor, source| async move {
                        self.drain(&source, sub, cursor, now).await
                    })
                    .await
                    .map_err(|e| e.to_string())?
            }
            // Served from the round's shared reads (`round_body`).
            Trigger::PoolEvent { .. } | Trigger::Trade { .. } | Trigger::Volume { .. } => None,
        };
        let Some(polled) = polled else {
            return Ok(());
        };
        self.deliver(program, sub, polled, leases)
    }

    /// Commits a poll and wakes the scheduler for its delivery.
    fn deliver(
        &self,
        program: &Program,
        sub: &StoredSubscription,
        polled: Polled,
        leases: &mut PriceLeases,
    ) -> Result<(), String> {
        let queued = !polled.events.is_empty();
        let advanced = self
            .commit(program, sub, &polled)
            .map_err(|e| e.to_string())?;
        if advanced {
            if let Some(ack) = &polled.ack {
                ack.apply(leases);
                self.save_leases(leases);
            }
            if queued {
                self.wake.notify_one();
            }
        }
        Ok(())
    }

    /// Persists the cursor and the resulting work in one transaction.
    fn commit(
        &self,
        program: &Program,
        sub: &StoredSubscription,
        polled: &Polled,
    ) -> Result<bool, Error> {
        self.db.tx(|s| {
            // A deployment may have started while the caller was polling.
            if (self.deploying)(&program.account, &program.name) {
                return Ok(false);
            }
            let Some(current) = s.program(&program.account, &program.name)? else {
                return Ok(false);
            };
            if current.paused || current.version != program.version {
                return Ok(false);
            }
            let p = &polled.progress;
            if !s.advance_subscription(
                &program.account,
                &program.name,
                sub,
                p.cursor,
                p.next_at,
                p.instance.as_deref(),
            )? {
                return Ok(false);
            }
            if polled.events.is_empty() {
                return Ok(true);
            }
            check_queue(s, &self.options, &program.account, 1)?;
            s.put_job(&Job::queued(
                NewJob {
                    id: Some(random_id()),
                    account: program.account.clone(),
                    program: program.name.clone(),
                    version: program.version.clone(),
                    function: sub.spec.function.clone(),
                    args: json!({"kind": "events", "subscription": sub.name, "events": polled.events}),
                    subscription: Some(sub.name.clone()),
                    ..Default::default()
                },
                crate::model::now_ms(),
            ))?;
            Ok(true)
        })
    }

    /// Bounded catch-up of the price signal buffer.
    async fn drain(
        &self,
        source: &PriceSource,
        sub: &StoredSubscription,
        start: i64,
        now: i64,
    ) -> Result<PriceDrain, DrainError> {
        let mut cursor = start;
        let mut events = Vec::new();
        let head = price_page(source, cursor, 1).await?;
        if head.head_seq < cursor {
            gap_to(
                &mut events,
                &mut cursor,
                "source_reset",
                head.head_seq,
                "head",
            );
        }
        let maximum = i64::from(
            sub.spec
                .max_replay_events
                .min(self.options.max_replay_events),
        );
        if head.head_seq - cursor > maximum {
            gap_to(
                &mut events,
                &mut cursor,
                "replay_limit",
                head.head_seq - maximum,
                "resumeAfter",
            );
        }
        if head.oldest_seq > cursor + 1 {
            gap_to(
                &mut events,
                &mut cursor,
                "retention",
                head.oldest_seq - 1,
                "resumeAfter",
            );
        }
        // nextAt records the last successful poll, including across restarts.
        if sub.spec.recovery == Recovery::Latest
            && sub.next_at < now - self.options.recovery_stale_ms
            && cursor < head.head_seq
        {
            gap_to(
                &mut events,
                &mut cursor,
                "recovery_disabled",
                head.head_seq,
                "resumeAfter",
            );
        }
        let limit = (maximum as u32).min(self.options.delivery_batch);
        let last = price_page(source, cursor, limit).await?;
        for (seq, classified) in last.items {
            if seq <= cursor {
                return Err(DrainError::NonMonotonic);
            }
            if seq > cursor + 1 {
                gap_to(
                    &mut events,
                    &mut cursor,
                    "missing_events",
                    seq - 1,
                    "resumeAfter",
                );
            }
            cursor = seq;
            events.extend(classified);
        }
        Ok(PriceDrain {
            cursor,
            events,
            rules: last.rules,
        })
    }

    fn interval(&self, sub: &StoredSubscription, every: i64, now: i64) -> Option<Polled> {
        if sub.next_at > now {
            return None;
        }
        let due = (now - sub.next_at) / every + 1;
        let max = i64::from(
            sub.spec
                .max_replay_events
                .min(self.options.max_replay_events),
        );
        let latest = sub.spec.recovery == Recovery::Latest;
        let count = if latest { 1 } else { due.min(max) };
        let mut events = Vec::new();
        if due > count {
            events.push(json!({
                "kind": "gap",
                "reason": if latest { "recovery_disabled" } else { "replay_limit" },
                "missed": due - count,
            }));
        }
        let first = sub.next_at + (due - count) * every;
        for i in 0..count {
            events.push(json!({"kind": "interval", "scheduledAt": first + i * every}));
        }
        Some(Polled {
            progress: Progress {
                cursor: sub.cursor,
                next_at: sub.next_at + due * every,
                instance: sub.instance.clone(),
            },
            events,
            ack: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{JobStatus, Manifest, PriceMode, now_ms};
    use crate::subscriptions::reconcile;
    use crate::testing::FakeUpstream;
    use crate::upstream::{PriceRule, RuleScope};

    const MINT: &str = "So11111111111111111111111111111111111111112";
    const OTHER: &str = "11111111111111111111111111111111";

    struct Fixture {
        _dir: tempfile::TempDir,
        db: Arc<Db>,
        fake: Arc<FakeUpstream>,
        events: Arc<Events>,
    }

    fn fixture_with(options: Options) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open(&dir.path().join("f.sqlite")).unwrap());
        let fake = FakeUpstream::new();
        let events = Arc::new(Events::new(
            db.clone(),
            Arc::new(options),
            fake.clone(),
            Arc::new(|_: &str, _: &str| false),
            Arc::new(tokio::sync::Notify::new()),
        ));
        Fixture {
            _dir: dir,
            db,
            fake,
            events,
        }
    }

    fn fixture() -> Fixture {
        fixture_with(Options::default())
    }

    impl Fixture {
        /// Deploys a program version declaring `subscriptions`, like the engine does.
        fn deploy(&self, program: &str, version: &str, subscriptions: Value, now: i64) {
            let manifest = Manifest::decode(
                &json!({"functions": ["main"], "subscriptions": subscriptions}),
                64,
            )
            .unwrap();
            let head = self
                .fake
                .state()
                .market
                .last()
                .and_then(|e| e["publishSeq"].as_i64())
                .unwrap_or(0);
            self.db
                .tx(|s| {
                    let previous = s.program("alice", program)?;
                    s.put_version("alice", program, version, "code", &manifest)?;
                    reconcile(s, "alice", program, &manifest, previous.as_ref(), head, now)?;
                    s.put_program(&Program {
                        account: "alice".into(),
                        name: program.into(),
                        version: version.into(),
                        state_version: 0,
                        paused: false,
                        state_rev: 0,
                    })
                })
                .unwrap();
        }

        fn active(&self) -> Vec<Job> {
            self.db.tx(|s| s.active_jobs()).unwrap()
        }

        fn subs(&self, program: &str) -> Vec<StoredSubscription> {
            self.db.tx(|s| s.subscriptions("alice", program)).unwrap()
        }

        /// Marks a delivery succeeded (what running it would do) and returns its events.
        fn settle(&self, job: &Job) -> Vec<Value> {
            let mut done = job.clone();
            done.status = JobStatus::Succeeded;
            done.result = Some(Value::Null);
            done.ended_at = Some(now_ms());
            done.expires_at = Some(now_ms() + 1000);
            self.db.tx(|s| s.put_job(&done)).unwrap();
            job.args["events"].as_array().cloned().unwrap_or_default()
        }

        async fn deliver(&self) -> Vec<Value> {
            self.events.tick(now_ms()).await;
            let jobs = self.active();
            let job = jobs.first().expect("expected a delivery");
            self.settle(job)
        }
    }

    fn global() -> PriceRule {
        PriceRule {
            scope: RuleScope::Global,
            mint: None,
            mode: PriceMode::Rise,
            factor: crate::model::PriceFactor::whole(2),
            duration_ms: 15000,
        }
    }

    fn price_sub(trigger: Value) -> Value {
        let mut t = json!({"kind": "priceVariation"});
        for (k, v) in trigger.as_object().unwrap() {
            t[k] = v.clone();
        }
        json!({"function": "main", "trigger": t, "recovery": "replay"})
    }

    #[test]
    fn tick_is_send() {
        fn assert_send<T: Send>(_: T) {}
        let f = fixture();
        assert_send(f.events.tick(0));
    }

    #[tokio::test]
    async fn subscriptions_catch_up_with_a_bounded_gap_and_persist_cursor_with_work() {
        let f = fixture();
        f.deploy(
            "analysis",
            "v1",
            json!({"trades": {"function": "main", "trigger": {"kind": "trade"}, "recovery": "replay", "maxReplayEvents": 2}}),
            now_ms(),
        );
        f.fake.state().market = (1..=5).map(FakeUpstream::market_event).collect();
        f.events.tick(now_ms()).await;
        let jobs = f.active();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].subscription.as_deref(), Some("trades"));
        assert_eq!(jobs[0].args["kind"], "events");
        let events = f.settle(&jobs[0]);
        assert_eq!(events.len(), 3);
        assert_eq!(
            events[0],
            json!({"kind": "gap", "reason": "replay_limit", "after": 0, "resumeAfter": 3})
        );
        assert_eq!(events[1]["operation"]["publishSeq"], 4);
        // The trade id of history columns, not token-api's hash.
        assert_eq!(events[1]["operation"]["id"], "490000:4:0");
        assert_eq!(events[1]["operation"]["order"]["ord"], "490000:4:0");
        assert_eq!(f.subs("analysis")[0].cursor, 5);
        f.events.tick(now_ms()).await;
        assert_eq!(
            f.db.tx(|s| s.jobs(Some("alice"), None, 100)).unwrap().len(),
            1
        );
    }

    #[tokio::test]
    async fn one_pending_delivery_per_subscription() {
        let f = fixture();
        f.deploy(
            "analysis",
            "v1",
            json!({"trades": {"function": "main", "trigger": {"kind": "trade"}, "recovery": "replay"}}),
            now_ms(),
        );
        f.fake.state().market = vec![FakeUpstream::market_event(1)];
        f.events.tick(now_ms()).await;
        f.fake.state().market.push(FakeUpstream::market_event(2));
        f.events.tick(now_ms()).await;
        assert_eq!(f.active().len(), 1, "backlogged subscription is skipped");
        f.settle(&f.active()[0]);
        assert_eq!(f.deliver().await.len(), 1);
    }

    #[tokio::test]
    async fn volume_triggers_fire_once_when_the_threshold_is_crossed() {
        let f = fixture();
        f.deploy(
            "analysis",
            "v1",
            json!({"big": {"function": "main", "trigger": {"kind": "volume", "thresholdRaw": "25"}, "recovery": "replay"}}),
            now_ms(),
        );
        let mut market: Vec<Value> = (1..=5).map(FakeUpstream::market_event).collect();
        market[3]["signalEligible"] = json!(false);
        f.fake.state().market = market;
        let events = f.deliver().await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["kind"], "volume");
        assert_eq!(events[0]["operation"]["publishSeq"], 3);
        assert_eq!(
            f.subs("analysis")[0].cursor,
            5,
            "filtered publications advance the cursor"
        );
    }

    #[tokio::test]
    async fn windowed_volume_fires_on_each_crossing_from_below() {
        let f = fixture();
        f.deploy(
            "analysis",
            "v1",
            json!({"w": {"function": "main", "trigger": {"kind": "volume", "thresholdRaw": "30", "windowMs": 5000}, "recovery": "replay"}}),
            now_ms(),
        );
        // 10 raw per trade. One trade per second from t = 0, then a pause, then again.
        let times: Vec<i64> = (0..40)
            .map(|i| i * 1000)
            .chain((0..6).map(|i| 60_000 + i * 1000))
            .collect();
        let market: Vec<Value> = times
            .iter()
            .enumerate()
            .map(|(i, t)| {
                let mut e = FakeUpstream::market_event(i as i64 + 1);
                e["time"] = json!({"ms": t});
                e["sinceCreationComplete"] = json!(false);
                e
            })
            .collect();
        f.fake.state().market = market;
        let mut fired = vec![];
        for _ in 0..4 {
            f.events.tick(now_ms()).await;
            for job in f.active() {
                fired.extend(f.settle(&job));
            }
        }
        // Coverage starts at t = 0 + 30 s of lag: the trades before it are one
        // `window_not_observed` gap. The steady 50 raw window never crosses
        // afterwards; after the pause the window refills and crosses once.
        let (gaps, fired): (Vec<_>, Vec<_>) = fired.into_iter().partition(|e| e["kind"] == "gap");
        // One gap per delivery batch at most (32 publications here).
        assert!(gaps.iter().all(|g| g["reason"] == "window_not_observed"));
        assert_eq!(gaps[0]["after"], 0);
        assert_eq!(gaps.last().unwrap()["resumeAfter"], 35);
        let missed: u64 = gaps.iter().map(|g| g["missed"].as_u64().unwrap()).sum();
        assert_eq!(missed, 35);
        let at: Vec<_> = fired
            .iter()
            .map(|e| {
                (
                    e["operation"]["time"]["ms"].clone(),
                    e["windowQuoteRaw"].clone(),
                )
            })
            .collect();
        assert_eq!(at, vec![(json!(62_000), json!("30"))]);
        assert_eq!(fired[0]["windowMs"], 5000);
        assert_eq!(f.subs("analysis")[0].cursor, 46);
    }

    #[tokio::test]
    async fn a_windowed_volume_subscription_behind_the_index_gets_a_gap() {
        let f = fixture();
        f.deploy(
            "analysis",
            "v1",
            json!({"w": {"function": "main", "trigger": {"kind": "volume", "thresholdRaw": "30", "windowMs": 5000}, "recovery": "replay"}}),
            now_ms(),
        );
        // One trade a second for 20 minutes: the index keeps the 5 s window
        // plus 10 min of slack, so the subscription (cursor 0) starts far
        // behind what it still covers.
        let market: Vec<Value> = (0..1200)
            .map(|i| {
                let mut e = FakeUpstream::market_event(i + 1);
                e["time"] = json!({"ms": i * 1000});
                e["sinceCreationComplete"] = json!(false);
                e
            })
            .collect();
        f.fake.state().market = market;
        f.events.windows.lock().unwrap().retain_for(Some(5000));
        crate::windows::advance(&f.events.windows, f.fake.as_ref(), None)
            .await
            .unwrap();
        let mut seen = vec![];
        for _ in 0..200 {
            if f.subs("analysis")[0].cursor >= 1200 {
                break;
            }
            f.events.tick(now_ms()).await;
            for job in f.active() {
                seen.extend(f.settle(&job));
            }
        }
        assert_eq!(f.subs("analysis")[0].cursor, 1200);
        // The trades the index no longer covers are reported, never silently
        // skipped (`maxReplayEvents` counts crossings, none here).
        let gaps: Vec<_> = seen
            .iter()
            .filter(|e| e["reason"] == "window_not_observed")
            .collect();
        assert!(!gaps.is_empty(), "{seen:?}");
        let missed: u64 = gaps.iter().map(|g| g["missed"].as_u64().unwrap()).sum();
        let last = gaps.last().unwrap()["resumeAfter"].as_i64().unwrap();
        let first = gaps[0]["after"].as_i64().unwrap();
        assert_eq!(missed as i64, last - first, "contiguous runs");
        // The index covers 5 s + 10 min before the head (trade 1200).
        assert!(
            (1200 - 606..=1200 - 595).contains(&last),
            "resume after {last}"
        );
    }

    #[tokio::test]
    async fn market_gaps_report_retention_and_missing_events() {
        let f = fixture();
        f.deploy(
            "analysis",
            "v1",
            json!({"trades": {"function": "main", "trigger": {"kind": "trade"}, "recovery": "replay"}}),
            now_ms(),
        );
        f.fake.state().market = vec![FakeUpstream::market_event(3), FakeUpstream::market_event(5)];
        let events = f.deliver().await;
        assert_eq!(
            events[0],
            json!({"kind": "gap", "reason": "retention", "after": 0, "resumeAfter": 2})
        );
        assert_eq!(events[1]["operation"]["publishSeq"], 3);
        assert_eq!(
            events[2],
            json!({"kind": "gap", "reason": "missing_events", "after": 3, "resumeAfter": 4})
        );
        assert_eq!(events[3]["operation"]["publishSeq"], 5);
    }

    /// A wallet and a token nobody trades.
    const NOBODY: &str = "SysvarRent111111111111111111111111111111111";

    /// Publications `from..=to` of a busy market: trades of `MINT` against
    /// `MINT` by `OTHER`, that a `volume` threshold of 100 never crosses,
    /// except at `crossing`.
    fn busy(from: i64, to: i64, crossing: &[i64]) -> Vec<Value> {
        (from..=to)
            .map(|seq| {
                let mut e = FakeUpstream::market_event(seq);
                e["mint"] = json!(MINT);
                e["quote"]["mint"] = json!(MINT);
                e["trader"] = json!(OTHER);
                let total = if crossing.contains(&seq) { "100" } else { "10" };
                e["cumulativeQuoteRawAfter"] = json!(total);
                e
            })
            .collect()
    }

    /// One round: the deliveries it queued (settled), and the upstream reads it made.
    async fn round(f: &Fixture, now: i64) -> (Vec<Vec<Value>>, u64) {
        let calls = f.fake.state().events_calls;
        f.events.tick(now).await;
        let calls = f.fake.state().events_calls - calls;
        let jobs = f.active();
        (jobs.iter().map(|j| f.settle(j)).collect(), calls)
    }

    #[tokio::test]
    async fn a_rare_volume_trigger_keeps_up_with_a_fast_market() {
        let f = fixture();
        let volume = json!({"function": "main", "recovery": "latest",
            "trigger": {"kind": "volume", "thresholdRaw": "100", "quote": MINT}});
        let wallet = json!({"function": "main", "recovery": "replay",
            "trigger": {"kind": "trade", "wallet": NOBODY}});
        f.deploy(
            "analysis",
            "v1",
            json!({"big": volume, "other": volume, "wallet": wallet}),
            now_ms(),
        );
        let mut head = 0;
        let mut fired = vec![];
        let mut jobs = 0;
        for n in 0..10 {
            // 3 000 publications a round, a crossing every other round.
            let crossing = if n % 2 == 0 {
                vec![head + 1234]
            } else {
                vec![]
            };
            f.fake
                .state()
                .market
                .extend(busy(head + 1, head + 3000, &crossing));
            head += 3000;
            let (deliveries, calls) = round(&f, now_ms()).await;
            // One read of 400-publication pages, whatever the number of subscriptions.
            assert_eq!(calls, 3000u64.div_ceil(400), "round {n}");
            jobs += deliveries.len();
            for events in deliveries {
                fired.extend(events);
            }
            for sub in f.subs("analysis") {
                assert_eq!(sub.cursor, head, "{} keeps up", sub.name);
            }
        }
        assert!(fired.iter().all(|e| e["kind"] == "volume"), "{fired:?}");
        let seqs: Vec<i64> = fired
            .iter()
            .map(|e| e["operation"]["publishSeq"].as_i64().unwrap())
            .collect();
        let expected: Vec<i64> = (0..10)
            .step_by(2)
            .flat_map(|n| [n * 3000 + 1234; 2])
            .collect();
        assert_eq!(seqs, expected);
        // A delivery per crossing and subscription; none while nothing matches.
        assert_eq!(jobs, 10);
    }

    #[tokio::test]
    async fn an_unfiltered_trade_subscription_gets_full_batches_and_a_bounded_backlog() {
        let f = fixture();
        f.deploy(
            "analysis",
            "v1",
            json!({"all": {"function": "main", "trigger": {"kind": "trade"},
                "recovery": "replay", "maxReplayEvents": 100}}),
            now_ms(),
        );
        let seqs = |events: &[Value]| -> Vec<i64> {
            events
                .iter()
                .filter(|e| e["kind"] == "trade")
                .map(|e| e["operation"]["publishSeq"].as_i64().unwrap())
                .collect()
        };
        f.fake.state().market = (1..=50).map(FakeUpstream::market_event).collect();
        let first = f.deliver().await;
        assert_eq!(seqs(&first), (1..=32).collect::<Vec<_>>());
        assert_eq!(f.subs("analysis")[0].cursor, 32);
        f.fake
            .state()
            .market
            .extend((51..=70).map(FakeUpstream::market_event));
        let second = f.deliver().await;
        assert_eq!(seqs(&second), (33..=64).collect::<Vec<_>>());
        assert_eq!(second.len(), 32, "no gap");
        // 206 trades pending, 100 kept: the 106 oldest are skipped, once.
        f.fake
            .state()
            .market
            .extend((71..=270).map(FakeUpstream::market_event));
        let third = f.deliver().await;
        assert_eq!(
            third[0],
            json!({"kind": "gap", "reason": "replay_limit", "after": 64, "resumeAfter": 170})
        );
        assert_eq!(seqs(&third), (171..=202).collect::<Vec<_>>());
        for _ in 0..2 {
            let next = f.deliver().await;
            assert!(next.iter().all(|e| e["kind"] == "trade"), "{next:?}");
        }
        assert_eq!(f.subs("analysis")[0].cursor, 266);
        assert_eq!(seqs(&f.deliver().await), (267..=270).collect::<Vec<_>>());
        f.events.tick(now_ms()).await;
        assert!(f.active().is_empty(), "caught up");
    }

    #[tokio::test]
    async fn recovery_latest_skips_once_after_a_pause() {
        let f = fixture();
        let t0 = now_ms();
        f.deploy(
            "analysis",
            "v1",
            json!({"mine": {"function": "main", "recovery": "latest",
                "trigger": {"kind": "trade", "mint": MINT}}}),
            t0,
        );
        f.fake.state().market = busy(1, 10, &[]);
        let (deliveries, _) = round(&f, t0 + 250).await;
        assert_eq!(deliveries.len(), 1);
        assert_eq!(deliveries[0].len(), 10, "no gap while polled");
        // Nothing polled for 10 s (a restart, say): the backlog is skipped.
        f.fake.state().market.extend(busy(11, 500, &[]));
        let (deliveries, _) = round(&f, t0 + 10_250).await;
        assert_eq!(
            deliveries,
            vec![vec![
                json!({"kind": "gap", "reason": "recovery_disabled", "after": 10, "resumeAfter": 500})
            ]]
        );
        f.fake.state().market.extend(busy(501, 503, &[]));
        let (deliveries, _) = round(&f, t0 + 10_500).await;
        assert_eq!(deliveries.len(), 1);
        assert!(deliveries[0].iter().all(|e| e["kind"] == "trade"));
        assert_eq!(deliveries[0].len(), 3);
    }

    #[tokio::test]
    async fn a_new_subscription_starts_at_the_head() {
        let f = fixture();
        f.fake.state().market = busy(1, 5000, &[2000]);
        f.deploy(
            "analysis",
            "v1",
            json!({"big": {"function": "main", "recovery": "replay",
                "trigger": {"kind": "volume", "thresholdRaw": "100"}}}),
            now_ms(),
        );
        assert_eq!(f.subs("analysis")[0].cursor, 5000);
        f.events.tick(now_ms()).await;
        assert!(f.active().is_empty(), "the past is not replayed");
        f.fake.state().market.extend(busy(5001, 5100, &[5050]));
        let events = f.deliver().await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["operation"]["publishSeq"], 5050);
    }

    #[tokio::test]
    async fn market_retention_is_reported_once_for_the_whole_hole() {
        let f = fixture();
        f.deploy(
            "analysis",
            "v1",
            json!({"rare": {"function": "main", "recovery": "replay",
                "trigger": {"kind": "volume", "thresholdRaw": "100"}}}),
            now_ms(),
        );
        // token-api kept publications 2 001..=5 000 only.
        f.fake.state().market = busy(2001, 5000, &[4000]);
        let events = f.deliver().await;
        assert_eq!(
            events[0],
            json!({"kind": "gap", "reason": "retention", "after": 0, "resumeAfter": 2000})
        );
        assert_eq!(events.len(), 2);
        assert_eq!(events[1]["operation"]["publishSeq"], 4000);
        // A subscription behind the publications kept at a round
        // (the market went on while it was not polled) gets one gap too.
        f.fake.state().market = busy(9001, 9500, &[9100]);
        let events = f.deliver().await;
        assert_eq!(
            events[0],
            json!({"kind": "gap", "reason": "retention", "after": 5000, "resumeAfter": 9000})
        );
        assert_eq!(events[1]["operation"]["publishSeq"], 9100);
        f.fake.state().market.extend(busy(9501, 9600, &[]));
        f.events.tick(now_ms()).await;
        assert!(f.active().is_empty(), "no repeated gap");
        assert_eq!(f.subs("analysis")[0].cursor, 9600);
    }

    #[tokio::test]
    async fn a_resumed_subscription_reads_again_what_the_feed_no_longer_keeps() {
        let f = fixture();
        let rare = json!({"function": "main", "recovery": "replay",
            "trigger": {"kind": "volume", "thresholdRaw": "100"}});
        let mine = json!({"function": "main", "recovery": "replay",
            "trigger": {"kind": "trade", "mint": MINT}});
        f.fake.state().market = busy(1, 100, &[]);
        f.deploy("a", "v1", json!({"rare": rare}), now_ms());
        f.deploy("b", "v1", json!({"mine": mine}), now_ms());
        let (deliveries, _) = round(&f, now_ms()).await;
        assert!(deliveries.is_empty());
        let set_paused = |paused| f.db.tx(|s| s.set_paused("alice", "b", paused)).unwrap();
        // While `b` is paused the feed keeps only what `a` still needs.
        set_paused(true);
        f.fake.state().market.extend(busy(101, 800, &[]));
        round(&f, now_ms()).await;
        round(&f, now_ms()).await;
        assert_eq!(f.events.market.lock().unwrap().kept(), 0);
        set_paused(false);
        let (deliveries, calls) = round(&f, now_ms()).await;
        assert_eq!(calls, 2, "700 publications read again");
        assert_eq!(deliveries.len(), 1);
        assert!(deliveries[0].iter().all(|e| e["kind"] == "trade"));
        assert_eq!(deliveries[0][0]["operation"]["publishSeq"], 101);
        // Behind by thousands, as far back as token-api keeps: read again
        // (over a few rounds), no `retention`; only its own backlog beyond
        // `maxReplayEvents` is skipped.
        set_paused(true);
        round(&f, now_ms()).await;
        f.fake.state().market.extend(busy(801, 4000, &[]));
        round(&f, now_ms()).await;
        set_paused(false);
        let mut deliveries = Vec::new();
        for _ in 0..4 {
            let (d, _) = round(&f, now_ms()).await;
            if !d.is_empty() {
                deliveries = d;
                break;
            }
        }
        let cursor = |p: &str| f.subs(p)[0].cursor;
        assert_eq!(cursor("a"), 4000);
        assert_eq!(
            deliveries[0][0],
            json!({"kind": "gap", "reason": "replay_limit", "after": 132, "resumeAfter": 3000})
        );
        assert_eq!(deliveries[0][1]["operation"]["publishSeq"], 3001);
        assert_eq!(cursor("b"), 3032);
        // Beyond what a few rounds read again: one `retention` gap.
        set_paused(true);
        round(&f, now_ms()).await;
        f.fake.state().market.extend(busy(4001, 20_000, &[]));
        for _ in 0..6 {
            round(&f, now_ms()).await;
        }
        set_paused(false);
        let (deliveries, _) = round(&f, now_ms()).await;
        assert_eq!(deliveries[0][0]["reason"], "retention");
        assert_eq!(deliveries[0][0]["after"], 3032);
    }

    #[tokio::test]
    async fn windowed_volume_is_indexed_from_the_shared_read() {
        let f = fixture();
        f.deploy(
            "analysis",
            "v1",
            json!({"w": {"function": "main", "recovery": "replay",
                "trigger": {"kind": "volume", "thresholdRaw": "600", "windowMs": 5000}}}),
            now_ms(),
        );
        // A trade every 100 ms of 10 raw (500 raw in 5 s), one of 1 000 at 3 500.
        let trade = |seq: i64| {
            let mut e = FakeUpstream::market_event(seq);
            e["time"] = json!({"ms": seq * 100});
            e["sinceCreationComplete"] = json!(false);
            if seq == 3500 {
                e["quote"]["raw"] = json!("1000");
            }
            e
        };
        let mut seen = vec![];
        for n in 0..5 {
            f.fake
                .state()
                .market
                .extend((n * 1000 + 1..=n * 1000 + 1000).map(trade));
            let (deliveries, calls) = round(&f, now_ms()).await;
            // The index takes the feed's pages: no second read.
            assert_eq!(calls, 3, "round {n}");
            seen.extend(deliveries.into_iter().flatten());
        }
        let (gaps, fired): (Vec<_>, Vec<_>) = seen.into_iter().partition(|e| e["kind"] == "gap");
        assert_eq!(fired.len(), 1, "{fired:?}");
        assert_eq!(fired[0]["operation"]["publishSeq"], 3500);
        assert_eq!(fired[0]["windowQuoteRaw"], "1490");
        // Only the first 30 s + 5 s are not observed (restart lag).
        assert!(gaps.iter().all(|g| g["reason"] == "window_not_observed"));
        let missed: u64 = gaps.iter().map(|g| g["missed"].as_u64().unwrap()).sum();
        assert_eq!(missed, 350);
        assert_eq!(f.subs("analysis")[0].cursor, 5000);
    }

    #[tokio::test]
    async fn market_subscriptions_share_one_read_per_round() {
        let f = fixture();
        let sub =
            |trigger: Value| json!({"function": "main", "recovery": "replay", "trigger": trigger});
        f.deploy(
            "analysis",
            "v1",
            json!({
                "all": sub(json!({"kind": "trade"})),
                "mint": sub(json!({"kind": "trade", "mint": MINT})),
                "wallet": sub(json!({"kind": "trade", "wallet": OTHER})),
                "volume": sub(json!({"kind": "volume", "thresholdRaw": "100"})),
                "none": sub(json!({"kind": "trade", "mint": NOBODY})),
            }),
            now_ms(),
        );
        let mut head = 0;
        for _ in 0..3 {
            f.fake.state().market.extend(busy(head + 1, head + 20, &[]));
            head += 20;
            let (deliveries, calls) = round(&f, now_ms()).await;
            assert_eq!(calls, 1);
            assert_eq!(deliveries.len(), 3, "all, mint, wallet");
            assert!(deliveries.iter().all(|d| d.len() == 20));
        }
        // A round with nothing new still reads once (the head), and queues nothing.
        let (deliveries, calls) = round(&f, now_ms()).await;
        assert_eq!((deliveries.len(), calls), (0, 1));
        let delivered = |name: &str| {
            f.subs("analysis")
                .into_iter()
                .find(|s| s.name == name)
                .unwrap()
                .cursor
        };
        assert_eq!(delivered("none"), head);
        assert_eq!(delivered("volume"), head);
    }

    #[tokio::test]
    async fn interval_triggers_catch_up_or_skip_to_latest() {
        let f = fixture();
        let t0 = now_ms() - 4_500;
        f.deploy(
            "replay",
            "v1",
            json!({"tick": {"function": "main", "trigger": {"kind": "interval", "everyMs": 1000}, "recovery": "replay", "maxReplayEvents": 3}}),
            t0,
        );
        f.deploy(
            "latest",
            "v1",
            json!({"tick": {"function": "main", "trigger": {"kind": "interval", "everyMs": 1000}, "recovery": "latest"}}),
            t0,
        );
        let now = t0 + 4_500;
        f.events.tick(now).await;
        let jobs = f.active();
        assert_eq!(jobs.len(), 2);
        let by = |p: &str| {
            let job = jobs.iter().find(|j| j.program == p).unwrap();
            f.settle(job)
        };
        assert_eq!(
            by("replay"),
            vec![
                json!({"kind": "gap", "reason": "replay_limit", "missed": 2}),
                json!({"kind": "interval", "scheduledAt": t0 + 2000}),
                json!({"kind": "interval", "scheduledAt": t0 + 3000}),
                json!({"kind": "interval", "scheduledAt": t0 + 4000}),
            ]
        );
        assert_eq!(
            by("latest"),
            vec![
                json!({"kind": "gap", "reason": "recovery_disabled", "missed": 4}),
                json!({"kind": "interval", "scheduledAt": t0 + 4000}),
            ]
        );
        assert_eq!(f.subs("replay")[0].next_at, t0 + 5000);
        f.events.tick(now + 100).await;
        assert!(f.active().is_empty(), "not due yet");
    }

    /// Trades 1..=8 with pool events of `MINT` and `OTHER` in between.
    fn pool_market() -> Vec<Value> {
        let mut market: Vec<Value> = (1..=8).map(FakeUpstream::market_event).collect();
        for (seq, mint, kind) in [
            (2, MINT, "migrate"),
            (4, OTHER, "remove"),
            (5, MINT, "add"),
            (7, MINT, "remove"),
        ] {
            market[seq as usize - 1] = FakeUpstream::pool_event(seq, mint, kind);
        }
        market
    }

    fn pool_sub(trigger: Value) -> Value {
        let mut t = json!({"kind": "poolEvent"});
        for (k, v) in trigger.as_object().unwrap() {
            t[k] = v.clone();
        }
        json!({"function": "main", "trigger": t, "recovery": "replay"})
    }

    #[tokio::test]
    async fn pool_event_triggers_deliver_their_token_and_kinds_from_one_read() {
        let f = fixture();
        f.deploy(
            "pools",
            "v1",
            json!({
                "exits": pool_sub(json!({"mint": MINT, "events": ["migrate", "remove"]})),
                "any": pool_sub(json!({"mint": MINT})),
                "other": pool_sub(json!({"mint": OTHER, "events": ["migrate"]})),
                "all": pool_sub(json!({})),
                "trades": {"function": "main", "trigger": {"kind": "trade"}, "recovery": "replay"},
            }),
            now_ms(),
        );
        f.fake.state().market = pool_market();
        let calls = f.fake.state().events_calls;
        f.events.tick(now_ms()).await;
        // One read for the four pool subscriptions, one for the trades.
        assert_eq!(f.fake.state().events_calls - calls, 1 + 1);
        let jobs = f.active();
        let of = |name: &str| -> Vec<Value> {
            jobs.iter()
                .find(|j| j.subscription.as_deref() == Some(name))
                .map(|j| j.args["events"].as_array().unwrap().clone())
                .unwrap_or_default()
        };
        let kinds = |events: Vec<Value>| -> Vec<(String, i64)> {
            events
                .iter()
                .map(|e| {
                    assert_eq!(e["kind"], "poolEvent");
                    (
                        e["event"]["kind"].as_str().unwrap().to_string(),
                        e["event"]["publishSeq"].as_i64().unwrap(),
                    )
                })
                .collect()
        };
        assert_eq!(
            kinds(of("exits")),
            vec![("migrate".into(), 2), ("remove".into(), 7)]
        );
        assert_eq!(kinds(of("any")).len(), 3);
        assert_eq!(kinds(of("all")).len(), 4);
        assert!(of("other").is_empty(), "its migrate never came");
        // The trade id convention of history columns.
        assert_eq!(of("exits")[0]["event"]["id"], "490000:2:65535");
        assert_eq!(of("exits")[0]["event"]["market"]["tokenReserveRaw"], "1");
        // Trade triggers see the trades only.
        assert!(of("trades").iter().all(|e| e["kind"] == "trade"));
        assert_eq!(of("trades").len(), 4);
        for sub in f.subs("pools") {
            assert_eq!(sub.cursor, 8, "{}", sub.name);
        }
    }

    #[tokio::test]
    async fn pool_event_catch_up_is_batched_and_bounded_by_its_own_events() {
        let options = Options {
            delivery_batch: 2,
            ..Default::default()
        };
        let f = fixture_with(options);
        f.deploy(
            "pools",
            "v1",
            json!({"any": {"function": "main", "trigger": {"kind": "poolEvent", "mint": MINT},
                "recovery": "replay", "maxReplayEvents": 2}}),
            now_ms(),
        );
        let mut market: Vec<Value> = (1..=12).map(FakeUpstream::market_event).collect();
        for seq in [3, 6, 9, 11] {
            market[seq - 1] = FakeUpstream::pool_event(seq as i64, MINT, "add");
        }
        f.fake.state().market = market;
        let events = f.deliver().await;
        // Four events pending, two replayed: the two oldest are skipped.
        assert_eq!(
            events[0],
            json!({"kind": "gap", "reason": "replay_limit", "after": 0, "resumeAfter": 6})
        );
        let seqs: Vec<_> = events[1..]
            .iter()
            .map(|e| e["event"]["publishSeq"].as_i64().unwrap())
            .collect();
        assert_eq!(seqs, vec![9, 11]);
        assert_eq!(f.subs("pools")[0].cursor, 12);
        // A batch smaller than the backlog resumes after its last event.
        let options = Options {
            delivery_batch: 1,
            ..Default::default()
        };
        let g = fixture_with(options);
        g.deploy(
            "pools",
            "v1",
            json!({"any": pool_sub(json!({"mint": MINT}))}),
            now_ms(),
        );
        g.fake.state().market = pool_market();
        let first = g.deliver().await;
        assert_eq!(first.len(), 1);
        assert_eq!(g.subs("pools")[0].cursor, 2);
        let second = g.deliver().await;
        assert_eq!(second[0]["event"]["publishSeq"], 5);
        g.deliver().await;
        assert_eq!(g.subs("pools")[0].cursor, 8);
    }

    #[tokio::test]
    async fn pool_event_triggers_report_retention_and_skip_while_backlogged() {
        let f = fixture();
        f.deploy("pools", "v1", json!({"any": pool_sub(json!({}))}), now_ms());
        {
            let mut state = f.fake.state();
            state.market = pool_market();
            state.oldest = Some(4);
        }
        let events = f.deliver().await;
        assert_eq!(
            events[0],
            json!({"kind": "gap", "reason": "retention", "after": 0, "resumeAfter": 3})
        );
        assert_eq!(events.len(), 1 + 3);
        f.fake
            .state()
            .market
            .push(FakeUpstream::pool_event(9, MINT, "migrate"));
        f.events.tick(now_ms()).await;
        let jobs = f.active();
        assert_eq!(jobs.len(), 1);
        // Backlogged: no read, no second delivery.
        let calls = f.fake.state().events_calls;
        f.fake
            .state()
            .market
            .push(FakeUpstream::pool_event(10, MINT, "remove"));
        f.events.tick(now_ms()).await;
        assert_eq!(f.fake.state().events_calls, calls);
        assert_eq!(f.active().len(), 1);
        f.settle(&jobs[0]);
        let next = f.deliver().await;
        assert_eq!(next[0]["event"]["kind"], "remove");
    }

    #[tokio::test]
    async fn paused_programs_and_disabled_accounts_get_no_deliveries() {
        let f = fixture();
        f.deploy(
            "analysis",
            "v1",
            json!({"trades": {"function": "main", "trigger": {"kind": "trade"}, "recovery": "replay"}}),
            now_ms(),
        );
        f.fake.state().market = vec![FakeUpstream::market_event(1)];
        f.db.tx(|s| s.set_paused("alice", "analysis", true))
            .unwrap();
        f.events.tick(now_ms()).await;
        assert!(f.active().is_empty());
        f.db.tx(|s| s.set_paused("alice", "analysis", false))
            .unwrap();
        f.fake.state().disabled.insert("alice".into());
        f.events.tick(now_ms()).await;
        assert!(f.active().is_empty());
        f.fake.state().disabled.clear();
        assert_eq!(f.deliver().await.len(), 1);
    }

    #[tokio::test]
    async fn an_in_flight_poll_cannot_undo_subscription_remove() {
        in_flight_poll_cannot_undo("remove").await;
    }

    #[tokio::test]
    async fn an_in_flight_poll_cannot_undo_subscription_replace() {
        in_flight_poll_cannot_undo("replace").await;
    }

    async fn in_flight_poll_cannot_undo(change: &str) {
        let f = fixture();
        f.deploy(
            "analysis",
            "v1",
            json!({"feed": {"function": "main", "trigger": {"kind": "trade"}, "recovery": "replay", "maxReplayEvents": 1000}}),
            now_ms(),
        );
        f.fake.state().market = vec![FakeUpstream::market_event(1)];
        let entered = Arc::new(tokio::sync::Notify::new());
        let (release, released) = tokio::sync::watch::channel(false);
        let hook_entered = entered.clone();
        f.fake.set_events_hook(Some(Arc::new(move || {
            let entered = hook_entered.clone();
            let mut released = released.clone();
            Box::pin(async move {
                entered.notify_one();
                let _ = released.wait_for(|r| *r).await;
            })
        })));
        let events = f.events.clone();
        let tick = tokio::spawn(async move { events.tick(now_ms()).await });
        entered.notified().await;
        // A committed execution changes the subscription meanwhile.
        f.db.tx(|s| {
            if change == "remove" {
                s.remove_subscription("alice", "analysis", "feed")
            } else {
                let mut sub = s.subscriptions("alice", "analysis")?.remove(0);
                sub.spec.trigger = Trigger::Interval { every_ms: 1000 };
                sub.spec.recovery = Recovery::Latest;
                sub.spec.max_replay_events = 1;
                s.put_subscription("alice", "analysis", &sub)
            }
        })
        .unwrap();
        let before = f.subs("analysis");
        release.send(true).unwrap();
        tick.await.unwrap();
        assert_eq!(f.subs("analysis"), before);
        assert!(f.active().is_empty());
    }

    #[tokio::test]
    async fn price_subscriptions_lease_their_rule_and_deliver_only_matching_live_signals() {
        let f = fixture();
        f.fake.signal(&global(), json!({})); // Anterior signals are never replayed.
        f.deploy(
            "prices",
            "v1",
            json!({"rise": price_sub(json!({"mode": "rise", "factor": 2, "durationMs": 15000}))}),
            now_ms(),
        );
        assert_eq!(
            f.deliver().await,
            vec![
                json!({"kind": "priceStatus", "status": {"state": "ready", "coverageSinceMs": 0}})
            ]
        );
        assert_eq!(f.fake.state().renewals[0][0].1, global());
        let sub = f.subs("prices").remove(0);
        assert_eq!(sub.instance.as_deref(), Some("a"));
        assert_eq!(sub.cursor, 1);

        f.fake.signal(&global(), json!({"observedAtMs": 1}));
        f.fake.signal(&global(), json!({"invalidated": true}));
        f.fake.signal(
            &PriceRule {
                factor: crate::model::PriceFactor::whole(3),
                ..global()
            },
            json!({}),
        );
        f.fake.coverage_gap(OTHER, 9, "source_gap");
        assert_eq!(
            f.deliver().await,
            vec![
                json!({"kind": "priceVariation", "signal": {
                    "publishSeq": 2, "ruleId": "1", "rule": global(),
                    "series": {"mint": MINT}, "observedAtMs": 1,
                }}),
                json!({"kind": "gap", "reason": "price_coverage", "after": 4, "mint": OTHER,
                       "coverageSinceMs": 9, "cause": "source_gap"}),
            ]
        );
        assert_eq!(f.subs("prices")[0].cursor, 5);

        // A Rust restart changes the instance: the cursor restarts with an explicit gap.
        {
            let mut state = f.fake.state();
            state.price_instance = "b".into();
            state.price_items.clear();
        }
        f.events.tick(now_ms()).await;
        assert!(f.active().is_empty());
        let reset = f.deliver().await;
        assert_eq!(
            reset[0],
            json!({"kind": "gap", "reason": "source_reset", "after": 5,
                   "fromInstance": "a", "toInstance": "b", "resumeAfter": 0})
        );
        assert_eq!(f.subs("prices")[0].instance.as_deref(), Some("b"));

        // Removing the subscription releases its lease.
        f.deploy("prices", "v2", json!({}), now_ms());
        f.events.tick(now_ms()).await;
        assert!(f.fake.state().leases.is_empty());
        assert_eq!(f.fake.state().released.len(), 1);
    }

    #[tokio::test]
    async fn token_rules_ignore_other_mints_and_rejected_leases_are_reported_once() {
        let mut options = Options::default();
        options.account.max_price_subscriptions = 1;
        let f = fixture_with(options);
        f.deploy(
            "prices",
            "v1",
            json!({
                "a": price_sub(json!({"mint": MINT, "mode": "both", "factor": 11, "durationMs": 60000})),
                "b": price_sub(json!({"mode": "fall", "factor": 2, "durationMs": 15000})),
            }),
            now_ms(),
        );
        f.events.tick(now_ms()).await;
        let jobs = f.active();
        assert_eq!(jobs.len(), 2);
        let b = jobs
            .iter()
            .find(|j| j.subscription.as_deref() == Some("b"))
            .unwrap();
        assert_eq!(
            b.args["events"],
            json!([{"kind": "priceStatus", "status": {"state": "unavailable", "reason": "price_subscription_limit"}}])
        );
        for job in &jobs {
            f.settle(job);
        }
        let token = {
            let state = f.fake.state();
            assert_eq!(state.renewals[0].len(), 1);
            state.renewals[0][0].1.clone()
        };
        assert_eq!(
            serde_json::to_value(&token).unwrap(),
            json!({"scope": "token", "mint": MINT, "mode": "both", "factor": 11, "durationMs": 60000})
        );
        f.fake.coverage_gap(OTHER, 1, "x");
        f.events.tick(now_ms()).await;
        assert!(
            f.active().is_empty(),
            "other mint and repeated status are silent"
        );
        f.fake.signal(&token, json!({}));
        assert_eq!(f.deliver().await[0]["kind"], "priceVariation");
    }

    #[tokio::test]
    async fn an_idle_round_with_unchanged_leases_writes_nothing() {
        let f = fixture();
        async fn idle(f: &Fixture) -> (u64, u64) {
            let (commits, bytes) = (f.db.commits(), f.db.file_bytes());
            for _ in 0..5 {
                f.events.tick(now_ms()).await;
            }
            (f.db.commits() - commits, f.db.file_bytes() - bytes)
        }
        // No subscription: the lease table stays empty and untouched.
        f.events.tick(now_ms()).await;
        assert_eq!(idle(&f).await, (0, 0), "no subscription");
        // A bound lease, unchanged from round to round.
        f.deploy(
            "prices",
            "v1",
            json!({"rise": price_sub(json!({"mode": "rise", "factor": 2, "durationMs": 15000}))}),
            now_ms(),
        );
        let commits = f.db.commits();
        f.deliver().await;
        assert!(f.db.commits() > commits, "the new lease is saved");
        let saved = f.db.read(|s| s.price_leases()).unwrap();
        assert_eq!(saved.len(), 1);
        // Every rewrite of the lease table inserts its rows again.
        f.db.exec_batch(
            "CREATE TABLE lease_writes(n INTEGER);
             CREATE TRIGGER lease_written AFTER INSERT ON price_leases
             BEGIN INSERT INTO lease_writes VALUES(1); END;",
        )
        .unwrap();
        let lease_writes = |f: &Fixture| -> i64 {
            f.db.read(|s| {
                Ok(s.conn
                    .query_row("SELECT COUNT(*) FROM lease_writes", [], |r| r.get(0))?)
            })
            .unwrap()
        };
        let commits = f.db.commits();
        for _ in 0..5 {
            f.events.tick(now_ms()).await;
        }
        assert_eq!(lease_writes(&f), 0);
        // What is left of an idle round with one subscription: its poll's
        // commit (the subscription's progress), not the leases.
        assert_eq!(f.db.commits() - commits, 5);
        assert_eq!(f.db.read(|s| s.price_leases()).unwrap(), saved);
        // A change is still written: the lease goes with its subscription.
        f.deploy("prices", "v2", json!({}), now_ms());
        f.events.tick(now_ms()).await;
        assert!(f.db.read(|s| s.price_leases()).unwrap().is_empty());
        assert_eq!(idle(&f).await, (0, 0));
    }

    #[tokio::test]
    async fn events_reload_persisted_leases() {
        let f = fixture();
        f.deploy(
            "prices",
            "v1",
            json!({"rise": price_sub(json!({"mode": "rise", "factor": 2, "durationMs": 15000}))}),
            now_ms(),
        );
        f.deliver().await;
        let saved = f.db.tx(|s| s.price_leases()).unwrap();
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0].1["state"]["kind"], "bound");
        // A new orchestrator on the same database: no lease_recovery gap, no repeated status.
        let restarted = Events::new(
            f.db.clone(),
            Arc::new(Options::default()),
            f.fake.clone(),
            Arc::new(|_: &str, _: &str| false),
            Arc::new(tokio::sync::Notify::new()),
        );
        f.fake.signal(&global(), json!({}));
        restarted.tick(now_ms()).await;
        let jobs = f.active();
        assert_eq!(jobs.len(), 1);
        let events = f.settle(&jobs[0]);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["kind"], "priceVariation");
    }
}
