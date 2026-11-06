use super::{
    MIN_QUOTE_RAW,
    model::{Match, Point, Proof, SeriesKey},
};
use crate::serve::ops::SOL_MINT;
use serde_json::{Value, json};
use std::collections::VecDeque;
const MAX_EVENTS: usize = 10_000;
const MAX_EVENT_BYTES: usize = 8 << 20;
pub(super) struct EventBuffer {
    pub instance: String,
    pub head: i64,
    events: VecDeque<(Value, usize)>,
    pub event_bytes: usize,
}
impl Point {
    fn json(self) -> Value {
        json!({"timeMs":self.time,"quoteRaw":self.quote.to_string(),"tokenRaw":self.token.to_string(),"operationSeq":self.seq})
    }
}
impl Proof {
    fn json(self) -> Value {
        json!({"start":self.start.json(),"end":self.end.json(),"elapsedMs":self.end.time-self.start.time})
    }
}
impl EventBuffer {
    pub fn new() -> Self {
        Self {
            instance: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
                .to_string(),
            head: 0,
            events: VecDeque::new(),
            event_bytes: 0,
        }
    }
    pub fn invalidate(&mut self) {
        self.events.clear();
        self.event_bytes = 0;
        self.head += 1;
    }
    pub fn invalidate_mint(&mut self, mint: &str, now: i64, reason: &str, epoch: u64) {
        // Preserve sequence continuity and delivery for unaffected mints.
        for (event, bytes) in &mut self.events {
            if event["series"]["mint"] == mint && event["invalidated"] != true {
                event["invalidated"] = true.into();
                let updated = event.to_string().len();
                self.event_bytes = self.event_bytes - *bytes + updated;
                *bytes = updated;
            }
        }
        self.head += 1;
        self.push(json!({"type":"coverage_gap","metric":"price_variation","publishSeq":self.head,
            "instance":self.instance,"epoch":epoch,"mint":mint,"coverageSinceMs":now,"reason":reason}));
    }
    pub fn signal(&mut self, key: &SeriesKey, point: Point, now: i64, epoch: u64, found: Match) {
        let Match {
            rule: id,
            spec: rule,
            legs,
            since: coverage_since,
        } = found;
        let legs: Vec<_> = legs
            .into_iter()
            .enumerate()
            .filter_map(|(dir, p)| {
                p.map(|p| json!({"direction":if dir==0 {"rise"}else{"fall"},"proof":p.json()}))
            })
            .collect();
        self.head += 1;
        let event = json!({"type":"signal","publishSeq":self.head,"ruleId":id.to_string(),"instance":self.instance,"epoch":epoch,
                "metric":"price_variation","series":key,"quoteMint":SOL_MINT,"rule":rule,"legs":legs,
                "coverageSinceMs":coverage_since,"observedAtMs":point.time,"emittedAtMs":now,"minimumQuoteRaw":MIN_QUOTE_RAW.to_string(),
                "priceBasis":"average_execution_price","sharedEndpointsAllowed":true,"timestampOrder":"provider"});
        self.push(event);
    }
    fn push(&mut self, event: Value) {
        let bytes = event.to_string().len();
        self.events.push_back((event, bytes));
        self.event_bytes += bytes;
        while self.events.len() > MAX_EVENTS || self.event_bytes > MAX_EVENT_BYTES {
            self.event_bytes -= self.events.pop_front().unwrap().1;
        }
    }
    pub fn page(&self, after: i64, limit: usize, statuses: Vec<Value>, stats: Value) -> Value {
        let oldest = self
            .events
            .front()
            .and_then(|(v, _)| v["publishSeq"].as_i64())
            .unwrap_or(self.head + 1);
        let items: Vec<_> = self
            .events
            .iter()
            .filter(|(v, _)| v["publishSeq"].as_i64().unwrap() > after)
            .take(limit)
            .map(|(v, _)| v)
            .collect();
        json!({"contract":2,"instance":self.instance,"headSeq":self.head,"oldestSeq":oldest,"gap":after<oldest-1 || after>self.head,"items":items,"rules":statuses,"durable":false,"statistics":stats})
    }
}

pub(super) fn batch_entry(id: &str, result: anyhow::Result<Value>) -> Value {
    let (status, body) = match result {
        Ok(body) => (200, body),
        Err(e) => match e.downcast_ref::<crate::serve::query::ApiError>() {
            Some(a) => (a.status, json!({"error":a.code,"detail":a.detail})),
            None => (500, json!({"error":"internal"})),
        },
    };
    json!({"id":id,"status":status,"body":body})
}
