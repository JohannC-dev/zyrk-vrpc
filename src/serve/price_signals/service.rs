//! One owner for price state. Publication never waits for this worker.
use super::{Engine, RuleSpec};
use crate::serve::{
    ops::Op,
    query::{api_err, now_ms},
};
use anyhow::Result;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender},
    },
    time::{Duration, Instant},
};

const QUEUE: usize = 4096;
const DEADLINE: Duration = Duration::from_millis(1500);
type Request = Box<dyn FnOnce(&mut Engine, i64) -> Result<Value> + Send>;
enum Work {
    Observe(Box<Op>, i64, i64),
    Invalidate(&'static str),
    Row(Value),
    Request(Request, SyncSender<Result<Value>>, Instant),
}
struct Command {
    generation: u64,
    now: i64,
    work: Work,
}
#[derive(Clone)]
pub struct PriceService {
    tx: SyncSender<Command>,
    generation: Arc<AtomicU64>,
}
impl PriceService {
    pub fn new(now: i64) -> Self {
        Self::start(now, QUEUE)
    }
    fn start(now: i64, capacity: usize) -> Self {
        let (tx, rx) = mpsc::sync_channel(capacity);
        let generation = Arc::new(AtomicU64::new(0));
        let marker = generation.clone();
        std::thread::Builder::new()
            .name("price-signals".into())
            .spawn(move || run(rx, marker, now))
            .expect("price worker");
        Self { tx, generation }
    }
    fn publish(&self, work: Work, now: i64) {
        let generation = self.generation.load(Ordering::SeqCst);
        if self
            .tx
            .try_send(Command {
                generation,
                now,
                work,
            })
            .is_err()
        {
            self.generation.fetch_add(1, Ordering::SeqCst);
        }
    }
    pub fn observe(&self, op: &Op, seq: i64, now: i64, lag: i64) {
        if op.quote_mint != crate::serve::ops::SOL_MINT {
            return;
        }
        if op.mint.len() > 64 || op.pool_id.len() > 64 || op.protocol.len() > 32 {
            self.invalidate(now, "unknown_price_series");
            return;
        }
        let point = Op {
            mint: op.mint.clone(),
            pool_id: op.pool_id.clone(),
            protocol: op.protocol.clone(),
            quote_mint: op.quote_mint.clone(),
            trader: None,
            token_owner: None,
            side: op.side,
            token_raw: op.token_raw,
            quote_raw: op.quote_raw,
            decimals: op.decimals,
            quote_decimals: op.quote_decimals,
            ts_ms: op.ts_ms,
            slot: 0,
            op_index: 0,
            ops_in_row: 0,
            signature: None,
            received_ms: op.received_ms,
            price: None,
            price_sol: None,
            price_usd: None,
            quote_price_usd: None,
            quote_price_sol: None,
            usd_micro: None,
            market: None,
        };
        self.publish(Work::Observe(Box::new(point), seq, lag), now);
    }
    pub fn invalidate(&self, now: i64, reason: &'static str) {
        self.publish(Work::Invalidate(reason), now);
    }
    pub fn invalidate_row(&self, row: &Value, now: i64) {
        if row["quoteMint"]
            .as_str()
            .is_some_and(|q| q != crate::serve::ops::SOL_MINT)
        {
            return;
        }
        // Never retain an unbounded source row in the queue.
        self.publish(Work::Row(json!({"mint":row["mint"].as_str().filter(|s|s.len()<=44),"quoteMint":row["quoteMint"].as_str().filter(|s|s.len()<=44)})),now);
    }
    fn request(
        &self,
        now: i64,
        f: impl FnOnce(&mut Engine, i64) -> Result<Value> + Send + 'static,
    ) -> Result<Value> {
        let (tx, rx) = mpsc::sync_channel(1);
        let command = Command {
            generation: self.generation.load(Ordering::SeqCst),
            now,
            work: Work::Request(Box::new(f), tx, Instant::now() + DEADLINE),
        };
        self.tx.try_send(command).map_err(|_| unavailable())?;
        rx.recv_timeout(DEADLINE).map_err(|_| unavailable())?
    }
    pub fn upsert(&self, id: &str, spec: RuleSpec, now: i64) -> Result<Value> {
        let id = id.to_owned();
        self.request(now, move |e, t| e.upsert(&id, spec, t))
    }
    pub fn release(&self, id: &str, now: i64) -> Result<Value> {
        self.release_many(vec![id.to_owned()], now)
    }
    pub fn release_many(&self, ids: Vec<String>, now: i64) -> Result<Value> {
        self.request(now, move |e, t| Ok(e.release_many(&ids, t)))
    }
    pub fn upsert_many(&self, leases: Vec<(String, RuleSpec)>, now: i64) -> Result<Value> {
        self.request(now, move |e, t| {
            let results: Vec<_> = leases
                .into_iter()
                .map(|(id, spec)| super::wire::batch_entry(&id, e.upsert(&id, spec, t)))
                .collect();
            Ok(json!({"results":results}))
        })
    }
    pub fn events(
        &self,
        after: i64,
        limit: usize,
        now: i64,
        only: Option<Vec<u64>>,
    ) -> Result<Value> {
        self.request(now, move |e, t| {
            Ok(e.events(after, limit, t, only.as_deref()))
        })
    }
}
fn unavailable() -> anyhow::Error {
    api_err(503, "price_worker_unavailable", json!({}))
}
fn run(rx: Receiver<Command>, marker: Arc<AtomicU64>, now: i64) {
    let mut engine = Engine::new(now);
    let mut generation = 0;
    let mut clock = now;
    loop {
        let command = rx.recv_timeout(Duration::from_millis(250));
        let current = marker.load(Ordering::SeqCst);
        if current != generation {
            clock = clock.max(now_ms());
            engine.invalidate(clock, "price_queue_overflow");
            generation = current;
        }
        match command {
            Ok(Command {
                generation: sent,
                now,
                work,
            }) => {
                clock = clock.max(now);
                match work {
                    Work::Request(f, reply, deadline) => {
                        if Instant::now() >= deadline {
                            continue;
                        }
                        let result = if sent == generation {
                            f(&mut engine, clock)
                        } else {
                            Err(unavailable())
                        };
                        let result = if marker.load(Ordering::SeqCst) == generation {
                            result
                        } else {
                            Err(unavailable())
                        };
                        let _ = reply.try_send(result);
                    }
                    _ if sent != generation => {}
                    Work::Observe(op, seq, lag) => engine.observe(&op, seq, clock, lag),
                    Work::Invalidate(reason) => engine.invalidate(clock, reason),
                    Work::Row(row) => engine.invalidate_row(&row, clock),
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                clock = clock.max(now_ms());
                engine.maintain(clock);
            }
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::journal::Stream;
    use std::thread;
    #[test]
    fn slow_price_work_does_not_block_volume_publication() {
        let now = now_ms();
        let mut stream = Stream::new(now);
        let service = stream.prices.clone();
        let (entered, started) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let task = thread::spawn(move || {
            service.request(now, move |_, _| {
                entered.send(()).unwrap();
                gate.recv().unwrap();
                Ok(json!({}))
            })
        });
        started.recv_timeout(Duration::from_secs(1)).unwrap();
        let row = json!({"_liveLine":1,"_receivedMs":now,"timestamp":now,"mint":"mint","quoteMint":crate::serve::ops::SOL_MINT,"pool":"pump","block":1,"decimals":6,"quoteDecimals":9,"breakdown":[{"action":"buy","tokenAmount":1,"quoteAmount":1}]});
        // Publication must finish while the price worker is still held at the gate.
        stream
            .publish_row(&row, now / 3_600_000, now, 30_000)
            .unwrap();
        // A source invalidation is also nonblocking.
        stream.prices.invalidate(now, "source_gap");
        assert_eq!(
            stream.events(0, 100, now)["items"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        release.send(()).unwrap();
        task.join().unwrap().unwrap();
    }
    #[test]
    fn overflow_revokes_queued_observations_and_reports_gap() {
        let now = now_ms();
        let service = PriceService::start(now, 1);
        let blocked = service.clone();
        let (entered, started) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let task = thread::spawn(move || {
            blocked.request(now, move |e, t| {
                e.upsert(
                    "a",
                    RuleSpec {
                        scope: "global".into(),
                        mint: None,
                        mode: super::super::Mode::Rise,
                        factor: super::super::Factor::whole(2),
                        duration_ms: 15_000,
                    },
                    t,
                )?;
                entered.send(()).unwrap();
                gate.recv().unwrap();
                Ok(json!({}))
            })
        });
        started.recv_timeout(Duration::from_secs(1)).unwrap();
        service.invalidate(now, "old_queued_gap");
        service.invalidate(now, "lost_gap");
        release.send(()).unwrap();
        assert!(task.join().unwrap().is_err());
        // Blocking send is test-only, to put the inspection after the discarded command.
        let (tx, rx) = mpsc::sync_channel(1);
        service
            .tx
            .send(Command {
                generation: service.generation.load(Ordering::SeqCst),
                now,
                work: Work::Request(
                    Box::new(|e, t| Ok(e.events(0, 100, t, None))),
                    tx,
                    Instant::now() + DEADLINE,
                ),
            })
            .unwrap();
        let page = rx.recv_timeout(DEADLINE).unwrap().unwrap();
        assert_eq!(page["gap"], true);
        assert_eq!(page["rules"][0]["reason"], "price_queue_overflow");
        assert_eq!(page["rules"][0]["state"], "warming_up");
        assert_eq!(page["statistics"]["series"], 0);
    }
}
