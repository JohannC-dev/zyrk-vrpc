//! Finality check through free public RPCs: which slots of a range have a
//! finalized block. A row whose slot has none is a phantom trade
//! (`flags::NOT_FINALIZED`): PumpAPI published it from a block the
//! finalized chain skipped.
//!
//! `getBlocks(start, end)` lists the confirmed slots of a range (up to
//! 500,000 slots per request), so one stored hour (~9,000 slots) costs a
//! request or two. The slots are only trusted when `getSlot` (finalized) is
//! at or past the range end, and when the answer is dense enough to be a real
//! answer (a node missing that history answers an empty or short list). Each
//! URL is tried in turn (PublicNode first); overloads and errors move to the
//! next one, a full round without answer waits before the next round.
//!
//! The order file written from this source holds only finality: every row
//! of a finalized slot gets `UNKNOWN_NOT_COVERED` (no transaction index),
//! the others `NOT_FINALIZED`. Readers then keep the provider order with
//! `orderFallback`, and still see the phantom trades.
use super::*;
use serde_json::json;
use std::time::{Duration, Instant};

/// Free public RPCs, no key, tried in this order. PublicNode keeps a few
/// days of blocks (older ranges answer "cleaned up"), the Solana public RPC
/// the whole history (measured 10 November).
pub const DEFAULT_URLS: &[&str] = &[
    "https://solana-rpc.publicnode.com",
    "https://api.mainnet-beta.solana.com",
];
/// Largest range of one `getBlocks`.
pub const MAX_RANGE: u64 = 500_000;
/// Smallest range a slow node is asked for. Old blocks come from a slower
/// store on the Solana public RPC: 9,000 slots time out, 1,000 take ~8 s,
/// where PublicNode answers 200,000 recent slots in 0.15 s (10 November).
pub const MIN_RANGE: u64 = 1_000;
/// A range of at least this many slots must have at least half of them
/// confirmed (mainnet skips a few percent); fewer means the node lacks the
/// history, and its answer is refused.
const DENSE_FROM: u64 = 64;
/// Slots the finalized head must be past the range end (~30 s beyond the
/// ~13 s finalization) before a slot without block is called skipped.
pub const MARGIN: u64 = 75;

#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct FinalityStats {
    pub requests: u64,
    pub retries: u64,
    pub slots_checked: u64,
    pub slots_without_block: u64,
    pub seconds: f64,
}

pub struct Rpcs {
    agent: ureq::Agent,
    urls: Vec<String>,
    /// Range of one `getBlocks` per URL: starts at [`MAX_RANGE`], divided
    /// by 4 (down to [`MIN_RANGE`]) each time the URL times out.
    ranges: Vec<u64>,
    /// The URL tried first (the last one that answered).
    current: usize,
    /// Least time between two requests (politeness on free endpoints).
    pub interval: Duration,
    last: Option<Instant>,
    /// Longest time without any good answer before giving up.
    pub max_wait: Duration,
    /// Pause after a full round of failures (doubled up to 60 s).
    pub backoff: Duration,
    pub stats: FinalityStats,
}

impl Rpcs {
    pub fn new(urls: Vec<String>) -> Result<Rpcs> {
        ensure!(!urls.is_empty(), "no finality RPC URL");
        for u in &urls {
            ensure!(
                u.starts_with("https://") || u.starts_with("http://127.0.0.1:"),
                "finality RPC must use HTTPS: {u}"
            );
        }
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(30)))
            .user_agent("token-history/0.1")
            .build()
            .into();
        Ok(Rpcs {
            agent,
            ranges: vec![MAX_RANGE; urls.len()],
            urls,
            current: 0,
            interval: Duration::from_millis(250),
            last: None,
            max_wait: Duration::from_secs(900),
            backoff: Duration::from_secs(5),
            stats: FinalityStats::default(),
        })
    }

    /// `ORDER_RPC_URLS` (comma separated) or [`DEFAULT_URLS`];
    /// `ORDER_RPC_INTERVAL_MS` overrides the pause between requests.
    pub fn from_env() -> Result<Rpcs> {
        let urls: Vec<String> = match std::env::var("ORDER_RPC_URLS") {
            Ok(v) if !v.trim().is_empty() => v
                .split(',')
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .collect(),
            _ => DEFAULT_URLS.iter().map(|s| s.to_string()).collect(),
        };
        let mut r = Rpcs::new(urls)?;
        if let Ok(ms) = std::env::var("ORDER_RPC_INTERVAL_MS") {
            r.interval = Duration::from_millis(ms.trim().parse().context("ORDER_RPC_INTERVAL_MS")?);
        }
        Ok(r)
    }

    /// One JSON-RPC call on one URL: the `result`, or why not.
    fn call_one(&mut self, url: &str, method: &str, params: &Value) -> Result<Value> {
        if let Some(l) = self.last {
            let since = l.elapsed();
            if since < self.interval {
                std::thread::sleep(self.interval - since);
            }
        }
        self.last = Some(Instant::now());
        self.stats.requests += 1;
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let mut r = self.agent.post(url).send_json(body)?;
        let code = r.status().as_u16();
        ensure!(code == 200, "HTTP {code}");
        let v: Value = serde_json::from_str(&r.body_mut().read_to_string()?)?;
        if let Some(e) = v.get("error") {
            bail!("RPC error {e}");
        }
        v.get("result").cloned().context("no result")
    }

    /// `call_one` over the URLs in turn until one answers with something
    /// `check` accepts; `params` and `check` get the range of the URL.
    fn call<T>(
        &mut self,
        method: &str,
        params: impl Fn(u64) -> Value,
        check: impl Fn(&Value, u64) -> Result<T>,
    ) -> Result<T> {
        let started = Instant::now();
        let mut pause = self.backoff;
        loop {
            for k in 0..self.urls.len() {
                let i = (self.current + k) % self.urls.len();
                let (url, range) = (self.urls[i].clone(), self.ranges[i]);
                match self
                    .call_one(&url, method, &params(range))
                    .and_then(|v| check(&v, range))
                {
                    Ok(t) => {
                        self.current = i;
                        return Ok(t);
                    }
                    Err(e) => {
                        self.stats.retries += 1;
                        if e.downcast_ref::<ureq::Error>().is_some() {
                            // Timeout or cut connection: ask less next time.
                            self.ranges[i] = (range / 4).max(MIN_RANGE);
                        }
                        eprintln!("finality: {url} {method}: {e:#}; next RPC");
                    }
                }
            }
            ensure!(
                started.elapsed() < self.max_wait,
                "finality: no RPC answered {method} for {:?}",
                self.max_wait
            );
            std::thread::sleep(pause);
            pause = (pause * 2).min(Duration::from_secs(60));
        }
    }

    /// Highest finalized slot.
    pub fn finalized_slot(&mut self) -> Result<u64> {
        self.call(
            "getSlot",
            |_| json!([{"commitment": "finalized"}]),
            |v, _| v.as_u64().context("slot"),
        )
    }

    /// Slots of `from..=to` with a finalized block. Fails while `to` is not
    /// finalized yet: a slot is never called skipped before that.
    pub fn finalized_blocks(&mut self, from: u64, to: u64) -> Result<Vec<u64>> {
        ensure!(from <= to, "empty range");
        let head = self.finalized_slot()?;
        ensure!(
            head >= to + MARGIN,
            "slot {to} is not finalized yet (finalized head {head})"
        );
        let mut out = Vec::new();
        let mut a = from;
        while a <= to {
            let end = |range: u64| to.min(a + range - 1);
            let (b, slots) = self.call(
                "getBlocks",
                |range| json!([a, end(range), {"commitment": "finalized"}]),
                |v, range| {
                    let b = end(range);
                    let s: Vec<u64> = v
                        .as_array()
                        .context("slot list")?
                        .iter()
                        .map(|x| x.as_u64().context("slot"))
                        .collect::<Result<_>>()?;
                    ensure!(
                        s.iter().all(|x| (a..=b).contains(x)) && s.windows(2).all(|w| w[0] < w[1]),
                        "slots out of range or unsorted"
                    );
                    let len = b - a + 1;
                    ensure!(
                        len < DENSE_FROM || s.len() as u64 * 2 >= len,
                        "only {} blocks in {len} slots: history missing on this node",
                        s.len()
                    );
                    Ok((b, s))
                },
            )?;
            self.stats.slots_checked += b - a + 1;
            self.stats.slots_without_block += b - a + 1 - slots.len() as u64;
            out.extend(slots);
            a = b + 1;
        }
        Ok(out)
    }
}

impl hour::BlockSource for Rpcs {
    fn blocks(
        &mut self,
        from: u64,
        to: u64,
        f: &mut dyn FnMut(ChainBlock) -> Result<()>,
    ) -> Result<()> {
        let t0 = Instant::now();
        let slots = self.finalized_blocks(from, to);
        self.stats.seconds += t0.elapsed().as_secs_f64();
        for slot in slots? {
            f(ChainBlock {
                slot,
                time: 0,
                hash: String::new(),
                parent_hash: String::new(),
                txs: vec![],
                events: vec![],
            })?;
        }
        Ok(())
    }
    fn fetch_stats(&self) -> Value {
        serde_json::to_value(&self.stats).unwrap_or(Value::Null)
    }
    fn exact_coverage(&self) -> bool {
        true
    }
    fn finality_only(&self) -> bool {
        true
    }
}
