//! Solana JSON-RPC source: the transaction order of finalized blocks from
//! `getBlock` with `transactionDetails: "signatures"` (~30 KB per block, no
//! events), for rows that still carry their signature (live rows,
//! `sigs.bin`).
//!
//! Coverage is exact like the SQD portal's: `getBlocks` lists the finalized
//! blocks of a range (a slot it does not list was skipped or abandoned), and
//! every block must name the previous listed one as its parent (slot and
//! hash), so a missing or forked block fails instead of being skipped.
//!
//! Several endpoints (keys inside their URLs, read from the environment,
//! never from the command line) are tried in turn; one that answers 429 or
//! fails cools down. Blocks are fetched by a few workers in parallel and
//! handed over in slot order.
use super::*;
use serde_json::json;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Environment variable naming the endpoints, comma separated.
pub const URLS_ENV: &str = "ORDER_RPC_URLS";
pub const DEFAULT_URL: &str = "https://api.mainnet-beta.solana.com";
/// `getBlocks` accepts at most 500 000 slots; a smaller span bounds the
/// blocks held before they are handed over.
const SPAN: u64 = 2000;
const BODY_LIMIT: u64 = 64 << 20;

#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct FetchStats {
    pub requests: u64,
    pub retries: u64,
    pub rate_limited: u64,
    pub blocks: u64,
    /// Response bytes received (uncompressed).
    pub bytes: u64,
    pub seconds: f64,
}

struct Endpoint {
    url: String,
    cool_until: Instant,
}

pub struct Rpc {
    agent: ureq::Agent,
    endpoints: Mutex<Vec<Endpoint>>,
    stats: Mutex<FetchStats>,
    /// Parallel `getBlock` workers.
    pub workers: usize,
    /// Longest wait for an answer before giving up a range.
    pub max_wait: Duration,
}

enum Answer {
    Ok(Value),
    /// The node has no block there (skipped, or not yet / no longer kept).
    Missing(i64),
}

impl Rpc {
    pub fn new(urls: &[String], workers: usize) -> Result<Rpc> {
        ensure!(!urls.is_empty(), "no RPC endpoint");
        ensure!((1..=16).contains(&workers), "between 1 and 16 workers");
        for u in urls {
            ensure!(
                u.starts_with("https://") || u.starts_with("http://127.0.0.1:"),
                "RPC endpoints must use HTTPS"
            );
        }
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(60)))
            .user_agent("token-history/0.1")
            .build()
            .into();
        let now = Instant::now();
        Ok(Rpc {
            agent,
            endpoints: Mutex::new(
                urls.iter()
                    .map(|u| Endpoint {
                        url: u.clone(),
                        cool_until: now,
                    })
                    .collect(),
            ),
            stats: Mutex::new(FetchStats::default()),
            workers,
            max_wait: Duration::from_secs(600),
        })
    }

    /// Endpoints from `ORDER_RPC_URLS`, else the public mainnet RPC.
    pub fn from_env(workers: usize) -> Result<Rpc> {
        let urls: Vec<String> = std::env::var(URLS_ENV)
            .unwrap_or_else(|_| DEFAULT_URL.into())
            .split(',')
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .collect();
        Rpc::new(&urls, workers)
    }

    pub fn stats(&self) -> FetchStats {
        self.stats.lock().unwrap().clone()
    }

    /// The endpoint ready soonest (round robin among the ready ones).
    fn pick(&self) -> (usize, String, Duration) {
        let mut eps = self.endpoints.lock().unwrap();
        let now = Instant::now();
        let (i, e) = eps
            .iter()
            .enumerate()
            .min_by_key(|(_, e)| e.cool_until)
            .unwrap();
        let wait = e.cool_until.saturating_duration_since(now);
        let url = e.url.clone();
        // Rotate: the next pick prefers another endpoint.
        eps[i].cool_until = eps[i].cool_until.max(now) + Duration::from_millis(1);
        (i, url, wait)
    }

    fn cool(&self, i: usize, secs: u64) {
        let mut eps = self.endpoints.lock().unwrap();
        eps[i].cool_until = Instant::now() + Duration::from_secs(secs);
    }

    /// One JSON-RPC call, retried on overload, network errors and cut
    /// bodies, on the next endpoint.
    fn call(&self, method: &str, params: Value) -> Result<Answer> {
        let started = Instant::now();
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        loop {
            ensure!(
                started.elapsed() < self.max_wait,
                "RPC {method}: no answer for {:?}",
                self.max_wait
            );
            let (i, url, wait) = self.pick();
            if !wait.is_zero() {
                std::thread::sleep(wait);
            }
            self.stats.lock().unwrap().requests += 1;
            let cool = match self.agent.post(&url).send_json(&body) {
                Ok(mut r) => match r.status().as_u16() {
                    200 => match r
                        .body_mut()
                        .with_config()
                        .limit(BODY_LIMIT)
                        .read_to_string()
                    {
                        Ok(text) => {
                            self.stats.lock().unwrap().bytes += text.len() as u64;
                            let v: Value = serde_json::from_str(&text)?;
                            if !v["result"].is_null() {
                                return Ok(Answer::Ok(v["result"].clone()));
                            }
                            match v["error"]["code"].as_i64() {
                                // Skipped, or missing in long-term storage.
                                Some(c @ (-32007 | -32009 | -32004 | -32001)) => {
                                    return Ok(Answer::Missing(c));
                                }
                                Some(429 | -32429 | -32029) => 5,
                                _ => bail!(
                                    "RPC {method}: {}",
                                    v["error"].to_string().chars().take(200).collect::<String>()
                                ),
                            }
                        }
                        Err(_) => 2,
                    },
                    429 => {
                        self.stats.lock().unwrap().rate_limited += 1;
                        r.headers()
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
                            .unwrap_or(5)
                            .clamp(1, 60)
                    }
                    500 | 502 | 503 | 504 | 529 => 5,
                    code => bail!("RPC {method}: HTTP {code}"),
                },
                Err(_) => 2,
            };
            self.stats.lock().unwrap().retries += 1;
            self.cool(i, cool);
        }
    }

    /// Finalized blocks of `from..=to` the cluster lists, after checking
    /// some endpoint has finalized past `to`.
    fn listed(&self, from: u64, to: u64) -> Result<Vec<u64>> {
        let Answer::Ok(head) = self.call("getSlot", json!([{"commitment": "finalized"}]))? else {
            bail!("RPC getSlot: no answer");
        };
        let head = head.as_u64().context("finalized slot")?;
        ensure!(head >= to, "RPC: slot {to} not finalized yet (head {head})");
        let Answer::Ok(list) =
            self.call("getBlocks", json!([from, to, {"commitment": "finalized"}]))?
        else {
            bail!("RPC getBlocks {from}..={to}: no answer");
        };
        list.as_array()
            .context("getBlocks list")?
            .iter()
            .map(|s| s.as_u64().context("getBlocks slot"))
            .collect()
    }

    /// One listed block. A node that says it has none (late, pruned) is
    /// retried on the next endpoint: the cluster listed it.
    fn block(&self, slot: u64) -> Result<LinkedBlock> {
        let params = json!([slot, {"transactionDetails": "signatures", "rewards": false,
            "maxSupportedTransactionVersion": 1, "commitment": "finalized"}]);
        let started = Instant::now();
        loop {
            match self.call("getBlock", params.clone())? {
                Answer::Ok(v) => return decode_block(slot, &v),
                Answer::Missing(code) => {
                    ensure!(
                        started.elapsed() < self.max_wait,
                        "RPC: listed block {slot} not served ({code})"
                    );
                    self.stats.lock().unwrap().retries += 1;
                    std::thread::sleep(Duration::from_millis(500));
                }
            }
        }
    }

    /// Every finalized block of `from..=to`, in order, each linked to the
    /// previous one (`prev`: slot and hash of the block before `from`, when
    /// known).
    pub fn blocks_linked(
        &self,
        from: u64,
        to: u64,
        prev: &mut Option<(u64, String)>,
        f: &mut dyn FnMut(ChainBlock) -> Result<()>,
    ) -> Result<()> {
        let t0 = Instant::now();
        let mut start = from;
        while start <= to {
            let end = to.min(start + SPAN - 1);
            let slots = self.listed(start, end)?;
            let next = std::sync::atomic::AtomicUsize::new(0);
            let got: Mutex<Vec<Option<Result<LinkedBlock>>>> =
                Mutex::new((0..slots.len()).map(|_| None).collect());
            std::thread::scope(|s| {
                for _ in 0..self.workers.min(slots.len().max(1)) {
                    s.spawn(|| {
                        loop {
                            let k = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            let Some(&slot) = slots.get(k) else { return };
                            let r = self.block(slot);
                            let stop = r.is_err();
                            got.lock().unwrap()[k] = Some(r);
                            if stop {
                                // Let the others finish; the error is reported in order.
                                next.store(usize::MAX / 2, std::sync::atomic::Ordering::Relaxed);
                                return;
                            }
                        }
                    });
                }
            });
            for (k, b) in got.into_inner().unwrap().into_iter().enumerate() {
                let b = b.with_context(|| format!("RPC: block {} not fetched", slots[k]))??;
                ensure!(
                    b.slot == slots[k],
                    "RPC: block {} answered for {}",
                    b.slot,
                    slots[k]
                );
                if let Some((ps, ph)) = prev.as_ref() {
                    ensure!(
                        b.parent_slot == *ps && &b.block.parent_hash == ph,
                        "RPC: block {} does not follow block {ps} (parent {} {})",
                        b.slot,
                        b.parent_slot,
                        b.block.parent_hash
                    );
                }
                *prev = Some((b.slot, b.block.hash.clone()));
                self.stats.lock().unwrap().blocks += 1;
                f(b.block)?;
            }
            start = end + 1;
        }
        self.stats.lock().unwrap().seconds += t0.elapsed().as_secs_f64();
        Ok(())
    }
}

/// A `getBlock` answer with its parent slot (for the link check).
pub struct LinkedBlock {
    pub slot: u64,
    pub parent_slot: u64,
    pub block: ChainBlock,
}

/// The block of a `getBlock` answer (`transactionDetails: "signatures"`):
/// transaction `i` is the `i`-th signature.
pub fn decode_block(slot: u64, v: &Value) -> Result<LinkedBlock> {
    let txs = v["signatures"]
        .as_array()
        .context("block signatures")?
        .iter()
        .enumerate()
        .map(|(i, s)| -> Result<ChainTx> {
            Ok(ChainTx {
                index: u32::try_from(i)?,
                signature: Some(s.as_str().and_then(sig).context("signature")?),
                fee_payer: None,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(LinkedBlock {
        slot,
        parent_slot: v["parentSlot"].as_u64().context("parent slot")?,
        block: ChainBlock {
            slot,
            time: v["blockTime"].as_i64().context("block time")?,
            hash: v["blockhash"].as_str().context("block hash")?.to_owned(),
            parent_hash: v["previousBlockhash"]
                .as_str()
                .context("previous block hash")?
                .to_owned(),
            txs,
            events: Vec::new(),
            events_known: false,
        },
    })
}

impl hour::BlockSource for Rpc {
    fn blocks(
        &mut self,
        from: u64,
        to: u64,
        f: &mut dyn FnMut(ChainBlock) -> Result<()>,
    ) -> Result<()> {
        self.blocks_linked(from, to, &mut None, f)
    }
    fn fetch_stats(&self) -> Value {
        serde_json::to_value(self.stats()).unwrap_or(Value::Null)
    }
    fn exact_coverage(&self) -> bool {
        true
    }
}
