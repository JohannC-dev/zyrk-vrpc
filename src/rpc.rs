use std::{
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};

use crate::{decode, store::Store};

pub trait BlockSource {
    fn finalized_slot(&mut self) -> Result<u64>;
    fn first_available(&mut self) -> Result<u64>;
    fn slots(&mut self, start: u64, end: u64) -> Result<Vec<u64>>;
    fn block(&mut self, slot: u64) -> Result<Value>;
}

pub struct Rpc {
    agent: ureq::Agent,
    endpoint: String,
    interval: Duration,
    last_request: Option<Instant>,
    cancel: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
}

impl Rpc {
    pub fn new(endpoint: String, interval: Duration) -> Result<Self> {
        ensure!(
            endpoint.starts_with("https://")
                || endpoint.starts_with("http://127.0.0.1:")
                || endpoint.starts_with("http://localhost:"),
            "RPC must use HTTPS or local HTTP"
        );
        ensure!(
            interval >= Duration::from_millis(50),
            "RPC interval must be at least 50ms"
        );
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(30)))
            .build()
            .into();
        Ok(Self {
            agent,
            endpoint,
            interval,
            last_request: None,
            cancel: None,
        })
    }

    pub fn cancellable(mut self, cancel: std::sync::Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(2)))
            .build()
            .into();
        self.cancel = Some(cancel);
        self
    }

    pub fn genesis(&mut self) -> Result<String> {
        self.call("getGenesisHash", json!([]))?
            .as_str()
            .map(str::to_owned)
            .context("missing genesis hash")
    }

    fn call(&mut self, method: &str, params: Value) -> Result<Value> {
        let mut failure = String::new();
        for attempt in 0..5 {
            if self
                .cancel
                .as_ref()
                .is_some_and(|c| c.load(std::sync::atomic::Ordering::Relaxed))
            {
                bail!("RPC cancelled");
            }
            if let Some(last) = self.last_request {
                let deadline = last + self.interval;
                while Instant::now() < deadline {
                    if self
                        .cancel
                        .as_ref()
                        .is_some_and(|c| c.load(std::sync::atomic::Ordering::Relaxed))
                    {
                        bail!("RPC cancelled");
                    }
                    thread::sleep(
                        deadline
                            .saturating_duration_since(Instant::now())
                            .min(Duration::from_millis(50)),
                    );
                }
            }
            self.last_request = Some(Instant::now());
            let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
            match self
                .agent
                .post(&self.endpoint)
                .header("User-Agent", "token-history/0.1")
                .send_json(&request)
            {
                Ok(mut response) => {
                    let mut value: Value = response
                        .body_mut()
                        .with_config()
                        .limit(64 * 1024 * 1024)
                        .read_json()
                        .with_context(|| {
                            format!("{method}: invalid or oversized response (64 MiB maximum)")
                        })?;
                    if let Some(error) = value.get("error") {
                        let code = error["code"].as_i64().unwrap_or(0);
                        failure = format!("RPC error code {code}");
                        if matches!(code, -32602..=-32600 | -32015) {
                            bail!("{method}: {failure}");
                        }
                    } else if let Some(result) = value.get_mut("result").filter(|v| !v.is_null()) {
                        return Ok(result.take());
                    } else {
                        failure = "result unavailable".into();
                    }
                }
                Err(ureq::Error::StatusCode(code)) => {
                    failure = format!("HTTP {code}");
                    if code != 429 && code < 500 {
                        bail!("{method}: {failure}");
                    }
                }
                Err(_) => {
                    failure = "transport failure (endpoint omitted to protect credentials)".into();
                }
            }
            if attempt < 4 {
                let delay = 1 << attempt;
                eprintln!("{method}: {failure}; retry in {delay}s");
                if self.cancel.is_some() {
                    bail!("{method}: {failure}");
                }
                thread::sleep(Duration::from_secs(delay));
            }
        }
        bail!("{method}: {failure}; cursor preserved, rerun to resume")
    }
}

impl BlockSource for Rpc {
    fn finalized_slot(&mut self) -> Result<u64> {
        self.call("getSlot", json!([{"commitment":"finalized"}]))?
            .as_u64()
            .context("invalid finalized slot")
    }
    fn first_available(&mut self) -> Result<u64> {
        self.call("getFirstAvailableBlock", json!([]))?
            .as_u64()
            .context("invalid first available block")
    }
    fn slots(&mut self, start: u64, end: u64) -> Result<Vec<u64>> {
        let v = self.call("getBlocks", json!([start,end,{"commitment":"finalized"}]))?;
        v.as_array()
            .context("invalid block list")?
            .iter()
            .map(|v| v.as_u64().context("invalid slot in block list"))
            .collect()
    }
    fn block(&mut self, slot: u64) -> Result<Value> {
        self.call(
            "getBlock",
            json!([slot,{"commitment":"finalized","encoding":"json","transactionDetails":"full",
            "rewards":false,"maxSupportedTransactionVersion":1}]),
        )
    }
}

#[derive(Debug, serde::Serialize)]
pub struct IngestReport {
    pub blocks: u64,
    pub trades: u64,
    pub next_slot: u64,
    pub finalized_head: u64,
    pub scanned_through: Option<u64>,
}

/// A missing getBlock or decode failure aborts before advancing past that block.
pub fn ingest(
    source: &mut impl BlockSource,
    store: &mut Store,
    end: Option<u64>,
    max_blocks: u64,
    retention_days: u32,
) -> Result<IngestReport> {
    ensure!(
        (1..=10000).contains(&max_blocks),
        "max-blocks must be between 1 and 10000"
    );
    ensure!(
        (1..=365).contains(&retention_days),
        "retention-days must be between 1 and 365"
    );
    let head = source.finalized_slot()?;
    let end = end.unwrap_or(head).min(head);
    let mut next = store.cursor()?.context("missing cursor")?.next_slot;
    let mut report = IngestReport {
        blocks: 0,
        trades: 0,
        next_slot: next,
        finalized_head: head,
        scanned_through: None,
    };
    let mut scan = next;
    let scan_end = end.min(next.saturating_add(4095));
    while scan <= scan_end && report.blocks < max_blocks {
        ensure!(
            next >= source.first_available()?,
            "cursor predates RPC history; use an archive RPC, no slots were skipped"
        );
        let last = scan_end.min(scan.saturating_add(127));
        let slots = source.slots(scan, last)?;
        ensure!(
            slots.iter().all(|&s| s >= scan && s <= last) && slots.windows(2).all(|w| w[0] < w[1]),
            "invalid getBlocks manifest"
        );
        // Probe the next produced block after an empty range on subsequent iterations;
        // its parent must match our last committed block, detecting omitted history.
        for slot in slots {
            let value = source.block(slot)?;
            let block = decode::block(slot, &value)?;
            store.commit(&block, next)?;
            next = slot + 1;
            report.blocks += 1;
            report.trades += block.trades.len() as u64;
            report.next_slot = next;
            report.scanned_through = Some(slot);
            if report.blocks.is_multiple_of(10) {
                eprintln!(
                    "{} blocks, {} trades; next slot {next}",
                    report.blocks, report.trades
                );
            }
            let cutoff = (block.time - i64::from(retention_days) * 86400).max(0) / 60 * 60;
            if report.blocks.is_multiple_of(100) || report.blocks == max_blocks {
                store.prune(cutoff)?;
            }
            if report.blocks == max_blocks {
                return Ok(report);
            }
        }
        // An empty manifest is not proof of a skipped slot. Only the next block's
        // parent link authorizes durable progress over a gap.
        scan = last + 1;
        report.scanned_through = Some(last);
    }
    if let Some(time) = store.cursor()?.and_then(|c| c.last_time) {
        store.prune((time - i64::from(retention_days) * 86400).max(0) / 60 * 60)?;
    }
    Ok(report)
}
