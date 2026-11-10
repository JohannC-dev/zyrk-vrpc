//! SQD Portal client: the Pump.fun and PumpSwap events of finalized Solana
//! blocks, with their transaction index and instruction address.
//!
//! One query asks, for a slot range, every committed instruction of the two
//! programs whose data starts with the Anchor event tag (the self-CPI that
//! `emit_cpi!` makes), with its transaction (index, first signature, fee
//! payer), and every block header (`includeAllBlocks`) so the coverage is
//! exact. The portal answers a batch of blocks; the next query starts after
//! the last block received and names its hash (`parentBlockHash`), so a
//! missing or forked block fails instead of being skipped. Overload answers
//! (429, 503, 529) are retried after their `Retry-After`.
use super::*;
use pump_decode::Decoder;
use serde_json::json;
use std::time::{Duration, Instant};

pub const DEFAULT_URL: &str = "https://portal.sqd.dev/datasets/solana-mainnet";
const EVENT_TAG: &str = "0xe445a52e51cb9a1d";
/// A response is a batch of a few tens of MB; refuse anything absurd.
const BODY_LIMIT: u64 = 1 << 30;

/// The query for slots `from..=to`.
pub fn query(from: u64, to: u64, parent: Option<&str>) -> Value {
    let mut q = json!({
        "type": "solana", "fromBlock": from, "toBlock": to, "includeAllBlocks": true,
        "fields": {
            "block": {"number": true, "hash": true, "parentHash": true, "timestamp": true},
            "transaction": {"transactionIndex": true, "signatures": true, "feePayer": true},
            "instruction": {"transactionIndex": true, "instructionAddress": true, "programId": true,
                            "data": true, "isCommitted": true}
        },
        "instructions": [{"programId": [pump_decode::PUMP_FUN, pump_decode::PUMP_SWAP],
                          "d8": [EVENT_TAG], "isCommitted": true, "transaction": true}]
    });
    if let Some(p) = parent {
        q["parentBlockHash"] = p.into();
    }
    q
}

/// A block of a portal response.
pub fn decode_block(v: &Value, decoder: &Decoder) -> Result<ChainBlock> {
    let h = &v["header"];
    let slot = h["number"].as_u64().context("block number")?;
    let mut txs: Vec<ChainTx> = v["transactions"]
        .as_array()
        .map(|a| a.as_slice())
        .unwrap_or_default()
        .iter()
        .map(|t| -> Result<ChainTx> {
            Ok(ChainTx {
                index: u32::try_from(
                    t["transactionIndex"]
                        .as_u64()
                        .context("transaction index")?,
                )?,
                signature: t["signatures"][0].as_str().and_then(sig),
                fee_payer: key(&t["feePayer"]),
            })
        })
        .collect::<Result<_>>()?;
    txs.sort_by_key(|t| t.index);
    let mut ixs: Vec<(u32, Vec<u64>, &Value)> = Vec::new();
    for ix in v["instructions"]
        .as_array()
        .map(|a| a.as_slice())
        .unwrap_or_default()
    {
        if ix["isCommitted"] == false {
            continue;
        }
        let tx = u32::try_from(ix["transactionIndex"].as_u64().context("instruction tx")?)?;
        let addr = ix["instructionAddress"]
            .as_array()
            .context("instruction address")?
            .iter()
            .map(|a| a.as_u64().context("instruction address"))
            .collect::<Result<Vec<_>>>()?;
        ixs.push((tx, addr, ix));
    }
    // Execution order: transaction, then instruction address (pre-order).
    ixs.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let mut events = Vec::new();
    let (mut tx, mut rank) = (u32::MAX, 0u16);
    for (t, _, ix) in ixs {
        if t != tx {
            (tx, rank) = (t, 0);
        }
        let ordinal = rank;
        rank = rank.saturating_add(1);
        let Some(program) = ix["programId"]
            .as_str()
            .and_then(pump_decode::decode_pubkey)
        else {
            continue;
        };
        let data = bs58::decode(ix["data"].as_str().context("instruction data")?).into_vec()?;
        let Some(e) = decoder.decode_event_for_program(&program, &data) else {
            continue;
        };
        if let Some((kind, proto, pool, mint, user, trades)) =
            event_keys(&e.program, &e.name, &e.fields)
        {
            events.push(ChainEvent {
                tx: t,
                ordinal,
                kind,
                proto,
                pool,
                mint,
                user,
                trades,
            });
        }
    }
    Ok(ChainBlock {
        slot,
        time: h["timestamp"].as_i64().context("block time")?,
        hash: h["hash"].as_str().context("block hash")?.to_owned(),
        parent_hash: h["parentHash"].as_str().context("parent hash")?.to_owned(),
        txs,
        events,
    })
}

#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct FetchStats {
    pub requests: u64,
    pub retries: u64,
    pub blocks: u64,
    /// Decompressed JSON bytes received.
    pub bytes: u64,
    pub seconds: f64,
}

pub struct Portal {
    agent: ureq::Agent,
    base: String,
    decoder: Decoder,
    /// Longest wait on an overloaded portal before giving up.
    pub max_wait: Duration,
    pub stats: FetchStats,
}

impl Portal {
    pub fn new(base: &str) -> Result<Portal> {
        ensure!(
            base.starts_with("https://") || base.starts_with("http://127.0.0.1:"),
            "portal must use HTTPS"
        );
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(300)))
            .user_agent("token-history/0.1")
            .build()
            .into();
        Ok(Portal {
            agent,
            base: base.trim_end_matches('/').to_owned(),
            decoder: Decoder::new(),
            max_wait: Duration::from_secs(1800),
            stats: FetchStats::default(),
        })
    }

    fn get_json(&mut self, path: &str) -> Result<Value> {
        let mut r = self.agent.get(format!("{}/{path}", self.base)).call()?;
        ensure!(
            r.status().as_u16() == 200,
            "portal {path}: HTTP {}",
            r.status().as_u16()
        );
        Ok(serde_json::from_str(&r.body_mut().read_to_string()?)?)
    }

    /// Highest finalized slot the portal serves.
    pub fn finalized_head(&mut self) -> Result<u64> {
        self.get_json("finalized-head")?["number"]
            .as_u64()
            .context("finalized head")
    }

    /// One batch from `from`: the response body (JSON lines), `None` when the
    /// range is past the portal's head (204).
    fn batch(&mut self, from: u64, to: u64, parent: Option<&str>) -> Result<Option<String>> {
        let url = format!("{}/finalized-stream", self.base);
        let started = Instant::now();
        loop {
            self.stats.requests += 1;
            let wait = match self.agent.post(&url).send_json(query(from, to, parent)) {
                Ok(mut r) => {
                    let code = r.status().as_u16();
                    match code {
                        200 => {
                            let t = Instant::now();
                            let body = r
                                .body_mut()
                                .with_config()
                                .limit(BODY_LIMIT)
                                .read_to_string()?;
                            self.stats.bytes += body.len() as u64;
                            if std::env::var_os("ORDER_DEBUG").is_some() {
                                eprintln!(
                                    "portal: {from}..={to}: {} MiB in {:.1}s",
                                    body.len() >> 20,
                                    t.elapsed().as_secs_f64()
                                );
                            }
                            return Ok(Some(body));
                        }
                        204 => return Ok(None),
                        409 => bail!(
                            "portal: block {from} does not follow the previous one (fork or gap)"
                        ),
                        429 | 503 | 529 | 500 | 502 | 504 => r
                            .headers()
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
                            .unwrap_or(5)
                            .clamp(1, 60),
                        _ => {
                            let text = r.body_mut().read_to_string().unwrap_or_default();
                            bail!(
                                "portal: HTTP {code}: {}",
                                text.chars().take(200).collect::<String>()
                            )
                        }
                    }
                }
                Err(e) => {
                    eprintln!("portal: {e}; retrying");
                    5
                }
            };
            eprintln!("portal: busy at slot {from}, retry in {wait}s");
            ensure!(
                started.elapsed() < self.max_wait,
                "portal overloaded for {:?}",
                self.max_wait
            );
            self.stats.retries += 1;
            std::thread::sleep(Duration::from_secs(wait));
        }
    }

    /// Every produced block of slots `from..=to`, in order, each linked to the
    /// previous one. Fails rather than skip a block.
    pub fn blocks(
        &mut self,
        from: u64,
        to: u64,
        f: &mut dyn FnMut(ChainBlock) -> Result<()>,
    ) -> Result<()> {
        let t0 = Instant::now();
        let mut next = from;
        let mut parent: Option<String> = None;
        while next <= to {
            let Some(body) = self.batch(next, to, parent.as_deref())? else {
                bail!("portal: slot {next} is past its finalized head");
            };
            let mut last = None;
            for line in body.lines().filter(|l| !l.is_empty()) {
                let v: Value = serde_json::from_str(line)?;
                let b = decode_block(&v, &self.decoder)?;
                ensure!(
                    b.slot >= next && b.slot <= to,
                    "portal: block {} outside {next}..={to}",
                    b.slot
                );
                if let Some(p) = &parent {
                    ensure!(
                        &b.parent_hash == p,
                        "portal: block {} does not follow the previous one",
                        b.slot
                    );
                }
                ensure!(
                    last.is_none_or(|l| b.slot > l),
                    "portal: blocks out of order"
                );
                last = Some(b.slot);
                parent = Some(b.hash.clone());
                self.stats.blocks += 1;
                f(b)?;
            }
            match last {
                Some(l) => next = l + 1,
                // A batch without blocks: nothing produced up to `to`.
                None => break,
            }
        }
        self.stats.seconds += t0.elapsed().as_secs_f64();
        Ok(())
    }
}

/// Several portal connections fetching consecutive parts of a range at
/// once (the portal takes ~20 s to prepare a batch). The parts are checked
/// to link (first block of a part after the last of the previous one) and
/// handed over in slot order.
pub struct Parallel {
    pub portals: Vec<Portal>,
}

impl Parallel {
    pub fn new(base: &str, n: usize) -> Result<Parallel> {
        ensure!((1..=8).contains(&n), "between 1 and 8 fetchers");
        Ok(Parallel {
            portals: (0..n).map(|_| Portal::new(base)).collect::<Result<_>>()?,
        })
    }

    /// Slots a fetcher takes per round: bounds the blocks held in memory.
    const SPAN: u64 = 2000;

    pub fn blocks(
        &mut self,
        from: u64,
        to: u64,
        f: &mut dyn FnMut(ChainBlock) -> Result<()>,
    ) -> Result<()> {
        let n = self.portals.len() as u64;
        let mut last: Option<String> = None;
        let mut start = from;
        while start <= to {
            let end = to.min(start + n * Self::SPAN - 1);
            self.round(start, end, &mut last, f)?;
            start = end + 1;
        }
        Ok(())
    }

    fn round(
        &mut self,
        from: u64,
        to: u64,
        last: &mut Option<String>,
        f: &mut dyn FnMut(ChainBlock) -> Result<()>,
    ) -> Result<()> {
        let n = self.portals.len() as u64;
        let span = (to - from) / n + 1;
        let parts: Vec<Result<Vec<ChainBlock>>> = std::thread::scope(|s| {
            let handles: Vec<_> = self
                .portals
                .iter_mut()
                .enumerate()
                .map(|(i, p)| {
                    let a = from + i as u64 * span;
                    let z = (a + span - 1).min(to);
                    s.spawn(move || -> Result<Vec<ChainBlock>> {
                        let mut out = Vec::new();
                        if a <= z {
                            p.blocks(a, z, &mut |b| {
                                out.push(b);
                                Ok(())
                            })?;
                        }
                        Ok(out)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().unwrap_or_else(|_| bail!("fetcher panicked")))
                .collect()
        });
        for part in parts {
            for b in part? {
                if let Some(h) = last.as_ref() {
                    ensure!(
                        &b.parent_hash == h,
                        "portal: block {} does not follow the previous part",
                        b.slot
                    );
                }
                *last = Some(b.hash.clone());
                f(b)?;
            }
        }
        Ok(())
    }

    pub fn stats(&self) -> FetchStats {
        let mut s = FetchStats::default();
        for p in &self.portals {
            s.requests += p.stats.requests;
            s.retries += p.stats.retries;
            s.blocks += p.stats.blocks;
            s.bytes += p.stats.bytes;
            s.seconds = s.seconds.max(p.stats.seconds);
        }
        s
    }
}
