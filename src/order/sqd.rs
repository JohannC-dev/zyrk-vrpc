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
use std::io::BufRead;
use std::time::{Duration, Instant};

pub const DEFAULT_URL: &str = "https://portal.sqd.dev/datasets/solana-mainnet";
const EVENT_TAG: &str = "0xe445a52e51cb9a1d";
/// A response is a batch of a few tens of MB, read line by line; refuse
/// anything absurd.
const BODY_LIMIT: u64 = 1 << 30;
/// Longest run of slots without a block accepted at the end of a range
/// (~1 min of slots; skipped-slot runs are a few slots long).
const MAX_SKIPPED_RUN: u64 = 150;

/// The query for slots `from..=to`.
pub fn query(from: u64, to: u64, parent: Option<&str>) -> Value {
    query_with(from, to, parent, false)
}

/// `minimal`: without the signatures (only the live join by signature, while
/// `sigs.bin` exists, needs them) nor `isCommitted` (already filtered).
pub fn query_with(from: u64, to: u64, parent: Option<&str>, minimal: bool) -> Value {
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
    if minimal {
        q["fields"]["transaction"] = json!({"transactionIndex": true, "feePayer": true});
        q["fields"]["instruction"] = json!({"transactionIndex": true, "instructionAddress": true,
                                            "programId": true, "data": true});
    }
    if let Some(p) = parent {
        q["parentBlockHash"] = p.into();
    }
    q
}

/// Counts the bytes read through it (bytes on the wire when compressed).
pub struct Counting<R> {
    inner: R,
    pub n: std::sync::Arc<std::sync::atomic::AtomicU64>,
}
impl<R: std::io::Read> std::io::Read for Counting<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let k = self.inner.read(buf)?;
        self.n
            .fetch_add(k as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(k)
    }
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
    /// Bytes on the wire (compressed when `zstd`).
    pub wire_bytes: u64,
    pub seconds: f64,
    /// Waiting for response headers (portal preparing the batch), summed.
    pub ttfb_seconds: f64,
    /// JSON parse and event decoding, summed.
    pub decode_seconds: f64,
    /// Overload answers by status.
    pub busy: std::collections::BTreeMap<u16, u64>,
}

pub struct Portal {
    agent: ureq::Agent,
    base: String,
    decoder: Decoder,
    /// Longest wait on an overloaded portal before giving up.
    pub max_wait: Duration,
    pub stats: FetchStats,
    /// Ask for zstd transport (the portal does not compress with gzip).
    pub zstd: bool,
    /// Ask for the minimal fields (`query_with`).
    pub minimal: bool,
    wire: std::sync::Arc<std::sync::atomic::AtomicU64>,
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
            zstd: std::env::var_os("ORDER_SQD_IDENTITY").is_none(),
            minimal: std::env::var_os("ORDER_SQD_MINIMAL").is_some(),
            wire: Default::default(),
        })
    }

    /// A small JSON answer; network errors, overloads and cut bodies are
    /// retried like batches.
    fn get_json(&mut self, path: &str) -> Result<Value> {
        let started = Instant::now();
        loop {
            self.stats.requests += 1;
            let wait = match self.agent.get(format!("{}/{path}", self.base)).call() {
                Ok(mut r) => match r.status().as_u16() {
                    200 => match r.body_mut().read_to_string() {
                        Ok(text) => return Ok(serde_json::from_str(&text)?),
                        Err(e) => {
                            eprintln!("portal {path}: {e}; retrying");
                            5
                        }
                    },
                    429 | 503 | 529 | 500 | 502 | 504 => 5,
                    code => bail!("portal {path}: HTTP {code}"),
                },
                Err(e) => {
                    eprintln!("portal {path}: {e}; retrying");
                    5
                }
            };
            self.wait(0, wait, started)?;
        }
    }

    /// Highest finalized slot the portal serves.
    pub fn finalized_head(&mut self) -> Result<u64> {
        self.get_json("finalized-head")?["number"]
            .as_u64()
            .context("finalized head")
    }

    /// One batch from `from`: the response body as a stream of JSON lines,
    /// `None` when the range is past the portal's head (204). Overload and
    /// network errors are retried here; the body is read by the caller, line
    /// by line (a batch is tens of MB: never held whole).
    fn batch(
        &mut self,
        from: u64,
        to: u64,
        parent: Option<&str>,
    ) -> Result<Option<Box<dyn std::io::Read + Send>>> {
        let url = format!("{}/finalized-stream", self.base);
        let started = Instant::now();
        loop {
            self.stats.requests += 1;
            let t = Instant::now();
            let req = self.agent.post(&url).header(
                "Accept-Encoding",
                if self.zstd { "zstd" } else { "identity" },
            );
            let sent = req.send_json(query_with(from, to, parent, self.minimal));
            self.stats.ttfb_seconds += t.elapsed().as_secs_f64();
            let wait = match sent {
                Ok(r) => {
                    let code = r.status().as_u16();
                    if code != 200 && code != 204 {
                        *self.stats.busy.entry(code).or_default() += 1;
                    }
                    match code {
                        200 => {
                            let compressed = r
                                .headers()
                                .get("content-encoding")
                                .is_some_and(|v| v.as_bytes() == b"zstd");
                            let raw = Counting {
                                inner: r.into_body().into_with_config().limit(BODY_LIMIT).reader(),
                                n: self.wire.clone(),
                            };
                            return Ok(Some(if compressed {
                                Box::new(zstd::stream::read::Decoder::new(raw)?)
                            } else {
                                Box::new(raw)
                            }));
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
                            let mut r = r;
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
            self.wait(from, wait, started)?;
        }
    }

    fn wait(&mut self, from: u64, secs: u64, started: Instant) -> Result<()> {
        eprintln!("portal: busy at slot {from}, retry in {secs}s");
        ensure!(
            started.elapsed() < self.max_wait,
            "portal overloaded for {:?}",
            self.max_wait
        );
        self.stats.retries += 1;
        std::thread::sleep(Duration::from_secs(secs));
        Ok(())
    }

    /// Every produced block of slots `from..=to`, in order, each linked to the
    /// previous one. Fails rather than skip a block: a batch cut short by a
    /// network error resumes after its last block; an empty batch before
    /// `to` is accepted only when the portal's finalized head is past `to`
    /// and the rest of the range is short enough to be skipped slots.
    pub fn blocks(
        &mut self,
        from: u64,
        to: u64,
        f: &mut dyn FnMut(ChainBlock) -> Result<()>,
    ) -> Result<()> {
        let t0 = Instant::now();
        let started = Instant::now();
        let mut next = from;
        let mut parent: Option<String> = None;
        while next <= to {
            let Some(body) = self.batch(next, to, parent.as_deref())? else {
                bail!("portal: slot {next} is past its finalized head");
            };
            let mut last = None;
            let mut cut = None;
            for line in std::io::BufReader::new(body).lines() {
                let line = match line {
                    Ok(l) => l,
                    Err(e) => {
                        cut = Some(e);
                        break;
                    }
                };
                if line.is_empty() {
                    continue;
                }
                self.stats.bytes += line.len() as u64 + 1;
                let td = Instant::now();
                let v: Value = serde_json::from_str(&line)?;
                let b = decode_block(&v, &self.decoder)?;
                self.stats.decode_seconds += td.elapsed().as_secs_f64();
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
            if let Some(l) = last {
                next = l + 1;
            }
            if let Some(e) = cut {
                // The blocks read so far are linked and kept: resume after them.
                eprintln!("portal: body cut at slot {next}: {e}; retrying");
                self.wait(next, 5, started)?;
                continue;
            }
            if last.is_none() {
                // A batch without blocks: only skipped slots up to `to`, if
                // the portal has finalized past `to`. Otherwise its data is
                // behind: fail now, the hour is retried at the next pass.
                let head = self.finalized_head()?;
                ensure!(
                    head >= to,
                    "portal: empty batch at slot {next}, finalized head {head} before {to}"
                );
                ensure!(
                    to - next < MAX_SKIPPED_RUN,
                    "portal: empty batch for slots {next}..={to} below its finalized head"
                );
                break;
            }
        }
        self.stats.seconds += t0.elapsed().as_secs_f64();
        self.stats.wire_bytes = self.wire.load(std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
}

/// Several portal connections fetching consecutive parts of a range at
/// once (the portal takes ~20 s to prepare a batch). The parts are checked
/// to link (first block of a part after the last of the previous one) and
/// handed over in slot order.
pub struct Parallel {
    pub portals: Vec<Portal>,
    /// Time spent handing blocks over (matching), fetchers idle meanwhile.
    pub deliver_seconds: f64,
    pub rounds: u64,
}

impl Parallel {
    pub fn new(base: &str, n: usize) -> Result<Parallel> {
        ensure!((1..=8).contains(&n), "between 1 and 8 fetchers");
        Ok(Parallel {
            portals: (0..n).map(|_| Portal::new(base)).collect::<Result<_>>()?,
            deliver_seconds: 0.0,
            rounds: 0,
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
        self.rounds += 1;
        let t = Instant::now();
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
        self.deliver_seconds += t.elapsed().as_secs_f64();
        Ok(())
    }

    pub fn stats(&self) -> FetchStats {
        let mut s = FetchStats::default();
        for p in &self.portals {
            s.requests += p.stats.requests;
            s.retries += p.stats.retries;
            s.blocks += p.stats.blocks;
            s.bytes += p.stats.bytes;
            s.wire_bytes += p.stats.wire_bytes;
            s.ttfb_seconds += p.stats.ttfb_seconds;
            s.decode_seconds += p.stats.decode_seconds;
            for (k, v) in &p.stats.busy {
                *s.busy.entry(*k).or_default() += v;
            }
            s.seconds = s.seconds.max(p.stats.seconds);
        }
        s
    }
}
