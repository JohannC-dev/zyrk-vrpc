//! `history2 chain-backfill`: trades PumpAPI never sent, recovered from the
//! chain and added to their hour as a patch of the provider archive.
//!
//! Two known losses (research of 2026-11-28):
//! * **relanded**: after a skipped slot `S`, PumpAPI published the rows of
//!   the skipped fork (they stay, flagged `NOT_FINALIZED` in `order.t2`),
//!   then never sent their transactions when they landed again in a later
//!   real slot (`S+1 ..` about `S+300`). `getTransaction` of a phantom
//!   row's signature gives the slot where it landed for good (none: it
//!   expired).
//! * **break**: the provider restart of 2026-11-21 ~14:44:57 UTC swallowed
//!   the first trade of each cold mint. The missing transaction is between
//!   two consecutive rows of a pool (a break of the curve's virtual reserve
//!   chain): `getSignaturesForAddress(pool, before, until)` between them,
//!   minus the signatures the archive already has.
//!
//! Each transaction found is fetched (`getTransaction`, `json`), its Pump.fun
//! and PumpSwap trade events decoded ([`token_history::decode::trade_events`])
//! and turned into rows in the provider's own format ([`rows_from_tx`]):
//! static fields cloned from a row of the same pool (the phantom row of the
//! same transaction, or the pool's neighbouring row), block, timestamp,
//! `txIndex`, amounts (per amount era, `serve::amounts`), breakdown, pool
//! reserves and prices from the chain, and `"_repairedFrom": "chain"`.
//!
//! The rows go to `live/relanded/<hour>.jsonl` (raw provider lines, append
//! only): every archive import ([`super::fetch_archive_hour`]) reads them
//! after the archive lines, as lines `lines + 1 ..`, so a later re-import
//! keeps them. The hour is then sealed again through `live/repair_requests`
//! (a line `<hour> chain:<sha8 of the patch>`, done in `live/repaired`): the
//! seal rebuilds blocks, curves, `order.t2` (by `order-hours`), `tx.t2`,
//! derived files and sidecars. The phantom rows stay (still
//! `NOT_FINALIZED`).
//!
//! Resumable: RPC answers are kept in `WORK/rpc.jsonl`, finished
//! candidates in `WORK/done.jsonl`; the patch is merged by (signature,
//! poolId), so a rerun adds nothing twice.
use super::*;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::time::Duration;
use token_history::decode::DecodedTrade;

/// Directory of the per-hour patch files, in the store.
pub(super) const PATCH_DIR: &str = "live/relanded";
/// Marker of a row built from the chain (value [`REPAIRED_CHAIN`]).
pub const REPAIRED_FROM: &str = "_repairedFrom";
pub const REPAIRED_CHAIN: &str = "chain";
/// Tag of a repair request for a chain patch (`<hour> chain:<sha8>`).
pub(super) const REQUEST_TAG: &str = "chain:";
/// First provider row with `txIndex` (2026-11-25 18:43:49 UTC).
const TXINDEX_SINCE_MS: i64 = 1_795_632_229_000;
const WSOL: &str = "So11111111111111111111111111111111111111112";
/// Most slots a transaction may land after the skipped slot it was first
/// seen in (a blockhash lives 150 blocks, ~300 slots with skips): a later
/// one is another transaction's story and is reported, not added.
const MAX_RELAND_SLOTS: u64 = 1_000;
/// Pages of 1,000 signatures read for one break before giving up.
const MAX_SIGNATURE_PAGES: usize = 20;
/// Fields of the raw provider line that a chain row never carries (the
/// projection drops most of them anyway).
const NOT_REBUILT: &[&str] = &[
    "localTimestamp",
    "recentBlockhash",
    "preBalances",
    "postBalances",
    "tradersInvolved",
    "addressLookupTables",
    "programsUsed",
    "marketCapSol",
    "marketCapUsd",
    "marketCapQuote",
    "_archiveLine",
    "_liveLine",
    "_receivedMs",
    "_namesTruncated",
    token_history::history::SIG_PREFIX,
];

// ---- patch files -------------------------------------------------------------

pub(super) fn patch_path(dir: &Path, name: &str) -> std::path::PathBuf {
    dir.join(PATCH_DIR).join(format!("{name}.jsonl"))
}

/// The patch rows of hour `name` and the file's SHA-256 (hex); `None`
/// without patch. Every row must be a chain row the import accepts.
/// The patch rows as the import emits them: projected, numbered after the
/// archive's `lines` lines.
pub(super) fn patch_rows(patch: &[Value], lines: u64) -> Result<Vec<Value>> {
    let mut out = Vec::with_capacity(patch.len());
    for (k, row) in patch.iter().enumerate() {
        if let Some(r) = project_archive(lines + 1 + k as u64, row.clone())? {
            out.push(r);
        }
    }
    Ok(out)
}

pub(super) fn read_patch(dir: &Path, name: &str) -> Result<Option<(Vec<Value>, String)>> {
    let p = patch_path(dir, name);
    let raw = match fs::read(&p) {
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("read {}", p.display())),
    };
    let sha = format!("{:x}", Sha256::digest(&raw));
    let mut rows = Vec::new();
    for (i, l) in raw.split(|b| *b == b'\n').enumerate() {
        if l.is_empty() {
            continue;
        }
        let v: Value =
            serde_json::from_slice(l).with_context(|| format!("{} line {}", p.display(), i + 1))?;
        ensure!(
            v[REPAIRED_FROM] == REPAIRED_CHAIN && token_history::pumpapi::accept_row(&v),
            "{} line {}: not a chain row of a supported pool",
            p.display(),
            i + 1
        );
        rows.push(v);
    }
    Ok(Some((rows, sha)))
}

/// Adds `new` rows to the patch of hour `name` (those whose (signature,
/// poolId) it lacks), atomically. Returns the rows added and the new SHA.
fn merge_patch(dir: &Path, name: &str, new: &[Value]) -> Result<(usize, String)> {
    let old = read_patch(dir, name)?.map(|p| p.0).unwrap_or_default();
    let mut seen: HashSet<(String, String)> = old.iter().map(row_key).collect();
    let mut out = Vec::new();
    for r in &old {
        serde_json::to_writer(&mut out, r)?;
        out.push(b'\n');
    }
    let mut added = 0;
    for r in new {
        if seen.insert(row_key(r)) {
            serde_json::to_writer(&mut out, r)?;
            out.push(b'\n');
            added += 1;
        }
    }
    let p = patch_path(dir, name);
    fs::create_dir_all(p.parent().unwrap())?;
    if added > 0 {
        let tmp = p.with_extension("jsonl.tmp");
        let mut f = File::create(&tmp)?;
        f.write_all(&out)?;
        f.sync_all()?;
        token_history::thp2::rename_durable(&tmp, &p)?;
    }
    Ok((added, format!("{:x}", Sha256::digest(&out))))
}

fn row_key(r: &Value) -> (String, String) {
    let s = |k: &str| r[k].as_str().unwrap_or("").to_owned();
    (s("signature"), s("poolId"))
}

/// Asks the materializer to seal hour `h` again (archive + patch `sha`),
/// unless that request is already there (a rerun after a crash asks once).
/// True when asked now.
fn request_reseal(dir: &Path, h: i64, sha: &str) -> Result<bool> {
    let path = dir.join("live").join("repair_requests");
    let key = (h, format!("{REQUEST_TAG}{}", &sha[..8]));
    if repair_keys(&fs::read_to_string(&path).unwrap_or_default()).contains(&key) {
        return Ok(false);
    }
    fs::create_dir_all(dir.join("live"))?;
    append_lines(&path, &[format!("{} {}", key.0, key.1)])?;
    Ok(true)
}

/// Appends whole lines to a request file, durably. A last line cut by a
/// crash (no final newline) is ended first, so it never joins a new one.
pub(super) fn append_lines(path: &Path, lines: &[String]) -> Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    let mut fd = fs::OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(path)?;
    let len = fd.metadata()?.len();
    let mut out = String::new();
    if len > 0 {
        let mut last = [0u8];
        fd.seek(SeekFrom::Start(len - 1))?;
        fd.read_exact(&mut last)?;
        if last[0] != b'\n' {
            out.push('\n');
        }
    }
    for l in lines {
        out.push_str(l);
        out.push('\n');
    }
    fd.write_all(out.as_bytes())?;
    fd.sync_all()?;
    Ok(())
}

/// A request tag the writer acts on: none (a gap) or `chain:` and 8 hex
/// digits. Anything else (a line cut by a crash) is ignored, never
/// re-imported forever.
pub(super) fn valid_tag(tag: &str) -> bool {
    tag.is_empty()
        || tag
            .strip_prefix(REQUEST_TAG)
            .is_some_and(|h| h.len() == 8 && h.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Whether a seal answers request `tag` of its hour: a gap request always;
/// a chain request when the seal imported that patch (`imported`), or when
/// the patch on disk is another one (`current`: the request is stale, the
/// current patch has its own request) or does not read (refused, logged).
pub(super) fn answered(tag: &str, imported: Option<&str>, current: Option<&str>) -> bool {
    let Some(want) = tag.strip_prefix(REQUEST_TAG) else {
        return tag.is_empty();
    };
    let short = |s: &str| s.get(..8).map(str::to_owned);
    imported.and_then(short).as_deref() == Some(want)
        || current.and_then(short).as_deref() != Some(want)
}

/// Archive copies `chain-backfill` keeps for the seals it asks for
/// (`live/archive-cache/<hour>.jsonl.zst` and its `.sha256`), so a re-seal
/// does not download the hour again.
pub(super) const ARCHIVE_CACHE: &str = "live/archive-cache";

fn cache_paths(dir: &Path, name: &str) -> (std::path::PathBuf, std::path::PathBuf) {
    let d = dir.join(ARCHIVE_CACHE);
    (
        d.join(format!("{name}.jsonl.zst")),
        d.join(format!("{name}.sha256")),
    )
}

/// The cached archive of hour `name` and its SHA-256, when its size is the
/// manifest's and its content hashes to the recorded SHA-256.
pub(super) fn cached_archive(
    dir: &Path,
    name: &str,
    size: u64,
) -> Option<(std::path::PathBuf, String)> {
    let (p, s) = cache_paths(dir, name);
    let want = fs::read_to_string(&s).ok()?.trim().to_owned();
    if fs::metadata(&p).ok()?.len() != size {
        return None;
    }
    let mut h = Sha256::new();
    std::io::copy(&mut File::open(&p).ok()?, &mut h).ok()?;
    (format!("{:x}", h.finalize()) == want).then_some((p, want))
}

pub(super) fn drop_cached_archive(dir: &Path, name: &str) {
    let (p, s) = cache_paths(dir, name);
    fs::remove_file(s).ok();
    fs::remove_file(p).ok();
}

/// Requests of `live/repair_requests` or `live/repaired`: `(hour, tag)`, the
/// tag empty for a plain gap repair.
pub(super) fn repair_keys(text: &str) -> BTreeSet<(i64, String)> {
    text.lines()
        .filter_map(|l| {
            let mut it = l.split_whitespace();
            let h = it.next()?.parse().ok()?;
            Some((h, it.next().unwrap_or("").to_owned()))
        })
        .collect()
}

// ---- RPC ----------------------------------------------------------------------

/// JSON-RPC over free public endpoints, one request every `interval` at
/// most, each URL tried in turn: overloads (429), server errors, cut
/// connections and node-specific errors move to the next one, a full round
/// without answer waits (2 s, doubled up to 60 s) until `max_wait`.
pub(super) struct Rpc {
    agent: ureq::Agent,
    urls: Vec<String>,
    current: usize,
    interval: Duration,
    last: Option<Instant>,
    max_wait: Duration,
    pub requests: u64,
    pub retries: u64,
}

impl Rpc {
    pub(super) fn new(urls: Vec<String>, interval: Duration) -> Result<Rpc> {
        ensure!(!urls.is_empty(), "no RPC URL");
        for u in &urls {
            ensure!(
                u.starts_with("https://") || u.starts_with("http://127.0.0.1:"),
                "RPC must use HTTPS: {}",
                token_history::order::finality::host_of(u)
            );
        }
        Ok(Rpc {
            agent: ureq::Agent::config_builder()
                .http_status_as_error(false)
                .timeout_global(Some(Duration::from_secs(60)))
                .user_agent("token-history/0.1")
                .build()
                .into(),
            urls,
            current: 0,
            interval,
            last: None,
            max_wait: Duration::from_secs(900),
            requests: 0,
            retries: 0,
        })
    }

    /// `CHAIN_RPC_URLS`, else `ORDER_RPC_URLS` (comma separated), else the
    /// finality defaults (PublicNode, then the Solana public RPC that has the
    /// whole history).
    pub(super) fn from_env(interval: Duration) -> Result<Rpc> {
        let env = std::env::var("CHAIN_RPC_URLS")
            .or_else(|_| std::env::var("ORDER_RPC_URLS"))
            .unwrap_or_default();
        let mut urls: Vec<String> = env
            .split(',')
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .collect();
        if urls.is_empty() {
            urls = token_history::order::finality::DEFAULT_URLS
                .iter()
                .map(|s| s.to_string())
                .collect();
        }
        Rpc::new(urls, interval)
    }

    fn one(&mut self, url: &str, body: &Value) -> Result<Value> {
        if let Some(l) = self.last
            && l.elapsed() < self.interval
        {
            std::thread::sleep(self.interval - l.elapsed());
        }
        self.last = Some(Instant::now());
        self.requests += 1;
        let mut r = self.agent.post(url).send_json(body)?;
        let code = r.status().as_u16();
        ensure!(code == 200, "HTTP {code}");
        let v: Value = r
            .body_mut()
            .with_config()
            .limit(64 << 20)
            .read_json()
            .context("invalid or oversized answer")?;
        if let Some(e) = v.get("error") {
            let c = e["code"].as_i64().unwrap_or(0);
            if matches!(c, -32602..=-32600 | -32015) {
                return Err(BadRequest(format!("RPC error {e}")).into());
            }
            bail!("RPC error {e}");
        }
        v.get("result").cloned().context("no result")
    }

    /// The `result` of `method`. With `null_ok`, a null result (a node that
    /// does not have the transaction) is asked of every URL before it is
    /// returned.
    pub(super) fn call(&mut self, method: &str, params: &Value, null_ok: bool) -> Result<Value> {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let started = Instant::now();
        let mut pause = Duration::from_secs(2);
        loop {
            let mut nulls = 0;
            for k in 0..self.urls.len() {
                let i = (self.current + k) % self.urls.len();
                let url = self.urls[i].clone();
                match self.one(&url, &body) {
                    Ok(v) if v.is_null() && null_ok => nulls += 1,
                    Ok(v) if v.is_null() => {
                        self.retries += 1;
                        eprintln!(
                            "chain-backfill: {} {method}: null result; next RPC",
                            token_history::order::finality::host_of(&url)
                        );
                    }
                    Ok(v) => {
                        self.current = i;
                        return Ok(v);
                    }
                    Err(e) if e.downcast_ref::<BadRequest>().is_some() => return Err(e),
                    Err(e) => {
                        self.retries += 1;
                        eprintln!(
                            "chain-backfill: {} {method}: {}; next RPC",
                            token_history::order::finality::host_of(&url),
                            format!("{e:#}").replace(&url, "<url>")
                        );
                    }
                }
            }
            if nulls == self.urls.len() {
                return Ok(Value::Null);
            }
            ensure!(
                started.elapsed() < self.max_wait,
                "no RPC answered {method} for {:?}",
                self.max_wait
            );
            std::thread::sleep(pause);
            pause = (pause * 2).min(Duration::from_secs(60));
        }
    }
}

#[derive(Debug)]
struct BadRequest(String);
impl std::fmt::Display for BadRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for BadRequest {}

/// RPC answers kept by request (`method params`): loaded from a cache or
/// fixture file (JSON lines `{"k": key, "r": result}`), the missing ones
/// asked live (when there is a live RPC) and appended to the cache. Only
/// finalized, immutable answers are kept.
pub(super) struct Calls {
    live: Option<Rpc>,
    memo: HashMap<String, Value>,
    log: Option<File>,
    /// Signatures of the last block read (`tx_index`), not kept on disk.
    block: Option<(u64, Vec<String>)>,
    pub hits: u64,
}

impl Calls {
    pub(super) fn open(files: &[&Path], log: Option<&Path>, live: Option<Rpc>) -> Result<Calls> {
        let mut memo = HashMap::new();
        for p in files.iter().copied().chain(log) {
            let Ok(raw) = fs::read(p) else {
                continue;
            };
            let raw = if p.extension().is_some_and(|e| e == "zst") {
                zstd::stream::decode_all(&raw[..])?
            } else {
                raw
            };
            let text = String::from_utf8_lossy(&raw);
            for l in text.lines() {
                // A line cut by a crash is asked again.
                if let Ok(v) = serde_json::from_str::<Value>(l)
                    && let Some(k) = v["k"].as_str()
                {
                    memo.insert(k.to_owned(), v["r"].clone());
                }
            }
        }
        let log = match log {
            Some(p) => {
                if let Some(d) = p.parent() {
                    fs::create_dir_all(d)?;
                }
                Some(fs::OpenOptions::new().create(true).append(true).open(p)?)
            }
            None => None,
        };
        Ok(Calls {
            live,
            memo,
            log,
            block: None,
            hits: 0,
        })
    }

    fn get(&mut self, method: &str, params: Value, null_ok: bool, keep: bool) -> Result<Value> {
        let k = format!("{method} {params}");
        if let Some(v) = self.memo.get(&k) {
            self.hits += 1;
            return Ok(v.clone());
        }
        let live = self
            .live
            .as_mut()
            .with_context(|| format!("no recorded answer for {k}"))?;
        let v = live.call(method, &params, null_ok)?;
        if keep && !v.is_null() {
            if let Some(f) = &mut self.log {
                let mut line = serde_json::to_vec(&json!({"k": k, "r": v}))?;
                line.push(b'\n');
                f.write_all(&line)?;
            }
            self.memo.insert(k, v.clone());
        }
        Ok(v)
    }

    /// The finalized transaction (`json` encoding), `None` when it never
    /// landed (or no node has it).
    pub(super) fn transaction(&mut self, sig: &str) -> Result<Option<Value>> {
        let v = self.get(
            "getTransaction",
            json!([sig, {"encoding": "json", "maxSupportedTransactionVersion": 1,
                "commitment": "finalized"}]),
            true,
            true,
        )?;
        Ok((!v.is_null()).then_some(v))
    }

    /// Index of transaction `sig` in block `slot` (votes counted, as
    /// `getBlock` lists them).
    pub(super) fn tx_index(&mut self, slot: u64, sig: &str) -> Result<Option<u32>> {
        let k = format!("txIndex {slot} {sig}");
        if let Some(v) = self.memo.get(&k) {
            self.hits += 1;
            return Ok(v.as_u64().map(|i| i as u32));
        }
        if self.block.as_ref().is_none_or(|b| b.0 != slot) {
            let v = self.get(
                "getBlock",
                json!([slot, {"encoding": "json", "transactionDetails": "signatures",
                    "rewards": false, "maxSupportedTransactionVersion": 1,
                    "commitment": "finalized"}]),
                false,
                false,
            )?;
            let sigs = v["signatures"]
                .as_array()
                .context("block signatures")?
                .iter()
                .map(|s| s.as_str().map(str::to_owned).context("signature"))
                .collect::<Result<Vec<_>>>()?;
            self.block = Some((slot, sigs));
        }
        let i = self.block.as_ref().unwrap().1.iter().position(|s| s == sig);
        if let Some(i) = i {
            if let Some(f) = &mut self.log {
                let mut line = serde_json::to_vec(&json!({"k": k, "r": i}))?;
                line.push(b'\n');
                f.write_all(&line)?;
            }
            self.memo.insert(k, i.into());
        }
        Ok(i.map(|i| i as u32))
    }

    /// Signatures of `addr`, newest first, strictly between `before` and
    /// `until` (finalized), each `{signature, slot, err, ..}`.
    pub(super) fn signatures_for_address(
        &mut self,
        addr: &str,
        before: Option<&str>,
        until: Option<&str>,
    ) -> Result<Vec<Value>> {
        let mut cfg = json!({"limit": 1000, "commitment": "finalized"});
        if let Some(b) = before {
            cfg["before"] = b.into();
        }
        if let Some(u) = until {
            cfg["until"] = u.into();
        }
        let v = self.get(
            "getSignaturesForAddress",
            json!([addr, cfg]),
            false,
            before.is_some() && until.is_some(),
        )?;
        Ok(v.as_array().context("signature list")?.clone())
    }

    pub(super) fn stats(&self) -> Value {
        match &self.live {
            Some(r) => json!({"requests": r.requests, "retries": r.retries, "cached": self.hits}),
            None => json!({"cached": self.hits}),
        }
    }
}

// ---- row builder -----------------------------------------------------------------

/// `raw / 10^dec` as the provider writes it (a JSON number, the decimal
/// value's nearest double).
fn ui(raw: u64, dec: u8) -> Value {
    let s = raw.to_string();
    let d = dec as usize;
    let text = if d == 0 {
        s
    } else if s.len() > d {
        format!("{}.{}", &s[..s.len() - d], &s[s.len() - d..])
    } else {
        format!("0.{}{}", "0".repeat(d - s.len()), s)
    };
    let f: f64 = text.parse().unwrap_or(0.0);
    serde_json::Number::from_f64(f).map_or(Value::Null, Value::Number)
}

fn f(v: &Value) -> Option<f64> {
    v.as_f64()
}

fn num(fields: &Value, k: &str) -> Option<u64> {
    fields[k]
        .as_u64()
        .or_else(|| fields[k].as_str()?.parse().ok())
}

/// Raw token amount after the transaction of the token account of `mint`
/// owned by `owner` (a pool vault).
fn vault_after(meta: &Value, owner: &str, mint: &str) -> Option<u64> {
    meta["postTokenBalances"]
        .as_array()?
        .iter()
        .find(|b| b["owner"].as_str() == Some(owner) && b["mint"].as_str() == Some(mint))?
        ["uiTokenAmount"]["amount"]
        .as_str()?
        .parse()
        .ok()
}

/// One buy or sell of a row, in raw units of the provider's orientation.
struct Op {
    buy: bool,
    trader: String,
    token: u64,
    quote: u64,
}

/// The provider's amounts of one decoded trade (`legacy`: the rule before
/// 2026-11-21 14:44:57 UTC, `serve::amounts`). `inverted`: a PumpSwap pool
/// whose on-chain base is SOL (the provider's token is the pool's quote).
fn op_of(d: &DecodedTrade, legacy: bool, inverted: bool) -> Result<Op> {
    let e = &d.event.fields;
    let g = |k: &str| num(e, k).with_context(|| format!("event field {k}"));
    let trader = e["user"].as_str().context("event user")?.to_owned();
    Ok(match d.event.name.as_str() {
        "TradeEvent" => {
            let base = d.trade.quote_raw;
            let fees = g("fee")? + g("creator_fee")?;
            let quote = match (legacy, d.trade.buy) {
                (true, _) => base,
                (false, true) => base + fees,
                (false, false) => base.saturating_sub(fees),
            };
            Op {
                buy: d.trade.buy,
                trader,
                token: g("token_amount")?,
                quote,
            }
        }
        // What the buyer spent: `user_quote_amount_in` for `buy` (the
        // amount in plus fees), `quote_amount_in` for `buy_exact_quote_in`
        // (the fees come out of it): the larger one.
        "BuyEvent" if !inverted => {
            let legacy_buy = d.instruction.name == "buy";
            Op {
                buy: true,
                trader,
                token: g("base_amount_out")?,
                quote: if legacy && legacy_buy {
                    g("quote_amount_in")?
                } else {
                    spent(e)?
                },
            }
        }
        "SellEvent" if !inverted => Op {
            buy: false,
            trader,
            token: g("base_amount_in")?,
            quote: if legacy {
                g("quote_amount_out")?
            } else {
                g("user_quote_amount_out")?
            },
        },
        // Inverted: buying SOL is selling the token, and back.
        // (Old rule: the amount into the pool, fees apart.)
        "BuyEvent" => Op {
            buy: false,
            trader,
            token: if legacy {
                g("quote_amount_in")?
            } else {
                spent(e)?
            },
            quote: g("base_amount_out")?,
        },
        "SellEvent" => Op {
            buy: true,
            trader,
            token: if legacy {
                g("quote_amount_out")?
            } else {
                g("user_quote_amount_out")?
            },
            quote: g("base_amount_in")?,
        },
        n => bail!("not a trade event: {n}"),
    })
}

/// Quote spent by a PumpSwap `BuyEvent` (see [`op_of`]).
fn spent(e: &Value) -> Result<u64> {
    let a = num(e, "quote_amount_in").context("event field quote_amount_in")?;
    let b = num(e, "user_quote_amount_in").context("event field user_quote_amount_in")?;
    Ok(a.max(b))
}

/// A signed raw amount (`virtual_quote_reserves` of PumpSwap) as a number.
fn ui_signed(raw: &Value, dec: u8) -> Option<Value> {
    let v: i128 = raw
        .as_i64()
        .map(i128::from)
        .or_else(|| raw.as_str()?.parse().ok())?;
    let u = ui(u64::try_from(v.unsigned_abs()).ok()?, dec);
    if v < 0 {
        serde_json::Number::from_f64(-u.as_f64()?).map(Value::Number)
    } else {
        Some(u)
    }
}

/// Pool reserves after a PumpSwap event (raw, on-chain base and quote): the
/// event's reserves before the trade, moved by the amounts in and out of the
/// pool as the provider counts them (`quote_amount_in` / `quote_amount_out`,
/// fees not taken apart).
fn amm_after(e: &Value, buy: bool) -> Option<(u64, u64)> {
    let (b, q) = (
        num(e, "pool_base_token_reserves")?,
        num(e, "pool_quote_token_reserves")?,
    );
    Some(if buy {
        (
            b.checked_sub(num(e, "base_amount_out")?)?,
            q.checked_add(num(e, "quote_amount_in")?)?,
        )
    } else {
        (
            b.checked_add(num(e, "base_amount_in")?)?,
            q.checked_sub(num(e, "quote_amount_out")?)?,
        )
    })
}

/// The block-level facts of a transaction a row needs.
pub(super) struct Placed {
    pub slot: u64,
    pub tx_index: Option<u32>,
    pub timestamp_ms: i64,
}

/// The rows PumpAPI would have sent for transaction `tx` (one per pool with
/// a trade event, in order of their first event), built over `template(poolId)`
/// (a row of the same pool, for the fields the chain does not give). Pools
/// without template are skipped (returned in the second list).
pub(super) fn rows_from_tx(
    tx: &Value,
    at: &Placed,
    template: &mut dyn FnMut(&str) -> Option<Value>,
) -> Result<(Vec<Value>, Vec<String>)> {
    let decoder = pump_decode::Decoder::new();
    let events = token_history::decode::trade_events(tx, at.tx_index.unwrap_or(0), &decoder)?;
    let meta = &tx["meta"];
    let signature = tx["transaction"]["signatures"][0]
        .as_str()
        .context("signature")?;
    let signer = tx["transaction"]["message"]["accountKeys"][0]
        .as_str()
        .context("fee payer")?;
    let legacy = token_history::serve::amounts::legacy(at.timestamp_ms);
    let mut pools: Vec<(String, Vec<&DecodedTrade>)> = Vec::new();
    for d in &events {
        let p = &d.trade.instrument.pool;
        match pools.iter_mut().find(|(q, _)| q == p) {
            Some((_, v)) => v.push(d),
            None => pools.push((p.clone(), vec![d])),
        }
    }
    let (mut rows, mut skipped) = (Vec::new(), Vec::new());
    for (pool, evs) in pools {
        let Some(mut row) = template(&pool) else {
            skipped.push(pool);
            continue;
        };
        let o = row.as_object_mut().context("template row")?;
        for k in NOT_REBUILT {
            o.remove(*k);
        }
        let i = &evs[0].trade.instrument;
        let amm = evs[0].event.name != "TradeEvent";
        let inverted = amm && i.mint == WSOL && i.quote != WSOL;
        let (mint, quote, td, qd) = if inverted {
            (&i.quote, &i.mint, i.quote_decimals, i.base_decimals)
        } else {
            (&i.mint, &i.quote, i.base_decimals, i.quote_decimals)
        };
        ensure!(
            o.get("mint").and_then(Value::as_str) == Some(mint.as_str())
                && o.get("poolId").and_then(Value::as_str) == Some(pool.as_str()),
            "template of another pool or mint"
        );
        let ops = evs
            .iter()
            .map(|d| op_of(d, legacy, inverted))
            .collect::<Result<Vec<_>>>()?;
        // Row level: the net amounts, the side of the net quote (paid: a
        // buy), of the net tokens when the quote nets to zero.
        let net = |f: &dyn Fn(&Op) -> u64| {
            ops.iter()
                .map(|o| if o.buy { f(o) as i128 } else { -(f(o) as i128) })
                .sum::<i128>()
        };
        let (nt, nq) = (net(&|o| o.token), net(&|o| o.quote));
        let buy = if nq != 0 {
            nq > 0
        } else if nt != 0 {
            nt > 0
        } else {
            ops[0].buy
        };
        let side = |b: bool| if b { "buy" } else { "sell" };
        o.insert("signature".into(), signature.into());
        o.insert("action".into(), side(buy).into());
        o.insert("txSigner".into(), signer.into());
        o.insert("tokenAmount".into(), ui(nt.unsigned_abs() as u64, td));
        o.insert("quoteAmount".into(), ui(nq.unsigned_abs() as u64, qd));
        o.insert(
            "breakdown".into(),
            ops.iter()
                .map(|op| {
                    json!({"action": side(op.buy), "trader": op.trader,
                        "tokenAmount": ui(op.token, td), "quoteAmount": ui(op.quote, qd)})
                })
                .collect(),
        );
        let last = &evs[evs.len() - 1].event.fields;
        let price = if !amm {
            let sol = matches!(
                last["quote_mint"].as_str(),
                None | Some("11111111111111111111111111111111")
            );
            let (vq, rq) = if sol {
                ("virtual_sol_reserves", "real_sol_reserves")
            } else {
                ("virtual_quote_reserves", "real_quote_reserves")
            };
            let g = |k: &str| num(last, k).with_context(|| format!("event field {k}"));
            o.insert("tokensInPool".into(), ui(g("real_token_reserves")?, td));
            o.insert("quoteInPool".into(), ui(g(rq)?, qd));
            o.insert(
                "vTokensInBondingCurve".into(),
                ui(g("virtual_token_reserves")?, td),
            );
            o.insert("vQuoteInBondingCurve".into(), ui(g(vq)?, qd));
            if let Some(m) = last["mayhem_mode"].as_bool() {
                o.insert("mayhemMode".into(), m.into());
            }
            f(&o["vQuoteInBondingCurve"])
                .zip(f(&o["vTokensInBondingCurve"]))
                .map(|(q, t)| q / t)
        } else {
            let le = &evs[evs.len() - 1];
            let (base, qv) = match amm_after(last, le.event.name == "BuyEvent") {
                Some(r) => r,
                None => (
                    vault_after(meta, &pool, &i.mint).context("pool base vault")?,
                    vault_after(meta, &pool, &i.quote).context("pool quote vault")?,
                ),
            };
            let (tok, quo) = if inverted { (qv, base) } else { (base, qv) };
            o.insert("tokensInPool".into(), ui(tok, td));
            o.insert("quoteInPool".into(), ui(quo, qd));
            // The virtual reserve of the pool's quote side: SOL for a normal
            // pool (`virtualQuoteInPool`), the token for an inverted one
            // (`virtualTokensInPool`, can be negative).
            let vkey = if inverted {
                "virtualTokensInPool"
            } else {
                "virtualQuoteInPool"
            };
            if let Some(v) = ui_signed(
                &last["virtual_quote_reserves"],
                if inverted { td } else { qd },
            ) {
                o.remove("virtualQuoteInPool");
                o.remove("virtualTokensInPool");
                o.insert(vkey.into(), v);
            }
            let vq = o.get("virtualQuoteInPool").and_then(f).unwrap_or(0.0);
            let vt = o.get("virtualTokensInPool").and_then(f).unwrap_or(0.0);
            f(&o["quoteInPool"])
                .zip(f(&o["tokensInPool"]))
                .map(|(q, t)| (q + vq) / (t + vt))
        };
        if let Some(p) = price.filter(|p| p.is_finite()) {
            let old_sol = o.get("priceSol").and_then(f);
            let old_usd = o.get("priceUsd").and_then(f);
            let psol = if quote == WSOL {
                p
            } else {
                p * o.get("quotePriceSol").and_then(f).unwrap_or(f64::NAN)
            };
            let num = |x: f64| serde_json::Number::from_f64(x).map_or(Value::Null, Value::Number);
            o.insert("price".into(), num(p));
            if psol.is_finite() {
                o.insert("priceSol".into(), num(psol));
                if let (Some(s), Some(u)) = (old_sol, old_usd)
                    && s > 0.0
                {
                    o.insert("priceUsd".into(), num(psol * (u / s)));
                }
            }
        }
        if let Some(fee) = meta["fee"].as_u64() {
            o.insert("priorityFee".into(), ui(fee, 9));
        }
        o.insert("block".into(), at.slot.into());
        o.insert("timestamp".into(), at.timestamp_ms.into());
        match at.tx_index {
            Some(t) if o.contains_key("txIndex") || at.timestamp_ms >= TXINDEX_SINCE_MS => {
                o.insert("txIndex".into(), t.into());
            }
            _ => {
                o.remove("txIndex");
            }
        }
        o.insert(REPAIRED_FROM.into(), REPAIRED_CHAIN.into());
        rows.push(row);
    }
    Ok((rows, skipped))
}

// ---- archive hours ---------------------------------------------------------------

fn pair_hash(sig: &str, pool: &str, slot: u64) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    (sig, pool, slot).hash(&mut h);
    h.finish()
}

/// What one provider archive hour tells the backfill.
#[derive(Default)]
pub(super) struct ArchiveHour {
    pub lines: u64,
    /// (signature, poolId, block) of every accepted row.
    pairs: HashSet<u64>,
    /// Per block, `(txIndex, timestamp)` of its accepted rows.
    slots: HashMap<u64, Vec<(Option<u64>, i64)>>,
    pub max_slot: u64,
    pub min_slot: u64,
    /// What it was read for (`Want`).
    wanted_slots: HashSet<u64>,
    wanted_pools: HashSet<String>,
    /// Accepted rows at the wanted blocks (phantoms), raw.
    pub at_slots: HashMap<u64, Vec<Value>>,
    /// Accepted rows of the wanted pools, raw, in line order.
    pub of_pools: HashMap<String, Vec<Value>>,
    /// Every `sample_every`-th buy/sell Pump row with the previous row of
    /// its pool (validation).
    pub samples: Vec<(Value, Option<Value>)>,
}

impl ArchiveHour {
    pub(super) fn has(&self, sig: &str, pool: &str, slot: u64) -> bool {
        self.pairs.contains(&pair_hash(sig, pool, slot))
    }
    /// The provider timestamp of a row of block `slot` at `tx_index`: the
    /// time of the row of the block nearest by `txIndex` (when both are
    /// known), else the block's median row time. `exclude`: one row of the
    /// block left out (validation of a row the provider sent).
    pub(super) fn timestamp(
        &self,
        slot: u64,
        tx_index: Option<u32>,
        exclude: Option<(Option<u64>, i64)>,
    ) -> Option<i64> {
        let mut v: Vec<(Option<u64>, i64)> = self.slots.get(&slot)?.clone();
        if let Some(x) = exclude
            && let Some(p) = v.iter().position(|e| *e == x)
        {
            v.remove(p);
        }
        if let Some(t) = tx_index
            && v.iter().any(|e| e.0.is_some())
        {
            return v
                .iter()
                .filter_map(|&(ti, ts)| Some((ti?.abs_diff(u64::from(t)), ts)))
                .min()
                .map(|b| b.1);
        }
        // Without `txIndex`: the block's median time (measured on
        // 2026-11-20 10h: 39 ms off at the median, 92 ms at p90; the first
        // row's time is 68 / 156 ms off).
        let mut ts: Vec<i64> = v.iter().map(|e| e.1).collect();
        ts.sort_unstable();
        ts.get(ts.len().saturating_sub(1) / 2).copied()
    }
}

/// Local copies of archive hours (`NAME=PATH,..`, zstd or plain JSON lines),
/// used instead of downloads.
fn local_archives(a: &Args) -> HashMap<String, std::path::PathBuf> {
    a.opt("--archive-files")
        .unwrap_or("")
        .split(',')
        .filter_map(|s| s.split_once('='))
        .map(|(n, p)| (n.to_owned(), std::path::PathBuf::from(p)))
        .collect()
}

pub(super) struct Want<'a> {
    pub slots: &'a HashSet<u64>,
    pub pools: &'a HashSet<String>,
    pub sample_every: u64,
    pub sample_max: usize,
}

/// Reads archive file `path` of hour `hour` (zstd, or plain JSON lines).
pub(super) fn load_archive(path: &Path, hour: i64, want: &Want) -> Result<ArchiveHour> {
    let name = hour_name(hour * HOUR_MS);
    let t0 = Instant::now();
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let reader: Box<dyn std::io::Read> = if path.extension().is_some_and(|e| e == "zst") {
        let mut d = zstd::stream::read::Decoder::new(file)?;
        d.window_log_max(token_history::lines::ZSTD_WINDOW_LOG_MAX)?;
        Box::new(d)
    } else {
        Box::new(file)
    };
    let mut h = ArchiveHour {
        min_slot: u64::MAX,
        wanted_slots: want.slots.clone(),
        wanted_pools: want.pools.clone(),
        ..Default::default()
    };
    let mut last_of_pool: HashMap<String, Value> = HashMap::new();
    let mut trades = 0u64;
    for line in token_history::lines::capped(BufReader::new(reader), ARCHIVE_LINE_LIMIT) {
        let line = line?;
        h.lines += 1;
        if line.is_empty() {
            continue;
        }
        let mut v: Value = serde_json::from_slice(&line)
            .with_context(|| format!("archive {name} line {}", h.lines))?;
        // Local test copies wrap the row as {"line", "row"}.
        if v.get("row").is_some() && v.get("line").is_some() {
            v = v["row"].take();
        }
        if !token_history::pumpapi::accept_row(&v) {
            continue;
        }
        let s = |k: &str| v[k].as_str().unwrap_or("");
        let slot = v["block"].as_u64().unwrap_or(0);
        h.pairs.insert(pair_hash(s("signature"), s("poolId"), slot));
        if let Some(ts) = v["timestamp"].as_i64() {
            h.slots
                .entry(slot)
                .or_default()
                .push((v["txIndex"].as_u64(), ts));
        }
        h.max_slot = h.max_slot.max(slot);
        h.min_slot = h.min_slot.min(slot);
        if want.slots.contains(&slot) {
            h.at_slots.entry(slot).or_default().push(v.clone());
        }
        if want.pools.contains(s("poolId")) {
            h.of_pools
                .entry(s("poolId").to_owned())
                .or_default()
                .push(v.clone());
        }
        if want.sample_every > 0
            && matches!(s("pool"), "pump" | "pump-amm")
            && matches!(s("action"), "buy" | "sell")
        {
            let pool = s("poolId").to_owned();
            trades += 1;
            if trades.is_multiple_of(want.sample_every) && h.samples.len() < want.sample_max {
                h.samples
                    .push((v.clone(), last_of_pool.get(&pool).cloned()));
            }
            let mut slim = v;
            if let Some(o) = slim.as_object_mut() {
                for k in NOT_REBUILT {
                    o.remove(*k);
                }
            }
            last_of_pool.insert(pool, slim);
        }
    }
    eprintln!(
        "{}",
        json!({"chain_backfill_archive": name, "lines": h.lines,
            "seconds": t0.elapsed().as_secs_f64()})
    );
    Ok(h)
}

// ---- candidates ------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Candidate {
    Relanded {
        hour: i64,
        skipped_slot: u64,
        signatures: Option<Vec<String>>,
    },
    Break {
        hour: i64,
        mint: String,
        pool: String,
        prev_slot: u64,
        next_slot: u64,
    },
}

impl Candidate {
    fn hour(&self) -> i64 {
        match self {
            Candidate::Relanded { hour, .. } | Candidate::Break { hour, .. } => *hour,
        }
    }
    fn key(&self) -> String {
        match self {
            Candidate::Relanded {
                hour,
                skipped_slot,
                signatures,
            } => format!(
                "relanded {hour} {skipped_slot} {}",
                signatures.as_ref().map(|s| s.join(",")).unwrap_or_default()
            ),
            Candidate::Break {
                hour,
                pool,
                prev_slot,
                next_slot,
                ..
            } => format!("break {hour} {pool} {prev_slot} {next_slot}"),
        }
    }
}

fn hour_of(v: &Value) -> Result<i64> {
    match &v["hour"] {
        Value::String(s) => hour_id(s),
        Value::Number(n) => n.as_i64().context("hour"),
        _ => bail!("candidate without hour: {v}"),
    }
}

pub(super) fn parse_candidate(v: &Value) -> Result<Candidate> {
    let u = |k: &str| v[k].as_u64().with_context(|| format!("candidate {k}: {v}"));
    let s = |k: &str| {
        v[k].as_str()
            .map(str::to_owned)
            .with_context(|| format!("candidate {k}: {v}"))
    };
    Ok(match v["kind"].as_str() {
        Some("relanded") => Candidate::Relanded {
            hour: hour_of(v)?,
            skipped_slot: u("skippedSlot")?,
            signatures: v["signatures"].as_array().map(|a| {
                a.iter()
                    .filter_map(|s| s.as_str().map(str::to_owned))
                    .collect()
            }),
        },
        Some("break") => {
            let (prev_slot, next_slot) = (u("prevSlot")?, u("nextSlot")?);
            ensure!(
                prev_slot <= next_slot,
                "break candidate: prevSlot after nextSlot"
            );
            Candidate::Break {
                hour: hour_of(v)?,
                mint: s("mint")?,
                pool: s("pool")?,
                prev_slot,
                next_slot,
            }
        }
        _ => bail!("candidate kind must be relanded or break: {v}"),
    })
}

/// Relanded candidates of stored hours: the slots of their rows flagged
/// `NOT_FINALIZED` in `order.t2`.
fn from_order(dir: &Path, names: &[&str]) -> Result<Vec<Candidate>> {
    let mut out = Vec::new();
    for name in names {
        let hour = hour_id(name)?;
        let Some(loaded) = token_history::order::hour::load_hour(dir, hour)? else {
            eprintln!(
                "{}",
                json!({"chain_backfill_skip": name, "reason": "hour not stored"})
            );
            continue;
        };
        let Some(file) = token_history::order::OrderFile::open_hour(dir, name)? else {
            eprintln!(
                "{}",
                json!({"chain_backfill_skip": name, "reason": "no order.t2"})
            );
            continue;
        };
        ensure!(
            file.rows as usize == loaded.rows.len(),
            "{name}: order.t2 of other rows (run order-hours)"
        );
        let mut slots = BTreeSet::new();
        let mut reader = token_history::order::OrderReader::new(file);
        for r in &loaded.rows {
            if reader.get(r.row)?.flags & token_history::order::flags::NOT_FINALIZED != 0
                && let Some(s) = r.slot
            {
                slots.insert(s);
            }
        }
        out.extend(slots.into_iter().map(|s| Candidate::Relanded {
            hour,
            skipped_slot: s,
            signatures: None,
        }));
    }
    Ok(out)
}

// ---- the run ---------------------------------------------------------------------

/// Archive hours of one run: downloaded once (kept in `work` while the
/// run works on the hour or a neighbour), read again for other wants.
struct Archives<'a> {
    work: &'a Path,
    local: HashMap<String, std::path::PathBuf>,
    downloaded: BTreeMap<i64, std::path::PathBuf>,
    hours: BTreeMap<i64, ArchiveHour>,
}

const NO_SLOTS: &[u64] = &[];

impl Archives<'_> {
    /// The archive file of `hour`; `None` when not published.
    fn file(&mut self, hour: i64) -> Result<Option<std::path::PathBuf>> {
        let name = hour_name(hour * HOUR_MS);
        if let Some(p) = self.local.get(&name) {
            return Ok(Some(p.clone()));
        }
        if let Some(p) = self.downloaded.get(&hour) {
            return Ok(Some(p.clone()));
        }
        let Some((key, size)) = archive_entry(hour)? else {
            return Ok(None);
        };
        // Only the hour and its neighbours stay on disk (~500 MB each).
        let far: Vec<i64> = self
            .downloaded
            .keys()
            .copied()
            .filter(|k| (k - hour).abs() > 1)
            .collect();
        for k in far {
            if let Some(p) = self.downloaded.remove(&k) {
                fs::remove_file(p).ok();
            }
        }
        let part = self.work.join(format!("{name}.archive.zst"));
        download_archive(&part, &format!("{ARCHIVE_ORIGIN}{key}"), size)?;
        self.downloaded.insert(hour, part.clone());
        Ok(Some(part))
    }

    /// Hour `hour` read with at least `slots` and `pools` wanted; `None`
    /// when its archive is not published.
    fn load(
        &mut self,
        hour: i64,
        slots: &HashSet<u64>,
        pools: &HashSet<String>,
    ) -> Result<Option<&ArchiveHour>> {
        let fresh = self
            .hours
            .get(&hour)
            .is_none_or(|h| !slots.is_subset(&h.wanted_slots) || !pools.is_subset(&h.wanted_pools));
        if fresh {
            let Some(path) = self.file(hour)? else {
                return Ok(None);
            };
            let (mut s, mut p) = (slots.clone(), pools.clone());
            if let Some(old) = self.hours.get(&hour) {
                s.extend(&old.wanted_slots);
                p.extend(old.wanted_pools.iter().cloned());
            }
            let want = Want {
                slots: &s,
                pools: &p,
                sample_every: 0,
                sample_max: 0,
            };
            let h = load_archive(&path, hour, &want)?;
            self.hours.retain(|k, _| (k - hour).abs() <= 1);
            self.hours.insert(hour, h);
        }
        Ok(self.hours.get(&hour))
    }

    /// The hour (`hour` or a neighbour) whose archive has block `slot`.
    fn of_slot(&mut self, hour: i64, slot: u64) -> Result<Option<i64>> {
        let none = (NO_SLOTS.iter().copied().collect(), HashSet::new());
        let Some(h) = self.load(hour, &none.0, &none.1)? else {
            return Ok(None);
        };
        let next = if h.slots.contains_key(&slot) {
            return Ok(Some(hour));
        } else if slot > h.max_slot {
            hour + 1
        } else if slot < h.min_slot {
            hour - 1
        } else {
            return Ok(None);
        };
        Ok(self
            .load(next, &none.0, &none.1)?
            .filter(|n| n.slots.contains_key(&slot))
            .map(|_| next))
    }
}

impl Drop for Archives<'_> {
    fn drop(&mut self) {
        for p in self.downloaded.values() {
            fs::remove_file(p).ok();
        }
    }
}

/// What one candidate gave.
#[derive(Default, serde::Serialize)]
struct Outcome {
    rows: Vec<Value>,
    notes: Vec<Value>,
}

/// Places transaction `tx` (landed in `slot`) and builds its rows.
fn build(
    calls: &mut Calls,
    arch: &mut Archives,
    hour: i64,
    tx: &Value,
    template: &mut dyn FnMut(&str) -> Option<Value>,
    only_pool: Option<&str>,
    out: &mut Outcome,
) -> Result<()> {
    let sig = tx["transaction"]["signatures"][0]
        .as_str()
        .context("signature")?
        .to_owned();
    let slot = tx["slot"].as_u64().context("transaction slot")?;
    let tx_index = calls.tx_index(slot, &sig)?;
    let in_hour = arch.of_slot(hour, slot)?;
    let ts = in_hour
        .and_then(|h| arch.hours[&h].timestamp(slot, tx_index, None))
        .or_else(|| tx["blockTime"].as_i64().map(|t| t * 1000))
        .context("no time for the transaction")?;
    let at = Placed {
        slot,
        tx_index,
        timestamp_ms: ts,
    };
    let (rows, skipped) = rows_from_tx(tx, &at, template)?;
    for p in skipped {
        out.notes
            .push(json!({"signature": sig, "pool": p, "skipped": "no template row of the pool"}));
    }
    for r in rows {
        let pool = r["poolId"].as_str().unwrap_or("");
        if only_pool.is_some_and(|p| p != pool) {
            continue;
        }
        // Sent by the provider after all (in the hour of its block).
        if in_hour.is_some_and(|h| arch.hours[&h].has(&sig, pool, slot)) {
            out.notes
                .push(json!({"signature": sig, "pool": pool, "skipped": "already in the archive"}));
            continue;
        }
        out.rows.push(r);
    }
    Ok(())
}

fn relanded(
    calls: &mut Calls,
    arch: &mut Archives,
    hour: i64,
    skipped_slot: u64,
    sigs: &Option<Vec<String>>,
) -> Result<Outcome> {
    let mut out = Outcome::default();
    let want: HashSet<u64> = [skipped_slot].into();
    let phantoms: Vec<Value> = arch
        .load(hour, &want, &HashSet::new())?
        .context("archive of the hour not published")?
        .at_slots
        .get(&skipped_slot)
        .cloned()
        .unwrap_or_default();
    let mut wanted: Vec<String> = match sigs {
        Some(s) => s.clone(),
        None => phantoms
            .iter()
            .filter_map(|r| r["signature"].as_str().map(str::to_owned))
            .collect(),
    };
    wanted.dedup();
    let wanted: Vec<String> = {
        let mut seen = HashSet::new();
        wanted
            .into_iter()
            .filter(|s| seen.insert(s.clone()))
            .collect()
    };
    if wanted.is_empty() {
        out.notes.push(
            json!({"skippedSlot": skipped_slot, "skipped": "no phantom row in the archive hour"}),
        );
    }
    for sig in wanted {
        let Some(tx) = calls.transaction(&sig)? else {
            out.notes
                .push(json!({"signature": sig, "skipped": "never landed (expired)"}));
            continue;
        };
        let slot = tx["slot"].as_u64().context("slot")?;
        if slot <= skipped_slot || slot > skipped_slot + MAX_RELAND_SLOTS {
            out.notes.push(json!({"signature": sig, "slot": slot,
                "skipped": "landed outside the re-landing window"}));
            continue;
        }
        if !tx["meta"]["err"].is_null() {
            out.notes
                .push(json!({"signature": sig, "slot": slot, "skipped": "failed on chain"}));
            continue;
        }
        let own: Vec<&Value> = phantoms
            .iter()
            .filter(|r| r["signature"].as_str() == Some(sig.as_str()))
            .collect();
        let mut template = |pool: &str| {
            own.iter()
                .chain(phantoms.iter().collect::<Vec<_>>().iter())
                .find(|r| r["poolId"].as_str() == Some(pool))
                .map(|r| (*r).clone())
        };
        build(calls, arch, hour, &tx, &mut template, None, &mut out)?;
    }
    Ok(out)
}

fn broken(
    calls: &mut Calls,
    arch: &mut Archives,
    hour: i64,
    mint: &str,
    pool: &str,
    prev_slot: u64,
    next_slot: u64,
) -> Result<Outcome> {
    let mut out = Outcome::default();
    let pools: HashSet<String> = [pool.to_owned()].into();
    let slots = HashSet::new();
    // The pool's rows of the hour, and of a neighbour hour when a bounding
    // row lies there (provider hours overlap their neighbours a little).
    let of = |arch: &mut Archives, h: i64| -> Result<Vec<Value>> {
        Ok(arch
            .load(h, &slots, &pools)?
            .and_then(|a| a.of_pools.get(pool).cloned())
            .unwrap_or_default())
    };
    let at = |rows: &[Value], slot: u64| rows.iter().any(|r| r["block"].as_u64() == Some(slot));
    let mut rows = of(arch, hour)?;
    if !at(&rows, prev_slot) {
        let mut before = of(arch, hour - 1)?;
        before.append(&mut rows);
        rows = before;
    }
    if !at(&rows, next_slot) {
        rows.extend(of(arch, hour + 1)?);
    }
    // Stable: rows without `txIndex` keep their line order.
    rows.sort_by_key(|r| {
        (
            r["block"].as_u64().unwrap_or(0),
            r["txIndex"].as_u64().unwrap_or(0),
        )
    });
    let sig = |r: &Value| r["signature"].as_str().map(str::to_owned);
    let until = rows
        .iter()
        .find(|r| r["block"].as_u64() == Some(prev_slot))
        .and_then(sig);
    let before = rows
        .iter()
        .rev()
        .find(|r| r["block"].as_u64() == Some(next_slot))
        .and_then(sig);
    let known: HashSet<String> = rows.iter().filter_map(sig).collect();
    let mut found = Vec::new();
    let mut cursor = before.clone();
    for _ in 0..MAX_SIGNATURE_PAGES {
        let page = calls.signatures_for_address(pool, cursor.as_deref(), until.as_deref())?;
        let n = page.len();
        let mut past = false;
        for s in &page {
            let slot = s["slot"].as_u64().unwrap_or(0);
            past |= slot < prev_slot;
            let sg = s["signature"].as_str().unwrap_or("").to_owned();
            if (prev_slot..=next_slot).contains(&slot) && s["err"].is_null() && !known.contains(&sg)
            {
                found.push(sg);
            }
        }
        cursor = page
            .last()
            .and_then(|s| s["signature"].as_str().map(str::to_owned));
        if n < 1000 || past || cursor.is_none() {
            break;
        }
    }
    if until.is_none() || before.is_none() {
        out.notes.push(json!({"pool": pool, "note": "a bounding row was not in the archive hours read: bounds by slot"}));
    }
    let prev_row = rows
        .iter()
        .rev()
        .find(|r| r["block"].as_u64().is_some_and(|b| b <= prev_slot))
        .or(rows.first())
        .cloned();
    for sg in found {
        let Some(tx) = calls.transaction(&sg)? else {
            out.notes
                .push(json!({"signature": sg, "skipped": "not found"}));
            continue;
        };
        let mut template = |p: &str| {
            prev_row
                .as_ref()
                .filter(|r| r["poolId"].as_str() == Some(p) && r["mint"].as_str() == Some(mint))
                .cloned()
        };
        build(calls, arch, hour, &tx, &mut template, Some(pool), &mut out)?;
    }
    Ok(out)
}

/// `history2 chain-backfill OUT (--candidates FILE | --from-order HOURS)
/// [--dry-run] [--no-request] [--work DIR] [--rpc-interval-ms MS]
/// [--archive-files NAME=PATH,..] [--fixtures FILE]`, or
/// `history2 chain-backfill OUT --validate N --hours NAME [--every K]`.
pub fn run(dir: &Path, a: &Args) -> Result<()> {
    let work = a
        .opt("--work")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| dir.join("tmp/chain-backfill"));
    fs::create_dir_all(&work)?;
    let interval = Duration::from_millis(a.num("--rpc-interval-ms", 300)?);
    let fixtures: Vec<std::path::PathBuf> = a
        .opt("--fixtures")
        .map(|s| s.split(',').map(std::path::PathBuf::from).collect())
        .unwrap_or_default();
    let fixture_refs: Vec<&Path> = fixtures.iter().map(|p| p.as_path()).collect();
    let live = if a.0.iter().any(|x| x == "--offline") {
        None
    } else {
        Some(Rpc::from_env(interval)?)
    };
    let mut calls = Calls::open(&fixture_refs, Some(&work.join("rpc.jsonl")), live)?;
    let mut arch = Archives {
        work: &work,
        local: local_archives(a),
        downloaded: BTreeMap::new(),
        hours: BTreeMap::new(),
    };
    if let Some(n) = a.opt("--validate") {
        let name = a.opt("--hours").context("--validate needs --hours NAME")?;
        let report = validate(
            &mut calls,
            &mut arch,
            hour_id(name)?,
            n.parse()?,
            a.num("--every", 997)?,
            a.opt("--dump").map(Path::new),
        )?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    let mut cands = Vec::new();
    if let Some(p) = a.opt("--candidates") {
        for (i, l) in fs::read_to_string(p)?.lines().enumerate() {
            if l.trim().is_empty() {
                continue;
            }
            let v: Value =
                serde_json::from_str(l).with_context(|| format!("{p} line {}", i + 1))?;
            cands.push(parse_candidate(&v)?);
        }
    }
    if let Some(h) = a.opt("--from-order") {
        let names: Vec<&str> = h.split(',').filter(|s| !s.is_empty()).collect();
        cands.extend(from_order(dir, &names)?);
    }
    ensure!(
        a.opt("--candidates").is_some() || a.opt("--from-order").is_some(),
        "chain-backfill needs --candidates FILE or --from-order HOURS"
    );
    let dry = a.0.iter().any(|x| x == "--dry-run");
    let no_request = a.0.iter().any(|x| x == "--no-request");
    let done_path = work.join("done.jsonl");
    let done: HashSet<String> = fs::read_to_string(&done_path)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter_map(|v| v["key"].as_str().map(str::to_owned))
        .collect();
    let mut by_hour: BTreeMap<i64, Vec<Candidate>> = BTreeMap::new();
    let mut skipped_done = 0;
    for c in cands {
        if !dry && done.contains(&c.key()) {
            skipped_done += 1;
            continue;
        }
        by_hour.entry(c.hour()).or_default().push(c);
    }
    let mut summary = json!({"candidates_done_before": skipped_done, "hours": []});
    let store = Store::open(dir).ok();
    for (hour, cs) in by_hour {
        let slots: HashSet<u64> = cs
            .iter()
            .filter_map(|c| match c {
                Candidate::Relanded { skipped_slot, .. } => Some(*skipped_slot),
                _ => None,
            })
            .collect();
        let pools: HashSet<String> = cs
            .iter()
            .filter_map(|c| match c {
                Candidate::Break { pool, .. } => Some(pool.clone()),
                _ => None,
            })
            .collect();
        // One read of the hour for all its candidates.
        arch.load(hour, &slots, &pools)?
            .with_context(|| format!("archive of {} not published", hour_name(hour * HOUR_MS)))?;
        let mut per_hour: BTreeMap<i64, Vec<Value>> = BTreeMap::new();
        let mut keys = Vec::new();
        let mut notes = Vec::new();
        for c in &cs {
            let o = match c {
                Candidate::Relanded {
                    skipped_slot,
                    signatures,
                    ..
                } => relanded(&mut calls, &mut arch, hour, *skipped_slot, signatures)?,
                Candidate::Break {
                    mint,
                    pool,
                    prev_slot,
                    next_slot,
                    ..
                } => broken(
                    &mut calls, &mut arch, hour, mint, pool, *prev_slot, *next_slot,
                )?,
            };
            for r in o.rows {
                let t = r["timestamp"].as_i64().context("row timestamp")?;
                per_hour.entry(t.div_euclid(HOUR_MS)).or_default().push(r);
            }
            notes.extend(o.notes.into_iter().map(|mut n| {
                n["candidate"] = c.key().into();
                n
            }));
            keys.push(c.key());
        }
        for (h, rows) in per_hour {
            let name = hour_name(h * HOUR_MS);
            let entry = if dry {
                for r in &rows {
                    println!("{}", json!({"would_add": name, "row": r}));
                }
                json!({"hour": name, "rows": rows.len(), "dry_run": true})
            } else {
                let (added, sha) = merge_patch(dir, &name, &rows)?;
                let stored = store.as_ref().is_some_and(|s| s.hours.contains_key(&h));
                // Asked even when nothing was added now: a run cut between
                // its patch and its request asks at the rerun.
                let requested = stored && !no_request && request_reseal(dir, h, &sha)?;
                json!({"hour": name, "rows": rows.len(), "added": added, "patch_sha256": sha,
                    "reseal_requested": requested, "stored": stored})
            };
            eprintln!("{}", json!({"chain_backfill_hour": entry}));
            summary["hours"].as_array_mut().unwrap().push(entry);
        }
        for n in &notes {
            eprintln!("{}", json!({"chain_backfill_note": n}));
        }
        if !dry {
            let mut f = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&done_path)?;
            for k in keys {
                writeln!(f, "{}", json!({"key": k}))?;
            }
            f.sync_all()?;
        }
    }
    summary["rpc"] = calls.stats();
    println!("{summary}");
    Ok(())
}

// ---- validation ------------------------------------------------------------------

/// JSON equality with numbers compared as doubles (`1e-09` is `1e-9`).
pub(super) fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(a, b)| same(a, b))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same(v, w)))
        }
        _ => a == b,
    }
}

/// Builds rows for trades PumpAPI did send (every `every`-th Pump buy/sell
/// of archive hour `hour`, at most `n`) over the previous row of their pool,
/// and compares them field by field with the provider's (projected rows,
/// `localTimestamp` aside).
fn validate(
    calls: &mut Calls,
    arch: &mut Archives,
    hour: i64,
    n: usize,
    every: u64,
    dump: Option<&Path>,
) -> Result<Value> {
    let mut dump = dump.map(File::create).transpose()?;
    let (slots, pools) = (HashSet::new(), HashSet::new());
    let want = Want {
        slots: &slots,
        pools: &pools,
        sample_every: every,
        sample_max: n,
    };
    let path = arch
        .file(hour)?
        .context("archive of the hour not published")?;
    let h = load_archive(&path, hour, &want)?;
    let samples = h.samples.clone();
    arch.hours.insert(hour, h);
    let mut fields: BTreeMap<String, (u64, Vec<Value>)> = BTreeMap::new();
    let (mut compared, mut exact, mut no_template, mut failed) = (0u64, 0u64, 0u64, Vec::new());
    for (actual, prev) in samples {
        let Some(prev) = prev else {
            no_template += 1;
            continue;
        };
        let sig = actual["signature"].as_str().unwrap_or("").to_owned();
        let pool = actual["poolId"].as_str().unwrap_or("").to_owned();
        let r = (|| -> Result<Option<Value>> {
            let Some(tx) = calls.transaction(&sig)? else {
                return Ok(None);
            };
            let slot = tx["slot"].as_u64().context("slot")?;
            let tx_index = calls.tx_index(slot, &sig)?;
            let ts = arch.hours[&hour]
                .timestamp(
                    slot,
                    tx_index,
                    Some((
                        actual["txIndex"].as_u64(),
                        actual["timestamp"].as_i64().unwrap_or(0),
                    )),
                )
                .or_else(|| tx["blockTime"].as_i64().map(|t| t * 1000))
                .context("block time")?;
            let at = Placed {
                slot,
                tx_index,
                timestamp_ms: ts,
            };
            let mut template = |p: &str| (p == pool).then(|| prev.clone());
            let (rows, _) = rows_from_tx(&tx, &at, &mut template)?;
            Ok(rows.into_iter().find(|r| r["poolId"] == pool.as_str()))
        })();
        let built = match r {
            Ok(Some(b)) => b,
            Ok(None) => {
                failed.push(json!({"signature": sig, "error": "no row built"}));
                continue;
            }
            Err(e) => {
                failed.push(json!({"signature": sig, "error": format!("{e:#}")}));
                continue;
            }
        };
        compared += 1;
        if let Some(f) = &mut dump {
            let events: Vec<Value> = calls
                .transaction(&sig)?
                .map(|tx| {
                    token_history::decode::trade_events(&tx, 0, &pump_decode::Decoder::new())
                        .map(|v| {
                            v.into_iter()
                                .map(|d| {
                                    json!({"name": d.event.name, "ix": d.instruction.name,
                                    "fields": d.event.fields})
                                })
                                .collect()
                        })
                        .unwrap_or_default()
                })
                .unwrap_or_default();
            writeln!(
                f,
                "{}",
                json!({"provider": actual, "template": prev, "built": built, "events": events})
            )?;
        }
        let mut want_row = actual.clone();
        let mut got = built;
        for o in [want_row.as_object_mut(), got.as_object_mut()]
            .into_iter()
            .flatten()
        {
            for k in NOT_REBUILT {
                o.remove(*k);
            }
            o.remove(REPAIRED_FROM);
        }
        let (w, g) = (want_row.as_object().unwrap(), got.as_object().unwrap());
        let keys: BTreeSet<&String> = w.keys().chain(g.keys()).collect();
        let mut identical = true;
        for k in keys {
            let (x, y) = (w.get(k), g.get(k));
            let eq = match (x, y) {
                (Some(a), Some(b)) => same(a, b),
                _ => x == y,
            };
            if !eq {
                identical = false;
                let e = fields.entry(k.clone()).or_default();
                e.0 += 1;
                if e.1.len() < 3 {
                    e.1.push(json!({"signature": sig, "provider": x, "built": y}));
                }
            }
        }
        exact += u64::from(identical);
    }
    let diffs: serde_json::Map<String, Value> = fields
        .into_iter()
        .map(|(k, (c, ex))| (k, json!({"rows_differing": c, "examples": ex})))
        .collect();
    Ok(
        json!({"hour": hour_name(hour * HOUR_MS), "compared": compared, "rows_identical": exact,
        "no_template": no_template, "failed": failed.len(), "failures": failed.iter().take(5).collect::<Vec<_>>(),
        "fields": diffs, "rpc": calls.stats()}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIX: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/bin/history2/testdata/chain-backfill"
    );

    fn fixture(name: &str) -> std::path::PathBuf {
        Path::new(FIX).join(name)
    }

    fn calls() -> Calls {
        Calls::open(&[&fixture("rpc.jsonl.zst")], None, None).unwrap()
    }

    /// Real provider rows (2026-11-27 10h, real amounts with `txIndex`;
    /// 2026-11-20 10h, old amounts), the previous row of their pool and the
    /// recorded transactions, one per kind of trade.
    fn cases() -> Vec<Value> {
        let raw =
            zstd::stream::decode_all(&fs::read(fixture("builder.jsonl.zst")).unwrap()[..]).unwrap();
        raw.split(|b| *b == b'\n')
            .filter(|l| !l.is_empty())
            .map(|l| serde_json::from_slice(l).unwrap())
            .collect()
    }

    /// Fields taken from the template that may have moved since (prices of
    /// another time, pool settings), or derived from them (USD and quote
    /// prices): compared loosely.
    const LOOSE: &[&str] = &[
        "priceUsd",
        "quotePriceSol",
        "quotePriceUsd",
        "quoteMarketCapSol",
        "quoteMarketCapUsd",
        "supply",
        "poolFeeRate",
        "solRouteFeeRate",
        "burnedLiquidity",
    ];

    fn differences(provider: &Value, built: &Value) -> Vec<String> {
        let (w, g) = (provider.as_object().unwrap(), built.as_object().unwrap());
        let mut out = Vec::new();
        for k in w.keys().chain(g.keys()).collect::<BTreeSet<_>>() {
            if NOT_REBUILT.contains(&k.as_str()) || k == REPAIRED_FROM {
                continue;
            }
            let (x, y) = (w.get(k), g.get(k));
            let eq = match (x, y) {
                (Some(a), Some(b)) => same(a, b),
                _ => x == y,
            };
            if !eq {
                out.push(k.clone());
            }
        }
        out
    }

    #[test]
    fn rows_built_from_the_chain_equal_the_rows_the_provider_sent() {
        let mut calls = calls();
        let cases = cases();
        assert!(cases.len() >= 20);
        for c in &cases {
            let p = &c["provider"];
            let sig = p["signature"].as_str().unwrap();
            let tx = calls.transaction(sig).unwrap().expect("recorded");
            let at = Placed {
                slot: c["placed"]["slot"].as_u64().unwrap(),
                tx_index: c["placed"]["txIndex"].as_u64().map(|t| t as u32),
                timestamp_ms: c["placed"]["timestamp"].as_i64().unwrap(),
            };
            let pool = p["poolId"].as_str().unwrap();
            let t = c["template"].clone();
            let mut template = |q: &str| (q == pool).then(|| t.clone());
            let (rows, _) = rows_from_tx(&tx, &at, &mut template).unwrap();
            let built = rows
                .iter()
                .find(|r| r["poolId"] == pool)
                .expect("row of the pool");
            assert_eq!(built[REPAIRED_FROM], REPAIRED_CHAIN);
            let quote_is_sol = p["quoteMint"] == WSOL;
            for k in differences(p, built) {
                let loose = LOOSE.contains(&k.as_str()) || (k == "priceSol" && !quote_is_sol);
                assert!(
                    loose,
                    "{}: {k} differs: provider {} built {}",
                    c["case"], p[&k], built[&k]
                );
                if let (Some(a), Some(b)) = (p[&k].as_f64(), built[&k].as_f64())
                    && k.starts_with("price")
                {
                    assert!((a / b - 1.0).abs() < 1e-2, "{}: {k} {a} vs {b}", c["case"]);
                }
            }
        }
    }

    #[test]
    fn amounts_follow_the_era_and_rows_net_their_operations() {
        // PumpSwap `buy_exact_quote_in` spends `quote_amount_in`, `buy`
        // spends `user_quote_amount_in`: the larger one.
        let e = json!({"quote_amount_in": 100, "user_quote_amount_in": 97});
        assert_eq!(spent(&e).unwrap(), 100);
        let e = json!({"quote_amount_in": "100", "user_quote_amount_in": "103"});
        assert_eq!(spent(&e).unwrap(), 103);
        assert_eq!(ui(1, 9), json!(1e-9));
        assert_eq!(ui(208_463_541_351, 6), json!(208463.541351));
        assert_eq!(ui(0, 6), json!(0.0));
        assert_eq!(ui_signed(&json!("-9450637"), 6), Some(json!(-9.450637)));
        let e = json!({"pool_base_token_reserves": 1000, "pool_quote_token_reserves": 50,
            "base_amount_out": 10, "quote_amount_in": 5});
        assert_eq!(amm_after(&e, true), Some((990, 55)));
        // The case set holds both eras, rows of several operations and
        // inverted pools.
        let cases = cases();
        let has = |s: &str| {
            cases
                .iter()
                .any(|c| c["case"].as_str().unwrap().contains(s))
        };
        for s in [
            "legacy",
            "real",
            "inv-multi",
            "inv-tokensell",
            "pump-quote",
            "amm-buy buy_exact_quote_in",
        ] {
            assert!(has(s), "{s}");
        }
    }

    fn args(v: &[&str]) -> Args {
        Args(
            std::iter::once("history2")
                .chain(v.iter().copied())
                .map(str::to_owned)
                .collect(),
        )
    }

    fn write_lines(p: &Path, rows: &[Value]) {
        let mut s = String::new();
        for r in rows {
            s.push_str(&r.to_string());
            s.push('\n');
        }
        fs::write(p, s).unwrap();
    }

    /// The first trade of a cold mint, swallowed by the provider restart of
    /// 2026-11-21 14:44:57: found between the two rows of the pool, built,
    /// written to the patch once (a rerun adds nothing).
    #[test]
    fn a_break_finds_the_missing_trade_between_two_rows() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let cands = d.join("candidates.jsonl");
        write_lines(
            &cands,
            &[json!({"kind": "break", "hour": "2026-11-21-14",
                "mint": "11X75aTURtQ7o5VQLnPmSnHJVJr24Q5A3E3CTeCpump",
                "pool": "GkJyDHcMr4hpnyFzC4pGyj6U2R8viaUuKZyK29Ah9hm8",
                "prevSlot": 472173938, "nextSlot": 472177283})],
        );
        let archive = format!(
            "2026-11-21-14={}",
            fixture("archive-2026-11-21-14.jsonl.zst").display()
        );
        let fixtures = fixture("rpc.jsonl.zst");
        let a = args(&[
            "chain-backfill",
            d.to_str().unwrap(),
            "--candidates",
            cands.to_str().unwrap(),
            "--offline",
            "--fixtures",
            fixtures.to_str().unwrap(),
            "--archive-files",
            &archive,
        ]);
        run(d, &a)?;
        let (rows, sha) = read_patch(d, "2026-11-21-14")?.expect("patch");
        assert_eq!(rows.len(), 1);
        let r = &rows[0];
        assert_eq!(
            r["signature"],
            "5zF2Livu4CYPfNdVCKAQHVSQY5xmU1tmYjz2yjRppQYLJeQcyFky8inH2Qj6VSHz5F7sSayTMXq6PufxMU6MC8An"
        );
        assert_eq!(r["action"], "buy");
        // The tokens the curve's virtual reserve chain misses.
        assert_eq!(r["tokenAmount"], json!(144268.54937));
        assert_eq!(r["block"], 472177190);
        assert_eq!(r[REPAIRED_FROM], REPAIRED_CHAIN);
        // Rows of the provider format only: the projection keeps it whole.
        let projected = patch_rows(&rows, 10)?;
        assert_eq!(projected[0]["_archiveLine"], 11);
        // Resumable: the candidate is done, the patch unchanged.
        run(d, &a)?;
        assert_eq!(read_patch(d, "2026-11-21-14")?.unwrap().1, sha);
        Ok(())
    }

    /// A phantom row of a skipped slot whose transaction landed later: the
    /// landed copy is added, in the provider format; the hour is stored, so
    /// its seal is asked again, and that request is answered by the next
    /// archive import of the hour.
    #[test]
    fn a_relanded_transaction_is_added_and_its_hour_sealed_again() -> Result<()> {
        let case = cases()
            .into_iter()
            .find(|c| c["case"] == "real pump-sol buy")
            .unwrap();
        let p = case["provider"].clone();
        let slot = case["placed"]["slot"].as_u64().unwrap();
        let ts = p["timestamp"].as_i64().unwrap();
        let hour = ts.div_euclid(HOUR_MS);
        let name = hour_name(hour * HOUR_MS);
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        fs::create_dir_all(d.join("live"))?;
        // The hour as stored: the phantom row (3 slots earlier, in a slot
        // the chain skipped) and another row of the landing block.
        let mut phantom = p.clone();
        phantom["block"] = (slot - 3).into();
        phantom.as_object_mut().unwrap().remove("txIndex");
        let mut other = case["template"].clone();
        other["block"] = slot.into();
        other["timestamp"] = (ts + 5).into();
        other["txIndex"] = case["placed"]["txIndex"].clone();
        other["signature"] = bs58::encode([7u8; 64]).into_string().into();
        let archive = d.join("archive.jsonl");
        write_lines(&archive, &[phantom.clone(), other.clone()]);
        let stored: Vec<Value> = [phantom, other]
            .into_iter()
            .enumerate()
            .filter_map(|(i, r)| project_archive(i as u64 + 1, r).unwrap())
            .collect();
        {
            let (db, dict, mut persisted) = open_rw(d)?;
            let opts = Opts {
                block_rows: 4,
                max_block_rows: MAX_BLOCK_ROWS,
                level: 1,
                sig_bytes: SIG,
                workers: 1,
                hours: usize::MAX,
            };
            let r = seal_hour(
                d,
                &name,
                "archive".into(),
                None,
                &opts,
                &dict,
                &mut |emit| {
                    for row in &stored {
                        emit(row.clone())?;
                    }
                    Ok(())
                },
            )?;
            append_hour(d, &db, &dict, &mut persisted, &r)?;
        }
        let cands = d.join("candidates.jsonl");
        write_lines(
            &cands,
            &[json!({"kind": "relanded", "hour": name, "skippedSlot": slot - 3})],
        );
        let files = format!("{name}={}", archive.display());
        let fixtures = fixture("rpc.jsonl.zst");
        let base = [
            "chain-backfill",
            d.to_str().unwrap(),
            "--candidates",
            cands.to_str().unwrap(),
            "--offline",
            "--fixtures",
            fixtures.to_str().unwrap(),
            "--archive-files",
            &files,
        ];
        // A dry run writes nothing.
        let mut dry = base.to_vec();
        dry.push("--dry-run");
        run(d, &args(&dry))?;
        assert!(read_patch(d, &name)?.is_none());
        run(d, &args(&base))?;
        let (rows, sha) = read_patch(d, &name)?.expect("patch");
        assert_eq!(rows.len(), 1);
        let built = &rows[0];
        assert_eq!(built["block"], slot);
        // Timestamp: the nearest row of the landing block.
        assert_eq!(built["timestamp"], ts + 5);
        let mut want = p.clone();
        want["timestamp"] = (ts + 5).into();
        let diff = differences(&want, built);
        assert!(diff.iter().all(|k| LOOSE.contains(&k.as_str())), "{diff:?}");
        // Asked again with its patch's tag, once.
        let req = fs::read_to_string(d.join("live/repair_requests"))?;
        assert_eq!(req, format!("{hour} {REQUEST_TAG}{}\n", &sha[..8]));
        let db = token_history::index_file::open_write(d)?;
        record_archive_coverage(d, &db, hour, Some(&sha))?;
        let done = repair_keys(&fs::read_to_string(d.join("live/repaired"))?);
        assert_eq!(done, repair_keys(&req));
        // A later patch of the same hour is a new request.
        assert!(!done.contains(&(hour, format!("{REQUEST_TAG}00000000"))));
        Ok(())
    }

    /// The import of an hour with a patch: archive rows, then the patch
    /// rows numbered after the archive's last line, the marker kept in the
    /// stored rows.
    #[test]
    fn the_import_stores_patch_rows_after_the_archive_lines() -> Result<()> {
        let case = &cases()[0];
        let mut patch_row = case["provider"].clone();
        patch_row[REPAIRED_FROM] = REPAIRED_CHAIN.into();
        let hour = patch_row["timestamp"].as_i64().unwrap().div_euclid(HOUR_MS);
        let name = hour_name(hour * HOUR_MS);
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (added, _) = merge_patch(d, &name, std::slice::from_ref(&patch_row))?;
        assert_eq!(added, 1);
        // Merged by (signature, poolId): nothing twice.
        assert_eq!(merge_patch(d, &name, &[patch_row.clone()])?.0, 0);
        let (rows, _) = read_patch(d, &name)?.unwrap();
        let archive = project_archive(1, case["template"].clone())?.unwrap();
        let mut all = vec![archive];
        all.extend(patch_rows(&rows, 3)?);
        let (db, dict, mut persisted) = open_rw(d)?;
        let opts = Opts {
            block_rows: 4,
            max_block_rows: MAX_BLOCK_ROWS,
            level: 1,
            sig_bytes: SIG,
            workers: 1,
            hours: usize::MAX,
        };
        let r = seal_hour(
            d,
            &name,
            "archive".into(),
            None,
            &opts,
            &dict,
            &mut |emit| {
                for row in &all {
                    emit(row.clone())?;
                }
                Ok(())
            },
        )?;
        append_hour(d, &db, &dict, &mut persisted, &r)?;
        let mut s = Store::open(d)?;
        let n: u32 =
            s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
                r.get(0)
            })?;
        let mut stored = Vec::new();
        for b in 0..n {
            stored.extend(s.block(hour, b)?.1.iter().cloned());
        }
        let repaired: Vec<&Value> = stored
            .iter()
            .filter(|r| r[REPAIRED_FROM] == REPAIRED_CHAIN)
            .collect();
        assert_eq!(repaired.len(), 1);
        assert_eq!(repaired[0]["_archiveLine"], 4);
        // A patch row must be a chain row.
        let mut bad = case["provider"].clone();
        bad.as_object_mut().unwrap().remove(REPAIRED_FROM);
        fs::write(patch_path(d, &name), format!("{bad}\n"))?;
        assert!(read_patch(d, &name).is_err());
        Ok(())
    }

    #[test]
    fn repair_requests_of_both_kinds_parse() {
        let k = repair_keys("12\n12 chain:abcd1234\n  13 \nbad\n12\n");
        assert_eq!(
            k,
            [
                (12, String::new()),
                (12, "chain:abcd1234".into()),
                (13, String::new())
            ]
            .into()
        );
    }

    #[test]
    fn candidates_parse_and_refuse_bad_lines() {
        let c = parse_candidate(&json!({"kind": "relanded", "hour": "2026-11-27-10",
            "skippedSlot": 5, "signatures": ["a"]}))
        .unwrap();
        assert_eq!(c.hour(), hour_id("2026-11-27-10").unwrap());
        assert!(
            parse_candidate(
                &json!({"kind": "break", "hour": 1, "mint": "m", "pool": "p",
            "prevSlot": 9, "nextSlot": 3})
            )
            .is_err()
        );
        assert!(parse_candidate(&json!({"kind": "other"})).is_err());
        assert!(parse_candidate(&json!({"kind": "relanded", "skippedSlot": 5})).is_err());
    }
}
