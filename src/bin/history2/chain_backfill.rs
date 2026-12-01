//! `history2 chain-backfill`: trades PumpAPI never sent, recovered from the
//! chain and added to their hour as a patch of the provider archive.
//!
//! Two known losses (research of 2026-11-28):
//! * **relanded**: after a skipped slot `S`, PumpAPI published the rows of
//!   the skipped fork (they stay, flagged `NOT_FINALIZED` in `order.t2`),
//!   then never sent their transactions when they landed again in a later
//!   real slot (`S+1 ..` about `S+300`; on a fork whose abandoned block was
//!   built on an earlier parent, an earlier slot). `getTransaction` of a phantom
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
//! derived files and sidecars. A provider row of a transaction the patch
//! has at another block (the phantom of a skipped slot) is left out by that
//! import, independently of `order.t2`.
//!
//! A third kind, **missedBlock**: a whole block the provider never sent
//! (`getBlock`, every Pump trade of it).
//!
//! Two phases ([`run`]). 1, per candidate: the transactions are found
//! (breaks between the two rows' signatures, `transactionIndex` from the
//! signature list) and journaled in `WORK/found.jsonl` with a template row
//! from the store; a candidate that fails or whose search does not finish
//! is noted and tried again by the next run. 2: the transactions are built
//! over the archive hour of their block (read once, also used to drop rows
//! the provider sent after all, and to refresh pool settings, quote prices
//! and SOL/USD at the trade's time), merged into the patches under a lock,
//! and each patched hour is asked to be sealed again once, at the end. The
//! archives read are kept in `live/archive-cache` (up to `--archive-cache-gb`)
//! for those seals. `history2 chain-candidates` turns the census into
//! candidates.
//!
//! Resumable: transactions and block signature lists are kept under `WORK`,
//! small RPC answers in `WORK/rpc.jsonl`, the journal says what is done; the
//! patch is merged by (signature, poolId) across all hours, so a rerun adds
//! nothing twice.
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
/// Most slots a transaction may land from the skipped slot it was first
/// seen in (after it, or before it on a fork) (a blockhash lives 150 blocks, ~300 slots with skips): a later
/// one is another transaction's story and is reported, not added.
const MAX_RELAND_SLOTS: u64 = 1_000;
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
#[cfg(test)]
pub(super) fn patch_rows(patch: &[Value], lines: u64) -> Result<Vec<Value>> {
    Ok(patch_rows_hops(patch, lines)?
        .into_iter()
        .map(|(r, _)| r)
        .collect())
}

/// [`patch_rows`] with each row's router hops (from the balances
/// [`rows_from_tx`] takes from `getTransaction`).
pub(super) fn patch_rows_hops(
    patch: &[Value],
    lines: u64,
) -> Result<Vec<(Value, Vec<token_history::transfers::TransferRow>)>> {
    let mut out = Vec::with_capacity(patch.len());
    for (k, row) in patch.iter().enumerate() {
        if let Some(r) = project_archive_hops(lines + 1 + k as u64, row.clone())? {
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
        let bad = |why: String| InvalidPatch(format!("{} line {}: {why}", p.display(), i + 1));
        let v: Value = serde_json::from_slice(l).map_err(|e| bad(e.to_string()))?;
        if v[REPAIRED_FROM] != REPAIRED_CHAIN || !token_history::pumpapi::accept_row(&v) {
            return Err(bad("not a chain row of a supported pool".into()).into());
        }
        rows.push(v);
    }
    Ok(Some((rows, sha)))
}

/// A patch whose content no import can take (as opposed to one that
/// cannot be read now).
#[derive(Debug)]
pub(super) struct InvalidPatch(String);
impl std::fmt::Display for InvalidPatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidPatch {}

pub(super) fn is_invalid(e: &anyhow::Error) -> bool {
    e.downcast_ref::<InvalidPatch>().is_some()
}

/// Adds `new` rows to the patch of hour `name` (those whose (signature,
/// poolId) it lacks), atomically. Returns the rows added and the new SHA.
fn merge_patch(dir: &Path, name: &str, new: &[Value]) -> Result<(usize, Vec<Value>, String)> {
    let old = read_patch(dir, name)?.map(|p| p.0).unwrap_or_default();
    let mut seen: HashSet<(String, String)> = old.iter().map(row_key).collect();
    let mut out = Vec::new();
    for r in &old {
        serde_json::to_writer(&mut out, r)?;
        out.push(b'\n');
    }
    let (mut added, mut refused) = (0, Vec::new());
    for r in new {
        // Only rows every import accepts: a chain row of a supported pool
        // that the projection takes.
        let ok = r[REPAIRED_FROM] == REPAIRED_CHAIN
            && token_history::pumpapi::accept_row(r)
            && matches!(project_archive(1, r.clone()), Ok(Some(p))
                if token_history::history::as_stored(&p, SIG).is_ok());
        if !ok {
            refused.push(r.clone());
            continue;
        }
        if seen.insert(row_key(r)) {
            serde_json::to_writer(&mut out, r)?;
            out.push(b'\n');
            added += 1;
        }
    }
    let p = patch_path(dir, name);
    fs::create_dir_all(p.parent().unwrap())?;
    if added > 0 {
        let tmp = p.with_extension(format!("jsonl.tmp{}", std::process::id()));
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .with_context(|| format!("create {}", tmp.display()))?;
        f.write_all(&out)?;
        f.sync_all()?;
        token_history::thp2::rename_durable(&tmp, &p)?;
    }
    Ok((added, refused, format!("{:x}", Sha256::digest(&out))))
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
    if requested(dir, h, sha) {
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

/// A request tag the writer acts on: none (a gap), `chain:` and 8 hex
/// digits, or a rebuild (`rebuild:<id>`, [`super::rebuild`]). Anything else
/// (a line cut by a crash) is ignored, never re-imported forever.
pub(super) fn valid_tag(tag: &str) -> bool {
    tag.is_empty()
        || super::rebuild::is_rebuild(tag)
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

/// Whether the writer imports hour `h` again for chain request `tag` now:
/// not for an hour not stored, whose request is answered when it is past
/// the retention (never an old hour brought back) and waits otherwise (the
/// seal of the hour, live or archive, comes first; the request is then
/// answered by the archive import that follows).
pub(super) fn chain_gate(dir: &Path, db: &Connection, h: i64, tag: &str) -> Result<bool> {
    if tag.is_empty() || hour_present(db, h)? {
        return Ok(true);
    }
    if h * HOUR_MS < token_history::ingestion::retention_start(dir, now_ms()) {
        append_lines(&dir.join("live/repaired"), &[format!("{h} {tag}")])?;
    }
    Ok(false)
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

/// How long a cached archive copy waits for its seal before it is removed
/// (a seal never asked, a run cut before tidying): three days.
pub(super) const ARCHIVE_CACHE_KEEP_MS: i64 = 72 * HOUR_MS;

/// Removes cached archive copies older than `keep_ms` or whose hour is past
/// the retention, and downloads cut in the middle (`.part*`) older than an
/// hour; returns the bytes freed. Run by `chain-backfill` and the writer.
pub(super) fn sweep_archive_cache(dir: &Path, keep_ms: i64) -> u64 {
    let Ok(rd) = fs::read_dir(dir.join(ARCHIVE_CACHE)) else {
        return 0;
    };
    let first = token_history::ingestion::retention_start(dir, now_ms());
    let mut freed = 0;
    for e in rd.flatten() {
        let n = e.file_name().to_string_lossy().into_owned();
        let Ok(m) = e.metadata() else { continue };
        let age = m
            .modified()
            .ok()
            .and_then(|t| t.elapsed().ok())
            .map_or(i64::MAX, |d| d.as_millis() as i64);
        let hour = n.split('.').next().and_then(|h| hour_id(h).ok());
        let stale = if n.contains(".part") {
            age > HOUR_MS
        } else {
            age > keep_ms || hour.is_some_and(|h| h * HOUR_MS < first)
        };
        if stale && fs::remove_file(e.path()).is_ok() {
            freed += m.len();
        }
    }
    freed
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
        // Overload and server errors pass; any other refusal (a bad key,
        // a forbidden or malformed request) is not retried.
        if code != 200 {
            if code == 429 || code >= 500 {
                return Err(RpcDown(format!("HTTP {code}")).into());
            }
            let m = format!(
                "HTTP {code} from {}",
                token_history::order::finality::host_of(url)
            );
            if code == 401 || code == 403 {
                return Err(Denied(m).into());
            }
            return Err(BadRequest(m).into());
        }
        let v: Value = r
            .body_mut()
            .with_config()
            .limit(64 << 20)
            .read_json()
            .context("invalid or oversized answer")?;
        if let Some(e) = v.get("error") {
            let c = e["code"].as_i64().unwrap_or(0);
            // Slot skipped: like a null answer, asked of every URL before it
            // is believed. Missing from the node's long-term storage: not a
            // skip (the history is not there), asked elsewhere.
            if c == -32007 {
                return Ok(Value::Null);
            }
            if c == -32009 {
                return Err(Unavailable(format!("RPC error {e}")).into());
            }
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
            let (mut nulls, mut unavailable) = (0, 0);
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
                    Err(e)
                        if e.downcast_ref::<BadRequest>().is_some()
                            || e.downcast_ref::<Denied>().is_some() =>
                    {
                        return Err(e);
                    }
                    Err(e) if e.downcast_ref::<Unavailable>().is_some() => unavailable += 1,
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
            // No node has it, some say their history lacks it: the
            // candidate fails (noted, tried again), never taken as skipped.
            if nulls + unavailable == self.urls.len() {
                bail!("{method}: missing in the long-term storage of every RPC");
            }
            if started.elapsed() >= self.max_wait {
                return Err(
                    RpcDown(format!("no RPC answered {method} for {:?}", self.max_wait)).into(),
                );
            }
            std::thread::sleep(pause);
            pause = (pause * 2).min(Duration::from_secs(60));
        }
    }
}

#[derive(Debug)]
struct Unavailable(String);
impl std::fmt::Display for Unavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Unavailable {}

#[derive(Debug)]
struct BadRequest(String);
impl std::fmt::Display for BadRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for BadRequest {}

/// The RPC refuses this client (HTTP 401 or 403: a bad or missing key).
#[derive(Debug)]
pub(super) struct Denied(pub String);
impl std::fmt::Display for Denied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Denied {}

/// The RPC overloaded or down: no node answered, or an overload or server
/// error (HTTP 429, 5xx).
#[derive(Debug)]
pub(super) struct RpcDown(pub String);
impl std::fmt::Display for RpcDown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for RpcDown {}

/// RPC answers kept by request (`method params`): small ones loaded from
/// cache or fixture files (JSON lines `{"k": key, "r": result}`), the
/// missing ones asked live (when there is a live RPC) and appended to the
/// log. Transactions and block signature lists are kept one per file under
/// `disk` (zstd), read on demand. Only finalized, immutable answers are kept.
pub(super) struct Calls {
    live: Option<Rpc>,
    memo: HashMap<String, Value>,
    log: Option<File>,
    disk: Option<std::path::PathBuf>,
    /// Signatures of the last blocks read (`tx_index`).
    blocks: Vec<(u64, Vec<String>)>,
    pub hits: u64,
    /// Whether the signature lists' `transactionIndex` matched the block's
    /// own order (checked on the first one of a run).
    pub index_trusted: Option<bool>,
}

impl Calls {
    pub(super) fn open(
        files: &[&Path],
        log: Option<&Path>,
        disk: Option<&Path>,
        live: Option<Rpc>,
    ) -> Result<Calls> {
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
            disk: disk.map(Path::to_path_buf),
            blocks: Vec::new(),
            hits: 0,
            index_trusted: None,
        })
    }

    fn remember(&mut self, k: String, v: &Value) -> Result<()> {
        if let Some(f) = &mut self.log {
            let mut line = serde_json::to_vec(&json!({"k": k, "r": v}))?;
            line.push(b'\n');
            f.write_all(&line)?;
        }
        self.memo.insert(k, v.clone());
        Ok(())
    }

    fn live(&mut self, k: &str) -> Result<&mut Rpc> {
        self.live
            .as_mut()
            .with_context(|| format!("no recorded answer for {k}"))
    }

    fn get(&mut self, method: &str, params: Value, null_ok: bool, keep: bool) -> Result<Value> {
        let k = format!("{method} {params}");
        if let Some(v) = self.memo.get(&k) {
            self.hits += 1;
            return Ok(v.clone());
        }
        let v = self.live(&k)?.call(method, &params, null_ok)?;
        if keep && !v.is_null() {
            self.remember(k, &v)?;
        }
        Ok(v)
    }

    /// A file of the disk cache: `kind/<2 first chars>/<name>.zst`.
    fn disk_path(&self, kind: &str, name: &str) -> Option<std::path::PathBuf> {
        let d = self.disk.as_ref()?;
        Some(
            d.join(kind)
                .join(name.get(..2).unwrap_or("00"))
                .join(format!("{name}.zst")),
        )
    }

    fn disk_read(&self, kind: &str, name: &str) -> Option<Vec<u8>> {
        let raw = fs::read(self.disk_path(kind, name)?).ok()?;
        zstd::stream::decode_all(&raw[..]).ok()
    }

    fn disk_write(&self, kind: &str, name: &str, data: &[u8]) -> Result<()> {
        let Some(p) = self.disk_path(kind, name) else {
            return Ok(());
        };
        fs::create_dir_all(p.parent().unwrap())?;
        let tmp = p.with_extension(format!("tmp{}", std::process::id()));
        fs::write(&tmp, zstd::stream::encode_all(data, 3)?)?;
        fs::rename(tmp, p)?;
        Ok(())
    }

    /// The finalized transaction (`json` encoding), `None` when it never
    /// landed (or no node has it).
    pub(super) fn transaction(&mut self, sig: &str) -> Result<Option<Value>> {
        let params = json!([sig, {"encoding": "json", "maxSupportedTransactionVersion": 1,
            "commitment": "finalized"}]);
        let k = format!("getTransaction {params}");
        if let Some(v) = self.memo.get(&k) {
            self.hits += 1;
            return Ok((!v.is_null()).then(|| v.clone()));
        }
        if let Some(raw) = self.disk_read("tx", sig) {
            self.hits += 1;
            return Ok(Some(serde_json::from_slice(&raw)?));
        }
        let v = self.live(&k)?.call("getTransaction", &params, true)?;
        if v.is_null() {
            return Ok(None);
        }
        self.disk_write("tx", sig, &serde_json::to_vec(&v)?)?;
        Ok(Some(v))
    }

    /// Signatures of block `slot` in order (votes counted, as `getBlock`
    /// lists them); `None` for a slot without block.
    fn block_signatures(&mut self, slot: u64) -> Result<Option<&[String]>> {
        if let Some(i) = self.blocks.iter().position(|b| b.0 == slot) {
            return Ok(Some(&self.blocks[i].1));
        }
        let sigs: Vec<String> = match self.disk_read("blocks", &slot.to_string()) {
            Some(raw) => String::from_utf8(raw)?.lines().map(str::to_owned).collect(),
            None => {
                let k = format!("getBlock {slot} signatures");
                let v = self.live(&k)?.call(
                    "getBlock",
                    &json!([slot, {"encoding": "json", "transactionDetails": "signatures",
                        "rewards": false, "maxSupportedTransactionVersion": 1,
                        "commitment": "finalized"}]),
                    true,
                )?;
                if v.is_null() {
                    return Ok(None);
                }
                let sigs = v["signatures"]
                    .as_array()
                    .context("block signatures")?
                    .iter()
                    .map(|s| s.as_str().map(str::to_owned).context("signature"))
                    .collect::<Result<Vec<_>>>()?;
                self.disk_write("blocks", &slot.to_string(), sigs.join("\n").as_bytes())?;
                sigs
            }
        };
        if self.blocks.len() >= 16 {
            self.blocks.remove(0);
        }
        self.blocks.push((slot, sigs));
        Ok(Some(&self.blocks.last().unwrap().1))
    }

    /// Index of transaction `sig` in block `slot`.
    pub(super) fn tx_index(&mut self, slot: u64, sig: &str) -> Result<Option<u32>> {
        let k = format!("txIndex {slot} {sig}");
        if let Some(v) = self.memo.get(&k) {
            self.hits += 1;
            return Ok(v.as_u64().map(|i| i as u32));
        }
        let i = self
            .block_signatures(slot)?
            .and_then(|s| s.iter().position(|s| s == sig));
        if let Some(i) = i {
            self.remember(k, &i.into())?;
        }
        Ok(i.map(|i| i as u32))
    }

    /// A whole block with its transactions (`json`), not kept; `None` for a
    /// slot without block.
    pub(super) fn block_full(&mut self, slot: u64) -> Result<Option<Value>> {
        let params = json!([slot, {"encoding": "json", "transactionDetails": "full",
            "rewards": false, "maxSupportedTransactionVersion": 1, "commitment": "finalized"}]);
        let k = format!("getBlock {params}");
        if let Some(v) = self.memo.get(&k) {
            self.hits += 1;
            return Ok(Some(v.clone()));
        }
        let v = self.live(&k)?.call("getBlock", &params, true)?;
        Ok((!v.is_null()).then_some(v))
    }

    /// Signatures of `addr`, newest first, strictly between `before` and
    /// `until` (finalized), each `{signature, slot, err, transactionIndex, ..}`.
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

    /// Requests sent to the live RPC so far.
    pub(super) fn requests(&self) -> u64 {
        self.live.as_ref().map_or(0, |r| r.requests)
    }

    /// Slots of `from..=to` with a finalized block (`getBlocks`).
    pub(super) fn finalized_blocks(&mut self, from: u64, to: u64) -> Result<Vec<u64>> {
        let v = self.get(
            "getBlocks",
            json!([from, to, {"commitment": "finalized"}]),
            false,
            true,
        )?;
        v.as_array()
            .context("block list")?
            .iter()
            .map(|s| s.as_u64().context("slot"))
            .collect()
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
    template: &mut dyn FnMut(&str, &str) -> Option<Value>,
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
        let i = &evs[0].trade.instrument;
        let amm = evs[0].event.name != "TradeEvent";
        let inverted = amm && i.mint == WSOL && i.quote != WSOL;
        let (mint, quote, td, qd) = if inverted {
            (&i.quote, &i.mint, i.quote_decimals, i.base_decimals)
        } else {
            (&i.mint, &i.quote, i.base_decimals, i.quote_decimals)
        };
        // A trade row of the same pool and token (a `create` row, say, has
        // other fields).
        let Some(mut row) = template(&pool, mint).filter(|t| {
            t["mint"].as_str() == Some(mint.as_str())
                && t["poolId"].as_str() == Some(pool.as_str())
                && matches!(t["action"].as_str(), Some("buy" | "sell"))
        }) else {
            skipped.push(pool);
            continue;
        };
        let o = row.as_object_mut().context("template row")?;
        for k in NOT_REBUILT {
            o.remove(*k);
        }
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
        // Token balances of the row's mint by owner, in the provider's
        // shape: the import derives the router hops from them
        // (`token_history::router_hops`); its projection drops them.
        let traders: Vec<&str> = ops.iter().map(|op| op.trader.as_str()).collect();
        let (pre, post) = chain_balances(meta, mint, signer, &traders);
        o.insert("preBalances".into(), pre);
        o.insert("postBalances".into(), post);
        o.insert(REPAIRED_FROM.into(), REPAIRED_CHAIN.into());
        rows.push(row);
    }
    Ok((rows, skipped))
}

/// `preBalances` / `postBalances` of a chain row: `{owner: {mint: amount}}`
/// from `pre/postTokenBalances` (exact decimal text), plus the signer and
/// the traders on both sides (an owner without a token account of `mint`
/// in the transaction kept its balance: listed empty).
fn chain_balances(meta: &Value, mint: &str, signer: &str, traders: &[&str]) -> (Value, Value) {
    let side = |k: &str| {
        let mut m = serde_json::Map::new();
        for w in std::iter::once(signer).chain(traders.iter().copied()) {
            m.entry(w).or_insert_with(|| json!({}));
        }
        for b in meta[k].as_array().into_iter().flatten() {
            let (Some(owner), Some(amount)) = (
                b["owner"].as_str(),
                b["uiTokenAmount"]["uiAmountString"].as_str(),
            ) else {
                continue;
            };
            if b["mint"].as_str() != Some(mint) {
                continue;
            }
            let e = m.entry(owner).or_insert_with(|| json!({}));
            // Two accounts of one owner: their total.
            let prev = e[mint]
                .as_str()
                .and_then(|s| token_history::history::dec(&Value::String(s.into())));
            let add = token_history::history::dec(&Value::String(amount.into()));
            let total = match (prev, add) {
                (Some((a, sa)), Some((b, sb))) => {
                    let s = sa.max(sb);
                    let up = |n: i128, f: u32| n * 10i128.pow(s - f);
                    token_history::history::dec_text(up(a, sa) + up(b, sb), s)
                }
                _ => amount.to_owned(),
            };
            e[mint] = total.into();
        }
        Value::Object(m)
    };
    (side("preTokenBalances"), side("postTokenBalances"))
}

// ---- archive hours ---------------------------------------------------------------

/// A block of an archive hour and its earliest row time.
type SlotTime = (u64, i64);
/// The (pool, token mint) pairs of a decoded transaction.
type Pools = Vec<(String, String)>;
/// Patch rows by hour, and the transactions turned into rows.
type Built = (BTreeMap<i64, Vec<Value>>, BTreeSet<String>);

fn pair_hash(sig: &str, pool: &str, slot: u64) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    (sig, pool, slot).hash(&mut h);
    h.finish()
}

/// Fields of a pool's row that change over its life (supply after burns,
/// fee settings, migration flags): taken from the provider row of the pool
/// nearest in time when the archive has one.
const POOL_FIELDS: &[&str] = &[
    "supply",
    "poolFeeRate",
    "solRouteFeeRate",
    "holderRewardsRate",
    "cashbackEnabled",
    "creatorFeeAddress",
    "burnedLiquidity",
    "poolCreatedBy",
    "mintAuthority",
    "freezeAuthority",
];
/// Market fields of a non-SOL quote token: from the nearest row with the
/// same `quoteMint`.
const QUOTE_FIELDS: &[&str] = &[
    "quotePriceSol",
    "quotePriceUsd",
    "quoteMarketCapSol",
    "quoteMarketCapUsd",
    "quoteSupply",
];

/// What to keep of an archive hour.
#[derive(Default, Clone)]
pub(super) struct Want {
    pub slots: HashSet<u64>,
    pub pools: HashSet<String>,
    pub quotes: HashSet<String>,
    pub sample_every: u64,
    pub sample_max: usize,
}

/// What one provider archive hour tells the backfill.
#[derive(Default)]
pub(super) struct ArchiveHour {
    pub lines: u64,
    /// (signature, poolId, block) of every accepted row.
    pairs: HashSet<u64>,
    /// Per block, `(txIndex, timestamp)` of its accepted rows.
    slots: BTreeMap<u64, Vec<(Option<u64>, i64)>>,
    /// Accepted rows at the wanted blocks (phantoms), raw.
    pub at_slots: HashMap<u64, Vec<Value>>,
    /// Buy/sell rows of the wanted pools, slim, in line order.
    pub of_pools: HashMap<String, Vec<Value>>,
    /// Quote market fields of the wanted quote mints, by time.
    quotes: HashMap<String, Vec<(i64, Value)>>,
    /// SOL/USD (`priceUsd / priceSol` of SOL-quoted rows), one per second.
    sol_usd: Vec<(i64, f64)>,
    /// Every `sample_every`-th buy/sell Pump row with the previous row of
    /// its pool (validation).
    pub samples: Vec<(Value, Option<Value>)>,
}

fn nearest<T>(v: &[(i64, T)], ts: i64) -> Option<&(i64, T)> {
    let i = v.partition_point(|e| e.0 < ts);
    [i.checked_sub(1), Some(i)]
        .into_iter()
        .flatten()
        .filter_map(|i| v.get(i))
        .min_by_key(|e| (e.0 - ts).abs())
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
    /// The nearest blocks of the hour below and above `slot` with their
    /// earliest row time (a block the provider never sent is timed between).
    fn around(&self, slot: u64) -> (Option<SlotTime>, Option<SlotTime>) {
        let t = |(s, v): (&u64, &Vec<(Option<u64>, i64)>)| {
            (*s, v.iter().map(|e| e.1).min().unwrap_or(0))
        };
        (
            self.slots.range(..slot).next_back().map(t),
            self.slots.range(slot + 1..).next().map(t),
        )
    }
    fn pool_row(&self, pool: &str, ts: i64, exclude_sig: Option<&str>) -> Option<&Value> {
        self.of_pools
            .get(pool)?
            .iter()
            .filter(|r| exclude_sig.is_none_or(|s| r["signature"].as_str() != Some(s)))
            .min_by_key(|r| (r["timestamp"].as_i64().unwrap_or(0) - ts).abs())
    }
    fn quote_fields(&self, quote: &str, ts: i64) -> Option<&(i64, Value)> {
        nearest(self.quotes.get(quote)?, ts)
    }
    fn sol_usd_at(&self, ts: i64) -> Option<&(i64, f64)> {
        nearest(&self.sol_usd, ts)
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
    let mut h = ArchiveHour::default();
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
        let ts = v["timestamp"].as_i64();
        h.pairs.insert(pair_hash(s("signature"), s("poolId"), slot));
        if let Some(ts) = ts {
            h.slots
                .entry(slot)
                .or_default()
                .push((v["txIndex"].as_u64(), ts));
        }
        let trade = matches!(s("action"), "buy" | "sell");
        if let Some(ts) = ts
            && trade
            && s("quoteMint") == WSOL
            && h.sol_usd.last().is_none_or(|l| l.0 / 1000 != ts / 1000)
            && let (Some(ps), Some(pu)) = (v["priceSol"].as_f64(), v["priceUsd"].as_f64())
            && ps > 0.0
            && pu > 0.0
        {
            h.sol_usd.push((ts, pu / ps));
        }
        if let Some(ts) = ts
            && want.quotes.contains(s("quoteMint"))
            && v.get("quotePriceSol").is_some()
        {
            let q: serde_json::Map<String, Value> = QUOTE_FIELDS
                .iter()
                .filter_map(|k| v.get(*k).map(|x| (k.to_string(), x.clone())))
                .collect();
            h.quotes
                .entry(s("quoteMint").to_owned())
                .or_default()
                .push((ts, q.into()));
        }
        if want.slots.contains(&slot) {
            h.at_slots.entry(slot).or_default().push(v.clone());
        }
        let slim = |mut v: Value| {
            if let Some(o) = v.as_object_mut() {
                for k in NOT_REBUILT.iter().filter(|k| **k != "_archiveLine") {
                    o.remove(*k);
                }
            }
            v
        };
        if trade && want.pools.contains(s("poolId")) {
            h.of_pools
                .entry(s("poolId").to_owned())
                .or_default()
                .push(slim(v.clone()));
        }
        if want.sample_every > 0 && matches!(s("pool"), "pump" | "pump-amm") && trade {
            let pool = s("poolId").to_owned();
            trades += 1;
            if trades.is_multiple_of(want.sample_every) && h.samples.len() < want.sample_max {
                h.samples
                    .push((v.clone(), last_of_pool.get(&pool).cloned()));
            }
            last_of_pool.insert(pool, slim(v));
        }
    }
    for q in h.quotes.values_mut() {
        q.sort_by_key(|e| e.0);
    }
    h.sol_usd.sort_by_key(|e| e.0);
    eprintln!(
        "{}",
        json!({"chain_backfill_archive": name, "lines": h.lines,
            "seconds": t0.elapsed().as_secs_f64()})
    );
    Ok(h)
}

/// Archive files of a run: local copies, the store's archive cache
/// ([`ARCHIVE_CACHE`], kept for the seals the run asks for, up to `cap`
/// bytes), or downloads to `work` deleted after use.
pub(super) struct Archives<'a> {
    store: &'a Path,
    work: &'a Path,
    local: HashMap<String, std::path::PathBuf>,
    cap: u64,
    /// No downloads (tests, `--offline`): only local copies and the cache.
    offline: bool,
    /// Hours read by this run whose cached copy no seal will use.
    unused: BTreeSet<i64>,
}

impl Archives<'_> {
    pub(super) fn new<'a>(
        store: &'a Path,
        work: &'a Path,
        local: HashMap<String, std::path::PathBuf>,
        cap: u64,
        offline: bool,
    ) -> Archives<'a> {
        Archives {
            store,
            work,
            local,
            cap,
            offline,
            unused: BTreeSet::new(),
        }
    }

    fn cache_bytes(&self) -> u64 {
        fs::read_dir(self.store.join(ARCHIVE_CACHE))
            .map(|rd| {
                rd.flatten()
                    .filter_map(|e| e.metadata().ok())
                    .map(|m| m.len())
                    .sum()
            })
            .unwrap_or(0)
    }

    /// Reads hour `hour` once with `want`; `None` when its archive is not
    /// published.
    fn load(&mut self, hour: i64, want: &Want) -> Result<Option<ArchiveHour>> {
        let name = hour_name(hour * HOUR_MS);
        if let Some(p) = self.local.get(&name) {
            return load_archive(p, hour, want).map(Some);
        }
        if self.offline {
            return Ok(None);
        }
        let Some((key, size)) = archive_entry(hour)? else {
            return Ok(None);
        };
        if let Some((p, _)) = cached_archive(self.store, &name, size) {
            return load_archive(&p, hour, want).map(Some);
        }
        let url = format!("{ARCHIVE_ORIGIN}{key}");
        if self.cache_bytes() + size <= self.cap {
            let (p, s) = cache_paths(self.store, &name);
            fs::create_dir_all(p.parent().unwrap())?;
            let part = p.with_extension(format!("part{}", std::process::id()));
            let sha = download_archive(&part, &url, size)?;
            fs::rename(&part, &p)?;
            fs::write(&s, &sha)?;
            self.unused.insert(hour);
            return load_archive(&p, hour, want).map(Some);
        }
        fs::create_dir_all(self.work)?;
        let part = self.work.join(format!("{name}.archive.zst"));
        download_archive(&part, &url, size)?;
        let h = load_archive(&part, hour, want);
        fs::remove_file(&part).ok();
        h.map(Some)
    }

    /// Copies of hours that got no seal request: deleted.
    pub(super) fn tidy(&mut self, sealed: &BTreeSet<i64>) {
        for h in std::mem::take(&mut self.unused) {
            if !sealed.contains(&h) {
                drop_cached_archive(self.store, &hour_name(h * HOUR_MS));
            }
        }
    }
}

// ---- templates from the store --------------------------------------------------

/// Rows of a pool to copy the fields the chain does not give from: the
/// store's rows of the token (any hour, signatures or not).
struct Templates {
    store: Option<Store>,
    /// Per token id, its (hour, block, start, count) entries, newest first.
    entries: HashMap<u32, Vec<(i64, u32, usize, usize)>>,
}

/// Days of rows looked through for a template.
const TEMPLATE_DAYS: i64 = 8;

impl Templates {
    fn open(dir: &Path) -> Templates {
        Templates {
            store: Store::open(dir).ok(),
            entries: HashMap::new(),
        }
    }

    /// The store's buy/sell row of `pool` (token `mint`) at block `slot` if
    /// given, else the last one at or before `at_ms` (the first after when
    /// none is before), within [`TEMPLATE_DAYS`].
    fn find(
        &mut self,
        mint: &str,
        pool: &str,
        at_ms: i64,
        slot: Option<u64>,
    ) -> Result<Option<Value>> {
        let Some(s) = self.store.as_mut() else {
            return Ok(None);
        };
        let Some(id) = s.id(mint)? else {
            return Ok(None);
        };
        let at_hour = at_ms.div_euclid(HOUR_MS);
        if let std::collections::hash_map::Entry::Vacant(slot) = self.entries.entry(id) {
            let day = at_hour.div_euclid(24);
            let mut es = Vec::new();
            for (d, blob) in s.token_days(id, TokenCol::Blocks, day - TEMPLATE_DAYS, day + 1)? {
                for e in parse_entries(&blob, 4)? {
                    es.push((
                        d * 24 + e[0] as i64,
                        e[1] as u32,
                        e[2] as usize,
                        e[3] as usize,
                    ));
                }
            }
            es.sort_unstable_by(|a, b| b.cmp(a));
            slot.insert(es);
        }
        let mut before: Option<Value> = None;
        let mut after: Option<Value> = None;
        for &(hour, block, start, count) in &self.entries[&id] {
            if hour > at_hour + 1 {
                continue;
            }
            if before.is_some() && hour < at_hour - 1 {
                break;
            }
            let (_, rows) = s.block(hour, block)?;
            for row in rows.iter().skip(start).take(count) {
                if row["poolId"].as_str() != Some(pool)
                    || !matches!(row["action"].as_str(), Some("buy" | "sell"))
                {
                    continue;
                }
                if slot.is_some() && row["block"].as_u64() == slot {
                    return Ok(Some(row.clone()));
                }
                let ts = row["timestamp"].as_i64().unwrap_or(0);
                if ts <= at_ms {
                    if before
                        .as_ref()
                        .is_none_or(|b| b["timestamp"].as_i64().unwrap_or(0) < ts)
                    {
                        before = Some(row.clone());
                    }
                } else if after
                    .as_ref()
                    .is_none_or(|b| b["timestamp"].as_i64().unwrap_or(0) > ts)
                {
                    after = Some(row.clone());
                }
            }
        }
        Ok(before.or(after))
    }
}

// ---- candidates ------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Candidate {
    /// Phantom rows of skipped slot `skipped_slot` (their signatures, or
    /// all the rows of that slot in the hour's archive).
    Relanded {
        hour: i64,
        skipped_slot: u64,
        signatures: Option<Vec<String>>,
    },
    /// A trade missing between two rows of a pool (signatures and slots of
    /// both, `prev_ms` the time of the first).
    Break {
        hour: i64,
        mint: String,
        pool: String,
        prev_slot: u64,
        next_slot: u64,
        prev_sig: String,
        next_sig: String,
        prev_ms: Option<i64>,
        /// The pool's token reserve change the missing trades make (the
        /// census's `reserve_diff`): the search stops once the trades found
        /// add up to it.
        reserve_diff: Option<f64>,
    },
    /// A block the provider never sent: all its Pump trades.
    MissedBlock { hour: Option<i64>, slot: u64 },
}

impl Candidate {
    /// The candidate as [`parse_candidate`] reads it.
    pub(super) fn to_json(&self) -> Value {
        match self {
            Candidate::Relanded {
                hour,
                skipped_slot,
                signatures,
            } => {
                let mut v = json!({"kind": "relanded", "hour": hour, "skippedSlot": skipped_slot});
                if let Some(s) = signatures {
                    v["signatures"] = json!(s);
                }
                v
            }
            Candidate::Break {
                hour,
                mint,
                pool,
                prev_slot,
                next_slot,
                prev_sig,
                next_sig,
                prev_ms,
                reserve_diff,
            } => json!({"kind": "break", "hour": hour, "mint": mint, "pool": pool,
                "prevSlot": prev_slot, "nextSlot": next_slot, "prevSig": prev_sig,
                "nextSig": next_sig, "prevMs": prev_ms, "reserveDiff": reserve_diff}),
            Candidate::MissedBlock { hour, slot } => {
                json!({"kind": "missedBlock", "hour": hour, "slot": slot})
            }
        }
    }

    pub(super) fn key(&self) -> String {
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
                pool,
                prev_sig,
                next_sig,
                ..
            } => format!("break {pool} {prev_sig} {next_sig}"),
            Candidate::MissedBlock { slot, .. } => format!("missedBlock {slot}"),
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
            .filter(|s| !s.is_empty())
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
                "break candidate: prevSlot after nextSlot: {v}"
            );
            let (prev_sig, next_sig) = (s("prevSig")?, s("nextSig")?);
            ensure!(
                prev_sig != next_sig,
                "break candidate: same bounding signature: {v}"
            );
            Candidate::Break {
                hour: hour_of(v)?,
                mint: s("mint")?,
                pool: s("pool")?,
                prev_slot,
                next_slot,
                prev_sig,
                next_sig,
                prev_ms: v["prevMs"].as_i64(),
                reserve_diff: v["reserveDiff"].as_f64(),
            }
        }
        Some("missedBlock") => Candidate::MissedBlock {
            hour: hour_of(v).ok(),
            slot: u("slot")?,
        },
        _ => bail!("candidate kind must be relanded, break or missedBlock: {v}"),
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

// ---- phase 1: transactions found -----------------------------------------------

/// A transaction found on the chain for a candidate: where it landed, the
/// rows to copy fields from, and which of its pools to keep (`pool`; all
/// when `None`). `tx` is kept only when it came with a whole block (others
/// are in the RPC cache).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct Found {
    key: String,
    sig: String,
    slot: u64,
    tx_index: Option<u32>,
    block_time: i64,
    pool: Option<String>,
    templates: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tx: Option<Value>,
}

/// What one candidate gave: transactions found, and whether the search is
/// complete (an incomplete one is not marked done: the next run tries it
/// again).
#[derive(Default)]
struct Outcome {
    found: Vec<Found>,
    notes: Vec<Value>,
    complete: bool,
}

/// (pool, provider token mint) of each trade event of `tx`, in order.
fn trade_pools(tx: &Value, tx_index: u32) -> Result<Vec<(String, String)>> {
    let mut out: Vec<(String, String)> = Vec::new();
    for d in token_history::decode::trade_events(tx, tx_index, &pump_decode::Decoder::new())? {
        let i = &d.trade.instrument;
        let inverted = d.event.name != "TradeEvent" && i.mint == WSOL && i.quote != WSOL;
        let m = if inverted { &i.quote } else { &i.mint };
        if !out.iter().any(|(p, _)| p == &i.pool) {
            out.push((i.pool.clone(), m.clone()));
        }
    }
    Ok(out)
}

fn templates_for(
    t: &mut Templates,
    pools: &[(String, String)],
    at_ms: i64,
    slot: Option<u64>,
) -> Result<BTreeMap<String, Value>> {
    let mut out = BTreeMap::new();
    for (pool, mint) in pools {
        if let Some(r) = t.find(mint, pool, at_ms, slot)? {
            out.insert(pool.clone(), r);
        }
    }
    Ok(out)
}

fn collect_relanded(
    calls: &mut Calls,
    t: &mut Templates,
    key: &str,
    hour: i64,
    skipped_slot: u64,
    sigs: &[String],
    phantoms: &[Value],
) -> Result<Outcome> {
    let mut out = Outcome {
        complete: true,
        ..Default::default()
    };
    if sigs.is_empty() {
        out.notes
            .push(json!({"skippedSlot": skipped_slot, "skipped": "no phantom row"}));
    }
    for sig in sigs {
        let Some(tx) = calls.transaction(sig)? else {
            out.notes
                .push(json!({"signature": sig, "skipped": "never landed (expired)"}));
            continue;
        };
        let slot = tx["slot"].as_u64().context("slot")?;
        // Usually later than the skipped slot; on a fork the abandoned block
        // can be the later one (built on an earlier parent), and the
        // transaction landed below it. Rows the provider sent at the landing
        // block are left out when the rows are built (`Evidence::sent`).
        if slot == skipped_slot || slot.abs_diff(skipped_slot) > MAX_RELAND_SLOTS {
            out.notes.push(json!({"signature": sig, "slot": slot,
                "skipped": "landed outside the re-landing window"}));
            continue;
        }
        if !tx["meta"]["err"].is_null() {
            out.notes
                .push(json!({"signature": sig, "slot": slot, "skipped": "failed on chain"}));
            continue;
        }
        // One transaction the decoder refuses (truncated logs) must not
        // cost the other transactions of the slot.
        let pools = match trade_pools(&tx, 0) {
            Ok(p) => p,
            Err(e) => {
                out.notes.push(json!({"signature": sig, "slot": slot,
                    "skipped": format!("not decodable: {e:#}")}));
                continue;
            }
        };
        // The phantom row of the same transaction and pool, else the
        // store's row of the pool at the skipped slot (the phantom too).
        let mut templates = BTreeMap::new();
        for (pool, _) in &pools {
            if let Some(r) = phantoms.iter().find(|r| {
                r["poolId"].as_str() == Some(pool)
                    && r["signature"].as_str() == Some(sig)
                    && matches!(r["action"].as_str(), Some("buy" | "sell"))
            }) {
                templates.insert(pool.clone(), r.clone());
            }
        }
        let missing: Vec<(String, String)> = pools
            .iter()
            .filter(|p| !templates.contains_key(&p.0))
            .cloned()
            .collect();
        templates.extend(templates_for(
            t,
            &missing,
            (hour + 1) * HOUR_MS,
            Some(skipped_slot),
        )?);
        out.found.push(Found {
            key: key.to_owned(),
            sig: sig.clone(),
            slot,
            tx_index: calls.tx_index(slot, sig)?,
            block_time: tx["blockTime"].as_i64().context("block time")?,
            pool: None,
            templates,
            tx: None,
        });
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn collect_break(
    calls: &mut Calls,
    t: &mut Templates,
    key: &str,
    hour: i64,
    mint: &str,
    pool: &str,
    (prev_slot, next_slot): (u64, u64),
    (prev_sig, next_sig): (&str, &str),
    (prev_ms, reserve_diff): (Option<i64>, Option<f64>),
    max_pages: usize,
) -> Result<Outcome> {
    let mut out = Outcome::default();
    // Strictly between the two rows (`until` and `before` exclude them).
    let mut found = Vec::new();
    let mut cursor = next_sig.to_owned();
    let mut pages = 0;
    loop {
        if pages == max_pages {
            out.notes.push(json!({"pool": pool, "skipped": format!(
                "more than {} signatures between the rows: search not finished", max_pages * 1000)}));
            return Ok(out);
        }
        pages += 1;
        let page = calls.signatures_for_address(pool, Some(&cursor), Some(prev_sig))?;
        for s in &page {
            let sg = s["signature"].as_str().unwrap_or("");
            let slot = s["slot"].as_u64().unwrap_or(0);
            if s["err"].is_null()
                && sg != prev_sig
                && sg != next_sig
                && (prev_slot..=next_slot).contains(&slot)
            {
                found.push(s.clone());
            }
        }
        match page.last().and_then(|s| s["signature"].as_str()) {
            Some(last) if page.len() == 1000 => cursor = last.to_owned(),
            _ => break,
        }
    }
    let at = prev_ms.unwrap_or((hour + 1) * HOUR_MS - 1);
    let template = templates_for(
        t,
        &[(pool.to_owned(), mint.to_owned())],
        at,
        Some(prev_slot),
    )?;
    if template.is_empty() {
        out.notes
            .push(json!({"pool": pool, "note": "no row of the pool in the store: template from the archive"}));
    }
    // Oldest first; only transactions with a trade on the pool are kept
    // (bots touch pool accounts without trading on them).
    let mut moved = 0f64;
    for s in found.into_iter().rev() {
        let sig = s["signature"].as_str().unwrap_or("").to_owned();
        let slot = s["slot"].as_u64().context("slot")?;
        let Some(tx) = calls.transaction(&sig)? else {
            out.notes
                .push(json!({"signature": sig, "skipped": "not found"}));
            continue;
        };
        let trades = match pool_token_moves(&tx, pool) {
            Ok(t) => t,
            Err(e) => {
                out.notes
                    .push(json!({"signature": sig, "skipped": format!("{e:#}")}));
                continue;
            }
        };
        if trades.is_empty() {
            continue;
        }
        let tx_index = match s["transactionIndex"].as_u64() {
            // Checked once a run against the block's own list.
            Some(i) if calls.index_trusted != Some(false) => {
                if calls.index_trusted.is_none() {
                    let b = calls.tx_index(slot, &sig)?;
                    calls.index_trusted = Some(b == Some(i as u32));
                    if b != Some(i as u32) {
                        out.notes.push(json!({"signature": sig, "note": format!(
                            "transactionIndex {i} of the signature list is not the block's {b:?}: block lists used")}));
                    }
                    b
                } else {
                    Some(i as u32)
                }
            }
            _ => calls.tx_index(slot, &sig)?,
        };
        let block_time = s["blockTime"]
            .as_i64()
            .or_else(|| tx["blockTime"].as_i64())
            .context("block time")?;
        out.found.push(Found {
            key: key.to_owned(),
            sig,
            slot,
            tx_index,
            block_time,
            pool: Some(pool.to_owned()),
            templates: template.clone(),
            tx: None,
        });
        moved += trades.iter().sum::<f64>();
        if let Some(rd) = reserve_diff
            && (moved.abs() - rd.abs()).abs() <= (rd.abs() * 1e-9).max(1e-6)
        {
            out.notes.push(json!({"pool": pool, "note": "trades found add up to the reserve change: search stopped"}));
            break;
        }
    }
    out.complete = true;
    Ok(out)
}

/// Token amount each trade on `pool` of `tx` moved into the pool (UI units;
/// a buy takes tokens out: negative).
fn pool_token_moves(tx: &Value, pool: &str) -> Result<Vec<f64>> {
    let mut out = Vec::new();
    for d in token_history::decode::trade_events(tx, 0, &pump_decode::Decoder::new())? {
        let i = &d.trade.instrument;
        if i.pool != pool {
            continue;
        }
        let inverted = d.event.name != "TradeEvent" && i.mint == WSOL && i.quote != WSOL;
        let (raw, dec, buy) = if inverted {
            (d.trade.quote_raw, i.quote_decimals, !d.trade.buy)
        } else {
            (d.trade.base_raw, i.base_decimals, d.trade.buy)
        };
        let ui = raw as f64 / 10f64.powi(i32::from(dec));
        out.push(if buy { -ui } else { ui });
    }
    Ok(out)
}

fn collect_missed_block(
    calls: &mut Calls,
    t: &mut Templates,
    key: &str,
    slot: u64,
) -> Result<Outcome> {
    let mut out = Outcome {
        complete: true,
        ..Default::default()
    };
    let Some(mut block) = calls.block_full(slot)? else {
        out.notes
            .push(json!({"slot": slot, "skipped": "no finalized block"}));
        return Ok(out);
    };
    let block_time = block["blockTime"].as_i64().context("block time")?;
    let txs = match block["transactions"].as_array_mut() {
        Some(t) => std::mem::take(t),
        None => bail!("block {slot}: no transactions"),
    };
    for (i, mut tx) in txs.into_iter().enumerate() {
        let pools = match trade_pools(&tx, i as u32) {
            Ok(p) if p.is_empty() => continue,
            Ok(p) => p,
            Err(e) => {
                out.notes
                    .push(json!({"slot": slot, "txIndex": i, "skipped": format!("{e:#}")}));
                continue;
            }
        };
        let Some(sig) = tx["transaction"]["signatures"][0]
            .as_str()
            .map(str::to_owned)
        else {
            continue;
        };
        // Same shape as `getTransaction`.
        tx["slot"] = slot.into();
        tx["blockTime"] = block_time.into();
        out.found.push(Found {
            key: key.to_owned(),
            sig,
            slot,
            tx_index: Some(i as u32),
            block_time,
            pool: None,
            templates: templates_for(t, &pools, block_time * 1000, None)?,
            tx: Some(tx),
        });
    }
    Ok(out)
}

// ---- phase 2: rows, patches, seals --------------------------------------------

/// A found transaction near the end of its block's hour may be filed by
/// the provider in the next hour (its time is the block's plus up to ~1.5 s,
/// never before the block's second): that hour is read for it too.
const HOUR_EDGE_MS: i64 = 5_000;

/// What the archive hours say about one found transaction.
#[derive(Default)]
struct Evidence {
    /// Pools whose row of this transaction (at its landing block) the
    /// provider sent after all.
    sent: BTreeSet<String>,
    exact_ts: Option<i64>,
    below: Option<(u64, i64)>,
    above: Option<(u64, i64)>,
    /// Per pool, the nearest provider row of the pool (by time).
    pool_rows: BTreeMap<String, Value>,
    quote: Option<(i64, Value)>,
    sol_usd: Option<(i64, f64)>,
}

fn hours_of(f: &Found) -> Vec<i64> {
    let ms = f.block_time * 1000;
    let h = ms.div_euclid(HOUR_MS);
    let mut v = vec![h];
    if (h + 1) * HOUR_MS - ms <= HOUR_EDGE_MS {
        v.push(h + 1);
    }
    v
}

fn closer(a: Option<(i64, Value)>, b: Option<(i64, Value)>, ts: i64) -> Option<(i64, Value)> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if (x.0 - ts).abs() <= (y.0 - ts).abs() {
            x
        } else {
            y
        }),
        (x, y) => x.or(y),
    }
}

/// Refreshes the fields a template row carries from another time: pool
/// settings from the provider's nearest row of the pool, quote market fields
/// and SOL/USD from rows near the trade's time.
fn refresh(row: &mut Value, pool_row: Option<&Value>, quote: Option<&Value>, sol_usd: Option<f64>) {
    let Some(o) = row.as_object_mut() else {
        return;
    };
    if let Some(p) = pool_row {
        for k in POOL_FIELDS {
            if let Some(v) = p.get(*k) {
                o.insert(k.to_string(), v.clone());
            }
        }
    }
    let is_sol = o.get("quoteMint").and_then(Value::as_str) == Some(WSOL);
    if !is_sol && let Some(q) = quote.and_then(Value::as_object) {
        for (k, v) in q {
            o.insert(k.clone(), v.clone());
        }
    }
    let num = |x: f64| serde_json::Number::from_f64(x).map(Value::Number);
    let price = o.get("price").and_then(Value::as_f64);
    let psol = if is_sol {
        price
    } else {
        price
            .zip(o.get("quotePriceSol").and_then(Value::as_f64))
            .map(|(p, q)| p * q)
    };
    if let Some(ps) = psol.filter(|p| p.is_finite())
        && let Some(v) = num(ps)
    {
        o.insert("priceSol".into(), v);
        if let Some(u) = sol_usd
            && let Some(v) = num(ps * u)
        {
            o.insert("priceUsd".into(), v);
        }
    }
}

/// Every patch of the store whose request (`<hour> chain:<sha8>`) is not in
/// `live/repair_requests` is asked; how many were.
fn request_all_patches(dir: &Path, settled_ms: i64) -> Result<usize> {
    Ok(request_patches(dir, settled_ms, None, None)?.asked)
}

/// Whether the patch rows of an hour are held back from a request.
pub(super) type Hold<'a> = dyn Fn(i64, &[Value]) -> bool + 'a;

/// What [`request_patches`] did.
pub(super) struct Requested {
    /// Seals asked now.
    pub asked: usize,
    /// Hours whose patch now has its request (asked now or before) or is
    /// gone.
    pub handled: Vec<i64>,
    /// Hours held back by `hold` (no request for the patch as it is).
    pub held: Vec<i64>,
}

/// Whether the seal of hour `h` with the patch `sha` is already asked.
pub(super) fn requested(dir: &Path, h: i64, sha: &str) -> bool {
    let key = (h, format!("{REQUEST_TAG}{}", &sha[..8]));
    repair_keys(&fs::read_to_string(dir.join("live").join("repair_requests")).unwrap_or_default())
        .contains(&key)
}

/// Asks a seal for each patch without its request, among those unchanged
/// for at least `settled_ms` (file time) and, with `only`, of these hours
/// alone (`chain-repair` asks only for the patches it wrote). A patch whose
/// rows `hold` refuses (rows of another writer: a manual `chain-backfill
/// --no-request`) is not asked; it is handled once someone else asked it.
pub(super) fn request_patches(
    dir: &Path,
    settled_ms: i64,
    only: Option<&BTreeSet<i64>>,
    hold: Option<&Hold>,
) -> Result<Requested> {
    let mut asked = 0;
    let mut handled = Vec::new();
    let mut held = Vec::new();
    if let Some(o) = only {
        // Patches gone (removed by hand, past the retention).
        handled.extend(
            o.iter()
                .copied()
                .filter(|h| !patch_path(dir, &hour_name(h * HOUR_MS)).exists()),
        );
    }
    let Ok(rd) = fs::read_dir(dir.join(PATCH_DIR)) else {
        return Ok(Requested {
            asked: 0,
            handled,
            held,
        });
    };
    let mut names: Vec<String> = rd
        .flatten()
        .filter(|e| {
            settled_ms <= 0
                || e.metadata()
                    .ok()
                    .and_then(|m| m.modified().ok())
                    .and_then(|t| t.elapsed().ok())
                    .is_some_and(|d| d.as_millis() as i64 >= settled_ms)
        })
        .filter_map(|e| {
            e.file_name()
                .to_str()?
                .strip_suffix(".jsonl")
                .filter(|n| hour_id(n).is_ok_and(|h| only.is_none_or(|o| o.contains(&h))))
                .map(str::to_owned)
        })
        .collect();
    names.sort();
    for name in names {
        let h = hour_id(&name)?;
        match read_patch(dir, &name) {
            Ok(Some((rows, sha))) if hold.is_some_and(|f| f(h, &rows)) => {
                if requested(dir, h, &sha) {
                    handled.push(h);
                } else {
                    held.push(h);
                }
            }
            Ok(Some((_, sha))) => {
                asked += usize::from(request_reseal(dir, h, &sha)?);
                handled.push(h);
            }
            Ok(None) => handled.push(h),
            Err(e) => eprintln!(
                "{}",
                json!({"chain_patch_refused": name, "error": format!("{e:#}")})
            ),
        }
    }
    Ok(Requested {
        asked,
        handled,
        held,
    })
}

/// Global (signature, poolId) of every patch row of the store.
fn patched(dir: &Path) -> Result<HashSet<(String, String)>> {
    let mut out = HashSet::new();
    let Ok(rd) = fs::read_dir(dir.join(PATCH_DIR)) else {
        return Ok(out);
    };
    for e in rd.flatten() {
        let n = e.file_name().to_string_lossy().into_owned();
        if let Some(name) = n.strip_suffix(".jsonl")
            && hour_id(name).is_ok()
        {
            match read_patch(dir, name) {
                Ok(Some((rows, _))) => out.extend(rows.iter().map(row_key)),
                Ok(None) => {}
                Err(e) => eprintln!(
                    "{}",
                    json!({"chain_patch_refused": name, "error": format!("{e:#}")})
                ),
            }
        }
    }
    Ok(out)
}

/// Builds the final rows of the found transactions over the archive hours
/// of their blocks, each hour read once: rows the provider sent after all
/// (in the hour of their block or its neighbour) or already in a patch are
/// left out. Returns the rows by hour and the transactions done.
fn build_found(
    calls: &mut Calls,
    arch: &mut Archives,
    found: &[Found],
    seen: &mut HashSet<(String, String)>,
    notes: &mut Vec<Value>,
) -> Result<Built> {
    // Transactions and their pools (decoded once).
    let mut txs: Vec<Option<Pools>> = Vec::with_capacity(found.len());
    for f in found {
        // A transaction not read now (RPC down) waits for the next run.
        let tx = match &f.tx {
            Some(t) => Some(t.clone()),
            None => match calls.transaction(&f.sig) {
                Ok(t) => t,
                Err(e) => {
                    notes.push(json!({"signature": f.sig, "waiting": format!("{e:#}")}));
                    txs.push(None);
                    continue;
                }
            },
        };
        txs.push(match tx {
            Some(tx) => match trade_pools(&tx, f.tx_index.unwrap_or(0)) {
                // Only the pools are kept: the transactions are read again
                // one at a time (memory).
                Ok(p) => Some(p),
                Err(e) => {
                    notes.push(json!({"signature": f.sig, "skipped": format!("{e:#}")}));
                    None
                }
            },
            None => {
                notes.push(json!({"signature": f.sig, "skipped": "transaction not found"}));
                None
            }
        });
    }
    let mut wants: BTreeMap<i64, Want> = BTreeMap::new();
    let mut by_hour: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
    for (i, f) in found.iter().enumerate() {
        let Some(pools) = &txs[i] else { continue };
        for h in hours_of(f) {
            let w = wants.entry(h).or_default();
            w.slots.insert(f.slot);
            for (p, _) in pools {
                w.pools.insert(p.clone());
            }
            for t in f.templates.values() {
                if let Some(q) = t["quoteMint"].as_str().filter(|q| *q != WSOL) {
                    w.quotes.insert(q.to_owned());
                }
            }
            by_hour.entry(h).or_default().push(i);
        }
    }
    let mut ev: Vec<Evidence> = (0..found.len()).map(|_| Evidence::default()).collect();
    let mut published: Vec<bool> = vec![false; found.len()];
    for (h, w) in wants {
        let a = match arch.load(h, &w) {
            Ok(Some(a)) => a,
            Ok(None) => {
                notes.push(
                    json!({"hour": hour_name(h * HOUR_MS), "note": "archive not published yet"}),
                );
                continue;
            }
            // Its transactions wait for the next run (not built).
            Err(e) => {
                notes.push(json!({"hour": hour_name(h * HOUR_MS), "waiting": format!("archive not read: {e:#}")}));
                continue;
            }
        };
        for &i in &by_hour[&h] {
            let f = &found[i];
            let Some(pools) = &txs[i] else { continue };
            if (f.block_time * 1000).div_euclid(HOUR_MS) == h {
                published[i] = true;
            }
            let e = &mut ev[i];
            let ts = f.block_time * 1000;
            for (p, _) in pools {
                if a.has(&f.sig, p, f.slot) {
                    e.sent.insert(p.clone());
                }
                if let Some(r) = a.pool_row(p, ts, Some(&f.sig)) {
                    let rt = r["timestamp"].as_i64().unwrap_or(0);
                    let better = e.pool_rows.get(p).is_none_or(|o| {
                        (o["timestamp"].as_i64().unwrap_or(0) - ts).abs() > (rt - ts).abs()
                    });
                    if better {
                        e.pool_rows.insert(p.clone(), r.clone());
                    }
                }
            }
            if e.exact_ts.is_none() {
                e.exact_ts = a.timestamp(f.slot, f.tx_index, None);
            }
            let (b, u) = a.around(f.slot);
            if b.is_some_and(|b| e.below.is_none_or(|o| o.0 < b.0)) {
                e.below = b;
            }
            if u.is_some_and(|u| e.above.is_none_or(|o| o.0 > u.0)) {
                e.above = u;
            }
            if let Some(q) = f
                .templates
                .values()
                .find_map(|t| t["quoteMint"].as_str().filter(|q| *q != WSOL))
            {
                e.quote = closer(e.quote.take(), a.quote_fields(q, ts).cloned(), ts);
            }
            if let Some(&(t, u)) = a.sol_usd_at(ts)
                && e.sol_usd.is_none_or(|o| (o.0 - ts).abs() > (t - ts).abs())
            {
                e.sol_usd = Some((t, u));
            }
        }
    }
    let mut out: BTreeMap<i64, Vec<Value>> = BTreeMap::new();
    let mut done = BTreeSet::new();
    for (i, f) in found.iter().enumerate() {
        if txs[i].is_none() {
            continue;
        }
        let tx = match &f.tx {
            Some(t) => t.clone(),
            None => match calls.transaction(&f.sig) {
                Ok(Some(t)) => t,
                Ok(None) => continue,
                Err(e) => {
                    notes.push(json!({"signature": f.sig, "waiting": format!("{e:#}")}));
                    continue;
                }
            },
        };
        let tx = &tx;
        if !published[i] {
            continue;
        }
        let e = &ev[i];
        // The provider's time of the block: from its rows, else between the
        // nearest blocks it sent (a block it never sent), else the chain's.
        let ts = e.exact_ts.unwrap_or_else(|| match (e.below, e.above) {
            (Some((s0, t0)), Some((s1, t1))) if s1 > s0 => {
                t0 + ((t1 - t0) as f64 * (f.slot - s0) as f64 / (s1 - s0) as f64) as i64
            }
            _ => f.block_time * 1000,
        });
        let at = Placed {
            slot: f.slot,
            tx_index: f.tx_index,
            timestamp_ms: ts,
        };
        let mut template = |pool: &str, _: &str| {
            f.templates
                .get(pool)
                .or_else(|| e.pool_rows.get(pool))
                .cloned()
        };
        let (rows, skipped) = match rows_from_tx(tx, &at, &mut template) {
            Ok(r) => r,
            Err(err) => {
                notes.push(json!({"signature": f.sig, "skipped": format!("{err:#}")}));
                continue;
            }
        };
        // A pool kept without template: the transaction is tried again by
        // the next run (a template may come with a later archive or store).
        let mut complete = true;
        for p in skipped {
            if f.pool.as_ref().is_none_or(|q| *q == p) {
                complete = false;
                notes.push(json!({"signature": f.sig, "pool": p, "skipped": "no template row of the pool"}));
            }
        }
        for mut r in rows {
            let pool = r["poolId"].as_str().unwrap_or("").to_owned();
            if f.pool.as_ref().is_some_and(|q| *q != pool) {
                continue;
            }
            if e.sent.contains(&pool) {
                notes.push(
                    json!({"signature": f.sig, "pool": pool, "skipped": "already in the archive"}),
                );
                continue;
            }
            if !seen.insert((f.sig.clone(), pool.clone())) {
                continue;
            }
            refresh(
                &mut r,
                e.pool_rows.get(&pool),
                e.quote.as_ref().map(|q| &q.1),
                e.sol_usd.map(|s| s.1),
            );
            out.entry(ts.div_euclid(HOUR_MS)).or_default().push(r);
        }
        if complete {
            done.insert(f.sig.clone());
        }
    }
    Ok((out, done))
}

/// The work files of a run: what phase 1 found (`found` lines), the
/// candidates finished (`done`) and the transactions turned into patch rows
/// (`applied`), one JSON line each, appended durably.
pub(super) struct Journal {
    path: std::path::PathBuf,
    file: File,
}

impl Journal {
    pub(super) fn open(path: std::path::PathBuf) -> Result<Journal> {
        let file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        Ok(Journal { path, file })
    }
    fn lines(&self) -> Vec<Value> {
        fs::read_to_string(&self.path)
            .unwrap_or_default()
            .lines()
            .filter_map(|l| serde_json::from_str(l).ok())
            .collect()
    }
    pub(super) fn bytes(&self) -> u64 {
        fs::metadata(&self.path).map_or(0, |m| m.len())
    }

    /// Rewrites the journal with what still matters: the transactions found
    /// and not applied, and the done keys of candidates in `queued`.
    pub(super) fn compact(&mut self, queued: &HashSet<String>) -> Result<()> {
        let lines = self.lines();
        let applied: HashSet<&str> = lines.iter().filter_map(|v| v["applied"].as_str()).collect();
        let keep: Vec<&Value> = lines
            .iter()
            .filter(|v| match (v.get("found"), v["done"].as_str()) {
                (Some(f), _) => !applied.contains(f["sig"].as_str().unwrap_or("")),
                (None, Some(k)) => queued.contains(k),
                _ => false,
            })
            .collect();
        let mut out = Vec::new();
        for l in keep {
            serde_json::to_writer(&mut out, l)?;
            out.push(b'\n');
        }
        let tmp = self.path.with_extension("compact");
        fs::write(&tmp, &out)?;
        File::open(&tmp)?.sync_all()?;
        fs::rename(&tmp, &self.path)?;
        self.file = fs::OpenOptions::new().append(true).open(&self.path)?;
        Ok(())
    }

    pub(super) fn write(&mut self, lines: &[Value]) -> Result<()> {
        let mut out = Vec::new();
        for l in lines {
            serde_json::to_writer(&mut out, l)?;
            out.push(b'\n');
        }
        self.file.write_all(&out)?;
        self.file.sync_all()?;
        Ok(())
    }
}

/// (signature, block time in s) of each transaction found and not applied.
/// Every transaction of the journal still found in it (applied or not):
/// signature and block time (s).
pub(super) fn found_all(j: &Journal) -> Vec<(String, i64)> {
    j.lines()
        .iter()
        .filter_map(|v| {
            let f = v.get("found")?;
            Some((
                f["sig"].as_str()?.to_owned(),
                f["block_time"].as_i64().unwrap_or(0),
            ))
        })
        .collect()
}

pub(super) fn found_entries(j: &Journal) -> Vec<(String, i64)> {
    let lines = j.lines();
    let applied: HashSet<&str> = lines.iter().filter_map(|v| v["applied"].as_str()).collect();
    lines
        .iter()
        .filter_map(|v| {
            let f = v.get("found")?;
            let sig = f["sig"].as_str()?;
            (!applied.contains(sig))
                .then(|| (sig.to_owned(), f["block_time"].as_i64().unwrap_or(0)))
        })
        .collect()
}

/// Notes appended to `notes.jsonl`, tagged by run (collect and apply alike).
fn append_notes(work: &Path, notes: &[Value]) -> Result<()> {
    let run_id = format!("{}-{}", now_ms(), std::process::id());
    append_lines(
        &work.join("notes.jsonl"),
        &notes
            .iter()
            .map(|n| {
                let mut n = n.clone();
                n["run"] = run_id.clone().into();
                n.to_string()
            })
            .collect::<Vec<_>>(),
    )
}

fn note(notes: &mut Vec<Value>, key: &str, mut n: Value) {
    n["candidate"] = key.into();
    eprintln!("{}", json!({"chain_backfill_note": n}));
    notes.push(n);
}

/// `history2 chain-backfill OUT (--candidates FILE | --from-order HOURS)
/// [--dry-run] [--no-request] [--collect-only | --apply-only] [--work DIR]
/// [--rpc-interval-ms MS] [--max-pages N] [--archive-cache-gb G] [--apply-hours FROM,TO]
/// [--archive-files NAME=PATH,..] [--fixtures FILE] [--offline]`, or
/// `history2 chain-backfill OUT --validate N --hours NAME [--every K]`.
///
/// Two phases. 1: each candidate's transactions are found on the chain and
/// journaled (`WORK/found.jsonl`); a candidate that fails or is not
/// finished is noted and tried again by the next run. 2: the transactions
/// found are turned into rows over the archive hours of their blocks (each
/// hour read once), merged into the patches, and each patched hour asked
/// to be sealed again once, at the end.
pub fn run(dir: &Path, a: &Args) -> Result<()> {
    let work = a
        .opt("--work")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| dir.join(WORK_DIR));
    check_work(dir, &work)?;
    fs::create_dir_all(&work)?;
    check_owner(dir)?;
    let flag = |k: &str| a.0.iter().any(|x| x == k);
    // 120 ms suits a keyed RPC of 10 requests/s (Helius free); the public
    // ones alone, 300 ms (40 requests per 10 s and method).
    let keyed = std::env::var("CHAIN_RPC_URLS").is_ok_and(|v| !v.trim().is_empty());
    let interval =
        Duration::from_millis(a.num("--rpc-interval-ms", if keyed { 120 } else { 300 })?);
    let fixtures: Vec<std::path::PathBuf> = a
        .opt("--fixtures")
        .map(|s| s.split(',').map(std::path::PathBuf::from).collect())
        .unwrap_or_default();
    let fixture_refs: Vec<&Path> = fixtures.iter().map(|p| p.as_path()).collect();
    let live = if flag("--offline") {
        None
    } else {
        Some(Rpc::from_env(interval)?)
    };
    let mut calls = Calls::open(
        &fixture_refs,
        Some(&work.join("rpc.jsonl")),
        Some(&work),
        live,
    )?;
    let cap_gb: f64 = a.num("--archive-cache-gb", 5.0)?;
    sweep_archive_cache(dir, ARCHIVE_CACHE_KEEP_MS);
    let mut arch = Archives {
        store: dir,
        work: &work,
        local: local_archives(a),
        cap: (cap_gb * (1u64 << 30) as f64) as u64,
        offline: flag("--offline"),
        unused: BTreeSet::new(),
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
        arch.tidy(&BTreeSet::new());
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    let mut journal = Journal::open(work.join("found.jsonl"))?;
    let mut notes: Vec<Value> = Vec::new();
    let mut summary = json!({});
    if !flag("--apply-only") {
        let mut cands = Vec::new();
        if let Some(p) = a.opt("--candidates") {
            for (i, l) in fs::read_to_string(p)?.lines().enumerate() {
                if l.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<Value>(l)
                    .map_err(anyhow::Error::from)
                    .and_then(|v| parse_candidate(&v))
                {
                    Ok(c) => cands.push(c),
                    Err(e) => note(
                        &mut notes,
                        &format!("{p}:{}", i + 1),
                        json!({"skipped": format!("bad candidate: {e:#}")}),
                    ),
                }
            }
        }
        if let Some(h) = a.opt("--from-order") {
            let names: Vec<&str> = h.split(',').filter(|s| !s.is_empty()).collect();
            cands.extend(from_order(dir, &names)?);
        }
        ensure!(
            a.opt("--candidates").is_some() || a.opt("--from-order").is_some(),
            "chain-backfill needs --candidates FILE, --from-order HOURS or --apply-only"
        );
        summary["candidates"] = collect(
            dir,
            &mut calls,
            &mut arch,
            &mut journal,
            &mut notes,
            cands,
            a.num("--max-pages", 50)?,
            &mut |_| true,
        )?
        .summary;
    }
    if flag("--collect-only") {
        append_notes(&work, &notes)?;
        summary["rpc"] = calls.stats();
        println!("{summary}");
        return Ok(());
    }
    // `--apply-hours FROM,TO` (hour names): only the transactions whose
    // block is in these hours, so that a batch of seals fits the archive
    // cache (the writer consumes it before the next batch).
    let range = match a.opt("--apply-hours") {
        Some(r) => {
            let (x, y) = r.split_once(',').context("--apply-hours FROM,TO")?;
            Some((hour_id(x)?, hour_id(y)?))
        }
        None => None,
    };
    let dry = flag("--dry-run");
    let request = if dry || flag("--no-request") {
        Request::Never
    } else {
        Request::All
    };
    let applied = apply(
        dir,
        &mut calls,
        &mut arch,
        &mut journal,
        &mut notes,
        range,
        dry,
        request,
    )?;
    let sealed = applied.patched;
    if let Some(o) = applied.summary.as_object() {
        for (k, v) in o {
            summary[k] = v.clone();
        }
    }
    arch.tidy(&sealed);
    append_notes(&work, &notes)?;
    summary["notes"] = notes.len().into();
    summary["rpc"] = calls.stats();
    println!("{summary}");
    Ok(())
}

/// When [`apply`] asks the writer to seal the patched hours again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Request {
    Never,
    /// Every patch without its request.
    All,
}

/// What [`apply`] did: its summary, the hours patched, the transactions
/// found but not built (archive not published, no template), by signature.
pub(super) struct Applied {
    pub summary: Value,
    pub patched: BTreeSet<i64>,
    /// The signatures of the rows added to each patch by this run.
    pub added: BTreeMap<i64, BTreeSet<String>>,
    /// The signatures of the rows a patch had before this run merged into
    /// it, when that patch's seal was already asked (by whoever wrote it).
    pub covered: BTreeMap<i64, BTreeSet<String>>,
    pub pending: Vec<String>,
}

/// Phase 2, under the patch lock (one writer of the patches at a time):
/// the transactions found and not applied (in `range` of block hours) built
/// into rows over their archive hours, merged into the patches.
#[allow(clippy::too_many_arguments)]
pub(super) fn apply(
    dir: &Path,
    calls: &mut Calls,
    arch: &mut Archives,
    journal: &mut Journal,
    notes: &mut Vec<Value>,
    range: Option<(i64, i64)>,
    dry: bool,
    request: Request,
) -> Result<Applied> {
    fs::create_dir_all(dir.join(PATCH_DIR))?;
    let lock = File::create(dir.join(PATCH_DIR).join(".lock"))?;
    lock.lock()?;
    let lines = journal.lines();
    let applied: HashSet<String> = lines
        .iter()
        .filter_map(|v| v["applied"].as_str().map(str::to_owned))
        .collect();
    let mut found: Vec<Found> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    for v in &lines {
        let Some(f) = v.get("found") else { continue };
        let f: Found = match serde_json::from_value(f.clone()) {
            Ok(f) => f,
            Err(e) => {
                notes.push(json!({"skipped": format!("journal line not read: {e}"), "line": f}));
                continue;
            }
        };
        let h = (f.block_time * 1000).div_euclid(HOUR_MS);
        if applied.contains(&f.sig) || range.is_some_and(|(x, y)| h < x || h > y) {
            continue;
        }
        // One transaction found by several candidates: one entry, all the
        // pools any of them keeps, all their templates.
        match index.get(&f.sig) {
            Some(&i) => {
                let g = &mut found[i];
                if g.pool != f.pool {
                    g.pool = None;
                }
                for (p, t) in f.templates {
                    g.templates.entry(p).or_insert(t);
                }
                if g.tx.is_none() {
                    g.tx = f.tx;
                }
            }
            None => {
                index.insert(f.sig.clone(), found.len());
                found.push(f);
            }
        }
    }
    let mut summary = json!({});
    // Patches of an earlier run cut before its requests: asked now.
    if request == Request::All {
        summary["reseal_requested_earlier_patches"] = request_all_patches(dir, 0)?.into();
    }
    let mut seen = patched(dir)?;
    let (rows, mut done) = build_found(calls, arch, &found, &mut seen, notes)?;
    let mut hours = Vec::new();
    let mut sealed = BTreeSet::new();
    let mut added_sigs: BTreeMap<i64, BTreeSet<String>> = BTreeMap::new();
    let mut covered: BTreeMap<i64, BTreeSet<String>> = BTreeMap::new();
    let store = Store::open(dir).ok();
    for (h, rows) in &rows {
        let name = hour_name(h * HOUR_MS);
        if dry {
            for r in rows {
                println!("{}", json!({"would_add": name, "row": r}));
            }
            hours.push(json!({"hour": name, "rows": rows.len(), "dry_run": true}));
            continue;
        }
        if let Ok(Some((old, old_sha))) = read_patch(dir, &name)
            && requested(dir, *h, &old_sha)
        {
            covered.entry(*h).or_default().extend(
                old.iter()
                    .filter_map(|r| r["signature"].as_str().map(str::to_owned)),
            );
        }
        // One patch that cannot be written costs only its hour: its
        // transactions are not applied (tried again by the next run).
        let (added, refused, sha) = match merge_patch(dir, &name, rows) {
            Ok(m) => m,
            Err(e) => {
                note(
                    notes,
                    &name,
                    json!({"error": format!("patch not written: {e:#}")}),
                );
                for r in rows {
                    if let Some(s) = r["signature"].as_str() {
                        done.remove(s);
                    }
                }
                hours.push(json!({"hour": name, "rows": rows.len(), "error": format!("{e:#}")}));
                continue;
            }
        };
        // The rows not refused were added (`seen` kept those already in
        // a patch out of `rows`).
        let refused_keys: HashSet<(String, String)> = refused.iter().map(row_key).collect();
        added_sigs.entry(*h).or_default().extend(
            rows.iter()
                .filter(|r| !refused_keys.contains(&row_key(r)))
                .filter_map(|r| r["signature"].as_str().map(str::to_owned)),
        );
        for r in refused {
            note(notes, &name, json!({"refused_row": r}));
        }
        sealed.insert(*h);
        hours.push(
            json!({"hour": name, "rows": rows.len(), "added": added, "patch_sha256": sha,
            "stored": store.as_ref().is_some_and(|s| s.hours.contains_key(h))}),
        );
    }
    if !dry {
        // Applied once their rows are in the patches (a crash before leaves
        // them for the next run, which adds nothing twice).
        journal.write(
            &done
                .iter()
                .map(|s| json!({"applied": s}))
                .collect::<Vec<_>>(),
        )?;
        // One request per patched hour, at the end: every hour asked once,
        // stored or not yet (the writer seals it once it is).
        match request {
            Request::All => summary["reseal_requested"] = request_all_patches(dir, 0)?.into(),
            Request::Never => {}
        }
    }
    drop(lock);
    summary["transactions_built"] = done.len().into();
    summary["hours"] = hours.into();
    let pending = found
        .iter()
        .map(|f| f.sig.clone())
        .filter(|s| !done.contains(s))
        .collect();
    Ok(Applied {
        summary,
        patched: sealed,
        added: added_sigs,
        covered,
        pending,
    })
}

/// What [`collect`] did: its summary, the candidates finished, those that
/// failed, those that wait for a passing cause (tried again later), and
/// those left for lack of budget.
pub(super) struct Collected {
    pub summary: Value,
    pub done: Vec<String>,
    /// Failed: the search itself went wrong (counts towards giving up).
    pub failed: Vec<String>,
    /// Not finished for a passing cause, not a failure: the RPC overloaded
    /// or down, the page cap of a break, the archive of a relanded slot
    /// without signatures not published yet (or not downloaded).
    pub waiting: Vec<String>,
    /// The candidates searched (done, failed or waiting).
    pub tried: Vec<Candidate>,
    pub left: Vec<Candidate>,
}

/// An error that says nothing of the candidate: the RPC overloaded, down
/// or cut, an archive download cut (tried again later, never counted as a
/// failure). Typed: [`RpcDown`], or a network error of the HTTP client
/// (timeout, connection failed or cut, host not found, HTTP 429/5xx)
/// anywhere in the error's chain.
pub(super) fn is_passing(e: &anyhow::Error) -> bool {
    use std::io::ErrorKind as K;
    let io_net = |e: &std::io::Error| {
        matches!(
            e.kind(),
            K::TimedOut
                | K::ConnectionReset
                | K::ConnectionAborted
                | K::ConnectionRefused
                | K::NotConnected
                | K::BrokenPipe
                | K::HostUnreachable
                | K::NetworkUnreachable
                | K::NetworkDown
        )
    };
    e.chain().any(|c| {
        if c.is::<RpcDown>() {
            return true;
        }
        if let Some(u) = c.downcast_ref::<ureq::Error>() {
            return match u {
                ureq::Error::Timeout(_)
                | ureq::Error::ConnectionFailed
                | ureq::Error::HostNotFound => true,
                ureq::Error::StatusCode(s) => *s == 429 || *s >= 500,
                ureq::Error::Io(io) => io_net(io),
                _ => false,
            };
        }
        c.downcast_ref::<std::io::Error>().is_some_and(io_net)
    })
}

/// The RPC refuses this client (a refused key: every candidate would fail).
pub(super) fn is_denied(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.is::<Denied>())
}

/// Phase 1: each candidate not done yet is searched on the chain and its
/// transactions journaled; `go_on` is asked before each one (a budget).
#[allow(clippy::too_many_arguments)]
pub(super) fn collect(
    dir: &Path,
    calls: &mut Calls,
    arch: &mut Archives,
    journal: &mut Journal,
    notes: &mut Vec<Value>,
    mut cands: Vec<Candidate>,
    max_pages: usize,
    go_on: &mut dyn FnMut(&Calls) -> bool,
) -> Result<Collected> {
    let done: HashSet<String> = journal
        .lines()
        .into_iter()
        .filter_map(|v| v["done"].as_str().map(str::to_owned))
        .collect();
    let before = cands.len();
    cands.retain(|c| !done.contains(&c.key()));
    // Relanded candidates without signatures: the phantom rows of their
    // slots, from their hour's archive, read when the first of them is
    // searched (within the budget), each hour once: `None` not published,
    // `Err` not read.
    type Phantoms = std::result::Result<Option<HashMap<u64, Vec<Value>>>, String>;
    let mut phantoms: HashMap<i64, Phantoms> = HashMap::new();
    let sigless = |c: &Candidate| match c {
        Candidate::Relanded {
            hour,
            skipped_slot,
            signatures: None,
        } => Some((*hour, *skipped_slot)),
        _ => None,
    };
    // Ordered so that the store templates of one hour are read together.
    cands.sort_by_key(|c| match c {
        Candidate::Break { hour, mint, .. } => (*hour, mint.clone()),
        Candidate::Relanded { hour, .. } => (*hour, String::new()),
        Candidate::MissedBlock { hour, slot } => (hour.unwrap_or(0), slot.to_string()),
    });
    let mut templates = Templates::open(dir);
    let (mut found_n, mut failed, mut incomplete) = (0usize, 0usize, 0usize);
    let (mut searched, mut done_now, mut failed_keys) = (0usize, Vec::new(), Vec::new());
    let (mut waiting, mut unpublished) = (Vec::new(), 0usize);
    let t0 = Instant::now();
    for (k, c) in cands.iter().enumerate() {
        if !go_on(calls) {
            break;
        }
        searched = k + 1;
        let key = c.key();
        let mut ph = Vec::new();
        if let Some((hour, slot)) = sigless(c) {
            let loaded = phantoms.entry(hour).or_insert_with(|| {
                let want = Want {
                    slots: cands[k..]
                        .iter()
                        .filter_map(sigless)
                        .filter(|(h, _)| *h == hour)
                        .map(|(_, s)| s)
                        .collect(),
                    ..Default::default()
                };
                match arch.load(hour, &want) {
                    Ok(a) => Ok(a.map(|a| a.at_slots)),
                    Err(e) => Err(format!("{e:#}")),
                }
            });
            match loaded {
                // Not published yet: waits (never done without its phantoms).
                Ok(None) => {
                    unpublished += 1;
                    waiting.push(key.clone());
                    continue;
                }
                Err(e) => {
                    note(
                        notes,
                        &key,
                        json!({"waiting": format!("archive not read: {e}")}),
                    );
                    waiting.push(key.clone());
                    continue;
                }
                Ok(Some(at)) => match at.get(&slot) {
                    Some(rows) if !rows.is_empty() => ph = rows.clone(),
                    // Published without a row at the slot: nothing to search
                    // for; a failure (given up after its attempts), never done.
                    _ => {
                        failed += 1;
                        failed_keys.push(key.clone());
                        note(
                            notes,
                            &key,
                            json!({"error": "no phantom row at the slot in the archive"}),
                        );
                        continue;
                    }
                },
            }
        }
        let r = match c {
            Candidate::Relanded {
                hour,
                skipped_slot,
                signatures,
            } => {
                let sigs: Vec<String> = match signatures {
                    Some(s) => s.clone(),
                    None => {
                        let mut seen = HashSet::new();
                        ph.iter()
                            .filter_map(|r| r["signature"].as_str().map(str::to_owned))
                            .filter(|s| seen.insert(s.clone()))
                            .collect()
                    }
                };
                collect_relanded(
                    calls,
                    &mut templates,
                    &key,
                    *hour,
                    *skipped_slot,
                    &sigs,
                    &ph,
                )
            }
            Candidate::Break {
                hour,
                mint,
                pool,
                prev_slot,
                next_slot,
                prev_sig,
                next_sig,
                prev_ms,
                reserve_diff,
            } => collect_break(
                calls,
                &mut templates,
                &key,
                *hour,
                mint,
                pool,
                (*prev_slot, *next_slot),
                (prev_sig, next_sig),
                (*prev_ms, *reserve_diff),
                max_pages,
            ),
            Candidate::MissedBlock { slot, .. } => {
                collect_missed_block(calls, &mut templates, &key, *slot)
            }
        };
        match r {
            Ok(o) => {
                for n in o.notes {
                    note(notes, &key, n);
                }
                found_n += o.found.len();
                let mut lines: Vec<Value> = o
                    .found
                    .iter()
                    .map(|f| Ok(json!({"found": serde_json::to_value(f)?})))
                    .collect::<Result<_>>()?;
                if o.complete {
                    lines.push(json!({"done": key}));
                    done_now.push(key.clone());
                } else {
                    // The page cap of a long break: tried again later.
                    incomplete += 1;
                    waiting.push(key.clone());
                }
                journal.write(&lines)?;
            }
            // A refused key stops the run (every candidate would fail).
            Err(e) if is_denied(&e) => {
                return Err(e.context("the RPC refuses this client: check CHAIN_RPC_URLS"));
            }
            Err(e) if is_passing(&e) => {
                waiting.push(key.clone());
                note(notes, &key, json!({"waiting": format!("{e:#}")}));
            }
            Err(e) => {
                failed += 1;
                failed_keys.push(key.clone());
                note(notes, &key, json!({"error": format!("{e:#}")}));
            }
        }
        if (k + 1) % 100 == 0 {
            eprintln!(
                "{}",
                json!({"chain_backfill_progress": k + 1, "of": cands.len(), "found": found_n,
                    "seconds": t0.elapsed().as_secs_f64(), "rpc": calls.stats()})
            );
        }
    }
    Ok(Collected {
        summary: json!({"given": before, "done_before": before - cands.len(),
            "searched": searched, "failed": failed, "incomplete": incomplete,
            "waiting": waiting.len(), "archive_not_published": unpublished,
            "transactions_found": found_n, "stopped_by_budget": cands.len() - searched}),
        done: done_now,
        failed: failed_keys,
        waiting,
        tried: cands[..searched].to_vec(),
        left: cands[searched..].to_vec(),
    })
}

/// Default work directory, in the store: kept across runs. Never under
/// `tmp/`, which the writer empties at its start and by age.
pub(super) const WORK_DIR: &str = "live/chain-backfill";

fn check_work(dir: &Path, work: &Path) -> Result<()> {
    let abs = |p: &Path| -> std::path::PathBuf {
        let p = if p.is_absolute() {
            p.to_path_buf()
        } else {
            std::env::current_dir().unwrap_or_default().join(p)
        };
        // The deepest existing ancestor, resolved (the rest kept as is).
        let mut base = p.as_path();
        let mut rest = Vec::new();
        while !base.exists() {
            match (base.parent(), base.file_name()) {
                (Some(b), Some(n)) => {
                    rest.push(n.to_owned());
                    base = b;
                }
                _ => break,
            }
        }
        let mut out = base.canonicalize().unwrap_or_else(|_| base.to_path_buf());
        for n in rest.into_iter().rev() {
            out.push(n);
        }
        out
    };
    ensure!(
        !abs(work).starts_with(abs(&dir.join("tmp"))),
        "--work {} is under the store's tmp/, which the writer empties: use a \
         persistent directory (default {WORK_DIR})",
        work.display()
    );
    Ok(())
}

/// The run writes files the writer must rewrite and remove (patches,
/// requests, archive copies): it runs as the store's owner (the writer's
/// uid, 10001 in the deployment).
pub(super) fn check_owner(dir: &Path) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let owner = fs::metadata(dir.join("live"))
        .or_else(|_| fs::metadata(dir))?
        .uid();
    // SAFETY: geteuid has no preconditions.
    let me = unsafe { libc::geteuid() };
    ensure!(
        me == owner,
        "this command runs as uid {me}, the store {} belongs to uid {owner}: run it as \
         the writer's user (docker run --user {owner} ..)",
        dir.display()
    );
    Ok(())
}

// ---- census ----------------------------------------------------------------------

/// `history2 chain-candidates --census gaps.csv [--summary summary.json]`:
/// the census of breaks turned into candidates (JSON lines on stdout).
/// `restart` and `isolated` breaks are `break` candidates (bounded by the
/// two rows' signatures), `dropped_slot` ones `relanded` (the phantom row's
/// signature), `missed_block` ones `missedBlock` (one per block, from the
/// summary's `missed_blocks` when given). `sign_flip` (a provider row of the
/// wrong direction, nothing missing) and `reorder` are left out.
pub fn candidates(a: &Args) -> Result<()> {
    let census = a.opt("--census").context("--census gaps.csv")?;
    let text = fs::read_to_string(census)?;
    let mut out = BufWriter::new(std::io::stdout().lock());
    let n = census_candidates(
        &text,
        a.opt("--summary")
            .map(fs::read_to_string)
            .transpose()?
            .as_deref(),
        &mut |v| {
            writeln!(out, "{v}")?;
            Ok(())
        },
    )?;
    out.flush()?;
    eprintln!("{}", json!({"chain_candidates": n}));
    Ok(())
}

fn iso_ms(s: &str) -> Option<i64> {
    // 2026-11-01T00:07:37.809Z
    let (d, t) = s.trim_end_matches('Z').split_once('T')?;
    let mut dp = d.split('-').map(|x| x.parse::<i64>().ok());
    let (y, m, day) = (dp.next()??, dp.next()??, dp.next()??);
    let mut tp = t.split(':');
    let (hh, mm) = (
        tp.next()?.parse::<i64>().ok()?,
        tp.next()?.parse::<i64>().ok()?,
    );
    let sec: f64 = tp.next()?.parse().ok()?;
    // Days from the civil date (Howard Hinnant's algorithm).
    let y2 = if m <= 2 { y - 1 } else { y };
    let era = y2.div_euclid(400);
    let yoe = y2 - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(((days * 24 + hh) * 60 + mm) * 60_000 + (sec * 1000.0).round() as i64)
}

fn census_candidates(
    csv: &str,
    summary: Option<&str>,
    emit: &mut dyn FnMut(Value) -> Result<()>,
) -> Result<BTreeMap<String, u64>> {
    let mut lines = csv.lines();
    let head: Vec<&str> = lines.next().context("empty census")?.split(',').collect();
    let col = |n: &str| {
        head.iter()
            .position(|h| *h == n)
            .with_context(|| format!("census column {n}"))
    };
    let (c_mint, c_pool, c_class) = (col("mint")?, col("pool")?, col("class")?);
    let (c_pt, c_ps, c_pg) = (col("prev_time")?, col("prev_slot")?, col("prev_sig")?);
    let (c_nt, c_ns, c_ng) = (col("next_time")?, col("next_slot")?, col("next_sig")?);
    let c_drop = col("dropped_slots")?;
    let c_rd = col("reserve_diff").ok();
    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    let mut missed: BTreeMap<u64, Option<i64>> = BTreeMap::new();
    let mut relanded: BTreeMap<(i64, u64), BTreeSet<String>> = BTreeMap::new();
    for l in lines {
        let f: Vec<&str> = l.split(',').collect();
        if f.len() < head.len() {
            continue;
        }
        let hour = |t: &str| iso_ms(t).map(|ms| ms.div_euclid(HOUR_MS));
        let class = f[c_class];
        match class {
            "restart" | "isolated" => {
                let (Some(h), Ok(ps), Ok(ns)) = (
                    hour(f[c_pt]),
                    f[c_ps].parse::<u64>(),
                    f[c_ns].parse::<u64>(),
                ) else {
                    continue;
                };
                emit(
                    json!({"kind": "break", "hour": hour_name(h * HOUR_MS), "mint": f[c_mint],
                    "pool": f[c_pool], "prevSlot": ps, "nextSlot": ns, "prevSig": f[c_pg],
                    "nextSig": f[c_ng], "prevMs": iso_ms(f[c_pt]), "class": class,
                    "reserveDiff": c_rd.and_then(|c| f[c].parse::<f64>().ok())}),
                )?;
            }
            "dropped_slot" => {
                let dropped: BTreeSet<u64> = f[c_drop]
                    .split_whitespace()
                    .filter_map(|s| s.parse().ok())
                    .collect();
                for (t, s, g) in [(c_pt, c_ps, c_pg), (c_nt, c_ns, c_ng)] {
                    if let (Some(h), Ok(slot)) = (hour(f[t]), f[s].parse::<u64>())
                        && dropped.contains(&slot)
                    {
                        relanded
                            .entry((h, slot))
                            .or_default()
                            .insert(f[g].to_owned());
                    }
                }
            }
            "missed_block" if summary.is_none() => {
                for s in f[c_drop].split_whitespace().filter_map(|s| s.parse().ok()) {
                    missed.entry(s).or_insert(None);
                }
            }
            _ => {}
        }
        *counts.entry(class.to_owned()).or_default() += 1;
    }
    for ((h, slot), sigs) in relanded {
        emit(
            json!({"kind": "relanded", "hour": hour_name(h * HOUR_MS), "skippedSlot": slot,
            "signatures": sigs}),
        )?;
    }
    if let Some(s) = summary {
        let v: Value = serde_json::from_str(s)?;
        for b in v["missed_blocks"]
            .as_array()
            .context("summary missed_blocks")?
        {
            let slot = b["slot"].as_u64().context("missed block slot")?;
            missed.insert(slot, b["time_utc"].as_str().and_then(iso_ms));
        }
    }
    for (slot, ms) in missed {
        let mut c = json!({"kind": "missedBlock", "slot": slot});
        if let Some(ms) = ms {
            c["hour"] = hour_name(ms.div_euclid(HOUR_MS) * HOUR_MS).into();
        }
        emit(c)?;
    }
    Ok(counts)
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
    let mut want = Want {
        sample_every: every,
        sample_max: n,
        ..Default::default()
    };
    // Read twice: the samples, then the rows of their pools and quotes.
    let first = arch
        .load(hour, &want)?
        .context("archive of the hour not published")?;
    let samples = first.samples.clone();
    drop(first);
    for (r, _) in &samples {
        want.pools
            .insert(r["poolId"].as_str().unwrap_or("").to_owned());
        if let Some(q) = r["quoteMint"].as_str().filter(|q| *q != WSOL) {
            want.quotes.insert(q.to_owned());
        }
    }
    want.sample_every = 0;
    let h = arch.load(hour, &want)?.context("archive of the hour")?;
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
            let ts = h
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
            let mut template = |p: &str, _: &str| (p == pool).then(|| prev.clone());
            let (rows, _) = rows_from_tx(&tx, &at, &mut template)?;
            let Some(mut row) = rows.into_iter().find(|r| r["poolId"] == pool.as_str()) else {
                return Ok(None);
            };
            // As phase 2 does, the row itself left out.
            let q = row["quoteMint"].as_str().unwrap_or("").to_owned();
            refresh(
                &mut row,
                h.pool_row(&pool, ts, Some(&sig)),
                h.quote_fields(&q, ts).map(|x| &x.1),
                h.sol_usd_at(ts).map(|x| x.1),
            );
            Ok(Some(row))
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
pub(super) mod tests {
    use super::*;

    const FIX: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/bin/history2/testdata/chain-backfill"
    );

    fn fixture(name: &str) -> std::path::PathBuf {
        Path::new(FIX).join(name)
    }

    fn calls() -> Calls {
        Calls::open(&[&fixture("rpc.jsonl.zst")], None, None, None).unwrap()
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
            let mut template = |q: &str, _: &str| (q == pool).then(|| t.clone());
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

    fn opts() -> Opts {
        Opts {
            block_rows: 4,
            max_block_rows: MAX_BLOCK_ROWS,
            level: 1,
            sig_bytes: SIG,
            workers: 1,
            hours: usize::MAX,
        }
    }

    /// Seals `rows` (raw provider rows, numbered from 1) as hour `hour`.
    fn store_hour(d: &Path, hour: i64, rows: &[Value]) -> Result<()> {
        let stored: Vec<Value> = rows
            .iter()
            .enumerate()
            .filter_map(|(i, r)| project_archive(i as u64 + 1, r.clone()).unwrap())
            .collect();
        let (db, dict, mut persisted) = open_rw(d)?;
        let r = seal_hour(
            d,
            &hour_name(hour * HOUR_MS),
            "archive".into(),
            None,
            &opts(),
            &dict,
            &mut |emit| {
                for row in &stored {
                    emit(row.clone())?;
                }
                Ok(())
            },
        )?;
        append_hour(d, &db, &dict, &mut persisted, &r)?;
        Ok(())
    }

    const BREAK_POOL: &str = "GkJyDHcMr4hpnyFzC4pGyj6U2R8viaUuKZyK29Ah9hm8";
    const BREAK_PREV: &str =
        "ibLCbwexMTEw6zNw6A5jkyxTWP88yj2NqnKkugQP28ezaGX63rYWMs5QqcAcYmVZTmG64dcatEv6FJAoGB5dJSL";
    const BREAK_NEXT: &str =
        "3oe62ynYD3zWssPfEn33DfRy4fRmjpzooZhB8iuxQ4gcXUuPbcPMPYc4ztyiPekjzGh8E8GS4i6sgn1nRsgFHXMF";
    const BREAK_FOUND: &str =
        "5zF2Livu4CYPfNdVCKAQHVSQY5xmU1tmYjz2yjRppQYLJeQcyFky8inH2Qj6VSHz5F7sSayTMXq6PufxMU6MC8An";

    fn break_candidate(hour: &str) -> Value {
        json!({"kind": "break", "hour": hour,
            "mint": "11X75aTURtQ7o5VQLnPmSnHJVJr24Q5A3E3CTeCpump", "pool": BREAK_POOL,
            "prevSlot": 472173938, "nextSlot": 472177283, "prevSig": BREAK_PREV, "nextSig": BREAK_NEXT})
    }

    fn run_args<'a>(d: &'a str, cands: &'a str, fixtures: &'a str, files: &'a str) -> Vec<&'a str> {
        vec![
            "chain-backfill",
            d,
            "--candidates",
            cands,
            "--offline",
            "--fixtures",
            fixtures,
            "--archive-files",
            files,
            "--archive-cache-gb",
            "0",
        ]
    }

    /// The first trade of a cold mint, swallowed by the provider restart of
    /// 2026-11-21 14:44:57: found between the two rows of the pool (never
    /// one of them), built, written to its block's hour once, that hour
    /// asked to be sealed again once (a rerun adds and asks nothing).
    #[test]
    fn a_break_finds_the_missing_trade_between_two_rows() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        // The recorded answer, with the two bounding rows added: a node
        // that returns them must not duplicate them.
        let rpc = zstd::stream::decode_all(&fs::read(fixture("rpc.jsonl.zst"))?[..])?;
        let mut lines: Vec<Value> = rpc
            .split(|b| *b == b'\n')
            .filter(|l| !l.is_empty())
            .map(|l| serde_json::from_slice(l).unwrap())
            .collect();
        for l in &mut lines {
            if l["k"]
                .as_str()
                .unwrap()
                .starts_with("getSignaturesForAddress")
                && let Some(a) = l["r"].as_array_mut()
            {
                a.insert(
                    0,
                    json!({"signature": BREAK_NEXT, "slot": 472177283, "err": null}),
                );
                a.push(json!({"signature": BREAK_PREV, "slot": 472173938, "err": null}));
            }
        }
        let fixtures = d.join("rpc.jsonl");
        write_lines(&fixtures, &lines);
        let cands = d.join("candidates.jsonl");
        // The candidate's hour (the first row's) is not the found trade's.
        write_lines(&cands, &[break_candidate("2026-11-21-13")]);
        let files = format!(
            "2026-11-21-14={}",
            fixture("archive-2026-11-21-14.jsonl.zst").display()
        );
        let (ds, cs, fs_) = (
            d.to_str().unwrap(),
            cands.to_str().unwrap(),
            fixtures.to_str().unwrap(),
        );
        let a = args(&run_args(ds, cs, fs_, &files));
        run(d, &a)?;
        let (rows, sha) = read_patch(d, "2026-11-21-14")?.expect("patch");
        assert_eq!(rows.len(), 1);
        let r = &rows[0];
        assert_eq!(r["signature"], BREAK_FOUND);
        assert_eq!(r["action"], "buy");
        // The tokens the curve's virtual reserve chain misses.
        assert_eq!(r["tokenAmount"], json!(144268.54937));
        assert_eq!(r["block"], 472177190);
        // `transactionIndex` of the signature list (no `txIndex` field
        // before 2026-11-25).
        assert!(r.get("txIndex").is_none());
        let j = fs::read_to_string(d.join(WORK_DIR).join("found.jsonl"))?;
        assert!(j.contains("\"tx_index\":27"), "{j}");
        assert_eq!(r[REPAIRED_FROM], REPAIRED_CHAIN);
        // Not stored yet: asked anyway (the writer waits for the hour).
        let req = fs::read_to_string(d.join("live/repair_requests"))?;
        assert_eq!(
            req,
            format!("{} {REQUEST_TAG}{}\n", hour_id("2026-11-21-14")?, &sha[..8])
        );
        let projected = patch_rows(&rows, 10)?;
        assert_eq!(projected[0]["_archiveLine"], 11);
        // Resumable: the candidate is done, the transaction applied.
        run(d, &a)?;
        assert_eq!(read_patch(d, "2026-11-21-14")?.unwrap().1, sha);
        assert_eq!(fs::read_to_string(d.join("live/repair_requests"))?, req);
        Ok(())
    }

    /// A block the provider never sent: its Pump trades are built (the
    /// template from the archive's rows of the pool, the store having none),
    /// a vote or failed transaction gives nothing.
    #[test]
    fn a_missed_block_gives_its_trades() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let mut calls = calls();
        let mut tx = calls.transaction(BREAK_FOUND)?.unwrap();
        let slot = tx["slot"].as_u64().unwrap();
        let o = tx.as_object_mut().unwrap();
        o.remove("slot");
        o.remove("blockTime");
        let mut failed = tx.clone();
        failed["meta"]["err"] = json!({"InstructionError": [0, "Custom"]});
        failed["transaction"]["signatures"][0] = bs58::encode([3u8; 64]).into_string().into();
        let params = json!([slot, {"encoding": "json", "transactionDetails": "full",
            "rewards": false, "maxSupportedTransactionVersion": 1, "commitment": "finalized"}]);
        let fixtures = d.join("rpc.jsonl");
        write_lines(
            &fixtures,
            &[json!({"k": format!("getBlock {params}"),
                "r": {"blockTime": 1795272302, "transactions": [failed, tx]}})],
        );
        let cands = d.join("candidates.jsonl");
        write_lines(&cands, &[json!({"kind": "missedBlock", "slot": slot})]);
        let files = format!(
            "2026-11-21-14={}",
            fixture("archive-2026-11-21-14.jsonl.zst").display()
        );
        let (ds, cs, fs_) = (
            d.to_str().unwrap(),
            cands.to_str().unwrap(),
            fixtures.to_str().unwrap(),
        );
        run(d, &args(&run_args(ds, cs, fs_, &files)))?;
        let (rows, _) = read_patch(d, "2026-11-21-14")?.expect("patch");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["signature"], BREAK_FOUND);
        assert_eq!(rows[0]["tokenAmount"], json!(144268.54937));
        Ok(())
    }

    /// A busy pool whose search does not finish within `--max-pages` is
    /// noted and not marked done.
    #[test]
    fn an_unfinished_search_is_not_done() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let page: Vec<Value> = (0..1000u32)
            .map(|i| {
                json!({"signature": bs58::encode([(i % 250) as u8 + 1; 64]).into_string(),
                "slot": 472177200, "err": "x"})
            })
            .collect();
        let k = format!(
            "getSignaturesForAddress {}",
            json!([BREAK_POOL, {"before": BREAK_NEXT, "commitment": "finalized", "limit": 1000, "until": BREAK_PREV}])
        );
        let fixtures = d.join("rpc.jsonl");
        write_lines(&fixtures, &[json!({"k": k, "r": page})]);
        let cands = d.join("candidates.jsonl");
        write_lines(&cands, &[break_candidate("2026-11-21-13")]);
        let (ds, cs, fs_) = (
            d.to_str().unwrap(),
            cands.to_str().unwrap(),
            fixtures.to_str().unwrap(),
        );
        let mut v = run_args(ds, cs, fs_, "");
        v.extend(["--max-pages", "1", "--collect-only"]);
        run(d, &args(&v))?;
        let j = fs::read_to_string(d.join(WORK_DIR).join("found.jsonl"))?;
        assert!(!j.contains("\"done\""), "{j}");
        Ok(())
    }

    /// A phantom row of a skipped slot whose transaction landed later: the
    /// landed copy is added (template: the phantom row, from the store);
    /// the stored hour is asked to be sealed again, and the import of its
    /// patch answers that request. A copy the provider did send, a
    /// transaction that never landed or failed add nothing.
    #[test]
    fn a_relanded_transaction_is_added_and_its_hour_sealed_again() -> Result<()> {
        let case = cases()
            .into_iter()
            .find(|c| c["case"] == "real pump-sol buy")
            .unwrap();
        let p = case["provider"].clone();
        let sig = p["signature"].as_str().unwrap().to_owned();
        let slot = case["placed"]["slot"].as_u64().unwrap();
        let ts = p["timestamp"].as_i64().unwrap();
        let hour = ts.div_euclid(HOUR_MS);
        let name = hour_name(hour * HOUR_MS);
        for sent_after_all in [false, true] {
            let dir = tempfile::tempdir()?;
            let d = dir.path();
            fs::create_dir_all(d.join("live"))?;
            let mut phantom = p.clone();
            phantom["block"] = (slot - 3).into();
            phantom.as_object_mut().unwrap().remove("txIndex");
            let mut other = case["template"].clone();
            other["block"] = slot.into();
            other["timestamp"] = (ts + 5).into();
            other["txIndex"] = case["placed"]["txIndex"].clone();
            other["signature"] = bs58::encode([7u8; 64]).into_string().into();
            let mut archive_rows = vec![phantom.clone(), other.clone()];
            if sent_after_all {
                archive_rows.push(p.clone());
            }
            let archive = d.join("archive.jsonl");
            write_lines(&archive, &archive_rows);
            store_hour(d, hour, &[phantom.clone(), other.clone()])?;
            let cands = d.join("candidates.jsonl");
            write_lines(
                &cands,
                &[
                    json!({"kind": "relanded", "hour": name, "skippedSlot": slot - 3,
                    "signatures": [sig]}),
                ],
            );
            let files = format!("{name}={}", archive.display());
            let fixtures = fixture("rpc.jsonl.zst");
            let (ds, cs, fs_) = (
                d.to_str().unwrap(),
                cands.to_str().unwrap(),
                fixtures.to_str().unwrap(),
            );
            let base = run_args(ds, cs, fs_, &files);
            // A dry run writes nothing.
            let mut dry = base.clone();
            dry.push("--dry-run");
            run(d, &args(&dry))?;
            assert!(read_patch(d, &name)?.is_none());
            run(d, &args(&base))?;
            if sent_after_all {
                assert!(read_patch(d, &name)?.is_none());
                continue;
            }
            let (rows, sha) = read_patch(d, &name)?.expect("patch");
            assert_eq!(rows.len(), 1);
            let built = &rows[0];
            assert_eq!(built["block"], slot);
            // Timestamp: the nearest row of the landing block.
            assert_eq!(built["timestamp"], ts + 5);
            let mut want = p.clone();
            want["timestamp"] = (ts + 5).into();
            let diff = differences(&want, built);
            // The store's rows hold no names (`tokens.t2` does).
            assert!(
                diff.iter().all(|k| LOOSE.contains(&k.as_str())
                    || ["name", "symbol", "uri"].contains(&k.as_str())),
                "{diff:?}"
            );
            let req = fs::read_to_string(d.join("live/repair_requests"))?;
            assert_eq!(req, format!("{hour} {REQUEST_TAG}{}\n", &sha[..8]));
            let db = token_history::index_file::open_write(d)?;
            // A seal that imported another patch does not answer it.
            record_archive_coverage(d, &db, hour, Some("0123456789abcdef"))?;
            assert!(
                fs::read_to_string(d.join("live/repaired"))
                    .unwrap_or_default()
                    .is_empty()
            );
            record_archive_coverage(d, &db, hour, Some(&sha))?;
            let done = repair_keys(&fs::read_to_string(d.join("live/repaired"))?);
            assert_eq!(done, repair_keys(&req));
        }
        Ok(())
    }

    /// A relanded slot whose signatures were dropped from the store: its
    /// phantom rows come from the hour's archive. Not published yet, or
    /// published without a row at the slot, the candidate is not done (it
    /// waits or fails, tried again); once the archive has the phantom, its
    /// transaction is found and the candidate done.
    #[test]
    fn a_relanded_slot_without_signatures_waits_for_its_archive() -> Result<()> {
        let case = cases()
            .into_iter()
            .find(|c| c["case"] == "real pump-sol buy")
            .unwrap();
        let p = case["provider"].clone();
        let slot = case["placed"]["slot"].as_u64().unwrap();
        let hour = p["timestamp"].as_i64().unwrap().div_euclid(HOUR_MS);
        let name = hour_name(hour * HOUR_MS);
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        fs::create_dir_all(d.join("live"))?;
        let mut phantom = p.clone();
        phantom["block"] = (slot - 3).into();
        phantom.as_object_mut().unwrap().remove("txIndex");
        let mut other = case["template"].clone();
        other["block"] = slot.into();
        other["signature"] = bs58::encode([7u8; 64]).into_string().into();
        let cands = d.join("candidates.jsonl");
        write_lines(
            &cands,
            &[json!({"kind": "relanded", "hour": name, "skippedSlot": slot - 3})],
        );
        let fixtures = fixture("rpc.jsonl.zst");
        let (ds, cs, fs_) = (
            d.to_str().unwrap(),
            cands.to_str().unwrap(),
            fixtures.to_str().unwrap(),
        );
        let journal = || fs::read_to_string(d.join(WORK_DIR).join("found.jsonl")).unwrap();
        // Not published (offline, no local copy).
        let mut v = run_args(ds, cs, fs_, "");
        v.push("--collect-only");
        run(d, &args(&v))?;
        assert!(!journal().contains("\"done\""), "{}", journal());
        // Published without a row at the slot.
        let archive = d.join("archive.jsonl");
        write_lines(&archive, std::slice::from_ref(&other));
        let files = format!("{name}={}", archive.display());
        let mut v = run_args(ds, cs, fs_, &files);
        v.push("--collect-only");
        run(d, &args(&v))?;
        assert!(!journal().contains("\"done\""), "{}", journal());
        // With its phantom.
        write_lines(&archive, &[phantom, other]);
        run(d, &args(&v))?;
        let j = journal();
        assert!(j.contains("\"done\"") && j.contains("\"found\""), "{j}");
        Ok(())
    }

    #[test]
    fn expired_and_failed_relanded_transactions_add_nothing() -> Result<()> {
        let case = &cases()[0];
        let tx_key = |s: &str| {
            format!(
                "getTransaction {}",
                json!([s, {"encoding": "json", "maxSupportedTransactionVersion": 1, "commitment": "finalized"}])
            )
        };
        let sig = case["provider"]["signature"].as_str().unwrap();
        let mut calls = calls();
        let mut failed = calls.transaction(sig)?.unwrap();
        failed["meta"]["err"] = json!({"InstructionError": [0, "Custom"]});
        let dir = tempfile::tempdir()?;
        let f = dir.path().join("rpc.jsonl");
        let (expired, bad) = (
            bs58::encode([1u8; 64]).into_string(),
            bs58::encode([2u8; 64]).into_string(),
        );
        write_lines(
            &f,
            &[
                json!({"k": tx_key(&expired), "r": null}),
                json!({"k": tx_key(&bad), "r": failed}),
            ],
        );
        let mut calls = Calls::open(&[&f], None, None, None)?;
        let mut t = Templates::open(dir.path());
        let slot = case["placed"]["slot"].as_u64().unwrap();
        let o = collect_relanded(&mut calls, &mut t, "k", 0, slot - 3, &[expired, bad], &[])?;
        assert!(o.found.is_empty() && o.complete);
        let n = serde_json::to_string(&o.notes)?;
        assert!(
            n.contains("expired") && n.contains("failed on chain"),
            "{n}"
        );
        Ok(())
    }

    /// The landing slot may be before the skipped one (a fork whose
    /// abandoned block was built on an earlier parent), within the window;
    /// the skipped slot itself (the row was final) or too far is refused.
    #[test]
    fn relanded_window_takes_an_earlier_landing_slot() -> Result<()> {
        let case = &cases()[0];
        let sig = case["provider"]["signature"].as_str().unwrap().to_owned();
        let slot = case["placed"]["slot"].as_u64().unwrap();
        let hour = case["provider"]["timestamp"]
            .as_i64()
            .unwrap()
            .div_euclid(HOUR_MS);
        let dir = tempfile::tempdir()?;
        for (skipped, found) in [
            (slot - 3, true),
            (slot + 3, true),
            (slot, false),
            (slot + MAX_RELAND_SLOTS + 1, false),
        ] {
            let mut phantom = case["provider"].clone();
            phantom["block"] = skipped.into();
            let mut t = Templates::open(dir.path());
            let o = collect_relanded(
                &mut calls(),
                &mut t,
                "k",
                hour,
                skipped,
                std::slice::from_ref(&sig),
                &[phantom],
            )?;
            assert_eq!(o.found.len(), usize::from(found), "skipped {skipped}");
            if found {
                assert_eq!(o.found[0].slot, slot);
            } else {
                assert!(serde_json::to_string(&o.notes)?.contains("re-landing window"));
            }
        }
        Ok(())
    }

    /// Not a test: seals a real archive hour into a new store, as the
    /// collector's archive import does (measures, `coverage.checks`
    /// validation). `REAL_ARCHIVE=<file.jsonl.zst> REAL_STORE=<new dir>
    /// cargo test --release --bin history2 seal_real_archive -- --ignored`.
    #[test]
    #[ignore]
    fn seal_real_archive() -> Result<()> {
        let (Ok(src), Ok(out)) = (std::env::var("REAL_ARCHIVE"), std::env::var("REAL_STORE"))
        else {
            return Ok(());
        };
        let src = Path::new(&src);
        let d = Path::new(&out);
        let base = src.file_name().unwrap().to_string_lossy();
        let name = base.split('.').next().unwrap().to_owned();
        let hour = hour_id(&name)?;
        let (p, s) = cache_paths(d, &name);
        fs::create_dir_all(p.parent().unwrap())?;
        std::os::unix::fs::symlink(src.canonicalize()?, &p)?;
        let mut h = Sha256::new();
        std::io::copy(&mut File::open(src)?, &mut h)?;
        fs::write(&s, format!("{:x}", h.finalize()))?;
        let size = fs::metadata(src)?.len();
        let mut o = opts();
        o.block_rows = 2048;
        o.level = 9;
        let (_, dict, _) = open_rw(d)?;
        let r = fetch_archive_hour(d, d, hour, "local", size, &o, &dict)?;
        let (db, _, mut persisted) = open_rw(d)?;
        append_hour(d, &db, &dict, &mut persisted, &r)?;
        eprintln!("sealed {name}: {} rows", r.rows);
        Ok(())
    }

    /// An archive import with a patch: archive rows, then the patch rows
    /// numbered after the archive's last line, the marker kept in the
    /// stored rows, the cached copy used (no download) and consumed. A bad
    /// patch is left out, the hour imported all the same.
    #[test]
    fn fetch_archive_hour_reads_the_patch_after_the_archive() -> Result<()> {
        let case = &cases()[0];
        let mut patch_row = case["provider"].clone();
        patch_row[REPAIRED_FROM] = REPAIRED_CHAIN.into();
        let hour = patch_row["timestamp"].as_i64().unwrap().div_euclid(HOUR_MS);
        let name = hour_name(hour * HOUR_MS);
        for bad in [false, true] {
            let dir = tempfile::tempdir()?;
            let d = dir.path();
            let (added, refused, sha) = merge_patch(d, &name, std::slice::from_ref(&patch_row))?;
            assert_eq!((added, refused.len()), (1, 0));
            // Merged by (signature, poolId): nothing twice.
            assert_eq!(merge_patch(d, &name, &[patch_row.clone()])?.0, 0);
            if bad {
                let mut b = patch_row.clone();
                b.as_object_mut().unwrap().remove(REPAIRED_FROM);
                fs::write(patch_path(d, &name), format!("{b}\n"))?;
                assert!(read_patch(d, &name).is_err());
            }
            // The archive: four lines, two rows, one of them the phantom of
            // the patch's transaction (same signature and pool, another
            // block): left out when the patch is imported.
            let mut phantom = case["provider"].clone();
            phantom["block"] = (phantom["block"].as_u64().unwrap() - 3).into();
            let raw = format!(
                "{}\n\n{}\n{phantom}\n",
                case["template"],
                json!({"action": "transfer"})
            );
            let (p, s) = cache_paths(d, &name);
            fs::create_dir_all(p.parent().unwrap())?;
            let z = zstd::stream::encode_all(raw.as_bytes(), 3)?;
            fs::write(&p, &z)?;
            fs::write(&s, format!("{:x}", Sha256::digest(&z)))?;
            let (_, dict, _) = open_rw(d)?;
            let r = fetch_archive_hour(d, d, hour, "no-download", z.len() as u64, &opts(), &dict)?;
            assert!(!p.exists(), "the cached copy is consumed");
            assert_eq!(r.chain_patch.is_some(), !bad);
            assert_eq!(r.rows, 2);
            if !bad {
                assert_eq!(r.chain_patch.as_deref(), Some(sha.as_str()));
                let (db2, _, mut persisted) = open_rw(d)?;
                append_hour(d, &db2, &dict, &mut persisted, &r)?;
                let mut s = Store::open(d)?;
                let mut stored = Vec::new();
                for b in 0..r.blocks.len() as u32 {
                    stored.extend(s.block(hour, b)?.1.iter().cloned());
                }
                let rep: Vec<&Value> = stored
                    .iter()
                    .filter(|r| r[REPAIRED_FROM] == REPAIRED_CHAIN)
                    .collect();
                assert_eq!(rep.len(), 1);
                assert_eq!(rep[0]["_archiveLine"], 5);
                assert!(!stored.iter().any(|r| r["block"] == phantom["block"]));
            }
        }
        // Rows no import would take are refused at the merge.
        let dir = tempfile::tempdir()?;
        let mut other = patch_row.clone();
        other["pool"] = "raydium".into();
        let (added, refused, _) = merge_patch(dir.path(), &name, &[other])?;
        assert_eq!((added, refused.len()), (0, 1));
        Ok(())
    }

    /// The provider sent a transaction twice, the phantom of a skipped slot
    /// and the copy that landed in another slot (same signature and pools):
    /// the import keeps both (`order-hours` flags the phantom
    /// `notFinalized`), each under its own `tx.id`, in either line order.
    /// One transaction over two pools at one block shares one `tx.id`.
    #[test]
    fn a_provider_phantom_and_its_relanded_copy_get_their_own_tx_ids() -> Result<()> {
        let case = &cases()[0];
        let base = case["provider"].clone();
        let hour = base["timestamp"].as_i64().unwrap().div_euclid(HOUR_MS);
        let name = hour_name(hour * HOUR_MS);
        let slot = base["block"].as_u64().unwrap();
        let row = |sig: u8, pool: &str, block: u64| {
            let mut r = base.clone();
            r["signature"] = bs58::encode([sig; 64]).into_string().into();
            r["poolId"] = pool.into();
            r["block"] = block.into();
            r
        };
        let (p1, p2) = (
            base["poolId"].as_str().unwrap().to_owned(),
            bs58::encode([7u8; 32]).into_string(),
        );
        let lines = [
            // Signature 1 over two pools: phantoms at slot - 80, copies at
            // slot (the copy of pool 2 before its phantom).
            row(1, &p1, slot - 80),
            row(1, &p2, slot),
            row(1, &p2, slot - 80),
            row(1, &p1, slot),
            // Signature 2: one transaction over two pools, one block.
            row(2, &p1, slot),
            row(2, &p2, slot),
            // Signature 3: a phantom whose copy is in the next hour.
            row(3, &p1, slot - 80),
        ];
        let raw: String = lines.iter().map(|l| format!("{l}\n")).collect();
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (p, sh) = cache_paths(d, &name);
        fs::create_dir_all(p.parent().unwrap())?;
        let z = zstd::stream::encode_all(raw.as_bytes(), 3)?;
        fs::write(&p, &z)?;
        fs::write(&sh, format!("{:x}", Sha256::digest(&z)))?;
        let (db, dict, mut persisted) = open_rw(d)?;
        let r = fetch_archive_hour(d, d, hour, "no-download", z.len() as u64, &opts(), &dict)?;
        assert_eq!(r.rows, 7);
        append_hour(d, &db, &dict, &mut persisted, &r)?;
        let mut s = Store::open(d)?;
        let mut stored = Vec::new();
        for b in 0..r.blocks.len() as u32 {
            let (start, rows) = s.block(hour, b)?;
            for (k, v) in rows.iter().enumerate() {
                stored.push((start as usize + k, v.clone()));
            }
        }
        let row_now = token_history::thp2::hour_row(&s.db, hour)?.unwrap();
        let txs = token_history::tx::TxFile::current(d, &row_now)?
            .context("tx.t2")?
            .all()?;
        // (archive line, block, tx.id) by signature byte.
        let of = |sig: u8| -> Vec<(u64, u64, u32)> {
            let want = bs58::encode([sig; 64]).into_string();
            let mut v: Vec<(u64, u64, u32)> = stored
                .iter()
                .filter(|(_, r)| r["signature"] == want.as_str())
                .map(|(n, r)| {
                    let line = r["_archiveLine"].as_u64().unwrap();
                    (line, r["block"].as_u64().unwrap(), txs[*n].id(line))
                })
                .collect();
            v.sort();
            v
        };
        assert_eq!(
            of(1),
            [
                (1, slot - 80, 1),
                (2, slot, 2),
                (3, slot - 80, 1),
                (4, slot, 2)
            ]
        );
        assert_eq!(of(2), [(5, slot, 5), (6, slot, 5)]);
        assert_eq!(of(3), [(7, slot - 80, 7)]);
        Ok(())
    }

    /// The writer's view of requests: plain and chain ones parse, a torn
    /// or foreign tag is never acted on, a chain request of an hour not
    /// stored waits (or is done past the retention), and a seal answers the
    /// gap requests and the chain request of the patch it imported only.
    #[test]
    fn requests_of_both_kinds_are_answered_by_the_right_seal() -> Result<()> {
        let k = repair_keys("12\n12 chain:abcd1234\n  13 \nbad\n12\n14 chai");
        assert_eq!(
            k,
            [
                (12, String::new()),
                (12, "chain:abcd1234".into()),
                (13, String::new()),
                (14, "chai".into())
            ]
            .into()
        );
        assert!(valid_tag("") && valid_tag("chain:abcd1234"));
        assert!(!valid_tag("chai") && !valid_tag("chain:xyz") && !valid_tag("chain:abcd12345"));
        assert!(answered("", None, None));
        assert!(answered(
            "chain:abcd1234",
            Some("abcd1234ff"),
            Some("abcd1234ff")
        ));
        // Patch written after the import read it: kept.
        assert!(!answered(
            "chain:abcd1234",
            Some("00000000ff"),
            Some("abcd1234ff")
        ));
        // A stale request (the patch grew since): answered.
        assert!(answered(
            "chain:abcd1234",
            Some("00000000ff"),
            Some("00000000ff")
        ));
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        fs::create_dir_all(d.join("live"))?;
        // A torn last line is ended before the next one.
        fs::write(d.join("live/repair_requests"), "5\n6 cha")?;
        append_lines(
            &d.join("live/repair_requests"),
            &["7 chain:00000000".into()],
        )?;
        assert_eq!(
            fs::read_to_string(d.join("live/repair_requests"))?,
            "5\n6 cha\n7 chain:00000000\n"
        );
        let (db, _, _) = open_rw(d)?;
        let now = now_ms().div_euclid(HOUR_MS);
        assert!(chain_gate(d, &db, now - 2, "")?);
        assert!(!chain_gate(d, &db, now - 2, "chain:00000000")?);
        assert!(
            fs::read_to_string(d.join("live/repaired"))
                .unwrap_or_default()
                .is_empty()
        );
        assert!(!chain_gate(d, &db, now - 24 * 400, "chain:00000000")?);
        assert!(fs::read_to_string(d.join("live/repaired"))?.contains("chain:00000000"));
        // A patch that cannot be read now (here a directory): its chain
        // requests stay open, the gap ones are answered.
        let h = now - 3;
        let name = hour_name(h * HOUR_MS);
        fs::create_dir_all(patch_path(d, &name))?;
        assert!(read_patch(d, &name).is_err_and(|e| !is_invalid(&e)));
        append_lines(
            &d.join("live/repair_requests"),
            &[format!("{h}"), format!("{h} chain:11111111")],
        )?;
        record_archive_coverage(d, &db, h, None)?;
        let done = repair_keys(&fs::read_to_string(d.join("live/repaired"))?);
        assert!(done.contains(&(h, String::new())));
        assert!(!done.contains(&(h, "chain:11111111".into())));
        Ok(())
    }

    #[test]
    fn stale_archive_copies_are_swept_and_every_patch_is_asked_once() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let c = d.join(ARCHIVE_CACHE);
        fs::create_dir_all(&c)?;
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(4 * 86_400);
        let recent = hour_name((now_ms().div_euclid(HOUR_MS) - 2) * HOUR_MS);
        for (n, aged) in [
            (format!("{recent}.jsonl.zst"), false),
            (format!("{recent}.sha256"), false),
            (format!("{recent}.jsonl.part77"), true),
            ("2026-11-01-00.jsonl.zst".to_owned(), true),
        ] {
            let p = c.join(&n);
            fs::write(&p, b"x")?;
            if aged {
                File::options().write(true).open(&p)?.set_modified(old)?;
            }
        }
        assert_eq!(sweep_archive_cache(d, ARCHIVE_CACHE_KEEP_MS), 2);
        let left: BTreeSet<String> = fs::read_dir(&c)?
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(left.len(), 2);
        // Two patches, one already asked: the other is asked, once.
        let case = &cases()[0];
        let mut row = case["provider"].clone();
        row[REPAIRED_FROM] = REPAIRED_CHAIN.into();
        fs::create_dir_all(d.join("live"))?;
        let (_, _, sha) = merge_patch(d, "2026-11-27-10", std::slice::from_ref(&row))?;
        merge_patch(d, "2026-11-27-11", &[row])?;
        request_reseal(d, hour_id("2026-11-27-10")?, &sha)?;
        assert_eq!(request_all_patches(d, 0)?, 1);
        assert_eq!(request_all_patches(d, 0)?, 0);
        assert_eq!(
            repair_keys(&fs::read_to_string(d.join("live/repair_requests"))?).len(),
            2
        );
        Ok(())
    }

    /// A transaction whose pool has no template row anywhere is not
    /// applied: the next run tries it again.
    #[test]
    fn a_transaction_without_template_is_tried_again() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let cands = d.join("candidates.jsonl");
        write_lines(&cands, &[break_candidate("2026-11-21-13")]);
        // The hour's archive without any row of the pool.
        let archive = d.join("archive.jsonl");
        write_lines(
            &archive,
            &[
                json!({"pool": "pump", "action": "buy", "poolId": "other", "mint": "m",
                "block": 472177190, "timestamp": 1795272302500i64, "signature": "s"}),
            ],
        );
        let files = format!("2026-11-21-14={}", archive.display());
        let fixtures = fixture("rpc.jsonl.zst");
        let (ds, cs, fs_) = (
            d.to_str().unwrap(),
            cands.to_str().unwrap(),
            fixtures.to_str().unwrap(),
        );
        run(d, &args(&run_args(ds, cs, fs_, &files)))?;
        assert!(read_patch(d, "2026-11-21-14")?.is_none());
        let j = fs::read_to_string(d.join(WORK_DIR).join("found.jsonl"))?;
        assert!(j.contains("\"found\"") && !j.contains("\"applied\""), "{j}");
        let notes = fs::read_to_string(d.join(WORK_DIR).join("notes.jsonl"))?;
        assert!(notes.contains("no template") && notes.contains("\"run\""));
        Ok(())
    }

    /// A local RPC answering every request with `status` and `body`.
    pub(in super::super) fn server(status: u16, body: &'static str) -> String {
        use std::io::{Read, Write};
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://127.0.0.1:{}", l.local_addr().unwrap().port());
        std::thread::spawn(move || {
            for c in l.incoming() {
                let Ok(mut c) = c else { continue };
                let mut buf = [0u8; 65536];
                let _ = c.read(&mut buf);
                let _ = write!(
                    c,
                    "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        url
    }

    #[test]
    fn rpc_errors_retry_only_what_can_pass() -> Result<()> {
        let ok = server(200, r#"{"jsonrpc":"2.0","id":1,"result":42}"#);
        let busy = server(429, "{}");
        let denied = server(401, "{}");
        let skipped = server(
            200,
            r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32007,"message":"skipped"}}"#,
        );
        let missing = server(
            200,
            r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32009,"message":"missing in long-term storage"}}"#,
        );
        let ms = Duration::from_millis(1);
        // Overloaded: the next URL answers.
        let mut r = Rpc::new(vec![busy.clone(), ok.clone()], ms)?;
        assert_eq!(r.call("getSlot", &json!([]), false)?, json!(42));
        // A refusal is not retried for minutes: it fails at once.
        let mut r = Rpc::new(vec![denied, ok], ms)?;
        let t = Instant::now();
        assert!(
            r.call("getSlot", &json!([]), false)
                .unwrap_err()
                .to_string()
                .contains("401")
        );
        assert!(t.elapsed() < Duration::from_secs(1));
        // Skipped everywhere: none; missing somewhere: an error.
        let mut r = Rpc::new(vec![skipped.clone(), skipped.clone()], ms)?;
        assert!(r.call("getBlock", &json!([1]), true)?.is_null());
        let mut r = Rpc::new(vec![skipped, missing], ms)?;
        assert!(r.call("getBlock", &json!([1]), true).is_err());
        Ok(())
    }

    /// Passing causes are told by their type, not their words.
    #[test]
    fn passing_errors_are_typed() -> Result<()> {
        let io = |k| anyhow::Error::from(std::io::Error::from(k)).context("read");
        assert!(is_passing(
            &anyhow::Error::from(RpcDown("x".into())).context("a")
        ));
        assert!(is_passing(&anyhow::Error::from(
            ureq::Error::ConnectionFailed
        )));
        assert!(is_passing(&anyhow::Error::from(ureq::Error::StatusCode(
            503
        ))));
        assert!(!is_passing(&anyhow::Error::from(ureq::Error::StatusCode(
            404
        ))));
        assert!(is_passing(&io(std::io::ErrorKind::ConnectionReset)));
        assert!(is_passing(&io(std::io::ErrorKind::TimedOut)));
        assert!(!is_passing(&io(std::io::ErrorKind::NotFound)));
        // Words alone no longer pass.
        assert!(!is_passing(&anyhow::anyhow!(
            "Connection of pool X: HTTP 500 timed out"
        )));
        // A refused key: denied, never passing.
        let denied = Rpc::new(vec![server(403, "{}")], Duration::from_millis(1))?
            .call("getSlot", &json!([]), false)
            .unwrap_err();
        assert!(is_denied(&denied) && !is_passing(&denied));
        let busy = Rpc::new(vec![server(429, "{}")], Duration::from_millis(1))?
            .one(&server(503, "{}"), &json!({}))
            .unwrap_err();
        assert!(is_passing(&busy));
        Ok(())
    }

    #[test]
    fn a_work_directory_under_tmp_is_refused() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        assert!(check_work(d, &d.join("tmp/chain-backfill")).is_err());
        assert!(check_work(d, &d.join("tmp/../tmp/x/y")).is_err());
        assert!(check_work(d, &d.join(WORK_DIR)).is_ok());
        check_owner(d)?;
        Ok(())
    }

    #[test]
    fn candidates_parse_and_refuse_bad_lines() {
        assert!(
            parse_candidate(&json!({"kind": "relanded", "hour": "2026-11-27-10",
            "skippedSlot": 5, "signatures": ["a"]}))
            .is_ok()
        );
        let mut b = break_candidate("2026-11-21-13");
        assert!(parse_candidate(&b).is_ok());
        b["prevSlot"] = 472177284.into();
        assert!(parse_candidate(&b).is_err());
        let mut b = break_candidate("2026-11-21-13");
        b.as_object_mut().unwrap().remove("prevSig");
        assert!(parse_candidate(&b).is_err());
        assert!(parse_candidate(&json!({"kind": "missedBlock", "slot": 9})).is_ok());
        assert!(parse_candidate(&json!({"kind": "other"})).is_err());
        assert!(parse_candidate(&json!({"kind": "relanded", "skippedSlot": 5})).is_err());
    }

    /// The census: restart and isolated breaks become break candidates,
    /// dropped slots relanded ones (the phantom side's signature), missed
    /// blocks one candidate per block; sign flips (nothing missing) and
    /// reorders none.
    #[test]
    fn the_census_becomes_candidates_without_sign_flips() -> Result<()> {
        let head = "mint,pool,kind,prev_time,prev_slot,prev_sig,next_time,next_slot,next_sig,missing_token_amount,reserve_diff,class,episode,dropped_slots,prev_nops,next_nops,pool_breaks,src,prev_landed_slot,next_landed_slot";
        let row = |class: &str, ps: u64, ns: u64, dropped: &str| {
            format!(
                "M,P,curve,2026-11-01T07:06:38.615Z,{ps},S{ps},2026-11-01T08:06:39.479Z,{ns},S{ns},1,1,{class},,{dropped},1,1,1,intra,,"
            )
        };
        let csv = [
            head.to_owned(),
            row("sign_flip", 1, 2, ""),
            row("reorder", 3, 4, ""),
            row("restart", 5, 6, ""),
            row("isolated", 7, 8, ""),
            row("dropped_slot", 9, 10, "9"),
            row("dropped_slot", 9, 11, "9"),
            row("missed_block", 12, 20, "13 14"),
            row("missed_block", 12, 21, "14"),
        ]
        .join("\n");
        let mut out = Vec::new();
        let counts = census_candidates(&csv, None, &mut |v| {
            out.push(v);
            Ok(())
        })?;
        assert_eq!(counts["sign_flip"], 1);
        let kinds: Vec<&str> = out.iter().map(|v| v["kind"].as_str().unwrap()).collect();
        assert_eq!(
            kinds,
            ["break", "break", "relanded", "missedBlock", "missedBlock"]
        );
        assert_eq!(out[0]["prevSig"], "S5");
        assert_eq!(out[0]["hour"], "2026-11-01-07");
        assert_eq!(
            out[0]["prevMs"],
            iso_ms("2026-11-01T07:06:38.615Z").unwrap()
        );
        assert_eq!(out[2]["signatures"], json!(["S9"]));
        assert_eq!(out[2]["skippedSlot"], 9);
        for v in &out {
            parse_candidate(v)?;
        }
        assert_eq!(iso_ms("1970-01-01T00:00:01.5Z"), Some(1500));
        Ok(())
    }

    /// The customer's transaction (slot 470342537, `getTransaction` of
    /// 2026-12-01): a buy through the router `proVF4pM…`, trader = the
    /// router's account `ARu4n5…`, the tokens on the signer `44gpho…`. The
    /// chain row's balances give the hop router → signer of the exact amount.
    #[test]
    fn a_chain_row_of_a_router_buy_gets_its_hop() -> Result<()> {
        const MINT: &str = "9qpMaJoJL9C8a4JbDLcykHDjQdd58e6VTys2RWUXpump";
        const ROUTER: &str = "ARu4n5mFdZogZAravu7CcizaojWnS6oqka37gdLT5SZn";
        const SIGNER: &str = "44gphomgwHFbjcMLdP2T8RjaDp4RaAHvFnom9cUURs63";
        const CURVE: &str = "HAJBKttyy6poGThEbqozmuJbcxJ7pWV5oGm1JxZxHkgC";
        const FEE: &str = "33zdNtc9NcA2GZtuRTvGSc8XxaABedRDrny31fGkDpWF";
        let b = |owner: &str, mint: &str, a: &str| json!({"owner": owner, "mint": mint, "uiTokenAmount": {"uiAmountString": a}});
        let meta = json!({
            "preTokenBalances": [b(FEE, WSOL, "70.655455431"),
                b(CURVE, MINT, "924347679.127377"), b(ROUTER, WSOL, "7.206470775")],
            "postTokenBalances": [b(FEE, WSOL, "70.655955431"),
                b(ROUTER, MINT, "0"), b(SIGNER, MINT, "7496793.481819"), b(SIGNER, WSOL, "0"),
                b(CURVE, MINT, "916850885.645558"), b(ROUTER, WSOL, "7.206470775")]});
        let (pre, post) = chain_balances(&meta, MINT, SIGNER, &[ROUTER]);
        assert_eq!(
            pre,
            json!({SIGNER: {}, ROUTER: {}, CURVE: {MINT: "924347679.127377"}})
        );
        assert_eq!(post[SIGNER][MINT], "7496793.481819");
        let row = json!({"signature": "3NaK99fpvPZ9nEnbxqyVWwLgBSMkgceh3d1i1RdDZpzxVCvkpMH3dLAb7z9P1iWF4AXuMnMzBvjWepARNQwAKgYk",
            "action": "buy", "pool": "pump", "poolId": CURVE, "mint": MINT, "quoteMint": WSOL,
            "txSigner": SIGNER, "decimals": 6, "block": 470342537u64, "timestamp": 1794877424000i64,
            "tokenAmount": "7496793.481819", "quoteAmount": "0.5", "poolFeeRate": 0.0125,
            "breakdown": [{"action": "buy", "trader": ROUTER, "tokenAmount": "7496793.481819", "quoteAmount": "0.5"}],
            "preBalances": pre, "postBalances": post, REPAIRED_FROM: REPAIRED_CHAIN});
        let (projected, hops) = patch_rows_hops(&[row], 100)?.remove(0);
        assert_eq!(hops.len(), 1);
        assert_eq!(
            (
                hops[0].from.as_str(),
                hops[0].to.as_str(),
                hops[0].amount.as_str()
            ),
            (ROUTER, SIGNER, "7496793.481819")
        );
        assert_eq!(
            hops[0].kind.as_deref(),
            Some(token_history::router_hops::KIND)
        );
        // The trader stays the router; the operation names the recipient;
        // the balances are not stored.
        assert_eq!(projected["breakdown"][0]["trader"], ROUTER);
        assert_eq!(projected["breakdown"][0]["recipient"], SIGNER);
        assert!(projected.get("preBalances").is_none());
        Ok(())
    }
}
