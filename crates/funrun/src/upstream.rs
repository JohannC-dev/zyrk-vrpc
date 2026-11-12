//! The services funrun calls: `token-api` (market events, price leases and
//! their event buffer) and the gateway account registry. Same routes and
//! headers as v1 (`functions-runtime/src/upstream.ts`). History reads are no
//! longer here: the sandbox serves them in-process.
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::{Fault, Kind, fault, fault_msg};
use crate::model::{PriceFactor, PriceMode};

/// Largest upstream answer accepted (v1 `maxPageBytes`).
pub const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

/// One market publication: a trade, or (with a `type`) a pool event or a
/// kind this version does not know, which no trigger matches. Unknown fields
/// are kept and delivered as is.
#[derive(Clone, Debug, PartialEq)]
pub struct MarketEvent {
    pub publish_seq: i64,
    pub raw: Value,
}

fn digits(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
}

/// `"{hour}:{line}:{op}"`: three runs of digits.
fn is_trade_id(text: &str) -> bool {
    let parts: Vec<&str> = text.split(':').collect();
    parts.len() == 3
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.len() <= 20 && p.bytes().all(|b| b.is_ascii_digit()))
}

impl MarketEvent {
    /// Checks the fields funrun relies on (`MarketEvent` schema of v1 for a
    /// trade).
    pub fn decode(raw: Value) -> Result<MarketEvent, String> {
        let object = raw.as_object().ok_or("expected an object")?;
        let publish_seq = object
            .get("publishSeq")
            .and_then(Value::as_i64)
            .filter(|n| *n >= 0)
            .ok_or("publishSeq")?;
        match object.get("type") {
            None => {}
            Some(Value::String(t)) if t == POOL_EVENT => {
                object.get("mint").and_then(Value::as_str).ok_or("mint")?;
                object.get("kind").and_then(Value::as_str).ok_or("kind")?;
                object
                    .get("order")
                    .and_then(|o| o.get("ord"))
                    .and_then(Value::as_str)
                    .filter(|ord| is_trade_id(ord))
                    .ok_or("order.ord")?;
                return Ok(MarketEvent { publish_seq, raw });
            }
            // A later kind of publication: carried, never matched.
            Some(Value::String(_)) => return Ok(MarketEvent { publish_seq, raw }),
            Some(_) => return Err("type".into()),
        }
        object.get("mint").and_then(Value::as_str).ok_or("mint")?;
        match object.get("trader") {
            Some(Value::String(_)) | Some(Value::Null) => {}
            _ => return Err("trader".into()),
        }
        let quote = object
            .get("quote")
            .and_then(Value::as_object)
            .ok_or("quote")?;
        quote
            .get("mint")
            .and_then(Value::as_str)
            .ok_or("quote.mint")?;
        digits(quote.get("raw")).ok_or("quote.raw")?;
        match object.get("cumulativeQuoteRawAfter") {
            Some(Value::Null) => {}
            v => {
                digits(v).ok_or("cumulativeQuoteRawAfter")?;
            }
        }
        object
            .get("signalEligible")
            .and_then(Value::as_bool)
            .ok_or("signalEligible")?;
        object
            .get("sinceCreationComplete")
            .and_then(Value::as_bool)
            .ok_or("sinceCreationComplete")?;
        object
            .get("order")
            .and_then(|o| o.get("ord"))
            .and_then(Value::as_str)
            .filter(|ord| is_trade_id(ord))
            .ok_or("order.ord")?;
        Ok(MarketEvent { publish_seq, raw })
    }

    /// Provider order `"{hour}:{line}:{op}"` (`order.ord` of token-api's
    /// `query::operation`, `hour` being the journal file hour): the trade id
    /// of history columns.
    pub fn trade_id(&self) -> &str {
        self.raw["order"]["ord"].as_str().unwrap_or_default()
    }

    /// The operation as guest code receives it: token-api's fields, with
    /// `id` replaced by the trade id (token-api's own `id` is a hash of it).
    pub fn operation(&self) -> Value {
        let mut operation = self.raw.clone();
        operation["id"] = Value::String(self.trade_id().to_string());
        operation
    }
    /// [`MarketEvent::operation`], without a copy.
    pub fn into_operation(self) -> Value {
        let id = self.trade_id().to_string();
        let mut operation = self.raw;
        operation["id"] = Value::String(id);
        operation
    }
    /// A trade (no `type`): what `trade` and `volume` triggers match.
    pub fn is_trade(&self) -> bool {
        self.raw.get("type").is_none()
    }
    /// The kind of a pool event (`market_flags::EVENTS` name), `None` otherwise.
    pub fn pool_kind(&self) -> Option<&str> {
        if self.raw["type"] != POOL_EVENT {
            return None;
        }
        self.raw["kind"].as_str()
    }
    pub fn mint(&self) -> &str {
        self.raw["mint"].as_str().unwrap_or_default()
    }
    pub fn trader(&self) -> Option<&str> {
        self.raw["trader"].as_str()
    }
    pub fn quote_mint(&self) -> &str {
        self.raw["quote"]["mint"].as_str().unwrap_or_default()
    }
    pub fn quote_raw(&self) -> u128 {
        self.raw["quote"]["raw"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0)
    }
    pub fn cumulative_quote_raw_after(&self) -> Option<u128> {
        self.raw["cumulativeQuoteRawAfter"]
            .as_str()
            .and_then(|s| s.parse().ok())
    }
    pub fn signal_eligible(&self) -> bool {
        self.raw["signalEligible"].as_bool().unwrap_or(false)
    }
    pub fn since_creation_complete(&self) -> bool {
        self.raw["sinceCreationComplete"].as_bool().unwrap_or(false)
    }
    /// Provider timestamp (`time.ms`).
    pub fn time_ms(&self) -> Option<i64> {
        self.raw["time"]["ms"].as_i64()
    }
    /// Reception time of the collector (`time.receivedMs`), when known.
    pub fn received_ms(&self) -> Option<i64> {
        self.raw["time"]["receivedMs"].as_i64()
    }
}

/// `type` of a pool event publication.
pub const POOL_EVENT: &str = "poolEvent";

#[derive(Clone, Debug, PartialEq)]
pub struct EventPage {
    pub head_seq: i64,
    pub oldest_seq: i64,
    pub items: Vec<MarketEvent>,
    /// `scannedSeq` of a filtered page: every publication of the filter up
    /// to it is in `items`. `None` from a token-api that does not filter.
    pub scanned_seq: Option<i64>,
    /// Losses of the publisher since it started (`streamLosses`): a change
    /// means some trades were not published.
    pub stream_losses: Option<i64>,
}

impl EventPage {
    pub fn decode(value: Value) -> Result<EventPage, String> {
        let head_seq = value["headSeq"]
            .as_i64()
            .filter(|n| *n >= 0)
            .ok_or("headSeq")?;
        let oldest_seq = value["oldestSeq"]
            .as_i64()
            .filter(|n| *n >= 0)
            .ok_or("oldestSeq")?;
        let items = value["items"]
            .as_array()
            .ok_or("items")?
            .iter()
            .cloned()
            .map(MarketEvent::decode)
            .collect::<Result<_, _>>()?;
        let scanned_seq = match &value["scannedSeq"] {
            Value::Null => None,
            v => Some(v.as_i64().filter(|n| *n >= 0).ok_or("scannedSeq")?),
        };
        Ok(EventPage {
            head_seq,
            oldest_seq,
            items,
            scanned_seq,
            stream_losses: value["streamLosses"].as_i64(),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RuleScope {
    Global,
    Token,
}

/// Rule shape of `/internal/v1/price-signals/leases`; Rust omits `mint` on global rules.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PriceRule {
    pub scope: RuleScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mint: Option<String>,
    pub mode: PriceMode,
    pub factor: PriceFactor,
    pub duration_ms: i64,
}

/// What Rust bound a lease to: its rule id, buffer instance and start cursor.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PriceBinding {
    pub rule_id: String,
    pub instance: String,
    pub after_seq: i64,
    /// `{ruleId, state, ...}`, reported to guest code when it changes.
    pub status: Value,
}

impl PriceBinding {
    pub fn decode(value: &Value) -> Option<PriceBinding> {
        let binding: PriceBinding = serde_json::from_value(value.clone()).ok()?;
        if binding.after_seq < 0
            || binding.status["ruleId"].as_str().is_none()
            || binding.status["state"].as_str().is_none()
        {
            return None;
        }
        Some(binding)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum LeaseResult {
    Bound { id: String, binding: PriceBinding },
    Refused { id: String, error: String },
}

impl LeaseResult {
    pub fn id(&self) -> &str {
        match self {
            LeaseResult::Bound { id, .. } | LeaseResult::Refused { id, .. } => id,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum PriceItem {
    Signal {
        publish_seq: i64,
        rule: PriceRule,
        invalidated: bool,
        /// The whole item, delivered without `type` and `invalidated`.
        raw: Value,
    },
    CoverageGap {
        publish_seq: i64,
        mint: String,
        coverage_since_ms: Value,
        reason: String,
    },
}

impl PriceItem {
    pub fn publish_seq(&self) -> i64 {
        match self {
            PriceItem::Signal { publish_seq, .. } | PriceItem::CoverageGap { publish_seq, .. } => {
                *publish_seq
            }
        }
    }
    pub fn decode(value: Value) -> Result<PriceItem, String> {
        let publish_seq = value["publishSeq"]
            .as_i64()
            .filter(|n| *n > 0)
            .ok_or("publishSeq")?;
        match value["type"].as_str() {
            Some("signal") => {
                let rule: PriceRule = serde_json::from_value(value["rule"].clone())
                    .map_err(|e| format!("rule: {e}"))?;
                let invalidated = match &value["invalidated"] {
                    Value::Null => false,
                    Value::Bool(b) => *b,
                    _ => return Err("invalidated".into()),
                };
                Ok(PriceItem::Signal {
                    publish_seq,
                    rule,
                    invalidated,
                    raw: value,
                })
            }
            Some("coverage_gap") => Ok(PriceItem::CoverageGap {
                publish_seq,
                mint: value["mint"].as_str().ok_or("mint")?.to_string(),
                coverage_since_ms: match &value["coverageSinceMs"] {
                    Value::Number(n) => Value::Number(n.clone()),
                    _ => return Err("coverageSinceMs".into()),
                },
                reason: value["reason"].as_str().ok_or("reason")?.to_string(),
            }),
            _ => Err("type".into()),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct PricePage {
    pub instance: String,
    pub head_seq: i64,
    pub oldest_seq: i64,
    pub items: Vec<PriceItem>,
    /// Rule statuses `{ruleId, state, ...}`.
    pub rules: Vec<Value>,
}

impl PricePage {
    pub fn decode(value: Value) -> Result<PricePage, String> {
        let instance = value["instance"].as_str().ok_or("instance")?.to_string();
        let head_seq = value["headSeq"]
            .as_i64()
            .filter(|n| *n >= 0)
            .ok_or("headSeq")?;
        let oldest_seq = value["oldestSeq"]
            .as_i64()
            .filter(|n| *n >= 0)
            .ok_or("oldestSeq")?;
        let items = value["items"]
            .as_array()
            .ok_or("items")?
            .iter()
            .cloned()
            .map(PriceItem::decode)
            .collect::<Result<_, _>>()?;
        let rules = value["rules"].as_array().ok_or("rules")?.clone();
        for rule in &rules {
            if rule["ruleId"].as_str().is_none() || rule["state"].as_str().is_none() {
                return Err("rules".into());
            }
        }
        Ok(PricePage {
            instance,
            head_seq,
            oldest_seq,
            items,
            rules,
        })
    }
}

/// Every failure is a [`Fault`] with a stable code.
#[async_trait]
pub trait Upstream: Send + Sync {
    /// Whether the account may use hosted functions (gateway registry).
    async fn allowed(&self, account: &str) -> Result<bool, Fault>;
    /// Every publication: trades and pool events (`type=all`).
    async fn events(&self, after: i64, limit: u32) -> Result<EventPage, Fault>;
    /// Pool events only (`type=poolEvent`), in the same sequence.
    async fn pool_events(&self, after: i64, limit: u32) -> Result<EventPage, Fault>;
    /// Renews up to 256 leases; each result carries its own status.
    async fn renew_price_leases(
        &self,
        leases: &[(String, PriceRule)],
    ) -> Result<Vec<LeaseResult>, Fault>;
    async fn release_price_leases(&self, ids: &[String]) -> Result<(), Fault>;
    /// `rule`: report only this rule's status in `rules`.
    async fn price_events(
        &self,
        after: i64,
        limit: u32,
        rule: Option<&str>,
    ) -> Result<PricePage, Fault>;
    /// One page of a replay source (`/internal/v1/replay/events`): sealed
    /// history in chain order within each hour, live publication JSON.
    async fn replay_events(&self, _query: &ReplayQuery) -> Result<Value, Fault> {
        Err(fault(Kind::Infrastructure, "replay_unavailable"))
    }
    /// The price signals of a replay window (`/internal/v1/replay/price-signals`).
    async fn replay_prices(&self, _query: &ReplayQuery, _rule: &Value) -> Result<Value, Fault> {
        Err(fault(Kind::Infrastructure, "replay_unavailable"))
    }
    /// What the admin snapshot shows of the calls to the data service
    /// (`null`: not tracked, e.g. a test double).
    fn health(&self) -> Value {
        Value::Null
    }
}

/// What a replay reads: a window, its tokens (`None`: every token), a cursor.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct ReplayQuery {
    pub since_ms: i64,
    pub until_ms: i64,
    pub mints: Option<Vec<String>>,
    pub cursor: Option<String>,
    pub limit: u32,
}

impl ReplayQuery {
    fn params(&self) -> Vec<(&'static str, String)> {
        let mut q = vec![
            ("since_ms", self.since_ms.to_string()),
            ("until_ms", self.until_ms.to_string()),
            ("limit", self.limit.to_string()),
        ];
        if let Some(m) = &self.mints {
            q.push(("mints", m.join(",")));
        }
        if let Some(c) = &self.cursor {
            q.push(("cursor", c.clone()));
        }
        q
    }
}

/// Largest replay answer (a page of 500 items, or the signals of a window).
pub const MAX_REPLAY_RESPONSE_BYTES: usize = 24 * 1024 * 1024;
/// A replay page is a merge of prepared runs (token-api prepares apart and
/// answers [`REPLAY_WAIT`] meanwhile): no request waits for a preparation.
const REPLAY_TIMEOUT: Duration = Duration::from_secs(30);
/// Fault code of a replay source that asks to come back later; the message
/// is the wait in milliseconds.
pub const REPLAY_WAIT: &str = "replay_wait";
/// Fault code of a replay source that token-api cannot serve at all
/// (`503 replay_unavailable`): not retried.
pub const REPLAY_UNAVAILABLE: &str = "replay_unavailable";
/// What the user reads of a [`REPLAY_UNAVAILABLE`] fault.
pub const REPLAY_UNAVAILABLE_MESSAGE: &str = "History replays are unavailable on this server for now; \
     retrying does not help until the operator fixes it. Other history reads are not affected.";

#[derive(Clone, Debug)]
pub struct UpstreamConfig {
    pub rust_url: String,
    pub rust_token: String,
    pub gateway_url: String,
    pub service_token: String,
}

pub struct HttpUpstream {
    config: UpstreamConfig,
    client: reqwest::Client,
    calls: std::sync::Mutex<Calls>,
}

/// In-memory counters of the calls made (admin snapshot, [`Upstream::health`]):
/// nothing is written anywhere. The top-level counters are the data
/// service's (token-api); `gateway` counts the account checks apart, so a
/// gateway outage does not read as a data service one.
#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct Calls {
    #[serde(flatten)]
    data: CallStats,
    gateway: CallStats,
    /// Newest publication seen (its provider time, `time.ms`), and when.
    newest_event_ms: Option<i64>,
    newest_event_seen_at: Option<i64>,
    /// Last successful read of the event feed, and the start of the
    /// current run of reads (no gap over [`READING_GAP_MS`]). funrun reads
    /// the feed only while a subscription or a volume window needs it: with
    /// no read, an old `newestEventSeenAt` says nothing about the feed.
    last_events_read_at: Option<i64>,
    events_reading_since: Option<i64>,
    head_seq: Option<i64>,
    stream_losses: Option<i64>,
}

/// Reads further apart than this start a new run of reads
/// ([`Calls::events_reading_since`]).
const READING_GAP_MS: i64 = 5 * 60_000;

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct CallStats {
    ok: u64,
    /// No answer, an unreadable one, or a 5xx.
    failed: u64,
    consecutive_failures: u64,
    last_ok_at: Option<i64>,
    last_failure_at: Option<i64>,
    last_failure_code: Option<String>,
}

/// Which service a call went to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Service {
    /// token-api (history, events, price signals, replays).
    Data,
    /// The gateway (account checks).
    Gateway,
}

fn unavailable() -> Fault {
    fault(Kind::Infrastructure, "upstream_unavailable")
}

fn invalid_response(what: &str, message: &str) -> Fault {
    fault_msg(
        Kind::Infrastructure,
        "invalid_upstream_response",
        &format!("{what}: {message}"),
    )
}

impl HttpUpstream {
    pub fn new(config: UpstreamConfig) -> HttpUpstream {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15))
            .build()
            .expect("HTTP client");
        HttpUpstream {
            config,
            client,
            calls: Default::default(),
        }
    }

    fn calls(&self) -> std::sync::MutexGuard<'_, Calls> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Counts an answer (`Ok(status)`) or a failure to get one.
    fn note(&self, service: Service, result: Result<u16, &Fault>) {
        let now = crate::model::now_ms();
        let mut calls = self.calls();
        let c = match service {
            Service::Data => &mut calls.data,
            Service::Gateway => &mut calls.gateway,
        };
        match result {
            Ok(status) if status < 500 => {
                c.ok += 1;
                c.consecutive_failures = 0;
                c.last_ok_at = Some(now);
            }
            other => {
                c.failed += 1;
                c.consecutive_failures += 1;
                c.last_failure_at = Some(now);
                c.last_failure_code = Some(match other {
                    Ok(status) => format!("http_{status}"),
                    Err(f) => f.code().to_string(),
                });
            }
        }
    }

    fn url(base: &str, path: &str) -> String {
        format!("{}{}", base.trim_end_matches('/'), path)
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<(u16, Value), Fault> {
        self.send_within(Service::Data, request, MAX_RESPONSE_BYTES)
            .await
    }

    async fn send_within(
        &self,
        service: Service,
        request: reqwest::RequestBuilder,
        max: usize,
    ) -> Result<(u16, Value), Fault> {
        let result = self.receive(request, max).await;
        match &result {
            Ok((status, _)) => self.note(service, Ok(*status)),
            // An answer too large is the caller's page, not an outage.
            Err(f) if f.code() == "upstream_page_too_large" => self.note(service, Ok(200)),
            Err(f) => self.note(service, Err(f)),
        }
        result
    }

    async fn receive(
        &self,
        request: reqwest::RequestBuilder,
        max: usize,
    ) -> Result<(u16, Value), Fault> {
        let mut response = request.send().await.map_err(|_| unavailable())?;
        let status = response.status().as_u16();
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
            body.extend_from_slice(&chunk);
            if body.len() > max {
                return Err(fault(Kind::Limit, "upstream_page_too_large"));
            }
        }
        let value = serde_json::from_slice(&body).map_err(|_| unavailable())?;
        Ok((status, value))
    }

    async fn read(&self, path: &str, query: &[(&str, String)]) -> Result<Value, Fault> {
        let request = self
            .client
            .get(Self::url(&self.config.rust_url, path))
            .query(query)
            .bearer_auth(&self.config.rust_token)
            .header("x-functions-query", "1");
        let (status, body) = self.send(request).await?;
        if status >= 500 {
            return Err(fault(Kind::Infrastructure, "history_unavailable"));
        }
        if status != 200 {
            return Err(fault_msg(
                Kind::Program,
                "history_request_failed",
                &body.to_string(),
            ));
        }
        Ok(body)
    }

    async fn replay_read(&self, path: &str, query: &[(&str, String)]) -> Result<Value, Fault> {
        let request = self
            .client
            .get(Self::url(&self.config.rust_url, path))
            .query(query)
            .timeout(REPLAY_TIMEOUT)
            .bearer_auth(&self.config.rust_token)
            .header("x-functions-query", "1");
        let (status, body) = self
            .send_within(Service::Data, request, MAX_REPLAY_RESPONSE_BYTES)
            .await?;
        // token-api never holds a request while it prepares an hour: it
        // answers "come back in N ms" (`replay_preparing`, `replay_busy`).
        let wait = || {
            let ms = body["detail"]["retryAfterMs"].as_u64().unwrap_or(2_000);
            fault_msg(Kind::Infrastructure, REPLAY_WAIT, &ms.to_string())
        };
        match status {
            200 => Ok(body),
            409 => Err(fault_msg(
                Kind::Program,
                "replay_cursor_expired",
                &body.to_string(),
            )),
            503 if body["error"] == "replay_preparing" => Err(wait()),
            429 if body["error"] == "replay_busy" => Err(wait()),
            429 => Err(fault_msg(
                Kind::Limit,
                "replay_work_limit",
                &body.to_string(),
            )),
            502 if body["error"] == "replay_prepare_failed" => Err(fault_msg(
                Kind::Infrastructure,
                "replay_prepare_failed",
                &body.to_string(),
            )),
            // token-api cannot write its replay directory (a deployment
            // setting): retrying does not help.
            // The answer names the deployment setting: a fixed message for
            // the user instead.
            503 if body["error"] == "replay_unavailable" => Err(fault_msg(
                Kind::Infrastructure,
                REPLAY_UNAVAILABLE,
                REPLAY_UNAVAILABLE_MESSAGE,
            )),
            s if s >= 500 => Err(fault(Kind::Infrastructure, "history_unavailable")),
            _ => Err(fault_msg(
                Kind::Program,
                "replay_request_failed",
                &body.to_string(),
            )),
        }
    }

    /// Lease mutations are supervisor-owned: no read-only `x-functions-query` header.
    async fn mutate(&self, path: &str, body: Value) -> Result<Value, Fault> {
        let request = self
            .client
            .post(Self::url(&self.config.rust_url, path))
            .bearer_auth(&self.config.rust_token)
            .json(&body);
        let (status, body) = self.send(request).await?;
        if status != 200 {
            return Err(fault(Kind::Infrastructure, "price_signals_unavailable"));
        }
        Ok(body)
    }
}

impl HttpUpstream {
    async fn publications(&self, after: i64, limit: u32, kind: &str) -> Result<EventPage, Fault> {
        let body = self
            .read(
                "/internal/v1/events",
                &[
                    ("after_seq", after.to_string()),
                    ("limit", limit.to_string()),
                    ("type", kind.to_string()),
                    // Trades carry `market` (reserves, fees, signer) only on
                    // request since the feed made it opt-in; deliveries
                    // promise it (`Operation.market`).
                    ("market", "true".to_string()),
                ],
            )
            .await?;
        let page = EventPage::decode(body).map_err(|e| invalid_response("events", &e))?;
        let newest = page.items.iter().filter_map(MarketEvent::time_ms).max();
        let now = crate::model::now_ms();
        let mut c = self.calls();
        if c.last_events_read_at
            .is_none_or(|last| now - last > READING_GAP_MS)
        {
            c.events_reading_since = Some(now);
        }
        c.last_events_read_at = Some(now);
        c.head_seq = Some(page.head_seq);
        if page.stream_losses.is_some() {
            c.stream_losses = page.stream_losses;
        }
        if let Some(t) = newest
            && c.newest_event_ms.is_none_or(|old| t > old)
        {
            c.newest_event_ms = Some(t);
            c.newest_event_seen_at = Some(now);
        }
        drop(c);
        Ok(page)
    }
}

fn percent_encode(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

#[async_trait]
impl Upstream for HttpUpstream {
    fn health(&self) -> Value {
        serde_json::to_value(&*self.calls()).unwrap_or(Value::Null)
    }

    async fn replay_events(&self, query: &ReplayQuery) -> Result<Value, Fault> {
        self.replay_read("/internal/v1/replay/events", &query.params())
            .await
    }

    async fn replay_prices(&self, query: &ReplayQuery, rule: &Value) -> Result<Value, Fault> {
        let mut q = query.params();
        q.retain(|(k, _)| *k != "limit" && *k != "cursor");
        for key in ["mode", "factor", "durationMs"] {
            let value = match &rule[key] {
                Value::String(s) => s.clone(),
                v => v.to_string(),
            };
            q.push((
                if key == "durationMs" {
                    "duration_ms"
                } else {
                    key
                },
                value,
            ));
        }
        self.replay_read("/internal/v1/replay/price-signals", &q)
            .await
    }

    async fn allowed(&self, account: &str) -> Result<bool, Fault> {
        let url = Self::url(
            &self.config.gateway_url,
            &format!("/internal/functions/accounts/{}", percent_encode(account)),
        );
        let request = self
            .client
            .get(url)
            .bearer_auth(&self.config.service_token)
            .header("x-functions-query", "1");
        let (status, body) = self
            .send_within(Service::Gateway, request, MAX_RESPONSE_BYTES)
            .await?;
        if status == 503 {
            return Err(fault(Kind::Infrastructure, "authorization_unavailable"));
        }
        if status != 200 {
            return Ok(false);
        }
        body["enabled"]
            .as_bool()
            .ok_or_else(|| invalid_response("account", "enabled"))
    }

    async fn events(&self, after: i64, limit: u32) -> Result<EventPage, Fault> {
        self.publications(after, limit, "all").await
    }

    async fn pool_events(&self, after: i64, limit: u32) -> Result<EventPage, Fault> {
        self.publications(after, limit, POOL_EVENT).await
    }

    async fn renew_price_leases(
        &self,
        leases: &[(String, PriceRule)],
    ) -> Result<Vec<LeaseResult>, Fault> {
        let body = json!({
            "leases": leases.iter().map(|(id, rule)| json!({"id": id, "rule": rule})).collect::<Vec<_>>()
        });
        let reply = self
            .mutate("/internal/v1/price-signals/leases/batch", body)
            .await?;
        let results = reply["results"]
            .as_array()
            .ok_or_else(|| invalid_response("price leases", "results"))?;
        let mut out = Vec::new();
        for result in results {
            let id = result["id"]
                .as_str()
                .ok_or_else(|| invalid_response("price leases", "id"))?
                .to_string();
            let status = result["status"]
                .as_i64()
                .ok_or_else(|| invalid_response("price leases", "status"))?;
            if status == 200
                && let Some(binding) = PriceBinding::decode(&result["body"])
            {
                out.push(LeaseResult::Bound { id, binding });
                continue;
            }
            let error = result["body"]["error"]
                .as_str()
                .filter(|s| !s.is_empty())
                .unwrap_or("price_lease_failed")
                .to_string();
            out.push(LeaseResult::Refused { id, error });
        }
        Ok(out)
    }

    async fn release_price_leases(&self, ids: &[String]) -> Result<(), Fault> {
        self.mutate(
            "/internal/v1/price-signals/leases/release",
            json!({"ids": ids}),
        )
        .await
        .map(|_| ())
    }

    async fn price_events(
        &self,
        after: i64,
        limit: u32,
        rule: Option<&str>,
    ) -> Result<PricePage, Fault> {
        let mut query = vec![
            ("after_seq", after.to_string()),
            ("limit", limit.to_string()),
        ];
        if let Some(rule) = rule {
            query.push(("rule_ids", rule.to_string()));
        }
        let body = self
            .read("/internal/v1/price-signals/events", &query)
            .await?;
        PricePage::decode(body).map_err(|e| invalid_response("price events", &e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn calls_to_the_data_service_are_counted_in_memory() {
        let upstream = HttpUpstream::new(UpstreamConfig {
            // Nothing listens on port 9 of localhost: no answer.
            rust_url: "http://127.0.0.1:9".into(),
            rust_token: "t".into(),
            gateway_url: "http://127.0.0.1:9".into(),
            service_token: "t".into(),
        });
        assert_eq!(upstream.health()["ok"], 0);
        assert!(upstream.events(0, 1).await.is_err());
        let health = upstream.health();
        assert_eq!(health["failed"], 1);
        assert_eq!(health["consecutiveFailures"], 1);
        assert_eq!(health["lastFailureCode"], "upstream_unavailable");
        // The account checks go to the gateway: counted apart.
        assert!(upstream.allowed("a").await.is_err());
        let health = upstream.health();
        assert_eq!(health["failed"], 1);
        assert_eq!(health["gateway"]["failed"], 1);
        assert!(health["lastEventsReadAt"].is_null());
        upstream.note(Service::Data, Ok(200));
        let health = upstream.health();
        assert_eq!(
            (
                health["ok"].as_u64(),
                health["consecutiveFailures"].as_u64()
            ),
            (Some(1), Some(0))
        );
        upstream.note(Service::Data, Ok(503));
        assert_eq!(upstream.health()["lastFailureCode"], "http_503");
    }

    #[test]
    fn market_events_keep_unknown_fields() {
        let event = MarketEvent::decode(json!({
            "publishSeq": 3, "mint": "m", "trader": null,
            "quote": {"mint": "q", "raw": "10", "decimals": 9},
            "cumulativeQuoteRawAfter": "30", "signalEligible": true,
            "sinceCreationComplete": true, "extra": [1],
            "id": "5d41402abc4b2a76b9719d911017c592",
            "order": {"slot": 9, "ord": "493000:12:1", "basis": "provider_hour_line_operation"}
        }))
        .unwrap();
        assert_eq!(event.publish_seq, 3);
        assert_eq!(event.raw["extra"], json!([1]));
        assert_eq!(event.cumulative_quote_raw_after(), Some(30));
        assert_eq!(event.operation()["id"], "493000:12:1");
        assert_eq!(event.operation()["order"]["slot"], 9);
        assert!(MarketEvent::decode(json!({"publishSeq": 1})).is_err());
        for ord in [
            json!(null),
            json!("1:2"),
            json!("1:2:x"),
            json!("1::3"),
            json!(7),
        ] {
            let mut raw = event.raw.clone();
            raw["order"]["ord"] = ord.clone();
            assert!(MarketEvent::decode(raw).is_err(), "{ord}");
        }
    }

    #[test]
    fn pool_events_and_later_kinds_decode_without_trade_fields() {
        let pool = MarketEvent::decode(json!({
            "publishSeq": 4, "type": "poolEvent", "kind": "migrate", "mint": "m",
            "pool": "p", "id": "x", "order": {"ord": "493000:12:65535"}
        }))
        .unwrap();
        assert!(!pool.is_trade());
        assert_eq!(pool.pool_kind(), Some("migrate"));
        assert_eq!(pool.operation()["id"], "493000:12:65535");
        let later = MarketEvent::decode(json!({"publishSeq": 5, "type": "somethingNew"})).unwrap();
        assert!(!later.is_trade() && later.pool_kind().is_none());
        assert!(MarketEvent::decode(json!({"publishSeq": 5, "type": 3})).is_err());
        assert!(
            MarketEvent::decode(json!({"publishSeq": 4, "type": "poolEvent", "kind": "add"}))
                .is_err()
        );
    }

    /// Live deliveries promise `Operation.market`: the feed only sends it to
    /// a request that asks (`market=true`), for trades and pool events alike.
    #[tokio::test]
    async fn the_publication_feed_is_asked_for_market() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = tokio::spawn(async move {
            let mut lines = Vec::new();
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap();
                let request = String::from_utf8_lossy(&buf[..n]).to_string();
                lines.push(request.lines().next().unwrap_or_default().to_string());
                let body = r#"{"headSeq":0,"oldestSeq":0,"items":[]}"#;
                let reply = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
            lines
        });
        let up = HttpUpstream::new(UpstreamConfig {
            rust_url: format!("http://{addr}"),
            rust_token: "t".into(),
            gateway_url: "http://127.0.0.1:9".into(),
            service_token: "s".into(),
        });
        up.events(0, 32).await.unwrap();
        up.pool_events(0, 32).await.unwrap();
        for line in seen.await.unwrap() {
            assert!(line.starts_with("GET /internal/v1/events?"), "{line}");
            assert!(line.contains("market=true"), "{line}");
        }
    }

    #[test]
    fn global_rules_omit_mint() {
        let rule = PriceRule {
            scope: RuleScope::Global,
            mint: None,
            mode: PriceMode::Rise,
            factor: PriceFactor::whole(2),
            duration_ms: 15000,
        };
        assert_eq!(
            serde_json::to_value(&rule).unwrap(),
            json!({"scope": "global", "mode": "rise", "factor": 2, "durationMs": 15000})
        );
    }

    /// `503 replay_unavailable` comes back as a fixed message: the answer of
    /// token-api names a deployment setting the user must not see.
    #[tokio::test]
    async fn an_unavailable_replay_source_reads_as_a_fixed_message() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let _ = socket.read(&mut buf).await.unwrap();
            let body = r#"{"error":"replay_unavailable","detail":{"reason":"replay_dir_unwritable","message":"SECRET_SETTING_NAME"}}"#;
            let reply = format!(
                "HTTP/1.1 503 Service Unavailable\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
        });
        let up = HttpUpstream::new(UpstreamConfig {
            rust_url: format!("http://{addr}"),
            rust_token: "t".into(),
            gateway_url: "http://127.0.0.1:9".into(),
            service_token: "s".into(),
        });
        let query = ReplayQuery {
            since_ms: 0,
            until_ms: 3_600_000,
            mints: None,
            cursor: None,
            limit: 10,
        };
        let f = up.replay_events(&query).await.unwrap_err();
        assert_eq!(f.0.code, REPLAY_UNAVAILABLE);
        assert_eq!(f.0.message, REPLAY_UNAVAILABLE_MESSAGE);
        assert!(!format!("{f:?}").contains("SECRET_SETTING_NAME"));
    }
}
