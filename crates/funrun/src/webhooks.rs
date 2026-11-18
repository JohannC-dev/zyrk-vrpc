//! Outbound webhooks (see `docs/FUNCTIONS.md`, section Webhooks).
//!
//! funrun only **produces** messages: `ctx.webhook.send` (and, opt-in, the
//! final failure of an execution) appends a signed-at-lease message to a
//! durable per-account queue in SQLite. funrun never opens a connection to a
//! user URL: it sits on the internal network. The gateway leases messages
//! (`POST /internal/webhooks/lease`, a long poll), delivers them with its SSRF
//! guard and reports each attempt (`POST /internal/webhooks/result`).
//!
//! Guarantees:
//! - every message has a unique `id` and a per-account `seq` without holes
//!   (a hole seen by the receiver is a message that failed for good);
//! - order per account: only the oldest pending message of an account is
//!   ever leased, so the next one waits until the previous one is
//!   acknowledged (2xx) or failed for good;
//! - at least once: a lease that is not answered (gateway crash, restart)
//!   expires and the message is delivered again under the same `id`;
//! - retries on timeout, network errors, 408, 429 and 5xx with exponential
//!   backoff and jitter, for at most [`WebhookOptions::give_up_ms`].
use std::sync::LazyLock;
use std::time::Duration;

use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Notify;

use crate::error::{Kind, Result, fault_msg, invalid};
use crate::model::{Job, now_ms};
use crate::store::{Db, Store};

/// Woken whenever a message is queued, so a waiting lease answers at once.
pub static WAKE: LazyLock<Notify> = LazyLock::new(Notify::new);

#[derive(Clone, Debug)]
pub struct WebhookOptions {
    /// `ctx.webhook.send` calls per execution attempt.
    pub max_per_execution: u32,
    /// JSON bytes of one payload.
    pub payload_bytes: u64,
    /// Pending messages per account (beyond: `webhook_queue_full`).
    pub queue_per_account: u64,
    /// Charged on the output budget per send, on top of the payload.
    pub overhead_bytes: u64,
    /// Delivery timeout the gateway applies (passed with each lease).
    pub timeout_ms: u64,
    /// A lease not answered within this is given again.
    pub lease_ms: i64,
    pub retry_base_ms: i64,
    pub retry_max_ms: i64,
    /// A message still not acknowledged this long after it became the head
    /// of its account's queue fails (time spent behind other messages does
    /// not count).
    pub give_up_ms: i64,
    /// The expiry scan runs at most this often.
    pub expiry_every_ms: i64,
    /// An account whose receiver timed out is "slow" for this long (its
    /// deliveries take at most `maxSlow` of the gateway's slots).
    pub slow_ms: i64,
    /// `http://` URLs (tests and local development only).
    pub allow_http: bool,
    /// Delivery attempts kept per account in the log.
    pub log_keep: u32,
    /// Failed messages kept per account.
    pub failed_keep: u32,
    /// After a rotation, the previous secret also signs for this long.
    pub rotation_ms: i64,
}

impl Default for WebhookOptions {
    fn default() -> Self {
        Self {
            max_per_execution: 32,
            payload_bytes: 16 * 1024,
            queue_per_account: 1_000,
            overhead_bytes: 256,
            timeout_ms: 5_000,
            lease_ms: 30_000,
            retry_base_ms: 1_000,
            retry_max_ms: 3_600_000,
            give_up_ms: 24 * 3_600_000,
            expiry_every_ms: 60_000,
            slow_ms: 600_000,
            allow_http: false,
            log_keep: 100,
            failed_keep: 1_000,
            rotation_ms: 24 * 3_600_000,
        }
    }
}

pub const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS webhooks(account TEXT PRIMARY KEY, url TEXT NOT NULL, events TEXT NOT NULL,
      enabled INTEGER NOT NULL, secret TEXT NOT NULL, previous TEXT, previous_until INTEGER,
      next_seq INTEGER NOT NULL DEFAULT 1, dropped INTEGER NOT NULL DEFAULT 0, updated INTEGER NOT NULL,
      slow_until INTEGER, failed_total INTEGER NOT NULL DEFAULT 0, format TEXT NOT NULL DEFAULT 'envelope');
    CREATE TABLE IF NOT EXISTS webhook_seq(account TEXT PRIMARY KEY, next_seq INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS webhook_messages(id TEXT PRIMARY KEY, account TEXT NOT NULL, seq INTEGER NOT NULL,
      kind TEXT NOT NULL, created INTEGER NOT NULL, body TEXT NOT NULL, state TEXT NOT NULL,
      attempts INTEGER NOT NULL DEFAULT 0, next_at INTEGER NOT NULL, lease_until INTEGER,
      last_error TEXT, ended INTEGER, head_since INTEGER);
    CREATE INDEX IF NOT EXISTS webhook_queue ON webhook_messages(account, state, seq);
    DROP INDEX IF EXISTS webhook_due;
    CREATE TABLE IF NOT EXISTS webhook_log(id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL,
      message TEXT NOT NULL, seq INTEGER NOT NULL, attempt INTEGER NOT NULL, at INTEGER NOT NULL,
      status INTEGER, latency_ms INTEGER, error TEXT, outcome TEXT NOT NULL);
    CREATE INDEX IF NOT EXISTS webhook_log_account ON webhook_log(account, id);";

/// Columns added after the first version of these tables (development
/// databases), then the index that needs them.
pub fn migrate(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    for (table, column, declaration) in [
        ("webhooks", "slow_until", "INTEGER"),
        ("webhooks", "failed_total", "INTEGER NOT NULL DEFAULT 0"),
        ("webhook_messages", "head_since", "INTEGER"),
        ("webhooks", "format", "TEXT NOT NULL DEFAULT 'envelope'"),
    ] {
        let present: bool = conn.query_row(
            &format!("SELECT COUNT(*) FROM pragma_table_info('{table}') WHERE name='{column}'"),
            [],
            |r| r.get::<_, i64>(0).map(|n| n > 0),
        )?;
        if !present {
            conn.execute_batch(&format!(
                "ALTER TABLE {table} ADD COLUMN {column} {declaration}"
            ))?;
            if column == "head_since" {
                // Current heads start their clock now.
                conn.execute(
                    "UPDATE webhook_messages SET head_since=?1 WHERE state='pending' AND seq=\
                     (SELECT MIN(seq) FROM webhook_messages h WHERE h.account=webhook_messages.account AND h.state='pending')",
                    [now_ms()],
                )?;
            }
        }
    }
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS webhook_expiry ON webhook_messages(state, head_since);",
    )
}

// ---- signature -------------------------------------------------------------

/// HMAC-SHA256 (RFC 2104).
pub fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(block.map(|b| b ^ 0x36));
    inner.update(message);
    let mut outer = Sha256::new();
    outer.update(block.map(|b| b ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().into()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// `x-zyrk-signature`: `t=<unix seconds>,v1=<hex>` with one `v1` per valid
/// secret (two during a rotation). The signed text is `"{t}.{body}"`.
pub fn signature_header(secrets: &[&str], timestamp: i64, body: &str) -> String {
    let signed = format!("{timestamp}.{body}");
    let mut header = format!("t={timestamp}");
    for secret in secrets {
        header.push_str(",v1=");
        header.push_str(&hex(&hmac_sha256(secret.as_bytes(), signed.as_bytes())));
    }
    header
}

/// Checks a signature header the way a receiver does (`verifyWebhook` of
/// the SDK). Used by the tests.
pub fn verify(secret: &str, header: &str, body: &str, now_s: i64, tolerance_s: i64) -> bool {
    let mut timestamp = None;
    let mut signatures = Vec::new();
    for part in header.split(',') {
        match part.trim().split_once('=') {
            Some(("t", t)) => timestamp = t.parse::<i64>().ok(),
            Some(("v1", s)) => signatures.push(s.to_string()),
            _ => {}
        }
    }
    let Some(t) = timestamp else { return false };
    if (now_s - t).abs() > tolerance_s {
        return false;
    }
    let expected = hex(&hmac_sha256(
        secret.as_bytes(),
        format!("{t}.{body}").as_bytes(),
    ));
    signatures.iter().any(|s| {
        s.len() == expected.len()
            && s.bytes()
                .zip(expected.bytes())
                .fold(0u8, |acc, (a, b)| acc | (a ^ b))
                == 0
    })
}

fn new_secret() -> String {
    let a = uuid::Uuid::new_v4().simple().to_string();
    let b = uuid::Uuid::new_v4().simple().to_string();
    format!("whsec_{a}{b}")
}

fn random_unit() -> f64 {
    (uuid::Uuid::new_v4().as_u128() as u64 >> 11) as f64 / (1u64 << 53) as f64
}

/// Delay before delivery attempt `attempts + 1`: exponential, capped, with
/// jitter in [50 %, 100 %].
pub fn backoff_ms(options: &WebhookOptions, attempts: u32) -> i64 {
    let exp = options
        .retry_base_ms
        .saturating_mul(1i64 << attempts.saturating_sub(1).min(30))
        .min(options.retry_max_ms);
    ((exp as f64) * (0.5 + 0.5 * random_unit())) as i64
}

// ---- configuration ---------------------------------------------------------

/// Ports a webhook URL may name (none: 443).
pub const WEBHOOK_PORTS: [&str; 2] = ["443", "8443"];

/// `https://host[:port][/path][?query]`, no user info, no fragment, at most
/// 2048 bytes. The address itself is checked by the gateway at each delivery.
pub fn check_url(url: &str, allow_http: bool) -> Result<()> {
    let bad = |m: &str| Err(invalid("url", m.to_string()));
    if url.len() > 2048 || url.bytes().any(|b| b <= b' ' || b >= 0x7f) {
        return bad("at most 2048 printable ASCII characters");
    }
    let rest = if let Some(rest) = url.strip_prefix("https://") {
        rest
    } else if allow_http && let Some(rest) = url.strip_prefix("http://") {
        rest
    } else {
        return bad("only https:// URLs are accepted");
    };
    if url.contains('#') {
        return bad("no fragment");
    }
    let authority = rest.split(['/', '?']).next().unwrap_or_default();
    if authority.is_empty() || authority.contains('@') {
        return bad("expected a host and no user info");
    }
    let host = if let Some(v6) = authority.strip_prefix('[') {
        let Some((inside, after)) = v6.split_once(']') else {
            return bad("invalid IPv6 host");
        };
        if !after.is_empty() && !after.starts_with(':') {
            return bad("invalid port");
        }
        if let Some(port) = after.strip_prefix(':')
            && port.parse::<u16>().is_err()
        {
            return bad("invalid port");
        }
        inside
    } else {
        let (host, port) = match authority.split_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (authority, None),
        };
        if port.is_some_and(|p| p.parse::<u16>().is_err()) {
            return bad("invalid port");
        }
        host
    };
    // Only the HTTPS ports (same list as the gateway's deliverer): a
    // webhook never reaches another service of the receiving host. Local
    // development (`allow_http`) takes any port.
    let port = authority
        .rsplit_once(']')
        .map_or(authority, |(_, after)| after)
        .rsplit_once(':')
        .map(|(_, p)| p);
    if !allow_http && port.is_some_and(|p| !WEBHOOK_PORTS.contains(&p)) {
        return bad("only ports 443 (the default) and 8443 are accepted");
    }
    if host.is_empty()
        || !host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._:".contains(&b))
    {
        return bad("invalid host");
    }
    // A TLS certificate names a host: an address has no valid SNI.
    if url.starts_with("https://")
        && (authority.starts_with('[') || host.parse::<std::net::IpAddr>().is_ok())
    {
        return bad("use a host name, not an IP address");
    }
    Ok(())
}

/// `failed` (every final failure), `limit` (failures of kind limit) or one
/// failure code such as `cpu_limit` or `read_time_limit`.
fn check_events(events: &[String]) -> Result<()> {
    if events.len() > 16 {
        return Err(invalid("events", "at most 16 entries"));
    }
    for event in events {
        let ok = !event.is_empty()
            && event.len() <= 64
            && event.as_bytes()[0].is_ascii_lowercase()
            && event
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        if !ok {
            return Err(invalid(
                "events",
                "expected \"failed\", \"limit\" or a failure code like \"cpu_limit\"",
            ));
        }
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigBody {
    pub url: String,
    #[serde(default)]
    pub events: Vec<String>,
    #[serde(default = "yes")]
    pub enabled: bool,
    /// `envelope` (default): `{id, seq, type, …, data}`. `raw`: the body is
    /// `data` alone, for receivers with their own format (Discord, Telegram).
    #[serde(default)]
    pub format: Format,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    #[default]
    Envelope,
    Raw,
}

impl Format {
    pub fn as_str(self) -> &'static str {
        match self {
            Format::Envelope => "envelope",
            Format::Raw => "raw",
        }
    }
    fn parse(s: &str) -> Self {
        if s == "raw" {
            Format::Raw
        } else {
            Format::Envelope
        }
    }
}

/// Text of a test message or failure alert. With `format: "raw"` it is also
/// put in `content` (Discord) and `text` (Telegram) so both accept it.
pub fn notice(format: Format, message: &str, mut data: Value) -> Value {
    if format == Format::Raw
        && let Value::Object(map) = &mut data
    {
        map.insert("content".into(), json!(message));
        map.insert("text".into(), json!(message));
    }
    data
}

fn yes() -> bool {
    true
}

struct Row {
    url: String,
    events: Vec<String>,
    enabled: bool,
    secret: String,
    previous: Option<String>,
    previous_until: Option<i64>,
    next_seq: i64,
    dropped: i64,
    format: Format,
}

fn mask(secret: &str) -> String {
    format!(
        "{}…{}",
        &secret[..10.min(secret.len())],
        &secret[secret.len().saturating_sub(4)..]
    )
}

impl Store {
    fn webhook_row(&self, account: &str) -> Result<Option<Row>> {
        Ok(self
            .conn
            .query_row(
                "SELECT url,events,enabled,secret,previous,previous_until,next_seq,dropped,format FROM webhooks WHERE account=?",
                params![account],
                |r| {
                    Ok(Row {
                        url: r.get(0)?,
                        events: serde_json::from_str(&r.get::<_, String>(1)?).unwrap_or_default(),
                        enabled: r.get::<_, i64>(2)? != 0,
                        secret: r.get(3)?,
                        previous: r.get(4)?,
                        previous_until: r.get(5)?,
                        next_seq: r.get(6)?,
                        dropped: r.get(7)?,
                        format: Format::parse(&r.get::<_, String>(8)?),
                    })
                },
            )
            .optional()?)
    }

    /// The configured body format (`envelope` when none is configured).
    pub fn webhook_format(&self, account: &str) -> Result<Format> {
        Ok(self
            .webhook_row(account)?
            .map_or(Format::Envelope, |r| r.format))
    }

    fn webhook_counts(&self, account: &str) -> Result<(i64, i64)> {
        Ok(self.conn.query_row(
            "SELECT COALESCE(SUM(state='pending'),0), COALESCE(SUM(state='failed'),0) FROM webhook_messages WHERE account=?",
            params![account],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
    }

    /// `GET /v1/webhook`. Secrets are masked.
    pub fn webhook_config(&self, account: &str, now: i64) -> Result<Value> {
        let Some(row) = self.webhook_row(account)? else {
            return Ok(json!({"configured": false}));
        };
        let (pending, failed) = self.webhook_counts(account)?;
        let previous = row
            .previous
            .as_deref()
            .filter(|_| row.previous_until.is_some_and(|u| u > now));
        Ok(json!({
            "configured": true,
            "url": row.url,
            "events": row.events,
            "enabled": row.enabled,
            "format": row.format.as_str(),
            "secret": mask(&row.secret),
            "previousSecret": previous.map(mask),
            "previousSecretUntil": previous.and(row.previous_until),
            "lastSeq": row.next_seq - 1,
            "pending": pending,
            "failed": failed,
            "failedTotal": self.conn.query_row(
                "SELECT failed_total FROM webhooks WHERE account=?",
                params![account],
                |r| r.get::<_, i64>(0),
            )?,
            "dropped": row.dropped,
        }))
    }

    /// `PUT /v1/webhook`. The first configuration creates the secret and
    /// returns it in clear (the only time, with `rotate`).
    pub fn put_webhook(
        &self,
        account: &str,
        body: &ConfigBody,
        options: &WebhookOptions,
        now: i64,
    ) -> Result<Value> {
        check_url(&body.url, options.allow_http)?;
        check_events(&body.events)?;
        let events = serde_json::to_string(&body.events)?;
        let created = if let Some(row) = self.webhook_row(account)? {
            self.conn.execute(
                "UPDATE webhooks SET url=?, events=?, enabled=?, format=?, updated=? WHERE account=?",
                params![body.url, events, body.enabled, body.format.as_str(), now, account],
            )?;
            // Nothing is given up while a webhook is disabled: its head's
            // give-up clock starts again when it is enabled again.
            if body.enabled && !row.enabled {
                self.conn.execute(
                    "UPDATE webhook_messages SET head_since=?2 WHERE account=?1 AND state='pending' \
                     AND head_since IS NOT NULL",
                    params![account, now],
                )?;
            }
            None
        } else {
            let secret = new_secret();
            self.conn.execute(
                "INSERT INTO webhooks(account,url,events,enabled,secret,updated,next_seq,format) VALUES(?1,?2,?3,?4,?5,?6, \
                 COALESCE((SELECT next_seq FROM webhook_seq WHERE account=?1),1),?7)",
                params![account, body.url, events, body.enabled, secret, now, body.format.as_str()],
            )?;
            self.conn
                .execute("DELETE FROM webhook_seq WHERE account=?", params![account])?;
            Some(secret)
        };
        let mut config = self.webhook_config(account, now)?;
        if let Some(secret) = created {
            config["secret"] = Value::String(secret);
        }
        Ok(config)
    }

    /// `POST /v1/webhook/rotate`: a new secret signs from now on; the
    /// previous one also signs for `rotation_ms` (or `keep_ms`, shorter).
    /// A rotation while the previous secret is still valid would end it
    /// at once: refused (`rotation_in_progress`) unless `force`.
    pub fn rotate_webhook(
        &self,
        account: &str,
        keep_ms: Option<i64>,
        force: bool,
        options: &WebhookOptions,
        now: i64,
    ) -> Result<Option<Value>> {
        let Some(row) = self.webhook_row(account)? else {
            return Ok(None);
        };
        if !force && row.previous.is_some() && row.previous_until.is_some_and(|u| u > now) {
            return Err(fault_msg(
                Kind::Program,
                "rotation_in_progress",
                "The previous secret is still valid: a new rotation would end it now. \
                 Pass force: true to do it anyway",
            )
            .into());
        }
        let keep = keep_ms
            .unwrap_or(options.rotation_ms)
            .clamp(0, options.rotation_ms);
        let secret = new_secret();
        self.conn.execute(
            "UPDATE webhooks SET secret=?, previous=?, previous_until=?, updated=? WHERE account=?",
            params![secret, row.secret, now + keep, now, account],
        )?;
        let mut config = self.webhook_config(account, now)?;
        config["secret"] = Value::String(secret);
        Ok(Some(config))
    }

    /// `DELETE /v1/webhook`: the configuration and every queued message.
    /// The account's `seq` goes on from where it was if a webhook is set
    /// again (a receiver never sees it restart at 1). The delivery log
    /// (`/deliveries` attempts, at most `log_keep`) is kept: it tells what
    /// happened before the deletion.
    pub fn delete_webhook(&self, account: &str) -> Result<bool> {
        self.conn.execute(
            "INSERT INTO webhook_seq(account,next_seq) SELECT account,next_seq FROM webhooks WHERE account=? \
             ON CONFLICT(account) DO UPDATE SET next_seq=excluded.next_seq",
            params![account],
        )?;
        self.conn.execute(
            "DELETE FROM webhook_messages WHERE account=?",
            params![account],
        )?;
        Ok(self
            .conn
            .execute("DELETE FROM webhooks WHERE account=?", params![account])?
            == 1)
    }

    // ---- queue -------------------------------------------------------------

    /// Queues one message. `Ok(None)`: no webhook configured, or disabled.
    #[allow(clippy::too_many_arguments)]
    /// A full queue is `webhook_queue_full` (limit).
    pub fn enqueue_webhook(
        &self,
        account: &str,
        kind: &str,
        job: Option<&Job>,
        index: Option<u32>,
        data: Value,
        options: &WebhookOptions,
        now: i64,
    ) -> Result<Option<(String, i64)>> {
        let Some(row) = self.webhook_row(account)? else {
            return Ok(None);
        };
        if !row.enabled {
            return Ok(None);
        }
        let (pending, _) = self.webhook_counts(account)?;
        if pending as u64 >= options.queue_per_account {
            return Err(fault_msg(
                Kind::Limit,
                "webhook_queue_full",
                &format!(
                    "{pending} webhook messages are waiting for delivery (the limit): \
                     check the receiver and GET /v1/functions/webhook/deliveries"
                ),
            )
            .into());
        }
        let seq = row.next_seq;
        self.conn.execute(
            "UPDATE webhooks SET next_seq=next_seq+1 WHERE account=?",
            params![account],
        )?;
        let id = format!("wh_{}", uuid::Uuid::new_v4().simple());
        let mut body = json!({
            "id": id,
            "seq": seq,
            "type": kind,
            "createdAt": now,
            "data": data,
        });
        if let Some(job) = job {
            body["executionId"] = json!(job.id);
            body["attempt"] = json!(job.attempt);
            body["program"] = json!(job.program);
            body["function"] = json!(job.function);
            body["workflow"] = json!(job.workflow);
        }
        if let Some(index) = index {
            body["index"] = json!(index);
        }
        if row.format == Format::Raw {
            body = body["data"].take();
        }
        self.conn.execute(
            "INSERT INTO webhook_messages(id,account,seq,kind,created,body,state,next_at) VALUES(?,?,?,?,?,?,'pending',?)",
            params![id, account, seq, kind, now, body.to_string(), now],
        )?;
        self.promote_head(account, now)?;
        WAKE.notify_waiters();
        Ok(Some((id, seq)))
    }

    /// Opt-in alert for the final failure of an execution (`events`:
    /// `failed`, `limit` or the failure code). Never fails the caller: a
    /// full queue counts the alert as `dropped`.
    /// Replays never send webhooks (docs/FUNCTIONS.md, Replay).
    pub fn webhook_on_failure(&self, job: &Job, options: &WebhookOptions) -> Result<()> {
        let Some(error) = &job.error else {
            return Ok(());
        };
        if job.replay.is_some() {
            return Ok(());
        }
        let Some(row) = self.webhook_row(&job.account)? else {
            return Ok(());
        };
        let wanted = row.events.iter().any(|e| {
            e == "failed" || (e == "limit" && error.kind == Kind::Limit) || *e == error.code
        });
        if !wanted {
            return Ok(());
        }
        let kind = if error.kind == Kind::Limit {
            "execution.limit"
        } else {
            "execution.failed"
        };
        match self.enqueue_webhook(
            &job.account,
            kind,
            Some(job),
            None,
            notice(
                row.format,
                &format!(
                    "Execution {} ({}.{}) failed: {}",
                    job.id, job.program, job.function, error.code
                ),
                json!({"error": error}),
            ),
            options,
            now_ms(),
        ) {
            Ok(_) => Ok(()),
            Err(crate::error::Error::Fault(_)) => self.count_dropped(&job.account),
            Err(other) => Err(other),
        }
    }

    /// A message dropped because the queue was full (`onFull: "drop"`, or
    /// an automatic alert): it takes no `seq`, so `dropped` is the signal.
    pub fn count_dropped(&self, account: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE webhooks SET dropped=dropped+1 WHERE account=?",
            params![account],
        )?;
        Ok(())
    }

    /// The oldest pending message of the account starts its give-up clock
    /// when it becomes the head.
    fn promote_head(&self, account: &str, now: i64) -> Result<()> {
        self.conn.execute(
            "UPDATE webhook_messages SET head_since=?2 WHERE id=(SELECT id FROM webhook_messages \
             WHERE account=?1 AND state='pending' ORDER BY seq LIMIT 1) AND head_since IS NULL",
            params![account, now],
        )?;
        Ok(())
    }

    /// Fails heads that have been heads for `give_up_ms` (not leased), of
    /// enabled webhooks only (a disabled one keeps its queue; its clock
    /// starts again when enabled). The last retry is due at exactly
    /// `head_since + give_up_ms` ([`Store::record_webhook`]): such a head is
    /// left to it (one lease period to be taken) instead of given up first. Only heads
    /// have `head_since`: at most one row per account is read, through
    /// `webhook_expiry`. Runs at most every `expiry_every_ms`.
    fn expire_webhooks(&self, options: &WebhookOptions, now: i64) -> Result<()> {
        if now - self.webhook_expired_at.get() < options.expiry_every_ms {
            return Ok(());
        }
        self.webhook_expired_at.set(now);
        let mut stmt = self.conn.prepare(
            "SELECT m.id,m.account,m.seq,m.attempts FROM webhook_messages m
               JOIN webhooks w ON w.account=m.account AND w.enabled=1
               WHERE m.state='pending' AND m.head_since<?1 AND (m.lease_until IS NULL OR m.lease_until<=?2)
                 AND (m.next_at < m.head_since + ?3 OR m.next_at + ?4 < ?2)",
        )?;
        let old: Vec<(String, String, i64, i64)> = stmt
            .query_map(
                params![
                    now - options.give_up_ms,
                    now,
                    options.give_up_ms,
                    options.lease_ms
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?
            .collect::<rusqlite::Result<_>>()?;
        for (id, account, seq, attempts) in old {
            self.fail_message(&id, &account, "gave_up", options, now)?;
            self.log_attempt(
                &account,
                &id,
                seq,
                attempts,
                now,
                None,
                None,
                Some("gave_up"),
                "failed",
                options,
            )?;
        }
        Ok(())
    }

    fn fail_message(
        &self,
        id: &str,
        account: &str,
        error: &str,
        options: &WebhookOptions,
        now: i64,
    ) -> Result<()> {
        self.conn.execute(
            "UPDATE webhook_messages SET state='failed', lease_until=NULL, ended=?, last_error=? WHERE id=?",
            params![now, error, id],
        )?;
        self.conn.execute(
            "UPDATE webhooks SET failed_total=failed_total+1 WHERE account=?",
            params![account],
        )?;
        self.promote_head(account, now)?;
        self.conn.execute(
            "DELETE FROM webhook_messages WHERE account=?1 AND state='failed' AND id NOT IN \
             (SELECT id FROM webhook_messages WHERE account=?1 AND state='failed' ORDER BY seq DESC LIMIT ?2)",
            params![account, options.failed_keep],
        )?;
        log_failure(account, id, error);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn log_attempt(
        &self,
        account: &str,
        id: &str,
        seq: i64,
        attempt: i64,
        now: i64,
        status: Option<u16>,
        latency_ms: Option<i64>,
        error: Option<&str>,
        outcome: &str,
        options: &WebhookOptions,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO webhook_log(account,message,seq,attempt,at,status,latency_ms,error,outcome) VALUES(?,?,?,?,?,?,?,?,?)",
            params![account, id, seq, attempt, now, status, latency_ms, error, outcome],
        )?;
        self.conn.execute(
            "DELETE FROM webhook_log WHERE account=?1 AND id <= \
             (SELECT id FROM webhook_log WHERE account=?1 ORDER BY id DESC LIMIT 1 OFFSET ?2)",
            params![account, options.log_keep],
        )?;
        Ok(())
    }

    /// Leases the oldest pending message of at most `max` accounts whose
    /// head is due and not leased, signs it now and returns what the gateway
    /// sends.
    ///
    /// One index seek per configured account (its head, through
    /// `webhook_queue`), whatever the queue lengths. Slow accounts (a recent
    /// timeout) come last and take at most `max_slow` of the `max`.
    pub fn lease_webhooks(
        &self,
        max: u32,
        max_slow: u32,
        options: &WebhookOptions,
        now: i64,
    ) -> Result<Vec<Value>> {
        self.expire_webhooks(options, now)?;
        let mut stmt = self.conn.prepare_cached(
            "SELECT m.id, m.account, m.seq, m.body, m.attempts,
                    COALESCE(w.slow_until > ?1, 0) AS slow
             FROM webhooks w
             JOIN webhook_messages m ON m.id=(SELECT h.id FROM webhook_messages h
               WHERE h.account=w.account AND h.state='pending' ORDER BY h.seq LIMIT 1)
             WHERE w.enabled=1 AND m.next_at<=?1 AND (m.lease_until IS NULL OR m.lease_until<=?1)
             ORDER BY slow, m.next_at LIMIT ?2",
        )?;
        let heads: Vec<(String, String, i64, String, i64, bool)> = stmt
            .query_map(params![now, max], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get::<_, i64>(5)? != 0,
                ))
            })?
            .collect::<rusqlite::Result<_>>()?;
        drop(stmt);
        let mut leases = Vec::with_capacity(heads.len());
        let mut slow_left = max_slow;
        for (id, account, seq, body, attempts, slow) in heads {
            if slow {
                if slow_left == 0 {
                    break;
                }
                slow_left -= 1;
            }
            let Some(row) = self.webhook_row(&account)? else {
                continue;
            };
            let attempt = attempts + 1;
            self.conn.execute(
                "UPDATE webhook_messages SET attempts=?, lease_until=? WHERE id=?",
                params![attempt, now + options.lease_ms, id],
            )?;
            let mut secrets = vec![row.secret.as_str()];
            if let Some(previous) = row.previous.as_deref()
                && row.previous_until.is_some_and(|u| u > now)
            {
                secrets.push(previous);
            }
            let timestamp = now / 1000;
            leases.push(json!({
                "id": id,
                "account": account,
                "url": row.url,
                "seq": seq,
                "attempt": attempt,
                "timeoutMs": options.timeout_ms,
                "slow": slow,
                "body": body,
                "headers": {
                    "content-type": "application/json",
                    "user-agent": "zyrk-webhooks/1",
                    "x-zyrk-id": id,
                    "x-zyrk-seq": seq.to_string(),
                    "x-zyrk-delivery-attempt": attempt.to_string(),
                    "x-zyrk-signature": signature_header(&secrets, timestamp, &body),
                },
            }));
        }
        Ok(leases)
    }

    /// Records the outcome of a leased delivery. A report for a lease that
    /// is no longer current (another attempt took over) is ignored.
    pub fn record_webhook(
        &self,
        report: &Report,
        options: &WebhookOptions,
        now: i64,
    ) -> Result<bool> {
        let current: Option<(String, i64, i64, i64)> = self
            .conn
            .query_row(
                "SELECT account, seq, attempts, COALESCE(head_since, created) FROM webhook_messages WHERE id=? AND state='pending' AND lease_until IS NOT NULL",
                params![report.id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((account, seq, attempts, head_since)) = current else {
            return Ok(false);
        };
        if attempts != report.attempt {
            return Ok(false);
        }
        let error = report.error.as_deref().map(|e| {
            let mut e = e.to_string();
            e.truncate(256);
            e
        });
        let outcome = report.classify();
        let latency = report.latency_ms.map(|l| l.min(3_600_000) as i64);
        match outcome {
            Outcome::Delivered => {
                self.conn.execute(
                    "DELETE FROM webhook_messages WHERE id=?",
                    params![report.id],
                )?;
                self.promote_head(&account, now)?;
            }
            Outcome::Retry => {
                let delay = backoff_ms(options, attempts as u32).max(
                    report
                        .retry_after_ms
                        .unwrap_or(0)
                        .min(options.retry_max_ms as u64) as i64,
                );
                // The last try is due when the head reaches its give-up
                // time, not before: a message is retried for the whole
                // `give_up_ms` (24 h), whatever the backoff.
                let deadline = head_since + options.give_up_ms;
                let next = (now + delay).min(deadline);
                if now >= deadline {
                    self.fail_message(&report.id, &account, "gave_up", options, now)?;
                } else {
                    self.conn.execute(
                        "UPDATE webhook_messages SET lease_until=NULL, next_at=?, last_error=? WHERE id=?",
                        params![next, error.clone().or(report.status.map(|s| format!("http_{s}"))), report.id],
                    )?;
                }
            }
            Outcome::Failed => {
                let reason = error
                    .clone()
                    .or(report.status.map(|s| format!("http_{s}")))
                    .unwrap_or_else(|| "failed".into());
                self.fail_message(&report.id, &account, &reason, options, now)?;
            }
        }
        let gave_up = outcome == Outcome::Retry
            && self
                .conn
                .query_row(
                    "SELECT state FROM webhook_messages WHERE id=?",
                    params![report.id],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
                .as_deref()
                == Some("failed");
        let label = match outcome {
            Outcome::Delivered => "delivered",
            Outcome::Retry if gave_up => "failed",
            Outcome::Retry => "retry",
            Outcome::Failed => "failed",
        };
        self.log_attempt(
            &account,
            &report.id,
            seq,
            attempts,
            now,
            report.status,
            latency,
            error.as_deref(),
            label,
            options,
        )?;
        // A timeout marks the account slow; a delivery clears it.
        if outcome == Outcome::Delivered {
            self.conn.execute(
                "UPDATE webhooks SET slow_until=NULL WHERE account=? AND slow_until IS NOT NULL",
                params![account],
            )?;
        } else if report.error.as_deref() == Some("timeout") {
            self.conn.execute(
                "UPDATE webhooks SET slow_until=? WHERE account=?",
                params![now + options.slow_ms, account],
            )?;
        }
        // The next message of the account may go now.
        WAKE.notify_waiters();
        Ok(true)
    }

    /// `GET /v1/webhook/deliveries`: the last `limit` attempts (newest
    /// first), the pending count and the messages that failed for good.
    pub fn webhook_deliveries(&self, account: &str, limit: u32) -> Result<Value> {
        let mut stmt = self.conn.prepare(
            "SELECT message,seq,attempt,at,status,latency_ms,error,outcome FROM webhook_log WHERE account=? ORDER BY id DESC LIMIT ?",
        )?;
        let attempts: Vec<Value> = stmt
            .query_map(params![account, limit], |r| {
                Ok(json!({
                    "id": r.get::<_, String>(0)?,
                    "seq": r.get::<_, i64>(1)?,
                    "attempt": r.get::<_, i64>(2)?,
                    "at": r.get::<_, i64>(3)?,
                    "status": r.get::<_, Option<i64>>(4)?,
                    "latencyMs": r.get::<_, Option<i64>>(5)?,
                    "error": r.get::<_, Option<String>>(6)?,
                    "outcome": r.get::<_, String>(7)?,
                }))
            })?
            .collect::<rusqlite::Result<_>>()?;
        let mut stmt = self.conn.prepare(
            "SELECT id,seq,kind,created,attempts,last_error,ended FROM webhook_messages WHERE account=? AND state='failed' ORDER BY seq DESC LIMIT ?",
        )?;
        let failed: Vec<Value> = stmt
            .query_map(params![account, limit], |r| {
                Ok(json!({
                    "id": r.get::<_, String>(0)?,
                    "seq": r.get::<_, i64>(1)?,
                    "type": r.get::<_, String>(2)?,
                    "createdAt": r.get::<_, i64>(3)?,
                    "attempts": r.get::<_, i64>(4)?,
                    "error": r.get::<_, Option<String>>(5)?,
                    "failedAt": r.get::<_, Option<i64>>(6)?,
                }))
            })?
            .collect::<rusqlite::Result<_>>()?;
        let oldest: Option<i64> = self.conn.query_row(
            "SELECT MIN(created) FROM webhook_messages WHERE account=? AND state='pending'",
            params![account],
            |r| r.get(0),
        )?;
        let (pending, _) = self.webhook_counts(account)?;
        let (dropped, failed_total) = self
            .conn
            .query_row(
                "SELECT dropped, failed_total FROM webhooks WHERE account=?",
                params![account],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            )
            .optional()?
            .unwrap_or((0, 0));
        Ok(json!({
            "pending": pending,
            "oldestPendingAt": oldest,
            "dropped": dropped,
            "failedTotal": failed_total,
            "attempts": attempts,
            "failed": failed,
        }))
    }

    /// Hook for the admin snapshot (`feat/funrun-admin-observability`):
    /// accounts with a webhook, their pending and failed counts and the
    /// age of their oldest pending message.
    pub fn webhook_summary(&self, now: i64) -> Result<Value> {
        let mut stmt = self.conn.prepare(
            "SELECT w.account, w.enabled,
               (SELECT COUNT(*) FROM webhook_messages m WHERE m.account=w.account AND m.state='pending'),
               (SELECT COUNT(*) FROM webhook_messages m WHERE m.account=w.account AND m.state='failed'),
               (SELECT MIN(created) FROM webhook_messages m WHERE m.account=w.account AND m.state='pending'),
               w.dropped, w.failed_total, COALESCE(w.slow_until > ?1, 0)
             FROM webhooks w ORDER BY w.account",
        )?;
        let rows: Vec<Value> = stmt
            .query_map(params![now], |r| {
                Ok(json!({
                    "account": r.get::<_, String>(0)?,
                    "enabled": r.get::<_, i64>(1)? != 0,
                    "pending": r.get::<_, i64>(2)?,
                    "failed": r.get::<_, i64>(3)?,
                    "oldestPendingAgeMs": r.get::<_, Option<i64>>(4)?.map(|c| now - c),
                    "dropped": r.get::<_, i64>(5)?,
                    "failedTotal": r.get::<_, i64>(6)?,
                    "slow": r.get::<_, i64>(7)? != 0,
                }))
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Value::Array(rows))
    }

    /// At startup: leases of a previous process are given again at once
    /// (at least once, same `id`).
    pub fn release_webhook_leases(&self) -> Result<()> {
        self.conn.execute(
            "UPDATE webhook_messages SET lease_until=NULL WHERE state='pending' AND lease_until IS NOT NULL",
            [],
        )?;
        Ok(())
    }
}

fn log_failure(account: &str, id: &str, error: &str) {
    crate::error::log_event(
        "webhook_failed",
        &[("account", account), ("id", id), ("error", error)],
    );
}

/// What the gateway reports for one leased delivery.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Report {
    pub id: String,
    pub attempt: i64,
    /// HTTP status, when a response arrived.
    #[serde(default)]
    pub status: Option<u16>,
    #[serde(default)]
    pub latency_ms: Option<u64>,
    /// `timeout`, `connect_error`, `dns_error`, `tls_error`, `closed`,
    /// `rate_limited` (retried) or `blocked_address`, `invalid_url`,
    /// `redirect` (failed for good).
    #[serde(default)]
    pub error: Option<String>,
    /// From `Retry-After` on a 429 or 503, or the gateway's rate limit.
    #[serde(default)]
    pub retry_after_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Delivered,
    Retry,
    Failed,
}

impl Report {
    pub fn classify(&self) -> Outcome {
        match (self.status, self.error.as_deref()) {
            (Some(s), _) if (200..300).contains(&s) => Outcome::Delivered,
            (Some(408 | 429), _) => Outcome::Retry,
            (Some(s), _) if s >= 500 => Outcome::Retry,
            (Some(_), _) => Outcome::Failed,
            (
                None,
                Some(
                    "timeout" | "connect_error" | "dns_error" | "tls_error" | "closed"
                    | "rate_limited",
                ),
            ) => Outcome::Retry,
            (None, _) => Outcome::Failed,
        }
    }
}

/// `POST /internal/webhooks/lease`: answers as soon as messages are due,
/// or with an empty list after `wait` (a long poll).
pub async fn lease_wait(
    db: &Db,
    options: &WebhookOptions,
    max: u32,
    max_slow: u32,
    wait: Duration,
) -> Result<Vec<Value>> {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let notified = WAKE.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let leases = db.tx(|s| s.lease_webhooks(max, max_slow, options, now_ms()))?;
        let now = tokio::time::Instant::now();
        if !leases.is_empty() || now >= deadline {
            return Ok(leases);
        }
        // Retries come due and leases expire without a notification.
        let tick = (deadline - now).min(Duration::from_millis(250));
        tokio::select! {
            _ = &mut notified => {}
            _ = tokio::time::sleep(tick) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_matches_rfc_4231() {
        // Test case 2.
        assert_eq!(
            hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        // Test case 6: a key longer than the block.
        assert_eq!(
            hex(&hmac_sha256(
                &[0xaa; 131],
                b"Test Using Larger Than Block-Size Key - Hash Key First"
            )),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );
    }

    #[test]
    fn signatures_verify_with_either_secret_and_expire() {
        let header = signature_header(&["new", "old"], 1_000, "{\"a\":1}");
        assert!(header.starts_with("t=1000,v1="));
        assert!(verify("new", &header, "{\"a\":1}", 1_100, 300));
        assert!(verify("old", &header, "{\"a\":1}", 1_100, 300));
        assert!(!verify("other", &header, "{\"a\":1}", 1_100, 300));
        assert!(!verify("new", &header, "{\"a\":2}", 1_100, 300));
        assert!(!verify("new", &header, "{\"a\":1}", 1_400, 300));
    }

    #[test]
    fn urls() {
        assert!(check_url("https://bot.example.com/hook?x=1", false).is_ok());
        assert!(check_url("https://bot.example.com:8443/h", false).is_ok());
        assert!(check_url("https://bot.example.com:443/h", false).is_ok());
        for port in ["8080", "22", "6379", "80", "8444"] {
            let url = format!("https://bot.example.com:{port}/h");
            assert!(check_url(&url, false).is_err(), "{url}");
        }
        // Local development keeps any port.
        assert!(check_url("http://127.0.0.1:41235/h", true).is_ok());
        assert!(check_url("https://[2001:db8::1]:8443/h", false).is_err());
        assert!(check_url("https://93.184.216.34/h", false).is_err());
        assert!(check_url("http://bot.example.com/", false).is_err());
        assert!(check_url("http://127.0.0.1:9/", true).is_ok());
        assert!(check_url("https://user@bot.example.com/", false).is_err());
        assert!(check_url("https://bot.example.com:99999/", false).is_err());
        assert!(check_url("https:///x", false).is_err());
        assert!(check_url("https://a b/", false).is_err());
        assert!(check_url("ftp://x/", true).is_err());
    }

    #[test]
    fn backoff_grows_with_jitter_and_caps() {
        let o = WebhookOptions::default();
        for attempts in 1..40 {
            let exp = (1_000i64 << (attempts - 1).min(30)).min(o.retry_max_ms);
            let d = backoff_ms(&o, attempts);
            assert!(d >= exp / 2 && d <= exp, "{attempts}: {d}");
        }
    }

    #[test]
    fn classification() {
        let r = |status: Option<u16>, error: Option<&str>| {
            Report {
                status,
                error: error.map(String::from),
                ..Default::default()
            }
            .classify()
        };
        assert_eq!(r(Some(204), None), Outcome::Delivered);
        assert_eq!(r(Some(500), None), Outcome::Retry);
        assert_eq!(r(Some(429), None), Outcome::Retry);
        assert_eq!(r(Some(404), None), Outcome::Failed);
        assert_eq!(r(Some(302), Some("redirect")), Outcome::Failed);
        assert_eq!(r(None, Some("timeout")), Outcome::Retry);
        assert_eq!(r(None, Some("blocked_address")), Outcome::Failed);
    }
}
