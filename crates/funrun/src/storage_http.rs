//! User storage over HTTP (`/v1/storage/*`, proxied by the gateway as
//! `/v1/functions/storage/*`): users fetch what their functions stored, or
//! feed them a dataset, without a WebSocket.
//!
//! The account is the one `server.rs` authorized from the gateway's
//! `x-functions-account` header, never a part of the path. Bodies stream in
//! both directions (at most [`IO_BYTES`] in memory per request); a `PUT`
//! announces its size (`content-length`), which the ledger holds at once.
//!
//! | Route | |
//! | --- | --- |
//! | `GET /v1/storage/usage` | ledger usage of the three areas |
//! | `GET /v1/storage/{area}?prefix=&cursor=&limit=` | `{objects, cursor}` |
//! | `GET`/`HEAD /v1/storage/{area}/{key}` | the object (`Range`, `If-None-Match`) |
//! | `PUT /v1/storage/{area}/{key}` | stores the body (`content-type`, `x-meta-*`, `If-None-Match: *`, `If-Match`) |
//! | `DELETE /v1/storage/{area}/{key}` | 204, idempotent (`If-Match`: 412 if changed) |
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;
use std::time::Instant;

use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use funrun_proto::ipc::StorageArea;
use futures_util::StreamExt;
use serde_json::{Value, json};

use crate::engine::Engine;
use crate::error::{Error, Result};
use crate::storage::{
    Head, MAX_LIST, PutOptions, StorageCode, UserStorage, disabled, storage_error,
};

/// How a response is counted in `measurements` (see [`handle`]).
#[derive(Clone, Copy)]
enum Metered {
    /// The body's [`Meter`] records the bytes sent.
    Streaming,
    /// An upload of this many bytes.
    Written(u64),
}

/// Bytes read from disk, or gathered from the request, per blocking call.
pub const IO_BYTES: usize = 1 << 20;

fn invalid(message: &str) -> Error {
    storage_error(StorageCode::InvalidRequest, message)
}

fn not_found() -> Error {
    storage_error(
        StorageCode::NotFound,
        "No stored object has that key; list the keys before reading one",
    )
}

/// The error body, with Lakebed's status for storage codes.
pub fn failure(error: Error) -> Response {
    match &error {
        Error::Fault(f) => {
            let status = StorageCode::from_code(&f.0.code)
                .map(StorageCode::status)
                .unwrap_or_else(|| crate::error::kinds::http_status(f.kind()));
            json_reply(status, json!({"error": f.0}))
        }
        Error::Invalid { what, message } => json_reply(
            400,
            json!({"error": {"kind": "program", "code": "invalid_request", "message": format!("{what}: {message}")}}),
        ),
        Error::Internal(message) => {
            crate::error::log_event("api_error", &[("message", message)]);
            json_reply(500, json!({"error": "internal_error"}))
        }
    }
}

fn json_reply(status: u16, value: Value) -> Response {
    let mut response = (
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        value.to_string(),
    )
        .into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn area(text: &str) -> Result<StorageArea> {
    match text {
        "short" => Ok(StorageArea::Short),
        "long" => Ok(StorageArea::Long),
        "durable" => Ok(StorageArea::Durable),
        _ => Err(invalid("area: expected short, long or durable")),
    }
}

/// Percent-decodes a path or query component into UTF-8 (`+` stays `+` in
/// paths; `plus_space` turns it into a space for queries).
pub fn percent_decode(text: &str, plus_space: bool) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                let hex = text.get(i + 1..i + 3)?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 3;
            }
            b'+' if plus_space => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

fn query_param(query: &str, name: &str) -> Result<Option<String>> {
    for pair in query.split('&') {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if k == name {
            return percent_decode(v, true)
                .map(Some)
                .ok_or_else(|| invalid(&format!("{name}: invalid percent-encoding")));
        }
    }
    Ok(None)
}

/// `Tue, 15 Nov 1994 08:12:31 GMT`.
pub fn http_date(ms: i64) -> String {
    const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let day = crate::store::utc_day(ms);
    let (y, rest) = day.split_at(4);
    let month: usize = rest[1..3].parse().unwrap_or(1);
    let dom = &rest[4..6];
    let weekday = DAYS[ms.div_euclid(86_400_000).rem_euclid(7) as usize];
    let s = ms.div_euclid(1000).rem_euclid(86_400);
    format!(
        "{weekday}, {dom} {} {y} {:02}:{:02}:{:02} GMT",
        MONTHS[month - 1],
        s / 3600,
        s / 60 % 60,
        s % 60
    )
}

/// A `Range` outside the object (HTTP 416).
#[derive(Debug, PartialEq, Eq)]
pub struct Unsatisfiable;

/// One `Range: bytes=…` of an object of `size` bytes: `Ok(None)` when the
/// header is absent or not a single byte range (served whole, RFC 9110),
/// `Err(Unsatisfiable)` when it cannot be satisfied (416).
pub fn parse_range(
    header: Option<&str>,
    size: u64,
) -> std::result::Result<Option<(u64, u64)>, Unsatisfiable> {
    let Some(spec) = header.and_then(|h| h.trim().strip_prefix("bytes=")) else {
        return Ok(None);
    };
    if spec.contains(',') {
        return Ok(None);
    }
    let Some((a, b)) = spec.trim().split_once('-') else {
        return Ok(None);
    };
    let (start, end) = match (a.trim(), b.trim()) {
        ("", "") => return Ok(None),
        ("", n) => {
            let Ok(n) = n.parse::<u64>() else {
                return Ok(None);
            };
            if n == 0 {
                return Err(Unsatisfiable);
            }
            (size.saturating_sub(n), size)
        }
        (a, b) => {
            let Ok(a) = a.parse::<u64>() else {
                return Ok(None);
            };
            let end = if b.is_empty() {
                size
            } else {
                let Ok(b) = b.parse::<u64>() else {
                    return Ok(None);
                };
                if b < a {
                    return Ok(None);
                }
                (b + 1).min(size)
            };
            (a, end)
        }
    };
    if start >= size {
        return Err(Unsatisfiable);
    }
    Ok(Some((start, end)))
}

/// Headers of an object (Lakebed's serve-time defense in depth: active
/// documents are served as downloads, never rendered).
fn object_headers(head: &Head, headers: &mut HeaderMap) {
    let active = ["html", "javascript", "ecmascript"]
        .iter()
        .any(|t| head.content_type.contains(t));
    // XML documents (SVG included) can carry script: never rendered inline.
    let xml = head.content_type.ends_with("+xml")
        || head.content_type == "text/xml"
        || head.content_type == "application/xml";
    let content_type = if active {
        crate::storage::DEFAULT_CONTENT_TYPE
    } else {
        head.content_type.as_str()
    };
    let mut set = |name: &str, value: &str| {
        if let (Ok(name), Ok(value)) = (
            header::HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            headers.insert(name, value);
        }
    };
    set("content-type", content_type);
    if active || xml {
        set("content-disposition", "attachment");
    }
    set("etag", &format!("\"{}\"", head.etag));
    set("last-modified", &http_date(head.written_at));
    if head.expires_at != crate::storage::NEVER {
        set("x-expires-at", &crate::storage::iso_ms(head.expires_at));
    }
    set("accept-ranges", "bytes");
    set("cache-control", "private, no-store");
    set("x-content-type-options", "nosniff");
    set("content-security-policy", "default-src 'none'; sandbox");
    for (name, value) in &head.metadata {
        set(&format!("x-meta-{name}"), value);
    }
}

/// `If-Match: "<etag>"` (or `*`, any existing object), quotes and `W/` dropped.
fn if_match(headers: &HeaderMap) -> Result<Option<String>> {
    let Some(value) = headers.get(header::IF_MATCH) else {
        return Ok(None);
    };
    let value = value
        .to_str()
        .map_err(|_| invalid("if-match: expected one etag"))?
        .trim();
    if value.contains(',') {
        return Err(invalid("if-match: expected one etag"));
    }
    let etag = value.trim_start_matches("W/").trim_matches('"');
    if etag.is_empty() {
        return Err(invalid("if-match: expected one etag"));
    }
    Ok(Some(etag.to_string()))
}

fn etag_matches(if_none_match: Option<&str>, etag: &str) -> bool {
    if_none_match.is_some_and(|h| {
        h.split(',').any(|t| {
            let t = t.trim();
            t == "*" || t.trim_start_matches("W/") == format!("\"{etag}\"")
        })
    })
}

#[allow(clippy::too_many_arguments)]
/// Serves `/v1/storage/*` for `account` (already authorized). `rest` are
/// the raw path segments after `storage`.
pub async fn handle(
    engine: &Arc<Engine>,
    account: &str,
    method: &Method,
    rest: &[&str],
    query: &str,
    headers: &HeaderMap,
    body: Body,
    deadline: Instant,
) -> Response {
    let started = Instant::now();
    let routed = route(
        engine, account, method, rest, query, headers, body, deadline,
    )
    .await;
    let response = match routed {
        Ok(response) => response,
        Err(error) => failure(error),
    };
    match response.extensions().get::<Metered>() {
        // A download records itself when its body ends (bytes sent).
        Some(Metered::Streaming) => {}
        Some(Metered::Written(n)) => measure(engine, account, 0, *n, started),
        None => measure(engine, account, 0, 0, started),
    }
    response
}

#[allow(clippy::too_many_arguments)]
async fn route(
    engine: &Arc<Engine>,
    account: &str,
    method: &Method,
    rest: &[&str],
    query: &str,
    headers: &HeaderMap,
    body: Body,
    deadline: Instant,
) -> Result<Response> {
    let Some(storage) = engine.storage.clone() else {
        return Err(disabled());
    };
    // A few requests of the account at once, and a server-wide bound below
    // the connection limit: slow transfers never take every connection.
    let slot = storage.enter_http(account)?;
    let text = |name: header::HeaderName| headers.get(name).and_then(|v| v.to_str().ok());
    match (rest, method) {
        (["usage"], &Method::GET) => {
            let account = account.to_string();
            let usage = blocking(move || {
                Ok(json!({
                    "short": storage.usage_json(&account, StorageArea::Short)?,
                    "long": storage.usage_json(&account, StorageArea::Long)?,
                    "durable": storage.usage_json(&account, StorageArea::Durable)?,
                }))
            })
            .await?;
            Ok(json_reply(200, usage))
        }
        ([a], &Method::GET) => {
            let area = area(a)?;
            let prefix = query_param(query, "prefix")?.unwrap_or_default();
            let after = query_param(query, "cursor")?.filter(|c| !c.is_empty());
            let limit = match query_param(query, "limit")? {
                None => MAX_LIST,
                Some(l) => l
                    .parse::<u32>()
                    .ok()
                    .filter(|l| (1..=MAX_LIST).contains(l))
                    .ok_or_else(|| invalid("limit: expected 1 to 1000"))?,
            };
            let account = account.to_string();
            let page = blocking(move || {
                let (objects, cursor) =
                    storage.list(&account, area, &prefix, after.as_deref(), limit)?;
                Ok(json!({
                    "objects": objects.iter().map(Head::summary).collect::<Vec<_>>(),
                    "cursor": cursor,
                }))
            })
            .await?;
            Ok(json_reply(200, page))
        }
        ([a, key @ ..], _) if !key.is_empty() => {
            let area = area(a)?;
            let key = percent_decode(&key.join("/"), false)
                .ok_or_else(|| invalid("key: invalid percent-encoding or UTF-8"))?;
            crate::storage::check_key("key", &key, false)?;
            match *method {
                Method::GET | Method::HEAD => {
                    let head_only = *method == Method::HEAD;
                    let range = text(header::RANGE).map(str::to_string);
                    let if_none_match = text(header::IF_NONE_MATCH).map(str::to_string);
                    read(
                        engine,
                        storage,
                        slot,
                        account,
                        area,
                        key,
                        range,
                        if_none_match,
                        head_only,
                    )
                    .await
                }
                Method::PUT => write(storage, account, area, key, headers, body, deadline).await,
                Method::DELETE => {
                    let account = account.to_string();
                    let if_match = if_match(headers)?;
                    blocking(move || {
                        storage.delete_if(&account, area, &key, if_match.as_deref())?;
                        Ok(Value::Null)
                    })
                    .await?;
                    Ok(StatusCode::NO_CONTENT.into_response())
                }
                _ => Ok(json_reply(405, json!({"error": "method_not_allowed"}))),
            }
        }
        _ => Ok(json_reply(404, json!({"error": "not_found"}))),
    }
}

async fn blocking<T: Send + 'static>(
    run: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(run)
        .await
        .map_err(|e| Error::Internal(format!("storage task: {e}")))?
}

fn measure(engine: &Engine, account: &str, read: u64, written: u64, started: Instant) {
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    if let Err(error) = engine
        .db
        .tx(|s| s.measure_storage(account, read, written, ms))
    {
        crate::error::log_event("measure_error", &[("message", &error.to_string())]);
    }
}

/// Counts the bytes of a download as they are handed to the connection, and
/// records them when the body ends or is dropped (client gone mid-way):
/// only what was actually sent is counted.
struct Meter {
    engine: Arc<Engine>,
    account: String,
    started: Instant,
    sent: u64,
    /// The account's HTTP storage slot, held until the body is sent.
    _slot: crate::storage::HttpSlot,
}

impl Drop for Meter {
    fn drop(&mut self) {
        measure(&self.engine, &self.account, self.sent, 0, self.started);
    }
}

#[allow(clippy::too_many_arguments)]
async fn read(
    engine: &Arc<Engine>,
    storage: Arc<UserStorage>,
    slot: crate::storage::HttpSlot,
    account: &str,
    area: StorageArea,
    key: String,
    range: Option<String>,
    if_none_match: Option<String>,
    head_only: bool,
) -> Result<Response> {
    let owner = account.to_string();
    let opener = storage.clone();
    let found = blocking(move || opener.open_object(&owner, area, &key)).await?;
    let Some((head, mut file)) = found else {
        return Err(not_found());
    };
    let mut response = Response::new(Body::empty());
    object_headers(&head, response.headers_mut());
    if etag_matches(if_none_match.as_deref(), &head.etag) {
        *response.status_mut() = StatusCode::NOT_MODIFIED;
        response.headers_mut().remove(header::CONTENT_TYPE);
        return Ok(response);
    }
    let (start, end) = match parse_range(range.as_deref(), head.size) {
        Ok(None) => (0, head.size),
        Ok(Some((start, end))) => {
            *response.status_mut() = StatusCode::PARTIAL_CONTENT;
            response.headers_mut().insert(
                header::CONTENT_RANGE,
                HeaderValue::from_str(&format!("bytes {start}-{}/{}", end - 1, head.size))
                    .expect("ASCII"),
            );
            (start, end)
        }
        Err(Unsatisfiable) => {
            let mut response = json_reply(
                416,
                json!({"error": {"kind": "program", "code": "invalid_request", "message": "Range not satisfiable"}}),
            );
            response.headers_mut().insert(
                header::CONTENT_RANGE,
                HeaderValue::from_str(&format!("bytes */{}", head.size)).expect("ASCII"),
            );
            return Ok(response);
        }
    };
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&(end - start).to_string()).expect("ASCII"),
    );
    if head_only {
        return Ok(response);
    }
    file.seek(SeekFrom::Start(start))
        .map_err(|e| storage_error(StorageCode::Unavailable, &format!("storage read: {e}")))?;
    let meter = Meter {
        engine: engine.clone(),
        account: account.to_string(),
        started: Instant::now(),
        sent: 0,
        _slot: slot,
    };
    // A reader slower than `http_min_bytes_per_sec` is cut (its connection
    // goes back to the others); the account's I/O rate paces each chunk.
    let cut_at = storage.http_deadline(end - start);
    // One blocking read of at most IO_BYTES per chunk sent.
    let stream = futures_util::stream::unfold(
        (Some(file), end - start, meter),
        move |(file, left, mut meter)| {
            let storage = storage.clone();
            async move {
                let mut file = file?;
                if left == 0 {
                    return None;
                }
                let n = left.min(IO_BYTES as u64) as usize;
                if Instant::now() > cut_at {
                    let slow = std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "the client reads too slowly",
                    );
                    return Some((Err(slow), (None, 0, meter)));
                }
                match storage.io_delay(&meter.account, n as u64) {
                    Ok(wait) if !wait.is_zero() => tokio::time::sleep(wait).await,
                    Ok(_) => {}
                    Err(e) => {
                        return Some((Err(std::io::Error::other(e.to_string())), (None, 0, meter)));
                    }
                }
                let read = tokio::task::spawn_blocking(move || {
                    let mut buf = vec![0u8; n];
                    let result = file.read_exact(&mut buf);
                    (file, buf, result)
                })
                .await;
                match read {
                    Ok((file, buf, Ok(()))) => {
                        meter.sent += buf.len() as u64;
                        Some((
                            Ok::<_, std::io::Error>(Bytes::from(buf)),
                            (Some(file), left - n as u64, meter),
                        ))
                    }
                    Ok((_, _, Err(e))) => Some((Err(e), (None, 0, meter))),
                    Err(e) => Some((Err(std::io::Error::other(e)), (None, 0, meter))),
                }
            }
        },
    );
    *response.body_mut() = Body::from_stream(stream);
    response.extensions_mut().insert(Metered::Streaming);
    Ok(response)
}

#[allow(clippy::too_many_arguments)]
async fn write(
    storage: Arc<UserStorage>,
    account: &str,
    area: StorageArea,
    key: String,
    headers: &HeaderMap,
    body: Body,
    deadline: Instant,
) -> Result<Response> {
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .ok_or_else(|| invalid("content-length: required (the size is reserved up front)"))?;
    // `If-None-Match: *` is ifAbsent; an etag there would mean "unless it is
    // this version", which no write needs: refused rather than ignored.
    if let Some(value) = headers.get(header::IF_NONE_MATCH)
        && value.as_bytes() != b"*"
    {
        return Err(invalid(
            "if-none-match: only * (create if absent) is supported on PUT; use if-match for versions",
        ));
    }
    let mut options = PutOptions {
        content_type: headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
        if_absent: headers
            .get(header::IF_NONE_MATCH)
            .is_some_and(|v| v.as_bytes() == b"*"),
        if_match: if_match(headers)?,
        ..PutOptions::default()
    };
    for (name, value) in headers {
        if let Some(meta) = name.as_str().strip_prefix("x-meta-") {
            let value = value
                .to_str()
                .map_err(|_| invalid("metadata: values are printable ASCII"))?;
            options.metadata.insert(meta.to_string(), value.to_string());
        }
    }
    // At least `http_min_bytes_per_sec` once the grace period is over: a
    // trickling upload never holds its slot and connection for long.
    let deadline = deadline.min(storage.http_deadline(declared));
    let owner = account.to_string();
    let uploader = storage.clone();
    let mut upload =
        blocking(move || uploader.upload(&owner, area, &key, options, Some(declared))).await?;
    let mut stream = body.into_data_stream();
    let mut buffer: Vec<u8> = Vec::with_capacity(IO_BYTES.min(declared as usize));
    let flush = |mut upload: crate::storage::Upload, data: Vec<u8>| async move {
        blocking(move || {
            let result = upload.write(&data);
            Ok((upload, result))
        })
        .await
    };
    loop {
        let next = tokio::time::timeout_at(deadline.into(), stream.next())
            .await
            .map_err(|_| {
                storage_error(
                    StorageCode::InvalidRequest,
                    "The upload did not arrive in time; nothing was stored",
                )
            })?;
        match next {
            Some(Ok(bytes)) => {
                if upload.written() + (buffer.len() + bytes.len()) as u64 > declared {
                    return Err(invalid("upload: more bytes than content-length"));
                }
                buffer.extend_from_slice(&bytes);
                if buffer.len() >= IO_BYTES {
                    let wait = storage.io_delay(account, buffer.len() as u64)?;
                    tokio::time::sleep(wait).await;
                    let data = std::mem::take(&mut buffer);
                    let (u, result) = flush(upload, data).await?;
                    upload = u;
                    result?;
                }
            }
            Some(Err(_)) => return Err(invalid("upload: the request body was interrupted")),
            None => break,
        }
    }
    if !buffer.is_empty() {
        let (u, result) = flush(upload, buffer).await?;
        upload = u;
        result?;
    }
    let head = blocking(move || upload.commit()).await?;
    let mut response = json_reply(201, head.to_json());
    response
        .extensions_mut()
        .insert(Metered::Written(head.size));
    response.headers_mut().insert(
        header::ETAG,
        HeaderValue::from_str(&format!("\"{}\"", head.etag)).expect("ASCII"),
    );
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges() {
        assert_eq!(parse_range(None, 10), Ok(None));
        assert_eq!(parse_range(Some("bytes=0-3"), 10), Ok(Some((0, 4))));
        assert_eq!(parse_range(Some("bytes=5-"), 10), Ok(Some((5, 10))));
        assert_eq!(parse_range(Some("bytes=-3"), 10), Ok(Some((7, 10))));
        assert_eq!(parse_range(Some("bytes=2-100"), 10), Ok(Some((2, 10))));
        assert_eq!(parse_range(Some("bytes=10-"), 10), Err(Unsatisfiable));
        assert_eq!(parse_range(Some("bytes=-0"), 10), Err(Unsatisfiable));
        assert_eq!(parse_range(Some("bytes=0-1,4-5"), 10), Ok(None));
        assert_eq!(parse_range(Some("items=0-1"), 10), Ok(None));
        assert_eq!(parse_range(Some("bytes=5-2"), 10), Ok(None));
    }

    #[test]
    fn decoding_and_dates() {
        assert_eq!(percent_decode("a%2Fb%20c+d", false).unwrap(), "a/b c+d");
        assert_eq!(percent_decode("a+b", true).unwrap(), "a b");
        assert_eq!(percent_decode("%e9", false), None);
        assert_eq!(percent_decode("%C3%A9", false).unwrap(), "é");
        assert_eq!(percent_decode("%4", false), None);
        assert_eq!(http_date(784_887_151_000), "Tue, 15 Nov 1994 08:12:31 GMT");
        assert_eq!(http_date(0), "Thu, 01 Jan 1970 00:00:00 GMT");
    }

    #[test]
    fn etags() {
        assert!(etag_matches(Some("\"abc\""), "abc"));
        assert!(etag_matches(Some("W/\"x\", \"abc\""), "abc"));
        assert!(etag_matches(Some("*"), "abc"));
        assert!(!etag_matches(Some("\"abd\""), "abc"));
        assert!(!etag_matches(None, "abc"));
    }
}
