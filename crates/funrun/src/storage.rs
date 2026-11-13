//! User storage: per-account object areas (`short`, `long`) with a quota and
//! a lifetime counted from each object's last write. Its surface follows
//! Lakebed's storage (`lakebed/dist/storage.d.ts`): `put(key, body, {
//! contentType, metadata, ifAbsent })`, `get`, `head`, `delete`, `list(prefix,
//! { maxObjects })`, the same error codes ([`StorageCode`]) and a ledger of
//! reservations (`reserved` → `writing` → committed, `deleting`, `recover`)
//! with the same usage split ([`LedgerUsage`]).
//!
//! It is served by the orchestrator only: to functions over the sandbox
//! socket ([`funrun_proto::ipc::HostOp`] `Storage*`) and to users over HTTP
//! (`/v1/storage/*`, see `server.rs`). The account always comes from the
//! orchestrator (the attempt's job, or the gateway's `x-functions-account`),
//! never from a key or a path.
//!
//! # Layout (under `FUNRUN_STORAGE_DIR`)
//!
//! - `index.sqlite`: its own SQLite database (WAL, `synchronous=FULL`), apart
//!   from the job database so storage traffic never holds the scheduler's
//!   write lock. `items` (committed objects, indexed by expiry), `usage`
//!   (committed bytes and objects per account and area) and `ledger` (every
//!   object that is not simply committed: `reserved`, `writing`, `deleting`).
//! - `blobs/<account shard>/<blob id>`: one file per object, named by a
//!   random id. Keys are only ever SQL strings: nothing sent becomes a path.
//! - `tmp/<blob id>`: objects being written.
//!
//! # Ledger and crash safety
//!
//! A write is first `reserved` in the ledger (quota checked, bytes held),
//! then `writing` once its temporary file exists; its chunks go to `tmp/`,
//! are fsynced, then one transaction checks the quota exactly, records the
//! object, deletes the ledger entry and moves the object it replaces to
//! `deleting`; only then is the file renamed into `blobs/`. Deletions and
//! expiries also pass through `deleting` until the file is unlinked.
//! [`UserStorage::open`] runs `recover`: committed objects still in `tmp/`
//! are renamed into place (`recovered`), `reserved` and `writing` entries are
//! cancelled (their files deleted) and `deleting` ones finished. A reader
//! sees the old object or the new one, never a mix.
//!
//! # Quotas
//!
//! Every check happens under one mutex, against committed + reserved +
//! writing + deleting bytes (Lakebed's `usedBytes`): the committed bytes of
//! an area never exceed its quota, whatever the number of parallel writers.
//! The global disk cap counts the same bytes for all accounts.
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use funrun_proto::ipc::{STORAGE_CHUNK_BYTES, StorageArea};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use crate::error::{Error, Failure, Fault, Kind, Result, log_event};
use crate::model::{now_ms, random_id, sha256_hex};

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const GIB: u64 = 1024 * MIB;

/// Quota and lifetime of one area.
#[derive(Clone, Debug, PartialEq)]
pub struct AreaOptions {
    pub quota_bytes: u64,
    /// Each object expires this long after its last write (reads do not
    /// count); `None`: never (`durable`).
    pub ttl_ms: Option<i64>,
    /// Objects of the area per account (index rows and files stay bounded
    /// even for empty objects).
    pub max_objects: u64,
}

impl AreaOptions {
    /// When an object written (or touched) at `now` expires.
    pub fn expiry(&self, now: i64) -> i64 {
        self.ttl_ms.map_or(NEVER, |ttl| now + ttl)
    }
}

/// Quota cost of an object of `size` bytes with `overhead` key and metadata
/// bytes: at least `min` (`StorageOptions::min_object_bytes`) plus the
/// overhead, so empty objects are not free (index row, file, inode).
pub fn charge(size: u64, overhead: u64, min: u64) -> u64 {
    size.max(min) + overhead
}

fn metadata_bytes(metadata: &BTreeMap<String, String>) -> u64 {
    metadata
        .iter()
        .map(|(k, v)| (k.len() + v.len()) as u64)
        .sum()
}

/// `expires_at` of objects that never expire: no sweep or read ever reaches it.
pub const NEVER: i64 = i64::MAX;

fn expiry_json(expires_at: i64) -> Value {
    if expires_at == NEVER {
        Value::Null
    } else {
        expires_at.into()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct StorageOptions {
    /// `None`: storage is disabled and every op fails with `unavailable`.
    pub dir: Option<PathBuf>,
    pub short: AreaOptions,
    pub long: AreaOptions,
    /// Never expires: state that must outlive any outage (positions, journals).
    pub durable: AreaOptions,
    /// Largest object (Lakebed's `STORAGE_MAX_FILE_BYTES`).
    pub max_object_bytes: u64,
    /// Bytes of all the accounts (committed and in the ledger): writes are
    /// refused beyond, before the volume fills.
    pub disk_cap_bytes: u64,
    /// Of `disk_cap_bytes`, kept for `durable` writes (positions, journals):
    /// `short` and `long` stop this much before the cap, so a full server
    /// still takes durable writes.
    pub durable_reserve_bytes: u64,
    /// Bytes per second one account reads and writes (functions and HTTP
    /// together); a burst of one second is allowed. 0: no limit.
    pub account_io_bytes_per_sec: u64,
    /// HTTP storage requests of one account at once, and of all accounts
    /// (below the server's connections: other routes always get some).
    pub http_per_account: usize,
    pub http_global: usize,
    /// An HTTP transfer moves at least this many bytes per second after its
    /// first `http_grace_ms`, or it is cut.
    pub http_min_bytes_per_sec: u64,
    pub http_grace_ms: u64,
    /// Writes are also refused when the volume has less free space than this.
    pub min_free_bytes: u64,
    /// Least quota an object costs (see [`charge`]).
    pub min_object_bytes: u64,
    /// Uploads in progress per execution.
    pub max_uploads: usize,
    /// Expired objects deleted per sweep transaction.
    pub sweep_batch: u32,
    pub sweep_interval_ms: u64,
    /// An HTTP upload (`PUT`) must arrive within this.
    pub upload_ms: u64,
}

impl Default for StorageOptions {
    fn default() -> Self {
        Self {
            dir: None,
            short: AreaOptions {
                quota_bytes: GIB,
                ttl_ms: Some(24 * 3_600_000),
                max_objects: 100_000,
            },
            long: AreaOptions {
                quota_bytes: 500 * MIB,
                ttl_ms: Some(7 * 24 * 3_600_000),
                max_objects: 100_000,
            },
            durable: AreaOptions {
                quota_bytes: 50 * MIB,
                ttl_ms: None,
                max_objects: 100_000,
            },
            max_object_bytes: 64 * MIB,
            // The whole server has 200 GB of disk (THP2 included).
            disk_cap_bytes: 50 * GIB,
            durable_reserve_bytes: 5 * GIB,
            account_io_bytes_per_sec: 64 * MIB,
            http_per_account: 4,
            http_global: 32,
            http_min_bytes_per_sec: 64 * KIB,
            http_grace_ms: 10_000,
            min_free_bytes: 10 * GIB,
            min_object_bytes: 4096,
            max_uploads: 4,
            sweep_batch: 1000,
            sweep_interval_ms: 30_000,
            upload_ms: 300_000,
        }
    }
}

impl StorageOptions {
    pub fn area(&self, area: StorageArea) -> &AreaOptions {
        match area {
            StorageArea::Short => &self.short,
            StorageArea::Long => &self.long,
            StorageArea::Durable => &self.durable,
        }
    }
}

/// Longest key (and prefix), in UTF-8 bytes.
pub const MAX_KEY_BYTES: usize = 512;
/// Most objects per `list` call.
pub const MAX_LIST: u32 = 1000;
/// Metadata: entries, name and value bytes, total bytes. Names are
/// `[a-z0-9-]` and values printable ASCII so that they travel as HTTP
/// headers (`x-meta-<name>`).
pub const MAX_METADATA_ENTRIES: usize = 16;
pub const MAX_METADATA_NAME: usize = 64;
pub const MAX_METADATA_VALUE: usize = 1024;
pub const MAX_METADATA_BYTES: usize = 4096;
pub const DEFAULT_CONTENT_TYPE: &str = "application/octet-stream";

// ---- errors -------------------------------------------------------------

/// Lakebed's `StorageErrorCode`, plus what a TTL area and a chunked API add.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageCode {
    QuotaExceeded,
    TooLarge,
    NotFound,
    InvalidRequest,
    Forbidden,
    Unavailable,
    BlockedType,
    /// `ifAbsent` and the key exists (Lakebed: a provider error).
    AlreadyExists,
    /// The object was replaced between two chunks of one read (SDK side).
    ValueChanged,
    /// The execution's storage byte budget (`ExecLimits::storage_bytes`).
    IoLimit,
    /// Too many `writer()`s open in one execution.
    UploadLimit,
    /// `ifMatch` / `If-Match` and the object changed (or is absent).
    PreconditionFailed,
    /// The account's storage I/O rate (`account_io_bytes_per_sec`).
    RateLimited,
    /// Too many HTTP storage requests of the account (or the server) at once.
    Busy,
}

const ALL_CODES: [StorageCode; 14] = [
    StorageCode::QuotaExceeded,
    StorageCode::TooLarge,
    StorageCode::NotFound,
    StorageCode::InvalidRequest,
    StorageCode::Forbidden,
    StorageCode::Unavailable,
    StorageCode::BlockedType,
    StorageCode::AlreadyExists,
    StorageCode::ValueChanged,
    StorageCode::IoLimit,
    StorageCode::UploadLimit,
    StorageCode::PreconditionFailed,
    StorageCode::RateLimited,
    StorageCode::Busy,
];

impl StorageCode {
    pub fn as_str(self) -> &'static str {
        match self {
            StorageCode::QuotaExceeded => "quota_exceeded",
            StorageCode::TooLarge => "too_large",
            StorageCode::NotFound => "not_found",
            StorageCode::InvalidRequest => "invalid_request",
            StorageCode::Forbidden => "forbidden",
            StorageCode::Unavailable => "unavailable",
            StorageCode::BlockedType => "blocked_type",
            StorageCode::AlreadyExists => "already_exists",
            StorageCode::ValueChanged => "value_changed",
            StorageCode::IoLimit => "io_limit",
            StorageCode::UploadLimit => "upload_limit",
            StorageCode::PreconditionFailed => "precondition_failed",
            StorageCode::RateLimited => "storage_rate_limited",
            StorageCode::Busy => "storage_busy",
        }
    }

    pub fn from_code(code: &str) -> Option<StorageCode> {
        ALL_CODES.into_iter().find(|c| c.as_str() == code)
    }

    /// HTTP status (Lakebed's `STATUS_BY_CODE` for its seven codes).
    pub fn status(self) -> u16 {
        match self {
            StorageCode::BlockedType => 415,
            StorageCode::Forbidden => 403,
            StorageCode::InvalidRequest => 400,
            StorageCode::NotFound => 404,
            StorageCode::QuotaExceeded | StorageCode::TooLarge => 413,
            StorageCode::Unavailable => 503,
            StorageCode::AlreadyExists | StorageCode::ValueChanged => 409,
            StorageCode::IoLimit
            | StorageCode::UploadLimit
            | StorageCode::RateLimited
            | StorageCode::Busy => 429,
            StorageCode::PreconditionFailed => 412,
        }
    }

    /// The kind an execution sees (a limit is not retried, an I/O failure is).
    fn kind(self) -> Kind {
        match self {
            StorageCode::QuotaExceeded
            | StorageCode::TooLarge
            | StorageCode::IoLimit
            | StorageCode::UploadLimit
            | StorageCode::RateLimited
            | StorageCode::Busy => Kind::Limit,
            StorageCode::Unavailable => Kind::Infrastructure,
            _ => Kind::Program,
        }
    }
}

pub fn storage_error(code: StorageCode, message: &str) -> Error {
    storage_error_kind(code, code.kind(), message)
}

fn storage_error_kind(code: StorageCode, kind: Kind, message: &str) -> Error {
    Error::Fault(Fault(Failure::new(kind, code.as_str(), message)))
}

fn invalid(message: &str) -> Error {
    storage_error(StorageCode::InvalidRequest, message)
}

/// The server is full or storage is off: `unavailable` like Lakebed, but
/// not retried by the scheduler (a retry would not help).
fn unavailable_not_retried(message: &str) -> Error {
    storage_error_kind(StorageCode::Unavailable, Kind::Limit, message)
}

/// An I/O failure: our fault, `unavailable` (logged).
fn io_fault(what: &str, error: std::io::Error) -> Error {
    log_event(
        "storage_error",
        &[("what", what), ("message", &error.to_string())],
    );
    storage_error(
        StorageCode::Unavailable,
        "The storage did not answer, so this request has no confirmed result; retry it",
    )
}

pub fn disabled() -> Error {
    unavailable_not_retried("User storage is not enabled on this server")
}

fn full() -> Error {
    unavailable_not_retried("User storage is full on this server; try again later")
}

/// Separates an account from the replay whose storage space it names
/// (account ids never hold `#`).
const SCRATCH: &str = "#replay:";

/// The storage space of a replay (`crate::replay`): `ctx.storage` of its
/// executions reads and writes there (all three areas, as usual), never
/// the account's real objects. It counts in the account's `short` quota
/// while the replay runs and is deleted when it ends
/// ([`UserStorage::drop_account`]; at start for replays a restart ended).
pub fn scratch_account(account: &str, replay: &str) -> String {
    format!("{account}{SCRATCH}{replay}")
}

/// The account of a replay's storage space.
fn scratch_owner(account: &str) -> Option<&str> {
    account.split_once(SCRATCH).map(|(owner, _)| owner)
}

fn quota_error(account: &str, area: StorageArea, quota: u64) -> Error {
    if scratch_owner(account).is_some() {
        return storage_error(
            StorageCode::QuotaExceeded,
            &format!(
                "A replay's storage counts in the short area of the account, limited to {quota} bytes; \
                 delete objects you no longer need"
            ),
        );
    }
    storage_error(
        StorageCode::QuotaExceeded,
        &format!(
            "The {} storage area is limited to {quota} bytes per account; delete objects you no longer need",
            area.as_str()
        ),
    )
}

/// `If-Match`: the live etag is `expected`, or any live object for `*`.
fn etag_matches(live: Option<&str>, expected: &str) -> bool {
    live.is_some_and(|etag| expected == "*" || etag == expected)
}

/// fsync of a directory: makes a create, rename or unlink in it durable.
fn sync_dir(dir: &Path) -> std::io::Result<()> {
    File::open(dir)?.sync_all()
}

fn precondition_failed() -> Error {
    storage_error(
        StorageCode::PreconditionFailed,
        "The object changed (its etag differs) or is absent; read it again",
    )
}

fn too_large(max: u64) -> Error {
    storage_error(
        StorageCode::TooLarge,
        &format!("A stored object is limited to {max} bytes; split it into parts"),
    )
}

// ---- validation ---------------------------------------------------------

/// Keys are 1 to 512 bytes of UTF-8 without control characters. They are
/// never paths (see the module docs); the rule keeps them printable.
pub fn check_key(what: &str, key: &str, empty: bool) -> Result<()> {
    if (!empty && key.is_empty()) || key.len() > MAX_KEY_BYTES {
        return Err(invalid(&format!(
            "{what}: expected 1 to 512 bytes of UTF-8"
        )));
    }
    if key.chars().any(|c| c.is_control()) {
        return Err(invalid(&format!(
            "{what}: control characters are not allowed"
        )));
    }
    Ok(())
}

/// Lakebed's `sanitizeContentType`: `type/subtype` in lower case, parameters
/// dropped, anything else `application/octet-stream`.
pub fn sanitize_content_type(value: Option<&str>) -> String {
    let Some(value) = value else {
        return DEFAULT_CONTENT_TYPE.into();
    };
    let normalized = value
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let part = |s: &str| {
        let b = s.as_bytes();
        !b.is_empty()
            && b[0].is_ascii_alphanumeric()
            && b.iter()
                .all(|c| c.is_ascii_alphanumeric() || b".+-".contains(c))
    };
    match normalized.split_once('/') {
        Some((t, s)) if normalized.len() <= 127 && part(t) && part(s) => normalized,
        _ => DEFAULT_CONTENT_TYPE.into(),
    }
}

/// Lakebed's `STORAGE_BLOCKED_CONTENT_TYPES`.
pub const BLOCKED_CONTENT_TYPES: &[&str] = &[
    "text/html",
    "application/xhtml+xml",
    "text/javascript",
    "application/javascript",
    "application/x-javascript",
    "text/ecmascript",
    "application/ecmascript",
    "application/x-msdownload",
    "application/x-msdos-program",
    "application/vnd.microsoft.portable-executable",
    "application/bat",
    "application/x-bat",
    "application/cmd",
    "application/x-cmd",
    "application/x-executable",
    "application/x-elf",
    "application/x-mach-binary",
    "application/x-sh",
    "text/x-sh",
    "application/x-shellscript",
    "text/x-shellscript",
    "application/x-csh",
    "text/x-csh",
    "application/x-perl",
    "text/x-perl",
    "application/x-python",
    "text/x-python",
    "application/x-python-script",
    "text/x-python-script",
    "application/x-tcl",
    "text/x-tcl",
    "application/java-archive",
    "application/x-java-archive",
    "application/x-java-vm",
    "application/x-iso9660-image",
    "application/x-apple-diskimage",
    "application/x-dmg",
    "application/vnd.apple.installer+xml",
    "application/vnd.android.package-archive",
    "application/x-ms-application",
];

/// Bytes [`detect_blocked_content`] looks at.
pub const SNIFF_BYTES: usize = 32;

/// Lakebed's `detectBlockedContent`: executables (PE, ELF, Mach-O, Java
/// class, shebang) and HTML by their first bytes.
pub fn detect_blocked_content(body: &[u8]) -> Option<&'static str> {
    const EXECUTABLES: &[&[u8]] = &[
        &[0x4d, 0x5a],
        &[0x7f, 0x45, 0x4c, 0x46],
        &[0xfe, 0xed, 0xfa, 0xce],
        &[0xfe, 0xed, 0xfa, 0xcf],
        &[0xce, 0xfa, 0xed, 0xfe],
        &[0xcf, 0xfa, 0xed, 0xfe],
        &[0xca, 0xfe, 0xba, 0xbe],
        &[0xca, 0xfe, 0xba, 0xbf],
        &[0x23, 0x21],
    ];
    if EXECUTABLES.iter().any(|s| body.starts_with(s)) {
        return Some("executable");
    }
    let mut start = if body.starts_with(&[0xef, 0xbb, 0xbf]) {
        3
    } else {
        0
    };
    while start < body.len() && matches!(body[start], 0x09 | 0x0a | 0x0d | 0x20) {
        start += 1;
    }
    let end = (start + 16).min(body.len());
    let prefix = String::from_utf8_lossy(&body[start..end]).to_ascii_lowercase();
    if ["<!doctype html", "<html", "<script"]
        .iter()
        .any(|p| prefix.starts_with(p))
    {
        return Some("html");
    }
    None
}

fn blocked() -> Error {
    storage_error(
        StorageCode::BlockedType,
        "Storage refuses executables, HTML and scripts; store data files instead",
    )
}

/// What a write declares (Lakebed's `StoragePutOptions`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PutOptions {
    pub content_type: Option<String>,
    pub metadata: BTreeMap<String, String>,
    pub if_absent: bool,
    /// Write only if the live object has this etag (checked under the
    /// ledger lock, in the commit itself).
    pub if_match: Option<String>,
}

impl PutOptions {
    /// Sanitized content type, refused when blocked; metadata checked.
    fn validate(&self) -> Result<String> {
        let content_type = sanitize_content_type(self.content_type.as_deref());
        if BLOCKED_CONTENT_TYPES.contains(&content_type.as_str()) {
            return Err(blocked());
        }
        if self.metadata.len() > MAX_METADATA_ENTRIES {
            return Err(invalid("metadata: at most 16 entries"));
        }
        let mut total = 0;
        for (name, value) in &self.metadata {
            let name_ok = !name.is_empty()
                && name.len() <= MAX_METADATA_NAME
                && name
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-');
            if !name_ok {
                return Err(invalid(
                    "metadata: names are 1 to 64 characters of a-z, 0-9 and -",
                ));
            }
            if value.len() > MAX_METADATA_VALUE || !value.bytes().all(|c| (0x20..0x7f).contains(&c))
            {
                return Err(invalid(
                    "metadata: values are at most 1024 printable ASCII characters",
                ));
            }
            total += name.len() + value.len();
        }
        if total > MAX_METADATA_BYTES {
            return Err(invalid("metadata: at most 4096 bytes in all"));
        }
        Ok(content_type)
    }
}

// ---- objects --------------------------------------------------------------

/// Lakebed's `StorageObjectHead`, plus where it stands in time.
#[derive(Clone, Debug, PartialEq)]
pub struct Head {
    pub key: String,
    pub size: u64,
    pub content_type: String,
    pub metadata: BTreeMap<String, String>,
    /// Last write (ms since epoch). Reads do not change it.
    pub written_at: i64,
    pub expires_at: i64,
    /// Changes at every write (HTTP `ETag`; a chunked read checks it).
    pub etag: String,
}

impl Head {
    pub fn to_json(&self) -> Value {
        json!({
            "key": self.key,
            "size": self.size,
            "contentType": self.content_type,
            "metadata": self.metadata,
            "lastModified": iso_ms(self.written_at),
            "writtenAt": self.written_at,
            "expiresAt": expiry_json(self.expires_at),
            "etag": self.etag,
        })
    }

    /// Lakebed's `StorageObjectSummary` (what `list` answers), plus expiry.
    pub fn summary(&self) -> Value {
        json!({
            "key": self.key,
            "size": self.size,
            "contentType": self.content_type,
            "lastModified": iso_ms(self.written_at),
            "expiresAt": expiry_json(self.expires_at),
        })
    }
}

/// `YYYY-MM-DDTHH:MM:SS.mmmZ` of a millisecond timestamp.
pub fn iso_ms(ms: i64) -> String {
    let day = crate::store::utc_day(ms);
    let in_day = ms.rem_euclid(86_400_000);
    format!(
        "{day}T{:02}:{:02}:{:02}.{:03}Z",
        in_day / 3_600_000,
        in_day / 60_000 % 60,
        in_day / 1000 % 60,
        in_day % 1000
    )
}

/// Lakebed's `StorageLedgerUsage` for one area of one account.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LedgerUsage {
    pub used_bytes: u64,
    pub reserved_bytes: u64,
    /// `writing`: bytes of uploads whose outcome is not known yet.
    pub uncertain_bytes: u64,
    pub committed_bytes: u64,
    pub deleting_bytes: u64,
    pub objects: u64,
    /// The entries that are not committed (at most 100).
    pub reservations: Vec<Value>,
}

/// Committed bytes and objects of one area (`usage` table).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct AreaCommitted {
    bytes: u64,
    objects: u64,
}

/// A committed object about to be dropped: rowid, account, area, blob, size.
type DropRow = (i64, String, String, String, i64);

struct Inner {
    conn: Connection,
    /// Bytes of every account: committed, then in the ledger.
    committed_total: u64,
    ledger_total: u64,
}

pub struct UserStorage {
    pub options: StorageOptions,
    dir: PathBuf,
    inner: Mutex<Inner>,
    /// Per account: I/O allowance left (bytes, may be negative) and when
    /// it was last refilled ([`UserStorage::io_delay`]).
    io: Mutex<std::collections::HashMap<String, (f64, std::time::Instant)>>,
    /// Last `storage_near_cap` log (ms), at most one a minute.
    cap_logged: std::sync::atomic::AtomicI64,
    /// HTTP storage requests in progress, per account ([`HttpSlot`]).
    http: Mutex<std::collections::HashMap<String, usize>>,
}

/// One HTTP storage request in progress (`storage_http.rs`), released
/// when dropped (a download keeps it until its body is sent).
pub struct HttpSlot {
    storage: Arc<UserStorage>,
    account: String,
}

impl Drop for HttpSlot {
    fn drop(&mut self) {
        let mut http = self.storage.http.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(n) = http.get_mut(&self.account) {
            *n -= 1;
            if *n == 0 {
                http.remove(&self.account);
            }
        }
    }
}

/// Over this fraction of the disk cap, the storage logs `storage_near_cap`
/// and the admin snapshot shows `nearCap`.
const NEAR_CAP: f64 = 0.9;

/// An I/O that would wait longer than this for the account's allowance is
/// refused instead (`storage_rate_limited`).
const MAX_IO_WAIT: Duration = Duration::from_secs(5);

/// A write in progress (a ledger entry, `reserved` then `writing`). Dropping
/// it without [`Upload::commit`] cancels it: file deleted, entry removed.
pub struct Upload {
    storage: Arc<UserStorage>,
    account: String,
    area: StorageArea,
    key: String,
    blob: String,
    content_type: String,
    metadata: BTreeMap<String, String>,
    if_absent: bool,
    if_match: Option<String>,
    file: Option<File>,
    written: u64,
    /// Quota held in the ledger ([`charge`] of the declared size, or of what
    /// was written).
    reserved: u64,
    /// Key and metadata bytes (see [`charge`]).
    overhead: u64,
    /// The declared size (HTTP `content-length`): the upload must match it.
    declared: Option<u64>,
    /// Charge of the object it replaces when it started (credited once).
    replaced: u64,
    /// First bytes, for [`detect_blocked_content`].
    sniff: Vec<u8>,
}

impl Drop for Upload {
    fn drop(&mut self) {
        if self.file.take().is_some() {
            let _ = fs::remove_file(self.storage.tmp_path(&self.blob));
            self.storage.cancel(&self.blob);
        }
    }
}

impl Upload {
    pub fn written(&self) -> u64 {
        self.written
    }

    /// Appends one chunk (holding its bytes in the ledger first).
    pub fn write(&mut self, data: &[u8]) -> Result<()> {
        let n = data.len() as u64;
        if self.file.is_none() {
            return Err(invalid("upload: this upload is closed"));
        }
        let max = self.storage.options.max_object_bytes;
        let end = self.written + n;
        if end > max {
            return Err(too_large(max));
        }
        if self.declared.is_some_and(|d| end > d) {
            return Err(invalid("upload: more bytes than announced"));
        }
        let needed = charge(end, self.overhead, self.storage.options.min_object_bytes);
        if needed > self.reserved {
            self.storage.grow(
                &self.account,
                self.area,
                &self.blob,
                self.reserved,
                needed,
                self.replaced,
            )?;
            self.reserved = needed;
        }
        if self.sniff.len() < SNIFF_BYTES {
            let take = (SNIFF_BYTES - self.sniff.len()).min(data.len());
            self.sniff.extend_from_slice(&data[..take]);
            if self.sniff.len() >= SNIFF_BYTES && detect_blocked_content(&self.sniff).is_some() {
                return Err(blocked());
            }
        }
        self.written = end;
        let file = self.file.as_mut().expect("an open upload has its file");
        file.write_all(data).map_err(|e| io_fault("write", e))
    }

    /// Makes the object visible (replacing any previous one) and answers its head.
    pub fn commit(mut self) -> Result<Head> {
        if self.declared.is_some_and(|d| d != self.written) {
            return Err(invalid("upload: fewer bytes than announced"));
        }
        if detect_blocked_content(&self.sniff).is_some() {
            return Err(blocked());
        }
        let file = self.file.take().expect("an open upload has its file");
        let storage = self.storage.clone();
        let target = storage.blob_path(&self.account, &self.blob);
        // Durable under its final name before the transaction, and outside
        // the lock: other accounts' writes go on meanwhile. Until the row is
        // committed, no reader can name the file; if the process dies here,
        // `recover` finds it through its `writing` ledger entry.
        let placed = file
            .sync_all()
            .and_then(|()| storage.shard_dir(&self.account))
            .and_then(|shard| {
                fs::rename(storage.tmp_path(&self.blob), &target)?;
                sync_dir(&shard)
            });
        drop(file);
        if let Err(error) = placed {
            let _ = fs::remove_file(storage.tmp_path(&self.blob));
            let _ = fs::remove_file(&target);
            storage.cancel(&self.blob);
            return Err(io_fault("place", error));
        }
        let committed = storage.commit_row(&self);
        if committed.is_err() {
            let _ = fs::remove_file(&target);
            storage.cancel(&self.blob);
        }
        committed
    }
}

const HEAD_COLUMNS: &str = "key,blob,size,content_type,metadata,written_at,expires_at";

fn head_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Head> {
    let metadata: String = r.get(4)?;
    Ok(Head {
        key: r.get(0)?,
        etag: r.get(1)?,
        size: r.get::<_, i64>(2)?.max(0) as u64,
        content_type: r.get(3)?,
        metadata: serde_json::from_str(&metadata).unwrap_or_default(),
        written_at: r.get(5)?,
        expires_at: r.get(6)?,
    })
}

impl UserStorage {
    /// Opens (or creates) the storage under `options.dir`, recovers from an
    /// interrupted run, and starts the expiry sweeper thread (it stops with
    /// the last reference).
    pub fn open(options: StorageOptions) -> Result<Arc<UserStorage>> {
        let dir = options
            .dir
            .clone()
            .ok_or_else(|| Error::Internal("storage directory not set".into()))?;
        let internal =
            |e: std::io::Error| Error::Internal(format!("storage {}: {e}", dir.display()));
        for sub in ["blobs", "tmp"] {
            fs::create_dir_all(dir.join(sub)).map_err(internal)?;
        }
        // The orchestrator's alone: sandboxes run as other users (and
        // Landlock gives them no access to the data volume anyway).
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).map_err(internal)?;
        }
        let conn = Connection::open(dir.join("index.sqlite"))?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS items(account TEXT NOT NULL, area TEXT NOT NULL, key TEXT NOT NULL,
              blob TEXT NOT NULL, size INTEGER NOT NULL, charge INTEGER NOT NULL,
              content_type TEXT NOT NULL, metadata TEXT NOT NULL, written_at INTEGER NOT NULL, expires_at INTEGER NOT NULL, PRIMARY KEY(account,area,key));
            CREATE INDEX IF NOT EXISTS items_expiry ON items(expires_at);
            CREATE UNIQUE INDEX IF NOT EXISTS items_blob ON items(blob);
            CREATE TABLE IF NOT EXISTS usage(account TEXT NOT NULL, area TEXT NOT NULL,
              bytes INTEGER NOT NULL, items INTEGER NOT NULL, PRIMARY KEY(account,area));
            CREATE TABLE IF NOT EXISTS ledger(blob TEXT PRIMARY KEY, account TEXT NOT NULL, area TEXT NOT NULL,
              key TEXT NOT NULL, size INTEGER NOT NULL, state TEXT NOT NULL, updated_at INTEGER NOT NULL);
            CREATE INDEX IF NOT EXISTS ledger_account ON ledger(account, area);",
        )?;
        let committed_total: i64 =
            conn.query_row("SELECT COALESCE(SUM(bytes),0) FROM usage", [], |r| r.get(0))?;
        let storage = Arc::new(UserStorage {
            options,
            dir,
            inner: Mutex::new(Inner {
                conn,
                committed_total: committed_total.max(0) as u64,
                ledger_total: 0,
            }),
            io: Mutex::new(std::collections::HashMap::new()),
            cap_logged: std::sync::atomic::AtomicI64::new(0),
            http: Mutex::new(std::collections::HashMap::new()),
        });
        storage.recover()?;
        Self::start_sweeper(Arc::downgrade(&storage), storage.options.sweep_interval_ms);
        Ok(storage)
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn shard(account: &str) -> String {
        sha256_hex(account.as_bytes())[..16].to_string()
    }

    fn blob_path(&self, account: &str, blob: &str) -> PathBuf {
        self.dir.join("blobs").join(Self::shard(account)).join(blob)
    }

    fn tmp_path(&self, blob: &str) -> PathBuf {
        self.dir.join("tmp").join(blob)
    }

    /// The account's shard directory, created (and `blobs/` fsynced) if new.
    fn shard_dir(&self, account: &str) -> std::io::Result<PathBuf> {
        let shard = self.dir.join("blobs").join(Self::shard(account));
        if !shard.is_dir() {
            fs::create_dir_all(&shard)?;
            sync_dir(&self.dir.join("blobs"))?;
        }
        Ok(shard)
    }

    /// The ledger's `recover`, once at start (one process owns the storage,
    /// so every entry left is stale): committed objects still in `tmp/` are
    /// renamed into place (`recovered`); `reserved` and `writing` entries are
    /// cancelled; `deleting` ones are finished.
    fn recover(&self) -> Result<()> {
        let tmp = self.dir.join("tmp");
        let entries =
            fs::read_dir(&tmp).map_err(|e| Error::Internal(format!("storage tmp: {e}")))?;
        {
            let inner = self.lock();
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                let owner: Option<String> = inner
                    .conn
                    .query_row(
                        "SELECT account FROM items WHERE blob=?",
                        params![name],
                        |r| r.get(0),
                    )
                    .optional()?;
                match owner {
                    Some(account) => {
                        let target = self.blob_path(&account, &name);
                        if let Some(parent) = target.parent() {
                            let _ = fs::create_dir_all(parent);
                        }
                        fs::rename(entry.path(), &target)
                            .map_err(|e| Error::Internal(format!("storage recover: {e}")))?;
                        log_event("storage_recovered", &[("blob", &name)]);
                    }
                    None => {
                        let _ = fs::remove_file(entry.path());
                    }
                }
            }
            // Uploads cut short: their file may already have its final name
            // (placed before the commit that never came): delete both names.
            let cancelled: Vec<(String, String)> = {
                let mut stmt = inner.conn.prepare(
                    "SELECT blob,account FROM ledger WHERE state IN ('reserved','writing')",
                )?;
                stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect::<rusqlite::Result<_>>()?
            };
            for (blob, account) in &cancelled {
                let _ = fs::remove_file(self.tmp_path(blob));
                let _ = fs::remove_file(self.blob_path(account, blob));
            }
            inner.conn.execute(
                "DELETE FROM ledger WHERE state IN ('reserved','writing')",
                [],
            )?;
            if !cancelled.is_empty() {
                log_event(
                    "storage_cancelled",
                    &[("entries", &cancelled.len().to_string())],
                );
            }
        }
        self.drop_missing()?;
        self.finish_deletes()?;
        let inner = &mut *self.lock();
        let total: i64 =
            inner
                .conn
                .query_row("SELECT COALESCE(SUM(size),0) FROM ledger", [], |r| r.get(0))?;
        inner.ledger_total = total.max(0) as u64;
        Ok(())
    }

    /// Index rows whose file is gone (lost by the volume): dropped, logged,
    /// usage fixed. One `stat` per object, in batches, at start only.
    fn drop_missing(&self) -> Result<()> {
        let mut after = 0i64;
        loop {
            let mut inner = self.lock();
            let rows: Vec<(i64, String, String, String, i64)> = {
                let mut stmt = inner.conn.prepare_cached(
                    "SELECT rowid,account,area,blob,charge FROM items WHERE rowid>? ORDER BY rowid LIMIT 1000",
                )?;
                stmt.query_map(params![after], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })?
                .collect::<rusqlite::Result<_>>()?
            };
            let Some(last) = rows.last() else {
                return Ok(());
            };
            after = last.0;
            // Only a file that is really absent drops its row: any other
            // error (permissions, I/O, a volume not mounted as expected)
            // stops the start instead of deleting the index.
            let mut missing = Vec::new();
            for row in rows {
                let path = self.blob_path(&row.1, &row.3);
                match fs::metadata(&path) {
                    Ok(_) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => missing.push(row),
                    Err(e) => {
                        return Err(Error::Internal(format!(
                            "storage: cannot check {}: {e}",
                            path.display()
                        )));
                    }
                }
            }
            if missing.is_empty() {
                continue;
            }
            let tx = inner.conn.transaction()?;
            let mut freed = 0u64;
            for (rowid, account, area, blob, charge) in &missing {
                tx.execute("DELETE FROM items WHERE rowid=?", params![rowid])?;
                tx.execute(
                    "UPDATE usage SET bytes=bytes-?, items=items-1 WHERE account=? AND area=?",
                    params![charge, account, area],
                )?;
                freed += (*charge).max(0) as u64;
                log_event(
                    "storage_missing_file",
                    &[("account", account), ("area", area), ("blob", blob)],
                );
            }
            tx.execute("DELETE FROM usage WHERE items<=0", [])?;
            tx.commit()?;
            inner.committed_total = inner.committed_total.saturating_sub(freed);
        }
    }

    /// Unlinks the files of `deleting` entries and removes the entries,
    /// oldest first. A file that cannot be unlinked keeps its entry, pushed
    /// to the back (`updated_at` now), and the others go on: one bad file
    /// never blocks every deletion. Each entry is tried once per call.
    fn finish_deletes(&self) -> Result<()> {
        let started = now_ms();
        loop {
            let rows: Vec<(String, String, i64)> = {
                let inner = self.lock();
                let mut stmt = inner.conn.prepare_cached(
                    "SELECT blob,account,size FROM ledger WHERE state='deleting' AND updated_at<=?
                       ORDER BY updated_at LIMIT 1000",
                )?;
                stmt.query_map(params![started], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                    .collect::<rusqlite::Result<_>>()?
            };
            if rows.is_empty() {
                return Ok(());
            }
            let mut failed = Vec::new();
            for (blob, account, _) in &rows {
                match fs::remove_file(self.blob_path(account, blob)) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => {
                        log_event(
                            "storage_unlink_error",
                            &[("blob", blob), ("message", &e.to_string())],
                        );
                        failed.push(blob.clone());
                    }
                }
            }
            let mut inner = self.lock();
            let tx = inner.conn.transaction()?;
            let mut freed = 0u64;
            for (blob, _, size) in &rows {
                if failed.contains(blob) {
                    // Retried at the next sweep, after the others.
                    tx.execute(
                        "UPDATE ledger SET updated_at=? WHERE blob=?",
                        params![started + 1, blob],
                    )?;
                } else if tx.execute("DELETE FROM ledger WHERE blob=?", params![blob])? > 0 {
                    freed += (*size).max(0) as u64;
                }
            }
            tx.commit()?;
            inner.ledger_total = inner.ledger_total.saturating_sub(freed);
        }
    }

    /// Unlinks one dropped object now (its `deleting` entry stays if that fails).
    fn finish_delete(&self, account: &str, blob: &str, size: u64) {
        if fs::remove_file(self.blob_path(account, blob)).is_ok() {
            let mut inner = self.lock();
            if let Ok(n) = inner
                .conn
                .execute("DELETE FROM ledger WHERE blob=?", params![blob])
                && n > 0
            {
                inner.ledger_total = inner.ledger_total.saturating_sub(size);
            }
        }
    }

    /// Removes the ledger entry of an upload that will not commit.
    fn cancel(&self, blob: &str) {
        let mut inner = self.lock();
        let size: Option<i64> = inner
            .conn
            .query_row(
                "SELECT size FROM ledger WHERE blob=? AND state IN ('reserved','writing')",
                params![blob],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        if let Some(size) = size
            && inner
                .conn
                .execute("DELETE FROM ledger WHERE blob=?", params![blob])
                .is_ok()
        {
            inner.ledger_total = inner.ledger_total.saturating_sub(size.max(0) as u64);
        }
    }

    fn start_sweeper(storage: Weak<UserStorage>, interval_ms: u64) {
        let spawned = std::thread::Builder::new()
            .name("funrun-storage-sweep".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(Duration::from_millis(interval_ms.max(10)));
                    let Some(storage) = storage.upgrade() else {
                        return;
                    };
                    if let Err(error) = storage.sweep(now_ms()) {
                        log_event("storage_sweep_error", &[("message", &error.to_string())]);
                    }
                }
            });
        if let Err(error) = spawned {
            log_event("storage_sweep_error", &[("message", &error.to_string())]);
        }
    }

    /// Moves committed objects to `deleting` in one transaction (the caller
    /// holds the lock).
    fn drop_rows(inner: &mut Inner, rows: &[DropRow], now: i64) -> Result<()> {
        let tx = inner.conn.transaction()?;
        let mut moved = 0u64;
        for (rowid, account, area, blob, size) in rows {
            let key: String =
                tx.query_row("SELECT key FROM items WHERE rowid=?", params![rowid], |r| {
                    r.get(0)
                })?;
            tx.execute("DELETE FROM items WHERE rowid=?", params![rowid])?;
            tx.execute(
                "UPDATE usage SET bytes=bytes-?, items=items-1 WHERE account=? AND area=?",
                params![size, account, area],
            )?;
            tx.execute(
                "INSERT OR IGNORE INTO ledger(blob,account,area,key,size,state,updated_at)
                   VALUES(?,?,?,?,?,'deleting',?)",
                params![blob, account, area, key, size, now],
            )?;
            moved += (*size).max(0) as u64;
        }
        tx.execute("DELETE FROM usage WHERE items<=0", [])?;
        tx.commit()?;
        inner.committed_total = inner.committed_total.saturating_sub(moved);
        inner.ledger_total += moved;
        Ok(())
    }

    fn select_drops(inner: &Inner, sql: &str, args: impl rusqlite::Params) -> Result<Vec<DropRow>> {
        let mut stmt = inner.conn.prepare_cached(sql)?;
        let rows = stmt
            .query_map(args, |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(rows)
    }

    /// Deletes the objects expired at `now`, in batches of `sweep_batch` (one
    /// transaction and one index range each), and answers how many.
    pub fn sweep(&self, now: i64) -> Result<u64> {
        let mut total = 0;
        loop {
            let deleted = {
                let mut inner = self.lock();
                let rows = Self::select_drops(
                    &inner,
                    "SELECT rowid,account,area,blob,charge FROM items WHERE expires_at<=?
                       ORDER BY expires_at LIMIT ?",
                    params![now, self.options.sweep_batch],
                )?;
                Self::drop_rows(&mut inner, &rows, now)?;
                rows.len() as u64
            };
            total += deleted;
            if deleted < u64::from(self.options.sweep_batch) {
                break;
            }
        }
        self.finish_deletes()?;
        Ok(total)
    }

    /// Drops the expired objects of one area of one account (before refusing
    /// a write for its quota: they no longer count).
    fn drop_expired(inner: &mut Inner, account: &str, area: StorageArea) -> Result<()> {
        let now = now_ms();
        let rows = Self::select_drops(
            inner,
            "SELECT rowid,account,area,blob,charge FROM items WHERE account=? AND area=? AND expires_at<=?",
            params![account, area.as_str(), now],
        )?;
        if !rows.is_empty() {
            Self::drop_rows(inner, &rows, now)?;
        }
        Ok(())
    }

    fn committed(conn: &Connection, account: &str, area: StorageArea) -> Result<AreaCommitted> {
        let row: Option<(i64, i64)> = conn
            .query_row(
                "SELECT bytes,items FROM usage WHERE account=? AND area=?",
                params![account, area.as_str()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let (bytes, objects) = row.unwrap_or((0, 0));
        Ok(AreaCommitted {
            bytes: bytes.max(0) as u64,
            objects: objects.max(0) as u64,
        })
    }

    /// Committed bytes of an area plus its ledger bytes being written
    /// (`reserved`, `writing`), except the entry `blob`. Objects being
    /// deleted (`deleting`: expired, replaced or deleted, their file not
    /// unlinked yet) no longer count against the account's quota; they
    /// still count in the server's disk cap until the file is gone.
    fn used_except(conn: &Connection, account: &str, area: StorageArea, blob: &str) -> Result<u64> {
        let ledger: i64 = conn.query_row(
            "SELECT COALESCE(SUM(size),0) FROM ledger WHERE account=? AND area=? AND blob<>?
               AND state<>'deleting'",
            params![account, area.as_str(), blob],
            |r| r.get(0),
        )?;
        Ok(Self::committed(conn, account, area)?.bytes + ledger.max(0) as u64)
    }

    /// Committed and in-progress bytes (not `deleting`) of the replay
    /// spaces of `owner`, every area, except the entry `blob`.
    fn scratch_used(conn: &Connection, owner: &str, blob: &str) -> Result<u64> {
        // Every `owner#…` sorts in [`owner#`, `owner$`): '$' follows '#'.
        let (low, high) = (format!("{owner}#"), format!("{owner}$"));
        let committed: i64 = conn.query_row(
            "SELECT COALESCE(SUM(bytes),0) FROM usage WHERE account>=?1 AND account<?2",
            params![low, high],
            |r| r.get(0),
        )?;
        let ledger: i64 = conn.query_row(
            "SELECT COALESCE(SUM(size),0) FROM ledger WHERE account>=?1 AND account<?2
               AND blob<>?3 AND state<>'deleting'",
            params![low, high, blob],
            |r| r.get(0),
        )?;
        Ok(committed.max(0) as u64 + ledger.max(0) as u64)
    }

    /// The quota a write to `area` of `account` is checked against, and
    /// the bytes already used against it (except the entry `blob`). The
    /// `short` area of an account and its replays' spaces (all areas)
    /// share the `short` quota.
    fn quota_used(
        &self,
        conn: &Connection,
        account: &str,
        area: StorageArea,
        blob: &str,
    ) -> Result<(u64, u64)> {
        let owner = match scratch_owner(account) {
            Some(owner) => owner,
            None if area == StorageArea::Short => account,
            None => {
                return Ok((
                    self.options.area(area).quota_bytes,
                    Self::used_except(conn, account, area, blob)?,
                ));
            }
        };
        let used = Self::used_except(conn, owner, StorageArea::Short, blob)?
            + Self::scratch_used(conn, owner, blob)?;
        Ok((self.options.short.quota_bytes, used))
    }

    /// [`Self::drop_expired`] of every area a write's quota counts.
    fn drop_expired_shared(inner: &mut Inner, account: &str, area: StorageArea) -> Result<()> {
        Self::drop_expired(inner, account, area)?;
        match scratch_owner(account) {
            Some(owner) => Self::drop_expired(inner, owner, StorageArea::Short),
            None => Ok(()),
        }
    }

    fn live(
        conn: &Connection,
        account: &str,
        area: StorageArea,
        key: &str,
    ) -> Result<Option<Head>> {
        Ok(conn
            .query_row(
                &format!(
                    "SELECT {HEAD_COLUMNS} FROM items
                       WHERE account=? AND area=? AND key=? AND expires_at>?"
                ),
                params![account, area.as_str(), key, now_ms()],
                head_row,
            )
            .optional()?)
    }

    /// Free space of the volume, or `None` when it cannot be read.
    fn free_bytes(&self) -> Option<u64> {
        use std::os::unix::ffi::OsStrExt;
        let path = std::ffi::CString::new(self.dir.as_os_str().as_bytes()).ok()?;
        let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: `path` is a valid C string and `stat` a writable statvfs.
        if unsafe { libc::statvfs(path.as_ptr(), &mut stat) } != 0 {
            return None;
        }
        Some(stat.f_bavail.saturating_mul(stat.f_frsize))
    }

    /// Checks that ledger entry `blob` may hold `to` bytes instead of `from`
    /// (quota with the object it replaces credited once, disk cap, free
    /// space) and records it: a new `reserved` entry when `from` is `None`.
    fn hold(&self, inner: &mut Inner, entry: Hold<'_>) -> Result<()> {
        let Hold {
            account,
            area,
            key,
            blob,
            from,
            to,
            replaced,
        } = entry;
        let n = to - from.unwrap_or(0);
        if self
            .free_bytes()
            .is_some_and(|free| free < self.options.min_free_bytes + n)
        {
            return Err(full());
        }
        let credit = replaced.min(to);
        let over = |inner: &Inner| -> Result<(bool, u64)> {
            let (quota, used) = self.quota_used(&inner.conn, account, area, blob)?;
            Ok((used + to > quota + credit, quota))
        };
        if over(inner)?.0 {
            Self::drop_expired_shared(inner, account, area)?;
            let (over, quota) = over(inner)?;
            if over {
                return Err(quota_error(account, area, quota));
            }
        }
        let total = inner.committed_total + inner.ledger_total + n;
        // `durable` (of an account, not a replay's space) may use the
        // reserve the other areas leave.
        let durable = area == StorageArea::Durable && scratch_owner(account).is_none();
        let cap = if durable {
            self.options.disk_cap_bytes
        } else {
            self.options
                .disk_cap_bytes
                .saturating_sub(self.options.durable_reserve_bytes)
        };
        if total > cap {
            self.near_cap(total);
            return Err(full());
        }
        if total as f64 >= self.options.disk_cap_bytes as f64 * NEAR_CAP {
            self.near_cap(total);
        }
        if from.is_none() && !key.is_empty() {
            self.check_count(inner, account, area, key, true)?;
        }
        let now = now_ms();
        match from {
            None => inner.conn.execute(
                "INSERT INTO ledger(blob,account,area,key,size,state,updated_at) VALUES(?,?,?,?,?,'reserved',?)",
                params![blob, account, area.as_str(), key, to as i64, now],
            )?,
            Some(_) => inner.conn.execute(
                "UPDATE ledger SET size=?, updated_at=? WHERE blob=?",
                params![to as i64, now, blob],
            )?,
        };
        inner.ledger_total += n;
        Ok(())
    }

    /// Logs `storage_near_cap`, at most once a minute.
    fn near_cap(&self, total: u64) {
        use std::sync::atomic::Ordering;
        let now = now_ms();
        let last = self.cap_logged.load(Ordering::Relaxed);
        if now - last >= 60_000
            && self
                .cap_logged
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            log_event(
                "storage_near_cap",
                &[
                    ("bytes", &total.to_string()),
                    ("cap", &self.options.disk_cap_bytes.to_string()),
                ],
            );
        }
    }

    /// How long an I/O of `bytes` of `account` (or of one of its replays'
    /// spaces) must wait for the account's allowance
    /// (`account_io_bytes_per_sec`, one second of burst); the bytes are
    /// taken now. Over [`MAX_IO_WAIT`]: `storage_rate_limited`, nothing taken.
    pub fn io_delay(&self, account: &str, bytes: u64) -> Result<Duration> {
        let rate = self.options.account_io_bytes_per_sec as f64;
        if rate <= 0.0 || bytes == 0 {
            return Ok(Duration::ZERO);
        }
        let owner = scratch_owner(account).unwrap_or(account).to_string();
        let mut io = self.io.lock().unwrap_or_else(|e| e.into_inner());
        let now = std::time::Instant::now();
        if io.len() > 10_000 {
            // Accounts idle for a second are full again: forget them.
            io.retain(|_, (_, at)| now.duration_since(*at) < Duration::from_secs(1));
        }
        let (left, at) = io.entry(owner).or_insert((rate, now));
        *left = (*left + now.duration_since(*at).as_secs_f64() * rate).min(rate);
        *at = now;
        let after = *left - bytes as f64;
        let wait = Duration::from_secs_f64((-after).max(0.0) / rate);
        if wait > MAX_IO_WAIT {
            return Err(storage_error(
                StorageCode::RateLimited,
                &format!(
                    "This account reads and writes its storage at most {} MiB/s; slow down and retry",
                    self.options.account_io_bytes_per_sec >> 20
                ),
            ));
        }
        *left = after;
        Ok(wait)
    }

    /// Takes one of the account's HTTP storage slots (`http_per_account`,
    /// `http_global` over all accounts, which stays below the server's
    /// connections): `storage_busy` (429) when none is free.
    pub fn enter_http(self: &Arc<Self>, account: &str) -> Result<HttpSlot> {
        let mut http = self.http.lock().unwrap_or_else(|e| e.into_inner());
        let total: usize = http.values().sum();
        let own = http.get(account).copied().unwrap_or(0);
        if own >= self.options.http_per_account || total >= self.options.http_global {
            return Err(storage_error(
                StorageCode::Busy,
                &format!(
                    "At most {} storage requests of an account run at once; wait for one to end and retry",
                    self.options.http_per_account
                ),
            ));
        }
        *http.entry(account.to_string()).or_default() += 1;
        Ok(HttpSlot {
            storage: self.clone(),
            account: account.to_string(),
        })
    }

    /// The latest end of an HTTP transfer of `bytes` started now: the
    /// grace period plus the bytes at `http_min_bytes_per_sec`.
    pub fn http_deadline(&self, bytes: u64) -> std::time::Instant {
        let rate = self.options.http_min_bytes_per_sec.max(1) as f64;
        std::time::Instant::now()
            + Duration::from_millis(self.options.http_grace_ms)
            + Duration::from_secs_f64(bytes as f64 / rate)
    }

    /// Refuses a new key when the area holds `max_objects` already, counting
    /// (with `pending`) the uploads in progress of other new keys.
    fn check_count(
        &self,
        inner: &mut Inner,
        account: &str,
        area: StorageArea,
        key: &str,
        pending: bool,
    ) -> Result<()> {
        let exists = |inner: &Inner| -> Result<bool> {
            Ok(inner
                .conn
                .query_row(
                    "SELECT 1 FROM items WHERE account=? AND area=? AND key=?",
                    params![account, area.as_str(), key],
                    |_| Ok(()),
                )
                .optional()?
                .is_some())
        };
        if exists(inner)? {
            return Ok(());
        }
        let count = |inner: &Inner| -> Result<u64> {
            let mut n = Self::committed(&inner.conn, account, area)?.objects;
            if pending {
                let other: i64 = inner.conn.query_row(
                    "SELECT COUNT(DISTINCT key) FROM ledger l WHERE l.account=? AND l.area=?
                       AND l.state IN ('reserved','writing') AND l.key<>? AND NOT EXISTS
                       (SELECT 1 FROM items i WHERE i.account=l.account AND i.area=l.area AND i.key=l.key)",
                    params![account, area.as_str(), key],
                    |r| r.get(0),
                )?;
                n += other.max(0) as u64;
            }
            Ok(n)
        };
        let max = self.options.area(area).max_objects;
        if count(inner)? >= max {
            Self::drop_expired(inner, account, area)?;
            if count(inner)? >= max {
                return Err(storage_error(
                    StorageCode::QuotaExceeded,
                    &format!(
                        "The {} storage area holds at most {max} objects per account; delete some first",
                        area.as_str()
                    ),
                ));
            }
        }
        Ok(())
    }

    fn grow(
        &self,
        account: &str,
        area: StorageArea,
        blob: &str,
        from: u64,
        to: u64,
        replaced: u64,
    ) -> Result<()> {
        let mut inner = self.lock();
        self.hold(
            &mut inner,
            Hold {
                account,
                area,
                key: "",
                blob,
                from: Some(from),
                to,
                replaced,
            },
        )
    }

    /// The transaction that makes the already placed file `blobs/…/<blob>`
    /// the object of its key. Only SQLite work happens under the lock.
    fn commit_row(&self, upload: &Upload) -> Result<Head> {
        let (account, area, key, blob, size) = (
            &upload.account,
            upload.area,
            &upload.key,
            &upload.blob,
            upload.written,
        );
        let cost = charge(size, upload.overhead, self.options.min_object_bytes);
        let limits = self.options.area(area).clone();
        let mut inner = self.lock();
        let now = now_ms();
        let quota = self.quota_used(&inner.conn, account, area, blob)?.0;
        type Old = Option<(String, i64, i64)>;
        let check = |inner: &Inner| -> Result<(Old, bool)> {
            let old: Old = inner
                .conn
                .query_row(
                    "SELECT blob,charge,expires_at FROM items WHERE account=? AND area=? AND key=?",
                    params![account, area.as_str(), key],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            let old_charge = old.as_ref().map_or(0, |o| o.1.max(0) as u64);
            let used = self.quota_used(&inner.conn, account, area, blob)?.1;
            // Exact, under the lock: committed + ledger never exceed the quota.
            Ok((old, used - old_charge.min(used) + cost > quota))
        };
        let (mut old, mut over) = check(&inner)?;
        if over {
            Self::drop_expired_shared(&mut inner, account, area)?;
            (old, over) = check(&inner)?;
        }
        if over {
            return Err(quota_error(account, area, quota));
        }
        if old.is_none() {
            self.check_count(&mut inner, account, area, key, false)?;
            (old, _) = check(&inner)?;
        }
        let live_etag = old.as_ref().filter(|o| o.2 > now).map(|o| o.0.as_str());
        if upload.if_absent && live_etag.is_some() {
            return Err(storage_error(
                StorageCode::AlreadyExists,
                "An object already has this key (ifAbsent)",
            ));
        }
        // Atomic with the write: same lock, same check as the transaction below.
        if let Some(expected) = &upload.if_match
            && !etag_matches(live_etag, expected)
        {
            return Err(precondition_failed());
        }
        let old_charge = old.as_ref().map_or(0, |o| o.1.max(0) as u64);
        let metadata = serde_json::to_string(&upload.metadata)?;
        let reserved: i64 = inner
            .conn
            .query_row("SELECT size FROM ledger WHERE blob=?", params![blob], |r| {
                r.get(0)
            })
            .optional()?
            .unwrap_or(0);
        let tx = inner.conn.transaction()?;
        if let Some((old_blob, old_charge, _)) = &old {
            tx.execute("DELETE FROM items WHERE blob=?", params![old_blob])?;
            tx.execute(
                "INSERT OR IGNORE INTO ledger(blob,account,area,key,size,state,updated_at)
                   VALUES(?,?,?,?,?,'deleting',?)",
                params![old_blob, account, area.as_str(), key, old_charge, now],
            )?;
        }
        tx.execute("DELETE FROM ledger WHERE blob=?", params![blob])?;
        tx.execute(
            "INSERT INTO items(account,area,key,blob,size,charge,content_type,metadata,written_at,expires_at)
               VALUES(?,?,?,?,?,?,?,?,?,?)",
            params![
                account,
                area.as_str(),
                key,
                blob,
                size as i64,
                cost as i64,
                upload.content_type,
                metadata,
                now,
                limits.expiry(now)
            ],
        )?;
        tx.execute(
            "INSERT INTO usage(account,area,bytes,items) VALUES(?,?,?,?)
               ON CONFLICT(account,area) DO UPDATE SET bytes=bytes+excluded.bytes-?, items=items+excluded.items",
            params![
                account,
                area.as_str(),
                cost as i64,
                i64::from(old.is_none()),
                old_charge as i64
            ],
        )?;
        tx.commit()?;
        inner.committed_total = inner.committed_total.saturating_sub(old_charge) + cost;
        inner.ledger_total = inner.ledger_total.saturating_sub(reserved.max(0) as u64) + old_charge;
        drop(inner);
        if let Some((old_blob, _, _)) = old {
            self.finish_delete(account, &old_blob, old_charge);
        }
        Ok(Head {
            key: key.clone(),
            size,
            content_type: upload.content_type.clone(),
            metadata: upload.metadata.clone(),
            written_at: now,
            expires_at: limits.expiry(now),
            etag: blob.clone(),
        })
    }

    /// Starts writing `key` (`reserved`, then `writing`). `declared`: the
    /// size announced (HTTP), held at once and required at commit.
    pub fn upload(
        self: &Arc<Self>,
        account: &str,
        area: StorageArea,
        key: &str,
        options: PutOptions,
        declared: Option<u64>,
    ) -> Result<Upload> {
        check_key("key", key, false)?;
        let content_type = options.validate()?;
        let max = self.options.max_object_bytes;
        if declared.is_some_and(|d| d > max) {
            return Err(too_large(max));
        }
        let blob = random_id();
        let overhead = key.len() as u64 + metadata_bytes(&options.metadata);
        let initial = charge(
            declared.unwrap_or(0),
            overhead,
            self.options.min_object_bytes,
        );
        let replaced = {
            let mut inner = self.lock();
            let current = Self::live(&inner.conn, account, area, key)?;
            if options.if_absent && current.is_some() {
                return Err(storage_error(
                    StorageCode::AlreadyExists,
                    "An object already has this key (ifAbsent)",
                ));
            }
            // Early refusal; the commit checks again under the same lock.
            if let Some(expected) = &options.if_match
                && !etag_matches(current.as_ref().map(|h| h.etag.as_str()), expected)
            {
                return Err(precondition_failed());
            }
            let replaced = match &current {
                Some(h) => inner
                    .conn
                    .query_row(
                        "SELECT charge FROM items WHERE blob=?",
                        params![h.etag],
                        |r| r.get::<_, i64>(0),
                    )?
                    .max(0) as u64,
                None => 0,
            };
            self.hold(
                &mut inner,
                Hold {
                    account,
                    area,
                    key,
                    blob: &blob,
                    from: None,
                    to: initial,
                    replaced,
                },
            )?;
            replaced
        };
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.tmp_path(&blob));
        // The new name in `tmp/` is durable before the ledger says `writing`.
        let file = match file.and_then(|f| sync_dir(&self.dir.join("tmp")).map(|()| f)) {
            Ok(file) => file,
            Err(e) => {
                let _ = fs::remove_file(self.tmp_path(&blob));
                self.cancel(&blob);
                return Err(io_fault("create", e));
            }
        };
        let _ = self.lock().conn.execute(
            "UPDATE ledger SET state='writing', updated_at=? WHERE blob=?",
            params![now_ms(), blob],
        );
        Ok(Upload {
            storage: self.clone(),
            account: account.to_string(),
            area,
            key: key.to_string(),
            blob,
            content_type,
            metadata: options.metadata,
            if_absent: options.if_absent,
            if_match: options.if_match,
            file: Some(file),
            written: 0,
            reserved: initial,
            overhead,
            declared,
            replaced,
            sniff: Vec::new(),
        })
    }

    /// Lakebed's `put`: writes a whole object at once.
    pub fn put(
        self: &Arc<Self>,
        account: &str,
        area: StorageArea,
        key: &str,
        body: &[u8],
        options: PutOptions,
    ) -> Result<Head> {
        let mut upload = self.upload(account, area, key, options, Some(body.len() as u64))?;
        for chunk in body.chunks(STORAGE_CHUNK_BYTES as usize) {
            upload.write(chunk)?;
        }
        upload.commit()
    }

    /// The head and an open file of a live object (opened under the lock: a
    /// commit or a delete cannot slip between; an open file stays readable
    /// after its unlink).
    pub fn open_object(
        &self,
        account: &str,
        area: StorageArea,
        key: &str,
    ) -> Result<Option<(Head, File)>> {
        check_key("key", key, false)?;
        let inner = self.lock();
        let Some(head) = Self::live(&inner.conn, account, area, key)? else {
            return Ok(None);
        };
        match File::open(self.blob_path(account, &head.etag)) {
            Ok(file) => Ok(Some((head, file))),
            Err(e) => Err(io_fault("open", e)),
        }
    }

    /// Lakebed's `get`, for one range: `length` bytes from `offset` (fewer at
    /// the end, at most one chunk), with the head.
    pub fn get(
        &self,
        account: &str,
        area: StorageArea,
        key: &str,
        offset: u64,
        length: u64,
    ) -> Result<Option<(Head, Vec<u8>)>> {
        let Some((head, mut file)) = self.open_object(account, area, key)? else {
            return Ok(None);
        };
        let start = offset.min(head.size);
        let n = length.min(head.size - start).min(STORAGE_CHUNK_BYTES);
        let mut buf = vec![0u8; n as usize];
        file.seek(SeekFrom::Start(start))
            .and_then(|_| file.read_exact(&mut buf))
            .map_err(|e| io_fault("read", e))?;
        Ok(Some((head, buf)))
    }

    pub fn head(&self, account: &str, area: StorageArea, key: &str) -> Result<Option<Head>> {
        check_key("key", key, false)?;
        let inner = self.lock();
        Self::live(&inner.conn, account, area, key)
    }

    /// Lakebed's `delete` (idempotent). Answers whether a live object was deleted.
    pub fn delete(&self, account: &str, area: StorageArea, key: &str) -> Result<bool> {
        self.delete_if(account, area, key, None)
    }

    /// `delete`, only if the live object has the etag `if_match` (checked
    /// under the lock): else `precondition_failed`, also when it is absent.
    pub fn delete_if(
        &self,
        account: &str,
        area: StorageArea,
        key: &str,
        if_match: Option<&str>,
    ) -> Result<bool> {
        check_key("key", key, false)?;
        let mut inner = self.lock();
        let now = now_ms();
        if let Some(expected) = if_match {
            let live = Self::live(&inner.conn, account, area, key)?;
            if !etag_matches(live.as_ref().map(|h| h.etag.as_str()), expected) {
                return Err(precondition_failed());
            }
        }
        let row: Option<(i64, String, i64, i64)> = inner
            .conn
            .query_row(
                "SELECT rowid,blob,charge,expires_at FROM items WHERE account=? AND area=? AND key=?",
                params![account, area.as_str(), key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((rowid, blob, size, expires_at)) = row else {
            return Ok(false);
        };
        Self::drop_rows(
            &mut inner,
            &[(
                rowid,
                account.into(),
                area.as_str().into(),
                blob.clone(),
                size,
            )],
            now,
        )?;
        drop(inner);
        self.finish_delete(account, &blob, size.max(0) as u64);
        Ok(expires_at > now)
    }

    /// Lakebed's `list(prefix, { maxObjects })`: live objects whose key starts
    /// with `prefix`, in key order, after `after` (the last key of the
    /// previous page). Answers the next `after` when there are more.
    pub fn list(
        &self,
        account: &str,
        area: StorageArea,
        prefix: &str,
        after: Option<&str>,
        max_objects: u32,
    ) -> Result<(Vec<Head>, Option<String>)> {
        check_key("prefix", prefix, true)?;
        if let Some(after) = after {
            check_key("cursor", after, false)?;
        }
        let limit = max_objects.clamp(1, MAX_LIST);
        let inner = self.lock();
        // Keys compare as bytes (BINARY collation), like Rust strings: the
        // keys with `prefix` are one contiguous range from `prefix` on.
        let (start, inclusive) = match after {
            Some(a) if a >= prefix => (a, false),
            _ => (prefix, true),
        };
        let op = if inclusive { ">=" } else { ">" };
        let mut stmt = inner.conn.prepare_cached(&format!(
            "SELECT {HEAD_COLUMNS} FROM items
               WHERE account=? AND area=? AND key{op}? AND expires_at>? ORDER BY key LIMIT ?"
        ))?;
        let rows = stmt.query_map(
            params![account, area.as_str(), start, now_ms(), limit + 1],
            head_row,
        )?;
        let mut objects = Vec::new();
        let mut more = false;
        for row in rows {
            let head = row?;
            if !head.key.starts_with(prefix) {
                break;
            }
            if objects.len() as u32 == limit {
                more = true;
                break;
            }
            objects.push(head);
        }
        let next = if more {
            objects.last().map(|h| h.key.clone())
        } else {
            None
        };
        Ok((objects, next))
    }

    /// Deletes every object of `account` (a replay's space when the replay
    /// ends), in batches; answers how many.
    pub fn drop_account(&self, account: &str) -> Result<u64> {
        let mut total = 0;
        loop {
            let deleted = {
                let mut inner = self.lock();
                let rows = Self::select_drops(
                    &inner,
                    "SELECT rowid,account,area,blob,charge FROM items WHERE account=? LIMIT ?",
                    params![account, self.options.sweep_batch],
                )?;
                Self::drop_rows(&mut inner, &rows, now_ms())?;
                rows.len() as u64
            };
            total += deleted;
            if deleted < u64::from(self.options.sweep_batch) {
                break;
            }
        }
        self.finish_deletes()?;
        Ok(total)
    }

    /// Deletes every replay space (at start: a restart ended every replay).
    pub fn drop_scratch(&self) -> Result<()> {
        let accounts: Vec<String> = {
            let inner = self.lock();
            let mut stmt = inner
                .conn
                .prepare("SELECT DISTINCT account FROM items WHERE instr(account, ?)>0")?;
            stmt.query_map(params![SCRATCH], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?
        };
        for account in accounts {
            self.drop_account(&account)?;
        }
        Ok(())
    }

    /// Copies the live objects of `from_area` in `from` (a replay's space)
    /// to `to_area` of `to` (the account), all of them or only `keys`
    /// (absent ones skipped), counting in the quota of the target area as
    /// any write: refused as a whole (`quota_exceeded`, nothing copied)
    /// when they would not fit. Answers the objects and bytes copied.
    pub fn copy_objects(
        self: &Arc<Self>,
        from: &str,
        from_area: StorageArea,
        to: &str,
        to_area: StorageArea,
        keys: Option<&[String]>,
    ) -> Result<(u64, u64)> {
        let selected: Vec<Head> = {
            let inner = self.lock();
            match keys {
                Some(keys) => {
                    let mut heads = Vec::with_capacity(keys.len());
                    for key in keys {
                        if let Some(head) = Self::live(&inner.conn, from, from_area, key)? {
                            heads.push(head);
                        }
                    }
                    heads
                }
                None => {
                    let mut stmt = inner.conn.prepare(&format!(
                        "SELECT {HEAD_COLUMNS} FROM items WHERE account=? AND area=? AND expires_at>? ORDER BY key"
                    ))?;
                    stmt.query_map(params![from, from_area.as_str(), now_ms()], head_row)?
                        .collect::<rusqlite::Result<_>>()?
                }
            }
        };
        {
            let inner = self.lock();
            let min = self.options.min_object_bytes;
            let mut cost = 0u64;
            let mut credit = 0u64;
            let mut new_keys = 0u64;
            for head in &selected {
                cost += charge(
                    head.size,
                    head.key.len() as u64 + metadata_bytes(&head.metadata),
                    min,
                );
                let existing: Option<i64> = inner
                    .conn
                    .query_row(
                        "SELECT charge FROM items WHERE account=? AND area=? AND key=?",
                        params![to, to_area.as_str(), head.key],
                        |r| r.get(0),
                    )
                    .optional()?;
                match existing {
                    Some(c) => credit += c.max(0) as u64,
                    None => new_keys += 1,
                }
            }
            let (quota, used) = self.quota_used(&inner.conn, to, to_area, "")?;
            if used.saturating_sub(credit) + cost > quota {
                return Err(quota_error(to, to_area, quota));
            }
            let max = self.options.area(to_area).max_objects;
            if Self::committed(&inner.conn, to, to_area)?.objects + new_keys > max {
                return Err(storage_error(
                    StorageCode::QuotaExceeded,
                    &format!(
                        "The {} storage area holds at most {max} objects per account",
                        to_area.as_str()
                    ),
                ));
            }
        }
        let (mut objects, mut bytes) = (0, 0);
        for head in selected {
            let Some((head, mut file)) = self.open_object(from, from_area, &head.key)? else {
                continue;
            };
            let options = PutOptions {
                content_type: Some(head.content_type.clone()),
                metadata: head.metadata.clone(),
                ..PutOptions::default()
            };
            let mut upload = self.upload(to, to_area, &head.key, options, Some(head.size))?;
            let mut left = head.size;
            let mut buf = vec![0u8; STORAGE_CHUNK_BYTES.min(head.size.max(1)) as usize];
            while left > 0 {
                let n = left.min(buf.len() as u64) as usize;
                file.read_exact(&mut buf[..n])
                    .map_err(|e| io_fault("copy", e))?;
                upload.write(&buf[..n])?;
                left -= n as u64;
            }
            upload.commit()?;
            objects += 1;
            bytes += head.size;
        }
        Ok((objects, bytes))
    }

    /// The ledger's `inspect` for one area of one account.
    pub fn usage(&self, account: &str, area: StorageArea) -> Result<LedgerUsage> {
        let inner = self.lock();
        let committed = Self::committed(&inner.conn, account, area)?;
        let mut usage = LedgerUsage {
            committed_bytes: committed.bytes,
            objects: committed.objects,
            ..LedgerUsage::default()
        };
        let mut stmt = inner.conn.prepare_cached(
            "SELECT key,size,state,updated_at FROM ledger WHERE account=? AND area=? ORDER BY updated_at",
        )?;
        let rows = stmt.query_map(params![account, area.as_str()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?.max(0) as u64,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
            ))
        })?;
        for row in rows {
            let (key, size, state, updated_at) = row?;
            match state.as_str() {
                "reserved" => usage.reserved_bytes += size,
                "deleting" => usage.deleting_bytes += size,
                _ => usage.uncertain_bytes += size,
            }
            if usage.reservations.len() < 100 {
                usage.reservations.push(json!({
                    "key": key, "size": size, "state": state, "updatedAt": iso_ms(updated_at),
                }));
            }
        }
        usage.used_bytes = usage.committed_bytes
            + usage.reserved_bytes
            + usage.uncertain_bytes
            + usage.deleting_bytes;
        Ok(usage)
    }

    /// `usage` as answered to functions and over HTTP, with the area's limits.
    pub fn usage_json(&self, account: &str, area: StorageArea) -> Result<Value> {
        let u = self.usage(account, area)?;
        let limits = self.options.area(area);
        // A replay's space and the account's short area share its quota.
        let shared = scratch_owner(account).is_some() || area == StorageArea::Short;
        let (quota, replay_bytes) = if shared {
            let owner = scratch_owner(account).unwrap_or(account);
            let inner = self.lock();
            (
                self.options.short.quota_bytes,
                Self::scratch_used(&inner.conn, owner, "")?,
            )
        } else {
            (limits.quota_bytes, 0)
        };
        Ok(json!({
            "replayBytes": replay_bytes,
            "area": area.as_str(),
            "initialized": true,
            "usedBytes": u.used_bytes,
            "reservedBytes": u.reserved_bytes,
            "uncertainBytes": u.uncertain_bytes,
            "committedBytes": u.committed_bytes,
            "deletingBytes": u.deleting_bytes,
            "objects": u.objects,
            "reservations": u.reservations,
            "quotaBytes": quota,
            "ttlMs": limits.ttl_ms,
            "maxObjectBytes": self.options.max_object_bytes,
        }))
    }

    /// Every account's usage, for operators (admin snapshot hook).
    pub fn usage_all(&self) -> Result<Value> {
        let inner = self.lock();
        let mut stmt = inner
            .conn
            .prepare("SELECT account,area,bytes,items FROM usage ORDER BY account,area")?;
        let rows = stmt.query_map([], |r| {
            Ok(json!({
                "account": r.get::<_, String>(0)?,
                "area": r.get::<_, String>(1)?,
                "committedBytes": r.get::<_, i64>(2)?,
                "objects": r.get::<_, i64>(3)?,
            }))
        })?;
        let used = inner.committed_total + inner.ledger_total;
        let cap = self.options.disk_cap_bytes.max(1);
        Ok(json!({
            "committedBytes": inner.committed_total,
            "ledgerBytes": inner.ledger_total,
            "diskCapBytes": self.options.disk_cap_bytes,
            "durableReserveBytes": self.options.durable_reserve_bytes,
            "usedFraction": used as f64 / cap as f64,
            "nearCap": used as f64 >= cap as f64 * NEAR_CAP,
            "accounts": Value::Array(rows.collect::<rusqlite::Result<_>>()?),
        }))
    }

    /// The storage directory (tests).
    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

/// One change of a ledger entry (see [`UserStorage::hold`]).
struct Hold<'a> {
    account: &'a str,
    area: StorageArea,
    key: &'a str,
    blob: &'a str,
    from: Option<u64>,
    to: u64,
    replaced: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open(dir: &Path, f: impl FnOnce(&mut StorageOptions)) -> Arc<UserStorage> {
        // Tests count bytes exactly: no least charge, only key + metadata.
        let mut options = StorageOptions {
            dir: Some(dir.to_path_buf()),
            min_free_bytes: 0,
            min_object_bytes: 0,
            sweep_interval_ms: 3_600_000,
            durable_reserve_bytes: 0,
            ..StorageOptions::default()
        };
        f(&mut options);
        UserStorage::open(options).unwrap()
    }

    fn code(e: Error) -> String {
        match e {
            Error::Fault(f) => f.0.code,
            Error::Invalid { what, .. } => format!("invalid:{what}"),
            Error::Internal(m) => format!("internal:{m}"),
        }
    }

    fn put(
        s: &Arc<UserStorage>,
        account: &str,
        area: StorageArea,
        key: &str,
        body: &[u8],
    ) -> Result<Head> {
        s.put(account, area, key, body, PutOptions::default())
    }

    fn files(dir: &Path) -> usize {
        fs::read_dir(dir.join("blobs"))
            .unwrap()
            .flat_map(|d| fs::read_dir(d.unwrap().path()).unwrap())
            .count()
    }

    #[test]
    fn put_get_head_list_delete() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |_| {});
        let a = StorageArea::Short;
        assert!(s.get("acc", a, "k", 0, u64::MAX).unwrap().is_none());
        let options = PutOptions {
            content_type: Some("Text/CSV; charset=utf-8".into()),
            metadata: [("source".to_string(), "backtest".to_string())].into(),
            if_absent: false,
            if_match: None,
        };
        let h = s.put("acc", a, "bt/1", b"hello", options).unwrap();
        assert_eq!((h.size, h.content_type.as_str()), (5, "text/csv"));
        put(&s, "acc", a, "bt/2", b"x").unwrap();
        put(&s, "acc", a, "other", b"y").unwrap();
        let (head, data) = s.get("acc", a, "bt/1", 1, 3).unwrap().unwrap();
        assert_eq!((head.size, data.as_slice()), (5, &b"ell"[..]));
        assert_eq!(head.metadata["source"], "backtest");
        assert_eq!(s.head("acc", a, "bt/1").unwrap().unwrap().etag, h.etag);
        let (objects, next) = s.list("acc", a, "bt/", None, 1).unwrap();
        assert_eq!(objects[0].key, "bt/1");
        let (objects, next) = s.list("acc", a, "bt/", next.as_deref(), 1).unwrap();
        assert_eq!((objects[0].key.as_str(), next), ("bt/2", None));
        let u = s.usage("acc", a).unwrap();
        // Charged: body + key + metadata (5+4+14, 1+4, 1+5).
        assert_eq!((u.committed_bytes, u.used_bytes, u.objects), (34, 34, 3));
        // Replacing frees the old object.
        put(&s, "acc", a, "bt/1", b"hi").unwrap();
        assert_eq!(s.usage("acc", a).unwrap().used_bytes, 17);
        assert!(s.delete("acc", a, "bt/1").unwrap());
        assert!(!s.delete("acc", a, "bt/1").unwrap());
        let u = s.usage("acc", a).unwrap();
        assert_eq!((u.committed_bytes, u.deleting_bytes, u.objects), (11, 0, 2));
        assert_eq!(files(dir.path()), 2);
        // The other area is apart.
        assert!(
            s.get("acc", StorageArea::Long, "other", 0, 10)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn if_absent_content_types_and_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |_| {});
        let a = StorageArea::Long;
        let once = PutOptions {
            if_absent: true,
            ..PutOptions::default()
        };
        s.put("acc", a, "k", b"1", once.clone()).unwrap();
        assert_eq!(
            code(s.put("acc", a, "k", b"2", once).unwrap_err()),
            "already_exists"
        );
        assert_eq!(s.get("acc", a, "k", 0, 9).unwrap().unwrap().1, b"1");
        let typed = |t: &str| PutOptions {
            content_type: Some(t.into()),
            ..PutOptions::default()
        };
        assert_eq!(
            sanitize_content_type(Some("not a type")),
            DEFAULT_CONTENT_TYPE
        );
        assert_eq!(sanitize_content_type(None), DEFAULT_CONTENT_TYPE);
        for (body, t) in [
            (&b"<!DOCTYPE html><p>"[..], "text/plain"),
            (b"  <html>", "application/json"),
            (b"MZ\x90\x00", "image/png"),
            (b"\x7fELF", "application/octet-stream"),
            (b"#!/bin/sh", "text/plain"),
            (b"ok", "text/html"),
            (b"ok", "application/javascript; charset=utf-8"),
        ] {
            assert_eq!(
                code(s.put("acc", a, "x", body, typed(t)).unwrap_err()),
                "blocked_type",
                "{t}"
            );
        }
        // Detection also works when the first bytes come in tiny chunks.
        let mut u = s
            .upload("acc", a, "x", PutOptions::default(), None)
            .unwrap();
        u.write(b"#").unwrap();
        u.write(b"!").unwrap();
        assert_eq!(code(u.commit().unwrap_err()), "blocked_type");
        let bad = |k: &str, v: &str| PutOptions {
            metadata: [(k.to_string(), v.to_string())].into(),
            ..PutOptions::default()
        };
        for (k, v) in [("Upper", "v"), ("", "v"), ("k", "é"), ("k", "line\n")] {
            assert_eq!(
                code(s.put("acc", a, "m", b"1", bad(k, v)).unwrap_err()),
                "invalid_request"
            );
        }
        // Nothing was left behind by the refused writes.
        assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
        assert_eq!(s.usage("acc", a).unwrap().used_bytes, 2);
    }

    #[test]
    fn accounts_are_isolated() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |_| {});
        put(&s, "alice", StorageArea::Long, "secret", b"a").unwrap();
        assert!(
            s.get("bob", StorageArea::Long, "secret", 0, 10)
                .unwrap()
                .is_none()
        );
        assert!(
            s.head("bob", StorageArea::Long, "secret")
                .unwrap()
                .is_none()
        );
        assert!(!s.delete("bob", StorageArea::Long, "secret").unwrap());
        assert!(
            s.list("bob", StorageArea::Long, "", None, 10)
                .unwrap()
                .0
                .is_empty()
        );
        assert_eq!(s.usage("bob", StorageArea::Long).unwrap().used_bytes, 0);
        assert!(
            s.get("alice", StorageArea::Long, "secret", 0, 10)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn keys_are_validated_and_never_paths() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |_| {});
        let a = StorageArea::Short;
        for bad in ["", "a\0b", "line\n", &"x".repeat(513)] {
            assert_eq!(
                code(put(&s, "acc", a, bad, b"1").unwrap_err()),
                "invalid_request"
            );
        }
        // Path-like keys are plain strings: they land in blobs/ under a random name.
        for key in ["../../etc/passwd", "/abs", "a/../../b", "..", "é/ü"] {
            put(&s, "acc", a, key, b"1").unwrap();
            assert_eq!(s.get("acc", a, key, 0, 1).unwrap().unwrap().1, b"1");
        }
        assert!(!dir.path().join("etc").exists());
        assert!(!dir.path().parent().unwrap().join("abs").exists());
        assert_eq!(
            code(s.list("acc", a, "\u{7f}", None, 1).unwrap_err()),
            "invalid_request"
        );
    }

    #[test]
    fn quota_is_exact_and_replacing_is_credited() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.long.quota_bytes = 100);
        let a = StorageArea::Long;
        put(&s, "acc", a, "a", &[0; 60]).unwrap();
        assert_eq!(
            code(put(&s, "acc", a, "b", &[0; 39]).unwrap_err()),
            "quota_exceeded"
        );
        // 61 + 39 (key bytes count).
        put(&s, "acc", a, "b", &[0; 38]).unwrap();
        // Replacing a by an object of the same size fits.
        put(&s, "acc", a, "a", &[1; 60]).unwrap();
        assert_eq!(s.usage("acc", a).unwrap().committed_bytes, 100);
        // Another account has its own quota.
        put(&s, "other", a, "a", &[0; 99]).unwrap();
        assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
        assert_eq!(StorageCode::QuotaExceeded.status(), 413);
        assert_eq!(
            StorageCode::from_code("blocked_type").unwrap().status(),
            415
        );
    }

    #[test]
    fn concurrent_writes_never_overshoot() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.short.quota_bytes = 10_500);
        let threads: Vec<_> = (0..16)
            .map(|t| {
                let s = s.clone();
                std::thread::spawn(move || {
                    let mut ok = 0;
                    for i in 0..20 {
                        let key = format!("{t:02}/{i:02}");
                        if put(&s, "acc", StorageArea::Short, &key, &[7; 100]).is_ok() {
                            ok += 1;
                        }
                    }
                    ok
                })
            })
            .collect();
        let ok: u64 = threads.into_iter().map(|t| t.join().unwrap()).sum();
        let u = s.usage("acc", StorageArea::Short).unwrap();
        assert_eq!(ok, 100);
        assert_eq!(
            (u.committed_bytes, u.objects, u.used_bytes),
            (10_500, 100, 10_500)
        );
        assert_eq!(files(dir.path()), 100);
    }

    #[test]
    fn the_ledger_holds_uploads_in_progress() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.short.quota_bytes = 100);
        let a = StorageArea::Short;
        // Declared up front (HTTP): held at once, `reserved` then `writing`.
        let mut u1 = s
            .upload("acc", a, "a", PutOptions::default(), Some(60))
            .unwrap();
        let u = s.usage("acc", a).unwrap();
        assert_eq!((u.uncertain_bytes, u.used_bytes), (61, 61));
        assert_eq!(u.reservations[0]["state"], "writing");
        // Growing chunk by chunk (writer): refused when over.
        let mut u2 = s
            .upload("acc", a, "b", PutOptions::default(), None)
            .unwrap();
        assert_eq!(code(u2.write(&[0; 41]).unwrap_err()), "quota_exceeded");
        drop(u2);
        u1.write(&[0; 30]).unwrap();
        assert_eq!(code(u1.write(&[0; 31]).unwrap_err()), "invalid_request");
        u1.write(&[0; 30]).unwrap();
        u1.commit().unwrap();
        let u = s.usage("acc", a).unwrap();
        assert_eq!(
            (u.committed_bytes, u.uncertain_bytes, u.reservations.len()),
            (61, 0, 0)
        );
        // A short upload is refused at commit.
        let mut short = s
            .upload("acc", a, "c", PutOptions::default(), Some(10))
            .unwrap();
        short.write(&[0; 5]).unwrap();
        assert_eq!(code(short.commit().unwrap_err()), "invalid_request");
        put(&s, "acc", a, "c", &[0; 38]).unwrap();
        assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
        assert_eq!(s.usage("acc", a).unwrap().used_bytes, 100);
    }

    #[test]
    fn disk_cap_refuses_writes() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.disk_cap_bytes = 150);
        put(&s, "a", StorageArea::Short, "k", &[0; 100]).unwrap();
        let e = put(&s, "b", StorageArea::Short, "k", &[0; 51]).unwrap_err();
        assert_eq!(code(e), "unavailable");
        s.delete("a", StorageArea::Short, "k").unwrap();
        put(&s, "b", StorageArea::Short, "k", &[0; 51]).unwrap();
    }

    #[test]
    fn objects_expire_after_last_write_and_reads_do_not_extend() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.short.ttl_ms = Some(200));
        let a = StorageArea::Short;
        let first = put(&s, "acc", a, "k", b"v").unwrap();
        assert_eq!(first.expires_at - first.written_at, 200);
        std::thread::sleep(Duration::from_millis(120));
        let (head, _) = s.get("acc", a, "k", 0, 1).unwrap().unwrap();
        assert_eq!(head.expires_at, first.expires_at);
        std::thread::sleep(Duration::from_millis(120));
        assert!(s.get("acc", a, "k", 0, 1).unwrap().is_none());
        assert!(s.list("acc", a, "", None, 10).unwrap().0.is_empty());
        assert_eq!(s.sweep(now_ms()).unwrap(), 1);
        assert_eq!(s.usage("acc", a).unwrap(), LedgerUsage::default());
        assert_eq!(files(dir.path()), 0);
        let w1 = put(&s, "acc", a, "k", b"1").unwrap();
        std::thread::sleep(Duration::from_millis(120));
        let w2 = put(&s, "acc", a, "k", b"2").unwrap();
        assert!(w2.expires_at >= w1.expires_at + 100);
        std::thread::sleep(Duration::from_millis(120));
        assert_eq!(s.get("acc", a, "k", 0, 1).unwrap().unwrap().1, b"2");
    }

    #[test]
    fn sweep_works_in_batches() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| {
            o.short.ttl_ms = Some(1);
            o.sweep_batch = 7;
        });
        for i in 0..30 {
            put(&s, "acc", StorageArea::Short, &format!("{i}"), b"x").unwrap();
        }
        put(&s, "acc", StorageArea::Long, "kept", b"x").unwrap();
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(s.sweep(now_ms()).unwrap(), 30);
        assert_eq!(s.usage("acc", StorageArea::Long).unwrap().objects, 1);
        assert_eq!(s.usage("acc", StorageArea::Short).unwrap().used_bytes, 0);
    }

    #[test]
    fn large_objects_in_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.max_object_bytes = 9 * MIB);
        let big: Vec<u8> = (0..9 * MIB).map(|i| (i % 251) as u8).collect();
        let h = put(&s, "acc", StorageArea::Short, "big", &big).unwrap();
        assert_eq!(h.size, 9 * MIB);
        let mut back = Vec::new();
        while (back.len() as u64) < h.size {
            let (head, chunk) = s
                .get(
                    "acc",
                    StorageArea::Short,
                    "big",
                    back.len() as u64,
                    u64::MAX,
                )
                .unwrap()
                .unwrap();
            assert_eq!(head.etag, h.etag);
            assert!(chunk.len() as u64 <= STORAGE_CHUNK_BYTES);
            back.extend_from_slice(&chunk);
        }
        assert_eq!(back, big);
        let too_big = vec![0u8; (9 * MIB + 1) as usize];
        assert_eq!(
            code(put(&s, "acc", StorageArea::Short, "x", &too_big).unwrap_err()),
            "too_large"
        );
    }

    /// A real `kill -9` while a child process writes in a loop: every
    /// object read back afterwards is whole, and usage matches the files.
    #[test]
    fn kill_9_mid_write_leaves_no_corruption() {
        if let Ok(dir) = std::env::var("FUNRUN_STORAGE_CRASH_CHILD") {
            let s = open(Path::new(&dir), |_| {});
            for i in 0u64.. {
                let fill = (i % 200) as u8 + 1;
                let size = 1 + (i as usize * 7919) % (6 * MIB as usize);
                let key = format!("k{}", i % 5);
                let _ = put(&s, "acc", StorageArea::Short, &key, &vec![fill; size]);
            }
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let mut seen = 0;
        for round in 0..3 {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "storage::tests::kill_9_mid_write_leaves_no_corruption",
                    "--nocapture",
                ])
                .env("FUNRUN_STORAGE_CRASH_CHILD", dir.path())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap();
            std::thread::sleep(Duration::from_millis(300 + 170 * round));
            // SAFETY: plain kill(2) of our child.
            unsafe { libc::kill(child.id() as i32, libc::SIGKILL) };
            let _ = child.wait();
            let s = open(dir.path(), |_| {});
            let mut total = 0;
            let (objects, _) = s.list("acc", StorageArea::Short, "", None, 100).unwrap();
            seen += objects.len();
            for object in &objects {
                let mut offset = 0;
                let mut first = None;
                while offset < object.size {
                    let (head, chunk) = s
                        .get("acc", StorageArea::Short, &object.key, offset, u64::MAX)
                        .unwrap()
                        .unwrap();
                    assert_eq!(head.size, object.size);
                    let f = *first.get_or_insert(chunk[0]);
                    assert!(chunk.iter().all(|&b| b == f), "torn object {}", object.key);
                    offset += chunk.len() as u64;
                }
                total += object.size + object.key.len() as u64;
            }
            // `recover` cancelled the writes in flight and finished the deletes.
            let u = s.usage("acc", StorageArea::Short).unwrap();
            assert_eq!((u.committed_bytes, u.used_bytes), (total, total));
            assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
            assert_eq!(files(dir.path()), objects.len());
        }
        assert!(seen > 0, "the child wrote nothing before it was killed");
    }

    #[test]
    fn recovery_after_a_crash() {
        let dir = tempfile::tempdir().unwrap();
        {
            let s = open(dir.path(), |_| {});
            put(&s, "acc", StorageArea::Short, "k", b"committed").unwrap();
            // An upload in progress when the process dies.
            let mut u = s
                .upload("acc", StorageArea::Short, "k", PutOptions::default(), None)
                .unwrap();
            u.write(b"partial").unwrap();
            std::mem::forget(u);
            assert_eq!(
                s.usage("acc", StorageArea::Short).unwrap().uncertain_bytes,
                8
            );
        }
        // A committed object whose rename did not happen yet.
        let blob = {
            let conn = Connection::open(dir.path().join("index.sqlite")).unwrap();
            let blob: String = conn
                .query_row("SELECT blob FROM items", [], |r| r.get(0))
                .unwrap();
            let shard = UserStorage::shard("acc");
            fs::rename(
                dir.path().join("blobs").join(&shard).join(&blob),
                dir.path().join("tmp").join(&blob),
            )
            .unwrap();
            blob
        };
        let s = open(dir.path(), |_| {});
        let (head, data) = s
            .get("acc", StorageArea::Short, "k", 0, 100)
            .unwrap()
            .unwrap();
        assert_eq!((head.etag, data.as_slice()), (blob, &b"committed"[..]));
        assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
        let u = s.usage("acc", StorageArea::Short).unwrap();
        assert_eq!((u.used_bytes, u.uncertain_bytes), (10, 0));
    }

    #[test]
    fn durable_objects_never_expire_and_have_their_own_quota() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| {
            o.short.ttl_ms = Some(1);
            o.durable.quota_bytes = 100;
        });
        let d = StorageArea::Durable;
        let h = put(&s, "acc", d, "positions", &[1; 60]).unwrap();
        assert_eq!(h.expires_at, NEVER);
        assert_eq!(h.to_json()["expiresAt"], Value::Null);
        assert_eq!(h.summary()["expiresAt"], Value::Null);
        assert_eq!(
            // 60 + 9 key bytes, then 25 + 7: one byte over.
            code(put(&s, "acc", d, "journal", &[0; 25]).unwrap_err()),
            "quota_exceeded"
        );
        put(&s, "acc", d, "journal", &[0; 24]).unwrap();
        put(&s, "acc", StorageArea::Short, "tmp", b"x").unwrap();
        std::thread::sleep(Duration::from_millis(5));
        // The sweep at the end of time removes the short object only.
        assert_eq!(s.sweep(NEVER - 1).unwrap(), 1);
        assert_eq!(s.sweep(now_ms() + 100 * 365 * 86_400_000).unwrap(), 0);
        let u = s.usage("acc", d).unwrap();
        assert_eq!((u.committed_bytes, u.objects), (100, 2));
        assert_eq!(
            s.get("acc", d, "positions", 0, 9).unwrap().unwrap().1,
            [1; 9]
        );
        let json = s.usage_json("acc", d).unwrap();
        assert_eq!(
            (json["ttlMs"].clone(), json["quotaBytes"].clone()),
            (Value::Null, json!(100))
        );
        // The global disk cap counts durable bytes too.
        let dir2 = tempfile::tempdir().unwrap();
        let capped = open(dir2.path(), |o| o.disk_cap_bytes = 11);
        put(&capped, "a", d, "k", &[0; 10]).unwrap();
        assert_eq!(
            code(put(&capped, "b", StorageArea::Short, "k", b"1").unwrap_err()),
            "unavailable"
        );
    }

    #[test]
    fn if_match_writes_and_deletes_only_the_object_they_saw() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |_| {});
        let d = StorageArea::Durable;
        let matching = |etag: &str| PutOptions {
            if_match: Some(etag.to_string()),
            ..PutOptions::default()
        };
        // Absent: no etag can match.
        assert_eq!(
            code(s.put("acc", d, "k", b"0", matching("x")).unwrap_err()),
            "precondition_failed"
        );
        assert_eq!(
            code(s.put("acc", d, "k", b"0", matching("*")).unwrap_err()),
            "precondition_failed"
        );
        let v1 = put(&s, "acc", d, "k", b"1").unwrap();
        let v2 = s.put("acc", d, "k", b"2", matching(&v1.etag)).unwrap();
        assert_eq!(
            code(s.put("acc", d, "k", b"3", matching(&v1.etag)).unwrap_err()),
            "precondition_failed"
        );
        assert_eq!(s.get("acc", d, "k", 0, 9).unwrap().unwrap().1, b"2");
        s.put("acc", d, "k", b"3", matching("*")).unwrap();
        let v3 = s.head("acc", d, "k").unwrap().unwrap();
        assert_ne!(v3.etag, v2.etag);
        // Another account never matches alice's etag.
        assert_eq!(
            code(s.put("bob", d, "k", b"x", matching(&v3.etag)).unwrap_err()),
            "precondition_failed"
        );
        assert_eq!(
            code(s.delete_if("bob", d, "k", Some(&v3.etag)).unwrap_err()),
            "precondition_failed"
        );
        assert_eq!(
            code(s.delete_if("acc", d, "k", Some(&v2.etag)).unwrap_err()),
            "precondition_failed"
        );
        assert!(s.delete_if("acc", d, "k", Some(&v3.etag)).unwrap());
        assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
        assert_eq!(s.usage("acc", d).unwrap().used_bytes, 0);
    }

    #[test]
    fn concurrent_writers_holding_the_same_etag_exactly_one_wins() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |_| {});
        let d = StorageArea::Durable;
        for round in 0..5 {
            let seen = put(&s, "acc", d, "positions", format!("v{round}").as_bytes()).unwrap();
            let barrier = Arc::new(std::sync::Barrier::new(16));
            let writers: Vec<_> = (0..16)
                .map(|w| {
                    let (s, etag, barrier) = (s.clone(), seen.etag.clone(), barrier.clone());
                    std::thread::spawn(move || {
                        // Each writer uploads in two chunks: the commits race.
                        let options = PutOptions {
                            if_match: Some(etag),
                            ..PutOptions::default()
                        };
                        let mut u = s.upload("acc", d, "positions", options, None).ok()?;
                        u.write(format!("writer {w} ").as_bytes()).ok()?;
                        barrier.wait();
                        u.write(b"done").ok()?;
                        match u.commit() {
                            Ok(_) => Some(w),
                            Err(e) => {
                                assert_eq!(code(e), "precondition_failed");
                                None
                            }
                        }
                    })
                })
                .collect();
            let winners: Vec<usize> = writers
                .into_iter()
                .filter_map(|t| t.join().unwrap())
                .collect();
            assert_eq!(winners.len(), 1, "round {round}: {winners:?}");
            let (_, body) = s.get("acc", d, "positions", 0, 100).unwrap().unwrap();
            assert_eq!(body, format!("writer {} done", winners[0]).as_bytes());
            // The losers left nothing behind: no file, no ledger entry.
            let u = s.usage("acc", d).unwrap();
            assert_eq!(
                (u.used_bytes, u.reservations.len()),
                (body.len() as u64 + 9, 0)
            );
            assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
        }
    }

    #[test]
    fn durable_objects_survive_a_crash_and_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let etag = {
            let s = open(dir.path(), |_| {});
            let h = put(&s, "acc", StorageArea::Durable, "journal", b"order 1").unwrap();
            let mut u = s
                .upload(
                    "acc",
                    StorageArea::Durable,
                    "journal",
                    PutOptions::default(),
                    None,
                )
                .unwrap();
            u.write(b"half-written").unwrap();
            std::mem::forget(u);
            h.etag
        };
        let s = open(dir.path(), |o| o.short.ttl_ms = Some(1));
        s.sweep(now_ms() + 365 * 86_400_000).unwrap();
        let (head, body) = s
            .get("acc", StorageArea::Durable, "journal", 0, 100)
            .unwrap()
            .unwrap();
        assert_eq!((head.etag, body.as_slice()), (etag, &b"order 1"[..]));
        assert_eq!(s.usage("acc", StorageArea::Durable).unwrap().used_bytes, 14);
    }

    #[test]
    fn empty_objects_cost_a_least_charge_and_areas_hold_a_bounded_count() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| {
            o.min_object_bytes = 4096;
            o.short.quota_bytes = 3 * 4096 + 100;
            o.long.max_objects = 3;
        });
        let meta = PutOptions {
            metadata: [("m".to_string(), "v".repeat(10))].into(),
            ..PutOptions::default()
        };
        // 0 bytes, key "e0" and 11 metadata bytes: 4096 + 2 + 11.
        let h = s
            .put("acc", StorageArea::Short, "e0", b"", meta.clone())
            .unwrap();
        assert_eq!(h.size, 0);
        assert_eq!(
            s.usage("acc", StorageArea::Short).unwrap().committed_bytes,
            4109
        );
        put(&s, "acc", StorageArea::Short, "e1", b"").unwrap();
        put(&s, "acc", StorageArea::Short, "e2", b"").unwrap();
        // A loop of empty objects stops at the quota.
        assert_eq!(
            code(put(&s, "acc", StorageArea::Short, "e3", b"").unwrap_err()),
            "quota_exceeded"
        );
        // Count limit: the fourth new key is refused, replacing one is fine.
        for k in ["a", "b", "c"] {
            put(&s, "acc", StorageArea::Long, k, b"1").unwrap();
        }
        let e = put(&s, "acc", StorageArea::Long, "d", b"1").unwrap_err();
        assert_eq!(code(e), "quota_exceeded");
        put(&s, "acc", StorageArea::Long, "a", b"2").unwrap();
        // Uploads in progress of new keys count too.
        s.delete("acc", StorageArea::Long, "c").unwrap();
        let pending = s
            .upload("acc", StorageArea::Long, "p", PutOptions::default(), None)
            .unwrap();
        assert_eq!(
            code(put(&s, "acc", StorageArea::Long, "q", b"1").unwrap_err()),
            "quota_exceeded"
        );
        drop(pending);
        put(&s, "acc", StorageArea::Long, "q", b"1").unwrap();
        assert_eq!(s.usage("acc", StorageArea::Long).unwrap().objects, 3);
        // Another account has its own count.
        put(&s, "bob", StorageArea::Long, "d", b"1").unwrap();
    }

    #[test]
    fn recover_drops_rows_without_files_and_files_without_rows() {
        let dir = tempfile::tempdir().unwrap();
        let (lost, orphan) = {
            let s = open(dir.path(), |_| {});
            let lost = put(&s, "acc", StorageArea::Long, "lost", b"12345").unwrap();
            put(&s, "acc", StorageArea::Long, "kept", b"1").unwrap();
            // A file placed under its final name whose commit never came.
            let u = s
                .upload(
                    "acc",
                    StorageArea::Long,
                    "half",
                    PutOptions::default(),
                    None,
                )
                .unwrap();
            let orphan = s.blob_path("acc", &u.blob);
            fs::write(&orphan, b"placed").unwrap();
            std::mem::forget(u);
            (lost, orphan)
        };
        fs::remove_file(
            dir.path()
                .join("blobs")
                .join(UserStorage::shard("acc"))
                .join(&lost.etag),
        )
        .unwrap();
        let s = open(dir.path(), |_| {});
        assert!(s.head("acc", StorageArea::Long, "lost").unwrap().is_none());
        assert!(!orphan.exists());
        let u = s.usage("acc", StorageArea::Long).unwrap();
        assert_eq!((u.committed_bytes, u.objects, u.used_bytes), (5, 1, 5));
        assert_eq!(files(dir.path()), 1);
    }

    #[test]
    fn an_area_full_of_expired_objects_takes_a_write_without_a_sweep() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| {
            o.short.quota_bytes = 100;
            // Long enough that a loaded machine still writes the 4 objects
            // and the refused fifth before the first expires.
            o.short.ttl_ms = Some(1_000);
        });
        let a = StorageArea::Short;
        for k in ["a", "b", "c", "d"] {
            put(&s, "acc", a, k, &[0; 24]).unwrap();
        }
        assert_eq!(
            code(put(&s, "acc", a, "e", &[0; 24]).unwrap_err()),
            "quota_exceeded"
        );
        std::thread::sleep(Duration::from_millis(1_100));
        // No sweep ran: the write drops the expired objects (to `deleting`,
        // their files still there) and passes.
        put(&s, "acc", a, "e", &[0; 24]).unwrap();
        let u = s.usage("acc", a).unwrap();
        assert_eq!(u.committed_bytes, 25);
        assert_eq!(u.deleting_bytes, 100);
        // The disk cap still counts them until their files are unlinked.
        assert_eq!(s.lock().ledger_total, 100);
    }

    #[test]
    fn a_file_that_cannot_be_unlinked_does_not_block_the_other_deletions() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |_| {});
        let a = StorageArea::Long;
        let stuck = put(&s, "acc", a, "stuck", b"1").unwrap();
        let other = put(&s, "acc", a, "other", b"2").unwrap();
        {
            let mut inner = s.lock();
            let rows = UserStorage::select_drops(
                &inner,
                "SELECT rowid,account,area,blob,charge FROM items WHERE account=? ORDER BY key DESC",
                params!["acc"],
            )
            .unwrap();
            UserStorage::drop_rows(&mut inner, &rows, 1).unwrap();
            // The oldest entry is the one that fails.
            inner
                .conn
                .execute(
                    "UPDATE ledger SET updated_at=0 WHERE blob=?",
                    params![stuck.etag],
                )
                .unwrap();
        }
        // A directory in place of the file: unlink fails (not NotFound).
        let path = s.blob_path("acc", &stuck.etag);
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        fs::write(path.join("x"), b"x").unwrap();
        s.finish_deletes().unwrap();
        assert!(!s.blob_path("acc", &other.etag).exists());
        let left: Vec<(String, i64)> = {
            let inner = s.lock();
            let mut stmt = inner
                .conn
                .prepare("SELECT blob,updated_at FROM ledger")
                .unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        };
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].0, stuck.etag);
        assert!(left[0].1 > 0, "pushed back");
    }

    #[test]
    fn a_blob_that_cannot_be_checked_stops_the_start() {
        let dir = tempfile::tempdir().unwrap();
        {
            let s = open(dir.path(), |_| {});
            put(&s, "acc", StorageArea::Durable, "position", b"1").unwrap();
        }
        // The account's shard is not a directory any more: checking its
        // files fails with NotADirectory, not NotFound.
        let shard = dir.path().join("blobs").join(UserStorage::shard("acc"));
        fs::rename(&shard, dir.path().join("moved")).unwrap();
        fs::write(&shard, b"not a directory").unwrap();
        let mut options = StorageOptions {
            dir: Some(dir.path().to_path_buf()),
            min_free_bytes: 0,
            ..StorageOptions::default()
        };
        options.sweep_interval_ms = 3_600_000;
        assert!(UserStorage::open(options).is_err());
        // Nothing was dropped: with the directory back, the object is there.
        fs::remove_file(&shard).unwrap();
        fs::rename(dir.path().join("moved"), &shard).unwrap();
        let s = open(dir.path(), |_| {});
        assert!(
            s.head("acc", StorageArea::Durable, "position")
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn a_replay_space_is_apart_shares_the_short_quota_and_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.short.quota_bytes = 100);
        let scratch = scratch_account("acc", "r1");
        put(&s, "acc", StorageArea::Short, "k", &[1; 39]).unwrap();
        // Same key, other space: the account's object is untouched.
        put(&s, &scratch, StorageArea::Long, "k", &[2; 39]).unwrap();
        assert_eq!(
            s.get("acc", StorageArea::Short, "k", 0, 1)
                .unwrap()
                .unwrap()
                .1,
            [1]
        );
        assert!(
            s.get("acc", StorageArea::Long, "k", 0, 1)
                .unwrap()
                .is_none()
        );
        // 40 + 40 used of the account's 100 short bytes: 21 more do not fit,
        // whether the replay or the account writes them.
        let e = put(&s, &scratch, StorageArea::Durable, "d", &[0; 20]).unwrap_err();
        assert_eq!(code(e), "quota_exceeded");
        let e = put(&s, "acc", StorageArea::Short, "x", &[0; 20]).unwrap_err();
        assert_eq!(code(e), "quota_exceeded");
        assert_eq!(
            s.usage_json("acc", StorageArea::Short).unwrap()["replayBytes"],
            40
        );
        // The long area of the account keeps its own quota.
        put(&s, "acc", StorageArea::Long, "l", &[0; 90]).unwrap();
        // Copied to the account's durable area, then dropped.
        assert_eq!(
            s.copy_objects(
                &scratch,
                StorageArea::Long,
                "acc",
                StorageArea::Durable,
                None
            )
            .unwrap(),
            (1, 39)
        );
        assert_eq!(s.drop_account(&scratch).unwrap(), 1);
        assert_eq!(
            s.get("acc", StorageArea::Durable, "k", 0, 1)
                .unwrap()
                .unwrap()
                .1,
            [2]
        );
        put(&s, "acc", StorageArea::Short, "x", &[0; 20]).unwrap();
        // Another replay's leftovers are dropped at start.
        put(
            &s,
            &scratch_account("acc", "r2"),
            StorageArea::Short,
            "t",
            b"1",
        )
        .unwrap();
        s.drop_scratch().unwrap();
        assert_eq!(
            s.usage_json("acc", StorageArea::Short).unwrap()["replayBytes"],
            0
        );
    }

    #[test]
    fn a_copy_that_does_not_fit_copies_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.long.quota_bytes = 50);
        let scratch = scratch_account("acc", "r1");
        put(&s, &scratch, StorageArea::Short, "a", &[0; 20]).unwrap();
        put(&s, &scratch, StorageArea::Short, "b", &[0; 40]).unwrap();
        let e = s
            .copy_objects(&scratch, StorageArea::Short, "acc", StorageArea::Long, None)
            .unwrap_err();
        assert_eq!(code(e), "quota_exceeded");
        assert!(
            s.list("acc", StorageArea::Long, "", None, 10)
                .unwrap()
                .0
                .is_empty()
        );
        // Only the keys asked for: fits.
        let keys = ["a".to_string(), "missing".to_string()];
        assert_eq!(
            s.copy_objects(
                &scratch,
                StorageArea::Short,
                "acc",
                StorageArea::Long,
                Some(&keys)
            )
            .unwrap(),
            (1, 20)
        );
    }

    #[test]
    fn durable_keeps_a_reserve_of_the_disk_cap() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| {
            o.disk_cap_bytes = 150;
            o.durable_reserve_bytes = 50;
        });
        put(&s, "a", StorageArea::Short, "k", &[0; 99]).unwrap();
        // short and long stop 50 bytes before the cap, which durable may use.
        let e = put(&s, "b", StorageArea::Long, "k", &[0; 10]).unwrap_err();
        assert_eq!(code(e), "unavailable");
        put(&s, "b", StorageArea::Durable, "k", &[0; 40]).unwrap();
        let all = s.usage_all().unwrap();
        assert_eq!(all["durableReserveBytes"], 50);
        assert_eq!(all["nearCap"], true);
        // A replay's space never takes the reserve.
        let scratch = scratch_account("b", "r");
        let e = put(&s, &scratch, StorageArea::Durable, "d", &[0; 5]).unwrap_err();
        assert_eq!(code(e), "unavailable");
    }

    #[test]
    fn storage_io_is_paced_per_account() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path(), |o| o.account_io_bytes_per_sec = 1000);
        // One second of burst, then the next bytes wait their turn.
        assert_eq!(s.io_delay("a", 1000).unwrap(), Duration::ZERO);
        let wait = s.io_delay("a", 500).unwrap();
        assert!(
            wait >= Duration::from_millis(450) && wait <= Duration::from_millis(500),
            "{wait:?}"
        );
        // A replay's space is its account's allowance; others have theirs.
        assert!(s.io_delay(&scratch_account("a", "r"), 100).unwrap() > wait);
        assert_eq!(s.io_delay("b", 1000).unwrap(), Duration::ZERO);
        // Beyond 5 s of waiting: refused, nothing taken.
        assert_eq!(
            code(s.io_delay("a", 10_000).unwrap_err()),
            "storage_rate_limited"
        );
    }

    #[test]
    fn iso_dates() {
        assert_eq!(iso_ms(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso_ms(1_700_000_000_123), "2023-11-14T22:13:20.123Z");
    }
}

/// Throughput of small writes by two accounts in parallel (run with
/// `cargo test --release -p funrun --lib storage_bench -- --ignored --nocapture`).
#[cfg(test)]
mod storage_bench {
    use super::*;

    #[test]
    #[ignore]
    fn two_accounts_writing_in_parallel() {
        let dir = tempfile::tempdir().unwrap();
        let s = UserStorage::open(StorageOptions {
            dir: Some(dir.path().to_path_buf()),
            min_free_bytes: 0,
            sweep_interval_ms: 3_600_000,
            ..StorageOptions::default()
        })
        .unwrap();
        let per_account = 300;
        let rate = |accounts: usize| {
            let started = std::time::Instant::now();
            let threads: Vec<_> = (0..accounts)
                .map(|a| {
                    let s = s.clone();
                    std::thread::spawn(move || {
                        for i in 0..per_account {
                            s.put(
                                &format!("acc{a}"),
                                StorageArea::Short,
                                &format!("k{i}"),
                                &[7; 1024],
                                PutOptions::default(),
                            )
                            .unwrap();
                        }
                    })
                })
                .collect();
            for t in threads {
                t.join().unwrap();
            }
            (accounts * per_account) as f64 / started.elapsed().as_secs_f64()
        };
        let one = rate(1);
        let two = rate(2);
        eprintln!(
            "BENCH one account: {one:.0} puts/s; two accounts in parallel: {two:.0} puts/s in all"
        );
    }
}
