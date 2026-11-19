//! Failures crossing the orchestrator: domain refusals ([`Fault`]), invalid
//! untrusted input, and internal errors (SQLite, bugs).
use serde::{Deserialize, Serialize};
use std::fmt;

/// Why an execution or a request failed, as callers see it
/// (`program`, `limit`, `infrastructure`, `permission`). The kind decides the
/// HTTP status and whether an attempt is retried.
pub use funrun_proto::ipc::ErrorKind as Kind;
use funrun_proto::ipc::FailureKind;

/// **The** correspondence between the kinds of the sandbox, of the HTTP API
/// and of the SDK (`JobFailure.kind`, `ZyrkError.kind`). Nothing else maps
/// one to another.
///
/// | sandbox `FailureKind` | public `Kind` | HTTP | retried |
/// | --- | --- | --- | --- |
/// | `User` | `program` | 400 | no |
/// | `Limit` | `limit` | 429 | no |
/// | `Infrastructure` | `infrastructure` | 503 | yes |
/// | `Cancelled` | `permission` | 403 | no |
pub mod kinds {
    use super::{FailureKind, Kind};

    pub fn from_sandbox(kind: FailureKind) -> Kind {
        match kind {
            FailureKind::User => Kind::Program,
            FailureKind::Limit => Kind::Limit,
            FailureKind::Infrastructure => Kind::Infrastructure,
            FailureKind::Cancelled => Kind::Permission,
        }
    }

    /// The kind an op error carries to guest code (`OpError::kind`).
    pub fn to_sandbox(kind: Kind) -> FailureKind {
        match kind {
            Kind::Program => FailureKind::User,
            Kind::Limit => FailureKind::Limit,
            Kind::Infrastructure => FailureKind::Infrastructure,
            Kind::Permission => FailureKind::Cancelled,
        }
    }

    pub fn http_status(kind: Kind) -> u16 {
        match kind {
            Kind::Permission => 403,
            Kind::Limit => 429,
            Kind::Infrastructure => 503,
            Kind::Program => 400,
        }
    }

    pub fn retried(kind: Kind) -> bool {
        kind == Kind::Infrastructure
    }

    /// `account_memory_limit` (`limit`): the account's sandbox was nearly
    /// full and this execution held the most, so it was stopped while the
    /// others went on. Unlike an execution over its own heap limit
    /// (`memory_limit`), it may well pass on a calmer account: retried
    /// once, on its first attempt only.
    pub const ACCOUNT_MEMORY_LIMIT: &str = "account_memory_limit";

    /// `safe_mode_limit` (`infrastructure`): the sandbox ran the execution
    /// in V8's efficiency mode (`funrun_sandbox::tiering`) and it ran out of
    /// CPU, wall time or stack there; the function runs in normal mode from
    /// then on. Billed and measured like any attempt, but its first one per
    /// job is retried at once without counting as an attempt
    /// (`crate::attempt`, `Job::safe_retried`); a second one follows the
    /// usual retry policy.
    pub const SAFE_MODE_LIMIT: &str = "safe_mode_limit";

    /// Whether a failure on attempt `attempt` (1 for the first run) is
    /// retried, with `max` attempts in all.
    pub fn retried_failure(kind: Kind, code: &str, attempt: u32, max: u32) -> bool {
        if retried(kind) {
            return attempt < max;
        }
        kind == Kind::Limit && code == ACCOUNT_MEMORY_LIMIT && attempt <= 1 && attempt < max
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn round_trip_and_statuses() {
            for k in [
                FailureKind::User,
                FailureKind::Limit,
                FailureKind::Infrastructure,
                FailureKind::Cancelled,
            ] {
                assert_eq!(to_sandbox(from_sandbox(k)), k);
            }
            assert_eq!(http_status(from_sandbox(FailureKind::Cancelled)), 403);
            assert!(retried(from_sandbox(FailureKind::Infrastructure)));
            assert!(!retried(from_sandbox(FailureKind::Limit)));
        }

        #[test]
        fn a_full_account_sandbox_is_retried_once_an_own_heap_limit_never() {
            assert!(retried_failure(Kind::Limit, ACCOUNT_MEMORY_LIMIT, 1, 3));
            assert!(!retried_failure(Kind::Limit, ACCOUNT_MEMORY_LIMIT, 2, 3));
            assert!(!retried_failure(Kind::Limit, ACCOUNT_MEMORY_LIMIT, 1, 1));
            assert!(!retried_failure(Kind::Limit, "memory_limit", 1, 3));
            assert!(!retried_failure(Kind::Program, ACCOUNT_MEMORY_LIMIT, 1, 3));
            assert!(retried_failure(
                Kind::Infrastructure,
                "sandbox_crashed",
                2,
                3
            ));
            assert!(!retried_failure(
                Kind::Infrastructure,
                "sandbox_crashed",
                3,
                3
            ));
        }
    }
}

/// The recorded failure of an execution (`Job.error`), same shape as v1.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failure {
    pub kind: Kind,
    pub code: String,
    pub message: String,
}

impl Failure {
    pub fn new(kind: Kind, code: &str, message: &str) -> Self {
        Self {
            kind,
            code: truncate(code, 128),
            message: truncate(message, 2048),
        }
    }
}

fn truncate(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_string();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_string()
}

/// A refusal with a stable code (`fault("limit", "state_too_large")` in v1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fault(pub Failure);

pub fn fault(kind: Kind, code: &str) -> Fault {
    Fault(Failure::new(kind, code, code))
}

pub fn fault_msg(kind: Kind, code: &str, message: &str) -> Fault {
    Fault(Failure::new(kind, code, message))
}

impl Fault {
    pub fn kind(&self) -> Kind {
        self.0.kind
    }
    pub fn code(&self) -> &str {
        &self.0.code
    }
}

#[derive(Debug)]
pub enum Error {
    Fault(Fault),
    /// Untrusted input did not match its contract (HTTP 400 `invalid_request`).
    Invalid {
        what: String,
        message: String,
    },
    /// Storage or programming error: never shown in detail to callers.
    Internal(String),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub fn invalid(what: &str, message: impl Into<String>) -> Error {
    Error::Invalid {
        what: what.to_string(),
        message: message.into(),
    }
}

impl From<Fault> for Error {
    fn from(value: Fault) -> Self {
        Error::Fault(value)
    }
}

impl From<rusqlite::Error> for Error {
    fn from(value: rusqlite::Error) -> Self {
        Error::Internal(format!("sqlite: {value}"))
    }
}

impl From<serde_json::Error> for Error {
    fn from(value: serde_json::Error) -> Self {
        Error::Internal(format!("json: {value}"))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Fault(Fault(failure)) => write!(
                f,
                "{:?}/{}: {}",
                failure.kind, failure.code, failure.message
            ),
            Error::Invalid { what, message } => write!(f, "{what}: {message}"),
            Error::Internal(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for Error {}

impl Error {
    /// The failure recorded on a job for this error. Internal errors are opaque.
    pub fn failure(&self) -> Failure {
        match self {
            Error::Fault(Fault(failure)) => failure.clone(),
            Error::Invalid { what, message } => Failure::new(
                Kind::Program,
                "invalid_sdk_request",
                &format!("{what}: {message}"),
            ),
            Error::Internal(_) => Failure::new(
                Kind::Infrastructure,
                "runtime_failure",
                "Runtime failure; see operator logs",
            ),
        }
    }
}

/// One operator log line: JSON on stderr, like v1.
pub fn log_event(event: &str, fields: &[(&str, &str)]) {
    let mut line = serde_json::Map::new();
    line.insert("event".into(), event.into());
    for (key, value) in fields {
        line.insert((*key).into(), (*value).into());
    }
    eprintln!("{}", serde_json::Value::Object(line));
}
