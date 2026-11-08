//! Failures crossing the orchestrator: domain refusals ([`Fault`]), invalid
//! untrusted input, and internal errors (SQLite, bugs).
use serde::{Deserialize, Serialize};
use std::fmt;

/// Why an execution or a request failed, as callers see it. The kind decides
/// the HTTP status and whether an attempt is retried.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Program,
    Limit,
    Infrastructure,
    Permission,
}

impl Kind {
    pub fn status(self) -> u16 {
        match self {
            Kind::Permission => 403,
            Kind::Limit => 429,
            Kind::Infrastructure => 503,
            Kind::Program => 400,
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
