//! `ctx.data.tokenSnapshots` and `ctx.data.creatorHistory`: pre-computed
//! states of tokens at fixed ages since their creation (written by
//! `thp2-snapshots`, `history_columns::token_snap`). The answer has the
//! shape of a [`crate::compute::ComputeResult`] (one row per token and age).
use crate::columns::ReadError;
use serde_json::Value;

pub mod codes {
    /// The query is not valid (the message names the field).
    pub const INVALID: &str = "invalid_argument";
    /// More rows than [`super::MAX_ROWS`]: narrow the window or the ages.
    pub const RESULT_LIMIT: &str = "snapshot_result_limit";
    /// More snapshot bytes to decompress than [`super::MAX_WORK_BYTES`].
    pub const WORK_LIMIT: &str = "query_work_limit";
    /// The caller stopped the call ([`super::Control::cancelled`]).
    pub const CANCELLED: &str = "cancelled";
    /// A creator query's wallet read went over the caller's read budget
    /// ([`super::Control::read`]).
    pub const READ_LIMIT: &str = "read_limit";
    /// This reader has no snapshots.
    pub const UNSUPPORTED: &str = "snapshots_unsupported";
}

/// Longest creation window (as `ctx.compute`'s `created`).
pub const MAX_WINDOW_MS: i64 = 31 * 86_400_000;
/// Mints of one query.
pub const MAX_MINTS: usize = 1_000;
/// Rows of one answer (as `ctx.compute`'s result rows), counted as they
/// are produced; with `latest` or `carry`, every token followed counts as
/// one. Measured on a real day: the answer ~0.5 KB a row, its JSON text
/// ~0.5 KB more, ~1 KB a row at the peak of an export: ≤ ~100 MB.
pub const MAX_ROWS: usize = 100_000;
/// Snapshot bytes one answer may decompress: ~10 s of work (~110 MB/s
/// measured, decoding included; a real day's files are ~14 MB
/// decompressed): beyond, `query_work_limit`.
pub const MAX_WORK_BYTES: u64 = 1 << 30;
/// Ages of one query.
pub const MAX_AGES: usize = 256;

/// How a call is driven.
pub struct Control<'a> {
    /// Checked between chunks and hours of work: `true` stops the call
    /// ([`codes::CANCELLED`]).
    pub cancelled: &'a (dyn Fn() -> bool + Sync),
    /// Called with each history batch the call reads (a creator query
    /// reads the wallet's creations, as `walletTrades` would): `false`
    /// stops the call ([`codes::READ_LIMIT`]), the batch counted.
    pub read: &'a (dyn Fn(&crate::columns::HourBatch) -> bool + Sync),
}
impl Control<'_> {
    /// Never stopped, nothing counted.
    pub fn free<T>(f: impl FnOnce(&Control<'_>) -> T) -> T {
        f(&Control {
            cancelled: &|| false,
            read: &|_| true,
        })
    }
}

/// Which tokens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Tokens {
    /// Created in `[since, until)`.
    Created {
        since: i64,
        until: i64,
    },
    Mints(Vec<String>),
    /// Created by this wallet (signer of the creation) in `[since, until)`,
    /// a window of at most [`MAX_WINDOW_MS`] (by default the 31 days before
    /// `untilMs`): one row per token (its latest state), plus its `ages`.
    Creator {
        wallet: String,
        since: i64,
        until: i64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Query {
    pub tokens: Tokens,
    /// Ages in ms (each one of the fixed ages); `None`: every age.
    pub ages: Option<Vec<i64>>,
    /// Also each token's latest state (its last end-of-hour row).
    pub latest: bool,
    /// An asked age a token did not live to (its last trade is before it)
    /// gets its last state (`kind: "final"`), once that age is an hour
    /// before the end of the built hours.
    pub carry: bool,
}

fn invalid(m: impl Into<String>) -> ReadError {
    ReadError {
        code: codes::INVALID.into(),
        message: m.into(),
        retry_after_ms: None,
    }
}

/// Whether `ms` is one of the fixed ages (1, 2, 5, 10, 30 min, 1 h, 1 h 30,
/// 2 h, then every 30 min).
pub fn is_age(ms: i64) -> bool {
    const MIN: i64 = 60_000;
    if ms <= 0 || ms % MIN != 0 {
        return false;
    }
    let m = ms / MIN;
    [1, 2, 5, 10, 30, 60, 90, 120].contains(&m) || (m > 120 && m % 30 == 0)
}

fn time(v: &Value, name: &str) -> Result<Option<i64>, ReadError> {
    match v.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(x) => x
            .as_f64()
            .filter(|f| f.is_finite() && f.fract() == 0.0 && f.abs() < 9e15)
            .map(|f| Some(f as i64))
            .ok_or_else(|| invalid(format!("{name} must be an integer of ms"))),
    }
}

/// Parses a query: `{created: {sinceMs, untilMs}} | {mints: [...]} |
/// {creator, sinceMs?, untilMs?}`, with `ages?` (ms) and `latest?`.
/// `now_ms` bounds a creator query without `untilMs`.
pub fn parse(v: &Value, now_ms: i64) -> Result<Query, ReadError> {
    let o = v
        .as_object()
        .ok_or_else(|| invalid("Expected a query object"))?;
    for k in o.keys() {
        if ![
            "created", "mints", "creator", "sinceMs", "untilMs", "ages", "latest", "carry",
        ]
        .contains(&k.as_str())
        {
            return Err(invalid(format!("Unknown field {k}")));
        }
    }
    let given = ["created", "mints", "creator"]
        .iter()
        .filter(|k| o.get(**k).is_some_and(|x| !x.is_null()))
        .count();
    if given != 1 {
        return Err(invalid("Give exactly one of created, mints, creator"));
    }
    let tokens = if let Some(c) = o.get("created").filter(|x| !x.is_null()) {
        let since = time(c, "sinceMs")?.ok_or_else(|| invalid("created.sinceMs is required"))?;
        let until = time(c, "untilMs")?.ok_or_else(|| invalid("created.untilMs is required"))?;
        if until <= since || until - since > MAX_WINDOW_MS {
            return Err(invalid(
                "created must be a window of at most 31 days (untilMs > sinceMs)",
            ));
        }
        Tokens::Created { since, until }
    } else if let Some(m) = o.get("mints").filter(|x| !x.is_null()) {
        let a = m
            .as_array()
            .ok_or_else(|| invalid("mints must be an array of addresses"))?;
        if a.is_empty() || a.len() > MAX_MINTS {
            return Err(invalid(format!("mints: 1 to {MAX_MINTS} addresses")));
        }
        let mut v = Vec::with_capacity(a.len());
        for x in a {
            v.push(
                x.as_str()
                    .filter(|s| !s.is_empty() && s.len() <= 64)
                    .ok_or_else(|| invalid("mints must be an array of addresses"))?
                    .to_string(),
            );
        }
        v.sort();
        v.dedup();
        Tokens::Mints(v)
    } else {
        let w = o["creator"]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 64)
            .ok_or_else(|| invalid("creator must be a wallet address"))?;
        let until = time(v, "untilMs")?.unwrap_or(now_ms + 1);
        let since = time(v, "sinceMs")?.unwrap_or(until - MAX_WINDOW_MS);
        if until <= since || until - since > MAX_WINDOW_MS {
            return Err(invalid(
                "a creator query is a window of at most 31 days (untilMs > sinceMs; by default the 31 days before untilMs)",
            ));
        }
        Tokens::Creator {
            wallet: w.into(),
            since,
            until,
        }
    };
    if !matches!(tokens, Tokens::Creator { .. })
        && (o.contains_key("sinceMs") || o.contains_key("untilMs"))
    {
        return Err(invalid(
            "sinceMs/untilMs belong to a creator query (use created: {sinceMs, untilMs})",
        ));
    }
    let ages = match o.get("ages") {
        // A creator's tokens: their latest state only, unless asked.
        None | Some(Value::Null) if matches!(tokens, Tokens::Creator { .. }) => Some(Vec::new()),
        None | Some(Value::Null) => None,
        Some(a) => {
            let a = a
                .as_array()
                .ok_or_else(|| invalid("ages must be an array of ms"))?;
            if a.len() > MAX_AGES {
                return Err(invalid(format!("ages: at most {MAX_AGES}")));
            }
            let mut v = Vec::with_capacity(a.len());
            for x in a {
                let ms = x
                    .as_f64()
                    .filter(|f| f.fract() == 0.0 && f.abs() < 9e15)
                    .map(|f| f as i64)
                    .filter(|&ms| is_age(ms))
                    .ok_or_else(|| {
                        invalid(format!(
                            "ages: {x} is not an age (1, 2, 5, 10, 30, 60, 90, 120 min, then every 30 min, in ms)"
                        ))
                    })?;
                v.push(ms);
            }
            v.sort_unstable();
            v.dedup();
            Some(v)
        }
    };
    let latest = match o.get("latest") {
        None | Some(Value::Null) => matches!(tokens, Tokens::Creator { .. }),
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(invalid("latest must be a boolean")),
    };
    if matches!(tokens, Tokens::Creator { .. }) && !latest {
        return Err(invalid("a creator query always gives the latest state"));
    }
    let carry = match o.get("carry") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(invalid("carry must be a boolean")),
    };
    if carry && ages.as_ref().is_none_or(|a| a.is_empty()) {
        return Err(invalid("carry needs the ages to fill"));
    }
    Ok(Query {
        tokens,
        ages,
        latest,
        carry,
    })
}

/// The columns of an answer, in order: keys, then measures.
pub const KEYS: [&str; 2] = ["token", "ageMs"];
pub const MEASURES: [&str; 33] = [
    "kind",
    "createdMs",
    "creator",
    "quoteMint",
    "quoteDecimals",
    "tokenDecimals",
    "asOfMs",
    "lastTradeMs",
    "buys",
    "sells",
    "buyers",
    "sellers",
    "holders",
    "buyQuoteRaw",
    "sellQuoteRaw",
    "buyVolume",
    "sellVolume",
    "lastPrice",
    "athPrice",
    "athMs",
    "top1Raw",
    "top10Raw",
    "top1Share",
    "top10Share",
    "creatorBoughtRaw",
    "creatorSoldRaw",
    "creatorSoldShare",
    "creatorFirstSellMs",
    "migratedMs",
    "curveEndMs",
    "otherQuoteTrades",
    "skipped",
    "flags",
];

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn queries() {
        assert!(is_age(60_000) && is_age(300_000) && is_age(9_000_000));
        assert!(!is_age(180_000) && !is_age(7_260_000) && !is_age(0));
        let q = parse(
            &json!({"created": {"sinceMs": 0, "untilMs": 3_600_000}, "ages": [300000, 60000, 60000]}),
            0,
        )
        .unwrap();
        assert_eq!(q.ages, Some(vec![60_000, 300_000]));
        assert!(!q.latest);
        let q = parse(&json!({"creator": "w"}), 10).unwrap();
        assert_eq!(
            q.tokens,
            Tokens::Creator {
                wallet: "w".into(),
                since: 11 - MAX_WINDOW_MS,
                until: 11
            }
        );
        assert!(q.latest);
        for bad in [
            json!({}),
            json!({"mints": []}),
            json!({"mints": ["a"], "created": {"sinceMs": 0, "untilMs": 1}}),
            json!({"created": {"sinceMs": 0, "untilMs": 40 * 86_400_000i64}}),
            json!({"mints": ["a"], "ages": [180000]}),
            json!({"mints": ["a"], "sinceMs": 1}),
            json!({"creator": "w", "latest": false}),
            json!({"creator": "w", "sinceMs": 0, "untilMs": MAX_WINDOW_MS + 1}),
            json!({"mints": ["a"], "other": 1}),
            json!({"mints": ["a"], "carry": true}),
        ] {
            assert!(parse(&bad, 0).is_err(), "{bad}");
        }
    }
}
