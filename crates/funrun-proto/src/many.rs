//! `ctx.data.tokenTradesMany`: the token reads of many mints (each with its
//! own window), walked hour by hour instead of mint by mint. Each batch is
//! the batch `tokenTrades(mint, window)` gives for that hour, tagged with its
//! token: the union of the batches of a token is, batch for batch, what
//! its own read returns. Batches come in increasing hour, and within an
//! hour in the order of the tokens asked for.
//!
//! A reader that cannot do better reads each token as `tokenTrades` would
//! ([`read_merged`], the default of [`HistoryReader::read_many`]); the THP2
//! reader (`history-columns`) reads each hour's derived file once for every
//! token of the hour.
use crate::columns::{HistoryReader, HourBatch, ReadError, ReadRequest, Scope, SideFilter};
use serde::{Deserialize, Serialize};
use std::any::Any;

/// Tokens of one read at most.
pub const MAX_TOKENS: usize = 5_000;

/// One token of a read and its window.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManyToken {
    pub mint: String,
    pub since_ms: i64,
    pub until_ms: i64,
}

/// What `tokenTradesMany` reads: the options of [`ReadRequest`] (but its
/// scope, window and cursor), for every token.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ManyRequest {
    pub tokens: Vec<ManyToken>,
    pub side: SideFilter,
    pub allow_partial: bool,
    pub with_signatures: bool,
    pub with_market: bool,
    pub with_events: bool,
    pub with_order: bool,
    pub with_tx: bool,
    pub columns: Option<u64>,
}

impl ManyRequest {
    /// The `tokenTrades` read of token `i`, after hour `after_hour`.
    pub fn request(&self, i: usize, after_hour: Option<i64>) -> ReadRequest {
        let t = &self.tokens[i];
        ReadRequest {
            scope: Scope::Token(t.mint.clone()),
            since_ms: t.since_ms,
            until_ms: t.until_ms,
            side: self.side,
            with_signatures: self.with_signatures,
            allow_partial: self.allow_partial,
            after_hour,
            with_market: self.with_market,
            with_events: self.with_events,
            with_order: self.with_order,
            with_tx: self.with_tx,
            columns: self.columns,
        }
    }
}

/// One batch of a read: token `token`'s (its index in
/// [`ManyRequest::tokens`]) batch of `batch.hour`.
#[derive(Clone, Debug, PartialEq)]
pub struct ManyBatch {
    pub token: usize,
    pub batch: HourBatch,
}

/// Per-token progress of [`read_merged`].
#[derive(Clone, Debug, Default)]
struct Merged {
    /// The last hour read (the next read's `after_hour`).
    after: Option<i64>,
    /// Read up to its end.
    done: bool,
    /// Read, not delivered yet.
    pending: Option<HourBatch>,
}

/// A read in progress: its request and what the reader keeps between
/// batches. Dropping it ends the read.
pub struct ManyCursor {
    pub request: ManyRequest,
    merged: Vec<Merged>,
    /// The reader's own state ([`HistoryReader::read_many`] of a reader
    /// that does better than [`read_merged`]).
    pub state: Option<Box<dyn Any + Send>>,
    /// The read ended (last batch delivered, or an error).
    pub done: bool,
}

impl ManyCursor {
    /// `Err`: no token, too many, or a token without a valid window.
    pub fn new(request: ManyRequest) -> Result<ManyCursor, ReadError> {
        if request.tokens.is_empty() || request.tokens.len() > MAX_TOKENS {
            return Err(ReadError {
                code: "invalid_argument".into(),
                message: format!("tokenTradesMany reads 1 to {MAX_TOKENS} tokens"),
                retry_after_ms: None,
            });
        }
        Ok(ManyCursor {
            merged: vec![Merged::default(); request.tokens.len()],
            request,
            state: None,
            done: false,
        })
    }
}

/// The next batch of `cursor`, each token read with
/// [`HistoryReader::read_hour`] as `tokenTrades` reads it: every token's
/// next batch read ahead (one per token at most), the lowest hour (then
/// the first token) delivered. `None`: every token read to its end.
pub fn read_merged(
    reader: &(impl HistoryReader + ?Sized),
    cursor: &mut ManyCursor,
) -> Result<Option<ManyBatch>, ReadError> {
    if cursor.done {
        return Ok(None);
    }
    let mut best: Option<(i64, usize)> = None;
    for i in 0..cursor.merged.len() {
        let m = &mut cursor.merged[i];
        if m.pending.is_none() && !m.done {
            match reader.read_hour(&cursor.request.request(i, m.after)) {
                Ok(Some(b)) => {
                    m.after = Some(b.hour);
                    m.pending = Some(b);
                }
                Ok(None) => m.done = true,
                Err(e) => {
                    cursor.done = true;
                    return Err(e);
                }
            }
        }
        if let Some(b) = &cursor.merged[i].pending
            && best.is_none_or(|(h, _)| b.hour < h)
        {
            best = Some((b.hour, i));
        }
    }
    match best {
        Some((_, i)) => Ok(Some(ManyBatch {
            token: i,
            batch: cursor.merged[i].pending.take().unwrap(),
        })),
        None => {
            cursor.done = true;
            Ok(None)
        }
    }
}
