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
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

/// Tokens of one read at most.
pub const MAX_TOKENS: usize = 5_000;
/// Token reads ([`HistoryReader::read_hour`], or a reader's own units of
/// the same size) one call does at most before it gives the guest a turn
/// ([`ManyStep::Yield`]).
pub const STEP_READS: usize = 64;
/// Bytes of batches [`read_merged`] keeps read ahead (not delivered yet),
/// all tokens together, at most; a batch over it is read again when due.
pub const AHEAD_BYTES: u64 = 32 << 20;
/// Error code of a read its caller stopped ([`ManyCursor::stop`]).
pub const CANCELLED: &str = "cancelled";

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
            // `marketColumns` is not a `tokenTradesMany` option: groups whole.
            market_columns_listed: false,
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

/// What one call of [`HistoryReader::read_many`] gives.
// One per call, moved once (as `Option<ManyBatch>` would be).
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq)]
pub enum ManyStep {
    /// The next batch.
    Batch(ManyBatch),
    /// Nothing yet: the call did its share of work ([`STEP_READS`]); call again.
    Yield,
    /// Every batch was delivered.
    Done,
}

/// Approximate bytes `b` holds in memory (its columns and strings).
pub fn held_bytes(b: &HourBatch) -> u64 {
    let strings: usize = b.addresses.iter().map(|a| a.len() + 24).sum::<usize>()
        + b.signatures.as_ref().map_or(0, |s| {
            s.iter()
                .map(|x| x.as_ref().map_or(0, String::len) + 24)
                .sum()
        });
    (b.len * b.row_bytes().max(1) + strings) as u64
}

/// Per-token progress of [`read_merged`].
#[derive(Clone, Debug, Default)]
struct Merged {
    /// The last hour read and delivered (the next read's `after_hour`).
    after: Option<i64>,
    /// Read, not delivered yet.
    pending: Option<HourBatch>,
}

/// A read in progress: its request and what the reader keeps between
/// batches. Dropping it ends the read.
pub struct ManyCursor {
    pub request: ManyRequest,
    merged: Vec<Merged>,
    /// [`read_merged`]: `(lower bound of the token's next hour, token)` of
    /// every token not read to its end (`i64::MIN`: not read yet).
    heap: BinaryHeap<Reverse<(i64, usize)>>,
    /// [`read_merged`]: bytes of the pending batches, and their bound
    /// ([`AHEAD_BYTES`]; lowered by tests).
    ahead: u64,
    #[doc(hidden)]
    pub ahead_limit: u64,
    /// The reader's own state ([`HistoryReader::read_many`] of a reader
    /// that does better than [`read_merged`]).
    pub state: Option<Box<dyn Any + Send>>,
    /// The read ended (last batch delivered, or an error).
    pub done: bool,
    /// `true` once the caller stops the read (cancelled, out of read time):
    /// looked at between token reads; the read then fails with [`CANCELLED`].
    pub stop: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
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
            heap: (0..request.tokens.len())
                .map(|i| Reverse((i64::MIN, i)))
                .collect(),
            ahead: 0,
            ahead_limit: AHEAD_BYTES,
            request,
            state: None,
            done: false,
            stop: None,
        })
    }

    /// `Err(CANCELLED)` once [`Self::stop`] says so.
    pub fn check(&self) -> Result<(), ReadError> {
        match &self.stop {
            Some(stop) if stop() => Err(ReadError {
                code: CANCELLED.into(),
                message: "tokenTradesMany read stopped".into(),
                retry_after_ms: None,
            }),
            _ => Ok(()),
        }
    }

    /// The next batch, [`ManyStep::Yield`]s followed (`None` after the last).
    pub fn next_batch(
        &mut self,
        reader: &(impl HistoryReader + ?Sized),
    ) -> Result<Option<ManyBatch>, ReadError> {
        loop {
            match reader.read_many(self)? {
                ManyStep::Batch(b) => return Ok(Some(b)),
                ManyStep::Yield => {}
                ManyStep::Done => return Ok(None),
            }
        }
    }
}

/// The next step of `cursor`, each token read with
/// [`HistoryReader::read_hour`] as `tokenTrades` reads it, lazily: the token
/// whose next hour may be the lowest (then the first token) is read, its
/// batch delivered when no other token can come before it, else kept
/// ([`AHEAD_BYTES`] of them at most, all tokens: one over it is read again
/// when due). At most [`STEP_READS`] reads per call.
pub fn read_merged(
    reader: &(impl HistoryReader + ?Sized),
    cursor: &mut ManyCursor,
) -> Result<ManyStep, ReadError> {
    if cursor.done {
        return Ok(ManyStep::Done);
    }
    let out = merged_step(reader, cursor);
    if !matches!(out, Ok(ManyStep::Batch(_) | ManyStep::Yield)) {
        cursor.done = true;
        cursor.merged = Vec::new();
        cursor.heap = BinaryHeap::new();
    }
    out
}

fn merged_step(
    reader: &(impl HistoryReader + ?Sized),
    cursor: &mut ManyCursor,
) -> Result<ManyStep, ReadError> {
    let mut reads = 0;
    while let Some(Reverse((key, i))) = cursor.heap.pop() {
        if let Some(b) = cursor.merged[i].pending.take() {
            // Lowest of all lower bounds: no other token comes before it.
            cursor.ahead -= held_bytes(&b);
            cursor.merged[i].after = Some(b.hour);
            cursor.heap.push(Reverse((b.hour.saturating_add(1), i)));
            return Ok(ManyStep::Batch(ManyBatch { token: i, batch: b }));
        }
        if reads >= STEP_READS {
            cursor.heap.push(Reverse((key, i)));
            return Ok(ManyStep::Yield);
        }
        cursor.check()?;
        reads += 1;
        let m = &mut cursor.merged[i];
        let Some(b) = reader.read_hour(&cursor.request.request(i, m.after))? else {
            // Read to its end.
            continue;
        };
        let me = (b.hour, i);
        if cursor.heap.peek().is_none_or(|Reverse(next)| me < *next) {
            // Due now.
            m.after = Some(b.hour);
            cursor.heap.push(Reverse((b.hour.saturating_add(1), i)));
            return Ok(ManyStep::Batch(ManyBatch { token: i, batch: b }));
        }
        let n = held_bytes(&b);
        if cursor.ahead + n <= cursor.ahead_limit {
            cursor.ahead += n;
            m.pending = Some(b);
        }
        // Else dropped: read again (after the same hour) when due.
        cursor.heap.push(Reverse(me));
    }
    Ok(ManyStep::Done)
}
