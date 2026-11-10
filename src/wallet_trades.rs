//! Which operations of a provider row belong to a wallet.
//!
//! One trade per buy/sell breakdown operation of a trader: the order key
//! (hour, provider line, operation index), the timestamp offset in the hour for
//! the window filter, the side, and the position of the provider row (block,
//! rank in block). A buy/sell operation that normalization rejects is kept
//! with `side = SKIPPED`, so a wallet page can report `normalizationSkipped`.
//!
//! The same rule decides the entries of `wallets.t2` (`wallet_file`), the
//! rows a wallet read selects in a block or a journal (`query::Scan`,
//! `history_columns`), and the rejected operations it counts.
use crate::serve::{ops, query::provider_line};
use serde_json::Value;

pub const BUY: i64 = 0;
pub const SELL: i64 = 1;
pub const SKIPPED: i64 = 2;
const HOUR_MS: i64 = 3_600_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Trade {
    /// Provider line; negative only for a skipped row without one.
    pub line: i64,
    pub op: u32,
    /// `timestamp - hour start` in ms, `None` when the row has no timestamp.
    pub ts_offset: Option<i64>,
    pub side: i64,
    pub blk: u32,
    pub pos: u32,
}

/// Trades of one provider row, keyed by trader address.
pub fn row_trades(row: &Value, hour: i64, blk: u32, pos: u32, out: &mut Vec<(String, Trade)>) {
    let Some(breakdown) = row.get("breakdown").and_then(Value::as_array) else {
        return;
    };
    let ts = row.get("timestamp").and_then(Value::as_i64);
    let line = provider_line(row);
    let mut parsed = Vec::new();
    if ts.is_some() && line.is_some() {
        ops::row_ops(row, &mut parsed);
    }
    for (i, op) in breakdown.iter().enumerate() {
        let Some(trader) = op.get("trader").and_then(Value::as_str) else {
            continue;
        };
        if !matches!(
            op.get("action").and_then(Value::as_str),
            Some("buy" | "sell")
        ) {
            continue;
        }
        let side = parsed
            .iter()
            .find(|o| o.op_index as usize == i)
            .map_or(SKIPPED, |o| o.side as i64);
        out.push((
            trader.to_owned(),
            Trade {
                line: line.map_or(-1 - ((blk as i64) << 24 | pos as i64), |l| l as i64),
                op: i as u32,
                ts_offset: ts.map(|t| t - hour * HOUR_MS),
                side,
                blk,
                pos,
            },
        ));
    }
}
