//! True on-chain order of the stored provider rows: chain events, the join of
//! rows to their transaction, and the per-hour `order.t2` file.
//!
//! PumpAPI gives each row its slot, but neither the index of its transaction
//! in the block nor its place inside the transaction, and its row order is
//! not chain order (24 reversals on one audited block). A chain source
//! ([`sqd`]) gives, for every block, its time and the Pump.fun and PumpSwap
//! events with their transaction index, in execution order. [`match_slot`]
//! joins each row to the events of one transaction of its slot:
//!
//! * by signature when the row still has one (live rows, `sigs.bin`);
//! * otherwise by content: same slot, pool (the mint on Pump.fun), side,
//!   trader and exact raw token amount for every buy/sell operation of the
//!   row, all in the same transaction, each event used once. The quote
//!   amount, the fee payer and the arrival order break ties.
//!
//! Each row gets a [`RowOrder`]: the transaction index, the rank of each
//! operation's event among the Pump events of the transaction (execution
//! order), and flags saying how sure the join is. A row that matches nothing
//! keeps its slot and gets no index, never a guessed one.
//!
//! `order.t2` holds these per row of the hour (row number = `row_start` of
//! its block + position, unchanged by re-cutting or recompressing the
//! blocks), the block time of each slot of the source range, and the
//! [`order_revision`] of the rows it was computed for.
use crate::{
    serve::ops::{Op, Side, row_ops_provider},
    thp2::{decompress_frame, rename_durable, sync_dir},
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use sha2::Digest;
use std::{collections::HashMap, fs::File, io::Write, os::unix::fs::FileExt, path::Path};

pub type Key = [u8; 32];
pub type Sig = [u8; 64];
/// Kind, program (0 Pump.fun, 1 PumpSwap), pool, mint, user and trade keys
/// of an event.
pub type EventKeys = (Kind, u8, Key, Option<Key>, Option<Key>, Vec<TradeKey>);
/// What makes two joined rows identical: program, pool, kind and operations.
type Content = (
    Option<u8>,
    Option<Key>,
    Option<Kind>,
    Vec<(u8, Option<Key>, u64, u64)>,
);

/// File name of the order of an hour, in its directory.
pub const ORDER_FILE: &str = "order.t2";
/// Sub-directory of the store holding the order files, one directory per
/// hour (`order/<hour>/order.t2`): the only place `order-hours` writes, so
/// its container mounts the rest of the store read-only.
pub const ORDER_DIR: &str = "order";

/// Directory of the order file of hour `name` in store `dir`.
pub fn order_hour_dir(dir: &Path, name: &str) -> std::path::PathBuf {
    dir.join(ORDER_DIR).join(name)
}

/// Path of the order file of hour `name`: `order/<hour>/order.t2`, or the
/// hour directory's when only that one exists (written before `order/`).
pub fn order_path(dir: &Path, name: &str) -> std::path::PathBuf {
    let new = order_hour_dir(dir, name).join(ORDER_FILE);
    let old = dir.join("hours").join(name).join(ORDER_FILE);
    if !new.exists() && old.exists() {
        old
    } else {
        new
    }
}

/// Removes the order files of hour `name` (both places).
pub fn remove_order(dir: &Path, name: &str) {
    std::fs::remove_file(dir.join("hours").join(name).join(ORDER_FILE)).ok();
    std::fs::remove_dir_all(order_hour_dir(dir, name)).ok();
}
/// Rows per compressed chunk of `order.t2`.
pub const CHUNK_ROWS: u32 = 4096;
/// Largest `chunk_rows` a file may declare: a chunk is decompressed whole and
/// its row ranks are `u16` ([`IndexedChunk`]).
const MAX_CHUNK_ROWS: u32 = 1 << 15;
/// `RowOrder::events` value of an operation without event (not a buy/sell).
pub const NO_EVENT: u16 = u16::MAX;
/// `RowOrder::tx` when unknown.
pub const NO_TX: u32 = u32::MAX;

/// Bits of [`RowOrder::flags`]. A row has [`KNOWN`] or one of the
/// `UNKNOWN_*` reasons.
pub mod flags {
    /// `tx` and `events` are set.
    pub const KNOWN: u8 = 1;
    /// The row's signature named its transaction.
    pub const BY_SIGNATURE: u8 = 2;
    /// Another transaction of the slot fits the row as well (same trader,
    /// pool and amounts): the earliest one not taken by an earlier row was
    /// chosen. The order among these identical rows is not certain.
    pub const AMBIGUOUS: u8 = 4;
    /// An amount of the row equals none of its event's: the quote amount
    /// (slot, pool, side, trader and token amount do), or, for a row joined
    /// by signature, the operations themselves.
    pub const AMOUNT_DIFFERS: u8 = 8;
    /// The source covers the row's slot, but no transaction of it fits.
    pub const UNKNOWN_NO_MATCH: u8 = 16;
    /// The source does not cover the row's slot (no block, or not fetched).
    pub const UNKNOWN_NOT_COVERED: u8 = 32;
    /// Nothing to join: the row has no slot, or no operation or action that
    /// has a chain event.
    pub const UNKNOWN_NO_KEY: u8 = 64;
    /// The source covered the row's slot and the finalized chain has no
    /// block there (skipped slot, abandoned fork): the provider published a
    /// trade that did not happen. Readers should drop it.
    pub const NOT_FINALIZED: u8 = 128;
}

/// What a chain event or a provider row is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    Trade,
    Create,
    CreatePool,
    Migrate,
    Deposit,
    Withdraw,
    Fees,
    /// Creator fees collected from a creator vault (`collect_creator_fee`
    /// on Pump.fun, `collect_coin_creator_fee` on PumpSwap): keyed by the
    /// creator, not by a pool or mint (the vault pools all the creator's
    /// tokens; neither the event nor the row names one). Both programs are
    /// read as program 0: the provider's `pool` of these rows does not
    /// always name the program that paid.
    CreatorFee,
}

// ---- Chain side ------------------------------------------------------------

/// One reading of a trade event in the provider's orientation (token, quote).
/// A PumpSwap event has two: the pool's base is the token, or (pools whose
/// base is SOL) its quote is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TradeKey {
    /// 0 buy, 1 sell (of the token).
    pub side: u8,
    /// Raw token amounts the provider may report.
    pub tokens: Vec<u64>,
    /// Raw quote amounts the provider may report (with or without fees).
    pub quotes: Vec<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainEvent {
    /// Transaction index in the block (votes included, as in `getBlock`).
    pub tx: u32,
    /// Rank among the Pump.fun/PumpSwap events of the transaction, in
    /// execution order (instruction address order).
    pub ordinal: u16,
    pub kind: Kind,
    /// 0 Pump.fun, 1 PumpSwap.
    pub proto: u8,
    /// Pump.fun: the mint; PumpSwap: the pool; [`Kind::CreatorFee`]: the
    /// creator.
    pub pool: Key,
    /// Pump.fun events of a pool, and `CreatePoolEvent`: the mint as well.
    pub mint: Option<Key>,
    pub user: Option<Key>,
    pub trades: Vec<TradeKey>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainTx {
    pub index: u32,
    pub signature: Option<Sig>,
    pub fee_payer: Option<Key>,
}

/// One produced block: its time and Pump events, transactions referenced.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainBlock {
    pub slot: u64,
    pub time: i64,
    pub hash: String,
    pub parent_hash: String,
    pub txs: Vec<ChainTx>,
    pub events: Vec<ChainEvent>,
}

fn key(v: &Value) -> Option<Key> {
    pump_decode::decode_pubkey(v.as_str()?)
}
fn sig(s: &str) -> Option<Sig> {
    let v = bs58::decode(s).into_vec().ok()?;
    v.try_into().ok()
}
fn num(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str()?.parse().ok())
}
fn nums(f: &Value, names: &[&str]) -> Vec<u64> {
    let mut out: Vec<u64> = names
        .iter()
        .filter_map(|n| num(&f[*n]))
        .filter(|v| *v > 0)
        .collect();
    out.dedup();
    out
}

/// The kind, pool and trade keys of a decoded Pump event; `None` for the
/// events no provider row stands for (volume accumulators, admin, ...).
pub fn event_keys(program: &pump_decode::Program, name: &str, f: &Value) -> Option<EventKeys> {
    use pump_decode::Program::*;
    let user = key(&f["user"]);
    Some(match (program, name) {
        (PumpFun, "TradeEvent") => {
            let side = if f["is_buy"].as_bool()? { 0 } else { 1 };
            // The amount in or out of the curve (the provider's before
            // 2026-11-21 14:44:57 UTC), then what the trader really paid or
            // got, fees included (the provider's since: `serve::amounts`).
            let mut quotes = nums(f, &["sol_amount", "quote_amount"]);
            let fees: u64 = ["fee", "creator_fee"]
                .iter()
                .filter_map(|n| num(&f[*n]))
                .sum();
            let all = fees
                + ["buyback_fee", "holder_rewards"]
                    .iter()
                    .filter_map(|n| num(&f[*n]))
                    .sum::<u64>();
            for &base in &quotes.clone() {
                for fee in [fees, all] {
                    let real = if side == 0 {
                        base.checked_add(fee)
                    } else {
                        base.checked_sub(fee)
                    };
                    if fee > 0
                        && let Some(r) = real.filter(|r| *r > 0 && !quotes.contains(r))
                    {
                        quotes.push(r);
                    }
                }
            }
            let t = TradeKey {
                side,
                tokens: nums(f, &["token_amount"]),
                quotes,
            };
            let mint = key(&f["mint"])?;
            (Kind::Trade, 0, mint, Some(mint), user, vec![t])
        }
        (PumpSwap, "BuyEvent") => {
            let quote = [
                "quote_amount_in",
                "quote_amount_in_with_lp_fee",
                "user_quote_amount_in",
            ];
            let normal = TradeKey {
                side: 0,
                tokens: nums(f, &["base_amount_out"]),
                quotes: nums(f, &quote),
            };
            let inverted = TradeKey {
                side: 1,
                tokens: nums(f, &quote),
                quotes: nums(f, &["base_amount_out"]),
            };
            (
                Kind::Trade,
                1,
                key(&f["pool"])?,
                None,
                user,
                vec![normal, inverted],
            )
        }
        (PumpSwap, "SellEvent") => {
            let quote = [
                "quote_amount_out",
                "user_quote_amount_out",
                "quote_amount_out_without_lp_fee",
            ];
            let normal = TradeKey {
                side: 1,
                tokens: nums(f, &["base_amount_in"]),
                quotes: nums(f, &quote),
            };
            let inverted = TradeKey {
                side: 0,
                tokens: nums(f, &quote),
                quotes: nums(f, &["base_amount_in"]),
            };
            (
                Kind::Trade,
                1,
                key(&f["pool"])?,
                None,
                user,
                vec![normal, inverted],
            )
        }
        (PumpFun, "CreateEvent" | "CreateV2Event") => {
            let mint = key(&f["mint"])?;
            (
                Kind::Create,
                0,
                mint,
                Some(mint),
                user.or_else(|| key(&f["creator"])),
                vec![],
            )
        }
        (PumpFun, "CompletePumpAmmMigrationEvent") => {
            let mint = key(&f["mint"])?;
            (Kind::Migrate, 0, mint, Some(mint), user, vec![])
        }
        (PumpSwap, "CreatePoolEvent") => (
            Kind::CreatePool,
            1,
            key(&f["pool"])?,
            key(&f["base_mint"]),
            key(&f["creator"]),
            vec![],
        ),
        (PumpSwap, "DepositEvent") => (Kind::Deposit, 1, key(&f["pool"])?, None, user, vec![]),
        (PumpSwap, "WithdrawEvent") => (Kind::Withdraw, 1, key(&f["pool"])?, None, user, vec![]),
        (PumpFun, "CollectCreatorFeeEvent") => {
            let creator = key(&f["creator"])?;
            let paid = TradeKey {
                side: 0,
                tokens: vec![],
                quotes: nums(f, &["creator_fee"]),
            };
            (
                Kind::CreatorFee,
                0,
                creator,
                None,
                Some(creator),
                vec![paid],
            )
        }
        (PumpSwap, "CollectCoinCreatorFeeEvent") => {
            let creator = key(&f["coin_creator"])?;
            let paid = TradeKey {
                side: 0,
                tokens: vec![],
                quotes: nums(f, &["coin_creator_fee"]),
            };
            (
                Kind::CreatorFee,
                0,
                creator,
                None,
                Some(creator),
                vec![paid],
            )
        }
        (PumpFun, "DistributeFeeToHoldersEvent" | "DistributeCreatorFeesEvent") => {
            let mint = key(&f["mint"])?;
            (Kind::Fees, 0, mint, Some(mint), key(&f["admin"]), vec![])
        }
        _ => return None,
    })
}

// ---- Provider side ---------------------------------------------------------

/// One buy/sell operation of a row, as the readers normalize it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpKey {
    pub index: u16,
    pub side: u8,
    pub trader: Option<Key>,
    pub token: u64,
    pub quote: u64,
}

/// What a stored row says about its transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowKeys {
    /// Row number in the hour.
    pub row: u32,
    /// Provider line (arrival order): ties go to the earliest line.
    pub line: u64,
    pub slot: Option<u64>,
    pub signature: Option<Sig>,
    pub signer: Option<Key>,
    pub kind: Option<Kind>,
    pub proto: Option<u8>,
    /// Pump.fun: the mint; PumpSwap: `poolId`. Fees: the mint.
    pub pool: Option<Key>,
    pub mint: Option<Key>,
    /// Length of `breakdown` (0 without).
    pub n_ops: u16,
    pub ops: Vec<OpKey>,
    /// [`Kind::CreatorFee`]: the amount paid, as written (digits, scale).
    pub fee_amount: Option<(i128, u32)>,
}

impl RowKeys {
    /// Keys of a stored row (expanded: `signature` present when kept).
    pub fn of(row_number: u32, row: &Value) -> RowKeys {
        let s = |k: &str| row.get(k).and_then(Value::as_str);
        // Meteora rows (2, 3) keep their own code: no Pump event is ever
        // matched to them.
        let proto = s("pool").and_then(crate::pumpapi::protocol_code);
        let action = s("action");
        let kind = match action {
            Some("buy" | "sell") => Some(Kind::Trade),
            Some("create") => Some(Kind::Create),
            Some("createPool") => Some(Kind::CreatePool),
            Some("migrate") => Some(Kind::Migrate),
            // The old copy of a `changeLiquidity` row: that row stands for
            // the transaction's event (`ops::liquidity_twin`).
            Some(a @ ("add" | "remove"))
                if crate::serve::ops::liquidity_twin(
                    Some(a),
                    row.get(crate::serve::ops::SERVICE_MESSAGE).is_some(),
                ) =>
            {
                None
            }
            Some("add") => Some(Kind::Deposit),
            Some("remove") => Some(Kind::Withdraw),
            // Signed changes: a deposit or a withdrawal by their sign.
            Some("changeLiquidity") => match crate::serve::ops::pool_event_code(row) {
                Some(funrun_proto::columns::market_flags::EVENT_REMOVE) => Some(Kind::Withdraw),
                _ => Some(Kind::Deposit),
            },
            Some("distributeFees") => Some(Kind::Fees),
            _ => None,
        };
        let mint = s("mint").and_then(pump_decode::decode_pubkey);
        // Creator fees without mint: the creator (only recipient) and amount
        // stand for the row.
        let creator_fee = match (kind, s("type"), mint, row.get("recipients")) {
            (Some(Kind::Fees), Some("creator"), None, Some(Value::Object(r))) if r.len() == 1 => r
                .iter()
                .next()
                .and_then(|(w, a)| Some((pump_decode::decode_pubkey(w)?, a.get("amount")))),
            _ => None,
        };
        let kind = if creator_fee.is_some() {
            Some(Kind::CreatorFee)
        } else {
            kind
        };
        let mut ops: Vec<Op> = Vec::new();
        row_ops_provider(row, &mut ops);
        let ops = ops
            .iter()
            .map(|o| OpKey {
                index: o.op_index as u16,
                side: match o.side {
                    Side::Buy => 0,
                    Side::Sell => 1,
                },
                trader: o.trader.as_deref().and_then(pump_decode::decode_pubkey),
                token: o.token_raw as u64,
                quote: o.quote_raw as u64,
            })
            .collect::<Vec<_>>();
        // The program and pool whose events stand for the row: its trades'
        // when it has buy/sell operations, otherwise its action's.
        let proto = match kind {
            _ if !ops.is_empty() => proto,
            Some(Kind::Create | Kind::Migrate | Kind::Fees) if matches!(proto, Some(0 | 1)) => {
                Some(0)
            }
            Some(Kind::CreatePool | Kind::Deposit | Kind::Withdraw)
                if matches!(proto, Some(0 | 1)) =>
            {
                Some(1)
            }
            _ => proto,
        };
        let proto = if creator_fee.is_some() {
            Some(0)
        } else {
            proto
        };
        let pool = match (kind, proto) {
            (Some(Kind::CreatorFee), _) => creator_fee.map(|c| c.0),
            (Some(Kind::Fees | Kind::Create | Kind::Migrate), _) if ops.is_empty() => mint,
            (_, Some(0)) => mint,
            (_, Some(1)) => s("poolId").and_then(pump_decode::decode_pubkey),
            _ => None,
        };
        RowKeys {
            row: row_number,
            line: row
                .get("_archiveLine")
                .or_else(|| row.get("_liveLine"))
                .and_then(Value::as_u64)
                .unwrap_or(u64::MAX),
            slot: row.get("block").and_then(Value::as_u64),
            signature: s("signature").and_then(sig),
            signer: s("txSigner").and_then(pump_decode::decode_pubkey),
            kind,
            proto,
            pool,
            mint,
            n_ops: row
                .get("breakdown")
                .and_then(Value::as_array)
                .map_or(0, |a| a.len().min(u16::MAX as usize) as u16),
            ops,
            fee_amount: creator_fee.and_then(|c| crate::history::dec(c.1?)),
        }
    }
}

/// The order of one row. `events` has one entry per `breakdown` element
/// (`NO_EVENT` for an element that is not a buy/sell), or one entry, the
/// row's event, for a row without buy/sell operation; empty when unknown.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RowOrder {
    pub flags: u8,
    pub tx: u32,
    pub events: Vec<u16>,
}
impl RowOrder {
    pub fn unknown(reason: u8) -> Self {
        RowOrder {
            flags: reason,
            tx: NO_TX,
            events: Vec::new(),
        }
    }
    pub fn known(&self) -> bool {
        self.flags & flags::KNOWN != 0
    }
    /// Event rank of operation `op` (its `breakdown` index): its own event,
    /// or the row's first one.
    pub fn event_of(&self, op: usize) -> u16 {
        match self.events.get(op) {
            Some(&e) if e != NO_EVENT => e,
            _ => self
                .events
                .iter()
                .copied()
                .filter(|e| *e != NO_EVENT)
                .min()
                .unwrap_or(NO_EVENT),
        }
    }
}

/// Counts of one matching run.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct MatchStats {
    pub rows: u64,
    pub known: u64,
    pub by_signature: u64,
    pub ambiguous: u64,
    pub amount_differs: u64,
    pub no_match: u64,
    pub not_covered: u64,
    /// Rows of a slot without block in the finalized chain.
    pub not_finalized: u64,
    pub no_key: u64,
    /// Buy/sell operations with a known event, and all of them.
    pub trade_ops_known: u64,
    pub trade_ops: u64,
    /// Chain trades of the covered slots that no row of these took.
    pub chain_trades_unmatched: u64,
    pub chain_trades: u64,
    /// Creator fee rows without mint ([`Kind::CreatorFee`]), those joined,
    /// and those joined whose amount equals none of the event's.
    pub creator_fees: u64,
    pub creator_fees_known: u64,
    pub creator_fees_amount_differs: u64,
}
impl MatchStats {
    pub fn add(&mut self, o: &RowOrder, row: &RowKeys) {
        self.rows += 1;
        let f = o.flags;
        let c = |b: u8| u64::from(f & b != 0);
        self.known += c(flags::KNOWN);
        self.by_signature += c(flags::BY_SIGNATURE);
        self.ambiguous += c(flags::AMBIGUOUS);
        self.amount_differs += c(flags::AMOUNT_DIFFERS);
        self.no_match += c(flags::UNKNOWN_NO_MATCH);
        self.not_covered += c(flags::UNKNOWN_NOT_COVERED);
        self.not_finalized += c(flags::NOT_FINALIZED);
        self.no_key += c(flags::UNKNOWN_NO_KEY);
        if row.kind == Some(Kind::CreatorFee) {
            self.creator_fees += 1;
            self.creator_fees_known += c(flags::KNOWN);
            self.creator_fees_amount_differs += c(flags::KNOWN) & c(flags::AMOUNT_DIFFERS);
        }
        self.trade_ops += row.ops.len() as u64;
        if o.known() {
            self.trade_ops_known += row.ops.len() as u64;
        }
    }
}

/// Equal raw amounts. The provider writes amounts as JSON numbers: above
/// 2^53 raw units (a 9-decimal token, hundreds of millions of tokens) its
/// value went through a float and lost its last digits. Such amounts are
/// equal when they differ by at most 2 float steps.
pub fn same_amount(chain: u64, provider: u64) -> bool {
    const EXACT: u64 = 1 << 53;
    chain == provider
        || (chain > EXACT && provider > EXACT && chain.abs_diff(provider) <= chain >> 51)
}

/// A raw chain amount equals an amount written with unknown decimals: the
/// written digits, scaled to some decimals up to 18, give it.
fn same_written_amount(chain: u64, (n, scale): (i128, u32)) -> bool {
    (scale..=18).any(|d| {
        10i128
            .checked_pow(d - scale)
            .and_then(|p| n.checked_mul(p))
            .is_some_and(|v| v == i128::from(chain))
    })
}

fn trade_fits(e: &ChainEvent, proto: u8, pool: &Key, op: &OpKey) -> Option<bool> {
    if e.kind != Kind::Trade || e.proto != proto || &e.pool != pool {
        return None;
    }
    if op.trader.is_some() && e.user.is_some() && op.trader != e.user {
        return None;
    }
    let t = e
        .trades
        .iter()
        .find(|t| t.side == op.side && t.tokens.iter().any(|&x| same_amount(x, op.token)))?;
    Some(t.quotes.iter().any(|&x| same_amount(x, op.quote)))
}

/// A candidate join of a row with one transaction.
struct Fit {
    tx: u32,
    events: Vec<(u16, usize)>,
    quotes_equal: usize,
    payer: bool,
}

/// Joins the rows of one slot to the block's events. `rows` are in any
/// order; ties between identical rows go to the earliest provider line. The
/// result is in the order of `rows`. `chain_unmatched` gets the trade events
/// left to no row.
pub fn match_slot(block: &ChainBlock, rows: &[&RowKeys]) -> (Vec<RowOrder>, u64) {
    let mut by_pool: HashMap<(u8, Key), Vec<usize>> = HashMap::new();
    for (i, e) in block.events.iter().enumerate() {
        by_pool.entry((e.proto, e.pool)).or_default().push(i);
    }
    let tx_of_sig: HashMap<Sig, u32> = block
        .txs
        .iter()
        .filter_map(|t| Some((t.signature?, t.index)))
        .collect();
    let payer: HashMap<u32, Key> = block
        .txs
        .iter()
        .filter_map(|t| Some((t.index, t.fee_payer?)))
        .collect();
    let mut used = vec![false; block.events.len()];
    let mut order: Vec<usize> = (0..rows.len()).collect();
    order.sort_by_key(|&i| (rows[i].line, rows[i].row));
    let mut out = vec![RowOrder::default(); rows.len()];
    for &i in &order {
        out[i] = match_row(block, rows[i], &by_pool, &tx_of_sig, &payer, &mut used);
    }
    // Rows identical in content, joined without signature: which one is
    // which transaction is not known.
    let mut same: HashMap<Content, Vec<usize>> = HashMap::new();
    for &i in &order {
        if out[i].known() && out[i].flags & flags::BY_SIGNATURE == 0 {
            let r = rows[i];
            // A creator fee's amount tells two collections apart.
            let ops = r
                .ops
                .iter()
                .map(|o| (o.side, o.trader, o.token, o.quote))
                .chain(r.fee_amount.map(|(n, s)| (2, None, n as u64, u64::from(s))))
                .collect();
            same.entry((r.proto, r.pool, r.kind, ops))
                .or_default()
                .push(i);
        }
    }
    for group in same.values().filter(|g| g.len() > 1) {
        for &i in group {
            out[i].flags |= flags::AMBIGUOUS;
        }
    }
    let unmatched = block
        .events
        .iter()
        .zip(&used)
        .filter(|(e, u)| e.kind == Kind::Trade && !**u)
        .count() as u64;
    (out, unmatched)
}

fn match_row(
    block: &ChainBlock,
    row: &RowKeys,
    by_pool: &HashMap<(u8, Key), Vec<usize>>,
    tx_of_sig: &HashMap<Sig, u32>,
    payer: &HashMap<u32, Key>,
    used: &mut [bool],
) -> RowOrder {
    let (Some(proto), Some(pool)) = (row.proto, row.pool) else {
        return RowOrder::unknown(flags::UNKNOWN_NO_KEY);
    };
    let only_tx = match row.signature {
        Some(s) => match tx_of_sig.get(&s) {
            Some(&t) => Some(t),
            None => return RowOrder::unknown(flags::UNKNOWN_NO_MATCH),
        },
        None => None,
    };
    let empty = Vec::new();
    let candidates = by_pool.get(&(proto, pool)).unwrap_or(&empty);
    let fits_tx = |tx: u32| only_tx.is_none_or(|t| t == tx);
    let mut fits: Vec<Fit> = Vec::new();
    if !row.ops.is_empty() {
        // Transactions holding an unused event for the first operation.
        let mut txs: Vec<u32> = candidates
            .iter()
            .filter(|&&e| !used[e] && fits_tx(block.events[e].tx))
            .filter(|&&e| trade_fits(&block.events[e], proto, &pool, &row.ops[0]).is_some())
            .map(|&e| block.events[e].tx)
            .collect();
        txs.sort_unstable();
        txs.dedup();
        for tx in txs {
            let mut taken: Vec<(u16, usize)> = Vec::new();
            let mut quotes_equal = 0;
            let mut ok = true;
            for op in &row.ops {
                // Prefer an event whose quote amount is the row's as well.
                let mut best: Option<(usize, bool)> = None;
                for &e in candidates {
                    let ev = &block.events[e];
                    if ev.tx != tx || used[e] || taken.iter().any(|t| t.1 == e) {
                        continue;
                    }
                    if let Some(q) = trade_fits(ev, proto, &pool, op)
                        && best.is_none_or(|b| q && !b.1)
                    {
                        best = Some((e, q));
                    }
                }
                match best {
                    Some((e, q)) => {
                        taken.push((op.index, e));
                        quotes_equal += usize::from(q);
                    }
                    None => {
                        ok = false;
                        break;
                    }
                }
            }
            if ok {
                fits.push(Fit {
                    tx,
                    events: taken,
                    quotes_equal,
                    payer: row.signer.is_some() && payer.get(&tx) == row.signer.as_ref(),
                });
            }
        }
    } else if let Some(kind) = row.kind.filter(|k| *k != Kind::Trade) {
        let mut seen: Vec<u32> = Vec::new();
        for &e in candidates {
            let ev = &block.events[e];
            if used[e] || ev.kind != kind || !fits_tx(ev.tx) || seen.contains(&ev.tx) {
                continue;
            }
            seen.push(ev.tx);
            let amount_equal = row.fee_amount.is_some_and(|a| {
                ev.trades
                    .iter()
                    .flat_map(|t| &t.quotes)
                    .any(|&q| same_written_amount(q, a))
            });
            fits.push(Fit {
                tx: ev.tx,
                events: vec![(0, e)],
                quotes_equal: usize::from(amount_equal),
                payer: row.signer.is_some()
                    && (payer.get(&ev.tx) == row.signer.as_ref() || ev.user == row.signer),
            });
        }
    } else {
        return RowOrder::unknown(flags::UNKNOWN_NO_KEY);
    }
    if fits.is_empty() {
        let Some(tx) = only_tx else {
            return RowOrder::unknown(flags::UNKNOWN_NO_MATCH);
        };
        // The signature names the transaction; its events do not show the
        // row's amounts: each operation takes the first unused event of the
        // pool and side in the transaction, if any.
        let mut events = vec![NO_EVENT; row.n_ops.max(1) as usize];
        for op in &row.ops {
            let e = candidates.iter().copied().find(|&e| {
                let ev = &block.events[e];
                ev.tx == tx
                    && !used[e]
                    && ev.kind == Kind::Trade
                    && ev.trades.iter().any(|t| t.side == op.side)
            });
            if let (Some(e), Some(s)) = (e, events.get_mut(op.index as usize)) {
                used[e] = true;
                *s = block.events[e].ordinal;
            }
        }
        return RowOrder {
            flags: flags::KNOWN | flags::BY_SIGNATURE | flags::AMOUNT_DIFFERS,
            tx,
            events,
        };
    }
    // Best: all quotes equal, then the fee payer is the row's signer, then
    // the earliest transaction.
    let score = |f: &Fit| (f.quotes_equal, f.payer);
    let best = fits.iter().map(score).max().unwrap();
    let tied: Vec<&Fit> = fits.iter().filter(|f| score(f) == best).collect();
    let chosen = tied.iter().min_by_key(|f| f.tx).unwrap();
    let mut f = flags::KNOWN;
    if only_tx.is_some() {
        f |= flags::BY_SIGNATURE;
    } else if tied.len() > 1 {
        f |= flags::AMBIGUOUS;
    }
    if chosen.quotes_equal < row.ops.len()
        || (row.kind == Some(Kind::CreatorFee) && chosen.quotes_equal == 0)
    {
        f |= flags::AMOUNT_DIFFERS;
    }
    let mut events = if row.ops.is_empty() {
        vec![NO_EVENT; 1]
    } else {
        vec![NO_EVENT; row.n_ops.max(1) as usize]
    };
    for &(op, e) in &chosen.events {
        used[e] = true;
        let slot = if row.ops.is_empty() { 0 } else { op as usize };
        if let Some(s) = events.get_mut(slot) {
            *s = block.events[e].ordinal;
        }
    }
    RowOrder {
        flags: f,
        tx: chosen.tx,
        events,
    }
}

// ---- `order.t2` ------------------------------------------------------------

/// What `order.t2` is bound to: the hour's rows, not their layout (blocks
/// re-cut or recompressed keep their rows and row numbers).
pub fn order_revision(name: &str, rows: u64, receipt: &str) -> [u8; 32] {
    sha2::Sha256::digest(format!("order1:{name}:{rows}:{receipt}")).into()
}

const MAGIC: &[u8; 8] = b"THPORD1\0";
const TAIL: usize = 32 + 4 + 4 + 4 + 8 + 4 + 8 + 4 + 4 + 8;
const LEVEL: i32 = 19;

/// A zstd frame with its content size and checksum: damage is an error.
pub(crate) fn pack(b: &[u8]) -> Result<Vec<u8>> {
    let mut c = zstd::bulk::Compressor::new(LEVEL)?;
    c.include_checksum(true)?;
    c.include_contentsize(true)?;
    Ok(c.compress(b)?)
}

pub(crate) fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}
pub(crate) fn get_varint(b: &[u8], at: &mut usize) -> Result<u64> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        let x = *b.get(*at).context("truncated order chunk")?;
        *at += 1;
        v |= u64::from(x & 0x7f) << shift;
        if x & 0x80 == 0 {
            return Ok(v);
        }
    }
    bail!("varint too long")
}
pub(crate) fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}
pub(crate) fn unzigzag(v: u64) -> i64 {
    (v >> 1) as i64 ^ -((v & 1) as i64)
}

/// Column layout of a chunk: flags of every row; for the known rows, the
/// transaction index as three byte planes, the count of event ranks and the
/// ranks (varints). Byte planes and runs of equal flags compress well.
fn encode_chunk(rows: &[RowOrder]) -> Result<Vec<u8>> {
    let mut b = Vec::with_capacity(rows.len() * 4);
    b.extend((rows.len() as u32).to_le_bytes());
    b.extend(rows.iter().map(|r| r.flags));
    let known: Vec<&RowOrder> = rows.iter().filter(|r| r.known()).collect();
    for plane in 0..3 {
        for r in &known {
            ensure!(r.tx < 1 << 24, "transaction index too large");
            b.push((r.tx >> (8 * plane)) as u8);
        }
    }
    for r in &known {
        ensure!(r.events.len() < 256, "too many events in a row");
        b.push(r.events.len() as u8);
    }
    for r in &known {
        for &e in &r.events {
            // NO_EVENT is stored as 0, a rank as rank + 1.
            put_varint(&mut b, if e == NO_EVENT { 0 } else { u64::from(e) + 1 });
        }
    }
    pack(&b)
}

fn decode_chunk(raw: &[u8], expect: usize) -> Result<Vec<RowOrder>> {
    let n = u32::from_le_bytes(raw.get(..4).context("order chunk")?.try_into()?) as usize;
    ensure!(n == expect, "order chunk rows");
    let fl = raw.get(4..4 + n).context("order chunk flags")?;
    let known = fl.iter().filter(|f| *f & flags::KNOWN != 0).count();
    let mut at = 4 + n;
    let planes = raw.get(at..at + 3 * known).context("order chunk tx")?;
    at += 3 * known;
    let counts = raw.get(at..at + known).context("order chunk counts")?;
    at += known;
    let mut out = Vec::with_capacity(n);
    let mut k = 0;
    for &f in fl {
        if f & flags::KNOWN == 0 {
            out.push(RowOrder::unknown(f));
            continue;
        }
        let tx = u32::from(planes[k])
            | u32::from(planes[known + k]) << 8
            | u32::from(planes[2 * known + k]) << 16;
        let mut events = Vec::with_capacity(counts[k] as usize);
        for _ in 0..counts[k] {
            let v = get_varint(raw, &mut at)?;
            events.push(if v == 0 {
                NO_EVENT
            } else {
                u16::try_from(v - 1)?
            });
        }
        out.push(RowOrder {
            flags: f,
            tx,
            events,
        });
        k += 1;
    }
    ensure!(at == raw.len(), "order chunk trailing bytes");
    Ok(out)
}

/// A decompressed chunk of `order.t2`, indexed in one pass without
/// allocating per row; [`IndexedChunk::get`] decodes one row. A wallet read
/// needs a few rows of many chunks: decoding every row of each chunk
/// (`decode_chunk`) cost ~100 µs per chunk.
pub struct IndexedChunk {
    raw: Vec<u8>,
    known: usize,
    /// Per row: its rank among the known rows, `u16::MAX` when unknown.
    rank: Vec<u16>,
    /// Per known row: offset of its first event varint.
    events_at: Vec<u32>,
}

impl IndexedChunk {
    pub fn new(raw: Vec<u8>, expect: usize) -> Result<Self> {
        let n = u32::from_le_bytes(raw.get(..4).context("order chunk")?.try_into()?) as usize;
        ensure!(n == expect, "order chunk rows");
        ensure!(n < usize::from(u16::MAX), "order chunk too large");
        let fl = raw.get(4..4 + n).context("order chunk flags")?;
        let mut rank = Vec::with_capacity(n);
        let mut known = 0usize;
        for f in fl {
            if f & flags::KNOWN != 0 {
                rank.push(known as u16);
                known += 1;
            } else {
                rank.push(u16::MAX);
            }
        }
        let counts_at = 4 + n + 3 * known;
        let mut at = counts_at + known;
        ensure!(raw.len() >= at, "order chunk counts");
        let mut events_at = Vec::with_capacity(known);
        for k in 0..known {
            events_at.push(u32::try_from(at)?);
            for _ in 0..raw[counts_at + k] {
                get_varint(&raw, &mut at)?;
            }
        }
        ensure!(at == raw.len(), "order chunk trailing bytes");
        Ok(IndexedChunk {
            raw,
            known,
            rank,
            events_at,
        })
    }

    /// Row `i` of the chunk.
    pub fn get(&self, i: usize) -> Result<RowOrder> {
        let f = self.raw[4 + i];
        let k = self.rank[i];
        if k == u16::MAX {
            return Ok(RowOrder::unknown(f));
        }
        let (k, n, known) = (usize::from(k), self.rank.len(), self.known);
        let planes = 4 + n;
        let tx = u32::from(self.raw[planes + k])
            | u32::from(self.raw[planes + known + k]) << 8
            | u32::from(self.raw[planes + 2 * known + k]) << 16;
        let count = self.raw[planes + 3 * known + k];
        let mut at = self.events_at[k] as usize;
        let mut events = Vec::with_capacity(usize::from(count));
        for _ in 0..count {
            let v = get_varint(&self.raw, &mut at)?;
            events.push(if v == 0 {
                NO_EVENT
            } else {
                u16::try_from(v - 1)?
            });
        }
        Ok(RowOrder {
            flags: f,
            tx,
            events,
        })
    }
}

fn encode_times(times: &[(u64, i64)], covered: &[(u64, u64)]) -> Result<Vec<u8>> {
    let mut b = Vec::with_capacity(times.len() * 2 + 32);
    put_varint(&mut b, covered.len() as u64);
    for &(a, z) in covered {
        put_varint(&mut b, a);
        put_varint(&mut b, z - a);
    }
    put_varint(&mut b, times.len() as u64);
    let (mut ps, mut pt) = (0u64, 0i64);
    for &(s, t) in times {
        ensure!(s >= ps, "block times out of order");
        put_varint(&mut b, s - ps);
        put_varint(&mut b, zigzag(t - pt));
        (ps, pt) = (s, t);
    }
    pack(&b)
}

type Times = (Vec<(u64, i64)>, Vec<(u64, u64)>);
fn decode_times(raw: &[u8]) -> Result<Times> {
    let mut at = 0;
    let nc = get_varint(raw, &mut at)? as usize;
    ensure!(nc <= raw.len(), "order coverage");
    let mut covered = Vec::with_capacity(nc);
    for _ in 0..nc {
        let a = get_varint(raw, &mut at)?;
        let len = get_varint(raw, &mut at)?;
        covered.push((a, a.checked_add(len).context("order coverage overflow")?));
    }
    let n = get_varint(raw, &mut at)? as usize;
    ensure!(n <= raw.len(), "order times");
    let mut times = Vec::with_capacity(n);
    let (mut s, mut t) = (0u64, 0i64);
    for _ in 0..n {
        s = s
            .checked_add(get_varint(raw, &mut at)?)
            .context("order slot overflow")?;
        t = t
            .checked_add(unzigzag(get_varint(raw, &mut at)?))
            .context("order time overflow")?;
        times.push((s, t));
    }
    ensure!(at == raw.len(), "order times trailing bytes");
    Ok((times, covered))
}

/// Writes `order.t2` for an hour of `rows` rows (`orders` indexed by row
/// number) under a temporary name, synced, then renames it into `hdir`.
/// `times`: (slot, block time in seconds) of the produced blocks of the
/// source range, ascending; `covered`: the slot ranges the source covered.
pub fn write_order_file(
    hdir: &Path,
    revision: [u8; 32],
    orders: &[RowOrder],
    times: &[(u64, i64)],
    covered: &[(u64, u64)],
    stats: &Value,
) -> Result<u64> {
    let tmp = hdir.join(format!("{ORDER_FILE}.tmp"));
    let mut f = std::io::BufWriter::new(File::create(&tmp)?);
    let mut off = 0u64;
    let mut table = Vec::new();
    for chunk in orders.chunks(CHUNK_ROWS as usize) {
        let c = encode_chunk(chunk)?;
        f.write_all(&c)?;
        table.extend(off.to_le_bytes());
        table.extend((c.len() as u32).to_le_bytes());
        off += c.len() as u64;
    }
    let t = encode_times(times, covered)?;
    f.write_all(&t)?;
    let (t_off, t_len) = (off, t.len() as u32);
    off += t.len() as u64;
    let s = pack(stats.to_string().as_bytes())?;
    f.write_all(&s)?;
    let (s_off, s_len) = (off, s.len() as u32);
    off += s.len() as u64;
    f.write_all(&table)?;
    let mut tail = Vec::with_capacity(TAIL + 8);
    tail.extend(revision);
    tail.extend((orders.len() as u32).to_le_bytes());
    tail.extend(CHUNK_ROWS.to_le_bytes());
    tail.extend((orders.len().div_ceil(CHUNK_ROWS as usize) as u32).to_le_bytes());
    tail.extend(t_off.to_le_bytes());
    tail.extend(t_len.to_le_bytes());
    tail.extend(s_off.to_le_bytes());
    tail.extend(s_len.to_le_bytes());
    tail.extend((table.len() as u32).to_le_bytes());
    tail.extend(off.to_le_bytes());
    tail.extend(MAGIC);
    f.write_all(&tail)?;
    let f = f.into_inner().map_err(|e| e.into_error())?;
    f.sync_all()?;
    let bytes = f.metadata()?.len();
    drop(f);
    rename_durable(&tmp, &hdir.join(ORDER_FILE))?;
    sync_dir(hdir)?;
    Ok(bytes)
}

/// An opened `order.t2`: its chunk table and block times in memory, chunks
/// read on demand.
pub struct OrderFile {
    pub revision: [u8; 32],
    pub rows: u32,
    chunk_rows: u32,
    chunks: Vec<(u64, u32)>,
    /// (slot, block time in s), ascending.
    pub times: Vec<(u64, i64)>,
    pub covered: Vec<(u64, u64)>,
    stats: (u64, u32),
    file: File,
    len: u64,
}

impl OrderFile {
    /// The order file of hour `name` of store `dir` ([`order_path`]).
    pub fn open_hour(dir: &Path, name: &str) -> Result<Option<OrderFile>> {
        let p = order_path(dir, name);
        OrderFile::open(p.parent().context("order path")?)
    }

    /// `Ok(None)` when the hour has no `order.t2`.
    pub fn open(hdir: &Path) -> Result<Option<OrderFile>> {
        let file = match File::open(hdir.join(ORDER_FILE)) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let len = file.metadata()?.len();
        ensure!(len >= (TAIL + 8) as u64, "order file too short");
        let mut tail = vec![0; TAIL + 8];
        file.read_exact_at(&mut tail, len - (TAIL + 8) as u64)?;
        ensure!(&tail[TAIL..] == MAGIC, "not an order file");
        let u32_at = |i: usize| u32::from_le_bytes(tail[i..i + 4].try_into().unwrap());
        let u64_at = |i: usize| u64::from_le_bytes(tail[i..i + 8].try_into().unwrap());
        let revision: [u8; 32] = tail[..32].try_into()?;
        let (rows, chunk_rows, n) = (u32_at(32), u32_at(36), u32_at(40) as u64);
        let (t_off, t_len) = (u64_at(44), u32_at(52));
        let (s_off, s_len) = (u64_at(56), u32_at(64));
        let (table_len, table_off) = (u32_at(68) as u64, u64_at(72));
        ensure!(
            chunk_rows > 0
                && chunk_rows <= MAX_CHUNK_ROWS
                && n == u64::from(rows.div_ceil(chunk_rows)),
            "order chunks"
        );
        ensure!(
            table_len == n * 12
                && table_off.checked_add(table_len) == Some(len - tail.len() as u64),
            "order table"
        );
        let mut table = vec![0; table_len as usize];
        file.read_exact_at(&mut table, table_off)?;
        let chunks: Vec<(u64, u32)> = table
            .chunks_exact(12)
            .map(|c| {
                (
                    u64::from_le_bytes(c[..8].try_into().unwrap()),
                    u32::from_le_bytes(c[8..].try_into().unwrap()),
                )
            })
            .collect();
        let inside = |o: u64, l: u32| o.checked_add(u64::from(l)).is_some_and(|e| e <= table_off);
        ensure!(
            chunks.iter().all(|&(o, l)| inside(o, l))
                && inside(t_off, t_len)
                && inside(s_off, s_len),
            "order frame bounds"
        );
        let mut t = vec![0; t_len as usize];
        file.read_exact_at(&mut t, t_off)?;
        let (times, covered) = decode_times(&decompress_frame(&t)?)?;
        Ok(Some(OrderFile {
            revision,
            rows,
            chunk_rows,
            chunks,
            times,
            covered,
            stats: (s_off, s_len),
            file,
            len,
        }))
    }

    pub fn bytes(&self) -> u64 {
        self.len
    }

    /// Statistics written with the file.
    pub fn stats(&self) -> Result<Value> {
        let mut s = vec![0; self.stats.1 as usize];
        self.file.read_exact_at(&mut s, self.stats.0)?;
        Ok(serde_json::from_slice(&decompress_frame(&s)?)?)
    }

    /// Orders of chunk `k` (rows `k * chunk_rows ..`).
    pub fn chunk(&self, k: u32) -> Result<Vec<RowOrder>> {
        let &(off, len) = self.chunks.get(k as usize).context("order chunk")?;
        let mut c = vec![0; len as usize];
        self.file.read_exact_at(&mut c, off)?;
        let start = k * self.chunk_rows;
        let n = self.chunk_rows.min(self.rows - start) as usize;
        decode_chunk(&decompress_frame(&c)?, n)
    }
    /// Chunk `k`, decompressed and indexed (rows decoded on demand).
    pub fn indexed_chunk(&self, k: u32) -> Result<IndexedChunk> {
        let &(off, len) = self.chunks.get(k as usize).context("order chunk")?;
        let mut c = vec![0; len as usize];
        self.file.read_exact_at(&mut c, off)?;
        let start = k * self.chunk_rows;
        let n = self.chunk_rows.min(self.rows - start) as usize;
        IndexedChunk::new(decompress_frame(&c)?, n)
    }
    pub fn chunk_rows(&self) -> u32 {
        self.chunk_rows
    }

    /// Block time (s) of a slot of the source range.
    pub fn block_time(&self, slot: u64) -> Option<i64> {
        self.times
            .binary_search_by_key(&slot, |t| t.0)
            .ok()
            .map(|i| self.times[i].1)
    }
}

/// Chunks an [`OrderReader`] keeps, decompressed (~25 Ko each): a whole hour.
const CACHED_CHUNKS: usize = 256;

/// Reads the orders of chosen rows of an hour, chunk by chunk (cached). A
/// wallet read jumps between the blocks of its tokens: several chunks stay
/// decoded, not only the last one.
pub struct OrderReader {
    pub file: OrderFile,
    cache: std::collections::HashMap<u32, IndexedChunk>,
}
impl OrderReader {
    pub fn new(file: OrderFile) -> Self {
        OrderReader {
            file,
            cache: std::collections::HashMap::new(),
        }
    }
    /// Order of row `row` of the hour; unknown beyond the file's rows.
    pub fn get(&mut self, row: u32) -> Result<RowOrder> {
        if row >= self.file.rows {
            return Ok(RowOrder::unknown(flags::UNKNOWN_NOT_COVERED));
        }
        let k = row / self.file.chunk_rows;
        if !self.cache.contains_key(&k) {
            if self.cache.len() >= CACHED_CHUNKS {
                self.cache.clear();
            }
            self.cache.insert(k, self.file.indexed_chunk(k)?);
        }
        self.cache[&k].get((row - k * self.file.chunk_rows) as usize)
    }
}

pub mod finality;
pub mod hour;
pub mod sqd;

#[cfg(test)]
mod tests;
