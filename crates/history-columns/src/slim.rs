//! Token reads with `columns` (`ReadRequest::columns`) served from the
//! pre-decoded files (`crate::derived`): when every column asked for is one
//! they hold ([`column::FAST`] on v3, plus [`column::FAST_V4`], `withEvents`
//! and `withOrder` on v4) and neither `withSignatures` nor `withTx` is set, a
//! token's sealed hour is read from the chunks of its blocks (the ones its
//! postings name, as a read from blocks decodes them) instead of decompressing
//! and decoding the blocks. Any hour whose file is missing, stale or corrupt,
//! or that an old v3 file cannot answer (v4 columns, `withEvents`, `withOrder`,
//! or `market.flags` on a cut hour), is read from its blocks.
//!
//! Same values either way: v4 files carry every input needed to recompute
//! `market.flags` chain bits (for cut windows, `withEvents`, and `withOrder`)
//! via [`crate::batch::compute_chain`], `order.t2` is joined by `(row_start +
//! pos)` exactly as `Scan::row_order` does, and the batch then goes through
//! [`HourBatch::select`], which rebuilds the address dictionary from the
//! columns kept (the batch does not depend on where it was read from).
use crate::{
    Target,
    batch::{ChainEntry, Scan, compute_chain},
    compute::hour::{Key, NONE},
    derived::{self, Partial},
};
use anyhow::{Context, Result};
use funrun_proto::columns::{
    BatchSource, EVENT_OP, HourBatch, MarketColumns, OrderColumns, SIDE_EVENT, SideFilter, column,
    market_flags as mf,
};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use token_history::{
    order::{self as chain, OrderFile, OrderReader},
    thp2::HourRow,
};

/// One trade or pool event of a token's hour, as the file holds it.
struct Trade {
    line: u32,
    op: u16,
    slot: u64,
    time: i64,
    side: u8,
    protocol: u8,
    /// Ids in the hour's keys (`NONE`: absent).
    pool: u32,
    trader: u32,
    quote: u32,
    token_raw: u64,
    token_decimals: u8,
    quote_raw: u64,
    quote_decimals: u8,
    flags: u16,
    event: u8,
    tok_res: u64,
    quo_res: u64,
    vt_signed: i64,
    vq_signed: i64,
    pool_fee: u64,
    route_fee: u64,
    /// Block's first row and this row's position within the block (`NONE` if unknown).
    row_start: u32,
    pos: u32,
    /// Filled when `with_order` is set: `(tx_index, event_index, block_time_ms, flags)`.
    order: (u32, u16, f64, u8),
}

impl ChainEntry for Trade {
    fn line(&self) -> u64 {
        self.line as u64
    }
    fn pool(&self) -> u32 {
        self.pool
    }
    fn side(&self) -> u8 {
        self.side
    }
    fn protocol(&self) -> u8 {
        self.protocol
    }
    fn token_raw(&self) -> u64 {
        self.token_raw
    }
    fn quote_raw(&self) -> u64 {
        self.quote_raw
    }
    fn event(&self) -> u8 {
        self.event
    }
    fn reserves(&self) -> Option<(u64, u64)> {
        (self.flags & mf::RESERVES != 0).then_some((self.tok_res, self.quo_res))
    }
    fn virtual_quote_signed(&self) -> Option<i64> {
        ((self.flags & mf::VIRTUAL_QUOTE_RESERVE) != 0 || self.vq_signed < 0)
            .then_some(self.vq_signed)
    }
    fn pool_fee_bps(&self) -> f64 {
        f64::from_bits(self.pool_fee)
    }
    fn route_fee_bps(&self) -> f64 {
        f64::from_bits(self.route_fee)
    }
    fn inverted(&self) -> bool {
        self.flags & mf::INVERTED_POOL != 0
    }
    fn has_market(&self) -> bool {
        true
    }
    fn add_flags(&mut self, bits: u16) {
        self.flags |= bits;
    }
}

/// A token's sealed hour read from its derived file.
pub(crate) struct Slim {
    mint: String,
    /// The mint's id in the hour: address 0 of the batch, whatever column
    /// names it (a fee distribution paid in the token quotes it).
    mint_id: Option<u32>,
    trades: Vec<Trade>,
    /// Addresses of the pool, trader and quote ids.
    names: HashMap<u32, String>,
    /// Times of the rejected operations counted (`None`: unknown).
    skipped_times: Vec<Option<i64>>,
    with_order: bool,
    /// The columns asked for: the others are left empty.
    mask: u64,
}

/// What one hour of a read gives, from its blocks or its derived file.
pub(crate) enum HourScan {
    Blocks(Box<Scan>),
    Derived(Slim),
}

impl HourScan {
    pub fn is_empty(&self) -> bool {
        match self {
            HourScan::Blocks(s) => s.is_empty(),
            HourScan::Derived(s) => s.trades.is_empty() && s.skipped_times.is_empty(),
        }
    }
    pub fn skipped(&self) -> u64 {
        match self {
            HourScan::Blocks(s) => s.skipped(),
            HourScan::Derived(s) => s.skipped_times.len() as u64,
        }
    }
    pub fn skipped_times(&self) -> Vec<Option<i64>> {
        match self {
            HourScan::Blocks(s) => s.skipped_times(),
            HourScan::Derived(s) => s.skipped_times.clone(),
        }
    }
    pub fn finish(self, hour: i64, source: BatchSource, complete: bool) -> HourBatch {
        match self {
            HourScan::Blocks(s) => s.finish(hour, source, complete),
            HourScan::Derived(s) => s.finish(hour, source, complete),
        }
    }
}

/// Token `t.key`'s trades (and events when `t.events`) of the hour of `p` in
/// blocks `blocks` (`(block_id, row_start)` from the read's plan), for a read
/// of columns `mask` (within `column::FAST | column::FAST_V4`). `None`: the
/// file cannot answer this read exactly (read the blocks).
pub(crate) fn token_hour(
    p: &Partial,
    dir: &Path,
    row: &HourRow,
    t: &Target,
    mask: u64,
    blocks: &[(u32, u32)],
) -> Result<Option<Slim>> {
    debug_assert!(!t.wallet && mask & !(column::FAST | column::FAST_V4) == 0);
    let need_v4 = t.events || t.order || (mask & column::FAST_V4 != 0);
    if p.version() < derived::VERSION && need_v4 {
        return Ok(None);
    }
    let extended = p.version() >= derived::VERSION && (need_v4 || mask & column::M_FLAGS != 0);
    let include_events = t.events && t.accepts(SIDE_EVENT);

    let me = Key::of(t.key);
    let mut mine: Option<u32> = None;
    let mut others: HashSet<u32> = HashSet::new();
    let mut trades = Vec::new();
    let mut events = Vec::new();
    let mut suppress_lines: HashSet<u32> = HashSet::new();
    let mut skipped_times = Vec::new();
    // Every trade of the token in the hour is in the window (used by v3 fallback).
    let mut whole = true;

    let chunks: Vec<(usize, u32)> = blocks
        .iter()
        .map(|&(b, row_start)| Ok((p.chunk_of(b).context("block without chunk")?, row_start)))
        .collect::<Result<_>>()?;
    let chunk_ids: Vec<usize> = chunks.iter().map(|&(i, _)| i).collect();
    p.will_need(&chunk_ids);

    let default_order = (
        chain::NO_TX,
        chain::NO_EVENT,
        f64::NAN,
        chain::flags::UNKNOWN_NOT_COVERED,
    );

    for &(i, row_start) in &chunks {
        let piece = if extended {
            p.piece_full(i)?
        } else {
            p.piece(i)?
        };
        if mine.is_none() {
            let mut ids: Vec<u32> = piece
                .runs
                .iter()
                .map(|r| r.mint)
                .filter(|m| !others.contains(m))
                .collect();
            if include_events {
                ids.extend(
                    piece
                        .events
                        .iter()
                        .map(|e| e.mint)
                        .filter(|m| !others.contains(m)),
                );
            }
            ids.sort_unstable();
            ids.dedup();
            for (id, k) in ids.iter().zip(p.addresses(&ids)?) {
                if k == me {
                    mine = Some(*id);
                } else {
                    others.insert(*id);
                }
            }
        }
        let mut at = 0usize;
        for r in &piece.runs {
            let range = at..at + r.n as usize;
            at = range.end;
            if Some(r.mint) != mine {
                continue;
            }
            for s in &r.skipped {
                if s.is_none_or(|ts| t.in_window(ts)) {
                    skipped_times.push(*s);
                }
            }
            for j in range {
                let time = piece.time[j];
                if !t.in_window(time) {
                    whole = false;
                    continue;
                }
                let side = piece.side[j];
                if !t.accepts(side) {
                    continue;
                }
                trades.push(Trade {
                    line: piece.line[j],
                    op: piece.op[j],
                    slot: piece.slot[j],
                    time,
                    side,
                    protocol: piece.protocol[j],
                    pool: if extended { piece.pool[j] } else { NONE },
                    trader: piece.trader[j],
                    quote: piece.quote[j],
                    token_raw: piece.token_raw[j],
                    token_decimals: piece.token_decimals[j],
                    quote_raw: piece.quote_raw[j],
                    quote_decimals: piece.quote_decimals[j],
                    flags: piece.market_flags[j],
                    event: mf::EVENT_NONE,
                    tok_res: if extended { piece.tok_res[j] } else { 0 },
                    quo_res: if extended { piece.quo_res[j] } else { 0 },
                    vt_signed: if extended { piece.vt_signed[j] } else { 0 },
                    vq_signed: if extended { piece.vq_signed[j] } else { 0 },
                    pool_fee: if extended {
                        piece.pool_fee[j]
                    } else {
                        f64::NAN.to_bits()
                    },
                    route_fee: if extended {
                        piece.route_fee[j]
                    } else {
                        f64::NAN.to_bits()
                    },
                    row_start,
                    pos: piece.pos[j],
                    order: default_order,
                });
            }
        }
        if include_events && let Some(m) = mine {
            for e in &piece.events {
                if e.mint != m || !t.in_window(e.time) {
                    continue;
                }
                if e.event != mf::EVENT_CREATE {
                    suppress_lines.insert(e.line);
                }
                events.push(Trade {
                    line: e.line,
                    op: EVENT_OP,
                    slot: e.slot,
                    time: e.time,
                    side: SIDE_EVENT,
                    protocol: e.protocol,
                    pool: e.pool,
                    trader: e.trader,
                    quote: e.quote,
                    token_raw: e.token_raw,
                    token_decimals: e.token_decimals,
                    quote_raw: e.quote_raw,
                    quote_decimals: e.quote_decimals,
                    flags: e.market_flags,
                    event: e.event,
                    tok_res: e.tok_res,
                    quo_res: e.quo_res,
                    vt_signed: e.vt_signed,
                    vq_signed: e.vq_signed,
                    pool_fee: e.pool_fee_bits,
                    route_fee: e.route_fee_bits,
                    row_start,
                    pos: e.pos,
                    order: default_order,
                });
            }
        }
    }

    if include_events {
        if !suppress_lines.is_empty() {
            trades.retain(|x| !suppress_lines.contains(&x.line));
        }
        trades.extend(events);
    }

    // Provider order; a repeated `(line, op)` keeps the last one (as `Scan::finish`).
    trades.sort_by_key(|x| (x.line, x.op));
    let mut kept: Vec<Trade> = Vec::with_capacity(trades.len());
    for x in trades {
        if kept
            .last()
            .is_some_and(|l| (l.line, l.op) == (x.line, x.op))
        {
            kept.pop();
        }
        kept.push(x);
    }

    if t.order {
        let rev = chain::order_revision(&row.name, row.rows, &row.receipt);
        let mut reader = OrderFile::open_hour(dir, &row.name)?
            .filter(|f| f.revision == rev && u64::from(f.rows) == row.rows)
            .map(OrderReader::new);
        if let Some(r) = reader.as_mut() {
            for x in &mut kept {
                if x.pos == NONE {
                    continue;
                }
                let o = r.get(x.row_start + x.pos)?;
                let ev = if x.side == SIDE_EVENT {
                    o.event_of(usize::MAX)
                } else {
                    o.event_of(x.op as usize)
                };
                let time = r
                    .file
                    .block_time(x.slot)
                    .map_or(f64::NAN, |s| s as f64 * 1000.0);
                x.order = (o.tx, ev, time, o.flags);
            }
        }
        // On-chain order; unknown transactions last within their slot, then provider order.
        kept.sort_by_key(|x| (x.slot, x.order.0, x.order.1, x.line, x.op));
    }

    let market_flags = mask & column::M_FLAGS != 0;
    if market_flags {
        let chain_bits = mf::CHAIN_BREAK
            | mf::CHAIN_UNCHECKED
            | mf::QUOTE_CHAIN_BREAK
            | mf::QUOTE_CHAIN_UNCHECKED;
        if extended {
            // Recompute chain bits in the exact order of this batch (works for
            // cut windows, `withEvents`, and `withOrder`).
            for x in &mut kept {
                x.flags &= !chain_bits;
            }
            compute_chain(&mut kept, !t.wallet && t.side == SideFilter::Any);
        } else if t.side == SideFilter::Any {
            // v3 file: chain bits are over the token's whole hour.
            if !whole {
                return Ok(None);
            }
        } else {
            // A read of one side checks no chain (`batch::compute_chain`).
            for x in &mut kept {
                x.flags = (x.flags & !chain_bits) | mf::CHAIN_UNCHECKED | mf::QUOTE_CHAIN_UNCHECKED;
            }
        }
    }

    let (pools, traders, quotes) = (
        mask & column::POOL != 0,
        mask & column::TRADER != 0,
        mask & column::QUOTE_MINT != 0,
    );
    let mut ids: Vec<u32> = kept
        .iter()
        .flat_map(|x| {
            [
                if pools { x.pool } else { NONE },
                if traders { x.trader } else { NONE },
                if quotes { x.quote } else { NONE },
            ]
        })
        .filter(|&i| i != NONE)
        .collect();
    ids.sort_unstable();
    ids.dedup();
    let names = ids
        .iter()
        .zip(p.addresses(&ids)?)
        .map(|(&i, k)| (i, k.text()))
        .collect();
    Ok(Some(Slim {
        mint: t.key.to_owned(),
        mint_id: mine,
        trades: kept,
        names,
        skipped_times,
        with_order: t.order,
        mask,
    }))
}

impl Slim {
    /// The batch with the columns asked for (the caller then applies
    /// [`HourBatch::select`], which leaves the others empty and rebuilds the
    /// address dictionary in canonical order).
    fn finish(self, hour: i64, source: BatchSource, complete: bool) -> HourBatch {
        let n = self.trades.len();
        let has = |bit: u64| self.mask & bit != 0;
        let mut addresses = vec![self.mint];
        let mut index: HashMap<u32, u32> = self.mint_id.map(|m| (m, 0)).into_iter().collect();
        let mut at = |id: u32, addresses: &mut Vec<String>| -> u32 {
            *index.entry(id).or_insert_with(|| {
                addresses.push(self.names[&id].clone());
                addresses.len() as u32 - 1
            })
        };
        let mut b = HourBatch {
            hour,
            source,
            complete,
            skipped: u32::try_from(self.skipped_times.len()).unwrap_or(u32::MAX),
            len: n,
            ..Default::default()
        };
        let t = &self.trades;
        macro_rules! fill {
            ($bit:ident, $f:ident, $e:expr) => {
                if has(column::$bit) {
                    b.$f = t.iter().map($e).collect();
                }
            };
        }
        fill!(LINE, line, |x| x.line);
        fill!(OP, op, |x| x.op);
        fill!(SLOT, slot, |x| x.slot as f64);
        fill!(TIME_MS, time_ms, |x| x.time as f64);
        fill!(SIDE, side, |x| x.side);
        fill!(PROTOCOL, protocol, |x| x.protocol);
        fill!(MINT, mint, |_| 0);
        fill!(TOKEN_RAW, token_raw, |x| x.token_raw);
        fill!(TOKEN_DECIMALS, token_decimals, |x| x.token_decimals);
        fill!(QUOTE_RAW, quote_raw, |x| x.quote_raw);
        fill!(QUOTE_DECIMALS, quote_decimals, |x| x.quote_decimals);
        fill!(TOKEN_AMOUNT, token_amount, |x| crate::row::decimal_f64(
            x.token_raw.into(),
            x.token_decimals.into()
        ));
        fill!(QUOTE_AMOUNT, quote_amount, |x| crate::row::decimal_f64(
            x.quote_raw.into(),
            x.quote_decimals.into()
        ));
        if has(column::POOL) {
            b.pool = t
                .iter()
                .map(|x| {
                    if x.pool == NONE {
                        -1
                    } else {
                        at(x.pool, &mut addresses) as i32
                    }
                })
                .collect();
        }
        if has(column::TRADER) {
            b.trader = t
                .iter()
                .map(|x| {
                    if x.trader == NONE {
                        -1
                    } else {
                        at(x.trader, &mut addresses) as i32
                    }
                })
                .collect();
        }
        if has(column::QUOTE_MINT) {
            b.quote_mint = t.iter().map(|x| at(x.quote, &mut addresses)).collect();
        }
        if self.mask & (column::MARKET | column::MARKET_SIGNED) != 0 {
            let mut m = MarketColumns::default();
            macro_rules! mfill {
                ($bit:ident, $f:ident, $e:expr) => {
                    if has(column::$bit) {
                        m.$f = t.iter().map($e).collect();
                    }
                };
            }
            mfill!(M_TOKEN_RESERVE, token_reserve, |x| x.tok_res);
            mfill!(M_QUOTE_RESERVE, quote_reserve, |x| x.quo_res);
            mfill!(M_VIRTUAL_TOKEN_RESERVE, virtual_token_reserve, |x| {
                x.vt_signed.max(0) as u64
            });
            mfill!(M_VIRTUAL_QUOTE_RESERVE, virtual_quote_reserve, |x| {
                x.vq_signed.max(0) as u64
            });
            mfill!(M_POOL_FEE_BPS, pool_fee_bps, |x| f64::from_bits(x.pool_fee));
            mfill!(M_ROUTE_FEE_BPS, route_fee_bps, |x| {
                f64::from_bits(x.route_fee)
            });
            mfill!(M_FLAGS, flags, |x| x.flags);
            mfill!(M_EVENT, event, |x| x.event);
            mfill!(
                M_VIRTUAL_TOKEN_RESERVE_SIGNED,
                virtual_token_reserve_signed,
                |x| x.vt_signed
            );
            mfill!(
                M_VIRTUAL_QUOTE_RESERVE_SIGNED,
                virtual_quote_reserve_signed,
                |x| x.vq_signed
            );
            b.market = Some(m);
        }
        if self.with_order {
            b.order = Some(OrderColumns {
                tx_index: t.iter().map(|x| x.order.0).collect(),
                event_index: t.iter().map(|x| x.order.1).collect(),
                block_time_ms: t.iter().map(|x| x.order.2).collect(),
                flags: t.iter().map(|x| x.order.3).collect(),
            });
        }
        b.addresses = addresses;
        b
    }
}
