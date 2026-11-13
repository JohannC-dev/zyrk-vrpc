//! Token reads with `columns` (`ReadRequest::columns`) served from the
//! pre-decoded files (`crate::derived`): when every column asked for is one
//! they hold ([`column::FAST`]) and no `with_*` group is asked for, a token's
//! sealed hour is read from the chunks of its blocks (the ones its postings
//! name, as a read from blocks decodes them) instead of decompressing and
//! decoding the blocks. Any hour whose file is missing, stale or corrupt, or
//! that a file cannot answer exactly (`market.flags` of a read whose window
//! cuts the token's trades of the hour: their chain bits depend on the
//! batch), is read from its blocks.
//!
//! Same values either way: the file holds what a token read of the whole
//! hour returns (tested, `thp2-derived verify`), the window and the side are
//! applied here as a read applies them, the rejected operations recounted
//! from their times, and the batch then goes through
//! [`HourBatch::select`], which rebuilds the address dictionary from the
//! columns kept (the batch does not depend on where it was read from).
use crate::{
    Target,
    batch::Scan,
    compute::hour::{Key, NONE},
    derived::Partial,
};
use anyhow::{Context, Result};
use funrun_proto::columns::{
    BatchSource, HourBatch, MarketColumns, SideFilter, column, market_flags as mf,
};
use std::collections::{HashMap, HashSet};

/// One trade of a token's hour, as the file holds it.
struct Trade {
    line: u32,
    op: u16,
    slot: u64,
    time: i64,
    side: u8,
    protocol: u8,
    /// Ids in the hour's keys ([`NONE`]: no trader).
    trader: u32,
    quote: u32,
    token_raw: u64,
    token_decimals: u8,
    quote_raw: u64,
    quote_decimals: u8,
    flags: u16,
}

/// A token's sealed hour read from its derived file.
pub(crate) struct Slim {
    mint: String,
    trades: Vec<Trade>,
    /// Addresses of the trader and quote ids.
    names: HashMap<u32, String>,
    /// Times of the rejected operations counted (`None`: unknown).
    skipped_times: Vec<Option<i64>>,
    market_flags: bool,
}

/// What one hour of a read gives, from its blocks or its derived file.
pub(crate) enum HourScan {
    Blocks(Scan),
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

/// Token `t.key`'s trades of the hour of `p` in blocks `blocks` (the read's
/// plan), for a read of columns `mask` (within [`column::FAST`]). `None`:
/// the file cannot answer this read exactly (read the blocks).
pub(crate) fn token_hour(p: &Partial, t: &Target, mask: u64, blocks: &[u32]) -> Result<Option<Slim>> {
    debug_assert!(!t.wallet && mask & !column::FAST == 0);
    let me = Key::of(t.key);
    let mut mine: Option<u32> = None;
    let mut others: HashSet<u32> = HashSet::new();
    let mut trades = Vec::new();
    let mut skipped_times = Vec::new();
    // Every trade of the token in the hour is in the window.
    let mut whole = true;
    for &b in blocks {
        let i = p.chunk_of(b).context("block without chunk")?;
        let piece = p.piece(i)?;
        if mine.is_none() {
            let mut ids: Vec<u32> = piece
                .runs
                .iter()
                .map(|r| r.mint)
                .filter(|m| !others.contains(m))
                .collect();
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
                    trader: piece.trader[j],
                    quote: piece.quote[j],
                    token_raw: piece.token_raw[j],
                    token_decimals: piece.token_decimals[j],
                    quote_raw: piece.quote_raw[j],
                    quote_decimals: piece.quote_decimals[j],
                    flags: piece.market_flags[j],
                });
            }
        }
    }
    let market_flags = mask & column::M_FLAGS != 0;
    if market_flags {
        if t.side == SideFilter::Any {
            // The chain bits of the file are over the token's whole hour:
            // a batch holding only part of it checks other pairs of trades.
            if !whole {
                return Ok(None);
            }
        } else {
            // A read of one side checks no chain (`batch::chain`).
            for x in &mut trades {
                x.flags = (x.flags & !(mf::CHAIN_BREAK | mf::CHAIN_UNCHECKED)) | mf::CHAIN_UNCHECKED;
            }
        }
    }
    // Provider order; a repeated `(line, op)` keeps the last one (as
    // `Scan::finish`; the file holds none).
    trades.sort_by_key(|x| (x.line, x.op));
    let mut kept: Vec<Trade> = Vec::with_capacity(trades.len());
    for x in trades {
        if kept.last().is_some_and(|l| (l.line, l.op) == (x.line, x.op)) {
            kept.pop();
        }
        kept.push(x);
    }
    let mut ids: Vec<u32> = kept
        .iter()
        .flat_map(|x| [x.trader, x.quote])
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
        trades: kept,
        names,
        skipped_times,
        market_flags,
    }))
}

impl Slim {
    /// The batch with every column the file holds (the caller keeps those
    /// asked for, [`HourBatch::select`]).
    fn finish(self, hour: i64, source: BatchSource, complete: bool) -> HourBatch {
        let n = self.trades.len();
        let mut addresses = vec![self.mint];
        let mut index: HashMap<u32, u32> = HashMap::new();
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
        let mut flags = Vec::with_capacity(if self.market_flags { n } else { 0 });
        for x in &self.trades {
            b.line.push(x.line);
            b.op.push(x.op);
            b.slot.push(x.slot as f64);
            b.time_ms.push(x.time as f64);
            b.side.push(x.side);
            b.protocol.push(x.protocol);
            b.mint.push(0);
            b.trader.push(if x.trader == NONE {
                -1
            } else {
                at(x.trader, &mut addresses) as i32
            });
            b.quote_mint.push(at(x.quote, &mut addresses));
            b.token_raw.push(x.token_raw);
            b.token_decimals.push(x.token_decimals);
            b.quote_raw.push(x.quote_raw);
            b.quote_decimals.push(x.quote_decimals);
            b.token_amount
                .push(crate::row::decimal_f64(x.token_raw.into(), x.token_decimals.into()));
            b.quote_amount
                .push(crate::row::decimal_f64(x.quote_raw.into(), x.quote_decimals.into()));
            if self.market_flags {
                flags.push(x.flags);
            }
        }
        if self.market_flags {
            b.market = Some(MarketColumns {
                flags,
                ..Default::default()
            });
        }
        b.addresses = addresses;
        b
    }
}
