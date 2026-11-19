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

/// Token `t.key`'s trades of the hour of `p` in blocks `blocks` (the read's
/// plan), for a read of columns `mask` (within [`column::FAST`]). `None`:
/// the file cannot answer this read exactly (read the blocks).
pub(crate) fn token_hour(
    p: &Partial,
    t: &Target,
    mask: u64,
    blocks: &[u32],
) -> Result<Option<Slim>> {
    debug_assert!(!t.wallet && mask & !column::FAST == 0);
    let me = Key::of(t.key);
    let mut mine: Option<u32> = None;
    let mut others: HashSet<u32> = HashSet::new();
    let mut acc = Acc::default();
    let chunks: Vec<usize> = blocks
        .iter()
        .map(|&b| p.chunk_of(b).context("block without chunk"))
        .collect::<Result<_>>()?;
    p.will_need(&chunks);
    for &i in &chunks {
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
        acc.add(&piece, mine, t);
    }
    acc.finish(p, t, mask)
}

/// A token's trades of an hour, gathered chunk by chunk (in the order of
/// its blocks) from the decoded chunks of its derived file.
#[derive(Default)]
pub(crate) struct Acc {
    trades: Vec<Trade>,
    skipped_times: Vec<Option<i64>>,
    /// Some trade of the token in a chunk added is outside the window.
    cut: bool,
}

impl Acc {
    /// The trades of `piece` of token `mine` (its id in the hour's keys;
    /// `None`: not in the hour) in the window and side of `t`.
    pub(crate) fn add(
        &mut self,
        piece: &crate::compute::hour::Piece,
        mine: Option<u32>,
        t: &Target,
    ) {
        let mut at = 0usize;
        for r in &piece.runs {
            let range = at..at + r.n as usize;
            at = range.end;
            if Some(r.mint) != mine {
                continue;
            }
            for s in &r.skipped {
                if s.is_none_or(|ts| t.in_window(ts)) {
                    self.skipped_times.push(*s);
                }
            }
            for j in range {
                let time = piece.time[j];
                if !t.in_window(time) {
                    self.cut = true;
                    continue;
                }
                let side = piece.side[j];
                if !t.accepts(side) {
                    continue;
                }
                self.trades.push(Trade {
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

    /// The token's hour for a read of columns `mask`; `None`: the file
    /// cannot answer it exactly (read the blocks).
    pub(crate) fn finish(self, p: &Partial, t: &Target, mask: u64) -> Result<Option<Slim>> {
        let Some(ready) = self.prepare(t, mask) else {
            return Ok(None);
        };
        let names = p.addresses(&ready.ids)?;
        Ok(Some(ready.finish(names)))
    }

    /// [`Acc::finish`] but the addresses: the trades kept, and the ids
    /// ([`Ready::ids`]) whose addresses [`Ready::finish`] takes.
    pub(crate) fn prepare(self, t: &Target, mask: u64) -> Option<Ready> {
        let Acc {
            mut trades,
            skipped_times,
            cut,
        } = self;
        let market_flags = mask & column::M_FLAGS != 0;
        if market_flags {
            if t.side == SideFilter::Any {
                // The chain bits of the file are over the token's whole hour:
                // a batch holding only part of it checks other pairs of trades.
                if cut {
                    return None;
                }
            } else {
                // A read of one side checks no chain (`batch::chain`).
                let chain = mf::CHAIN_BREAK
                    | mf::CHAIN_UNCHECKED
                    | mf::QUOTE_CHAIN_BREAK
                    | mf::QUOTE_CHAIN_UNCHECKED;
                for x in &mut trades {
                    x.flags = (x.flags & !chain) | mf::CHAIN_UNCHECKED | mf::QUOTE_CHAIN_UNCHECKED;
                }
            }
        }
        // Provider order; a repeated `(line, op)` keeps the last one (as
        // `Scan::finish`; the file holds none).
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
        let (traders, quotes) = (mask & column::TRADER != 0, mask & column::QUOTE_MINT != 0);
        let mut ids: Vec<u32> = kept
            .iter()
            .flat_map(|x| {
                [
                    if traders { x.trader } else { NONE },
                    if quotes { x.quote } else { NONE },
                ]
            })
            .filter(|&i| i != NONE)
            .collect();
        ids.sort_unstable();
        ids.dedup();
        Some(Ready {
            mint: t.key.to_owned(),
            trades: kept,
            ids,
            skipped_times,
            market_flags,
            mask,
        })
    }
}

/// A token's hour but the addresses of its traders and quotes.
pub(crate) struct Ready {
    mint: String,
    trades: Vec<Trade>,
    /// The ids (sorted, unique) whose addresses [`Ready::finish`] takes.
    pub ids: Vec<u32>,
    skipped_times: Vec<Option<i64>>,
    market_flags: bool,
    mask: u64,
}

impl Ready {
    /// With `names`, the addresses of [`Ready::ids`] in order.
    pub(crate) fn finish(self, names: Vec<Key>) -> Slim {
        let names = self
            .ids
            .iter()
            .zip(names)
            .map(|(&i, k)| (i, k.text()))
            .collect();
        Slim {
            mint: self.mint,
            trades: self.trades,
            names,
            skipped_times: self.skipped_times,
            market_flags: self.market_flags,
            mask: self.mask,
        }
    }
}

impl Slim {
    /// The batch with the columns asked for (the caller then applies
    /// [`HourBatch::select`], which leaves the others empty).
    fn finish(self, hour: i64, source: BatchSource, complete: bool) -> HourBatch {
        let n = self.trades.len();
        let has = |bit: u64| self.mask & bit != 0;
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
        if self.market_flags {
            b.market = Some(MarketColumns {
                flags: t.iter().map(|x| x.flags).collect(),
                ..Default::default()
            });
        }
        b.addresses = addresses;
        b
    }
}
