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
    compute::hour::{Key, NONE, Piece},
    derived::Partial,
};
use anyhow::{Context, Result};
use funrun_proto::columns::{
    BatchSource, HourBatch, MarketColumns, SideFilter, column, market_flags as mf,
};
use std::collections::{HashMap, HashSet};

/// Compressed bytes of chunks read together at most.
const GROUP_BYTES: u64 = 8 << 20;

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
    /// The trade's row in the hour (block start + `pos`; [`NONE`]: unknown).
    row: u32,
    /// With `Target::order` or `Target::tx`: what `Scan` joins to it.
    order: (u32, u16, f64, u8),
    tx: (u32, u16, u8),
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
    with_order: bool,
    with_tx: bool,
    /// The columns asked for: the others are left empty.
    mask: u64,
}

/// What a trade without order or transaction gets (`Scan::push`).
const NO_ORDER: (u32, u16, f64, u8) = (
    token_history::order::NO_TX,
    token_history::order::NO_EVENT,
    f64::NAN,
    token_history::order::flags::UNKNOWN_NOT_COVERED,
);
const NO_TX: (u32, u16, u8) = (
    token_history::tx::NO_TX_ID,
    u16::MAX,
    funrun_proto::columns::tx_flags::UNKNOWN,
);

/// The order and transaction of each trade, from the hour's `order.t2` and
/// `tx.t2` when current, as `Scan` joins them (`Scan::attach_order`,
/// `Scan::row`). `false` (read the blocks) when a file cannot be read: the
/// blocks read says why. `other_rows`: rows of the token's trades of the
/// other side, whose order the blocks read too.
fn join(
    dir: &std::path::Path,
    row: &token_history::thp2::HourRow,
    t: &Target,
    trades: &mut [Trade],
    other_rows: &[u32],
) -> Result<bool> {
    use token_history::order::{self as chain, OrderFile, OrderReader, RowOrder};
    use token_history::tx::{self as txs, RowTx, TxFile, TxReader};
    let opened = (|| -> Result<_> {
        let tx = if t.tx {
            TxFile::current(dir, row)?.map(TxReader::new)
        } else {
            None
        };
        let rev = chain::order_revision(&row.name, row.rows, &row.receipt);
        let order = OrderFile::open_hour(dir, &row.name)?
            .filter(|f| f.revision == rev && u64::from(f.rows) == row.rows)
            .map(OrderReader::new);
        Ok((order, tx))
    })();
    let Ok((mut order, mut tx)) = opened else {
        return Ok(false);
    };
    let joined = (|| -> Result<()> {
        if let Some(r) = order.as_mut() {
            for &x in other_rows {
                r.get(x)?;
            }
        }
        for x in trades.iter_mut() {
            let (o, time) = match order.as_mut() {
                Some(r) => {
                    let o = r.get(x.row)?;
                    let time = r
                        .file
                        .block_time(x.slot)
                        .map_or(f64::NAN, |t| t as f64 * 1000.0);
                    (o, time)
                }
                None => (
                    RowOrder::unknown(chain::flags::UNKNOWN_NOT_COVERED),
                    f64::NAN,
                ),
            };
            x.order = (o.tx, o.event_of(x.op as usize), time, o.flags);
            if t.tx {
                let rtx = match tx.as_mut() {
                    Some(r) => r.get(x.row)?,
                    None => RowTx::UNKNOWN,
                };
                x.tx = txs::op_tx(&rtx, x.line as u64, Some(x.op as usize), Some(&o));
            }
        }
        Ok(())
    })();
    Ok(joined.is_ok())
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

/// Chunks `chunks` of `p` decoded in order, read together
/// [`GROUP_BYTES`] at a time (memory bounded by a group).
fn pieces<'a>(p: &'a Partial, chunks: &'a [usize]) -> impl Iterator<Item = Result<Piece>> + 'a {
    let mut from = 0usize;
    let mut group: std::vec::IntoIter<(Vec<u8>, usize)> = Vec::new().into_iter();
    std::iter::from_fn(move || {
        if let Some((z, i)) = group.next() {
            return Some(p.decode(i, &z));
        }
        if from == chunks.len() {
            return None;
        }
        let (mut to, mut bytes) = (from, 0u64);
        while to < chunks.len() && (to == from || bytes + p.chunk_len(chunks[to]) <= GROUP_BYTES) {
            bytes += p.chunk_len(chunks[to]);
            to += 1;
        }
        let g = &chunks[from..to];
        from = to;
        match p.raw_chunks(g) {
            Ok(v) => {
                group = v
                    .into_iter()
                    .zip(g.iter().copied())
                    .collect::<Vec<_>>()
                    .into_iter();
                group.next().map(|(z, i)| p.decode(i, &z))
            }
            Err(e) => {
                from = chunks.len();
                Some(Err(e))
            }
        }
    })
}

/// Token `t.key`'s trades of the hour of `p` in blocks `blocks` (the read's
/// plan), for a read of columns `mask` (within [`column::FAST`]). `None`:
/// the file cannot answer this read exactly (read the blocks).
pub(crate) fn token_hour(
    p: &Partial,
    dir: &std::path::Path,
    row: &token_history::thp2::HourRow,
    t: &Target,
    mask: u64,
    blocks: &[(u32, u32)],
) -> Result<Option<Slim>> {
    debug_assert!(!t.wallet && mask & !column::FAST == 0);
    // `market.flags` with the on-chain order: chained in that order
    // (`Scan::finish`), not the file's.
    if t.order && mask & column::M_FLAGS != 0 {
        return Ok(None);
    }
    let joins = t.order || t.tx;
    // Rows of trades of other sides: the blocks read their order too.
    let mut other_rows: Vec<u32> = Vec::new();
    let me = Key::of(t.key);
    let mut mine: Option<u32> = None;
    let mut others: HashSet<u32> = HashSet::new();
    let mut trades = Vec::new();
    let mut skipped_times = Vec::new();
    // Every trade of the token in the hour is in the window.
    let mut whole = true;
    let chunks: Vec<usize> = blocks
        .iter()
        .map(|&(b, _)| p.chunk_of(b).context("block without chunk"))
        .collect::<Result<_>>()?;
    for (piece, &(_, start)) in pieces(p, &chunks).zip(blocks) {
        let piece = piece?;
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
                let at_row = match piece.pos[j] {
                    NONE => NONE,
                    pos => start.checked_add(pos).unwrap_or(NONE),
                };
                if joins && at_row == NONE {
                    // Not joinable to the hour's rows: read the blocks.
                    return Ok(None);
                }
                if !t.accepts(side) {
                    if joins {
                        other_rows.push(at_row);
                    }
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
                    row: at_row,
                    order: NO_ORDER,
                    tx: NO_TX,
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
    if joins && !join(dir, row, t, &mut kept, &other_rows)? {
        return Ok(None);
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
    let names = ids
        .iter()
        .zip(p.addresses(&ids)?)
        .map(|(&i, k)| (i, k.text()))
        .collect();
    if t.order {
        // On-chain order; unknown transactions last within their slot, then
        // provider order (`Scan::finish`).
        kept.sort_by_key(|x| (x.slot, x.order.0, x.order.1, x.line, x.op));
    }
    Ok(Some(Slim {
        mint: t.key.to_owned(),
        trades: kept,
        with_order: t.order,
        with_tx: t.tx,
        names,
        skipped_times,
        market_flags,
        mask,
    }))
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
        if self.with_order {
            let mut o = funrun_proto::columns::OrderColumns::with_capacity(n);
            for x in t {
                o.tx_index.push(x.order.0);
                o.event_index.push(x.order.1);
                o.block_time_ms.push(x.order.2);
                o.flags.push(x.order.3);
            }
            b.order = Some(o);
        }
        if self.with_tx {
            let mut c = funrun_proto::columns::TxColumns::with_capacity(n);
            for x in t {
                c.id.push(x.tx.0);
                c.index.push(x.tx.1);
                c.flags.push(x.tx.2);
            }
            b.tx = Some(c);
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
