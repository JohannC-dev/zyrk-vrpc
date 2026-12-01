//! The operations selected in one hour, then laid out as an `HourBatch`.
use crate::{
    HOUR, Target,
    row::{self, NormOp, Row, RowCtx},
};
use anyhow::{Result, ensure};
use funrun_proto::columns::{
    BatchSource, EVENT_OP, HourBatch, MarketColumns, NO_TX_ID, OrderColumns, SIDE_EVENT, TxColumns,
    market_flags as mf, tx_flags,
};
use std::collections::HashMap;
pub(crate) use token_history::chain_check::{ChainEntry, Link, Open, compute_chain, judge};
use token_history::chain_check::{PoolEnd, RowLink};
use token_history::order::{self as chain, OrderFile, OrderReader, RowOrder};
use token_history::tx::{self as txs, RowTx, TxFile, TxReader};

mod fast;
pub(crate) use fast::Memo;

/// One selected operation, its addresses already in the batch dictionary.
struct Entry {
    line: u64,
    op: u32,
    side: u8,
    protocol: u8,
    mint: u32,
    pool: u32,
    trader: i32,
    quote: u32,
    token_raw: u64,
    decimals: u8,
    quote_raw: u64,
    quote_decimals: u8,
    ts: i64,
    slot: i64,
    received: Option<i64>,
    price_sol: f64,
    price_usd: f64,
    quote_price_usd: f64,
    quote_price_sol: f64,
    /// `HourBatch::token_owner` (address id, -1 none).
    token_owner: i32,
    price: f64,
    usd_micro: Option<i64>,
    signature: Option<String>,
    market: Option<Box<Market>>,
    /// With `Target::order`: transaction index, event rank, block time (ms),
    /// flags.
    order: (u32, u16, f64, u8),
    /// With `Target::tx`: transaction id, place in it, `tx_flags`.
    tx: (u32, u16, u8),
}

/// [`MarketColumns`] of one entry.
struct Market {
    reserves: Option<(u64, u64)>,
    /// Each side on its own: PumpSwap rows often carry only one of them.
    virtual_token: Option<u64>,
    virtual_quote: Option<u64>,
    /// The same with their sign (PumpSwap sends negative ones, which the
    /// two above leave out).
    virtual_token_signed: Option<i64>,
    virtual_quote_signed: Option<i64>,
    pool_fee_bps: f64,
    route_fee_bps: f64,
    holder_rewards_bps: f64,
    creator_fee_recipient: i32,
    signer: i32,
    priority_fee_raw: u64,
    flags: u16,
    event: u8,
    /// PumpSwap pool inverted on-chain (token = on-chain quote): its fees are
    /// taken in tokens, which the provider's token reserve leaves out.
    inverted: bool,
}

fn bps(v: Option<&row::V<'_>>) -> f64 {
    row::dec(v).map_or(f64::NAN, |(n, s)| row::decimal_f64(n, s) * 10_000.0)
}

fn pair(t: Option<&row::V<'_>>, q: Option<&row::V<'_>>, ctx: &RowCtx) -> Option<(u64, u64)> {
    Some((
        row::raw_units(t, ctx.decimals)? as u64,
        row::raw_units(q, ctx.quote_decimals)? as u64,
    ))
}

/// The virtual reserve bits of a row: one per side present, and
/// [`mf::VIRTUAL_RESERVES`] when both are (as before the per-side bits).
fn virtual_flags(token: bool, quote: bool) -> u16 {
    let mut f = 0;
    if token {
        f |= mf::VIRTUAL_TOKEN_RESERVE;
    }
    if quote {
        f |= mf::VIRTUAL_QUOTE_RESERVE;
    }
    if token && quote {
        f |= mf::VIRTUAL_RESERVES;
    }
    f
}

fn is_true(v: Option<&row::V<'_>>) -> bool {
    matches!(v, Some(row::V::Bool(true)))
}

/// One hour of one scope, as `query::Scan` sees it.
pub(crate) struct Scan {
    wallet: bool,
    with_signatures: bool,
    entries: Vec<Entry>,
    dict: HashMap<String, u32>,
    addresses: Vec<String>,
    /// Token scope: every rejected operation of the rows read.
    token_skipped: u64,
    /// Wallet scope: rejected buy/sell operations of the wallet in the window.
    wallet_skipped: u64,
    /// Timestamp of each counted rejected operation (`None`: unknown), for
    /// exports: a local reader recounts `skipped` for a narrower window.
    skipped_times: Vec<Option<i64>>,
    /// No side filter: a token read then holds every trade of its rows.
    all_sides: bool,
    /// With `Target::order`: the hour's `order.t2` when it is current.
    order: Option<OrderReader>,
    /// `row_start` of the blocks read (row number = start + position).
    starts: HashMap<u32, u32>,
    with_order: bool,
    /// With `Target::tx`: the hour's `tx.t2` when it is current.
    tx: Option<TxReader>,
    with_tx: bool,
    /// `Target::signed_virtual`.
    signed_virtual: bool,
    /// `Target::quote_price_sol`.
    quote_price_sol: bool,
    /// `Target::token_owner`.
    token_owner: bool,
    /// `allhours`: emit both the event row and any trade ops of an event row
    /// (e.g. a `migrate` carrying a buy), and compute trade chain bits without
    /// events so `Piece::market_flags` matches a plain (`events: false`) read.
    keep_event_trades: bool,
    /// The transaction of the next journal row (`Scan::live_tx`).
    live_tx: Option<RowTx>,
}

impl Scan {
    pub fn new(t: &Target) -> Self {
        Self {
            wallet: t.wallet,
            with_signatures: t.with_signatures,
            entries: Vec::new(),
            dict: HashMap::new(),
            addresses: Vec::new(),
            token_skipped: 0,
            wallet_skipped: 0,
            skipped_times: Vec::new(),
            all_sides: t.side == funrun_proto::columns::SideFilter::Any,
            order: None,
            starts: HashMap::new(),
            with_order: t.order,
            tx: None,
            with_tx: t.tx,
            signed_virtual: t.signed_virtual,
            quote_price_sol: t.quote_price_sol,
            token_owner: t.token_owner,
            keep_event_trades: false,
            live_tx: None,
        }
    }

    pub fn set_keep_event_trades(&mut self, on: bool) {
        self.keep_event_trades = on;
    }

    /// Opens the hour's `order.t2` when the read asks for the order and the
    /// file was computed for these rows (`order_revision`). Without it, the
    /// order of every trade of the hour is unknown (`UNKNOWN_NOT_COVERED`).
    pub fn attach_order(
        &mut self,
        dir: &std::path::Path,
        t: &Target,
        row: &token_history::thp2::HourRow,
    ) -> Result<()> {
        if t.tx {
            // Without a current `tx.t2` every trade's transaction is unknown.
            self.tx = TxFile::current(dir, row)?.map(TxReader::new);
        }
        // `with_tx` reads the order too: the chain's rank inside a transaction.
        if !t.order && !t.tx {
            return Ok(());
        }
        let rev = chain::order_revision(&row.name, row.rows, &row.receipt);
        self.order = OrderFile::open_hour(dir, &row.name)?
            .filter(|f| f.revision == rev && u64::from(f.rows) == row.rows)
            .map(OrderReader::new);
        Ok(())
    }

    /// The transaction of the next journal row given to [`Scan::row`] (the
    /// live index assigns it).
    pub fn live_tx(&mut self, tx: RowTx) {
        self.live_tx = Some(tx);
    }

    /// The transaction of the row at `(blk, pos)`.
    fn row_tx(&mut self, at: (u32, u32)) -> Result<RowTx> {
        if let Some(t) = self.live_tx.take() {
            return Ok(t);
        }
        let Some(r) = self.tx.as_mut() else {
            return Ok(RowTx::UNKNOWN);
        };
        match self.starts.get(&at.0) {
            Some(start) => r.get(start + at.1),
            None => Ok(RowTx::UNKNOWN),
        }
    }

    /// Where block `id` starts among the hour's rows.
    pub fn block_start(&mut self, id: u32, row_start: u32) {
        self.starts.insert(id, row_start);
    }

    /// The order of the row at `(blk, pos)` and the block time of `slot`.
    fn row_order(&mut self, at: (u32, u32), slot: i64) -> Result<(RowOrder, f64)> {
        let Some(r) = self.order.as_mut() else {
            return Ok((
                RowOrder::unknown(chain::flags::UNKNOWN_NOT_COVERED),
                f64::NAN,
            ));
        };
        let o = match self.starts.get(&at.0) {
            Some(start) => r.get(start + at.1)?,
            None => RowOrder::unknown(chain::flags::UNKNOWN_NOT_COVERED),
        };
        let time = u64::try_from(slot)
            .ok()
            .and_then(|s| r.file.block_time(s))
            .map_or(f64::NAN, |t| t as f64 * 1000.0);
        Ok((o, time))
    }

    pub fn skipped(&self) -> u64 {
        if self.wallet {
            self.wallet_skipped
        } else {
            self.token_skipped
        }
    }
    /// See [`Scan::skipped_times`]: one entry per operation counted in `skipped`.
    pub fn skipped_times(&self) -> Vec<Option<i64>> {
        self.skipped_times.clone()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.skipped() == 0
    }

    fn address(&mut self, s: &str) -> u32 {
        if let Some(i) = self.dict.get(s) {
            return *i;
        }
        let i = self.addresses.len() as u32;
        self.addresses.push(s.to_owned());
        self.dict.insert(s.to_owned(), i);
        i
    }

    /// A rejected buy/sell operation of the wallet (`query::wallet_skip`
    /// without cursor): counted when its timestamp is unknown or in the window.
    pub fn wallet_rejected(&mut self, t: &Target, hour: i64, ts_offset: Option<i64>) {
        if ts_offset.is_none_or(|o| t.in_window(hour * HOUR + o)) {
            self.wallet_skipped += 1;
            self.skipped_times.push(ts_offset.map(|o| hour * HOUR + o));
        }
    }

    /// `query::Scan::row`. `sidecar` is the stored signature of a sealed row
    /// (`None` for journal rows, or when signatures are not asked for).
    pub fn row(
        &mut self,
        t: &Target,
        hour: i64,
        row: &Row,
        at: (u32, u32),
        sidecar: Option<&[u8]>,
    ) -> Result<()> {
        if t.wallet {
            for (_, _, offset) in row.rejected_of(t.key, hour, at) {
                self.wallet_rejected(t, hour, offset);
            }
        }
        let token = !t.wallet;
        let rtx = if t.tx {
            self.row_tx(at)?
        } else {
            self.live_tx = None;
            RowTx::UNKNOWN
        };
        let Some(ts) = row::as_i64(row.get(row::TIMESTAMP)) else {
            if token {
                self.token_skipped += 1;
                self.skipped_times.push(None);
            }
            return Ok(());
        };
        if !t.in_window(ts) || (token && row::as_str(row.get(row::MINT)) != Some(t.key)) {
            return Ok(());
        }
        let Some(line) = row.provider_line() else {
            if token {
                self.token_skipped += 1;
                self.skipped_times.push(Some(ts));
            }
            return Ok(());
        };
        let mut ops = Vec::new();
        let (ctx, rejected) = row.ops(&mut ops);
        if token {
            self.token_skipped += rejected;
            self.skipped_times
                .extend(std::iter::repeat_n(Some(ts), rejected as usize));
        }
        let event = if t.events && t.accepts(SIDE_EVENT) && (token || row.created_by(t.key)) {
            row.event().zip(row.ctx(0))
        } else {
            None
        };
        let wants_ops = ctx.is_some() && ops.iter().any(|op| !t.wallet || op.trader == Some(t.key));
        let slot = match (&event, &ctx) {
            (Some((_, c)), _) | (None, Some(c)) => Some(c.slot),
            _ => None,
        };
        // `order.t2` covers event rows too: they are joined to their chain event.
        let order = match slot {
            Some(slot) if (t.order || t.tx) && (event.is_some() || wants_ops) => {
                Some(self.row_order(at, slot)?)
            }
            _ => None,
        };
        if let Some(((kind, trader, token_raw, quote_raw), ectx)) = event {
            let kind_create = kind == mf::EVENT_CREATE;
            let (trader, token_raw, quote_raw) = if kind_create {
                (None, 0, 0)
            } else {
                (trader, token_raw, quote_raw)
            };
            let op = NormOp {
                op_index: EVENT_OP.into(),
                side: SIDE_EVENT,
                trader,
                owner: None,
                token_raw,
                quote_raw,
                usd_micro: None,
            };
            self.push(t, line, &ectx, &op, sidecar)?;
            if let Some(last) = self.entries.last_mut()
                && last.line == line
                && last.op == op.op_index
            {
                if let Some(m) = last.market.as_mut() {
                    m.event = kind;
                }
                if let Some((o, time)) = &order {
                    // The row's first chain event (a create precedes its initial buy).
                    last.order = (o.tx, o.event_of(usize::MAX), *time, o.flags);
                }
                if t.tx {
                    last.tx = txs::op_tx(&rtx, line, None, order.as_ref().map(|o| &o.0));
                }
            }
            // A create's initial buy is still a trade of the same line.
            // Under `keep_event_trades` (`allhours`), we also keep trades of
            // other event rows (e.g. a `migrate` carrying a buy) so both
            // `withEvents: false` and `withEvents: true` can be served from
            // `cols.t2`.
            if !kind_create && !self.keep_event_trades {
                return Ok(());
            }
        }
        let Some(ctx) = ctx else { return Ok(()) };
        for op in &ops {
            if t.wallet && op.trader != Some(t.key) {
                continue;
            }
            let o = order.as_ref().map(|(o, time)| {
                let e = o.event_of(op.op_index as usize);
                (o.tx, e, *time, o.flags)
            });
            self.push(t, line, &ctx, op, sidecar)?;
            if let Some(last) = self.entries.last_mut()
                && last.line == line
                && last.op == op.op_index
            {
                if let Some(o) = o {
                    last.order = o;
                }
                if t.tx {
                    last.tx = txs::op_tx(
                        &rtx,
                        line,
                        Some(op.op_index as usize),
                        order.as_ref().map(|o| &o.0),
                    );
                }
            }
        }
        Ok(())
    }

    /// Adds one operation if its side is wanted.
    pub fn push(
        &mut self,
        t: &Target,
        line: u64,
        ctx: &RowCtx,
        op: &NormOp,
        sidecar: Option<&[u8]>,
    ) -> Result<()> {
        if !t.accepts(op.side) {
            return Ok(());
        }
        let signature = if self.with_signatures {
            match sidecar
                .filter(|s| s.len() == token_history::history::SIG && s.iter().any(|b| *b != 0))
            {
                // `history::expand`: a stored signature never doubles one kept in the row.
                Some(s) => {
                    ensure!(ctx.signature.is_none(), "duplicate signature");
                    Some(bs58::encode(s).into_string())
                }
                None => ctx.signature.map(str::to_owned),
            }
        } else {
            None
        };
        let entry = Entry {
            line,
            op: op.op_index,
            side: op.side,
            protocol: ctx.protocol,
            mint: self.address(ctx.mint),
            pool: self.address(ctx.pool_id),
            trader: op.trader.map_or(-1, |w| self.address(w) as i32),
            quote: self.address(ctx.quote),
            token_raw: op.token_raw as u64,
            decimals: ctx.decimals,
            quote_raw: op.quote_raw as u64,
            quote_decimals: ctx.quote_decimals,
            ts: ctx.ts,
            slot: ctx.slot,
            received: ctx.received,
            price_sol: ctx.price_sol,
            price_usd: ctx.price_usd,
            quote_price_usd: ctx.quote_price_usd,
            quote_price_sol: if self.quote_price_sol {
                ctx.quote_price_sol
            } else {
                f64::NAN
            },
            token_owner: match op.owner {
                Some(w) if self.token_owner => self.address(w) as i32,
                _ => -1,
            },
            price: ctx.price,
            usd_micro: op.usd_micro,
            signature,
            market: t.market.then(|| Box::new(self.market(ctx))),
            order: (
                chain::NO_TX,
                chain::NO_EVENT,
                f64::NAN,
                chain::flags::UNKNOWN_NOT_COVERED,
            ),
            tx: (NO_TX_ID, u16::MAX, tx_flags::UNKNOWN),
        };
        self.entries.push(entry);
        Ok(())
    }

    fn market(&mut self, ctx: &RowCtx) -> Market {
        let x = |k: usize| ctx.x[k].as_ref();
        let reserves = pair(x(row::X_TOKENS), x(row::X_QUOTE), ctx);
        let (vt, vq) = if ctx.protocol == 0 {
            (row::X_V_TOKENS_CURVE, row::X_V_QUOTE_CURVE)
        } else {
            (row::X_V_TOKENS_POOL, row::X_V_QUOTE_POOL)
        };
        // As `ops::row_market`: each side alone, a negative one absent from
        // the unsigned values.
        let virtual_token_signed = row::signed_raw_units(x(vt), ctx.decimals);
        let virtual_quote_signed = row::signed_raw_units(x(vq), ctx.quote_decimals);
        let unsigned = |v: Option<i64>| v.and_then(|r| u64::try_from(r).ok());
        let virtual_token = unsigned(virtual_token_signed);
        let virtual_quote = unsigned(virtual_quote_signed);
        let mut flags = virtual_flags(virtual_token.is_some(), virtual_quote.is_some());
        if reserves.is_some() {
            flags |= mf::RESERVES;
        }
        if ctx.ops_in_row > 1 {
            flags |= mf::MULTI_OP_ROW;
        }
        if ctx.create {
            flags |= mf::CREATOR_INITIAL_BUY;
        }
        if is_true(x(row::X_CASHBACK)) {
            flags |= mf::CASHBACK;
        }
        if is_true(x(row::X_MAYHEM)) {
            flags |= mf::MAYHEM;
        }
        // audits/custom-pools: inverted pools carry `virtualTokensInPool`
        // (0) and no `virtualQuoteInPool`.
        let inverted = ctx.protocol == 1
            && x(row::X_V_TOKENS_POOL).is_some()
            && x(row::X_V_QUOTE_POOL).is_none();
        if inverted {
            flags |= mf::INVERTED_POOL;
        }
        if ctx.mint.is_empty() {
            flags |= mf::FEE_WITHOUT_TOKEN;
        }
        Market {
            reserves,
            virtual_token,
            virtual_quote,
            virtual_token_signed,
            virtual_quote_signed,
            pool_fee_bps: bps(x(row::X_POOL_FEE)),
            route_fee_bps: bps(x(row::X_ROUTE_FEE)),
            holder_rewards_bps: bps(x(row::X_HOLDER_REWARDS)),
            creator_fee_recipient: row::as_str(x(row::X_CREATOR_FEE))
                .map_or(-1, |a| self.address(a) as i32),
            signer: ctx.signer.map_or(-1, |a| self.address(a) as i32),
            priority_fee_raw: row::raw_units(x(row::X_PRIORITY_FEE), 9)
                .map_or(u64::MAX, |r| r as u64),
            flags,
            event: mf::EVENT_NONE,
            inverted,
        }
    }

    /// Provider order; a repeated `(line, op)` keeps the last one read, as the
    /// `BTreeMap` of `query::page` does.
    pub fn finish(mut self, hour: i64, source: BatchSource, complete: bool) -> HourBatch {
        let skipped = self.skipped();
        let mut read = std::mem::take(&mut self.entries);
        read.sort_by_key(|e| (e.line, e.op));
        let mut entries: Vec<Entry> = Vec::with_capacity(read.len());
        for e in read {
            if entries
                .last()
                .is_some_and(|l| (l.line, l.op) == (e.line, e.op))
            {
                entries.pop();
            }
            entries.push(e);
        }
        let with_order = self.with_order;
        if with_order {
            // On-chain order; unknown transactions last within their slot,
            // then provider order.
            entries.sort_by_key(|e| (e.slot, e.order.0, e.order.1, e.line, e.op));
        }
        let n = entries.len();
        let mut b = HourBatch {
            hour,
            source,
            complete,
            skipped: u32::try_from(skipped).unwrap_or(u32::MAX),
            len: n,
            addresses: self.addresses,
            ..Default::default()
        };
        macro_rules! reserve {
            ($($f:ident),*) => { $( b.$f.reserve_exact(n); )* };
        }
        reserve!(
            line,
            op,
            slot,
            time_ms,
            received_ms,
            side,
            protocol,
            mint,
            pool,
            trader,
            quote_mint,
            token_raw,
            token_decimals,
            quote_raw,
            quote_decimals,
            token_amount,
            quote_amount,
            price,
            price_sol,
            price_usd,
            quote_price_usd,
            usd_value
        );
        if self.quote_price_sol {
            b.quote_price_sol.reserve_exact(n);
        }
        if self.token_owner {
            b.token_owner.reserve_exact(n);
        }
        let mut signatures = self.with_signatures.then(|| Vec::with_capacity(n));
        let mut order = with_order.then(|| OrderColumns::with_capacity(n));
        let mut tx = self.with_tx.then(|| TxColumns::with_capacity(n));
        let mut market = entries
            .first()
            .is_some_and(|e| e.market.is_some())
            .then(|| {
                let mut m = MarketColumns::with_capacity(n);
                if self.signed_virtual {
                    m.virtual_token_reserve_signed.reserve_exact(n);
                    m.virtual_quote_reserve_signed.reserve_exact(n);
                }
                m
            });
        if market.is_some() {
            // After the sort above: with `with_order` the check follows the
            // on-chain order of the pool.
            if self.keep_event_trades {
                // Compute chain bits on trades only (matching `events: false`)
                // so `Piece::market_flags` is identical to a plain read; event
                // rows get unchecked chain bits here (`slim.rs` recomputes
                // chain bits for v4 reads).
                let mut trades: Vec<Entry> = Vec::with_capacity(entries.len());
                let mut events: Vec<Entry> = Vec::new();
                for e in entries {
                    if e.side > 1 {
                        events.push(e);
                    } else {
                        trades.push(e);
                    }
                }
                compute_chain(&mut trades, !self.wallet && self.all_sides);
                for e in &mut events {
                    if let Some(m) = &mut e.market {
                        m.flags |= mf::CHAIN_UNCHECKED | mf::QUOTE_CHAIN_UNCHECKED;
                    }
                }
                entries = trades;
                entries.extend(events);
                entries.sort_by_key(|e| (e.line, e.op));
            } else {
                compute_chain(&mut entries, !self.wallet && self.all_sides);
            }
        }
        for e in entries {
            if let Some(t) = &mut tx {
                t.id.push(e.tx.0);
                t.index.push(e.tx.1);
                t.flags.push(e.tx.2);
            }
            if let Some(o) = &mut order {
                o.tx_index.push(e.order.0);
                o.event_index.push(e.order.1);
                o.block_time_ms.push(e.order.2);
                o.flags.push(e.order.3);
            }
            if let (Some(m), Some(x)) = (&mut market, &e.market) {
                let (t, q) = x.reserves.unwrap_or_default();
                m.token_reserve.push(t);
                m.quote_reserve.push(q);
                m.virtual_token_reserve.push(x.virtual_token.unwrap_or(0));
                m.virtual_quote_reserve.push(x.virtual_quote.unwrap_or(0));
                m.pool_fee_bps.push(x.pool_fee_bps);
                m.route_fee_bps.push(x.route_fee_bps);
                m.holder_rewards_bps.push(x.holder_rewards_bps);
                m.creator_fee_recipient.push(x.creator_fee_recipient);
                m.signer.push(x.signer);
                m.priority_fee_raw.push(x.priority_fee_raw);
                m.flags.push(x.flags);
                m.event.push(x.event);
                if self.signed_virtual {
                    m.virtual_token_reserve_signed
                        .push(x.virtual_token_signed.unwrap_or(0));
                    m.virtual_quote_reserve_signed
                        .push(x.virtual_quote_signed.unwrap_or(0));
                }
            }
            b.line.push(u32::try_from(e.line).unwrap_or(u32::MAX));
            b.op.push(u16::try_from(e.op).unwrap_or(u16::MAX));
            b.slot.push(e.slot as f64);
            b.time_ms.push(e.ts as f64);
            b.received_ms
                .push(e.received.map_or(f64::NAN, |r| r as f64));
            b.side.push(e.side);
            b.protocol.push(e.protocol);
            b.mint.push(e.mint);
            b.pool.push(e.pool as i32);
            b.trader.push(e.trader);
            b.quote_mint.push(e.quote);
            b.token_raw.push(e.token_raw);
            b.token_decimals.push(e.decimals);
            b.quote_raw.push(e.quote_raw);
            b.quote_decimals.push(e.quote_decimals);
            b.token_amount
                .push(row::decimal_f64(e.token_raw.into(), e.decimals.into()));
            b.quote_amount.push(row::decimal_f64(
                e.quote_raw.into(),
                e.quote_decimals.into(),
            ));
            b.price.push(e.price);
            b.price_sol.push(e.price_sol);
            b.price_usd.push(e.price_usd);
            b.quote_price_usd.push(e.quote_price_usd);
            if self.quote_price_sol {
                b.quote_price_sol.push(e.quote_price_sol);
            }
            if self.token_owner {
                b.token_owner.push(e.token_owner);
            }
            b.usd_value.push(
                e.usd_micro
                    .map_or(f64::NAN, |u| row::decimal_f64(u.into(), 6)),
            );
            if let Some(s) = &mut signatures {
                s.push(e.signature);
            }
        }
        b.signatures = signatures;
        b.market = market;
        b.order = order;
        b.tx = tx;
        // The dictionary grew one address at a time.
        b.addresses.shrink_to_fit();
        debug_assert!(b.consistent());
        b
    }
}

impl ChainEntry for Entry {
    fn line(&self) -> u64 {
        self.line
    }
    fn time_ms(&self) -> i64 {
        self.ts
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
        self.market.as_ref().map_or(mf::EVENT_NONE, |m| m.event)
    }
    fn reserves(&self) -> Option<(u64, u64)> {
        self.market.as_ref().and_then(|m| m.reserves)
    }
    fn virtual_quote_signed(&self) -> Option<i64> {
        self.market.as_ref().and_then(|m| m.virtual_quote_signed)
    }
    fn pool_fee_bps(&self) -> f64 {
        self.market.as_ref().map_or(f64::NAN, |m| m.pool_fee_bps)
    }
    fn route_fee_bps(&self) -> f64 {
        self.market.as_ref().map_or(f64::NAN, |m| m.route_fee_bps)
    }
    fn inverted(&self) -> bool {
        self.market.as_ref().is_some_and(|m| m.inverted)
    }
    fn has_market(&self) -> bool {
        self.market.is_some()
    }
    fn add_flags(&mut self, bits: u16) {
        if let Some(m) = &mut self.market {
            m.flags |= bits;
        }
    }
}

/// [`token_history::chain_check::compute_chain_observed`] with an FxHash
/// map of the pools' end states (`crate::checks`).
pub(crate) fn compute_chain_observed<E: ChainEntry>(
    entries: &mut [E],
    checkable: bool,
    observe: Option<&mut dyn FnMut(RowLink)>,
) -> crate::compute::hour::FxMap<u32, PoolEnd> {
    token_history::chain_check::compute_chain_observed(entries, checkable, observe)
}

/// Bytes a batch hands to the guest: column buffers, address and signature text.
pub fn batch_bytes(b: &HourBatch) -> usize {
    let n = b.len;
    // line u32, op u16, slot/time/received f64, side/protocol u8, mint/pool/trader/quote u32,
    // token/quote raw u64, two decimals u8, seven f64 amounts and prices.
    let fixed = n * (4 + 2 + 3 * 8 + 2 + 4 * 4 + 2 * 8 + 2 + 7 * 8);
    let fixed = fixed
        + b.market.as_ref().map_or(0, |m| {
            n * MarketColumns::ROW_BYTES
                + 8 * (m.virtual_token_reserve_signed.len() + m.virtual_quote_reserve_signed.len())
        })
        + b.order.as_ref().map_or(0, |_| n * OrderColumns::ROW_BYTES)
        + b.tx.as_ref().map_or(0, |_| n * TxColumns::ROW_BYTES)
        + 8 * b.quote_price_sol.len()
        + 4 * b.token_owner.len();
    let text: usize = b.addresses.iter().map(String::len).sum::<usize>()
        + b.signatures
            .as_ref()
            .map_or(0, |s| s.iter().flatten().map(String::len).sum());
    fixed + text
}
