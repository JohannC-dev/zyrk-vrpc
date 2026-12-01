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

/// The state of a pool after its last provider row, for the next row's
/// checks ([`chain`]).
struct Prev {
    /// Provider token reserve after the row.
    token: u64,
    /// The token fee the provider's reserve leaves out: that of the row's
    /// last trade (inverted pools, `[0]` otherwise; [`token_fees`]). `None`
    /// when unknown.
    token_fee: Option<Vec<i128>>,
    /// The quote side, `None` when it cannot be checked against.
    quote: Option<QuotePrev>,
}

/// [`Prev`]'s quote side ([`quote_side`]).
struct QuotePrev {
    protocol: u8,
    /// Quote reserve after the row: PumpSwap's `quoteInPool` plus its
    /// signed `virtualQuoteInPool` (the value before the row's trade, so
    /// that this is the effective reserve before the next row), pump.fun's
    /// `quoteInPool`.
    after: i128,
    /// The row gave a virtual quote reserve (PumpSwap).
    virtual_given: bool,
    /// What the row may have moved the pool's quote reserve by
    /// ([`quote_flows`]): one per reading of its trades' amounts.
    flows: Vec<Flow>,
    /// What the row's fees may move the quote reserve by, the most of its
    /// readings (PumpSwap; `None` when a trade of the row has no fee rate).
    fees: Option<i128>,
    /// Trades of the row (each may be off by a rounding of its fees).
    trades: i128,
    reserve: u64,
}

/// One reading of a row's quote flow into the pool, with what its trades'
/// fees may move the reserve by, and those of its trades but the last: a
/// multi-operation row's virtual reserve may be the one before its last
/// trade.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Flow {
    flow: i128,
    fees: Option<i128>,
    fees_but_last: Option<i128>,
}

/// Row interface shared by [`Scan::finish`] and [`crate::slim`] for
/// [`compute_chain`].
pub(crate) trait ChainEntry {
    fn line(&self) -> u64;
    /// Provider timestamp (ms).
    fn time_ms(&self) -> i64;
    fn pool(&self) -> u32;
    fn side(&self) -> u8;
    fn protocol(&self) -> u8;
    fn token_raw(&self) -> u64;
    fn quote_raw(&self) -> u64;
    fn event(&self) -> u8;
    fn reserves(&self) -> Option<(u64, u64)>;
    fn virtual_quote_signed(&self) -> Option<i64>;
    fn pool_fee_bps(&self) -> f64;
    fn route_fee_bps(&self) -> f64;
    fn inverted(&self) -> bool;
    fn has_market(&self) -> bool;
    fn add_flags(&mut self, bits: u16);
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

/// Sets [`mf::CHAIN_BREAK`] / [`mf::CHAIN_UNCHECKED`] and
/// [`mf::QUOTE_CHAIN_BREAK`] / [`mf::QUOTE_CHAIN_UNCHECKED`]. Only a token
/// read with every side sees every row of its pools.
///
/// Token side: with reserves after each provider row, the token reserve of a
/// row is the previous row's of the same pool, minus the tokens it bought,
/// plus those it sold (and liquidity added or removed). On inverted PumpSwap
/// pools the provider's reserve leaves out the token fee of the row's last
/// trade only (`research/pumpswap-chain`, hour 2026-11-07 12h against the
/// chain): the previous row's last fee and the fees of every trade of this
/// row but its last are added.
///
/// Amounts are real ones (`token_history::serve::amounts`, older rows
/// converted): the tokens of an inverted pool's buy are read back to the
/// amount before the token fee ([`chain_token`]).
///
/// Quote side ([`quote_side`]): PumpSwap's `quoteInPool` ignores the fees
/// and its `virtualQuoteInPool` is the value before the trade, so the
/// reserve that follows is the effective one before each row; pump.fun's
/// `quoteInPool` follows exactly.
pub(crate) fn compute_chain<E: ChainEntry>(entries: &mut [E], checkable: bool) {
    compute_chain_observed(entries, checkable, None);
}

/// What the token-side check of one provider row found (`crate::checks`):
/// entries `start..end`, of pool `pool`.
#[derive(Clone, Debug)]
pub(crate) struct RowLink {
    pub start: usize,
    pub end: usize,
    pub pool: u32,
    pub link: Link,
}

/// [`RowLink`]'s outcome.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Link {
    /// The reserve follows from the previous row of the pool.
    Ok,
    /// It does not: `residual` is what is missing (raw tokens, after the
    /// closest fee reading), within `tol` of it is a fit; `flip` when the
    /// reserve moved by −delta instead of +delta (a direction slip of the
    /// provider, nothing missing).
    Break {
        residual: i128,
        tol: i128,
        flip: bool,
    },
    /// No earlier row of the pool in the batch: `Some` when the row could
    /// be checked against the pool's state before the batch ([`judge`]).
    First(Option<Open>),
    /// A previous row exists but the link cannot be judged (no reserves,
    /// unknown fee rate, a multi-operation row of an inverted pool).
    Unchecked,
    /// Out of the check: a protocol without reserve-chain equation
    /// (`other_protocol`), or fee distributions only.
    Skipped { other_protocol: bool },
}

/// A pool's first row of a batch, as needed to check it against the
/// pool's state before the batch: token reserve after it, the reserve it
/// implies before it (`after − delta`), its token delta, and the token fee
/// sums of its trades but the last ([`fee_sums`]: value, nonzero terms).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Open {
    pub after: u64,
    pub base: i128,
    pub delta: i128,
    pub sums: Vec<(i128, i128)>,
}

/// The state of a pool after its last row of a batch (`None` fee: unknown).
pub(crate) type PoolEnd = (u64, Option<Vec<i128>>);

/// Judges the link from a reserve `prev` (with the token fees `prev_fee`
/// its row may leave out) to `row`: [`Link::Ok`], [`Link::Break`], or
/// [`Link::Unchecked`] when a fee is unknown or too many sums.
pub(crate) fn judge(prev: u64, prev_fee: Option<&Vec<i128>>, row: &Open) -> Link {
    let Some(prev_fee) = prev_fee else {
        return Link::Unchecked;
    };
    let mut sums = Vec::with_capacity(row.sums.len() * prev_fee.len());
    for &(s, n) in &row.sums {
        for &v in prev_fee {
            sums.push((s + v, n + i128::from(v != 0)));
        }
    }
    let need = row.base - prev as i128;
    let slack = float_slack(prev) + float_slack(row.after);
    classify(need, row.delta, &sums, slack)
}

/// [`Link::Ok`] when one fee sum explains `need`, else the break with its
/// residual and whether a sign flip explains it.
fn classify(need: i128, delta: i128, sums: &[(i128, i128)], slack: i128) -> Link {
    if sums.is_empty() {
        return Link::Unchecked;
    }
    if sums
        .iter()
        .any(|&(sum, n)| (need - sum).abs() <= 2 * n + slack)
    {
        return Link::Ok;
    }
    let &(sum, n) = sums
        .iter()
        .min_by_key(|&&(sum, _)| (need - sum).abs())
        .expect("sums");
    let flip = delta != 0
        && sums
            .iter()
            .any(|&(sum, n)| (need + 2 * delta - sum).abs() <= 2 * n + slack);
    Link::Break {
        residual: need - sum,
        tol: 2 * n + slack,
        flip,
    }
}

/// [`compute_chain`], each provider row's token-side outcome given to
/// `observe` when set (same flags either way), and the state of each pool
/// after its last row (empty without `observe`: plain reads pay for
/// neither it nor the pools' first rows).
pub(crate) fn compute_chain_observed<E: ChainEntry>(
    entries: &mut [E],
    checkable: bool,
    mut observe: Option<&mut dyn FnMut(RowLink)>,
) -> crate::compute::hour::FxMap<u32, PoolEnd> {
    let mut last: HashMap<u32, Prev> = HashMap::new();
    // The pools seen in the batch, for [`Link::First`]: observed only (a
    // first row's flags are those of an unjudged one).
    let mut seen: Option<crate::compute::hour::FxSet<u32>> =
        observe.is_some().then(Default::default);
    let mut i = 0;
    while i < entries.len() {
        // One provider row: consecutive entries of one line.
        let mut j = i + 1;
        while j < entries.len() && entries[j].line() == entries[i].line() {
            j += 1;
        }
        let pool = entries[i].pool();
        // A fee distribution leaves the pool's reserves as they were: the
        // next trade is checked against the trade before it. Protocols outside
        // pump.fun / PumpSwap (e.g. Meteora) have no verified reserve-chain
        // equation yet, so they stay unchecked.
        if entries[i].protocol() > 1
            || entries[i..j]
                .iter()
                .all(|e| e.has_market() && e.event() >= mf::EVENT_FEE_HOLDERS)
        {
            for e in &mut entries[i..j] {
                e.add_flags(mf::CHAIN_UNCHECKED | mf::QUOTE_CHAIN_UNCHECKED);
            }
            if let Some(o) = observe.as_mut() {
                o(RowLink {
                    start: i,
                    end: j,
                    pool,
                    link: Link::Skipped {
                        other_protocol: entries[i].protocol() > 1,
                    },
                });
            }
            i = j;
            continue;
        }
        let row = &entries[i..j];
        let unknown_multi = new_inverted_multi(row);
        let after = row[0].reserves();
        // `None`: an inverted pool's buy without fee rate, whose tokens out
        // of the pool are unknown.
        let delta: Option<i128> = row
            .iter()
            .map(|e| {
                let event = e.event();
                Some(match (e.side(), event) {
                    (0, _) | (_, mf::EVENT_REMOVE) => -(chain_token(e)? as i128),
                    (1, _) | (_, mf::EVENT_ADD) => chain_token(e)? as i128,
                    _ => 0,
                })
            })
            .sum();
        let fees: Vec<Option<Vec<i128>>> = row.iter().map(token_fees).collect();
        let prev = last.get(&pool);
        // The pool's first row of the batch (a row without reserves before
        // this one leaves no `prev` either).
        let first = seen.as_mut().is_some_and(|s| s.insert(pool));
        let link = match (checkable, prev, after, delta) {
            (true, Some(_), Some(_), _) if unknown_multi => Link::Unchecked,
            (true, Some(p), Some((t, _)), Some(delta)) => {
                // The previous row's last fee, then this row's but its last.
                let terms = std::iter::once(p.token_fee.as_ref())
                    .chain(fees[..fees.len() - 1].iter().map(Option::as_ref));
                match fee_sums(terms) {
                    // Fee amounts are rounded per fee account: ±2 raw
                    // units per fee.
                    Some(sums) => classify(
                        t as i128 - p.token as i128 - delta,
                        delta,
                        &sums,
                        float_slack(p.token) + float_slack(t),
                    ),
                    None => Link::Unchecked,
                }
            }
            (true, None, Some((t, _)), Some(delta)) if first && !unknown_multi => Link::First(
                fee_sums(fees[..fees.len() - 1].iter().map(Option::as_ref)).map(|sums| Open {
                    after: t,
                    base: t as i128 - delta,
                    delta,
                    sums,
                }),
            ),
            (true, None, ..) if first => Link::First(None),
            _ => Link::Unchecked,
        };
        let flag = match link {
            Link::Ok => 0,
            Link::Break { .. } => mf::CHAIN_BREAK,
            _ => mf::CHAIN_UNCHECKED,
        };
        if let Some(o) = observe.as_mut() {
            o(RowLink {
                start: i,
                end: j,
                pool,
                link,
            });
        }
        let quote = quote_side(row);
        let quote_flag = if flag == mf::CHAIN_UNCHECKED && !(checkable && unknown_multi) {
            mf::QUOTE_CHAIN_UNCHECKED
        } else {
            match (prev.and_then(|p| p.quote.as_ref()), &quote) {
                (Some(p), Some(q)) => quote_check(p, q),
                _ => mf::QUOTE_CHAIN_UNCHECKED,
            }
        };
        for e in &mut entries[i..j] {
            e.add_flags(flag | quote_flag);
        }
        match after {
            Some((t, _)) => {
                last.insert(
                    pool,
                    Prev {
                        token: t,
                        // After a row whose reserve is not understood, the
                        // next one cannot be judged either.
                        token_fee: if unknown_multi {
                            None
                        } else {
                            fees.last().cloned().flatten()
                        },
                        quote,
                    },
                );
            }
            None => {
                last.remove(&pool);
            }
        }
        i = j;
    }
    // A pool whose last row had no reserves has no end state (`last`
    // lost it): absent here.
    if observe.is_none() {
        return Default::default();
    }
    last.into_iter()
        .map(|(pool, p)| (pool, (p.token, p.token_fee)))
        .collect()
}

/// A multi-operation row of an inverted PumpSwap pool sent under the
/// real-amount rule: its token reserve follows no fee reading of
/// [`inverted_fee_adjustment`] (measured on 2026-11-21 14:45–15:00, buy
/// then sell rows: about 5 bps of the buy below the old reading, not exactly
/// any fee), so it is not judged (`CHAIN_UNCHECKED`), nor the pool's next
/// row; its quote side still is. Older rows of this kind chain as before.
fn new_inverted_multi<E: ChainEntry>(row: &[E]) -> bool {
    row.len() > 1
        && row.iter().any(|e| e.inverted())
        && !token_history::serve::amounts::legacy(row[0].time_ms())
}

/// The quote side of a provider row with reserves, `None` without them or
/// on a protocol without quote check.
///
/// Amounts are real ones (`amounts`: what the trader paid or received, fees
/// included), but the pool's reserve moves by the amount before fees: each
/// trade is read both ways ([`quote_flows`]).
fn quote_side<E: ChainEntry>(row: &[E]) -> Option<QuotePrev> {
    if !row[0].has_market() {
        return None;
    }
    let (_, q) = row[0].reserves()?;
    let protocol = row[0].protocol();
    if protocol > 1 {
        return None;
    }
    let inverted = row.iter().any(|e| e.inverted());
    let flows = quote_flows(row, protocol, inverted);
    let fees = match flows.iter().map(|f| f.fees).collect::<Option<Vec<_>>>() {
        Some(v) => v.into_iter().max(),
        None => None,
    };
    let vqs = (protocol == 1)
        .then(|| row[0].virtual_quote_signed())
        .flatten();
    Some(QuotePrev {
        protocol,
        after: i128::from(q) + i128::from(vqs.unwrap_or(0)),
        virtual_given: vqs.is_some(),
        flows,
        fees,
        trades: row.iter().filter(|e| e.side() <= 1).count() as i128,
        reserve: q,
    })
}

/// Most readings of a row's flow tried: more and the row is not checked.
const MAX_FLOWS: usize = 256;

/// The readings of a row's quote flow ([`Flow`]), each trade read as:
/// - pump.fun: the amount before the fee of the pool's rate, before the
///   protocol fee alone (some trades pay no creator fee), or the amount
///   itself (fee-free trades: the mayhem agent);
/// - PumpSwap: the amount itself or the one before the pool's fee (a sell
///   moves the pool by the amount before fees; a buy by the amount before
///   fees (`buy`) or the real spend (`buy_exact_quote_in`), as the provider
///   reported both since the start), fees bounded at the highest of the
///   pool and route rates;
/// - an inverted PumpSwap pool: the amount itself, no fee (fees are taken
///   in tokens there, so that a small missing SOL flow still shows).
///
/// Empty when there are more than [`MAX_FLOWS`] readings.
fn quote_flows<E: ChainEntry>(row: &[E], protocol: u8, inverted: bool) -> Vec<Flow> {
    use token_history::serve::amounts::{CURVE_CREATOR_BPS, before_fees, curve_fee, pool_fee};
    let last_trade = row.iter().rposition(|e| e.side() <= 1);
    let mut out = vec![Flow {
        flow: 0,
        fees: Some(0),
        fees_but_last: Some(0),
    }];
    for (k, e) in row.iter().enumerate() {
        let real = e.quote_raw();
        let sign = match (e.side(), e.event()) {
            (0, _) | (_, mf::EVENT_ADD) => 1i128,
            (1, _) | (_, mf::EVENT_REMOVE) => -1,
            _ => continue,
        };
        // (amount moving the pool, its fee bound)
        let mut reads: Vec<(u64, Option<i128>)> = Vec::new();
        if e.side() > 1 {
            reads.push((real, Some(0)));
        } else if protocol == 0 {
            let buy = e.side() == 0;
            reads.push((real, Some(0)));
            if let Some(bps) = whole_bps(e.pool_fee_bps()) {
                let mut add = |bps: u32| {
                    for a in before_fees(real, bps, buy, curve_fee) {
                        reads.push((a, Some(0)));
                    }
                };
                add(bps);
                if bps > CURVE_CREATOR_BPS {
                    add(bps - CURVE_CREATOR_BPS);
                }
            }
        } else {
            let (pf, rf) = (e.pool_fee_bps(), e.route_fee_bps());
            let most = match (whole_bps(pf), whole_bps(rf)) {
                (Some(p), Some(r)) => Some(p.max(r)),
                (p, r) => p.or(r),
            };
            let bound = |a: u64| -> Option<i128> {
                if inverted {
                    return Some(0);
                }
                // A rate beyond any real one (a garbled row) gives no fee
                // bound rather than an overflow.
                let bps = most?;
                Some(i128::from(pool_fee(a, bps)))
            };
            reads.push((real, bound(real)));
            if !inverted && let Some(bps) = whole_bps(pf).or(most) {
                for a in before_fees(real, bps, e.side() == 0, pool_fee) {
                    reads.push((a, bound(a)));
                }
            }
        }
        reads.sort_unstable();
        reads.dedup();
        let trade = e.side() <= 1;
        let but_last = Some(k) != last_trade;
        let mut next = Vec::with_capacity(out.len() * reads.len());
        for f in &out {
            for &(a, fee) in &reads {
                let fee = if trade { fee } else { Some(0) };
                next.push(Flow {
                    flow: f.flow + sign * i128::from(a),
                    fees: f.fees.zip(fee).map(|(x, y)| x + y),
                    fees_but_last: if but_last {
                        f.fees_but_last.zip(fee).map(|(x, y)| x + y)
                    } else {
                        f.fees_but_last
                    },
                });
            }
        }
        next.sort_unstable();
        next.dedup();
        if next.len() > MAX_FLOWS {
            return Vec::new();
        }
        out = next;
    }
    out
}

/// A fee rate in bps as a whole number (`None` when unknown or not a rate).
fn whole_bps(bps: f64) -> Option<u32> {
    (bps.is_finite() && (0.0..10_000.0).contains(&bps)).then(|| bps.round() as u32)
}

/// [`mf::QUOTE_CHAIN_BREAK`], [`mf::QUOTE_CHAIN_UNCHECKED`] or 0 for a row
/// (`q`) after the previous row of its pool (`p`).
fn quote_check(p: &QuotePrev, q: &QuotePrev) -> u16 {
    if q.flows.is_empty() {
        return mf::QUOTE_CHAIN_UNCHECKED;
    }
    let slack = float_slack(p.reserve) + float_slack(q.reserve);
    let ok = match (p.protocol, q.protocol) {
        // The curve's real quote reserve moves by the row's quote flow
        // (each trade's fees rounded once or twice: 2 raw units each).
        (0, 0) => q
            .flows
            .iter()
            .any(|f| (q.after - p.after - f.flow).abs() <= slack + 2 * q.trades),
        // The effective reserve before this row (its reserve after, less its
        // flow) is the one after the previous row, less what that row's fees
        // took out of the pool (or parked against the virtual reserve).
        (1, 1) => {
            let Some(fees) = p.fees else {
                return mf::QUOTE_CHAIN_UNCHECKED;
            };
            if p.virtual_given != q.virtual_given {
                return mf::QUOTE_CHAIN_UNCHECKED;
            }
            let mut known = false;
            let ok = q.flows.iter().any(|f| {
                let Some(own) = f.fees_but_last else {
                    return false;
                };
                known = true;
                (q.after - f.flow - p.after).abs() <= fees + own + 2 + slack
            });
            if !known {
                return mf::QUOTE_CHAIN_UNCHECKED;
            }
            ok
        }
        _ => return mf::QUOTE_CHAIN_UNCHECKED,
    };
    if ok { 0 } else { mf::QUOTE_CHAIN_BREAK }
}

/// Raw units a reserve the provider wrote as a 64-bit float may be off by
/// (half its spacing): 0 below 2^53.
fn float_slack(v: u64) -> i128 {
    let bits = 64 - v.leading_zeros();
    if bits <= 53 { 0 } else { 1i128 << (bits - 54) }
}

/// The token fees one entry may leave out of the provider's token reserve:
/// `[0]` but for a trade of an inverted pool ([`inverted_fee_adjustment`]),
/// `None` when its fee is unknown.
fn token_fees<E: ChainEntry>(e: &E) -> Option<Vec<i128>> {
    if e.has_market() && e.inverted() && e.event() == mf::EVENT_NONE {
        inverted_fee_adjustment(e.side(), chain_token(e)?, e.pool_fee_bps())
    } else {
        Some(vec![0])
    }
}

/// The tokens a trade moved out of or into the pool's reserve: its amount,
/// but for a buy of an inverted PumpSwap pool, whose real amount (what the
/// trader got, `amounts`) is net of the token fee: the amount before it
/// (`None` without fee rate).
fn chain_token<E: ChainEntry>(e: &E) -> Option<u64> {
    use token_history::serve::amounts::{before_fees, inverted_token_fee};
    if e.side() == 0 && e.has_market() && e.inverted() && e.event() == mf::EVENT_NONE {
        let bps = whole_bps(e.pool_fee_bps())?;
        return Some(before_fees(e.token_raw(), bps, false, inverted_token_fee)[0]);
    }
    Some(e.token_raw())
}

/// Every sum of one value of each term, with its count of nonzero values;
/// `None` when a term is unknown or there are too many sums to try.
fn fee_sums<'a>(terms: impl Iterator<Item = Option<&'a Vec<i128>>>) -> Option<Vec<(i128, i128)>> {
    let mut sums = vec![(0i128, 0i128)];
    for t in terms {
        let t = t?;
        if t.len() == 1 && t[0] == 0 {
            continue;
        }
        let mut next = Vec::with_capacity(sums.len() * t.len());
        for &(s, n) in &sums {
            for &v in t {
                next.push((s + v, n + i128::from(v != 0)));
            }
        }
        next.sort_unstable();
        next.dedup();
        if next.len() > 256 {
            return None;
        }
        sums = next;
    }
    Some(sums)
}

/// Tokens the provider's reserve of an inverted PumpSwap pool misses after
/// one trade (audits/custom-pools, research/pumpswap-chain), each value the
/// trade may give, as the provider tells neither the instruction nor where
/// the protocol fee went:
/// - a buy of `x` leaves the LP fee (25 bps of `x`) in the pool;
/// - a sell of `x` either sends the protocol fee (pool fee − 25 bps, on the
///   amount before fees) out of it (`x` is the total paid: on-chain
///   `buy_exact_quote_in`), or leaves the LP fee of `x` in it (`x` is the
///   amount before fees: on-chain `buy`);
/// - when the pool has no protocol fee recipient, half the protocol fee
///   (the buyback) stays in the pool in each case.
///
/// `None` when the fee is unknown: the next row of the pool cannot be
/// checked (`CHAIN_UNCHECKED`).
fn inverted_fee_adjustment(side: u8, x: u64, pool_fee_bps: f64) -> Option<Vec<i128>> {
    const LP_BPS: i128 = 25;
    if !pool_fee_bps.is_finite() || pool_fee_bps.round() < LP_BPS as f64 {
        return None;
    }
    let total = pool_fee_bps.round() as i128;
    let x = i128::from(x);
    let ceil = |n: i128, bps: i128| (n * bps + 9_999) / 10_000;
    let lp = ceil(x, LP_BPS);
    // Protocol fee and buyback on an amount before fees.
    let protocol = |n: i128| ceil(n, total - LP_BPS);
    Some(match side {
        0 => vec![lp, lp + protocol(x) / 2],
        1 => {
            let y = x * 10_000 / (10_000 + total);
            let (p_in, p_out) = (protocol(y), protocol(x));
            vec![-p_in, -(p_in - p_in / 2), lp, lp + p_out / 2]
        }
        _ => vec![0],
    })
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
        + 8 * b.quote_price_sol.len();
    let text: usize = b.addresses.iter().map(String::len).sum::<usize>()
        + b.signatures
            .as_ref()
            .map_or(0, |s| s.iter().flatten().map(String::len).sum());
    fixed + text
}

#[cfg(test)]
mod tests {
    use super::inverted_fee_adjustment;

    #[test]
    fn inverted_pool_fees_match_the_measured_transactions() {
        // audits/custom-pools/tx_samples.json, buy 54VRaF: the vault lost
        // 1 351 002 552 tokens less than the provider's `tokenAmount`.
        assert_eq!(
            inverted_fee_adjustment(0, 540_401_020_456, 30.0).unwrap()[0],
            1_351_002_552
        );
        // A sell of X: the protocol fee (5 bps of the amount before fees)
        // leaves the pool, or (X before fees) its LP fee stays; half the
        // protocol fee stays when the pool has no protocol fee recipient.
        let x = 1_003_000_000u64;
        assert_eq!(
            inverted_fee_adjustment(1, x, 30.0),
            Some(vec![-500_000, -250_000, 2_507_500, 2_507_500 + 250_750])
        );
        // On-chain events of 2026-11-07 12h (research/pumpswap-chain): what
        // the pool's token vault moved by beyond the provider's amount.
        // `buy_v2` (x before fees), no protocol fee recipient: LP + buyback.
        assert!(
            inverted_fee_adjustment(1, 3_758_546_534_428, 30.0)
                .unwrap()
                .contains(&10_336_002_971)
        );
        // `buy_exact_quote_in_v2` (x the total), no recipient: the buyback
        // stays, the other half leaves (the chain rounds it 1 lower).
        assert!(
            inverted_fee_adjustment(1, 21_007_811_625, 30.0)
                .unwrap()
                .iter()
                .any(|v| (v - -5_236_244).abs() <= 2)
        );
        // A provider buy (on-chain sell) of a pool without recipient.
        assert_eq!(
            inverted_fee_adjustment(0, 14_497_809, 30.0),
            Some(vec![36_245, 36_245 + 3_624])
        );
        // Unknown or too small a fee: unknown correction.
        assert_eq!(inverted_fee_adjustment(0, x, f64::NAN), None);
        assert_eq!(inverted_fee_adjustment(0, x, 20.0), None);
    }
}
