//! [`Scan::row`] of a row of a flat frame (`crate::flat`), straight from its
//! columns: no [`Row`](crate::row::Row), strings compared and looked up in
//! the batch dictionary once per frame word, numbers converted without
//! allocating. Same steps, in the same order, as `Scan::row` (token and
//! wallet scopes), `Row::rejected_of`, `Row::ops`, `Row::ctx`, `Scan::push`
//! and `Scan::market`; the rows it does not cover (a create, a fee
//! distribution, an event read `with_events`) take `Scan::row` of their
//! `Row`.
use super::{Entry, Market, Scan, virtual_flags};
use crate::{
    Target,
    flat::{Flat, Unresolved, Val, Words},
    row,
};
use anyhow::{Result, ensure};
use funrun_proto::columns::{NO_TX_ID, market_flags as mf, tx_flags};
use token_history::{
    order as chain,
    serve::ops::{SOL_MINT, USDC_MINT},
    tx::{self as txs, RowTx},
};

const PUMP: u16 = 1;
const PUMP_AMM: u16 = 1 << 1;
const BUY: u16 = 1 << 2;
const SELL: u16 = 1 << 3;
const CREATE: u16 = 1 << 4;
const FEES: u16 = 1 << 5;
const EVENT: u16 = 1 << 6;
const KEY: u16 = 1 << 7;
const SOL: u16 = 1 << 8;
const USDC: u16 = 1 << 9;
/// `ops::pool_event_op`: an operation never counted as rejected.
const POOL_EVENT_OP: u16 = 1 << 10;
const METEORA_DBC: u16 = 1 << 11;
const METEORA_DAMM_V2: u16 = 1 << 12;
const NONE: u32 = u32::MAX;

/// What the rows of one frame need of its words: what each text is, and its
/// index in the batch dictionary once looked up.
pub(crate) struct Memo {
    class: Vec<u16>,
    address: Vec<u32>,
    ops: Vec<FastOp>,
}

impl Memo {
    pub(crate) fn new(f: &Flat, w: &Words, key: &str) -> Result<Memo> {
        let mut class = vec![0u16; f.word_count()];
        for &id in f.used() {
            let s = w.text(id)?;
            let mut c = match s {
                "pump" => PUMP,
                "pump-amm" => PUMP_AMM,
                "meteora-launchpad" => METEORA_DBC,
                "meteora-damm-v2" => METEORA_DAMM_V2,
                "buy" => BUY,
                "sell" => SELL,
                "create" => CREATE,
                "distributeFees" => FEES,
                SOL_MINT => SOL,
                USDC_MINT => USDC,
                _ => 0,
            };
            // `changeLiquidity` too: its event (or none, for an old copy
            // beside it) is `Row::event`'s, on the row path.
            if mf::is_event_action(s) {
                c |= EVENT;
            }
            if token_history::serve::ops::pool_event_op(Some(s)) {
                c |= POOL_EVENT_OP;
            }
            if s == key {
                c |= KEY;
            }
            class[id as usize] = c;
        }
        Ok(Memo {
            address: vec![NONE; class.len()],
            class,
            ops: Vec::new(),
        })
    }
    #[inline]
    fn class(&self, v: Val) -> u16 {
        match v {
            Val::Word(id) => self.class[id as usize],
            _ => 0,
        }
    }

    /// The key is the trader of `op`.
    #[inline]
    fn mine(&self, op: &FastOp) -> bool {
        op.trader
            .is_some_and(|id| self.class[id as usize] & KEY != 0)
    }

    /// `Row::trades_of` the key: a create it signed, or one of its buy or
    /// sell operations.
    pub(crate) fn trades_of(&self, f: &Flat, j: usize) -> bool {
        if self.class(f.get(row::ACTION, j)) & CREATE != 0
            && self.class(f.get(row::TX_SIGNER, j)) & KEY != 0
        {
            return true;
        }
        f.breakdown(j).is_some_and(|mut e| {
            e.any(|e| match f.element(e) {
                Val::Obj(k) => {
                    self.class(f.op(k, 1)) & KEY != 0 && self.class(f.op(k, 0)) & (BUY | SELL) != 0
                }
                _ => false,
            })
        })
    }
}

/// `NormOp`, with the trader as a word.
#[derive(Clone, Copy)]
struct FastOp {
    op_index: u32,
    side: u8,
    trader: Option<u32>,
    /// `NormOp::owner` as a word.
    owner: Option<u32>,
    token_raw: i64,
    quote_raw: i64,
    usd_micro: Option<i64>,
}

/// `pool_id` of a row: its word, or the protocol's name.
#[derive(Clone, Copy)]
enum PoolId {
    Word(u32),
    Name(&'static str),
}

/// `RowCtx` of a trade row (not a fee distribution), strings as words.
struct FastCtx {
    j: usize,
    mint: u32,
    pool_id: PoolId,
    protocol: u8,
    quote: u32,
    decimals: u8,
    quote_decimals: u8,
    ts: i64,
    slot: i64,
    received: Option<i64>,
    /// `price_sol`, `price_usd`, `quote_price_usd`, `price`,
    /// `quote_price_sol`: computed for the first operation pushed.
    prices: Option<[f64; 5]>,
    signature: Option<u32>,
    signer: Option<u32>,
    ops_in_row: usize,
}

impl Scan {
    /// [`Scan::row`] of object `j` of `f`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn flat_row(
        &mut self,
        t: &Target,
        hour: i64,
        f: &Flat,
        w: &Words,
        m: &mut Memo,
        j: usize,
        at: (u32, u32),
        sidecar: Option<&[u8]>,
    ) -> Result<()> {
        let action = m.class(f.get(row::ACTION, j));
        if action & (CREATE | FEES) != 0 || (t.events && action & EVENT != 0) {
            crate::profile::bump(13, 1);
            return self.row(t, hour, &f.row(j, w)?, at, sidecar);
        }
        let mut ops = std::mem::take(&mut m.ops);
        let r = self.flat_trade_row(t, f, w, m, j, at, sidecar, &mut ops);
        m.ops = ops;
        r
    }

    /// [`Scan::row`] of a row that is neither a create nor a fee
    /// distribution, nor an event read `with_events`.
    #[allow(clippy::too_many_arguments)]
    fn flat_trade_row(
        &mut self,
        t: &Target,
        f: &Flat,
        w: &Words,
        m: &mut Memo,
        j: usize,
        at: (u32, u32),
        sidecar: Option<&[u8]>,
        ops: &mut Vec<FastOp>,
    ) -> Result<()> {
        let token = !t.wallet;
        let ts = f.as_i64(f.get(row::TIMESTAMP, j));
        // `Row::provider_line`: `_archiveLine` when present, even null.
        let archive = f.get(row::ARCHIVE_LINE, j);
        let line = f.as_u64(if matches!(archive, Val::Absent) {
            f.get(row::LIVE_LINE, j)
        } else {
            archive
        });
        let elements = f.breakdown(j);
        // `Row::ops` (pure), computed once: the context and the count of
        // rejected operations, the normalized ones in `ops`.
        let mut normalized = None;
        if t.wallet
            && let Some(elements) = elements.clone()
        {
            // `Row::rejected_of`: the wallet's buy/sell operations that
            // normalization rejects.
            ops.clear();
            if let (Some(ts), Some(_)) = (ts, line) {
                normalized = Some(normalize(f, w, m, j, ts, elements.clone(), ops)?);
            }
            for (i, e) in elements.enumerate() {
                let Val::Obj(k) = f.element(e) else {
                    continue;
                };
                if m.class(f.op(k, 1)) & KEY == 0
                    || m.class(f.op(k, 0)) & (BUY | SELL) == 0
                    || ops.iter().any(|o| o.op_index == i as u32)
                {
                    continue;
                }
                // `wallet_rejected(t, hour, ts - hour * HOUR)` as release
                // builds compute it: the offset wraps and `hour * HOUR +
                // offset` is `ts` again (no overflow panic in debug builds).
                if ts.is_none_or(|ts| t.in_window(ts)) {
                    self.wallet_skipped += 1;
                    self.skipped_times.push(ts);
                }
            }
        }
        let rtx = if t.tx {
            self.row_tx(at)?
        } else {
            self.live_tx = None;
            RowTx::UNKNOWN
        };
        let Some(ts) = ts else {
            if token {
                self.token_skipped += 1;
                self.skipped_times.push(None);
            }
            return Ok(());
        };
        if !t.in_window(ts) || (token && m.class(f.get(row::MINT, j)) & KEY == 0) {
            return Ok(());
        }
        let Some(line) = line else {
            if token {
                self.token_skipped += 1;
                self.skipped_times.push(Some(ts));
            }
            return Ok(());
        };
        // No breakdown array: no operation (not a create: no initial buy).
        let Some(elements) = elements else {
            return Ok(());
        };
        let (ctx, skipped) = match normalized {
            Some(n) => n,
            None => normalize(f, w, m, j, ts, elements, ops)?,
        };
        if token {
            self.token_skipped += skipped as u64;
            self.skipped_times
                .extend(std::iter::repeat_n(Some(ts), skipped));
        }
        let Some(mut ctx) = ctx else {
            return Ok(());
        };
        let wants_ops = ops.iter().any(|op| token || m.mine(op));
        let order = if (t.order || t.tx) && wants_ops {
            Some(self.row_order(at, ctx.slot)?)
        } else {
            None
        };
        for op in ops.iter() {
            if t.wallet && !m.mine(op) {
                continue;
            }
            let o = order.as_ref().map(|(o, time)| {
                let e = o.event_of(op.op_index as usize);
                (o.tx, e, *time, o.flags)
            });
            self.flat_push(t, line, &mut ctx, op, sidecar, f, w, m)?;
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

    /// The batch index of word `id` (`Scan::address` once per frame word).
    #[inline]
    fn word_address(&mut self, id: u32, w: &Words, m: &mut Memo) -> Result<u32, Unresolved> {
        let slot = &mut m.address[id as usize];
        if *slot == NONE {
            *slot = self.address(w.text(id)?);
        }
        Ok(*slot)
    }

    /// [`Scan::push`].
    #[allow(clippy::too_many_arguments)]
    fn flat_push(
        &mut self,
        t: &Target,
        line: u64,
        ctx: &mut FastCtx,
        op: &FastOp,
        sidecar: Option<&[u8]>,
        f: &Flat,
        w: &Words,
        m: &mut Memo,
    ) -> Result<()> {
        if !t.accepts(op.side) {
            return Ok(());
        }
        let signature = if self.with_signatures {
            match sidecar
                .filter(|s| s.len() == token_history::history::SIG && s.iter().any(|b| *b != 0))
            {
                Some(s) => {
                    ensure!(ctx.signature.is_none(), "duplicate signature");
                    Some(crate::b58::encode(s))
                }
                None => match ctx.signature {
                    Some(id) => Some(w.text(id)?.to_owned()),
                    None => None,
                },
            }
        } else {
            None
        };
        let [
            price_sol,
            price_usd,
            quote_price_usd,
            price,
            quote_price_sol,
        ] = match ctx.prices {
            Some(p) => p,
            None => {
                let j = ctx.j;
                let sol = f.get(row::PRICE_SOL, j);
                let price_sol = f.price(sol, w)?;
                let p = f.get(row::PRICE, j);
                // The same value (often): the same number.
                let price = if p == sol { price_sol } else { f.price(p, w)? };
                *ctx.prices.insert([
                    price_sol,
                    f.price(f.get(row::PRICE_USD, j), w)?,
                    f.price(f.get(row::QUOTE_PRICE_USD, j), w)?,
                    price,
                    if self.quote_price_sol {
                        f.price(f.get(row::QUOTE_PRICE_SOL, j), w)?
                    } else {
                        f64::NAN
                    },
                ])
            }
        };
        // The batch dictionary in `Scan::push`'s order: mint, pool, trader,
        // quote, then the market's addresses.
        let mint = self.word_address(ctx.mint, w, m)?;
        let pool = match ctx.pool_id {
            PoolId::Word(id) => self.word_address(id, w, m)?,
            PoolId::Name(s) => self.address(s),
        };
        let trader = match op.trader {
            Some(id) => self.word_address(id, w, m)? as i32,
            None => -1,
        };
        let quote = self.word_address(ctx.quote, w, m)?;
        let token_owner = match op.owner {
            Some(id) if self.token_owner => self.word_address(id, w, m)? as i32,
            _ => -1,
        };
        let market = match t.market {
            true => Some(Box::new(self.flat_market(ctx, f, w, m)?)),
            false => None,
        };
        let entry = Entry {
            line,
            op: op.op_index,
            side: op.side,
            protocol: ctx.protocol,
            mint,
            pool,
            trader,
            quote,
            token_raw: op.token_raw as u64,
            decimals: ctx.decimals,
            quote_raw: op.quote_raw as u64,
            quote_decimals: ctx.quote_decimals,
            ts: ctx.ts,
            slot: ctx.slot,
            received: ctx.received,
            price_sol,
            price_usd,
            quote_price_usd,
            quote_price_sol,
            token_owner,
            price,
            usd_micro: op.usd_micro,
            signature,
            market,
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

    /// [`Scan::market`].
    fn flat_market(&mut self, ctx: &FastCtx, f: &Flat, w: &Words, m: &mut Memo) -> Result<Market> {
        let x = |k: usize| f.get(row::FIELDS + 1 + k, ctx.j);
        let pair = |a: Val, b: Val| -> Result<Option<(u64, u64)>, Unresolved> {
            // `batch::pair`: the second only after the first.
            let Some(a) = f.raw_units(a, ctx.decimals, w)? else {
                return Ok(None);
            };
            Ok(f.raw_units(b, ctx.quote_decimals, w)?
                .map(|b| (a as u64, b as u64)))
        };
        let reserves = pair(x(row::X_TOKENS), x(row::X_QUOTE))?;
        let (vt, vq) = if ctx.protocol == 0 {
            (row::X_V_TOKENS_CURVE, row::X_V_QUOTE_CURVE)
        } else {
            (row::X_V_TOKENS_POOL, row::X_V_QUOTE_POOL)
        };
        let virtual_token_signed = f.signed_raw_units(x(vt), ctx.decimals, w)?;
        let virtual_quote_signed = f.signed_raw_units(x(vq), ctx.quote_decimals, w)?;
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
        // Not a create (`CREATOR_INITIAL_BUY`): those take `Scan::row`.
        if matches!(x(row::X_CASHBACK), Val::Bool(true)) {
            flags |= mf::CASHBACK;
        }
        if matches!(x(row::X_MAYHEM), Val::Bool(true)) {
            flags |= mf::MAYHEM;
        }
        let inverted = ctx.protocol == 1
            && !matches!(x(row::X_V_TOKENS_POOL), Val::Absent)
            && matches!(x(row::X_V_QUOTE_POOL), Val::Absent);
        if inverted {
            flags |= mf::INVERTED_POOL;
        }
        if w.text(ctx.mint)?.is_empty() {
            flags |= mf::FEE_WITHOUT_TOKEN;
        }
        Ok(Market {
            reserves,
            virtual_token,
            virtual_quote,
            virtual_token_signed,
            virtual_quote_signed,
            pool_fee_bps: f.bps(x(row::X_POOL_FEE), w)?,
            route_fee_bps: f.bps(x(row::X_ROUTE_FEE), w)?,
            holder_rewards_bps: f.bps(x(row::X_HOLDER_REWARDS), w)?,
            creator_fee_recipient: match x(row::X_CREATOR_FEE) {
                Val::Word(id) => self.word_address(id, w, m)? as i32,
                _ => -1,
            },
            signer: match ctx.signer {
                Some(id) => self.word_address(id, w, m)? as i32,
                None => -1,
            },
            priority_fee_raw: f
                .raw_units(x(row::X_PRIORITY_FEE), 9, w)?
                .map_or(u64::MAX, |r| r as u64),
            flags,
            event: mf::EVENT_NONE,
            inverted,
        })
    }
}

/// `Row::ops` of a row that is not a create (no rejected initial buy) nor a
/// fee distribution: its context and count of rejected operations, the
/// normalized ones in `ops`.
#[allow(clippy::too_many_arguments)]
fn normalize(
    f: &Flat,
    w: &Words,
    m: &Memo,
    j: usize,
    ts: i64,
    elements: std::ops::Range<u32>,
    ops: &mut Vec<FastOp>,
) -> Result<(Option<FastCtx>, usize)> {
    ops.clear();
    let n = elements.len();
    let Some(ctx) = ctx(f, w, m, j, ts, n) else {
        let rejected = elements
            .filter(|&e| match f.element(e) {
                Val::Obj(k) => m.class(f.op(k, 0)) & POOL_EVENT_OP == 0,
                _ => true,
            })
            .count();
        return Ok((None, rejected));
    };
    let qpu = f.get(row::QUOTE_PRICE_USD, j);
    let qpu = f.dec(qpu, w)?.is_some_and(|x| x.0 > 0).then_some(qpu);
    let mut skipped = 0usize;
    for (i, e) in elements.enumerate() {
        let Val::Obj(k) = f.element(e) else {
            skipped += 1;
            continue;
        };
        let class = m.class(f.op(k, 0));
        let side = match class & (BUY | SELL) {
            BUY => 0,
            SELL => 1,
            _ => {
                skipped += usize::from(class & POOL_EVENT_OP == 0);
                continue;
            }
        };
        let quote = f.op(k, 3);
        let (Some(token_raw), Some(quote_raw)) = (
            f.raw_units(f.op(k, 2), ctx.decimals, w)?,
            f.raw_units(quote, ctx.quote_decimals, w)?,
        ) else {
            skipped += 1;
            continue;
        };
        let usd_micro = match qpu {
            Some(p) if !matches!(quote, Val::Absent) => f.mul_micro(quote, p, w)?,
            _ => None,
        };
        ops.push(FastOp {
            op_index: i as u32,
            side,
            trader: match f.op(k, 1) {
                Val::Word(id) => Some(id),
                _ => None,
            },
            // `recipient` of a buy, `source` of a sell (`row::OP_SPEC`).
            owner: match f.op(k, 6 + usize::from(side)) {
                Val::Word(id) => Some(id),
                _ => None,
            },
            token_raw,
            quote_raw,
            usd_micro,
        });
    }
    // Without its market fields (only for a row whose time is far from its
    // hour: `sealed::market_fields` reads them for every hour that may hold
    // old-rule rows) no fee rate is known, as in `Row::ops`: nothing changes.
    if token_history::serve::amounts::legacy(ts) && !ops.is_empty() && f.has_market() {
        real_amounts(f, w, &ctx, qpu, ops)?;
    }
    Ok((Some(ctx), skipped))
}

/// `row::real_amounts` (`Row::ops` of an old-rule row) from the columns.
fn real_amounts(
    f: &Flat,
    w: &Words,
    ctx: &FastCtx,
    qpu: Option<Val>,
    ops: &mut [FastOp],
) -> Result<()> {
    use token_history::serve::amounts::{Amounts, Legacy, MAYHEM_AGENT, convert, mul_micro_raw};
    let x = |k: usize| f.get(row::FIELDS + 1 + k, ctx.j);
    let facts = Legacy {
        protocol: ctx.protocol,
        pool_fee_bps: f
            .dec(x(row::X_POOL_FEE), w)?
            .and_then(|(n, s)| token_history::serve::amounts::fee_bps(n, s)),
        inverted: ctx.protocol == 1
            && !matches!(x(row::X_V_TOKENS_POOL), Val::Absent)
            && matches!(x(row::X_V_QUOTE_POOL), Val::Absent),
        reserves: token_history::serve::ops::legacy_reserves(
            f.raw_units(x(row::X_TOKENS), ctx.decimals, w)?,
            f.raw_units(x(row::X_QUOTE), ctx.quote_decimals, w)?,
            f.signed_raw_units(x(row::X_V_QUOTE_POOL), ctx.quote_decimals, w)?,
        ),
    };
    let mut v = Vec::with_capacity(ops.len());
    for o in ops.iter() {
        let agent = match o.trader {
            Some(id) => w.text(id)? == MAYHEM_AGENT,
            None => false,
        };
        v.push(Amounts {
            side: o.side,
            agent,
            token_raw: o.token_raw as u64,
            quote_raw: o.quote_raw as u64,
        });
    }
    convert(&facts, &mut v);
    let p = match qpu {
        Some(p) => f.dec(p, w)?,
        None => None,
    };
    for (o, a) in ops.iter_mut().zip(v) {
        o.token_raw = a.token_raw as i64;
        if a.quote_raw as i64 != o.quote_raw {
            o.quote_raw = a.quote_raw as i64;
            o.usd_micro = p.and_then(|p| mul_micro_raw(a.quote_raw, ctx.quote_decimals, p));
        }
    }
    Ok(())
}

/// `Row::ctx` of a trade row (`Row::fee_ctx` rows take `Scan::row`).
fn ctx(f: &Flat, w: &Words, m: &Memo, j: usize, ts: i64, ops_in_row: usize) -> Option<FastCtx> {
    let word = |s: usize| match f.get(s, j) {
        Val::Word(id) => Some(id),
        _ => None,
    };
    let protocol =
        match m.class(f.get(row::POOL, j)) & (PUMP | PUMP_AMM | METEORA_DBC | METEORA_DAMM_V2) {
            PUMP => 0u8,
            PUMP_AMM => 1,
            METEORA_DBC => 2,
            METEORA_DAMM_V2 => 3,
            _ => return None,
        };
    let (Some(mint), Some(slot), Some(quote)) = (
        word(row::MINT),
        f.as_i64(f.get(row::BLOCK, j)),
        word(row::QUOTE_MINT),
    ) else {
        return None;
    };
    let quote_decimals = match f.as_u64(f.get(row::QUOTE_DECIMALS, j)) {
        Some(d) => u8::try_from(d).ok(),
        None => match m.class(Val::Word(quote)) & (SOL | USDC) {
            SOL => Some(9),
            USDC => Some(6),
            // Rows sent before `ops::QUOTE_DECIMALS_SINCE_MS` only.
            _ => w
                .text(quote)
                .ok()
                .and_then(token_history::serve::ops::archived_quote_decimals),
        },
    };
    let (Some(decimals), Some(quote_decimals)) = (
        f.as_u64(f.get(row::DECIMALS, j))
            .and_then(|d| u8::try_from(d).ok()),
        quote_decimals,
    ) else {
        return None;
    };
    Some(FastCtx {
        j,
        mint,
        pool_id: match word(row::POOL_ID) {
            Some(id) => PoolId::Word(id),
            None => PoolId::Name(token_history::pumpapi::protocol_provider_name(protocol)),
        },
        protocol,
        quote,
        decimals,
        quote_decimals,
        ts,
        slot,
        received: f.as_i64(f.get(row::RECEIVED, j)),
        prices: None,
        signature: word(row::SIGNATURE),
        signer: word(row::TX_SIGNER),
        ops_in_row,
    })
}
