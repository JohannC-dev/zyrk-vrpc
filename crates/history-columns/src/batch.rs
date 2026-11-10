//! The operations selected in one hour, then laid out as an `HourBatch`.
use crate::{
    HOUR, Target,
    row::{self, NormOp, Row, RowCtx},
};
use anyhow::{Result, ensure};
use funrun_proto::columns::{BatchSource, HourBatch, OrderColumns};
use std::collections::HashMap;
use token_history::order::{self as chain, OrderFile, OrderReader, RowOrder};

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
    price: f64,
    usd_micro: Option<i64>,
    signature: Option<String>,
    /// With `Target::order`: transaction index, event rank, block time (ms),
    /// flags.
    order: (u32, u16, f64, u8),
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
    /// With `Target::order`: the hour's `order.t2` when it is current.
    order: Option<OrderReader>,
    /// `row_start` of the blocks read (row number = start + position).
    starts: HashMap<u32, u32>,
    with_order: bool,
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
            order: None,
            starts: HashMap::new(),
            with_order: t.order,
        }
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
        if !t.order {
            return Ok(());
        }
        let rev = chain::order_revision(&row.name, row.rows, &row.receipt);
        self.order = OrderFile::open(&dir.join("hours").join(&row.name))?
            .filter(|f| f.revision == rev && u64::from(f.rows) == row.rows)
            .map(OrderReader::new);
        Ok(())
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
        let Some(ts) = row::as_i64(row.get(row::TIMESTAMP)) else {
            self.token_skipped += u64::from(token);
            return Ok(());
        };
        if !t.in_window(ts) || (token && row::as_str(row.get(row::MINT)) != Some(t.key)) {
            return Ok(());
        }
        let Some(line) = row.provider_line() else {
            self.token_skipped += u64::from(token);
            return Ok(());
        };
        let mut ops = Vec::new();
        let (ctx, rejected) = row.ops(&mut ops);
        if token {
            self.token_skipped += rejected;
        }
        let Some(ctx) = ctx else { return Ok(()) };
        let order = if t.order && ops.iter().any(|op| !t.wallet || op.trader == Some(t.key)) {
            Some(self.row_order(at, ctx.slot)?)
        } else {
            None
        };
        for op in &ops {
            if t.wallet && op.trader != Some(t.key) {
                continue;
            }
            let o = order.as_ref().map(|(o, time)| {
                let e = o.event_of(op.op_index as usize);
                (o.tx, e, *time, o.flags)
            });
            self.push(t, line, &ctx, op, sidecar)?;
            if let (Some(o), Some(last)) = (o, self.entries.last_mut())
                && last.line == line
                && last.op == op.op_index
            {
                last.order = o;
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
            price: ctx.price,
            usd_micro: op.usd_micro,
            signature,
            order: (
                chain::NO_TX,
                chain::NO_EVENT,
                f64::NAN,
                chain::flags::UNKNOWN_NOT_COVERED,
            ),
        };
        self.entries.push(entry);
        Ok(())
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
        let mut signatures = self.with_signatures.then(|| Vec::with_capacity(n));
        let mut order = with_order.then(|| OrderColumns::with_capacity(n));
        for e in entries {
            if let Some(o) = &mut order {
                o.tx_index.push(e.order.0);
                o.event_index.push(e.order.1);
                o.block_time_ms.push(e.order.2);
                o.flags.push(e.order.3);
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
            b.usd_value.push(
                e.usd_micro
                    .map_or(f64::NAN, |u| row::decimal_f64(u.into(), 6)),
            );
            if let Some(s) = &mut signatures {
                s.push(e.signature);
            }
        }
        b.signatures = signatures;
        b.order = order;
        // The dictionary grew one address at a time.
        b.addresses.shrink_to_fit();
        debug_assert!(b.consistent());
        b
    }
}

/// Bytes a batch hands to the guest: column buffers, address and signature text.
pub fn batch_bytes(b: &HourBatch) -> usize {
    let n = b.len;
    // line u32, op u16, slot/time/received f64, side/protocol u8, mint/pool/trader/quote u32,
    // token/quote raw u64, two decimals u8, seven f64 amounts and prices.
    let fixed = n * (4 + 2 + 3 * 8 + 2 + 4 * 4 + 2 * 8 + 2 + 7 * 8);
    let text: usize = b.addresses.iter().map(String::len).sum::<usize>()
        + b.signatures
            .as_ref()
            .map_or(0, |s| s.iter().flatten().map(String::len).sum());
    fixed + text
}
