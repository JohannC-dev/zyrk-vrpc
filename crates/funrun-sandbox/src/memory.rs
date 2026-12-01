//! In-memory [`HistoryReader`]: tests, benchmarks and local development.
//! The production reader is `history-columns` (THP2 files).
use std::collections::BTreeMap;

use funrun_proto::columns::{
    HistoryReader, HourBatch, MarketColumns, OrderColumns, ReadError, ReadRequest, ReadResult,
    Scope, SideFilter, market_flags,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::codes;

pub const HOUR_MS: i64 = 3_600_000;

/// Batches per wallet and per mint, each list sorted by hour. Rows are
/// filtered to the requested window and side on every read, like the real
/// reader.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct MemoryHistory {
    pub wallets: BTreeMap<String, Vec<HourBatch>>,
    pub tokens: BTreeMap<String, Vec<HourBatch>>,
    #[serde(default)]
    pub totals: BTreeMap<String, Value>,
    /// Answer of every `volume_search` (one page, no cursor).
    #[serde(default)]
    pub volume: Option<Value>,
    /// When set, every read fails with this error.
    #[serde(default)]
    pub fail_with: Option<ReadError>,
}

impl MemoryHistory {
    pub fn add_wallet(&mut self, wallet: &str, batch: HourBatch) {
        insert_sorted(self.wallets.entry(wallet.to_string()).or_default(), batch);
    }

    pub fn add_token(&mut self, mint: &str, batch: HourBatch) {
        insert_sorted(self.tokens.entry(mint.to_string()).or_default(), batch);
    }

    /// JSON for `funrun-sandbox --history-fixture`. JSON has no `NaN`, so
    /// absent floats are written as `f64::MAX` and restored by
    /// [`Self::from_fixture_json`].
    pub fn to_fixture_json(&self) -> serde_json::Result<String> {
        let mut copy = self.clone();
        map_floats(&mut copy, |v| if v.is_nan() { f64::MAX } else { v });
        serde_json::to_string(&copy)
    }

    pub fn from_fixture_json(text: &str) -> serde_json::Result<Self> {
        let mut history: Self = serde_json::from_str(text)?;
        map_floats(&mut history, |v| if v == f64::MAX { f64::NAN } else { v });
        Ok(history)
    }
}

fn map_floats(history: &mut MemoryHistory, f: impl Fn(f64) -> f64) {
    for batch in history
        .wallets
        .values_mut()
        .chain(history.tokens.values_mut())
        .flatten()
    {
        for column in [
            &mut batch.slot,
            &mut batch.time_ms,
            &mut batch.received_ms,
            &mut batch.token_amount,
            &mut batch.quote_amount,
            &mut batch.price,
            &mut batch.price_sol,
            &mut batch.price_usd,
            &mut batch.quote_price_usd,
            &mut batch.usd_value,
            &mut batch.quote_price_sol,
        ] {
            column.iter_mut().for_each(|v| *v = f(*v));
        }
        if let Some(m) = &mut batch.market {
            for column in [
                &mut m.pool_fee_bps,
                &mut m.route_fee_bps,
                &mut m.holder_rewards_bps,
            ] {
                column.iter_mut().for_each(|v| *v = f(*v));
            }
        }
        if let Some(o) = &mut batch.order {
            o.block_time_ms.iter_mut().for_each(|v| *v = f(*v));
        }
    }
}

fn insert_sorted(list: &mut Vec<HourBatch>, batch: HourBatch) {
    let at = list.partition_point(|b| b.hour < batch.hour);
    list.insert(at, batch);
}

fn error(code: &str, message: &str) -> ReadError {
    ReadError {
        code: code.to_string(),
        message: message.to_string(),
        retry_after_ms: None,
    }
}

impl HistoryReader for MemoryHistory {
    fn read_hour(&self, request: &ReadRequest) -> ReadResult {
        if let Some(error) = &self.fail_with {
            return Err(error.clone());
        }
        if request.since_ms >= request.until_ms {
            return Err(error(
                codes::INVALID_WINDOW,
                "sinceMs must be before untilMs",
            ));
        }
        let list = match &request.scope {
            Scope::Wallet(wallet) => self.wallets.get(wallet),
            Scope::Token(mint) => self.tokens.get(mint),
        };
        let Some(list) = list else { return Ok(None) };
        let first_hour = request.since_ms.div_euclid(HOUR_MS);
        let last_hour = (request.until_ms - 1).div_euclid(HOUR_MS);
        for batch in list {
            if batch.hour < first_hour || request.after_hour.is_some_and(|h| batch.hour <= h) {
                continue;
            }
            if batch.hour > last_hour {
                return Ok(None);
            }
            let batch = filter(batch, request);
            if batch.len == 0 {
                continue;
            }
            if !batch.complete && !request.allow_partial {
                return Err(error(
                    codes::PARTIAL_COVERAGE,
                    "this hour has gaps or rejected operations; pass allowPartial to accept it",
                ));
            }
            return Ok(Some(batch));
        }
        Ok(None)
    }

    fn token_totals(&self, mint: &str, _quote: Option<&str>) -> Result<Value, ReadError> {
        if let Some(error) = &self.fail_with {
            return Err(error.clone());
        }
        Ok(self.totals.get(mint).cloned().unwrap_or(Value::Null))
    }

    fn volume_search(&self, _params: &[(String, String)]) -> Result<Value, ReadError> {
        if let Some(error) = &self.fail_with {
            return Err(error.clone());
        }
        Ok(self
            .volume
            .clone()
            .unwrap_or_else(|| serde_json::json!({ "items": [], "nextCursor": null })))
    }
}

/// Rows of `batch` inside the window and matching the side, with a compacted
/// address dictionary.
fn filter(batch: &HourBatch, request: &ReadRequest) -> HourBatch {
    let keep: Vec<usize> = (0..batch.len)
        .filter(|&i| {
            let t = batch.time_ms[i];
            let in_window = t >= request.since_ms as f64 && t < request.until_ms as f64;
            let side = match request.side {
                SideFilter::Any => true,
                SideFilter::Buy => batch.side[i] == 0,
                SideFilter::Sell => batch.side[i] == 1,
            };
            in_window && side
        })
        .collect();
    let mut addresses = Vec::new();
    let mut remap = vec![u32::MAX; batch.addresses.len()];
    let mut address = |index: i64| -> i64 {
        if index < 0 {
            return -1;
        }
        let slot = &mut remap[index as usize];
        if *slot == u32::MAX {
            *slot = addresses.len() as u32;
            addresses.push(batch.addresses[index as usize].clone());
        }
        *slot as i64
    };
    let mut out = HourBatch {
        hour: batch.hour,
        source: batch.source,
        complete: batch.complete,
        skipped: batch.skipped,
        len: keep.len(),
        ..HourBatch::default()
    };
    // `tokenOwner` when the read names it (`-1` for a test batch without).
    let owners = request
        .columns
        .is_some_and(|c| c & funrun_proto::columns::column::TOKEN_OWNER != 0);
    for &i in &keep {
        if owners {
            let w = batch.token_owner.get(i).copied().unwrap_or(-1);
            out.token_owner.push(address(w as i64) as i32);
        }
        out.line.push(batch.line[i]);
        out.op.push(batch.op[i]);
        out.slot.push(batch.slot[i]);
        out.time_ms.push(batch.time_ms[i]);
        out.received_ms.push(batch.received_ms[i]);
        out.side.push(batch.side[i]);
        out.protocol.push(batch.protocol[i]);
        out.mint.push(address(batch.mint[i] as i64) as u32);
        out.pool.push(address(batch.pool[i] as i64) as i32);
        out.trader.push(address(batch.trader[i] as i64) as i32);
        out.quote_mint
            .push(address(batch.quote_mint[i] as i64) as u32);
        out.token_raw.push(batch.token_raw[i]);
        out.token_decimals.push(batch.token_decimals[i]);
        out.quote_raw.push(batch.quote_raw[i]);
        out.quote_decimals.push(batch.quote_decimals[i]);
        out.token_amount.push(batch.token_amount[i]);
        out.quote_amount.push(batch.quote_amount[i]);
        out.price
            .push(batch.price.get(i).copied().unwrap_or(f64::NAN));
        out.price_sol.push(batch.price_sol[i]);
        out.price_usd.push(batch.price_usd[i]);
        out.quote_price_usd.push(batch.quote_price_usd[i]);
        out.usd_value.push(batch.usd_value[i]);
    }
    // `signalFlags` when the read names it: the test batch's own, else
    // `unchecked` (an in-memory hour has no signals file).
    if request
        .columns
        .is_some_and(|c| c & funrun_proto::columns::column::SIGNAL_FLAGS != 0)
    {
        out.signal_flags = keep
            .iter()
            .map(|&i| {
                batch
                    .signal_flags
                    .get(i)
                    .copied()
                    .unwrap_or(funrun_proto::columns::signal_flags::UNCHECKED)
            })
            .collect();
    }
    if request
        .columns
        .is_some_and(|c| c & funrun_proto::columns::column::QUOTE_PRICE_SOL != 0)
    {
        out.quote_price_sol = keep
            .iter()
            .map(|&i| batch.quote_price_sol.get(i).copied().unwrap_or(f64::NAN))
            .collect();
    }
    if let (true, Some(m)) = (request.reads_market(), &batch.market) {
        let mut o = MarketColumns::with_capacity(keep.len());
        // Only when the read names them (`column::MARKET_SIGNED`); a test
        // batch without them gives its unsigned values.
        let signed = request
            .columns
            .is_some_and(|c| c & funrun_proto::columns::column::MARKET_SIGNED != 0);
        let given = !m.virtual_token_reserve_signed.is_empty();
        for &i in &keep {
            if signed {
                let (t, q) = if given {
                    (
                        m.virtual_token_reserve_signed[i],
                        m.virtual_quote_reserve_signed[i],
                    )
                } else {
                    let f = m.flags[i];
                    let side = |bit: u16, v: u64| {
                        if f & bit != 0 { v as i64 } else { 0 }
                    };
                    (
                        side(
                            market_flags::VIRTUAL_TOKEN_RESERVE,
                            m.virtual_token_reserve[i],
                        ),
                        side(
                            market_flags::VIRTUAL_QUOTE_RESERVE,
                            m.virtual_quote_reserve[i],
                        ),
                    )
                };
                o.virtual_token_reserve_signed.push(t);
                o.virtual_quote_reserve_signed.push(q);
            }
            o.token_reserve.push(m.token_reserve[i]);
            o.quote_reserve.push(m.quote_reserve[i]);
            o.virtual_token_reserve.push(m.virtual_token_reserve[i]);
            o.virtual_quote_reserve.push(m.virtual_quote_reserve[i]);
            o.pool_fee_bps.push(m.pool_fee_bps[i]);
            o.route_fee_bps.push(m.route_fee_bps[i]);
            o.holder_rewards_bps.push(m.holder_rewards_bps[i]);
            o.creator_fee_recipient
                .push(address(m.creator_fee_recipient[i] as i64) as i32);
            o.signer.push(address(m.signer[i] as i64) as i32);
            o.priority_fee_raw.push(m.priority_fee_raw[i]);
            o.flags.push(m.flags[i]);
            o.event.push(m.event[i]);
        }
        out.market = Some(o);
    }
    if let (true, Some(o)) = (request.with_order, &batch.order) {
        let mut c = OrderColumns::with_capacity(keep.len());
        for &i in &keep {
            c.tx_index.push(o.tx_index[i]);
            c.event_index.push(o.event_index[i]);
            c.block_time_ms.push(o.block_time_ms[i]);
            c.flags.push(o.flags[i]);
        }
        out.order = Some(c);
    }
    if let (true, Some(t)) = (request.with_tx, &batch.tx) {
        let mut c = funrun_proto::columns::TxColumns::with_capacity(keep.len());
        for &i in &keep {
            c.id.push(t.id[i]);
            c.index.push(t.index[i]);
            c.flags.push(t.flags[i]);
        }
        out.tx = Some(c);
    }
    out.addresses = addresses;
    if request.with_signatures {
        out.signatures = batch
            .signatures
            .as_ref()
            .map(|all| keep.iter().map(|&i| all[i].clone()).collect());
    }
    out.shrink();
    match request.batch_columns() {
        Some(mask) => out.select(mask),
        None => out,
    }
}

/// A batch of `rows` synthetic trades in `hour`, for tests: trader `trader`,
/// mint `mint`, alternating buy/sell, amounts `1..=rows`.
pub fn sample_batch(hour: i64, rows: usize, trader: &str, mint: &str) -> HourBatch {
    let base = (hour * HOUR_MS) as f64;
    let sol = "So11111111111111111111111111111111111111112";
    HourBatch {
        hour,
        source: funrun_proto::columns::BatchSource::Sealed,
        complete: true,
        skipped: 0,
        len: rows,
        addresses: vec![mint.to_string(), trader.to_string(), sol.to_string()],
        line: (0..rows as u32).collect(),
        op: vec![0; rows],
        slot: (0..rows).map(|i| 1000.0 + i as f64).collect(),
        time_ms: (0..rows).map(|i| base + i as f64 * 1000.0).collect(),
        received_ms: vec![f64::NAN; rows],
        side: (0..rows).map(|i| (i % 2) as u8).collect(),
        protocol: vec![0; rows],
        mint: vec![0; rows],
        pool: vec![-1; rows],
        trader: vec![1; rows],
        quote_mint: vec![2; rows],
        token_raw: (1..=rows as u64).map(|i| i * 1_000_000).collect(),
        token_decimals: vec![6; rows],
        quote_raw: (1..=rows as u64).map(|i| i * 1_000_000_000).collect(),
        quote_decimals: vec![9; rows],
        token_amount: (1..=rows).map(|i| i as f64).collect(),
        quote_amount: (1..=rows).map(|i| i as f64).collect(),
        price: vec![1.0; rows],
        price_sol: vec![1.0; rows],
        price_usd: vec![f64::NAN; rows],
        quote_price_usd: vec![f64::NAN; rows],
        usd_value: vec![f64::NAN; rows],
        signatures: Some(
            (0..rows)
                .map(|i| (i % 7 != 6).then(|| format!("sig{hour}-{i}")))
                .collect(),
        ),
        market: Some(MarketColumns {
            token_reserve: (0..rows as u64).map(|i| 800_000_000_000_000 - i).collect(),
            quote_reserve: (0..rows as u64).map(|i| 5_000_000_000 + i).collect(),
            virtual_token_reserve: vec![1_073_000_000_000_000; rows],
            virtual_quote_reserve: vec![30_000_000_000; rows],
            pool_fee_bps: vec![125.0; rows],
            route_fee_bps: vec![125.0; rows],
            holder_rewards_bps: vec![f64::NAN; rows],
            creator_fee_recipient: vec![-1; rows],
            signer: vec![1; rows],
            priority_fee_raw: vec![21_004; rows],
            flags: (0..rows)
                .map(|i| 3 | 1024 | 2048 | if i == 0 { 32 } else { 0 })
                .collect(),
            event: vec![0; rows],
            ..MarketColumns::default()
        }),
        // One trade per slot; the last one's order is not known.
        order: Some(OrderColumns {
            tx_index: (0..rows)
                .map(|i| {
                    if i + 1 == rows {
                        u32::MAX
                    } else {
                        (i % 9) as u32 * 40
                    }
                })
                .collect(),
            event_index: (0..rows)
                .map(|i| if i + 1 == rows { u16::MAX } else { 0 })
                .collect(),
            block_time_ms: (0..rows)
                .map(|i| {
                    if i + 1 == rows {
                        f64::NAN
                    } else {
                        ((base / 1000.0).floor() + i as f64) * 1000.0
                    }
                })
                .collect(),
            flags: (0..rows)
                .map(|i| if i + 1 == rows { 32 } else { 1 })
                .collect(),
        }),
        // Trades two by two in one transaction (id: line of the first); the
        // last one's is not known.
        tx: Some(funrun_proto::columns::TxColumns {
            id: (0..rows as u32)
                .map(|i| {
                    if i as usize + 1 == rows {
                        u32::MAX
                    } else {
                        i - i % 2
                    }
                })
                .collect(),
            index: (0..rows)
                .map(|i| {
                    if i + 1 == rows {
                        u16::MAX
                    } else {
                        (i % 2) as u16
                    }
                })
                .collect(),
            flags: (0..rows)
                .map(|i| if i + 1 == rows { 16 } else { 1 | 8 })
                .collect(),
        }),
        signal_flags: Vec::new(),
        quote_price_sol: Vec::new(),
        token_owner: Vec::new(),
        columns: None,
    }
}

/// Reader used until `history-columns` is wired in: every read fails with
/// `history_unavailable` (retried by the orchestrator).
pub struct Unavailable;

impl HistoryReader for Unavailable {
    fn read_hour(&self, _request: &ReadRequest) -> ReadResult {
        Err(error(
            codes::HISTORY_UNAVAILABLE,
            "History is not available in this sandbox",
        ))
    }
    fn token_totals(&self, _mint: &str, _quote: Option<&str>) -> Result<Value, ReadError> {
        Err(error(
            codes::HISTORY_UNAVAILABLE,
            "History is not available in this sandbox",
        ))
    }
    fn volume_search(&self, _params: &[(String, String)]) -> Result<Value, ReadError> {
        Err(error(
            codes::HISTORY_UNAVAILABLE,
            "History is not available in this sandbox",
        ))
    }
}
