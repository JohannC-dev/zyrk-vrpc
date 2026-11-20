//! What every source of trades gives the compute engine for one hour file:
//! its trades as columns cut into pieces of runs (one run = one token's
//! trades of one block, as a token read keeps them), the token creations it
//! holds, and a dictionary of the addresses they name.
//!
//! Sources: pre-decoded columns (`crate::derived`), a sealed hour read once
//! for all tokens (`crate::allhours`), an open hour of the live index, or
//! token reads (`HistoryReader::read_hour`). For the same hour, the first two
//! give the same pieces (tested).
use funrun_proto::columns::HourBatch;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

/// No address (a trade without trader).
pub(crate) const NONE: u32 = u32::MAX;

/// FxHash: fast for small keys, deterministic.
#[derive(Default, Clone, Copy)]
pub(crate) struct Fx(u64);
impl Hasher for Fx {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut c = bytes.chunks_exact(8);
        for w in &mut c {
            self.add(u64::from_le_bytes(w.try_into().unwrap()));
        }
        let r = c.remainder();
        if !r.is_empty() {
            let mut b = [0u8; 8];
            b[..r.len()].copy_from_slice(r);
            self.add(u64::from_le_bytes(b) ^ r.len() as u64);
        }
    }
    #[inline]
    fn write_u8(&mut self, i: u8) {
        self.add(i as u64)
    }
    #[inline]
    fn write_u32(&mut self, i: u32) {
        self.add(i as u64)
    }
    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.add(i)
    }
    #[inline]
    fn write_i64(&mut self, i: i64) {
        self.add(i as u64)
    }
    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.add(i as u64)
    }
}
impl Fx {
    #[inline]
    fn add(&mut self, w: u64) {
        self.0 = (self.0.rotate_left(5) ^ w).wrapping_mul(0x51_7c_c1_b7_27_22_0a_95);
    }
}
pub(crate) type FxMap<K, V> = HashMap<K, V, BuildHasherDefault<Fx>>;
pub(crate) type FxSet<K> = std::collections::HashSet<K, BuildHasherDefault<Fx>>;

/// An address: its 32 bytes when it is base58 of 32 bytes (every real one),
/// else its text (test data, odd provider values).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Key {
    Bin([u8; 32]),
    Text(Box<str>),
}

impl Key {
    pub fn of(s: &str) -> Key {
        let mut b = [0u8; 32];
        // Base58 of exactly 32 bytes is canonical: leading `1`s are the
        // leading zero bytes, the rest a number without leading zero digit.
        if s.len() >= 32 && s.len() <= 44 && matches!(bs58::decode(s).onto(&mut b[..]), Ok(32)) {
            return Key::Bin(b);
        }
        Key::Text(s.into())
    }
    pub fn text(&self) -> String {
        match self {
            Key::Bin(b) => crate::b58::encode(b),
            Key::Text(s) => s.to_string(),
        }
    }
}

/// The addresses of one hour (or one call): ids in first-use order.
#[derive(Default)]
pub(crate) struct Keys {
    pub list: Vec<Key>,
    map: FxMap<Key, u32>,
    text: FxMap<Box<str>, u32>,
}

impl Keys {
    pub fn id(&mut self, k: &Key) -> u32 {
        if let Some(&i) = self.map.get(k) {
            return i;
        }
        let i = self.list.len() as u32;
        self.list.push(k.clone());
        self.map.insert(k.clone(), i);
        i
    }
    pub fn take(&mut self, k: Key) -> u32 {
        if let Some(&i) = self.map.get(&k) {
            return i;
        }
        let i = self.list.len() as u32;
        self.list.push(k.clone());
        self.map.insert(k, i);
        i
    }
    /// The id of an address given as text (converted once per text).
    pub fn text_id(&mut self, s: &str) -> u32 {
        if let Some(&i) = self.text.get(s) {
            return i;
        }
        let i = self.take(Key::of(s));
        self.text.insert(s.into(), i);
        i
    }
    pub fn get(&self, k: &Key) -> Option<u32> {
        self.map.get(k).copied()
    }
    pub fn len(&self) -> usize {
        self.list.len()
    }
    /// Bytes held (allocations by capacity; a text address's own bytes
    /// counted at its usual length).
    pub fn bytes(&self) -> u64 {
        use super::eval::{table_bytes, vec_bytes};
        use std::mem::size_of;
        vec_bytes(&self.list)
            + table_bytes(self.map.capacity(), size_of::<(Key, u32)>())
            + table_bytes(self.text.capacity(), size_of::<(Box<str>, u32)>())
            + self.text.len() as u64 * 64
    }
    /// Keys appended in order without a lookup (the dictionary of a derived
    /// file, already unique): `get` then answers only after [`Keys::index`].
    pub fn push_unique(&mut self, k: Key) -> u32 {
        let i = self.list.len() as u32;
        self.list.push(k);
        i
    }
    /// Indexes the keys pushed by [`Keys::push_unique`] that are `known`
    /// (one flag per key of the list): the others are placeholders, never
    /// found by [`Keys::get`]. Instead of [`Keys::index`], on keys not
    /// indexed yet.
    pub fn index_known(&mut self, known: &[bool]) {
        debug_assert!(self.map.is_empty() && known.len() == self.list.len());
        for (i, k) in self.list.iter().enumerate() {
            if known[i] {
                self.map.entry(k.clone()).or_insert(i as u32);
            }
        }
    }
    /// Indexes keys pushed by [`Keys::push_unique`].
    pub fn index(&mut self) {
        for (i, k) in self.list.iter().enumerate().skip(self.map.len()) {
            self.map.entry(k.clone()).or_insert(i as u32);
        }
    }
}

/// One token's trades of one block (or of one open hour, one token read).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Run {
    /// Id of the mint in the hour's [`Keys`].
    pub mint: u32,
    pub n: u32,
    /// Time of each operation of the token that normalization rejects
    /// (`None`: unknown, counted by every window).
    pub skipped: Vec<Option<i64>>,
}

/// One pool event of a block (`withEvents`: `migrate`, `createPool`, `add`,
/// `remove`, `create`, `distributeFees`), stored in `cols.t2` v4.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct EventRow {
    pub mint: u32,
    pub event: u8,
    pub protocol: u8,
    pub time: i64,
    pub line: u32,
    pub slot: u64,
    /// Row of the event in its block (`NONE` outside sealed hours): joins `order.t2`.
    pub pos: u32,
    pub pool: u32,
    pub trader: u32,
    pub quote: u32,
    pub token_raw: u64,
    pub quote_raw: u64,
    pub token_decimals: u8,
    pub quote_decimals: u8,
    pub market_flags: u16,
    pub vt_signed: i64,
    pub vq_signed: i64,
    pub tok_res: u64,
    pub quo_res: u64,
    /// Fee rates as `f64::to_bits()`.
    pub pool_fee_bits: u64,
    pub route_fee_bits: u64,
}

/// Trades of consecutive runs, column by column, in run order and, within a
/// run, provider order `(line, op)`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Piece {
    /// Block of a sealed hour (`u32::MAX` otherwise).
    pub block: u32,
    pub runs: Vec<Run>,
    pub time: Vec<i64>,
    /// 0 buy, 1 sell.
    pub side: Vec<u8>,
    /// 0 pumpfun, 1 pumpswap.
    pub protocol: Vec<u8>,
    pub quote: Vec<u32>,
    pub quote_raw: Vec<u64>,
    pub token_raw: Vec<u64>,
    pub token_decimals: Vec<u8>,
    pub quote_decimals: Vec<u8>,
    pub line: Vec<u32>,
    pub op: Vec<u16>,
    /// [`NONE`] when the trade has none.
    pub trader: Vec<u32>,
    /// `market.flags` but the bits that depend on a read's batch
    /// (`funrun_proto::compute::MARKET_FLAG_BITS`).
    pub market_flags: Vec<u16>,
    /// Row of the trade in its block (its row in the hour is the block's
    /// first row plus it): joins `order.t2`. [`NONE`] outside sealed hours.
    pub pos: Vec<u32>,
    /// Slot of the trade (`slot` of `ctx.data`).
    pub slot: Vec<u64>,
    /// `order.flags`, `order.txIndex` and `order.eventIndex`, filled when a
    /// plan reads them or the token sequence (empty otherwise).
    pub order_flags: Vec<u8>,
    pub order_tx: Vec<u32>,
    pub order_event: Vec<u16>,
    /// `signalFlags` (`crate::signals`), filled when a plan reads them
    /// (empty otherwise).
    pub signal_flags: Vec<u8>,
    /// Whether the v4 extended columns (`pool`, reserves, fees, `events`)
    /// are populated on this piece.
    pub extended: bool,
    /// Pool id per trade (`NONE` when absent; v4).
    pub pool: Vec<u32>,
    /// Real reserves per trade (v4).
    pub tok_res: Vec<u64>,
    pub quo_res: Vec<u64>,
    /// Signed virtual reserves per trade (v4).
    pub vt_signed: Vec<i64>,
    pub vq_signed: Vec<i64>,
    /// Pool and route fee rates (`f64::to_bits()`) per trade (v4).
    pub pool_fee: Vec<u64>,
    pub route_fee: Vec<u64>,
    /// Pool events in this block (v4).
    pub events: Vec<EventRow>,
}

/// A trade's place in its token's sequence: the order of
/// `ctx.data.tokenTrades(mint, { withOrder: true })`, hour files in
/// increasing order, each sorted by `(slot, txIndex, eventIndex, line,
/// op)` (an unknown transaction last in its slot). Within one token it is
/// exact; across tokens it is only a deterministic order.
pub(crate) type Seq = (u128, u64);
#[inline]
pub(crate) fn seq(hour: i64, slot: u64, tx: u32, event: u16, line: u32, op: u16) -> Seq {
    (
        ((hour as u64 as u128 & 0xF_FFFF) << 108)
            | ((slot as u128 & 0xFFF_FFFF_FFFF) << 64)
            | ((tx as u128) << 16)
            | event as u128,
        ((line as u64) << 16) | op as u64,
    )
}

/// `order.flags` of a trade whose order is not known (open hour, hour not
/// ordered yet).
pub(crate) const ORDER_UNKNOWN: u8 = token_history::order::flags::UNKNOWN_NOT_COVERED;

impl Piece {
    pub fn new(block: u32) -> Piece {
        Piece {
            block,
            ..Default::default()
        }
    }
    pub fn len(&self) -> usize {
        self.time.len()
    }
    /// Bytes held by the columns (by capacity) and the runs.
    pub fn bytes(&self) -> u64 {
        use super::eval::vec_bytes;
        vec_bytes(&self.runs)
            + self.runs.iter().map(|r| vec_bytes(&r.skipped)).sum::<u64>()
            + vec_bytes(&self.time)
            + vec_bytes(&self.side)
            + vec_bytes(&self.protocol)
            + vec_bytes(&self.quote)
            + vec_bytes(&self.quote_raw)
            + vec_bytes(&self.token_raw)
            + vec_bytes(&self.token_decimals)
            + vec_bytes(&self.quote_decimals)
            + vec_bytes(&self.line)
            + vec_bytes(&self.op)
            + vec_bytes(&self.trader)
            + vec_bytes(&self.market_flags)
            + vec_bytes(&self.pos)
            + vec_bytes(&self.slot)
            + vec_bytes(&self.order_flags)
            + vec_bytes(&self.order_tx)
            + vec_bytes(&self.order_event)
            + vec_bytes(&self.signal_flags)
            + vec_bytes(&self.pool)
            + vec_bytes(&self.tok_res)
            + vec_bytes(&self.quo_res)
            + vec_bytes(&self.vt_signed)
            + vec_bytes(&self.vq_signed)
            + vec_bytes(&self.pool_fee)
            + vec_bytes(&self.route_fee)
            + vec_bytes(&self.events)
    }

    /// Appends the trades (sides 0 and 1) of a token read's batch as one
    /// run of `mint` (its id), addresses interned in `keys`. Pool events
    /// (side 2) are not trades: the caller takes the creations from them.
    /// `pos`: the row of a provider line in its block, when known.
    pub fn push_batch(
        &mut self,
        keys: &mut Keys,
        mint: u32,
        b: &HourBatch,
        skipped: Vec<Option<i64>>,
        pos: &dyn Fn(u32) -> Option<u32>,
    ) -> anyhow::Result<()> {
        let all: Vec<usize> = (0..b.len).collect();
        self.push_rows(keys, mint, b, &all, skipped, pos, false)
    }

    /// [`Piece::push_batch`] of rows `rows` of the batch only. When `extended`
    /// is true, also records the v4 market/pool columns and pool event rows.
    #[allow(clippy::too_many_arguments)]
    pub fn push_rows(
        &mut self,
        keys: &mut Keys,
        mint: u32,
        b: &HourBatch,
        rows: &[usize],
        skipped: Vec<Option<i64>>,
        pos: &dyn Fn(u32) -> Option<u32>,
        extended: bool,
    ) -> anyhow::Result<()> {
        let bits = funrun_proto::compute::MARKET_FLAG_BITS as u16;
        let mut addr_ids = vec![NONE; b.addresses.len()];
        let ids = |a: usize, keys: &mut Keys, memo: &mut Vec<u32>| -> u32 {
            if memo[a] == NONE {
                memo[a] = keys.text_id(&b.addresses[a]);
            }
            memo[a]
        };
        if extended {
            self.extended = true;
        }
        let m = b.market.as_ref();
        let mut n = 0u32;
        for &i in rows {
            let t = b.time_ms[i];
            anyhow::ensure!(
                t.is_finite() && t.fract() == 0.0 && t.abs() < 9.0e15,
                "trade time {t}"
            );
            let time = t as i64;
            let slot = b.slot[i];
            let slot = if slot.is_finite() && slot >= 0.0 {
                slot as u64
            } else {
                0
            };
            let quote = ids(b.quote_mint[i] as usize, keys, &mut addr_ids);
            // A read without `trader` (no plan reads it): none.
            let tr = b.trader.get(i).copied().unwrap_or(-1);
            let trader = if tr < 0 {
                NONE
            } else {
                ids(tr as usize, keys, &mut addr_ids)
            };
            let mflags = m.map_or(0, |m| m.flags[i] & bits);
            let row_pos = pos(b.line[i]).unwrap_or(NONE);

            if b.side[i] > 1 {
                if extended {
                    let pl = b.pool[i];
                    let pool = if pl < 0 {
                        NONE
                    } else {
                        ids(pl as usize, keys, &mut addr_ids)
                    };
                    let ev = m.map_or(funrun_proto::columns::market_flags::EVENT_NONE, |m| {
                        m.event[i]
                    });
                    self.events.push(EventRow {
                        mint,
                        event: ev,
                        protocol: b.protocol[i],
                        time,
                        line: b.line[i],
                        slot,
                        pos: row_pos,
                        pool,
                        trader,
                        quote,
                        token_raw: b.token_raw[i],
                        quote_raw: b.quote_raw[i],
                        token_decimals: b.token_decimals[i],
                        quote_decimals: b.quote_decimals[i],
                        market_flags: mflags,
                        vt_signed: m.map_or(0, |m| {
                            m.virtual_token_reserve_signed.get(i).copied().unwrap_or(0)
                        }),
                        vq_signed: m.map_or(0, |m| {
                            m.virtual_quote_reserve_signed.get(i).copied().unwrap_or(0)
                        }),
                        tok_res: m.map_or(0, |m| m.token_reserve[i]),
                        quo_res: m.map_or(0, |m| m.quote_reserve[i]),
                        pool_fee_bits: m
                            .map_or(f64::NAN.to_bits(), |m| m.pool_fee_bps[i].to_bits()),
                        route_fee_bits: m
                            .map_or(f64::NAN.to_bits(), |m| m.route_fee_bps[i].to_bits()),
                    });
                }
                continue;
            }
            self.time.push(time);
            self.side.push(b.side[i]);
            self.protocol.push(b.protocol[i]);
            self.quote.push(quote);
            self.quote_raw.push(b.quote_raw[i]);
            self.token_raw.push(b.token_raw[i]);
            self.token_decimals.push(b.token_decimals[i]);
            self.quote_decimals.push(b.quote_decimals[i]);
            self.line.push(b.line[i]);
            self.op.push(b.op[i]);
            self.trader.push(trader);
            self.market_flags.push(mflags);
            self.pos.push(row_pos);
            self.slot.push(slot);
            if extended {
                let pl = b.pool[i];
                let pool = if pl < 0 {
                    NONE
                } else {
                    ids(pl as usize, keys, &mut addr_ids)
                };
                self.pool.push(pool);
                self.tok_res.push(m.map_or(0, |m| m.token_reserve[i]));
                self.quo_res.push(m.map_or(0, |m| m.quote_reserve[i]));
                self.vt_signed.push(m.map_or(0, |m| {
                    m.virtual_token_reserve_signed.get(i).copied().unwrap_or(0)
                }));
                self.vq_signed.push(m.map_or(0, |m| {
                    m.virtual_quote_reserve_signed.get(i).copied().unwrap_or(0)
                }));
                self.pool_fee
                    .push(m.map_or(f64::NAN.to_bits(), |m| m.pool_fee_bps[i].to_bits()));
                self.route_fee
                    .push(m.map_or(f64::NAN.to_bits(), |m| m.route_fee_bps[i].to_bits()));
            }
            if let Some(o) = &b.order {
                self.order_flags.push(o.flags[i]);
                self.order_tx.push(o.tx_index[i]);
                self.order_event.push(o.event_index[i]);
            }
            n += 1;
        }
        if n > 0 || !skipped.is_empty() {
            self.runs.push(Run { mint, n, skipped });
        }
        Ok(())
    }
}

/// A token's creation found in an hour file: its `create` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Create {
    pub mint: u32,
    pub time: i64,
    pub line: u32,
    /// Signer of the creation (`txSigner`), the token's creator.
    pub creator: Option<u32>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_of_base58_addresses_are_their_bytes() {
        let sol = "So11111111111111111111111111111111111111112";
        let k = Key::of(sol);
        assert!(matches!(k, Key::Bin(_)));
        assert_eq!(k.text(), sol);
        assert_eq!(Key::of("mint-1"), Key::Text("mint-1".into()));
        let mut keys = Keys::default();
        let a = keys.text_id(sol);
        assert_eq!(keys.id(&Key::of(sol)), a);
        assert_eq!(keys.text_id("x"), 1);
    }
}
