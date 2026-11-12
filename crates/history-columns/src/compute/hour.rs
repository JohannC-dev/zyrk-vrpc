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
    /// Keys appended in order without a lookup (the dictionary of a derived
    /// file, already unique): `get` then answers only after [`Keys::index`].
    pub fn push_unique(&mut self, k: Key) -> u32 {
        let i = self.list.len() as u32;
        self.list.push(k);
        i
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
        let bits = funrun_proto::compute::MARKET_FLAG_BITS as u16;
        let mut quote_ids = vec![NONE; b.addresses.len()];
        let ids = |a: usize, keys: &mut Keys, memo: &mut Vec<u32>| -> u32 {
            if memo[a] == NONE {
                memo[a] = keys.text_id(&b.addresses[a]);
            }
            memo[a]
        };
        let mut trader_ids = vec![NONE; b.addresses.len()];
        let mut n = 0u32;
        for i in 0..b.len {
            if b.side[i] > 1 {
                continue;
            }
            let t = b.time_ms[i];
            anyhow::ensure!(
                t.is_finite() && t.fract() == 0.0 && t.abs() < 9.0e15,
                "trade time {t}"
            );
            self.time.push(t as i64);
            self.side.push(b.side[i]);
            self.protocol.push(b.protocol[i]);
            self.quote
                .push(ids(b.quote_mint[i] as usize, keys, &mut quote_ids));
            self.quote_raw.push(b.quote_raw[i]);
            self.token_raw.push(b.token_raw[i]);
            self.token_decimals.push(b.token_decimals[i]);
            self.quote_decimals.push(b.quote_decimals[i]);
            self.line.push(b.line[i]);
            self.op.push(b.op[i]);
            let tr = b.trader[i];
            self.trader.push(if tr < 0 {
                NONE
            } else {
                ids(tr as usize, keys, &mut trader_ids)
            });
            self.market_flags
                .push(b.market.as_ref().map_or(0, |m| m.flags[i] & bits));
            self.pos.push(pos(b.line[i]).unwrap_or(NONE));
            let slot = b.slot[i];
            self.slot.push(if slot.is_finite() && slot >= 0.0 {
                slot as u64
            } else {
                0
            });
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

/// Removes, for tokens whose trades span several blocks, the trades whose
/// `(line, op)` an earlier block already holds (a token read keeps the last
/// one read, after sorting the hour: same rows). Pieces are in block order.
/// Answers the trades removed.
pub(crate) fn dedup_blocks(pieces: &mut [Piece]) -> u64 {
    // Mints with runs in more than one piece.
    let mut seen: FxMap<u32, u32> = FxMap::default();
    let mut multi: FxSet<u32> = FxSet::default();
    for (p, piece) in pieces.iter().enumerate() {
        for r in &piece.runs {
            match seen.get(&r.mint) {
                Some(&q) if q != p as u32 => {
                    multi.insert(r.mint);
                }
                None => {
                    seen.insert(r.mint, p as u32);
                }
                _ => {}
            }
        }
    }
    if multi.is_empty() {
        return 0;
    }
    // Last place of each (mint, line, op).
    let mut last: FxMap<(u32, u32, u16), (u32, u32)> = FxMap::default();
    for (p, piece) in pieces.iter().enumerate() {
        let mut at = 0usize;
        for r in &piece.runs {
            if multi.contains(&r.mint) {
                for i in at..at + r.n as usize {
                    last.insert((r.mint, piece.line[i], piece.op[i]), (p as u32, i as u32));
                }
            }
            at += r.n as usize;
        }
    }
    let mut removed = 0u64;
    for (p, piece) in pieces.iter_mut().enumerate() {
        let mut keep = vec![true; piece.len()];
        let mut any = false;
        let mut at = 0usize;
        for r in &piece.runs {
            if multi.contains(&r.mint) {
                for (i, k) in keep.iter_mut().enumerate().skip(at).take(r.n as usize) {
                    if last[&(r.mint, piece.line[i], piece.op[i])] != (p as u32, i as u32) {
                        *k = false;
                        any = true;
                    }
                }
            }
            at += r.n as usize;
        }
        if !any {
            continue;
        }
        let old = std::mem::replace(piece, Piece::new(piece.block));
        let mut at = 0usize;
        for r in old.runs {
            let mut n = 0u32;
            for i in at..at + r.n as usize {
                if !keep[i] {
                    removed += 1;
                    continue;
                }
                piece.time.push(old.time[i]);
                piece.side.push(old.side[i]);
                piece.protocol.push(old.protocol[i]);
                piece.quote.push(old.quote[i]);
                piece.quote_raw.push(old.quote_raw[i]);
                piece.token_raw.push(old.token_raw[i]);
                piece.token_decimals.push(old.token_decimals[i]);
                piece.quote_decimals.push(old.quote_decimals[i]);
                piece.line.push(old.line[i]);
                piece.op.push(old.op[i]);
                piece.trader.push(old.trader[i]);
                piece.market_flags.push(old.market_flags[i]);
                piece.pos.push(old.pos[i]);
                piece.slot.push(old.slot[i]);
                if !old.order_flags.is_empty() {
                    piece.order_flags.push(old.order_flags[i]);
                    piece.order_tx.push(old.order_tx[i]);
                    piece.order_event.push(old.order_event[i]);
                }
                n += 1;
            }
            at += r.n as usize;
            if n > 0 || !r.skipped.is_empty() {
                piece.runs.push(Run {
                    mint: r.mint,
                    n,
                    skipped: r.skipped,
                });
            }
        }
    }
    removed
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

    #[test]
    fn duplicates_across_blocks_keep_the_last_block() {
        let piece = |block: u32, lines: &[u32]| {
            let mut p = Piece::new(block);
            for &l in lines {
                p.time.push(l as i64);
                p.side.push(0);
                p.protocol.push(0);
                p.quote.push(0);
                p.quote_raw.push(l as u64);
                p.token_raw.push(1);
                p.token_decimals.push(6);
                p.quote_decimals.push(9);
                p.line.push(l);
                p.op.push(0);
                p.trader.push(NONE);
                p.market_flags.push(0);
                p.pos.push(l);
                p.slot.push(l as u64);
            }
            p.runs.push(Run {
                mint: 7,
                n: lines.len() as u32,
                skipped: vec![],
            });
            p
        };
        let mut v = vec![piece(0, &[1, 2, 3]), piece(1, &[3, 4])];
        assert_eq!(dedup_blocks(&mut v), 1);
        assert_eq!(v[0].line, [1, 2]);
        assert_eq!(v[0].runs[0].n, 2);
        assert_eq!(v[1].line, [3, 4]);
    }
}
