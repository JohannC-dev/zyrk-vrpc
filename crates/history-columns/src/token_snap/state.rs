//! The state of each token since its creation, carried from hour to hour,
//! and the snapshot rows it gives (`super` for the definition).
use super::{F, NF, ages_crossed};
use crate::compute::hour::{Fx, FxMap, Key, NONE, Seq};
use crate::flat::decimal_f64;
use std::hash::BuildHasherDefault;

/// One trade of a token's sequence, ids of the tracker's dictionaries.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Tr {
    pub seq: Seq,
    pub time: i64,
    pub side: u8,
    pub protocol: u8,
    /// Quote mint (tracker id).
    pub quote: u32,
    pub quote_raw: u64,
    pub token_raw: u64,
    pub quote_decimals: u8,
    pub token_decimals: u8,
    /// Trader (tracker id), [`NONE`] without one.
    pub trader: u32,
}

/// A balance change of one wallet outside the token's trades: an SPL
/// transfer (`delta` < 0 sender, > 0 receiver) or a burn (< 0), raw units.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Delta {
    pub seq: Seq,
    pub time: i64,
    /// Wallet (tracker id).
    pub wallet: u32,
    pub delta: i64,
}

/// Decimals assumed for a token before its first trade gives them (pump.fun
/// and Meteora DBC mints have 6): its transfers before its first buy.
pub(crate) const DEFAULT_TOKEN_DECIMALS: u8 = 6;

/// A wallet's net position from its trades in one token: tokens bought
/// minus sold (raw, every quote) times 4, plus 1 when it bought in the
/// token's quote and 2 when it sold in it. Two `u32` (not an `i64`): a
/// position costs 12 bytes in its table, not 16.
#[derive(Clone, Copy, Default)]
struct Hold([u32; 2]);
/// Largest position kept exactly (2^61 - 1).
const NET_MAX: i64 = (1 << 61) - 1;
impl Hold {
    fn get(self) -> i64 {
        ((self.0[1] as u64) << 32 | self.0[0] as u64) as i64
    }
    fn set(&mut self, v: i64) {
        self.0 = [v as u64 as u32, ((v as u64) >> 32) as u32];
    }
    fn net(self) -> i64 {
        self.get() >> 2
    }
    fn seen(self) -> u8 {
        (self.get() & 3) as u8
    }
}

/// Addresses to dense ids (wallets, quotes), compacted from time to time.
/// Each address is held once (in `list`): the table maps its hash to its
/// first id, `next` chains the ids of one hash (~60 bytes an address, not
/// ~100 with the address in the table too).
#[derive(Default)]
pub(crate) struct Interner {
    map: FxMap<u64, u32>,
    next: Vec<u32>,
    pub list: Vec<Key>,
}
impl Interner {
    fn hash(k: &Key) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut h = Fx::default();
        k.hash(&mut h);
        h.finish()
    }
    pub fn id(&mut self, k: &Key) -> u32 {
        let new = self.list.len() as u32;
        match self.map.entry(Self::hash(k)) {
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(new);
            }
            std::collections::hash_map::Entry::Occupied(e) => {
                let mut i = *e.get();
                loop {
                    if self.list[i as usize] == *k {
                        return i;
                    }
                    match self.next[i as usize] {
                        NONE => break,
                        n => i = n,
                    }
                }
                self.next[i as usize] = new;
            }
        }
        self.list.push(k.clone());
        self.next.push(NONE);
        new
    }
    pub fn len(&self) -> usize {
        self.list.len()
    }
    pub fn bytes(&self) -> u64 {
        use crate::compute::eval::{table_bytes, vec_bytes};
        vec_bytes(&self.list) + vec_bytes(&self.next) + table_bytes(self.map.capacity(), 12)
    }
}

/// A token's state after a prefix of its sequence.
pub(crate) struct Tok {
    pub mint: Key,
    /// Creation (`create` row): time, file hour, signer (tracker id).
    pub created: i64,
    pub created_hour: i64,
    pub creator: u32,
    /// The token's quote: that of its first trade (tracker id), [`NONE`]
    /// before it.
    pub quote: u32,
    pub quote_decimals: u8,
    pub token_decimals: u8,
    /// Sequence time so far (`i64::MIN`: no trade yet).
    pub eff: i64,
    /// Next age not crossed yet (index in [`age_ms`]).
    pub next: u32,
    /// Last file hour with a trade of the token.
    pub last_hour: i64,
    pub buys: u64,
    pub sells: u64,
    pub buyers: u64,
    pub sellers: u64,
    pub buy_quote: u64,
    pub sell_quote: u64,
    pub last_quote: u64,
    pub last_token: u64,
    pub ath_quote: u64,
    pub ath_token: u64,
    pub ath_price: f64,
    pub ath_time: Option<i64>,
    pub last_time: Option<i64>,
    pub creator_bought: u64,
    pub creator_sold: u64,
    pub creator_first_sell: Option<i64>,
    pub migrated: Option<i64>,
    /// Sequence time of the last pump.fun trade (the curve's last trade
    /// once migrated).
    pub last_curve: Option<i64>,
    pub curve_end: Option<i64>,
    pub other_quote: u64,
    pub skipped: u64,
    /// A position went past 2^61 (never seen; clamped).
    pub overflow: bool,
    holds: FxMap<u32, Hold>,
    /// Wallets (tracker ids) never counted as holders: protocol authorities
    /// and the token's pools. Their positions are kept (buyers, sellers and
    /// creator figures count them), [`Tok::row`] leaves them out.
    excluded: Vec<u32>,
}

/// `Some(age)` as a row stores it: 0 none, else zigzag + 1.
pub(crate) fn opt_age(t: Option<i64>, created: i64) -> u64 {
    t.map_or(0, |t| super::zz(t - created) + 1)
}

impl Tok {
    pub fn new(mint: Key, created: i64, created_hour: i64, creator: u32) -> Tok {
        Tok {
            mint,
            created,
            created_hour,
            creator,
            quote: NONE,
            quote_decimals: 0,
            token_decimals: DEFAULT_TOKEN_DECIMALS,
            eff: i64::MIN,
            next: 0,
            last_hour: created_hour,
            buys: 0,
            sells: 0,
            buyers: 0,
            sellers: 0,
            buy_quote: 0,
            sell_quote: 0,
            last_quote: 0,
            last_token: 0,
            ath_quote: 0,
            ath_token: 0,
            ath_price: f64::NAN,
            ath_time: None,
            last_time: None,
            creator_bought: 0,
            creator_sold: 0,
            creator_first_sell: None,
            migrated: None,
            last_curve: None,
            curve_end: None,
            other_quote: 0,
            skipped: 0,
            overflow: false,
            holds: FxMap::with_hasher(BuildHasherDefault::<Fx>::default()),
            excluded: Vec::new(),
        }
    }

    /// Never counts wallet `id` as a holder (see `excluded`).
    pub fn exclude(&mut self, id: u32) {
        if id != NONE && !self.excluded.contains(&id) {
            self.excluded.push(id);
        }
    }

    /// New wallet ids (a compacted dictionary).
    pub fn remap_wallets(&mut self, mut f: impl FnMut(u32) -> u32) {
        let old = std::mem::take(&mut self.holds);
        self.holds.reserve(old.len());
        for (k, v) in old {
            self.holds.insert(f(k), v);
        }
        for id in &mut self.excluded {
            *id = f(*id);
        }
    }

    /// Ids of the wallets with a position, then of the wallets excluded.
    pub fn wallet_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.holds
            .keys()
            .copied()
            .chain(self.excluded.iter().copied())
    }

    /// Wallets with a position (memory).
    pub fn wallets(&self) -> usize {
        self.holds.len()
    }
    pub fn bytes(&self) -> u64 {
        crate::compute::eval::table_bytes(self.holds.capacity(), 12)
            + crate::compute::eval::vec_bytes(&self.excluded)
            + std::mem::size_of::<Tok>() as u64
    }

    /// Applies the next trade of the sequence. Ages crossed by it (their
    /// state is the one before it) are given to `crossed` as
    /// `(first, last)` indexes first.
    pub fn apply(&mut self, t: &Tr, mut crossed: impl FnMut(&Tok, u32, u32)) {
        let eff = self.eff.max(t.time);
        if let Some(last) = ages_crossed(eff - self.created)
            && last >= self.next
        {
            crossed(self, self.next, last);
            self.next = last + 1;
        }
        self.eff = eff;
        self.last_time = Some(eff);
        if self.quote == NONE {
            self.quote = t.quote;
            self.quote_decimals = t.quote_decimals;
            self.token_decimals = t.token_decimals;
        }
        let buy = t.side == 0;
        // Positions: every quote.
        if t.trader != NONE {
            let h = self.holds.entry(t.trader).or_default();
            let amount = i64::try_from(t.token_raw).unwrap_or(i64::MAX);
            let net = if buy {
                h.net().checked_add(amount)
            } else {
                h.net().checked_sub(amount)
            }
            .filter(|n| n.abs() <= NET_MAX)
            .unwrap_or_else(|| {
                self.overflow = true;
                if buy { NET_MAX } else { -NET_MAX }
            });
            let mut seen = h.seen();
            if t.quote == self.quote {
                let bit = if buy { 1 } else { 2 };
                if seen & bit == 0 {
                    seen |= bit;
                    if buy {
                        self.buyers += 1;
                    } else {
                        self.sellers += 1;
                    }
                }
            }
            h.set(net << 2 | seen as i64);
            if t.trader == self.creator {
                if buy {
                    self.creator_bought = self.creator_bought.saturating_add(t.token_raw);
                } else {
                    self.creator_sold = self.creator_sold.saturating_add(t.token_raw);
                    self.creator_first_sell.get_or_insert(eff);
                }
            }
        }
        // Post-curve AMM pools: 1 PumpSwap, 3 Meteora DAMM v2;
        // bonding curves: 0 Pump.fun, 2 Meteora DBC.
        if matches!(t.protocol, 1 | 3) {
            if self.migrated.is_none() {
                self.migrated = Some(eff);
                self.curve_end = self.last_curve;
            }
        } else {
            self.last_curve = Some(eff);
        }
        if t.quote != self.quote {
            self.other_quote += 1;
            return;
        }
        if buy {
            self.buys += 1;
            self.buy_quote = self.buy_quote.saturating_add(t.quote_raw);
        } else {
            self.sells += 1;
            self.sell_quote = self.sell_quote.saturating_add(t.quote_raw);
        }
        if t.token_raw > 0 {
            self.last_quote = t.quote_raw;
            self.last_token = t.token_raw;
            let p = decimal_f64(t.quote_raw as i128, t.quote_decimals as u32)
                / decimal_f64(t.token_raw as i128, t.token_decimals as u32);
            // The first trade at the highest price (NaN never wins).
            if self.ath_time.is_none() || p > self.ath_price {
                self.ath_price = p;
                self.ath_quote = t.quote_raw;
                self.ath_token = t.token_raw;
                self.ath_time = Some(eff);
            }
        }
    }

    /// Applies a balance change outside the trades ([`Delta`]): positions
    /// only (no trade count, price or buyer). Ages crossed are given to
    /// `crossed` first, as [`Tok::apply`] does.
    pub fn apply_delta(&mut self, d: &Delta, mut crossed: impl FnMut(&Tok, u32, u32)) {
        if d.wallet == NONE || d.delta == 0 {
            return;
        }
        let eff = self.eff.max(d.time);
        if let Some(last) = ages_crossed(eff - self.created)
            && last >= self.next
        {
            crossed(self, self.next, last);
            self.next = last + 1;
        }
        self.eff = eff;
        let h = self.holds.entry(d.wallet).or_default();
        let net = h
            .net()
            .checked_add(d.delta)
            .filter(|n| n.abs() <= NET_MAX)
            .unwrap_or_else(|| {
                self.overflow = true;
                if d.delta >= 0 { NET_MAX } else { -NET_MAX }
            });
        h.set(net << 2 | h.seen() as i64);
    }

    /// The row of the current state: `first..=last` ages (`first` =
    /// `u32::MAX`: the end of an hour). `missing`: an hour of the token's
    /// life is not covered.
    pub fn row(&self, first: u32, last: u32, missing: bool, scratch: &mut Vec<i64>) -> [u64; NF] {
        scratch.clear();
        let excluded = &self.excluded;
        scratch.extend(
            self.holds
                .iter()
                .filter(|(k, _)| !excluded.contains(k))
                .map(|(_, h)| h.net())
                .filter(|&n| n > 0),
        );
        let holders = scratch.len() as u64;
        let (top1, top10) = top(scratch);
        let mut r = [0u64; NF];
        let c = self.created;
        r[F::KIND] = if first == u32::MAX {
            0
        } else {
            first as u64 + 1
        };
        r[F::SPAN] = if first == u32::MAX {
            0
        } else {
            (last - first) as u64
        };
        r[F::LAST_AGE] = opt_age(self.last_time, c);
        r[F::BUYS] = self.buys;
        r[F::SELLS] = self.sells;
        r[F::BUYERS] = self.buyers;
        r[F::SELLERS] = self.sellers;
        r[F::HOLDERS] = holders;
        r[F::BUY_QUOTE] = self.buy_quote;
        r[F::SELL_QUOTE] = self.sell_quote;
        r[F::LAST_QUOTE] = self.last_quote;
        r[F::LAST_TOKEN] = self.last_token;
        r[F::ATH_QUOTE] = self.ath_quote;
        r[F::ATH_TOKEN] = self.ath_token;
        r[F::ATH_AGE] = opt_age(self.ath_time, c);
        r[F::TOP1] = top1;
        r[F::TOP10] = top10;
        r[F::CREATOR_BOUGHT] = self.creator_bought;
        r[F::CREATOR_SOLD] = self.creator_sold;
        r[F::CREATOR_FIRST_SELL] = opt_age(self.creator_first_sell, c);
        r[F::MIGRATED] = opt_age(self.migrated, c);
        r[F::CURVE_END] = opt_age(self.curve_end, c);
        r[F::OTHER_QUOTE] = self.other_quote;
        r[F::SKIPPED] = self.skipped;
        r[F::FLAGS] = (missing as u64) | ((self.overflow as u64) << 1);
        r
    }
}

/// The largest positive position and the sum of the 10 largest (`v`
/// reordered).
pub(crate) fn top(v: &mut [i64]) -> (u64, u64) {
    if v.is_empty() {
        return (0, 0);
    }
    let n = v.len();
    if n > 10 {
        v.select_nth_unstable_by(n - 10, |a, b| a.cmp(b));
    }
    let tail = &v[n.saturating_sub(10)..];
    let top1 = *tail.iter().max().unwrap() as u64;
    let sum: u128 = tail.iter().map(|&x| x as u128).sum();
    (top1, sum.min(u64::MAX as u128) as u64)
}

#[cfg(test)]
mod tests {
    use super::super::age_ms;
    use super::*;

    #[test]
    fn ages_and_crossings() {
        assert_eq!(age_ms(0), 60_000);
        assert_eq!(age_ms(7), 7_200_000);
        assert_eq!(age_ms(8), 9_000_000);
        assert_eq!(ages_crossed(59_999), None);
        assert_eq!(ages_crossed(60_000), Some(0));
        assert_eq!(ages_crossed(299_999), Some(1));
        assert_eq!(ages_crossed(7_200_000), Some(7));
        assert_eq!(ages_crossed(8_999_999), Some(7));
        assert_eq!(ages_crossed(9_000_000), Some(8));
        for k in 0..400 {
            assert_eq!(ages_crossed(age_ms(k)), Some(k));
            assert_eq!(ages_crossed(age_ms(k) - 1), k.checked_sub(1));
        }
    }

    #[test]
    fn top_holders() {
        let mut v: Vec<i64> = (1..=15).collect();
        assert_eq!(top(&mut v), (15, (6..=15).sum::<i64>() as u64));
        assert_eq!(top(&mut []), (0, 0));
        let mut v = vec![3, 1];
        assert_eq!(top(&mut v), (3, 4));
    }

    /// Meteora DBC (2) trades are curve trades; the first DAMM v2 (3)
    /// trade migrates the token, its curve ending at the last DBC trade.
    #[test]
    fn meteora_damm_v2_trades_migrate() {
        let mut tok = Tok::new(Key::Text("m".into()), 0, 0, NONE);
        let tr = |time, protocol| Tr {
            seq: (0, 0),
            time,
            side: 0,
            protocol,
            quote: 0,
            quote_raw: 1,
            token_raw: 1,
            quote_decimals: 9,
            token_decimals: 6,
            trader: 1,
        };
        tok.apply(&tr(10, 2), |_, _, _| {});
        tok.apply(&tr(20, 2), |_, _, _| {});
        assert_eq!((tok.migrated, tok.last_curve), (None, Some(20)));
        tok.apply(&tr(30, 3), |_, _, _| {});
        tok.apply(&tr(40, 3), |_, _, _| {});
        assert_eq!((tok.migrated, tok.curve_end), (Some(30), Some(20)));
        assert_eq!(tok.last_curve, Some(20));
    }
}
