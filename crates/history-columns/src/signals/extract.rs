//! What the rules need from one sealed hour: each trade of a plain token
//! read (every token of the hour, `crate::allhours`), compacted, with the
//! reserve test of rule 1 already made (it needs only the trade's row), and
//! each creation with its slot.
use super::rules::JUMP_FACTOR;
use crate::compute::hour::{Fx, Key};
use anyhow::Result;
use funrun_proto::columns::{HourBatch, SIDE_EVENT, market_flags as mf};
use std::collections::HashMap;
use std::hash::{BuildHasher, BuildHasherDefault};

/// No address.
pub const NONE: u32 = u32::MAX;

/// One trade of an hour, as the rules see it.
#[derive(Clone, Copy, Debug)]
pub struct Tr {
    pub mint: u32,
    /// [`NONE`] without trader.
    pub trader: u32,
    pub quote: u32,
    pub slot: u64,
    /// `timeMs` of the trade.
    pub time: i64,
    pub token_raw: u64,
    pub quote_raw: u64,
    pub line: u32,
    pub op: u16,
    /// 0 buy, 1 sell.
    pub side: u8,
    /// 0 pump.fun curve, 1 PumpSwap.
    pub protocol: u8,
    pub market_flags: u16,
    pub token_decimals: u8,
    /// Rule 1: the effective quote reserve of the pool after the trade's
    /// provider line is at least [`JUMP_FACTOR`] times the one before it.
    pub jump: bool,
}

/// A creation (`create` row).
#[derive(Clone, Copy, Debug)]
pub struct Cr {
    pub mint: u32,
    /// Slot of the `create` row (`None`: the row has none).
    pub slot: Option<u64>,
    pub time: i64,
    pub line: u32,
    /// The signer of the creation, [`NONE`] if unknown.
    pub creator: u32,
}

/// Every trade and creation of one sealed hour, addresses interned (32
/// bytes each, a table of ids over them: no text kept).
pub struct Extract {
    /// The hour of the file.
    pub hour: i64,
    pub(crate) names: Vec<Key>,
    table: hashbrown::HashTable<u32>,
    pub trades: Vec<Tr>,
    pub creates: Vec<Cr>,
}

fn hash(k: &Key) -> u64 {
    BuildHasherDefault::<Fx>::default().hash_one(k)
}

/// The effective quote reserve of a trade's pool before and after its
/// provider line (`None` when the row does not give it):
/// - pump.fun curve: the virtual quote reserve (`virtualQuoteReserve`, real
///   SOL included: the curve's constant product uses it), after the line;
///   before = after − the line's quote flow;
/// - PumpSwap pool inverted on-chain (`invertedPool`, SOL as base): the real
///   quote reserve after the line (no virtual part on the SOL side);
///   before = after − flow;
/// - other PumpSwap pools: before = `quoteReserve` − flow +
///   `virtualQuoteReserveSigned` (the virtual part is the value before the
///   trade, `docs/FUNCTIONS.md`), after = before + flow (fees left out).
///
/// Flow: + quote of the line's buys, − quote of its sells (every operation
/// of the line read: the reserves are after the whole line).
pub fn effective_reserves(
    protocol: u8,
    flags: u16,
    quote_reserve: u64,
    virtual_quote: u64,
    virtual_quote_signed: Option<i64>,
    flow: i128,
) -> Option<(i128, i128)> {
    if protocol == 0 {
        if flags & (mf::VIRTUAL_QUOTE_RESERVE | mf::VIRTUAL_RESERVES) == 0 {
            return None;
        }
        let a = virtual_quote as i128;
        return Some((a - flow, a));
    }
    if flags & mf::RESERVES == 0 {
        return None;
    }
    if flags & mf::INVERTED_POOL != 0 {
        let a = quote_reserve as i128;
        return Some((a - flow, a));
    }
    let v = match virtual_quote_signed {
        Some(v) => v as i128,
        None if flags & mf::VIRTUAL_QUOTE_RESERVE != 0 => virtual_quote as i128,
        None => 0,
    };
    let before = quote_reserve as i128 - flow + v;
    Some((before, before + flow))
}

/// Rule 1 on reserves: after ≥ [`JUMP_FACTOR`] × before, before > 0.
pub fn is_jump(before: i128, after: i128) -> bool {
    before > 0 && after >= before * JUMP_FACTOR as i128
}

impl Extract {
    pub(crate) fn new(hour: i64) -> Extract {
        Extract {
            hour,
            names: Vec::new(),
            table: hashbrown::HashTable::new(),
            trades: Vec::new(),
            creates: Vec::new(),
        }
    }

    pub(crate) fn id(&mut self, s: &str) -> u32 {
        let k = Key::of(s);
        let h = hash(&k);
        let names = &self.names;
        if let Some(&i) = self.table.find(h, |&i| names[i as usize] == k) {
            return i;
        }
        let i = self.names.len() as u32;
        self.names.push(k);
        let names = &self.names;
        self.table
            .insert_unique(h, i, |&j| hash(&names[j as usize]));
        i
    }

    /// The address of an id (text).
    pub fn name(&self, id: u32) -> String {
        self.names[id as usize].text()
    }
    /// Addresses interned.
    pub fn names(&self) -> usize {
        self.names.len()
    }
    /// The id of an address, if the hour names it.
    pub fn id_of(&self, s: &str) -> Option<u32> {
        let k = Key::of(s);
        self.table
            .find(hash(&k), |&i| self.names[i as usize] == k)
            .copied()
    }

    /// Bytes held (estimate).
    pub fn bytes(&self) -> u64 {
        (self.trades.capacity() * std::mem::size_of::<Tr>()
            + self.creates.capacity() * std::mem::size_of::<Cr>()
            + self.names.capacity() * std::mem::size_of::<Key>()
            + self.table.capacity() * 5) as u64
    }

    /// Releases spare capacity (kept for its neighbours).
    pub(crate) fn shrink(&mut self) {
        self.trades.shrink_to_fit();
        self.creates.shrink_to_fit();
        self.names.shrink_to_fit();
        let names = &self.names;
        self.table.shrink_to_fit(|&j| hash(&names[j as usize]));
    }

    /// One token's batch of the hour (a plain token read, market columns
    /// with the signed virtual reserves).
    pub(crate) fn batch(&mut self, b: &HourBatch) -> Result<()> {
        let ids: Vec<u32> = b.addresses.iter().map(|a| self.id(a)).collect();
        let at = |i: i32| if i < 0 { NONE } else { ids[i as usize] };
        let m = b.market.as_ref();
        let signed = m.is_some_and(|m| m.virtual_quote_reserve_signed.len() == b.len);
        // Quote flow of each provider line (the reserves are after it).
        let mut flow: HashMap<u32, i128> = HashMap::new();
        for i in 0..b.len {
            if b.side[i] == SIDE_EVENT {
                continue;
            }
            let q = b.quote_raw[i] as i128;
            *flow.entry(b.line[i]).or_default() += if b.side[i] == 0 { q } else { -q };
        }
        for i in 0..b.len {
            if b.side[i] == SIDE_EVENT {
                continue;
            }
            let flags = m.map_or(0, |m| m.flags[i]);
            let reserves = m.and_then(|m| {
                effective_reserves(
                    b.protocol[i],
                    flags,
                    m.quote_reserve[i],
                    m.virtual_quote_reserve[i],
                    signed.then(|| m.virtual_quote_reserve_signed[i]),
                    flow[&b.line[i]],
                )
            });
            let jump = reserves.is_some_and(|(bf, af)| is_jump(bf, af));
            self.trades.push(Tr {
                mint: ids[b.mint[i] as usize],
                trader: at(b.trader[i]),
                quote: ids[b.quote_mint[i] as usize],
                slot: b.slot[i] as u64,
                time: b.time_ms[i] as i64,
                token_raw: b.token_raw[i],
                quote_raw: b.quote_raw[i],
                line: b.line[i],
                op: b.op[i],
                side: b.side[i],
                protocol: b.protocol[i],
                market_flags: flags,
                token_decimals: b.token_decimals[i],
                jump,
            });
        }
        Ok(())
    }

    pub(crate) fn create(
        &mut self,
        mint: &str,
        slot: Option<i64>,
        time: i64,
        line: u64,
        signer: Option<&str>,
    ) {
        let mint = self.id(mint);
        let creator = signer.map_or(NONE, |s| self.id(s));
        self.creates.push(Cr {
            mint,
            slot: slot.and_then(|s| u64::try_from(s).ok()),
            time,
            line: line as u32,
            creator,
        });
    }
}
