//! Token snapshots: the state of every token frozen at fixed ages since its
//! creation (1, 2, 5, 10, 30 min, 1 h, 1 h 30, 2 h, then every 30 min), and
//! at the end of each hour it trades in. Written per sealed hour into
//! `derived/<name>/snap.t2` by `thp2-snapshots fill` ([`build`]), read by
//! `ctx.data.tokenSnapshots` / `creatorHistory` ([`read`]).
//!
//! **Definition** (the reference: `tests/token_snap.rs`, over token reads).
//! A token is tracked from its first `create` row in the stored hours (time
//! `C`, file hour `Hc`, signer = its creator); once retention removes `Hc`,
//! it is no longer (the hours built after have no row of it). Its *sequence* is its trades (a plain
//! `tokenTrades` read: no events) in file hours `>= Hc`, in the order of
//! `tokenTrades(mint, {withOrder: true})`; a trade's *sequence time* is the
//! largest `timeMs` up to it (`ctx.compute`'s rule). The token's quote is
//! the quote of its first trade. After a prefix of the sequence:
//! - buys, sells, distinct buyers and sellers, buy and sell volume (raw),
//!   last trade's and highest-price trade's raw amounts (and its time):
//!   trades in the token's quote only (`otherQuote` counts the others);
//!   price = `quoteAmount / tokenAmount`, trades without tokens skipped;
//! - holders, largest position and the 10 largest: net tokens bought minus
//!   sold per trader, every quote; transfers outside trades are not seen;
//! - creator (signer of the creation): tokens bought, sold, time of the
//!   first sell, every quote;
//! - migration: sequence time of the first pumpswap trade, and of the last
//!   pump.fun trade before it (the curve's last trade);
//! - skipped: rejected operations of the token in its file hours up to the
//!   row's; flags: 1 an hour from `Hc` to the row's file hour is missing
//!   or has a gap, 2 a position went past 2^61 raw tokens (clamped).
//!
//! The snapshot at age `a` is the state before the first trade of sequence
//! time `>= C + a`: it exists once such a trade does (the token lived that
//! long), and is stored in that trade's file hour. Ages with no trade
//! between them have the same state: one row holds them all (`first`,
//! `span`), the reader expands it. The end-of-hour row is the state after
//! the token's last trade of a file hour.
//!
//! State: [`state::Tok`] per token (counters and one position per wallet),
//! carried in memory from hour to hour. A token idle for `idle_hours` is
//! dropped; when it trades again (or after a restart, or when an hour is
//! rebuilt) its state is rebuilt from its own past ([`build::History`]:
//! token reads, as `ctx.data` reads it, applied hour by hour), so no
//! checkpoint is written.
pub mod build;
pub(crate) mod file;
pub mod read;
pub(crate) mod state;

/// File of an hour's snapshots, in `derived/<name>/`.
pub const FILE: &str = "snap.t2";
/// Being written (swept by history2's start, see `thp2::SNAP_BUILDING`).
pub const BUILDING: &str = token_history::thp2::SNAP_BUILDING;
/// The chain of hours the files were built from, in `derived/`.
pub const MANIFEST: &str = "snap-manifest.t2";
/// Version of the definition above: bumped whenever a row changes for the
/// same trades (every file is rebuilt). Also tied to `derived::RULES` (what
/// a read returns).
pub const RULES: u32 = 1;

/// Ages below 2 h, in minutes.
pub const FIXED_MIN: [i64; 8] = [1, 2, 5, 10, 30, 60, 90, 120];
const MIN: i64 = 60_000;
pub(crate) const HOUR: i64 = 3_600_000;

/// Age `k` in ms.
pub fn age_ms(k: u32) -> i64 {
    match FIXED_MIN.get(k as usize) {
        Some(m) => m * MIN,
        None => (120 + 30 * (k as i64 - 7)) * MIN,
    }
}

/// The index of an age in ms, if it is one.
pub fn age_index(ms: i64) -> Option<u32> {
    let k = ages_crossed(ms)?;
    (age_ms(k) == ms).then_some(k)
}

/// The last age `<= ms` (`None` below 1 min).
pub fn ages_crossed(ms: i64) -> Option<u32> {
    let m = ms.div_euclid(MIN);
    if m < 1 {
        return None;
    }
    if m < 150 {
        return Some(FIXED_MIN.iter().filter(|&&f| f <= m).count() as u32 - 1);
    }
    Some(8 + ((m - 150) / 30) as u32)
}

/// Fields of a row, in this order (`state::Tok::row`).
#[allow(non_snake_case)]
pub mod F {
    /// First age + 1, 0 for an end-of-hour row.
    pub const KIND: usize = 0;
    /// Last age - first age.
    pub const SPAN: usize = 1;
    pub const LAST_AGE: usize = 2;
    pub const BUYS: usize = 3;
    pub const SELLS: usize = 4;
    pub const BUYERS: usize = 5;
    pub const SELLERS: usize = 6;
    pub const HOLDERS: usize = 7;
    pub const BUY_QUOTE: usize = 8;
    pub const SELL_QUOTE: usize = 9;
    pub const LAST_QUOTE: usize = 10;
    pub const LAST_TOKEN: usize = 11;
    pub const ATH_QUOTE: usize = 12;
    pub const ATH_TOKEN: usize = 13;
    pub const ATH_AGE: usize = 14;
    pub const TOP1: usize = 15;
    pub const TOP10: usize = 16;
    pub const CREATOR_BOUGHT: usize = 17;
    pub const CREATOR_SOLD: usize = 18;
    pub const CREATOR_FIRST_SELL: usize = 19;
    pub const MIGRATED: usize = 20;
    pub const CURVE_END: usize = 21;
    pub const OTHER_QUOTE: usize = 22;
    pub const SKIPPED: usize = 23;
    pub const FLAGS: usize = 24;
}
pub const NF: usize = 25;

/// One token's rows in one hour's file (tests and tools).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Dumped {
    pub hour: i64,
    pub mint: String,
    pub created: i64,
    pub quote: Option<String>,
    pub quote_decimals: u8,
    pub token_decimals: u8,
    pub rows: Vec<[u64; NF]>,
}

/// Every row of the current files of a store, by hour then token; and each
/// hour's creations `(hour, mint, time, creator)`.
#[allow(clippy::type_complexity)]
pub fn dump(
    dir: &std::path::Path,
) -> anyhow::Result<(Vec<Dumped>, Vec<(i64, String, i64, Option<String>)>)> {
    let store = token_history::thp2::Store::open(dir)?;
    let hours = build::store_hours(&store.db)?;
    let man = file::Manifest::read(dir).unwrap_or_default();
    let valid = build::valid_prefix_deep(dir, &hours, &man).0;
    let (mut out, mut creations) = (Vec::new(), Vec::new());
    for h in &hours[..valid] {
        let f = file::SnapFile::open(&file::path(dir, &h.name))?
            .ok_or_else(|| anyhow::anyhow!("no file for {}", h.name))?;
        for t in build::rows_of(&f)? {
            out.push(Dumped {
                hour: h.hour,
                mint: t.mint.text(),
                created: t.created,
                quote: t.quote.as_ref().map(|k| k.text()),
                quote_decimals: t.quote_decimals,
                token_decimals: t.token_decimals,
                rows: t.rows,
            });
        }
        for c in f.creations()? {
            creations.push((
                h.hour,
                c.mint.text(),
                c.created,
                c.creator.map(|k| k.text()),
            ));
        }
    }
    Ok((out, creations))
}

pub(crate) fn zz(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}
pub(crate) fn unzz(u: u64) -> i64 {
    (u >> 1) as i64 ^ -((u & 1) as i64)
}
/// An optional age as stored (0: none).
pub(crate) fn un_age(u: u64) -> Option<i64> {
    (u != 0).then(|| unzz(u - 1))
}
