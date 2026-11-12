//! Opt-in timers for `examples/wallet_cost.rs` (feature `profile`). Without the
//! feature every call compiles to nothing.
#[cfg(feature = "profile")]
mod on {
    use std::sync::atomic::{AtomicU64, Ordering};
    pub const NAMES: [&str; 14] = [
        "read_plan(coverage,postings,ready)",
        "reload_hours",
        "sealed_plan(sqlite)",
        "open_files+recheck",
        "pread",
        "zstd",
        "project(packed2)",
        "words(dictionary)",
        "select(rows,ops,push)",
        "finish(batch)",
        "blocks(count)",
        "flat frames(count)",
        "projected frames(count)",
        "flat rows via Row(count)",
    ];
    pub static NS: [AtomicU64; 14] = [const { AtomicU64::new(0) }; 14];
    pub static ROWS: AtomicU64 = AtomicU64::new(0);
    /// SQL statements run by the reader's connections (`trace`).
    pub static SQL: AtomicU64 = AtomicU64::new(0);
    /// Sealed hours read (`sealed::hour` calls).
    pub static HOURS: AtomicU64 = AtomicU64::new(0);
    pub fn sql(_: &str) {
        SQL.fetch_add(1, Ordering::Relaxed);
    }
    pub fn hour() {
        HOURS.fetch_add(1, Ordering::Relaxed);
    }
    /// Read transactions of the plan (and of its block locations): count,
    /// total and longest.
    pub static TXS: AtomicU64 = AtomicU64::new(0);
    pub static TX_NS: AtomicU64 = AtomicU64::new(0);
    pub static TX_MAX_NS: AtomicU64 = AtomicU64::new(0);
    pub fn tx(t: std::time::Instant) {
        let ns = t.elapsed().as_nanos() as u64;
        TXS.fetch_add(1, Ordering::Relaxed);
        TX_NS.fetch_add(ns, Ordering::Relaxed);
        TX_MAX_NS.fetch_max(ns, Ordering::Relaxed);
    }
    /// Wallet hours skipped through the day's wallet index.
    pub static DAY_SKIPS: AtomicU64 = AtomicU64::new(0);
    pub fn day_skip() {
        DAY_SKIPS.fetch_add(1, Ordering::Relaxed);
    }
    pub fn add(i: usize, t: std::time::Instant) {
        NS[i].fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }
    /// Adds `n` to counter `i` (a `(count)` entry of `NAMES`).
    pub fn bump(i: usize, n: u64) {
        NS[i].fetch_add(n, Ordering::Relaxed);
    }
    pub fn count(blocks: u64, rows: u64) {
        NS[10].fetch_add(blocks, Ordering::Relaxed);
        ROWS.fetch_add(rows, Ordering::Relaxed);
    }
    pub fn take() -> Vec<(&'static str, u64)> {
        let mut v: Vec<_> = NAMES
            .iter()
            .zip(&NS)
            .map(|(n, a)| (*n, a.swap(0, Ordering::Relaxed)))
            .collect();
        v.push(("rows decoded(count)", ROWS.swap(0, Ordering::Relaxed)));
        v.push(("sql statements(count)", SQL.swap(0, Ordering::Relaxed)));
        v.push(("sealed hours(count)", HOURS.swap(0, Ordering::Relaxed)));
        v.push(("plan txs(count)", TXS.swap(0, Ordering::Relaxed)));
        v.push(("plan txs(ns)", TX_NS.swap(0, Ordering::Relaxed)));
        v.push(("longest plan tx(ns)", TX_MAX_NS.swap(0, Ordering::Relaxed)));
        v.push((
            "hours skipped by day index(count)",
            DAY_SKIPS.swap(0, Ordering::Relaxed),
        ));
        v
    }
}
#[cfg(feature = "profile")]
pub use on::{add, bump, count, day_skip, hour, sql, take, tx};

#[cfg(not(feature = "profile"))]
#[inline(always)]
pub fn add(_: usize, _: std::time::Instant) {}
#[cfg(not(feature = "profile"))]
#[inline(always)]
pub fn bump(_: usize, _: u64) {}
#[cfg(not(feature = "profile"))]
#[inline(always)]
pub fn count(_: u64, _: u64) {}
#[cfg(not(feature = "profile"))]
#[inline(always)]
pub fn hour() {}
#[cfg(not(feature = "profile"))]
#[inline(always)]
pub fn day_skip() {}
#[cfg(not(feature = "profile"))]
#[inline(always)]
pub fn tx(_: std::time::Instant) {}

/// Times a read transaction ([`tx`]) until dropped.
pub struct TxTimer(#[allow(dead_code)] std::time::Instant);
impl TxTimer {
    #[inline(always)]
    pub fn start() -> Self {
        TxTimer(std::time::Instant::now())
    }
}
impl Drop for TxTimer {
    #[inline(always)]
    fn drop(&mut self) {
        tx(self.0);
    }
}
#[cfg(not(feature = "profile"))]
pub fn take() -> Vec<(&'static str, u64)> {
    Vec::new()
}

/// What `sealed::read` does to one decompressed frame, without the batch:
/// projection on `ROW_SPEC`, dictionary words, `Row` and its operations.
/// Returns the number of normalized operations seen. For layout prototypes.
pub fn decode_cost(
    raw: &[u8],
    positions: Option<&[u32]>,
    store: &token_history::thp2::Store,
    external: &mut std::collections::HashMap<u32, String>,
) -> anyhow::Result<usize> {
    use anyhow::Context;
    use std::borrow::Cow;
    use token_history::packed2::{self, WordRef};
    let p = packed2::project(raw, positions, &crate::row::ROW_SPEC)?;
    let mut ids = Vec::new();
    for item in p.rows.iter().flatten() {
        crate::row::words(item, &mut ids);
    }
    ids.sort_unstable();
    ids.dedup();
    for &id in &ids {
        if let WordRef::External(e) = p.word(id)?
            && let std::collections::hash_map::Entry::Vacant(v) = external.entry(e)
        {
            v.insert(store.address(e)?);
        }
    }
    let mut table: std::collections::HashMap<u32, Cow<str>> = Default::default();
    for id in ids {
        let text = match p.word(id)? {
            WordRef::Text(s) => Cow::Borrowed(s),
            WordRef::Base58(b) => Cow::Owned(bs58::encode(b).into_string()),
            WordRef::External(e) => Cow::Borrowed(external[&e].as_str()),
        };
        table.insert(id, text);
    }
    let word = |id: u32| -> anyhow::Result<&str> {
        table
            .get(&id)
            .map(|s| s.as_ref())
            .context("dictionary word")
    };
    let mut n = 0;
    for item in p.rows.iter().flatten() {
        let row = crate::row::from_item(item, &word)?;
        let mut ops = Vec::new();
        let _ = row.ops(&mut ops);
        n += ops.len();
    }
    Ok(n)
}

/// The decoders of `sealed::read` alone on one decompressed frame, every
/// row asked for (`examples/flat_cost.rs`): `packed2::project` on the read's
/// spec (its row count), the flat decoder (`None`: left to the projection),
/// and a parse of every byte with `Reader::skip`'s checks.
pub fn project_rows(raw: &[u8], market: bool) -> anyhow::Result<usize> {
    let p = token_history::packed2::project(raw, None, crate::row::row_spec(market))?;
    Ok(p.rows.len())
}
pub fn flat_decode(raw: &[u8], market: bool) -> Option<usize> {
    crate::flat::Flat::decode(raw, None, market).map(|f| f.used().len())
}
pub fn flat_skip(raw: &[u8]) -> bool {
    crate::flat::skip_frame(raw)
}
/// The two decoders on one frame with rows `positions` asked for (`None`:
/// every row), for tests of their memory: `packed2::project` (rows
/// projected), the flat decoder (`None`: left to the projection).
pub fn project_positions(
    raw: &[u8],
    positions: Option<&[u32]>,
    market: bool,
) -> anyhow::Result<usize> {
    let p = token_history::packed2::project(raw, positions, crate::row::row_spec(market))?;
    Ok(p.rows.iter().flatten().count())
}
pub fn flat_positions(raw: &[u8], positions: Option<&[u32]>, market: bool) -> Option<usize> {
    crate::flat::Flat::decode(raw, positions, market).map(|f| f.used().len())
}
