//! What a sealed hour gives `volumeSearch` and `tokenTotals`, in one small
//! file per hour: `derived/<name>/summary.t2`, written with the hour's
//! pre-decoded columns by `thp2-derived fill` (history-columns), read here by
//! `serve::query` (HTTP, functions routes and `ctx.data` alike).
//!
//! It holds:
//! - for every token row of the hour (`hod` of the hour, not the whole-day
//!   rows of index version 0): the token's minute volumes per quote mint
//!   (trades, buy and sell quote amounts, summed over its pools) and its
//!   operations that could not be read (`skipped_ops`), **copied from the
//!   row's curves** as stored in the index: what a search adds from the row,
//!   exactly, without its pools, prices and token amounts;
//! - the mints with a `create` row in the hour's blocks (any `create` row
//!   of the mint, as `/totals` looks for one).
//!
//! A search reads the summary of an hour instead of the hour's token rows
//! (a B-tree lookup and a zstd frame per token); `/totals` skips the blocks
//! of an hour whose summary has no creation of the token. Same results: the
//! summary is the rows' content. It is used only when current: written for
//! the hour's revision and content hash (`hours.content_hash`), both checked
//! at each read; anything else (missing, stale, corrupt) and the hour's rows
//! and blocks are read as before. Writers remove `derived/<name>/` with the
//! hour's rows.
//!
//! Layout: `"THDS" | version u32 | hour i64 | revision [32] | has seal u32 |
//! seal [32] | creations length u32 | tokens length u32 | CRC32 of the head
//! and creations | zstd(creations) | zstd(tokens) | CRC32 of everything
//! before`: `/totals` reads the head and the creations alone (a few hundred
//! bytes). Creations (LEB128): count, keys. Tokens: count; each: key,
//! skipped, quotes count; each quote: key, scale, minutes count; each minute:
//! delta, buys, sells, buy and sell quote amounts at the scale. Keys are 32
//! bytes for base58 addresses, else their text (`history::address_key`),
//! length-prefixed.
use crate::history::{AGG_SCALE, Cursor, Curves, address_key};
use crate::packed2::uint;
use crate::thp2::{DERIVED_DIR, HourRow, Store, TokenLayout, hour_row, rename_durable};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub const FILE: &str = "summary.t2";
/// A summary being written (renamed into place once synced).
pub const BUILDING: &str = "summary.t2.building";
const MAGIC: &[u8; 4] = b"THDS";
pub const VERSION: u32 = 1;
const HEAD: usize = 4 + 4 + 8 + 32 + 4 + 32 + 4 + 4 + 4;

/// The hour's content hash (`hours.content_hash`; `None` without the
/// column, or NULL).
pub type Content = Option<[u8; 32]>;

pub fn content_hash(db: &Connection, hour: i64) -> Result<Content> {
    let has: bool = db
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('hours') WHERE name='content_hash')",
        )?
        .query_row([], |r| r.get(0))?;
    if !has {
        return Ok(None);
    }
    let v: Option<Option<Vec<u8>>> = db
        .prepare_cached("SELECT content_hash FROM hours WHERE hour=?1")?
        .query_row([hour], |r| r.get(0))
        .optional()?;
    Ok(v.flatten()
        .and_then(|b| <[u8; 32]>::try_from(b.as_slice()).ok()))
}

pub fn path(dir: &Path, name: &str) -> PathBuf {
    dir.join(DERIVED_DIR).join(name).join(FILE)
}

/// One minute of one quote: trades and quote amounts at `AGG_SCALE`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Minute {
    pub minute: u32,
    pub buys: u64,
    pub sells: u64,
    pub buy_quote: i128,
    pub sell_quote: i128,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Token {
    /// `history::address_key` of the mint.
    pub key: Vec<u8>,
    /// `Curves::skipped_ops` of the row.
    pub skipped: u64,
    /// Per quote mint (its key), minutes in order.
    pub quotes: Vec<(Vec<u8>, Vec<Minute>)>,
}

/// The summary of a sealed hour.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Summary {
    pub hour: i64,
    pub revision: [u8; 32],
    pub seal: Content,
    /// Keys of the mints with a `create` row in the hour's blocks.
    pub creates: BTreeSet<Vec<u8>>,
    pub tokens: Vec<Token>,
}

/// The minutes of a row's curves per quote: its series summed over pools.
pub fn token_of(key: Vec<u8>, c: &Curves) -> Token {
    let mut by: BTreeMap<Vec<u8>, BTreeMap<u32, Minute>> = BTreeMap::new();
    for ((_, q), s) in &c.series {
        let e = by.entry(address_key(q)).or_default();
        for (&m, k) in &s.minutes {
            let x = e.entry(m).or_insert(Minute {
                minute: m,
                ..Default::default()
            });
            x.buys += k.buys;
            x.sells += k.sells;
            x.buy_quote += k.buy_quote;
            x.sell_quote += k.sell_quote;
        }
    }
    Token {
        key,
        skipped: c.skipped_ops,
        quotes: by
            .into_iter()
            .map(|(q, m)| (q, m.into_values().collect()))
            .collect(),
    }
}

fn put_key(out: &mut Vec<u8>, k: &[u8]) {
    uint(out, k.len() as u128);
    out.extend_from_slice(k);
}

/// Smallest scale at which every amount of `minutes` is an integer.
fn scale_of(minutes: &[Minute]) -> u32 {
    let mut s = 0;
    while s < AGG_SCALE {
        let d = 10i128.pow(AGG_SCALE - s);
        if minutes
            .iter()
            .all(|m| m.buy_quote % d == 0 && m.sell_quote % d == 0)
        {
            break;
        }
        s += 1;
    }
    s
}

/// The identity of a file and the lengths of its frames.
struct Head {
    hour: i64,
    revision: [u8; 32],
    seal: Content,
    creates: usize,
    tokens: usize,
    crc: u32,
}

fn head(b: &[u8]) -> Result<Head> {
    ensure!(b.len() >= HEAD && &b[..4] == MAGIC, "not a summary");
    let u32_at = |i: usize| u32::from_le_bytes(b[i..i + 4].try_into().unwrap());
    if u32_at(4) != VERSION {
        bail!("version {}", u32_at(4));
    }
    let seal: [u8; 32] = b[52..84].try_into()?;
    Ok(Head {
        hour: i64::from_le_bytes(b[8..16].try_into()?),
        revision: b[16..48].try_into()?,
        seal: (u32_at(48) == 1).then_some(seal),
        creates: u32_at(84) as usize,
        tokens: u32_at(88) as usize,
        crc: u32_at(92),
    })
}

fn creates_of(z: &[u8]) -> Result<BTreeSet<Vec<u8>>> {
    let raw = crate::zstd_ctx::decompress(z, 64 << 20)?;
    let mut c = Cursor { data: &raw };
    let mut out = BTreeSet::new();
    for _ in 0..c.uint()? {
        let n = c.uint()? as usize;
        out.insert(c.take(n)?.to_vec());
    }
    ensure!(c.data.is_empty(), "trailing bytes");
    Ok(out)
}

impl Summary {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut cb = Vec::new();
        uint(&mut cb, self.creates.len() as u128);
        for k in &self.creates {
            put_key(&mut cb, k);
        }
        let mut b = Vec::new();
        uint(&mut b, self.tokens.len() as u128);
        for t in &self.tokens {
            put_key(&mut b, &t.key);
            uint(&mut b, t.skipped as u128);
            uint(&mut b, t.quotes.len() as u128);
            for (q, minutes) in &t.quotes {
                put_key(&mut b, q);
                let scale = scale_of(minutes);
                let d = 10i128.pow(AGG_SCALE - scale);
                uint(&mut b, scale as u128);
                uint(&mut b, minutes.len() as u128);
                let mut prev = 0u32;
                for m in minutes {
                    ensure!(m.minute >= prev, "minutes in order");
                    ensure!(m.buy_quote >= 0 && m.sell_quote >= 0, "negative volume");
                    uint(&mut b, (m.minute - prev) as u128);
                    prev = m.minute;
                    uint(&mut b, m.buys as u128);
                    uint(&mut b, m.sells as u128);
                    uint(&mut b, (m.buy_quote / d) as u128);
                    uint(&mut b, (m.sell_quote / d) as u128);
                }
            }
        }
        let cz = zstd::bulk::compress(&cb, 3)?;
        let tz = zstd::bulk::compress(&b, 3)?;
        let mut out = Vec::with_capacity(HEAD + cz.len() + tz.len() + 4);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&self.hour.to_le_bytes());
        out.extend_from_slice(&self.revision);
        out.extend_from_slice(&u32::from(self.seal.is_some()).to_le_bytes());
        out.extend_from_slice(&self.seal.unwrap_or([0; 32]));
        out.extend_from_slice(&u32::try_from(cz.len())?.to_le_bytes());
        out.extend_from_slice(&u32::try_from(tz.len())?.to_le_bytes());
        let mut h = crc32fast::Hasher::new();
        h.update(&out);
        h.update(&cz);
        out.extend_from_slice(&h.finalize().to_le_bytes());
        out.extend_from_slice(&cz);
        out.extend_from_slice(&tz);
        let crc = crc32fast::hash(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    pub fn decode(data: &[u8]) -> Result<Summary> {
        let h = head(data)?;
        ensure!(data.len() == HEAD + h.creates + h.tokens + 4, "length");
        let (body, crc) = data.split_at(data.len() - 4);
        ensure!(crc32fast::hash(body).to_le_bytes() == crc, "CRC");
        let creates = creates_of(&body[HEAD..HEAD + h.creates])?;
        let raw = crate::zstd_ctx::decompress(&body[HEAD + h.creates..], 256 << 20)?;
        let mut c = Cursor { data: &raw };
        let key = |c: &mut Cursor| -> Result<Vec<u8>> {
            let n = c.uint()? as usize;
            Ok(c.take(n)?.to_vec())
        };
        let mut s = Summary {
            hour: h.hour,
            revision: h.revision,
            seal: h.seal,
            creates,
            tokens: Vec::new(),
        };
        let n = c.uint()? as usize;
        ensure!(n <= raw.len(), "tokens");
        s.tokens.reserve_exact(n);
        for _ in 0..n {
            let mut t = Token {
                key: key(&mut c)?,
                skipped: u64::try_from(c.uint()?)?,
                quotes: Vec::new(),
            };
            for _ in 0..c.uint()? {
                let q = key(&mut c)?;
                let scale = u32::try_from(c.uint()?)?;
                ensure!(scale <= AGG_SCALE, "scale");
                let mul = 10i128.pow(AGG_SCALE - scale);
                let mut minutes = Vec::new();
                let mut m = 0u32;
                for _ in 0..c.uint()? {
                    m = m.checked_add(u32::try_from(c.uint()?)?).context("minute")?;
                    let buys = u64::try_from(c.uint()?)?;
                    let sells = u64::try_from(c.uint()?)?;
                    let mut amount = || -> Result<i128> {
                        i128::try_from(c.uint()?)?
                            .checked_mul(mul)
                            .context("volume overflow")
                    };
                    let buy_quote = amount()?;
                    let sell_quote = amount()?;
                    minutes.push(Minute {
                        minute: m,
                        buys,
                        sells,
                        buy_quote,
                        sell_quote,
                    });
                }
                t.quotes.push((q, minutes));
            }
            s.tokens.push(t);
        }
        ensure!(c.data.is_empty(), "trailing bytes");
        Ok(s)
    }
}

/// Why a summary is not used.
#[derive(Debug)]
pub enum Unusable {
    Missing,
    Stale,
    Corrupt(String),
}

/// The summary of sealed hour `row` (`hour`), current for its revision and
/// content hash (read from `db`, in the caller's transaction).
pub fn read(dir: &Path, db: &Connection, hour: i64, row: &HourRow) -> Result<Summary, Unusable> {
    let corrupt = |e: anyhow::Error| Unusable::Corrupt(format!("{e:#}"));
    let data = match std::fs::read(path(dir, &row.name)) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(Unusable::Missing),
        Err(e) => return Err(Unusable::Corrupt(e.to_string())),
    };
    // The identity first: a stale file is not decompressed.
    let h = head(&data).map_err(corrupt)?;
    check(&h, db, hour, row)?;
    Summary::decode(&data).map_err(corrupt)
}

fn check(h: &Head, db: &Connection, hour: i64, row: &HourRow) -> Result<(), Unusable> {
    let seal = content_hash(db, hour).map_err(|e| Unusable::Corrupt(format!("{e:#}")))?;
    if h.hour != hour || h.revision != row.revision() || h.seal != seal {
        return Err(Unusable::Stale);
    }
    Ok(())
}

/// The mints with a `create` row in sealed hour `row` (`hour`), from its
/// current summary: its head and creations only.
pub fn read_creates(
    dir: &Path,
    db: &Connection,
    hour: i64,
    row: &HourRow,
) -> Result<BTreeSet<Vec<u8>>, Unusable> {
    use std::os::unix::fs::FileExt;
    let corrupt = |e: anyhow::Error| Unusable::Corrupt(format!("{e:#}"));
    let f = match std::fs::File::open(path(dir, &row.name)) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(Unusable::Missing),
        Err(e) => return Err(Unusable::Corrupt(e.to_string())),
    };
    let mut b = vec![0u8; HEAD];
    f.read_exact_at(&mut b, 0).map_err(|e| corrupt(e.into()))?;
    let h = head(&b).map_err(corrupt)?;
    check(&h, db, hour, row)?;
    if h.creates > 64 << 20 {
        return Err(Unusable::Corrupt("creations length".into()));
    }
    let mut z = vec![0u8; h.creates];
    f.read_exact_at(&mut z, HEAD as u64)
        .map_err(|e| corrupt(e.into()))?;
    let mut crc = crc32fast::Hasher::new();
    crc.update(&b[..HEAD - 4]);
    crc.update(&z);
    if crc.finalize() != h.crc {
        return Err(Unusable::Corrupt("head CRC".into()));
    }
    creates_of(&z).map_err(corrupt)
}

/// Summaries found corrupt since the process started (each read from the
/// index and blocks instead; `thp2-derived fill` rewrites them).
pub static CORRUPT_SEEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Counts and logs (once per hour) a corrupt summary.
fn report(hour: i64, name: &str, why: &str) {
    use std::sync::{Mutex, OnceLock};
    CORRUPT_SEEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    static SEEN: OnceLock<Mutex<BTreeSet<i64>>> = OnceLock::new();
    if SEEN
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(hour)
    {
        eprintln!(
            "{}",
            serde_json::json!({"derived_corrupt": name, "file": FILE, "why": why, "hint": "read from the index; thp2-derived fill rewrites it"})
        );
    }
}

/// [`read`] of a stored hour, corrupt files reported; `None` when there is
/// no current summary.
pub fn current(dir: &Path, db: &Connection, hour: i64) -> Option<Summary> {
    let row = hour_row(db, hour).ok()??;
    match read(dir, db, hour, &row) {
        Ok(s) => Some(s),
        Err(Unusable::Corrupt(why)) => {
            report(hour, &row.name, &why);
            None
        }
        Err(_) => None,
    }
}

/// [`read_creates`] of a stored hour, corrupt files reported.
pub fn current_creates(dir: &Path, db: &Connection, hour: i64) -> Option<BTreeSet<Vec<u8>>> {
    let row = hour_row(db, hour).ok()??;
    match read_creates(dir, db, hour, &row) {
        Ok(s) => Some(s),
        Err(Unusable::Corrupt(why)) => {
            report(hour, &row.name, &why);
            None
        }
        Err(_) => None,
    }
}

/// The summary of sealed `hour` from the index's token rows of the hour,
/// with `creates` (mints with a `create` row in its blocks). `None` when the
/// hour is not stored. One read transaction.
pub fn of_index(s: &Store, hour: i64, creates: BTreeSet<Vec<u8>>) -> Result<Option<Summary>> {
    // The rows, their addresses and the hour's identity in one short read
    // transaction; the curves decoded after it (the index is in journal
    // mode: a reader held during the decoding would delay the collector's
    // commits, and the readers queued behind them).
    let read = crate::thp2::in_read_tx(&s.db, || {
        let Some(row) = hour_row(&s.db, hour)? else {
            return Ok(None);
        };
        let seal = content_hash(&s.db, hour)?;
        let layout = TokenLayout::of(&s.db)?;
        let (day, hod) = (hour.div_euclid(24), hour.rem_euclid(24));
        let rows: Vec<(u32, Vec<u8>)> =
            s.db.prepare(&format!(
                "SELECT mint,curves FROM {} WHERE day=?1 AND hod=?2 ORDER BY mint",
                layout.curves()
            ))?
            .query_map(params![day, hod], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let ids: Vec<u32> = rows.iter().map(|r| r.0).collect();
        let keys: std::collections::HashMap<u32, [u8; 32]> =
            crate::pread::records::<32>(&s.addrs, &ids)?
                .into_iter()
                .collect();
        Ok(Some((row, seal, rows, keys)))
    })?;
    let Some((row, seal, rows, keys)) = read else {
        return Ok(None);
    };
    let mut tokens = Vec::with_capacity(rows.len());
    for (id, blob) in rows {
        let key = keys.get(&id).context("token address")?.to_vec();
        tokens.push(token_of(key, &Curves::decode(&blob)?));
    }
    Ok(Some(Summary {
        hour,
        revision: row.revision(),
        seal,
        creates,
        tokens,
    }))
}

/// Writes `summary` for hour `name` (synced, renamed into place).
pub fn write(dir: &Path, name: &str, summary: &Summary) -> Result<()> {
    let hdir = dir.join(DERIVED_DIR).join(name);
    std::fs::create_dir_all(&hdir)?;
    let tmp = hdir.join(BUILDING);
    let bytes = summary.encode()?;
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    rename_durable(&tmp, &hdir.join(FILE))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summaries_roundtrip_and_check_their_crc() -> Result<()> {
        let s = Summary {
            hour: 500_000,
            revision: [7; 32],
            seal: Some([9; 32]),
            creates: [vec![1u8; 32], b"mint-x".to_vec()].into_iter().collect(),
            tokens: vec![Token {
                key: vec![3; 32],
                skipped: 2,
                quotes: vec![(
                    vec![4; 32],
                    vec![
                        Minute {
                            minute: 30_000_000,
                            buys: 2,
                            sells: 1,
                            buy_quote: 1_500_000_000_000_000_000,
                            sell_quote: 1,
                        },
                        Minute {
                            minute: 30_000_002,
                            buys: 1,
                            sells: 0,
                            buy_quote: 10i128.pow(30),
                            sell_quote: 0,
                        },
                    ],
                )],
            }],
        };
        let b = s.encode()?;
        assert_eq!(Summary::decode(&b)?, s);
        let mut bad = b.clone();
        bad[HEAD + 3] ^= 1;
        assert!(Summary::decode(&bad).is_err());
        Ok(())
    }
}
