//! Pre-decoded columns of a sealed hour: `derived/<name>/cols.t2`, written
//! once after the hour is published by its own service (`thp2-derived fill
//! --loop`, the store read-only and only `derived/` writable, as
//! `thp2-order` writes `order/`), read by `ctx.compute` instead of
//! decompressing and decoding the hour's blocks
//! (`docs/research/derived-columns.md`). Until the file exists, the hour is
//! read from its blocks: nothing waits for it.
//!
//! What it holds: exactly the trades a token read of each mint returns from
//! the hour (every timestamp), in the columns `ctx.compute` reads (time,
//! side, protocol, quote mint, raw amounts, decimals, provider line and
//! operation, trader, `market.flags` — chain bits over the token's whole
//! hour, as a read computes them —, row in its block, slot), the time of each
//! rejected operation, and the hour's creations (`create` rows: time, line,
//! signer). The price is not stored: the execution price comes from the two
//! raw amounts, exactly. `order.flags` are not stored either: `order.t2`
//! arrives after the seal and can change; plans join it at read time by the
//! row in the block, when it is current (its own revision). The pieces come
//! from the same reading as the hour's fallback (`crate::allhours`): for any
//! hour, the pieces read here equal the pieces read from the blocks
//! (tested on real hours, `thp2-derived verify`).
//!
//! Layout: `chunks | keys | checks | texts | table | creates | footer`.
//! - one chunk per block of the hour (zstd 3, CRC32 in the table): its runs
//!   (mint, trades, rejected times), then one stream per column, LEB128
//!   varints, zigzag deltas within a run for time, line, row and slot;
//! - keys: the addresses of the hour, 32 bytes each (fixed width: one can be
//!   read alone); checks: CRC32 of the table, of the texts, then of each
//!   4 KiB page of the keys (a read of a few addresses checks the pages it
//!   reads); texts: addresses that are not base58 of 32 bytes;
//! - table (zstd): per chunk its block id, length, CRC32, trades, runs and
//!   time bounds;
//! - creates (zstd): mint, time, line and creator, addresses inline (a pass
//!   that needs only the creations reads the tail);
//! - footer: what the file was derived from (the hour's content revision,
//!   a digest of its block layout, its **content hash**), version and rules,
//!   a CRC32 of the creates section alone (the pass that reads only it
//!   checks it: zstd frames carry no checksum, and a flipped byte decoded
//!   to other addresses), and a CRC32 of keys, texts, table, creates and
//!   footer.
//!
//! Tied to the exact sealed hour. A reader uses a file only when it is
//! current ([`DerivedHour::check`]): same `content_hash` (`hours.content_hash`:
//! SHA-256 of the hour's rows as stored, computed by every writer that
//! inserts the hour's row; `content_revision` is not a content hash: two
//! seals with the same name, rows, blocks and receipt share it) **and** same
//! revision **and** same block layout, same rules and version. Anything
//! else (missing, stale, a CRC or decode error) and the hour is read from
//! its blocks, with the same result. Hours sealed by a writer older than
//! content hashes have none: their files record none, and any later seal of
//! the hour records one, which makes them stale.
//!
//! Writers remove `derived/<name>/` with the hour's rows: seal and repair
//! (`seal_hour`), `remove-hours`, retention, as they remove `order.t2`.
use crate::allhours::{AllHours, Hour};
use crate::compute::hour::{Create, EventRow, FxMap, Key, Keys, NONE, Piece, Run};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::Connection;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use token_history::thp2::{BlockLoc, HourFiles, hour_row, rename_durable};

pub const FILE: &str = "cols.t2";
/// Base column streams of a chunk (v3 and v4): time, side and protocol,
/// quote, quote raw, token raw, token decimals, quote decimals, line, op,
/// trader, market flags, row in the block, slot.
const STREAMS: usize = 13;
/// Extra streams of a v4 chunk: pool (RLE+delta), virtual token/quote
/// reserves signed (flow-predicted residual), real token/quote reserves
/// (flow-predicted residual), pool/route fee bps (per-pool same flag),
/// and pool event rows (separate sub-stream).
const V4_STREAMS: usize = 7;
/// Name of a file being written (removed by the collector's start sweep
/// once stale, `history2` `sweep_hours`).
pub const BUILDING: &str = token_history::thp2::DERIVED_BUILDING;
const MAGIC: &[u8; 4] = b"THDC";
/// Previous readable version (13 base streams only; readers still serve v3
/// fast reads from it while `Builder` rebuilds it to [`VERSION`]).
const VERSION_V3: u32 = 3;
/// 2: the creates section's own CRC in the footer. 3: the checks section
/// (CRCs of the table, the texts and each page of the keys), for reads of
/// a few chunks and addresses ([`Partial`]). 4: `pool`, real and signed
/// virtual reserves, pool/route fee rates, and pool event rows per chunk.
pub const VERSION: u32 = 4;
/// Bytes of a page of keys with its own CRC.
const PAGE: usize = 4096;
/// Version of the row rules the file was derived with: bumped whenever what
/// a token read returns from the same blocks changes (`flat::select`,
/// `Scan`, `allhours`), so that every file derived before is stale.
/// `tests/derived_rules.rs` pins what the reader gives on a test store to
/// each value of this: it fails when the output changes without it.
/// 2: rows without `quoteDecimals` in a quote of the decimals table are
/// read at the table's decimals (they were rejected before).
/// 3: `market.flags` gains `QUOTE_CHAIN_BREAK` / `QUOTE_CHAIN_UNCHECKED`,
/// and `CHAIN_BREAK` no longer flags multi-operation rows of inverted
/// PumpSwap pools, their sells of either instruction, kept buybacks, nor
/// reserves the provider rounded as 64-bit floats (`batch::chain`).
/// 4: liquidity operations (`add`, `remove`) and the other pool-event
/// operations are no longer rejected operations (`ops::pool_event_op`):
/// their times leave the runs' rejected times.
/// 5: `changeLiquidity` rows (pumpapi, signed `tokenChange` /
/// `quoteChange`) are `add` / `remove` events and their operations are not
/// rejected; the old `add` / `remove` copy beside each of them
/// (`serviceMessage`, until 2026-12-01) is no event (`ops::liquidity_twin`).
/// A liquidity event reports the total of the row's liquidity operations
/// (`ops::event_total`), its trader only when they all share it.
/// 6: one amount rule (`amounts`): rows sent before 2026-11-21 14:44:57.3
/// UTC get the real amounts (fees included; an inverted pool's buy net of
/// its token fee), and the chain checks read real amounts (`batch::chain`).
pub const RULES: u32 = 6;
const HOUR_MS: i64 = 3_600_000;
const FOOTER: usize =
    4 + 4 + 4 + 4 + 8 + 32 + 32 + 32 + 8 + 8 + 8 + 4 + 4 + 8 + (8 + 4) * 3 + 4 + 4;
const LEVEL: i32 = 3;
/// Largest chunk once decompressed.
const MAX_CHUNK: usize = 256 << 20;

/// Where the derived file of an hour lives.
pub fn path(dir: &Path, name: &str) -> PathBuf {
    hour_dir(dir, name).join(FILE)
}

/// `derived/<name>/`, removed by the writers with the hour's rows.
pub fn hour_dir(dir: &Path, name: &str) -> PathBuf {
    dir.join(token_history::thp2::DERIVED_DIR).join(name)
}

/// The hour's content hash.
pub type Content = Option<[u8; 32]>;

/// `hours.content_hash` of an hour (`None` without the column, or NULL).
pub fn content_hash(db: &Connection, hour: i64) -> Result<Content> {
    token_history::derived_summary::content_hash(db, hour)
}

/// The plan of an hour's files and its content hash, from one read
/// transaction: read apart, a seal committed in between would pair the
/// blocks of one seal with the content hash of another.
pub(crate) fn files_and_seal(all: &AllHours, hour: i64) -> Result<Option<(HourFiles, Content)>> {
    let db = &all.store.db;
    let own = db.is_autocommit();
    if own {
        db.execute_batch("BEGIN DEFERRED")?;
    }
    let read = (|| -> Result<Option<(HourFiles, Content)>> {
        let Some(files) = all.files(hour)? else {
            return Ok(None);
        };
        let seal = content_hash(db, hour)?;
        Ok(Some((files, seal)))
    })();
    if own {
        let end = db.execute_batch(if read.is_ok() { "COMMIT" } else { "ROLLBACK" });
        // Never left inside the transaction (later reads would see this
        // snapshot): a failed end is rolled back.
        if end.is_err() && !db.is_autocommit() {
            let _ = db.execute_batch("ROLLBACK");
        }
        // A failed read keeps its own error.
        if read.is_ok() {
            end?;
        }
    }
    read
}

/// The block layout of an hour (ids, rows, first row): what a derived file
/// was cut along. Recompression keeps it; a new seal of the hour need not.
pub fn layout_digest(rows: u64, blocks: &[BlockLoc]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(rows.to_le_bytes());
    for b in blocks {
        h.update(b.id.to_le_bytes());
        h.update(b.rows.to_le_bytes());
        h.update(b.row_start.to_le_bytes());
    }
    h.finalize().into()
}

// ---- varints -------------------------------------------------------------------

fn put(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}
fn zz(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}
fn unzz(u: u64) -> i64 {
    (u >> 1) as i64 ^ -((u & 1) as i64)
}

struct Cur<'a>(&'a [u8]);
impl<'a> Cur<'a> {
    #[inline]
    fn uint(&mut self) -> Result<u64> {
        let mut v = 0u64;
        let mut shift = 0;
        loop {
            let (&b, rest) = self.0.split_first().context("truncated")?;
            self.0 = rest;
            ensure!(shift < 64, "varint too long");
            v |= u64::from(b & 0x7f) << shift;
            if b < 0x80 {
                return Ok(v);
            }
            shift += 7;
        }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        ensure!(self.0.len() >= n, "truncated");
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn stream(&mut self) -> Result<Cur<'a>> {
        let n = self.uint()? as usize;
        Ok(Cur(self.take(n)?))
    }
    fn done(&self) -> bool {
        self.0.is_empty()
    }
}

fn put_key(out: &mut Vec<u8>, k: &Key) -> Result<()> {
    match k {
        Key::Bin(b) => {
            out.push(0);
            out.extend_from_slice(b);
        }
        Key::Text(s) => {
            if s.is_empty() {
                out.push(255);
            } else {
                ensure!(s.len() <= 254, "address text length");
                out.push(s.len() as u8);
                out.extend_from_slice(s.as_bytes());
            }
        }
    }
    Ok(())
}
fn take_key(c: &mut Cur<'_>) -> Result<Key> {
    let l = c.byte()? as usize;
    Ok(if l == 0 {
        Key::Bin(c.take(32)?.try_into()?)
    } else if l == 255 {
        Key::Text("".into())
    } else {
        Key::Text(std::str::from_utf8(c.take(l)?)?.into())
    })
}

// ---- writing -------------------------------------------------------------------

/// What a write produced.
#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct WriteStats {
    pub trades: u64,
    pub runs: u64,
    pub chunks: u64,
    pub creates: u64,
    pub keys: u64,
    pub bytes: u64,
    /// Trades a token spanning blocks held twice (dropped, as a read does).
    pub duplicates: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ChunkLoc {
    block: u32,
    offset: u64,
    length: u32,
    crc: u32,
    trades: u32,
    runs: u32,
    /// Times as offsets from the hour start (`i64::MAX`, `i64::MIN`: empty).
    t_min: i64,
    t_max: i64,
}

/// The stored ids of an hour's keys: base58 addresses first (fixed width),
/// then texts.
fn key_order(keys: &Keys) -> (Vec<u32>, u32) {
    let mut ids = vec![0u32; keys.len()];
    let mut next = 0u32;
    for (i, k) in keys.list.iter().enumerate() {
        if matches!(k, Key::Bin(_)) {
            ids[i] = next;
            next += 1;
        }
    }
    let nbin = next;
    for (i, k) in keys.list.iter().enumerate() {
        if matches!(k, Key::Text(_)) {
            ids[i] = next;
            next += 1;
        }
    }
    (ids, nbin)
}

fn append_stream(out: &mut Vec<u8>, stream: &[u8]) {
    put(out, stream.len() as u64);
    out.extend_from_slice(stream);
}

#[inline]
fn mapped_opt(id: u32, ids: &[u32]) -> u64 {
    if id == NONE {
        0
    } else {
        ids[id as usize] as u64 + 1
    }
}

/// Pool id per trade: RLE within each token run, zigzag-delta coded pool ids.
fn encode_pool_rle(p: &Piece, ids: &[u32]) -> Vec<u8> {
    let mut s = Vec::with_capacity(p.runs.len() * 4);
    let mut at = 0usize;
    let mut prev_id = 0i64;
    for r in &p.runs {
        let end = at + r.n as usize;
        let mut i = at;
        while i < end {
            let pid = mapped_opt(p.pool[i], ids);
            let mut j = i + 1;
            while j < end && mapped_opt(p.pool[j], ids) == pid {
                j += 1;
            }
            put(&mut s, zz(pid as i64 - prev_id));
            prev_id = pid as i64;
            if j == end {
                put(&mut s, 0); // 0 = rest of run
            } else {
                put(&mut s, (j - i) as u64);
            }
            i = j;
        }
        at = end;
    }
    s
}

fn decode_pool_rle(bytes: &[u8], runs: &[Run], n: usize, nkeys: u64) -> Result<Vec<u32>> {
    let mut c = Cur(bytes);
    let mut out = Vec::with_capacity(n);
    let mut prev_id = 0i64;
    for r in runs {
        let mut rem = r.n as usize;
        while rem > 0 {
            prev_id += unzz(c.uint()?);
            ensure!(prev_id >= 0 && prev_id as u64 <= nkeys, "pool id");
            let pl = if prev_id == 0 {
                NONE
            } else {
                (prev_id - 1) as u32
            };
            let cnt = c.uint()? as usize;
            let take = if cnt == 0 { rem } else { cnt };
            ensure!(take <= rem, "pool_rle overflow");
            out.extend(std::iter::repeat_n(pl, take));
            rem -= take;
        }
    }
    ensure!(c.done(), "pool_rle trailing");
    Ok(out)
}

/// Signed virtual reserve per `(pool, line)`: flow-predicted residual on
/// pump.fun (protocol 0), per-pool delta on PumpSwap (protocol 1).
fn encode_virtual_smart(p: &Piece, is_quote: bool) -> Result<Vec<u8>> {
    let vals = if is_quote { &p.vq_signed } else { &p.vt_signed };
    let mut s = Vec::with_capacity(vals.len() * 2);
    let mut last: HashMap<u32, i64> = HashMap::new();
    let n = vals.len();
    let mut i = 0;
    while i < n {
        let pool = p.pool[i];
        let line = p.line[i];
        let proto = p.protocol[i];
        let mut j = i + 1;
        while j < n && p.pool[j] == pool && p.line[j] == line {
            j += 1;
        }
        let v = vals[i];
        for &vk in &vals[i + 1..j] {
            ensure!(vk == v, "virtual reserve differs within provider row");
        }
        let pred = match last.get(&pool).copied() {
            None => 0i64,
            Some(pv) if proto == 0 => {
                let mut flow: i128 = 0;
                for k in i..j {
                    if is_quote {
                        if p.side[k] == 0 {
                            flow += p.quote_raw[k] as i128;
                        } else {
                            flow -= p.quote_raw[k] as i128;
                        }
                    } else if p.side[k] == 0 {
                        flow -= p.token_raw[k] as i128;
                    } else {
                        flow += p.token_raw[k] as i128;
                    }
                }
                (pv as i128).wrapping_add(flow) as i64
            }
            Some(pv) => pv,
        };
        put(&mut s, zz(v.wrapping_sub(pred)));
        last.insert(pool, v);
        i = j;
    }
    Ok(s)
}

/// The last value of each pool while decoding a chunk: a map, and the
/// pool of the row before held apart (a pool's rows come in runs, so most
/// rows read it without hashing). Never iterated: order does not matter.
struct PerPool<V: Copy> {
    map: FxMap<u32, V>,
    last: Option<(u32, V)>,
}

impl<V: Copy> PerPool<V> {
    fn new() -> Self {
        PerPool {
            map: FxMap::default(),
            last: None,
        }
    }
    #[inline]
    fn get(&self, pool: u32) -> Option<V> {
        match self.last {
            Some((lp, lv)) if lp == pool => Some(lv),
            _ => self.map.get(&pool).copied(),
        }
    }
    #[inline]
    fn set(&mut self, pool: u32, v: V) {
        if let Some((lp, lv)) = self.last
            && lp != pool
        {
            self.map.insert(lp, lv);
        }
        self.last = Some((pool, v));
    }
}

/// The signed flow of rows `i..j` into the pool's reserve of the token
/// (`is_quote` false) or of the quote, modulo 2^64. The encoders sum in
/// `i128` then truncate to 64 bits: the `i128` sum is exact (at most 2^32
/// terms below 2^64 each), and truncation to 64 bits is reduction modulo
/// 2^64, which commutes with addition and subtraction; wrapping `u64`
/// arithmetic gives that same residue for every input.
#[inline]
fn flow_mod64(p: &Piece, i: usize, j: usize, is_quote: bool) -> u64 {
    let mut flow = 0u64;
    if is_quote {
        for k in i..j {
            let q = p.quote_raw[k];
            flow = if p.side[k] == 0 {
                flow.wrapping_add(q)
            } else {
                flow.wrapping_sub(q)
            };
        }
    } else {
        for k in i..j {
            let t = p.token_raw[k];
            flow = if p.side[k] == 0 {
                flow.wrapping_sub(t)
            } else {
                flow.wrapping_add(t)
            };
        }
    }
    flow
}

fn decode_virtual_smart(bytes: &[u8], p: &Piece, is_quote: bool) -> Result<Vec<i64>> {
    let mut c = Cur(bytes);
    let n = p.time.len();
    let mut out = vec![0i64; n];
    let mut last = PerPool::<i64>::new();
    let mut i = 0;
    while i < n {
        let pool = p.pool[i];
        let line = p.line[i];
        let proto = p.protocol[i];
        let mut j = i + 1;
        while j < n && p.pool[j] == pool && p.line[j] == line {
            j += 1;
        }
        let pred = match last.get(pool) {
            None => 0i64,
            // `(pv as i128 + flow) as i64` of the encoder (`flow_mod64`).
            Some(pv) if proto == 0 => {
                (pv as u64).wrapping_add(flow_mod64(p, i, j, is_quote)) as i64
            }
            Some(pv) => pv,
        };
        let v = pred.wrapping_add(unzz(c.uint()?));
        out[i..j].fill(v);
        last.set(pool, v);
        i = j;
    }
    ensure!(c.done(), "virtual_smart trailing");
    Ok(out)
}

/// Real reserve per `(pool, line)`: flow-predicted residual from previous row
/// of the same pool.
fn encode_real_resid(p: &Piece, is_quote: bool) -> Result<Vec<u8>> {
    let vals = if is_quote { &p.quo_res } else { &p.tok_res };
    let mut s = Vec::with_capacity(vals.len() * 2);
    let mut last: HashMap<u32, u64> = HashMap::new();
    let n = vals.len();
    let mut i = 0;
    while i < n {
        let pool = p.pool[i];
        let line = p.line[i];
        let mut j = i + 1;
        while j < n && p.pool[j] == pool && p.line[j] == line {
            j += 1;
        }
        let v = vals[i];
        for &vk in &vals[i + 1..j] {
            ensure!(vk == v, "real reserve differs within provider row");
        }
        let pred = match last.get(&pool).copied() {
            None => 0u64,
            Some(pv) => {
                let mut flow: i128 = 0;
                for k in i..j {
                    if is_quote {
                        if p.side[k] == 0 {
                            flow += p.quote_raw[k] as i128;
                        } else {
                            flow -= p.quote_raw[k] as i128;
                        }
                    } else if p.side[k] == 0 {
                        flow -= p.token_raw[k] as i128;
                    } else {
                        flow += p.token_raw[k] as i128;
                    }
                }
                (pv as i128).wrapping_add(flow) as u64
            }
        };
        put(&mut s, zz(v.wrapping_sub(pred) as i64));
        last.insert(pool, v);
        i = j;
    }
    Ok(s)
}

fn decode_real_resid(bytes: &[u8], p: &Piece, is_quote: bool) -> Result<Vec<u64>> {
    let mut c = Cur(bytes);
    let n = p.time.len();
    let mut out = vec![0u64; n];
    let mut last = PerPool::<u64>::new();
    let mut i = 0;
    while i < n {
        let pool = p.pool[i];
        let line = p.line[i];
        let mut j = i + 1;
        while j < n && p.pool[j] == pool && p.line[j] == line {
            j += 1;
        }
        let pred = match last.get(pool) {
            None => 0u64,
            // `(pv as i128 + flow) as u64` of the encoder (`flow_mod64`).
            Some(pv) => pv.wrapping_add(flow_mod64(p, i, j, is_quote)),
        };
        let v = pred.wrapping_add(unzz(c.uint()?) as u64);
        out[i..j].fill(v);
        last.set(pool, v);
        i = j;
    }
    ensure!(c.done(), "real_resid trailing");
    Ok(out)
}

/// Fee rates per trade: `0` when equal to the previous trade of the same
/// pool, else `1` then both `f64::to_bits()` (`pool_fee_bps`, `route_fee_bps`).
fn encode_fees(p: &Piece) -> Vec<u8> {
    let mut out = Vec::with_capacity(p.pool.len());
    let mut last: HashMap<u32, (u64, u64)> = HashMap::new();
    for i in 0..p.pool.len() {
        let v = (p.pool_fee[i], p.route_fee[i]);
        if last.get(&p.pool[i]) == Some(&v) {
            out.push(0);
        } else {
            out.push(1);
            out.extend_from_slice(&v.0.to_le_bytes());
            out.extend_from_slice(&v.1.to_le_bytes());
            last.insert(p.pool[i], v);
        }
    }
    out
}

fn decode_fees(b: &[u8], pool: &[u32]) -> Result<(Vec<u64>, Vec<u64>)> {
    let mut at = 0;
    let mut last = PerPool::<(u64, u64)>::new();
    let mut pf = Vec::with_capacity(pool.len());
    let mut rf = Vec::with_capacity(pool.len());
    for &pl in pool {
        let tag = *b.get(at).context("fees truncated")?;
        at += 1;
        let (a, c) = if tag == 0 {
            last.get(pl).context("fees missing previous pool")?
        } else {
            ensure!(tag == 1 && at + 16 <= b.len(), "fees entry");
            let a = u64::from_le_bytes(b[at..at + 8].try_into()?);
            let c = u64::from_le_bytes(b[at + 8..at + 16].try_into()?);
            at += 16;
            last.set(pl, (a, c));
            (a, c)
        };
        pf.push(a);
        rf.push(c);
    }
    ensure!(at == b.len(), "fees trailing");
    Ok((pf, rf))
}

const EVENT_STREAMS: usize = 21;

/// Separate per-chunk sub-stream of pool event rows.
fn encode_events_separate(events: &[EventRow], ids: &[u32], base: i64) -> Vec<u8> {
    let mut out = Vec::with_capacity(events.len() * 32 + 8);
    put(&mut out, events.len() as u64);
    if events.is_empty() {
        return out;
    }
    let mut s: [Vec<u8>; EVENT_STREAMS] = Default::default();
    let (mut pt, mut pl, mut pp, mut ps) = (base, 0i64, 0i64, 0i64);
    for e in events {
        put(&mut s[0], ids[e.mint as usize] as u64);
        s[1].push(e.event);
        s[2].push(e.protocol);
        put(&mut s[3], zz(e.time - pt));
        pt = e.time;
        let l = e.line as i64;
        put(&mut s[4], zz(l - pl));
        pl = l;
        let sl = e.slot as i64;
        put(&mut s[5], zz(sl - ps));
        ps = sl;
        let pos = if e.pos == NONE { -1 } else { e.pos as i64 };
        put(&mut s[6], zz(pos - pp));
        pp = pos;
        put(&mut s[7], mapped_opt(e.pool, ids));
        put(&mut s[8], mapped_opt(e.trader, ids));
        put(&mut s[9], ids[e.quote as usize] as u64);
        put(&mut s[10], e.token_raw);
        put(&mut s[11], e.quote_raw);
        s[12].push(e.token_decimals);
        s[13].push(e.quote_decimals);
        put(&mut s[14], e.market_flags as u64);
        put(&mut s[15], zz(e.vt_signed));
        put(&mut s[16], zz(e.vq_signed));
        put(&mut s[17], e.tok_res);
        put(&mut s[18], e.quo_res);
        s[19].extend_from_slice(&e.pool_fee_bits.to_le_bytes());
        s[20].extend_from_slice(&e.route_fee_bits.to_le_bytes());
    }
    for x in &s {
        append_stream(&mut out, x);
    }
    out
}

fn decode_events_separate(bytes: &[u8], base: i64, nkeys: u64) -> Result<Vec<EventRow>> {
    let mut c = Cur(bytes);
    let n = c.uint()? as usize;
    // Each event takes at least a byte of each stream.
    ensure!(n <= bytes.len(), "events count");
    if n == 0 {
        ensure!(c.done(), "events trailing");
        return Ok(Vec::new());
    }
    let mut s: Vec<Cur> = (0..EVENT_STREAMS)
        .map(|_| c.stream())
        .collect::<Result<_>>()?;
    ensure!(c.done(), "events outer trailing");
    let mut out = Vec::with_capacity(n);
    let (mut pt, mut pl, mut pp, mut ps) = (base, 0i64, 0i64, 0i64);
    for _ in 0..n {
        let mint = s[0].uint()?;
        ensure!(mint < nkeys, "event mint id");
        let event = s[1].byte()?;
        let protocol = s[2].byte()?;
        pt += unzz(s[3].uint()?);
        pl += unzz(s[4].uint()?);
        ps += unzz(s[5].uint()?);
        pp += unzz(s[6].uint()?);
        let pool_raw = s[7].uint()?;
        ensure!(pool_raw <= nkeys, "event pool id");
        let trader_raw = s[8].uint()?;
        ensure!(trader_raw <= nkeys, "event trader id");
        let quote = s[9].uint()?;
        ensure!(quote < nkeys, "event quote id");
        let token_raw = s[10].uint()?;
        let quote_raw = s[11].uint()?;
        let token_decimals = s[12].byte()?;
        let quote_decimals = s[13].byte()?;
        let market_flags = u16::try_from(s[14].uint()?)?;
        let vt_signed = unzz(s[15].uint()?);
        let vq_signed = unzz(s[16].uint()?);
        let tok_res = s[17].uint()?;
        let quo_res = s[18].uint()?;
        let pool_fee_bits = u64::from_le_bytes(s[19].take(8)?.try_into()?);
        let route_fee_bits = u64::from_le_bytes(s[20].take(8)?.try_into()?);
        out.push(EventRow {
            mint: mint as u32,
            event,
            protocol,
            time: pt,
            line: u32::try_from(pl)?,
            slot: u64::try_from(ps)?,
            pos: if pp < 0 { NONE } else { u32::try_from(pp)? },
            pool: if pool_raw == 0 {
                NONE
            } else {
                (pool_raw - 1) as u32
            },
            trader: if trader_raw == 0 {
                NONE
            } else {
                (trader_raw - 1) as u32
            },
            quote: quote as u32,
            token_raw,
            quote_raw,
            token_decimals,
            quote_decimals,
            market_flags,
            vt_signed,
            vq_signed,
            tok_res,
            quo_res,
            pool_fee_bits,
            route_fee_bits,
        });
    }
    for x in &s {
        ensure!(x.done(), "events inner trailing");
    }
    Ok(out)
}

fn encode_piece(p: &Piece, ids: &[u32], base: i64, version: u32) -> Result<(Vec<u8>, i64, i64)> {
    let mut out = Vec::with_capacity(p.len() * 16 + 64);
    put(&mut out, p.runs.len() as u64);
    for r in &p.runs {
        put(&mut out, ids[r.mint as usize] as u64);
        put(&mut out, r.n as u64);
        put(&mut out, r.skipped.len() as u64);
        for t in &r.skipped {
            put(&mut out, t.map_or(0, |t| zz(t - base) + 1));
        }
    }
    let n = p.len();
    let mut s: [Vec<u8>; STREAMS] = Default::default();
    let (mut t_min, mut t_max) = (i64::MAX, i64::MIN);
    let mut at = 0usize;
    for r in &p.runs {
        let (mut pt, mut pl, mut pp, mut ps) = (base, 0i64, 0i64, 0i64);
        for i in at..at + r.n as usize {
            let t = p.time[i];
            t_min = t_min.min(t - base);
            t_max = t_max.max(t - base);
            put(&mut s[0], zz(t - pt));
            pt = t;
            ensure!(p.side[i] < 4 && p.protocol[i] < 64, "side or protocol");
            s[1].push(p.side[i] | (p.protocol[i] << 2));
            put(&mut s[2], ids[p.quote[i] as usize] as u64);
            put(&mut s[3], p.quote_raw[i]);
            put(&mut s[4], p.token_raw[i]);
            s[5].push(p.token_decimals[i]);
            s[6].push(p.quote_decimals[i]);
            let l = p.line[i] as i64;
            put(&mut s[7], zz(l - pl));
            pl = l;
            put(&mut s[8], p.op[i] as u64);
            let tr = p.trader[i];
            put(&mut s[9], mapped_opt(tr, ids));
            put(&mut s[10], p.market_flags[i] as u64);
            // Rows of a run mostly follow its lines: deltas.
            let pos = if p.pos[i] == NONE {
                -1
            } else {
                p.pos[i] as i64
            };
            put(&mut s[11], zz(pos - pp));
            pp = pos;
            let sl = p.slot[i] as i64;
            put(&mut s[12], zz(sl - ps));
            ps = sl;
        }
        at += r.n as usize;
    }
    ensure!(at == n, "runs and trades");
    for x in &s {
        append_stream(&mut out, x);
    }
    if version >= VERSION {
        ensure!(p.extended && p.pool.len() == n, "v4 extended columns");
        let sp = encode_pool_rle(p, ids);
        let svt = encode_virtual_smart(p, false)?;
        let svq = encode_virtual_smart(p, true)?;
        let srt = encode_real_resid(p, false)?;
        let srq = encode_real_resid(p, true)?;
        let sfee = encode_fees(p);
        let sev = encode_events_separate(&p.events, ids, base);
        for x in [&sp, &svt, &svq, &srt, &srq, &sfee, &sev] {
            append_stream(&mut out, x);
        }
    }
    Ok((out, t_min, t_max))
}

/// Writes the derived file of `hour` (read from the blocks that `files`
/// planned) at `path`, synced.
fn write_version(
    path: &Path,
    files: &HourFiles,
    seal: Content,
    hour: &Hour,
    version: u32,
) -> Result<WriteStats> {
    ensure!(
        hour.pieces.len() == files.blocks.len(),
        "one piece per block"
    );
    let base = files.hour * HOUR_MS;
    let (ids, nbin) = key_order(&hour.keys);
    let mut out = std::io::BufWriter::with_capacity(1 << 20, File::create(path)?);
    let mut offset = 0u64;
    let mut table = Vec::with_capacity(hour.pieces.len());
    let mut st = WriteStats {
        duplicates: hour.duplicates,
        ..Default::default()
    };
    for (p, b) in hour.pieces.iter().zip(&files.blocks) {
        ensure!(p.block == b.id, "pieces in block order");
        let (raw, t_min, t_max) = encode_piece(p, &ids, base, version)?;
        let z = zstd::bulk::compress(&raw, LEVEL)?;
        out.write_all(&z)?;
        table.push(ChunkLoc {
            block: b.id,
            offset,
            length: u32::try_from(z.len())?,
            crc: crc32fast::hash(&z),
            trades: p.len() as u32,
            runs: p.runs.len() as u32,
            t_min,
            t_max,
        });
        offset += z.len() as u64;
        st.trades += p.len() as u64;
        st.runs += p.runs.len() as u64;
    }
    st.chunks = table.len() as u64;
    // Keys, in stored order.
    let mut order = vec![0usize; hour.keys.len()];
    for (i, &id) in ids.iter().enumerate() {
        order[id as usize] = i;
    }
    let mut bins = Vec::with_capacity(nbin as usize * 32);
    let mut texts = Vec::new();
    put(&mut texts, (hour.keys.len() as u32 - nbin) as u64);
    for &i in &order {
        match &hour.keys.list[i] {
            Key::Bin(b) => bins.extend_from_slice(b),
            k @ Key::Text(_) => put_key(&mut texts, k)?,
        }
    }
    st.keys = hour.keys.len() as u64;
    let mut t = Vec::with_capacity(table.len() * 16);
    for c in &table {
        put(&mut t, c.block as u64);
        put(&mut t, c.length as u64);
        t.extend_from_slice(&c.crc.to_le_bytes());
        put(&mut t, c.trades as u64);
        put(&mut t, c.runs as u64);
        put(&mut t, zz(c.t_min));
        put(&mut t, zz(c.t_max));
    }
    let table_z = zstd::bulk::compress(&t, LEVEL)?;
    let mut cr = Vec::new();
    put(&mut cr, hour.creates.len() as u64);
    for c in &hour.creates {
        put_key(&mut cr, &hour.keys.list[c.mint as usize])?;
        put(&mut cr, zz(c.time - base));
        put(&mut cr, c.line as u64);
        match c.creator {
            Some(k) => {
                cr.push(1);
                put_key(&mut cr, &hour.keys.list[k as usize])?;
            }
            None => cr.push(0),
        }
    }
    st.creates = hour.creates.len() as u64;
    let creates_z = zstd::bulk::compress(&cr, LEVEL)?;
    let dict_off = offset;
    out.write_all(&bins)?;
    offset += bins.len() as u64;
    let checks = checks_of(&bins, &texts, &table_z);
    out.write_all(&checks)?;
    offset += checks.len() as u64;
    let texts_off = offset;
    out.write_all(&texts)?;
    offset += texts.len() as u64;
    let table_off = offset;
    out.write_all(&table_z)?;
    offset += table_z.len() as u64;
    let creates_off = offset;
    out.write_all(&creates_z)?;
    offset += creates_z.len() as u64;
    let mut f = Vec::with_capacity(FOOTER);
    f.extend_from_slice(MAGIC);
    f.extend_from_slice(&version.to_le_bytes());
    f.extend_from_slice(&RULES.to_le_bytes());
    f.extend_from_slice(&u32::from(seal.is_some()).to_le_bytes());
    f.extend_from_slice(&files.hour.to_le_bytes());
    f.extend_from_slice(&files.revision);
    f.extend_from_slice(&layout_digest(files.row.rows, &files.blocks));
    f.extend_from_slice(&seal.unwrap_or([0; 32]));
    f.extend_from_slice(&files.row.rows.to_le_bytes());
    f.extend_from_slice(&st.trades.to_le_bytes());
    f.extend_from_slice(&st.duplicates.to_le_bytes());
    f.extend_from_slice(&u32::try_from(table.len())?.to_le_bytes());
    f.extend_from_slice(&nbin.to_le_bytes());
    f.extend_from_slice(&dict_off.to_le_bytes());
    for (off, len) in [
        (texts_off, texts.len()),
        (table_off, table_z.len()),
        (creates_off, creates_z.len()),
    ] {
        f.extend_from_slice(&off.to_le_bytes());
        f.extend_from_slice(&u32::try_from(len)?.to_le_bytes());
    }
    f.extend_from_slice(&crc32fast::hash(&creates_z).to_le_bytes());
    let mut h = crc32fast::Hasher::new();
    h.update(&bins);
    h.update(&checks);
    h.update(&texts);
    h.update(&table_z);
    h.update(&creates_z);
    h.update(&f);
    f.extend_from_slice(&h.finalize().to_le_bytes());
    ensure!(f.len() == FOOTER, "footer length {}", f.len());
    out.write_all(&f)?;
    offset += f.len() as u64;
    let file = out.into_inner().map_err(|e| e.into_error())?;
    file.sync_all()?;
    st.bytes = offset;
    Ok(st)
}

/// The checks section: CRC32 of the table, of the texts, then of each
/// [`PAGE`] of the keys.
fn checks_of(bins: &[u8], texts: &[u8], table_z: &[u8]) -> Vec<u8> {
    let mut c = Vec::with_capacity(8 + bins.len().div_ceil(PAGE) * 4);
    c.extend_from_slice(&crc32fast::hash(table_z).to_le_bytes());
    c.extend_from_slice(&crc32fast::hash(texts).to_le_bytes());
    for p in bins.chunks(PAGE) {
        c.extend_from_slice(&crc32fast::hash(p).to_le_bytes());
    }
    c
}

/// Length of the checks section of `nbin` keys.
fn checks_len(nbin: u32) -> u64 {
    8 + (nbin as u64 * 32).div_ceil(PAGE as u64) * 4
}

// ---- reading -------------------------------------------------------------------

/// Derived files readers found corrupt (a CRC, a length, the decoding) since
/// the process started: each is logged once (`derived_corrupt`), read from
/// its blocks, and rebuilt by `thp2-derived fill` (which checks every file
/// in full, a few per pass).
pub static CORRUPT_SEEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Reports what a reader found about hour `name`'s file: a corrupt one is
/// counted and logged (once per hour and process); missing or stale ones
/// are the normal course.
pub fn report(name: &str, u: &Unusable) {
    use std::sync::{Mutex, OnceLock};
    let Unusable::Corrupt(why) = u else { return };
    CORRUPT_SEEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    static SEEN: OnceLock<Mutex<std::collections::HashSet<String>>> = OnceLock::new();
    if SEEN
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(name.to_owned())
    {
        eprintln!(
            "{}",
            serde_json::json!({"derived_corrupt": name, "why": why, "hint": "read from its blocks; thp2-derived fill rebuilds it"})
        );
    }
}

/// Where the sections of hour `name`'s file lie (`keys`, `texts`, `table`,
/// `creates`: offset and length), from its footer (tests).
#[doc(hidden)]
pub fn sections(dir: &Path, name: &str) -> Result<Vec<(&'static str, u64, u32)>, Unusable> {
    let (_, _, f) = tail(dir, name)?;
    Ok(vec![
        ("keys", f.dict_off, f.nbin * 32),
        ("texts", f.texts.0, f.texts.1),
        ("table", f.table.0, f.table.1),
        ("creates", f.creates.0, f.creates.1),
    ])
}

/// Drops the page cache of a file read once (a backfill reads every hour:
/// what token-api reads stays cached).
fn drop_cache(file: &File) {
    use std::os::fd::AsRawFd;
    // SAFETY: a valid descriptor, the whole file; advice only.
    unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
}

/// Why a derived file is not used (the hour is read from its blocks).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unusable {
    Missing,
    /// Built from another content, layout, rules or version.
    Stale(&'static str),
    /// A CRC, a length or the decoding failed.
    Corrupt(String),
    /// The file could not be opened or read now (too many open files, an
    /// I/O error): read from blocks, not reported as corrupt.
    Unreadable(String),
}
impl std::error::Error for Unusable {}
impl std::fmt::Display for Unusable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unusable::Missing => write!(f, "missing"),
            Unusable::Stale(w) => write!(f, "stale ({w})"),
            Unusable::Corrupt(e) => write!(f, "corrupt ({e})"),
            Unusable::Unreadable(e) => write!(f, "unreadable ({e})"),
        }
    }
}

#[derive(Clone, Debug)]
struct Footer {
    version: u32,
    rules: u32,
    seal: Content,
    hour: i64,
    revision: [u8; 32],
    layout: [u8; 32],
    rows: u64,
    trades: u64,
    chunks: u32,
    nbin: u32,
    dict_off: u64,
    texts: (u64, u32),
    table: (u64, u32),
    creates: (u64, u32),
    creates_crc: u32,
}

fn readable_version(v: u32) -> bool {
    v == VERSION_V3 || v == VERSION
}

/// The last [`FOOTER`] bytes of a file of an older version, whose footer
/// is 4 bytes shorter (version 1): stale, not corrupt.
fn older_footer(b: &[u8]) -> bool {
    b.len() == FOOTER
        && &b[4..8] == MAGIC
        && b[8..12] != VERSION.to_le_bytes()
        && b[8..12] != VERSION_V3.to_le_bytes()
}

fn footer(b: &[u8]) -> Result<Footer> {
    ensure!(b.len() == FOOTER && &b[..4] == MAGIC, "footer");
    let mut c = Cur(&b[4..]);
    let u32_ = |c: &mut Cur| -> Result<u32> { Ok(u32::from_le_bytes(c.take(4)?.try_into()?)) };
    let u64_ = |c: &mut Cur| -> Result<u64> { Ok(u64::from_le_bytes(c.take(8)?.try_into()?)) };
    let version = u32_(&mut c)?;
    let rules = u32_(&mut c)?;
    let has_seal = u32_(&mut c)? == 1;
    let hour = u64_(&mut c)? as i64;
    let revision: [u8; 32] = c.take(32)?.try_into()?;
    let layout: [u8; 32] = c.take(32)?.try_into()?;
    let seal: [u8; 32] = c.take(32)?.try_into()?;
    let rows = u64_(&mut c)?;
    let trades = u64_(&mut c)?;
    let _duplicates = u64_(&mut c)?;
    let chunks = u32_(&mut c)?;
    let nbin = u32_(&mut c)?;
    let dict_off = u64_(&mut c)?;
    let mut sec = || -> Result<(u64, u32)> { Ok((u64_(&mut c)?, u32_(&mut c)?)) };
    let texts = sec()?;
    let table = sec()?;
    let creates = sec()?;
    let creates_crc = u32_(&mut c)?;
    Ok(Footer {
        version,
        rules,
        seal: has_seal.then_some(seal),
        hour,
        revision,
        layout,
        rows,
        trades,
        chunks,
        nbin,
        dict_off,
        texts,
        table,
        creates,
        creates_crc,
    })
}

/// [`DerivedHour::open_blocks`] reads a file whole when the chunks wanted
/// are more than this many tenths of the chunks' bytes.
const WHOLE_TENTHS: u64 = 7;

/// Hours [`DerivedHour::open_blocks`] opened since the process started.
pub static OPENED_BLOCKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// A derived file read whole (one hour: about 10 MB on a real hour), or
/// only the parts a call needs ([`DerivedHour::open_blocks`]).
pub struct DerivedHour {
    /// The file's bytes from offset `base` on.
    data: Vec<u8>,
    base: u64,
    f: Footer,
    table: Vec<ChunkLoc>,
    /// Opened for some blocks only: what was read of the chunks and keys.
    part: Option<Part>,
}

/// What [`DerivedHour::open_blocks`] read besides the file's tail.
struct Part {
    /// Each chunk compressed (its CRC checked), when read.
    chunks: Vec<Option<Vec<u8>>>,
    /// Each page of keys ([`PAGE`] bytes), when read.
    pages: Vec<Option<Vec<u8>>>,
    /// The keys stored as text.
    texts: Vec<Key>,
}

fn read_all(file: &File) -> std::io::Result<Vec<u8>> {
    let len = file.metadata()?.len();
    let mut data = vec![0u8; len as usize];
    token_history::pread::read_exact_at(file, &mut data, 0)?;
    Ok(data)
}

/// Turns the kernel's readahead off for `file`: its readers read exactly
/// the ranges they need (and announce them, `will_need`), so a cold read of
/// a few chunks or pages reads nothing around them.
fn no_readahead(file: &File) {
    // SAFETY: valid descriptor; advice only.
    unsafe {
        libc::posix_fadvise(
            std::os::unix::io::AsRawFd::as_raw_fd(file),
            0,
            0,
            libc::POSIX_FADV_RANDOM,
        )
    };
}

/// An `anyhow` error of reading a file, as what it says of the file.
fn unusable(e: anyhow::Error) -> Unusable {
    match e.downcast::<Unusable>() {
        Ok(u) => u,
        Err(e) => Unusable::Corrupt(format!("{e:#}")),
    }
}

/// The chunk table (zstd), offsets from the file's start.
fn parse_table(z: &[u8], f: &Footer) -> Result<Vec<ChunkLoc>> {
    let t = token_history::zstd_ctx::decompress(z, (f.chunks as usize) * 48 + 64)?;
    let mut c = Cur(&t);
    let mut chunks = Vec::with_capacity(f.chunks as usize);
    let mut offset = 0u64;
    for _ in 0..f.chunks {
        let block = u32::try_from(c.uint()?)?;
        let length = u32::try_from(c.uint()?)?;
        let crc = u32::from_le_bytes(c.take(4)?.try_into()?);
        let trades = u32::try_from(c.uint()?)?;
        let runs = u32::try_from(c.uint()?)?;
        let t_min = unzz(c.uint()?);
        let t_max = unzz(c.uint()?);
        chunks.push(ChunkLoc {
            block,
            offset,
            length,
            crc,
            trades,
            runs,
            t_min,
            t_max,
        });
        offset += length as u64;
    }
    ensure!(c.done() && offset == f.dict_off, "chunk table");
    Ok(chunks)
}

/// The key ids a decompressed chunk names: its mints, quotes and, with
/// `traders`, traders (as [`decode_piece`] reads them).
fn chunk_ids(raw: &[u8], traders: bool, out: &mut Vec<u32>) -> Result<()> {
    let mut cur = Cur(raw);
    let nruns = cur.uint()? as usize;
    ensure!(nruns <= raw.len(), "runs");
    for _ in 0..nruns {
        out.push(u32::try_from(cur.uint()?)?);
        cur.uint()?;
        let ns = cur.uint()? as usize;
        ensure!(ns <= raw.len(), "rejected count");
        for _ in 0..ns {
            cur.uint()?;
        }
    }
    let mut s: Vec<Cur> = (0..STREAMS).map(|_| cur.stream()).collect::<Result<_>>()?;
    while !s[2].done() {
        out.push(u32::try_from(s[2].uint()?)?);
    }
    if traders {
        while !s[9].done() {
            let v = s[9].uint()?;
            if v > 0 {
                out.push(u32::try_from(v - 1)?);
            }
        }
    }
    Ok(())
}

/// Reads `ranges` (offset, length) of `file`: announced first when there
/// are several (a cold read waits on the disk once for all), then read.
fn read_ranges(file: &File, ranges: &[(u64, u64)]) -> std::io::Result<Vec<Vec<u8>>> {
    if ranges.len() > 1 {
        for &(off, n) in ranges {
            token_history::pread::will_need(file, off, n);
        }
    }
    ranges
        .iter()
        .map(|&(off, n)| {
            let mut b = vec![0u8; n as usize];
            token_history::pread::read_exact_at(file, &mut b, off)?;
            Ok(b)
        })
        .collect()
}

/// Runs of consecutive indexes of sorted, unique `ids`.
fn runs_of(ids: impl IntoIterator<Item = usize>) -> Vec<std::ops::Range<usize>> {
    let mut runs: Vec<std::ops::Range<usize>> = Vec::new();
    for i in ids {
        match runs.last_mut() {
            Some(r) if r.end == i => r.end = i + 1,
            _ => runs.push(i..i + 1),
        }
    }
    runs
}

impl DerivedHour {
    /// Reads and checks the file of hour `name` (its CRCs, not whether it
    /// is current: [`DerivedHour::check`]).
    pub fn open(dir: &Path, name: &str) -> Result<DerivedHour, Unusable> {
        let file = match File::open(path(dir, name)) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(Unusable::Missing),
            Err(e) => return Err(Unusable::Unreadable(e.to_string())),
        };
        let data = read_all(&file).map_err(|e| Unusable::Corrupt(e.to_string()))?;
        Self::parse(data).map_err(unusable)
    }

    /// [`DerivedHour::open`] for a call whose plans can count only trades
    /// of blocks `blocks` (and read traders only with `traders`): reads the
    /// chunks of those blocks ([`DerivedHour::has`]) and the pages of keys
    /// they name, not the rest. What it reads is checked as a partial read
    /// checks it ([`Partial`]: the table, the texts, each chunk and page
    /// read against its CRC, the creates against theirs) before any of it
    /// is used; the keys not read are left unknown ([`Keys::index_known`]),
    /// none of them is an id a chunk read names.
    pub fn open_blocks(
        dir: &Path,
        name: &str,
        blocks: &std::collections::BTreeSet<u32>,
        traders: bool,
    ) -> Result<DerivedHour, Unusable> {
        let corrupt = |e: anyhow::Error| Unusable::Corrupt(format!("{e:#}"));
        let io = |e: std::io::Error| Unusable::Corrupt(e.to_string());
        let (file, len, f) = tail(dir, name)?;
        no_readahead(&file);
        let end = len - FOOTER as u64;
        let keys_end = f
            .dict_off
            .checked_add(f.nbin as u64 * 32)
            .ok_or_else(|| Unusable::Corrupt("keys".into()))?;
        let nc = checks_len(f.nbin);
        let ((tx, tl), (ta, tal), (ca, cl)) = (f.texts, f.table, f.creates);
        if keys_end + nc != tx
            || tx + tl as u64 != ta
            || ta + tal as u64 != ca
            || ca + cl as u64 != end
        {
            return Err(Unusable::Corrupt("sections".into()));
        }
        // Checks, texts, table, creates and footer: one read.
        let mut data = vec![0u8; (len - keys_end) as usize];
        token_history::pread::read_exact_at(&file, &mut data, keys_end).map_err(io)?;
        let sect = |off: u64, n: u32| {
            &data[(off - keys_end) as usize..(off - keys_end) as usize + n as usize]
        };
        let checks = &data[..nc as usize];
        let u32_at = |i: usize| u32::from_le_bytes(checks[i * 4..i * 4 + 4].try_into().unwrap());
        if crc32fast::hash(sect(ta, tal)) != u32_at(0) {
            return Err(Unusable::Corrupt("table CRC".into()));
        }
        if crc32fast::hash(sect(tx, tl)) != u32_at(1) {
            return Err(Unusable::Corrupt("texts CRC".into()));
        }
        if crc32fast::hash(sect(ca, cl)) != f.creates_crc {
            return Err(Unusable::Corrupt("creates CRC".into()));
        }
        let table = parse_table(sect(ta, tal), &f).map_err(corrupt)?;
        let texts = (|| -> Result<Vec<Key>> {
            let mut c = Cur(sect(tx, tl));
            let n = c.uint()?;
            let mut texts = Vec::new();
            for _ in 0..n {
                texts.push(take_key(&mut c)?);
            }
            ensure!(c.done(), "texts");
            Ok(texts)
        })()
        .map_err(corrupt)?;
        // The chunks of the blocks, then the keys they name.
        let wanted = runs_of(
            table
                .iter()
                .enumerate()
                .filter(|(_, c)| blocks.contains(&c.block))
                .map(|(i, _)| i),
        );
        let spans: Vec<(u64, u64)> = wanted
            .iter()
            .map(|r| {
                let (a, b) = (&table[r.start], &table[r.end - 1]);
                (a.offset, b.offset + b.length as u64 - a.offset)
            })
            .collect();
        // Most of the chunks wanted: read whole (the keys too, most pages
        // then named), as `open` does.
        if spans.iter().map(|s| s.1).sum::<u64>() * 10 > f.dict_off * WHOLE_TENTHS {
            return Self::open(dir, name);
        }
        let read = read_ranges(&file, &spans).map_err(io)?;
        let mut chunks: Vec<Option<Vec<u8>>> = vec![None; table.len()];
        let mut ids = Vec::new();
        for (r, (b, &(off, _))) in wanted.iter().zip(read.iter().zip(&spans)) {
            for i in r.clone() {
                let c = &table[i];
                let at = (c.offset - off) as usize;
                let z = &b[at..at + c.length as usize];
                if crc32fast::hash(z) != c.crc {
                    return Err(Unusable::Corrupt(format!("chunk {i} CRC")));
                }
                let raw = token_history::zstd_ctx::decompress(z, MAX_CHUNK).map_err(corrupt)?;
                chunk_ids(&raw, traders, &mut ids).map_err(corrupt)?;
                // Held compressed (as a whole read holds its file): the
                // memory of an hour stays under its file's size.
                chunks[i] = Some(z.to_vec());
            }
        }
        let nbin = f.nbin as usize;
        let npages = (nbin * 32).div_ceil(PAGE);
        let mut want_pages: Vec<usize> = ids
            .iter()
            .filter(|&&id| (id as usize) < nbin)
            .map(|&id| id as usize * 32 / PAGE)
            .collect();
        want_pages.sort_unstable();
        want_pages.dedup();
        let page_runs = runs_of(want_pages);
        let spans: Vec<(u64, u64)> = page_runs
            .iter()
            .map(|r| {
                let a = r.start * PAGE;
                let b = (r.end * PAGE).min(nbin * 32);
                (f.dict_off + a as u64, (b - a) as u64)
            })
            .collect();
        let read = read_ranges(&file, &spans).map_err(io)?;
        let mut pages: Vec<Option<Vec<u8>>> = vec![None; npages];
        for (r, b) in page_runs.iter().zip(read) {
            for p in r.clone() {
                let at = (p - r.start) * PAGE;
                let page = &b[at..(at + PAGE).min(b.len())];
                if crc32fast::hash(page) != u32_at(2 + p) {
                    return Err(Unusable::Corrupt(format!("keys page {p} CRC")));
                }
                pages[p] = Some(page.to_vec());
            }
        }
        OPENED_BLOCKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(DerivedHour {
            data,
            base: keys_end,
            f,
            table,
            part: Some(Part {
                chunks,
                pages,
                texts,
            }),
        })
    }

    fn parse(data: Vec<u8>) -> Result<DerivedHour> {
        ensure!(data.len() >= FOOTER, "shorter than its footer");
        let fb = &data[data.len() - FOOTER..];
        if older_footer(fb) {
            return Err(Unusable::Stale("version").into());
        }
        if &fb[..4] != MAGIC {
            bail!("not a derived file");
        }
        let f = footer(fb)?;
        if !readable_version(f.version) {
            return Err(Unusable::Stale("version").into());
        }
        if f.rules != RULES {
            return Err(Unusable::Stale("rules").into());
        }
        let end = (data.len() - FOOTER) as u64;
        let range = |(off, len): (u64, u32)| -> Result<std::ops::Range<usize>> {
            let e = off.checked_add(len as u64).context("section")?;
            ensure!(e <= end, "section past the footer");
            Ok(off as usize..e as usize)
        };
        let dict = range((f.dict_off, f.nbin.checked_mul(32).context("keys")?))?;
        let checks = range((dict.end as u64, u32::try_from(checks_len(f.nbin))?))?;
        ensure!(checks.end as u64 == f.texts.0, "keys, checks then texts");
        ensure!(
            data[checks.clone()]
                == checks_of(
                    &data[dict.clone()],
                    &data[range(f.texts)?],
                    &data[range(f.table)?]
                )[..],
            "checks"
        );
        let (texts, table, creates) = (range(f.texts)?, range(f.table)?, range(f.creates)?);
        ensure!(
            texts.end == table.start && table.end == creates.start && creates.end as u64 == end,
            "sections"
        );
        let mut h = crc32fast::Hasher::new();
        h.update(&data[dict.start..creates.end]);
        h.update(&fb[..FOOTER - 4]);
        ensure!(h.finalize().to_le_bytes() == fb[FOOTER - 4..], "footer CRC");
        let chunks = parse_table(&data[table], &f)?;
        // Every chunk checked now: a corrupt one makes the hour fall back
        // before any of its trades is counted.
        for (i, c) in chunks.iter().enumerate() {
            let z = &data[c.offset as usize..(c.offset + c.length as u64) as usize];
            ensure!(crc32fast::hash(z) == c.crc, "chunk {i} CRC");
        }
        Ok(DerivedHour {
            data,
            base: 0,
            f,
            table: chunks,
            part: None,
        })
    }

    /// `Ok(())` when the file is current for the hour `files` planned,
    /// whose `hours.content_hash` is `seal`.
    pub fn check(&self, files: &HourFiles, seal: Content) -> Result<(), Unusable> {
        check_footer(&self.f, files, seal)?;
        for (c, b) in self.table.iter().zip(&files.blocks) {
            if c.block != b.id {
                return Err(Unusable::Stale("layout"));
            }
        }
        Ok(())
    }

    pub fn version(&self) -> u32 {
        self.f.version
    }
    pub fn trades(&self) -> u64 {
        self.f.trades
    }
    pub fn chunks(&self) -> usize {
        self.table.len()
    }
    /// Bytes held: the file, or what was read of it.
    pub fn bytes(&self) -> usize {
        self.data.len()
            + self.part.as_ref().map_or(0, |p| {
                p.chunks
                    .iter()
                    .chain(&p.pages)
                    .flatten()
                    .map(Vec::len)
                    .sum()
            })
    }
    /// Whether chunk `i` was read (every chunk of a file read whole).
    pub fn has(&self, i: usize) -> bool {
        self.part
            .as_ref()
            .is_none_or(|p| p.chunks.get(i).is_some_and(Option::is_some))
    }
    /// The bytes of the file at `off..off + len` (read).
    fn at(&self, off: u64, len: u64) -> &[u8] {
        &self.data[(off - self.base) as usize..(off + len - self.base) as usize]
    }

    /// The hour's addresses, ids as the chunks store them. Opened for some
    /// blocks: the keys of the pages not read are unknown (an id holds a
    /// placeholder that [`Keys::get`] never answers).
    pub(crate) fn keys(&self) -> Result<Keys> {
        let mut keys = Keys::default();
        if let Some(part) = &self.part {
            let nbin = self.f.nbin as usize;
            let mut known = Vec::with_capacity(nbin + part.texts.len());
            for id in 0..nbin {
                let (p, o) = (id * 32 / PAGE, id * 32 % PAGE);
                match &part.pages[p] {
                    Some(b) => {
                        keys.push_unique(Key::Bin(b[o..o + 32].try_into().unwrap()));
                        known.push(true);
                    }
                    None => {
                        keys.push_unique(Key::Text(Box::default()));
                        known.push(false);
                    }
                }
            }
            for k in &part.texts {
                keys.push_unique(k.clone());
                known.push(true);
            }
            keys.index_known(&known);
            return Ok(keys);
        }
        let d = self.at(self.f.dict_off, self.f.nbin as u64 * 32);
        for k in d.chunks_exact(32) {
            keys.push_unique(Key::Bin(k.try_into().unwrap()));
        }
        let t = self.at(self.f.texts.0, self.f.texts.1 as u64);
        let mut c = Cur(t);
        let n = c.uint()?;
        for _ in 0..n {
            keys.push_unique(take_key(&mut c)?);
        }
        ensure!(c.done(), "texts");
        keys.index();
        Ok(keys)
    }

    /// The hour's creations, addresses interned in `keys`.
    pub(crate) fn creates(&self, keys: &mut Keys) -> Result<Vec<Create>> {
        let (off, len) = self.f.creates;
        creates(self.at(off, len as u64), &self.f, keys)
    }

    /// Chunk `i` (block `i` of the hour), checked against its CRC (base
    /// columns only; `ctx.compute` does not need v4 extended columns; an
    /// error when it was not read: [`DerivedHour::has`]).
    pub(crate) fn piece(&self, i: usize, keys: &Keys) -> Result<Piece> {
        self.piece_mode(i, keys, false)
    }

    /// Chunk `i` with v4 extended columns and events decoded (when v4).
    pub(crate) fn piece_full(&self, i: usize, keys: &Keys) -> Result<Piece> {
        self.piece_mode(i, keys, true)
    }

    fn piece_mode(&self, i: usize, keys: &Keys, extended: bool) -> Result<Piece> {
        let c = self.table.get(i).context("chunk")?;
        let base = self.f.hour * HOUR_MS;
        let z = match &self.part {
            None => self.at(c.offset, c.length as u64),
            Some(p) => p
                .chunks
                .get(i)
                .and_then(Option::as_deref)
                .context("chunk not read")?,
        };
        let raw = token_history::zstd_ctx::decompress(z, MAX_CHUNK)?;
        decode_piece(&raw, c, base, keys.len() as u64, self.f.version, extended)
    }
}

/// The footer of a file (`len`: the file's length).
fn tail(dir: &Path, name: &str) -> Result<(File, u64, Footer), Unusable> {
    let corrupt = |e: anyhow::Error| Unusable::Corrupt(format!("{e:#}"));
    let file = match File::open(path(dir, name)) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(Unusable::Missing),
        Err(e) => return Err(Unusable::Unreadable(e.to_string())),
    };
    let len = file.metadata().map_err(|e| corrupt(e.into()))?.len();
    if len < FOOTER as u64 {
        return Err(Unusable::Corrupt("shorter than its footer".into()));
    }
    let mut fb = vec![0u8; FOOTER];
    token_history::pread::read_exact_at(&file, &mut fb, len - FOOTER as u64)
        .map_err(|e| corrupt(e.into()))?;
    if older_footer(&fb) {
        return Err(Unusable::Stale("version"));
    }
    let f = footer(&fb).map_err(corrupt)?;
    if !readable_version(f.version) {
        return Err(Unusable::Stale("version"));
    }
    if f.rules != RULES {
        return Err(Unusable::Stale("rules"));
    }
    Ok((file, len, f))
}

/// Whether a footer was written for the hour `files` planned, whose
/// content hash is `seal`.
fn check_footer(f: &Footer, files: &HourFiles, seal: Content) -> Result<(), Unusable> {
    if f.hour != files.hour {
        return Err(Unusable::Stale("hour"));
    }
    if f.revision != files.revision {
        return Err(Unusable::Stale("revision"));
    }
    if f.seal != seal {
        return Err(Unusable::Stale("seal"));
    }
    if f.rows != files.row.rows
        || f.chunks as usize != files.blocks.len()
        || f.layout != layout_digest(files.row.rows, &files.blocks)
    {
        return Err(Unusable::Stale("layout"));
    }
    Ok(())
}

/// Whether the hour's file is current (and at [`VERSION`]), from its footer
/// alone (its CRCs are checked when it is read).
pub fn current(dir: &Path, files: &HourFiles, seal: Content) -> Result<(), Unusable> {
    let (_, _, f) = tail(dir, &files.name)?;
    if f.version != VERSION {
        return Err(Unusable::Stale("version"));
    }
    check_footer(&f, files, seal)
}

/// Pages of a file's keys read together ([`Partial::key_pages`]), by page.
pub(crate) struct KeyPages(std::collections::HashMap<usize, Vec<u8>>);

/// What a current file's tail tells once checked (footer, chunk table,
/// texts, checks of the key pages: a few tens of KB): kept by a reader for
/// many hours without holding the file open ([`Partial::reopen`]).
pub struct Meta {
    /// The file it was read from (device, inode, length, change time):
    /// a reopened file is used only when it is that one.
    id: FileId,
    f: Footer,
    table: Vec<ChunkLoc>,
    /// Chunk of each block, when it is not the block id itself.
    by_block: Option<std::collections::HashMap<u32, usize>>,
    /// Keys stored as text (ids from `f.nbin`).
    texts: Vec<Key>,
    /// CRC32 of each page of the keys.
    pages: Vec<u32>,
    /// What it was checked against: the hour's row and content hash.
    pub row: token_history::thp2::HourRow,
    pub seal: Content,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileId {
    dev: u64,
    ino: u64,
    len: u64,
    ctime: (i64, i64),
    mtime: (i64, i64),
}

/// A derived file opened for reads of a few ranges: the kernel reads what
/// is asked for, no readahead around it (each range is asked for exactly).
fn open_ranges(p: &Path) -> std::io::Result<File> {
    let f = File::open(p)?;
    use std::os::fd::AsRawFd;
    // SAFETY: a valid descriptor; advice only.
    unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_RANDOM) };
    Ok(f)
}

impl FileId {
    fn of(file: &File) -> std::io::Result<FileId> {
        use std::os::unix::fs::MetadataExt;
        let m = file.metadata()?;
        Ok(FileId {
            dev: m.dev(),
            ino: m.ino(),
            len: m.len(),
            ctime: (m.ctime(), m.ctime_nsec()),
            mtime: (m.mtime(), m.mtime_nsec()),
        })
    }
}

/// Bytes read from the end of a file to open it, at first: its footer and,
/// on a real hour (70 to 200 KB from the checks to the end), the chunk
/// table, texts and checks too, in one read. Then what the last file opened
/// needed and a quarter more ([`TAIL_GUESS`]); a longer tail is read in two.
const TAIL: u64 = 256 << 10;
const TAIL_MAX: u64 = 1 << 20;
/// What the last file opened needed from its end (0: none opened yet).
static TAIL_GUESS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Bytes to read from the end of a file of `len` bytes to open it.
fn tail_len(len: u64) -> u64 {
    let last = TAIL_GUESS.load(std::sync::atomic::Ordering::Relaxed);
    let guess = if last == 0 {
        TAIL
    } else {
        (last + last / 4).next_multiple_of(4096).min(TAIL_MAX)
    };
    guess.clamp(FOOTER as u64, len)
}
/// Gaps between a token's chunks read rather than split (one read fewer).
const CHUNK_GAP: u64 = 0;
/// Gaps between pages of keys read rather than split.
const PAGE_GAP: u64 = 0;

impl Meta {
    /// Bytes this holds, about (a reader's cache is bounded by them).
    pub fn bytes(&self) -> usize {
        std::mem::size_of::<Meta>()
            + self.table.capacity() * std::mem::size_of::<ChunkLoc>()
            + self.by_block.as_ref().map_or(0, |m| m.capacity() * 16)
            + self.pages.capacity() * 4
            + self
                .texts
                .iter()
                .map(|k| {
                    std::mem::size_of::<Key>()
                        + match k {
                            Key::Bin(_) => 0,
                            Key::Text(t) => t.len(),
                        }
                })
                .sum::<usize>()
            + self.row.name.capacity()
            + self.row.receipt.capacity()
            + self.row.blocks_file.capacity()
    }
}

/// A current file opened for reads of a few chunks and addresses (a token's
/// blocks of the hour, its traders): its footer, chunk table, texts and
/// checks read once ([`Meta`]), each chunk and page of keys read and checked
/// when asked for. The file stays open while this lives: a rebuild (rename)
/// does not change what this one reads.
/// Most bytes of chunks one read of a token hints ahead.
const AHEAD_MAX: u64 = 4 << 20;

pub struct Partial {
    file: File,
    pub meta: std::sync::Arc<Meta>,
}

impl Partial {
    /// Opens the file of hour `hour` planned as `row`, current for its
    /// revision, its content hash `seal` and its block layout (the hour's
    /// `blocks` rows, read in one short transaction with its row). Serial
    /// I/O: the file's tail (one read on a real hour), then the index rows;
    /// the footer is checked first (a missing or stale file reads no row).
    pub fn open_planned(
        dir: &Path,
        db: &Connection,
        row: &token_history::thp2::HourRow,
        hour: i64,
        seal: Content,
    ) -> Result<Partial, Unusable> {
        let corrupt = |e: anyhow::Error| Unusable::Corrupt(format!("{e:#}"));
        let file = match open_ranges(&path(dir, &row.name)) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(Unusable::Missing),
            Err(e) => return Err(Unusable::Unreadable(e.to_string())),
        };
        let id = FileId::of(&file).map_err(|e| corrupt(e.into()))?;
        let len = id.len;
        if len < FOOTER as u64 {
            return Err(Unusable::Corrupt("shorter than its footer".into()));
        }
        let at = len - tail_len(len);
        let mut tail = vec![0u8; (len - at) as usize];
        token_history::pread::read_exact_at(&file, &mut tail, at).map_err(|e| corrupt(e.into()))?;
        let fb = &tail[tail.len() - FOOTER..];
        if older_footer(fb) {
            return Err(Unusable::Stale("version"));
        }
        let f = footer(fb).map_err(corrupt)?;
        // v3 files still serve the reads they hold ([`Partial::version`]).
        if !readable_version(f.version) {
            return Err(Unusable::Stale("version"));
        }
        if f.rules != RULES {
            return Err(Unusable::Stale("rules"));
        }
        // As `probe` did, before any index row is read.
        if f.hour != hour {
            return Err(Unusable::Stale("hour"));
        }
        if f.revision != row.revision() {
            return Err(Unusable::Stale("revision"));
        }
        if f.seal != seal {
            return Err(Unusable::Stale("seal"));
        }
        // The layout the file was cut along, from the hour's current rows
        // (`thp2::hour_files` without opening the blocks file).
        let (now, blocks) = layout_rows(db, hour).map_err(corrupt)?;
        let Some(now) = now.filter(|r| r.revision() == row.revision()) else {
            return Err(Unusable::Stale("revision"));
        };
        if blocks.len() as u64 != now.blocks {
            return Err(Unusable::Corrupt(format!("blocks of hour {hour}")));
        }
        if f.rows != now.rows
            || f.chunks as usize != blocks.len()
            || f.layout != layout_digest(now.rows, &blocks)
        {
            return Err(Unusable::Stale("layout"));
        }
        let keys_end = f
            .dict_off
            .checked_add(f.nbin as u64 * 32)
            .ok_or_else(|| Unusable::Corrupt("keys".into()))?;
        let end = len - FOOTER as u64;
        let (tx, tl) = f.texts;
        let (ta, tal) = f.table;
        let (ca, _) = f.creates;
        if keys_end + checks_len(f.nbin) != tx
            || tx + tl as u64 != ta
            || ta + tal as u64 != ca
            || ca > end
        {
            return Err(Unusable::Corrupt("sections".into()));
        }
        TAIL_GUESS.store(
            len - keys_end.min(len),
            std::sync::atomic::Ordering::Relaxed,
        );
        // Checks, texts and table: in the tail read, or one more read.
        let other;
        let b: &[u8] = if keys_end >= at {
            &tail[(keys_end - at) as usize..(ca - at) as usize]
        } else {
            let mut v = vec![0u8; (ca - keys_end) as usize];
            token_history::pread::read_exact_at(&file, &mut v, keys_end)
                .map_err(|e| corrupt(e.into()))?;
            other = v;
            &other
        };
        let nc = checks_len(f.nbin) as usize;
        let (checks, rest) = b.split_at(nc);
        let (texts_b, table_z) = rest.split_at(tl as usize);
        let u32_at = |i: usize| u32::from_le_bytes(checks[i * 4..i * 4 + 4].try_into().unwrap());
        if crc32fast::hash(table_z) != u32_at(0) {
            return Err(Unusable::Corrupt("table CRC".into()));
        }
        if crc32fast::hash(texts_b) != u32_at(1) {
            return Err(Unusable::Corrupt("texts CRC".into()));
        }
        let pages: Vec<u32> = (2..nc / 4).map(u32_at).collect();
        let (table, texts) = read_table(table_z, texts_b, &f).map_err(corrupt)?;
        for (c, b) in table.iter().zip(&blocks) {
            if c.block != b.id {
                return Err(Unusable::Stale("layout"));
            }
        }
        let by_block = table
            .iter()
            .enumerate()
            .any(|(i, c)| c.block as usize != i)
            .then(|| {
                table
                    .iter()
                    .enumerate()
                    .map(|(i, c)| (c.block, i))
                    .collect()
            });
        drop(tail);
        Ok(Partial {
            file,
            meta: std::sync::Arc::new(Meta {
                id,
                f,
                table,
                by_block,
                texts,
                pages,
                row: row.clone(),
                seal,
            }),
        })
    }

    /// The file `meta` was read from, opened again: `None` when the hour's
    /// file is now another one (rebuilt, removed).
    pub fn reopen(dir: &Path, meta: &std::sync::Arc<Meta>) -> Option<Partial> {
        let file = open_ranges(&path(dir, &meta.row.name)).ok()?;
        (FileId::of(&file).ok()? == meta.id).then(|| Partial {
            file,
            meta: meta.clone(),
        })
    }

    /// Format version of this file (`3` or `4`).
    pub(crate) fn version(&self) -> u32 {
        self.meta.f.version
    }

    /// Ids of the hour's addresses: `0..keys()`.
    pub(crate) fn keys(&self) -> u64 {
        self.meta.f.nbin as u64 + self.meta.texts.len() as u64
    }

    /// The chunk of block `id`.
    pub(crate) fn chunk_of(&self, id: u32) -> Option<usize> {
        match &self.meta.by_block {
            Some(m) => m.get(&id).copied(),
            None => ((id as usize) < self.meta.table.len()).then_some(id as usize),
        }
    }

    /// Chunks `chunks`, read together (the cache first, what it misses
    /// overlapped: a cold read waits on the disk about once for all of
    /// them, not once per chunk), each checked against its CRC.
    pub(crate) fn raw_chunks(&self, chunks: &[usize]) -> Result<Vec<Vec<u8>>> {
        let ranges = chunks
            .iter()
            .map(|&i| {
                let c = self.meta.table.get(i).context("chunk")?;
                Ok((c.offset, c.length as u64))
            })
            .collect::<Result<Vec<_>>>()?;
        let read = token_history::pread::read_slices(&self.file, &ranges, CHUNK_GAP)?.into_vecs();
        for (z, &i) in read.iter().zip(chunks) {
            ensure!(
                crc32fast::hash(z) == self.meta.table[i].crc,
                "chunk {i} CRC"
            );
        }
        Ok(read)
    }

    /// Chunk `i` decoded from its bytes `z` ([`Partial::raw_chunks`]):
    /// base columns, and with `extended` the v4 extended columns and events
    /// too (when the file is v4).
    pub(crate) fn decode(&self, i: usize, z: &[u8], extended: bool) -> Result<Piece> {
        let c = self.meta.table.get(i).context("chunk")?;
        let raw = token_history::zstd_ctx::decompress(z, MAX_CHUNK)?;
        decode_piece(
            &raw,
            c,
            self.meta.f.hour * HOUR_MS,
            self.keys(),
            self.meta.f.version,
            extended,
        )
    }

    /// Hints the chunks of blocks `ids` (contiguous chunks in one range, at
    /// most [`AHEAD_MAX`] bytes) through the process's read queue
    /// ([`token_history::pread::will_need_later`]): behind real reads, a
    /// small step at a time, as every other hint (`tag`: the hour).
    pub(crate) fn will_need_blocks(&self, dir: &Path, ids: &[u32], tag: i64) {
        let mut chunks: Vec<usize> = ids.iter().filter_map(|&b| self.chunk_of(b)).collect();
        chunks.sort_unstable();
        let mut ranges: std::collections::VecDeque<(u64, u64)> = Default::default();
        let mut left = AHEAD_MAX;
        for i in chunks {
            let c = &self.meta.table[i];
            let (o, n) = (c.offset, (c.length as u64).min(left));
            if n == 0 {
                break;
            }
            left -= n;
            match ranges.back_mut() {
                Some((a, l)) if o <= *a + *l => *l = (*l).max(o + n - *a),
                _ => ranges.push_back((o, n)),
            }
        }
        if ranges.is_empty() {
            return;
        }
        let work = token_history::read_queue::HintWork::Ranges {
            path: path(dir, &self.meta.row.name),
            ranges,
        };
        token_history::pread::will_need_later(token_history::read_queue::new_stream(), tag, work);
    }

    /// Compressed bytes of chunk `i`.
    pub(crate) fn chunk_len(&self, i: usize) -> u64 {
        self.meta.table.get(i).map_or(0, |c| c.length as u64)
    }

    /// `(offset, length, trades)` of chunk `i` in the file.
    pub(crate) fn chunk_loc(&self, i: usize) -> Option<(u64, u64, u32)> {
        self.meta
            .table
            .get(i)
            .map(|c| (c.offset, c.length as u64, c.trades))
    }

    /// The stored bytes of chunks `chunks`, read together: ranges closer
    /// than [`token_history::pread::GAP`] in one pread, the misses of the
    /// page cache overlapped through the read queue (`pread::read_packed`),
    /// each checked against its CRC (then [`Partial::decode`]).
    pub(crate) fn read_chunks(&self, chunks: &[usize]) -> Result<token_history::pread::Slices> {
        let ranges: Vec<(u64, u64)> = chunks
            .iter()
            .map(|&i| self.chunk_loc(i).map(|(o, l, _)| (o, l)).context("chunk"))
            .collect::<Result<_>>()?;
        let read =
            token_history::pread::read_packed(&self.file, &ranges, token_history::pread::GAP)?;
        for (k, &i) in chunks.iter().enumerate() {
            let (z, c) = (read.get(k), &self.meta.table[i]);
            ensure!(
                z.len() == c.length as usize && crc32fast::hash(z) == c.crc,
                "chunk {i} CRC"
            );
        }
        Ok(read)
    }

    /// The pages of keys holding `ids`, read together (merged ranges, the
    /// misses of the page cache overlapped: `pread::read_packed`) and
    /// checked; for [`Partial::addresses_in`].
    pub(crate) fn key_pages(&self, ids: &[u32]) -> Result<KeyPages> {
        let nbin = self.meta.f.nbin as usize;
        let mut pages: Vec<usize> = ids
            .iter()
            .filter(|&&id| id < self.meta.f.nbin)
            .map(|&id| id as usize * 32 / PAGE)
            .collect();
        pages.sort_unstable();
        pages.dedup();
        let ranges: Vec<(u64, u64)> = pages
            .iter()
            .map(|&p| {
                let start = p * PAGE;
                let end = (start + PAGE).min(nbin * 32);
                (self.meta.f.dict_off + start as u64, (end - start) as u64)
            })
            .collect();
        let raw =
            token_history::pread::read_packed(&self.file, &ranges, token_history::pread::GAP)?;
        let mut out = std::collections::HashMap::with_capacity(pages.len());
        for (k, &p) in pages.iter().enumerate() {
            let b = raw.get(k);
            ensure!(
                self.meta.pages.get(p) == Some(&crc32fast::hash(b)),
                "keys page {p} CRC"
            );
            out.insert(p, b.to_vec());
        }
        Ok(KeyPages(out))
    }

    /// The addresses of `ids` (sorted, unique), from `pages` (read by
    /// [`Partial::key_pages`]); a page it lacks is read as
    /// [`Partial::addresses`] reads it.
    pub(crate) fn addresses_in(&self, ids: &[u32], pages: &KeyPages) -> Result<Vec<Key>> {
        let nbin = self.meta.f.nbin;
        let mut out = Vec::with_capacity(ids.len());
        for &id in ids {
            if id >= nbin {
                out.push(
                    self.meta
                        .texts
                        .get((id - nbin) as usize)
                        .context("address id")?
                        .clone(),
                );
                continue;
            }
            let at = id as usize * 32;
            let p = at / PAGE;
            match pages.0.get(&p) {
                Some(b) => {
                    let o = at - p * PAGE;
                    out.push(Key::Bin(
                        b.get(o..o + 32).context("address id")?.try_into().unwrap(),
                    ));
                }
                None => out.extend(self.addresses(&[id])?),
            }
        }
        Ok(out)
    }

    /// The addresses of `ids` (sorted, unique), each page of keys read once
    /// (all of them together) and checked.
    pub(crate) fn addresses(&self, ids: &[u32]) -> Result<Vec<Key>> {
        let m = &self.meta;
        let nbin = m.f.nbin;
        let dict = nbin as usize * 32;
        let mut want: Vec<usize> = ids
            .iter()
            .filter(|&&id| id < nbin)
            .map(|&id| id as usize * 32 / PAGE)
            .collect();
        want.dedup();
        let ranges: Vec<(u64, u64)> = want
            .iter()
            .map(|&p| {
                let start = p * PAGE;
                let end = (start + PAGE).min(dict);
                (m.f.dict_off + start as u64, (end - start) as u64)
            })
            .collect();
        let read = token_history::pread::read_slices(&self.file, &ranges, PAGE_GAP)?;
        for (k, &p) in want.iter().enumerate() {
            ensure!(
                m.pages.get(p) == Some(&crc32fast::hash(read.get(k))),
                "keys page {p} CRC"
            );
        }
        let mut out = Vec::with_capacity(ids.len());
        let mut k = 0usize;
        for &id in ids {
            if id >= nbin {
                out.push(
                    m.texts
                        .get((id - nbin) as usize)
                        .context("address id")?
                        .clone(),
                );
                continue;
            }
            let at = id as usize * 32;
            let p = at / PAGE;
            while want[k] != p {
                k += 1;
            }
            let o = at - p * PAGE;
            out.push(Key::Bin(read.get(k)[o..o + 32].try_into().unwrap()));
        }
        Ok(out)
    }
}

/// The hour's row and its blocks' layout (ids, rows, first rows; no
/// offsets), read in one transaction.
fn layout_rows(
    db: &Connection,
    hour: i64,
) -> Result<(Option<token_history::thp2::HourRow>, Vec<BlockLoc>)> {
    let own = db.is_autocommit();
    if own {
        db.execute_batch("BEGIN")?;
    }
    let read = (|| -> Result<_> {
        let Some(row) = hour_row(db, hour)? else {
            return Ok((None, Vec::new()));
        };
        let mut st =
            db.prepare_cached("SELECT id,rows,row_start FROM blocks WHERE hour=?1 ORDER BY id")?;
        let blocks = st
            .query_map([hour], |r| {
                Ok(BlockLoc {
                    id: r.get(0)?,
                    offset: 0,
                    length: 0,
                    rows: r.get(1)?,
                    row_start: r.get(2)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok((Some(row), blocks))
    })();
    if own {
        let end = db.execute_batch(if read.is_ok() { "COMMIT" } else { "ROLLBACK" });
        if end.is_err() && !db.is_autocommit() {
            let _ = db.execute_batch("ROLLBACK");
        }
        if read.is_ok() {
            end?;
        }
    }
    read
}

/// The chunk table and texts of a file whose footer is `f`.
fn read_table(table_z: &[u8], texts_b: &[u8], f: &Footer) -> Result<(Vec<ChunkLoc>, Vec<Key>)> {
    let t = token_history::zstd_ctx::decompress(table_z, (f.chunks as usize) * 48 + 64)?;
    let mut c = Cur(&t);
    let mut table = Vec::with_capacity(f.chunks as usize);
    let mut offset = 0u64;
    for _ in 0..f.chunks {
        let block = u32::try_from(c.uint()?)?;
        let length = u32::try_from(c.uint()?)?;
        let crc = u32::from_le_bytes(c.take(4)?.try_into()?);
        let trades = u32::try_from(c.uint()?)?;
        let runs = u32::try_from(c.uint()?)?;
        let t_min = unzz(c.uint()?);
        let t_max = unzz(c.uint()?);
        table.push(ChunkLoc {
            block,
            offset,
            length,
            crc,
            trades,
            runs,
            t_min,
            t_max,
        });
        offset += length as u64;
    }
    ensure!(c.done() && offset == f.dict_off, "chunk table");
    let mut c = Cur(texts_b);
    let n = c.uint()?;
    let mut texts = Vec::new();
    for _ in 0..n {
        texts.push(take_key(&mut c)?);
    }
    ensure!(c.done(), "texts");
    Ok((table, texts))
}

/// The creations of a current file, from its tail only (footer, creates):
/// the pass that needs only them reads a few KB per hour.
pub(crate) fn read_creates(
    dir: &Path,
    name: &str,
    files: &HourFiles,
    seal: Content,
    keys: &mut Keys,
) -> Result<Vec<Create>, Unusable> {
    let corrupt = |e: anyhow::Error| Unusable::Corrupt(format!("{e:#}"));
    let (file, len, f) = tail(dir, name)?;
    check_footer(&f, files, seal)?;
    if f.creates.0 + f.creates.1 as u64 + FOOTER as u64 != len {
        return Err(Unusable::Corrupt("creates section".into()));
    }
    let mut z = vec![0u8; f.creates.1 as usize];
    token_history::pread::read_exact_at(&file, &mut z, f.creates.0)
        .map_err(|e| corrupt(e.into()))?;
    // Its own CRC: zstd frames are written without checksum, and a flipped
    // byte can decode (to other addresses).
    if crc32fast::hash(&z) != f.creates_crc {
        return Err(Unusable::Corrupt("creates CRC".into()));
    }
    creates(&z, &f, keys).map_err(corrupt)
}

fn creates(z: &[u8], f: &Footer, keys: &mut Keys) -> Result<Vec<Create>> {
    let raw = token_history::zstd_ctx::decompress(z, 64 << 20)?;
    let mut c = Cur(&raw);
    let n = c.uint()? as usize;
    ensure!(n <= raw.len(), "creates count");
    let base = f.hour * HOUR_MS;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let mint = keys.take(take_key(&mut c)?);
        let time = base + unzz(c.uint()?);
        let line = u32::try_from(c.uint()?)?;
        let creator = match c.byte()? {
            0 => None,
            1 => Some(keys.take(take_key(&mut c)?)),
            _ => bail!("creator flag"),
        };
        out.push(Create {
            mint,
            time,
            line,
            creator,
        });
    }
    ensure!(c.done(), "creates trailing bytes");
    Ok(out)
}

fn decode_piece(
    raw: &[u8],
    c: &ChunkLoc,
    base: i64,
    nkeys: u64,
    version: u32,
    extended: bool,
) -> Result<Piece> {
    let mut cur = Cur(raw);
    let nruns = cur.uint()? as usize;
    ensure!(nruns as u32 == c.runs, "runs");
    let mut p = Piece::new(c.block);
    p.runs.reserve_exact(nruns);
    let mut total = 0usize;
    for _ in 0..nruns {
        let mint = cur.uint()?;
        ensure!(mint < nkeys, "mint id");
        let n = u32::try_from(cur.uint()?)?;
        let ns = cur.uint()? as usize;
        ensure!(ns <= raw.len(), "rejected count");
        let mut skipped = Vec::with_capacity(ns);
        for _ in 0..ns {
            let v = cur.uint()?;
            skipped.push((v != 0).then(|| base + unzz(v - 1)));
        }
        total += n as usize;
        p.runs.push(Run {
            mint: mint as u32,
            n,
            skipped,
        });
    }
    ensure!(total == c.trades as usize, "trades");
    let mut s: Vec<Cur> = (0..STREAMS).map(|_| cur.stream()).collect::<Result<_>>()?;
    let extra: Option<Vec<Cur>> = if version >= VERSION {
        Some(
            (0..V4_STREAMS)
                .map(|_| cur.stream())
                .collect::<Result<_>>()?,
        )
    } else {
        None
    };
    ensure!(cur.done(), "chunk trailing bytes");
    let n = total;
    p.time.reserve_exact(n);
    p.side.reserve_exact(n);
    p.protocol.reserve_exact(n);
    p.quote.reserve_exact(n);
    p.quote_raw.reserve_exact(n);
    p.token_raw.reserve_exact(n);
    p.line.reserve_exact(n);
    p.op.reserve_exact(n);
    p.trader.reserve_exact(n);
    let flags = s[1].take(n)?;
    let tdec = s[5].take(n)?;
    let qdec = s[6].take(n)?;
    for &f in flags {
        p.side.push(f & 3);
        p.protocol.push(f >> 2);
    }
    p.token_decimals.extend_from_slice(tdec);
    p.quote_decimals.extend_from_slice(qdec);
    p.market_flags.reserve_exact(n);
    p.pos.reserve_exact(n);
    p.slot.reserve_exact(n);
    for r in &p.runs {
        let (mut pt, mut pl, mut pp, mut ps) = (base, 0i64, 0i64, 0i64);
        for _ in 0..r.n {
            pt += unzz(s[0].uint()?);
            p.time.push(pt);
            pl += unzz(s[7].uint()?);
            p.line.push(u32::try_from(pl)?);
            pp += unzz(s[11].uint()?);
            p.pos.push(if pp < 0 { NONE } else { u32::try_from(pp)? });
            p.market_flags.push(u16::try_from(s[10].uint()?)?);
            ps += unzz(s[12].uint()?);
            p.slot.push(u64::try_from(ps)?);
        }
    }
    for _ in 0..n {
        let q = s[2].uint()?;
        ensure!(q < nkeys, "quote id");
        p.quote.push(q as u32);
        p.quote_raw.push(s[3].uint()?);
        p.token_raw.push(s[4].uint()?);
        p.op.push(u16::try_from(s[8].uint()?)?);
        let t = s[9].uint()?;
        ensure!(t <= nkeys, "trader id");
        p.trader.push(if t == 0 { NONE } else { (t - 1) as u32 });
    }
    for x in &s {
        ensure!(x.done(), "stream trailing bytes");
    }
    if let (Some(&a), Some(&b)) = (p.time.iter().min(), p.time.iter().max()) {
        ensure!(a - base == c.t_min && b - base == c.t_max, "time bounds");
    }
    if extended && let Some(ex) = extra {
        p.pool = decode_pool_rle(ex[0].0, &p.runs, n, nkeys)?;
        p.vt_signed = decode_virtual_smart(ex[1].0, &p, false)?;
        p.vq_signed = decode_virtual_smart(ex[2].0, &p, true)?;
        p.tok_res = decode_real_resid(ex[3].0, &p, false)?;
        p.quo_res = decode_real_resid(ex[4].0, &p, true)?;
        let (pf, rf) = decode_fees(ex[5].0, &p.pool)?;
        p.pool_fee = pf;
        p.route_fee = rf;
        p.events = decode_events_separate(ex[6].0, base, nkeys)?;
        p.extended = true;
    }
    Ok(p)
}

// ---- building ------------------------------------------------------------------

/// What [`build_hour`] did.
#[derive(Clone, Debug, serde::Serialize)]
pub enum Built {
    Written(WriteStats),
    /// Already current.
    Current,
    /// Not stored, or changed while being read: nothing installed.
    Skipped(&'static str),
}

/// Writes and checks the derived files of a store (one per thread).
pub struct Builder {
    dir: PathBuf,
    all: AllHours,
    /// Hours before this one are read once (a backfill): their blocks and
    /// files leave the page cache after a build or a full check.
    cold_before: i64,
}

/// What [`Builder::verify`] found.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub enum Verified {
    /// The file holds exactly what the blocks give.
    Same,
    /// No usable file (missing, stale, corrupt).
    Unusable(String),
    /// The file is current but differs from the blocks (a builder or
    /// reader bug): the first difference.
    Differs(String),
    /// The hour is not stored.
    NotStored,
}

impl Builder {
    pub fn open(dir: &Path) -> Result<Builder> {
        Ok(Builder {
            dir: dir.to_owned(),
            all: AllHours::open(dir)?,
            cold_before: i64::MIN,
        })
    }

    /// Writes/checks derived files under `derived_dir` instead of the store
    /// directory (for read-only benchmarks).
    #[doc(hidden)]
    pub fn with_derived_dir(mut self, derived_dir: PathBuf) -> Self {
        self.dir = derived_dir;
        self
    }

    /// Hours before `hour` are cold: their pages are dropped once read
    /// ([`Builder::build`], [`Builder::check_full`]).
    pub fn set_cold_before(&mut self, hour: i64) {
        self.cold_before = hour;
    }

    /// The state of an hour's file, every CRC checked (the whole file read):
    /// `None` when the hour is not stored.
    pub fn check_full(&self, hour: i64) -> Result<Option<Result<(), Unusable>>> {
        let Some((files, seal)) = files_and_seal(&self.all, hour)? else {
            return Ok(None);
        };
        let r = DerivedHour::open(&self.dir, &files.name)
            .and_then(|d| {
                if d.version() != VERSION {
                    return Err(Unusable::Stale("version"));
                }
                d.check(&files, seal)
            })
            .and_then(|()| self.summary_state(hour, &files, true));
        if hour < self.cold_before
            && let Ok(f) = File::open(path(&self.dir, &files.name))
        {
            drop_cache(&f);
        }
        Ok(Some(r))
    }

    /// The sealed hours of the store, newest first.
    pub fn hours(&self) -> Result<Vec<i64>> {
        let mut st = self
            .all
            .store
            .db
            .prepare("SELECT hour FROM hours ORDER BY hour DESC")?;
        let v = st
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<i64>>>()?;
        Ok(v)
    }

    /// The state of an hour's file: `None` when the hour is not stored.
    pub fn status(&self, hour: i64) -> Result<Option<Result<(), Unusable>>> {
        let Some((files, seal)) = files_and_seal(&self.all, hour)? else {
            return Ok(None);
        };
        Ok(Some(
            current(&self.dir, &files, seal).and_then(|()| self.summary_state(hour, &files, false)),
        ))
    }

    /// The hour's `summary.t2`: its head and creations (`full`: the whole
    /// file decoded), current for the hour's revision and content hash. A
    /// missing, stale or corrupt summary makes the hour due for `build`,
    /// which rewrites the summary alone when `cols.t2` is current.
    fn summary_state(&self, hour: i64, files: &HourFiles, full: bool) -> Result<(), Unusable> {
        use token_history::derived_summary as summary;
        let db = &self.all.store.db;
        let r = if full {
            summary::read(&self.dir, db, hour, &files.row).map(|_| ())
        } else {
            summary::read_creates(&self.dir, db, hour, &files.row).map(|_| ())
        };
        r.map_err(|u| match u {
            summary::Unusable::Missing => Unusable::Missing,
            summary::Unusable::Stale => Unusable::Stale("summary"),
            summary::Unusable::Corrupt(e) => Unusable::Corrupt(format!("summary: {e}")),
        })
    }

    /// Bytes of the hour's file (0 without one).
    pub fn bytes(&self, name: &str) -> u64 {
        std::fs::metadata(path(&self.dir, name)).map_or(0, |m| m.len())
    }

    /// The name of a stored hour.
    pub fn name(&self, hour: i64) -> Result<Option<String>> {
        Ok(hour_row(&self.all.store.db, hour)?.map(|r| r.name))
    }

    /// Builds the hour's file unless it is current (or with `force`).
    pub fn build(&mut self, hour: i64, force: bool) -> Result<Built> {
        build_hour(
            &self.dir,
            &mut self.all,
            hour,
            force,
            hour < self.cold_before,
            VERSION,
        )
    }

    /// Tests only: writes a v3 `cols.t2` for `hour` (to verify backward
    /// compatibility with old-version files).
    #[doc(hidden)]
    pub fn build_v3(&mut self, hour: i64) -> Result<Built> {
        build_hour(&self.dir, &mut self.all, hour, true, false, VERSION_V3)
    }

    /// Reads the hour from its blocks and compares with its current file.
    pub fn verify(&mut self, hour: i64) -> Result<Verified> {
        let Some((files, seal)) = files_and_seal(&self.all, hour)? else {
            return Ok(Verified::NotStored);
        };
        let (keys, pieces, creates) = match read_hour(&self.dir, &files, seal) {
            Ok(x) => x,
            Err(u) => return Ok(Verified::Unusable(u.to_string())),
        };
        let Some(h) = self.all.read(&files, &|| false)? else {
            return Ok(Verified::NotStored);
        };
        Ok(
            match compare(&h.keys, &h.pieces, &h.creates, &keys, &pieces, &creates) {
                None => Verified::Same,
                Some(d) => Verified::Differs(d),
            },
        )
    }
}

/// The first difference between two readings of an hour, addresses
/// compared by value (their ids differ).
fn compare(
    ka: &Keys,
    pa: &[Piece],
    ca: &[Create],
    kb: &Keys,
    pb: &[Piece],
    cb: &[Create],
) -> Option<String> {
    if pa.len() != pb.len() {
        return Some(format!("pieces {} != {}", pa.len(), pb.len()));
    }
    let key =
        |k: &Keys, id: u32| (id != crate::compute::hour::NONE).then(|| k.list[id as usize].clone());
    for (i, (a, b)) in pa.iter().zip(pb).enumerate() {
        if a.block != b.block || a.runs.len() != b.runs.len() || a.len() != b.len() {
            return Some(format!("piece {i}: shape"));
        }
        for (r, s) in a.runs.iter().zip(&b.runs) {
            if key(ka, r.mint) != key(kb, s.mint) || r.n != s.n || r.skipped != s.skipped {
                return Some(format!("piece {i}: run"));
            }
        }
        for j in 0..a.len() {
            let same = a.time[j] == b.time[j]
                && a.side[j] == b.side[j]
                && a.protocol[j] == b.protocol[j]
                && key(ka, a.quote[j]) == key(kb, b.quote[j])
                && a.quote_raw[j] == b.quote_raw[j]
                && a.token_raw[j] == b.token_raw[j]
                && a.token_decimals[j] == b.token_decimals[j]
                && a.quote_decimals[j] == b.quote_decimals[j]
                && a.line[j] == b.line[j]
                && a.op[j] == b.op[j]
                && key(ka, a.trader[j]) == key(kb, b.trader[j])
                && a.market_flags[j] == b.market_flags[j]
                && a.pos[j] == b.pos[j]
                && a.slot[j] == b.slot[j];
            if !same {
                return Some(format!("piece {i}: trade {j}"));
            }
            if b.extended {
                let same_ext = key(ka, a.pool[j]) == key(kb, b.pool[j])
                    && a.tok_res[j] == b.tok_res[j]
                    && a.quo_res[j] == b.quo_res[j]
                    && a.vt_signed[j] == b.vt_signed[j]
                    && a.vq_signed[j] == b.vq_signed[j]
                    && a.pool_fee[j] == b.pool_fee[j]
                    && a.route_fee[j] == b.route_fee[j];
                if !same_ext {
                    return Some(format!("piece {i}: trade ext {j}"));
                }
            }
        }
        if b.extended {
            if a.events.len() != b.events.len() {
                return Some(format!(
                    "piece {i}: events {} != {}",
                    a.events.len(),
                    b.events.len()
                ));
            }
            for (j, (ea, eb)) in a.events.iter().zip(&b.events).enumerate() {
                let same_ev = key(ka, ea.mint) == key(kb, eb.mint)
                    && ea.event == eb.event
                    && ea.protocol == eb.protocol
                    && ea.time == eb.time
                    && ea.line == eb.line
                    && ea.slot == eb.slot
                    && ea.pos == eb.pos
                    && key(ka, ea.pool) == key(kb, eb.pool)
                    && key(ka, ea.trader) == key(kb, eb.trader)
                    && key(ka, ea.quote) == key(kb, eb.quote)
                    && ea.token_raw == eb.token_raw
                    && ea.quote_raw == eb.quote_raw
                    && ea.token_decimals == eb.token_decimals
                    && ea.quote_decimals == eb.quote_decimals
                    && ea.market_flags == eb.market_flags
                    && ea.vt_signed == eb.vt_signed
                    && ea.vq_signed == eb.vq_signed
                    && ea.tok_res == eb.tok_res
                    && ea.quo_res == eb.quo_res
                    && ea.pool_fee_bits == eb.pool_fee_bits
                    && ea.route_fee_bits == eb.route_fee_bits;
                if !same_ev {
                    return Some(format!("piece {i}: event {j}"));
                }
            }
        }
    }
    let creates = |k: &Keys, c: &[Create]| -> Vec<_> {
        c.iter()
            .map(|c| {
                (
                    key(k, c.mint),
                    c.time,
                    c.line,
                    c.creator.and_then(|x| key(k, x)),
                )
            })
            .collect()
    };
    if creates(ka, ca) != creates(kb, cb) {
        return Some("creations".into());
    }
    None
}

/// Builds the derived file of sealed `hour` (unless current, every CRC
/// checked, or with `force`),
/// installs it (rename) only if the hour still has the revision and content hash
/// it was read at, checked before and after the rename.
fn build_hour(
    dir: &Path,
    scan: &mut AllHours,
    hour: i64,
    force: bool,
    cold: bool,
    version: u32,
) -> Result<Built> {
    let Some((files, seal)) = files_and_seal(scan, hour)? else {
        return Ok(Built::Skipped("not stored"));
    };
    // The whole file checked (every CRC): a corrupt chunk or older version is rebuilt.
    let cols_ok = !force
        && DerivedHour::open(dir, &files.name)
            .and_then(|d| {
                if d.version() != version {
                    return Err(Unusable::Stale("version"));
                }
                d.check(&files, seal)
            })
            .is_ok();
    let summary_ok = !force
        && token_history::derived_summary::read(dir, &scan.store.db, hour, &files.row).is_ok();
    if cols_ok && summary_ok {
        return Ok(Built::Current);
    }
    let read = scan.read(&files, &|| false);
    if cold {
        drop_cache(&files.file);
    }
    let Some(mut h) = read? else {
        return Ok(Built::Skipped("stopped"));
    };
    let current = |db: &Connection| -> Result<bool> {
        Ok(
            hour_row(db, hour)?.is_some_and(|r| r.revision() == files.revision)
                && content_hash(db, hour)? == seal,
        )
    };
    // The summary: the hour's token rows (its curves) as the index holds
    // them now, written for this revision and content hash only.
    if !summary_ok {
        let creates = std::mem::take(&mut h.create_rows);
        match token_history::derived_summary::of_index(&scan.store, hour, creates)? {
            Some(sm) if sm.revision == files.revision && sm.seal == seal => {
                token_history::derived_summary::write(dir, &files.name, &sm)?;
                // A re-seal between the index read and the rename (its
                // directory removed, then recreated by this write) leaves a
                // summary readers reject; removed all the same.
                if !current(&scan.store.db)? {
                    std::fs::remove_file(token_history::derived_summary::path(dir, &files.name))
                        .ok();
                    return Ok(Built::Skipped("changed while installed"));
                }
            }
            _ => return Ok(Built::Skipped("changed while read")),
        }
    }
    if cols_ok {
        return Ok(Built::Current);
    }
    let hdir = hour_dir(dir, &files.name);
    std::fs::create_dir_all(&hdir)?;
    let tmp = hdir.join(BUILDING);
    let st = match write_version(&tmp, &files, seal, &h, version) {
        Ok(st) => st,
        Err(e) => {
            std::fs::remove_file(&tmp).ok();
            return Err(e);
        }
    };
    if !current(&scan.store.db)? {
        std::fs::remove_file(&tmp).ok();
        return Ok(Built::Skipped("changed while read"));
    }
    let target = path(dir, &files.name);
    rename_durable(&tmp, &target)?;
    if cold && let Ok(f) = File::open(&target) {
        drop_cache(&f);
    }
    // A re-seal in between leaves a file readers reject (its content hash is not
    // the hour's); removed here all the same.
    if !current(&scan.store.db)? {
        std::fs::remove_file(&target).ok();
        return Ok(Built::Skipped("changed while installed"));
    }
    Ok(Built::Written(st))
}

/// Removes the derived file of an hour (and a build left over).
pub fn remove(dir: &Path, name: &str) {
    std::fs::remove_dir_all(hour_dir(dir, name)).ok();
}

/// Reads the derived file of `files`' hour back into pieces (every chunk),
/// with its keys and creations (checks).
pub(crate) fn read_hour(
    dir: &Path,
    files: &HourFiles,
    seal: Content,
) -> Result<(Keys, Vec<Piece>, Vec<Create>), Unusable> {
    let d = DerivedHour::open(dir, &files.name)?;
    d.check(files, seal)?;
    let corrupt = |e: anyhow::Error| Unusable::Corrupt(format!("{e:#}"));
    let mut keys = d.keys().map_err(corrupt)?;
    let mut pieces = Vec::with_capacity(d.chunks());
    for i in 0..d.chunks() {
        pieces.push(d.piece_full(i, &keys).map_err(corrupt)?);
    }
    let creates = d.creates(&mut keys).map_err(corrupt)?;
    Ok((keys, pieces, creates))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The decoders as they were (SipHash map, `i128` flow): the reference.
    fn old_virtual(bytes: &[u8], p: &Piece, is_quote: bool) -> Result<Vec<i64>> {
        let mut c = Cur(bytes);
        let n = p.time.len();
        let mut out = vec![0i64; n];
        let mut last: HashMap<u32, i64> = HashMap::new();
        let mut i = 0;
        while i < n {
            let (pool, line, proto) = (p.pool[i], p.line[i], p.protocol[i]);
            let mut j = i + 1;
            while j < n && p.pool[j] == pool && p.line[j] == line {
                j += 1;
            }
            let pred = match last.get(&pool).copied() {
                None => 0i64,
                Some(pv) if proto == 0 => {
                    (pv as i128).wrapping_add(old_flow(p, i, j, is_quote)) as i64
                }
                Some(pv) => pv,
            };
            let v = pred.wrapping_add(unzz(c.uint()?));
            out[i..j].fill(v);
            last.insert(pool, v);
            i = j;
        }
        ensure!(c.done(), "virtual_smart trailing");
        Ok(out)
    }

    fn old_flow(p: &Piece, i: usize, j: usize, is_quote: bool) -> i128 {
        let mut flow: i128 = 0;
        for k in i..j {
            if is_quote {
                if p.side[k] == 0 {
                    flow += p.quote_raw[k] as i128;
                } else {
                    flow -= p.quote_raw[k] as i128;
                }
            } else if p.side[k] == 0 {
                flow -= p.token_raw[k] as i128;
            } else {
                flow += p.token_raw[k] as i128;
            }
        }
        flow
    }

    fn old_real(bytes: &[u8], p: &Piece, is_quote: bool) -> Result<Vec<u64>> {
        let mut c = Cur(bytes);
        let n = p.time.len();
        let mut out = vec![0u64; n];
        let mut last: HashMap<u32, u64> = HashMap::new();
        let mut i = 0;
        while i < n {
            let (pool, line) = (p.pool[i], p.line[i]);
            let mut j = i + 1;
            while j < n && p.pool[j] == pool && p.line[j] == line {
                j += 1;
            }
            let pred = match last.get(&pool).copied() {
                None => 0u64,
                Some(pv) => (pv as i128).wrapping_add(old_flow(p, i, j, is_quote)) as u64,
            };
            let v = pred.wrapping_add(unzz(c.uint()?) as u64);
            out[i..j].fill(v);
            last.insert(pool, v);
            i = j;
        }
        ensure!(c.done(), "real_resid trailing");
        Ok(out)
    }

    fn old_fees(b: &[u8], pool: &[u32]) -> Result<(Vec<u64>, Vec<u64>)> {
        let mut at = 0;
        let mut last: HashMap<u32, (u64, u64)> = HashMap::new();
        let (mut pf, mut rf) = (Vec::new(), Vec::new());
        for &pl in pool {
            let tag = *b.get(at).context("fees truncated")?;
            at += 1;
            let (a, c) = if tag == 0 {
                *last.get(&pl).context("fees missing previous pool")?
            } else {
                ensure!(tag == 1 && at + 16 <= b.len(), "fees entry");
                let a = u64::from_le_bytes(b[at..at + 8].try_into()?);
                let c = u64::from_le_bytes(b[at + 8..at + 16].try_into()?);
                at += 16;
                last.insert(pl, (a, c));
                (a, c)
            };
            pf.push(a);
            rf.push(c);
        }
        ensure!(at == b.len(), "fees trailing");
        Ok((pf, rf))
    }

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    /// A value near the edges of 64 bits as often as an ordinary one.
    fn edge(r: &mut Rng) -> u64 {
        match r.below(6) {
            0 => u64::MAX - r.below(3),
            1 => i64::MAX as u64 + r.below(3) - 1,
            2 => r.below(3),
            3 => r.next(),
            _ => r.below(1 << 40),
        }
    }

    fn piece(r: &mut Rng, n: usize, pools: u64) -> Piece {
        let mut p = Piece::default();
        let mut line = 0u32;
        let mut pool = 0u32;
        for _ in 0..n {
            // Runs of one pool, some rows sharing a line.
            if r.below(3) == 0 {
                pool = r.below(pools) as u32;
            }
            if r.below(2) == 0 {
                line += 1;
            }
            p.time.push(0);
            p.pool.push(pool);
            p.line.push(line);
            p.protocol.push(r.below(2) as u8);
            p.side.push(r.below(2) as u8);
            p.token_raw.push(edge(r));
            p.quote_raw.push(edge(r));
            let v = edge(r);
            p.vt_signed.push(v as i64);
            p.vq_signed.push(edge(r) as i64);
            p.tok_res.push(edge(r));
            p.quo_res.push(v);
            let f = if r.below(4) == 0 { edge(r) } else { 25 };
            p.pool_fee.push(f);
            p.route_fee.push(r.below(2));
        }
        // One value per (pool, line) row, as the provider gives.
        for i in 1..n {
            if p.pool[i] == p.pool[i - 1] && p.line[i] == p.line[i - 1] {
                p.vt_signed[i] = p.vt_signed[i - 1];
                p.vq_signed[i] = p.vq_signed[i - 1];
                p.tok_res[i] = p.tok_res[i - 1];
                p.quo_res[i] = p.quo_res[i - 1];
            }
        }
        p
    }

    /// The decoders give what the old ones gave, on what the encoders write
    /// and on any bytes (errors included), with values at the 64-bit edges.
    #[test]
    fn reserve_and_fee_decoders_match_the_reference() {
        let mut r = Rng(0x9e37_79b9_7f4a_7c15);
        for round in 0..3000 {
            let n = r.below(80) as usize;
            let pools = 1 + r.below(6);
            let p = piece(&mut r, n, pools);
            for q in [false, true] {
                let z = encode_virtual_smart(&p, q).unwrap();
                let v = decode_virtual_smart(&z, &p, q).unwrap();
                assert_eq!(
                    v,
                    if q { &p.vq_signed } else { &p.vt_signed }[..],
                    "round {round}"
                );
                assert_eq!(v, old_virtual(&z, &p, q).unwrap());
                let z = encode_real_resid(&p, q).unwrap();
                let v = decode_real_resid(&z, &p, q).unwrap();
                assert_eq!(
                    v,
                    if q { &p.quo_res } else { &p.tok_res }[..],
                    "round {round}"
                );
                assert_eq!(v, old_real(&z, &p, q).unwrap());
                // Any bytes: same values or both errors.
                let junk: Vec<u8> = (0..r.below(3 * n as u64 + 2))
                    .map(|_| r.next() as u8)
                    .collect();
                let ok = |a: Result<Vec<i64>>, b: Result<Vec<i64>>| assert_eq!(a.ok(), b.ok());
                ok(
                    decode_virtual_smart(&junk, &p, q),
                    old_virtual(&junk, &p, q),
                );
                assert_eq!(
                    decode_real_resid(&junk, &p, q).ok(),
                    old_real(&junk, &p, q).ok()
                );
            }
            let z = encode_fees(&p);
            let (pf, rf) = decode_fees(&z, &p.pool).unwrap();
            assert_eq!((&pf, &rf), (&p.pool_fee, &p.route_fee), "round {round}");
            assert_eq!(old_fees(&z, &p.pool).unwrap(), (pf, rf));
            let mut junk = z.clone();
            if !junk.is_empty() {
                let k = r.below(junk.len() as u64) as usize;
                junk[k] = r.below(3) as u8;
            }
            assert_eq!(
                decode_fees(&junk, &p.pool).ok(),
                old_fees(&junk, &p.pool).ok()
            );
        }
    }
}
