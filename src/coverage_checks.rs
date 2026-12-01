//! Completeness checks of a sealed hour (`coverage.checks`,
//! `docs/FUNCTIONS.md` « Vérifications de complétude »): one small file per
//! hour, `derived/<name>/checks.t2`, written by `thp2-derived fill`
//! (`history_columns::checks`) from the hour's pre-decoded columns, read
//! here by `serve::query` when a read asks for `with_checks`.
//!
//! What the provider loses silently (restarts, transactions landed again
//! after a skipped slot, blocks never sent) shows in the pools' token
//! reserve chains: the reserve after a row is the one after the pool's
//! previous row moved by the row's tokens. The file counts, per hour and
//! per mint, the rows whose reserve does not follow (`breaks`), those a
//! provider slip explains with nothing missing (`flips`: the reserve moved
//! the other way; reorder pairs: two breaks cancelling within 4 slots), the
//! rows rebuilt from the chain (`repaired`), the `notFinalized` rows of
//! `order.t2` and their slots, and the pools whose chain cannot be checked
//! (`unverified`). A break between a pool's last row of an earlier hour and
//! its first row of this one counts in this hour: the builder reads the
//! pool's state after its last earlier row from the earlier hour's file
//! (its pool table).
//!
//! Layout: `head | counts | pools | CRC32(head, counts) | CRC32(all)`.
//! - head: `"THCK"`, version, rules, hour, the hour's content revision and
//!   content hash, the previous hour's (presence, revision, content hash,
//!   the chain digest of its file), `order.t2` (presence, digest of its
//!   tail), this file's chain digest, lengths (compressed and raw) of the
//!   two sections;
//! - counts (zstd): the mints with a count other than zero, by a 64-bit
//!   hash of their address ([`pool_hash`]), sorted, each with its
//!   [`Counts`] (the hour's own counts are in the head);
//! - pools (zstd, for the builder only): each pool of the hour, by a 64-bit
//!   hash of its address, with its token reserve after its last row (and
//!   the fees that reserve leaves out, inverted pools), the slot of that
//!   row, and its trailing break when it ended on one.
//!
//! A reader reads the head and counts only. It uses the file when it is
//! current: same hour revision and content hash, and the previous hour as
//! recorded (or removed since: retention). `fill` also checks the chain
//! digest of the previous hour's file and `order.t2`, and rewrites stale
//! files, oldest first (a file depends on the earlier hours' pool tables:
//! the chain digest of a file covers its own pool table and the previous
//! one's digest).
use crate::thp2::{DERIVED_DIR, HourRow, hour_row};
use anyhow::{Context, Result, ensure};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

pub const FILE: &str = "checks.t2";
/// A file being written (renamed into place once synced).
pub const BUILDING: &str = "checks.build.t2";
const MAGIC: &[u8; 4] = b"THCK";
pub const VERSION: u32 = 2;
/// Version of the checks' rules (what counts as a break, a flip, an
/// unverified pool): the high half of a file's `rules`, its low half the
/// rules of the rows read (`history_columns::derived::RULES`). Readers
/// check the high half, `fill` both.
pub const RULES: u32 = 2;
/// Head bytes: magic, version, rules, hour, revision, content (flag +
/// hash), previous hour (flag, revision, content flag + hash, chain),
/// order (flag + digest), chain, four section lengths, the hour's
/// [`Counts`] (`u64` each) and a CRC32 of the head before it.
pub const HEAD: usize =
    4 + 4 + 4 + 8 + 32 + 33 + (1 + 32 + 33 + 32) + 33 + 32 + 16 + 8 * Counts::N + 4;
const MAX_SECTION: usize = 256 << 20;

pub fn path(dir: &Path, name: &str) -> PathBuf {
    dir.join(DERIVED_DIR).join(name).join(FILE)
}

/// Counters of an hour, or of one mint in an hour.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    /// Rows whose token reserve does not follow from the pool's previous
    /// row (that row in an earlier hour included), a provider slip not
    /// explaining it.
    pub breaks: u64,
    /// Breaks a provider slip explains, nothing missing: the reserve moved
    /// by −delta instead of +delta, or two consecutive breaks of a pool
    /// cancelling within 4 slots (each counts).
    pub flips: u64,
    /// The first row of a pool in this hour cancels the previous hour's
    /// last break of the pool (a reorder pair across the hour): not in
    /// `breaks`; the earlier break is in that hour's `breaks`.
    pub across: u64,
    /// Provider rows rebuilt from the chain (`_repairedFrom: "chain"`).
    pub repaired: u64,
    /// Rows `notFinalized` in `order.t2` (0 without it).
    pub not_finalized: u64,
    /// Their distinct slots.
    pub dropped_slots: u64,
    /// Pools whose chain this hour cannot be checked: their first row has
    /// no earlier state (`no_prior`), a row cannot be judged (`unchecked`:
    /// no reserves, unknown fee rate, a multi-operation row of an inverted
    /// pool), or their protocol has no reserve equation (`other_protocol`).
    pub no_prior: u64,
    pub unchecked: u64,
    pub other_protocol: u64,
    /// Links not verified, their pool otherwise checked: a break (not a
    /// sign flip, not in a reorder pair) on a row of one trade operation of
    /// an inverted pool (its provider reserve follows the fee rule on most
    /// rows only), not counted in `breaks`.
    pub unverified_links: u64,
}

impl Counts {
    pub const N: usize = 10;
    fn fields(&self) -> [u64; Self::N] {
        [
            self.breaks,
            self.flips,
            self.across,
            self.repaired,
            self.not_finalized,
            self.dropped_slots,
            self.no_prior,
            self.unchecked,
            self.other_protocol,
            self.unverified_links,
        ]
    }
    fn from_fields(f: [u64; Self::N]) -> Counts {
        Counts {
            breaks: f[0],
            flips: f[1],
            across: f[2],
            repaired: f[3],
            not_finalized: f[4],
            dropped_slots: f[5],
            no_prior: f[6],
            unchecked: f[7],
            other_protocol: f[8],
            unverified_links: f[9],
        }
    }
    pub fn is_zero(&self) -> bool {
        self.fields().iter().all(|&v| v == 0)
    }
    pub fn add(&mut self, o: &Counts) {
        let (a, b) = (self.fields(), o.fields());
        *self = Counts::from_fields(std::array::from_fn(|i| a[i] + b[i]));
    }
    pub fn unverified(&self) -> u64 {
        self.no_prior + self.unchecked + self.other_protocol
    }
}

/// A pool's state after its last row of an hour.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PoolEnd {
    /// Token reserve after the row (`None`: the row had none).
    pub reserve: Option<u64>,
    /// The token fees that reserve may leave out (`[0]` but for inverted
    /// pools); `None`: unknown (the next row cannot be judged).
    pub fee: Option<Vec<i128>>,
    /// Slot of the row.
    pub slot: u64,
    /// The pool's last link was a break not explained in the hour:
    /// (residual, tolerance, slot of the row before it).
    pub trail: Option<(i128, i128, u64)>,
}

/// A stored hour's identity: its content revision and content hash.
pub type Identity = ([u8; 32], Option<[u8; 32]>);

/// What a file was computed from.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Deps {
    pub revision: [u8; 32],
    pub seal: Option<[u8; 32]>,
    /// The previous hour: revision, content hash, chain digest of its file.
    #[allow(clippy::type_complexity)]
    pub prev: Option<([u8; 32], Option<[u8; 32]>, [u8; 32])>,
    /// Digest of the tail of `order.t2` when the counts include it.
    pub order: Option<[u8; 32]>,
}

/// An hour's file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HourChecks {
    pub hour: i64,
    pub rules: u32,
    pub deps: Deps,
    pub chain: [u8; 32],
    pub total: Counts,
    /// Mint key (`history::address_key`) and counts, sorted by key.
    pub mints: Vec<(u64, Counts)>,
    /// Pool hash and end state, sorted by hash.
    pub pools: Vec<(u64, PoolEnd)>,
}

fn put(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}
fn zz(v: i128) -> u128 {
    ((v << 1) ^ (v >> 127)) as u128
}
fn unzz(u: u128) -> i128 {
    (u >> 1) as i128 ^ -((u & 1) as i128)
}
fn put128(out: &mut Vec<u8>, mut v: u128) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}
fn take128(c: &mut &[u8]) -> Result<u128> {
    let mut v = 0u128;
    for shift in (0..128).step_by(7) {
        let (&b, rest) = c.split_first().context("truncated")?;
        *c = rest;
        v |= u128::from(b & 0x7f) << shift;
        if b < 0x80 {
            return Ok(v);
        }
    }
    anyhow::bail!("varint too long")
}
fn take(c: &mut &[u8]) -> Result<u64> {
    u64::try_from(take128(c)?).context("varint beyond 64 bits")
}

fn put_counts(out: &mut Vec<u8>, c: &Counts) {
    for v in c.fields() {
        put(out, v);
    }
}
fn take_counts(c: &mut &[u8]) -> Result<Counts> {
    let mut f = [0u64; Counts::N];
    for v in &mut f {
        *v = take(c)?;
    }
    Ok(Counts::from_fields(f))
}

/// The chain digest of a file: its hour, its pool table and the previous
/// hour's digest (zeros without previous hour).
pub fn chain_digest(hour: i64, pools_raw: &[u8], prev: Option<&[u8; 32]>) -> [u8; 32] {
    use sha2::Digest;
    let mut h = sha2::Sha256::new();
    h.update(b"checks-chain1");
    h.update(hour.to_le_bytes());
    h.update(prev.copied().unwrap_or([0; 32]));
    h.update(pools_raw);
    h.finalize().into()
}

impl HourChecks {
    fn counts_raw(&self) -> Vec<u8> {
        let mut a = Vec::new();
        put(&mut a, self.mints.len() as u64);
        for (k, c) in &self.mints {
            a.extend_from_slice(&k.to_le_bytes());
            put_counts(&mut a, c);
        }
        a
    }

    /// The pool table as stored (raw, before compression).
    pub fn pools_raw(&self) -> Vec<u8> {
        let mut b = Vec::with_capacity(self.pools.len() * 20);
        put(&mut b, self.pools.len() as u64);
        let mut last = 0u64;
        for (k, (h, p)) in self.pools.iter().enumerate() {
            debug_assert!(k == 0 || *h > last);
            b.extend_from_slice(&h.to_le_bytes());
            last = *h;
            let flags = u8::from(p.reserve.is_some())
                | (u8::from(p.fee.is_some()) << 1)
                | (u8::from(p.trail.is_some()) << 2);
            b.push(flags);
            if let Some(r) = p.reserve {
                put(&mut b, r);
            }
            if let Some(f) = &p.fee {
                put(&mut b, f.len() as u64);
                for &v in f {
                    put128(&mut b, zz(v));
                }
            }
            put(&mut b, p.slot);
            if let Some((r, t, s)) = p.trail {
                put128(&mut b, zz(r));
                put128(&mut b, zz(t));
                put(&mut b, s);
            }
        }
        b
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let a = self.counts_raw();
        let b = self.pools_raw();
        let za = zstd::bulk::compress(&a, 19)?;
        let zb = zstd::bulk::compress(&b, 9)?;
        let mut out = Vec::with_capacity(HEAD + za.len() + zb.len() + 8);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&self.rules.to_le_bytes());
        out.extend_from_slice(&self.hour.to_le_bytes());
        out.extend_from_slice(&self.deps.revision);
        opt32(&mut out, self.deps.seal.as_ref());
        match &self.deps.prev {
            Some((r, s, c)) => {
                out.push(1);
                out.extend_from_slice(r);
                opt32(&mut out, s.as_ref());
                out.extend_from_slice(c);
            }
            None => out.extend_from_slice(&[0u8; 1 + 32 + 33 + 32]),
        }
        opt32(&mut out, self.deps.order.as_ref());
        out.extend_from_slice(&self.chain);
        for n in [za.len(), a.len(), zb.len(), b.len()] {
            out.extend_from_slice(&u32::try_from(n)?.to_le_bytes());
        }
        for v in self.total.fields() {
            out.extend_from_slice(&v.to_le_bytes());
        }
        let crc_head = crc32fast::hash(&out);
        out.extend_from_slice(&crc_head.to_le_bytes());
        debug_assert_eq!(out.len(), HEAD);
        out.extend_from_slice(&za);
        let crc_a = crc32fast::hash(&out);
        out.extend_from_slice(&zb);
        out.extend_from_slice(&crc_a.to_le_bytes());
        let crc = crc32fast::hash(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    /// Decodes a whole file (both CRCs checked).
    pub fn decode(b: &[u8]) -> Result<HourChecks> {
        let h = Head::parse(b)?;
        ensure!(
            b.len() == HEAD + h.za + h.zb + 8,
            "file length {} for sections {} + {}",
            b.len(),
            h.za,
            h.zb
        );
        let n = b.len();
        ensure!(
            crc32fast::hash(&b[..n - 4]) == u32::from_le_bytes(b[n - 4..].try_into()?),
            "CRC"
        );
        let (za, a, zb, bl) = (h.za, h.a, h.zb, h.b);
        let mut c = h.into_checks();
        c.read_counts(&b[HEAD..HEAD + za], a)?;
        let raw = crate::zstd_ctx::decompress(&b[HEAD + za..HEAD + za + zb], bl)?;
        ensure!(raw.len() == bl, "pools length");
        ensure!(
            chain_digest(c.hour, &raw, c.deps.prev.as_ref().map(|p| &p.2)) == c.chain,
            "chain digest"
        );
        c.pools = pools_of(&raw)?;
        Ok(c)
    }

    fn read_counts(&mut self, z: &[u8], raw_len: usize) -> Result<()> {
        let raw = crate::zstd_ctx::decompress(z, raw_len)?;
        ensure!(raw.len() == raw_len, "counts length");
        let mut c = raw.as_slice();
        let n = take(&mut c)? as usize;
        ensure!(n <= raw_len, "mints");
        self.mints = Vec::with_capacity(n);
        for _ in 0..n {
            ensure!(c.len() >= 8, "truncated mint");
            let k = u64::from_le_bytes(c[..8].try_into()?);
            c = &c[8..];
            let counts = take_counts(&mut c)?;
            ensure!(
                self.mints.last().is_none_or(|l| l.0 < k),
                "mints out of order"
            );
            self.mints.push((k, counts));
        }
        ensure!(c.is_empty(), "trailing bytes");
        Ok(())
    }

    /// The counts of mint `key` (`history::address_key`; zero when not
    /// listed).
    pub fn mint(&self, key: &[u8]) -> Counts {
        let h = pool_hash(key);
        self.mints
            .binary_search_by_key(&h, |m| m.0)
            .map_or(Counts::default(), |i| self.mints[i].1)
    }

    /// The end state of a pool (by [`pool_hash`]).
    pub fn pool(&self, hash: u64) -> Option<&PoolEnd> {
        self.pools
            .binary_search_by_key(&hash, |p| p.0)
            .ok()
            .map(|i| &self.pools[i].1)
    }
}

fn opt32(out: &mut Vec<u8>, v: Option<&[u8; 32]>) {
    out.push(u8::from(v.is_some()));
    out.extend_from_slice(v.unwrap_or(&[0; 32]));
}

fn pools_of(raw: &[u8]) -> Result<Vec<(u64, PoolEnd)>> {
    let mut c = raw;
    let n = take(&mut c)? as usize;
    ensure!(n <= raw.len(), "pools");
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        ensure!(c.len() >= 9, "truncated pool");
        let h = u64::from_le_bytes(c[..8].try_into()?);
        let flags = c[8];
        c = &c[9..];
        let reserve = (flags & 1 != 0).then(|| take(&mut c)).transpose()?;
        let fee = if flags & 2 != 0 {
            let k = take(&mut c)? as usize;
            ensure!(k <= 64, "fee readings");
            Some(
                (0..k)
                    .map(|_| take128(&mut c).map(unzz))
                    .collect::<Result<Vec<_>>>()?,
            )
        } else {
            None
        };
        let slot = take(&mut c)?;
        let trail = if flags & 4 != 0 {
            Some((
                unzz(take128(&mut c)?),
                unzz(take128(&mut c)?),
                take(&mut c)?,
            ))
        } else {
            None
        };
        ensure!(
            out.last().is_none_or(|l: &(u64, PoolEnd)| l.0 < h),
            "pools out of order"
        );
        out.push((
            h,
            PoolEnd {
                reserve,
                fee,
                slot,
                trail,
            },
        ));
    }
    ensure!(c.is_empty(), "trailing bytes");
    Ok(out)
}

/// A 64-bit key of a pool or mint address (its first 8 bytes for a base58 address
/// of 32 bytes, which are uniform; else of its SHA-256).
pub fn pool_hash(key: &[u8]) -> u64 {
    if key.len() == 32 {
        u64::from_le_bytes(key[..8].try_into().unwrap())
    } else {
        use sha2::Digest;
        let d = sha2::Sha256::digest(key);
        u64::from_le_bytes(d[..8].try_into().unwrap())
    }
}

/// The fixed head of a file.
#[derive(Clone, Debug)]
pub struct Head {
    pub hour: i64,
    pub rules: u32,
    pub deps: Deps,
    pub chain: [u8; 32],
    pub total: Counts,
    za: usize,
    a: usize,
    zb: usize,
    b: usize,
}

impl Head {
    pub fn parse(b: &[u8]) -> Result<Head> {
        ensure!(b.len() >= HEAD && &b[..4] == MAGIC, "not a checks file");
        let u32_at = |o: usize| u32::from_le_bytes(b[o..o + 4].try_into().unwrap());
        ensure!(u32_at(4) == VERSION, "version {}", u32_at(4));
        let a32 = |o: usize| -> [u8; 32] { b[o..o + 32].try_into().unwrap() };
        let opt = |o: usize| (b[o] == 1).then(|| a32(o + 1));
        let mut o = 20;
        let revision = a32(o);
        o += 32;
        let seal = opt(o);
        o += 33;
        let prev = (b[o] == 1).then(|| (a32(o + 1), opt(o + 33), a32(o + 66)));
        o += 1 + 32 + 33 + 32;
        let order = opt(o);
        o += 33;
        let chain = a32(o);
        o += 32;
        let lens: Vec<usize> = (0..4).map(|k| u32_at(o + 4 * k) as usize).collect();
        ensure!(lens.iter().all(|&l| l <= MAX_SECTION), "section length");
        o += 16;
        let total = Counts::from_fields(std::array::from_fn(|k| {
            u64::from_le_bytes(b[o + 8 * k..o + 8 * k + 8].try_into().unwrap())
        }));
        o += 8 * Counts::N;
        ensure!(crc32fast::hash(&b[..o]) == u32_at(o), "head CRC");
        Ok(Head {
            hour: i64::from_le_bytes(b[12..20].try_into().unwrap()),
            rules: u32_at(8),
            deps: Deps {
                revision,
                seal,
                prev,
                order,
            },
            chain,
            total,
            za: lens[0],
            a: lens[1],
            zb: lens[2],
            b: lens[3],
        })
    }
    fn into_checks(self) -> HourChecks {
        HourChecks {
            hour: self.hour,
            rules: self.rules,
            deps: self.deps,
            chain: self.chain,
            total: self.total,
            ..Default::default()
        }
    }
}

/// Why a file is not used.
#[derive(Debug, PartialEq, Eq)]
pub enum Unusable {
    Missing,
    Stale(&'static str),
    Corrupt(String),
}
impl std::fmt::Display for Unusable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unusable::Missing => write!(f, "missing"),
            Unusable::Stale(w) => write!(f, "stale ({w})"),
            Unusable::Corrupt(e) => write!(f, "corrupt: {e}"),
        }
    }
}

/// Revision and content hash of a stored hour.
pub fn identity(db: &Connection, hour: i64) -> Result<Option<Identity>> {
    Ok(match hour_row(db, hour)? {
        Some(r) => Some((
            r.revision(),
            crate::derived_summary::content_hash(db, hour)?,
        )),
        None => None,
    })
}

/// Whether recorded deps fit the hour and its previous hour as stored now
/// (the reader's check): the hour itself the same; the previous hour the
/// same, or removed since (retention), or still absent.
pub fn fits(
    deps: &Deps,
    own: &([u8; 32], Option<[u8; 32]>),
    prev: Option<&([u8; 32], Option<[u8; 32]>)>,
) -> Result<(), Unusable> {
    if (deps.revision, deps.seal) != *own {
        return Err(Unusable::Stale("hour"));
    }
    match (&deps.prev, prev) {
        (Some((r, s, _)), Some(p)) if (*r, *s) != *p => Err(Unusable::Stale("previous hour")),
        (None, Some(_)) => Err(Unusable::Stale("previous hour")),
        _ => Ok(()),
    }
}

/// The head of hour `hour`'s file (`row`) with the hour's counts, and the
/// mints' counts with `mints`, when current for the hour and its previous
/// hour as stored now (`db`). Without `mints`, only the head is read.
pub fn read_counts(
    dir: &Path,
    db: &Connection,
    hour: i64,
    row: &HourRow,
    mints: bool,
) -> Result<HourChecks, Unusable> {
    use std::os::unix::fs::FileExt;
    let corrupt = |e: anyhow::Error| Unusable::Corrupt(format!("{e:#}"));
    let f = match std::fs::File::open(path(dir, &row.name)) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(Unusable::Missing),
        Err(e) => return Err(Unusable::Corrupt(e.to_string())),
    };
    let mut b = vec![0u8; HEAD];
    f.read_exact_at(&mut b, 0).map_err(|e| corrupt(e.into()))?;
    let h = Head::parse(&b).map_err(corrupt)?;
    if h.hour != hour || h.rules >> 16 != RULES {
        return Err(Unusable::Stale("rules"));
    }
    let own = (
        row.revision(),
        crate::derived_summary::content_hash(db, hour).map_err(corrupt)?,
    );
    let prev = identity(db, hour - 1).map_err(corrupt)?;
    fits(&h.deps, &own, prev.as_ref())?;
    if !mints {
        return Ok(h.into_checks());
    }
    let len = f.metadata().map_err(|e| corrupt(e.into()))?.len() as usize;
    if len != HEAD + h.za + h.zb + 8 {
        return Err(Unusable::Corrupt("length".into()));
    }
    let mut z = vec![0u8; h.za];
    f.read_exact_at(&mut z, HEAD as u64)
        .map_err(|e| corrupt(e.into()))?;
    let mut t = [0u8; 4];
    f.read_exact_at(&mut t, (len - 8) as u64)
        .map_err(|e| corrupt(e.into()))?;
    let mut crc = crc32fast::Hasher::new();
    crc.update(&b);
    crc.update(&z);
    if crc.finalize() != u32::from_le_bytes(t) {
        return Err(Unusable::Corrupt("CRC".into()));
    }
    let a = h.a;
    let mut c = h.into_checks();
    c.read_counts(&z, a).map_err(corrupt)?;
    Ok(c)
}

/// Writes `bytes` as hour `name`'s file (synced, renamed into place).
pub fn write(dir: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    let hdir = dir.join(DERIVED_DIR).join(name);
    std::fs::create_dir_all(&hdir)?;
    let tmp = hdir.join(BUILDING);
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    crate::thp2::rename_durable(&tmp, &hdir.join(FILE))
}

/// `coverage.checks` of `[since, until)`: the sum of the current files of
/// the hours it touches, for mint `mint` (its key, `history::address_key`)
/// or the whole market. `hours`: the sealed hours (name by hour);
/// `complete`: `coverage.complete` of the window.
#[allow(clippy::too_many_arguments)]
pub fn window(
    dir: &Path,
    db: &Connection,
    sealed: &std::collections::HashMap<i64, String>,
    mint: Option<&[u8]>,
    since: i64,
    until: i64,
    complete: bool,
) -> Result<Value> {
    const HOUR: i64 = 3_600_000;
    let (first, last) = (since.div_euclid(HOUR), (until - 1).div_euclid(HOUR));
    let mut sum = Counts::default();
    let (mut checked, mut missing, mut no_order) = (0u64, 0u64, 0u64);
    let mut unsealed = 0u64;
    // `across` of an hour whose previous hour is counted too.
    let mut across_inside = 0u64;
    let mut prev_ok = false;
    for h in first..=last {
        let Some(name) = sealed.get(&h) else {
            unsealed += 1;
            prev_ok = false;
            continue;
        };
        let row = match hour_row(db, h)? {
            Some(r) if &r.name == name => r,
            _ => {
                missing += 1;
                prev_ok = false;
                continue;
            }
        };
        match read_counts(dir, db, h, &row, mint.is_some()) {
            Ok(c) => {
                checked += 1;
                let counts = match mint {
                    Some(k) => c.mint(k),
                    None => c.total,
                };
                if prev_ok {
                    across_inside += counts.across;
                }
                sum.add(&counts);
                no_order += u64::from(c.deps.order.is_none());
                prev_ok = true;
            }
            Err(_) => {
                missing += 1;
                prev_ok = false;
            }
        }
    }
    // A pair across two hours both counted: its first break left the
    // earlier hour's `breaks`, both are explained.
    let breaks = sum.breaks - across_inside.min(sum.breaks);
    let flips = sum.flips + sum.across + across_inside;
    let hours = (last - first + 1) as u64;
    let unverified = sum.unverified();
    let mut reasons = Vec::new();
    if !complete {
        reasons.push("incomplete");
    }
    if unsealed > 0 {
        reasons.push("unsealedHours");
    }
    if missing > 0 {
        reasons.push("hoursWithoutChecks");
    }
    if breaks > 0 {
        reasons.push("reserveBreaks");
    }
    if unverified > 0 {
        reasons.push("unverifiedPools");
    }
    if sum.unverified_links > 0 {
        reasons.push("unverifiedLinks");
    }
    Ok(json!({
        "verified": reasons.is_empty(),
        "reasons": reasons,
        "scope": if mint.is_some() { "token" } else { "market" },
        "hours": hours,
        "checkedHours": checked,
        "unsealedHours": unsealed,
        "hoursWithoutChecks": missing,
        "hoursWithoutOrder": no_order,
        "reserveBreaks": breaks,
        "directionFlips": flips,
        "repairedFromChain": sum.repaired,
        "notFinalizedRows": sum.not_finalized,
        "droppedSlots": sum.dropped_slots,
        "unverifiedPools": unverified,
        "unverifiedLinks": sum.unverified_links,
        "unverified": {"noPrior": sum.no_prior, "unchecked": sum.unchecked,
            "otherProtocol": sum.other_protocol},
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> HourChecks {
        let pools = vec![
            (
                3,
                PoolEnd {
                    reserve: Some(1 << 60),
                    fee: Some(vec![0]),
                    slot: 400_000_000,
                    trail: None,
                },
            ),
            (
                9,
                PoolEnd {
                    reserve: None,
                    fee: None,
                    slot: 400_000_001,
                    trail: Some((-5, 2, 399_999_999)),
                },
            ),
            (
                u64::MAX,
                PoolEnd {
                    reserve: Some(7),
                    fee: Some(vec![-3, 12, i128::MAX / 4]),
                    slot: 1,
                    trail: None,
                },
            ),
        ];
        let mut c = HourChecks {
            hour: 495_000,
            rules: 1,
            deps: Deps {
                revision: [1; 32],
                seal: Some([2; 32]),
                prev: Some(([3; 32], None, [4; 32])),
                order: Some([5; 32]),
            },
            chain: [0; 32],
            total: Counts {
                breaks: 3,
                flips: 1,
                not_finalized: 7,
                no_prior: 2,
                ..Default::default()
            },
            mints: vec![
                (
                    pool_hash(&[1; 32]),
                    Counts {
                        breaks: 2,
                        ..Default::default()
                    },
                ),
                (
                    pool_hash(b"text-mint"),
                    Counts {
                        breaks: 1,
                        across: 1,
                        ..Default::default()
                    },
                ),
            ],
            pools,
        };
        c.mints.sort_by_key(|m| m.0);
        c.chain = chain_digest(c.hour, &c.pools_raw(), Some(&[4; 32]));
        c
    }

    #[test]
    fn files_roundtrip_and_check_their_crcs() -> Result<()> {
        let c = sample();
        let b = c.encode()?;
        assert_eq!(HourChecks::decode(&b)?, c);
        assert_eq!(c.mint(b"text-mint").across, 1);
        assert_eq!(c.mint(b"other"), Counts::default());
        assert_eq!(c.pool(9).unwrap().trail, Some((-5, 2, 399_999_999)));
        for at in [HEAD + 2, b.len() - 12] {
            let mut bad = b.clone();
            bad[at] ^= 1;
            assert!(HourChecks::decode(&bad).is_err(), "byte {at}");
        }
        Ok(())
    }

    #[test]
    fn deps_fit_the_hour_and_its_previous_hour() {
        let d = sample().deps;
        let own = ([1; 32], Some([2; 32]));
        let prev = ([3; 32], None);
        assert_eq!(fits(&d, &own, Some(&prev)), Ok(()));
        // The previous hour removed since (retention): still current.
        assert_eq!(fits(&d, &own, None), Ok(()));
        assert!(fits(&d, &([1; 32], None), Some(&prev)).is_err());
        assert!(fits(&d, &own, Some(&([3; 32], Some([0; 32])))).is_err());
        // Absent when written, stored now: stale.
        let mut d2 = d.clone();
        d2.prev = None;
        assert!(fits(&d2, &own, Some(&prev)).is_err());
        assert_eq!(fits(&d2, &own, None), Ok(()));
    }
}
