//! `snap.t2` (one sealed hour's snapshot rows and creations) and
//! `snap-manifest.t2` (the hours they were built from).
//!
//! `snap.t2`: `chunks | creations | quotes | table | footer`.
//! - Rows sorted by (creation time, mint, row), cut into chunks of whole
//!   tokens (about [`CHUNK_ROWS`] rows), each zstd: per token its mint,
//!   creation time (delta), quote (index in `quotes`), decimals and row
//!   count; then the rows column by column, LEB128 varints, each value as a
//!   zigzag delta from the token's previous row in the chunk (wrapping:
//!   exact), the first row of a token as is.
//! - creations (zstd): the tokens created in the hour (first `create` row):
//!   mint, time, creator.
//! - table (zstd): per chunk its offset, length, CRC32, creation-time
//!   bounds, age bounds and whether it holds end-of-hour rows: a read of a
//!   creation window or a few ages decompresses only the chunks it needs.
//! - footer: the hour, the build generation, the hour's revision and
//!   content hash, its `order.t2` id, rules, the sections' places and
//!   CRCs, and a CRC of itself.
//!
//! The manifest lists, for each hour built in order, its generation, the
//! digest of its revision and content hash, its `order.t2` id (a hash of
//! its content) and the metadata of that file when last checked (a cheap
//! check: the content is hashed again only when the metadata changed). A file
//! is used only when the manifest holds its hour with the same generation
//! and every hour of the store up to it matches the manifest ([`super::read`]):
//! a resealed, removed or inserted earlier hour makes every later file
//! unusable until rebuilt.
use super::{NF, unzz, zz};
use crate::compute::hour::Key;
use anyhow::{Context, Result, bail, ensure};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 4] = b"THSN";
const MANIFEST_MAGIC: &[u8; 4] = b"THSM";
pub const VERSION: u32 = 1;
/// Of the manifest (2: entries hold the `order.t2` metadata seen; 3: and
/// the hour's transfers and burns files, [`sidecars_digest`]).
const MANIFEST_VERSION: u32 = 3;
const ENTRY: usize = 8 + 8 + 32 + 32 + 32 + 32;
/// A version 2 entry (no `sidecars`): read, migrated with [`LEGACY_SIDECARS`].
const ENTRY_V2: usize = 8 + 8 + 32 + 32 + 32;
/// `Entry::sidecars` of an entry built before the manifest recorded them
/// (version 2): valid as long as the hour has neither file
/// ([`sidecars_match`]), so an upgrade rebuilds no hour until its transfers
/// or burns appear.
pub const LEGACY_SIDECARS: [u8; 32] = [0; 32];
const LEVEL: i32 = 9;
/// Rows of a chunk (whole tokens: a chunk can be longer).
pub const CHUNK_ROWS: usize = 2048;
const MAX_SECTION: usize = 256 << 20;
/// magic, version, rules, derived rules, hour, generation, revision, seal flag,
/// seal, order id, 3 sections (offset, length, crc), chunk count, crc.
const FOOTER: usize = 4 + 4 + 4 + 4 + 8 + 8 + 32 + 1 + 32 + 32 + 3 * (8 + 4 + 4) + 4 + 4;

pub fn path(dir: &Path, name: &str) -> PathBuf {
    crate::derived::hour_dir(dir, name).join(super::FILE)
}
pub fn manifest_path(dir: &Path) -> PathBuf {
    dir.join(token_history::thp2::DERIVED_DIR)
        .join(super::MANIFEST)
}

// ---- varints ---------------------------------------------------------------------

pub(crate) fn put(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}
pub(crate) struct Cur<'a>(pub &'a [u8]);
impl<'a> Cur<'a> {
    pub fn uint(&mut self) -> Result<u64> {
        let mut v = 0u64;
        for i in 0..10 {
            let (&b, rest) = self.0.split_first().context("truncated")?;
            self.0 = rest;
            v |= ((b & 0x7f) as u64) << (7 * i);
            if b < 0x80 {
                return Ok(v);
            }
        }
        bail!("varint too long")
    }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        ensure!(self.0.len() >= n, "truncated");
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
    pub fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn key(&mut self) -> Result<Key> {
        match self.byte()? {
            0 => Ok(Key::Bin(self.take(32)?.try_into().unwrap())),
            1 => {
                let n = self.uint()? as usize;
                Ok(Key::Text(
                    std::str::from_utf8(self.take(n)?)
                        .context("text key")?
                        .into(),
                ))
            }
            t => bail!("key tag {t}"),
        }
    }
    pub fn opt_key(&mut self) -> Result<Option<Key>> {
        if self.0.first() == Some(&2) {
            self.0 = &self.0[1..];
            return Ok(None);
        }
        self.key().map(Some)
    }
}
pub(crate) fn put_key(out: &mut Vec<u8>, k: &Key) {
    match k {
        Key::Bin(b) => {
            out.push(0);
            out.extend_from_slice(b);
        }
        Key::Text(s) => {
            out.push(1);
            put(out, s.len() as u64);
            out.extend_from_slice(s.as_bytes());
        }
    }
}
fn put_opt_key(out: &mut Vec<u8>, k: Option<&Key>) {
    match k {
        Some(k) => put_key(out, k),
        None => out.push(2),
    }
}

// ---- contents --------------------------------------------------------------------

/// One token's rows of an hour.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TokRows {
    pub mint: Key,
    pub created: i64,
    pub quote: Option<Key>,
    pub quote_decimals: u8,
    pub token_decimals: u8,
    pub rows: Vec<[u64; NF]>,
}

/// A token created in the hour.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Creation {
    pub mint: Key,
    pub created: i64,
    pub creator: Option<Key>,
}

/// What a file was built from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Source {
    pub hour: i64,
    pub generation: u64,
    pub revision: [u8; 32],
    pub seal: Option<[u8; 32]>,
    pub order: [u8; 32],
}
impl Source {
    /// Digest of the revision and content hash (what a reader checks).
    pub fn seal_digest(&self) -> [u8; 32] {
        seal_digest(&self.revision, self.seal)
    }
}
pub fn seal_digest(revision: &[u8; 32], seal: Option<[u8; 32]>) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(revision);
    match seal {
        Some(s) => {
            h.update([1]);
            h.update(s);
        }
        None => h.update([0]),
    }
    h.finalize().into()
}

/// A chunk's entry in the table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChunkInfo {
    pub offset: u64,
    pub len: u32,
    pub crc: u32,
    pub created_min: i64,
    pub created_max: i64,
    /// Ages covered by its age rows (`u32::MAX, 0` without one).
    pub age_min: u32,
    pub age_max: u32,
    pub has_end: bool,
    pub tokens: u32,
    pub rows: u32,
}

pub struct WriteStats {
    pub bytes: u64,
    pub tokens: u64,
    pub rows: u64,
    pub age_rows: u64,
    pub end_rows: u64,
    pub creations: u64,
}

fn encode_chunk(toks: &[TokRows], quotes: &[Key]) -> Vec<u8> {
    let mut out = Vec::new();
    put(&mut out, toks.len() as u64);
    let mut prev = 0i64;
    for t in toks {
        put_key(&mut out, &t.mint);
        put(&mut out, zz(t.created.wrapping_sub(prev)));
        prev = t.created;
        put(
            &mut out,
            t.quote.as_ref().map_or(0, |q| {
                quotes.iter().position(|x| x == q).unwrap() as u64 + 1
            }),
        );
        out.push(t.quote_decimals);
        out.push(t.token_decimals);
        put(&mut out, t.rows.len() as u64);
    }
    for f in 0..NF {
        for t in toks {
            let mut last: Option<u64> = None;
            for r in &t.rows {
                let v = r[f];
                match last {
                    None => put(&mut out, v),
                    Some(p) => put(&mut out, zz(v.wrapping_sub(p) as i64)),
                }
                last = Some(v);
            }
        }
    }
    out
}

fn decode_chunk(raw: &[u8], quotes: &[Key]) -> Result<Vec<TokRows>> {
    let mut c = Cur(raw);
    let n = c.uint()? as usize;
    ensure!(n <= raw.len(), "tokens");
    let mut toks = Vec::with_capacity(n);
    let mut prev = 0i64;
    for _ in 0..n {
        let mint = c.key()?;
        let created = prev.wrapping_add(unzz(c.uint()?));
        prev = created;
        let q = c.uint()? as usize;
        let quote = match q {
            0 => None,
            q => Some(quotes.get(q - 1).context("quote")?.clone()),
        };
        let quote_decimals = c.byte()?;
        let token_decimals = c.byte()?;
        let rows = c.uint()? as usize;
        ensure!(rows <= raw.len(), "rows");
        toks.push(TokRows {
            mint,
            created,
            quote,
            quote_decimals,
            token_decimals,
            rows: vec![[0u64; NF]; rows],
        });
    }
    for f in 0..NF {
        for t in &mut toks {
            let mut last: Option<u64> = None;
            for r in &mut t.rows {
                let u = c.uint()?;
                let v = match last {
                    None => u,
                    Some(p) => p.wrapping_add(unzz(u) as u64),
                };
                r[f] = v;
                last = Some(v);
            }
        }
    }
    ensure!(c.0.is_empty(), "chunk: trailing bytes");
    Ok(toks)
}

fn z(b: &[u8]) -> Result<Vec<u8>> {
    Ok(zstd::bulk::compress(b, LEVEL)?)
}
fn unz(b: &[u8]) -> Result<Vec<u8>> {
    token_history::zstd_ctx::decompress(b, MAX_SECTION)
}

/// Writes an hour's file at `path` (`toks` in any order).
pub fn write(
    path: &Path,
    src: &Source,
    mut toks: Vec<TokRows>,
    mut creations: Vec<Creation>,
) -> Result<WriteStats> {
    toks.sort_by(|a, b| (a.created, &a.mint).cmp(&(b.created, &b.mint)));
    creations.sort_by(|a, b| (a.created, &a.mint).cmp(&(b.created, &b.mint)));
    let mut quotes: Vec<Key> = Vec::new();
    for t in &toks {
        if let Some(q) = &t.quote
            && !quotes.contains(q)
        {
            quotes.push(q.clone());
        }
    }
    let mut out: Vec<u8> = Vec::new();
    let mut table: Vec<ChunkInfo> = Vec::new();
    let mut st = WriteStats {
        bytes: 0,
        tokens: toks.len() as u64,
        rows: 0,
        age_rows: 0,
        end_rows: 0,
        creations: creations.len() as u64,
    };
    let mut i = 0;
    while i < toks.len() {
        let mut j = i;
        let mut rows = 0;
        while j < toks.len() && (j == i || rows + toks[j].rows.len() <= CHUNK_ROWS) {
            rows += toks[j].rows.len();
            j += 1;
        }
        let part = &toks[i..j];
        let mut info = ChunkInfo {
            offset: out.len() as u64,
            len: 0,
            crc: 0,
            created_min: part[0].created,
            created_max: part[part.len() - 1].created,
            age_min: u32::MAX,
            age_max: 0,
            has_end: false,
            tokens: part.len() as u32,
            rows: rows as u32,
        };
        for t in part {
            for r in &t.rows {
                if r[super::F::KIND] == 0 {
                    info.has_end = true;
                    st.end_rows += 1;
                } else {
                    let first = (r[super::F::KIND] - 1) as u32;
                    info.age_min = info.age_min.min(first);
                    info.age_max = info.age_max.max(first + r[super::F::SPAN] as u32);
                    st.age_rows += 1;
                }
            }
        }
        st.rows += rows as u64;
        let zc = z(&encode_chunk(part, &quotes))?;
        info.len = zc.len() as u32;
        info.crc = crc32fast::hash(&zc);
        out.extend_from_slice(&zc);
        table.push(info);
        i = j;
    }
    // Creations.
    let mut cr = Vec::new();
    put(&mut cr, creations.len() as u64);
    let mut prev = 0i64;
    for c in &creations {
        put_key(&mut cr, &c.mint);
        put(&mut cr, zz(c.created.wrapping_sub(prev)));
        prev = c.created;
        put_opt_key(&mut cr, c.creator.as_ref());
    }
    let mut qs = Vec::new();
    put(&mut qs, quotes.len() as u64);
    for q in &quotes {
        put_key(&mut qs, q);
    }
    let mut tb = Vec::new();
    put(&mut tb, table.len() as u64);
    for t in &table {
        put(&mut tb, t.offset);
        put(&mut tb, t.len as u64);
        tb.extend_from_slice(&t.crc.to_le_bytes());
        put(&mut tb, zz(t.created_min));
        put(&mut tb, zz(t.created_max));
        put(&mut tb, t.age_min as u64);
        put(&mut tb, t.age_max as u64);
        tb.push(t.has_end as u8);
        put(&mut tb, t.tokens as u64);
        put(&mut tb, t.rows as u64);
    }
    // Creations and quotes in one section with the table (a reader of the
    // table alone reads the quotes it needs anyway).
    let mut sections = [(0u64, 0u32, 0u32); 3];
    for (k, raw) in [cr, qs, tb].into_iter().enumerate() {
        let zs = z(&raw)?;
        sections[k] = (out.len() as u64, zs.len() as u32, crc32fast::hash(&zs));
        out.extend_from_slice(&zs);
    }
    let mut f = Vec::with_capacity(FOOTER);
    f.extend_from_slice(MAGIC);
    f.extend_from_slice(&VERSION.to_le_bytes());
    f.extend_from_slice(&super::RULES.to_le_bytes());
    f.extend_from_slice(&crate::derived::RULES.to_le_bytes());
    f.extend_from_slice(&src.hour.to_le_bytes());
    f.extend_from_slice(&src.generation.to_le_bytes());
    f.extend_from_slice(&src.revision);
    f.push(src.seal.is_some() as u8);
    f.extend_from_slice(&src.seal.unwrap_or([0; 32]));
    f.extend_from_slice(&src.order);
    for (o, l, c) in sections {
        f.extend_from_slice(&o.to_le_bytes());
        f.extend_from_slice(&l.to_le_bytes());
        f.extend_from_slice(&c.to_le_bytes());
    }
    f.extend_from_slice(&(table.len() as u32).to_le_bytes());
    let crc = crc32fast::hash(&f);
    f.extend_from_slice(&crc.to_le_bytes());
    debug_assert_eq!(f.len(), FOOTER);
    out.extend_from_slice(&f);
    st.bytes = out.len() as u64;
    let mut file = File::create(path)?;
    file.write_all(&out)?;
    file.sync_all()?;
    Ok(st)
}

/// An hour's file, its footer and table read.
pub struct SnapFile {
    file: File,
    pub source: Source,
    sections: Sections,
    pub table: Vec<ChunkInfo>,
    quotes: Vec<Key>,
}

/// What a file says it was built from (its footer only); `Ok(None)`: no
/// file.
pub fn footer(path: &Path) -> Result<Option<Source>> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let len = file.metadata()?.len();
    Ok(Some(read_footer(&file, len)?.0))
}

type Sections = [(u64, u32, u32); 3];

fn read_footer(file: &File, len: u64) -> Result<(Source, Sections, u32)> {
    ensure!(len >= FOOTER as u64, "snapshot file too short");
    let mut f = vec![0u8; FOOTER];
    file.read_exact_at(&mut f, len - FOOTER as u64)?;
    ensure!(&f[..4] == MAGIC, "not a snapshot file");
    let crc = u32::from_le_bytes(f[FOOTER - 4..].try_into().unwrap());
    ensure!(crc32fast::hash(&f[..FOOTER - 4]) == crc, "footer crc");
    let u32_at = |i: usize| u32::from_le_bytes(f[i..i + 4].try_into().unwrap());
    let u64_at = |i: usize| u64::from_le_bytes(f[i..i + 8].try_into().unwrap());
    ensure!(u32_at(4) == VERSION, "snapshot file version {}", u32_at(4));
    ensure!(
        u32_at(8) == super::RULES && u32_at(12) == crate::derived::RULES,
        "snapshot rules"
    );
    let has_seal = f[64] == 1;
    let seal: [u8; 32] = f[65..97].try_into().unwrap();
    let source = Source {
        hour: u64_at(16) as i64,
        generation: u64_at(24),
        revision: f[32..64].try_into().unwrap(),
        seal: has_seal.then_some(seal),
        order: f[97..129].try_into().unwrap(),
    };
    let mut sections = [(0u64, 0u32, 0u32); 3];
    for (k, s) in sections.iter_mut().enumerate() {
        let b = 129 + k * 16;
        *s = (u64_at(b), u32_at(b + 8), u32_at(b + 12));
        ensure!(s.0 + s.1 as u64 <= len - FOOTER as u64, "section bounds");
    }
    Ok((source, sections, u32_at(177)))
}

impl SnapFile {
    /// Opens the file and reads its footer, quotes and table (CRCs
    /// checked). `Ok(None)`: no file.
    pub fn open(path: &Path) -> Result<Option<SnapFile>> {
        let file = match File::open(path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let len = file.metadata()?.len();
        let (source, sections, nchunks) = read_footer(&file, len)?;
        let mut sf = SnapFile {
            file,
            source,
            sections,
            table: Vec::new(),
            quotes: Vec::new(),
        };
        let qs = sf.section(1)?;
        let mut c = Cur(&qs);
        let n = c.uint()? as usize;
        ensure!(n <= qs.len(), "quotes");
        for _ in 0..n {
            sf.quotes.push(c.key()?);
        }
        let tb = sf.section(2)?;
        let mut c = Cur(&tb);
        let n = c.uint()? as usize;
        ensure!(n <= tb.len(), "table");
        for _ in 0..n {
            let offset = c.uint()?;
            let len = c.uint()? as u32;
            let crc = u32::from_le_bytes(c.take(4)?.try_into().unwrap());
            let info = ChunkInfo {
                offset,
                len,
                crc,
                created_min: unzz(c.uint()?),
                created_max: unzz(c.uint()?),
                age_min: c.uint()? as u32,
                age_max: c.uint()? as u32,
                has_end: c.byte()? == 1,
                tokens: c.uint()? as u32,
                rows: c.uint()? as u32,
            };
            ensure!(offset + len as u64 <= sf.sections[0].0, "chunk bounds");
            sf.table.push(info);
        }
        ensure!(sf.table.len() == nchunks as usize, "chunk count");
        Ok(Some(sf))
    }

    fn section(&self, k: usize) -> Result<Vec<u8>> {
        let (o, l, crc) = self.sections[k];
        let mut b = vec![0u8; l as usize];
        self.file.read_exact_at(&mut b, o)?;
        ensure!(crc32fast::hash(&b) == crc, "section {k} crc");
        unz(&b)
    }

    /// Chunk `i`'s tokens and rows (CRC checked).
    pub fn chunk(&self, i: usize) -> Result<Vec<TokRows>> {
        Ok(self.chunk_sized(i)?.0)
    }

    /// [`Self::chunk`] and its decompressed size.
    pub fn chunk_sized(&self, i: usize) -> Result<(Vec<TokRows>, usize)> {
        let c = self.table.get(i).context("chunk index")?;
        let mut b = vec![0u8; c.len as usize];
        self.file.read_exact_at(&mut b, c.offset)?;
        ensure!(crc32fast::hash(&b) == c.crc, "chunk {i} crc");
        let raw = unz(&b)?;
        Ok((decode_chunk(&raw, &self.quotes)?, raw.len()))
    }

    /// The hour's creations (CRC checked).
    pub fn creations(&self) -> Result<Vec<Creation>> {
        Ok(self.creations_sized()?.0)
    }

    /// [`Self::creations`] and their decompressed size.
    pub fn creations_sized(&self) -> Result<(Vec<Creation>, usize)> {
        let raw = self.section(0)?;
        let mut c = Cur(&raw);
        let n = c.uint()? as usize;
        ensure!(n <= raw.len(), "creations");
        let mut out = Vec::with_capacity(n);
        let mut prev = 0i64;
        for _ in 0..n {
            let mint = c.key()?;
            let created = prev.wrapping_add(unzz(c.uint()?));
            prev = created;
            let creator = c.opt_key()?;
            out.push(Creation {
                mint,
                created,
                creator,
            });
        }
        Ok((out, raw.len()))
    }
}

// ---- manifest --------------------------------------------------------------------

/// One hour built, in build order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    pub hour: i64,
    pub generation: u64,
    pub seal: [u8; 32],
    /// `order.t2` content id (`build::order_content`).
    pub order: [u8; 32],
    /// Its metadata when it had that content (`build::order_stat`).
    pub order_stat: [u8; 32],
    /// The hour's transfers and burns files when built ([`sidecars_digest`]):
    /// one written or replaced since (a late `burns.t2`) rebuilds the hour.
    pub sidecars: [u8; 32],
}

/// Digest of the footers of an hour's `transfers.t2` and `burns.t2`
/// (absent ones included as such): 2 reads of 20 bytes.
pub fn sidecars_digest(dir: &Path, hour: i64) -> [u8; 32] {
    let mut h = Sha256::new();
    for p in [
        token_history::transfers::transfers_path(dir, hour),
        token_history::transfers::burns_path(dir, hour),
    ] {
        match token_history::transfers::sidecar_fingerprint(&p) {
            Some(f) => {
                h.update([1]);
                h.update(f);
            }
            None => h.update([0]),
        }
    }
    h.finalize().into()
}

/// Whether the hour's transfers and burns files are those `recorded` when
/// it was built (a [`LEGACY_SIDECARS`] entry: when it has neither).
pub fn sidecars_match(dir: &Path, hour: i64, recorded: &[u8; 32]) -> bool {
    if *recorded == LEGACY_SIDECARS {
        return [
            token_history::transfers::transfers_path(dir, hour),
            token_history::transfers::burns_path(dir, hour),
        ]
        .iter()
        .all(|p| token_history::transfers::sidecar_fingerprint(p).is_none());
    }
    sidecars_digest(dir, hour) == *recorded
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Manifest {
    /// Next generation to use.
    pub next_gen: u64,
    /// Ascending hours.
    pub entries: Vec<Entry>,
}

impl Manifest {
    pub fn read(dir: &Path) -> Result<Manifest> {
        let b = match std::fs::read(manifest_path(dir)) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Manifest::default()),
            Err(e) => return Err(e.into()),
        };
        ensure!(b.len() >= 24 && &b[..4] == MANIFEST_MAGIC, "not a manifest");
        let crc = u32::from_le_bytes(b[b.len() - 4..].try_into().unwrap());
        ensure!(crc32fast::hash(&b[..b.len() - 4]) == crc, "manifest crc");
        let version = u32::from_le_bytes(b[4..8].try_into().unwrap());
        let size = match version {
            MANIFEST_VERSION => ENTRY,
            2 => ENTRY_V2,
            _ => anyhow::bail!("manifest version {version}"),
        };
        let next_gen = u64::from_le_bytes(b[8..16].try_into().unwrap());
        let n = u32::from_le_bytes(b[16..20].try_into().unwrap()) as usize;
        ensure!(b.len() == 20 + n * size + 4, "manifest length");
        let entries = (0..n)
            .map(|i| {
                let e = &b[20 + i * size..20 + (i + 1) * size];
                Entry {
                    hour: i64::from_le_bytes(e[..8].try_into().unwrap()),
                    generation: u64::from_le_bytes(e[8..16].try_into().unwrap()),
                    seal: e[16..48].try_into().unwrap(),
                    order: e[48..80].try_into().unwrap(),
                    order_stat: e[80..112].try_into().unwrap(),
                    sidecars: if size == ENTRY {
                        e[112..144].try_into().unwrap()
                    } else {
                        LEGACY_SIDECARS
                    },
                }
            })
            .collect();
        Ok(Manifest { next_gen, entries })
    }

    pub fn write(&self, dir: &Path) -> Result<()> {
        let mut b = Vec::with_capacity(24 + self.entries.len() * ENTRY);
        b.extend_from_slice(MANIFEST_MAGIC);
        b.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
        b.extend_from_slice(&self.next_gen.to_le_bytes());
        b.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for e in &self.entries {
            b.extend_from_slice(&e.hour.to_le_bytes());
            b.extend_from_slice(&e.generation.to_le_bytes());
            b.extend_from_slice(&e.seal);
            b.extend_from_slice(&e.order);
            b.extend_from_slice(&e.order_stat);
            b.extend_from_slice(&e.sidecars);
        }
        let crc = crc32fast::hash(&b);
        b.extend_from_slice(&crc.to_le_bytes());
        let p = manifest_path(dir);
        std::fs::create_dir_all(p.parent().unwrap())?;
        let tmp = p.with_extension("t2.tmp");
        let mut f = File::create(&tmp)?;
        f.write_all(&b)?;
        f.sync_all()?;
        token_history::thp2::rename_durable(&tmp, &p)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_reads_back() -> Result<()> {
        let d = tempfile::tempdir()?;
        let p = d.path().join("snap.t2");
        let q = Key::Text("sol".into());
        let mut toks = Vec::new();
        for i in 0..3000u64 {
            let mut rows = Vec::new();
            for r in 0..(i % 4) {
                let mut row = [0u64; NF];
                for (f, v) in row.iter_mut().enumerate() {
                    // Field 8 near 2^64: deltas wrap.
                    *v = if f == 8 {
                        u64::MAX - (i * 31 + r * 7) % 1000
                    } else {
                        (i * 31 + r * 7 + f as u64) % 1000
                    };
                }
                row[super::super::F::KIND] = r;
                rows.push(row);
            }
            toks.push(TokRows {
                mint: Key::Bin([(i % 251) as u8; 32]),
                created: 1_000_000 + (i as i64 * 7919) % 5000 - 2500,
                quote: (i % 5 != 0).then(|| q.clone()),
                quote_decimals: 9,
                token_decimals: 6,
                rows,
            });
        }
        let creations = vec![Creation {
            mint: Key::Text("m".into()),
            created: -5,
            creator: None,
        }];
        let src = Source {
            hour: 7,
            generation: 3,
            revision: [1; 32],
            seal: Some([2; 32]),
            order: [3; 32],
        };
        write(&p, &src, toks.clone(), creations.clone())?;
        let f = SnapFile::open(&p)?.unwrap();
        assert_eq!(f.source, src);
        assert!(f.table.len() > 1);
        let mut back = Vec::new();
        for i in 0..f.table.len() {
            back.extend(f.chunk(i)?);
        }
        toks.sort_by(|a, b| (a.created, &a.mint).cmp(&(b.created, &b.mint)));
        assert_eq!(back, toks);
        assert_eq!(f.creations()?, creations);
        Ok(())
    }

    #[test]
    fn manifest_reads_back() -> Result<()> {
        let d = tempfile::tempdir()?;
        let m = Manifest {
            next_gen: 4,
            entries: vec![Entry {
                hour: 9,
                generation: 2,
                seal: [5; 32],
                order: [6; 32],
                order_stat: [7; 32],
                sidecars: [8; 32],
            }],
        };
        m.write(d.path())?;
        assert_eq!(Manifest::read(d.path())?, m);
        Ok(())
    }

    /// A version 2 manifest (no sidecars) reads as legacy entries, valid
    /// while the hour has neither transfers nor burns.
    #[test]
    fn a_version_2_manifest_is_read_as_legacy() -> Result<()> {
        let d = tempfile::tempdir()?;
        let mut b = Vec::new();
        b.extend_from_slice(MANIFEST_MAGIC);
        b.extend_from_slice(&2u32.to_le_bytes());
        b.extend_from_slice(&4u64.to_le_bytes());
        b.extend_from_slice(&1u32.to_le_bytes());
        b.extend_from_slice(&9i64.to_le_bytes());
        b.extend_from_slice(&2u64.to_le_bytes());
        b.extend_from_slice(&[5; 32]);
        b.extend_from_slice(&[6; 32]);
        b.extend_from_slice(&[7; 32]);
        let crc = crc32fast::hash(&b);
        b.extend_from_slice(&crc.to_le_bytes());
        let p = manifest_path(d.path());
        std::fs::create_dir_all(p.parent().unwrap())?;
        std::fs::write(&p, &b)?;
        let m = Manifest::read(d.path())?;
        assert_eq!(
            m.entries,
            vec![Entry {
                hour: 9,
                generation: 2,
                seal: [5; 32],
                order: [6; 32],
                order_stat: [7; 32],
                sidecars: LEGACY_SIDECARS,
            }]
        );
        assert_eq!(m.next_gen, 4);
        // Legacy: valid without files, not once a burns file appears.
        assert!(sidecars_match(d.path(), 9, &LEGACY_SIDECARS));
        token_history::transfers::write_burns_file(
            &token_history::transfers::burns_path(d.path(), 9),
            0,
            0,
            Vec::new(),
            1,
        )?;
        assert!(!sidecars_match(d.path(), 9, &LEGACY_SIDECARS));
        let now = sidecars_digest(d.path(), 9);
        assert!(sidecars_match(d.path(), 9, &now));
        // Written back as version 3.
        m.write(d.path())?;
        assert_eq!(Manifest::read(d.path())?, m);
        assert_eq!(&std::fs::read(&p)?[4..8], &MANIFEST_VERSION.to_le_bytes());
        // Unknown versions are refused.
        let mut bad = b.clone();
        bad[4..8].copy_from_slice(&1u32.to_le_bytes());
        let n = bad.len();
        let crc = crc32fast::hash(&bad[..n - 4]);
        bad[n - 4..].copy_from_slice(&crc.to_le_bytes());
        std::fs::write(&p, &bad)?;
        assert!(Manifest::read(d.path()).is_err());
        Ok(())
    }
}
