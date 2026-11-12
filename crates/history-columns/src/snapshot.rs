//! The open-hours index built once and shared, read-only, by every sandbox.
//!
//! [`Publisher`] (one process: `funrun-live-index`, started by the
//! orchestrator) runs the same `OpenHours::tick` as [`Live::Ticker`] and
//! republishes what it indexed into a directory as immutable *segment* files.
//! [`Reader`] (`Live::Snapshot`, in each sandbox) maps those files read-only
//! and answers in place: no journal parsing, no per-process index, no thread.
//!
//! Layout of the directory:
//!
//! - `state.json`, replaced atomically (write + rename) on every change:
//!   `{"v":1,"run":R,"gen":N,"until":ms|null,"error":..,"hours":[{"hour","name",
//!   "ino","rows","broken","segments":[file, ...]}]}`. `until` and the hour list
//!   are `OpenHours::coverage` inputs as of the same tick as the segments
//!   listed. `run` changes on every publisher start (strictly greater than the
//!   run it replaces) and `gen` grows within a run: a reader resets its view
//!   when `run` changes and otherwise ignores states not newer than its own.
//! - `h{hour}-{run}-{generation}.seg`: the frames `[first, first + n)` of one hour's journal
//!   (frame table, the postings of those frames, and the *cumulative* curves
//!   and first create of every mint they touch). An hour is its segments in
//!   order: postings concatenate, the newest segment naming a mint holds its
//!   curves. A new frame appends one small segment; after [`MAX_SEGMENTS`] the
//!   hour is rewritten as one segment. A name is never reused (not even across
//!   publisher restarts). Files are deleted [`KEEP`] publications after they
//!   leave the state, so a reader between reading a state and opening its
//!   files still finds them (and retries once if not).
//!
//! Invariant (readers map segments `MAP_SHARED`): the publisher only creates
//! new `*.tmp` files, writes them whole and renames them into place. It never
//! truncates, rewrites or appends to a file a reader may have mapped (a
//! segment truncated under a mapping would raise `SIGBUS` in every sandbox,
//! a rewritten one would change rows under a consistent view); removing one is
//! safe, mappings keep the inode alive.
//!
//! [`Live::Ticker`]: crate::Live::Ticker
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    fs::{self, File},
    io::{Read, Write},
    os::unix::fs::{FileExt, MetadataExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
};
use token_history::{
    history::{Candle, Curves, Series},
    serve::{
        open::{self, HourView, LiveCoverage, LiveCurves, OpenHours, RowRef, Summary},
        query,
    },
};

/// Segments per hour before the hour is rewritten as one (bounds the lookups
/// of a read; about a minute of journal at one frame per second).
pub const MAX_SEGMENTS: usize = 64;
/// Version 2: postings carry their transaction (`RowRef::tx`). A new
/// publisher run removes the files of the previous one.
const MAGIC: &[u8; 8] = b"THPLIVE2";
const HEADER: usize = 104;
const FRAME: usize = 12;
const MINT: usize = 48;
const WALLET: usize = 24;
const REF: usize = 27;
/// Same bound as `serve::open` (a frame never decodes past it).
const MAX_RAW: u64 = 64 << 20;
/// Decoded frames kept per reader process (`serve::open` keeps 128 MiB).
const CACHE_BYTES: usize = 32 << 20;
pub const STATE: &str = "state.json";
/// Publications a segment stays in the directory after it left the state.
pub const KEEP: usize = 2;

// ---- Curves, lossless ----------------------------------------------------------

fn uint(out: &mut Vec<u8>, mut v: u128) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}
fn int(out: &mut Vec<u8>, v: i128) {
    uint(out, ((v << 1) ^ (v >> 127)) as u128);
}
fn text(out: &mut Vec<u8>, s: &str) {
    uint(out, s.len() as u128);
    out.extend_from_slice(s.as_bytes());
}

struct Cursor<'a>(&'a [u8]);
impl Cursor<'_> {
    fn uint(&mut self) -> Result<u128> {
        let mut v = 0u128;
        for shift in (0..128).step_by(7) {
            let (&b, rest) = self.0.split_first().context("truncated curves")?;
            self.0 = rest;
            v |= ((b & 0x7f) as u128) << shift;
            if b < 0x80 {
                return Ok(v);
            }
        }
        bail!("bad varint")
    }
    fn small(&mut self) -> Result<u64> {
        u64::try_from(self.uint()?).context("varint overflow")
    }
    fn int(&mut self) -> Result<i128> {
        let u = self.uint()?;
        Ok((u >> 1) as i128 ^ -((u & 1) as i128))
    }
    fn f64(&mut self) -> Result<f64> {
        ensure!(self.0.len() >= 8, "truncated curves");
        let (b, rest) = self.0.split_at(8);
        self.0 = rest;
        Ok(f64::from_bits(u64::from_le_bytes(b.try_into()?)))
    }
    fn text(&mut self) -> Result<String> {
        let n = self.small()? as usize;
        ensure!(self.0.len() >= n, "truncated curves");
        let (b, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(std::str::from_utf8(b)?.to_owned())
    }
}

/// Every field, exactly (`Curves::encode` is lossy on prices and refuses
/// negative volumes, which a journal can hold).
pub fn encode_curves(c: &Curves) -> Vec<u8> {
    let mut out = Vec::new();
    uint(&mut out, c.skipped_ops as u128);
    uint(&mut out, c.series.len() as u128);
    for ((pool, quote), s) in &c.series {
        text(&mut out, pool);
        text(&mut out, quote);
        uint(&mut out, s.quote_scale as u128);
        uint(&mut out, s.token_scale as u128);
        uint(&mut out, s.minutes.len() as u128);
        for (m, k) in &s.minutes {
            uint(&mut out, *m as u128);
            uint(&mut out, k.buys as u128);
            uint(&mut out, k.sells as u128);
            for v in [k.buy_quote, k.sell_quote, k.buy_token, k.sell_token] {
                int(&mut out, v);
            }
            for p in [k.open, k.high, k.low, k.close] {
                out.extend(p.to_bits().to_le_bytes());
            }
        }
    }
    out
}

pub fn decode_curves(data: &[u8]) -> Result<Curves> {
    let mut r = Cursor(data);
    let mut c = Curves {
        skipped_ops: r.small()?,
        ..Default::default()
    };
    for _ in 0..r.small()? {
        let key = (r.text()?, r.text()?);
        let mut s = Series {
            quote_scale: r.small()? as u32,
            token_scale: r.small()? as u32,
            minutes: BTreeMap::new(),
        };
        for _ in 0..r.small()? {
            let m = r.small()? as u32;
            let (buys, sells) = (r.small()?, r.small()?);
            let (buy_quote, sell_quote, buy_token, sell_token) =
                (r.int()?, r.int()?, r.int()?, r.int()?);
            let (open, high, low, close) = (r.f64()?, r.f64()?, r.f64()?, r.f64()?);
            s.minutes.insert(
                m,
                Candle {
                    open,
                    high,
                    low,
                    close,
                    buys,
                    sells,
                    buy_quote,
                    sell_quote,
                    buy_token,
                    sell_token,
                },
            );
        }
        c.series.insert(key, s);
    }
    ensure!(r.0.is_empty(), "trailing curves bytes");
    Ok(c)
}

// ---- Segment files ---------------------------------------------------------------

fn put(out: &mut [u8], at: usize, v: u64) {
    out[at..at + 8].copy_from_slice(&v.to_le_bytes());
}

/// Encoded curves of one hour per mint, with the posting count they match.
type Encoded = HashMap<String, (usize, Arc<Vec<u8>>)>;

/// Builds the segment of frames `[first, view.frames.len())`.
fn build_segment(view: &HourView<'_>, first: usize, encoded: &mut Encoded) -> Vec<u8> {
    let first32 = first as u32;
    let tail = |refs: &[RowRef]| -> usize { refs.partition_point(|r| r.frame < first32) };
    let mut mints: Vec<(&str, &[RowRef])> = view
        .mints
        .iter()
        .filter_map(|(k, refs)| {
            let i = tail(refs);
            (i < refs.len()).then_some((k.as_str(), &refs[i..]))
        })
        .collect();
    let mut wallets: Vec<(&str, &[RowRef])> = view
        .wallets
        .iter()
        .filter_map(|(k, refs)| {
            let i = tail(refs);
            (i < refs.len()).then_some((k.as_str(), &refs[i..]))
        })
        .collect();
    mints.sort_unstable_by_key(|m| m.0);
    wallets.sort_unstable_by_key(|w| w.0);
    let frames = &view.frames[first..];
    let n_refs: usize = mints.iter().chain(&wallets).map(|k| k.1.len()).sum();
    let off_frames = HEADER;
    let off_mints = off_frames + frames.len() * FRAME;
    let off_wallets = off_mints + mints.len() * MINT;
    let off_refs = off_wallets + wallets.len() * WALLET;
    let off_strings = off_refs + n_refs * REF;
    let mut out = vec![0u8; off_strings];
    out[..8].copy_from_slice(MAGIC);
    for (i, v) in [
        first,
        frames.len(),
        mints.len(),
        wallets.len(),
        n_refs,
        off_frames,
        off_mints,
        off_wallets,
        off_refs,
        off_strings,
    ]
    .into_iter()
    .enumerate()
    {
        put(&mut out, 8 + i * 8, v as u64);
    }
    for (i, (off, len)) in frames.iter().enumerate() {
        let at = off_frames + i * FRAME;
        out[at..at + 8].copy_from_slice(&off.to_le_bytes());
        out[at + 8..at + 12].copy_from_slice(&len.to_le_bytes());
    }
    let mut next_ref = 0usize;
    let mut refs = |out: &mut Vec<u8>, rs: &[RowRef]| -> usize {
        let start = next_ref;
        for (i, r) in rs.iter().enumerate() {
            let at = off_refs + (start + i) * REF;
            out[at..at + 4].copy_from_slice(&r.frame.to_le_bytes());
            out[at + 4..at + 8].copy_from_slice(&r.start.to_le_bytes());
            out[at + 8..at + 12].copy_from_slice(&r.len.to_le_bytes());
            out[at + 12..at + 20].copy_from_slice(&r.line.to_le_bytes());
            out[at + 20..at + 24].copy_from_slice(&r.tx.back.to_le_bytes());
            out[at + 24..at + 26].copy_from_slice(&r.tx.before.to_le_bytes());
            out[at + 26] = r.tx.source;
        }
        next_ref += rs.len();
        start
    };
    // Strings, then curves, appended after the fixed-size tables.
    let mut key_at = Vec::with_capacity(mints.len() + wallets.len());
    for (k, _) in mints.iter().chain(&wallets) {
        key_at.push(out.len());
        out.extend_from_slice(k.as_bytes());
    }
    let off_curves = out.len();
    put(&mut out, 88, off_curves as u64);
    for (i, (k, rs)) in mints.iter().enumerate() {
        let start = refs(&mut out, rs);
        // Re-encoded only when the mint gained postings (curves change with them).
        let n = view.mints[*k].len();
        let blob = match encoded.get(*k) {
            Some((m, b)) if *m == n => b.clone(),
            _ => {
                let b = Arc::new(view.curves.get(*k).map(encode_curves).unwrap_or_default());
                encoded.insert((*k).to_owned(), (n, b.clone()));
                b
            }
        };
        let curves_at = out.len();
        out.extend_from_slice(&blob);
        let (state, ts) = match view.creates.get(*k) {
            None => (0u32, 0i64),
            Some((ts, complete)) => (1 + *complete as u32, *ts),
        };
        let at = off_mints + i * MINT;
        out[at..at + 8].copy_from_slice(&(key_at[i] as u64).to_le_bytes());
        out[at + 8..at + 12].copy_from_slice(&(k.len() as u32).to_le_bytes());
        out[at + 12..at + 16].copy_from_slice(&(rs.len() as u32).to_le_bytes());
        out[at + 16..at + 24].copy_from_slice(&(start as u64).to_le_bytes());
        out[at + 24..at + 32].copy_from_slice(&(curves_at as u64).to_le_bytes());
        out[at + 32..at + 36].copy_from_slice(&(blob.len() as u32).to_le_bytes());
        out[at + 36..at + 40].copy_from_slice(&state.to_le_bytes());
        out[at + 40..at + 48].copy_from_slice(&ts.to_le_bytes());
    }
    for (i, (k, rs)) in wallets.iter().enumerate() {
        let start = refs(&mut out, rs);
        let at = off_wallets + i * WALLET;
        out[at..at + 8].copy_from_slice(&(key_at[mints.len() + i] as u64).to_le_bytes());
        out[at + 8..at + 12].copy_from_slice(&(k.len() as u32).to_le_bytes());
        out[at + 12..at + 16].copy_from_slice(&(rs.len() as u32).to_le_bytes());
        out[at + 16..at + 24].copy_from_slice(&(start as u64).to_le_bytes());
    }
    let total = out.len();
    put(&mut out, 96, total as u64);
    out
}

/// A read-only mapping of a whole file.
struct Map {
    ptr: *const u8,
    len: usize,
}
// SAFETY: the mapping is read-only and never mutated; segment files are
// never written after they are renamed into place (module invariant).
unsafe impl Send for Map {}
unsafe impl Sync for Map {}
impl Map {
    fn open(path: &Path) -> Result<Self> {
        use std::os::fd::AsRawFd;
        let f = File::open(path)?;
        let len = f.metadata()?.len() as usize;
        ensure!(len >= HEADER, "{}: short segment", path.display());
        // SAFETY: fresh read-only shared mapping of an open file; the file
        // descriptor may be closed afterwards. `MAP_SHARED` relies on the
        // module invariant: the file is never truncated or written again.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_SHARED,
                f.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error()).context("mmap segment");
        }
        Ok(Self {
            ptr: ptr as *const u8,
            len,
        })
    }
    fn bytes(&self) -> &[u8] {
        // SAFETY: valid for `len` bytes while `self` lives.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}
impl Drop for Map {
    fn drop(&mut self) {
        // SAFETY: the mapping created in `open`.
        unsafe { libc::munmap(self.ptr as *mut _, self.len) };
    }
}

struct Segment {
    map: Map,
    first: u64,
    frames: u64,
    mints: u64,
    wallets: u64,
    off_frames: usize,
    off_mints: usize,
    off_wallets: usize,
    off_refs: usize,
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}
fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

struct MintEntry<'a> {
    curves: &'a [u8],
    create: Option<(i64, bool)>,
}

impl Segment {
    fn open(path: &Path) -> Result<Self> {
        let map = Map::open(path)?;
        let b = map.bytes();
        let bad = || anyhow::anyhow!("{}: inconsistent live segment", path.display());
        ensure!(&b[..8] == MAGIC, "{}: not a live segment", path.display());
        let h: Vec<usize> = (0..12).map(|i| u64_at(b, 8 + i * 8) as usize).collect();
        let (frames, mints, wallets, refs) = (h[1], h[2], h[3], h[4]);
        let table = |off: usize, n: usize, size: usize| n.checked_mul(size)?.checked_add(off);
        ensure!(
            h[11] == b.len()
                && h[5] == HEADER
                && table(h[5], frames, FRAME) == Some(h[6])
                && table(h[6], mints, MINT) == Some(h[7])
                && table(h[7], wallets, WALLET) == Some(h[8])
                && table(h[8], refs, REF) == Some(h[9])
                && h[9] <= h[10]
                && h[10] <= h[11],
            bad()
        );
        // Every range an entry names lies inside the file: lookups never panic.
        let range = |off: u64, len: u64| off.checked_add(len).is_some_and(|e| e <= b.len() as u64);
        for (base, n, size) in [(h[6], mints, MINT), (h[7], wallets, WALLET)] {
            for i in 0..n {
                let at = base + i * size;
                let (start, len) = (u64_at(b, at + 16), u32_at(b, at + 12) as u64);
                ensure!(
                    range(u64_at(b, at), u32_at(b, at + 8) as u64)
                        && start.checked_add(len).is_some_and(|e| e <= refs as u64),
                    bad()
                );
                if size == MINT {
                    ensure!(range(u64_at(b, at + 24), u32_at(b, at + 32) as u64), bad());
                }
            }
        }
        Ok(Segment {
            first: h[0] as u64,
            frames: frames as u64,
            mints: mints as u64,
            wallets: wallets as u64,
            off_frames: h[5],
            off_mints: h[6],
            off_wallets: h[7],
            off_refs: h[8],
            map,
        })
    }
    fn b(&self) -> &[u8] {
        self.map.bytes()
    }
    fn frame(&self, i: u64) -> (u64, u32) {
        let at = self.off_frames + (i - self.first) as usize * FRAME;
        (u64_at(self.b(), at), u32_at(self.b(), at + 8))
    }
    fn key(&self, at: usize) -> &[u8] {
        let (off, len) = (
            u64_at(self.b(), at) as usize,
            u32_at(self.b(), at + 8) as usize,
        );
        &self.b()[off..off + len]
    }
    /// Binary search of a sorted key table; returns the entry offset.
    fn find(&self, key: &str, wallet: bool) -> Option<usize> {
        let (base, n, size) = if wallet {
            (self.off_wallets, self.wallets, WALLET)
        } else {
            (self.off_mints, self.mints, MINT)
        };
        let (mut lo, mut hi) = (0usize, n as usize);
        while lo < hi {
            let mid = (lo + hi) / 2;
            let at = base + mid * size;
            match self.key(at).cmp(key.as_bytes()) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(at),
            }
        }
        None
    }
    fn refs(&self, at: usize, out: &mut Vec<RowRef>) {
        let b = self.b();
        let (len, start) = (u32_at(b, at + 12) as usize, u64_at(b, at + 16) as usize);
        for i in start..start + len {
            let r = self.off_refs + i * REF;
            out.push(RowRef {
                frame: u32_at(b, r),
                start: u32_at(b, r + 4),
                len: u32_at(b, r + 8),
                line: u64_at(b, r + 12),
                tx: token_history::tx::RowTx {
                    back: u32_at(b, r + 20),
                    before: u16::from_le_bytes([b[r + 24], b[r + 25]]),
                    source: b[r + 26],
                },
            });
        }
    }
    fn mint(&self, at: usize) -> MintEntry<'_> {
        let b = self.b();
        let (off, len) = (u64_at(b, at + 24) as usize, u32_at(b, at + 32) as usize);
        let state = u32_at(b, at + 36);
        MintEntry {
            curves: &b[off..off + len],
            create: (state > 0).then(|| (u64_at(b, at + 40) as i64, state == 2)),
        }
    }
}

// ---- Publisher ---------------------------------------------------------------------

struct Published {
    ino: u64,
    frames: usize,
    /// Last published frame: a journal rewritten in place does not match it.
    last: Option<(u64, u32)>,
    segments: Vec<String>,
}

/// Indexes the journals of `thp2` once and publishes them into `out`.
pub struct Publisher {
    thp2: PathBuf,
    out: PathBuf,
    open: OpenHours,
    /// This run, unique per publisher start (in `state.json` and file names).
    run: u64,
    /// Last generation used for file names: every publication attempt takes
    /// a new one, so a name is never written twice within a run.
    generation: u64,
    hours: BTreeMap<i64, Published>,
    /// Encoded curves per hour and mint, with the posting count they match.
    encoded: HashMap<i64, Encoded>,
    /// Last published state (without `generation`).
    state: Value,
    /// Files listed by the last [`KEEP`] states: kept that long after they
    /// left the state.
    previous: VecDeque<HashSet<String>>,
}

/// Run of the state published in `out`, if any.
fn published_run(out: &Path) -> Option<u64> {
    let v: Value = serde_json::from_slice(&fs::read(out.join(STATE)).ok()?).ok()?;
    v["run"].as_u64()
}

impl Publisher {
    /// Starts a new run: publishes an empty state for it (readers drop the
    /// earlier run's view), then removes the earlier run's files.
    pub fn new(thp2: &Path, out: &Path) -> Result<Self> {
        fs::create_dir_all(out)?;
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        let run = nanos.max(published_run(out).map_or(0, |r| r.saturating_add(1)));
        let p = Self {
            thp2: thp2.to_owned(),
            out: out.to_owned(),
            open: OpenHours::new(),
            run,
            generation: 0,
            hours: BTreeMap::new(),
            encoded: HashMap::new(),
            state: Value::Null,
            previous: VecDeque::new(),
        };
        let empty = json!({"v": 1, "run": run, "gen": 0, "until": null, "error": null,
            "hours": []});
        p.write(STATE, &serde_json::to_vec(&empty)?)?;
        // Readers mid-refresh on the old state miss these files and retry.
        for e in fs::read_dir(out)? {
            let p = e?.path();
            if p.extension().is_some_and(|x| x == "seg" || x == "tmp") {
                fs::remove_file(&p)?;
            }
        }
        Ok(p)
    }

    pub fn index(&self) -> &OpenHours {
        &self.open
    }

    /// The only way a file reaches the directory (module invariant): a new
    /// `.tmp` written whole, then renamed over `name`.
    fn write(&self, name: &str, bytes: &[u8]) -> Result<()> {
        let tmp = self.out.join(format!("{name}.tmp"));
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        drop(f);
        fs::rename(&tmp, self.out.join(name))?;
        Ok(())
    }

    /// One `OpenHours::tick`, then publishes what changed. Tick problems stay
    /// in the index as in `OpenHours` (last good state served, `until` held
    /// back) and are returned; a failed publication is retried in full.
    pub fn tick(&mut self, now: i64) -> Result<()> {
        let ticked = self.open.tick(&self.thp2, now);
        if let Err(e) = self.publish() {
            // Unknown what reached the directory: rewrite every hour next time.
            self.hours.clear();
            self.state = Value::Null;
            return Err(e);
        }
        ticked
    }

    fn publish(&mut self) -> Result<()> {
        // Taken even if this attempt fails: names are never written twice.
        self.generation += 1;
        let (run, generation) = (self.run, self.generation);
        let mut hours = Vec::new();
        let mut segments: Vec<(String, Vec<u8>)> = Vec::new();
        let Self {
            open,
            hours: published,
            encoded,
            ..
        } = self;
        let mut seen = BTreeSet::new();
        open.each_hour(&mut |v| {
            seen.insert(v.hour);
            let enc = encoded.entry(v.hour).or_default();
            let p = published.entry(v.hour).or_insert(Published {
                ino: v.ino,
                frames: 0,
                last: None,
                segments: Vec::new(),
            });
            // A rewritten journal is published again from its first frame.
            if p.ino != v.ino
                || p.frames > v.frames.len()
                || (p.frames > 0 && p.last != Some(v.frames[p.frames - 1]))
            {
                *p = Published {
                    ino: v.ino,
                    frames: 0,
                    last: None,
                    segments: Vec::new(),
                };
                enc.clear();
            }
            if v.frames.len() > p.frames {
                if p.segments.len() >= MAX_SEGMENTS {
                    p.segments.clear();
                    p.frames = 0;
                }
                let name = format!("h{}-{run}-{generation}.seg", v.hour);
                segments.push((name.clone(), build_segment(&v, p.frames, enc)));
                p.segments.push(name);
                p.frames = v.frames.len();
                p.last = v.frames.last().copied();
            }
            hours.push(json!({"hour": v.hour,
                "name": v.path.file_name().and_then(|n| n.to_str()).unwrap_or_default(),
                "ino": v.ino, "rows": v.rows, "broken": v.broken, "segments": p.segments}));
            Ok(())
        })?;
        published.retain(|h, _| seen.contains(h));
        encoded.retain(|h, _| seen.contains(h));
        for (name, bytes) in &segments {
            self.write(name, bytes)?;
        }
        let body = json!({"hours": hours, "until": self.open.coverage(&HashMap::new()).until,
            "error": self.open.error()});
        if body == self.state {
            return Ok(());
        }
        let mut state = body.clone();
        state["v"] = 1.into();
        state["run"] = run.into();
        state["gen"] = generation.into();
        self.write(STATE, &serde_json::to_vec(&state)?)?;
        self.state = body;
        let listed: HashSet<String> = self
            .hours
            .values()
            .flat_map(|p| p.segments.iter().cloned())
            .collect();
        // Readers open the files of the state they just read: a file leaves
        // the directory `KEEP` publications after it left the state.
        self.previous.push_front(listed);
        self.previous.truncate(KEEP + 1);
        for e in fs::read_dir(&self.out)? {
            let name = e?.file_name().into_string().unwrap_or_default();
            if name.ends_with(".seg") && !self.previous.iter().any(|l| l.contains(&name)) {
                let _ = fs::remove_file(self.out.join(&name));
            }
        }
        Ok(())
    }
}

// ---- Reader -------------------------------------------------------------------------

struct HourIndex {
    name: String,
    ino: u64,
    broken: bool,
    segments: Vec<Arc<Segment>>,
}
impl HourIndex {
    fn frame(&self, i: u32) -> Option<(u64, u32)> {
        let i = i as u64;
        let s = self
            .segments
            .iter()
            .rev()
            .find(|s| s.first <= i && i < s.first + s.frames)?;
        Some(s.frame(i))
    }
}

#[derive(Default)]
struct View {
    /// Publisher run and generation of the state (0, 0: nothing read yet).
    run: u64,
    generation: u64,
    /// The state file this view was built from.
    raw: Vec<u8>,
    until: Option<i64>,
    hours: BTreeMap<i64, HourIndex>,
    files: HashMap<String, Arc<Segment>>,
}

/// Rows of one key in one open hour (see `serve::open::Postings`).
pub struct Postings {
    pub hour: i64,
    hour_index: Arc<View>,
    pub refs: Vec<RowRef>,
}

#[derive(Default)]
struct Cache {
    map: HashMap<(i64, u64, u32), Arc<Vec<u8>>>,
    order: VecDeque<(i64, u64, u32)>,
    bytes: usize,
}

/// The published index, read in place. Refreshed when the state changes,
/// at most once per call that reads coverage.
pub struct Reader {
    dir: PathBuf,
    thp2: PathBuf,
    view: RwLock<Arc<View>>,
    cache: Mutex<Cache>,
}

fn decode_frame(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut raw = Vec::new();
    zstd::stream::read::Decoder::new(bytes)?
        .take(MAX_RAW + 1)
        .read_to_end(&mut raw)?;
    ensure!(raw.len() as u64 <= MAX_RAW, "journal frame decode limit");
    Ok(raw)
}

impl Reader {
    /// `dir`: the publisher's directory; `thp2`: the store whose journals it indexes.
    pub fn new(dir: &Path, thp2: &Path) -> Self {
        Self {
            dir: dir.to_owned(),
            thp2: thp2.to_owned(),
            view: RwLock::new(Arc::new(View::default())),
            cache: Mutex::new(Cache::default()),
        }
    }

    fn current(&self) -> Arc<View> {
        self.view.read().unwrap().clone()
    }

    /// Maps the published state if it changed. On failure (publisher
    /// mid-rotation, directory missing) the last good view stays. A segment
    /// gone between reading the state and opening it (a newer state replaced
    /// it) is retried once against the newer state.
    pub fn refresh(&self) -> Result<()> {
        match self.refresh_once() {
            Err(e)
                if e.downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
            {
                self.refresh_once()
            }
            r => r,
        }
    }

    fn refresh_once(&self) -> Result<()> {
        // A few KiB, replaced by rename: read whole, parsed only when it changed.
        let raw = match fs::read(self.dir.join(STATE)) {
            Ok(raw) => raw,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        let old = self.current();
        if old.raw == raw {
            return Ok(());
        }
        let state: Value = serde_json::from_slice(&raw)?;
        ensure!(state["v"] == 1, "unsupported live index state");
        let run = state["run"].as_u64().context("run")?;
        let generation = state["gen"].as_u64().context("gen")?;
        // A new run (publisher restarted) replaces the view whatever its
        // generation, and shares no file with the old one.
        let same_run = run == old.run;
        if same_run && generation <= old.generation {
            return Ok(());
        }
        let reuse = if same_run {
            &old.files
        } else {
            &HashMap::new()
        };
        let mut view = View {
            run,
            generation,
            raw,
            until: state["until"].as_i64(),
            ..Default::default()
        };
        for h in state["hours"].as_array().context("hours")? {
            let mut segments = Vec::new();
            for f in h["segments"].as_array().context("segments")? {
                let f = f.as_str().context("segment")?;
                ensure!(!f.contains('/'), "segment name");
                let s = match reuse.get(f).or_else(|| view.files.get(f)) {
                    Some(s) => s.clone(),
                    None => Arc::new(Segment::open(&self.dir.join(f))?),
                };
                view.files.insert(f.to_owned(), s.clone());
                segments.push(s);
            }
            let name = h["name"].as_str().context("name")?;
            ensure!(!name.contains('/'), "journal name");
            view.hours.insert(
                h["hour"].as_i64().context("hour")?,
                HourIndex {
                    name: name.to_owned(),
                    ino: h["ino"].as_u64().context("ino")?,
                    broken: h["broken"] == true,
                    segments,
                },
            );
        }
        let mut cur = self.view.write().unwrap();
        // Unless a concurrent refresh installed a newer state of the same run.
        if Arc::ptr_eq(&cur, &old) || (cur.run == view.run && cur.generation < view.generation) {
            *cur = Arc::new(view);
        }
        Ok(())
    }

    /// The mints with postings in an open hour, in text order.
    pub fn mints(&self, hour: i64) -> Vec<String> {
        let v = self.current();
        let Some(h) = v.hours.get(&hour) else {
            return Vec::new();
        };
        let mut all: HashSet<&[u8]> = HashSet::new();
        for s in &h.segments {
            for i in 0..s.mints as usize {
                all.insert(s.key(s.off_mints + i * MINT));
            }
        }
        let mut out: Vec<String> = all
            .into_iter()
            .filter_map(|k| std::str::from_utf8(k).ok().map(str::to_owned))
            .collect();
        out.sort_unstable();
        out
    }

    pub fn postings(&self, hour: i64, key: &str, wallet: bool) -> Option<Postings> {
        let v = self.current();
        let h = v.hours.get(&hour)?;
        let mut refs = Vec::new();
        for s in &h.segments {
            if let Some(at) = s.find(key, wallet) {
                s.refs(at, &mut refs);
            }
        }
        if refs.is_empty() {
            return None;
        }
        Some(Postings {
            hour,
            hour_index: v,
            refs,
        })
    }

    /// Decoded frame, shared across reads of this process.
    pub fn frame(&self, p: &Postings, frame: u32) -> Result<Arc<Vec<u8>>> {
        let h = p.hour_index.hours.get(&p.hour).context("open hour")?;
        let key = (p.hour, h.ino, frame);
        if let Some(v) = self.cache.lock().unwrap().map.get(&key) {
            return Ok(v.clone());
        }
        let (offset, len) = h.frame(frame).context("journal frame")?;
        let live = self.thp2.join("live");
        let file = File::open(live.join(&h.name))
            .or_else(|_| File::open(live.join("sealed").join(&h.name)))?;
        if file.metadata()?.ino() != h.ino {
            bail!(query::api_err(
                503,
                "storage_busy",
                json!({"message":"History is being updated. Please retry shortly.","retryAfterSeconds":1})
            ));
        }
        let mut buf = vec![0; len as usize];
        file.read_exact_at(&mut buf, offset)?;
        let raw = Arc::new(decode_frame(&buf)?);
        let mut c = self.cache.lock().unwrap();
        if c.map.insert(key, raw.clone()).is_none() {
            c.order.push_back(key);
            c.bytes += raw.len();
        }
        while c.bytes > CACHE_BYTES {
            let Some(old) = c.order.pop_front() else {
                break;
            };
            if let Some(v) = c.map.remove(&old) {
                c.bytes -= v.len();
            }
        }
        Ok(raw)
    }

    /// The newest entry of `mint` in an hour (cumulative curves and create).
    fn latest<'a>(h: &'a HourIndex, mint: &str) -> Option<MintEntry<'a>> {
        h.segments
            .iter()
            .rev()
            .find_map(|s| s.find(mint, false).map(|at| s.mint(at)))
    }
}

impl LiveCurves for Reader {
    fn coverage(&self, sealed: &HashMap<i64, String>) -> LiveCoverage {
        // Errors keep the last good view (as `OpenHours` keeps its index).
        let _ = self.refresh();
        let v = self.current();
        LiveCoverage {
            hours: v
                .hours
                .iter()
                .filter(|(h, x)| !x.broken && !sealed.contains_key(h))
                .map(|(h, _)| *h)
                .collect(),
            until: v.until,
        }
    }

    fn each_curves(
        &self,
        hours: &BTreeSet<i64>,
        f: &mut dyn FnMut(&str, &Curves) -> Result<()>,
    ) -> Result<()> {
        let v = self.current();
        for h in hours {
            let Some(hour) = v.hours.get(h) else {
                continue;
            };
            let mut done: HashSet<&[u8]> = HashSet::new();
            for s in hour.segments.iter().rev() {
                for i in 0..s.mints as usize {
                    let at = s.off_mints + i * MINT;
                    let key = s.key(at);
                    if !done.insert(key) {
                        continue;
                    }
                    let c = decode_curves(s.mint(at).curves)?;
                    f(std::str::from_utf8(key)?, &c)?;
                }
            }
        }
        Ok(())
    }

    fn summary(&self, hours: &BTreeSet<i64>, mint: &str) -> Summary {
        let v = self.current();
        let mut s = Summary {
            curves: Vec::new(),
            created: None,
        };
        for h in hours {
            let Some(e) = v.hours.get(h).and_then(|h| Self::latest(h, mint)) else {
                continue;
            };
            // Every mint posting has curves (`serve::open::apply`).
            if !e.curves.is_empty()
                && let Ok(c) = decode_curves(e.curves)
            {
                s.curves.push(c);
            }
            if s.created.is_none() {
                s.created = e.create;
            }
        }
        s
    }

    fn latest_row(&self, hours: &BTreeSet<i64>, mint: &str) -> Result<Option<Value>> {
        for h in hours.iter().rev() {
            let Some(p) = self.postings(*h, mint, false) else {
                continue;
            };
            if let Some(r) = p.refs.iter().max_by_key(|r| r.line) {
                return open::journal_row(&self.frame(&p, r.frame)?, r).map(Some);
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn curves_round_trip_exactly() {
        let mut c = Curves {
            skipped_ops: 3,
            ..Default::default()
        };
        let mut s = Series {
            quote_scale: 9,
            token_scale: 6,
            ..Default::default()
        };
        s.minutes.insert(
            29_000_000,
            Candle {
                open: f64::NAN,
                high: 1.5,
                low: -0.0,
                close: 1e-300,
                buys: 7,
                sells: 0,
                buy_quote: -12,
                sell_quote: i128::MAX,
                buy_token: i128::MIN,
                sell_token: 0,
            },
        );
        c.series.insert(("pool".into(), "quote".into()), s);
        let d = decode_curves(&encode_curves(&c)).unwrap();
        assert_eq!(encode_curves(&d), encode_curves(&c));
        let k = &d.series[&("pool".to_string(), "quote".to_string())].minutes[&29_000_000];
        assert!(k.open.is_nan() && k.buy_quote == -12 && k.buy_token == i128::MIN);
        assert!(decode_curves(&encode_curves(&c)[..10]).is_err());
    }
}
