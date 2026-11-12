//! Every token of a sealed hour, read in one pass over its blocks, with
//! the decoder and the row rules of a token read.
//!
//! A token read decodes every block holding its mint and keeps that mint's
//! rows: reading all tokens one by one decodes a block once per mint it
//! holds (5.4 times on average on a real day). Here each block is
//! decompressed and decoded once (`Flat::decode`, every row), its rows
//! grouped by mint, and each group goes through `flat::select` with that
//! mint as the read's key: the trades of mint `m` are the ones a token read
//! of `m` keeps from these blocks (same `Scan`, same `skipped`). Frames the
//! flat decoder does not read take the full decode (`packed2::decode_with`,
//! then `Scan::row`), as `sealed::read` does.
//!
//! Output, in stored order (blocks by id, the mints of a block in the order
//! of their first row there): one [`Piece`] per block, one run per mint, and
//! the hour's creations (`create` rows, as a read `withEvents` sees them).
//! A token whose trades span several blocks is deduplicated across them
//! ([`dedup_blocks`]), as a token read sorting its hour does.
//!
//! Used by `ctx.compute` for hours without a current derived file, and to
//! write derived files (`crate::derived`).
use crate::{
    Target,
    batch::Scan,
    compute::hour::{Create, Keys, Piece, dedup_blocks},
    flat::{self, Flat, Val},
    row::{self, Row},
};
use anyhow::{Context, Result, ensure};
use funrun_proto::columns::{BatchSource, SideFilter, market_flags as mf};
use std::collections::HashMap;
use std::path::Path;
use token_history::{
    history::expand_stored,
    packed2, pread,
    thp2::{BlockLoc, HourFiles, Store, decompress_frame},
};

/// Compressed bytes of blocks read and decoded together.
pub(crate) const GROUP_BYTES: u64 = 2 << 20;

/// One sealed hour, all tokens.
pub(crate) struct Hour {
    pub keys: Keys,
    pub pieces: Vec<Piece>,
    pub creates: Vec<Create>,
    /// Rows of the hour and compressed bytes read.
    pub rows: u64,
    pub bytes: u64,
    /// Trades removed as duplicates across blocks.
    pub duplicates: u64,
}

/// A store read hour by hour, all tokens at once. One per thread.
pub(crate) struct AllHours {
    pub store: Store,
    /// Addresses (global dictionary words) resolved so far.
    external: HashMap<u32, String>,
}

/// A token read's target for `key`: every side, every time, trades only,
/// with their market columns (`market.flags`).
fn target(key: &str) -> Target<'_> {
    Target {
        key,
        wallet: false,
        side: SideFilter::Any,
        since: i64::MIN,
        until: i64::MAX,
        with_signatures: false,
        market: true,
        events: false,
        order: false,
        tx: false,
    }
}

/// The creation a `create` row records, as a read `withEvents` returns its
/// event: `(time, line, signer)`.
pub(crate) fn create_of<'r>(row: &'r Row<'_>) -> Option<(i64, u64, Option<&'r str>)> {
    let (kind, ..) = row.event()?;
    if kind != mf::EVENT_CREATE {
        return None;
    }
    row::as_i64(row.get(row::TIMESTAMP))?;
    let line = row.provider_line()?;
    let ctx = row.ctx(0)?;
    Some((ctx.ts, line, ctx.signer))
}

impl AllHours {
    pub fn open(dir: &Path) -> Result<Self> {
        Ok(AllHours {
            store: Store::open(dir)?,
            external: HashMap::new(),
        })
    }

    /// Plans sealed `hour` (`None`: not stored).
    pub fn files(&self, hour: i64) -> Result<Option<HourFiles>> {
        self.store.hour_files(hour)
    }

    /// Every token of the hour `files` planned. `stop` is asked between
    /// groups of blocks (`true`: give up, `Ok(None)`).
    pub fn read(&mut self, files: &HourFiles, stop: &dyn Fn() -> bool) -> Result<Option<Hour>> {
        let hour = files.hour;
        let mut out = Hour {
            keys: Keys::default(),
            pieces: Vec::with_capacity(files.blocks.len()),
            creates: Vec::new(),
            rows: 0,
            bytes: 0,
            duplicates: 0,
        };
        let groups = groups(&files.blocks, GROUP_BYTES);
        for (k, group) in groups.iter().enumerate() {
            if stop() {
                return Ok(None);
            }
            if let Some(next) = groups.get(k + 1) {
                for b in *next {
                    pread::will_need(&files.file, b.offset, b.length);
                }
            }
            let mut raws = Vec::with_capacity(group.len());
            for b in *group {
                ensure!(b.length <= 256 << 20, "block length");
                let mut buf = vec![0u8; b.length as usize];
                pread::read_exact_at(&files.file, &mut buf, b.offset)?;
                out.bytes += b.length;
                let raw = decompress_frame(&buf)?;
                ensure!(packed2::row_count(&raw)? == b.rows as usize, "block rows");
                out.rows += b.rows as u64;
                raws.push(raw);
            }
            let mut ids = Vec::new();
            let flats: Vec<Option<Flat>> = raws
                .iter()
                .map(|raw| {
                    let f = Flat::decode(raw, None, true);
                    if let Some(f) = &f {
                        f.external(&mut ids);
                    }
                    f
                })
                .collect();
            flat::resolve(&self.store, &mut ids, &mut self.external)?;
            for ((b, raw), f) in group.iter().zip(&raws).zip(flats) {
                let piece = match f {
                    Some(f) => self.flat_block(hour, b, &f, &mut out)?,
                    None => self.full_block(hour, b, raw, &mut out)?,
                };
                out.pieces.push(piece);
            }
        }
        out.duplicates = dedup_blocks(&mut out.pieces);
        Ok(Some(out))
    }

    fn flat_block(&self, hour: i64, b: &BlockLoc, f: &Flat, out: &mut Hour) -> Result<Piece> {
        let w = f.words(&self.external)?;
        // Mints in the order of their first row; create rows apart.
        let mut order: Vec<(u32, Vec<u32>)> = Vec::new();
        let mut at: HashMap<u32, usize> = HashMap::new();
        let mut creates: Vec<u32> = Vec::new();
        for pos in 0..b.rows {
            let j = f.object(pos)?;
            if let Val::Word(id) = f.get(row::MINT, j) {
                let i = *at.entry(id).or_insert_with(|| {
                    order.push((id, Vec::new()));
                    order.len() - 1
                });
                order[i].1.push(pos);
                if let Val::Word(a) = f.get(row::ACTION, j)
                    && w.text(a).is_ok_and(|s| s == "create")
                {
                    creates.push(pos);
                }
            }
        }
        let mut piece = Piece::new(b.id);
        for (id, positions) in &order {
            let key = w.text(*id).map_err(|_| anyhow::anyhow!("mint word"))?;
            let t = target(key);
            let mut scan = Scan::new(&t);
            scan.block_start(b.id, b.row_start);
            flat::select(
                &t,
                hour,
                (b.id, b.rows),
                Some(positions),
                f,
                &w,
                &|_| None,
                &mut scan,
            )?;
            let skipped = scan.skipped_times();
            let batch = scan.finish(hour, BatchSource::Sealed, true);
            let mint = out.keys.text_id(key);
            // Rows of the mint by provider line (a line held twice: the
            // last, as the read keeps it).
            let mut rows: HashMap<u32, u32> = HashMap::with_capacity(positions.len());
            for &pos in positions {
                let j = f.object(pos)?;
                let archive = f.get(row::ARCHIVE_LINE, j);
                let line = f.as_u64(if matches!(archive, Val::Absent) {
                    f.get(row::LIVE_LINE, j)
                } else {
                    archive
                });
                if let Some(l) = line.and_then(|l| u32::try_from(l).ok()) {
                    rows.insert(l, pos);
                }
            }
            piece.push_batch(&mut out.keys, mint, &batch, skipped, &|l| {
                rows.get(&l).copied()
            })?;
        }
        for pos in creates {
            let j = f.object(pos)?;
            let r = f.row(j, &w)?;
            self.push_create(&r, out)?;
        }
        Ok(piece)
    }

    fn full_block(&self, hour: i64, b: &BlockLoc, raw: &[u8], out: &mut Hour) -> Result<Piece> {
        let (store, external) = (&self.store, &self.external);
        let decoded = packed2::decode_with(raw, &|e| match external.get(&e) {
            Some(s) => Ok(s.clone()),
            None => store.address(e),
        })?;
        let mut values = Vec::with_capacity(decoded.len());
        for v in decoded {
            values.push(expand_stored(v, &[])?);
        }
        let mut order: Vec<String> = Vec::new();
        let mut positions: Vec<Vec<usize>> = Vec::new();
        let mut index: HashMap<String, usize> = HashMap::new();
        for (pos, v) in values.iter().enumerate() {
            let r = row::from_value(v)?;
            if let Some(mint) = row::as_str(r.get(row::MINT)) {
                let i = *index.entry(mint.to_owned()).or_insert_with(|| {
                    order.push(mint.to_owned());
                    positions.push(Vec::new());
                    order.len() - 1
                });
                positions[i].push(pos);
            }
        }
        let mut piece = Piece::new(b.id);
        for (mint, ps) in order.iter().zip(&positions) {
            let t = target(mint);
            let mut scan = Scan::new(&t);
            scan.block_start(b.id, b.row_start);
            for &pos in ps {
                let r = row::from_value(&values[pos])?;
                scan.row(&t, hour, &r, (b.id, pos as u32), None)?;
            }
            let skipped = scan.skipped_times();
            let batch = scan.finish(hour, BatchSource::Sealed, true);
            let id = out.keys.text_id(mint);
            let mut rows: HashMap<u32, u32> = HashMap::with_capacity(ps.len());
            for &pos in ps {
                let r = row::from_value(&values[pos])?;
                if let Some(l) = r.provider_line().and_then(|l| u32::try_from(l).ok()) {
                    rows.insert(l, pos as u32);
                }
            }
            piece.push_batch(&mut out.keys, id, &batch, skipped, &|l| {
                rows.get(&l).copied()
            })?;
            for &pos in ps {
                let r = row::from_value(&values[pos])?;
                self.push_create(&r, out)?;
            }
        }
        Ok(piece)
    }

    fn push_create(&self, r: &Row<'_>, out: &mut Hour) -> Result<()> {
        let Some(mint) = row::as_str(r.get(row::MINT)) else {
            return Ok(());
        };
        if let Some((time, line, signer)) = create_of(r) {
            let mint = out.keys.text_id(mint);
            let creator = signer.map(|s| out.keys.text_id(s));
            out.creates.push(Create {
                mint,
                time,
                line: u32::try_from(line).context("provider line")?,
                creator,
            });
        }
        Ok(())
    }
}

/// Consecutive blocks, up to `max` compressed bytes a group (one at least).
fn groups(blocks: &[BlockLoc], max: u64) -> Vec<&[BlockLoc]> {
    let mut out = Vec::new();
    let mut rest = blocks;
    while !rest.is_empty() {
        let (mut n, mut bytes) = (1, rest[0].length);
        while n < rest.len() && bytes + rest[n].length <= max {
            bytes += rest[n].length;
            n += 1;
        }
        let (g, tail) = rest.split_at(n);
        out.push(g);
        rest = tail;
    }
    out
}
