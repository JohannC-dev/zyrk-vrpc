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
    compute::hour::{Create, Keys, Piece},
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
    /// Keys (`history::address_key`) of the mints with a `create` row,
    /// whatever else the row holds (`derived_summary`).
    pub create_rows: std::collections::BTreeSet<Vec<u8>>,
    /// [`AllHours::read_signals`]: every token's batch and every creation
    /// go here instead of into `pieces`.
    pub signals: Option<crate::signals::Extract>,
}

/// A store read hour by hour, all tokens at once. One per thread.
pub(crate) struct AllHours {
    pub store: Store,
    /// Addresses (global dictionary words) resolved so far.
    external: HashMap<u32, String>,
}

impl AllHours {
    /// Addresses resolved so far (they are kept until the reader is dropped).
    pub(crate) fn resolved(&self) -> usize {
        self.external.len()
    }
}

/// A token read's target for `key`: every side, every time, with market
/// columns and signed virtual reserves. When `events` is true (for `cols.t2`
/// v4), also collects pool event rows alongside trades (`keep_event_trades`).
fn target(key: &str, events: bool, signed: bool) -> Target<'_> {
    Target {
        key,
        wallet: false,
        side: SideFilter::Any,
        since: i64::MIN,
        until: i64::MAX,
        with_signatures: false,
        market: true,
        events,
        order: false,
        tx: false,
        signed_virtual: signed,
        quote_price_sol: false,
        token_owner: false,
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
    ///
    /// One `Scan` per mint for the whole hour, as a token read: a mint in
    /// several blocks (the index's postings say which; they need not follow
    /// each other) is read until its last block, its trades then sorted,
    /// deduplicated and chain-checked (`market.flags`) over the hour, and
    /// cut back into one run per block.
    pub fn read(&mut self, files: &HourFiles, stop: &dyn Fn() -> bool) -> Result<Option<Hour>> {
        self.read_mode(files, stop, None)
    }

    /// The same read, each token's whole batch (market columns with the
    /// signed virtual reserves) and each creation given to `crate::signals`
    /// instead of being cut into pieces.
    pub fn read_signals(
        &mut self,
        files: &HourFiles,
        stop: &dyn Fn() -> bool,
    ) -> Result<Option<crate::signals::Extract>> {
        let e = crate::signals::Extract::new(files.hour);
        Ok(self
            .read_mode(files, stop, Some(e))?
            .and_then(|h| h.signals))
    }

    fn read_mode(
        &mut self,
        files: &HourFiles,
        stop: &dyn Fn() -> bool,
        signals: Option<crate::signals::Extract>,
    ) -> Result<Option<Hour>> {
        let hour = files.hour;
        let mut out = Hour {
            keys: Keys::default(),
            pieces: Vec::with_capacity(files.blocks.len()),
            creates: Vec::new(),
            rows: 0,
            bytes: 0,
            duplicates: 0,
            create_rows: Default::default(),
            signals,
        };
        let multi = self.multi_block_mints(hour)?;
        let mut open: HashMap<String, Carry> = HashMap::new();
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
                let mut piece = Piece::new(b.id);
                piece.extended = out.signals.is_none();
                out.pieces.push(piece);
                let at = out.pieces.len() - 1;
                match f {
                    Some(f) => self.flat_block(hour, b, at, &f, &multi, &mut open, &mut out)?,
                    None => self.full_block(hour, b, at, raw, &multi, &mut open, &mut out)?,
                }
            }
        }
        // Mints the postings said were in more blocks than they are.
        let mut rest: Vec<(String, Carry)> = open.into_iter().collect();
        rest.sort_by(|a, b| a.0.cmp(&b.0));
        for (_, c) in rest {
            c.finish(hour, &mut out)?;
        }
        Ok(Some(out))
    }

    /// The mints of `hour` in more than one block, and their last block,
    /// from the index's postings (`token_blocks`, or the day's rows of an
    /// older index).
    fn multi_block_mints(&self, hour: i64) -> Result<HashMap<String, u32>> {
        let db = &self.store.db;
        let (day, hod) = (hour.div_euclid(24), hour.rem_euclid(24) as u64);
        let mut blocks: HashMap<u32, (u32, u32, u32)> = HashMap::new();
        token_history::thp2::in_read_tx(db, || {
            let mut st = db.prepare_cached(&format!(
                "SELECT mint,blocks FROM {} WHERE day=?1 AND hod IN (-1, ?2)",
                token_history::thp2::TokenLayout::of(db)?.blocks()
            ))?;
            let mut q = st.query(rusqlite::params![day, hod as i64])?;
            while let Some(r) = q.next()? {
                let mint: u32 = r.get(0)?;
                for e in token_history::thp2::parse_entries(&r.get::<_, Vec<u8>>(1)?, 4)? {
                    if e[0] == hod {
                        let b = u32::try_from(e[1])?;
                        let x = blocks.entry(mint).or_insert((b, b, 0));
                        x.0 = x.0.min(b);
                        x.1 = x.1.max(b);
                        x.2 += 1;
                    }
                }
            }
            Ok(())
        })?;
        let ids: Vec<u32> = blocks
            .iter()
            .filter(|(_, x)| x.0 != x.1)
            .map(|(id, _)| *id)
            .collect();
        let mut out = HashMap::with_capacity(ids.len());
        for (id, text) in self.store.addresses(&ids)? {
            out.insert(text, blocks[&id].1);
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    fn flat_block(
        &self,
        hour: i64,
        b: &BlockLoc,
        at: usize,
        f: &Flat,
        multi: &HashMap<String, u32>,
        open: &mut HashMap<String, Carry>,
        out: &mut Hour,
    ) -> Result<()> {
        let w = f.words(&self.external)?;
        // Mints in the order of their first row; create rows apart.
        let mut order: Vec<(u32, Vec<u32>)> = Vec::new();
        let mut index: HashMap<u32, usize> = HashMap::new();
        let mut creates: Vec<u32> = Vec::new();
        for pos in 0..b.rows {
            let j = f.object(pos)?;
            if let Val::Word(id) = f.get(row::MINT, j) {
                let i = *index.entry(id).or_insert_with(|| {
                    order.push((id, Vec::new()));
                    order.len() - 1
                });
                order[i].1.push(pos);
                if let Val::Word(a) = f.get(row::ACTION, j)
                    && w.text(a).is_ok_and(|s| s == "create")
                {
                    creates.push(pos);
                    if let Ok(m) = w.text(id) {
                        out.create_rows
                            .insert(token_history::history::address_key(m));
                    }
                }
            }
        }
        for (id, positions) in &order {
            let key = w.text(*id).map_err(|_| anyhow::anyhow!("mint word"))?;
            if key.is_empty() {
                continue;
            }
            let events = out.signals.is_none();
            let mut c = open
                .remove(key)
                .unwrap_or_else(|| Carry::new(key, events, true));
            let t = target(key, events, true);
            c.scan.block_start(b.id, b.row_start);
            flat::select(
                &t,
                hour,
                (b.id, b.rows),
                Some(positions),
                f,
                &w,
                &|_| None,
                &mut c.scan,
            )?;
            for &pos in positions {
                let j = f.object(pos)?;
                let archive = f.get(row::ARCHIVE_LINE, j);
                let line = f.as_u64(if matches!(archive, Val::Absent) {
                    f.get(row::LIVE_LINE, j)
                } else {
                    archive
                });
                if let Some(l) = line.and_then(|l| u32::try_from(l).ok()) {
                    c.rows.insert(l, (at, pos));
                }
            }
            c.pieces.push(at);
            c.done(b.id, multi, open, hour, out)?;
        }
        for pos in creates {
            let j = f.object(pos)?;
            let r = f.row(j, &w)?;
            self.push_create(&r, out)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn full_block(
        &self,
        hour: i64,
        b: &BlockLoc,
        at: usize,
        raw: &[u8],
        multi: &HashMap<String, u32>,
        open: &mut HashMap<String, Carry>,
        out: &mut Hour,
    ) -> Result<()> {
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
                if row::as_str(r.get(row::ACTION)) == Some("create") {
                    out.create_rows
                        .insert(token_history::history::address_key(mint));
                }
                let i = *index.entry(mint.to_owned()).or_insert_with(|| {
                    order.push(mint.to_owned());
                    positions.push(Vec::new());
                    order.len() - 1
                });
                positions[i].push(pos);
            }
        }
        for (mint, ps) in order.iter().zip(&positions) {
            if mint.is_empty() {
                continue;
            }
            let events = out.signals.is_none();
            let mut c = open
                .remove(mint)
                .unwrap_or_else(|| Carry::new(mint, events, true));
            let t = target(mint, events, true);
            c.scan.block_start(b.id, b.row_start);
            for &pos in ps {
                let r = row::from_value(&values[pos])?;
                c.scan.row(&t, hour, &r, (b.id, pos as u32), None)?;
                if let Some(l) = r.provider_line().and_then(|l| u32::try_from(l).ok()) {
                    c.rows.insert(l, (at, pos as u32));
                }
                self.push_create(&r, out)?;
            }
            c.pieces.push(at);
            c.done(b.id, multi, open, hour, out)?;
        }
        Ok(())
    }

    fn push_create(&self, r: &Row<'_>, out: &mut Hour) -> Result<()> {
        let Some(mint) = row::as_str(r.get(row::MINT)) else {
            return Ok(());
        };
        if let Some((time, line, signer)) = create_of(r) {
            if let Some(s) = out.signals.as_mut() {
                let slot = r.ctx(0).map(|c| c.slot);
                s.create(mint, slot, time, line, signer);
                return Ok(());
            }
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

/// The read of one mint over the hour's blocks it is in.
struct Carry {
    mint: String,
    scan: Scan,
    /// The pieces (blocks) it is in, in order.
    pieces: Vec<usize>,
    /// Piece and row of each of its provider lines (a line twice: the last).
    rows: HashMap<u32, (usize, u32)>,
}

impl Carry {
    fn new(mint: &str, events: bool, signed: bool) -> Carry {
        let mut scan = Scan::new(&target(mint, events, signed));
        if events {
            scan.set_keep_event_trades(true);
        }
        Carry {
            mint: mint.to_owned(),
            scan,
            pieces: Vec::new(),
            rows: HashMap::new(),
        }
    }

    /// After block `block`: finished unless the mint has a later block.
    fn done(
        self,
        block: u32,
        multi: &HashMap<String, u32>,
        open: &mut HashMap<String, Carry>,
        hour: i64,
        out: &mut Hour,
    ) -> Result<()> {
        match multi.get(&self.mint) {
            Some(&last) if block < last => {
                open.insert(self.mint.clone(), self);
                Ok(())
            }
            _ => self.finish(hour, out),
        }
    }

    /// The mint's trades of the hour, one run per block (rejected times on
    /// its first).
    fn finish(self, hour: i64, out: &mut Hour) -> Result<()> {
        let skipped = self.scan.skipped_times();
        let batch = self.scan.finish(hour, BatchSource::Sealed, true);
        if let Some(s) = out.signals.as_mut() {
            return s.batch(&batch);
        }
        let mint = out.keys.text_id(&self.mint);
        let mut by_piece: Vec<Vec<usize>> = vec![Vec::new(); self.pieces.len()];
        for i in 0..batch.len {
            let p = self
                .rows
                .get(&batch.line[i])
                .and_then(|(p, _)| self.pieces.iter().position(|x| x == p))
                .unwrap_or(0);
            by_piece[p].push(i);
        }
        let mut skipped = Some(skipped);
        for (k, rows) in by_piece.iter().enumerate() {
            let s = if k == 0 {
                skipped.take().unwrap_or_default()
            } else {
                Vec::new()
            };
            let lines = &self.rows;
            out.pieces[self.pieces[k]].push_rows(
                &mut out.keys,
                mint,
                &batch,
                rows,
                s,
                &|l| lines.get(&l).map(|x| x.1),
                true,
            )?;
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
