//! The order of one stored hour: its rows read once, the blocks of their
//! slots streamed from a source, `order.t2` written next to its blocks.
use super::*;
use crate::thp2::{Store, hour_row};
use std::collections::BTreeMap;

/// Produced blocks of a slot range, in slot order.
pub trait BlockSource {
    fn blocks(
        &mut self,
        from: u64,
        to: u64,
        f: &mut dyn FnMut(ChainBlock) -> Result<()>,
    ) -> Result<()>;
    /// What fetching cost so far (requests, retries, bytes), if measured.
    fn fetch_stats(&self) -> Value {
        Value::Null
    }
    /// True when `blocks` delivers every finalized block of the range (each
    /// linked to the previous one): a slot without block was not finalized.
    fn exact_coverage(&self) -> bool {
        false
    }
    /// True when the blocks carry no events (finality only, [`super::finality`]):
    /// rows of a delivered slot get no order, only the finality answer.
    fn finality_only(&self) -> bool {
        false
    }
    /// Whether the next ranges need the transactions' signatures (some rows
    /// still have theirs). A source that always has them ignores it.
    fn want_signatures(&mut self, _on: bool) {}
    /// The last answer looked wrong (see [`check_not_finalized`]): the next
    /// try should ask elsewhere if the source can.
    fn distrust(&mut self) {}
}

/// Most rows of an hour that may be `NOT_FINALIZED` before its order file is
/// refused: [`MAX_NOT_FINALIZED_SHARE`] of the rows, and never fewer than
/// this. Measured 10 November: 140 rows over 5 hours (4.8 million rows), at
/// most 74 in one hour, 0.003 %.
pub const MAX_NOT_FINALIZED_ROWS: u64 = 200;
/// 1 %: three hundred times the share measured.
pub const MAX_NOT_FINALIZED_SHARE: f64 = 0.01;

/// Refuses an order where far more rows are `NOT_FINALIZED` than the chain
/// ever skips: the source most likely missed blocks it has not (a lagging or
/// pruned node), and writing it would flag real trades for good. The hour is
/// retried at the next pass, from another URL.
pub fn check_not_finalized(stats: &MatchStats) -> Result<()> {
    let limit = MAX_NOT_FINALIZED_ROWS.max((stats.rows as f64 * MAX_NOT_FINALIZED_SHARE) as u64);
    ensure!(
        stats.not_finalized <= limit,
        "{} of {} rows without finalized block (more than {limit}): source answer \
         not trusted, order not written",
        stats.not_finalized,
        stats.rows
    );
    Ok(())
}
impl BlockSource for sqd::Portal {
    fn blocks(
        &mut self,
        from: u64,
        to: u64,
        f: &mut dyn FnMut(ChainBlock) -> Result<()>,
    ) -> Result<()> {
        sqd::Portal::blocks(self, from, to, f)
    }
    fn fetch_stats(&self) -> Value {
        serde_json::to_value(&self.stats).unwrap_or(Value::Null)
    }
    fn exact_coverage(&self) -> bool {
        true
    }
    fn want_signatures(&mut self, on: bool) {
        self.signatures = on;
    }
}

impl BlockSource for sqd::Parallel {
    fn blocks(
        &mut self,
        from: u64,
        to: u64,
        f: &mut dyn FnMut(ChainBlock) -> Result<()>,
    ) -> Result<()> {
        sqd::Parallel::blocks(self, from, to, f)
    }
    fn fetch_stats(&self) -> Value {
        serde_json::to_value(self.stats()).unwrap_or(Value::Null)
    }
    fn exact_coverage(&self) -> bool {
        true
    }
    fn want_signatures(&mut self, on: bool) {
        for p in &mut self.portals {
            p.signatures = on;
        }
    }
}

/// Blocks saved from the portal (JSON lines, zstd or plain), for audits and
/// tests. Covers the range only if every saved line lies in it in order.
pub struct SavedBlocks(pub Vec<std::path::PathBuf>);
impl BlockSource for SavedBlocks {
    fn blocks(
        &mut self,
        from: u64,
        to: u64,
        f: &mut dyn FnMut(ChainBlock) -> Result<()>,
    ) -> Result<()> {
        use std::io::BufRead;
        let decoder = pump_decode::Decoder::new();
        for p in &self.0 {
            let file = File::open(p)?;
            let r: Box<dyn std::io::Read> = if p.extension().is_some_and(|e| e == "zst") {
                Box::new(zstd::stream::read::Decoder::new(file)?)
            } else {
                Box::new(file)
            };
            for line in std::io::BufReader::new(r).lines() {
                let line = line?;
                // Cheap range check before the full parse.
                let v: Value = serde_json::from_str(&line)?;
                let s = v["header"]["number"].as_u64().context("block number")?;
                if s >= from && s <= to {
                    f(sqd::decode_block(&v, &decoder)?)?;
                }
            }
        }
        Ok(())
    }
}

/// Slot ranges to fetch: the hour's row slots, split where they leave a gap
/// of more than `gap` slots (a late or odd row does not pull thousands of
/// blocks between).
pub fn slot_ranges(slots: impl Iterator<Item = u64>, gap: u64) -> Vec<(u64, u64)> {
    let mut s: Vec<u64> = slots.collect();
    s.sort_unstable();
    s.dedup();
    let mut out: Vec<(u64, u64)> = Vec::new();
    for x in s {
        match out.last_mut() {
            Some(r) if x <= r.1 + gap => r.1 = x,
            _ => out.push((x, x)),
        }
    }
    out
}

/// Orders by row number, block times seen (slot, s), slot ranges covered.
pub type Ordered = (Vec<RowOrder>, Vec<(u64, i64)>, Vec<(u64, u64)>);

/// Joins rows (any order, row numbers `0..rows.len()`) with the blocks of
/// their slots. Returns the orders by row number, the block times seen and
/// the ranges covered.
pub fn order_rows(
    rows: &[RowKeys],
    source: &mut dyn BlockSource,
    stats: &mut MatchStats,
) -> Result<Ordered> {
    let source_exact = source.exact_coverage();
    let finality_only = source.finality_only();
    source.want_signatures(rows.iter().any(|r| r.signature.is_some()));
    let mut by_slot: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
    for (i, r) in rows.iter().enumerate() {
        if let Some(s) = r.slot {
            by_slot.entry(s).or_default().push(i);
        }
    }
    let ranges = slot_ranges(by_slot.keys().copied(), 600);
    // Chain trades left unmatched are counted inside the bulk of the hour
    // only: its first and last slots hold rows of the neighbouring hours.
    let keys: Vec<u64> = by_slot.keys().copied().collect();
    let (core_lo, core_hi) = if keys.is_empty() {
        (1, 0)
    } else {
        (
            keys[keys.len() / 100],
            keys[keys.len() - 1 - keys.len() / 100],
        )
    };
    let mut orders: Vec<Option<RowOrder>> = vec![None; rows.len()];
    let mut times = Vec::new();
    for &(from, to) in &ranges {
        source.blocks(from, to, &mut |b| {
            let Some(idx) = by_slot.get(&b.slot) else {
                if !finality_only {
                    times.push((b.slot, b.time));
                }
                return Ok(());
            };
            if finality_only {
                // Finalized block, no chain order: provider order.
                for &i in idx {
                    orders[i] = Some(RowOrder::unknown(flags::UNKNOWN_NOT_COVERED));
                }
                return Ok(());
            }
            times.push((b.slot, b.time));
            let refs: Vec<&RowKeys> = idx.iter().map(|&i| &rows[i]).collect();
            let (o, unmatched) = match_slot(&b, &refs);
            if (core_lo..=core_hi).contains(&b.slot) {
                stats.chain_trades +=
                    b.events.iter().filter(|e| e.kind == Kind::Trade).count() as u64;
                stats.chain_trades_unmatched += unmatched;
            }
            for (&i, o) in idx.iter().zip(o) {
                orders[i] = Some(o);
            }
            Ok(())
        })?;
    }
    times.sort_unstable();
    times.dedup_by_key(|t| t.0);
    let orders: Vec<RowOrder> = orders
        .into_iter()
        .zip(rows)
        .map(|(o, r)| {
            let o = o.unwrap_or_else(|| {
                RowOrder::unknown(if r.slot.is_none() {
                    flags::UNKNOWN_NO_KEY
                } else if source_exact {
                    // Every produced block of the range came, linked to
                    // the previous one: no block means none was finalized.
                    flags::NOT_FINALIZED
                } else {
                    flags::UNKNOWN_NOT_COVERED
                })
            });
            stats.add(&o, r);
            o
        })
        .collect();
    Ok((orders, times, ranges))
}

/// What `order_hour` did.
#[derive(Debug, serde::Serialize)]
pub struct HourOrder {
    pub name: String,
    pub rows: u64,
    pub file_bytes: u64,
    pub read_seconds: f64,
    pub seconds: f64,
    pub stats: MatchStats,
    /// The source's counters after this hour (cumulative over a run).
    pub fetch: Value,
}

/// Rows of a stored hour as `RowKeys` (row number = `row_start` + position).
pub fn hour_keys(
    store: &mut Store,
    hour: i64,
) -> Result<Option<(crate::thp2::HourRow, Vec<RowKeys>)>> {
    let Some(files) = store.hour_files(hour)? else {
        return Ok(None);
    };
    let mut rows = Vec::with_capacity(files.row.rows as usize);
    for b in &files.blocks {
        let (start, block) = store.block(hour, b.id)?;
        ensure!(start == b.row_start, "block start");
        for (k, r) in block.iter().enumerate() {
            rows.push(RowKeys::of(start + k as u32, r));
        }
    }
    rows.sort_by_key(|r| r.row);
    ensure!(
        rows.len() as u64 == files.row.rows
            && rows.iter().enumerate().all(|(i, r)| r.row == i as u32),
        "rows of hour {hour} are not numbered 0..{}",
        files.row.rows
    );
    Ok(Some((files.row, rows)))
}

/// The rows of a stored hour, read ahead of `order_loaded` (seconds taken).
pub struct Loaded {
    pub row: crate::thp2::HourRow,
    pub rows: Vec<RowKeys>,
    pub read_seconds: f64,
}

/// Reads the rows of a stored hour; `Ok(None)` when it is gone.
pub fn load_hour(dir: &Path, hour: i64) -> Result<Option<Loaded>> {
    let t0 = std::time::Instant::now();
    let mut store = Store::open(dir)?;
    Ok(hour_keys(&mut store, hour)?.map(|(row, rows)| Loaded {
        row,
        rows,
        read_seconds: t0.elapsed().as_secs_f64(),
    }))
}

/// Computes and installs `order.t2` of a stored hour. `Ok(None)` when the
/// hour is gone or changed meanwhile (nothing installed).
pub fn order_hour(
    dir: &Path,
    hour: i64,
    source: &mut dyn BlockSource,
) -> Result<Option<HourOrder>> {
    let loaded = load_hour(dir, hour)?;
    order_loaded(dir, hour, loaded, source)
}

/// `order_hour` with rows read beforehand (e.g. while the previous hour was
/// fetched). Rows read before the hour changed are read again first.
pub fn order_loaded(
    dir: &Path,
    hour: i64,
    loaded: Option<Loaded>,
    source: &mut dyn BlockSource,
) -> Result<Option<HourOrder>> {
    let t0 = std::time::Instant::now();
    let store = Store::open(dir)?;
    let current = |l: &Loaded| -> Result<bool> {
        let rev = order_revision(&l.row.name, l.row.rows, &l.row.receipt);
        Ok(hour_row(&store.db, hour)?
            .is_some_and(|r| order_revision(&r.name, r.rows, &r.receipt) == rev))
    };
    let loaded = match loaded {
        Some(l) if current(&l)? => l,
        _ => match load_hour(dir, hour)? {
            Some(l) => l,
            None => return Ok(None),
        },
    };
    let Loaded {
        row,
        rows,
        read_seconds,
    } = loaded;
    let mut stats = MatchStats::default();
    let (orders, times, covered) = order_rows(&rows, source, &mut stats)?;
    drop(rows);
    if let Err(e) = check_not_finalized(&stats) {
        source.distrust();
        return Err(e);
    }
    let hdir = dir.join("hours").join(&row.name);
    let odir = order_hour_dir(dir, &row.name);
    let revision = order_revision(&row.name, row.rows, &row.receipt);
    let mut summary = serde_json::to_value(&stats)?;
    summary["mode"] = mode_name(source.finality_only()).into();
    let still = |store: &Store| -> Result<bool> {
        Ok(hour_row(&store.db, hour)?
            .is_some_and(|r| order_revision(&r.name, r.rows, &r.receipt) == revision))
    };
    if !still(&store)? || !hdir.is_dir() {
        return Ok(None);
    }
    std::fs::create_dir_all(&odir)?;
    let file_bytes = write_order_file(&odir, revision, &orders, &times, &covered, &summary)?;
    // A file of the hour's directory (written before `order/`) is superseded.
    std::fs::remove_file(hdir.join(ORDER_FILE)).ok();
    if !still(&store)? {
        // Repaired or removed while computed: never leave a stale file.
        std::fs::remove_file(odir.join(ORDER_FILE)).ok();
        return Ok(None);
    }
    Ok(Some(HourOrder {
        name: row.name,
        rows: row.rows,
        file_bytes,
        read_seconds,
        seconds: read_seconds + t0.elapsed().as_secs_f64(),
        stats,
        fetch: source.fetch_stats(),
    }))
}

/// `mode` written in the statistics of `order.t2`: `"finality"` when only
/// the finality of each row is known, `"chain"` with the full chain order.
pub fn mode_name(finality_only: bool) -> &'static str {
    if finality_only { "finality" } else { "chain" }
}

/// True when the hour has an `order.t2` for its current rows; with
/// `need_chain`, one with the full chain order (a finality-only file is not
/// enough; a file written before the mode was recorded holds chain order).
pub fn has_current_order(dir: &Path, row: &crate::thp2::HourRow, need_chain: bool) -> bool {
    OrderFile::open_hour(dir, &row.name)
        .ok()
        .flatten()
        .filter(|f| f.revision == order_revision(&row.name, row.rows, &row.receipt))
        .is_some_and(|f| !need_chain || f.stats().is_ok_and(|s| s["mode"] != mode_name(true)))
}
