//! Storage maintenance beside the collector: `wallets.t2` of existing hours,
//! recompression of cold hours (P4), the copy of the index without the old
//! wallet tables, and leftovers in `tmp/`. None of it holds a SQLite write
//! lock for more than one short transaction.
use super::*;
use token_history::thp2::{
    BlockLoc, HourFiles, HourRow, OLD_WALLET_TABLES, hour_files, hour_row, set_token_blocks,
};
use token_history::wallet_day_index as wallet_days;

/// Prefix of the blocks file of an hour compressed at [`COLD_LEVEL`] with
/// its addresses inline ("i": no global dictionary id in its frames).
/// Hours of the older cold prefix `blocks-z19` name addresses by id into
/// `addrs.bin`: the background recompression rewrites them like any hour
/// not cold yet (oldest first), which is the whole migration.
pub const COLD_PREFIX: &str = "blocks-i19";

/// A new blocks file name for a rewrite of an hour (`blocks-i19-<n>.t2` or
/// `blocks-z9-<n>.t2`): unique, so that two rewrites of the same hour (the
/// collector's recompression and `upgrade-hours`) never write or rename onto
/// the file the index names, whichever commits first.
pub fn new_blocks_name(cold: bool) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    let n = nanos ^ ((std::process::id() as u64) << 44);
    let prefix = if cold { COLD_PREFIX } else { "blocks-z9" };
    format!("{prefix}-{n:016x}.t2")
}

/// A blocks file of an hour directory (not a temporary one).
fn is_blocks_file(name: &str) -> bool {
    name.starts_with("blocks") && name.ends_with(".t2")
}
pub const COLD_LEVEL: i32 = 19;
/// Hours are recompressed once they ended this long ago (no more repairs).
pub const COLD_AFTER_MS: i64 = 48 * HOUR_MS;

/// Lowers the CPU and I/O priority of the calling thread (Linux: per thread).
pub fn lower_priority() {
    // SAFETY: plain syscalls on the calling thread, no memory passed.
    unsafe {
        let tid = libc::syscall(libc::SYS_gettid) as libc::id_t;
        libc::setpriority(libc::PRIO_PROCESS, tid, 19);
        // IOPRIO_WHO_PROCESS = 1, IOPRIO_CLASS_IDLE = 3 << 13.
        libc::syscall(libc::SYS_ioprio_set, 1, tid, 3 << 13);
    }
}

/// `history2 upgrade-hours OUT [--workers N] [--max-hours N] [--force]`
/// (`build-wallet-files` is the same command): brings every stored hour to
/// storage v2 in one read of its blocks ([`upgrade_hour`]): blocks cut to
/// [`MAX_BLOCK_ROWS`] rows, and `wallets.t2`. Newest hours first. Hours older
/// than [`COLD_AFTER_MS`] are written at [`COLD_LEVEL`] directly. Beside the
/// collector: index reads in short transactions, one short commit per cut
/// hour, files written then renamed, lowered CPU and I/O priority. Resumable:
/// an hour already cut with a current wallet file is skipped (`--force`
/// rebuilds wallet files). A cold hour not inline yet (blocks file not
/// [`COLD_PREFIX`], or `wallets.t2` not inline at [`COLD_LEVEL`]) is
/// pending too: converted by [`recompress_hour`], the collector's own
/// crash-safe rewrite, so `--workers N` runs the migration of old hours N at
/// a time instead of the collector's one at a time. The collector's
/// [`recompress_step`] takes the same lock, so the two never rewrite at once
/// (this run waits, `--wait-lock-secs`, default 600, for a step in flight).
/// An hour that fails is logged and left; the run
/// goes on and reports it in `failed` (and `hours_remaining`). One run at a
/// time (`live/build-wallet-files.lock`): two would write the same temporary
/// files.
pub fn build_wallet_files(dir: &Path, a: &Args) -> Result<()> {
    let started = Instant::now();
    let wait_s: u64 = a.num("--wait-lock-secs", 600)?;
    let lock = wait_upgrade_lock(dir, wait_s)?.context(
        "another upgrade-hours is running, or the collector is sweeping or recompressing an hour",
    )?;
    let workers: usize = a.num("--workers", 2)?;
    ensure!((1..=16).contains(&workers), "--workers must be in 1..=16");
    let max: usize = a.num("--max-hours", usize::MAX)?;
    let max_rows: usize = a.num("--max-block-rows", MAX_BLOCK_ROWS)?;
    let force = a.0.iter().any(|x| x == "--force");
    let needs_upgrade = |store: &Store, h: i64| -> Result<bool> {
        Ok(match store.hour_files(h)? {
            Some(files) => {
                needs_cut(&store.db, h, max_rows)? || wallet_file::current(&files, dir)?.is_none()
            }
            None => false,
        })
    };
    // `tx.t2` of an hour sealed before transaction ids, from its signatures
    // or its `order.t2` (`names-from-archives` uses the archive otherwise).
    let needs_tx = |store: &Store, h: i64| -> Result<bool> {
        Ok(token_history::thp2::hour_row(&store.db, h)?
            .is_some_and(|r| token_history::tx::needs_derive(dir, &r)))
    };
    let store = Store::open(dir)?;
    // As [`recompress_step`]: not before `drop-wallet-tables` (the store may
    // still go back to the previous binary).
    let convert_cold = !old_tables_present(&store.db)?;
    let needs_cold = |store: &Store, h: i64| -> Result<bool> {
        if !convert_cold || (h + 1) * HOUR_MS + COLD_AFTER_MS > now_ms() {
            return Ok(false);
        }
        Ok(match store.hour_files(h)? {
            Some(files) => {
                !files.row.blocks_file.starts_with(COLD_PREFIX)
                    || wallet_file::current(&files, dir)?
                        .is_some_and(|w| !w.inline || w.level < COLD_LEVEL)
            }
            None => false,
        })
    };
    let pending = |store: &Store, h: i64| -> Result<bool> {
        Ok(needs_upgrade(store, h)? || needs_tx(store, h)? || needs_cold(store, h)?)
    };
    // A run killed before a commit left its new blocks file under its final
    // name: removed once stale (a recompression of the collector renames its
    // file just before committing, so a fresh one may be in flight).
    // Temporary files too: the collector's startup sweep skips everything
    // while this lock is held.
    let stale = remove_stale_blocks_files(&store)?;
    if stale > 0 {
        eprintln!("{}", json!({"stale_files_removed": stale}));
    }
    let mut hours: Vec<i64> = store.hours.keys().copied().collect();
    hours.sort_unstable_by(|x, y| y.cmp(x));
    let mut todo = Vec::new();
    let mut current = 0u64;
    for h in hours {
        if force || pending(&store, h)? {
            todo.push(h);
        } else {
            current += 1;
        }
    }
    drop(store);
    todo.truncate(max);
    #[derive(Default)]
    struct Totals {
        wallet_files: u64,
        wallet_bytes: u64,
        cut: u64,
        blocks: (u64, u64),
        bytes: (u64, u64),
        changed: u64,
        recompressed: u64,
        failed: Vec<String>,
    }
    let next = AtomicUsize::new(0);
    let totals = Mutex::new(Totals::default());
    std::thread::scope(|scope| -> Result<()> {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| -> Result<()> {
                    lower_priority();
                    let store = Store::open(dir)?;
                    let db = token_history::index_file::open_write(dir)?;
                    db.busy_timeout(std::time::Duration::from_secs(60))?;
                    loop {
                        let i = next.fetch_add(1, Ordering::SeqCst);
                        let Some(&h) = todo.get(i) else {
                            return Ok(());
                        };
                        let t0 = Instant::now();
                        let level = if (h + 1) * HOUR_MS + COLD_AFTER_MS <= now_ms() {
                            COLD_LEVEL
                        } else {
                            wallet_file::LEVEL
                        };
                        // --force on a cut hour: its wallet file rebuilt next to
                        // the current one, then renamed over it (never deleted first).
                        let done = if !force && !needs_upgrade(&store, h)? {
                            Ok(Some(Upgraded::default()))
                        } else if force && !needs_cut(&store.db, h, max_rows)? {
                            wallet_file::build_from_blocks(&store, h, level).map(|w| {
                                w.map(|w| Upgraded {
                                    wallet_file: Some(w),
                                    ..Default::default()
                                })
                            })
                        } else {
                            upgrade_hour(&store, &db, h, max_rows, level)
                        };
                        let done = done.and_then(|d| match d {
                            Some(mut u) if needs_tx(&store, h)? => {
                                u.tx = token_history::tx::derive_hour(dir, h)?;
                                Ok(Some(u))
                            }
                            d => Ok(d),
                        });
                        // Cut and wallet file current: a cold hour not inline
                        // yet is rewritten inline at COLD_LEVEL.
                        let done = done.and_then(|d| match d {
                            Some(mut u) if needs_cold(&store, h)? => {
                                match recompress_hour(dir, &db, h, COLD_LEVEL)? {
                                    Some(r) => {
                                        u.recompressed = Some(r);
                                        Ok(Some(u))
                                    }
                                    None => Ok(None),
                                }
                            }
                            d => Ok(d),
                        });
                        let mut t = totals.lock().unwrap();
                        match done {
                            Err(e) => {
                                eprintln!(
                                    "{}",
                                    json!({"upgrade_error": hour_name(h * HOUR_MS), "error": format!("{e:#}")})
                                );
                                t.failed.push(hour_name(h * HOUR_MS));
                            }
                            Ok(None) => t.changed += 1,
                            Ok(Some(u)) => {
                                if let Some(w) = &u.wallet_file {
                                    t.wallet_files += 1;
                                    t.wallet_bytes += w.bytes;
                                }
                                if u.cut {
                                    t.cut += 1;
                                    t.blocks.0 += u.blocks_before;
                                    t.blocks.1 += u.blocks_after;
                                    t.bytes.0 += u.bytes_before;
                                    t.bytes.1 += u.bytes_after;
                                }
                                if u.recompressed.is_some() {
                                    t.recompressed += 1;
                                }
                                eprintln!(
                                    "{}",
                                    json!({"upgraded": hour_name(h * HOUR_MS), "cut": u.cut,
                                    "blocks": [u.blocks_before, u.blocks_after],
                                    "blocks_bytes": [u.bytes_before, u.bytes_after],
                                    "wallet_file_bytes": u.wallet_file.as_ref().map(|w| w.bytes),
                                    "tx": u.tx,
                                    "recompressed": u.recompressed.as_ref().map(|r| json!({
                                        "blocks_bytes": [r.blocks_before, r.blocks_after],
                                        "wallets_bytes": [r.wallets_before, r.wallets_after]})),
                                    "level": level, "seconds": t0.elapsed().as_secs_f64(),
                                    "done": i + 1, "todo": todo.len()})
                                );
                            }
                        }
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().map_err(|_| anyhow::anyhow!("worker panicked"))??;
        }
        Ok(())
    })?;
    let mut t = totals.into_inner().unwrap();
    t.failed.sort();
    let store = Store::open(dir)?;
    let mut remaining = 0u64;
    for &h in store.hours.keys() {
        if pending(&store, h)? {
            remaining += 1;
        }
    }
    println!(
        "{}",
        json!({"built": t.wallet_files, "bytes": t.wallet_bytes, "hours_cut": t.cut,
        "blocks_before_after": [t.blocks.0, t.blocks.1], "blocks_bytes_before_after": [t.bytes.0, t.bytes.1],
        "already_current": current, "hours_changed_during_read": t.changed, "hours_recompressed": t.recompressed, "failed": t.failed,
        "hours_remaining": remaining, "seconds": started.elapsed().as_secs_f64()})
    );
    drop(lock);
    Ok(())
}

/// Next hour to recompress: ended [`COLD_AFTER_MS`] ago, blocks not cold yet,
/// not in `skip`.
fn next_cold_hour(db: &Connection, now: i64, skip: &dyn Fn(i64) -> bool) -> Result<Option<i64>> {
    let mut st = db.prepare(
        "SELECT hour FROM hours WHERE blocks_file NOT LIKE ?1 AND (hour+1)*3600000 <= ?2 ORDER BY hour",
    )?;
    let mut q = st.query(params![format!("{COLD_PREFIX}%"), now - COLD_AFTER_MS])?;
    while let Some(r) = q.next()? {
        let h: i64 = r.get(0)?;
        if !skip(h) {
            return Ok(Some(h));
        }
    }
    Ok(None)
}

/// Hours whose recompression failed, with when to try again (in memory: a
/// restart retries them at once). The next hours go on meanwhile.
#[derive(Default)]
pub struct Failures(HashMap<i64, (u32, i64)>);
impl Failures {
    fn skip(&self, hour: i64, now: i64) -> bool {
        self.0.get(&hour).is_some_and(|f| now < f.1)
    }
    /// Retries after 10 min, doubling up to a day.
    fn record(&mut self, hour: i64, now: i64) -> u32 {
        let n = self.0.get(&hour).map_or(0, |f| f.0) + 1;
        let wait = ((10 * 60_000i64) << (n - 1).min(7)).min(24 * HOUR_MS);
        self.0.insert(hour, (n, now + wait));
        n
    }
}

/// Global dictionary ids of older frames, read from `addrs.bin` (cached:
/// an hour names the same addresses again and again).
pub struct Addrs {
    file: File,
    cache: std::cell::RefCell<HashMap<u32, String>>,
}
impl Addrs {
    pub fn open(dir: &Path) -> Result<Addrs> {
        Ok(Addrs {
            file: File::open(dir.join("addrs.bin"))?,
            cache: Default::default(),
        })
    }
    pub fn get(&self, id: u32) -> Result<String> {
        if let Some(s) = self.cache.borrow().get(&id) {
            return Ok(s.clone());
        }
        let mut b = [0u8; 32];
        std::os::unix::fs::FileExt::read_exact_at(&self.file, &mut b, id as u64 * 32)
            .context("address id beyond addrs.bin")?;
        let s = bs58::encode(b).into_string();
        self.cache.borrow_mut().insert(id, s.clone());
        Ok(s)
    }
}

/// CPU part of a recompression, outside any transaction: every block of the
/// planned hour decoded, re-encoded with its addresses inline and recompressed
/// (checked to decode to the same rows) into a new file `name`, written
/// through a durable rename. Returns the new locations.
fn recompress_blocks(
    dir: &Path,
    files: &HourFiles,
    name: &str,
    level: i32,
    addrs: &Addrs,
) -> Result<(Vec<BlockLoc>, u64)> {
    let hdir = dir.join("hours").join(&files.name);
    let tmp = hdir.join(format!("{name}.tmp"));
    let mut out = BufWriter::new(File::create(&tmp)?);
    let mut zc = zstd::bulk::Compressor::new(level)?;
    let mut offset = 0u64;
    let mut locs = Vec::with_capacity(files.blocks.len());
    for b in &files.blocks {
        let raw = files.raw_block(b)?;
        let rows = packed2::decode_with(&raw, &|e| addrs.get(e))?;
        ensure!(rows.len() == b.rows as usize, "block rows");
        let frame = packed2::encode(&rows)?;
        let c = zc.compress(&frame)?;
        ensure!(
            packed2::decode(&token_history::zstd_ctx::decompress(&c, frame.len())?)? == rows,
            "recompressed block differs"
        );
        out.write_all(&c)?;
        locs.push(BlockLoc {
            offset,
            length: c.len() as u64,
            ..b.clone()
        });
        offset += c.len() as u64;
    }
    out.into_inner()?.sync_all()?;
    // Durable before the index names it: the old file is deleted after.
    token_history::thp2::rename_durable(&tmp, &hdir.join(name))?;
    Ok((locs, offset))
}

/// A hour's new blocks: file, locations (any id order), token row
/// entries to rewrite (`old block → [(new block, first row in the old
/// block, rows)]`, cut blocks only).
struct NewBlocks<'a> {
    name: &'a str,
    locs: &'a [BlockLoc],
    data_bytes: u64,
    splits: &'a HashMap<u32, Vec<(u32, u32, u32)>>,
}

/// Pieces of a block's rows, `[start, end)`, cut as a seal cuts: rows of one
/// mint stay together up to `max_rows`, a bigger mint is sliced in
/// `max_rows` pieces, small mints share a piece up to `max_rows` rows.
fn cut_ranges(rows: &[Value], max_rows: usize) -> Vec<(usize, usize)> {
    let mut groups = Vec::new();
    let mut s = 0;
    for j in 1..=rows.len() {
        if j == rows.len() || mint_key(&rows[j]) != mint_key(&rows[s]) {
            groups.push((s, j));
            s = j;
        }
    }
    let mut cuts = Vec::new();
    let mut pending: Option<(usize, usize)> = None;
    for (mut a, b) in groups {
        while b - a > max_rows {
            if let Some(p) = pending.take() {
                cuts.push(p);
            }
            cuts.push((a, a + max_rows));
            a += max_rows;
        }
        match pending {
            Some((ps, pe)) if pe - ps + (b - a) <= max_rows => pending = Some((ps, b)),
            Some(p) => {
                cuts.push(p);
                pending = Some((a, b));
            }
            None => pending = Some((a, b)),
        }
    }
    cuts.extend(pending);
    cuts
}

/// Points the hour at its new blocks in one short transaction, if its row is
/// still `before`: `blocks` rows, `hours` (blocks, data_bytes, blocks_file)
/// and the token row entries of cut blocks. The old file is deleted by
/// the caller afterwards. A reader that planned the old row either opened
/// the old file already (it keeps reading it) or fails to open it and plans
/// again.
fn commit_blocks(db: &Connection, hour: i64, before: &HourRow, new: &NewBlocks) -> Result<bool> {
    let t = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    if hour_row(&t, hour)?.as_ref() != Some(before) {
        return Ok(false);
    }
    t.execute("DELETE FROM blocks WHERE hour=?1", [hour])?;
    {
        let mut st = t.prepare("INSERT INTO blocks VALUES(?1,?2,?3,?4,?5,?6)")?;
        for b in new.locs {
            st.execute(params![hour, b.id, b.offset, b.length, b.rows, b.row_start])?;
        }
    }
    t.execute(
        "UPDATE hours SET blocks=?2, data_bytes=?3, blocks_file=?4 WHERE hour=?1",
        params![hour, new.locs.len(), new.data_bytes, new.name],
    )?;
    if !new.splits.is_empty() {
        let (day, hod) = (hour.div_euclid(24), hour.rem_euclid(24));
        let layout = TokenLayout::of(&t)?;
        let rows: Vec<(u32, i64, Vec<u8>)> = t
            .prepare(&format!(
                "SELECT mint,hod,blocks FROM {} WHERE day=?1 AND hod IN (-1, ?2)",
                layout.blocks()
            ))?
            .query_map(params![day, hod], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<Result<_, _>>()?;
        let mut seen = 0usize;
        for (mint, h, blob) in rows {
            let entries = parse_entries(&blob, 4)?;
            if !entries
                .iter()
                .any(|e| e[0] == hod as u64 && new.splits.contains_key(&(e[1] as u32)))
            {
                continue;
            }
            let mut out = Vec::new();
            for e in entries {
                match new
                    .splits
                    .get(&(e[1] as u32))
                    .filter(|_| e[0] == hod as u64)
                {
                    Some(pieces) => {
                        // The entry's rows [e2, e2 + e3) of the old block, as
                        // they fall in its pieces.
                        let (s0, s1) = (e[2], e[2] + e[3]);
                        let mut covered = 0;
                        for &(id, start, rows) in pieces {
                            let (p0, p1) = (start as u64, start as u64 + rows as u64);
                            let (a, b) = (s0.max(p0), s1.min(p1));
                            if a < b {
                                for x in [e[0], id as u64, a - p0, b - a] {
                                    put_uint(&mut out, x);
                                }
                                covered += b - a;
                            }
                        }
                        ensure!(covered == e[3], "token entry of a cut block");
                        seen += 1;
                    }
                    None => {
                        for x in e {
                            put_uint(&mut out, x);
                        }
                    }
                }
            }
            set_token_blocks(&t, layout, (mint, day, h), &out)?;
        }
        ensure!(
            seen >= new.splits.len(),
            "token entries of cut blocks: {seen} for {} blocks",
            new.splits.len()
        );
    }
    t.commit()?;
    Ok(true)
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Recompressed {
    pub blocks_before: u64,
    pub blocks_after: u64,
    pub wallets_before: u64,
    pub wallets_after: u64,
}

/// Recompresses one stored hour at `level`: its blocks (new file, then the
/// index) and its `wallets.t2` (rewritten in place through a rename). The CPU
/// work runs on a thread of lowered priority. `Ok(None)`: the hour is gone or
/// changed meanwhile.
pub fn recompress_hour(
    dir: &Path,
    db: &Connection,
    hour: i64,
    level: i32,
) -> Result<Option<Recompressed>> {
    let Some(files) = hour_files(db, dir, hour)? else {
        return Ok(None);
    };
    let hdir = dir.join("hours").join(&files.name);
    let wallets = hdir.join(wallet_file::NAME);
    // Recompressed next to it; installed only after the commit.
    let wallets_new = hdir.join("wallets.recompress.t2");
    let name = new_blocks_name(level >= COLD_LEVEL);
    let work = std::thread::scope(|s| {
        s.spawn(|| -> Result<_> {
            lower_priority();
            let addrs = Addrs::open(dir)?;
            let blocks = recompress_blocks(dir, &files, &name, level, &addrs)?;
            let wf = match wallet_file::current(&files, dir)? {
                Some(f) if f.level < level || !f.inline => Some(wallet_file::recompress(
                    &wallets,
                    &wallets_new,
                    level,
                    &|e| addrs.get(e),
                )?),
                _ => None,
            };
            Ok((blocks, wf))
        })
        .join()
        .map_err(|_| anyhow::anyhow!("recompression panicked"))?
    });
    let ((locs, data_bytes), wf) = match work {
        Ok(w) => w,
        Err(e) => {
            fs::remove_file(hdir.join(format!("{name}.tmp"))).ok();
            fs::remove_file(hdir.join(&name)).ok();
            fs::remove_file(&wallets_new).ok();
            return Err(e);
        }
    };
    let new = NewBlocks {
        name: &name,
        locs: &locs,
        data_bytes,
        splits: &HashMap::new(),
    };
    if !commit_blocks(db, hour, &files.row, &new)? {
        fs::remove_file(hdir.join(&name)).ok();
        fs::remove_file(&wallets_new).ok();
        return Ok(None);
    }
    fs::remove_file(hdir.join(&files.row.blocks_file)).ok();
    // The recompressed wallet file replaces the one it was made from only if
    // that one is still in place (an upgrade may have installed a newer one).
    if wf.is_some() {
        match wallet_file::current(&files, dir)? {
            Some(_) => token_history::thp2::rename_durable(&wallets_new, &wallets)?,
            None => {
                fs::remove_file(&wallets_new).ok();
            }
        }
    }
    let (wallets_before, wallets_after) = wf.unwrap_or_default();
    Ok(Some(Recompressed {
        blocks_before: files.row.data_bytes,
        blocks_after: data_bytes,
        wallets_before,
        wallets_after,
    }))
}

/// What [`upgrade_hour`] did to an hour.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Upgraded {
    /// Blocks were cut (else only the wallet file was written, if missing).
    pub cut: bool,
    pub blocks_before: u64,
    pub blocks_after: u64,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub wallet_file: Option<wallet_file::Written>,
    /// `tx.t2` derived (from `sigs.bin` or `order.t2`).
    pub tx: Option<token_history::tx::TxStats>,
    /// Cold hour rewritten inline at [`COLD_LEVEL`] ([`recompress_hour`]).
    pub recompressed: Option<Recompressed>,
}

/// Whether an hour still has a block above `max_rows` rows.
pub fn needs_cut(db: &Connection, hour: i64, max_rows: usize) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM blocks WHERE hour=?1 AND rows>?2)",
        params![hour, max_rows as i64],
        |r| r.get(0),
    )?)
}

/// Brings one stored hour to storage v2, reading its blocks once:
/// - its blocks cut to `max_rows` rows at most, at `level`. The rows and
///   their order do not change (`sigs.bin` stays valid): a block above the
///   limit is cut in consecutive pieces as a seal cuts ([`cut_ranges`]); the
///   first piece keeps the block's id, the others get new ids at the end of
///   the hour;
/// - its `wallets.t2`, for the new positions.
///
/// One short commit swaps the hour's `blocks` rows, `hours` (blocks,
/// data_bytes, a new blocks file name) and the token row entries of the
/// cut blocks. The new blocks file is durable before it; `wallets.t2`
/// (revision of the new layout) is installed right after, then the old
/// blocks file is deleted. An hour already cut only gets its wallet file,
/// when it lacks a current one. `Ok(None)`: the hour is gone or changed
/// meanwhile; nothing of this pass stays.
pub fn upgrade_hour(
    store: &Store,
    db: &Connection,
    hour: i64,
    max_rows: usize,
    level: i32,
) -> Result<Option<Upgraded>> {
    upgrade_hour_with(store, db, hour, max_rows, level, &Hooks::default())
}

/// Called by [`upgrade_hour_with`] at its worst moments (tests): once the
/// files are written, and right after the commit (an error there stands for
/// a crash before `wallets.t2` is installed).
#[derive(Default)]
pub struct Hooks<'a> {
    pub before_commit: Option<&'a dyn Fn() -> Result<()>>,
    pub after_commit: Option<&'a dyn Fn() -> Result<()>>,
}

/// [`upgrade_hour`] with [`Hooks`].
pub fn upgrade_hour_with(
    store: &Store,
    db: &Connection,
    hour: i64,
    max_rows: usize,
    level: i32,
    hooks: &Hooks,
) -> Result<Option<Upgraded>> {
    let dir = store.directory();
    let Some(plan) = store.hour_files(hour)? else {
        return Ok(None);
    };
    let n = plan.blocks.len() as u64;
    let mut up = Upgraded {
        blocks_before: n,
        blocks_after: n,
        bytes_before: plan.row.data_bytes,
        bytes_after: plan.row.data_bytes,
        ..Default::default()
    };
    if !plan.blocks.iter().any(|b| b.rows as usize > max_rows) {
        if wallet_file::current(&plan, dir)?.is_none() {
            match wallet_file::build_from_blocks(store, hour, level)? {
                Some(w) => up.wallet_file = Some(w),
                None => return Ok(None),
            }
        }
        return Ok(Some(up));
    }
    let hdir = dir.join("hours").join(&plan.name);
    let name = new_blocks_name(level >= COLD_LEVEL);
    let tmp = hdir.join(format!("{name}.tmp"));
    let wtmp = hdir.join("wallets.upgrade.t2");
    let mut committed = false;
    let result = (|| -> Result<Option<Upgraded>> {
        let mut out = BufWriter::new(File::create(&tmp)?);
        let mut zc = zstd::bulk::Compressor::new(level)?;
        let mut builder = wallet_file::Builder::new(&hdir.join("wallets.upgrade.spill.tmp"), hour)?;
        let names: std::cell::RefCell<HashMap<u32, String>> = Default::default();
        let mut ids: HashMap<String, u32> = HashMap::new();
        let resolve = |e: u32| -> Result<String> {
            if let Some(s) = names.borrow().get(&e) {
                return Ok(s.clone());
            }
            let s = store.address(e)?;
            names.borrow_mut().insert(e, s.clone());
            Ok(s)
        };
        let mut next_id = n as u32;
        let mut locs = Vec::new();
        let mut splits: HashMap<u32, Vec<(u32, u32, u32)>> = HashMap::new();
        let mut offset = 0u64;
        for blk in &plan.blocks {
            let raw = plan.raw_block(blk)?;
            let rows = packed2::decode_with(&raw, &resolve)?;
            ensure!(rows.len() == blk.rows as usize, "block rows");
            for (id, name) in names.borrow_mut().drain() {
                ids.insert(name, id);
            }
            let cut = rows.len() > max_rows;
            let ranges = if cut {
                cut_ranges(&rows, max_rows)
            } else {
                vec![(0, rows.len())]
            };
            for (k, &(r0, r1)) in ranges.iter().enumerate() {
                let piece = &rows[r0..r1];
                let id = if k == 0 {
                    blk.id
                } else {
                    next_id += 1;
                    next_id - 1
                };
                // Every block re-encoded with its addresses inline (the new
                // name marks the hour inline, see `COLD_PREFIX`).
                let frame = packed2::encode(piece)?;
                ensure!(packed2::decode(&frame)? == piece, "rewritten block differs");
                let c = zc.compress(&frame)?;
                out.write_all(&c)?;
                locs.push(BlockLoc {
                    id,
                    offset,
                    length: c.len() as u64,
                    rows: piece.len() as u32,
                    row_start: blk.row_start + r0 as u32,
                });
                offset += c.len() as u64;
                if cut {
                    splits
                        .entry(blk.id)
                        .or_default()
                        .push((id, r0 as u32, piece.len() as u32));
                }
                for (pos, reduced) in piece.iter().enumerate() {
                    let row = expand_stored(reduced.clone(), &[])?;
                    builder.add(id, pos as u32, &row, reduced, &mut |w| {
                        if let Some(&id) = ids.get(w) {
                            return Ok(id);
                        }
                        let id = store
                            .id(w)?
                            .with_context(|| format!("trader {w} missing from keys"))?;
                        ids.insert(w.to_owned(), id);
                        Ok(id)
                    })?;
                }
            }
        }
        out.into_inner()?.sync_all()?;
        token_history::thp2::rename_durable(&tmp, &hdir.join(&name))?;
        let revision = content_revision(
            &plan.name,
            plan.row.rows,
            locs.len() as u64,
            &plan.row.receipt,
        );
        let w = builder.finish(&wtmp, &revision, level)?;
        let new = NewBlocks {
            name: &name,
            locs: &locs,
            data_bytes: offset,
            splits: &splits,
        };
        if let Some(h) = hooks.before_commit {
            h()?;
        }
        if !commit_blocks(db, hour, &plan.row, &new)? {
            return Ok(None);
        }
        committed = true;
        if let Some(h) = hooks.after_commit {
            h()?;
        }
        token_history::thp2::rename_durable(&wtmp, &hdir.join(wallet_file::NAME))?;
        fs::remove_file(hdir.join(&plan.row.blocks_file)).ok();
        Ok(Some(Upgraded {
            cut: true,
            blocks_before: n,
            blocks_after: locs.len() as u64,
            bytes_before: plan.row.data_bytes,
            bytes_after: offset,
            wallet_file: Some(w),
            tx: None,
            recompressed: None,
        }))
    })();
    if !matches!(result, Ok(Some(_))) {
        fs::remove_file(&tmp).ok();
        fs::remove_file(&wtmp).ok();
        if !committed {
            fs::remove_file(hdir.join(&name)).ok();
        }
    }
    result
}

/// True while the index still holds a table of index version 0: the store
/// may still go back to the previous binary, which reads only `blocks.t2`.
fn old_tables_present(db: &Connection) -> Result<bool> {
    let mut st =
        db.prepare("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)")?;
    for t in OLD_WALLET_TABLES {
        if st.query_row([t], |r| r.get::<_, bool>(0))? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The collector's recompression, one [`recompress_step`] at a time on a
/// thread of its own (lowered CPU and I/O priority, own index connection):
/// the sealing loop starts a step when none runs and never waits for it.
#[derive(Default)]
pub struct Background {
    running: Option<std::thread::JoinHandle<Failures>>,
    failures: Failures,
}
impl Background {
    /// Starts the next step unless one still runs; returns whether it did.
    pub fn start(&mut self, dir: &Path) -> bool {
        if let Some(h) = self.running.take() {
            if !h.is_finished() {
                self.running = Some(h);
                return false;
            }
            // A panicked step loses its failure list (retried at once).
            self.failures = h.join().unwrap_or_default();
        }
        let mut failures = std::mem::take(&mut self.failures);
        let dir = dir.to_owned();
        self.running = Some(std::thread::spawn(move || {
            lower_priority();
            let step = (|| -> Result<bool> {
                let db = token_history::index_file::open_write(&dir)?;
                db.busy_timeout(std::time::Duration::from_secs(60))?;
                recompress_step(&dir, &db, &mut failures)
            })();
            if let Err(error) = step {
                eprintln!("{}", json!({"recompression_error":format!("{error:#}")}));
            }
            failures
        }));
        true
    }
    /// Waits for the running step, if any (tests).
    #[cfg(test)]
    pub fn wait(&mut self) {
        if let Some(h) = self.running.take() {
            self.failures = h.join().unwrap_or_default();
        }
    }
}

/// Whether the collector builds the per-day wallet indexes in the background
/// (`TOKEN_HISTORY_BUILD_WALLET_DAYS=off` turns it off; readers then use
/// the indexes already there while they stay current, the per-hour path
/// otherwise).
pub fn wallet_days_enabled() -> bool {
    !std::env::var("TOKEN_HISTORY_BUILD_WALLET_DAYS")
        .is_ok_and(|v| matches!(v.trim(), "off" | "0" | "false"))
}

/// Days whose 24 hours are stored, newest first.
fn complete_days(db: &Connection) -> Result<Vec<i64>> {
    let mut st = db.prepare(
        "SELECT hour/24 AS d FROM hours WHERE hour >= 0 GROUP BY d HAVING count(*) = 24 ORDER BY d DESC",
    )?;
    let days = st
        .query_map([], |r| r.get(0))?
        .collect::<Result<Vec<i64>, _>>()?;
    Ok(days)
}

/// What [`wallet_days_step`] last saw of each day: the revisions of its
/// hours, the inode of its index then (`None`: none written), and when.
#[derive(Default)]
pub struct DaysSeen(HashMap<i64, ([u8; 32], Option<u64>, i64)>);

/// A build that wrote nothing is tried again after this long (a
/// `wallets.t2` rebuilt meanwhile does not change the hours' revisions).
const DAY_RETRY_MS: i64 = 10 * 60_000;

fn revisions_key(rows: &[(usize, HourRow)]) -> [u8; 32] {
    let mut h = Sha256::new();
    for (hod, r) in rows {
        h.update([*hod as u8]);
        h.update(r.revision());
    }
    h.finalize().into()
}

fn index_ino(dir: &Path, day: i64) -> Option<u64> {
    fs::metadata(wallet_days::path(dir, day))
        .ok()
        .map(|m| std::os::unix::fs::MetadataExt::ino(&m))
}

/// One step of the per-day wallet indexes (materializer, when caught up):
/// the newest complete day (24 hours stored) whose index is missing or not
/// current is built, from its hours' `wallets.t2` directories. Returns
/// whether one was built or tried. A day already checked for the same
/// revisions, with the same index file, is not opened again.
///
/// The locked step of a build (last check and rename, under the days lock a
/// seal may wait for) runs on `publisher`, at normal priority.
pub fn wallet_days_step(
    dir: &Path,
    db: &Connection,
    seen: &mut DaysSeen,
    publisher: &wallet_days::Publisher,
) -> Result<bool> {
    let now = now_ms();
    // A day with rebuilds pending is built once they are done (each one
    // removes the day's index again).
    let rebuilding = super::rebuild::pending_days(dir);
    for day in complete_days(db)? {
        if rebuilding.contains(&day) {
            continue;
        }
        let rows = wallet_days::day_rows(db, day)?;
        if rows.len() < 24 {
            continue;
        }
        let key = revisions_key(&rows);
        let ino = index_ino(dir, day);
        if let Some((k, i, at)) = seen.0.get(&day)
            && *k == key
            && (ino.is_some() && *i == ino || i.is_none() && now < at + DAY_RETRY_MS)
        {
            continue;
        }
        if wallet_days::is_current(dir, db, day, &rows) {
            seen.0.insert(day, (key, ino, now));
            continue;
        }
        let t0 = Instant::now();
        let built = wallet_days::build_on(dir, db, day, false, publisher);
        let ino = index_ino(dir, day);
        match built {
            Ok(Ok(b)) => {
                seen.0.insert(day, (key, ino, now));
                eprintln!(
                    "{}",
                    json!({"wallet_day_built": wallet_days::day_name(day), "wallets": b.wallets,
                    "bytes": b.bytes, "seconds": t0.elapsed().as_secs_f64()})
                );
            }
            Ok(Err(why)) => {
                seen.0.insert(day, (key, None, now));
                eprintln!(
                    "{}",
                    json!({"wallet_day_skipped": wallet_days::day_name(day), "why": format!("{why:?}")})
                );
            }
            Err(error) => {
                seen.0.insert(day, (key, None, now));
                eprintln!(
                    "{}",
                    json!({"wallet_day_error": wallet_days::day_name(day), "error": format!("{error:#}")})
                );
            }
        }
        return Ok(true);
    }
    // Days gone from the store.
    let first = db
        .query_row("SELECT min(hour) FROM hours", [], |r| {
            r.get::<_, Option<i64>>(0)
        })?
        .map(|h| h.div_euclid(24));
    seen.0.retain(|d, _| first.is_some_and(|f| *d >= f));
    Ok(false)
}

/// The collector's per-day wallet indexes, one [`wallet_days_step`] at a
/// time on a thread of its own (lowered CPU and I/O priority, own index
/// connection), like [`Background`]: started when none runs, never waited for.
/// The lowered thread never holds the days lock: its locked step runs on a
/// [`wallet_days::Publisher`] spawned before the priority is lowered
/// (an unprivileged thread cannot raise its priority back).
#[derive(Default)]
pub struct WalletDays {
    running: Option<std::thread::JoinHandle<DaysSeen>>,
    seen: DaysSeen,
}
impl WalletDays {
    /// Starts the next step unless one still runs or building is off.
    pub fn start(&mut self, dir: &Path) -> bool {
        if !wallet_days_enabled() {
            return false;
        }
        if let Some(h) = self.running.take() {
            if !h.is_finished() {
                self.running = Some(h);
                return false;
            }
            self.seen = h.join().unwrap_or_default();
        }
        let mut seen = std::mem::take(&mut self.seen);
        let dir = dir.to_owned();
        self.running = Some(std::thread::spawn(move || {
            // At the collector's priority, before this thread lowers its own.
            let publisher = wallet_days::Publisher::spawn();
            lower_priority();
            let step = (|| -> Result<bool> {
                let publisher = publisher?;
                let db = Connection::open_with_flags(
                    dir.join("index.sqlite"),
                    OpenFlags::SQLITE_OPEN_READ_ONLY,
                )?;
                db.busy_timeout(std::time::Duration::from_secs(60))?;
                wallet_days_step(&dir, &db, &mut seen, &publisher)
            })();
            if let Err(error) = step {
                eprintln!("{}", json!({"wallet_days_error":format!("{error:#}")}));
            }
            seen
        }));
        true
    }
    /// Waits for the running step, if any (tests).
    #[cfg(test)]
    pub fn wait(&mut self) {
        if let Some(h) = self.running.take() {
            self.seen = h.join().unwrap_or_default();
        }
    }
}

/// `history2 build-wallet-days OUT [--workers N] [--force] [--partial]`: the
/// per-day wallet indexes of the stored days, beside the collector or not
/// (index read only, lowered CPU and I/O priority). Newest day first. A day
/// with a current index is skipped unless `--force`. Without `--partial`,
/// only days whose 24 hours are stored, each with a current `wallets.t2`;
/// `--partial` (measurements only) also indexes the hours of an incomplete
/// day, flagged as partial in the file.
///
/// Run as the store's owner (the collector's user) or as root (what it
/// creates under `days/` is then given to that owner); any other user is
/// refused ([`wallet_days::check_user`]): the collector must be able to
/// remove and replace every index.
pub fn build_wallet_days(dir: &Path, a: &Args) -> Result<()> {
    let started = Instant::now();
    wallet_days::check_user(dir)?;
    let workers: usize = a.num("--workers", 2)?;
    ensure!((1..=16).contains(&workers), "--workers must be in 1..=16");
    let force = a.0.iter().any(|x| x == "--force");
    let partial = a.0.iter().any(|x| x == "--partial");
    let db =
        Connection::open_with_flags(dir.join("index.sqlite"), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    if token_history::thp2::store_id(&db).is_none() || wallet_days::epoch(&db).is_none() {
        // A store made before store ids or day index epochs (or whose epoch
        // row was removed): given them (one short write).
        let rw = token_history::index_file::open_write(dir)?;
        rw.busy_timeout(std::time::Duration::from_secs(60))?;
        rw.execute_batch(token_history::thp2::STORE_ID)?;
        rw.execute_batch(wallet_days::EPOCH_INIT)?;
    }
    let mut days: Vec<i64> = db
        .prepare("SELECT DISTINCT hour/24 FROM hours WHERE hour >= 0 ORDER BY 1 DESC")?
        .query_map([], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    drop(db);
    days.reverse();
    let queue = std::sync::Mutex::new(days);
    let results = std::sync::Mutex::new(Vec::new());
    let cpu0 = cpu_seconds();
    std::thread::scope(|s| {
        for _ in 0..workers {
            s.spawn(|| {
                let publisher = match wallet_days::Publisher::spawn() {
                    Ok(p) => p,
                    Err(e) => {
                        results.lock().unwrap().push((0, Err(anyhow::Error::from(e))));
                        return;
                    }
                };
                lower_priority();
                let db = match Connection::open_with_flags(
                    dir.join("index.sqlite"),
                    OpenFlags::SQLITE_OPEN_READ_ONLY,
                ) {
                    Ok(db) => db,
                    Err(e) => {
                        results.lock().unwrap().push((0, Err(anyhow::Error::from(e))));
                        return;
                    }
                };
                let _ = db.busy_timeout(std::time::Duration::from_secs(60));
                while let Some(day) = queue.lock().unwrap().pop() {
                    let t0 = Instant::now();
                    let r = (|| -> Result<Option<std::result::Result<wallet_days::Built, wallet_days::Skipped>>> {
                        if !force {
                            let rows = wallet_days::day_rows(&db, day)?;
                            if wallet_days::is_current(dir, &db, day, &rows) {
                                return Ok(None);
                            }
                        }
                        Ok(Some(wallet_days::build_on(dir, &db, day, partial, &publisher)?))
                    })();
                    if let Ok(Some(Ok(b))) = &r {
                        eprintln!(
                            "{}",
                            json!({"wallet_day_built": wallet_days::day_name(day), "hours": b.hours,
                            "partial": b.partial, "uncovered_hours": b.uncovered, "wallets": b.wallets,
                            "chunks": b.chunks, "bytes": b.bytes, "seconds": t0.elapsed().as_secs_f64()})
                        );
                    }
                    results.lock().unwrap().push((day, r));
                }
            });
        }
    });
    let (mut built, mut bytes, mut current, mut skipped, mut failed) =
        (0, 0u64, 0, Vec::new(), Vec::new());
    for (day, r) in results.into_inner().unwrap() {
        match r {
            Ok(None) => current += 1,
            Ok(Some(Ok(b))) => {
                built += 1;
                bytes += b.bytes;
            }
            Ok(Some(Err(why))) => {
                skipped.push(json!([wallet_days::day_name(day), format!("{why:?}")]))
            }
            Err(e) => {
                eprintln!(
                    "{}",
                    json!({"wallet_day_error": wallet_days::day_name(day), "error": format!("{e:#}")})
                );
                failed.push(wallet_days::day_name(day));
            }
        }
    }
    println!(
        "{}",
        json!({"built": built, "bytes": bytes, "already_current": current, "skipped": skipped,
        "failed": failed, "seconds": started.elapsed().as_secs_f64(), "cpu_seconds": cpu_seconds() - cpu0})
    );
    ensure!(failed.is_empty(), "{} day(s) failed", failed.len());
    Ok(())
}

/// CPU time of the process (user + system), seconds.
fn cpu_seconds() -> f64 {
    // SAFETY: valid out pointer.
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    let t = |v: libc::timeval| v.tv_sec as f64 + v.tv_usec as f64 / 1e6;
    t(u.ru_utime) + t(u.ru_stime)
}

/// One step of the background recompression (materializer, when caught up):
/// the oldest cold hour not recompressed yet and not failed recently. Returns
/// whether one was tried. An hour that fails is logged, then skipped for a
/// while (`failures`), so it neither burns CPU every pass nor holds back the
/// later hours. Waits for `drop-wallet-tables`: until then the store can go
/// back to the previous binary, and the disk is busy with `build-wallet-files`.
///
/// Holds the `upgrade-hours` lock for the step: while an `upgrade-hours`
/// runs (it converts cold hours itself, in parallel), the step does nothing,
/// and an `upgrade-hours` starting meanwhile waits for the step's end. Never
/// two rewrites of one hour at once.
pub fn recompress_step(dir: &Path, db: &Connection, failures: &mut Failures) -> Result<bool> {
    if old_tables_present(db)? {
        return Ok(false);
    }
    let Some(_lock) = try_upgrade_lock(dir)? else {
        return Ok(false);
    };
    let now = now_ms();
    let Some(hour) = next_cold_hour(db, now, &|h| failures.skip(h, now))? else {
        return Ok(false);
    };
    let t0 = Instant::now();
    let done = match recompress_hour(dir, db, hour, COLD_LEVEL) {
        Ok(r) => r,
        Err(error) => {
            let n = failures.record(hour, now);
            eprintln!(
                "{}",
                json!({"recompression_error": hour_name(hour * HOUR_MS), "attempts": n,
                "error": format!("{error:#}")})
            );
            return Ok(true);
        }
    };
    match done {
        Some(r) => eprintln!(
            "{}",
            json!({"recompressed": hour_name(hour * HOUR_MS), "blocks_bytes": [r.blocks_before, r.blocks_after],
            "wallets_bytes": [r.wallets_before, r.wallets_after], "seconds": t0.elapsed().as_secs_f64()})
        ),
        None => eprintln!(
            "{}",
            json!({"recompression_skipped": hour_name(hour * HOUR_MS)})
        ),
    }
    Ok(true)
}

/// The collector's locks (`live/run.lock`, `live/writer.lock`) and the
/// `upgrade-hours` lock, held until dropped; an error while the collector or
/// an `upgrade-hours` runs (its files renamed in place before their commit
/// would be lost in a copied index, or recompressed under it).
fn writer_locks(dir: &Path) -> Result<Vec<File>> {
    let mut locks = Vec::new();
    locks
        .push(try_upgrade_lock(dir)?.with_context(|| {
            format!("{UPGRADE_LOCK} is held: wait for upgrade-hours to finish")
        })?);
    fs::create_dir_all(dir.join("live"))?;
    for name in ["run.lock", "writer.lock"] {
        let f = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join("live").join(name))?;
        f.try_lock().map_err(|_| {
            anyhow::anyhow!("live/{name} is held: stop the collector (thp2-live) first")
        })?;
        locks.push(f);
    }
    Ok(locks)
}

/// `history2 split-token-rows OUT [--max-rows N] [--max-bytes B] [--max-batches N]`:
/// the token rows split of a version 1 index
/// ([`token_history::thp2::split_step`]), run by hand (to its end, or for
/// `--max-batches` transactions); the materializer otherwise runs it between
/// seals.
/// Safe beside the collector and readers (short transactions, each a
/// readable state). Reports the batches and the longest transaction.
pub fn split_token_rows(dir: &Path, a: &Args) -> Result<()> {
    let started = Instant::now();
    let (max_rows, max_bytes, max_batches) = (
        a.num("--max-rows", token_history::thp2::SPLIT_ROWS_PER_COMMIT)?,
        a.num("--max-bytes", token_history::thp2::SPLIT_BYTES_PER_COMMIT)?,
        a.num("--max-batches", u64::MAX)?,
    );
    let db = token_history::index_file::open_write(dir)?;
    db.busy_timeout(std::time::Duration::from_secs(60))?;
    db.execute_batch("PRAGMA cache_size=-262144")?;
    let pages = |db: &Connection| -> Result<(i64, i64)> {
        Ok((
            db.query_row("PRAGMA page_count", [], |r| r.get(0))?,
            db.query_row("PRAGMA freelist_count", [], |r| r.get(0))?,
        ))
    };
    let before = pages(&db)?;
    let t = Instant::now();
    migrate_index(&db)?;
    let migrate_seconds = t.elapsed().as_secs_f64();
    let (mut batches, mut rows, mut bytes, mut longest, mut peak) =
        (0u64, 0u64, 0u64, 0f64, before.0);
    // (seconds, rows, bytes, bytes written, last) of the longest transactions.
    let mut slowest: Vec<(f64, usize, u64, u64, bool)> = Vec::new();
    // Bytes this process wrote (index and journal): a measure of a
    // transaction's length that does not depend on the disk's load.
    let written = || -> u64 {
        fs::read_to_string("/proc/self/io")
            .ok()
            .and_then(|s| {
                s.lines().find_map(|l| {
                    l.strip_prefix("wchar: ")
                        .and_then(|v| v.trim().parse().ok())
                })
            })
            .unwrap_or(0)
    };
    let (mut most_written, mut total_written) = (0u64, 0u64);
    while batches < max_batches {
        let (t, w) = (Instant::now(), written());
        let b = token_history::thp2::split_step(&db, max_rows, max_bytes)?;
        let took = t.elapsed().as_secs_f64();
        let wrote = written() - w;
        longest = longest.max(took);
        most_written = most_written.max(wrote);
        total_written += wrote;
        slowest.push((took, b.rows, b.bytes, wrote, b.done));
        slowest.sort_by(|x, y| y.0.total_cmp(&x.0));
        slowest.truncate(5);
        if b.done {
            break;
        }
        batches += 1;
        rows += b.rows as u64;
        bytes += b.bytes;
        peak = peak.max(pages(&db)?.0);
        // Leaves the index to the readers and the collector between two
        // transactions (see `split_pause`).
        std::thread::sleep(token_history::thp2::split_pause(t.elapsed()));
    }
    let after = pages(&db)?;
    println!(
        "{}",
        json!({"batches": batches, "rows": rows, "bytes": bytes, "migrate_index_seconds": migrate_seconds,
        "longest_transaction_seconds": longest, "most_bytes_written_by_a_transaction": most_written, "bytes_written": total_written, "pages_before": before.0, "free_pages_before": before.1,
        "peak_pages": peak, "pages_after": after.0, "free_pages_after": after.1, "slowest": slowest,
        "seconds": started.elapsed().as_secs_f64()})
    );
    Ok(())
}

/// `history2 recompress OUT [--max-hours N]`: the background recompression
/// run by hand, collector stopped (its locks are taken).
pub fn recompress(dir: &Path, a: &Args) -> Result<()> {
    let started = Instant::now();
    let _locks = writer_locks(dir)?;
    let max: usize = a.num("--max-hours", usize::MAX)?;
    let db = token_history::index_file::open_write(dir)?;
    db.busy_timeout(std::time::Duration::from_secs(60))?;
    migrate_index(&db)?;
    let (mut n, mut before, mut after) = (0usize, 0u64, 0u64);
    while n < max {
        let Some(hour) = next_cold_hour(&db, now_ms(), &|_| false)? else {
            break;
        };
        match recompress_hour(dir, &db, hour, COLD_LEVEL)? {
            Some(r) => {
                before += r.blocks_before + r.wallets_before;
                after += r.blocks_after + r.wallets_after;
            }
            None => bail!(
                "hour {} changed during recompression",
                hour_name(hour * HOUR_MS)
            ),
        }
        n += 1;
    }
    println!(
        "{}",
        json!({"hours": n, "bytes_before": before, "bytes_after": after, "seconds": started.elapsed().as_secs_f64()})
    );
    Ok(())
}

/// Temporary names in an hour directory, left by an interrupted recompression,
/// seal or `build-wallet-files`, that do not end in `.tmp` (every `*.tmp`
/// file is temporary: [`is_temp`]); never the name of a live file.
const STALE_TEMPS: [&str; 5] = [
    "wallets.prev.t2",
    "wallets.recompress.t2",
    "wallets.upgrade.t2",
    "wallets.build.t2",
    "wallets.verify.t2",
];
/// A temporary file of an hour directory: `*.tmp` (`order.t2.tmp`,
/// `tx.t2.tmp`, `tokens.t2.tmp`, `wallets.*.tmp`, `blocks*.t2.tmp`, spills)
/// or one of [`STALE_TEMPS`].
fn is_temp(name: &str) -> bool {
    name.ends_with(".tmp") || STALE_TEMPS.contains(&name)
}
/// A temporary file or orphan directory younger than this may still be in use
/// by a running `build-wallet-files` or `verify`.
const STALE_AFTER_MS: i64 = HOUR_MS;

fn age_ms(path: &Path) -> i64 {
    fs::symlink_metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.elapsed().ok())
        .map_or(0, |d| d.as_millis() as i64)
}

/// What [`sweep_hours`] did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Swept {
    pub files: u64,
    pub orphan_dirs: u64,
    /// Hours whose blocks file named by the index was missing: pointed at
    /// the other one when it holds the hour's blocks, else left alone.
    pub relocated: u64,
    pub incidents: u64,
    /// An `upgrade-hours` was running (its lock held): nothing was touched.
    pub deferred: bool,
}

/// Removes, in every stored hour, the leftovers of a killed run older than
/// [`STALE_AFTER_MS`]: temporary files ([`is_temp`]), and the blocks files
/// the index does not name (left by a rewrite killed before its commit) when
/// the named one exists. Caller holds the `upgrade-hours` lock, so this also
/// covers a collector startup sweep deferred by it ([`sweep_hours`]).
///
/// The age guard stays for both: `order-hours` and a sealing collector write
/// temporary files without this lock, and only rewrites (recompression,
/// `recompress`, `drop-wallet-tables`) are known to take it before writing a
/// blocks file; a seal or repair of an hour is not shown to, so a fresh
/// unnamed blocks file is not provably a leftover.
fn remove_stale_blocks_files(store: &Store) -> Result<u64> {
    let mut removed = 0;
    let hours: Vec<(String, String)> = store
        .db
        .prepare("SELECT name,blocks_file FROM hours")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    for (name, file) in hours {
        removed += remove_stale_in(&store.directory().join("hours").join(&name), &file);
    }
    Ok(removed)
}

/// [`remove_stale_blocks_files`] for one hour directory whose index row names
/// `named`.
fn remove_stale_in(hdir: &Path, named: &str) -> u64 {
    let named_exists = hdir.join(named).exists();
    let Ok(rd) = fs::read_dir(hdir) else {
        return 0;
    };
    let mut removed = 0;
    for e in rd.flatten() {
        let n = e.file_name().to_string_lossy().into_owned();
        let leftover = if is_temp(&n) {
            e.file_type().is_ok_and(|t| t.is_file())
        } else {
            // Named one missing: left to the collector's sweep (relocation).
            is_blocks_file(&n) && n != named && named_exists
        };
        if leftover && age_ms(&e.path()) >= STALE_AFTER_MS && fs::remove_file(e.path()).is_ok() {
            removed += 1;
        }
    }
    removed
}

/// The lock `upgrade-hours` holds for its whole run.
pub const UPGRADE_LOCK: &str = "live/build-wallet-files.lock";

/// Takes the `upgrade-hours` lock without waiting: `None` while one runs.
pub fn try_upgrade_lock(dir: &Path) -> Result<Option<File>> {
    fs::create_dir_all(dir.join("live"))?;
    let f = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(UPGRADE_LOCK))?;
    Ok(f.try_lock().is_ok().then_some(f))
}

/// [`try_upgrade_lock`], retried every second for up to `secs` (a step of
/// the collector's recompression takes a few minutes at most).
fn wait_upgrade_lock(dir: &Path, secs: u64) -> Result<Option<File>> {
    let deadline = Instant::now() + std::time::Duration::from_secs(secs);
    let mut said = false;
    loop {
        if let Some(f) = try_upgrade_lock(dir)? {
            return Ok(Some(f));
        }
        if Instant::now() >= deadline {
            return Ok(None);
        }
        if !said {
            eprintln!("{}", json!({"waiting_for": UPGRADE_LOCK}));
            said = true;
        }
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
}

/// Removes what an interruption can leave behind (writer, at startup): the
/// other blocks file of an hour once the one the index names exists, stale
/// temporary files, and hour directories without index row (an interrupted
/// seal, or a seal of an hour pruned meanwhile). If the blocks file the index
/// names is missing, nothing is deleted: the hour is pointed at the other
/// file when it holds exactly the hour's blocks ([`relocate_blocks`]), else
/// the incident is logged and both stay for an operator.
///
/// While `upgrade-hours` runs (its lock held), nothing is touched: the files
/// it renames into place just before committing are not leftovers. The lock
/// is held for the sweep, so an `upgrade-hours` cannot start meanwhile. The
/// caller holds `live/writer.lock` (collector startup): no other rewrite can
/// be in flight (the collector's own recompression has not started,
/// `recompress` and `drop-wallet-tables` take both locks), so the other
/// blocks file of an hour left by a crash goes at once. Temporary files go
/// once older than [`STALE_AFTER_MS`]: `order-hours` writes beside the
/// collector without these locks.
pub fn sweep_hours(dir: &Path, db: &Connection) -> Result<Swept> {
    let mut out = Swept::default();
    let Some(_lock) = try_upgrade_lock(dir)? else {
        out.deferred = true;
        eprintln!(
            "{}",
            json!({"sweep_hours": "deferred: upgrade-hours is running"})
        );
        return Ok(out);
    };
    let hours: Vec<(i64, String, String)> = db
        .prepare("SELECT hour,name,blocks_file FROM hours")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<_, _>>()?;
    let names: std::collections::HashSet<&str> = hours.iter().map(|h| h.1.as_str()).collect();
    for (hour, name, file) in &hours {
        let hdir = dir.join("hours").join(name);
        // Other blocks files of the hour (an old one after a rewrite), and
        // temporary ones.
        let mut others = Vec::new();
        if let Ok(rd) = fs::read_dir(&hdir) {
            for e in rd.flatten() {
                let n = e.file_name().to_string_lossy().into_owned();
                if is_temp(&n) {
                    if e.file_type().is_ok_and(|t| t.is_file())
                        && age_ms(&e.path()) >= STALE_AFTER_MS
                        && fs::remove_file(e.path()).is_ok()
                    {
                        out.files += 1;
                    }
                } else if is_blocks_file(&n) && n != *file {
                    others.push(n);
                }
            }
        }
        if hdir.join(file).exists() {
            for o in &others {
                if fs::remove_file(hdir.join(o)).is_ok() {
                    out.files += 1;
                }
            }
        } else {
            // Newest first: the file a rewrite was replacing comes last.
            others.sort_by_key(|o| age_ms(&hdir.join(o)));
            let mut relocated = None;
            for o in &others {
                if relocate_blocks(dir, db, *hour, o)? {
                    relocated = Some(o.clone());
                    break;
                }
            }
            match relocated {
                Some(o) => {
                    out.relocated += 1;
                    eprintln!(
                        "{}",
                        json!({"incident": "blocks file named by the index missing", "hour": name,
                        "missing": file, "relocated_to": o})
                    );
                }
                None => {
                    out.incidents += 1;
                    eprintln!(
                        "{}",
                        json!({"incident": "blocks file named by the index missing", "hour": name,
                        "missing": file, "kept": others, "hint": "remove-hours then let the archive repair it"})
                    );
                }
            }
        }
    }
    if let Ok(rd) = fs::read_dir(dir.join("hours")) {
        for e in rd.flatten() {
            let n = e.file_name().to_string_lossy().into_owned();
            if hour_id(&n).is_ok()
                && !names.contains(n.as_str())
                && age_ms(&e.path()) >= STALE_AFTER_MS
                && fs::remove_dir_all(e.path()).is_ok()
            {
                out.orphan_dirs += 1;
            }
        }
    }
    // `order/<hour>/` (written by order-hours, which runs beside: only once
    // stale), `transfers/<hour>/` (the seal) and `burns/<hour>/`
    // (thp2-burns): the directories of hours gone, and temporary files
    // (`*.t2.tmp`).
    for sub in [
        token_history::order::ORDER_DIR,
        token_history::transfers::TRANSFERS_DIR,
        token_history::transfers::BURNS_DIR,
    ] {
        let Ok(rd) = fs::read_dir(dir.join(sub)) else {
            continue;
        };
        for e in rd.flatten() {
            let n = e.file_name().to_string_lossy().into_owned();
            if hour_id(&n).is_err() || !e.file_type().is_ok_and(|t| t.is_dir()) {
                continue;
            }
            if !names.contains(n.as_str()) {
                if age_ms(&e.path()) >= STALE_AFTER_MS && fs::remove_dir_all(e.path()).is_ok() {
                    out.orphan_dirs += 1;
                }
                continue;
            }
            for f in fs::read_dir(e.path()).into_iter().flatten().flatten() {
                if f.file_name().to_string_lossy().ends_with(".tmp")
                    && age_ms(&f.path()) >= STALE_AFTER_MS
                    && fs::remove_file(f.path()).is_ok()
                {
                    out.files += 1;
                }
            }
        }
    }
    // `derived/<hour>/` (written by thp2-derived, which runs beside: only
    // once stale): the directories of hours gone, and a build left over
    // (`cols.build.t2`, `summary.t2.building` or `signals.build.t2` of a fill
    // stopped while writing).
    if let Ok(rd) = fs::read_dir(dir.join(token_history::thp2::DERIVED_DIR)) {
        for e in rd.flatten() {
            let n = e.file_name().to_string_lossy().into_owned();
            if hour_id(&n).is_err() || !e.file_type().is_ok_and(|t| t.is_dir()) {
                continue;
            }
            if !names.contains(n.as_str()) {
                if age_ms(&e.path()) >= STALE_AFTER_MS && fs::remove_dir_all(e.path()).is_ok() {
                    out.orphan_dirs += 1;
                }
                continue;
            }
            for b in [
                // And `snap.build.t2` of `thp2-snapshots`.
                token_history::thp2::SNAP_BUILDING,
                token_history::thp2::DERIVED_BUILDING,
                token_history::derived_summary::BUILDING,
                token_history::thp2::SIGNALS_BUILDING,
                token_history::coverage_checks::BUILDING,
            ] {
                let building = e.path().join(b);
                if age_ms(&building) >= STALE_AFTER_MS && fs::remove_file(&building).is_ok() {
                    out.files += 1;
                }
            }
        }
    }
    Ok(out)
}

/// Points an hour at blocks file `file` of its directory when that file
/// holds exactly the hour's blocks, in row order (every writer writes them
/// so): one zstd frame per block, decompressing to the block's row count.
/// Returns whether it did.
pub fn relocate_blocks(dir: &Path, db: &Connection, hour: i64, file: &str) -> Result<bool> {
    let Some(row) = hour_row(db, hour)? else {
        return Ok(false);
    };
    // Unreadable: not a file to relocate to (the caller logs the incident);
    // never a reason to stop the collector from starting.
    let data = match fs::read(dir.join("hours").join(&row.name).join(file)) {
        Ok(d) => d,
        Err(e) => {
            eprintln!(
                "{}",
                json!({"relocation_read_error": row.name, "file": file, "error": e.to_string()})
            );
            return Ok(false);
        }
    };
    let blocks: Vec<(u32, u32)> = db
        .prepare("SELECT id,rows FROM blocks WHERE hour=?1 ORDER BY row_start")?
        .query_map([hour], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let mut locs = Vec::with_capacity(blocks.len());
    let mut at = 0usize;
    for (id, rows) in &blocks {
        let Ok(len) = zstd::zstd_safe::find_frame_compressed_size(&data[at..]) else {
            return Ok(false);
        };
        let Ok(raw) = token_history::thp2::decompress_frame(&data[at..at + len]) else {
            return Ok(false);
        };
        if packed2::row_count(&raw).ok() != Some(*rows as usize) {
            return Ok(false);
        }
        locs.push((*id, at as u64, len as u64));
        at += len;
    }
    if at != data.len() {
        return Ok(false);
    }
    let t = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    if hour_row(&t, hour)?.as_ref() != Some(&row) {
        return Ok(false);
    }
    {
        let mut st = t.prepare("UPDATE blocks SET offset=?3, length=?4 WHERE hour=?1 AND id=?2")?;
        for (id, off, len) in &locs {
            st.execute(params![hour, id, off, len])?;
        }
    }
    t.execute(
        "UPDATE hours SET data_bytes=?2, blocks_file=?3 WHERE hour=?1",
        params![hour, data.len() as u64, file],
    )?;
    // The file found has the hour's block sizes, which does not prove it
    // has its rows: the row stats are unknown again (`fill-hour-bounds`
    // reads them from this file).
    if token_history::hour_bounds::has_columns(&t)? {
        t.execute(
            "UPDATE hours SET ts_min=NULL, ts_max=NULL, norm_skips=NULL WHERE hour=?1",
            [hour],
        )?;
    }
    t.commit()?;
    // The file found need not hold the rows the derived columns were read
    // from: thp2-derived derives them again from it.
    token_history::thp2::remove_derived(dir, &row.name);
    Ok(true)
}

/// `history2 fill-hour-bounds OUT [--workers N] [--max-hours N]`: the row
/// stats (`ts_min`, `ts_max`, `norm_skips`) of the hours that lack them
/// (sealed before they existed, or by an older writer), newest first, as the
/// collector's background thread does ([`BoundsFill`]). Beside the collector
/// and readers: blocks read outside any transaction, at lowered CPU and I/O
/// priority, one short write per hour (written only if the hour did not
/// change while read), a pause after each. Reports the longest transaction.
pub fn fill_hour_bounds(dir: &Path, a: &Args) -> Result<()> {
    use token_history::hour_bounds::{self, Fill};
    let started = Instant::now();
    let workers: usize = a.num("--workers", 1)?;
    ensure!((1..=16).contains(&workers), "--workers must be in 1..=16");
    let max: usize = a.num("--max-hours", usize::MAX)?;
    let db = token_history::index_file::open_write(dir)?;
    db.busy_timeout(std::time::Duration::from_secs(60))?;
    hour_bounds::ensure_columns(&db)?;
    let mut todo = hour_bounds::pending(&db)?;
    drop(db);
    todo.truncate(max);
    let next_i = AtomicUsize::new(0);
    let next = || todo.get(next_i.fetch_add(1, Ordering::SeqCst)).copied();
    let log = |h: i64, r: &Result<Fill>, s: f64, commit: f64| match r {
        Ok(Fill::Written(st)) => eprintln!(
            "{}",
            json!({"hour_bounds": hour_name(h * HOUR_MS), "ts_min": st.bounds.map(|b| b.0),
            "ts_max": st.bounds.map(|b| b.1), "norm_skips": st.norm_skips, "seconds": s,
            "transaction_seconds": commit})
        ),
        Ok(other) => eprintln!(
            "{}",
            json!({"hour_bounds": hour_name(h * HOUR_MS), "skipped": format!("{other:?}")})
        ),
        Err(e) => eprintln!(
            "{}",
            json!({"hour_bounds_error": hour_name(h * HOUR_MS), "error": format!("{e:#}")})
        ),
    };
    let runs = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    lower_priority();
                    hour_bounds::fill_hours(dir, &next, &log)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().map_err(|_| anyhow::anyhow!("worker panicked"))?)
            .collect::<Result<Vec<_>>>()
    })?;
    let mut total = hour_bounds::FillRun::default();
    for r in runs {
        total.written += r.written;
        total.known += r.known;
        total.changed += r.changed;
        total.without_bounds += r.without_bounds;
        total.failed.extend(r.failed);
        total.longest_commit_s = total.longest_commit_s.max(r.longest_commit_s);
    }
    let db = token_history::index_file::open_write(dir)?;
    println!(
        "{}",
        json!({"hours": todo.len(), "written": total.written, "already_known": total.known,
        "changed_during_read": total.changed, "without_bounds": total.without_bounds,
        "failed": total.failed, "longest_transaction_seconds": total.longest_commit_s,
        "hours_remaining": hour_bounds::pending(&db)?.len(),
        "seconds": started.elapsed().as_secs_f64()})
    );
    Ok(())
}

/// The collector's fill of the hours' row stats ([`fill_hour_bounds`]), on a
/// thread of its own (lowered priority, own connections), started by the
/// sealing loop when it has nothing to seal and never waited for. Off with
/// `HISTORY2_FILL_HOUR_BOUNDS=0`. An hour that fails waits as a failed
/// recompression does ([`Failures`]).
#[derive(Default)]
pub struct BoundsFill {
    running: Option<std::thread::JoinHandle<Failures>>,
    failures: Failures,
}
impl BoundsFill {
    pub fn enabled() -> bool {
        std::env::var("HISTORY2_FILL_HOUR_BOUNDS").map_or(true, |v| v != "0")
    }
    /// Starts a pass over the hours without stats unless one still runs;
    /// returns whether it did.
    pub fn start(&mut self, dir: &Path) -> bool {
        if let Some(h) = self.running.take() {
            if !h.is_finished() {
                self.running = Some(h);
                return false;
            }
            self.failures = h.join().unwrap_or_default();
        }
        let mut failures = std::mem::take(&mut self.failures);
        let dir = dir.to_owned();
        self.running = Some(std::thread::spawn(move || {
            lower_priority();
            let pass = (|| -> Result<()> {
                let db = token_history::index_file::open_write(&dir)?;
                db.busy_timeout(std::time::Duration::from_secs(60))?;
                let now = now_ms();
                let todo: Vec<i64> = token_history::hour_bounds::pending(&db)?
                    .into_iter()
                    .filter(|h| !failures.skip(*h, now))
                    .collect();
                drop(db);
                if todo.is_empty() {
                    return Ok(());
                }
                let i = AtomicUsize::new(0);
                let failed = Mutex::new(Vec::new());
                let run = token_history::hour_bounds::fill_hours(
                    &dir,
                    &|| todo.get(i.fetch_add(1, Ordering::SeqCst)).copied(),
                    &|h, r, s, _| {
                        if let Err(e) = r {
                            failed.lock().unwrap().push(h);
                            eprintln!(
                                "{}",
                                json!({"hour_bounds_error": hour_name(h * HOUR_MS), "error": format!("{e:#}"), "seconds": s})
                            );
                        }
                    },
                )?;
                for h in failed.into_inner().unwrap() {
                    failures.record(h, now_ms());
                }
                eprintln!(
                    "{}",
                    json!({"hour_bounds_filled": run.written, "changed_during_read": run.changed,
                    "failed": run.failed.len(), "longest_transaction_seconds": run.longest_commit_s})
                );
                Ok(())
            })();
            if let Err(error) = pass {
                eprintln!("{}", json!({"hour_bounds_error": format!("{error:#}")}));
            }
            failures
        }));
        true
    }
    /// Waits for the running pass, if any (tests).
    #[cfg(test)]
    pub fn wait(&mut self) {
        if let Some(h) = self.running.take() {
            self.failures = h.join().unwrap_or_default();
        }
    }
}

/// Work directory of `names-from-archives` under `tmp/` (its default).
pub const NAMES_WORK: &str = "names";
/// The lock `names-from-archives` holds for its whole run.
pub const NAMES_LOCK: &str = "live/names-from-archives.lock";

/// Takes the `names-from-archives` lock without waiting: `None` while one runs.
pub fn names_lock(dir: &Path) -> Result<Option<File>> {
    fs::create_dir_all(dir.join("live"))?;
    let f = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(NAMES_LOCK))?;
    Ok(f.try_lock().is_ok().then_some(f))
}

/// Removes entries of `tmp/` (the materializer's staging: archive downloads,
/// seal spills, archive preparations) last modified before `older_than_ms`
/// ago; 0 removes everything (startup: nothing of the collector can be in
/// use). `tmp/names` is spared while `names-from-archives` runs (its lock
/// held): it runs beside the collector.
pub fn sweep_tmp(dir: &Path, older_than_ms: i64) -> Result<u64> {
    let tmp = dir.join("tmp");
    let Ok(rd) = fs::read_dir(&tmp) else {
        return Ok(0);
    };
    let mut freed = 0u64;
    let mut names_running = None;
    for e in rd.flatten() {
        let path = e.path();
        if e.file_name() == NAMES_WORK
            && *names_running.get_or_insert_with(|| matches!(names_lock(dir), Ok(None)))
        {
            continue;
        }
        let age_ms = e
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .map_or(i64::MAX, |d| d.as_millis() as i64);
        if older_than_ms > 0 && age_ms < older_than_ms {
            continue;
        }
        freed += du(&path);
        if path.is_dir() {
            fs::remove_dir_all(&path)?;
        } else {
            fs::remove_file(&path)?;
        }
    }
    Ok(freed)
}

fn du(path: &Path) -> u64 {
    match fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => fs::read_dir(path)
            .map(|rd| rd.flatten().map(|e| du(&e.path())).sum())
            .unwrap_or(0),
        Ok(m) => m.len(),
        Err(_) => 0,
    }
}

/// `history2 drop-wallet-tables OUT [--force]`: replaces `index.sqlite` by a
/// compact copy without the index version 0 wallet tables (`wallet_trades`,
/// `wallet_trades_hours`, `wallet_trades_wallets`, `wallet_days`), which
/// `wallets.t2` replaces. The copy is written in `index/` under a read
/// transaction (readers are not blocked), then published as a new
/// generation of the index (`token_history::index_file::publish`; a store
/// of the old layout: written next to the index, renamed over it): readers
/// that open the index afterwards see the copy. The collector must be stopped (its
/// locks are taken), and every stored hour must have its current wallet file
/// unless `--force`.
pub fn drop_wallet_tables(dir: &Path, a: &Args) -> Result<()> {
    let force = a.0.iter().any(|x| x == "--force");
    drop_wallet_tables_with(dir, force, &free_bytes, &|_| Ok(()))
}

/// Bytes available to an unprivileged writer on the file system of `path`.
pub fn free_bytes(path: &Path) -> Result<u64> {
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    // SAFETY: `c` is a valid NUL-terminated path, `st` a zeroed out-parameter.
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    ensure!(
        unsafe { libc::statvfs(c.as_ptr(), &mut st) } == 0,
        "statvfs {}: {}",
        path.display(),
        std::io::Error::last_os_error()
    );
    Ok(st.f_bavail * st.f_frsize)
}

/// Bytes the copy will take: the pages of the tables and indexes it keeps
/// (`dbstat`), plus a tenth and 256 MiB for its journal and the file system.
fn copy_bytes_needed(db: &Connection) -> Result<u64> {
    let dropped = OLD_WALLET_TABLES
        .iter()
        .map(|t| format!("'{t}'"))
        .collect::<Vec<_>>()
        .join(",");
    let kept: i64 = db.query_row(
        &format!(
            "SELECT coalesce(sum(pgsize),0) FROM dbstat('old') WHERE name IN
             (SELECT name FROM old.sqlite_schema WHERE tbl_name NOT IN ({dropped}))"
        ),
        [],
        |r| r.get(0),
    )?;
    Ok(kept as u64 + kept as u64 / 10 + (256 << 20))
}

/// [`drop_wallet_tables`] with the free-space probe and a hook called after
/// each stage (`"checked"`, `"copied"`), for tests. On any error the partial
/// copy is removed and the index is left as it was.
pub fn drop_wallet_tables_with(
    dir: &Path,
    force: bool,
    free: &dyn Fn(&Path) -> Result<u64>,
    hook: &dyn Fn(&str) -> Result<()>,
) -> Result<()> {
    let started = Instant::now();
    let locks = writer_locks(dir)?;
    if !force {
        let store = Store::open(dir)?;
        let mut missing = Vec::new();
        for &h in store.hours.keys() {
            if let Some(files) = store.hour_files(h)?
                && (wallet_file::current(&files, dir)?.is_none()
                    || needs_cut(&store.db, h, MAX_BLOCK_ROWS)?)
            {
                missing.push(hour_name(h * HOUR_MS));
            }
        }
        missing.sort();
        ensure!(
            missing.is_empty(),
            "{} hour(s) not upgraded (run upgrade-hours, or --force): {:?}",
            missing.len(),
            &missing[..missing.len().min(10)]
        );
    }
    use token_history::index_file;
    let path = dir.join("index.sqlite");
    // WAL layout (`index/`): the copy is made in `index/` and published as a
    // new generation, with its own `-wal` and `-shm`; the old file keeps its
    // own for the readers still on it (`index_file::publish`). Its WAL, if
    // any (left by readers open at the collector's stop), is read through
    // SQLite: the copy has every commit. Old layout: copied next to the
    // index, renamed over it, as before.
    let split = index_file::is_split(dir);
    // No connection writes the index from the copy to the publication (a
    // write meanwhile would be lost).
    let exclusive = index_file::lock_exclusive(dir)?;
    // A journal next to the index is a write the collector did not finish:
    // the index must be recovered (by opening it read-write) before it is
    // copied, and no journal may be lying there once the copy replaces it.
    let journal = dir.join("index.sqlite-journal");
    ensure!(
        !journal.exists(),
        "{} exists: start the collector once to recover the index, then stop it",
        journal.display()
    );
    let copy = if split {
        index_file::temp_path(dir, "compact")?
    } else {
        dir.join("index.sqlite.compact")
    };
    let copy_journal = {
        let mut s = copy.as_os_str().to_owned();
        s.push("-journal");
        std::path::PathBuf::from(s)
    };
    let cleanup = || {
        let _ = fs::remove_file(&copy);
        let _ = fs::remove_file(&copy_journal);
        let _ = fs::remove_file(index_file::wal_path(&copy));
        let _ = fs::remove_file(index_file::shm_path(&copy));
    };
    cleanup();
    let result = (|| -> Result<Value> {
        let before = fs::metadata(&path)?.len();
        let db = Connection::open(&copy)?;
        db.execute_batch(
            "PRAGMA journal_mode=DELETE; PRAGMA page_size=4096; PRAGMA cache_size=-262144;",
        )?;
        db.execute(
            "ATTACH DATABASE ?1 AS old",
            [path.to_str().context("path")?],
        )?;
        // Possibly the index's last connection: its -wal and -shm stay.
        if split {
            index_file::persist_wal(&db, "old")?;
        }
        db.busy_timeout(std::time::Duration::from_secs(60))?;
        let version: i64 = db.query_row("PRAGMA old.user_version", [], |r| r.get(0))?;
        ensure!(
            version == token_history::thp2::INDEX_VERSION,
            "index version {version}: start the collector once to upgrade it"
        );
        let (need, have) = (copy_bytes_needed(&db)?, free(dir)?);
        ensure!(
            have >= need,
            "not enough free space for the copy: {have} bytes free, {need} needed"
        );
        hook("checked")?;
        // One read transaction over the old index: a consistent copy.
        db.execute_batch("BEGIN")?;
        let schema: Vec<(String, String, String, Option<String>)> = db
            .prepare(
                "SELECT type,name,tbl_name,sql FROM old.sqlite_schema ORDER BY type DESC, rowid",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<Result<_, _>>()?;
        let mut tables = Vec::new();
        let mut dropped = Vec::new();
        for (kind, name, table, sql) in &schema {
            if name.starts_with("sqlite_") || table.starts_with("sqlite_") {
                continue;
            }
            if OLD_WALLET_TABLES.contains(&table.as_str()) {
                if kind == "table" {
                    dropped.push(name.clone());
                }
                continue;
            }
            let Some(sql) = sql else { continue };
            if kind == "table" {
                db.execute_batch(sql)?;
                db.execute_batch(&format!(
                    "INSERT INTO main.\"{name}\" SELECT * FROM old.\"{name}\""
                ))?;
                tables.push(name.clone());
            }
        }
        for (kind, _, table, sql) in &schema {
            if kind == "index"
                && tables.contains(table)
                && let Some(sql) = sql
            {
                db.execute_batch(sql)?;
            }
        }
        for t in &tables {
            let count = |db_name: &str| -> Result<i64> {
                Ok(db.query_row(
                    &format!("SELECT count(*) FROM {db_name}.\"{t}\""),
                    [],
                    |r| r.get(0),
                )?)
            };
            ensure!(count("main")? == count("old")?, "copy of {t} differs");
        }
        db.execute_batch("COMMIT")?;
        db.execute_batch("DETACH DATABASE old")?;
        db.execute_batch(&format!(
            "PRAGMA user_version={}",
            token_history::thp2::INDEX_VERSION
        ))?;
        let ok: String = db.query_row("PRAGMA quick_check", [], |r| r.get(0))?;
        ensure!(ok == "ok", "quick_check of the copy: {ok}");
        drop(db);
        hook("copied")?;
        File::open(&copy)?.sync_all()?;
        ensure!(
            !journal.exists(),
            "{} appeared during the copy",
            journal.display()
        );
        if split {
            index_file::publish(dir, &copy, &exclusive)?;
        } else {
            token_history::thp2::rename_durable(&copy, &path)?;
        }
        let after = fs::metadata(&path)?.len();
        Ok(
            json!({"dropped_tables": dropped, "kept_tables": tables, "bytes_before": before,
            "bytes_after": after, "seconds": started.elapsed().as_secs_f64()}),
        )
    })();
    match result {
        Ok(v) => {
            println!("{v}");
            drop(locks);
            Ok(())
        }
        Err(e) => {
            cleanup();
            Err(e)
        }
    }
}

/// `history2 recurve-hours OUT [--wait-lock-secs S]`: the minute curves of
/// the token rows (`volumeSearch`, `tokenTotals`, `summary.t2`) of every
/// stored hour that may hold rows sent before the real-amount rule
/// (`amounts::legacy_hour`), computed again from the hour's blocks with
/// `Curves::add_row`, which converts those rows' amounts. Run once after
/// deploying the rule (the hours sealed before it hold curves of the
/// provider's old amounts); a second run changes nothing. One day at a
/// time: its rows read, then one short write transaction for its token rows
/// (a day whose hours were sealed again meanwhile is left for the next run),
/// then the `summary.t2` of its hours removed, so that `thp2-derived fill`
/// writes them again from the new curves. Whole-day rows (`hod = -1`,
/// index version 0) are rewritten only when every hour of their day is
/// stored. Beside the collector, under the `upgrade-hours` lock, lowered
/// priority.
pub fn recurve_hours(dir: &Path, a: &Args) -> Result<()> {
    use std::collections::{BTreeMap, HashMap};
    use token_history::history::{Curves, mint_key};
    use token_history::thp2::{TokenLayout, set_token_curves};
    let started = Instant::now();
    let wait_s: u64 = a.num("--wait-lock-secs", 600)?;
    let _lock = wait_upgrade_lock(dir, wait_s)?.context(
        "another upgrade-hours is running, or the collector is sweeping or recompressing an hour",
    )?;
    lower_priority();
    let mut store = Store::open(dir)?;
    let db = token_history::index_file::open_write(dir)?;
    db.busy_timeout(std::time::Duration::from_secs(60))?;
    let mut days: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for &h in store.hours.keys() {
        if token_history::serve::amounts::legacy_hour(h) {
            days.entry(h.div_euclid(24)).or_default().push(h);
        }
    }
    let (mut updated, mut unchanged, mut whole_skipped, mut changed_days, mut summaries) =
        (0u64, 0u64, 0u64, Vec::new(), 0u64);
    for (&day, hours) in days.iter_mut() {
        hours.sort_unstable();
        let mut seals = Vec::with_capacity(hours.len());
        let mut per: HashMap<(u32, i64), Curves> = HashMap::new();
        let mut whole: HashMap<u32, Curves> = HashMap::new();
        // Whole-day rows (`hod = -1`) are recomputed only when the day has
        // some and all 24 of its hours are read here (the day of the switch
        // has later hours that are not legacy): otherwise every row would go
        // through `add_row` twice and the whole day sit in memory for nothing.
        let layout = TokenLayout::of(&db)?;
        let has_whole: bool = db.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM {} WHERE day=?1 AND hod<0)",
                layout.curves()
            ),
            [day],
            |r| r.get(0),
        )?;
        let want_whole = has_whole && hours.len() == 24;
        for &h in hours.iter() {
            seals.push(hour_row(&store.db, h)?);
            // Provider order: blocks by row_start (after a cut, ids are not).
            let ids: Vec<u32> = store
                .db
                .prepare("SELECT id FROM blocks WHERE hour=?1 ORDER BY row_start")?
                .query_map([h], |r| r.get(0))?
                .collect::<Result<_, _>>()?;
            for b in ids {
                let rows = store.block(h, b)?.1.to_vec();
                for row in &rows {
                    let m = mint_key(row);
                    if m.is_empty() {
                        continue;
                    }
                    let Some(id) = store.id(m)? else { continue };
                    per.entry((id, h.rem_euclid(24))).or_default().add_row(row);
                    if want_whole {
                        whole.entry(id).or_default().add_row(row);
                    }
                }
            }
        }
        let complete = want_whole;
        let tx =
            rusqlite::Transaction::new_unchecked(&db, rusqlite::TransactionBehavior::Immediate)?;
        let mut same = true;
        for (&h, seal) in hours.iter().zip(&seals) {
            same &= hour_row(&tx, h)? == *seal;
        }
        if !same {
            eprintln!(
                "{}",
                json!({"recurve_skipped_day": day, "reason": "sealed again"})
            );
            continue;
        }
        let layout = TokenLayout::of(&tx)?;
        let rows: Vec<(u32, i64, Vec<u8>)> = tx
            .prepare(&format!(
                "SELECT mint,hod,curves FROM {} WHERE day=?1",
                layout.curves()
            ))?
            .query_map([day], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<Result<_, _>>()?;
        let mut day_updated = 0;
        for (mint, hod, old) in rows {
            let new = if hod < 0 {
                if !complete {
                    whole_skipped += 1;
                    continue;
                }
                whole.get(&mint)
            } else if hours.contains(&(day * 24 + hod)) {
                per.get(&(mint, hod))
            } else {
                continue;
            };
            let Some(c) = new else { continue };
            let enc = c.encode()?;
            if enc == old {
                unchanged += 1;
            } else {
                set_token_curves(&tx, layout, (mint, day, hod), &enc)?;
                day_updated += 1;
            }
        }
        // The day's `summary.t2` are removed before the commit too: a crash
        // between the commit and the removal below would otherwise leave
        // summaries of the old curves that a later run (finding the curves
        // already rewritten) never removes. Removed again after the commit,
        // in case `thp2-derived` wrote one from the old curves meanwhile.
        if day_updated > 0 {
            summaries += remove_summaries(dir, &store, hours)?;
        }
        tx.commit()?;
        updated += day_updated;
        if day_updated > 0 {
            changed_days.push(day);
            remove_summaries(dir, &store, hours)?;
        }
    }
    eprintln!(
        "{}",
        json!({"recurve_days": days.len(), "token_rows_updated": updated,
            "token_rows_unchanged": unchanged, "whole_day_rows_skipped": whole_skipped,
            "days_changed": changed_days.len(), "summaries_removed": summaries,
            "seconds": started.elapsed().as_secs_f64()})
    );
    Ok(())
}

/// Removes the `summary.t2` of `hours` (absent ones skipped); how many were.
fn remove_summaries(dir: &Path, store: &Store, hours: &[i64]) -> Result<u64> {
    let mut n = 0;
    for h in hours {
        let Some(name) = store.hours.get(h) else {
            continue;
        };
        let p = token_history::derived_summary::path(dir, name);
        match std::fs::remove_file(&p) {
            Ok(()) => n += 1,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e).with_context(|| format!("remove {}", p.display())),
        }
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rows of a pump.fun curve in an hour before the real-amount rule.
    fn old_curve_rows(hour: i64) -> Vec<Value> {
        (0..6u64)
            .map(|i| {
                let side = if i % 2 == 0 { "buy" } else { "sell" };
                json!({"mint":bs58::encode([7u8; 32]).into_string(),"pool":"pump",
                    "quoteMint":token_history::serve::ops::SOL_MINT,"decimals":6,"block":1000 + i,
                    "signature":bs58::encode([(i + 1) as u8; 64]).into_string(),
                    "timestamp":hour*HOUR_MS+(i as i64)*1000,"_archiveLine":i,"action":side,
                    "txSigner":bs58::encode([9u8; 32]).into_string(),"poolFeeRate":0.0125,
                    "breakdown":[{"action":side,"trader":bs58::encode([9u8; 32]).into_string(),
                        "tokenAmount":"1000","quoteAmount":"1.0"}]})
            })
            .collect()
    }

    #[test]
    fn recurve_hours_rewrites_the_curves_of_old_hours() -> Result<()> {
        use token_history::history::{AGG_SCALE, Curves};
        use token_history::thp2::{TokenLayout, set_token_curves};
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        // 2026-11-21 10h, before the switch.
        let h = token_history::serve::amounts::REAL_SINCE_MS / HOUR_MS - 4;
        let rows = old_curve_rows(h);
        let r = seal_hour(
            d,
            &hour_name(h * HOUR_MS),
            "{}".into(),
            Some(rows.len() as u64),
            &Opts {
                block_rows: 4,
                max_block_rows: 64,
                level: 1,
                sig_bytes: SIG,
                workers: 1,
                hours: usize::MAX,
            },
            &dict,
            &mut |emit| {
                for r in &rows {
                    emit(r.clone())?;
                }
                Ok(())
            },
        )?;
        append_hour(d, &db, &dict, &mut persisted, &r)?;
        let store = Store::open(d)?;
        let mint = store.id(&bs58::encode([7u8; 32]).into_string())?.unwrap();
        let key = (mint, h.div_euclid(24), h.rem_euclid(24));
        let curves = |db: &Connection| -> Result<Vec<u8>> {
            let layout = TokenLayout::of(db)?;
            Ok(db.query_row(
                &format!(
                    "SELECT curves FROM {} WHERE mint=?1 AND day=?2 AND hod=?3",
                    layout.curves()
                ),
                rusqlite::params![key.0, key.1, key.2],
                |r| r.get(0),
            )?)
        };
        // Sealed with the rule: buys pay the 1.25 % fee on top, sells get it
        // taken off.
        let sealed = curves(&db)?;
        let c = Curves::decode(&sealed)?;
        let s = c.series.values().next().unwrap();
        let unit = 10i128.pow(AGG_SCALE);
        let (buy, sell): (i128, i128) = s
            .minutes
            .values()
            .fold((0, 0), |(b, x), m| (b + m.buy_quote, x + m.sell_quote));
        assert_eq!(
            (buy, sell),
            (3 * unit * 10_125 / 10_000, 3 * unit * 9_875 / 10_000)
        );
        // An hour sealed before the rule: curves of the provider's amounts.
        let layout = TokenLayout::of(&db)?;
        set_token_curves(&db, layout, key, &Curves::default().encode()?)?;
        let summary = token_history::derived_summary::path(d, &hour_name(h * HOUR_MS));
        fs::create_dir_all(summary.parent().unwrap())?;
        fs::write(&summary, b"stale")?;
        let a = Args(
            ["history2", "recurve-hours", "x"]
                .map(String::from)
                .to_vec(),
        );
        recurve_hours(d, &a)?;
        assert_eq!(curves(&db)?, sealed);
        assert!(
            !summary.exists(),
            "summary written again from the new curves"
        );
        // Done: a second run changes nothing.
        recurve_hours(d, &a)?;
        assert_eq!(curves(&db)?, sealed);
        Ok(())
    }

    #[test]
    fn remove_stale_in_takes_old_leftovers_only() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let h = dir.path();
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(2 * 3600);
        let mk = |n: &str, aged: bool| -> Result<()> {
            fs::write(h.join(n), b"x")?;
            if aged {
                File::options()
                    .write(true)
                    .open(h.join(n))?
                    .set_modified(old)?;
            }
            Ok(())
        };
        mk("blocks.t2", true)?; // named by the index
        mk("wallets.recompress.t2", true)?;
        mk("order.t2.tmp", true)?;
        mk("tx.t2.tmp", false)?; // fresh: may be in flight
        mk("wallets.t2", true)?; // live
        mk("blocks.cold.t2", true)?; // old rewrite, not named
        mk("blocks.new.t2", false)?; // fresh, not named
        assert_eq!(remove_stale_in(h, "blocks.t2"), 3);
        let mut left: Vec<String> = fs::read_dir(h)?
            .map(|e| e.map(|e| e.file_name().to_string_lossy().into_owned()))
            .collect::<Result<_, _>>()?;
        left.sort();
        assert_eq!(
            left,
            ["blocks.new.t2", "blocks.t2", "tx.t2.tmp", "wallets.t2"]
        );
        // Named file missing: unnamed blocks files stay for relocation.
        fs::remove_file(h.join("blocks.t2"))?;
        mk("blocks.cold.t2", true)?;
        assert_eq!(remove_stale_in(h, "blocks.t2"), 0);
        Ok(())
    }
}
