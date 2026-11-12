//! The batch hint ([`funrun_proto::columns::HistoryReader::hint_reads`]): a
//! guest made several reads before yielding, which the sandbox will read one
//! by one, in call order, right after this call (`FUNRUN_BATCH_READS`, see
//! `docs/READ_PATH.md`). Read one after another, each waits on the disk for
//! its own index pages and its own blocks in turn. Here the disk work of
//! their first hours overlaps, without decoding or keeping anything:
//!
//! 1. the `keys` B-tree pages that the id lookups of all of them visit, read
//!    level by level, each level in one overlapped batch (`btree.rs`, through
//!    the read queue: its depth and fairness apply);
//! 2. then (ids now found in the page cache) the pages of the tokens'
//!    postings rows, the same way;
//! 3. then (postings now cached) the `blocks` B-tree pages of the blocks of
//!    each token's first hours;
//! 4. then (locations now cached) the first hours' byte ranges of each
//!    scope, handed to the read queue's hint thread
//!    ([`token_history::pread::will_need_later`]): `posix_fadvise(WILLNEED)`
//!    one step at a time, counted in the process-wide bound of hinted bytes,
//!    sent only while no read waits in the queue, holding no descriptor while
//!    it waits. A wallet: one step of its first hour's `wallets.t2` lookup.
//!
//! SQLite still reads every page itself, and the reads read every byte
//! themselves: a page or range this hint gets wrong (index changed since,
//! an hour without rows in the window) is a wasted read, never a different
//! result. Requests whose hour the read-ahead of their read already hinted
//! (`ahead.rs`) are left out; at most [`MAX_HINTED`] per call.
use crate::{ColumnsReader, Conn, HOUR, btree, sealed};
use funrun_proto::columns::{ReadRequest, Scope};
use rusqlite::OptionalExtension;
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::ThreadId,
};
use token_history::read_queue::{HintWork, Queue};

/// Requests hinted at most by one call (the sandbox cuts its batches there too).
pub const MAX_HINTED: usize = 64;
/// Bytes hinted at most per request (its first ones, in read order).
const SCOPE_BYTES: u64 = 1 << 20;
/// Bytes counted for a wallet's first hour (as `ahead.rs` counts it).
const WALLET_HOUR_BYTES: u64 = 64 << 10;

/// An hour of a token and the ids of its blocks.
type HourBlocks = (i64, Vec<u32>);

/// A request, as the hint and its read tell it apart.
type Ident = (bool, String, (i64, i64), Option<i64>, bool);

fn ident(r: &ReadRequest) -> Ident {
    let (wallet, key) = match &r.scope {
        Scope::Wallet(w) => (true, w.clone()),
        Scope::Token(m) => (false, m.clone()),
    };
    (
        wallet,
        key,
        (r.since_ms, r.until_ms),
        r.after_hour,
        r.with_signatures,
    )
}

/// Hint streams of the last batch of each thread, each ended by the read it
/// is for (its hints no longer waited for, nor counted in flight), or by
/// the thread's next batch.
#[derive(Default)]
pub(crate) struct Batches {
    /// Set at the first batch: until then a read does not even look.
    used: AtomicBool,
    table: Mutex<HashMap<ThreadId, Vec<(Ident, u64)>>>,
}

impl Batches {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<ThreadId, Vec<(Ident, u64)>>> {
        self.table.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn replace(&self, streams: Vec<(Ident, u64)>) {
        self.used.store(true, Ordering::Relaxed);
        let me = std::thread::current().id();
        let old = if streams.is_empty() {
            self.lock().remove(&me)
        } else {
            self.lock().insert(me, streams)
        };
        for (_, s) in old.into_iter().flatten() {
            end(s);
        }
    }

    /// The hint stream of the calling thread's last batch for `r`, removed.
    pub(crate) fn take(&self, r: &ReadRequest) -> Option<u64> {
        if !self.used.load(Ordering::Relaxed) {
            return None;
        }
        let me = std::thread::current().id();
        let mut t = self.lock();
        let list = t.get_mut(&me)?;
        let id = ident(r);
        let i = list.iter().position(|(x, _)| *x == id)?;
        let (_, s) = list.remove(i);
        if list.is_empty() {
            t.remove(&me);
        }
        Some(s)
    }
}

/// The read a hint was for is made: its hints are done.
pub(crate) fn end(stream: u64) {
    if let Some(q) = Queue::global() {
        q.hints_read_past(stream, i64::MAX);
    }
}

/// Hours a read of `r` scans: `(first, last)`, as `ColumnsReader::read_with`.
fn scan(r: &ReadRequest) -> (i64, i64) {
    let first = r.since_ms.div_euclid(HOUR) - 1;
    let last = (r.until_ms - 1).div_euclid(HOUR) + 1;
    (
        first.max(r.after_hour.map_or(i64::MIN, |a| a.saturating_add(1))),
        last,
    )
}

impl ColumnsReader {
    pub(crate) fn hint_batch(&self, requests: &[ReadRequest]) {
        if Queue::global().is_none() {
            return;
        }
        let mut seen = HashSet::new();
        let todo: Vec<&ReadRequest> = requests
            .iter()
            .filter(|r| {
                r.since_ms >= 0
                    && r.until_ms > r.since_ms
                    && r.until_ms - r.since_ms <= token_history::serve::query::MAX_WINDOW_MS
                    && scan(r).0 <= scan(r).1
                    && !self.ahead.reads_ahead(r)
                    && seen.insert(ident(r))
            })
            .take(MAX_HINTED)
            .collect();
        if todo.is_empty() {
            return;
        }
        let Ok(mut c) = self.conn(None) else {
            return;
        };
        let out = self.hint_with(&mut c, &todo);
        if out.is_ok() {
            self.give(c);
        }
        self.batches.replace(out.unwrap_or_default());
    }

    fn hint_with(&self, c: &mut Conn, todo: &[&ReadRequest]) -> anyhow::Result<Vec<(Ident, u64)>> {
        let db = &c.store.db;
        let version: i64 = db.query_row("PRAGMA data_version", [], |r| r.get(0))?;
        if c.version != Some(version) {
            crate::reload_hours(&mut c.store)?;
            c.version = Some(version);
        }
        let db = &c.store.db;
        let page_size: u64 = db.query_row("PRAGMA page_size", [], |r| r.get(0))?;
        let mut roots: HashMap<String, u32> = HashMap::new();
        {
            let mut st = db.prepare_cached(
                "SELECT name,rootpage FROM sqlite_schema WHERE type='table' AND name IN \
                 ('keys','blocks','token_days','token_days_v1','token_blocks')",
            )?;
            let mut q = st.query([])?;
            while let Some(r) = q.next()? {
                roots.insert(r.get(0)?, r.get(1)?);
            }
        }
        let index = c.index.as_ref();
        let walk = |table: &str, keys: &[(i64, i64)]| {
            if let (Some(f), Some(&root)) = (index, roots.get(table)) {
                let _ = btree::prefetch(f, page_size, root, keys);
            }
        };
        let key = |r: &ReadRequest| match &r.scope {
            Scope::Wallet(w) => w.clone(),
            Scope::Token(m) => m.clone(),
        };
        // 1. Ids.
        if let (Some(f), Some(&root)) = (index, roots.get("keys")) {
            let addrs: Vec<Vec<u8>> = todo
                .iter()
                .map(|r| token_history::history::address_key(&key(r)))
                .collect();
            let _ = btree::prefetch_blobs(f, page_size, root, &addrs);
        }
        // Each step's queries find their pages in the cache (walked just
        // before, outside any transaction): one short read transaction each.
        let tx = db.unchecked_transaction()?;
        let mut ids = Vec::with_capacity(todo.len());
        {
            let mut st = tx.prepare_cached("SELECT id FROM keys WHERE addr=?1")?;
            for r in todo {
                let addr = token_history::history::address_key(&key(r));
                ids.push(
                    st.query_row([addr], |row| row.get::<_, u32>(0))
                        .optional()?,
                );
            }
        }
        tx.commit()?;
        // 2. Postings of the tokens.
        let days = |r: &ReadRequest| (r.since_ms / HOUR / 24 - 1, r.until_ms / HOUR / 24 + 1);
        let tokens: Vec<(usize, u32)> = todo
            .iter()
            .zip(&ids)
            .enumerate()
            .filter_map(|(k, (r, id))| matches!(r.scope, Scope::Token(_)).then_some((k, (*id)?)))
            .collect();
        let keys: Vec<(i64, i64)> = tokens
            .iter()
            .map(|&(k, id)| (id as i64, days(todo[k]).0))
            .collect();
        for table in ["token_blocks", "token_days", "token_days_v1"] {
            walk(table, &keys);
        }
        // The blocks of each token's first hours: up to its first hour inside
        // the window (the hour before it holds the window's first rows only
        // when they were stored late).
        let mut planned: Vec<(usize, Vec<HourBlocks>)> = Vec::new();
        let tx = db.unchecked_transaction()?;
        for &(k, id) in &tokens {
            let r = todo[k];
            let p = sealed::TokenPostings::read(&tx, version, id, days(r))?;
            let (first, last) = scan(r);
            let since_hour = r.since_ms.div_euclid(HOUR);
            let mut hours = Vec::new();
            for (&h, blocks) in p.hours.range(first..=last) {
                if blocks.is_empty() || !c.store.hours.contains_key(&h) {
                    continue;
                }
                hours.push((h, blocks.iter().copied().collect()));
                if h >= since_hour || hours.len() == 2 {
                    break;
                }
            }
            if !hours.is_empty() {
                planned.push((k, hours));
            }
        }
        tx.commit()?;
        // 3. Their locations.
        let block_keys: Vec<(i64, i64)> = planned
            .iter()
            .flat_map(|(_, hs)| hs.iter())
            .flat_map(|(h, ids)| ids.iter().map(move |&b| (*h, b as i64)))
            .collect();
        walk("blocks", &block_keys);
        let tx = db.unchecked_transaction()?;
        let mut locs: HashMap<(i64, u32), (u64, u64, u64, u64)> = HashMap::new();
        if !block_keys.is_empty() {
            let json = format!(
                "[{}]",
                block_keys
                    .iter()
                    .map(|&(h, b)| ((h << 32) | b).to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            );
            let mut st = tx.prepare_cached(
                "SELECT j.value,b.offset,b.length,b.rows,b.row_start FROM json_each(?1) AS j \
                 CROSS JOIN blocks AS b ON b.hour=(j.value>>32) AND b.id=(j.value&4294967295)",
            )?;
            let mut q = st.query([json])?;
            while let Some(r) = q.next()? {
                let key: i64 = r.get(0)?;
                locs.insert(
                    (key >> 32, (key & 0xffff_ffff) as u32),
                    (r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?),
                );
            }
        }
        let mut rows: BTreeMap<i64, (String, String, Option<usize>)> = BTreeMap::new();
        {
            let mut st = tx.prepare_cached(
                "SELECT name,rows,sig_bytes,blocks_file FROM hours WHERE hour=?1",
            )?;
            for (_, hs) in &planned {
                for (h, _) in hs {
                    if rows.contains_key(h) {
                        continue;
                    }
                    let row = st
                        .query_row([h], |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, u64>(1)?,
                                r.get::<_, u64>(2)?,
                                r.get::<_, String>(3)?,
                            ))
                        })
                        .ok();
                    if let Some((name, n, sig, file)) = row {
                        rows.insert(*h, (name, file, sealed::width(n, sig)));
                    }
                }
            }
        }
        tx.commit()?;
        // 4. The hints, in call order.
        let hdir = |name: &str| self.dir.join("hours").join(name);
        let mut streams = Vec::new();
        let mut token_hours: HashMap<usize, &Vec<HourBlocks>> =
            planned.iter().map(|(k, hs)| (*k, hs)).collect();
        for (k, r) in todo.iter().enumerate() {
            let stream = token_history::read_queue::new_stream();
            let mut sent = false;
            match (&r.scope, ids[k]) {
                (Scope::Token(_), Some(_)) => {
                    let Some(hs) = token_hours.remove(&k) else {
                        continue;
                    };
                    let mut left = SCOPE_BYTES;
                    for (h, blocks) in hs {
                        let Some((name, file, width)) = rows.get(h) else {
                            continue;
                        };
                        let w = if r.with_signatures {
                            width.unwrap_or(0) as u64
                        } else {
                            0
                        };
                        let mut data = Vec::new();
                        let mut sigs = Vec::new();
                        for b in blocks {
                            if let Some(&(offset, length, n, start)) = locs.get(&(*h, *b)) {
                                data.push((offset, length));
                                if w > 0 {
                                    sigs.push((start * w, n * w));
                                }
                            }
                        }
                        crate::ahead::merge(&mut data);
                        crate::ahead::merge(&mut sigs);
                        crate::ahead::keep_first(&mut data, &mut left);
                        crate::ahead::keep_first(&mut sigs, &mut left);
                        for (path, ranges) in [
                            (hdir(name).join(file), data),
                            (hdir(name).join("sigs.bin"), sigs),
                        ] {
                            if ranges.is_empty() {
                                continue;
                            }
                            let work = HintWork::Ranges {
                                path,
                                ranges: VecDeque::from(ranges),
                            };
                            sent |= token_history::pread::will_need_later(stream, *h, work);
                        }
                        if left == 0 {
                            break;
                        }
                    }
                }
                (Scope::Wallet(_), Some(id)) => {
                    let (first, last) = scan(r);
                    let Some((&h, name)) = c
                        .store
                        .hours
                        .iter()
                        .filter(|(h, _)| (first..=last).contains(*h))
                        .min_by_key(|(h, _)| **h)
                    else {
                        continue;
                    };
                    let path = hdir(name).join(token_history::wallet_file::NAME);
                    let work = HintWork::Once {
                        bytes: WALLET_HOUR_BYTES,
                        run: Box::new(move || {
                            token_history::wallet_file::WalletFile::will_need_lookup(
                                &path, id, true,
                            )
                            .1
                        }),
                    };
                    sent = token_history::pread::will_need_later(stream, h, work);
                }
                _ => {}
            }
            if sent {
                streams.push((ident(r), stream));
            }
        }
        Ok(streams)
    }
}
