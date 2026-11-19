//! `ctx.data.tokenTradesMany` over the THP2 files (`HistoryReader::read_many`).
//!
//! A read of many tokens with only pre-decoded columns (`ReadRequest::fast`,
//! derived reads on) is planned once: one read transaction for every
//! token's postings (its hours and blocks) and every window's coverage.
//! It then walks the planned hours in increasing order: each hour's derived
//! file is opened once, the chunks of the hour's tokens read together
//! (merged ranges through the read queue, `pread::read_packed`), each chunk
//! decoded once and its trades handed to every token whose blocks name it.
//! The next hours' chunks are hinted to the kernel (`WILLNEED`) while the
//! guest consumes the current one.
//!
//! The batch of a token's hour is the one its own read gives: the same
//! trades gathered as `slim::token_hour` gathers them (`slim::Acc`), the
//! same coverage, rejected operations and columns
//! (`ColumnsReader::scan_batch`). Any (token, hour) the files cannot answer
//! exactly (open hour, missing, stale or corrupt file, `market.flags` of a
//! cut hour, an hour sealed again since the plan) is read by the token's
//! own read of that hour (`ColumnsReader::read`). Other reads (columns not
//! pre-decoded, `with_*` groups, derived reads off) are merged per token
//! (`funrun_proto::many::read_merged`).
//!
//! Memory: one group of a hour's tokens at a time, its trades bounded by
//! [`GROUP_TRADES`] (the trades of the chunks its tokens name), its chunks
//! read [`READ_BYTES`] at a time and decoded one by one.
use crate::{
    ColumnsReader, Conn, HOUR, Target, compute::hour::Key, derived, empty_batch, error,
    hour_complete, read_error, reload_hours, require, sealed, slim,
};
use funrun_proto::columns::{BatchSource, HourBatch, ReadError, ReadRequest, column};
use funrun_proto::many::{ManyBatch, ManyCursor, ManyRequest};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use token_history::serve::query::{self, MAX_WINDOW_MS};

/// Trades a group of tokens may gather at most (the trades of the chunks
/// they name, counted once per token): ~56 MiB of `slim` trades.
pub(crate) const GROUP_TRADES: u64 = 1 << 20;
/// Stored chunk bytes read together at most, and chunks (held decoded
/// together: ~150 KB each at most).
const READ_BYTES: u64 = 16 << 20;
const READ_CHUNKS: usize = 256;
/// Index lookups in flight while a plan is prewarmed (`many_prewarm`).
const PREWARM: usize = 8;
/// Planned hours hinted ahead of the one read, and their bytes at most.
const AHEAD_HOURS: usize = 2;
const AHEAD_BYTES: u64 = 64 << 20;

/// What a token has in a planned hour.
enum Entry {
    /// Sealed with postings: these blocks (ascending ids).
    Sealed(Vec<u32>),
    /// Read by the token's own read (an open hour).
    Own,
    /// No data, but an hour of the window not fully covered: an empty,
    /// incomplete batch from this source.
    Empty(BatchSource),
}

struct State {
    conn: Conn,
    /// Coverage of each distinct window.
    coverage: Vec<Value>,
    /// Window (index in `coverage`) of each token.
    window_of: Vec<usize>,
    /// Hour → its tokens (in token order) and what each has there.
    hours: BTreeMap<i64, Vec<(usize, Entry)>>,
    /// The hour being read and the position of its next entry.
    at: Option<(i64, usize)>,
    /// Batches made, not delivered yet (one group's at most).
    queue: VecDeque<ManyBatch>,
    /// Hours whose chunks were hinted.
    hinted: BTreeSet<i64>,
}

impl ColumnsReader {
    pub(crate) fn read_many_cursor(
        &self,
        cursor: &mut ManyCursor,
    ) -> Result<Option<ManyBatch>, ReadError> {
        if cursor.done {
            return Ok(None);
        }
        let fast = self.reads_derived(&cursor.request.request(0, None));
        if !fast {
            return funrun_proto::many::read_merged(self, cursor);
        }
        let out = self.read_many_fast(cursor);
        if !matches!(out, Ok(Some(_))) {
            cursor.done = true;
            cursor.state = None;
        }
        out
    }

    fn read_many_fast(&self, cursor: &mut ManyCursor) -> Result<Option<ManyBatch>, ReadError> {
        if cursor.state.is_none() {
            cursor.state = Some(Box::new(self.many_plan(&cursor.request)?));
        }
        let st = cursor
            .state
            .as_mut()
            .and_then(|s| s.downcast_mut::<State>())
            .ok_or_else(|| error("history_unavailable", "tokenTradesMany state".into(), None))?;
        loop {
            if let Some(b) = st.queue.pop_front() {
                return Ok(Some(b));
            }
            // The next hour with entries left.
            let (hour, pos) = match st.at {
                Some((h, p)) if p < st.hours[&h].len() => (h, p),
                _ => {
                    let after = st.at.map(|(h, _)| h);
                    let next = match after {
                        None => st.hours.keys().next().copied(),
                        Some(h) => st.hours.range(h + 1..).next().map(|(h, _)| *h),
                    };
                    let Some(h) = next else {
                        return Ok(None);
                    };
                    st.at = Some((h, 0));
                    self.many_hint(st, h);
                    (h, 0)
                }
            };
            let next = self.many_step(&cursor.request, st, hour, pos)?;
            st.at = Some((hour, next));
        }
    }

    /// The plan of a read: every token's planned hours, in one read transaction.
    fn many_plan(&self, req: &ManyRequest) -> Result<State, ReadError> {
        for t in &req.tokens {
            let (since, until) = (t.since_ms, t.until_ms);
            if since < 0 || until <= since || until.saturating_sub(since) > MAX_WINDOW_MS {
                return Err(error(
                    "invalid_window",
                    format!(
                        "window must be non-empty, start at 0 or later and span at most {MAX_WINDOW_MS} ms"
                    ),
                    None,
                ));
            }
        }
        self.many_prewarm(req);
        let mut c = self.conn(None).map_err(read_error)?;
        c.store
            .db
            .execute_batch("BEGIN")
            .map_err(|e| read_error(e.into()))?;
        let plan = self.many_plan_in(&mut c, req);
        let end = c
            .store
            .db
            .execute_batch(if plan.is_ok() { "COMMIT" } else { "ROLLBACK" });
        let (coverage, window_of, hours) = plan.map_err(read_error)?;
        end.map_err(|e| read_error(e.into()))?;
        // As each token's read: the window's coverage checked first.
        for cov in &coverage {
            require(cov, req.allow_partial)?;
        }
        Ok(State {
            conn: c,
            coverage,
            window_of,
            hours,
            at: None,
            queue: VecDeque::new(),
            hinted: BTreeSet::new(),
        })
    }

    /// A hint only: the index pages the plan's lookups visit (each
    /// token's key, its postings), read on the read queue's I/O threads by
    /// connections of their own, [`PREWARM`] lookups in flight, so that the
    /// plan (one connection, one lookup after another) finds them cached.
    fn many_prewarm(&self, req: &ManyRequest) {
        let Some(q) = token_history::read_queue::Queue::global() else {
            return;
        };
        if req.tokens.len() < 2 * PREWARM {
            return;
        }
        let mut parts: Vec<Vec<(&str, (i64, i64))>> = vec![Vec::new(); PREWARM];
        for (i, t) in req.tokens.iter().enumerate() {
            let days = (t.since_ms / HOUR / 24 - 1, t.until_ms / HOUR / 24 + 1);
            parts[i % PREWARM].push((t.mint.as_str(), days));
        }
        let _ = q.run_all(parts, |part| {
            let s = token_history::thp2::Store::open(&self.dir)?;
            for (mint, days) in part {
                if let Some(id) = s.id(mint)? {
                    sealed::TokenPostings::read(&s.db, 0, id, days)?;
                }
            }
            Ok(())
        });
    }

    #[allow(clippy::type_complexity)]
    fn many_plan_in(
        &self,
        c: &mut Conn,
        req: &ManyRequest,
    ) -> anyhow::Result<(Vec<Value>, Vec<usize>, BTreeMap<i64, Vec<(usize, Entry)>>)> {
        let version: i64 = c
            .store
            .db
            .query_row("PRAGMA data_version", [], |r| r.get(0))?;
        if c.version != Some(version) {
            reload_hours(&mut c.store)?;
            c.version = Some(version);
        }
        let s = &c.store;
        let live = self
            .open
            .as_ref()
            .map(|o| o.curves().coverage(&s.hours))
            .unwrap_or_default();
        let mut windows: HashMap<(i64, i64), usize> = HashMap::new();
        let mut coverage = Vec::new();
        let mut window_of = Vec::with_capacity(req.tokens.len());
        let mut hours: BTreeMap<i64, Vec<(usize, Entry)>> = BTreeMap::new();
        // A mint asked for twice is planned once per window of days.
        let mut postings: HashMap<(String, (i64, i64)), Option<sealed::TokenPostings>> =
            HashMap::new();
        for (i, t) in req.tokens.iter().enumerate() {
            let (since, until) = (t.since_ms, t.until_ms);
            let w = match windows.get(&(since, until)) {
                Some(&w) => w,
                None => {
                    let gaps = query::stored_gaps(s, since, until)?;
                    coverage.push(query::coverage_with_gaps(s, &live, since, until, gaps)?);
                    windows.insert((since, until), coverage.len() - 1);
                    coverage.len() - 1
                }
            };
            window_of.push(w);
            let cov = &coverage[w];
            // As `ColumnsReader::read_with` and `plan_in`.
            let (first, last) = (since.div_euclid(HOUR) - 1, (until - 1).div_euclid(HOUR) + 1);
            let days = (since / HOUR / 24 - 1, until / HOUR / 24 + 1);
            let p = match postings.get(&(t.mint.clone(), days)) {
                Some(p) => p,
                None => {
                    let p = match s.id(&t.mint)? {
                        Some(id) => Some(sealed::TokenPostings::read(&s.db, version, id, days)?),
                        None => None,
                    };
                    postings.entry((t.mint.clone(), days)).or_insert(p)
                }
            };
            let window = since.div_euclid(HOUR)..=(until - 1).div_euclid(HOUR);
            for hour in first..=last {
                let blocks = p
                    .as_ref()
                    .and_then(|p| p.hours.get(&hour))
                    .filter(|_| s.hours.contains_key(&hour));
                let entry = if let Some(b) = blocks {
                    Entry::Sealed(b.iter().copied().collect())
                } else if live.hours.contains(&hour) {
                    Entry::Own
                } else if window.contains(&hour) && !hour_complete(cov, hour, since, until) {
                    Entry::Empty(if s.hours.contains_key(&hour) {
                        BatchSource::Sealed
                    } else {
                        BatchSource::Live
                    })
                } else {
                    continue;
                };
                hours.entry(hour).or_default().push((i, entry));
            }
        }
        Ok((coverage, window_of, hours))
    }

    /// Readahead of the chunks of `hour` and of the next planned hours.
    fn many_hint(&self, st: &mut State, hour: i64) {
        let mut bytes = 0u64;
        let next: Vec<i64> = st
            .hours
            .range(hour..)
            .take(1 + AHEAD_HOURS)
            .map(|(h, _)| *h)
            .collect();
        for h in next {
            if bytes >= AHEAD_BYTES {
                break;
            }
            if !st.hinted.insert(h) {
                continue;
            }
            let Ok(Some(row)) = token_history::thp2::hour_row(&st.conn.store.db, h) else {
                continue;
            };
            let Ok(p) = self.derived_hour(&st.conn.store.db, h, &row) else {
                continue;
            };
            let mut ranges: Vec<(u64, u64)> = st.hours[&h]
                .iter()
                .filter_map(|(_, e)| match e {
                    Entry::Sealed(b) => Some(b),
                    _ => None,
                })
                .flatten()
                .filter_map(|&b| p.chunk_of(b).and_then(|i| p.chunk_loc(i)))
                .map(|(o, l, _)| (o, o + l))
                .collect();
            ranges.sort_unstable();
            ranges.dedup();
            let mut runs: Vec<(u64, u64)> = Vec::new();
            for (o, e) in ranges {
                match runs.last_mut() {
                    Some(r) if o <= r.1 + token_history::pread::GAP => r.1 = r.1.max(e),
                    _ => runs.push((o, e)),
                }
            }
            let room = AHEAD_BYTES - bytes;
            let mut kept = Vec::new();
            let mut sum = 0;
            for (o, e) in runs {
                if sum >= room {
                    break;
                }
                let e = e.min(o + (room - sum));
                sum += e - o;
                kept.push((o, e));
            }
            bytes += p.will_need_runs(&kept);
        }
    }

    /// Reads the entries of `hour` from `pos` (one group of sealed entries,
    /// or one other entry) into the queue; the position after them.
    fn many_step(
        &self,
        req: &ManyRequest,
        st: &mut State,
        hour: i64,
        pos: usize,
    ) -> Result<usize, ReadError> {
        let (token, entry) = &st.hours[&hour][pos];
        let token = *token;
        match entry {
            Entry::Own => {
                if let Some(b) = self.own_hour(req, token, hour)? {
                    st.queue.push_back(ManyBatch { token, batch: b });
                }
                return Ok(pos + 1);
            }
            Entry::Empty(source) => {
                let r = req.request(token, None);
                let t = target(&r);
                st.queue.push_back(ManyBatch {
                    token,
                    batch: empty_batch(&r, &t, hour, *source),
                });
                return Ok(pos + 1);
            }
            Entry::Sealed(_) => {}
        }
        // A group: the sealed entries from `pos`, within GROUP_TRADES.
        let row = token_history::thp2::hour_row(&st.conn.store.db, hour).map_err(read_error)?;
        let part = row.as_ref().map(|row| {
            self.derived_hour(&st.conn.store.db, hour, row)
                .inspect_err(|u| derived::report(&row.name, u))
        });
        let entries = &st.hours[&hour];
        let mut end = pos;
        let mut sum = 0u64;
        while end < entries.len() {
            let Entry::Sealed(blocks) = &entries[end].1 else {
                break;
            };
            let n: u64 = match &part {
                Some(Ok(p)) => blocks
                    .iter()
                    .filter_map(|&b| p.chunk_of(b).and_then(|i| p.chunk_loc(i)))
                    .map(|(_, _, n)| n as u64)
                    .sum(),
                _ => 0,
            };
            if end > pos && sum + n > self.many_group_trades {
                break;
            }
            sum += n;
            end += 1;
        }
        let group: Vec<usize> = (pos..end).collect();
        let (Some(row), Some(Ok(p))) = (row, part) else {
            // No current file (or no hour row): each token's own read.
            for k in group {
                let token = entries[k].0;
                if let Some(b) = self.own_hour(req, token, hour)? {
                    st.queue.push_back(ManyBatch { token, batch: b });
                }
            }
            return Ok(end);
        };
        let scans = match self.group_scans(req, st, hour, &p, &group) {
            Ok(s) => s,
            Err(e) => {
                derived::report(&row.name, &derived::Unusable::Corrupt(format!("{e:#}")));
                (0..group.len()).map(|_| None).collect()
            }
        };
        // As a token's own read: what was read is the planned revision's.
        let same = token_history::thp2::hour_row(&st.conn.store.db, hour)
            .map_err(read_error)?
            .as_ref()
            == Some(&row);
        for (k, scan) in group.into_iter().zip(scans) {
            let token = st.hours[&hour][k].0;
            let r = req.request(token, None);
            let t = target(&r);
            let scan = match scan {
                Some(s) if same => s,
                _ => {
                    if let Some(b) = self.own_hour(req, token, hour)? {
                        st.queue.push_back(ManyBatch { token, batch: b });
                    }
                    continue;
                }
            };
            self.derived_hours
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let scan = slim::HourScan::Derived(scan);
            let cov = &st.coverage[st.window_of[token]];
            if scan.is_empty() {
                let window = t.since.div_euclid(HOUR)..=(t.until - 1).div_euclid(HOUR);
                if window.contains(&hour) && !hour_complete(cov, hour, t.since, t.until) {
                    st.queue.push_back(ManyBatch {
                        token,
                        batch: empty_batch(&r, &t, hour, BatchSource::Sealed),
                    });
                }
                continue;
            }
            let (batch, _) = self.scan_batch(
                &st.conn,
                &r,
                &t,
                cov,
                hour,
                BatchSource::Sealed,
                scan,
                false,
            )?;
            st.queue.push_back(ManyBatch { token, batch });
        }
        Ok(end)
    }

    /// The trades of each entry `group` of `hour` from file `p`, each chunk
    /// read and decoded once. `None` for a token the file cannot answer
    /// exactly (`slim::Acc::finish`).
    fn group_scans(
        &self,
        req: &ManyRequest,
        st: &State,
        hour: i64,
        p: &derived::Partial,
        group: &[usize],
    ) -> anyhow::Result<Vec<Option<slim::Slim>>> {
        use anyhow::Context;
        let entries = &st.hours[&hour];
        let requests: Vec<ReadRequest> = group
            .iter()
            .map(|&k| req.request(entries[k].0, None))
            .collect();
        let targets: Vec<Target> = requests.iter().map(target).collect();
        // Chunks of the group, in increasing block id (each token's in the
        // order of its blocks, as its own read takes them).
        let mut by_block: BTreeMap<u32, (usize, Vec<usize>)> = BTreeMap::new();
        for (g, &k) in group.iter().enumerate() {
            let Entry::Sealed(blocks) = &entries[k].1 else {
                unreachable!("a group holds sealed entries")
            };
            for &b in blocks {
                let i = p.chunk_of(b).context("block without chunk")?;
                by_block.entry(b).or_insert((i, Vec::new())).1.push(g);
            }
        }
        // Tokens of the group by key, and their ids in the hour once found.
        let mut wanted: HashMap<Key, Vec<usize>> = HashMap::new();
        for (g, t) in targets.iter().enumerate() {
            wanted.entry(Key::of(t.key)).or_default().push(g);
        }
        let mut mine: Vec<Option<u32>> = (0..group.len()).map(|_| None).collect();
        let mut unresolved = wanted.len();
        let mut seen: std::collections::HashSet<u32> = std::collections::HashSet::new();
        let mut accs: Vec<slim::Acc> = (0..group.len()).map(|_| slim::Acc::default()).collect();
        let chunks: Vec<(usize, &Vec<usize>)> = by_block.values().map(|(i, g)| (*i, g)).collect();
        let mut k = 0;
        while k < chunks.len() {
            // Up to READ_CHUNKS chunks and READ_BYTES of stored bytes read
            // together, then decoded (one sub-batch held decoded at once).
            let mut end = k;
            let mut bytes = 0u64;
            while end < chunks.len() && end - k < READ_CHUNKS {
                let l = p.chunk_loc(chunks[end].0).context("chunk")?.1;
                if end > k && bytes + l > READ_BYTES {
                    break;
                }
                bytes += l;
                end += 1;
            }
            let ids: Vec<usize> = chunks[k..end].iter().map(|c| c.0).collect();
            let raw = p.read_chunks(&ids)?;
            let pieces: Vec<crate::compute::hour::Piece> = chunks[k..end]
                .iter()
                .enumerate()
                .map(|(j, &(i, _))| p.decode(i, raw.get(j)))
                .collect::<anyhow::Result<_>>()?;
            drop(raw);
            if unresolved > 0 {
                // The mints of these chunks not looked up yet, their pages
                // read together.
                let mut ids: Vec<u32> = pieces
                    .iter()
                    .flat_map(|x| x.runs.iter().map(|r| r.mint))
                    .filter(|m| !seen.contains(m))
                    .collect();
                ids.sort_unstable();
                ids.dedup();
                let pages = p.key_pages(&ids)?;
                for (id, key) in ids.iter().zip(p.addresses_in(&ids, &pages)?) {
                    seen.insert(*id);
                    if let Some(gs) = wanted.get(&key) {
                        for &g in gs {
                            if mine[g].is_none() {
                                mine[g] = Some(*id);
                            }
                        }
                        unresolved -= 1;
                    }
                }
            }
            for (piece, &(_, members)) in pieces.iter().zip(&chunks[k..end]) {
                for &g in members {
                    accs[g].add(piece, mine[g], &targets[g]);
                }
            }
            k = end;
        }
        // Every token's traders and quotes: their pages read together.
        let ready: Vec<Option<slim::Ready>> = accs
            .into_iter()
            .enumerate()
            .map(|(g, acc)| acc.prepare(&targets[g], file_mask(&requests[g])))
            .collect();
        let mut ids: Vec<u32> = ready
            .iter()
            .flatten()
            .flat_map(|r| r.ids.iter().copied())
            .collect();
        ids.sort_unstable();
        ids.dedup();
        let pages = p.key_pages(&ids)?;
        let mut out = Vec::with_capacity(group.len());
        for r in ready {
            out.push(match r {
                Some(r) => {
                    let names = p.addresses_in(&r.ids, &pages)?;
                    Some(r.finish(names))
                }
                None => None,
            });
        }
        Ok(out)
    }

    /// Token `token`'s batch of `hour`, from its own read of that hour.
    fn own_hour(
        &self,
        req: &ManyRequest,
        token: usize,
        hour: i64,
    ) -> Result<Option<HourBatch>, ReadError> {
        let b = self.read(&req.request(token, Some(hour - 1)))?;
        Ok(b.filter(|b| b.hour == hour))
    }
}

/// The columns a read takes from derived files (as `read_with`):
/// `signalFlags` is joined afterwards, by line and operation.
fn file_mask(r: &ReadRequest) -> u64 {
    let mut mask = r.columns.unwrap_or(0);
    if mask & column::SIGNAL_FLAGS != 0 {
        mask = (mask & !column::SIGNAL_FLAGS) | column::LINE | column::OP;
    }
    mask
}

fn target(r: &ReadRequest) -> Target<'_> {
    let funrun_proto::columns::Scope::Token(key) = &r.scope else {
        unreachable!("tokenTradesMany reads tokens")
    };
    Target {
        key,
        wallet: false,
        side: r.side,
        since: r.since_ms,
        until: r.until_ms,
        with_signatures: r.with_signatures,
        market: r.reads_market(),
        events: r.with_events,
        order: r.with_order,
        tx: r.with_tx,
        signed_virtual: r.columns.is_some_and(|m| m & column::MARKET_SIGNED != 0),
    }
}
