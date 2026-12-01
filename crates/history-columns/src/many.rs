//! `ctx.data.tokenTradesMany` over the THP2 files (`HistoryReader::read_many`).
//!
//! A read of many tokens with only the base pre-decoded columns and no
//! `with*` flag (`ColumnsReader::reads_many_derived`, derived reads on) is
//! planned first, [`PLAN_TOKENS`] tokens per call, in one read transaction held across those calls: every token's postings
//! (its hours and blocks), every window's coverage, and the row (revision)
//! of every hour planned. The read is a snapshot of the hours as planned:
//! an hour sealed or opened after the plan is not read. It then walks the
//! planned hours in increasing order: each hour's derived file opened once,
//! the chunks of the hour's tokens read together (merged ranges through the
//! read queue, `pread::read_packed`), each chunk decoded once and its
//! trades handed to every token whose blocks name it. The next hours'
//! chunks are hinted through the read queue's hint thread (its bounds).
//!
//! The batch of a token's hour is the one its own read gives: the same
//! trades gathered as `slim::token_hour` gathers them (`slim::Acc`), the
//! same coverage, rejected operations and columns
//! (`ColumnsReader::scan_batch`). Any (token, hour) the files cannot answer
//! exactly (open hour, missing, stale or corrupt file, `market.flags` of a
//! cut hour, an hour sealed again since the plan) is read by the token's
//! own read of that hour alone. Other reads (columns not pre-decoded,
//! `with_*` groups, derived reads off) are merged per token
//! (`funrun_proto::many::read_merged`).
//!
//! Each call does a bounded share of work (a plan step, a group, or
//! [`STEP_READS`] own reads) and looks at the cursor's stop between them.
//!
//! Memory: the plan holds each token's blocks per planned hour (the hours
//! of its own trades and open hours; empty incomplete hours are found when
//! reached), one group of an hour's tokens at a time, its trades bounded
//! by [`GROUP_TRADES`] (the trades of the chunks its tokens name), its
//! chunks read [`READ_BYTES`] at a time and decoded one by one.
use crate::{
    ColumnsReader, Conn, HOUR, Target, compute::hour::Key, derived, empty_batch, error,
    hour_complete, read_error, reload_hours, require, sealed, slim,
};
use funrun_proto::columns::{BatchSource, HourBatch, ReadError, ReadRequest, column};
use funrun_proto::many::{ManyBatch, ManyCursor, ManyRequest, ManyStep, STEP_READS};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use token_history::read_queue::{HintWork, Queue};
use token_history::serve::query::{self, MAX_WINDOW_MS};
use token_history::thp2::HourRow;

/// Trades a group of tokens may gather at most (the trades of the chunks
/// they name, counted once per token): ~15 MiB of `slim` trades, and the
/// group's batches queued before delivery.
pub(crate) const GROUP_TRADES: u64 = 1 << 18;
/// Stored chunk bytes read together at most, and chunks (held decoded
/// together: ~150 KB each at most).
const READ_BYTES: u64 = 16 << 20;
const READ_CHUNKS: usize = 256;
/// Tokens planned per call.
const PLAN_TOKENS: usize = 256;
/// Index prewarm (`many_prewarm`): lookups per job (short jobs: other
/// callers' reads take turns with them), and slots of the read queue it
/// leaves free (its jobs in flight: the queue's depth less these).
const PREWARM_LOOKUPS: usize = 8;
const PREWARM_SPARE: usize = 2;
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

/// A plan in progress (its read transaction open).
struct Plan {
    /// Tokens planned so far.
    next: usize,
    version: i64,
    live: token_history::serve::open::LiveCoverage,
    windows: HashMap<(i64, i64), usize>,
}

struct State {
    conn: Conn,
    plan: Option<Plan>,
    /// Coverage of each distinct window, the window, its tokens.
    coverage: Vec<Value>,
    windows: Vec<(i64, i64)>,
    tokens_of: Vec<Vec<usize>>,
    /// Window (index in `coverage`) of each token.
    window_of: Vec<usize>,
    /// Hour → its tokens with data or an open hour (in token order), not
    /// reached yet.
    hours: BTreeMap<i64, Vec<(usize, Entry)>>,
    /// Hours some window does not cover fully, not reached yet: their
    /// empty batches are made when reached.
    incomplete: BTreeSet<i64>,
    /// Sealed and open hours at the plan.
    sealed: BTreeSet<i64>,
    live: BTreeSet<i64>,
    /// The row of each sealed hour planned with postings, at the plan.
    rows: HashMap<i64, HourRow>,
    /// The content hash of each of those hours, read with its row: blocks
    /// laid out again under the same row are not the planned ones.
    seals: HashMap<i64, crate::derived::Content>,
    /// The hour being read, its entries, the position of the next one.
    at: Option<i64>,
    current: Vec<(usize, Entry)>,
    pos: usize,
    /// Batches made, not delivered yet (one group's at most).
    queue: VecDeque<ManyBatch>,
    /// An error after the batches queued: delivered after them.
    failed: Option<ReadError>,
    /// Hours whose chunks were hinted, and the hint stream.
    hinted: BTreeSet<i64>,
    stream: u64,
}

impl Drop for State {
    fn drop(&mut self) {
        if !self.hinted.is_empty()
            && let Some(q) = Queue::global()
        {
            q.hints_read_past(self.stream, i64::MAX);
            q.hints_end(self.stream);
        }
    }
}

impl ColumnsReader {
    pub(crate) fn read_many_cursor(&self, cursor: &mut ManyCursor) -> Result<ManyStep, ReadError> {
        if cursor.done {
            return Ok(ManyStep::Done);
        }
        let fast = self.reads_many_derived(&cursor.request.request(0, None));
        if !fast {
            return funrun_proto::many::read_merged(self, cursor);
        }
        let out = self.read_many_fast(cursor);
        if !matches!(out, Ok(ManyStep::Batch(_) | ManyStep::Yield)) {
            cursor.done = true;
            cursor.state = None;
        }
        out
    }

    /// Whether a read of many tokens walks the derived files hour by hour:
    /// its own subset of [`ReadRequest::fast`], the base pre-decoded columns
    /// ([`ReadRequest::fast_v3`]) without any `with*` flag (no order or
    /// transaction join, no v4 column; [`slim::Acc`]). Any other read is
    /// merged from each token's own reads, which take the derived files by
    /// the whole rule.
    fn reads_many_derived(&self, r: &ReadRequest) -> bool {
        self.reads_derived(r) && r.fast_v3() && !(r.with_order || r.with_tx)
    }

    fn read_many_fast(&self, cursor: &mut ManyCursor) -> Result<ManyStep, ReadError> {
        if cursor.state.is_none() {
            cursor.state = Some(Box::new(self.many_open(&cursor.request)?));
        }
        let mut st = cursor
            .state
            .take()
            .and_then(|s| s.downcast::<State>().ok())
            .ok_or_else(|| error("history_unavailable", "tokenTradesMany state".into(), None))?;
        let out = self.many_next(cursor, &mut st);
        cursor.state = Some(st);
        out
    }

    fn many_next(&self, cursor: &ManyCursor, st: &mut State) -> Result<ManyStep, ReadError> {
        let req = &cursor.request;
        if st.plan.is_some() {
            cursor.check()?;
            if !self.many_plan_step(cursor, st)? {
                return Ok(ManyStep::Yield);
            }
        }
        let mut work = 0;
        loop {
            if let Some(b) = st.queue.pop_front() {
                return Ok(ManyStep::Batch(b));
            }
            if let Some(e) = st.failed.take() {
                return Err(e);
            }
            if work >= STEP_READS {
                return Ok(ManyStep::Yield);
            }
            cursor.check()?;
            if st.pos >= st.current.len() && !self.many_enter_next(st) {
                return Ok(ManyStep::Done);
            }
            let hour = st.at.expect("an hour is being read");
            match self.many_step(req, st, hour, &mut work) {
                Ok(next) => st.pos = next,
                Err(e) => {
                    // Delivered after the batches already made.
                    st.failed = Some(e);
                    st.pos = st.current.len();
                }
            }
        }
    }

    /// Opens a read: its windows checked, its plan begun.
    fn many_open(&self, req: &ManyRequest) -> Result<State, ReadError> {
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
        let mut c = self.conn(None).map_err(read_error)?;
        let begin = |c: &mut Conn| -> anyhow::Result<Plan> {
            c.store.db.execute_batch("BEGIN")?;
            let version: i64 = c
                .store
                .db
                .query_row("PRAGMA data_version", [], |r| r.get(0))?;
            if c.version != Some(version) {
                reload_hours(&mut c.store)?;
                c.version = Some(version);
            }
            let live = self
                .open
                .as_ref()
                .map(|o| o.curves().coverage(&c.store.hours))
                .unwrap_or_default();
            Ok(Plan {
                next: 0,
                version,
                live,
                windows: HashMap::new(),
            })
        };
        let plan = begin(&mut c).map_err(read_error)?;
        let sealed = c.store.hours.keys().copied().collect();
        let live = plan.live.hours.clone();
        Ok(State {
            conn: c,
            plan: Some(plan),
            coverage: Vec::new(),
            windows: Vec::new(),
            tokens_of: Vec::new(),
            window_of: Vec::with_capacity(req.tokens.len()),
            hours: BTreeMap::new(),
            incomplete: BTreeSet::new(),
            sealed,
            live,
            rows: HashMap::new(),
            seals: HashMap::new(),
            at: None,
            current: Vec::new(),
            pos: 0,
            queue: VecDeque::new(),
            failed: None,
            hinted: BTreeSet::new(),
            stream: token_history::read_queue::new_stream(),
        })
    }

    /// Plans the next [`PLAN_TOKENS`] tokens (their index pages prewarmed
    /// first); `true` once every token is planned (the transaction ended,
    /// every window's coverage checked as each token's read checks it).
    fn many_plan_step(&self, cursor: &ManyCursor, st: &mut State) -> Result<bool, ReadError> {
        let req = &cursor.request;
        let from = st.plan.as_ref().map_or(0, |p| p.next);
        let to = (from + PLAN_TOKENS).min(req.tokens.len());
        self.many_prewarm(cursor, from..to)?;
        let step = self.many_plan_in(cursor, st, from..to);
        let finished = step.as_ref().is_ok_and(|_| to == req.tokens.len());
        if step.is_err() || finished {
            st.plan = None;
            let end =
                st.conn
                    .store
                    .db
                    .execute_batch(if step.is_ok() { "COMMIT" } else { "ROLLBACK" });
            step?;
            end.map_err(|e| read_error(e.into()))?;
            for cov in &st.coverage {
                require(cov, req.allow_partial)?;
            }
            return Ok(true);
        }
        step?;
        Ok(false)
    }

    /// A hint only: the index pages the plan's lookups of tokens `tokens`
    /// visit (each token's key, its postings), read on the read queue's I/O
    /// threads by connections of their own, in short jobs
    /// ([`PREWARM_LOOKUPS`]), [`PREWARM_SPARE`] slots left free, so that the
    /// plan (one connection, one lookup after another) finds them cached.
    fn many_prewarm(
        &self,
        cursor: &ManyCursor,
        tokens: std::ops::Range<usize>,
    ) -> Result<(), ReadError> {
        let Some(q) = Queue::global() else {
            return Ok(());
        };
        let req = &cursor.request;
        if req.tokens.len() < 2 * PREWARM_LOOKUPS {
            return Ok(());
        }
        let all: Vec<(&str, (i64, i64))> = req.tokens[tokens]
            .iter()
            .map(|t| {
                let days = (t.since_ms / HOUR / 24 - 1, t.until_ms / HOUR / 24 + 1);
                (t.mint.as_str(), days)
            })
            .collect();
        let jobs = q.depth().saturating_sub(PREWARM_SPARE).max(1);
        for wave in all.chunks(PREWARM_LOOKUPS * jobs) {
            cursor.check()?;
            let jobs: Vec<&[(&str, (i64, i64))]> = wave.chunks(PREWARM_LOOKUPS).collect();
            let _ = q.run_all(jobs, |job| {
                let s = token_history::thp2::Store::open(&self.dir)?;
                for (mint, days) in job {
                    if let Some(id) = s.id(mint)? {
                        sealed::TokenPostings::read(&s.db, 0, id, *days)?;
                    }
                }
                Ok(())
            });
        }
        Ok(())
    }

    fn many_plan_in(
        &self,
        cursor: &ManyCursor,
        st: &mut State,
        tokens: std::ops::Range<usize>,
    ) -> Result<(), ReadError> {
        let req = &cursor.request;
        let plan = st.plan.as_mut().expect("a plan in progress");
        let s = &st.conn.store;
        for i in tokens {
            cursor.check()?;
            let t = &req.tokens[i];
            let (since, until) = (t.since_ms, t.until_ms);
            let w = match plan.windows.get(&(since, until)) {
                Some(&w) => w,
                None => {
                    let gaps = query::stored_gaps(s, since, until).map_err(read_error)?;
                    st.coverage.push(
                        query::coverage_with_gaps(s, &plan.live, since, until, gaps)
                            .map_err(read_error)?,
                    );
                    st.windows.push((since, until));
                    st.tokens_of.push(Vec::new());
                    plan.windows.insert((since, until), st.coverage.len() - 1);
                    st.coverage.len() - 1
                }
            };
            st.window_of.push(w);
            st.tokens_of[w].push(i);
            let cov = &st.coverage[w];
            // As `ColumnsReader::read_with` and `plan_in`.
            let (first, last) = (since.div_euclid(HOUR) - 1, (until - 1).div_euclid(HOUR) + 1);
            let days = (since / HOUR / 24 - 1, until / HOUR / 24 + 1);
            let p = match s.id(&t.mint).map_err(read_error)? {
                Some(id) => Some(
                    sealed::TokenPostings::read(&s.db, plan.version, id, days)
                        .map_err(read_error)?,
                ),
                None => None,
            };
            let window = since.div_euclid(HOUR)..=(until - 1).div_euclid(HOUR);
            for hour in first..=last {
                let blocks = p
                    .as_ref()
                    .and_then(|p| p.hours.get(&hour))
                    .filter(|_| s.hours.contains_key(&hour));
                let entry = if let Some(b) = blocks {
                    if !st.rows.contains_key(&hour)
                        && let Some(row) =
                            token_history::thp2::hour_row(&s.db, hour).map_err(read_error)?
                    {
                        st.rows.insert(hour, row);
                        st.seals.insert(
                            hour,
                            crate::derived::content_hash(&s.db, hour).map_err(read_error)?,
                        );
                    }
                    Entry::Sealed(b.iter().copied().collect())
                } else if plan.live.hours.contains(&hour) {
                    Entry::Own
                } else {
                    if window.contains(&hour) && !hour_complete(cov, hour, since, until) {
                        // Its empty batch is made when the hour is reached.
                        st.incomplete.insert(hour);
                    }
                    continue;
                };
                st.hours.entry(hour).or_default().push((i, entry));
            }
            plan.next = i + 1;
        }
        Ok(())
    }

    /// Moves to the next planned hour (`false`: none left): its entries,
    /// with an empty batch for each token without data there whose window
    /// does not cover it fully; its chunks and the next hours' hinted.
    fn many_enter_next(&self, st: &mut State) -> bool {
        let next = match (st.hours.keys().next(), st.incomplete.first()) {
            (Some(&a), Some(&b)) => a.min(b),
            (Some(&a), None) => a,
            (None, Some(&b)) => b,
            (None, None) => return false,
        };
        if let Some(prev) = st.at
            && st.hinted.contains(&prev)
            && let Some(q) = Queue::global()
        {
            // Read: no longer in flight at the disk, nor worth sending.
            q.hints_read_past(st.stream, prev);
        }
        let mut entries = st.hours.remove(&next).unwrap_or_default();
        if st.incomplete.remove(&next) && !st.live.contains(&next) {
            let source = if st.sealed.contains(&next) {
                BatchSource::Sealed
            } else {
                BatchSource::Live
            };
            let has: BTreeSet<usize> = entries.iter().map(|(t, _)| *t).collect();
            let mut empty = Vec::new();
            for (w, &(since, until)) in st.windows.iter().enumerate() {
                let window = since.div_euclid(HOUR)..=(until - 1).div_euclid(HOUR);
                if !window.contains(&next) || hour_complete(&st.coverage[w], next, since, until) {
                    continue;
                }
                empty.extend(
                    st.tokens_of[w]
                        .iter()
                        .filter(|t| !has.contains(t))
                        .map(|&t| (t, Entry::Empty(source))),
                );
            }
            if !empty.is_empty() {
                entries.extend(empty);
                entries.sort_by_key(|(t, _)| *t);
            }
        }
        st.at = Some(next);
        st.current = entries;
        st.pos = 0;
        self.many_hint(st, next);
        true
    }

    /// Readahead of the chunks of `hour` and of the next planned hours,
    /// queued on the read queue's hint thread (its in-flight bound and
    /// fairness), one job per hour.
    fn many_hint(&self, st: &mut State, hour: i64) {
        if Queue::global().is_none() {
            return;
        }
        let mut bytes = 0u64;
        let next: Vec<i64> = std::iter::once(hour)
            .chain(st.hours.range(hour + 1..).map(|(h, _)| *h))
            .take(1 + AHEAD_HOURS)
            .collect();
        for h in next {
            if bytes >= AHEAD_BYTES {
                break;
            }
            if st.hinted.contains(&h) {
                continue;
            }
            let Some(row) = st.rows.get(&h) else {
                continue;
            };
            let Ok(p) = self.derived_hour(&st.conn.store.db, h, row) else {
                continue;
            };
            let entries = if h == hour {
                &st.current
            } else {
                &st.hours[&h]
            };
            let mut ranges: Vec<(u64, u64)> = entries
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
            // `(offset, length)` runs, within the room left.
            let room = AHEAD_BYTES - bytes;
            let mut kept = VecDeque::new();
            let mut sum = 0;
            for (o, e) in runs {
                if sum >= room {
                    break;
                }
                let l = (e - o).min(room - sum);
                sum += l;
                kept.push_back((o, l));
            }
            let work = HintWork::Ranges {
                path: derived::path(&self.derived_dir, &row.name),
                ranges: kept,
            };
            if !token_history::pread::will_need_later(st.stream, h, work) {
                break;
            }
            st.hinted.insert(h);
            bytes += sum;
        }
    }

    /// Reads the entries of the current `hour` from `st.pos` (one group of
    /// sealed entries, or own reads up to the work left, or one empty
    /// batch) into the queue; the position after them.
    fn many_step(
        &self,
        req: &ManyRequest,
        st: &mut State,
        hour: i64,
        work: &mut usize,
    ) -> Result<usize, ReadError> {
        let pos = st.pos;
        let (token, entry) = &st.current[pos];
        let token = *token;
        match entry {
            Entry::Own => {
                *work += 1;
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
        *work += 1;
        // The hour as planned: another revision since (sealed again) is
        // read by each token's own read.
        let planned = st.rows.get(&hour);
        let now = token_history::thp2::hour_row(&st.conn.store.db, hour).map_err(read_error)?;
        let seal = st.seals.get(&hour).copied();
        let part = match (planned, &now) {
            (Some(planned), Some(now)) if planned == now => Some(
                self.derived_hour(&st.conn.store.db, hour, planned)
                    .inspect_err(|u| derived::report(&planned.name, u)),
            ),
            _ => None,
        }
        // The file's seal is today's: it must be the plan's too.
        .filter(|p| p.as_ref().is_ok_and(|p| Some(p.meta.seal) == seal));
        let (row, p) = match (now, part) {
            (Some(row), Some(Ok(p))) => (row, p),
            _ => {
                // One token's own read (the next ones in the next steps).
                if let Some(b) = self.own_hour(req, token, hour)? {
                    st.queue.push_back(ManyBatch { token, batch: b });
                }
                return Ok(pos + 1);
            }
        };
        // A group: the sealed entries from `pos`, within the group's trades.
        let entries = &st.current;
        let mut end = pos;
        let mut sum = 0u64;
        while end < entries.len() {
            let Entry::Sealed(blocks) = &entries[end].1 else {
                break;
            };
            let n: u64 = blocks
                .iter()
                .filter_map(|&b| p.chunk_of(b).and_then(|i| p.chunk_loc(i)))
                .map(|(_, _, n)| n as u64)
                .sum();
            if end > pos && sum + n > self.many_group_trades {
                break;
            }
            sum += n;
            end += 1;
        }
        let group: Vec<usize> = (pos..end).collect();
        let scans = match self.group_scans(req, st, &p, &group) {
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
            let token = st.current[k].0;
            let r = req.request(token, None);
            let t = target(&r);
            let scan = match scan {
                Some(s) if same => s,
                _ => {
                    // Own reads count as work: past the call's share, the
                    // next tokens are taken up in the next step (the call
                    // returns, its stop checked between steps).
                    *work += 1;
                    if let Some(b) = self.own_hour(req, token, hour)? {
                        st.queue.push_back(ManyBatch { token, batch: b });
                    }
                    if *work >= STEP_READS {
                        return Ok(k + 1);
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

    /// The trades of each entry `group` of the current hour from file `p`, each chunk
    /// read and decoded once. `None` for a token the file cannot answer
    /// exactly (`slim::Acc::finish`).
    fn group_scans(
        &self,
        req: &ManyRequest,
        st: &State,
        p: &derived::Partial,
        group: &[usize],
    ) -> anyhow::Result<Vec<Option<slim::Slim>>> {
        use anyhow::Context;
        let entries = &st.current;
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
                .map(|(j, &(i, _))| p.decode(i, raw.get(j), false))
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

    /// Token `token`'s batch of `hour`, from its own read of that hour
    /// alone (none when it has nothing there).
    fn own_hour(
        &self,
        req: &ManyRequest,
        token: usize,
        hour: i64,
    ) -> Result<Option<HourBatch>, ReadError> {
        let r = req.request(token, Some(hour - 1));
        let far = std::time::Instant::now() + std::time::Duration::from_secs(86_400);
        let o = self.read_bounded(&r, Some((1, far)), None)?;
        Ok(o.batch.filter(|b| b.hour == hour))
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
        quote_price_sol: r.columns.is_some_and(|m| m & column::QUOTE_PRICE_SOL != 0),
        token_owner: r.columns.is_some_and(|m| m & column::TOKEN_OWNER != 0),
    }
}
