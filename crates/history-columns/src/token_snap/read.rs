//! Reading snapshots: the rows of tokens created in a window, of given
//! mints, or of a creator's tokens, at some ages, and their latest state.
//!
//! Hours served: the store's hours from the first while the manifest
//! matches them (see [`super::file`]) and each hour's `order.t2` is the one
//! its file was built with, up to the first hour whose file is missing, of
//! another generation or of another revision (a rebuild in progress, or
//! derived files removed before the index changed). The answer says until
//! when (`coverage.snapshotsUntilMs`, the end of the last hour served) and
//! is `complete: false` when an hour is not served. Rows of the open hour
//! and of hours not built yet are not given: a token's later ages appear
//! once their hours are built.
//!
//! Bounds (`funrun_proto::snapshots`): [`MAX_ROWS`] rows, counted as they
//! are produced (with `latest` or `carry`, every token followed counts as
//! one); [`MAX_WORK_BYTES`] decompressed; [`Control::cancelled`] checked at
//! each chunk. Rows are held compactly (~0.22 KB) until the columns are
//! built (~0.6 KB a row).
use super::build::{OrderCheck, StoreHour, order_check, prefix_entries, store_hours};
use super::file::{Manifest, SnapFile, TokRows};
use super::{F, HOUR, NF, age_index, age_ms, un_age};
use crate::compute::hour::{FxMap, FxSet, Key};
use crate::flat::decimal_f64;
use anyhow::Result;
use funrun_proto::compute::{Column, ComputeResult, Stats};
use funrun_proto::snapshots::{Control, KEYS, MAX_ROWS, MAX_WORK_BYTES, MEASURES, codes};
use serde_json::json;
use std::collections::BTreeSet;
use std::path::Path;

/// Which tokens a read wants.
pub(crate) enum Want {
    /// Created in `[since, until)`.
    Window(i64, i64),
    /// These mints. Each one's creation is found in the snapshot files
    /// themselves (near its hint first, then in every hour), so a creation
    /// time read elsewhere that differs, or none (`token_info` gives none
    /// when the mint's first row is not its `create`), never loses it.
    Points(FxMap<Key, Hint>),
}

/// What is known of a mint asked.
pub(crate) struct Hint {
    /// Its creation time as another read gives it (`token_info`, a wallet's
    /// `create` row): where it is looked for first.
    pub time: Option<i64>,
    /// The creator to show (a creator query); else the creation's signer.
    pub creator: Option<String>,
}

/// Why a read stopped before its answer.
#[derive(Debug)]
pub enum Stop {
    TooMany,
    Work,
    Cancelled,
    ReadBudget,
}
impl Stop {
    fn code(&self) -> &'static str {
        match self {
            Stop::TooMany => codes::RESULT_LIMIT,
            Stop::Work => codes::WORK_LIMIT,
            Stop::Cancelled => codes::CANCELLED,
            Stop::ReadBudget => codes::READ_LIMIT,
        }
    }
    fn message(&self) -> String {
        match self {
            Stop::TooMany => format!(
                "The answer has more than {MAX_ROWS} rows (with latest or carry, each token followed counts as one): narrow the window or ask fewer ages"
            ),
            Stop::Work => format!(
                "This query decompresses more than {MAX_WORK_BYTES} bytes of snapshots: narrow the window or ask fewer ages"
            ),
            Stop::Cancelled => "The snapshots read was stopped".into(),
            Stop::ReadBudget => "The creator's wallet read went over the read budget".into(),
        }
    }
}
impl std::fmt::Display for Stop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())
    }
}
impl std::error::Error for Stop {}

thread_local! {
    /// Lower limits for tests: rows, decompressed bytes.
    static LIMITS: std::cell::Cell<Option<(usize, u64)>> = const { std::cell::Cell::new(None) };
    /// Bytes the last read of this thread decompressed.
    static LAST_WORK: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Test knobs: the limits of the reads of this thread (`None`: the real
/// ones), and what the last one decompressed.
#[doc(hidden)]
pub fn test_limits(l: Option<(usize, u64)>) {
    LIMITS.with(|c| c.set(l));
}
#[doc(hidden)]
pub fn test_last_work() -> u64 {
    LAST_WORK.with(|c| c.get())
}
fn max_rows() -> usize {
    LIMITS.with(|c| c.get()).map_or(MAX_ROWS, |l| l.0)
}
fn max_work() -> u64 {
    LIMITS.with(|c| c.get()).map_or(MAX_WORK_BYTES, |l| l.1)
}

/// No quote (a token without trade).
const NO_QUOTE: u32 = u32::MAX;
/// The age of a latest row.
const LATEST: u32 = u32::MAX;

/// A token of the answer.
struct Tok {
    mint: Key,
    created: i64,
    /// File hour of its creation, when seen.
    hour: Option<i64>,
    creator: Option<String>,
    creator_seen: bool,
    /// Its last end-of-hour row (with `latest` or `carry`).
    last: Option<Box<Row>>,
}

/// One output row: its token, age ([`LATEST`] for the latest state).
struct Row {
    tok: u32,
    age: u32,
    created: i64,
    carried: bool,
    quote: u32,
    quote_decimals: u8,
    token_decimals: u8,
    row: [u64; NF],
}

/// The state of a read.
struct Reader<'a> {
    dir: &'a Path,
    hours: &'a [StoreHour],
    gens: Vec<u64>,
    /// Hours served (a prefix of `hours`), lowered when a file is not there.
    served: usize,
    work: u64,
    control: &'a Control<'a>,
    toks: Vec<Tok>,
    tok_of: FxMap<Key, u32>,
    quotes: Vec<Key>,
    quote_of: FxMap<Key, u32>,
    out: Vec<Row>,
    /// Tokens followed count as rows (`latest` or `carry`).
    follow: bool,
    files: u64,
    chunks: u64,
    bytes: u64,
}

impl Drop for Reader<'_> {
    fn drop(&mut self) {
        LAST_WORK.with(|c| c.set(self.work));
    }
}

impl Reader<'_> {
    /// Hour `i`'s file, if it is the one built for the manifest; else the
    /// hours served stop before it.
    fn open(&mut self, i: usize) -> Result<Option<SnapFile>> {
        if i >= self.served {
            return Ok(None);
        }
        let h = &self.hours[i];
        let f = SnapFile::open(&super::file::path(self.dir, &h.name))?
            .filter(|f| f.source.generation == self.gens[i] && f.source.revision == h.revision);
        if f.is_none() {
            self.served = i;
        }
        Ok(f)
    }

    /// Counts `n` bytes decompressed.
    fn charge(&mut self, n: usize) -> Result<()> {
        self.work += n as u64;
        if self.work > max_work() {
            return Err(Stop::Work.into());
        }
        if (self.control.cancelled)() {
            return Err(Stop::Cancelled.into());
        }
        Ok(())
    }

    fn check_rows(&self) -> Result<()> {
        let n = self.out.len() + if self.follow { self.toks.len() } else { 0 };
        if n > max_rows() {
            return Err(Stop::TooMany.into());
        }
        Ok(())
    }

    fn tok(&mut self, mint: &Key, created: i64) -> Result<u32> {
        if let Some(&i) = self.tok_of.get(mint) {
            return Ok(i);
        }
        let i = self.toks.len() as u32;
        self.toks.push(Tok {
            mint: mint.clone(),
            created,
            hour: None,
            creator: None,
            creator_seen: false,
            last: None,
        });
        self.tok_of.insert(mint.clone(), i);
        self.check_rows()?;
        Ok(i)
    }

    fn quote(&mut self, q: &Option<Key>) -> u32 {
        let Some(q) = q else {
            return NO_QUOTE;
        };
        if let Some(&i) = self.quote_of.get(q) {
            return i;
        }
        let i = self.quotes.len() as u32;
        self.quotes.push(q.clone());
        self.quote_of.insert(q.clone(), i);
        i
    }

    /// The creations of the mints of `p`: in the hours around their hint,
    /// then (any not found) in every hour served.
    fn resolve(&mut self, p: &FxMap<Key, Hint>) -> Result<()> {
        let mut todo: FxMap<&Key, &Hint> = p.iter().collect();
        let near: BTreeSet<usize> = (0..self.served)
            .filter(|&i| {
                let h = self.hours[i].hour;
                todo.values()
                    .any(|x| x.time.is_some_and(|t| (t.div_euclid(HOUR) - h).abs() <= 1))
            })
            .collect();
        let rest: Vec<usize> = (0..self.served).filter(|i| !near.contains(i)).collect();
        for list in [near.into_iter().collect::<Vec<_>>(), rest] {
            for i in list {
                if todo.is_empty() {
                    return Ok(());
                }
                let Some(f) = self.open(i)? else {
                    break;
                };
                let (cr, n) = f.creations_sized()?;
                self.charge(n)?;
                for c in cr {
                    if let Some(hint) = todo.remove(&c.mint) {
                        let t = self.tok(&c.mint, c.created)?;
                        let t = &mut self.toks[t as usize];
                        t.hour = Some(self.hours[i].hour);
                        t.creator = hint.creator.clone().or(c.creator.map(|k| k.text()));
                        t.creator_seen = true;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Reads the rows `want` asks, at `ages` (ms; `None`: every age), and each
/// token's latest state with `latest`. With `carry`, an age a token did not
/// live to (its last trade before it) gets its last state, once the age is
/// an hour before the end of the hours served: a trade is filed at most
/// one hour after the hour of its time (the token reads' rule, see
/// `ColumnsReader::read_with`), so no later file holds a trade before it.
pub(crate) fn read(
    dir: &Path,
    db: &rusqlite::Connection,
    want: &Want,
    ages: Option<&[i64]>,
    latest: bool,
    carry: bool,
    control: &Control<'_>,
) -> Result<ComputeResult> {
    let t0 = std::time::Instant::now();
    let cpu0 = crate::compute::thread_cpu_ns();
    let hours = store_hours(db)?;
    let man = Manifest::read(dir).unwrap_or_default();
    let entries = prefix_entries(&hours, &man);
    // Hours whose `order.t2` is no longer the one built with are not
    // served, nor any later one (built on the state after them).
    let mut served = entries.len();
    for (i, e) in entries.iter().enumerate() {
        if matches!(order_check(dir, &hours[i], e), OrderCheck::Changed) {
            served = i;
            break;
        }
    }
    let ages: Option<BTreeSet<u32>> =
        ages.map(|a| a.iter().filter_map(|&m| age_index(m)).collect());
    let mut r = Reader {
        dir,
        hours: &hours,
        gens: entries.iter().map(|e| e.generation).collect(),
        served,
        work: 0,
        control,
        toks: Vec::new(),
        tok_of: FxMap::default(),
        quotes: Vec::new(),
        quote_of: FxMap::default(),
        out: Vec::new(),
        follow: latest || carry,
        files: 0,
        chunks: 0,
        bytes: 0,
    };
    if let Want::Points(p) = want {
        r.resolve(p)?;
    }
    let (lo, hi) = match want {
        Want::Window(s, e) => (*s, *e - 1),
        Want::Points(_) => (
            r.toks.iter().map(|t| t.created).min().unwrap_or(i64::MAX),
            r.toks.iter().map(|t| t.created).max().unwrap_or(i64::MIN),
        ),
    };
    let mut points: Vec<i64> = match want {
        Want::Points(_) => r.toks.iter().map(|t| t.created).collect(),
        Want::Window(..) => Vec::new(),
    };
    points.sort_unstable();
    let window = |c: i64| match want {
        Want::Window(s, e) => (*s..*e).contains(&c),
        Want::Points(_) => false,
    };
    let first_hour = lo.div_euclid(HOUR) - 1;
    let creations_until = hi.div_euclid(HOUR) + 1;
    let mut i = 0;
    while lo <= hi && i < r.served {
        let h = &hours[i];
        if h.hour < first_hour {
            i += 1;
            continue;
        }
        let Some(f) = r.open(i)? else {
            break;
        };
        r.files += 1;
        // Creations (and creators) of the window's hours: every token
        // created there is followed (`latest`, `carry`).
        if r.follow && matches!(want, Want::Window(..)) && h.hour <= creations_until {
            let (cr, n) = f.creations_sized()?;
            r.charge(n)?;
            for c in cr {
                if window(c.created) {
                    let t = r.tok(&c.mint, c.created)?;
                    let t = &mut r.toks[t as usize];
                    if !t.creator_seen {
                        t.hour = Some(h.hour);
                        t.creator = c.creator.map(|k| k.text());
                        t.creator_seen = true;
                    }
                }
            }
        }
        for (ci, c) in f.table.iter().enumerate() {
            if c.created_max < lo || c.created_min > hi {
                continue;
            }
            if !points.is_empty() {
                let j = points.partition_point(|&p| p < c.created_min);
                if points.get(j).is_none_or(|&p| p > c.created_max) {
                    continue;
                }
            }
            let ages_hit = c.age_min <= c.age_max
                && ages
                    .as_ref()
                    .is_none_or(|a| a.range(c.age_min..=c.age_max).next().is_some());
            if !(ages_hit || r.follow && c.has_end) {
                continue;
            }
            r.chunks += 1;
            r.bytes += c.len as u64;
            let (toks, n) = f.chunk_sized(ci)?;
            r.charge(n)?;
            for t in toks {
                rows_of(&mut r, want, &window, &ages, t)?;
            }
        }
        i += 1;
    }
    let served = r.served;
    let last_hour = served.checked_sub(1).map(|i| hours[i].hour);
    let until = last_hour.map(|h| (h + 1) * HOUR);
    // Creators of the window's tokens not followed (read again: only the
    // tokens of the answer are kept).
    if matches!(want, Want::Window(..)) && !r.follow && !r.toks.is_empty() {
        for (i, h) in hours.iter().enumerate().take(served) {
            if h.hour < first_hour || h.hour > creations_until {
                continue;
            }
            let Some(f) = r.open(i)? else {
                break;
            };
            let (cr, n) = f.creations_sized()?;
            r.charge(n)?;
            for c in cr {
                if window(c.created)
                    && let Some(&t) = r.tok_of.get(&c.mint)
                {
                    let t = &mut r.toks[t as usize];
                    if !t.creator_seen {
                        t.creator = c.creator.map(|k| k.text());
                        t.creator_seen = true;
                    }
                }
            }
        }
    }
    if r.follow {
        // Tokens created without any trade yet: their state is empty.
        for (ti, t) in r.toks.iter_mut().enumerate() {
            let built = t.hour.is_some_and(|c| last_hour.is_some_and(|l| l >= c));
            if t.last.is_none() && built {
                t.last = Some(Box::new(Row {
                    tok: ti as u32,
                    age: LATEST,
                    created: t.created,
                    carried: false,
                    quote: NO_QUOTE,
                    quote_decimals: 0,
                    token_decimals: 0,
                    row: [0; NF],
                }));
            }
        }
    }
    if carry && let (Some(a), Some(until)) = (&ages, until) {
        let have: FxSet<(u32, u32)> = r.out.iter().map(|o| (o.tok, o.age)).collect();
        let mut more = Vec::new();
        for (ti, t) in r.toks.iter().enumerate() {
            let Some(l) = &t.last else { continue };
            let lived = un_age(l.row[F::LAST_AGE]).unwrap_or(i64::MIN);
            for &k in a {
                let age = age_ms(k);
                if age > lived && l.created + age + HOUR <= until && !have.contains(&(ti as u32, k))
                {
                    more.push(Row {
                        age: k,
                        carried: true,
                        ..**l
                    });
                }
            }
            if r.out.len() + more.len() + r.toks.len() > max_rows() {
                return Err(Stop::TooMany.into());
            }
        }
        r.out.extend(more);
    }
    let (mut toks, quotes, mut out) = (
        std::mem::take(&mut r.toks),
        std::mem::take(&mut r.quotes),
        std::mem::take(&mut r.out),
    );
    let (files, chunks, bytes) = (r.files, r.chunks, r.bytes);
    drop(r);
    if latest {
        for t in &mut toks {
            if let Some(l) = t.last.take() {
                out.push(*l);
            }
        }
    }
    if out.len() > max_rows() {
        return Err(Stop::TooMany.into());
    }
    out.sort_unstable_by(|a, b| {
        (a.created, &toks[a.tok as usize].mint, a.age).cmp(&(
            b.created,
            &toks[b.tok as usize].mint,
            b.age,
        ))
    });
    let columns = columns(&out, &toks, &quotes);
    let n = out.len();
    drop(out);
    let sealed = hours.last().map(|h| (h.hour + 1) * HOUR);
    let complete = served == hours.len()
        && match want {
            Want::Window(_, e) => until.is_some_and(|u| *e <= u),
            Want::Points(_) => true,
        };
    let cpu = crate::compute::thread_cpu_ns() - cpu0;
    Ok(ComputeResult {
        length: n,
        keys: KEYS.iter().map(|s| s.to_string()).collect(),
        measures: MEASURES.iter().map(|s| s.to_string()).collect(),
        columns,
        coverage: json!({
            "snapshotsUntilMs": until,
            "sealedUntilMs": sealed,
            "hoursPending": hours.len() - served,
            "firstHourMs": hours.first().map(|h| h.hour * HOUR),
        }),
        complete,
        skipped: 0,
        stats: Stats {
            hours: files,
            derived_hours: chunks,
            sealed_hours: 0,
            open_hours: 0,
            passes: 1,
            trades: bytes,
            groups: n as u64,
            cpu_ms: cpu as f64 / 1e6,
            wall_ms: t0.elapsed().as_secs_f64() * 1e3,
        },
    })
}

/// One token's rows of a chunk into the answer.
fn rows_of(
    r: &mut Reader<'_>,
    want: &Want,
    window: &dyn Fn(i64) -> bool,
    ages: &Option<BTreeSet<u32>>,
    t: TokRows,
) -> Result<()> {
    let wanted = match want {
        Want::Window(..) => window(t.created),
        Want::Points(_) => r.tok_of.contains_key(&t.mint),
    };
    if !wanted {
        return Ok(());
    }
    let quote = r.quote(&t.quote);
    let mut ti = None;
    for row in &t.rows {
        let mk = |tok: u32, age: u32| Row {
            tok,
            age,
            created: t.created,
            carried: false,
            quote,
            quote_decimals: t.quote_decimals,
            token_decimals: t.token_decimals,
            row: *row,
        };
        if row[F::KIND] == 0 {
            if r.follow {
                let i = match ti {
                    Some(i) => i,
                    None => *ti.insert(r.tok(&t.mint, t.created)?),
                };
                r.toks[i as usize].last = Some(Box::new(mk(i, LATEST)));
            }
            continue;
        }
        let first = (row[F::KIND] - 1) as u32;
        for k in first..=first + row[F::SPAN] as u32 {
            if ages.as_ref().is_none_or(|a| a.contains(&k)) {
                let i = match ti {
                    Some(i) => i,
                    None => *ti.insert(r.tok(&t.mint, t.created)?),
                };
                r.out.push(mk(i, k));
                r.check_rows()?;
            }
        }
    }
    Ok(())
}

/// The answer's columns, in the order of `KEYS` then `MEASURES`.
fn columns(out: &[Row], toks: &[Tok], quotes: &[Key]) -> Vec<(String, Column)> {
    let n = out.len();
    let mut text: Vec<Vec<Option<String>>> = (0..4).map(|_| Vec::with_capacity(n)).collect();
    // Each column at its final size (no growth beyond).
    let mut num: FxMap<&'static str, Vec<f64>> = FxMap::default();
    let mut int: FxMap<&'static str, Vec<Option<u64>>> = FxMap::default();
    let nan = f64::NAN;
    for o in out {
        let t = &toks[o.tok as usize];
        let age = (o.age != LATEST).then_some(o.age);
        let quote = quotes.get(o.quote as usize);
        let r = &o.row;
        let c = o.created as f64;
        let at = |u: u64| un_age(u).map_or(nan, |a| (o.created + a) as f64);
        let (qd, td) = (o.quote_decimals as u32, o.token_decimals as u32);
        let q = |raw: u64| decimal_f64(raw as i128, qd);
        let tk = |raw: u64| decimal_f64(raw as i128, td);
        let price = |qr: u64, tr: u64| if tr == 0 { nan } else { q(qr) / tk(tr) };
        text[0].push(Some(t.mint.text()));
        text[1].push(Some(
            match (age, o.carried) {
                (None, _) => "latest",
                (Some(_), false) => "age",
                (Some(_), true) => "final",
            }
            .into(),
        ));
        text[2].push(t.creator.clone());
        text[3].push(quote.map(Key::text));
        let mut put = |k: &'static str, v: f64| {
            num.entry(k)
                .or_insert_with(|| Vec::with_capacity(n))
                .push(v)
        };
        put("ageMs", age.map_or(nan, |k| age_ms(k) as f64));
        put("createdMs", c);
        put(
            "quoteDecimals",
            if quote.is_some() { qd as f64 } else { nan },
        );
        put(
            "tokenDecimals",
            if quote.is_some() { td as f64 } else { nan },
        );
        let last_trade = at(r[F::LAST_AGE]);
        put(
            "asOfMs",
            match age {
                Some(k) => c + age_ms(k) as f64,
                None if last_trade.is_nan() => c,
                None => last_trade,
            },
        );
        put("lastTradeMs", last_trade);
        put("buys", r[F::BUYS] as f64);
        put("sells", r[F::SELLS] as f64);
        put("buyers", r[F::BUYERS] as f64);
        put("sellers", r[F::SELLERS] as f64);
        put("holders", r[F::HOLDERS] as f64);
        put("buyVolume", q(r[F::BUY_QUOTE]));
        put("sellVolume", q(r[F::SELL_QUOTE]));
        put("lastPrice", price(r[F::LAST_QUOTE], r[F::LAST_TOKEN]));
        let ath_at = at(r[F::ATH_AGE]);
        put(
            "athPrice",
            if ath_at.is_nan() {
                nan
            } else {
                price(r[F::ATH_QUOTE], r[F::ATH_TOKEN])
            },
        );
        put("athMs", ath_at);
        put("top1Share", tk(r[F::TOP1]) / 1e9);
        put("top10Share", tk(r[F::TOP10]) / 1e9);
        let (b, s) = (r[F::CREATOR_BOUGHT], r[F::CREATOR_SOLD]);
        put(
            "creatorSoldShare",
            if b == 0 { nan } else { s as f64 / b as f64 },
        );
        put("creatorFirstSellMs", at(r[F::CREATOR_FIRST_SELL]));
        put("migratedMs", at(r[F::MIGRATED]));
        put("curveEndMs", at(r[F::CURVE_END]));
        put("otherQuoteTrades", r[F::OTHER_QUOTE] as f64);
        put("skipped", r[F::SKIPPED] as f64);
        put("flags", r[F::FLAGS] as f64);
        let mut puti = |k: &'static str, v: u64| {
            int.entry(k)
                .or_insert_with(|| Vec::with_capacity(n))
                .push(Some(v))
        };
        puti("buyQuoteRaw", r[F::BUY_QUOTE]);
        puti("sellQuoteRaw", r[F::SELL_QUOTE]);
        puti("top1Raw", r[F::TOP1]);
        puti("top10Raw", r[F::TOP10]);
        puti("creatorBoughtRaw", b);
        puti("creatorSoldRaw", s);
    }
    let mut text = text.into_iter();
    let mut take_text = [
        ("token", text.next()),
        ("kind", text.next()),
        ("creator", text.next()),
        ("quoteMint", text.next()),
    ];
    let mut cols = Vec::new();
    for name in KEYS.iter().chain(MEASURES.iter()) {
        let col = if let Some(t) = take_text.iter_mut().find(|(n, _)| n == name) {
            Column::Text(t.1.take().unwrap())
        } else if let Some(v) = int.remove(name) {
            Column::Int(v)
        } else {
            Column::F64(num.remove(name).unwrap_or_default())
        };
        cols.push((name.to_string(), col));
    }
    cols
}

fn read_error(e: anyhow::Error) -> funrun_proto::columns::ReadError {
    if let Some(s) = e.downcast_ref::<Stop>() {
        return funrun_proto::columns::ReadError {
            code: s.code().into(),
            message: s.message(),
            retry_after_ms: None,
        };
    }
    crate::read_error(e)
}

/// The tokens a wallet created (signer of their first `create` row) in
/// `[since, until)`, with their creation time: a wallet read with events,
/// as `ctx.data.walletTrades` gives them, each batch counted by
/// `control.read`, stopped by `control.cancelled`.
fn creations_of(
    reader: &crate::ColumnsReader,
    wallet: &str,
    since: i64,
    until: i64,
    control: &Control<'_>,
) -> Result<FxMap<Key, Hint>, funrun_proto::columns::ReadError> {
    use funrun_proto::columns::{
        HistoryReader, ReadRequest, Scope, SideFilter, market_flags as mf,
    };
    const WINDOW: i64 = 30 * 24 * HOUR;
    let stop = |s: Stop| read_error(s.into());
    let mut out: FxMap<Key, Hint> = FxMap::default();
    let mut w = since.max(0);
    while w < until {
        let end = (w + WINDOW).min(until);
        let mut after = None;
        loop {
            if (control.cancelled)() {
                return Err(stop(Stop::Cancelled));
            }
            let r = ReadRequest {
                scope: Scope::Wallet(wallet.into()),
                since_ms: w,
                until_ms: end,
                side: SideFilter::Any,
                with_signatures: false,
                allow_partial: true,
                after_hour: after,
                with_market: true,
                with_events: true,
                with_order: false,
                with_tx: false,
                columns: None,
                market_columns_listed: false,
            };
            let Some(b) = reader.read_hour(&r)? else {
                break;
            };
            if !(control.read)(&b) {
                return Err(stop(Stop::ReadBudget));
            }
            after = Some(b.hour);
            let Some(mk) = b.market.as_ref() else {
                continue;
            };
            for i in 0..b.len {
                if b.side[i] == 2
                    && mk.event[i] == mf::EVENT_CREATE
                    && mk.signer[i] >= 0
                    && b.addresses[mk.signer[i] as usize] == wallet
                {
                    let m = Key::of(&b.addresses[b.mint[i] as usize]);
                    out.entry(m).or_insert(Hint {
                        time: Some(b.time_ms[i] as i64),
                        creator: Some(wallet.to_string()),
                    });
                }
            }
        }
        w = end;
    }
    Ok(out)
}

/// A read of `mints`, each with the creation time given as its hint
/// (tests: a hint that differs from the files').
#[doc(hidden)]
pub fn test_read_points(
    dir: &Path,
    mints: &[(&str, Option<i64>)],
    ages: Option<&[i64]>,
    latest: bool,
) -> Result<ComputeResult> {
    let store = token_history::thp2::Store::open(dir)?;
    let p = mints
        .iter()
        .map(|(m, t)| {
            (
                Key::of(m),
                Hint {
                    time: *t,
                    creator: None,
                },
            )
        })
        .collect();
    Control::free(|c| read(dir, &store.db, &Want::Points(p), ages, latest, false, c))
}

/// `ctx.data.tokenSnapshots` / `creatorHistory` over a store.
pub(crate) fn answer(
    reader: &crate::ColumnsReader,
    dir: &Path,
    q: &funrun_proto::snapshots::Query,
    control: &Control<'_>,
) -> Result<ComputeResult, funrun_proto::columns::ReadError> {
    use funrun_proto::snapshots::Tokens;
    let mut store = token_history::thp2::Store::open(dir).map_err(crate::read_error)?;
    let want = match &q.tokens {
        Tokens::Created { since, until } => Want::Window(*since, *until),
        Tokens::Mints(mints) => {
            // Each mint's creation as its info gives it (its first line in
            // the retained hours): where its snapshots are looked for first.
            let mut p: FxMap<Key, Hint> = FxMap::default();
            for m in mints {
                if (control.cancelled)() {
                    return Err(read_error(Stop::Cancelled.into()));
                }
                let info = token_history::serve::query::token_info(&mut store, m)
                    .map_err(crate::read_error)?;
                p.insert(
                    Key::of(m),
                    Hint {
                        time: info["creation"]["timeMs"].as_i64(),
                        creator: None,
                    },
                );
            }
            Want::Points(p)
        }
        Tokens::Creator {
            wallet,
            since,
            until,
        } => {
            // From the first stored hour (the retention) at the earliest.
            let first: Option<i64> = store
                .db
                .query_row("SELECT MIN(hour) FROM hours", [], |r| r.get(0))
                .map_err(|e| crate::read_error(e.into()))?;
            let from = first.map_or(*until, |h| (*since).max((h - 1) * HOUR));
            Want::Points(creations_of(reader, wallet, from, *until, control)?)
        }
    };
    read(
        dir,
        &store.db,
        &want,
        q.ages.as_deref(),
        q.latest,
        q.carry,
        control,
    )
    .map_err(read_error)
}
