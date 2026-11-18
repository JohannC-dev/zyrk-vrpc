//! Reading snapshots: the rows of tokens created in a window, of given
//! mints, or of a creator's tokens, at some ages, and their latest state.
//!
//! Only files of the valid prefix of the store are read (the manifest
//! matches every stored hour up to them, see [`super::file`]); the answer
//! says until when (`coverage.snapshotsUntilMs`). Rows of the open hour and
//! of hours not built yet are not given: a token's later ages appear once
//! their hours are built.
use super::build::{store_hours, valid_prefix};
use super::file::{Manifest, SnapFile, TokRows};
use super::{F, HOUR, NF, age_index, age_ms, un_age};
use crate::compute::hour::{FxMap, Key};
use crate::flat::decimal_f64;
use anyhow::Result;
use funrun_proto::compute::{Column, ComputeResult, Stats};
use funrun_proto::snapshots::{KEYS, MAX_ROWS, MEASURES, codes};
use serde_json::json;
use std::collections::BTreeSet;
use std::path::Path;

/// Which tokens a read wants.
pub(crate) enum Want {
    /// Created in `[since, until)`.
    Window(i64, i64),
    /// These mints, created at these times (by these creators).
    Points(FxMap<Key, (i64, Option<String>)>),
}

/// One output row before columns.
struct Out {
    mint: Key,
    created: i64,
    /// Age index, `None` for the latest state.
    age: Option<u32>,
    /// An age the token did not live to: its last state, carried.
    carried: bool,
    quote: Option<Key>,
    quote_decimals: u8,
    token_decimals: u8,
    row: [u64; NF],
}

/// The error of a result too large.
#[derive(Debug)]
pub struct TooMany;
impl std::fmt::Display for TooMany {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: the answer has more than {MAX_ROWS} rows: narrow the window or ask fewer ages",
            codes::RESULT_LIMIT
        )
    }
}
impl std::error::Error for TooMany {}

/// Reads the rows `want` asks, at `ages` (ms; `None`: every age), and each
/// token's latest state with `latest`. With `carry`, an age a token did not
/// live to (its last trade before it) gets its last state, once the age is
/// an hour before the end of the files (no later trade can count there).
pub(crate) fn read(
    dir: &Path,
    db: &rusqlite::Connection,
    want: &Want,
    ages: Option<&[i64]>,
    latest: bool,
    carry: bool,
) -> Result<ComputeResult> {
    let t0 = std::time::Instant::now();
    let cpu0 = crate::compute::thread_cpu_ns();
    let hours = store_hours(db)?;
    let man = Manifest::read(dir).unwrap_or_default();
    let valid = valid_prefix(dir, &hours, &man, false);
    let gens: FxMap<i64, u64> = man.entries.iter().map(|e| (e.hour, e.generation)).collect();
    let ages: Option<BTreeSet<u32>> =
        ages.map(|a| a.iter().filter_map(|&m| age_index(m)).collect());
    let (lo, hi) = match want {
        Want::Window(s, e) => (*s, *e - 1),
        Want::Points(p) => (
            p.values().map(|v| v.0).min().unwrap_or(i64::MAX),
            p.values().map(|v| v.0).max().unwrap_or(i64::MIN),
        ),
    };
    let points: Vec<i64> = match want {
        Want::Points(p) => {
            let mut v: Vec<i64> = p.values().map(|v| v.0).collect();
            v.sort_unstable();
            v
        }
        Want::Window(..) => Vec::new(),
    };
    let first_hour = lo.div_euclid(HOUR) - 1;
    let mut out: Vec<Out> = Vec::new();
    let mut last: FxMap<Key, Out> = FxMap::default();
    let mut creators: FxMap<Key, Option<Key>> = FxMap::default();
    let mut created_of: FxMap<Key, (i64, i64)> = FxMap::default();
    let (mut files, mut chunks, mut bytes) = (0u64, 0u64, 0u64);
    let wanted = |t: &TokRows| match want {
        Want::Window(s, e) => (*s..*e).contains(&t.created),
        Want::Points(p) => p.contains_key(&t.mint),
    };
    if lo <= hi {
        for h in &hours[..valid] {
            if h.hour < first_hour {
                continue;
            }
            let Some(f) = SnapFile::open(&super::file::path(dir, &h.name))? else {
                continue;
            };
            if Some(&f.source.generation) != gens.get(&h.hour) || f.source.revision != h.revision {
                continue;
            }
            files += 1;
            // Creations (and creators) of the window's hours.
            if h.hour <= hi.div_euclid(HOUR) + 1 {
                for c in f.creations()? {
                    let keep = match want {
                        Want::Window(s, e) => (*s..*e).contains(&c.created),
                        Want::Points(p) => p.contains_key(&c.mint),
                    };
                    if keep {
                        created_of
                            .entry(c.mint.clone())
                            .or_insert((c.created, h.hour));
                        creators.entry(c.mint).or_insert(c.creator);
                    }
                }
            }
            for (i, c) in f.table.iter().enumerate() {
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
                if !ages_hit && !((latest || carry) && c.has_end) {
                    continue;
                }
                chunks += 1;
                bytes += c.len as u64;
                for t in f.chunk(i)? {
                    if !wanted(&t) {
                        continue;
                    }
                    for r in &t.rows {
                        let mk = |age: Option<u32>| Out {
                            mint: t.mint.clone(),
                            created: t.created,
                            age,
                            carried: false,
                            quote: t.quote.clone(),
                            quote_decimals: t.quote_decimals,
                            token_decimals: t.token_decimals,
                            row: *r,
                        };
                        if r[F::KIND] == 0 {
                            if latest || carry {
                                last.insert(t.mint.clone(), mk(None));
                            }
                            continue;
                        }
                        let first = (r[F::KIND] - 1) as u32;
                        for k in first..=first + r[F::SPAN] as u32 {
                            if ages.as_ref().is_none_or(|a| a.contains(&k)) {
                                out.push(mk(Some(k)));
                                if out.len() > MAX_ROWS {
                                    return Err(TooMany.into());
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    let until = hours[..valid].last().map(|h| (h.hour + 1) * HOUR);
    if latest || carry {
        // Tokens created without any trade yet: their state is empty.
        let known: Vec<(Key, i64)> = match want {
            Want::Window(..) => created_of.iter().map(|(k, v)| (k.clone(), v.0)).collect(),
            Want::Points(p) => p.iter().map(|(k, v)| (k.clone(), v.0)).collect(),
        };
        for (m, created) in known {
            let built = created_of
                .get(&m)
                .is_some_and(|c| hours[..valid].last().is_some_and(|l| l.hour >= c.1));
            if !last.contains_key(&m) && built {
                last.insert(
                    m.clone(),
                    Out {
                        mint: m,
                        created,
                        age: None,
                        carried: false,
                        quote: None,
                        quote_decimals: 0,
                        token_decimals: 0,
                        row: [0; NF],
                    },
                );
            }
        }
    }
    if carry && let (Some(a), Some(until)) = (&ages, until) {
        let have: std::collections::HashSet<(&Key, u32)> =
            out.iter().filter_map(|o| Some((&o.mint, o.age?))).collect();
        let mut more = Vec::new();
        for l in last.values() {
            let lived = un_age(l.row[F::LAST_AGE]).unwrap_or(i64::MIN);
            for &k in a {
                let age = age_ms(k);
                if age > lived && l.created + age + HOUR <= until && !have.contains(&(&l.mint, k)) {
                    more.push(Out {
                        mint: l.mint.clone(),
                        created: l.created,
                        age: Some(k),
                        carried: true,
                        quote: l.quote.clone(),
                        quote_decimals: l.quote_decimals,
                        token_decimals: l.token_decimals,
                        row: l.row,
                    });
                }
            }
            if out.len() + more.len() > MAX_ROWS {
                return Err(TooMany.into());
            }
        }
        out.extend(more);
    }
    if latest {
        out.extend(last.into_values());
        if out.len() > MAX_ROWS {
            return Err(TooMany.into());
        }
    }
    out.sort_by(|a, b| {
        (a.created, &a.mint, a.age.map_or(u64::MAX, |k| k as u64)).cmp(&(
            b.created,
            &b.mint,
            b.age.map_or(u64::MAX, |k| k as u64),
        ))
    });
    let creator_of = |m: &Key| -> Option<String> {
        match want {
            Want::Points(p) => p.get(m).and_then(|v| v.1.clone()),
            Want::Window(..) => creators.get(m).cloned().flatten().map(|k| k.text()),
        }
    };
    let n = out.len();
    let mut text: Vec<Vec<Option<String>>> = (0..4).map(|_| Vec::with_capacity(n)).collect();
    let mut cols: Vec<(String, Column)> = Vec::new();
    // Build row by row into named vectors.
    let mut num: FxMap<&'static str, Vec<f64>> = FxMap::default();
    let mut int: FxMap<&'static str, Vec<Option<u64>>> = FxMap::default();
    let nan = f64::NAN;
    for o in &out {
        let r = &o.row;
        let c = o.created as f64;
        let at = |u: u64| un_age(u).map_or(nan, |a| (o.created + a) as f64);
        let (qd, td) = (o.quote_decimals as u32, o.token_decimals as u32);
        let q = |raw: u64| decimal_f64(raw as i128, qd);
        let tk = |raw: u64| decimal_f64(raw as i128, td);
        let price = |qr: u64, tr: u64| if tr == 0 { nan } else { q(qr) / tk(tr) };
        text[0].push(Some(o.mint.text()));
        text[1].push(Some(
            match (o.age, o.carried) {
                (None, _) => "latest",
                (Some(_), false) => "age",
                (Some(_), true) => "final",
            }
            .into(),
        ));
        text[2].push(creator_of(&o.mint));
        text[3].push(o.quote.as_ref().map(Key::text));
        let mut put = |k: &'static str, v: f64| num.entry(k).or_default().push(v);
        put("ageMs", o.age.map_or(nan, |k| age_ms(k) as f64));
        put("createdMs", c);
        put(
            "quoteDecimals",
            if o.quote.is_some() { qd as f64 } else { nan },
        );
        put(
            "tokenDecimals",
            if o.quote.is_some() { td as f64 } else { nan },
        );
        let last_trade = at(r[F::LAST_AGE]);
        put(
            "asOfMs",
            match o.age {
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
        let mut puti = |k: &'static str, v: u64| int.entry(k).or_default().push(Some(v));
        puti("buyQuoteRaw", r[F::BUY_QUOTE]);
        puti("sellQuoteRaw", r[F::SELL_QUOTE]);
        puti("top1Raw", r[F::TOP1]);
        puti("top10Raw", r[F::TOP10]);
        puti("creatorBoughtRaw", b);
        puti("creatorSoldRaw", s);
    }
    let mut text = text.into_iter();
    let (tok, kind, creator, quote) = (
        text.next().unwrap(),
        text.next().unwrap(),
        text.next().unwrap(),
        text.next().unwrap(),
    );
    let mut take_text = [
        ("token", Some(tok)),
        ("kind", Some(kind)),
        ("creator", Some(creator)),
        ("quoteMint", Some(quote)),
    ];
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
    let sealed = hours.last().map(|h| (h.hour + 1) * HOUR);
    let complete = valid == hours.len()
        && match want {
            Want::Window(_, e) => until.is_some_and(|u| *e <= u),
            Want::Points(_) => true,
        };
    let cpu = crate::compute::thread_cpu_ns() - cpu0;
    Ok(ComputeResult {
        length: n,
        keys: KEYS.iter().map(|s| s.to_string()).collect(),
        measures: MEASURES.iter().map(|s| s.to_string()).collect(),
        columns: cols,
        coverage: json!({
            "snapshotsUntilMs": until,
            "sealedUntilMs": sealed,
            "hoursPending": hours.len() - valid,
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

fn read_error(e: anyhow::Error) -> funrun_proto::columns::ReadError {
    if e.downcast_ref::<TooMany>().is_some() {
        return funrun_proto::columns::ReadError {
            code: codes::RESULT_LIMIT.into(),
            message: format!(
                "The answer has more than {MAX_ROWS} rows: narrow the window or ask fewer ages"
            ),
            retry_after_ms: None,
        };
    }
    crate::read_error(e)
}

/// The tokens a wallet created (signer of their first `create` row) in
/// `[since, until)`: a wallet read with events, as `ctx.data.walletTrades`
/// gives them.
fn creations_of(
    reader: &crate::ColumnsReader,
    wallet: &str,
    since: i64,
    until: i64,
) -> Result<FxMap<Key, (i64, Option<String>)>, funrun_proto::columns::ReadError> {
    use funrun_proto::columns::{
        HistoryReader, ReadRequest, Scope, SideFilter, market_flags as mf,
    };
    const WINDOW: i64 = 30 * 24 * HOUR;
    let mut out: FxMap<Key, (i64, Option<String>)> = FxMap::default();
    let mut w = since.max(0);
    while w < until {
        let end = (w + WINDOW).min(until);
        let mut after = None;
        loop {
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
            };
            let Some(b) = reader.read_hour(&r)? else {
                break;
            };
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
                    out.entry(m)
                        .or_insert((b.time_ms[i] as i64, Some(wallet.to_string())));
                }
            }
        }
        w = end;
    }
    Ok(out)
}

/// `ctx.data.tokenSnapshots` / `creatorHistory` over a store.
pub(crate) fn answer(
    reader: &crate::ColumnsReader,
    dir: &Path,
    q: &funrun_proto::snapshots::Query,
) -> Result<ComputeResult, funrun_proto::columns::ReadError> {
    use funrun_proto::snapshots::Tokens;
    let mut store = token_history::thp2::Store::open(dir).map_err(crate::read_error)?;
    let want = match &q.tokens {
        Tokens::Created { since, until } => Want::Window(*since, *until),
        Tokens::Mints(mints) => {
            // Each mint's creation (its first line in the retained hours).
            let mut p: FxMap<Key, (i64, Option<String>)> = FxMap::default();
            for m in mints {
                let info = token_history::serve::query::token_info(&mut store, m)
                    .map_err(crate::read_error)?;
                if let Some(c) = info["creation"]["timeMs"].as_i64() {
                    let signer = info["creation"]["signer"].as_str().map(String::from);
                    p.insert(Key::of(m), (c, signer));
                }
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
            Want::Points(creations_of(reader, wallet, from, *until)?)
        }
    };
    read(dir, &store.db, &want, q.ages.as_deref(), q.latest, q.carry).map_err(read_error)
}
