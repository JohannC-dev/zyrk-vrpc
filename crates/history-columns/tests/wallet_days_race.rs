//! The per-day wallet index (`days/<day>/wallets.idx`) against the writers
//! that replace an hour's `wallets.t2` at the same revision while it is
//! built: a stale index must never be visible, not even briefly.
//!
//! Two variants of the same day, sealed apart with the same ids: in `B`,
//! alice also trades in hour [`SWAPPED`] (same rows count, same blocks, so
//! the same `content_revision`; another wallet set).
mod support;
use anyhow::Result;
use funrun_proto::columns::{HourBatch, ReadError, Scope, SideFilter};
use history_columns::{ColumnsReader, Live, ReadOptions};
use rusqlite::Connection;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};
use support::*;
use token_history::{
    thp2::{Store, hour_row},
    wallet_day_index as wallet_days,
    wallet_file::{self, WalletFile},
};

const MIN: i64 = 60_000;
const DAY: i64 = 500_000 / 24 + 1;
/// The hour whose wallet set differs between the variants.
const SWAPPED: i64 = DAY * 24 + 8;

fn bot() -> String {
    address("wallet", 0)
}
fn alice() -> String {
    address("wallet", 1)
}
fn carol() -> String {
    address("wallet", 3)
}

/// Rows of hour `h` of [`DAY`]: the bot every hour, alice every fifth hour
/// (and in [`SWAPPED`] in variant `b`), carol in hour 23 only.
fn rows(h: i64, b: bool) -> Vec<Value> {
    let hod = h.rem_euclid(24);
    let (bot, alice, carol) = (bot(), alice(), carol());
    (0..6u64)
        .map(|i| {
            let ts = h * H + i as i64 * 7 * MIN + 500;
            let mut ops: Vec<(&str, &str, &str, &str)> = vec![("sell", &bot, "300", "0.125")];
            if i == 0 && (hod % 5 == 0 || (b && h == SWAPPED)) {
                ops.push(("buy", &alice, "20", "0.5"));
            }
            if i == 1 && hod == 23 {
                ops.push(("buy", &carol, "3", "0.25"));
            }
            trade(&address("mint", i % 3), ts, h as u64 * 100 + i, &ops)
        })
        .collect()
}

fn variant(b: bool) -> Result<Built> {
    history_columns::testing::inline_day_hints(true);
    let hours: BTreeMap<i64, Vec<Value>> = (DAY * 24..(DAY + 1) * 24)
        .map(|h| (h, rows(h, b)))
        .collect();
    build_on_disk(&hours, 4, 64)
}

/// What a published index says that the files in place contradict: for
/// each hour it covers at the hour's current revision, the wallets whose
/// bit differs from the presence of the wallet in the hour's `wallets.t2`.
/// Empty when there is no index.
fn stale(dir: &Path) -> Result<Vec<String>> {
    let Some(idx) = wallet_days::DayIndex::open(dir, DAY)? else {
        return Ok(Vec::new());
    };
    let db = Connection::open(dir.join("index.sqlite"))?;
    let masks: BTreeMap<u32, u32> = idx.all()?.into_iter().collect();
    let mut out = Vec::new();
    for hod in 0..24usize {
        let hour = DAY * 24 + hod as i64;
        let Some(row) = hour_row(&db, hour)? else {
            continue;
        };
        if !idx.tables.covers(hod, &row.revision()) {
            continue;
        }
        let Ok(wf) = WalletFile::open(&hour_dir(dir, hour).join(wallet_file::NAME)) else {
            continue;
        };
        if wf.revision() != &row.revision() {
            continue;
        }
        let present: BTreeSet<u32> = wf.wallet_ids()?.into_iter().collect();
        let ids: BTreeSet<u32> = present.iter().chain(masks.keys()).copied().collect();
        for w in ids {
            let bit = masks.get(&w).is_some_and(|m| m & (1 << hod) != 0);
            if bit != present.contains(&w) {
                out.push(format!("hour {hod}: wallet {w} index {bit}"));
            }
        }
    }
    Ok(out)
}

/// A writer that installs `from` as `hour`'s `wallets.t2` while the hour
/// stays published (as `build_from_blocks` does), in its real order.
fn install_wallet_file(dir: &Path, hour: i64, from: &Path) -> Result<()> {
    let to = hour_dir(dir, hour).join(wallet_file::NAME);
    wallet_days::replace_hour_file(dir, hour, from, &to)
}

fn exact(r: Result<Vec<HourBatch>, ReadError>) -> Result<Vec<String>, String> {
    r.map(|bs| {
        bs.iter()
            .map(|b| serde_json::to_string(b).unwrap())
            .collect()
    })
    .map_err(|e| e.code)
}

fn days_off() -> ReadOptions {
    ReadOptions {
        wallet_days: false,
        ..ReadOptions::default()
    }
}

fn day_request(who: &str) -> funrun_proto::columns::ReadRequest {
    request(
        &Scope::Wallet(who.to_owned()),
        SideFilter::Any,
        DAY * 24 * H,
        (DAY + 1) * 24 * H,
        true,
        true,
    )
}

/// Runs `swap` on a thread of its own from the builder's hook placed just
/// before its rename, waits for it up to 300 ms (a writer blocked on the
/// builder's lock does not finish), lets the builder publish, then waits for
/// the writer and looks for a stale index.
fn race_once(swap: impl Fn(&Path) -> Result<()> + Send + Sync + 'static) -> Result<()> {
    let a = variant(false)?;
    let dir = a.dir.path().to_owned();
    let swap = Arc::new(swap);
    let running: Mutex<Option<std::thread::JoinHandle<Result<()>>>> = Mutex::new(None);
    let found: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let hooked = AtomicBool::new(false);
    let before = || {
        hooked.store(true, SeqCst);
        let (d, swap) = (dir.clone(), swap.clone());
        let h = std::thread::spawn(move || swap(&d));
        let t0 = Instant::now();
        while !h.is_finished() && t0.elapsed() < Duration::from_millis(300) {
            std::thread::sleep(Duration::from_millis(5));
        }
        *running.lock().unwrap() = Some(h);
    };
    let after = || {
        if let Some(h) = running.lock().unwrap().take() {
            h.join().unwrap().unwrap();
        }
        let mut f = stale(&dir).unwrap();
        // The read as it is now, with and without the index.
        let with = ColumnsReader::open(&dir, Live::Off).unwrap();
        let without = ColumnsReader::open(&dir, Live::Off)
            .unwrap()
            .with_options(days_off());
        let r = day_request(&alice());
        let (x, y) = (
            exact(batches(&with, r.clone())),
            exact(batches(&without, r)),
        );
        if x != y {
            f.push(format!(
                "read with the index {} batches, without {}",
                x.as_ref().map_or(0, |v| v.len()),
                y.as_ref().map_or(0, |v| v.len())
            ));
        }
        found.lock().unwrap().extend(f);
    };
    let db = Connection::open(dir.join("index.sqlite"))?;
    let built = wallet_days::build_with(
        &dir,
        &db,
        DAY,
        false,
        &wallet_days::BuildHooks {
            before_rename: Some(&before),
            after_publish: Some(&after),
        },
    )?;
    if let Some(h) = running.lock().unwrap().take() {
        h.join().unwrap()?;
    }
    assert!(hooked.load(SeqCst), "the swap ran before the rename");
    let found = found.into_inner().unwrap();
    assert!(
        found.is_empty(),
        "stale index visible: {found:?} ({built:?})"
    );
    assert!(stale(&dir)?.is_empty());
    Ok(())
}

#[test]
fn a_wallet_file_replaced_before_the_rename_never_leaves_a_stale_index() -> Result<()> {
    // The variant B's `wallets.t2` of the hour (alice present), same revision.
    let b = variant(true)?;
    let from = b.dir.path().join("swapped.t2");
    std::fs::copy(
        hour_dir(b.dir.path(), SWAPPED).join(wallet_file::NAME),
        &from,
    )?;
    race_once(move |d| {
        let staged = hour_dir(d, SWAPPED).join("wallets.build.t2");
        std::fs::copy(&from, &staged)?;
        install_wallet_file(d, SWAPPED, &staged)
    })
}

#[test]
fn an_hour_removed_and_sealed_again_before_the_rename_never_leaves_a_stale_index() -> Result<()> {
    let b = variant(true)?;
    let src = b.dir.path().to_owned();
    let keep = Arc::new(b);
    race_once(move |d| {
        let _ = &keep;
        reseal_from(d, &src, SWAPPED, true, None)
    })
}

/// `TOKEN_HISTORY_DAY_INDEX_STRESS_SECS` seconds (default 30) of builds
/// (two builders) racing same-revision reseals of [`SWAPPED`] (variants A
/// and B in turn, the writers' real order) and same-set replacements of
/// another hour's `wallets.t2`, while readers compare each read with the
/// index and without. A read pair during which no mutation ran must match.
#[test]
#[ignore]
fn stress_builds_against_same_revision_reseals() -> Result<()> {
    let secs: u64 = std::env::var("TOKEN_HISTORY_DAY_INDEX_STRESS_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(30);
    let a = variant(false)?;
    let srcs = [variant(false)?, variant(true)?];
    let dir = a.dir.path().to_owned();
    let stop = AtomicBool::new(false);
    // Odd while a mutation runs; each mutation adds 2.
    let epoch = AtomicU64::new(0);
    let (quiet, quiet_bad, busy, busy_bad, with_index) = (
        AtomicUsize::new(0),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
    );
    let (builds, published, mutations) = (
        AtomicUsize::new(0),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
    );
    let worst_invalidate = Mutex::new(Duration::ZERO);
    let bad: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let deadline = Instant::now() + Duration::from_secs(secs);
    std::thread::scope(|s| -> Result<()> {
        // Two builders.
        for _ in 0..2 {
            s.spawn(|| {
                let db = Connection::open_with_flags(
                    dir.join("index.sqlite"),
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )
                .unwrap();
                db.busy_timeout(Duration::from_secs(60)).unwrap();
                while !stop.load(SeqCst) {
                    let rows = wallet_days::day_rows(&db, DAY).unwrap();
                    if wallet_days::is_current(&dir, &db, DAY, &rows) {
                        std::thread::sleep(Duration::from_millis(1));
                        continue;
                    }
                    builds.fetch_add(1, SeqCst);
                    if let Ok(Ok(_)) = wallet_days::build(&dir, &db, DAY, false) {
                        published.fetch_add(1, SeqCst);
                    }
                }
            });
        }
        // The writer.
        s.spawn(|| {
            let mut k = 0usize;
            while !stop.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(20 + (k % 9) as u64 * 15));
                epoch.fetch_add(1, SeqCst);
                let t0 = Instant::now();
                if k % 3 == 2 {
                    // Same set, new inode (a rebuild from the blocks).
                    let h = DAY * 24 + 3;
                    let staged = hour_dir(&dir, h).join("wallets.build.t2");
                    std::fs::copy(hour_dir(&dir, h).join(wallet_file::NAME), &staged).unwrap();
                    install_wallet_file(&dir, h, &staged).unwrap();
                } else {
                    reseal_from(&dir, srcs[k % 2].dir.path(), SWAPPED, true, None).unwrap();
                }
                let took = t0.elapsed();
                let mut w = worst_invalidate.lock().unwrap();
                *w = (*w).max(took);
                drop(w);
                epoch.fetch_add(1, SeqCst);
                mutations.fetch_add(1, SeqCst);
                k += 1;
            }
        });
        // What a seal waits for the days lock: `invalidate` of a day with
        // no index (the lock only), timed, beside the builders.
        s.spawn(|| {
            let mut waits = Vec::new();
            while !stop.load(SeqCst) {
                let t0 = Instant::now();
                wallet_days::invalidate(&dir, (DAY + 5) * 24);
                waits.push(t0.elapsed());
                std::thread::sleep(Duration::from_millis(2));
            }
            waits.sort();
            let q = |f: f64| waits[((waits.len() - 1) as f64 * f) as usize];
            eprintln!(
                "invalidate (lock) waits: {} calls, median {:?}, p99 {:?}, p99.9 {:?}, max {:?}",
                waits.len(),
                q(0.5),
                q(0.99),
                q(0.999),
                waits.last().unwrap()
            );
        });
        // Readers: pooled connections kept across reads (cached tables).
        for t in 0..3usize {
            let (stop, epoch, dir) = (&stop, &epoch, &dir);
            let (quiet, quiet_bad, busy, busy_bad, with_index, bad) =
                (&quiet, &quiet_bad, &busy, &busy_bad, &with_index, &bad);
            s.spawn(move || {
                let with = ColumnsReader::open(dir, Live::Off).unwrap();
                let without = ColumnsReader::open(dir, Live::Off)
                    .unwrap()
                    .with_options(days_off());
                let who = [alice(), bot(), carol(), address("wallet", 77)];
                let mut i = t;
                while !stop.load(SeqCst) {
                    let w = &who[i % who.len()];
                    let mut r = day_request(w);
                    if i % 5 == 4 {
                        r.since_ms = (DAY * 24 + 6) * H;
                        r.until_ms = (DAY * 24 + 11) * H;
                    }
                    let e0 = epoch.load(SeqCst);
                    let indexed = wallet_days::path(dir, DAY).exists();
                    let (x, y) = if i % 2 == 0 {
                        let x = exact(batches(&with, r.clone()));
                        (x, exact(batches(&without, r)))
                    } else {
                        let y = exact(batches(&without, r.clone()));
                        (exact(batches(&with, r)), y)
                    };
                    let e1 = epoch.load(SeqCst);
                    let calm = e0 == e1 && e0 % 2 == 0;
                    if calm {
                        quiet.fetch_add(1, SeqCst);
                        with_index.fetch_add(indexed as usize, SeqCst);
                        if x != y {
                            quiet_bad.fetch_add(1, SeqCst);
                            bad.lock().unwrap().push(format!(
                                "{w}: with {:?} batches, without {:?}",
                                x.as_ref().map(Vec::len),
                                y.as_ref().map(Vec::len)
                            ));
                        }
                    } else {
                        busy.fetch_add(1, SeqCst);
                        busy_bad.fetch_add((x != y) as usize, SeqCst);
                    }
                    i += 1;
                }
            });
        }
        while Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(200));
        }
        stop.store(true, SeqCst);
        Ok(())
    })?;
    eprintln!(
        "stress {secs} s: quiet reads {} (index present at start {}), mismatches {}; \
         reads overlapping a mutation {}, differing {}; builds {} published {}; \
         mutations {}; slowest mutation {:?}",
        quiet.load(SeqCst),
        with_index.load(SeqCst),
        quiet_bad.load(SeqCst),
        busy.load(SeqCst),
        busy_bad.load(SeqCst),
        builds.load(SeqCst),
        published.load(SeqCst),
        mutations.load(SeqCst),
        worst_invalidate.lock().unwrap()
    );
    let bad = bad.into_inner().unwrap();
    assert!(
        bad.is_empty(),
        "{} mismatches: {:?}",
        bad.len(),
        &bad[..bad.len().min(10)]
    );
    assert!(stale(&dir)?.is_empty());
    let _ = Store::open(&dir)?;
    Ok(())
}
