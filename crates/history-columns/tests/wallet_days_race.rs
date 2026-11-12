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
    if Some(idx.tables.epoch) != wallet_days::epoch(&db) {
        // Untrusted by every reader: not visible.
        return Ok(Vec::new());
    }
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
            ..Default::default()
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
/// One mutation in four runs with the day's index directory read-only (the
/// index cannot be removed: seals bump the store's epoch, replacements of
/// a `wallets.t2` are refused, builders fail to write).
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
    let (read_only, refused, quiet_read_only) = (
        AtomicBool::new(false),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
    );
    let ro_mutations = AtomicUsize::new(0);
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
                    match wallet_days::build(&dir, &db, DAY, false) {
                        Ok(Ok(_)) => {
                            published.fetch_add(1, SeqCst);
                        }
                        // A read-only day directory.
                        Err(_) => std::thread::sleep(Duration::from_millis(2)),
                        Ok(Err(_)) => {}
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
                // Mutations 18..24 of every 24: the day's directory read-only.
                let ro = k % 24 >= 18;
                if ro != read_only.load(SeqCst) {
                    // Missing before the first build: nothing to protect.
                    let _ = day_dir_mode(&dir, if ro { 0o555 } else { 0o755 });
                    read_only.store(ro, SeqCst);
                }
                ro_mutations.fetch_add(ro as usize, SeqCst);
                let t0 = Instant::now();
                if k % 3 == 2 {
                    // Same set, new inode (a rebuild from the blocks).
                    let h = DAY * 24 + 3;
                    let staged = hour_dir(&dir, h).join("wallets.build.t2");
                    std::fs::copy(hour_dir(&dir, h).join(wallet_file::NAME), &staged).unwrap();
                    if let Err(e) = install_wallet_file(&dir, h, &staged) {
                        // Refused before its rename: the old file stays.
                        assert!(ro && format!("{e:#}").contains("wallet day index"), "{e:#}");
                        refused.fetch_add(1, SeqCst);
                        std::fs::remove_file(&staged).unwrap();
                    }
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
                let _ = wallet_days::invalidate(&dir, (DAY + 5) * 24);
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
            let (read_only, quiet_read_only) = (&read_only, &quiet_read_only);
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
                        quiet_read_only.fetch_add(read_only.load(SeqCst) as usize, SeqCst);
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
    let _ = day_dir_mode(&dir, 0o755);
    let db = Connection::open(dir.join("index.sqlite"))?;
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
    eprintln!(
        "read-only day directory: {} mutations, {} replacements refused, {} quiet reads, epoch now {:?}",
        ro_mutations.load(SeqCst),
        refused.load(SeqCst),
        quiet_read_only.load(SeqCst),
        wallet_days::epoch(&db)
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

/// Sets the mode of the directory of [`DAY`]'s index.
fn day_dir_mode(dir: &Path, mode: u32) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let d = wallet_days::path(dir, DAY);
    std::fs::set_permissions(d.parent().unwrap(), std::fs::Permissions::from_mode(mode))?;
    Ok(())
}

/// Whether this process ignores directory permissions (root).
fn permissions_ignored(dir: &Path) -> Result<bool> {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.join("perm-probe");
    std::fs::create_dir(&p)?;
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o555))?;
    let ignored = std::fs::write(p.join("x"), b"").is_ok();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755))?;
    std::fs::remove_dir_all(&p)?;
    Ok(ignored)
}

/// The review's case: `days/<day>/` left read-only for the collector (a
/// `build-wallet-days` of another user), then an hour removed and sealed
/// again at the same revision with another wallet set. The index cannot be
/// removed: the seal bumps the store's epoch in its commit instead, and no
/// reader trusts the index left (alice's trades of the hour are read).
#[test]
fn an_index_that_cannot_be_removed_is_never_trusted_after_the_seal() -> Result<()> {
    let a = variant(false)?;
    let b = variant(true)?;
    let dir = a.dir.path();
    if permissions_ignored(dir)? {
        eprintln!("SKIP: permissions are not enforced for this user (root?)");
        return Ok(());
    }
    let db = Connection::open(dir.join("index.sqlite"))?;
    wallet_days::build(dir, &db, DAY, false)?.unwrap();
    let e0 = wallet_days::epoch(&db).expect("an epoch");
    // A reader that loaded the index before (its tables cached).
    let with = ColumnsReader::open(dir, Live::Off)?;
    let without = ColumnsReader::open(dir, Live::Off)?.with_options(days_off());
    let r = day_request(&alice());
    assert_eq!(
        exact(batches(&with, r.clone())),
        exact(batches(&without, r.clone()))
    );
    day_dir_mode(dir, 0o555)?;
    let sealed = reseal_from(dir, b.dir.path(), SWAPPED, true, None);
    day_dir_mode(dir, 0o755)?;
    sealed?;
    assert!(
        wallet_days::path(dir, DAY).exists(),
        "the index could not be removed"
    );
    assert!(
        wallet_days::epoch(&db).is_some_and(|e| e != e0),
        "the invalidations bumped it"
    );
    let rows = wallet_days::day_rows(&db, DAY)?;
    assert!(!wallet_days::is_current(dir, &db, DAY, &rows));
    let fresh = ColumnsReader::open(dir, Live::Off)?;
    let want = exact(batches(&without, r.clone()));
    assert!(
        want.as_ref()
            .unwrap()
            .iter()
            .any(|b| b.contains(&format!("\"hour\":{SWAPPED}"))),
        "alice trades in the resealed hour"
    );
    assert_eq!(
        exact(batches(&with, r.clone())),
        want,
        "reader with cached tables"
    );
    assert_eq!(exact(batches(&fresh, r.clone())), want, "new reader");
    assert!(stale(dir)?.is_empty());
    // Rebuilt at the new epoch: current and right again.
    wallet_days::build(dir, &db, DAY, false)?.unwrap();
    assert!(wallet_days::is_current(dir, &db, DAY, &rows));
    assert_eq!(exact(batches(&with, r.clone())), want);
    Ok(())
}

/// The builder's last check (under the lock) compares the whole identity
/// of each file read: a `wallets.t2` rewritten in place (same device and
/// inode: a remove and reseal that got the inode back looks the same) after
/// the checks outside the lock is refused, whether its bytes changed (the
/// other variant's wallet set) or not (same size too).
#[test]
fn a_wallet_file_rewritten_in_place_before_the_lock_is_refused() -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let b = variant(true)?;
    let other = std::fs::read(hour_dir(b.dir.path(), SWAPPED).join(wallet_file::NAME))?;
    for same_bytes in [false, true] {
        let a = variant(false)?;
        let dir = a.dir.path();
        let target = hour_dir(dir, SWAPPED).join(wallet_file::NAME);
        let ino = std::fs::metadata(&target)?.ino();
        let bytes = if same_bytes {
            std::fs::read(&target)?
        } else {
            other.clone()
        };
        let rewrite = || {
            // A distinct ctime even on a coarse clock.
            std::thread::sleep(Duration::from_millis(20));
            std::fs::write(&target, &bytes).unwrap();
        };
        let db = Connection::open(dir.join("index.sqlite"))?;
        let built = wallet_days::build_with(
            dir,
            &db,
            DAY,
            false,
            &wallet_days::BuildHooks {
                before_lock: Some(&rewrite),
                ..Default::default()
            },
        )?;
        assert_eq!(std::fs::metadata(&target)?.ino(), ino, "same inode");
        assert_eq!(
            built,
            Err(wallet_days::Skipped::Changed),
            "same bytes: {same_bytes}"
        );
        assert!(!wallet_days::path(dir, DAY).exists());
    }
    Ok(())
}

/// Whether reads on the filesystem of `dir` can tell what the page cache
/// holds (`preadv2(RWF_NOWAIT)`): `Err(why)` otherwise (tmpfs, overlayfs).
fn nowait_reads(dir: &Path) -> Result<(), String> {
    let p = dir.join("nowait-probe");
    std::fs::write(&p, vec![1u8; 64 << 10]).map_err(|e| e.to_string())?;
    let _ = std::fs::read(&p);
    let f = std::fs::File::open(&p).map_err(|e| e.to_string())?;
    let mut b = vec![0u8; 64 << 10];
    let n = token_history::pread::read_cached(&f, &mut b, 0);
    let _ = std::fs::remove_file(&p);
    if n == b.len() {
        Ok(())
    } else {
        Err(format!(
            "preadv2(RWF_NOWAIT) read {n} of {} cached bytes",
            b.len()
        ))
    }
}

/// Bytes of `p` the page cache holds, by `mincore` (which, unlike a
/// `RWF_NOWAIT` read that misses, never starts a read).
fn resident(p: &Path) -> Result<usize> {
    use std::os::fd::AsRawFd;
    let f = std::fs::File::open(p)?;
    let len = f.metadata()?.len() as usize;
    if len == 0 {
        return Ok(0);
    }
    let page = 4096usize;
    let mut v = vec![0u8; len.div_ceil(page)];
    // SAFETY: a read-only shared mapping of `len` bytes of a valid
    // descriptor, never touched, unmapped before returning; `v` holds one
    // byte per page.
    unsafe {
        let m = libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            f.as_raw_fd(),
            0,
        );
        anyhow::ensure!(m != libc::MAP_FAILED, "mmap");
        let r = libc::mincore(m, len, v.as_mut_ptr());
        libc::munmap(m, len);
        anyhow::ensure!(r == 0, "mincore");
    }
    Ok(v.iter().filter(|b| **b & 1 != 0).count() * page)
}

/// Drops the page cache of `p` (clean pages: synced first); whether none
/// of it is left.
fn evict(p: &Path) -> Result<bool> {
    use std::os::fd::AsRawFd;
    let f = std::fs::File::open(p)?;
    f.sync_all()?;
    // SAFETY: plain syscall on a valid descriptor.
    unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    Ok(resident(p)? == 0)
}

/// The reader never reads a day index blocking. With the index out of the
/// page cache and hints that read nothing ahead (served on the reading
/// thread: a hint that reads ahead could bring the bytes in before the
/// read looks, legitimately), the first hour a read asks the index about
/// cannot be answered by it (the kernel starts reading what a
/// `RWF_NOWAIT` read missed, so a later hour may be). A read of hour 7
/// looks at hours 6 and 7, where alice is absent: their `wallets.t2`
/// broken, the per-hour path fails the read, after hints were sent. A
/// blocking read of the index would have skipped both hours. Once the
/// index is cached (by anyone), the same read skips them (bounded wait).
#[test]
fn a_cold_day_index_is_never_read_blocking() -> Result<()> {
    let a = variant(false)?;
    let dir = a.dir.path();
    if let Err(why) = nowait_reads(dir) {
        eprintln!("SKIP a_cold_day_index_is_never_read_blocking: {why}");
        return Ok(());
    }
    let db = Connection::open(dir.join("index.sqlite"))?;
    wallet_days::build(dir, &db, DAY, false)?.unwrap();
    let idx = wallet_days::path(dir, DAY);
    // Alice is absent from hours 6 and 7: their `wallets.t2` broken, read
    // only by the per-hour path.
    let broken: Vec<_> = [6, 7]
        .map(|h| hour_dir(dir, DAY * 24 + h).join(wallet_file::NAME))
        .into();
    let kept = broken
        .iter()
        .map(std::fs::read)
        .collect::<std::io::Result<Vec<_>>>()?;
    for b in &broken {
        std::fs::write(b, vec![7u8; 100])?;
    }
    let mut r = day_request(&alice());
    r.since_ms = (DAY * 24 + 7) * H;
    r.until_ms = (DAY * 24 + 8) * H;
    let mut cold_reads = 0;
    history_columns::testing::day_hints_without_read_ahead(true);
    for attempt in 0..3 {
        if !evict(&idx)? {
            eprintln!(
                "SKIP a_cold_day_index_is_never_read_blocking ({attempt}): the page cache keeps the index"
            );
            continue;
        }
        let (jobs0, _, _) = history_columns::testing::day_hints();
        let reader = ColumnsReader::open(dir, Live::Off)?;
        let cold = batches(&reader, r.clone());
        let (jobs, bytes, _) = history_columns::testing::day_hints();
        assert!(
            cold.is_err(),
            "{attempt}: the cold index answered (read blocking?)"
        );
        assert!(jobs > jobs0 && bytes > 0, "{attempt}: hints sent");
        cold_reads += 1;
    }
    history_columns::testing::day_hints_without_read_ahead(false);
    // Positive control: cached, the index is used (bounded retry).
    let used = (0..50).any(|_| {
        let _ = std::fs::read(&idx);
        let fresh = ColumnsReader::open(dir, Live::Off).unwrap();
        let ok = batches(&fresh, r.clone()).is_ok();
        if !ok {
            std::thread::sleep(Duration::from_millis(20));
        }
        ok
    });
    for (b, k) in broken.iter().zip(kept) {
        std::fs::write(b, k)?;
    }
    assert!(used, "a cached index was never used");
    eprintln!("cold reads checked: {cold_reads} of 3");
    Ok(())
}

/// Lowers the CPU and I/O priority of the calling thread as the collector's
/// builder does (`maintenance::lower_priority`).
fn lower_priority() {
    // SAFETY: plain syscalls on the calling thread, no memory passed.
    unsafe {
        let tid = libc::syscall(libc::SYS_gettid) as libc::id_t;
        libc::setpriority(libc::PRIO_PROCESS, tid, 19);
        libc::syscall(libc::SYS_ioprio_set, 1, tid, 3 << 13);
    }
}

/// What a seal waits for the days lock while a builder at the collector's
/// lowered priority (nice 19, idle I/O class) builds the day over and over
/// beside `TOKEN_HISTORY_DAY_INDEX_LOCK_BUSY` (default 12) busy threads,
/// `TOKEN_HISTORY_DAY_INDEX_LOCK_SECS` (default 20) seconds per mode: the
/// locked step on the lowered thread itself, then on a
/// [`wallet_days::Publisher`] spawned before lowering.
#[test]
#[ignore]
fn lock_wait_under_cpu_load() -> Result<()> {
    let env = |k: &str, d: u64| {
        std::env::var(k)
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(d)
    };
    let secs = env("TOKEN_HISTORY_DAY_INDEX_LOCK_SECS", 20);
    let busy = env("TOKEN_HISTORY_DAY_INDEX_LOCK_BUSY", 12) as usize;
    let a = variant(false)?;
    let dir = a.dir.path().to_owned();
    for publisher in [false, true] {
        let stop = AtomicBool::new(false);
        let builds = AtomicUsize::new(0);
        let mut waits = Vec::new();
        std::thread::scope(|s| {
            for _ in 0..busy {
                s.spawn(|| {
                    let mut x = 0u64;
                    while !stop.load(SeqCst) {
                        for i in 0..100_000u64 {
                            x = x.wrapping_mul(6364136223846793005).wrapping_add(i);
                        }
                        std::hint::black_box(x);
                    }
                });
            }
            s.spawn(|| {
                let p = wallet_days::Publisher::spawn().unwrap();
                lower_priority();
                let db = Connection::open(dir.join("index.sqlite")).unwrap();
                while !stop.load(SeqCst) {
                    let _ = std::fs::remove_file(wallet_days::path(&dir, DAY));
                    let hooks = wallet_days::BuildHooks {
                        publisher: publisher.then_some(&p),
                        ..Default::default()
                    };
                    if let Ok(Ok(_)) = wallet_days::build_with(&dir, &db, DAY, false, &hooks) {
                        builds.fetch_add(1, SeqCst);
                    }
                }
            });
            let t0 = Instant::now();
            while t0.elapsed() < Duration::from_secs(secs) {
                waits.push(wallet_days::time_lock(&dir).unwrap());
                std::thread::sleep(Duration::from_millis(1));
            }
            stop.store(true, SeqCst);
        });
        waits.sort();
        let q = |f: f64| waits[((waits.len() - 1) as f64 * f) as usize];
        eprintln!(
            "locked step on {}: {} builds, {} lock waits: median {:?}, p99 {:?}, p99.9 {:?}, max {:?}",
            if publisher {
                "the publisher (normal priority)"
            } else {
                "the builder (nice 19, idle I/O)"
            },
            builds.load(SeqCst),
            waits.len(),
            q(0.5),
            q(0.99),
            q(0.999),
            waits.last().unwrap()
        );
    }
    Ok(())
}
