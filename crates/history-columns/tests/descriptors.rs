//! Descriptors of the read path under a low `RLIMIT_NOFILE` (the sandbox
//! allows 256 open files in all): many scopes read hour after hour in turn,
//! cold, with read-ahead, never fail, and the hint queue holds few files.
//!
//! Alone in its test binary: it lowers the limit of the whole process.
//!
//! On this machine's NVMe the hint thread keeps up, so hints of the old
//! queue (which kept a file open per pending hint of several steps) did not
//! pile up here either; the queue tests show that case
//! (`read_queue::tests::waiting_hints_hold_no_file`). This test checks the
//! whole read path keeps within its descriptor bound and never fails.
mod support;
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live, ReadAhead, ReadOptions, read_queue};
use std::{
    collections::BTreeMap,
    os::fd::AsRawFd,
    path::Path,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    time::{Duration, Instant},
};
use support::*;

const H0: i64 = 500_000;
/// Scopes read in turn by each caller thread, and caller threads.
const CALLERS: u64 = 2;
/// Hours, scopes per caller and trades per scope and hour. Optimized
/// (`cargo test --release`): 2 100 rows of 64-byte signatures, more than
/// 128 KiB per scope and hour (hints of several steps), 64 scopes. A debug
/// build makes and decodes rows too slowly for that: a smaller store,
/// whose hints are one step each.
const HOURS: i64 = if cfg!(debug_assertions) { 3 } else { 4 };
const SCOPES: u64 = if cfg!(debug_assertions) { 24 } else { 32 };
const ROWS: u64 = if cfg!(debug_assertions) { 300 } else { 2_100 };
/// Open files allowed to the process.
const NOFILE: u64 = 64;

fn evict(dir: &Path) {
    for e in walk(dir) {
        let f = std::fs::File::open(&e).unwrap();
        f.sync_all().unwrap();
        // SAFETY: plain syscall on a valid descriptor.
        unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    }
}

fn walk(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        let p = e.path();
        if p.is_dir() {
            out.extend(walk(&p));
        } else {
            out.push(p);
        }
    }
    out
}

/// Descriptors of this process open on files under `dir`, and in all.
fn open_fds(dir: &Path) -> (usize, usize) {
    let mut under = 0;
    let mut all = 0;
    for e in std::fs::read_dir("/proc/self/fd").unwrap().flatten() {
        all += 1;
        if std::fs::read_link(e.path()).is_ok_and(|p| p.starts_with(dir)) {
            under += 1;
        }
    }
    (under, all)
}

#[test]
fn many_scopes_read_cold_in_turn_under_a_low_open_file_limit() -> Result<()> {
    let mints: Vec<String> = (0..SCOPES * CALLERS)
        .map(|k| address("mint", 7000 + k))
        .collect();
    let mut hours = BTreeMap::new();
    for h in H0..H0 + HOURS {
        let rows = mints
            .iter()
            .enumerate()
            .flat_map(|(k, m)| {
                (0..ROWS).map(move |i| {
                    let line = k as u64 * ROWS + i;
                    trade(
                        m,
                        h * H + (i * 1_500) as i64 + 500,
                        line,
                        &[("buy", &address("bot", line % 50), "10", "0.5")],
                    )
                })
            })
            .collect();
        hours.insert(h, rows);
    }
    let built = build_in(on_disk()?, &hours, 512, 64)?;
    let dir = built.dir.path().to_owned();
    drop(hours);
    // The reference, read warm and without read-ahead, before the limit.
    let off = ColumnsReader::open(&dir, Live::Off)?.with_options(ReadOptions {
        window_plan: false,
        index_prefetch: false,
        read_ahead: None,
        wallet_days: false,
        derived_reads: true,
        compute_blocks: true,
        derived_ahead: false,
    });
    let window = |m: &str| {
        request(
            &Scope::Token(m.to_owned()),
            SideFilter::Any,
            H0 * H,
            (H0 + HOURS) * H,
            true,
            true,
        )
    };
    let want: Vec<String> = mints
        .iter()
        .map(|m| serde_json::to_string(&batches(&off, window(m)).unwrap()).unwrap())
        .collect();
    drop(off);
    let reader = ColumnsReader::open(&dir, Live::Off)?.with_options(ReadOptions {
        read_ahead: Some(ReadAhead::default()),
        ..ReadOptions::default()
    });
    evict(&dir);

    // SAFETY: plain syscalls on a local struct.
    unsafe {
        let mut lim = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim), 0);
        lim.rlim_cur = NOFILE.min(lim.rlim_max);
        assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &lim), 0);
    }

    // Files open under the store while the callers read (sampled).
    let done = AtomicBool::new(false);
    let most = AtomicUsize::new(0);
    let t = Instant::now();
    let got: Vec<String> = std::thread::scope(|s| {
        s.spawn(|| {
            while !done.load(SeqCst) {
                most.fetch_max(open_fds(&dir).0, SeqCst);
                std::thread::sleep(Duration::from_micros(200));
            }
        });
        let callers: Vec<_> = (0..CALLERS as usize)
            .map(|c| {
                let (reader, mints) = (&reader, &mints);
                s.spawn(move || {
                    // One caller iterating its scopes at once, one hour of
                    // each in turn (a guest's `Promise.all` over tokens).
                    let mine = &mints[c * SCOPES as usize..(c + 1) * SCOPES as usize];
                    let mut reqs: Vec<ReadRequest> = mine.iter().map(|m| window(m)).collect();
                    let mut out: Vec<Vec<_>> = vec![Vec::new(); reqs.len()];
                    for _ in 0..HOURS {
                        for (k, r) in reqs.iter_mut().enumerate() {
                            let b = reader
                                .read_hour(r)
                                .unwrap_or_else(|e| panic!("{}: {e:?}", mine[k]))
                                .expect("an hour");
                            r.after_hour = Some(b.hour);
                            out[k].push(b);
                        }
                    }
                    for (k, r) in reqs.iter().enumerate() {
                        assert!(reader.read_hour(r).unwrap().is_none(), "{}", mine[k]);
                    }
                    out.iter()
                        .map(|bs| serde_json::to_string(bs).unwrap())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let got = callers
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        done.store(true, SeqCst);
        got
    });
    let took = t.elapsed();
    // The same bytes as the reference, scope by scope.
    assert_eq!(got.len(), want.len());
    for (k, (g, w)) in got.iter().zip(&want).enumerate() {
        assert_eq!(g, w, "{}", mints[k]);
    }
    let q = read_queue::Queue::global().expect("read queue");
    let st = q.hint_stats();
    eprintln!(
        "{took:?}; files open under the store at most {}; hints {st:?}",
        most.load(SeqCst)
    );
    assert!(st.steps > 0, "read ahead: {st:?}");
    // Hint files: HINT_FILES at most. The rest under the store: per caller,
    // its connection (index, addresses, the plan's index file) and the files
    // of the hour it reads (blocks, signatures).
    assert!(st.peak_files <= read_queue::HINT_FILES as u64, "{st:?}");
    let bound = read_queue::HINT_FILES + CALLERS as usize * 6;
    assert!(
        most.load(SeqCst) <= bound,
        "{} files open under the store (bound {bound})",
        most.load(SeqCst)
    );
    Ok(())
}
