//! Read-ahead across hours: what is sent, when, and that reads do not change.
mod support;
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, HourBatch, ReadError, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live, ReadAhead, ReadOptions};
use std::collections::BTreeMap;
use support::*;

const H0: i64 = 500_000;
const HOURS: i64 = 8;

fn bot() -> String {
    address("bot", 0)
}
fn mint() -> String {
    address("mint", 0)
}

/// `HOURS` sealed hours, each with the bot trading mint 0 every minute.
fn store() -> Result<Built> {
    let mut hours = BTreeMap::new();
    for h in H0..H0 + HOURS {
        let rows = (0..30u64)
            .map(|i| {
                let ts = h * H + i as i64 * 60_000 + 500;
                trade(&mint(), ts, i, &[("buy", &bot(), "10", "0.5")])
            })
            .collect();
        hours.insert(h, rows);
    }
    build(&hours, 4, 64)
}

fn reader(dir: &std::path::Path, read_ahead: Option<ReadAhead>) -> Result<ColumnsReader> {
    let r = ColumnsReader::open(dir, Live::Off)?.with_options(ReadOptions {
        read_ahead,
        ..ReadOptions::default()
    });
    r.record_read_ahead();
    Ok(r)
}

fn window(scope: &Scope, until_hour: i64) -> ReadRequest {
    request(scope, SideFilter::Any, H0 * H, until_hour * H, true, true)
}

/// Reads `hours` hours of `r` (all when `None`), as a guest does.
fn read(reader: &ColumnsReader, mut r: ReadRequest, hours: Option<usize>) -> Vec<HourBatch> {
    let mut out = Vec::new();
    while hours.is_none_or(|n| out.len() < n) {
        let Some(b) = reader.read_hour(&r).unwrap() else {
            break;
        };
        r.after_hour = Some(b.hour);
        out.push(b);
    }
    out
}

fn exact(r: Result<Vec<HourBatch>, ReadError>) -> Result<Vec<String>, ReadError> {
    r.map(|bs| {
        bs.iter()
            .map(|b| serde_json::to_string(b).unwrap())
            .collect()
    })
}

fn hours_sent(reader: &ColumnsReader, what: &str) -> Vec<i64> {
    reader
        .read_ahead_log()
        .into_iter()
        .filter(|(_, w)| *w == what)
        .map(|(h, _)| h)
        .collect()
}

#[test]
fn a_token_read_is_read_ahead_after_two_hours_within_the_window() -> Result<()> {
    let built = store()?;
    let dir = built.dir.path();
    let token = Scope::Token(mint());
    let reader = reader(dir, Some(ReadAhead::default()))?;
    // One hour read, twice from the start: nothing sent.
    read(&reader, window(&token, H0 + HOURS), Some(1));
    read(&reader, window(&token, H0 + HOURS), Some(1));
    assert!(reader.read_ahead_log().is_empty());
    // The second hour sends the 4 next ones, each later hour one more,
    // each once, none past the window's last hour.
    let all = read(&reader, window(&token, H0 + HOURS), None);
    assert_eq!(all.len(), HOURS as usize);
    assert_eq!(
        hours_sent(&reader, "blocks"),
        (H0 + 2..H0 + HOURS).collect::<Vec<_>>()
    );
    // A window ending in H0 + 4: nothing after it.
    reader.record_read_ahead();
    read(&reader, window(&token, H0 + 4), None);
    assert_eq!(hours_sent(&reader, "blocks"), vec![H0 + 2, H0 + 3]);
    // Two hours ahead at most, or the bytes of one hour.
    let reader = self::reader(
        dir,
        Some(ReadAhead {
            hours: 2,
            bytes: 32 << 20,
        }),
    )?;
    read(&reader, window(&token, H0 + HOURS), Some(2));
    assert_eq!(hours_sent(&reader, "blocks"), vec![H0 + 2, H0 + 3]);
    // An hour larger than the bytes allowed: the first bytes of the next
    // hour only.
    let reader = self::reader(dir, Some(ReadAhead { hours: 4, bytes: 1 }))?;
    read(&reader, window(&token, H0 + HOURS), None);
    assert_eq!(
        hours_sent(&reader, "blocks"),
        (H0 + 2..H0 + HOURS).collect::<Vec<_>>()
    );
    // Off.
    let reader = self::reader(dir, None)?;
    read(&reader, window(&token, H0 + HOURS), None);
    assert!(reader.read_ahead_log().is_empty());
    Ok(())
}

#[test]
fn a_wallet_read_sends_tails_then_directory_chunks() -> Result<()> {
    let built = store()?;
    let dir = built.dir.path();
    let wallet = Scope::Wallet(bot());
    let reader = reader(dir, Some(ReadAhead::default()))?;
    read(&reader, window(&wallet, H0 + HOURS), Some(1));
    assert!(reader.read_ahead_log().is_empty());
    reader.record_read_ahead();
    read(&reader, window(&wallet, H0 + 6), None);
    assert_eq!(
        hours_sent(&reader, "wallet tail"),
        (H0 + 2..=H0 + 5).collect::<Vec<_>>()
    );
    // Each hour's chunk tried on the next reads, twice at most.
    let chunks = hours_sent(&reader, "wallet chunk");
    assert!(!chunks.is_empty());
    for h in H0 + 2..=H0 + 5 {
        let n = chunks.iter().filter(|&&c| c == h).count();
        assert!(n <= 2, "hour {h}: {n} chunk tries");
    }
    assert!(chunks.iter().all(|&h| h <= H0 + 5));
    Ok(())
}

#[test]
fn reads_are_the_same_with_and_without_read_ahead() -> Result<()> {
    let built = store()?;
    let dir = built.dir.path();
    let on = self::reader(dir, Some(ReadAhead::default()))?;
    let off = ColumnsReader::open(dir, Live::Off)?.with_options(ReadOptions {
        window_plan: false,
        index_prefetch: false,
        wallet_days: false,
        read_ahead: None,
        derived_reads: true,
        compute_blocks: true,
        derived_ahead: false,
    });
    for scope in [
        Scope::Token(mint()),
        Scope::Wallet(bot()),
        Scope::Token(address("mint", 9)),
    ] {
        for until in [H0 + 1, H0 + 3, H0 + HOURS] {
            let r = window(&scope, until);
            assert_eq!(
                exact(batches(&on, r.clone())),
                exact(batches(&off, r)),
                "{scope:?} {until}"
            );
        }
    }
    // Callers interleaved on threads of their own: each reads ahead its own.
    std::thread::scope(|s| {
        for scope in [Scope::Token(mint()), Scope::Wallet(bot())] {
            let (on, off) = (&on, &off);
            s.spawn(move || {
                for _ in 0..3 {
                    let r = window(&scope, H0 + HOURS);
                    assert_eq!(exact(batches(on, r.clone())), exact(batches(off, r)));
                }
            });
        }
    });
    Ok(())
}

/// Pages of `path` in the page cache.
fn cached(path: &std::path::Path) -> usize {
    use std::os::fd::AsRawFd;
    let f = std::fs::File::open(path).unwrap();
    let len = f.metadata().unwrap().len() as usize;
    let mut v = vec![0u8; len.div_ceil(4096)];
    // SAFETY: a read-only shared mapping of the file, unmapped below.
    unsafe {
        let p = libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            f.as_raw_fd(),
            0,
        );
        assert_ne!(p, libc::MAP_FAILED);
        libc::mincore(p, len, v.as_mut_ptr());
        libc::munmap(p, len);
    }
    v.iter().filter(|b| **b & 1 == 1).count()
}

#[test]
fn the_next_hours_are_in_the_page_cache_before_they_are_read() -> Result<()> {
    use std::os::fd::AsRawFd;
    use std::time::{Duration, Instant};
    // On the build's file system, not a tmpfs TMPDIR (no eviction there).
    let mut hours = BTreeMap::new();
    for h in H0..H0 + HOURS {
        let rows = (0..30u64)
            .map(|i| {
                let ts = h * H + i as i64 * 60_000 + 500;
                trade(&mint(), ts, i, &[("buy", &bot(), "10", "0.5")])
            })
            .collect();
        hours.insert(h, rows);
    }
    let built = build_in(on_disk()?, &hours, 4, 64)?;
    let dir = built.dir.path();
    let blocks = |h: i64| {
        let hdir = dir
            .join("hours")
            .join(token_history::thp2::hour_name(h * H));
        std::fs::read_dir(&hdir)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .find(|p| {
                p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("blocks")
            })
            .unwrap()
    };
    for h in H0..H0 + HOURS {
        let f = std::fs::File::open(blocks(h)).unwrap();
        f.sync_all().unwrap();
        // SAFETY: plain syscall on a valid descriptor.
        unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    }
    assert_eq!(cached(&blocks(H0 + 3)), 0, "evicted");
    let reader = reader(dir, Some(ReadAhead::default()))?;
    read(&reader, window(&Scope::Token(mint()), H0 + HOURS), Some(2));
    // The 4 hours after the second, sent to the hint thread step by step:
    // each waited for on its own.
    let t = Instant::now();
    for h in H0 + 2..=H0 + 5 {
        while cached(&blocks(h)) == 0 {
            assert!(
                t.elapsed() < Duration::from_secs(20),
                "hour {h} not read ahead"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    // Nothing more sent (the queue idle): not past the read-ahead depth.
    let q = history_columns::read_queue::Queue::global().expect("read queue");
    while q.hints_waiting() > 0 || q.hints_in_flight() > 0 {
        assert!(t.elapsed() < Duration::from_secs(20));
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(cached(&blocks(H0 + 6)), 0);
    assert_eq!(cached(&blocks(H0 + 7)), 0);
    Ok(())
}

#[test]
fn interleaved_token_reads_are_each_read_ahead_from_their_second_hour() -> Result<()> {
    // 60 mints trading every hour.
    let mints: Vec<String> = (0..60).map(|k| address("mint", 100 + k)).collect();
    let mut hours = BTreeMap::new();
    for h in H0..H0 + 5 {
        let rows = mints
            .iter()
            .enumerate()
            .flat_map(|(k, m)| {
                (0..3u64).map(move |i| {
                    let line = k as u64 * 10 + i;
                    trade(
                        m,
                        h * H + line as i64 * 1000 + 500,
                        line,
                        &[("buy", &bot(), "10", "0.5")],
                    )
                })
            })
            .collect();
        hours.insert(h, rows);
    }
    let built = build(&hours, 4, 64)?;
    // One hour ahead: at most two hints (blocks, signatures) waiting per
    // scope, whatever the hint thread's pace.
    let reader = reader(
        built.dir.path(),
        Some(ReadAhead {
            hours: 1,
            bytes: 8 << 20,
        }),
    )?;
    let on = |m: &str| window(&Scope::Token(m.to_owned()), H0 + 5);
    // A function reading the first hour of each: nothing sent.
    for m in &mints {
        read(&reader, on(m), Some(1));
    }
    assert!(reader.read_ahead_log().is_empty());
    // A function iterating all 60 at once, one hour of each in turn.
    let mut reqs: Vec<ReadRequest> = mints.iter().map(|m| on(m)).collect();
    let off = ColumnsReader::open(built.dir.path(), Live::Off)?.with_options(ReadOptions {
        window_plan: false,
        index_prefetch: false,
        read_ahead: None,
        wallet_days: false,
        derived_reads: true,
        compute_blocks: true,
        derived_ahead: false,
    });
    for round in 0..5 {
        for (k, r) in reqs.iter_mut().enumerate() {
            let b = reader.read_hour(r).unwrap().expect("an hour");
            assert_eq!(b.hour, H0 + round);
            // The same bytes as without any of it.
            assert_eq!(
                serde_json::to_string(&b).unwrap(),
                serde_json::to_string(&off.read_hour(r).unwrap().unwrap()).unwrap(),
                "mint {k} hour {round}"
            );
            r.after_hour = Some(b.hour);
        }
    }
    let log = reader.read_ahead_log_by_scope();
    for m in &mints {
        let sent: Vec<i64> = log
            .iter()
            .filter(|(k, _, w)| k == m && *w == "blocks")
            .map(|(_, h, _)| *h)
            .collect();
        // From its second hour (H0 + 1, read-ahead of H0 + 2) to the end.
        assert_eq!(sent, (H0 + 2..H0 + 5).collect::<Vec<_>>(), "{m}");
    }
    Ok(())
}

#[test]
fn a_plan_cut_by_its_block_cap_is_kept_until_the_read_passes_it() -> Result<()> {
    let built = store()?;
    let dir = built.dir.path();
    let token = Scope::Token(mint());
    let blocks_per_hour = {
        let probe = reader(dir, None)?.with_planned_blocks(1);
        read(&probe, window(&token, H0 + HOURS), None);
        // A cap of one block plans one hour at a time.
        assert_eq!(probe.window_plans(), HOURS as u64);
        let db = rusqlite::Connection::open(dir.join("index.sqlite"))?;
        db.query_row(
            "SELECT max(c) FROM (SELECT count(*) AS c FROM blocks GROUP BY hour)",
            [],
            |r| r.get::<_, i64>(0),
        )? as usize
    };
    assert!(blocks_per_hour > 1);
    // A cap of about 3 hours of blocks, under the 5 hours a read ahead plans:
    // planned again when the read passes the plan, not at every hour.
    let off = ColumnsReader::open(dir, Live::Off)?.with_options(ReadOptions {
        window_plan: false,
        index_prefetch: false,
        read_ahead: None,
        wallet_days: false,
        derived_reads: true,
        compute_blocks: true,
        derived_ahead: false,
    });
    for ahead in [Some(ReadAhead::default()), None] {
        let capped = reader(dir, ahead)?.with_planned_blocks(3 * blocks_per_hour);
        let got = read(&capped, window(&token, H0 + HOURS), None);
        assert_eq!(got.len(), HOURS as usize);
        assert!(
            capped.window_plans() <= HOURS as u64 / 2,
            "{} plans for {HOURS} hours",
            capped.window_plans()
        );
        assert_eq!(
            exact(Ok(got)),
            exact(batches(&off, window(&token, H0 + HOURS)))
        );
    }
    Ok(())
}

/// Several mints and the bot over `HOURS` hours, on disk (evictable).
fn many() -> Result<Built> {
    let mut hours = BTreeMap::new();
    for h in H0..H0 + HOURS {
        let mut rows = Vec::new();
        for m in 0..6u64 {
            // Mint m trades in every hour from H0 + m.
            if h < H0 + m as i64 {
                continue;
            }
            for i in 0..10u64 {
                let ts = h * H + (m * 10 + i) as i64 * 50_000 + 500;
                rows.push(trade(
                    &address("mint", m),
                    ts,
                    m * 100 + i,
                    &[("buy", &bot(), "10", "0.5")],
                ));
            }
        }
        hours.insert(h, rows);
    }
    build_in(on_disk()?, &hours, 4, 64)
}

/// The batch hint (`HistoryReader::hint_reads`, what the sandbox calls
/// with `FUNRUN_BATCH_READS`): the reads that follow it return exactly
/// what they return without it, in every case it plans (tokens with and
/// without signatures, a wallet, an unknown key, a token whose first hour
/// is later than the window's, reads from `after_hour`), cold or warm.
#[test]
fn batch_hint_changes_no_read() -> Result<()> {
    let s = many()?;
    let scopes: Vec<Scope> = (0..6)
        .map(|m| Scope::Token(address("mint", m)))
        .chain([Scope::Wallet(bot()), Scope::Token(address("mint", 99))])
        .collect();
    for sigs in [false, true] {
        let mut reqs: Vec<ReadRequest> = scopes
            .iter()
            .map(|sc| request(sc, SideFilter::Any, H0 * H, (H0 + HOURS) * H, sigs, true))
            .collect();
        let plain = reader(s.dir.path(), Some(ReadAhead::default()))?;
        let hinted = reader(s.dir.path(), Some(ReadAhead::default()))?;
        // Round by round, as a guest iterating every scope at once.
        for round in 0..4 {
            for cold in [true, false] {
                if cold {
                    evict_all(s.dir.path());
                }
                hinted.hint_reads(&reqs);
                for r in &reqs {
                    let a = plain.read_hour(r);
                    let b = hinted.read_hour(r);
                    assert_eq!(
                        format!("{a:?}"),
                        format!("{b:?}"),
                        "round {round}, sigs {sigs}, {:?}",
                        r.scope
                    );
                }
            }
            for r in reqs.iter_mut() {
                if let Ok(Some(b)) = plain.read_hour(r) {
                    r.after_hour = Some(b.hour);
                }
            }
        }
    }
    // The CPU budget: none left, nothing hinted (and the reads unchanged).
    let reqs: Vec<ReadRequest> = scopes
        .iter()
        .map(|sc| request(sc, SideFilter::Any, H0 * H, (H0 + HOURS) * H, false, true))
        .collect();
    let plain = reader(s.dir.path(), None)?;
    for (budget, hinted) in [(u64::MAX, true), (0, false)] {
        let r = reader(s.dir.path(), None)?.with_hint_budget_ns(budget);
        evict_all(s.dir.path());
        r.hint_reads(&reqs);
        assert_eq!(r.open_hint_streams() > 0, hinted, "budget {budget}");
        for q in &reqs {
            assert_eq!(
                format!("{:?}", plain.read_hour(q)),
                format!("{:?}", r.read_hour(q))
            );
        }
        assert_eq!(r.open_hint_streams(), 0, "each read closes its stream");
    }
    // An empty batch, invalid windows: nothing happens.
    let r = reader(s.dir.path(), None)?;
    r.hint_reads(&[]);
    let mut bad = request(&scopes[0], SideFilter::Any, H0 * H, H0 * H, false, true);
    r.hint_reads(std::slice::from_ref(&bad));
    bad.since_ms = -5;
    r.hint_reads(&[bad]);
    Ok(())
}

/// Every file under `dir` dropped from the page cache.
fn evict_all(dir: &std::path::Path) {
    use std::os::fd::AsRawFd;
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        let p = e.path();
        if p.is_dir() {
            evict_all(&p);
        } else if let Ok(f) = std::fs::File::open(&p) {
            let _ = f.sync_all();
            // SAFETY: plain syscall on a valid descriptor.
            unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        }
    }
}
