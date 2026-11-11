//! `Live::Snapshot` (the index published once by `snapshot::Publisher`)
//! answers exactly as `Live::Shared` over an `OpenHours` ticked on the same
//! journals: same batches, errors, totals and volume search, while the
//! journal grows frame by frame, past segment compaction, with a broken
//! frame, a rewritten journal and a removed one.
mod support;
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, Scope, SideFilter};
use history_columns::{
    ColumnsReader, Live,
    snapshot::{self, Publisher},
};
use serde_json::Value;
use std::{collections::BTreeMap, fs, path::Path, sync::Arc};
use support::*;
use token_history::serve::{
    open::{LiveCurves, OpenHours},
    query::now_ms,
};

const H0: i64 = 500_000;
const OPEN: i64 = H0 + 2;
const MIN: i64 = 60_000;

fn mint(i: u64) -> String {
    address("mint", i)
}
fn wallet(i: u64) -> String {
    address("wallet", i)
}

/// Row `i` of an hour: a few mints and wallets, multi-operation rows,
/// rejected operations, creates, rows without line or mint.
fn row(hour: i64, i: u64) -> Value {
    let m = mint(i % 4);
    let (a, b) = (wallet(i % 5), wallet(7));
    let ts = hour * H + (i as i64 % 50) * MIN + i as i64;
    let mut r = match i % 9 {
        0 => trade(
            &m,
            ts,
            i,
            &[("buy", &a, "1000.5", "1.25"), ("sell", &b, "20", "0.5")],
        ),
        1 => trade(&m, ts, i, &[("sell", &a, "300", "0.125")]),
        // Not exact at 6 decimals: rejected.
        2 => trade(&m, ts, i, &[("buy", &a, "1.0000001", "0.1")]),
        // Not a trade.
        3 => trade(&m, ts, i, &[("add", &a, "1", "1")]),
        // Negative amount, journal only (`Curves::encode` refuses it at seal).
        4 if hour >= OPEN => trade(&m, ts, i, &[("buy", &b, "5", "-0.5")]),
        _ => trade(&m, ts, i, &[("buy", &b, "5", "0.000000001")]),
    };
    if i % 11 == 3 {
        r["action"] = "create".into();
    }
    if i % 13 == 5 {
        r["pool"] = "pump".into();
        r.as_object_mut().unwrap().remove("poolId");
    }
    if i % 17 == 6 {
        r.as_object_mut().unwrap().remove("mint");
    }
    r
}

fn sealed() -> BTreeMap<i64, Vec<Value>> {
    (H0..OPEN)
        .map(|h| (h, (0..40).map(|i| row(h, i)).collect()))
        .collect()
}

fn scopes() -> Vec<Scope> {
    let mut s: Vec<Scope> = (0..5).map(|i| Scope::Wallet(wallet(i))).collect();
    s.push(Scope::Wallet(wallet(7)));
    s.push(Scope::Wallet(wallet(99)));
    s.extend((0..4).map(|i| Scope::Token(mint(i))));
    s.push(Scope::Token(mint(99)));
    s
}

/// Journal rows `lines` of hour `hour`, as one frame.
fn frame(dir: &Path, hour: i64, lines: std::ops::Range<u64>) -> Result<()> {
    let rows: Vec<Value> = lines.map(|i| live(row(hour, i), i)).collect();
    append(dir, hour, &rows)
}

struct Both {
    open: Arc<OpenHours>,
    publisher: Publisher,
    snap: tempfile::TempDir,
}
impl Both {
    fn new(dir: &Path) -> Result<Self> {
        let snap = tempfile::tempdir()?;
        Ok(Self {
            open: Arc::new(OpenHours::new()),
            publisher: Publisher::new(dir, snap.path())?,
            snap,
        })
    }
    fn tick(&mut self, dir: &Path) {
        let now = now_ms();
        let a = self.open.tick(dir, now).is_ok();
        let b = self.publisher.tick(now).is_ok();
        assert_eq!(a, b);
    }
    fn segments(&self) -> usize {
        fs::read_dir(self.snap.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".seg")
            })
            .count()
    }

    /// Every scope, side, window and mode, plus totals and volume search.
    fn compare(&self, dir: &Path, until: i64) -> usize {
        let shared = ColumnsReader::open(dir, Live::Shared(self.open.clone())).unwrap();
        let mapped = ColumnsReader::open(dir, Live::Snapshot(self.snap.path().into())).unwrap();
        let windows = [
            (H0 * H, until),
            ((H0 + 1) * H + 30 * MIN, OPEN * H + 20 * MIN),
            (OPEN * H, until),
            (OPEN * H + 10 * MIN, OPEN * H + 11 * MIN),
            (OPEN * H, (OPEN + 1) * H),
        ];
        let mut with_trades = 0;
        for scope in scopes() {
            for side in [SideFilter::Any, SideFilter::Buy, SideFilter::Sell] {
                for (since, until) in windows {
                    for partial in [false, true] {
                        let mut r = request(&scope, side, since, until, partial, true);
                        r.with_tx = true;
                        // Debug text: `NaN` columns compare equal there.
                        let a = batches(&shared, r.clone());
                        let b = batches(&mapped, r);
                        assert_eq!(
                            format!("{a:?}"),
                            format!("{b:?}"),
                            "{scope:?} {side:?} [{since}, {until}) {partial}"
                        );
                        if a.is_ok_and(|bs| bs.iter().any(|b| b.len > 0)) {
                            with_trades += 1;
                        }
                    }
                }
            }
        }
        let strip = |v: Result<Value, _>| {
            let mut v = v.unwrap();
            v["coverage"]["ingestion"] = Value::Null;
            v
        };
        for m in (0..4).map(mint).chain([mint(99)]) {
            assert_eq!(
                strip(shared.token_totals(&m, None)),
                strip(mapped.token_totals(&m, None)),
                "totals {m}"
            );
            let info = shared.token_info(&m).unwrap();
            assert_eq!(info, mapped.token_info(&m).unwrap(), "info {m}");
            assert_eq!(
                info["metadata"],
                strip(shared.token_totals(&m, None))["metadata"]
            );
        }
        for (since, until) in [
            (H0 * 3600, (OPEN + 1) * 3600),
            (OPEN * 3600, OPEN * 3600 + 600),
        ] {
            for limit in ["1", "10"] {
                let p = vec![
                    ("since".to_owned(), since.to_string()),
                    ("until".to_owned(), until.to_string()),
                    ("limit".to_owned(), limit.to_owned()),
                ];
                assert_eq!(shared.volume_search(&p), mapped.volume_search(&p));
            }
        }
        with_trades
    }
}

#[test]
fn snapshot_answers_as_the_ticker_while_the_journal_grows() -> Result<()> {
    let built = build(&sealed(), 7, 64)?;
    let dir = built.dir.path();
    let mut both = Both::new(dir)?;
    // Before the first frame: no open hour on either side.
    both.tick(dir);
    both.compare(dir, OPEN * H + MIN);
    let mut line = 0;
    let mut rx = OPEN * H;
    // Past `MAX_SEGMENTS` publications: the hour is rewritten as one segment.
    for k in 0..snapshot::MAX_SEGMENTS as u64 + 6 {
        let n = 1 + k % 3;
        frame(dir, OPEN, line..line + n)?;
        line += n;
        rx += 40_000;
        set_rx(dir, rx)?;
        both.tick(dir);
        if k % 16 == 0 || k > snapshot::MAX_SEGMENTS as u64 - 2 {
            assert!(both.compare(dir, rx) > 20, "frame {k}");
        }
        // One hour, current and previous publication at most.
        assert!(both.segments() <= 2 * snapshot::MAX_SEGMENTS + 1);
    }
    let shared = ColumnsReader::open(dir, Live::Shared(both.open.clone()))?;
    let r = request(
        &Scope::Token(mint(0)),
        SideFilter::Any,
        OPEN * H,
        rx,
        true,
        false,
    );
    let bs = batches(&shared, r).unwrap();
    assert!(bs.iter().any(|b| b.hour == OPEN && b.len > 10));
    Ok(())
}

#[test]
fn snapshot_follows_broken_rewritten_and_removed_journals() -> Result<()> {
    let built = build(&sealed(), 7, 64)?;
    let dir = built.dir.path();
    let mut both = Both::new(dir)?;
    frame(dir, OPEN, 0..30)?;
    frame(dir, OPEN + 1, 0..10)?;
    set_rx(dir, (OPEN + 1) * H + 10 * MIN)?;
    both.tick(dir);
    let until = (OPEN + 1) * H + 10 * MIN;
    assert!(both.compare(dir, until) > 20);
    // A complete frame that does not parse: the hour leaves coverage.
    let journal = |h: i64| {
        dir.join(format!(
            "live/{}.jsonl.zst",
            token_history::thp2::hour_name(h * H)
        ))
    };
    let mut bytes = fs::read(journal(OPEN + 1))?;
    bytes.extend(zstd::stream::encode_all(&b"{not json\n"[..], 0)?);
    fs::write(journal(OPEN + 1), &bytes)?;
    both.tick(dir);
    let mapped = snapshot::Reader::new(both.snap.path(), dir);
    assert!(
        !mapped
            .coverage(&Default::default())
            .hours
            .contains(&(OPEN + 1))
    );
    both.compare(dir, until);
    // Rewritten (crash recovery: a new file renamed over the journal).
    let tmp = dir.join("rewrite.tmp");
    fs::write(&tmp, [])?;
    fs::rename(&tmp, journal(OPEN))?;
    frame(dir, OPEN, 0..12)?;
    frame(dir, OPEN, 12..14)?;
    both.tick(dir);
    assert!(both.compare(dir, until) > 10);
    // Removed without a seal: the hour is gone on both sides.
    fs::remove_file(journal(OPEN))?;
    both.tick(dir);
    assert!(!mapped.coverage(&Default::default()).hours.contains(&OPEN));
    both.compare(dir, until);
    Ok(())
}

#[test]
fn reader_without_publisher_serves_sealed_hours_only() -> Result<()> {
    let built = build(&sealed(), 7, 64)?;
    let dir = built.dir.path();
    frame(dir, OPEN, 0..30)?;
    set_rx(dir, OPEN * H + 10 * MIN)?;
    let missing = dir.join("no-live-index");
    let mapped = ColumnsReader::open(dir, Live::Snapshot(missing))?;
    let off = ColumnsReader::open(dir, Live::Off)?;
    for scope in scopes() {
        let r = request(
            &scope,
            SideFilter::Any,
            H0 * H,
            OPEN * H + 10 * MIN,
            true,
            false,
        );
        let (a, b) = (batches(&mapped, r.clone()), batches(&off, r));
        assert_eq!(format!("{a:?}"), format!("{b:?}"));
    }
    // A published state survives its directory being emptied (mapped files).
    let snap = tempfile::tempdir()?;
    let mut p = Publisher::new(dir, snap.path())?;
    p.tick(now_ms())?;
    let reader = snapshot::Reader::new(snap.path(), dir);
    let before = reader.coverage(&Default::default());
    assert!(before.hours.contains(&OPEN));
    for e in fs::read_dir(snap.path())? {
        fs::remove_file(e?.path())?;
    }
    let after = reader.coverage(&Default::default());
    assert_eq!((before.hours, before.until), (after.hours, after.until));
    assert!(reader.postings(OPEN, &mint(0), false).is_some());
    Ok(())
}

fn journal(dir: &Path, h: i64) -> std::path::PathBuf {
    dir.join(format!(
        "live/{}.jsonl.zst",
        token_history::thp2::hour_name(h * H)
    ))
}

/// Replaces the journal of `h` by an empty file (crash recovery rewrite).
fn rewrite(dir: &Path, h: i64) -> Result<()> {
    let tmp = dir.join("rewrite.tmp");
    fs::write(&tmp, [])?;
    fs::rename(&tmp, journal(dir, h))?;
    Ok(())
}

/// What a sandbox reader serves equals a fresh `OpenHours` on the same journals.
fn same_as_fresh(dir: &Path, mapped: &ColumnsReader, until: i64) -> usize {
    let open = Arc::new(OpenHours::new());
    let _ = open.tick(dir, now_ms());
    let shared = ColumnsReader::open(dir, Live::Shared(open)).unwrap();
    let mut with_trades = 0;
    for scope in scopes() {
        let r = request(&scope, SideFilter::Any, OPEN * H, until, true, true);
        let (a, b) = (batches(&shared, r.clone()), batches(mapped, r));
        assert_eq!(format!("{a:?}"), format!("{b:?}"), "{scope:?}");
        if a.is_ok_and(|bs| bs.iter().any(|b| b.len > 0)) {
            with_trades += 1;
        }
    }
    with_trades
}

#[test]
fn reader_follows_a_publisher_restart() -> Result<()> {
    let built = build(&sealed(), 7, 64)?;
    let dir = built.dir.path();
    let snap = tempfile::tempdir()?;
    let mapped = ColumnsReader::open(dir, Live::Snapshot(snap.path().into()))?;
    let reader = snapshot::Reader::new(snap.path(), dir);
    let until = OPEN * H + 30 * MIN;
    {
        let mut a = Publisher::new(dir, snap.path())?;
        frame(dir, OPEN, 0..30)?;
        set_rx(dir, OPEN * H + 10 * MIN)?;
        a.tick(now_ms())?;
        frame(dir, OPEN, 30..40)?;
        a.tick(now_ms())?;
        frame(dir, OPEN, 40..45)?;
        set_rx(dir, OPEN * H + 20 * MIN)?;
        a.tick(now_ms())?;
        assert!(same_as_fresh(dir, &mapped, until) > 5);
        assert_eq!(
            reader.coverage(&Default::default()).until,
            Some(OPEN * H + 20 * MIN)
        );
    }
    // A new run over other rows: its first generations and segment names
    // would collide with the old run's.
    rewrite(dir, OPEN)?;
    frame(dir, OPEN, 100..120)?;
    set_rx(dir, OPEN * H + 5 * MIN)?;
    let mut b = Publisher::new(dir, snap.path())?;
    // Before its first tick: nothing live, not the old run's coverage.
    let c = reader.coverage(&Default::default());
    assert!(c.hours.is_empty() && c.until.is_none(), "{c:?}");
    b.tick(now_ms())?;
    assert_eq!(
        reader.coverage(&Default::default()).until,
        Some(OPEN * H + 5 * MIN)
    );
    assert!(same_as_fresh(dir, &mapped, until) > 5);
    // Past the old run's generation: no old file is reused by name.
    for k in 0..4 {
        frame(dir, OPEN, 120 + k * 3..123 + k * 3)?;
        b.tick(now_ms())?;
        assert!(same_as_fresh(dir, &mapped, until) > 5, "tick {k}");
    }
    // A segment name never repeats across runs.
    let names: Vec<String> = fs::read_dir(snap.path())?
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        names
            .iter()
            .filter(|n| n.ends_with(".seg"))
            .all(|n| n.split('-').count() == 3)
    );
    Ok(())
}

#[test]
fn segments_outlive_their_state_by_keep_publications() -> Result<()> {
    let built = build(&sealed(), 7, 64)?;
    let dir = built.dir.path();
    let snap = tempfile::tempdir()?;
    let mut p = Publisher::new(dir, snap.path())?;
    frame(dir, OPEN, 0..30)?;
    set_rx(dir, OPEN * H + 10 * MIN)?;
    p.tick(now_ms())?;
    let state: Value = serde_json::from_slice(&fs::read(snap.path().join(snapshot::STATE))?)?;
    let old: Vec<String> = state["hours"][0]["segments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s.as_str().unwrap().to_owned())
        .collect();
    assert!(!old.is_empty());
    // The hour is rewritten: its old segments leave the next state.
    rewrite(dir, OPEN)?;
    frame(dir, OPEN, 0..10)?;
    for k in 0..snapshot::KEEP as u64 {
        if k > 0 {
            frame(dir, OPEN, 9 + k..10 + k)?;
        }
        p.tick(now_ms())?;
        // Still there for a reader that read the state listing them.
        assert!(
            old.iter().all(|f| snap.path().join(f).exists()),
            "after {k}"
        );
    }
    frame(dir, OPEN, 20..21)?;
    p.tick(now_ms())?;
    assert!(old.iter().all(|f| !snap.path().join(f).exists()));
    Ok(())
}

#[test]
fn corrupt_segment_refs_error_instead_of_panicking() -> Result<()> {
    let built = build(&sealed(), 7, 64)?;
    let dir = built.dir.path();
    let snap = tempfile::tempdir()?;
    let mut p = Publisher::new(dir, snap.path())?;
    frame(dir, OPEN, 0..30)?;
    set_rx(dir, OPEN * H + 10 * MIN)?;
    p.tick(now_ms())?;
    // A copy whose every row ref ends past `u32::MAX`.
    let bad = tempfile::tempdir()?;
    for e in fs::read_dir(snap.path())? {
        let e = e?;
        let mut b = fs::read(e.path())?;
        if e.file_name().to_string_lossy().ends_with(".seg") {
            let at = |i: usize| u64::from_le_bytes(b[i..i + 8].try_into().unwrap()) as usize;
            let (n_refs, off_refs) = (at(8 + 4 * 8), at(8 + 8 * 8));
            for i in 0..n_refs {
                let r = off_refs + i * 20;
                b[r + 4..r + 8].copy_from_slice(&u32::MAX.to_le_bytes());
                b[r + 8..r + 12].copy_from_slice(&2u32.to_le_bytes());
            }
        }
        fs::write(bad.path().join(e.file_name()), b)?;
    }
    let mapped = ColumnsReader::open(dir, Live::Snapshot(bad.path().into()))?;
    let r = request(
        &Scope::Token(mint(0)),
        SideFilter::Any,
        OPEN * H,
        OPEN * H + 10 * MIN,
        true,
        false,
    );
    assert!(batches(&mapped, r).is_err());
    Ok(())
}
