//! How reads share `index.sqlite` with its writer (`history2`), and what they
//! do when the store changes between two hours.
mod support;
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, Scope, SideFilter};
use history_columns::{ColumnsReader, Live};
use rusqlite::{Connection, OpenFlags};
use serde_json::Value;
use std::{collections::BTreeMap, fs, os::unix::fs::PermissionsExt, path::Path, time::Duration};
use support::*;
use token_history::thp2::{Store, hour_name};

const H0: i64 = 500_000;

fn store() -> Result<Built> {
    let mut hours = BTreeMap::new();
    for h in H0..H0 + 3 {
        let rows: Vec<Value> = (0..20)
            .map(|i| {
                trade(
                    &address("mint", i % 2),
                    h * H + i as i64 * 60_000,
                    i,
                    &[("buy", &address("bot", 0), "1", "0.5")],
                )
            })
            .collect();
        hours.insert(h, rows);
    }
    build(&hours, 4, 64)
}

fn writer(dir: &Path) -> Result<Connection> {
    let w = Connection::open(dir.join("index.sqlite"))?;
    w.busy_timeout(Duration::ZERO)?;
    Ok(w)
}
/// A seal-like write: takes the write lock and commits.
fn commit(w: &Connection) -> rusqlite::Result<()> {
    w.execute_batch(
        "BEGIN IMMEDIATE; INSERT INTO meta VALUES('probe', 'x') ON CONFLICT DO NOTHING; COMMIT;",
    )
    .inspect_err(|_| {
        let _ = w.execute_batch("ROLLBACK");
    })
}

#[test]
fn reads_hold_no_lock_between_hours() -> Result<()> {
    let built = store()?;
    let dir = built.dir.path();
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let w = writer(dir)?;
    let mut r = request(
        &Scope::Wallet(address("bot", 0)),
        SideFilter::Any,
        H0 * H,
        (H0 + 3) * H,
        false,
        true,
    );
    while let Some(b) = reader.read_hour(&r).unwrap() {
        // Between two hours of the guest, the writer commits at once.
        commit(&w)?;
        r.after_hour = Some(b.hour);
    }
    // Whereas a request snapshot (`Store::snapshot`, `token-api`) blocks it.
    let s = Store::snapshot(dir)?;
    assert!(commit(&w).is_err());
    drop(s);
    commit(&w)?;
    Ok(())
}

#[test]
fn a_store_changed_between_hours_is_read_as_it_is_now() -> Result<()> {
    let built = store()?;
    let dir = built.dir.path();
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let r = request(
        &Scope::Token(address("mint", 0)),
        SideFilter::Any,
        H0 * H,
        (H0 + 3) * H,
        false,
        true,
    );
    let before = batches(&reader, r.clone()).unwrap();
    assert_eq!(before.len(), 3);
    assert!(
        before
            .iter()
            .all(|b| b.signatures.as_ref().unwrap().iter().all(Option::is_some))
    );
    // `history2 drop-sigs`: the hour row first, then the sidecar.
    let w = writer(dir)?;
    w.execute("UPDATE hours SET sig_bytes=0 WHERE hour=?1", [H0 + 1])?;
    fs::remove_file(
        dir.join("hours")
            .join(hour_name((H0 + 1) * H))
            .join("sigs.bin"),
    )?;
    // Retention: an hour's rows go, then its files.
    w.execute_batch(&format!(
        "DELETE FROM blocks WHERE hour={0}; DELETE FROM hours WHERE hour={0};",
        H0 + 2
    ))?;
    fs::remove_dir_all(dir.join("hours").join(hour_name((H0 + 2) * H)))?;
    let after = batches(
        &reader,
        request(
            &Scope::Token(address("mint", 0)),
            SideFilter::Any,
            H0 * H,
            (H0 + 2) * H,
            false,
            true,
        ),
    )
    .unwrap();
    assert_eq!(after.len(), 2);
    assert_eq!(from_batch(&after[0]), from_batch(&before[0]));
    assert!(
        after[1]
            .signatures
            .as_ref()
            .unwrap()
            .iter()
            .all(Option::is_none)
    );
    assert_eq!(after[1].len, before[1].len);
    // The postings still name the removed hour: not an error, but a gap of
    // the window, shown as an empty incomplete batch.
    let r = request(
        &Scope::Token(address("mint", 0)),
        SideFilter::Any,
        (H0 + 2) * H,
        (H0 + 3) * H,
        true,
        false,
    );
    let gap = batches(&reader, r).unwrap();
    assert_eq!(gap.len(), 1);
    assert_eq!(
        (gap[0].hour, gap[0].len, gap[0].complete),
        (H0 + 2, 0, false)
    );
    Ok(())
}

/// The postings a read keeps between its hours (`read_hour` after
/// `read_hour`) are dropped as soon as the index changes.
#[test]
fn postings_kept_between_hours_follow_the_index() -> Result<()> {
    let built = store()?;
    let dir = built.dir.path();
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let mint = address("mint", 0);
    let mut r = request(
        &Scope::Token(mint.clone()),
        SideFilter::Any,
        H0 * H,
        (H0 + 3) * H,
        false,
        true,
    );
    let all = batches(&reader, r.clone()).unwrap();
    assert_eq!(all.len(), 3);
    let first = reader.read_hour(&r).unwrap().unwrap();
    assert_eq!(from_batch(&first), from_batch(&all[0]));
    // The token's postings go between two hours of the same read.
    let id = Store::open(dir)?.id(&mint)?.unwrap();
    token_history::thp2::delete_token_rows(&writer(dir)?, "mint=?1", [id], usize::MAX)?;
    r.after_hour = Some(first.hour);
    assert!(reader.read_hour(&r).unwrap().is_none());
    Ok(())
}

/// Why the index stays in `journal_mode=DELETE`: in WAL mode a reader that
/// cannot write the store directory (`token-api` mounts it read-only, the
/// sandbox reads it under Landlock) cannot open the index once its writer
/// closed it (`SQLITE_READONLY_DIRECTORY`); with DELETE it always can.
#[test]
fn a_wal_index_is_unreadable_from_a_read_only_directory_without_its_writer() -> Result<()> {
    for (mode, readable) in [("DELETE", true), ("WAL", false)] {
        let d = tempfile::tempdir()?;
        let db = d.path().join("index.sqlite");
        {
            let w = Connection::open(&db)?;
            w.execute_batch(&format!(
                "PRAGMA journal_mode={mode}; CREATE TABLE t(x); INSERT INTO t VALUES(1);"
            ))?;
        }
        fs::set_permissions(d.path(), fs::Permissions::from_mode(0o555))?;
        fs::set_permissions(&db, fs::Permissions::from_mode(0o444))?;
        // Permissions do not bind root: nothing to observe there.
        let enforced = fs::File::create(d.path().join("probe")).is_err();
        let read = Connection::open_with_flags(&db, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .and_then(|c| c.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)));
        fs::set_permissions(d.path(), fs::Permissions::from_mode(0o755))?;
        if enforced {
            assert_eq!(read.is_ok(), readable, "{mode}: {read:?}");
        }
    }
    Ok(())
}

/// The sandbox mode: no `token-api` around, the reader indexes the journals
/// itself from the files, read-only, and serves the open hour.
#[test]
fn the_reader_indexes_open_hours_by_itself() -> Result<()> {
    let built = store()?;
    let dir = built.dir.path();
    let open = H0 + 3;
    let rows: Vec<Value> = (0..10)
        .map(|i| {
            live(
                trade(
                    &address("mint", 0),
                    open * H + i * 1000,
                    i as u64,
                    &[("sell", &address("bot", 0), "2", "0.25")],
                ),
                i as u64,
            )
        })
        .collect();
    append(dir, open, &rows)?;
    set_rx(dir, open * H + 20_000)?;
    let reader = ColumnsReader::open(dir, Live::Ticker(Duration::from_millis(10)))?;
    let r = request(
        &Scope::Wallet(address("bot", 0)),
        SideFilter::Sell,
        open * H,
        open * H + 20_000,
        false,
        true,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let b = loop {
        match reader.read_hour(&r) {
            Ok(Some(b)) => break b,
            // Not indexed yet: the window is past what the reader serves.
            Err(e) if e.code == "partial_coverage" && std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(20))
            }
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(b.hour, open);
    assert_eq!(b.source, funrun_proto::columns::BatchSource::Live);
    assert_eq!(b.len, 10);
    assert!(b.complete);
    assert_eq!(
        b.signatures.as_ref().unwrap()[0].as_deref(),
        rows[0]["signature"].as_str()
    );
    Ok(())
}
