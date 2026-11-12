//! History routes serve the unsealed live hour from its journal.
mod common;
use anyhow::Result;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use common::*;
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};
use token_history::{
    serve::{
        http::parse_query,
        open::OpenHours,
        query::{self, ApiError},
    },
    thp2::{Store, hour_name},
};

const H: i64 = 3_600_000;
const OPEN: i64 = HOUR + 1;

fn live_row(hour: i64, line: u64, buy: bool) -> Value {
    let mut r = row(line, buy);
    r.as_object_mut().unwrap().remove("_archiveLine");
    let ts = hour * H + line as i64 * 1000;
    r["_liveLine"] = line.into();
    r["timestamp"] = ts.into();
    r["_receivedMs"] = ts.into();
    r
}
fn frame(rows: &[Value]) -> Vec<u8> {
    let text: String = rows.iter().map(|r| format!("{r}\n")).collect();
    zstd::stream::encode_all(text.as_bytes(), 0).unwrap()
}
fn journal(dir: &Path, hour: i64) -> PathBuf {
    dir.join(format!("live/{}.jsonl.zst", hour_name(hour * H)))
}
fn append(dir: &Path, hour: i64, rows: &[Value]) -> Result<()> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(journal(dir, hour))?
        .write_all(&frame(rows))?;
    Ok(())
}
fn set_rx(dir: &Path, rx: i64) -> Result<()> {
    fs::write(dir.join("live/last_rx"), rx.to_string())?;
    Ok(())
}
fn window(since: i64, until: i64, extra: &str) -> query::Params {
    parse_query(&format!("since_ms={since}&until_ms={until}{extra}"))
}
fn code(e: anyhow::Error) -> &'static str {
    e.downcast::<ApiError>().unwrap().code
}
fn ords(page: &Value) -> Vec<String> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["order"]["ord"].as_str().unwrap().to_owned())
        .collect()
}

/// Sealed hour HOUR (one archive row) and open hour HOUR+1 (three live rows).
fn setup() -> Result<(tempfile::TempDir, OpenHours)> {
    let dir = fixture(&[row(1, true)])?;
    append(
        dir.path(),
        OPEN,
        &[live_row(OPEN, 0, true), live_row(OPEN, 1, false)],
    )?;
    append(dir.path(), OPEN, &[live_row(OPEN, 2, true)])?;
    set_rx(dir.path(), OPEN * H + 30_000)?;
    let open = OpenHours::new();
    open.tick(dir.path(), query::now_ms())?;
    Ok((dir, open))
}

#[test]
fn open_hour_is_merged_after_sealed_hours_in_provider_order() -> Result<()> {
    let (dir, open) = setup()?;
    let mut s = Store::snapshot(dir.path())?;
    let p = window(START, OPEN * H + 30_000, "");
    let page = query::token_operations_live(&mut s, &open, MINT, &p)?;
    assert_eq!(
        ords(&page),
        [
            format!("{HOUR}:1:0"),
            format!("{OPEN}:0:0"),
            format!("{OPEN}:1:0"),
            format!("{OPEN}:2:0")
        ]
    );
    let cov = &page["coverage"];
    assert_eq!(cov["complete"], true);
    assert_eq!(cov["provisional"], true);
    assert_eq!(cov["unsealed"], true);
    assert_eq!(cov["sealedUntilMs"], OPEN * H);
    assert_eq!(cov["liveUntilMs"], OPEN * H + 30_000);
    // Same row format and identity as the live stream and as a sealed live hour.
    assert_eq!(page["items"][1]["provenance"]["collection"], "live");
    assert_eq!(page["items"][2]["side"], "sell");
    // Sealed-only reading of the same window stays partial.
    assert_eq!(
        code(query::token_operations(&mut s, MINT, &p).unwrap_err()),
        "partial_coverage"
    );
    // Beyond what the collector has received: partial, retryable shortly.
    let late = window(START, OPEN * H + 31_000, "");
    assert_eq!(
        code(query::token_operations_live(&mut s, &open, MINT, &late).unwrap_err()),
        "partial_coverage"
    );
    let partial = window(START, OPEN * H + 31_000, "&allow_partial=true");
    assert_eq!(
        query::token_operations_live(&mut s, &open, MINT, &partial)?["items"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    // The default end is what is readable now.
    let default =
        query::token_operations_live(&mut s, &open, MINT, &parse_query("allow_partial=true"))?;
    assert_eq!(default["window"]["untilMs"], OPEN * H + 30_000);
    Ok(())
}

/// The open hour has no `order.t2`: chain order is provider order there, its
/// indices unknown, and chain cursors cross from sealed to open hours.
#[test]
fn chain_order_leaves_the_open_hour_unknown_in_provider_order() -> Result<()> {
    let (dir, open) = setup()?;
    let mut s = Store::snapshot(dir.path())?;
    type PageFn = fn(&mut Store, &OpenHours, &str, &query::Params) -> Result<Value>;
    let scopes: [(PageFn, &str); 2] = [
        (query::token_operations_live, MINT),
        (query::wallet_operations_live, WALLET),
    ];
    for (page_fn, key) in scopes {
        let mut p = window(START, OPEN * H + 30_000, "&order=chain&limit=1");
        let mut seen = Vec::new();
        loop {
            let page = page_fn(&mut s, &open, key, &p)?;
            for i in page["items"].as_array().unwrap() {
                let o = &i["order"];
                assert!(o["txIndex"].is_null() && o["blockTimeMs"].is_null());
                assert_eq!(o["flags"], json!(["unknownNotCovered"]));
            }
            seen.extend(ords(&page));
            match page["nextCursor"].as_str() {
                Some(c) => p.insert("cursor".into(), c.into()),
                None => break,
            };
        }
        assert_eq!(
            seen,
            [
                format!("{HOUR}:1:0"),
                format!("{OPEN}:0:0"),
                format!("{OPEN}:1:0"),
                format!("{OPEN}:2:0")
            ]
        );
    }
    Ok(())
}

#[test]
fn wallet_scopes_volume_and_totals_include_the_open_hour() -> Result<()> {
    let (dir, open) = setup()?;
    set_rx(dir.path(), OPEN * H + 60_000)?;
    open.tick(dir.path(), query::now_ms())?;
    let mut s = Store::snapshot(dir.path())?;
    let p = window(START, OPEN * H + 30_000, "");
    let buys = query::wallet_buys_live(&mut s, &open, WALLET, &p)?;
    assert_eq!(
        ords(&buys),
        [
            format!("{HOUR}:1:0"),
            format!("{OPEN}:0:0"),
            format!("{OPEN}:2:0")
        ]
    );
    let all = query::wallet_operations_live(&mut s, &open, WALLET, &p)?;
    assert_eq!(all["items"].as_array().unwrap().len(), 4);
    let v = query::volume_search_live(
        &s,
        &open,
        &parse_query(&format!(
            "since={}&until={}",
            START / 1000,
            (OPEN * H + 60_000) / 1000
        )),
    )?;
    assert_eq!(v["items"][0]["mint"], MINT);
    assert_eq!(v["items"][0]["volume"], "5");
    assert_eq!(v["items"][0]["buys"], 3);
    assert_eq!(v["items"][0]["sells"], 1);
    // An open-hour minute alone, without any sealed volume.
    let v = query::volume_search_live(
        &s,
        &open,
        &parse_query(&format!("since={}&until={}", OPEN * 3600, OPEN * 3600 + 60)),
    )?;
    assert_eq!(v["items"][0]["volume"], "3.75");
    let t = query::token_totals_live(&mut s, &open, MINT, &Default::default())?;
    assert_eq!(t["buys"], 3);
    assert_eq!(t["sells"], 1);
    assert_eq!(t["asOfMs"], OPEN * H + 60_000);
    assert_eq!(t["scope"], "retained_sealed_and_open_hours");
    let sealed = query::token_totals(&mut s, MINT, &Default::default())?;
    assert_eq!(sealed["buys"], 1);
    Ok(())
}

#[test]
fn live_cursors_follow_new_rows_and_expire_when_the_journal_goes() -> Result<()> {
    let (dir, open) = setup()?;
    let until = OPEN * H + 60_000;
    let p = window(START, until, "&limit=2&allow_partial=true");
    let mut s = Store::snapshot(dir.path())?;
    let first = query::token_operations_live(&mut s, &open, MINT, &p)?;
    assert_eq!(ords(&first), [format!("{HOUR}:1:0"), format!("{OPEN}:0:0")]);
    let next = first["nextCursor"].as_str().unwrap().to_owned();
    let raw: Value = serde_json::from_slice(&B64.decode(&next)?)?;
    assert_eq!(raw["generation"], "live");
    // Rows flushed after the first page are visible to the next one.
    append(dir.path(), OPEN, &[live_row(OPEN, 3, true)])?;
    set_rx(dir.path(), until)?;
    open.tick(dir.path(), query::now_ms())?;
    // The cursor carries its window: no need to repeat since/until.
    let mut q = parse_query("limit=10&allow_partial=true");
    q.insert("cursor".into(), next.clone());
    let second = query::token_operations_live(&mut s, &open, MINT, &q)?;
    assert_eq!(
        ords(&second),
        [
            format!("{OPEN}:1:0"),
            format!("{OPEN}:2:0"),
            format!("{OPEN}:3:0")
        ]
    );
    assert_eq!(second["coverage"]["complete"], true);
    assert_eq!(second["nextCursor"], Value::Null);
    // Journal removed without a seal (or index unavailable): the cursor expires.
    fs::remove_file(journal(dir.path(), OPEN))?;
    open.tick(dir.path(), query::now_ms())?;
    let mut s = Store::snapshot(dir.path())?;
    assert_eq!(
        code(query::token_operations_live(&mut s, &open, MINT, &q).unwrap_err()),
        "cursor_expired"
    );
    let gone = query::token_operations_live(&mut s, &open, MINT, &p)?;
    assert_eq!(gone["partial"], true);
    assert_eq!(gone["coverage"]["liveUntilMs"], Value::Null);
    Ok(())
}

#[test]
fn seal_from_journal_keeps_live_cursors_but_archive_repair_expires_them() -> Result<()> {
    // The hour is now sealed with the journal's lines.
    let rows: Vec<Value> = (0..3).map(|l| live_row(HOUR, l, true)).collect();
    let dir = fixture(&rows)?;
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    db.execute(
        "UPDATE hours SET receipt=?1",
        [json!({"identity":"(hour, _liveLine)"}).to_string()],
    )?;
    let (since, until) = (START, START + H);
    let scope = format!("false:false:{MINT}:{since}:{until}");
    let c = B64.encode(
        json!({"v":2,"scope":scope,"since":since,"until":until,"h":HOUR,"line":0,"op":0,"generation":"live"})
            .to_string(),
    );
    let mut q = parse_query("");
    q.insert("cursor".into(), c);
    let open = OpenHours::new();
    let mut s = Store::snapshot(dir.path())?;
    let page = query::token_operations_live(&mut s, &open, MINT, &q)?;
    assert_eq!(ords(&page), [format!("{HOUR}:1:0"), format!("{HOUR}:2:0")]);
    drop(s);
    // Repair: the archive replaced the hour, lines are renumbered.
    db.execute("UPDATE hours SET receipt='archive'", [])?;
    let mut s = Store::snapshot(dir.path())?;
    assert_eq!(
        code(query::token_operations_live(&mut s, &open, MINT, &q).unwrap_err()),
        "cursor_expired"
    );
    // Handoff hour: valid only if the seal kept no withheld window row.
    for (receipt, ok) in [
        (
            json!({"identity":"(hour, _liveLine)","handoff_ms":HOUR * H}),
            false,
        ),
        (
            json!({"identity":"(hour, _liveLine)","handoff_ms":HOUR * H,"handoff_window_kept":1}),
            false,
        ),
        (
            json!({"identity":"(hour, _liveLine)","handoff_ms":HOUR * H,"handoff_window_kept":0}),
            true,
        ),
        (
            json!({"identity":"(hour, _liveLine)","handoff_ms":(HOUR - 1) * H}),
            true,
        ),
    ] {
        drop(s);
        db.execute("UPDATE hours SET receipt=?1", [receipt.to_string()])?;
        s = Store::snapshot(dir.path())?;
        let r = query::token_operations_live(&mut s, &open, MINT, &q);
        assert_eq!(r.is_ok(), ok, "{receipt}");
        if !ok {
            assert_eq!(code(r.unwrap_err()), "cursor_expired");
        }
    }
    Ok(())
}

#[test]
fn open_hour_withholds_handoff_window_rows() -> Result<()> {
    let dir = fixture(&[row(1, true)])?;
    // Lines 0 and 1 are stamped before the handoff (window rows).
    fs::write(
        dir.path().join("live/handoff_ms"),
        (OPEN * H + 2000).to_string(),
    )?;
    let rows: Vec<Value> = (0..4).map(|l| live_row(OPEN, l, true)).collect();
    append(dir.path(), OPEN, &rows)?;
    set_rx(dir.path(), OPEN * H + 30_000)?;
    let open = OpenHours::new();
    open.tick(dir.path(), query::now_ms())?;
    let mut s = Store::snapshot(dir.path())?;
    let p = window(START, OPEN * H + 30_000, "&allow_partial=true");
    let page = query::token_operations_live(&mut s, &open, MINT, &p)?;
    assert_eq!(
        ords(&page),
        [
            format!("{HOUR}:1:0"),
            format!("{OPEN}:2:0"),
            format!("{OPEN}:3:0")
        ]
    );
    Ok(())
}

#[test]
fn sealed_snapshot_wins_and_rewritten_or_torn_journals_stay_consistent() -> Result<()> {
    let (dir, open) = setup()?;
    let path = journal(dir.path(), OPEN);
    // A torn trailing frame is ignored until complete.
    let mut torn = frame(&[live_row(OPEN, 3, true)]);
    torn.truncate(torn.len() - 3);
    OpenOptions::new()
        .append(true)
        .open(&path)?
        .write_all(&torn)?;
    open.tick(dir.path(), query::now_ms())?;
    let mut s = Store::snapshot(dir.path())?;
    let p = window(START, OPEN * H + 30_000, "");
    assert_eq!(
        query::token_operations_live(&mut s, &open, MINT, &p)?["items"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    // Crash recovery rewrites the journal (new inode) with the same lines.
    let rewritten = path.with_extension("new");
    fs::write(
        &rewritten,
        frame(&[
            live_row(OPEN, 0, true),
            live_row(OPEN, 1, false),
            live_row(OPEN, 2, true),
        ]),
    )?;
    fs::rename(&rewritten, &path)?;
    open.tick(dir.path(), query::now_ms())?;
    let page = query::token_operations_live(&mut s, &open, MINT, &p)?;
    assert_eq!(
        ords(&page),
        [
            format!("{HOUR}:1:0"),
            format!("{OPEN}:0:0"),
            format!("{OPEN}:1:0"),
            format!("{OPEN}:2:0")
        ]
    );
    assert_eq!(page["coverage"]["complete"], true);
    // The cache does not decode a frame twice.
    let again = query::token_operations_live(&mut s, &open, MINT, &p)?;
    assert_eq!(again["workCost"]["journalFramesDecoded"], 0);
    // A sealed snapshot of the same hour is read instead of the journal.
    let sealed = fixture(&[live_row(HOUR, 0, true)])?;
    append(
        sealed.path(),
        HOUR,
        &[live_row(HOUR, 0, true), live_row(HOUR, 1, true)],
    )?;
    set_rx(sealed.path(), OPEN * H)?;
    let o2 = OpenHours::new();
    o2.tick(sealed.path(), query::now_ms())?;
    let mut s2 = Store::snapshot(sealed.path())?;
    let page = query::token_operations_live(&mut s2, &o2, MINT, &window(START, START + H, ""))?;
    assert_eq!(ords(&page), [format!("{HOUR}:0:0")]);
    assert_eq!(page["coverage"]["provisional"], false);
    Ok(())
}

/// Fixed clock for the tick-driven tests below.
const NOW: i64 = OPEN * H + 120_000;

fn sealed_path(dir: &Path, hour: i64) -> PathBuf {
    dir.join(format!("live/sealed/{}.jsonl.zst", hour_name(hour * H)))
}
fn no_sealed() -> std::collections::HashMap<i64, String> {
    Default::default()
}

/// Sealed hour HOUR (line 0) with its journal still indexed (lines 0 and 1).
fn sealed_with_journal() -> Result<(tempfile::TempDir, OpenHours)> {
    let dir = fixture(&[live_row(HOUR, 0, true)])?;
    append(
        dir.path(),
        HOUR,
        &[live_row(HOUR, 0, true), live_row(HOUR, 1, true)],
    )?;
    set_rx(dir.path(), OPEN * H)?;
    let open = OpenHours::new();
    open.tick(dir.path(), NOW)?;
    Ok((dir, open))
}

#[test]
fn moved_journal_lingers_then_expires_and_frames_fall_back_to_sealed_dir() -> Result<()> {
    let (dir, open) = sealed_with_journal()?;
    let before = open.postings(HOUR, MINT, false).unwrap();
    fs::rename(journal(dir.path(), HOUR), sealed_path(dir.path(), HOUR))?;
    // Postings taken before the move still read through the sealed/ fallback.
    let (raw, decoded) = open.frame(&before, before.refs[0].frame)?;
    assert!(decoded && !raw.is_empty());
    open.tick(dir.path(), NOW)?;
    let p = open.postings(HOUR, MINT, false).unwrap();
    assert_eq!(p.refs.len(), 2);
    open.tick(dir.path(), NOW + 59_999)?;
    assert!(open.postings(HOUR, MINT, false).is_some());
    open.tick(dir.path(), NOW + 60_000)?;
    assert!(open.postings(HOUR, MINT, false).is_none());
    Ok(())
}

#[test]
fn sealed_hour_wins_over_a_lingering_journal() -> Result<()> {
    let (dir, open) = sealed_with_journal()?;
    fs::rename(journal(dir.path(), HOUR), sealed_path(dir.path(), HOUR))?;
    open.tick(dir.path(), NOW)?;
    assert!(open.postings(HOUR, MINT, false).is_some());
    let mut s = Store::snapshot(dir.path())?;
    let page = query::token_operations_live(&mut s, &open, MINT, &window(START, START + H, ""))?;
    assert_eq!(ords(&page), [format!("{HOUR}:0:0")]);
    assert_eq!(page["coverage"]["provisional"], false);
    Ok(())
}

#[test]
fn frame_of_a_replaced_journal_is_storage_busy() -> Result<()> {
    let dir = fixture(&[row(1, true)])?;
    append(dir.path(), OPEN, &[live_row(OPEN, 0, true)])?;
    let open = OpenHours::new();
    open.tick(dir.path(), NOW)?;
    let p = open.postings(OPEN, MINT, false).unwrap();
    let path = journal(dir.path(), OPEN);
    let tmp = path.with_extension("new");
    fs::write(&tmp, frame(&[live_row(OPEN, 0, true)]))?;
    fs::rename(&tmp, &path)?;
    let e = open
        .frame(&p, 0)
        .unwrap_err()
        .downcast::<ApiError>()
        .unwrap();
    assert_eq!((e.status, e.code), (503, "storage_busy"));
    Ok(())
}

#[test]
fn corrupt_complete_frame_breaks_the_hour() -> Result<()> {
    let dir = fixture(&[row(1, true)])?;
    append(dir.path(), OPEN, &[live_row(OPEN, 0, true)])?;
    let open = OpenHours::new();
    open.tick(dir.path(), NOW)?;
    assert!(open.coverage(&no_sealed()).hours.contains(&OPEN));
    let bad = zstd::stream::encode_all(&b"{not json\n"[..], 0)?;
    OpenOptions::new()
        .append(true)
        .open(journal(dir.path(), OPEN))?
        .write_all(&bad)?;
    open.tick(dir.path(), NOW)?;
    assert!(!open.coverage(&no_sealed()).hours.contains(&OPEN));
    // Later valid frames do not unbreak it.
    append(dir.path(), OPEN, &[live_row(OPEN, 1, true)])?;
    open.tick(dir.path(), NOW)?;
    assert!(!open.coverage(&no_sealed()).hours.contains(&OPEN));
    Ok(())
}

#[test]
fn only_the_newest_open_hours_are_indexed() -> Result<()> {
    use token_history::serve::open::MAX_OPEN_HOURS;
    let dir = fixture(&[row(1, true)])?;
    let n = MAX_OPEN_HOURS as i64 + 2;
    for h in OPEN..OPEN + n {
        append(dir.path(), h, &[live_row(h, 0, true)])?;
    }
    let open = OpenHours::new();
    open.tick(dir.path(), NOW)?;
    let hours: Vec<i64> = open.coverage(&no_sealed()).hours.into_iter().collect();
    assert_eq!(hours, (OPEN + 2..OPEN + n).collect::<Vec<_>>());
    Ok(())
}

/// Every page of a wallet scope through the live routes, errors included,
/// without `workCost` (the wallet file decodes fewer blocks by design), and
/// the number of sealed hours `wallets.t2` served over all pages.
fn wallet_pages_of(
    dir: &Path,
    open: &OpenHours,
    wallet: &str,
    buys: bool,
    mut p: query::Params,
) -> Result<(Vec<Value>, u64)> {
    let mut pages = Vec::new();
    let mut file_hours = 0;
    loop {
        let mut s = Store::snapshot(dir)?;
        let v = if buys {
            query::wallet_buys_live(&mut s, open, wallet, &p)
        } else {
            query::wallet_operations_live(&mut s, open, wallet, &p)
        };
        let mut v = match v {
            Ok(v) => v,
            Err(e) => {
                let e = e.downcast::<ApiError>()?;
                pages.push(json!({"error":e.code,"status":e.status,"detail":e.detail}));
                return Ok((pages, file_hours));
            }
        };
        file_hours += v["workCost"]["walletFileHours"].as_u64().unwrap();
        v.as_object_mut().unwrap().remove("workCost");
        let next = v["nextCursor"].as_str().map(str::to_owned);
        pages.push(v);
        match next {
            Some(c) => p.insert("cursor".into(), c),
            None => return Ok((pages, file_hours)),
        };
    }
}
fn wallet_pages(
    dir: &Path,
    open: &OpenHours,
    buys: bool,
    p: query::Params,
) -> Result<(Vec<Value>, u64)> {
    wallet_pages_of(dir, open, WALLET, buys, p)
}

#[test]
fn wallet_file_and_block_scan_agree_across_sealed_and_open_hours() -> Result<()> {
    let dir = fixture(&[row(1, true), row(2, false), row(3, true)])?;
    let live: Vec<Value> = (0..5).map(|l| live_row(OPEN, l, l % 2 == 0)).collect();
    append(dir.path(), OPEN, &live[..3])?;
    append(dir.path(), OPEN, &live[3..])?;
    set_rx(dir.path(), OPEN * H + 30_000)?;
    let open = OpenHours::new();
    open.tick(dir.path(), query::now_ms())?;
    let variants: Vec<(bool, query::Params)> = [false, true]
        .into_iter()
        .flat_map(|buys| {
            [1, 2, 3, 10].map(|limit| {
                (
                    buys,
                    window(START, OPEN * H + 30_000, &format!("&limit={limit}")),
                )
            })
        })
        .collect();
    let mut scan = Vec::new();
    for (buys, p) in &variants {
        let (pages, file_hours) = wallet_pages(dir.path(), &open, *buys, p.clone())?;
        assert_eq!(file_hours, 0, "no wallet file: block scan only");
        scan.push(pages);
    }
    // A cursor emitted by the block scan, to continue on the wallet file.
    let mut s = Store::snapshot(dir.path())?;
    let first = query::wallet_operations_live(&mut s, &open, WALLET, &variants[0].1)?;
    drop(s);
    with_wallet_files(dir.path())?;
    for ((buys, p), before) in variants.iter().zip(&scan) {
        let (pages, file_hours) = wallet_pages(dir.path(), &open, *buys, p.clone())?;
        assert_eq!(&pages, before);
        // HOUR is sealed and read from its wallet file; OPEN never is.
        assert!(file_hours >= 1, "the wallet file served the sealed hour");
    }
    // Sealed rows from the wallet file, then the open hour from its journal.
    let all: Vec<String> = scan[3].iter().flat_map(ords).collect();
    assert_eq!(all.len(), 8);
    assert!(all[..3].iter().all(|o| o.starts_with(&format!("{HOUR}:"))));
    assert!(all[3..].iter().all(|o| o.starts_with(&format!("{OPEN}:"))));
    let mut q = variants[0].1.clone();
    q.insert(
        "cursor".into(),
        first["nextCursor"].as_str().unwrap().into(),
    );
    let (rest, file_hours) = wallet_pages(dir.path(), &open, false, q)?;
    assert_eq!(rest, scan[0][1..]);
    // Pages 2-3 read HOUR:2 and HOUR:3; page 4 revisits HOUR after its cursor.
    assert_eq!(
        file_hours, 3,
        "every page touching HOUR used the wallet file"
    );
    // The postings path decodes only the blocks of the wallet's rows.
    let mut s = Store::snapshot(dir.path())?;
    query::wallet_operations_live(&mut s, &open, WALLET, &window(START, START + H, "&limit=1"))?;
    assert_eq!(s.blocks_read, 3);
    Ok(())
}

#[test]
fn live_wallet_cursor_crosses_the_seal_onto_the_wallet_file() -> Result<()> {
    let (since, until) = (START, START + 30_000);
    let rows: Vec<Value> = (0..4).map(|l| live_row(HOUR, l, l % 2 == 0)).collect();
    // While HOUR is open: page one comes from its journal.
    let before = fixture(&[row(1, true)])?;
    let db = rusqlite::Connection::open(before.path().join("index.sqlite"))?;
    db.execute_batch("DELETE FROM hours; DELETE FROM blocks; DELETE FROM token_blocks; DELETE FROM token_curves;")?;
    fs::remove_dir_all(before.path().join("hours"))?;
    append(before.path(), HOUR, &rows)?;
    set_rx(before.path(), until)?;
    let open = OpenHours::new();
    open.tick(before.path(), query::now_ms())?;
    let p = window(since, until, "&limit=2");
    let first =
        query::wallet_operations_live(&mut Store::snapshot(before.path())?, &open, WALLET, &p)?;
    assert_eq!(ords(&first), [format!("{HOUR}:0:0"), format!("{HOUR}:1:0")]);
    let cursor = first["nextCursor"].as_str().unwrap().to_owned();
    let raw: Value = serde_json::from_slice(&B64.decode(&cursor)?)?;
    assert_eq!(
        (
            raw["generation"].as_str(),
            raw["since"].as_i64(),
            raw["until"].as_i64()
        ),
        (Some("live"), Some(since), Some(until))
    );
    // HOUR is now sealed from the same journal, then indexed.
    let after = fixture(&rows)?;
    let db = rusqlite::Connection::open(after.path().join("index.sqlite"))?;
    let none = OpenHours::new();
    let mut q = parse_query("");
    q.insert("cursor".into(), cursor);
    let page = |q: &query::Params| -> Result<(Value, u64)> {
        let mut s = Store::snapshot(after.path())?;
        let mut v = query::wallet_operations_live(&mut s, &none, WALLET, q)?;
        let file_hours = v["workCost"]["walletFileHours"].as_u64().unwrap();
        v.as_object_mut().unwrap().remove("workCost");
        Ok((v, file_hours))
    };
    for (kept, ok) in [(None, true), (Some(0), true), (Some(1), false)] {
        let mut receipt = json!({"identity":"(hour, _liveLine)","handoff_ms":HOUR * H});
        match kept {
            Some(k) => receipt["handoff_window_kept"] = k.into(),
            None => receipt["handoff_ms"] = ((HOUR - 1) * H).into(),
        }
        db.execute("UPDATE hours SET receipt=?1", [receipt.to_string()])?;
        // The receipt, `handoff_window_kept` included, is part of the hour
        // revision: the wallet file built before is stale.
        let scan = page(&q);
        with_wallet_files(after.path())?;
        let table = page(&q);
        if ok {
            let ((table, by_file), (scan, by_scan)) = (table?, scan?);
            assert_eq!(ords(&table), [format!("{HOUR}:2:0"), format!("{HOUR}:3:0")]);
            assert_eq!(table["nextCursor"], Value::Null);
            assert_eq!(table, scan);
            assert_eq!(
                (by_scan, by_file),
                (0, 1),
                "stale revision scans, a current file is read"
            );
            let mut s = Store::snapshot(after.path())?;
            query::wallet_operations_live(&mut s, &none, WALLET, &q)?;
            assert_eq!(
                s.blocks_read, 3,
                "postings: the wallet's rows from the cursor on"
            );
        } else {
            assert_eq!(code(scan.unwrap_err()), "cursor_expired");
            assert_eq!(code(table.unwrap_err()), "cursor_expired");
        }
    }
    Ok(())
}

/// A rejected operation of the wallet and one of another trader, in the same
/// row (same block or frame), in a sealed hour and in the open hour.
#[test]
fn rejected_operations_count_the_same_on_wallet_file_block_scan_and_open_hours() -> Result<()> {
    let other = bs58::encode([8u8; 32]).into_string();
    let rejected = |mut r: Value, other_too: bool| {
        let mut mine = r["breakdown"][0].clone();
        mine["tokenAmount"] = "invalid".into();
        let mut theirs = mine.clone();
        theirs["trader"] = other.clone().into();
        let ops = r["breakdown"].as_array_mut().unwrap();
        ops.push(mine);
        if other_too {
            ops.push(theirs);
        }
        r
    };
    let dir = fixture(&[rejected(row(1, true), true), row(2, false), row(3, true)])?;
    append(
        dir.path(),
        OPEN,
        &[
            live_row(OPEN, 0, true),
            rejected(live_row(OPEN, 1, false), false),
            live_row(OPEN, 2, true),
        ],
    )?;
    set_rx(dir.path(), OPEN * H + 30_000)?;
    let open = OpenHours::new();
    open.tick(dir.path(), query::now_ms())?;
    let mut variants = Vec::new();
    for wallet in [WALLET, other.as_str()] {
        for buys in [false, true] {
            for limit in [1, 2, 3, 10] {
                for partial in ["", "&allow_partial=true"] {
                    let extra = format!("&limit={limit}{partial}");
                    variants.push((wallet, buys, window(START, OPEN * H + 30_000, &extra)));
                }
            }
        }
    }
    let run = |by_file: bool| -> Result<Vec<Vec<Value>>> {
        let mut out = Vec::new();
        for (wallet, buys, p) in &variants {
            let (pages, file_hours) = wallet_pages_of(dir.path(), &open, wallet, *buys, p.clone())?;
            if !by_file {
                assert_eq!(file_hours, 0);
            } else if pages.iter().any(|v| v["error"].is_null()) {
                assert!(file_hours >= 1, "wallet file served HOUR for {wallet}");
            }
            out.push(pages);
        }
        Ok(out)
    };
    let scan = run(false)?;
    with_wallet_files(dir.path())?;
    assert_eq!(run(true)?, scan);
    let skipped = |pages: &[Value]| -> Vec<(u64, bool)> {
        pages
            .iter()
            .map(|v| {
                let c = &v["coverage"];
                (
                    c["normalizationSkipped"].as_u64().unwrap_or(0),
                    c["complete"] == true,
                )
            })
            .collect()
    };
    // Whole window, one page: the wallet's two rejected ops, the other's one.
    let all = window(START, OPEN * H + 30_000, "&limit=10&allow_partial=true");
    let (mine, _) = wallet_pages(dir.path(), &open, false, all.clone())?;
    assert_eq!(skipped(&mine), [(2, false)]);
    let (theirs, _) = wallet_pages_of(dir.path(), &open, &other, false, all)?;
    assert_eq!(skipped(&theirs), [(1, false)]);
    assert_eq!(theirs[0]["items"], json!([]));
    // Without allow_partial the wallet's own rejected op is still refused.
    let (strict, _) = wallet_pages(
        dir.path(),
        &open,
        false,
        window(START, OPEN * H + 30_000, ""),
    )?;
    assert_eq!(strict[0]["error"], "partial_coverage");
    // Page by page: a rejected op counts only once the page reaches it.
    let (pages, _) = wallet_pages(
        dir.path(),
        &open,
        false,
        window(START, OPEN * H + 30_000, "&limit=1&allow_partial=true"),
    )?;
    let per_page = skipped(&pages);
    assert_eq!(
        per_page[0],
        (0, true),
        "HOUR:1:0 only, before its rejected op"
    );
    assert_eq!(per_page.iter().map(|p| p.0).sum::<u64>(), 2);
    Ok(())
}

#[test]
fn metadata_prefers_the_last_row_of_the_newest_open_hour() -> Result<()> {
    let named = |mut r: Value, name: &str| {
        r["name"] = name.into();
        r["symbol"] = name.to_uppercase().into();
        r
    };
    let dir = fixture(&[named(row(1, true), "sealed")])?;
    // Sealed hours only: the names of the sealed rows.
    let mut s = Store::snapshot(dir.path())?;
    let sealed = query::token_totals(&mut s, MINT, &Default::default())?;
    assert_eq!(sealed["metadata"]["name"], "sealed");
    assert_eq!(sealed["metadata"]["source"], "sealed");
    assert_eq!(sealed["metadata"]["decimals"], 6);
    assert_eq!(sealed["metadata"]["uri"], Value::Null);
    append(
        dir.path(),
        OPEN,
        &[
            named(live_row(OPEN, 0, true), "first"),
            named(live_row(OPEN, 2, true), "last"),
        ],
    )?;
    append(
        dir.path(),
        OPEN,
        &[named(live_row(OPEN, 1, false), "middle")],
    )?;
    set_rx(dir.path(), OPEN * H + 30_000)?;
    let open = OpenHours::new();
    open.tick(dir.path(), query::now_ms())?;
    let mut s = Store::snapshot(dir.path())?;
    let t = query::token_totals_live(&mut s, &open, MINT, &Default::default())?;
    assert_eq!(t["metadata"]["name"], "last");
    assert_eq!(t["metadata"]["symbol"], "LAST");
    assert_eq!(t["metadata"]["source"], "open");
    assert_eq!(t["metadata"]["asOfMs"], OPEN * H + 2000);
    assert_eq!(t["metadata"]["namesTruncated"], false);
    let info = query::token_info_live(&mut s, &open, MINT)?;
    assert_eq!(info["metadata"], t["metadata"]);
    // Sealed hours only: the sealed row.
    let sealed = query::token_info(&mut s, MINT)?;
    assert_eq!(sealed["metadata"]["name"], "sealed");
    assert_eq!(sealed["metadata"]["source"], "sealed");
    assert_eq!(sealed["metadata"]["decimals"], 6);
    assert_eq!(sealed["metadata"]["uri"], Value::Null);
    Ok(())
}
