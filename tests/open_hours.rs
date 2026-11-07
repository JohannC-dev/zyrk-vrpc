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
        [format!("{HOUR}:1:0"), format!("{OPEN}:0:0"), format!("{OPEN}:2:0")]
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
        [format!("{OPEN}:1:0"), format!("{OPEN}:2:0"), format!("{OPEN}:3:0")]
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
    Ok(())
}

#[test]
fn sealed_snapshot_wins_and_rewritten_or_torn_journals_stay_consistent() -> Result<()> {
    let (dir, open) = setup()?;
    let path = journal(dir.path(), OPEN);
    // A torn trailing frame is ignored until complete.
    let mut torn = frame(&[live_row(OPEN, 3, true)]);
    torn.truncate(torn.len() - 3);
    OpenOptions::new().append(true).open(&path)?.write_all(&torn)?;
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
    assert_eq!(ords(&page).len(), 4);
    assert_eq!(page["coverage"]["complete"], true);
    // The cache does not decode a frame twice.
    let again = query::token_operations_live(&mut s, &open, MINT, &p)?;
    assert_eq!(again["workCost"]["journalFramesDecoded"], 0);
    // A sealed snapshot of the same hour is read instead of the journal.
    let sealed = fixture(&[live_row(HOUR, 0, true)])?;
    append(sealed.path(), HOUR, &[live_row(HOUR, 0, true), live_row(HOUR, 1, true)])?;
    set_rx(sealed.path(), OPEN * H)?;
    let o2 = OpenHours::new();
    o2.tick(sealed.path(), query::now_ms())?;
    let mut s2 = Store::snapshot(sealed.path())?;
    let page = query::token_operations_live(&mut s2, &o2, MINT, &window(START, START + H, ""))?;
    assert_eq!(ords(&page), [format!("{HOUR}:0:0")]);
    assert_eq!(page["coverage"]["provisional"], false);
    Ok(())
}
