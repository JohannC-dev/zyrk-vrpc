//! Rebuild requests: hours already sealed imported again from their provider
//! archive, so that what the import adds today (router hops, …) also exists
//! for past hours.
//!
//! A request is a line `<hour> rebuild:<id>` of `live/repair_requests`
//! (`history2 rebuild-hours`), `id` chosen by the operator (`r1`, …): a
//! new id asks the hours again, even those a gap, a chain patch or an
//! earlier rebuild already sealed again. The writer serves it like a gap
//! repair (same import: chain patch, live rows kept), and the archive
//! import that serves it, or any later one of the hour, marks it done in
//! `live/repaired`.
//!
//! Throttled, so live sealing never falls behind: one rebuild per writer
//! pass at most, only when no live hour waits for its seal, no gap or chain
//! request could be served, the next live seal is more than
//! [`SEAL_GUARD_MS`] away, and [`MIN_GAP_ENV`] seconds have passed since
//! the end of the previous rebuild. A failure or an archive not published
//! delays only its own hour ([`State`]); the wallet day index of a day with
//! rebuilds pending is built once they are done ([`pending_days`]).
use super::*;

/// Tag prefix of a rebuild request.
pub(super) const TAG: &str = "rebuild:";
/// Minimum spacing in seconds between the end of a rebuild and the start
/// of the next one.
pub(super) const MIN_GAP_ENV: &str = "TOKEN_HISTORY_REBUILD_MIN_GAP_S";
const DEFAULT_MIN_GAP_S: i64 = 120;
/// No rebuild starts when the next live hour becomes sealable within this
/// long (a rebuild takes minutes; the seal must not wait for it).
pub(super) const SEAL_GUARD_MS: i64 = 15 * 60_000;
/// Timeout of a day manifest read for a rebuild (the provider slow or
/// down: the pass goes on, live sealing does not wait).
pub(super) const MANIFEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(45);
/// End time (ms) of the last rebuild, for the spacing.
const LAST_FILE: &str = "live/rebuild_last_ms";

/// A rebuild tag: `rebuild:` and 1 to 16 characters among letters, digits,
/// `-` and `_`.
pub(super) fn is_rebuild(tag: &str) -> bool {
    tag.strip_prefix(TAG).is_some_and(valid_id)
}

fn valid_id(id: &str) -> bool {
    (1..=16).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

pub(super) fn min_gap_ms() -> i64 {
    std::env::var(MIN_GAP_ENV)
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|s| *s >= 0)
        .unwrap_or(DEFAULT_MIN_GAP_S)
        * 1000
}

fn last_end(dir: &Path) -> Option<i64> {
    fs::read_to_string(dir.join(LAST_FILE))
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// Records the end of a rebuild (the spacing starts there).
pub(super) fn stamp(dir: &Path, now: i64) -> Result<()> {
    let p = dir.join(LAST_FILE);
    fs::write(p.with_extension("tmp"), now.to_string())?;
    fs::rename(p.with_extension("tmp"), p)?;
    Ok(())
}

/// When the next live hour becomes sealable after `now` (the writer seals
/// hour `h` from `(h + 1) h + GRACE + 30 s`).
fn next_seal_ms(now: i64) -> i64 {
    let lag = GRACE_MS + 30_000;
    ((now - lag).div_euclid(HOUR_MS) + 1) * HOUR_MS + lag
}

/// Whether a rebuild may start now: nothing of higher priority this pass
/// (`busy`: a live hour waiting for its seal, a gap or chain request
/// served), the next live seal far enough, the spacing passed.
pub(super) fn may_start(dir: &Path, busy: bool, now: i64, min_gap_ms: i64) -> bool {
    !busy
        && (next_seal_ms(now) - now > SEAL_GUARD_MS || no_guard())
        && last_end(dir).is_none_or(|t| now < t || now - t >= min_gap_ms)
}

#[cfg(test)]
thread_local! {
    /// Tests: the 15 min guard before a live seal is ignored.
    pub(super) static NO_GUARD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
fn no_guard() -> bool {
    #[cfg(test)]
    return NO_GUARD.with(|g| g.get());
    #[cfg(not(test))]
    false
}

/// Whether rebuild request `tag` of hour `h` is served now. An hour past
/// the retention: done, never imported (never an old hour brought back).
/// An hour not stored: waits (the archive catch-up or the live seal stores
/// it, and the archive import answers the request).
pub(super) fn gate(dir: &Path, db: &Connection, h: i64, tag: &str, now: i64) -> Result<bool> {
    if h * HOUR_MS < token_history::ingestion::retention_start(dir, now) {
        chain_backfill::append_lines(&dir.join("live/repaired"), &[format!("{h} {tag}")])?;
        return Ok(false);
    }
    hour_present(db, h)
}

/// Permanent failures of a rebuild before it is given up (done, logged): a
/// broken archive never holds the other rebuilds back for good. Transient
/// ones (network, provider 5xx/429, a full disk, a busy index) only delay
/// it, up to [`MAX_ATTEMPTS`] tries in all.
const MAX_FAILURES: u32 = 3;
/// Tries of one rebuild in all (transient failures included).
const MAX_ATTEMPTS: u32 = 20;
/// First wait after a failure, doubled at each further one, at most
/// [`MAX_BACKOFF_MS`].
const FAILURE_BACKOFF_MS: i64 = 10 * 60_000;
const MAX_BACKOFF_MS: i64 = 6 * HOUR_MS;
/// An archive not published (or a manifest that cannot be read) is looked
/// for again after this long.
const UNPUBLISHED_RECHECK_MS: i64 = 30 * 60_000;
/// An archive not published, or a manifest not read, this long after the
/// first look: the rebuild is done without import (`rebuild_no_archive`).
/// It bounds how long the wallet day index of its day waits.
pub(super) const UNPUBLISHED_GIVE_UP_MS: i64 = 3 * 24 * HOUR_MS;
/// Per request `"<hour> <tag>"`: failures, when to try again, since when its
/// archive is missing.
const STATE_FILE: &str = "live/rebuild_state.json";

#[derive(Default, Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct Entry {
    #[serde(default)]
    failures: u32,
    #[serde(default)]
    permanent: u32,
    #[serde(default)]
    retry_at: i64,
    #[serde(default)]
    unpublished_since: Option<i64>,
}

/// Backoff state of the pending rebuilds ([`STATE_FILE`]); entries of
/// requests done are dropped at each save.
#[derive(Default)]
pub(super) struct State(std::collections::BTreeMap<String, Entry>);

fn key(h: i64, tag: &str) -> String {
    format!("{h} {tag}")
}

/// Marks `(h, tag)` done without import; logged with `why`. A write that
/// fails is logged too (the request is tried again later).
fn give_up(dir: &Path, h: i64, tag: &str, why: Value) {
    let name = hour_name(h * HOUR_MS);
    match chain_backfill::append_lines(&dir.join("live/repaired"), &[key(h, tag)]) {
        Ok(()) => eprintln!(
            "{}",
            json!({"rebuild_given_up": name, "tag": tag, "why": why})
        ),
        Err(e) => eprintln!(
            "{}",
            json!({"rebuild_state_error": name, "tag": tag, "why": why,
                "error": format!("could not mark it done: {e:#}")})
        ),
    }
}

impl State {
    /// An unreadable file counts as empty (only delays are lost).
    pub(super) fn load(dir: &Path) -> State {
        State(
            fs::read(dir.join(STATE_FILE))
                .ok()
                .and_then(|b| serde_json::from_slice(&b).ok())
                .unwrap_or_default(),
        )
    }

    /// Saved; an error (a full disk) is logged, never returned: the writer
    /// pass goes on to the retention.
    fn save(&mut self, dir: &Path) {
        let done = chain_backfill::repair_keys(
            &fs::read_to_string(dir.join("live/repaired")).unwrap_or_default(),
        );
        self.0.retain(|k, _| {
            !chain_backfill::repair_keys(k)
                .iter()
                .next()
                .is_some_and(|k| done.contains(k))
        });
        let p = dir.join(STATE_FILE);
        let r = (|| -> Result<()> {
            fs::write(p.with_extension("tmp"), serde_json::to_vec(&self.0)?)?;
            fs::rename(p.with_extension("tmp"), &p)?;
            Ok(())
        })();
        if let Err(e) = r {
            eprintln!(
                "{}",
                json!({"rebuild_state_error": STATE_FILE, "error": format!("{e:#}")})
            );
        }
    }

    /// Whether `(h, tag)` may be tried at `now` (no backoff running).
    pub(super) fn ready(&self, h: i64, tag: &str, now: i64) -> bool {
        self.0.get(&key(h, tag)).is_none_or(|e| now >= e.retry_at)
    }

    /// The archive of `h` not published, or its manifest not read (`error`):
    /// looked for again in 30 min; either for 3 days, done.
    pub(super) fn unpublished(
        &mut self,
        dir: &Path,
        h: i64,
        tag: &str,
        now: i64,
        error: Option<&anyhow::Error>,
    ) {
        let name = hour_name(h * HOUR_MS);
        let e = self.0.entry(key(h, tag)).or_default();
        e.retry_at = now + UNPUBLISHED_RECHECK_MS;
        if let Some(err) = error {
            eprintln!(
                "{}",
                json!({"rebuild_manifest_error": name, "tag": tag, "error": format!("{err:#}")})
            );
        }
        let since = *e.unpublished_since.get_or_insert(now);
        if now - since >= UNPUBLISHED_GIVE_UP_MS {
            give_up(
                dir,
                h,
                tag,
                json!(if error.is_some() {
                    "manifest_error_3_days"
                } else {
                    "no_archive_3_days"
                }),
            );
        }
        self.save(dir);
    }

    /// A failed import of `(h, tag)`: logged, tried again after a growing
    /// wait; the third permanent failure, or the 20th try, marks it done
    /// (`rebuild_given_up`). Its hour, if removed meanwhile, is stored again
    /// by the archive catch-up.
    pub(super) fn failed(&mut self, dir: &Path, h: i64, tag: &str, err: &anyhow::Error, now: i64) {
        let name = hour_name(h * HOUR_MS);
        let transient = transient(err);
        let e = self.0.entry(key(h, tag)).or_default();
        e.failures += 1;
        e.permanent += u32::from(!transient);
        e.retry_at = now + (FAILURE_BACKOFF_MS << (e.failures - 1).min(10)).min(MAX_BACKOFF_MS);
        eprintln!(
            "{}",
            json!({"rebuild_error": name, "tag": tag, "transient": transient,
                "failures": e.failures, "permanent_failures": e.permanent,
                "retry_at_ms": e.retry_at, "error": format!("{err:#}")})
        );
        let (failures, permanent) = (e.failures, e.permanent);
        if permanent >= MAX_FAILURES {
            give_up(dir, h, tag, json!({"permanent_failures": permanent}));
        } else if failures >= MAX_ATTEMPTS {
            give_up(dir, h, tag, json!({"attempts": failures}));
        }
        self.save(dir);
    }
}

/// A failure that says nothing of the archive: the network or the provider
/// (no answer, timeouts, 5xx, 408, 429, a cut download), a full disk or
/// another local I/O error, a busy index. An archive that does not decode
/// (invalid data, unexpected end, a zstd error), a 4xx or anything else:
/// permanent.
pub(super) fn transient(err: &anyhow::Error) -> bool {
    use std::io::ErrorKind as K;
    // Any error of the provider's HTTP side but an answer 4xx (a request,
    // a body read cut: `UnexpectedEof` there is a disconnect).
    let web = |c: &(dyn std::error::Error + 'static)| {
        let io_web = c
            .downcast_ref::<std::io::Error>()
            .and_then(|io| io.get_ref())
            .and_then(|i| i.downcast_ref::<ureq::Error>());
        match c.downcast_ref::<ureq::Error>().or(io_web) {
            Some(ureq::Error::StatusCode(s)) => *s >= 500 || *s == 408 || *s == 429,
            _ => true,
        }
    };
    if err.downcast_ref::<super::DownloadError>().is_some() {
        return err.chain().all(web);
    }
    live_archives::is_busy(err)
        || err.chain().any(|c| {
            if c.downcast_ref::<ureq::Error>().is_some() {
                return web(c);
            }
            // The disk or the index's own I/O (SQLITE_FULL, IOERR, …).
            if let Some(rusqlite::Error::SqliteFailure(e, _)) = c.downcast_ref::<rusqlite::Error>()
            {
                use rusqlite::ErrorCode as C;
                return matches!(
                    e.code,
                    C::DiskFull | C::SystemIoFailure | C::CannotOpen | C::FileLockingProtocolFailed
                );
            }
            if let Some(io) = c.downcast_ref::<std::io::Error>() {
                if io
                    .get_ref()
                    .is_some_and(|i| i.downcast_ref::<ureq::Error>().is_some())
                {
                    return web(c);
                }
                // Local reads of the archive: `Other` is what zstd and the
                // line reader give for bad data, `UnexpectedEof` a cut file.
                return !matches!(io.kind(), K::InvalidData | K::UnexpectedEof | K::Other);
            }
            c.to_string().starts_with("short download")
        })
}

/// Days with a rebuild request not done: their wallet day index waits
/// (`maintenance::wallet_days_step`), built once instead of after each hour.
pub(super) fn pending_days(dir: &Path) -> std::collections::HashSet<i64> {
    let lv = dir.join("live");
    let keys =
        |f: &str| chain_backfill::repair_keys(&fs::read_to_string(lv.join(f)).unwrap_or_default());
    pending(&keys("repair_requests"), &keys("repaired"))
        .into_iter()
        .map(|(h, _)| h.div_euclid(24))
        .collect()
}

/// Rebuild requests not done, newest hour first.
pub(super) fn pending(
    req: &std::collections::BTreeSet<(i64, String)>,
    done: &std::collections::BTreeSet<(i64, String)>,
) -> Vec<(i64, String)> {
    req.iter()
        .rev()
        .filter(|k| is_rebuild(&k.1) && !done.contains(*k))
        .cloned()
        .collect()
}

fn hour_arg(a: &Args, k: &str) -> Result<i64> {
    hour_id(
        a.opt(k)
            .with_context(|| format!("{k} YYYY-MM-DD-HH is required"))?,
    )
    .with_context(|| format!("{k}: an hour YYYY-MM-DD-HH"))
}

/// `history2 rebuild-hours OUT --from YYYY-MM-DD-HH --to YYYY-MM-DD-HH --id ID
/// [--dry-run]`: asks the writer to import the stored hours of the range
/// again from their archives (one line `<hour> rebuild:<ID>` each, newest
/// first). Hours not stored, still in the live journal, past the retention
/// or already asked with this id are skipped.
pub fn run(dir: &Path, a: &Args) -> Result<()> {
    let (from, to) = (hour_arg(a, "--from")?, hour_arg(a, "--to")?);
    ensure!(from <= to, "--from is after --to");
    let id = a.opt("--id").context("--id ID is required")?;
    ensure!(
        valid_id(id),
        "--id: 1 to 16 letters, digits, '-' or '_' (got {id:?})"
    );
    let dry = a.0.iter().any(|x| x == "--dry-run");
    if !dry {
        chain_backfill::check_owner(dir)?;
    }
    let tag = format!("{TAG}{id}");
    let lines = plan(dir, from, to, &tag, now_ms())?;
    if !dry && !lines.lines.is_empty() {
        chain_backfill::append_lines(&dir.join("live/repair_requests"), &lines.lines)?;
    }
    println!(
        "{}",
        json!({"requested": lines.lines.len(), "dry_run": dry, "tag": tag,
            "skipped_not_stored": lines.not_stored, "skipped_open": lines.open,
            "skipped_past_retention": lines.old, "skipped_already_requested": lines.asked})
    );
    Ok(())
}

#[derive(Default)]
struct Plan {
    lines: Vec<String>,
    not_stored: u64,
    open: u64,
    old: u64,
    asked: u64,
}

fn plan(dir: &Path, from: i64, to: i64, tag: &str, now: i64) -> Result<Plan> {
    let s = Store::open(dir)?;
    let stored: std::collections::HashSet<i64> = in_read_tx(&s.db, || {
        Ok(s.db
            .prepare("SELECT hour FROM hours WHERE hour BETWEEN ?1 AND ?2")?
            .query_map([from, to], |r| r.get(0))?
            .collect::<Result<_, _>>()?)
    })?;
    let lv = dir.join("live");
    let mut asked = chain_backfill::repair_keys(
        &fs::read_to_string(lv.join("repair_requests")).unwrap_or_default(),
    );
    asked.extend(chain_backfill::repair_keys(
        &fs::read_to_string(lv.join("repaired")).unwrap_or_default(),
    ));
    let first = token_history::ingestion::retention_start(dir, now);
    let mut p = Plan::default();
    for h in (from..=to).rev() {
        if h * HOUR_MS < first {
            p.old += 1;
        } else if lv
            .join(format!("{}.jsonl.zst", hour_name(h * HOUR_MS)))
            .exists()
            || now < (h + 1) * HOUR_MS + GRACE_MS + 30_000
        {
            p.open += 1;
        } else if !stored.contains(&h) {
            p.not_stored += 1;
        } else if asked.contains(&(h, tag.to_owned())) {
            p.asked += 1;
        } else {
            p.lines.push(format!("{h} {tag}"));
        }
    }
    Ok(p)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store_with(d: &Path, hours: &[i64]) -> Result<token_history::index_file::Writer> {
        fs::create_dir_all(d.join("live"))?;
        let (db, _, _) = open_rw(d)?;
        for h in hours {
            db.execute(
                "INSERT INTO hours(hour,name,rows,blocks,data_bytes,sig_bytes,receipt) VALUES(?1,?2,0,0,0,0,'{}')",
                params![h, hour_name(h * HOUR_MS)],
            )?;
        }
        Ok(db)
    }

    #[test]
    fn tags_and_spacing() -> Result<()> {
        assert!(is_rebuild("rebuild:r1"));
        assert!(chain_backfill::valid_tag("rebuild:2026-12_a"));
        for bad in [
            "rebuild:",
            "rebuild:a b",
            "rebuild:a/b",
            "rebuild:0123456789abcdefg",
            "rebuilt:r1",
        ] {
            assert!(!chain_backfill::valid_tag(bad), "{bad}");
        }
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        fs::create_dir_all(d.join("live"))?;
        // Middle of an hour, far from the next seal (hh:03:30).
        let now = 500_000 * HOUR_MS + 30 * 60_000;
        assert!(may_start(d, false, now, 120_000));
        // Busy (a live hour to seal, a gap / chain request served): never.
        assert!(!may_start(d, true, now, 120_000));
        // The next seal (hh:03:30) within 15 min: not before it.
        let before_seal = 500_001 * HOUR_MS - 5 * 60_000;
        assert!(!may_start(d, false, before_seal, 120_000));
        assert!(!may_start(d, false, 500_001 * HOUR_MS + 60_000, 120_000));
        assert!(may_start(d, false, 500_001 * HOUR_MS + 4 * 60_000, 120_000));
        // Spacing from the end of the last rebuild.
        stamp(d, now)?;
        assert!(!may_start(d, false, now + 119_000, 120_000));
        assert!(may_start(d, false, now + 120_000, 120_000));
        assert!(may_start(d, false, now + 1_000, 0));
        Ok(())
    }

    /// An hour already repaired once (gap) is imported again for a rebuild
    /// id, once; a new id asks it again. Past the retention: done unserved.
    #[test]
    fn a_rebuild_reimports_a_repaired_hour_once_within_retention() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let now = now_ms();
        let h = now.div_euclid(HOUR_MS) - 48;
        let old = now.div_euclid(HOUR_MS) - 24 * 40;
        let db = store_with(d, &[h, old])?;
        let lv = d.join("live");
        chain_backfill::append_lines(&lv.join("repair_requests"), &[format!("{h}")])?;
        chain_backfill::append_lines(&lv.join("repaired"), &[format!("{h}")])?;
        chain_backfill::append_lines(
            &lv.join("repair_requests"),
            &[format!("{h} rebuild:r1"), format!("{old} rebuild:r1")],
        )?;
        let keys = |f: &str| {
            chain_backfill::repair_keys(&fs::read_to_string(lv.join(f)).unwrap_or_default())
        };
        let todo = pending(&keys("repair_requests"), &keys("repaired"));
        assert_eq!(
            todo,
            vec![(h, "rebuild:r1".to_owned()), (old, "rebuild:r1".to_owned())]
        );
        assert!(gate(d, &db, h, "rebuild:r1", now)?);
        // Past the retention, though still stored: done, not imported.
        assert!(!gate(d, &db, old, "rebuild:r1", now)?);
        assert!(keys("repaired").contains(&(old, "rebuild:r1".into())));
        // Within the retention but not stored: waits, not done.
        assert!(!gate(d, &db, h - 1, "rebuild:r1", now)?);
        assert!(!keys("repaired").contains(&(h - 1, "rebuild:r1".into())));
        // The import that served it marks it done.
        record_archive_coverage(d, &db, h, None)?;
        assert!(pending(&keys("repair_requests"), &keys("repaired")).is_empty());
        // A new id asks it again.
        chain_backfill::append_lines(&lv.join("repair_requests"), &[format!("{h} rebuild:r2")])?;
        assert_eq!(
            pending(&keys("repair_requests"), &keys("repaired")),
            vec![(h, "rebuild:r2".to_owned())]
        );
        Ok(())
    }

    /// The writer's choice: gap and chain requests first, a rebuild only
    /// when none can be served and no live hour was sealed this pass,
    /// spaced; a failing rebuild is given up after three tries.
    #[test]
    fn rebuilds_yield_to_repairs_and_live_seals_and_are_spaced() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let cur = now_ms().div_euclid(HOUR_MS);
        // Half past the previous hour: far from the next live seal.
        let now = cur * HOUR_MS - 30 * 60_000;
        let (gap, old) = (cur - 50, cur - 48);
        let db = store_with(d, &[gap, old])?;
        let lv = d.join("live");
        chain_backfill::append_lines(&lv.join("repair_requests"), &[format!("{old}")])?;
        chain_backfill::append_lines(&lv.join("repaired"), &[format!("{old}")])?;
        chain_backfill::append_lines(
            &lv.join("repair_requests"),
            &[format!("{old} rebuild:r1"), format!("{gap}")],
        )?;
        let all = &mut |_, _| Ok(true);
        let r1 = Some((old, "rebuild:r1".to_owned()));
        // A gap request that can be served comes first, sealing or not.
        assert_eq!(
            next_reimport(d, &db, &[], false, now, all)?,
            Some((gap, String::new()))
        );
        assert_eq!(
            next_reimport(d, &db, &[], true, now, all)?,
            Some((gap, String::new()))
        );
        // Its archive not published yet: the rebuild, unless a live hour
        // was sealed this pass.
        let only_old = &mut |h, _| Ok(h == old);
        assert_eq!(next_reimport(d, &db, &[], false, now, only_old)?, r1);
        assert_eq!(next_reimport(d, &db, &[], true, now, only_old)?, None);
        // The gap done: the rebuild; not within 15 min of the next seal.
        record_archive_coverage(d, &db, gap, None)?;
        assert_eq!(next_reimport(d, &db, &[], false, now, all)?, r1);
        assert_eq!(
            next_reimport(d, &db, &[], false, cur * HOUR_MS - 60_000, all)?,
            None
        );
        // Spaced from the end of the previous rebuild.
        stamp(d, now)?;
        assert_eq!(next_reimport(d, &db, &[], false, now + 60_000, all)?, None);
        assert_eq!(next_reimport(d, &db, &[], false, now + 120_000, all)?, r1);
        // Transient failures (network, I/O) back off, doubling from 10 min,
        // and never give up.
        let io = || anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        assert!(transient(&io().context("download failed")));
        assert!(!transient(&anyhow::anyhow!(
            "archive exceeds manifest size"
        )));
        for i in 0..4 {
            State::load(d).failed(d, old, "rebuild:r1", &io(), now);
            let st = State::load(d);
            assert!(!st.ready(old, "rebuild:r1", now + (10 << i) * 60_000 - 1));
            assert!(st.ready(old, "rebuild:r1", now + (10 << i) * 60_000));
        }
        assert_eq!(next_reimport(d, &db, &[], false, now + 120_000, all)?, None);
        let later = now + 7 * HOUR_MS;
        let later = later - later.rem_euclid(HOUR_MS) + 30 * 60_000;
        assert_eq!(next_reimport(d, &db, &[], false, later, all)?, r1);
        // Three permanent failures: given up (done), never retried.
        for _ in 0..3 {
            State::load(d).failed(d, old, "rebuild:r1", &anyhow::anyhow!("broken"), now);
        }
        assert_eq!(next_reimport(d, &db, &[], false, now + 120_000, all)?, None);
        Ok(())
    }

    /// Corrupt archives are permanent failures, outages transient; 20
    /// tries in all at most.
    #[test]
    fn failures_are_classified_and_bounded() -> Result<()> {
        use std::io::{Error as E, ErrorKind as K};
        let zstd_err = zstd::stream::decode_all(&b"not zstd at all"[..]).unwrap_err();
        for (e, want) in [
            (anyhow::Error::from(zstd_err).context("read archive"), false),
            (E::from(K::InvalidData).into(), false),
            (E::from(K::UnexpectedEof).into(), false),
            (anyhow::anyhow!("archive exceeds manifest size"), false),
            (ureq::Error::StatusCode(404).into(), false),
            (E::from(K::StorageFull).into(), true),
            (E::from(K::TimedOut).into(), true),
            (ureq::Error::StatusCode(503).into(), true),
            (ureq::Error::StatusCode(429).into(), true),
            (
                anyhow::Error::from(E::other(ureq::Error::StatusCode(502))),
                true,
            ),
            (anyhow::anyhow!("short download: 1 of 2"), true),
            // A peer that disconnects mid-body (ureq: `UnexpectedEof`).
            (
                anyhow::Error::from(E::new(K::UnexpectedEof, "Peer disconnected"))
                    .context(super::super::DownloadError)
                    .context("download of https://x failed"),
                true,
            ),
            (
                anyhow::Error::from(ureq::Error::StatusCode(404))
                    .context(super::super::DownloadError),
                false,
            ),
            (
                rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL),
                    None,
                )
                .into(),
                true,
            ),
            (
                rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
                    None,
                )
                .into(),
                false,
            ),
        ] {
            assert_eq!(transient(&e), want, "{e:#}");
        }
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        fs::create_dir_all(d.join("live"))?;
        let done = |h: i64| {
            chain_backfill::repair_keys(
                &fs::read_to_string(d.join("live/repaired")).unwrap_or_default(),
            )
            .contains(&(h, "rebuild:r1".to_owned()))
        };
        let full = || anyhow::Error::from(E::from(K::StorageFull));
        for i in 1..=20 {
            assert!(!done(7));
            State::load(d).failed(d, 7, "rebuild:r1", &full(), i);
        }
        assert!(done(7));
        // A manifest that does not read, or an archive not published, for
        // 3 days: done (the day's wallet index waits no longer).
        let mut st = State::load(d);
        let err = anyhow::anyhow!("manifest 503");
        st.unpublished(d, 8, "rebuild:r1", 0, Some(&err));
        st.unpublished(d, 8, "rebuild:r1", UNPUBLISHED_GIVE_UP_MS - 1, Some(&err));
        assert!(!done(8));
        st.unpublished(d, 8, "rebuild:r1", UNPUBLISHED_GIVE_UP_MS, Some(&err));
        assert!(done(8));
        st.unpublished(d, 9, "rebuild:r1", 0, None);
        st.unpublished(d, 9, "rebuild:r1", UNPUBLISHED_GIVE_UP_MS, None);
        assert!(done(9));
        // A state that cannot be saved: logged, not an error.
        fs::create_dir_all(d.join(STATE_FILE).with_extension("tmp"))?;
        State::load(d).failed(d, 10, "rebuild:r1", &full(), 0);
        Ok(())
    }

    /// The first manifest error of a pass stops the rebuild scan: a
    /// provider that hangs costs one short timeout per pass.
    #[test]
    fn a_manifest_error_stops_the_rebuild_scan_for_the_pass() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let cur = now_ms().div_euclid(HOUR_MS);
        let now = cur * HOUR_MS - 30 * 60_000;
        let (a, b) = (cur - 30, cur - 60);
        let db = store_with(d, &[a, b])?;
        chain_backfill::append_lines(
            &d.join("live/repair_requests"),
            &[format!("{a} rebuild:r1"), format!("{b} rebuild:r1")],
        )?;
        let mut asked = Vec::new();
        let failing = &mut |h, _| {
            asked.push(h);
            bail!("manifest timed out")
        };
        assert_eq!(next_reimport(d, &db, &[], false, now, failing)?, None);
        assert_eq!(asked, vec![a]);
        // That hour waits 30 min; the next pass goes to the other one.
        let all = &mut |_, _| Ok(true);
        assert_eq!(
            next_reimport(d, &db, &[], false, now, all)?,
            Some((b, "rebuild:r1".to_owned()))
        );
        Ok(())
    }

    /// A gate that fails (here `live/repaired` cannot be written): that
    /// hour is skipped, the pass gets no error (it reaches the retention).
    #[test]
    fn a_gate_error_skips_the_hour() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let cur = now_ms().div_euclid(HOUR_MS);
        let now = cur * HOUR_MS - 30 * 60_000;
        let (young, old) = (cur - 30, cur - 24 * 40);
        let db = store_with(d, &[young, old])?;
        chain_backfill::append_lines(
            &d.join("live/repair_requests"),
            &[format!("{young} rebuild:r1"), format!("{old} rebuild:r1")],
        )?;
        fs::create_dir_all(d.join("live/repaired"))?;
        assert!(gate(d, &db, old, "rebuild:r1", now).is_err());
        // The young hour not published (waits), then the old one's gate
        // fails: no error, nothing served.
        let not_young = &mut |h, _| Ok(h != young);
        assert_eq!(next_reimport(d, &db, &[], false, now, not_young)?, None);
        Ok(())
    }

    #[test]
    fn rebuild_hours_asks_stored_hours_once_and_dry_run_writes_nothing() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let now = now_ms();
        let cur = now.div_euclid(HOUR_MS);
        // Stored: cur-5, cur-4, cur-3 (cur-3 still has its journal); cur-6
        // not stored; cur-2 asked already; cur (open).
        let _db = store_with(d, &[cur - 5, cur - 4, cur - 3, cur - 2])?;
        fs::write(
            d.join("live")
                .join(format!("{}.jsonl.zst", hour_name((cur - 3) * HOUR_MS))),
            b"",
        )?;
        chain_backfill::append_lines(
            &d.join("live/repair_requests"),
            &[format!("{} rebuild:r1", cur - 2)],
        )?;
        let before = fs::read_to_string(d.join("live/repair_requests"))?;
        let p = plan(d, cur - 6, cur - 2, "rebuild:r1", now)?;
        assert_eq!(
            p.lines,
            vec![
                format!("{} rebuild:r1", cur - 4),
                format!("{} rebuild:r1", cur - 5)
            ]
        );
        assert_eq!((p.not_stored, p.asked, p.open, p.old), (1, 1, 1, 0));
        // The open hour (not sealable yet) and one past the retention.
        let p = plan(d, cur, cur, "rebuild:r1", now)?;
        assert_eq!((p.open, p.lines.len()), (1, 0));
        let p = plan(d, cur - 24 * 40, cur - 24 * 40, "rebuild:r1", now)?;
        assert_eq!((p.old, p.lines.len()), (1, 0));
        let args = |dry: bool| {
            let mut v: Vec<String> = [
                "history2",
                "rebuild-hours",
                "x",
                "--from",
                &hour_name((cur - 6) * HOUR_MS),
                "--to",
                &hour_name((cur - 2) * HOUR_MS),
                "--id",
                "r1",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect();
            if dry {
                v.push("--dry-run".into());
            }
            Args(v)
        };
        run(d, &args(true))?;
        assert_eq!(fs::read_to_string(d.join("live/repair_requests"))?, before);
        run(d, &args(false))?;
        let after =
            chain_backfill::repair_keys(&fs::read_to_string(d.join("live/repair_requests"))?);
        assert_eq!(after.len(), 3);
        // Asked once: a rerun adds nothing.
        run(d, &args(false))?;
        assert_eq!(
            chain_backfill::repair_keys(&fs::read_to_string(d.join("live/repair_requests"))?),
            after
        );
        Ok(())
    }
}
