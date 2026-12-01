//! Rows the live WebSocket gave that the provider archive lacks, kept when
//! an hour sealed from live is imported again from its archive (a gap
//! repair, a chain patch).
//!
//! The live rows of the hour are read from the stored hour (rows with
//! `_liveLine`, or kept by an earlier import: `_repairedFrom: "live"`), or,
//! when the hour is not stored (an import cut between the removal of the
//! old hour and the publication of the new one), from its sealed journal
//! (`live/sealed/<hour>.jsonl.zst`, kept while a gap repair of the hour is
//! pending). Each archive row of the import is matched to at most one live
//! row of the same pool, block and signer:
//! * both with a signature: the same signature (a provider phantom and its
//!   relanded copy are at two blocks, never matched together);
//! * otherwise (signatures dropped from the store after 2 hours): the same
//!   `txIndex` when both have one, the same kind of action (a liquidity
//!   event under any of its names) and token amounts within 3 % (the
//!   provider's two amount rules differ by the fees, `serve::amounts`).
//!
//! A live row left without archive row nor chain patch row is written after
//! the archive and patch lines with `"_repairedFrom": "live"`; a later
//! import keeps it the same way.
use super::*;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};

/// Marker value of a live row kept over an archive import.
pub(super) const REPAIRED_LIVE: &str = "live";
/// Sealed live journals waiting for their gap repair are kept at most this
/// long after their move.
pub(super) const JOURNAL_REPAIR_KEEP_MS: i64 = 72 * HOUR_MS;

fn hash<T: Hash>(t: T) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    t.hash(&mut h);
    h.finish()
}

/// Kind of action matched: trades by side, liquidity events together.
fn class(row: &Value) -> u8 {
    match row["action"].as_str() {
        Some("buy") => 1,
        Some("sell") => 2,
        Some("add" | "remove" | "changeLiquidity") => 3,
        Some("create") => 4,
        Some("migrate" | "createPool") => 5,
        _ => 0,
    }
}

/// Tokens of the row's operations (provider amounts, any rule).
fn tokens(row: &Value) -> f64 {
    let ops = row["breakdown"].as_array();
    let sum: f64 = ops
        .map(|o| {
            o.iter()
                .filter_map(|o| o["tokenAmount"].as_f64().or(o["tokenChange"].as_f64()))
                .map(f64::abs)
                .sum()
        })
        .unwrap_or(0.0);
    if sum > 0.0 {
        sum
    } else {
        row["tokenAmount"].as_f64().unwrap_or(0.0).abs()
    }
}

#[derive(Clone, Debug)]
struct Key {
    group: u64,
    sig: Option<u64>,
    tx_index: Option<u64>,
    class: u8,
    tokens: f64,
}

fn key(row: &Value) -> Key {
    let s = |k: &str| row[k].as_str().unwrap_or("");
    let pool = if s("poolId").is_empty() {
        s("mint")
    } else {
        s("poolId")
    };
    Key {
        group: hash((pool, row["block"].as_u64(), s("txSigner"))),
        sig: row["signature"].as_str().map(hash),
        tx_index: row["txIndex"].as_u64(),
        class: class(row),
        tokens: tokens(row),
    }
}

/// Whether an archive row and a live row (no signature on one side at
/// least) are the same event.
fn same_event(a: &Key, l: &Key) -> bool {
    if let (Some(x), Some(y)) = (a.tx_index, l.tx_index)
        && x != y
    {
        return false;
    }
    let close = (a.tokens - l.tokens).abs() <= 0.03 * a.tokens.abs().max(l.tokens.abs());
    a.class == l.class && close
}

enum Source {
    Store,
    Journal(std::path::PathBuf),
}

/// The live rows of one hour and which of them the archive has.
pub(super) struct LiveRows {
    hour: i64,
    source: Source,
    keys: Vec<Key>,
    matched: Vec<bool>,
    groups: HashMap<u64, Vec<u32>>,
}

/// Rows of a stored hour, in stored order.
fn store_rows(store: &mut Store, h: i64, emit: &mut dyn FnMut(&Value) -> Result<()>) -> Result<()> {
    let files = store.hour_files(h)?.context("hour not stored")?;
    for b in &files.blocks {
        for row in store.block(h, b.id)?.1 {
            emit(row)?;
        }
    }
    Ok(())
}

/// Whether a row's time is in hour `h` (the handoff window and late rows
/// belong to another hour's archive).
fn in_hour(row: &Value, h: i64) -> bool {
    row["timestamp"]
        .as_i64()
        .is_some_and(|t| t >= h * HOUR_MS && t < (h + 1) * HOUR_MS)
}

fn is_live(row: &Value) -> bool {
    row.get("_liveLine").is_some()
        || row[chain_backfill::REPAIRED_FROM].as_str() == Some(REPAIRED_LIVE)
}

pub(super) fn sealed_journal(dir: &Path, h: i64) -> std::path::PathBuf {
    dir.join("live")
        .join("sealed")
        .join(format!("{}.jsonl.zst", hour_name(h * HOUR_MS)))
}

impl LiveRows {
    /// The live rows of hour `h` of store `dir`: none when the stored hour
    /// was sealed from the archive alone (no journal either).
    pub(super) fn open(dir: &Path, h: i64) -> Result<Option<LiveRows>> {
        let mut keys = Vec::new();
        let mut source = None;
        if let Ok(mut store) = Store::open(dir)
            && let Some(row) = token_history::thp2::hour_row(&store.db, h)?
        {
            let receipt: Value = serde_json::from_str(&row.receipt).unwrap_or(Value::Null);
            let from_live = receipt["source"]
                .as_str()
                .is_some_and(|s| s.starts_with("wss://"))
                || receipt["live_rows_checked"].as_u64().is_some_and(|n| n > 0);
            if !from_live {
                return Ok(None);
            }
            store_rows(&mut store, h, &mut |r| {
                if is_live(r) && in_hour(r, h) {
                    keys.push(key(r));
                }
                Ok(())
            })?;
            source = Some(Source::Store);
        } else {
            let p = sealed_journal(dir, h);
            if p.exists() {
                read_journal(&p, &mut |r| {
                    if in_hour(&r, h) {
                        keys.push(key(&r));
                    }
                    Ok(())
                })?;
                source = Some(Source::Journal(p));
            }
        }
        let Some(source) = source else {
            return Ok(None);
        };
        let mut groups: HashMap<u64, Vec<u32>> = HashMap::new();
        for (i, k) in keys.iter().enumerate() {
            groups.entry(k.group).or_default().push(i as u32);
        }
        Ok(Some(LiveRows {
            hour: h,
            source,
            matched: vec![false; keys.len()],
            keys,
            groups,
        }))
    }

    pub(super) fn len(&self) -> usize {
        self.keys.len()
    }

    pub(super) fn source(&self) -> &'static str {
        match self.source {
            Source::Store => "store",
            Source::Journal(_) => "journal",
        }
    }

    /// Before an import: nothing matched.
    pub(super) fn reset(&mut self) {
        self.matched.iter_mut().for_each(|m| *m = false);
    }

    /// An archive row of the hour: the live row it is, if any, matched.
    pub(super) fn see(&mut self, archive_row: &Value) {
        let a = key(archive_row);
        let Some(g) = self.groups.get(&a.group) else {
            return;
        };
        let free = |i: &&u32| !self.matched[**i as usize];
        let pick = match a.sig {
            Some(s) => g
                .iter()
                .filter(free)
                .find(|&&i| self.keys[i as usize].sig == Some(s))
                .or_else(|| {
                    g.iter().filter(free).find(|&&i| {
                        let l = &self.keys[i as usize];
                        l.sig.is_none() && same_event(&a, l)
                    })
                }),
            None => g
                .iter()
                .filter(free)
                .find(|&&i| same_event(&a, &self.keys[i as usize])),
        };
        if let Some(&i) = pick {
            self.matched[i as usize] = true;
        }
    }

    /// Emits the live rows the archive lacked (but those of `skip`, the
    /// patch's `(signature, poolId, block)`; the patch rows must also have
    /// been [`see`](Self::see)n, which matches live rows without
    /// signature by content), numbered from `first_line`,
    /// marked `"_repairedFrom": "live"`. Returns how many.
    pub(super) fn emit_unmatched(
        &self,
        dir: &Path,
        first_line: u64,
        skip: &HashSet<(String, String, u64)>,
        emit: &mut dyn FnMut(Value) -> Result<()>,
    ) -> Result<u64> {
        if self.matched.iter().all(|m| *m) {
            return Ok(0);
        }
        let (mut i, mut n) = (0usize, 0u64);
        let mut each = |r: &Value| -> Result<()> {
            let k = i;
            i += 1;
            if self.matched.get(k).copied().unwrap_or(true) {
                return Ok(());
            }
            let s = |f: &str| r[f].as_str().unwrap_or("").to_owned();
            if skip.contains(&(
                s("signature"),
                s("poolId"),
                r["block"].as_u64().unwrap_or(0),
            )) {
                return Ok(());
            }
            let mut row = r.clone();
            let o = row.as_object_mut().context("live row")?;
            for f in [
                "_liveLine",
                "_receivedMs",
                "_archiveLine",
                "_namesTruncated",
                token_history::history::SIG_PREFIX,
            ] {
                o.remove(f);
            }
            o.insert(chain_backfill::REPAIRED_FROM.into(), REPAIRED_LIVE.into());
            if let Some(p) = project_archive(first_line + n, row)? {
                emit(p)?;
                n += 1;
            }
            Ok(())
        };
        match &self.source {
            Source::Store => {
                let mut store = Store::open(dir)?;
                store_rows(&mut store, self.hour, &mut |r| {
                    if is_live(r) && in_hour(r, self.hour) {
                        each(r)
                    } else {
                        Ok(())
                    }
                })?;
            }
            Source::Journal(p) => {
                read_journal(p, &mut |r| {
                    if in_hour(&r, self.hour) {
                        each(&r)
                    } else {
                        Ok(())
                    }
                })?;
            }
        }
        Ok(n)
    }
}

/// Hours with a gap repair not done yet (`live/repair_requests` lines
/// without tag, not in `live/repaired`).
pub(super) fn pending_gap_repairs(dir: &Path) -> HashSet<i64> {
    let lv = dir.join("live");
    let done =
        chain_backfill::repair_keys(&fs::read_to_string(lv.join("repaired")).unwrap_or_default());
    chain_backfill::repair_keys(&fs::read_to_string(lv.join("repair_requests")).unwrap_or_default())
        .into_iter()
        .filter(|k| k.1.is_empty() && !done.contains(k))
        .map(|k| k.0)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts() -> Opts {
        Opts {
            block_rows: 4,
            max_block_rows: MAX_BLOCK_ROWS,
            level: 1,
            sig_bytes: SIG,
            workers: 1,
            hours: usize::MAX,
        }
    }

    fn fixture_rows() -> Vec<Value> {
        let p = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/bin/history2/testdata/chain-backfill/archive-2026-11-21-14.jsonl.zst"
        );
        let raw = zstd::stream::decode_all(&fs::read(p).unwrap()[..]).unwrap();
        raw.split(|b| *b == b'\n')
            .filter(|l| !l.is_empty())
            .map(|l| serde_json::from_slice(l).unwrap())
            .collect()
    }

    /// Seals `rows` as a live hour (`_liveLine`, the live receipt).
    fn store_live(d: &Path, h: i64, rows: &[Value]) -> Result<()> {
        let (db, dict, mut persisted) = open_rw(d)?;
        let r = seal_hour(
            d,
            &hour_name(h * HOUR_MS),
            json!({"source": "wss://stream.pumpapi.io/"}).to_string(),
            None,
            &opts(),
            &dict,
            &mut |emit| {
                for (i, row) in rows.iter().enumerate() {
                    let mut v = project_archive(1, row.clone())?.unwrap();
                    let o = v.as_object_mut().unwrap();
                    o.remove("_archiveLine");
                    o.insert("_liveLine".into(), (i as u64).into());
                    o.insert("_receivedMs".into(), 1.into());
                    emit(v)?;
                }
                Ok(())
            },
        )?;
        append_hour(d, &db, &dict, &mut persisted, &r)
    }

    /// Imports hour `h` again from `archive` (as a gap repair does: staged,
    /// swapped) and returns its stored rows.
    fn reimport(d: &Path, h: i64, archive: &[Value]) -> Result<Vec<Value>> {
        let name = hour_name(h * HOUR_MS);
        let raw: String = archive.iter().map(|r| format!("{r}\n")).collect();
        let z = zstd::stream::encode_all(raw.as_bytes(), 3)?;
        let cache = d.join(chain_backfill::ARCHIVE_CACHE);
        fs::create_dir_all(&cache)?;
        fs::write(cache.join(format!("{name}.jsonl.zst")), &z)?;
        fs::write(
            cache.join(format!("{name}.sha256")),
            format!("{:x}", Sha256::digest(&z)),
        )?;
        let stage = d.join("tmp/stage");
        fs::create_dir_all(&stage)?;
        let (db, dict, mut persisted) = open_rw(d)?;
        let r = fetch_archive_hour(&stage, d, h, "no-download", z.len() as u64, &opts(), &dict)?;
        remove_hours(d, std::slice::from_ref(&name))?;
        fs::rename(stage.join("hours").join(&name), d.join("hours").join(&name))?;
        append_hour(d, &db, &dict, &mut persisted, &r)?;
        fs::remove_dir_all(&stage)?;
        let mut s = Store::open(d)?;
        let mut out = Vec::new();
        store_rows(&mut s, h, &mut |r| {
            out.push(r.clone());
            Ok(())
        })?;
        Ok(out)
    }

    fn marked(rows: &[Value]) -> Vec<&Value> {
        rows.iter()
            .filter(|r| r[chain_backfill::REPAIRED_FROM] == REPAIRED_LIVE)
            .collect()
    }

    /// A gap repair of an hour sealed from live: the row the archive lacks
    /// is kept (marked, numbered after the archive), the others are not
    /// doubled; a second import keeps it once more; a chain patch row of
    /// the same transaction takes its place.
    #[test]
    fn an_archive_import_keeps_the_live_rows_the_archive_lacks() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let rows = fixture_rows();
        let h = hour_id("2026-11-21-14")?;
        store_live(d, h, &rows)?;
        // The archive lacks `3FRr..` (a real trade the live stream had).
        let archive: Vec<Value> = rows
            .iter()
            .filter(|r| !r["signature"].as_str().unwrap().starts_with("3FRr"))
            .cloned()
            .collect();
        let stored = reimport(d, h, &archive)?;
        assert_eq!(stored.len(), rows.len());
        let kept = marked(&stored);
        assert_eq!(kept.len(), 1);
        assert!(kept[0]["signature"].as_str().unwrap().starts_with("3FRr"));
        assert_eq!(kept[0]["_archiveLine"], archive.len() as u64 + 1);
        assert!(kept[0].get("_liveLine").is_none());
        let report: Value = serde_json::from_slice(&fs::read(
            d.join("hours")
                .join(hour_name(h * HOUR_MS))
                .join("source-report.json"),
        )?)?;
        assert_eq!(report["live_rows_kept"], 1);
        // Imported again (the hour now from the archive): kept again, once.
        let stored = reimport(d, h, &archive)?;
        assert_eq!(stored.len(), rows.len());
        assert_eq!(marked(&stored).len(), 1);
        // A chain patch row of that transaction: the live copy steps aside.
        let mut p = rows
            .iter()
            .find(|r| r["signature"].as_str().unwrap().starts_with("3FRr"))
            .unwrap()
            .clone();
        p[chain_backfill::REPAIRED_FROM] = chain_backfill::REPAIRED_CHAIN.into();
        let pp = chain_backfill::patch_path(d, &hour_name(h * HOUR_MS));
        fs::create_dir_all(pp.parent().unwrap())?;
        fs::write(&pp, format!("{p}\n"))?;
        let stored = reimport(d, h, &archive)?;
        assert_eq!(stored.len(), rows.len());
        assert!(marked(&stored).is_empty());
        Ok(())
    }

    /// The writer pass serves a rebuild of an hour sealed from live and
    /// already repaired once: imported from its archive (live rows the
    /// archive lacks kept), marked done, spaced; a manifest that fails
    /// delays only that hour, the pass (and retention) goes on.
    #[test]
    fn writer_pass_rebuilds_a_repaired_hour_from_its_archive() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        // The fixture moved to two days ago (within any retention).
        let h0 = hour_id("2026-11-21-14")?;
        let h = now_ms().div_euclid(HOUR_MS) - 48;
        let shift = (h - h0) * HOUR_MS;
        let rows: Vec<Value> = fixture_rows()
            .into_iter()
            .map(|mut r| {
                for k in ["timestamp", "localTimestamp"] {
                    r[k] = (r[k].as_i64().unwrap() + shift).into();
                }
                r
            })
            .collect();
        store_live(d, h, &rows)?;
        let other = h - 1;
        store_live(d, other, &[])?;
        let lv = d.join("live");
        fs::create_dir_all(&lv)?;
        chain_backfill::append_lines(&lv.join("repair_requests"), &[format!("{h}")])?;
        chain_backfill::append_lines(&lv.join("repaired"), &[format!("{h}")])?;
        chain_backfill::append_lines(
            &lv.join("repair_requests"),
            &[format!("{h} rebuild:r1"), format!("{other} rebuild:r1")],
        )?;
        // The archive lacks the `3FRr..` trade; it is in the cache (no
        // download), announced by the manifest.
        let name = hour_name(h * HOUR_MS);
        let raw: String = rows
            .iter()
            .filter(|r| !r["signature"].as_str().unwrap().starts_with("3FRr"))
            .map(|r| format!("{r}\n"))
            .collect();
        let z = zstd::stream::encode_all(raw.as_bytes(), 3)?;
        let cache = d.join(chain_backfill::ARCHIVE_CACHE);
        fs::create_dir_all(&cache)?;
        fs::write(cache.join(format!("{name}.jsonl.zst")), &z)?;
        fs::write(
            cache.join(format!("{name}.sha256")),
            format!("{:x}", Sha256::digest(&z)),
        )?;
        let prefix = |h: i64| {
            let n = hour_name(h * HOUR_MS);
            format!("{}/", n.rsplit_once('-').unwrap().0.replace('-', "/"))
        };
        let key = format!("{}{}.jsonl.zst", prefix(h), &name[11..]);
        let mut manifests = HashMap::new();
        manifests.insert(
            prefix(h),
            json!({"prefix": prefix(h), "files": [{"key": key, "size": z.len()}]}),
        );
        if prefix(other) != prefix(h) {
            manifests.insert(prefix(other), json!("manifest 503"));
        }
        TEST_MANIFESTS.with(|t| *t.borrow_mut() = Some(manifests));
        super::rebuild::NO_GUARD.with(|g| g.set(true));
        let (db, dict, mut persisted) = open_rw(d)?;
        let pass = |persisted: &mut usize| writer_pass(d, &db, &dict, persisted, &[], 0, &opts());
        pass(&mut persisted)?;
        let done = |k: (i64, &str)| {
            chain_backfill::repair_keys(&fs::read_to_string(lv.join("repaired")).unwrap())
                .contains(&(k.0, k.1.to_owned()))
        };
        assert!(done((h, "rebuild:r1")));
        let mut s = Store::open(d)?;
        let mut stored = Vec::new();
        store_rows(&mut s, h, &mut |r| {
            stored.push(r.clone());
            Ok(())
        })?;
        assert_eq!(stored.len(), rows.len());
        assert!(stored.iter().all(|r| r.get("_liveLine").is_none()));
        assert_eq!(marked(&stored).len(), 1);
        // Spaced: the next pass serves nothing.
        assert!(lv.join("rebuild_last_ms").exists());
        pass(&mut persisted)?;
        assert!(!done((other, "rebuild:r1")));
        // Spacing over: the other hour's manifest fails (when on another
        // day) or has no entry: that hour waits 30 min, the pass is fine.
        super::rebuild::stamp(d, now_ms() - 3_600_000)?;
        pass(&mut persisted)?;
        assert!(!done((other, "rebuild:r1")));
        let state = fs::read_to_string(lv.join("rebuild_state.json"))?;
        assert!(state.contains(&format!("{other} rebuild:r1")), "{state}");
        assert!(!state.contains(&format!("\"{h} rebuild:r1")), "{state}");
        TEST_MANIFESTS.with(|t| *t.borrow_mut() = None);
        Ok(())
    }

    /// Signatures dropped from the store (after 2 hours): live rows are
    /// matched by pool, block, signer and amounts, the archive's copy of a
    /// row written under the other amount rule (1 % off) included: nothing
    /// doubled, the missing row kept.
    #[test]
    fn without_signatures_rows_match_by_content_across_amount_rules() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let rows = fixture_rows();
        let h = hour_id("2026-11-21-14")?;
        store_live(d, h, &rows)?;
        let (db, _, _) = open_rw(d)?;
        drop_old_sigs(d, &db, 0, (h + 10) * HOUR_MS)?;
        drop(db);
        let l = LiveRows::open(d, h)?.unwrap();
        assert_eq!(l.len(), rows.len());
        assert!(l.keys.iter().all(|k| k.sig.is_none()));
        let archive: Vec<Value> = rows
            .iter()
            .filter(|r| !r["signature"].as_str().unwrap().starts_with("3FRr"))
            .cloned()
            .map(|mut r| {
                if r["signature"].as_str().unwrap().starts_with("4PT5") {
                    let t = r["tokenAmount"].as_f64().unwrap() * 1.01;
                    r["tokenAmount"] = t.into();
                    r["breakdown"][0]["tokenAmount"] = t.into();
                }
                r
            })
            .collect();
        let stored = reimport(d, h, &archive)?;
        assert_eq!(stored.len(), rows.len());
        let kept = marked(&stored);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0]["block"], 472180558);
        Ok(())
    }

    /// Live rows without signature and a chain patch row of the same
    /// transaction (with its signature): the patch row takes the place of
    /// the live copy (matched by content), nothing doubled.
    #[test]
    fn a_patch_row_replaces_a_live_row_that_lost_its_signature() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let rows = fixture_rows();
        let h = hour_id("2026-11-21-14")?;
        store_live(d, h, &rows)?;
        let (db, _, _) = open_rw(d)?;
        drop_old_sigs(d, &db, 0, (h + 10) * HOUR_MS)?;
        drop(db);
        let is_lost = |r: &Value| r["signature"].as_str().unwrap().starts_with("3FRr");
        let archive: Vec<Value> = rows.iter().filter(|r| !is_lost(r)).cloned().collect();
        let mut p = rows.iter().find(|r| is_lost(r)).unwrap().clone();
        p[chain_backfill::REPAIRED_FROM] = chain_backfill::REPAIRED_CHAIN.into();
        let pp = chain_backfill::patch_path(d, &hour_name(h * HOUR_MS));
        fs::create_dir_all(pp.parent().unwrap())?;
        fs::write(&pp, format!("{p}\n"))?;
        let stored = reimport(d, h, &archive)?;
        assert_eq!(stored.len(), rows.len());
        assert!(marked(&stored).is_empty());
        Ok(())
    }

    /// A live row of the stored hour timed in the next hour (the handoff
    /// window) belongs to that hour's archive: not kept here.
    #[test]
    fn stored_live_rows_of_another_hour_are_not_kept() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let mut rows = fixture_rows();
        let h = hour_id("2026-11-21-14")?;
        let late = rows
            .iter()
            .position(|r| r["signature"].as_str().unwrap().starts_with("3FRr"))
            .unwrap();
        rows[late]["timestamp"] = ((h + 1) * HOUR_MS + 500).into();
        store_live(d, h, &rows)?;
        assert_eq!(LiveRows::open(d, h)?.unwrap().len(), rows.len() - 1);
        let archive: Vec<Value> = rows
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != late)
            .map(|(_, r)| r.clone())
            .collect();
        let stored = reimport(d, h, &archive)?;
        assert_eq!(stored.len(), archive.len());
        assert!(marked(&stored).is_empty());
        Ok(())
    }

    /// An hour sealed from the archive alone has no live rows to keep.
    #[test]
    fn archive_hours_have_no_live_rows() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let h = hour_id("2026-11-21-14")?;
        assert!(LiveRows::open(d, h)?.is_none());
        let rows = fixture_rows();
        let (db, dict, mut persisted) = open_rw(d)?;
        let r = seal_hour(
            d,
            &hour_name(h * HOUR_MS),
            "archive".into(),
            None,
            &opts(),
            &dict,
            &mut |emit| {
                for (i, row) in rows.iter().enumerate() {
                    emit(project_archive(i as u64 + 1, row.clone())?.unwrap())?;
                }
                Ok(())
            },
        )?;
        append_hour(d, &db, &dict, &mut persisted, &r)?;
        assert!(LiveRows::open(d, h)?.is_none());
        Ok(())
    }

    /// A sealed journal waits for its pending gap repair (up to 3 days),
    /// others go after the usual 2 hours.
    #[test]
    fn sealed_journals_wait_for_their_gap_repair() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let sealed = d.join("live/sealed");
        fs::create_dir_all(&sealed)?;
        let (a, b) = (hour_id("2026-11-21-14")?, hour_id("2026-11-21-15")?);
        for h in [a, b] {
            let p = sealed_journal(d, h);
            fs::write(&p, b"")?;
            File::options().write(true).open(&p)?.set_modified(
                std::time::SystemTime::now() - std::time::Duration::from_secs(3 * 3600),
            )?;
        }
        fs::write(
            d.join("live/repair_requests"),
            format!("{a}\n{b} chain:0123abcd\n"),
        )?;
        let pending = pending_gap_repairs(d);
        assert_eq!(pending, [a].into_iter().collect());
        assert_eq!(prune_sealed_journals(&sealed, SEALED_KEEP_MS, &pending)?, 1);
        assert!(sealed_journal(d, a).exists() && !sealed_journal(d, b).exists());
        fs::write(d.join("live/repaired"), format!("{a}\n"))?;
        let pending = pending_gap_repairs(d);
        assert_eq!(prune_sealed_journals(&sealed, SEALED_KEEP_MS, &pending)?, 1);
        Ok(())
    }
}
