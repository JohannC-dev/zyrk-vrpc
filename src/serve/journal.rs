//! Lecture incrémentale des journaux live THP2 (`live/*.jsonl.zst` et
//! `live/sealed/*.jsonl.zst`) : trames zstd concaténées, une trame par flush.
//! La position durable est l'octet suivant la dernière trame complète, par nom
//! d'heure ; elle est enregistrée dans la même transaction que les lignes.
use super::{db::Writer, ops::Origin};
use anyhow::{Context, Result};
use serde_json::Value;
use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

pub fn journal_files(thp2: &Path) -> Result<Vec<(String, PathBuf)>> {
    let mut v = Vec::new();
    for d in [thp2.join("live").join("sealed"), thp2.join("live")] {
        let rd = match fs::read_dir(&d) {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e).with_context(|| format!("reading {}", d.display())),
        };
        for e in rd {
            let p = e?.path();
            let n = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if let Some(h) = n.strip_suffix(".jsonl.zst") {
                v.push((h.to_owned(), p));
            }
        }
    }
    // Prefer the sealed copy when both names exist.
    v.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));
    v.dedup_by(|a, b| a.0 == b.0);
    Ok(v)
}

/// Ingère les trames complètes nouvelles. Retourne le nombre de lignes lues.
pub fn tail_once(w: &mut Writer, thp2: &Path, max_bytes: usize) -> Result<u64> {
    let mut total = 0;
    for (hour, path) in journal_files(thp2)? {
        let mut f = match File::open(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e).with_context(|| format!("opening {}", path.display())),
        };
        let meta = f.metadata()?;
        // L'inode distingue un journal réécrit après crash (tmp+rename) : il
        // est alors relu depuis le début, sans doublon (identités stables).
        let key = format!("journal:{hour}:{}", meta.ino());
        let pos = w.source_position(&key)?.unwrap_or(0) as u64;
        let len = meta.len();
        if len <= pos {
            continue;
        }
        f.seek(SeekFrom::Start(pos))?;
        let mut buf = Vec::new();
        f.take(max_bytes as u64).read_to_end(&mut buf)?;
        let mut off = 0usize;
        let mut rows: Vec<Value> = Vec::new();
        while off < buf.len() {
            let Ok(n) = zstd::zstd_safe::find_frame_compressed_size(&buf[off..]) else {
                break;
            };
            if n == 0 || off + n > buf.len() {
                break; // trame incomplète : en cours d'écriture
            }
            let raw = zstd::stream::decode_all(&buf[off..off + n]).context("journal frame")?;
            for l in raw.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
                match serde_json::from_slice(l) {
                    Ok(row) => rows.push(row),
                    Err(e) => {
                        eprintln!("malformed journal line in {}: {e}", path.display());
                        w.record_gap(
                            0,
                            super::db::now_ms().saturating_add(1),
                            "malformed journal line",
                            &format!("journal:{hour}"),
                        )?;
                    }
                }
            }
            off += n;
        }
        if off == 0 {
            continue;
        }
        total += rows.len() as u64;
        w.ingest_rows(
            rows.iter(),
            Origin::Live,
            Some((&key, (pos + off as u64) as i64)),
        )?;
    }
    Ok(total)
}

/// Importe les trous déclarés par le collecteur THP2 (table `gaps`).
pub fn import_gaps(w: &mut Writer, thp2: &Path) -> Result<u64> {
    let p = thp2.join("index.sqlite");
    if !p.exists() {
        return Ok(0);
    }
    let db = rusqlite::Connection::open_with_flags(&p, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let has: bool = db
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE name='gaps'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .map(|n| n > 0)?;
    if !has {
        return Ok(0);
    }
    let gaps: Vec<(i64, i64, String)> = db
        .prepare("SELECT from_ms,to_ms,reason FROM gaps")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<_, _>>()?;
    for (a, b, r) in &gaps {
        w.record_gap(*a, *b, r, "thp2-live")?;
    }
    Ok(gaps.len() as u64)
}
