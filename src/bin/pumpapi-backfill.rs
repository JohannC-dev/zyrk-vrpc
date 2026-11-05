//! Resumable hourly downloads; only committed, checksummed packed hours survive cleanup.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

const ORIGIN: &str = "https://replay.pumpapi.io/";
const WORKERS: usize = 3;
const DISK_LIMIT: u64 = 30_000_000_000;
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Archive {
    key: String,
    size: u64,
}
#[derive(Deserialize)]
struct Manifest {
    prefix: String,
    files: Vec<Archive>,
    total_files: usize,
    total_size: u64,
}
fn archives(data: &[u8]) -> Result<Vec<Archive>> {
    let manifest: Manifest = serde_json::from_slice(data)?;
    let parts: Vec<_> = manifest.prefix.split('/').collect();
    ensure!(
        parts.len() == 4
            && parts[3].is_empty()
            && parts[..3]
                .iter()
                .zip([4, 2, 2])
                .all(|(s, n)| s.len() == n && s.bytes().all(|b| b.is_ascii_digit())),
        "invalid day prefix"
    );
    ensure!(
        manifest.total_files == 24 && manifest.files.len() == 24,
        "day must contain all 24 hours"
    );
    let mut keys = BTreeSet::new();
    let mut total = 0;
    for item in &manifest.files {
        ensure!(
            item.size > 0 && item.size <= 2_000_000_000,
            "archive size outside limit"
        );
        ensure!(keys.insert(item.key.clone()), "duplicate archive key");
        total += item.size;
    }
    for hour in 0..24 {
        ensure!(
            keys.contains(&format!("{}{:02}.jsonl.zst", manifest.prefix, hour)),
            "missing or unexpected hour"
        );
    }
    ensure!(total == manifest.total_size, "manifest size sum mismatch");
    Ok(manifest.files)
}
fn slug(item: &Archive) -> String {
    item.key
        .strip_suffix(".jsonl.zst")
        .unwrap()
        .replace('/', "-")
}
fn save(path: &Path, value: &Value) -> Result<()> {
    let temp = path.with_extension("json.tmp");
    let mut file = File::create(&temp)?;
    file.write_all(&serde_json::to_vec_pretty(value)?)?;
    file.sync_all()?;
    fs::rename(temp, path)?;
    File::open(path.parent().context("parent")?)?.sync_all()?;
    Ok(())
}
fn hash(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut digest = Sha256::new();
    let mut buffer = [0u8; 131072];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        digest.update(&buffer[..n]);
    }
    Ok(format!("{:x}", digest.finalize()))
}
fn size(dir: &Path) -> Result<u64> {
    let mut total = 0;
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e.into()),
    };
    for entry in entries {
        let entry = entry?;
        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        let ty = metadata.file_type();
        ensure!(!ty.is_symlink(), "symlink in managed dataset");
        total += if ty.is_dir() {
            size(&entry.path())?
        } else {
            metadata.len()
        };
    }
    Ok(total)
}
fn verify(dir: &Path, item: &Archive) -> Result<Value> {
    let report: Value = serde_json::from_slice(&fs::read(dir.join("report.json"))?)?;
    let receipt: Value = serde_json::from_slice(&fs::read(dir.join("receipt.json"))?)?;
    ensure!(
        receipt["key"] == item.key && receipt["source_bytes"] == item.size,
        "wrong archive receipt"
    );
    ensure!(
        report["verified_roundtrip_rows"] == report["rows"]
            && report["source_audit"]["complete_input"] == true,
        "incomplete source processing"
    );
    for (name, field, bytes_field) in [
        ("events.thp.zst", "data_sha256", "compressed_bytes"),
        ("index.sqlite", "index_sha256", "index_bytes"),
    ] {
        ensure!(
            fs::metadata(dir.join(name))?.len()
                == report[bytes_field].as_u64().context("reported bytes")?,
            "stored size mismatch"
        );
        ensure!(
            hash(&dir.join(name))? == receipt[field].as_str().context("checksum")?,
            "checksum mismatch"
        );
    }
    let db = rusqlite::Connection::open_with_flags(
        dir.join("index.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    ensure!(
        db.query_row("PRAGMA quick_check", [], |r| r.get::<_, String>(0))? == "ok",
        "index corrupt"
    );
    let (frames, rows, bytes): (u64, u64, u64) = db.query_row(
        "SELECT count(*),coalesce(sum(rows),0),coalesce(sum(length),0) FROM frames",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    ensure!(
        report["frames"] == frames && report["rows"] == rows && report["compressed_bytes"] == bytes,
        "index counts mismatch"
    );
    Ok(report)
}
fn download(item: &Archive, work: &Path, network: &Mutex<()>) -> Result<()> {
    let archive = work.join("source.jsonl.zst");
    let receipt = work.join("download.json");
    if archive.exists() && receipt.exists() {
        let previous: Value = serde_json::from_slice(&fs::read(&receipt)?)?;
        if previous["key"] == item.key
            && fs::metadata(&archive)?.len() == item.size
            && previous["sha256"] == hash(&archive)?
        {
            return Ok(());
        }
    }
    let _guard = network.lock().unwrap();
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(600)))
        .build()
        .into();
    let part = work.join("source.part");
    let mut last = String::new();
    for attempt in 0..4 {
        if attempt > 0 {
            thread::sleep(Duration::from_secs(5 * (1 << attempt)));
        }
        let result = (|| -> Result<String> {
            let mut response = agent
                .get(format!("{ORIGIN}{}", item.key))
                .header("Accept-Encoding", "identity")
                .call()?;
            ensure!(response.status() == 200, "expected HTTP 200");
            if let Some(length) = response.headers().get("content-length") {
                ensure!(
                    length.to_str()?.parse::<u64>()? == item.size,
                    "HTTP length differs from manifest"
                );
            }
            let mut input = response.body_mut().as_reader().take(item.size + 1);
            let mut file = File::create(&part)?;
            let mut digest = Sha256::new();
            let mut count = 0u64;
            let mut buffer = [0u8; 131072];
            loop {
                let n = input.read(&mut buffer)?;
                if n == 0 {
                    break;
                }
                count += n as u64;
                ensure!(count <= item.size, "archive exceeds manifest size");
                file.write_all(&buffer[..n])?;
                digest.update(&buffer[..n]);
            }
            ensure!(
                count == item.size,
                "short download: {count} of {}",
                item.size
            );
            file.sync_all()?;
            Ok(format!("{:x}", digest.finalize()))
        })();
        match result {
            Ok(checksum) => {
                fs::rename(&part, &archive)?;
                save(
                    &receipt,
                    &json!({"key":item.key,"url":format!("{ORIGIN}{}",item.key),"bytes":item.size,"sha256":checksum,"http_status":200}),
                )?;
                return Ok(());
            }
            Err(error) => {
                last = format!("{error:#}");
                eprintln!("download retry {}/4 {}: {last}", attempt + 1, item.key);
            }
        }
    }
    anyhow::bail!("download failed {}: {last}", item.key)
}
fn process(root: &Path, item: &Archive, network: &Mutex<()>) -> Result<()> {
    let name = slug(item);
    let final_dir = root.join("hours").join(&name);
    let work = root.join("work").join(&name);
    if final_dir.exists() {
        verify(&final_dir, item)?;
        if work.exists() {
            fs::remove_dir_all(&work)?;
        }
        eprintln!("verified existing {name}");
        return Ok(());
    }
    ensure!(
        size(root)? + 12_000_000_000 <= DISK_LIMIT,
        "dataset budget reached before next batch"
    );
    fs::create_dir_all(&work)?;
    download(item, &work, network)?;
    let packed = work.join("packed");
    if packed.exists() {
        fs::remove_dir_all(&packed)?;
    }
    let binary = std::env::current_exe()?
        .parent()
        .context("binary directory")?
        .join("pumpapi-pack");
    let result = Command::new(binary)
        .arg("archive")
        .arg(work.join("source.jsonl.zst"))
        .arg(&packed)
        .output()?;
    fs::write(work.join("pack.log"), &result.stdout)?;
    fs::write(work.join("pack.stderr"), &result.stderr)?;
    ensure!(
        result.status.success(),
        "packing {name} failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    let downloaded: Value = serde_json::from_slice(&fs::read(work.join("download.json"))?)?;
    save(
        &packed.join("receipt.json"),
        &json!({"key":item.key,"source_bytes":item.size,"url":format!("{ORIGIN}{}",item.key),"source_sha256":downloaded["sha256"],"data_sha256":hash(&packed.join("events.thp.zst"))?,"index_sha256":hash(&packed.join("index.sqlite"))?,"provider_order_only":true}),
    )?;
    let report = verify(&packed, item)?;
    fs::rename(&packed, &final_dir)?;
    File::open(root.join("hours"))?.sync_all()?;
    fs::remove_dir_all(work)?;
    eprintln!(
        "completed {name}: {} events, {} bytes including index",
        report["rows"], report["total_bytes"]
    );
    Ok(())
}
fn summarize(root: &Path, items: &[Archive], full_verify: bool) -> Result<Value> {
    let mut hours = Vec::new();
    let mut missing = Vec::new();
    let mut data = 0;
    let mut index = 0;
    let mut events = 0;
    let mut selected_source = 0;
    let mut all_lines = 0;
    let mut actions = std::collections::BTreeMap::<String, u64>::new();
    for item in items {
        let dir = root.join("hours").join(slug(item));
        if !dir.join("receipt.json").exists() {
            missing.push(item.key.clone());
            continue;
        }
        let report: Value = if full_verify {
            verify(&dir, item)?
        } else {
            serde_json::from_slice(&fs::read(dir.join("report.json"))?)?
        };
        data += report["compressed_bytes"].as_u64().context("data bytes")?;
        index += report["index_bytes"].as_u64().context("index bytes")?;
        events += report["rows"].as_u64().context("rows")?;
        all_lines += report["source_audit"]["lines"].as_u64().context("lines")?;
        selected_source += item.size;
        for (key, value) in report["source_audit"]["actions"]
            .as_object()
            .context("actions")?
        {
            *actions.entry(key.clone()).or_default() += value.as_u64().context("action count")?;
        }
        hours.push(json!({"key":item.key,"events":report["rows"],"bytes":report["total_bytes"],"timestamp_min":report["source_timestamp_min"],"timestamp_max":report["source_timestamp_max"]}));
    }
    Ok(
        json!({"expected_hours":items.len(),"completed_hours":hours.len(),"all_archives_complete":missing.is_empty(),"full_checksum_verification":full_verify,"missing":missing,"source_archive_bytes":selected_source,"source_records":all_lines,"pump_events":events,"data_bytes":data,"index_bytes":index,"data_and_index_bytes":data+index,"managed_directory_bytes":size(root)?,"temporary_bytes":size(&root.join("work"))?,"actions":actions,"hours":hours,"coverage":"provider archives, not certified chain completeness","projection":"pumpapi-economic-v1","format":"THP1"}),
    )
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() == 3 && args[1] == "status" {
        let root = Path::new(&args[2]);
        let items: Vec<Archive> = serde_json::from_slice(&fs::read(root.join("archives.json"))?)?;
        println!(
            "{}",
            serde_json::to_string_pretty(&summarize(root, &items, false)?)?
        );
        return Ok(());
    }
    ensure!(
        args.len() >= 3,
        "usage: pumpapi-backfill ROOT DAY_MANIFEST.json... | status ROOT"
    );
    let root = PathBuf::from(&args[1]);
    fs::create_dir_all(root.join("hours"))?;
    fs::create_dir_all(root.join("work"))?;
    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("run.lock"))?;
    lock.try_lock()
        .context("another importer owns this dataset")?;
    let mut items = Vec::new();
    let mut manifests = Vec::new();
    for path in &args[2..] {
        let bytes = fs::read(path)?;
        items.extend(archives(&bytes)?);
        manifests.push(serde_json::from_slice::<Value>(&bytes)?);
    }
    items.sort_by(|a, b| a.key.cmp(&b.key));
    ensure!(
        items.windows(2).all(|w| w[0].key != w[1].key),
        "duplicate day"
    );
    ensure!(
        items.len() <= 48,
        "this bounded importer supports at most 48 hours per dataset"
    );
    if root.join("archives.json").exists() {
        let prior: Value = serde_json::from_slice(&fs::read(root.join("archives.json"))?)?;
        ensure!(
            prior == serde_json::to_value(&items)?,
            "dataset manifest changed"
        );
    }
    save(&root.join("archives.json"), &serde_json::to_value(&items)?)?;
    save(&root.join("manifests.json"), &json!(manifests))?;
    let started = Instant::now();
    let items = Arc::new(items);
    let next = AtomicUsize::new(0);
    let stopped = AtomicBool::new(false);
    let network = Mutex::new(());
    let errors = Mutex::new(Vec::new());
    thread::scope(|scope| {
        for _ in 0..WORKERS {
            let items = &items;
            let root = &root;
            let next = &next;
            let stopped = &stopped;
            let network = &network;
            let errors = &errors;
            scope.spawn(move || {
                while !stopped.load(Ordering::Relaxed) {
                    let index = next.fetch_add(1, Ordering::Relaxed);
                    let Some(item) = items.get(index) else {
                        break;
                    };
                    if let Err(error) = process(root, item, network) {
                        stopped.store(true, Ordering::Relaxed);
                        errors
                            .lock()
                            .unwrap()
                            .push(format!("{}: {error:#}", item.key));
                    }
                }
            });
        }
    });
    let mut summary = summarize(&root, &items, true)?;
    summary["elapsed_seconds_this_run"] = started.elapsed().as_secs_f64().into();
    summary["errors"] = json!(errors.lock().unwrap().as_slice());
    save(&root.join("summary.json"), &summary)?;
    println!("{}", serde_json::to_string_pretty(&summary)?);
    ensure!(
        summary["all_archives_complete"] == true && errors.lock().unwrap().is_empty(),
        "backfill incomplete; completed hours retained, rerun same command to resume"
    );
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn resume_checks_committed_bytes_before_cleaning_temporary_source() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let item = Archive {
            key: "2026/11/02/00.jsonl.zst".into(),
            size: 10,
        };
        let dir = temp.path().join("hours").join(slug(&item));
        let work = temp.path().join("work").join(slug(&item));
        fs::create_dir_all(&dir)?;
        fs::create_dir_all(&work)?;
        fs::write(work.join("source.jsonl.zst"), b"temporary")?;
        let encoded = token_history::packed::encode(&[json!({"_archiveLine":1})])?;
        let packed = zstd::stream::encode_all(encoded.as_slice(), 3)?;
        fs::write(dir.join("events.thp.zst"), &packed)?;
        let db = rusqlite::Connection::open(dir.join("index.sqlite"))?;
        db.execute_batch("CREATE TABLE frames(id INTEGER PRIMARY KEY,offset INTEGER,length INTEGER,rows INTEGER);")?;
        db.execute("INSERT INTO frames VALUES(0,0,?1,1)", [packed.len() as u64])?;
        db.close().map_err(|(_, e)| e)?;
        save(
            &dir.join("report.json"),
            &json!({"rows":1,"verified_roundtrip_rows":1,"frames":1,"compressed_bytes":packed.len(),"index_bytes":fs::metadata(dir.join("index.sqlite"))?.len(),"source_audit":{"complete_input":true}}),
        )?;
        save(
            &dir.join("receipt.json"),
            &json!({"key":item.key,"source_bytes":item.size,"data_sha256":hash(&dir.join("events.thp.zst"))?,"index_sha256":hash(&dir.join("index.sqlite"))?}),
        )?;
        let mut damaged = packed.clone();
        damaged[0] ^= 1;
        fs::write(dir.join("events.thp.zst"), damaged)?;
        assert!(process(temp.path(), &item, &Mutex::new(())).is_err());
        assert!(work.exists());
        fs::write(dir.join("events.thp.zst"), &packed)?;
        process(temp.path(), &item, &Mutex::new(()))?;
        assert!(!work.exists());
        assert_eq!(fs::read(dir.join("events.thp.zst"))?, packed);
        Ok(())
    }
    fn manifest() -> Value {
        json!({"prefix":"2026/11/02/","total_files":24,"total_size":240,"files":(0..24).map(|h|json!({"key":format!("2026/11/02/{h:02}.jsonl.zst"),"size":10})).collect::<Vec<_>>()})
    }
    #[test]
    fn validates_complete_days_and_safe_keys() {
        let good = manifest();
        assert_eq!(
            archives(&serde_json::to_vec(&good).unwrap()).unwrap().len(),
            24
        );
        let mut bad = good.clone();
        bad["files"][0]["key"] = "../../00.jsonl.zst".into();
        assert!(archives(&serde_json::to_vec(&bad).unwrap()).is_err());
        let mut bad = good.clone();
        bad["files"][0] = bad["files"][1].clone();
        assert!(archives(&serde_json::to_vec(&bad).unwrap()).is_err());
        let mut bad = good;
        bad["total_size"] = 0.into();
        assert!(archives(&serde_json::to_vec(&bad).unwrap()).is_err());
    }
}
