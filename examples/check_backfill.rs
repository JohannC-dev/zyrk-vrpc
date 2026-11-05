//! Count retained token identities and smoke-test indexed reads of four hours.
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use std::{collections::BTreeSet, fs, path::Path, process::Command};
fn main() -> Result<()> {
    let root = std::env::args()
        .nth(1)
        .context("usage: check_backfill DATASET_ROOT")?;
    let root = Path::new(&root);
    let summary: Value = serde_json::from_slice(&fs::read(root.join("summary.json"))?)?;
    ensure!(
        summary["all_archives_complete"] == true && summary["full_checksum_verification"] == true,
        "dataset not complete/verified"
    );
    let hours = summary["hours"].as_array().context("hours")?;
    let mut tokens = BTreeSet::new();
    let mut samples = Vec::new();
    let binary = std::env::current_exe()?
        .parent()
        .context("examples directory")?
        .parent()
        .context("release directory")?
        .join("pumpapi-pack");
    for (index, hour) in hours.iter().enumerate() {
        let key = hour["key"].as_str().context("key")?;
        let slug = key
            .strip_suffix(".jsonl.zst")
            .context("archive suffix")?
            .replace('/', "-");
        let dir = root.join("hours").join(slug);
        let db = Connection::open_with_flags(
            dir.join("index.sqlite"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let mut statement = db.prepare("SELECT DISTINCT mint FROM tokens")?;
        for row in statement.query_map([], |r| r.get::<_, Vec<u8>>(0))? {
            tokens.insert(row?);
        }
        if [0, hours.len() / 2 - 1, hours.len() / 2, hours.len() - 1].contains(&index) {
            let mint: Vec<u8> = db.query_row(
                "SELECT mint FROM tokens GROUP BY mint ORDER BY count(*),mint LIMIT 1",
                [],
                |r| r.get(0),
            )?;
            let mint = bs58::encode(mint).into_string();
            let result = Command::new(&binary)
                .arg("query")
                .arg(&dir)
                .arg(&mint)
                .output()?;
            ensure!(
                result.status.success(),
                "query failed: {}",
                String::from_utf8_lossy(&result.stderr)
            );
            let mut count = 0;
            for line in result
                .stdout
                .split(|b| *b == b'\n')
                .filter(|s| !s.is_empty())
            {
                let value: Value = serde_json::from_slice(line)?;
                ensure!(value["mint"] == mint, "wrong mint");
                count += 1;
            }
            ensure!(count > 0, "empty token query");
            samples.push(json!({"hour":key,"mint":mint,"records_returned":count,"success":true}));
        }
    }
    println!(
        "{}",
        serde_json::to_string_pretty(
            &json!({"distinct_retained_mints":tokens.len(),"hours_indexed":hours.len(),"query_samples":samples})
        )?
    );
    Ok(())
}
