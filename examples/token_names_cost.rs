//! Cost of keeping token names (`tokens.t2`) on a real hour: writes the
//! hour's `tokens.t2` from its PumpAPI archive into a (copied) store, reports
//! its size, what it holds, the extra bytes of the live journal (rows keep
//! their names there, zstd frames of 250 rows), then reads a few tokens back
//! through the HTTP totals.
//!
//!   cargo run --release --example token_names_cost -- STORE HOUR_NAME ARCHIVE.jsonl.zst
use anyhow::{Context, Result};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
    time::Instant,
};
use token_history::{serve::query, thp2::Store, token_meta};

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let (dir, hour_name, archive) = (Path::new(&a[1]), &a[2], Path::new(&a[3]));
    let hdir = dir.join("hours").join(hour_name);
    let mut d = zstd::stream::read::Decoder::new(File::open(archive)?)?;
    d.window_log_max(31)?;
    let mut names = token_meta::Builder::default();
    let (mut rows, mut named, mut cut) = (0u64, 0u64, 0u64);
    let mut longest = [0usize; 3];
    let (mut with, mut without) = (0usize, 0usize);
    let (mut frame_with, mut frame_without) = (Vec::new(), Vec::new());
    let mut in_frame = 0;
    let t = Instant::now();
    for (i, line) in BufReader::new(d).split(b'\n').enumerate() {
        let line = line?;
        if line.is_empty() {
            continue;
        }
        let mut v: Value = serde_json::from_slice(&line)?;
        if !matches!(v["pool"].as_str(), Some("pump" | "pump-amm")) {
            continue;
        }
        let o = v.as_object_mut().context("row")?;
        let _ = token_history::pumpapi::project(o);
        rows += 1;
        for (k, l) in token_meta::FIELDS.iter().zip(longest.iter_mut()) {
            if let Some(s) = o.get(*k).and_then(Value::as_str) {
                *l = (*l).max(s.len());
            }
        }
        cut += u64::from(o.contains_key("_namesTruncated"));
        serde_json::to_writer(&mut frame_with, &v)?;
        frame_with.push(b'\n');
        let mut bare = v.clone();
        let n = token_meta::take(bare.as_object_mut().unwrap());
        named += u64::from(!n.is_empty());
        serde_json::to_writer(&mut frame_without, &bare)?;
        frame_without.push(b'\n');
        in_frame += 1;
        if in_frame == 250 {
            with += zstd::bulk::compress(&frame_with, 3)?.len();
            without += zstd::bulk::compress(&frame_without, 3)?.len();
            frame_with.clear();
            frame_without.clear();
            in_frame = 0;
        }
        names.take(&mut v, i as u64 + 1);
    }
    let tokens = names.len();
    let bytes = names.write(&hdir)?;
    let f = token_meta::TokenFile::open(&hdir)?.context("tokens.t2")?;
    let entries = f.all()?;
    let renamed = entries.iter().filter(|e| e.creation.is_some()).count();
    println!(
        "{}",
        json!({"hour": hour_name, "rows": rows, "rows_with_names": named, "tokens": tokens,
            "tokens_t2_bytes": bytes, "bytes_per_token": bytes as f64 / tokens.max(1) as f64,
            "renamed_since_creation_in_hour": renamed, "rows_cut": cut,
            "longest_bytes": {"name": longest[0], "symbol": longest[1], "uri": longest[2]},
            "journal_bytes_with_names": with, "journal_bytes_without_names": without,
            "seconds": t.elapsed().as_secs_f64()})
    );
    // Read back through the HTTP totals of the store.
    let mut s = Store::open(dir)?;
    for e in entries.iter().step_by((entries.len() / 8).max(1)).take(8) {
        let t0 = Instant::now();
        let t = match query::token_totals(&mut s, &e.mint, &Default::default()) {
            Ok(t) => t,
            // A very active token can exceed the totals' work limit.
            Err(err) => {
                println!("{}", json!({"mint": e.mint, "error": format!("{err:#}")}));
                continue;
            }
        };
        let m = &t["metadata"];
        assert_eq!(m["name"].as_str(), e.latest.names.name.as_deref());
        println!(
            "{}",
            json!({"mint": e.mint, "name": m["name"], "symbol": m["symbol"],
                "uri": m["uri"], "source": m["source"], "creationName": t["creation"]["name"],
                "ms": t0.elapsed().as_secs_f64() * 1000.0})
        );
    }
    Ok(())
}
