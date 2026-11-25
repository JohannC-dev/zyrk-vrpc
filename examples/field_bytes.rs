//! Stored bytes a row field costs: provider rows (JSON lines, as the live
//! stream sends them) projected as the collector does, reduced, sorted by
//! mint, packed in frames of 2048 rows and compressed at LEVEL (default 19,
//! cold hours), with and without `recentBlockhash` / `txIndex` and the old
//! `add` / `remove` copies of `changeLiquidity` rows. Signatures (a sidecar)
//! are left out.
//!
//!   cargo run --release --example field_bytes -- ROWS.jsonl [LEVEL]
use serde_json::Value;
use std::io::BufRead;
fn main() -> anyhow::Result<()> {
    let path = std::env::args().nth(1).unwrap();
    let level: i32 = std::env::args().nth(2).map_or(19, |s| s.parse().unwrap());
    let rows: Vec<Value> = std::io::BufReader::new(std::fs::File::open(path)?)
        .lines()
        .map(|l| serde_json::from_str(&l.unwrap()).unwrap())
        .filter(token_history::pumpapi::accept_row)
        .map(|mut r: Value| {
            let o = r.as_object_mut().unwrap();
            // The collector's projection, `recentBlockhash` kept (measured).
            for k in token_history::pumpapi::OMIT_PROJECTED {
                if *k != "recentBlockhash" {
                    o.remove(*k);
                }
            }
            for k in token_history::token_meta::FIELDS {
                o.remove(k);
            }
            r
        })
        .collect();
    // (name, old copies dropped, fields dropped)
    let variants: [(&str, bool, &[&str]); 5] = [
        ("as received", false, &[]),
        ("old copies dropped", true, &[]),
        (
            "copies dropped, no recentBlockhash",
            true,
            &["recentBlockhash"],
        ),
        ("copies dropped, no txIndex", true, &["txIndex"]),
        (
            "copies dropped, neither (= before the change)",
            true,
            &["recentBlockhash", "txIndex"],
        ),
    ];
    for (name, copies, fields) in variants {
        let mut v: Vec<Value> = rows
            .iter()
            .filter(|r| !copies || r.get("serviceMessage").is_none())
            .map(|r| {
                let mut r = r.clone();
                for k in fields {
                    r.as_object_mut().unwrap().remove(*k);
                }
                r
            })
            .collect();
        v.sort_by(|a, b| a["mint"].as_str().cmp(&b["mint"].as_str()));
        let mut total = 0usize;
        let n = v.len();
        for chunk in v.chunks(2048) {
            let reduced: Vec<Value> = chunk
                .iter()
                .map(|r| token_history::history::reduce(r.clone()).unwrap().0)
                .collect();
            let frame = token_history::packed2::encode(&reduced)?;
            total += zstd::bulk::compress(&frame, level)?.len();
        }
        println!(
            "{name:48} rows {n:6} bytes {total:9} B/row {:.2}",
            total as f64 / n as f64
        );
    }
    Ok(())
}
