//! Cost of one HTTP wallet page through `wallets.t2`, by step, on a real
//! store: page after page of `limit` operations from the start of the window.
//!
//!   cargo run --release --example wallet_page_cost -- STORE WALLET SINCE_MS UNTIL_MS PAGES LIMIT
use anyhow::Result;
use serde_json::json;
use std::{path::Path, time::Instant};
use token_history::{
    serve::{http::parse_query, query},
    thp2::Store,
};

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let wallet = &a[2];
    let (since, until): (i64, i64) = (a[3].parse()?, a[4].parse()?);
    let (pages, limit): (usize, usize) = (a[5].parse()?, a[6].parse()?);
    let mut cursor: Option<String> = None;
    let (mut open_ms, mut page_ms, mut rows_ms) = (0f64, 0f64, 0f64);
    let mut rows = 0usize;
    for _ in 0..pages {
        let mut q = format!("since_ms={since}&until_ms={until}&limit={limit}&allow_partial=true");
        if let Some(c) = &cursor {
            q.push_str(&format!("&cursor={c}"));
        }
        let t = Instant::now();
        let mut s = Store::snapshot(dir)?;
        open_ms += t.elapsed().as_secs_f64() * 1000.0;
        let t = Instant::now();
        let v = query::wallet_operations(&mut s, wallet, &parse_query(&q))?;
        page_ms += t.elapsed().as_secs_f64() * 1000.0;
        // The rows alone: the same hour read to the end through the wallet file.
        let hour = since.div_euclid(3_600_000);
        let id = s.id(wallet)?.unwrap();
        let t = Instant::now();
        let mut n = 0;
        s.wallet_rows(hour, id, wallet, (since, until), None, &mut |_, _| {
            n += 1;
            n > limit
        })?;
        rows_ms += t.elapsed().as_secs_f64() * 1000.0;
        rows += n;
        cursor = v["nextCursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    println!(
        "{}",
        json!({"pages": pages, "open_ms_per_page": open_ms / pages as f64,
        "page_ms_per_page": page_ms / pages as f64,
        "wallet_rows_ms_per_page": rows_ms / pages as f64, "rows": rows})
    );
    Ok(())
}
