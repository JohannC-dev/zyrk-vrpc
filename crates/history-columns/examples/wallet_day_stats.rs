//! Evaluation of the per-day wallet index (`token_history::wallet_day_index`):
//! from the `wallets.t2` directories of a store's hours (never the blocks),
//! the distribution of "hours present" per wallet (all wallets, and those
//! with at least 10, 100, 1000 entries), the size of candidate per-day
//! encodings, sample wallets of each class, and the hours of given wallets.
//!
//!   cargo run --release -p history-columns --example wallet_day_stats -- STORE_DIR [WALLET...]
use anyhow::Result;
use std::{collections::BTreeMap, path::Path};
use token_history::wallet_file::WalletFile;

fn bucket(n: u32) -> &'static str {
    match n {
        1 => "1",
        2..=3 => "2-3",
        4..=8 => "4-8",
        9..=23 => "9-23",
        _ => "24",
    }
}

fn varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let mut names: Vec<String> = std::fs::read_dir(dir.join("hours"))?
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .collect();
    names.sort();
    // wallet -> (mask over the store's hours in order, entries)
    let mut w: BTreeMap<u32, (u32, u64)> = BTreeMap::new();
    let mut per_hour = Vec::new();
    let t0 = std::time::Instant::now();
    for (i, n) in names.iter().enumerate() {
        let wf = WalletFile::open(&dir.join("hours").join(n).join("wallets.t2"))?;
        let all = wf.all()?;
        per_hour.push((n.clone(), all.len(), wf.entries));
        for (id, p) in all {
            let e = w.entry(id).or_default();
            e.0 |= 1 << i;
            e.1 += p.entries.len() as u64;
        }
    }
    eprintln!(
        "read {} hours in {:.1}s",
        names.len(),
        t0.elapsed().as_secs_f64()
    );
    for (n, wallets, entries) in &per_hour {
        println!("hour {n}: wallets {wallets} entries {entries}");
    }
    println!("wallets over the {} hours: {}", names.len(), w.len());
    // (a) distribution, unweighted and for wallets with >= N entries; and
    // weighted by entries (a backtest reading wallets in proportion of trades).
    for min in [1u64, 10, 100, 1000] {
        let mut b: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
        let mut tot = (0u64, 0u64);
        for (mask, entries) in w.values() {
            if *entries < min {
                continue;
            }
            let x = b.entry(bucket(mask.count_ones())).or_default();
            x.0 += 1;
            x.1 += *entries;
            tot.0 += 1;
            tot.1 += *entries;
        }
        let mut mean_hours = 0f64;
        for (mask, entries) in w.values() {
            if *entries >= min {
                mean_hours += mask.count_ones() as f64;
            }
        }
        println!(
            "entries>={min}: wallets {} mean hours {:.2}",
            tot.0,
            mean_hours / tot.0.max(1) as f64
        );
        for (k, (n, e)) in &b {
            println!(
                "  hours {k:>5}: wallets {n:>9} ({:5.1}%)  entries {e:>10} ({:5.1}% of entries)",
                *n as f64 * 100.0 / tot.0 as f64,
                *e as f64 * 100.0 / tot.1 as f64
            );
        }
    }
    // Per UTC day (partial days of the slice).
    let mut days: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for (i, n) in names.iter().enumerate() {
        days.entry(&n[..10]).or_default().push(i);
    }
    for (day, idx) in &days {
        let dm: u32 = idx.iter().map(|i| 1u32 << i).sum();
        let ws: Vec<(u32, u32)> = w
            .iter()
            .filter(|(_, v)| v.0 & dm != 0)
            .map(|(id, v)| (*id, v.0 & dm))
            .collect();
        let n = ws.len();
        let hour_sum: u64 = ws.iter().map(|x| x.1.count_ones() as u64).sum();
        println!(
            "day {day}: {} hours, wallets {n}, mean hours present {:.2} of {}",
            idx.len(),
            hour_sum as f64 / n as f64,
            idx.len()
        );
        // (c) encodings
        let fixed = n * 7;
        let mut enc_sizes = Vec::new();
        for chunk_recs in [1024usize, 4096, 16384] {
            let mut total = 0usize;
            let mut chunks = 0usize;
            let mut max_c = 0usize;
            for c in ws.chunks(chunk_recs) {
                // As `wallet_day_index`: id delta varint, 3-byte mask.
                let mut buf2 = Vec::new();
                let mut prev = c[0].0;
                for (id, m) in c {
                    varint(&mut buf2, (*id - prev) as u64);
                    buf2.extend_from_slice(&m.to_le_bytes()[..3]);
                    prev = *id;
                }
                let z = zstd::bulk::compress(&buf2, 19)?.len();
                total += z;
                max_c = max_c.max(z);
                chunks += 1;
            }
            let dir_bytes = chunks * 16;
            enc_sizes.push((chunk_recs, total, chunks, max_c, dir_bytes));
        }
        println!(
            "  fixed (u32 id, u24 mask) records: {fixed} bytes ({:.2} MB)",
            fixed as f64 / 1e6
        );
        for (cr, total, chunks, max_c, dir_bytes) in enc_sizes {
            println!(
                "  zstd19 chunks of {cr} records (delta id varint + 3-byte mask): {total} bytes ({:.2} MB), {chunks} chunks, largest {max_c} B, sparse directory {dir_bytes} B",
                total as f64 / 1e6
            );
        }
        // per-hour filters: bits per key
        let keys_per_hour: Vec<u64> = idx
            .iter()
            .map(|i| w.values().filter(|v| v.0 & (1 << i) != 0).count() as u64)
            .collect();
        let k: u64 = keys_per_hour.iter().sum();
        println!(
            "  per-hour filters: {k} keys over {} hours; bloom 1% (9.6 bit/key): {:.2} MB; xor8 (9.84 bit/key, 0.39%): {:.2} MB; xor16: {:.2} MB",
            idx.len(),
            k as f64 * 9.6 / 8e6,
            k as f64 * 9.84 / 8e6,
            k as f64 * 19.7 / 8e6
        );
    }
    // Sample wallets (median entries) per bucket among wallets with >= 10 entries.
    {
        use std::os::unix::fs::FileExt;
        let addrs = std::fs::File::open(dir.join("addrs.bin"))?;
        for b in ["1", "2-3", "4-8", "9-23", "24"] {
            let mut v: Vec<(u64, u32, u32)> = w
                .iter()
                .filter(|(_, x)| x.1 >= 10 && bucket(x.0.count_ones()) == b)
                .map(|(id, x)| (x.1, *id, x.0.count_ones()))
                .collect();
            v.sort_unstable();
            for q in [v.len() / 2, v.len() * 9 / 10] {
                if let Some(&(e, id, h)) = v.get(q) {
                    let mut k = [0u8; 32];
                    addrs.read_exact_at(&mut k, id as u64 * 32)?;
                    println!(
                        "sample bucket {b}: wallet {} id {id} hours {h} entries {e}",
                        bs58::encode(k).into_string()
                    );
                }
            }
        }
    }
    for addr in &a[2..] {
        // the wallet's id from the keys table
        let db = rusqlite::Connection::open_with_flags(
            dir.join("index.sqlite"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let key = bs58::decode(addr).into_vec()?;
        let id: Option<u32> = db
            .query_row("SELECT id FROM keys WHERE addr=?1", [&key], |r| r.get(0))
            .ok();
        match id.and_then(|id| w.get(&id).map(|v| (id, v))) {
            Some((id, (mask, entries))) => {
                let hours: Vec<&str> = (0..names.len())
                    .filter(|i| mask & (1 << i) != 0)
                    .map(|i| &names[i][11..])
                    .collect();
                println!(
                    "wallet {addr} id {id}: {} hours, {entries} entries, hours {:?}",
                    mask.count_ones(),
                    hours
                );
            }
            None => println!("wallet {addr}: id {id:?}, not in any wallets.t2"),
        }
    }
    Ok(())
}
