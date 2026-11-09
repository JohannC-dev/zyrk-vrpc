//! PROTOTYPE: writes `hours/<h>/wallets.t2` for every stored hour of a store,
//! from its `blocks.t2`, and reports sizes and build time.
//!
//!   cargo run --release -p history-columns --example build_wallet_files -- STORE [LEVEL]
use anyhow::Result;
use rusqlite::Connection;
use serde_json::json;
use std::{cell::RefCell, collections::HashMap, os::unix::fs::FileExt, path::Path, time::Instant};
use token_history::{packed2, thp2::Store, wallet_file};

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let level: i32 = a.get(2).map_or(Ok(9), |s| s.parse())?;
    let store = Store::open(dir)?;
    let db = Connection::open(dir.join("index.sqlite"))?;
    let mut hours: Vec<(i64, String)> = store.hours.iter().map(|(h, n)| (*h, n.clone())).collect();
    hours.sort();
    let mut total = (0u64, 0u64, 0f64);
    for (hour, name) in hours {
        let t0 = Instant::now();
        let hdir = dir.join("hours").join(&name);
        let file = std::fs::File::open(hdir.join("blocks.t2"))?;
        let mut st = db.prepare("SELECT id,offset,length FROM blocks WHERE hour=?1 ORDER BY id")?;
        let blocks: Vec<(u32, u64, u64)> = st
            .query_map([hour], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<Result<_, _>>()?;
        let ext: RefCell<HashMap<[u8; 32], u32>> = RefCell::new(HashMap::new());
        let mut rows = Vec::new();
        let mut base = 0;
        for (id, off, len) in blocks {
            let mut c = vec![0; len as usize];
            file.read_exact_at(&mut c, off)?;
            base += len;
            let raw = zstd::stream::decode_all(c.as_slice())?;
            for (p, r) in packed2::decode_with(&raw, &|e| {
                let mut k = [0u8; 32];
                store.addrs.read_exact_at(&mut k, e as u64 * 32)?;
                ext.borrow_mut().insert(k, e);
                Ok(bs58::encode(k).into_string())
            })?
            .into_iter()
            .enumerate()
            {
                rows.push((id, p as u32, r));
            }
        }
        let ext = ext.into_inner();
        let decode_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let t1 = Instant::now();
        let wid = |w: &str| -> Option<u32> {
            let k: [u8; 32] = bs58::decode(w).into_vec().ok()?.try_into().ok()?;
            ext.get(&k).copied()
        };
        let w = wallet_file::write(
            &hdir.join(wallet_file::NAME),
            hour,
            &rows,
            &wid,
            &mut |k| ext.get(k).copied(),
            level,
        )?;
        let write_ms = t1.elapsed().as_secs_f64() * 1000.0;
        total.0 += base;
        total.1 += w.bytes;
        total.2 += write_ms;
        println!(
            "{}",
            json!({"hour": name, "rows": rows.len(), "blocks_bytes": base, "wallet_file": format!("{w:?}"),
            "ratio": w.bytes as f64 / base as f64, "decode_ms": decode_ms, "write_ms": write_ms})
        );
    }
    println!(
        "{}",
        json!({"blocks_bytes": total.0, "wallet_files_bytes": total.1, "ratio": total.1 as f64 / total.0 as f64, "write_ms_total": total.2})
    );
    Ok(())
}
