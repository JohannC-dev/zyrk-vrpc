//! Dumps the expanded rows of the blocks of one hour (every k-th block) as JSON lines.
//!   cargo run --release -p history-columns --example dump_rows -- STORE HOUR STEP
use anyhow::Result;
use rusqlite::Connection;
use std::{io::Write, os::unix::fs::FileExt, path::Path};
use token_history::{history::expand_stored, packed2, thp2::Store};
fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let hour: i64 = a[2].parse()?;
    let step: usize = a[3].parse()?;
    let store = Store::open(dir)?;
    let db = Connection::open(dir.join("index.sqlite"))?;
    let blocks_file: String =
        db.query_row("SELECT blocks_file FROM hours WHERE hour=?1", [hour], |r| {
            r.get(0)
        })?;
    let file = std::fs::File::open(
        dir.join("hours")
            .join(&store.hours[&hour])
            .join(blocks_file),
    )?;
    let mut st = db.prepare("SELECT id,offset,length FROM blocks WHERE hour=?1 ORDER BY id")?;
    let blocks: Vec<(u32, u64, u64)> = st
        .query_map([hour], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<_, _>>()?;
    let mut o = std::io::BufWriter::new(std::io::stdout().lock());
    for (id, off, len) in blocks.into_iter().step_by(step) {
        let mut c = vec![0; len as usize];
        file.read_exact_at(&mut c, off)?;
        let raw = zstd::stream::decode_all(c.as_slice())?;
        for (p, r) in packed2::decode_with(&raw, &|e| store.address(e))?
            .into_iter()
            .enumerate()
        {
            let mut v = expand_stored(r, &[])?;
            v["_blk"] = id.into();
            v["_pos"] = p.into();
            serde_json::to_writer(&mut o, &v)?;
            o.write_all(b"\n")?;
        }
    }
    Ok(())
}
