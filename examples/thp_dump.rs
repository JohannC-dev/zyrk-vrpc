//! Dump the rows of one THP1 frame as JSON lines (inspection tool).
use anyhow::Result;
use rusqlite::Connection;
use std::io::{Read, Seek, SeekFrom, Write};

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = std::path::Path::new(&a[1]);
    let frame: i64 = a[2].parse()?;
    let db = Connection::open(dir.join("index.sqlite"))?;
    let (off, len): (u64, u64) = db.query_row(
        "SELECT offset,length FROM frames WHERE id=?1",
        [frame],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let mut f = std::fs::File::open(dir.join("events.thp.zst"))?;
    f.seek(SeekFrom::Start(off))?;
    let mut c = vec![0; len as usize];
    f.read_exact(&mut c)?;
    let rows = token_history::packed::decode(&zstd::stream::decode_all(c.as_slice())?)?;
    let mut o = std::io::BufWriter::new(std::io::stdout().lock());
    for r in rows {
        serde_json::to_writer(&mut o, &r)?;
        o.write_all(b"\n")?;
    }
    Ok(())
}
