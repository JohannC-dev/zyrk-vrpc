//! Query experimental archive records by mint; preserves provider order only.
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags};
use serde_json::Value;
use std::{
    fs::File,
    io::{BufRead, BufReader, Read, Seek, SeekFrom},
    path::Path,
};
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    ensure!(args.len() == 3, "usage: pumpapi_query AUDIT_DIR MINT");
    let dir = Path::new(&args[1]);
    ensure!(dir.join("report.json").exists(), "audit did not complete");
    let mint = bs58::decode(&args[2]).into_vec()?;
    ensure!(mint.len() == 32, "invalid mint");
    let db =
        Connection::open_with_flags(dir.join("index.sqlite"), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let mut statement = db.prepare("SELECT offset,length FROM chunks JOIN tokens ON tokens.chunk=chunks.id WHERE mint=?1 ORDER BY chunks.id")?;
    let rows = statement.query_map([mint], |row| {
        Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?))
    })?;
    let mut file = File::open(dir.join("events.zst"))?;
    for row in rows {
        let (offset, length) = row?;
        ensure!(length <= 16 * 1024 * 1024, "invalid chunk length");
        file.seek(SeekFrom::Start(offset))?;
        let mut bytes = vec![0; length as usize];
        file.read_exact(&mut bytes)?;
        let decoder = zstd::stream::read::Decoder::new(bytes.as_slice())?;
        let mut reader = BufReader::new(decoder.take(32 * 1024 * 1024));
        let mut line = String::new();
        while reader.read_line(&mut line)? != 0 {
            let value: Value = serde_json::from_str(&line).context("archive record")?;
            if value["mint"].as_str() == Some(&args[2]) {
                print!("{line}");
            }
            line.clear();
        }
        ensure!(reader.get_ref().limit() != 0, "chunk exceeds decode limit");
    }
    Ok(())
}
