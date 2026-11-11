//! Index pages a batch of lookups will need, read overlapped beforehand.
//!
//! SQLite reads the pages of a B-tree one after another: a cold lookup of
//! the blocks of a window waits on the disk once per leaf page, serially.
//! [`prefetch`] walks the same B-tree level by level from its root (the
//! SQLite file format, <https://www.sqlite.org/fileformat2.html>), finds the
//! pages a lookup of each key visits, and reads each level's pages in one
//! overlapped batch ([`token_history::pread`], through the process-wide
//! read queue): the queries that follow find them in the page cache.
//!
//! Only a hint: SQLite still reads every page itself, so a page this walk
//! misreads (an unexpected layout, the index replaced meanwhile) costs a
//! wasted read, never a wrong result. Anything unexpected ends the walk.
use anyhow::Result;
use std::fs::File;

/// Pages read at most by one walk (all levels).
pub const MAX_PAGES: usize = 2048;
/// Levels walked at most (a 30-day `blocks` table has 3).
const MAX_DEPTH: usize = 8;

/// SQLite varint at `b[*at..]`, advancing `at`.
fn varint(b: &[u8], at: &mut usize) -> Option<u64> {
    let mut v: u64 = 0;
    for i in 0..9 {
        let byte = *b.get(*at)?;
        *at += 1;
        if i == 8 {
            return Some((v << 8) | byte as u64);
        }
        v = (v << 7) | (byte & 0x7f) as u64;
        if byte < 0x80 {
            return Some(v);
        }
    }
    None
}

/// The first two columns of a record, when both are integers.
fn first_two_ints(record: &[u8]) -> Option<(i64, i64)> {
    let mut at = 0;
    let header = varint(record, &mut at)? as usize;
    let t0 = varint(record, &mut at)?;
    let t1 = varint(record, &mut at)?;
    if at > header {
        return None;
    }
    let mut body = header;
    let a = int(record, &mut body, t0)?;
    let b = int(record, &mut body, t1)?;
    Some((a, b))
}

/// Integer of serial type `t` at `b[*at..]`, advancing `at`.
fn int(b: &[u8], at: &mut usize, t: u64) -> Option<i64> {
    let n = match t {
        8 => return Some(0),
        9 => return Some(1),
        1..=4 => t as usize,
        5 => 6,
        6 => 8,
        _ => return None,
    };
    let bytes = b.get(*at..*at + n)?;
    *at += n;
    // Big-endian two's complement of `n` bytes.
    let mut v: i64 = if bytes[0] & 0x80 != 0 { -1 } else { 0 };
    for &x in bytes {
        v = (v << 8) | x as i64;
    }
    Some(v)
}

/// Child pages of interior index page `page` (number `no`) that a lookup of
/// each of `keys` (sorted) descends to; `None` when not an interior index
/// page, `Some(empty)` for a leaf.
fn children(page: &[u8], no: u32, keys: &[(i64, i64)]) -> Option<Vec<u32>> {
    let h = if no == 1 { 100 } else { 0 };
    let kind = *page.get(h)?;
    match kind {
        0x0a => return Some(Vec::new()),
        0x02 => {}
        _ => return None,
    }
    let u16_at = |i: usize| Some(u16::from_be_bytes(page.get(i..i + 2)?.try_into().ok()?));
    let u32_at = |i: usize| Some(u32::from_be_bytes(page.get(i..i + 4)?.try_into().ok()?));
    let cells = u16_at(h + 3)? as usize;
    let right = u32_at(h + 8)?;
    // (key, left child) of each cell, in key order.
    let mut seps = Vec::with_capacity(cells);
    for i in 0..cells {
        let off = u16_at(h + 12 + 2 * i)? as usize;
        let left = u32_at(off)?;
        let mut at = off + 4;
        let len = varint(page, &mut at)? as usize;
        // The record's start is always local (overflow only cuts its end).
        let record = page.get(at..(at + len).min(page.len()))?;
        seps.push((first_two_ints(record)?, left));
    }
    // A lookup by `(hour, id)` seeks a prefix of the cells' records, which
    // sorts before every record it starts: it descends left of the first cell
    // whose key is not less, even an equal one (whose entry it then reaches
    // on its way back up).
    let mut out = Vec::new();
    let mut s = 0;
    for &k in keys {
        while s < seps.len() && seps[s].0 < k {
            s += 1;
        }
        out.push(seps.get(s).map_or(right, |&(_, left)| left));
    }
    out.dedup();
    Some(out)
}

/// Reads, overlapped level by level, the pages of the index B-tree rooted at
/// `root` (pages of `page_size` bytes in `index`) that a lookup of each of
/// `keys` visits, keys compared on the first two (integer) columns. Returns
/// the pages read; stops early on anything unexpected, or at [`MAX_PAGES`].
pub fn prefetch(index: &File, page_size: u64, root: u32, keys: &[(i64, i64)]) -> Result<usize> {
    if keys.is_empty() || !(512..=65536).contains(&page_size) {
        return Ok(0);
    }
    let mut keys = keys.to_vec();
    keys.sort_unstable();
    keys.dedup();
    let len = index.metadata()?.len();
    let mut level = vec![root];
    let mut read = 0;
    for _ in 0..MAX_DEPTH {
        level.sort_unstable();
        level.dedup();
        level.retain(|&p| p >= 1 && (p as u64) * page_size <= len);
        if level.is_empty() || read + level.len() > MAX_PAGES {
            break;
        }
        let ranges: Vec<(u64, u64)> = level
            .iter()
            .map(|&p| ((p as u64 - 1) * page_size, page_size))
            .collect();
        let pages = token_history::pread::read_slices(index, &ranges, 0)?;
        read += level.len();
        let mut next = Vec::new();
        for (k, &no) in level.iter().enumerate() {
            match children(pages.get(k), no, &keys) {
                Some(c) => next.extend(c),
                None => return Ok(read),
            }
        }
        level = next;
    }
    Ok(read)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    #[test]
    fn varints_and_ints() {
        let mut at = 0;
        assert_eq!(varint(&[0x7f], &mut at), Some(127));
        let mut at = 0;
        assert_eq!(varint(&[0x81, 0x00], &mut at), Some(128));
        let mut at = 0;
        assert_eq!(varint(&[0xff; 9], &mut at), Some(u64::MAX));
        assert_eq!(at, 9);
        assert_eq!(varint(&[0x81], &mut 0), None);
        assert_eq!(int(&[0xff, 0xfe], &mut 0, 2), Some(-2));
        assert_eq!(int(&[0, 1, 0], &mut 0, 3), Some(256));
        assert_eq!(int(&[], &mut 0, 8), Some(0));
        assert_eq!(int(&[1], &mut 0, 7), None);
        assert_eq!(int(&[1], &mut 0, 4), None);
    }

    /// Pages of `file` in the page cache, by `mincore` on a mapping.
    fn cached_pages(f: &File) -> Vec<bool> {
        use std::os::fd::AsRawFd;
        let len = f.metadata().unwrap().len() as usize;
        let ps = 4096;
        let n = len.div_ceil(ps);
        let mut v = vec![0u8; n];
        // SAFETY: a read-only shared mapping of the whole file, unmapped below.
        unsafe {
            let p = libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_SHARED,
                f.as_raw_fd(),
                0,
            );
            assert_ne!(p, libc::MAP_FAILED);
            libc::mincore(p, len, v.as_mut_ptr());
            libc::munmap(p, len);
        }
        v.into_iter().map(|b| b & 1 == 1).collect()
    }

    #[test]
    fn walks_to_the_leaves_of_the_keys_looked_up() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("index.sqlite");
        {
            let db = Connection::open(&path)?;
            db.execute_batch(
                "PRAGMA page_size=4096; CREATE TABLE filler(x BLOB);
                 CREATE TABLE blocks(hour INTEGER NOT NULL, id INTEGER NOT NULL, offset INTEGER NOT NULL, length INTEGER NOT NULL, rows INTEGER NOT NULL, row_start INTEGER NOT NULL, PRIMARY KEY(hour,id)) WITHOUT ROWID;",
            )?;
            // Hours of 1200 blocks, as a store seals them, with other pages between.
            for hour in 0..30i64 {
                let tx = db.unchecked_transaction()?;
                for id in 0..1200i64 {
                    tx.execute(
                        "INSERT INTO blocks VALUES(?1,?2,?3,40000,2048,?4)",
                        [498_000 + hour, id, id * 40_000, id * 2048],
                    )?;
                }
                tx.execute("INSERT INTO filler VALUES(zeroblob(20000))", [])?;
                tx.commit()?;
            }
        }
        let db = Connection::open(&path)?;
        let root: u32 = db.query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name='blocks'",
            [],
            |r| r.get(0),
        )?;
        let f = File::open(&path)?;
        let keys: Vec<(i64, i64)> = (0..30)
            .flat_map(|h| [(498_000 + h, 3), (498_000 + h, 1100)])
            .collect();
        let n = prefetch(&f, 4096, root, &keys)?;
        // Root, an interior level, and about one leaf per key.
        assert!(n > keys.len() / 2 && n < keys.len() + 20, "{n} pages");
        // Every page SQLite reads for these lookups is one the walk read:
        // after the walk, the lookups bring no new page into the cache.
        use std::os::fd::AsRawFd;
        let mut st = db.prepare("SELECT offset FROM blocks WHERE hour=?1 AND id=?2")?;
        let _: i64 = st.query_row([498_000, 0], |r| r.get(0))?; // schema loaded
        f.sync_all()?;
        // SAFETY: plain syscall on a valid descriptor.
        unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        if cached_pages(&f).iter().any(|c| *c) {
            // Eviction not honoured here (tmpfs): nothing to compare.
            return Ok(());
        }
        prefetch(&f, 4096, root, &keys)?;
        // Page 1 (header, change counter) is read by SQLite at each statement.
        token_history::pread::read_ranges(&f, &[(0, 4096)])?;
        let walked = cached_pages(&f);
        for &(h, id) in &keys {
            let _: i64 = st.query_row([h, id], |r| r.get(0))?;
        }
        let after = cached_pages(&f);
        let missed: Vec<usize> = (0..after.len())
            .filter(|&p| after[p] && !walked[p])
            .collect();
        assert!(
            missed.is_empty(),
            "pages SQLite read that the walk did not: {missed:?}"
        );
        assert!(walked.iter().filter(|c| **c).count() >= n / 2);
        // The same with the batched lookup of a window plan, on a new
        // connection (empty page cache of its own).
        let db = Connection::open(&path)?;
        let json = format!(
            "[{}]",
            keys.iter()
                .map(|&(h, b)| ((h << 32) | b).to_string())
                .collect::<Vec<_>>()
                .join(",")
        );
        let q = "SELECT count(*) FROM json_each(?1) AS j CROSS JOIN blocks AS b \
                 ON b.hour=(j.value>>32) AND b.id=(j.value&4294967295)";
        let _: i64 = db.query_row("SELECT count(*) FROM blocks WHERE hour=0", [], |r| r.get(0))?;
        // SAFETY: as above.
        unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        prefetch(&f, 4096, root, &keys)?;
        token_history::pread::read_ranges(&f, &[(0, 4096)])?;
        let walked = cached_pages(&f);
        let found: i64 = db.query_row(q, [json], |r| r.get(0))?;
        assert_eq!(found as usize, keys.len());
        let after = cached_pages(&f);
        let missed: Vec<usize> = (0..after.len())
            .filter(|&p| after[p] && !walked[p])
            .collect();
        assert!(
            missed.is_empty(),
            "pages the batched lookup read that the walk did not: {missed:?}"
        );
        Ok(())
    }

    #[test]
    fn stops_on_anything_unexpected() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("x");
        std::fs::write(&path, vec![7u8; 16384])?;
        let f = File::open(&path)?;
        assert_eq!(prefetch(&f, 4096, 2, &[(1, 1)])?, 1);
        assert_eq!(prefetch(&f, 4096, 9, &[(1, 1)])?, 0);
        assert_eq!(prefetch(&f, 4096, 2, &[])?, 0);
        assert_eq!(prefetch(&f, 100, 2, &[(1, 1)])?, 0);
        Ok(())
    }
}
