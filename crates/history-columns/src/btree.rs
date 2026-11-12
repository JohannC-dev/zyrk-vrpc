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
    let header = usize::try_from(varint(record, &mut at)?).ok()?;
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
    let end = at.checked_add(n)?;
    let bytes = b.get(*at..end)?;
    *at = end;
    // Big-endian two's complement of `n` bytes.
    let mut v: i64 = if bytes[0] & 0x80 != 0 { -1 } else { 0 };
    for &x in bytes {
        v = (v << 8) | x as i64;
    }
    Some(v)
}

/// The first column of a record, when it is a blob (or text).
fn first_blob(record: &[u8]) -> Option<Vec<u8>> {
    let mut at = 0;
    let header = usize::try_from(varint(record, &mut at)?).ok()?;
    let t = varint(record, &mut at)?;
    if at > header || t < 12 {
        return None;
    }
    let n = usize::try_from((t - 12) / 2).ok()?;
    record
        .get(header..header.checked_add(n)?)
        .map(<[u8]>::to_vec)
}

/// Child pages of interior index page `page` (number `no`) that a lookup of
/// each of `keys` (sorted) descends to; `None` when not an interior index
/// page, `Some(empty)` for a leaf. `key` reads a cell's key from its record.
fn children<K: Ord>(
    page: &[u8],
    no: u32,
    keys: &[K],
    key: impl Fn(&[u8]) -> Option<K>,
) -> Option<Vec<u32>> {
    let h = if no == 1 { 100 } else { 0 };
    let kind = *page.get(h)?;
    match kind {
        0x0a => return Some(Vec::new()),
        0x02 => {}
        _ => return None,
    }
    // Offsets come from the page: checked arithmetic throughout.
    let u16_at = |i: usize| {
        Some(u16::from_be_bytes(
            page.get(i..i.checked_add(2)?)?.try_into().ok()?,
        ))
    };
    let u32_at = |i: usize| {
        Some(u32::from_be_bytes(
            page.get(i..i.checked_add(4)?)?.try_into().ok()?,
        ))
    };
    let cells = u16_at(h + 3)? as usize;
    let right = u32_at(h + 8)?;
    // (key, left child) of each cell, in key order.
    let mut seps = Vec::with_capacity(cells.min(page.len() / 2));
    for i in 0..cells {
        let off = u16_at(h.checked_add(12)?.checked_add(i.checked_mul(2)?)?)? as usize;
        let left = u32_at(off)?;
        let mut at = off.checked_add(4)?;
        let len = usize::try_from(varint(page, &mut at)?).unwrap_or(usize::MAX);
        // The record's start is always local (overflow only cuts its end).
        // A key that does not fit in its local part (a blob separator of
        // table `keys` longer than the page keeps) gives `None`: the whole
        // walk stops there, a lost prefetch only (SQLite reads the pages).
        let record = page.get(at..at.saturating_add(len).min(page.len()))?;
        seps.push((key(record)?, left));
    }
    // A lookup by `(hour, id)` seeks a prefix of the cells' records, which
    // sorts before every record it starts: it descends left of the first cell
    // whose key is not less, even an equal one (whose entry it then reaches
    // on its way back up).
    let mut out = Vec::new();
    let mut s = 0;
    for k in keys {
        while s < seps.len() && seps[s].0 < *k {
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
    walk(
        index,
        page_size,
        root,
        keys,
        first_two_ints,
        &|| false,
        usize::MAX,
    )
}

/// [`prefetch`], a level read [`CHUNK`] pages at a time, stopped as soon
/// as `over()` (asked before each).
pub fn prefetch_within(
    index: &File,
    page_size: u64,
    root: u32,
    keys: &[(i64, i64)],
    over: &dyn Fn() -> bool,
) -> Result<usize> {
    walk(index, page_size, root, keys, first_two_ints, over, CHUNK)
}

/// [`prefetch_within`] of an index B-tree whose first column is a blob
/// (table `keys`), keys compared as SQLite compares blobs (bytes, then
/// length).
pub fn prefetch_blobs_within(
    index: &File,
    page_size: u64,
    root: u32,
    keys: &[Vec<u8>],
    over: &dyn Fn() -> bool,
) -> Result<usize> {
    walk(index, page_size, root, keys, first_blob, over, CHUNK)
}

/// Pages read together at most, between two questions to `over`.
pub const CHUNK: usize = 64;

fn walk<K: Ord + Clone>(
    index: &File,
    page_size: u64,
    root: u32,
    keys: &[K],
    key: fn(&[u8]) -> Option<K>,
    over: &dyn Fn() -> bool,
    chunk: usize,
) -> Result<usize> {
    if keys.is_empty() || !(512..=65536).contains(&page_size) {
        return Ok(0);
    }
    let mut keys = keys.to_vec();
    keys.sort_unstable();
    keys.dedup();
    let len = index.metadata()?.len();
    let mut level = vec![root];
    let mut read: usize = 0;
    for _ in 0..MAX_DEPTH {
        level.sort_unstable();
        level.dedup();
        level.retain(|&p| p >= 1 && (p as u64).saturating_mul(page_size) <= len);
        if level.is_empty() || read.saturating_add(level.len()) > MAX_PAGES {
            break;
        }
        let mut next = Vec::new();
        for part in level.chunks(chunk) {
            if over() {
                return Ok(read);
            }
            let ranges: Vec<(u64, u64)> = part
                .iter()
                .map(|&p| ((p as u64 - 1) * page_size, page_size))
                .collect();
            let pages = token_history::pread::read_slices(index, &ranges, 0)?;
            read += part.len();
            for (k, &no) in part.iter().enumerate() {
                match children(pages.get(k), no, &keys, key) {
                    Some(c) => next.extend(c),
                    None => return Ok(read),
                }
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

    /// The `keys` table (blob primary key): every page the id lookups of
    /// some addresses read is one the walk read.
    #[test]
    fn walks_a_blob_keyed_tree() -> Result<()> {
        // On the build's file system (a tmpfs `TMPDIR` does not evict).
        let target = concat!(env!("CARGO_MANIFEST_DIR"), "/../../target");
        std::fs::create_dir_all(target)?;
        let dir = tempfile::tempdir_in(target)?;
        let path = dir.path().join("index.sqlite");
        let addr = |i: u64| -> Vec<u8> {
            let mut x = i.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            (0..32)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x as u8
                })
                .collect()
        };
        {
            let db = Connection::open(&path)?;
            db.execute_batch(
                "PRAGMA page_size=4096; CREATE TABLE keys(addr BLOB PRIMARY KEY, id INTEGER NOT NULL) WITHOUT ROWID;",
            )?;
            let tx = db.unchecked_transaction()?;
            for i in 0..30_000u64 {
                tx.execute(
                    "INSERT INTO keys VALUES(?1,?2)",
                    rusqlite::params![addr(i), i as i64],
                )?;
            }
            tx.commit()?;
        }
        let db = Connection::open(&path)?;
        let root: u32 = db.query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name='keys'",
            [],
            |r| r.get(0),
        )?;
        let mut st = db.prepare("SELECT id FROM keys WHERE addr=?1")?;
        let _: i64 = st.query_row([addr(0)], |r| r.get(0))?;
        // Present keys, and absent ones (a lookup of an unknown address).
        let keys: Vec<Vec<u8>> = (0..40u64)
            .map(|i| addr(i * 701))
            .chain((0..10).map(|i| addr(1_000_000 + i)))
            .collect();
        let f = File::open(&path)?;
        f.sync_all()?;
        use std::os::fd::AsRawFd;
        // SAFETY: plain syscall on a valid descriptor.
        unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        if cached_pages(&f).iter().any(|c| *c) {
            return Ok(());
        }
        // Over its budget from the start: reads nothing.
        assert_eq!(prefetch_blobs_within(&f, 4096, root, &keys, &|| true)?, 0);
        let n = prefetch_blobs_within(&f, 4096, root, &keys, &|| false)?;
        assert!(n > 10 && n < keys.len() + 20, "{n} pages");
        token_history::pread::read_ranges(&f, &[(0, 4096)])?;
        let walked = cached_pages(&f);
        for (i, k) in keys.iter().enumerate() {
            let id: Option<i64> = st.query_row([k], |r| r.get(0)).ok();
            assert_eq!(id.is_some(), i < 40);
        }
        let after = cached_pages(&f);
        let missed: Vec<usize> = (0..after.len())
            .filter(|&p| after[p] && !walked[p])
            .collect();
        assert!(
            missed.is_empty(),
            "pages SQLite read that the walk did not: {missed:?}"
        );
        assert_eq!(
            first_blob(&[3, 76, 1, 0xaa]),
            None,
            "record shorter than its blob"
        );
        assert!(!missed.is_empty() || walked.iter().any(|c| *c));
        Ok(())
    }

    /// An interior index page of one cell whose payload length is the
    /// varint of nine 0xff bytes (u64::MAX): no overflow, no record.
    #[test]
    fn a_huge_payload_length_is_refused_without_overflow() {
        let mut page = vec![0u8; 4096];
        page[0] = 0x02;
        page[3..5].copy_from_slice(&1u16.to_be_bytes());
        page[8..12].copy_from_slice(&7u32.to_be_bytes());
        // Cell pointer to 100: left child 5, then the payload length.
        page[12..14].copy_from_slice(&100u16.to_be_bytes());
        page[100..104].copy_from_slice(&5u32.to_be_bytes());
        page[104..113].fill(0xff);
        assert_eq!(children(&page, 2, &[(1, 1)], first_two_ints), None);
        // Cell pointers past the page, integers past the record.
        page[12..14].copy_from_slice(&u16::MAX.to_be_bytes());
        assert_eq!(children(&page, 2, &[(1, 1)], first_two_ints), None);
        let mut at = usize::MAX;
        assert_eq!(int(&[1, 2], &mut at, 6), None);
        assert_eq!(first_two_ints(&[0xff; 12]), None);
    }

    /// Small deterministic generator (xorshift).
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n.max(1)
        }
    }

    /// Random pages, and real index pages corrupted at random: never a
    /// panic (overflow checks on in tests), never more than `MAX_PAGES`
    /// read, and the walk ends.
    #[test]
    fn random_and_corrupted_pages_never_panic() -> Result<()> {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        for _ in 0..20_000 {
            let len = [0, 1, 13, 100, 512, 4096][rng.below(6) as usize];
            let mut page: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
            if len > 0 && rng.below(2) == 0 {
                page[0] = [0x02, 0x0a][rng.below(2) as usize];
            }
            let keys: Vec<(i64, i64)> = (0..rng.below(5))
                .map(|_| (rng.next() as i64, rng.next() as i64))
                .collect();
            let _ = children(&page, 1 + rng.below(3) as u32, &keys, first_two_ints);
            let _ = first_blob(&page);
            let mut at = rng.below(len as u64 + 2) as usize;
            let _ = varint(&page, &mut at);
            let _ = first_two_ints(&page);
        }
        // A real `blocks` table, its pages corrupted.
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("index.sqlite");
        {
            let db = Connection::open(&path)?;
            db.execute_batch(
                "PRAGMA page_size=4096;
                 CREATE TABLE blocks(hour INTEGER NOT NULL, id INTEGER NOT NULL, offset INTEGER NOT NULL, length INTEGER NOT NULL, rows INTEGER NOT NULL, row_start INTEGER NOT NULL, PRIMARY KEY(hour,id)) WITHOUT ROWID;",
            )?;
            let tx = db.unchecked_transaction()?;
            for hour in 0..10i64 {
                for id in 0..800i64 {
                    tx.execute(
                        "INSERT INTO blocks VALUES(?1,?2,?3,40000,2048,?4)",
                        [hour, id, id * 40_000, id * 2048],
                    )?;
                }
            }
            tx.commit()?;
        }
        let root: u32 = Connection::open(&path)?.query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name='blocks'",
            [],
            |r| r.get(0),
        )?;
        let clean = std::fs::read(&path)?;
        let keys: Vec<(i64, i64)> = (0..10).flat_map(|h| [(h, 1), (h, 700)]).collect();
        let bad = dir.path().join("bad.sqlite");
        for _ in 0..300 {
            let mut b = clean.clone();
            for _ in 0..1 + rng.below(40) {
                let i = rng.below(b.len() as u64) as usize;
                b[i] = match rng.below(3) {
                    0 => 0xff,
                    1 => 0,
                    _ => rng.next() as u8,
                };
            }
            std::fs::write(&bad, &b)?;
            let f = File::open(&bad)?;
            let pages = b.len() as u32 / 4096;
            for r in [root, 1 + rng.below(pages as u64 + 3) as u32] {
                let n = prefetch(&f, 4096, r, &keys)?;
                assert!(n <= MAX_PAGES);
            }
        }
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
