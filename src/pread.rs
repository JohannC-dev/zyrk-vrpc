//! Overlapped positional reads for cold storage.
//!
//! A cold read waits on the disk once per `pread`; issued one at a time, a
//! virtual SSD with erratic latency serves a few hundred per second, with ~8
//! in flight several times more. The helpers here coalesce the ranges asked
//! for into runs, then read each run from the page cache without waiting
//! (`preadv2(RWF_NOWAIT)`): a warm read ends there, on the calling thread.
//! What the cache misses is hinted to the kernel (`POSIX_FADV_WILLNEED`,
//! asynchronous readahead of every missing run at once) and read with
//! blocking preads: inline for one run, overlapped for several. Memory stays
//! bounded by what was asked for (plus the gaps bridged between coalesced
//! ranges).
//!
//! Blocking reads go through the process-wide fair queue of
//! [`crate::read_queue`] (`TOKEN_HISTORY_READ_DEPTH` in flight at most for
//! the whole process, default 8, callers served round robin): a single run
//! is read inline once the queue gives it a slot, several by the queue's I/O
//! threads. With `TOKEN_HISTORY_READ_QUEUE=off` (or when no I/O thread can be
//! started), each batch starts its own threads instead, [`IN_FLIGHT`] at most.
use anyhow::{Result, ensure};
use std::{
    fs::File,
    os::fd::AsRawFd,
    os::unix::fs::FileExt,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    },
};

/// Preads in flight at most per batch, without the queue.
pub const IN_FLIGHT: usize = 8;
/// Bytes of a gap that a run still spans (read and dropped) rather than split.
pub const GAP: u64 = 16 << 10;
/// Longest run that bridges gaps (adjacent or overlapping ranges always merge).
const RUN: u64 = 256 << 10;

/// Bytes of one read-ahead step ([`will_need_step`]): one `posix_fadvise`
/// call, which Linux serves up to the larger of the file's readahead window
/// and the device's largest I/O (128 KiB by default), dropping the rest.
pub const HINT_STEP: u64 = 128 << 10;

/// Asynchronous readahead of `[offset, offset + len)`; a hint, errors ignored.
/// One call, as before the read queue: Linux reads at most one readahead
/// window of it (the blocking read that follows reads the rest).
pub fn will_need(file: &File, offset: u64, len: u64) {
    if len > 0 {
        // SAFETY: plain syscall on a valid descriptor.
        unsafe {
            libc::posix_fadvise(
                file.as_raw_fd(),
                offset as libc::off_t,
                len as libc::off_t,
                libc::POSIX_FADV_WILLNEED,
            );
        }
    }
}

/// One read-ahead step: readahead of `[offset, offset + len)` with `len` at
/// most [`HINT_STEP`] (more is cut); the bytes hinted.
pub fn will_need_step(file: &File, offset: u64, len: u64) -> u64 {
    let n = len.min(HINT_STEP);
    will_need(file, offset, n);
    n
}

/// Whether the page holding byte `offset` of `file` is in the page cache and
/// read (`preadv2(RWF_NOWAIT)` of one byte, never waits): `Some(false)` while
/// it is still being read from the disk or absent, `None` when this cannot
/// be told (unsupported by the file system, refused). Past the end: `Some(true)`.
pub fn is_cached(file: &File, offset: u64) -> Option<bool> {
    if NO_PREADV2.load(Relaxed) {
        return None;
    }
    let mut b = [0u8; 1];
    let iov = libc::iovec {
        iov_base: b.as_mut_ptr().cast(),
        iov_len: 1,
    };
    // SAFETY: `iov` points into `b`, writable for one byte for the duration
    // of the call; the descriptor is valid.
    let n = unsafe {
        libc::preadv2(
            file.as_raw_fd(),
            &iov,
            1,
            offset as libc::off_t,
            libc::RWF_NOWAIT,
        )
    };
    if n >= 0 {
        return Some(true);
    }
    match std::io::Error::last_os_error().raw_os_error() {
        Some(libc::EAGAIN) => Some(false),
        Some(libc::EPERM | libc::ENOSYS) => {
            NO_PREADV2.store(true, Relaxed);
            None
        }
        _ => None,
    }
}

/// A read-ahead job for the queue's hint thread (see
/// [`crate::read_queue::Queue::hint_push`]); `false` when not taken (queue
/// off, or the hints waiting already at their bounds).
pub fn will_need_later(stream: u64, tag: i64, work: crate::read_queue::HintWork) -> bool {
    crate::read_queue::Queue::global().is_some_and(|q| q.hint_push(stream, tag, work))
}

/// Reads into `buf` the bytes at `offset` the page cache holds, without
/// waiting on the disk: how many were read before the first missing page
/// (fewer than asked also when the file ends, or the call is unsupported;
/// the blocking read that follows decides).
fn from_cache(file: &File, buf: &mut [u8], offset: u64) -> usize {
    let mut done = 0;
    while done < buf.len() && !NO_PREADV2.load(Relaxed) {
        let rest = &mut buf[done..];
        let iov = libc::iovec {
            iov_base: rest.as_mut_ptr().cast(),
            iov_len: rest.len(),
        };
        // SAFETY: `iov` points into `buf`, writable for `iov_len` bytes, for
        // the duration of the call; the descriptor is valid.
        let n = unsafe {
            libc::preadv2(
                file.as_raw_fd(),
                &iov,
                1,
                (offset + done as u64) as libc::off_t,
                libc::RWF_NOWAIT,
            )
        };
        if n < 0 {
            // Refused for the whole process (seccomp, old kernel): not asked again.
            let e = std::io::Error::last_os_error().raw_os_error();
            if matches!(e, Some(libc::EPERM | libc::ENOSYS)) {
                NO_PREADV2.store(true, Relaxed);
            }
        }
        if n <= 0 {
            break;
        }
        done += n as usize;
    }
    done
}

/// The bytes at `offset` the page cache holds, read into `buf` without
/// waiting on the disk: how many, from the start of `buf`.
pub fn read_cached(file: &File, buf: &mut [u8], offset: u64) -> usize {
    from_cache(file, buf, offset)
}

/// `preadv2` refused to this process: the cache is not read first.
static NO_PREADV2: AtomicBool = AtomicBool::new(false);

#[cfg(test)]
thread_local! {
    /// Fan-outs (worker threads started) by the calling thread.
    static FANOUTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// `f` of each blocking read, through the process-wide queue; results in
/// order. One read is run inline (once the queue gives it a slot).
fn overlapped<I: Send, T: Send>(
    items: Vec<I>,
    f: impl Fn(I) -> Result<T> + Sync,
) -> Result<Vec<T>> {
    let n = items.len();
    if n == 0 {
        return Ok(Vec::new());
    }
    #[cfg(test)]
    if n > 1 {
        FANOUTS.with(|c| c.set(c.get() + 1));
    }
    match crate::read_queue::Queue::global() {
        Some(q) if n == 1 => {
            let item = items.into_iter().next().expect("one item");
            Ok(vec![q.with_permit(|| f(item))?])
        }
        Some(q) => q.run_all(items, f),
        None => per_batch_threads(items, f),
    }
}

/// [`overlapped`] without the queue: up to [`IN_FLIGHT`] threads of this
/// batch's own (one item inline; inline too when no thread can start).
fn per_batch_threads<I: Send, T: Send>(
    items: Vec<I>,
    f: impl Fn(I) -> Result<T> + Sync,
) -> Result<Vec<T>> {
    let n = items.len();
    if n <= 1 {
        return items.into_iter().map(f).collect();
    }
    let slots: Vec<Mutex<Option<I>>> = items.into_iter().map(|i| Mutex::new(Some(i))).collect();
    let next = AtomicUsize::new(0);
    let parts: Vec<Result<Vec<(usize, T)>>> = std::thread::scope(|s| {
        let work = || {
            let mut out = Vec::new();
            loop {
                let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if i >= n {
                    return Ok(out);
                }
                let item = slots[i].lock().unwrap().take().expect("item taken once");
                out.push((i, f(item)?));
            }
        };
        let handles: Vec<_> = (0..n.min(IN_FLIGHT))
            .map_while(|_| std::thread::Builder::new().spawn_scoped(s, work).ok())
            .collect();
        // No thread could start: read here.
        let mut parts: Vec<Result<Vec<(usize, T)>>> = Vec::new();
        if handles.is_empty() {
            parts.push(work());
        }
        parts.extend(
            handles
                .into_iter()
                .map(|h| h.join().expect("pread worker panicked")),
        );
        parts
    });
    let mut all: Vec<Option<T>> = (0..n).map(|_| None).collect();
    for p in parts {
        for (i, v) in p? {
            all[i] = Some(v);
        }
    }
    Ok(all
        .into_iter()
        .map(|v| v.expect("every index read"))
        .collect())
}

/// The bytes of each `(file, offset, len)`: from the page cache first, then
/// what it missed hinted and read blocking, overlapped when several miss.
fn fetch(reads: &[(&File, u64, u64)]) -> Result<Vec<Vec<u8>>> {
    let mut bufs: Vec<Vec<u8>> = Vec::with_capacity(reads.len());
    // Reads the cache did not complete: (read, bytes already read, buffer).
    let mut missing: Vec<(usize, usize, Vec<u8>)> = Vec::new();
    for (k, &(file, offset, len)) in reads.iter().enumerate() {
        let mut b = vec![0; usize::try_from(len)?];
        let done = from_cache(file, &mut b, offset);
        if done < b.len() {
            missing.push((k, done, std::mem::take(&mut b)));
        }
        bufs.push(b);
    }
    for &(k, done, _) in &missing {
        let (file, offset, len) = reads[k];
        will_need(file, offset + done as u64, len - done as u64);
    }
    let read = overlapped(missing, |(k, done, mut b)| {
        let (file, offset, _) = reads[k];
        file.read_exact_at(&mut b[done..], offset + done as u64)?;
        Ok((k, b))
    })?;
    for (k, b) in read {
        bufs[k] = b;
    }
    Ok(bufs)
}

/// `file.read_exact_at(buf, offset)` as the batches read: from the page
/// cache first, without waiting; what it misses read blocking on the calling
/// thread once the queue gives it a slot (no hint: a single read).
pub fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    let done = from_cache(file, buf, offset);
    if done == buf.len() {
        return Ok(());
    }
    let rest = &mut buf[done..];
    let at = offset + done as u64;
    match crate::read_queue::Queue::global() {
        Some(q) => q.with_permit(|| file.read_exact_at(rest, at)),
        None => file.read_exact_at(rest, at),
    }
}

/// Ranges of one file to read together; ranges closer than `gap` bytes are
/// read with one pread (the bytes between are read and dropped).
pub struct Batch<'a> {
    pub file: &'a File,
    pub ranges: &'a [(u64, u64)],
    pub gap: u64,
}

/// The bytes of each range of a [`Batch`], slices of the runs read.
pub struct Slices {
    bufs: Vec<Vec<u8>>,
    /// (run, start in the run, length) of each range, in the order asked.
    at: Vec<(usize, usize, usize)>,
}

impl Slices {
    pub fn get(&self, i: usize) -> &[u8] {
        let (b, s, l) = self.at[i];
        &self.bufs[b][s..s + l]
    }
    pub fn len(&self) -> usize {
        self.at.len()
    }
    pub fn is_empty(&self) -> bool {
        self.at.is_empty()
    }
    /// Runs read (preads issued, at most).
    pub fn runs(&self) -> usize {
        self.bufs.len()
    }
    /// Each range in its own buffer: a run of exactly one range is moved,
    /// the ranges of a coalesced run are copied out.
    pub fn into_vecs(mut self) -> Vec<Vec<u8>> {
        let mut members = vec![0usize; self.bufs.len()];
        for &(b, _, _) in &self.at {
            members[b] += 1;
        }
        let at = std::mem::take(&mut self.at);
        at.iter()
            .map(|&(b, s, l)| {
                if members[b] == 1 && s == 0 && l == self.bufs[b].len() {
                    std::mem::take(&mut self.bufs[b])
                } else {
                    self.bufs[b][s..s + l].to_vec()
                }
            })
            .collect()
    }
}

/// Runs of ranges: `(offset, end)` each, and `(run, start in run)` of each range.
type Plan = (Vec<(u64, u64)>, Vec<(usize, usize)>);

/// The runs of `ranges`. Sorted by offset, a range joins the last run when it overlaps or
/// touches it, or starts within `gap` bytes of its end and the run stays
/// within [`RUN`] bytes.
fn plan(ranges: &[(u64, u64)], gap: u64) -> Result<Plan> {
    let mut order: Vec<usize> = (0..ranges.len()).collect();
    order.sort_by_key(|&i| ranges[i]);
    let mut runs: Vec<(u64, u64)> = Vec::new();
    let mut at = vec![(0, 0); ranges.len()];
    for i in order {
        let (o, l) = ranges[i];
        let end = o.checked_add(l).expect("range end");
        match runs.last_mut() {
            Some(r) if o <= r.1 || (o - r.1 <= gap && end - r.0 <= RUN) => r.1 = r.1.max(end),
            _ => runs.push((o, end)),
        }
        let r = runs.len() - 1;
        at[i] = (r, usize::try_from(o - runs[r].0)?);
    }
    Ok((runs, at))
}

/// The ranges of each batch, all read in one pass (page cache, then the
/// misses of every batch overlapped).
pub fn read_batches(batches: &[Batch<'_>]) -> Result<Vec<Slices>> {
    let mut reads: Vec<(&File, u64, u64)> = Vec::new();
    let mut plans = Vec::with_capacity(batches.len());
    for b in batches {
        let (runs, at) = plan(b.ranges, b.gap)?;
        plans.push((runs.len(), at));
        reads.extend(runs.iter().map(|&(o, e)| (b.file, o, e - o)));
    }
    let mut bufs = fetch(&reads)?.into_iter();
    Ok(plans
        .into_iter()
        .zip(batches)
        .map(|((n, at), b)| Slices {
            bufs: bufs.by_ref().take(n).collect(),
            at: at
                .into_iter()
                .zip(b.ranges)
                .map(|((r, s), &(_, l))| (r, s, l as usize))
                .collect(),
        })
        .collect())
}

/// The bytes of each `(offset, len)` range of `file`, as slices of runs
/// coalesced across gaps of up to `gap` bytes.
pub fn read_slices(file: &File, ranges: &[(u64, u64)], gap: u64) -> Result<Slices> {
    let mut v = read_batches(&[Batch { file, ranges, gap }])?;
    Ok(v.pop().expect("one batch"))
}

/// Bytes of runs read together at most by [`read_packed`].
const PACKED_BATCH: u64 = 8 << 20;

/// The bytes of each `(offset, len)` range of `file`, as [`read_slices`]
/// reads them, copied out into one buffer: the runs (and the gaps they
/// bridge) are read [`PACKED_BATCH`] bytes at a time and dropped, so memory
/// stays bounded by the bytes asked for, however sparse.
pub fn read_packed(file: &File, ranges: &[(u64, u64)], gap: u64) -> Result<Slices> {
    let (runs, at) = plan(ranges, gap)?;
    let mut members: Vec<Vec<usize>> = vec![Vec::new(); runs.len()];
    for (i, &(r, _)) in at.iter().enumerate() {
        members[r].push(i);
    }
    let mut packed = Vec::with_capacity(ranges.len());
    let mut total = 0;
    for &(_, l) in ranges {
        let l = usize::try_from(l)?;
        packed.push((0, total, l));
        total += l;
    }
    let mut flat = vec![0u8; total];
    let mut k = 0;
    while k < runs.len() {
        let (mut end, mut bytes) = (k + 1, runs[k].1 - runs[k].0);
        while end < runs.len() && bytes + runs[end].1 - runs[end].0 <= PACKED_BATCH {
            bytes += runs[end].1 - runs[end].0;
            end += 1;
        }
        let reads: Vec<(&File, u64, u64)> = runs[k..end]
            .iter()
            .map(|&(o, e)| (file, o, e - o))
            .collect();
        for (r, buf) in (k..end).zip(fetch(&reads)?) {
            for &i in &members[r] {
                let (s, (_, to, l)) = (at[i].1, packed[i]);
                flat[to..to + l].copy_from_slice(&buf[s..s + l]);
            }
        }
        k = end;
    }
    Ok(Slices {
        bufs: vec![flat],
        at: packed,
    })
}

/// The bytes of each `(offset, len)` range of `file`, in the order asked.
/// Adjacent ranges (a token's consecutive blocks) are read with one pread.
pub fn read_ranges(file: &File, ranges: &[(u64, u64)]) -> Result<Vec<Vec<u8>>> {
    Ok(read_slices(file, ranges, 0)?.into_vecs())
}

/// Fixed-size records `ids` of `file` (record `i` at `i * N`): sorted, deduped,
/// coalesced into runs (gaps up to 16 KiB, runs up to 256 KiB). Returned in id
/// order, one per distinct id.
pub fn records<const N: usize>(file: &File, ids: &[u32]) -> Result<Vec<(u32, [u8; N])>> {
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    let ranges: Vec<(u64, u64)> = ids
        .iter()
        .map(|&id| (id as u64 * N as u64, N as u64))
        .collect();
    let read = read_packed(file, &ranges, GAP)?;
    ensure!(read.len() == ids.len(), "records read");
    Ok(ids
        .iter()
        .enumerate()
        .map(|(k, &id)| (id, read.get(k).try_into().expect("record size")))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn file(n: usize) -> (tempfile::NamedTempFile, Vec<u8>) {
        let data: Vec<u8> = (0..n).map(|i| (i * 7 + i / 251) as u8).collect();
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(&data).unwrap();
        (f, data)
    }

    fn fanouts() -> usize {
        FANOUTS.with(|c| c.get())
    }

    /// Drops `f` from the page cache (where the file system lets it).
    fn evict(f: &File) {
        f.sync_all().unwrap();
        // SAFETY: plain syscall on a valid descriptor.
        unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    }

    #[test]
    fn ranges_in_asked_order() -> Result<()> {
        let (f, d) = file(1 << 20);
        // Adjacent, overlapping, unordered, a duplicate, empty.
        let ranges = [
            (5000, 100),
            (0, 10),
            (10, 20),
            (30, 0),
            (700_000, 4096),
            (5000, 100),
            (5050, 100),
            (5100, 1),
            (1_000_000, 48_576),
        ];
        for cold in [false, true] {
            if cold {
                evict(f.as_file());
            }
            let got = read_ranges(f.as_file(), &ranges)?;
            for (&(o, l), g) in ranges.iter().zip(&got) {
                assert_eq!(&d[o as usize..(o + l) as usize], &g[..]);
            }
        }
        assert!(read_ranges(f.as_file(), &[(1 << 20, 1)]).is_err());
        assert!(read_ranges(f.as_file(), &[(0, 1), (1 << 20, 1)]).is_err());
        assert!(read_ranges(f.as_file(), &[((1 << 20) - 10, 20)]).is_err());
        assert!(read_ranges(f.as_file(), &[])?.is_empty());
        Ok(())
    }

    #[test]
    fn gaps_coalesced() -> Result<()> {
        let (f, d) = file(4 << 20);
        // 64-byte rows a few KiB apart, unordered: one run per 256 KiB.
        let mut ranges: Vec<(u64, u64)> = (0..1000u64).map(|i| (i * 3000 + 17, 64)).collect();
        ranges.reverse();
        ranges.swap(3, 500);
        // A row past a gap too wide to bridge, a duplicate, one overlapping.
        ranges.push((3 << 20, 64));
        ranges.push((17, 64));
        ranges.push((40, 64));
        let s = read_slices(f.as_file(), &ranges, GAP)?;
        assert_eq!(s.len(), ranges.len());
        for (k, &(o, l)) in ranges.iter().enumerate() {
            assert_eq!(&d[o as usize..(o + l) as usize], s.get(k));
        }
        // 88 rows per 256 KiB run (87 * 3000 + 64 <= RUN), plus the far row.
        assert_eq!(s.runs(), 1000usize.div_ceil(88) + 1);
        // Without a gap, each row is its own run (the overlapping one joins).
        let s = read_slices(f.as_file(), &ranges, 0)?;
        assert_eq!(s.runs(), 1001);
        assert_eq!(s.get(1002), &d[40..104]);
        Ok(())
    }

    #[test]
    fn one_run_read_inline() -> Result<()> {
        let (f, d) = file(1 << 20);
        let before = fanouts();
        // Cold or warm, adjacent ranges are one run: no thread.
        evict(f.as_file());
        let got = read_ranges(f.as_file(), &[(4096, 10), (4106, 90_000), (0, 4096)])?;
        assert_eq!(got[1], &d[4106..94_106]);
        assert_eq!(got[2], &d[..4096]);
        let r = records::<32>(f.as_file(), &[3, 1, 2])?;
        assert_eq!(r[2].1, d[96..128]);
        assert_eq!(fanouts(), before);
        // Several runs from the page cache: read without threads too, where
        // the file system serves `RWF_NOWAIT`.
        let ranges = [(0, 4096), (500_000, 4096), (900_000, 100)];
        read_ranges(f.as_file(), &ranges)?;
        let mut probe = vec![0; 4096];
        let warm = from_cache(f.as_file(), &mut probe, 500_000) == probe.len();
        let before = fanouts();
        let got = read_ranges(f.as_file(), &ranges)?;
        assert_eq!(got[1], &d[500_000..504_096]);
        if warm {
            assert_eq!(fanouts(), before);
        }
        // Cold, several runs are read overlapped (where eviction works).
        // (Probed away from the ranges: a miss starts readahead.)
        evict(f.as_file());
        let cold = from_cache(f.as_file(), &mut probe, 200_000) == 0;
        let before = fanouts();
        let got = read_ranges(f.as_file(), &ranges)?;
        assert_eq!(got[2], &d[900_000..900_100]);
        if cold {
            assert_eq!(fanouts(), before + 1);
        }
        Ok(())
    }

    #[test]
    fn batches_in_one_pass() -> Result<()> {
        let (a, da) = file(1 << 20);
        let (b, db) = file(300_000);
        let ra = [(10, 100), (800_000, 5)];
        let rb = [(299_990, 10), (0, 1), (100, 64)];
        let s = read_batches(&[
            Batch {
                file: a.as_file(),
                ranges: &ra,
                gap: 0,
            },
            Batch {
                file: b.as_file(),
                ranges: &rb,
                gap: GAP,
            },
        ])?;
        assert_eq!((s[0].runs(), s[1].runs()), (2, 2));
        assert_eq!(s[0].get(1), &da[800_000..800_005]);
        assert_eq!(s[1].get(0), &db[299_990..]);
        assert_eq!(s[1].get(2), &db[100..164]);
        Ok(())
    }

    #[test]
    fn packed_in_batches() -> Result<()> {
        let (f, d) = file(30 << 20);
        // Runs of 1 MiB (several batches), rows a gap apart, unordered.
        let mut ranges: Vec<(u64, u64)> =
            (0..12u64).map(|i| (i * (2 << 20), (1 << 20) + 1)).collect();
        ranges.extend((0..500u64).map(|i| ((25 << 20) + i * 5000, 64)));
        ranges.push((7, 3));
        ranges.push((0, 0));
        ranges.reverse();
        let p = read_packed(f.as_file(), &ranges, GAP)?;
        assert_eq!((p.len(), p.runs()), (ranges.len(), 1));
        for (k, &(o, l)) in ranges.iter().enumerate() {
            assert_eq!(p.get(k), &d[o as usize..(o + l) as usize]);
        }
        assert_eq!(p.bufs[0].len(), 12 * ((1 << 20) + 1) + 500 * 64 + 3);
        assert!(read_packed(f.as_file(), &[(30 << 20, 1)], GAP).is_err());
        assert!(read_packed(f.as_file(), &[], GAP)?.is_empty());
        Ok(())
    }

    #[test]
    fn records_sorted_deduped() -> Result<()> {
        let (f, d) = file(32 * 40_000);
        let ids = [39_999, 3, 3, 4, 900, 20_000, 0, 1000, 1001, 5000];
        let got = records::<32>(f.as_file(), &ids)?;
        let mut want: Vec<u32> = ids.to_vec();
        want.sort_unstable();
        want.dedup();
        assert_eq!(got.iter().map(|g| g.0).collect::<Vec<_>>(), want);
        for (id, k) in got {
            assert_eq!(&d[id as usize * 32..id as usize * 32 + 32], &k[..]);
        }
        assert!(records::<32>(f.as_file(), &[1, 40_000]).is_err());
        assert!(records::<32>(f.as_file(), &[]).unwrap().is_empty());
        Ok(())
    }

    /// Deterministic pseudo-random order (no rand dependency).
    fn shuffle<T>(v: &mut [T], mut seed: u64) {
        for i in (1..v.len()).rev() {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            v.swap(i, (seed >> 33) as usize % (i + 1));
        }
    }

    #[test]
    fn many_far_apart_ranges_more_runs_than_workers() -> Result<()> {
        let (f, d) = file(4 << 20);
        // 64 runs 64 KiB apart (> IN_FLIGHT, so each worker reads several),
        // some of them several adjacent ranges, plus duplicates and empties.
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        for k in 0..64u64 {
            let o = k * 65_536 + k;
            let l = 1 + k * 37 % 3000;
            ranges.push((o, l));
            if k % 3 == 0 {
                ranges.push((o + l, 17));
                ranges.push((o + l + 17, 5));
            }
            if k % 5 == 0 {
                ranges.push((o, l));
                ranges.push((o + 40_000, 0));
            }
        }
        ranges.push(((4 << 20) - 9, 9));
        ranges.push((0, 0));
        assert!(ranges.len() >= 50);
        for seed in 0..5 {
            shuffle(&mut ranges, seed);
            let got = read_ranges(f.as_file(), &ranges)?;
            assert_eq!(got.len(), ranges.len());
            for (&(o, l), g) in ranges.iter().zip(&got) {
                assert_eq!(&d[o as usize..(o + l) as usize], &g[..], "({o}, {l})");
            }
        }
        // Empty ranges only, and nothing asked.
        let empty = read_ranges(f.as_file(), &[(10, 0), (5, 0), (10, 0)])?;
        assert!(empty.iter().all(|b| b.is_empty()) && empty.len() == 3);
        assert!(read_ranges(f.as_file(), &[])?.is_empty());
        Ok(())
    }

    #[test]
    fn a_short_read_among_many_runs_is_an_error() {
        let (f, _) = file(1 << 20);
        let mut ranges: Vec<(u64, u64)> = (0..60u64).map(|k| (k * 16_000, 100)).collect();
        // Past the end, and straddling it, among the last runs read.
        ranges.push(((1 << 20) - 50, 100));
        assert!(read_ranges(f.as_file(), &ranges).is_err());
        ranges.pop();
        ranges.insert(7, (1 << 20, 1));
        assert!(read_ranges(f.as_file(), &ranges).is_err());
        ranges.remove(7);
        assert!(read_ranges(f.as_file(), &ranges).is_ok());
    }

    #[test]
    fn without_the_queue_batches_read_alike() -> Result<()> {
        let (f, d) = file(2 << 20);
        let items: Vec<(u64, u64)> = (0..40u64).map(|k| (k * 50_000 + k, 1 + k * 97)).collect();
        let read = |(o, l): (u64, u64)| {
            let mut b = vec![0; l as usize];
            f.as_file().read_exact_at(&mut b, o)?;
            Ok(b)
        };
        let queued = overlapped(items.clone(), read)?;
        let own = per_batch_threads(items.clone(), read)?;
        assert_eq!(queued, own);
        for (&(o, l), b) in items.iter().zip(&own) {
            assert_eq!(&d[o as usize..(o + l) as usize], &b[..]);
        }
        assert!(per_batch_threads(vec![(2 << 20, 1)], read).is_err());
        assert!(per_batch_threads(Vec::new(), read)?.is_empty());
        Ok(())
    }

    #[test]
    fn concurrent_cold_readers_share_the_process_depth() -> Result<()> {
        let Some(q) = crate::read_queue::Queue::global() else {
            return Ok(());
        };
        let files: Vec<_> = (0..6).map(|_| file(3 << 20)).collect();
        std::thread::scope(|s| {
            for (f, d) in &files {
                s.spawn(move || {
                    for round in 0..3u64 {
                        evict(f.as_file());
                        let ranges: Vec<(u64, u64)> =
                            (0..30u64).map(|k| (k * 100_000 + round, 4096)).collect();
                        let got = read_ranges(f.as_file(), &ranges).unwrap();
                        for (&(o, l), g) in ranges.iter().zip(&got) {
                            assert_eq!(&d[o as usize..(o + l) as usize], &g[..]);
                        }
                    }
                });
            }
        });
        assert!(q.peak() <= q.depth(), "{} > {}", q.peak(), q.depth());
        Ok(())
    }

    #[test]
    fn many_records_runs_in_id_order() -> Result<()> {
        let n = 200_000u32;
        let (f, d) = file(32 * n as usize);
        // Ids 20 000 records (640 KB, > GAP) apart: one run each, 10 runs
        // per worker; with near neighbours (same run) and duplicates.
        let mut ids: Vec<u32> = Vec::new();
        for k in 0..80u32 {
            let id = k * 2_500 + k % 7;
            ids.extend([id, id + 1, id + 300, id]);
        }
        ids.push(n - 1);
        // A long dense stretch: cut into several runs by the RUN cap.
        ids.extend(100_000..120_000);
        let mut want = ids.clone();
        want.sort_unstable();
        want.dedup();
        for seed in 0..3 {
            shuffle(&mut ids, seed);
            let got = records::<32>(f.as_file(), &ids)?;
            assert_eq!(got.iter().map(|g| g.0).collect::<Vec<_>>(), want);
            for (id, k) in &got {
                let at = *id as usize * 32;
                assert_eq!(&d[at..at + 32], &k[..]);
            }
        }
        // Short read: an id past the end among many runs.
        ids.push(n);
        assert!(records::<32>(f.as_file(), &ids).is_err());
        assert_eq!(records::<32>(f.as_file(), &[7, 7, 7])?.len(), 1);
        Ok(())
    }
}
