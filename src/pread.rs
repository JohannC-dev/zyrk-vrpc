//! Overlapped positional reads for cold storage.
//!
//! A cold read waits on the disk once per `pread`; issued one at a time, a
//! virtual SSD with erratic latency serves a few hundred per second, with ~8
//! in flight several times more. Both helpers here coalesce the ranges asked
//! for into runs, hint the kernel (`POSIX_FADV_WILLNEED`, asynchronous
//! readahead of every run at once), then read the runs with at most
//! [`IN_FLIGHT`] preads in flight. Memory stays bounded by what was asked for
//! (plus small gaps between coalesced ranges).
use anyhow::{Result, ensure};
use std::{fs::File, os::fd::AsRawFd, os::unix::fs::FileExt, sync::atomic::AtomicUsize};

/// Preads in flight at most.
pub const IN_FLIGHT: usize = 8;
/// Bytes of a gap that a run still spans (read and dropped) rather than split.
const GAP: u64 = 16 << 10;
/// Longest coalesced run of address pages.
const RUN: u64 = 256 << 10;

/// Asynchronous readahead of `[offset, offset + len)`; a hint, errors ignored.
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

/// Runs `f(i)` for `i in 0..n`, with up to [`IN_FLIGHT`] at once; results in order.
fn overlapped<T: Send>(n: usize, f: impl Fn(usize) -> Result<T> + Sync) -> Result<Vec<T>> {
    if n <= 1 {
        return (0..n).map(f).collect();
    }
    let next = AtomicUsize::new(0);
    let threads = n.min(IN_FLIGHT);
    let parts: Vec<Result<Vec<(usize, T)>>> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                s.spawn(|| {
                    let mut out = Vec::new();
                    loop {
                        let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if i >= n {
                            return Ok(out);
                        }
                        out.push((i, f(i)?));
                    }
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("pread worker panicked"))
            .collect()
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

/// The bytes of each `(offset, len)` range of `file`, in the order asked.
/// Exactly adjacent ranges (a token's consecutive blocks) are read with one
/// pread; the runs are read overlapped.
pub fn read_ranges(file: &File, ranges: &[(u64, u64)]) -> Result<Vec<Vec<u8>>> {
    if ranges.len() <= 1 {
        return ranges
            .iter()
            .map(|&(o, l)| {
                let mut b = vec![0; l as usize];
                file.read_exact_at(&mut b, o)?;
                Ok(b)
            })
            .collect();
    }
    let mut order: Vec<usize> = (0..ranges.len()).collect();
    order.sort_by_key(|&i| ranges[i]);
    // Runs: (offset, end, indices into `order`).
    let mut runs: Vec<(u64, u64, std::ops::Range<usize>)> = Vec::new();
    for (k, &i) in order.iter().enumerate() {
        let (o, l) = ranges[i];
        let end = o.checked_add(l).expect("range end");
        match runs.last_mut() {
            Some(r) if o == r.1 => {
                r.1 = end;
                r.2.end = k + 1;
            }
            _ => runs.push((o, end, k..k + 1)),
        }
    }
    for r in &runs {
        will_need(file, r.0, r.1 - r.0);
    }
    let bufs = overlapped(runs.len(), |k| {
        let (o, end, _) = &runs[k];
        let mut b = vec![0; (end - o) as usize];
        file.read_exact_at(&mut b, *o)?;
        Ok(b)
    })?;
    let mut out: Vec<Vec<u8>> = vec![Vec::new(); ranges.len()];
    for ((o, _, members), buf) in runs.iter().zip(bufs) {
        if members.len() == 1 {
            out[order[members.start]] = buf;
            continue;
        }
        for &i in &order[members.clone()] {
            let (ro, rl) = ranges[i];
            let at = (ro - o) as usize;
            out[i] = buf[at..at + rl as usize].to_vec();
        }
    }
    Ok(out)
}

/// Fixed-size records `ids` of `file` (record `i` at `i * N`): sorted, deduped,
/// coalesced into runs (gaps up to 16 KiB, runs up to 256 KiB), read
/// overlapped. Returned in id order, one per distinct id.
pub fn records<const N: usize>(file: &File, ids: &[u32]) -> Result<Vec<(u32, [u8; N])>> {
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    if ids.len() == 1 {
        let mut k = [0u8; N];
        file.read_exact_at(&mut k, ids[0] as u64 * N as u64)?;
        return Ok(vec![(ids[0], k)]);
    }
    let at = |id: u32| id as u64 * N as u64;
    let mut runs: Vec<std::ops::Range<usize>> = Vec::new();
    for k in 0..ids.len() {
        match runs.last_mut() {
            Some(r)
                if at(ids[k]) <= at(ids[k - 1]) + N as u64 + GAP
                    && at(ids[k]) + N as u64 - at(ids[r.start]) <= RUN =>
            {
                r.end = k + 1
            }
            _ => runs.push(k..k + 1),
        }
    }
    let span = |r: &std::ops::Range<usize>| (at(ids[r.start]), at(ids[r.end - 1]) + N as u64);
    for r in &runs {
        let (o, e) = span(r);
        will_need(file, o, e - o);
    }
    let parts = overlapped(runs.len(), |k| {
        let (o, e) = span(&runs[k]);
        let mut b = vec![0; (e - o) as usize];
        file.read_exact_at(&mut b, o)?;
        Ok(ids[runs[k].clone()]
            .iter()
            .map(|&id| {
                let s = (at(id) - o) as usize;
                (id, b[s..s + N].try_into().unwrap())
            })
            .collect::<Vec<_>>())
    })?;
    let out: Vec<(u32, [u8; N])> = parts.into_iter().flatten().collect();
    ensure!(out.len() == ids.len(), "records read");
    Ok(out)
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

    #[test]
    fn ranges_in_asked_order() -> Result<()> {
        let (f, d) = file(1 << 20);
        // Adjacent, overlapping-free, unordered, a duplicate, empty.
        let ranges = [
            (5000, 100),
            (0, 10),
            (10, 20),
            (30, 0),
            (700_000, 4096),
            (5000, 100),
            (5100, 1),
            (1_000_000, 48_576),
        ];
        let got = read_ranges(f.as_file(), &ranges)?;
        for (&(o, l), g) in ranges.iter().zip(&got) {
            assert_eq!(&d[o as usize..(o + l) as usize], &g[..]);
        }
        assert!(read_ranges(f.as_file(), &[(1 << 20, 1)]).is_err());
        assert!(read_ranges(f.as_file(), &[(0, 1), (1 << 20, 1)]).is_err());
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
