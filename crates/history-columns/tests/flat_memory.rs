//! Memory of the flat decoder on hostile frames: never more than the
//! projection (`packed2::project`) allocates for the same frame and rows,
//! measured with a counting allocator (one test: nothing else allocates
//! meanwhile).
use history_columns::profile::{flat_positions, project_positions};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering},
};
use token_history::packed2::{self, MAGIC, MAX_ITEMS};

struct Counting;
static NOW: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            let now = NOW.fetch_add(l.size(), Ordering::Relaxed) + l.size();
            PEAK.fetch_max(now, Ordering::Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
        NOW.fetch_sub(l.size(), Ordering::Relaxed);
    }
}
#[global_allocator]
static A: Counting = Counting;

/// Bytes allocated at the peak of `f`, above what was allocated before.
fn peak<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let base = NOW.load(Ordering::Relaxed);
    PEAK.store(base, Ordering::Relaxed);
    let r = f();
    (r, PEAK.load(Ordering::Relaxed) - base)
}

/// A frame of `n` rows, each an object (dense) holding `keys` keys, every
/// value null: a few bytes a value, the most values a frame can claim.
fn objects(n: usize, keys: &[&str]) -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    packed2::uint(&mut out, n as u128);
    packed2::uint(&mut out, 0);
    out.extend(std::iter::repeat_n(6u8, n));
    out.push(0);
    packed2::uint(&mut out, keys.len() as u128);
    for k in keys {
        packed2::uint(&mut out, k.len() as u128);
        out.extend(k.as_bytes());
        out.extend(std::iter::repeat_n(1u8, n));
    }
    out
}

const KEYS: [&str; 6] = [
    "mint",
    "timestamp",
    "price",
    "breakdown",
    "recipients",
    "other",
];

#[test]
fn hostile_frames_cost_no_more_than_the_projection() {
    // What the decoders set up once per process.
    let small = objects(2, &KEYS);
    for market in [false, true] {
        assert!(flat_positions(&small, None, market).is_some());
        project_positions(&small, None, market).unwrap();
    }
    // A header claiming the most rows (and one more), without them: both
    // reject it; the flat decoder before allocating anything for them.
    for n in [MAX_ITEMS, MAX_ITEMS + 1] {
        let mut raw = MAGIC.to_vec();
        packed2::uint(&mut raw, n as u128);
        packed2::uint(&mut raw, 0);
        for market in [false, true] {
            let (flat, flat_bytes) = peak(|| flat_positions(&raw, Some(&[0]), market));
            let (tree, tree_bytes) = peak(|| project_positions(&raw, Some(&[0]), market));
            assert!(flat.is_none() && tree.is_err(), "{n}");
            assert!(flat_bytes < 4096, "{n}: {flat_bytes} bytes");
            assert!(flat_bytes <= tree_bytes, "{n}: {flat_bytes} > {tree_bytes}");
        }
    }
    // Real rows, many of them: one asked for (a wallet's position), or
    // all of them (a block scan).
    for (n, keys) in [
        (1_000_000, &KEYS[..0]),
        (1_000_000, &KEYS[..2]),
        (100_000, &KEYS[..]),
    ] {
        let raw = objects(n, keys);
        for market in [false, true] {
            let last = [n as u32 - 1];
            for positions in [Some(&[0u32][..]), Some(&last[..]), None] {
                if positions.is_none() && n > 100_000 {
                    continue;
                }
                let (flat, flat_bytes) = peak(|| flat_positions(&raw, positions, market));
                let (tree, tree_bytes) = peak(|| project_positions(&raw, positions, market));
                let what = format!(
                    "{n} rows, {} keys, {positions:?}, market {market}",
                    keys.len()
                );
                assert!(flat.is_some(), "{what}: left to the projection");
                assert_eq!(tree.unwrap(), positions.map_or(n, |p| p.len()), "{what}");
                assert!(
                    flat_bytes <= tree_bytes,
                    "{what}: {flat_bytes} > {tree_bytes} bytes"
                );
                eprintln!("{what}: flat {flat_bytes} bytes, projection {tree_bytes}");
            }
        }
    }
}
