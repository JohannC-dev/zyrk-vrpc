//! `wallet_file::recompress` holds one copy frame at a time: its peak heap
//! does not grow with the frames of the hour (a real hour has ~1000 frames;
//! holding all their decoded rows took gigabytes). Alone in its binary: the
//! counting allocator sees no other test.
use anyhow::Result;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    collections::HashMap,
    path::Path,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};
use token_history::wallet_file::{self, Builder, FRAME_ROWS, WalletFile};

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            PEAK.fetch_max(LIVE.fetch_add(l.size(), Relaxed) + l.size(), Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
        LIVE.fetch_sub(l.size(), Relaxed);
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, size: usize) -> *mut u8 {
        let q = unsafe { System.realloc(p, l, size) };
        if !q.is_null() {
            if size > l.size() {
                let d = size - l.size();
                PEAK.fetch_max(LIVE.fetch_add(d, Relaxed) + d, Relaxed);
            } else {
                LIVE.fetch_sub(l.size() - size, Relaxed);
            }
        }
        q
    }
}

#[global_allocator]
static A: Counting = Counting;

fn address(tag: u8, i: u32) -> String {
    let mut k = [tag; 32];
    k[..4].copy_from_slice(&i.to_le_bytes());
    bs58::encode(k).into_string()
}

/// A wallet file of `frames` full copy frames, 32 rows per wallet.
fn synthetic(path: &Path, frames: u32) -> Result<()> {
    let hour = 490_000;
    let rows = frames * FRAME_ROWS as u32;
    let mut b = Builder::new(&path.with_extension("spill"), hour)?;
    let mut ids = HashMap::new();
    for n in 0..rows {
        let w = address(1, n % (rows / 32));
        let row = serde_json::json!({
            "mint": address(2, n % 7),
            "signature": format!("sig{n}"),
            "timestamp": hour * 3_600_000 + n as i64,
            "_archiveLine": n,
            "action": "buy",
            "txSigner": w,
            "tokenAmount": (n * 1000).to_string(),
            "quoteAmount": n.to_string(),
            "priceSol": 1.5e-7,
            "breakdown": [{"action": "buy", "trader": w, "tokenAmount": "1", "quoteAmount": "2"}],
        });
        let next = ids.len() as u32;
        b.add(n / 64, n % 64, &row, &row, &mut |t| {
            Ok(*ids.entry(t.to_owned()).or_insert(next))
        })?;
    }
    b.finish(path, &[7; 32], 1)?;
    Ok(())
}

/// Peak heap (bytes above the live heap at the start) of recompressing a
/// file of `frames` frames.
fn peak(dir: &Path, frames: u32) -> Result<usize> {
    let (src, out) = (
        dir.join(format!("src{frames}.t2")),
        dir.join(format!("out{frames}.t2")),
    );
    synthetic(&src, frames)?;
    let base = LIVE.load(Relaxed);
    PEAK.store(base, Relaxed);
    wallet_file::recompress(&src, &out, 1, &|e| anyhow::bail!("global id {e}"))?;
    let peak = PEAK.load(Relaxed) - base;
    assert_eq!(WalletFile::open(&out)?.frame_count(), frames as usize);
    Ok(peak)
}

#[test]
fn recompress_memory_does_not_grow_with_the_frames() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let small = peak(dir.path(), 2)?;
    let large = peak(dir.path(), 32)?;
    eprintln!("peak heap: 2 frames {small} B, 32 frames {large} B");
    // Holding every decoded row made the 32 frames ~16 times the 2.
    assert!(
        large < 2 * small + (1 << 20),
        "peak heap grows with the frames: {small} B for 2, {large} B for 32"
    );
    Ok(())
}
