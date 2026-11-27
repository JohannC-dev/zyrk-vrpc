//! zstd frames decompressed with one reused context per thread.
//!
//! `zstd::bulk::decompress(src, limit)` creates a `ZSTD_DCtx` and reserves
//! `limit` bytes for every frame (without the crate's `experimental` feature
//! it cannot read the frame's size first). For chunks of a few KiB read by
//! the thousand, that is most of the work: [`decompress`] gives the same
//! bytes and errors with one context per thread and a buffer of the size the
//! frame header records.
use anyhow::{Context, Result, bail};
use std::cell::RefCell;
use zstd::zstd_safe::DCtx;

thread_local! {
    static ONE_SHOT: RefCell<Option<DCtx<'static>>> = const { RefCell::new(None) };
    static STREAM: RefCell<Option<DCtx<'static>>> = const { RefCell::new(None) };
}

/// Largest context a thread keeps between frames: a streaming context
/// holds its window (2 MiB at level 3, 8 MiB at level 19, up to the
/// limit asked); above this one it is freed after its frame, as before.
const KEEP: usize = 4 << 20;

/// Runs `f` with this thread's context of `slot` (a fresh one when it is in
/// use further up the stack).
fn with(
    slot: &'static std::thread::LocalKey<RefCell<Option<DCtx<'static>>>>,
    f: impl FnOnce(&mut DCtx<'static>) -> Result<Vec<u8>>,
) -> Result<Vec<u8>> {
    slot.with(|cell| match cell.try_borrow_mut() {
        Ok(mut held) => {
            if held.is_none() {
                *held = Some(DCtx::try_create().context("zstd context")?);
            }
            let out = f(held.as_mut().unwrap());
            if held.as_ref().is_some_and(|c| c.sizeof() > KEEP) {
                *held = None;
            }
            out
        }
        Err(_) => f(&mut DCtx::try_create().context("zstd context")?),
    })
}

fn zstd_err(code: usize) -> anyhow::Error {
    anyhow::anyhow!("zstd: {}", zstd::zstd_safe::get_error_name(code))
}

/// The frames of `src` decompressed, at most `limit` bytes: what
/// `zstd::bulk::decompress(src, limit)` gives (same bytes, an error where it
/// errs). A frame that records its size (every frame `zstd::bulk::compress`
/// writes) is decoded into a buffer of exactly that size, refused above
/// `limit`, so a corrupt or hostile header never reserves more than `limit`.
/// Some callers check a CRC first, others (token_meta, wallet_day_index,
/// thp2::decompress_within users) have none: the cap is what bounds them.
pub fn decompress(src: &[u8], limit: usize) -> Result<Vec<u8>> {
    with(&ONE_SHOT, |ctx| {
        if let Ok(Some(n)) = zstd::zstd_safe::get_frame_content_size(src) {
            if n > limit as u64 {
                bail!("zstd frame of {n} bytes, more than {limit}");
            }
            let mut out = Vec::with_capacity(n as usize);
            // One frame of `n` bytes; concatenated frames need more room
            // and fall to the general path below.
            if ctx.decompress(&mut out, src).is_ok() && out.len() as u64 == n {
                return Ok(out);
            }
        }
        let mut out = Vec::with_capacity(limit);
        ctx.decompress(&mut out, src).map_err(zstd_err)?;
        Ok(out)
    })
}

/// The first `max` bytes of the frames of `src` streamed (frames of unknown
/// size), a window of at most 2^`window_log_max` (27: the decoder's
/// default), through this thread's streaming context: its window buffer is
/// kept from one frame to the next. Callers ask one byte past their limit
/// and refuse a longer output.
pub fn stream_take(src: &[u8], max: u64, window_log_max: u32) -> Result<Vec<u8>> {
    use std::io::Read;
    with(&STREAM, |ctx| {
        let mut d = zstd::stream::read::Decoder::with_context(src, ctx);
        // The context's parameters survive the session reset; set each time.
        d.window_log_max(window_log_max)?;
        let mut raw = Vec::new();
        (&mut d).take(max).read_to_end(&mut raw)?;
        Ok(raw)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(raw: &[u8]) -> Vec<u8> {
        zstd::bulk::compress(raw, 3).unwrap()
    }

    #[test]
    fn same_as_bulk_decompress() {
        let raws: Vec<Vec<u8>> = vec![
            vec![],
            b"a".to_vec(),
            (0..100_000u32)
                .flat_map(|i| (i % 251).to_le_bytes())
                .collect(),
        ];
        for raw in &raws {
            let z = frame(raw);
            for limit in [
                0,
                1,
                raw.len().saturating_sub(1),
                raw.len(),
                raw.len() + 1,
                256 << 20,
            ] {
                let a = decompress(&z, limit).ok();
                let b = zstd::bulk::decompress(&z, limit).ok();
                assert_eq!(a, b, "len {} limit {limit}", raw.len());
            }
        }
    }

    #[test]
    fn concatenated_and_sizeless_frames() {
        let (a, b) = (b"first frame ".repeat(50), b"second".repeat(70));
        let mut z = frame(&a);
        z.extend(frame(&b));
        let both = [a.clone(), b.clone()].concat();
        assert_eq!(decompress(&z, 1 << 20).unwrap(), both);
        assert_eq!(zstd::bulk::decompress(&z, 1 << 20).unwrap(), both);
        assert!(decompress(&z, both.len() - 1).is_err());
        // Streamed frames do not record their size.
        let s = zstd::stream::encode_all(&a[..], 3).unwrap();
        assert_eq!(
            zstd::zstd_safe::get_frame_content_size(&s).ok().flatten(),
            None
        );
        assert_eq!(decompress(&s, 1 << 20).unwrap(), a);
        assert!(decompress(&s, a.len() - 1).is_err());
        assert_eq!(stream_take(&s, 1 << 20, 27).unwrap(), a);
        assert_eq!(stream_take(&s, 5, 27).unwrap(), a[..5]);
    }

    #[test]
    fn corrupt_frames_err_and_the_context_recovers() {
        let raw = b"some bytes to compress ".repeat(400);
        let z = frame(&raw);
        let mut bad = z.clone();
        let mid = bad.len() / 2;
        bad[mid] ^= 0x55;
        bad.truncate(bad.len() - 3);
        assert!(decompress(&bad, 1 << 20).is_err());
        assert!(decompress(b"not zstd at all", 1 << 20).is_err());
        assert!(stream_take(&bad, 1 << 20, 27).is_err());
        // The reused context decodes the next frame as a fresh one would.
        assert_eq!(decompress(&z, 1 << 20).unwrap(), raw);
        assert_eq!(stream_take(&z, 1 << 20, 27).unwrap(), raw);
    }

    /// A frame with a large window leaves no large context behind.
    #[test]
    fn large_windows_are_not_kept() {
        let raw: Vec<u8> = (0..24u32 << 20)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        let s = zstd::stream::encode_all(&raw[..], 19).unwrap();
        assert_eq!(stream_take(&s, 64 << 20, 27).unwrap(), raw);
        let kept = STREAM.with(|c| c.borrow().as_ref().map_or(0, |c| c.sizeof()));
        assert!(kept <= KEEP, "{kept}");
        let small = zstd::stream::encode_all(&b"abc".repeat(1000)[..], 3).unwrap();
        stream_take(&small, 1 << 20, 27).unwrap();
        let kept = STREAM.with(|c| c.borrow().as_ref().map_or(0, |c| c.sizeof()));
        assert!(kept > 0 && kept <= KEEP, "{kept}");
    }

    #[test]
    fn a_header_claiming_more_than_the_limit_reserves_nothing() {
        let z = frame(&vec![7u8; 1 << 16]);
        let e = decompress(&z, 1 << 10).unwrap_err().to_string();
        assert!(e.contains("more than"), "{e}");
    }
}
