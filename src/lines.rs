//! Lines of untrusted input with a size cap: `BufRead::lines` or `split`
//! keep reading until a newline, so one huge line (a zstd bomb, a broken
//! stream) fills memory first.
use std::io::{self, BufRead, Read};

/// Largest window of a zstd stream we decode (128 MiB): the PumpAPI archives
/// use 2 MiB (measured 10 November), the SQD portal its default. A larger
/// window would let a small stream claim gigabytes of memory.
pub const ZSTD_WINDOW_LOG_MAX: u32 = 27;

/// Lines of `r` without their `\n`, each at most `max` bytes; a longer one is
/// an `InvalidData` error (and ends the iteration).
pub struct Capped<R> {
    r: R,
    max: usize,
    done: bool,
}

pub fn capped<R: BufRead>(r: R, max: usize) -> Capped<R> {
    Capped {
        r,
        max,
        done: false,
    }
}

impl<R: BufRead> Iterator for Capped<R> {
    type Item = io::Result<Vec<u8>>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let mut buf = Vec::new();
        match (&mut self.r)
            .take(self.max as u64 + 1)
            .read_until(b'\n', &mut buf)
        {
            Ok(0) => None,
            Ok(_) => {
                if buf.last() == Some(&b'\n') {
                    buf.pop();
                }
                if buf.len() > self.max {
                    self.done = true;
                    return Some(Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("line longer than {} bytes", self.max),
                    )));
                }
                Some(Ok(buf))
            }
            Err(e) => Some(Err(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_are_split_and_a_huge_one_is_refused() {
        let got: Vec<_> = capped(&b"ab\n\ncd"[..], 4)
            .collect::<io::Result<_>>()
            .unwrap();
        assert_eq!(got, vec![b"ab".to_vec(), vec![], b"cd".to_vec()]);
        // Exactly the cap, newline included or not: fine.
        assert_eq!(capped(&b"abcd\nabcd"[..], 4).count(), 2);
        // One byte more: an error, then the end (memory never grows past it).
        let big = vec![b'x'; 1 << 20];
        let mut it = capped(&big[..], 1000);
        assert_eq!(
            it.next().unwrap().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert!(it.next().is_none());
    }

    #[test]
    fn a_zstd_stream_with_a_huge_window_is_refused() {
        // Compressed with a 2 GiB window: refused at the cap, read below it.
        let data = vec![7u8; 1 << 16];
        let mut enc = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
        enc.set_parameter(zstd::stream::raw::CParameter::WindowLog(31))
            .unwrap();
        enc.include_contentsize(false).unwrap();
        enc.write_all(&data).unwrap();
        let z = enc.finish().unwrap();
        let mut d = zstd::stream::read::Decoder::new(&z[..]).unwrap();
        d.window_log_max(ZSTD_WINDOW_LOG_MAX).unwrap();
        assert!(d.read_to_end(&mut Vec::new()).is_err());
        let mut d = zstd::stream::read::Decoder::new(&z[..]).unwrap();
        d.window_log_max(31).unwrap();
        let mut out = Vec::new();
        d.read_to_end(&mut out).unwrap();
        assert_eq!(out, data);
    }
    use std::io::Write;
}
