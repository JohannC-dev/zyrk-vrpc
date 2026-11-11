//! Base58 (Bitcoin alphabet) text of addresses and signatures, spelled as
//! `bs58::encode` spells it: leading zero bytes as `1`, then the big-endian
//! number in base 58. Several times faster on 32 and 64 bytes (the number is
//! converted 32 bits at a time into base 58^5 limbs instead of one byte at a
//! time into base 58 digits). Longer inputs go to `bs58`.
const ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
/// 58^5, the largest power of 58 below 2^32.
const LIMB: u64 = 656_356_768;
/// Inputs up to this length are converted here.
const MAX: usize = 64;
/// Base 58^5 limbs of a number of `MAX` bytes (88 digits at most).
const LIMBS: usize = 18;

/// Appends the base58 text of `input` to `out`.
pub(crate) fn encode_into(input: &[u8], out: &mut String) {
    if input.len() > MAX {
        out.push_str(&bs58::encode(input).into_string());
        return;
    }
    let zeros = input.iter().take_while(|b| **b == 0).count();
    let rest = &input[zeros..];
    let mut limbs = [0u32; LIMBS];
    let mut n = 0usize;
    // out = out * 2^shift + w, in base 58^5 (least significant limb first).
    let mut add = |w: u64, shift: u32| {
        let mut carry = w;
        for l in limbs[..n].iter_mut() {
            let x = (u64::from(*l) << shift) | carry;
            *l = (x % LIMB) as u32;
            carry = x / LIMB;
        }
        while carry > 0 {
            limbs[n] = (carry % LIMB) as u32;
            carry /= LIMB;
            n += 1;
        }
    };
    let head = rest.len() % 4;
    if head > 0 {
        let w = rest[..head]
            .iter()
            .fold(0u64, |w, b| w << 8 | u64::from(*b));
        add(w, 8 * head as u32);
    }
    for c in rest[head..].chunks_exact(4) {
        add(u64::from(u32::from_be_bytes([c[0], c[1], c[2], c[3]])), 32);
    }
    // Digits from the least significant, written from the end.
    let mut buf = [0u8; MAX * 2];
    let mut at = buf.len();
    for (i, &l) in limbs[..n].iter().enumerate() {
        let mut l = l;
        if i + 1 == n {
            while l > 0 {
                at -= 1;
                buf[at] = ALPHABET[(l % 58) as usize];
                l /= 58;
            }
        } else {
            for _ in 0..5 {
                at -= 1;
                buf[at] = ALPHABET[(l % 58) as usize];
                l /= 58;
            }
        }
    }
    for _ in 0..zeros {
        at -= 1;
        buf[at] = b'1';
    }
    // Only alphabet bytes were written.
    out.push_str(std::str::from_utf8(&buf[at..]).expect("base58 alphabet"));
}

/// The base58 text of `input`.
pub(crate) fn encode(input: &[u8]) -> String {
    let mut s = String::with_capacity(input.len() * 138 / 100 + 1);
    encode_into(input, &mut s);
    s
}

#[cfg(test)]
mod tests {
    use super::encode;

    #[test]
    fn spelled_as_bs58() {
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let mut rnd = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        let check = |v: &[u8]| assert_eq!(encode(v), bs58::encode(v).into_string(), "{v:?}");
        check(&[]);
        for len in 0..=80usize {
            check(&vec![0; len]);
            check(&vec![255; len]);
            for zeros in 0..len.min(4) {
                for _ in 0..200 {
                    let mut v: Vec<u8> = (0..len).map(|_| rnd() as u8).collect();
                    v[..zeros].iter_mut().for_each(|b| *b = 0);
                    check(&v);
                    // A number with few significant bytes.
                    let mut w = vec![0u8; len];
                    if len > 0 {
                        w[len - 1] = rnd() as u8;
                    }
                    check(&w);
                }
            }
        }
    }
}
