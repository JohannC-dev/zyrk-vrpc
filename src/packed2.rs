//! THP2: lossless column encoding of JSON rows with one string dictionary per
//! frame. Same value model as THP1 (absent vs null, exact decimal spelling), but
//! every string column and sparse-map key shares the frame dictionary, so an
//! address used as signer, trader and fee recipient is stored once.
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Map, Number, Value};
use std::{
    collections::{BTreeSet, HashMap},
    str::FromStr,
};

const MAGIC: &[u8; 4] = b"THP2";
const MAX_ITEMS: usize = 4_000_000;
const MAX_BYTES: usize = 128 * 1024 * 1024;
const MAX_DEPTH: usize = 64;

pub fn uint(out: &mut Vec<u8>, mut n: u128) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}
fn signed(out: &mut Vec<u8>, n: i128) {
    uint(out, ((n << 1) ^ (n >> 127)) as u128);
}
fn bytes(out: &mut Vec<u8>, value: &[u8]) {
    uint(out, value.len() as u128);
    out.extend_from_slice(value);
}

// Same exact-decimal rule as THP1: plain decimal spelling only, otherwise literal.
fn decimal(s: &str) -> Option<(i128, usize)> {
    if s.contains(['e', 'E']) {
        return None;
    }
    let scale = s.split_once('.').map_or(0, |(_, tail)| tail.len());
    if scale > 38 {
        return None;
    }
    let n = s.replace('.', "").parse::<i128>().ok()?;
    if n.checked_abs()? > i128::MAX / 2 || (n == 0 && s.starts_with('-')) {
        return None;
    }
    Some((n, scale))
}
fn decimal_text(n: i128, scale: usize) -> String {
    let negative = n < 0;
    let mut digits = n.unsigned_abs().to_string();
    if scale > 0 {
        if digits.len() <= scale {
            digits = format!("{}{}", "0".repeat(scale + 1 - digits.len()), digits);
        }
        digits.insert(digits.len() - scale, '.');
    }
    if negative {
        digits.insert(0, '-');
    }
    digits
}
fn kind(v: Option<&Value>) -> u8 {
    match v {
        None => 0,
        Some(Value::Null) => 1,
        Some(Value::Bool(_)) => 2,
        Some(Value::Number(_)) => 3,
        Some(Value::String(_)) => 4,
        Some(Value::Array(_)) => 5,
        Some(Value::Object(_)) => 6,
    }
}

struct Encoder<'a> {
    ids: HashMap<&'a str, usize>,
    dictionary: Vec<&'a str>,
}
impl<'a> Encoder<'a> {
    fn id(&mut self, s: &'a str) -> usize {
        *self.ids.entry(s).or_insert_with(|| {
            self.dictionary.push(s);
            self.dictionary.len() - 1
        })
    }
    fn column(
        &mut self,
        out: &mut Vec<u8>,
        values: &[Option<&'a Value>],
        depth: usize,
    ) -> Result<()> {
        ensure!(
            depth <= MAX_DEPTH && values.len() <= MAX_ITEMS,
            "column limit"
        );
        for &v in values {
            out.push(kind(v));
        }
        for tag in 2..=6 {
            let group: Vec<&'a Value> = values
                .iter()
                .filter(|v| kind(**v) == tag)
                .filter_map(|v| *v)
                .collect();
            if group.is_empty() {
                continue;
            }
            match tag {
                2 => out.extend(group.iter().map(|v| u8::from(v.as_bool().unwrap()))),
                3 => {
                    let literals: Vec<_> = group
                        .iter()
                        .map(|v| v.as_number().unwrap().to_string())
                        .collect();
                    let parsed: Vec<_> = literals.iter().map(|s| decimal(s)).collect();
                    out.extend(parsed.iter().map(|v| u8::from(v.is_none())));
                    for (_, scale) in parsed.iter().flatten() {
                        uint(out, *scale as u128);
                    }
                    let mut previous = 0i128;
                    for (n, _) in parsed.iter().flatten() {
                        signed(out, *n - previous);
                        previous = *n;
                    }
                    for (literal, value) in literals.iter().zip(&parsed) {
                        if value.is_none() {
                            bytes(out, literal.as_bytes());
                        }
                    }
                }
                4 => {
                    for v in group {
                        let id = self.id(v.as_str().unwrap());
                        uint(out, id as u128);
                    }
                }
                5 => {
                    let mut flattened = Vec::new();
                    for v in group {
                        let array = v.as_array().unwrap();
                        uint(out, array.len() as u128);
                        flattened.extend(array.iter().map(Some));
                    }
                    self.column(out, &flattened, depth + 1)?;
                }
                6 => {
                    let keys: BTreeSet<&'a str> = group
                        .iter()
                        .flat_map(|v| v.as_object().unwrap().keys().map(String::as_str))
                        .collect();
                    let entries: usize = group.iter().map(|v| v.as_object().unwrap().len()).sum();
                    if keys.len().saturating_mul(group.len()) > entries.saturating_mul(4) {
                        // Sparse maps (wallet-keyed): keys go through the dictionary.
                        out.push(1);
                        let mut values = Vec::with_capacity(entries);
                        for v in &group {
                            let object = v.as_object().unwrap();
                            uint(out, object.len() as u128);
                        }
                        for v in &group {
                            for (key, value) in v.as_object().unwrap() {
                                let id = self.id(key);
                                uint(out, id as u128);
                                values.push(Some(value));
                            }
                        }
                        self.column(out, &values, depth + 1)?;
                        continue;
                    }
                    out.push(0);
                    uint(out, keys.len() as u128);
                    for key in keys {
                        bytes(out, key.as_bytes());
                        let field: Vec<_> = group.iter().map(|v| v.get(key)).collect();
                        self.column(out, &field, depth + 1)?;
                    }
                }
                _ => unreachable!(),
            }
            ensure!(out.len() <= MAX_BYTES, "packed frame too large");
        }
        Ok(())
    }
}

pub fn encode(rows: &[Value]) -> Result<Vec<u8>> {
    encode_with(rows, &mut |_| None)
}

/// `external` may map an exact 32-byte address to a global dictionary id;
/// the frame then stores the id instead of the 32 bytes (tag 1).
pub fn encode_with(
    rows: &[Value],
    external: &mut dyn FnMut(&[u8; 32]) -> Option<u32>,
) -> Result<Vec<u8>> {
    ensure!(rows.len() <= MAX_ITEMS, "too many rows");
    let mut encoder = Encoder {
        ids: HashMap::new(),
        dictionary: Vec::new(),
    };
    let mut body = Vec::new();
    encoder.column(&mut body, &rows.iter().map(Some).collect::<Vec<_>>(), 0)?;
    let mut out = MAGIC.to_vec();
    uint(&mut out, rows.len() as u128);
    uint(&mut out, encoder.dictionary.len() as u128);
    for s in &encoder.dictionary {
        // Base58 addresses/signatures as raw bytes only when the round trip is exact.
        let raw = if (32..=88).contains(&s.len()) {
            bs58::decode(s)
                .into_vec()
                .ok()
                .filter(|v| (v.len() == 32 || v.len() == 64) && bs58::encode(v).into_string() == *s)
        } else {
            None
        };
        let id = raw
            .as_ref()
            .filter(|v| v.len() == 32)
            .and_then(|v| external(v.as_slice().try_into().unwrap()));
        match raw {
            Some(_) if id.is_some() => {
                out.push(1);
                uint(&mut out, id.unwrap() as u128);
            }
            Some(v) => {
                out.push(v.len() as u8);
                out.extend(v);
            }
            None => {
                out.push(0);
                bytes(&mut out, s.as_bytes());
            }
        }
    }
    out.extend(body);
    ensure!(out.len() <= MAX_BYTES, "packed frame too large");
    Ok(out)
}

// Dictionary entry, resolved on first use by a wanted value.
enum Word<'a> {
    Text(String),
    Local(&'a str),
    Base58(&'a [u8]),
    External(u32),
}

struct Reader<'a> {
    data: &'a [u8],
    items: usize,
    dictionary: Vec<Word<'a>>,
    external: &'a dyn Fn(u32) -> Result<String>,
}
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        ensure!(n <= self.data.len(), "truncated packed frame");
        let (v, rest) = self.data.split_at(n);
        self.data = rest;
        Ok(v)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn uint(&mut self) -> Result<u128> {
        let mut n = 0u128;
        for shift in (0..=126).step_by(7) {
            let b = self.byte()?;
            ensure!(shift != 126 || b <= 3, "varint overflow");
            n |= ((b & 127) as u128) << shift;
            if b < 128 {
                return Ok(n);
            }
        }
        bail!("varint overflow")
    }
    fn count(&mut self) -> Result<usize> {
        let n = usize::try_from(self.uint()?)?;
        ensure!(n <= MAX_ITEMS, "count limit");
        Ok(n)
    }
    fn signed(&mut self) -> Result<i128> {
        let n = self.uint()?;
        Ok((n >> 1) as i128 ^ -((n & 1) as i128))
    }
    fn raw_string(&mut self) -> Result<&'a [u8]> {
        let n = self.count()?;
        self.take(n)
    }
    /// Resolves the word in place; returns its length.
    fn settle(&mut self, id: usize) -> Result<usize> {
        let entry = self.dictionary.get_mut(id).context("dictionary index")?;
        let text = match entry {
            Word::Text(s) => return Ok(s.len()),
            Word::Local(s) => (*s).to_owned(),
            Word::Base58(b) => bs58::encode(b).into_string(),
            Word::External(e) => (self.external)(*e)?,
        };
        let len = text.len();
        *entry = Word::Text(text);
        Ok(len)
    }
    fn resolve(&mut self, id: usize) -> Result<String> {
        self.settle(id)?;
        match &self.dictionary[id] {
            Word::Text(s) => Ok(s.clone()),
            _ => unreachable!(),
        }
    }
    /// Dictionary word, resolved only when `want`.
    fn word(&mut self, want: bool) -> Result<Option<String>> {
        let id = self.count()?;
        if want {
            return self.resolve(id).map(Some);
        }
        ensure!(id < self.dictionary.len(), "dictionary index");
        Ok(None)
    }
    /// Values of the column; only positions where `want` is true are built,
    /// the others are parsed and left `None`.
    fn column(&mut self, n: usize, depth: usize, want: &[bool]) -> Result<Vec<Option<Value>>> {
        debug_assert_eq!(want.len(), n);
        self.items = self.items.checked_add(n).context("item overflow")?;
        ensure!(
            depth <= MAX_DEPTH && self.items <= MAX_ITEMS,
            "decode item/depth limit"
        );
        let tags = self.take(n)?;
        ensure!(tags.iter().all(|t| *t <= 6), "unknown value tag");
        let mut result: Vec<Option<Value>> = tags
            .iter()
            .zip(want)
            .map(|(t, w)| (*w && *t == 1).then_some(Value::Null))
            .collect();
        for tag in 2..=6u8 {
            let positions: Vec<usize> = tags
                .iter()
                .enumerate()
                .filter_map(|(i, t)| (*t == tag).then_some(i))
                .collect();
            let count = positions.len();
            if count == 0 {
                continue;
            }
            let wanted: Vec<bool> = positions.iter().map(|p| want[*p]).collect();
            let values: Vec<Option<Value>> = match tag {
                2 => {
                    let mut v = Vec::with_capacity(count);
                    for w in &wanted {
                        let b = self.byte()?;
                        ensure!(b <= 1, "invalid bool");
                        v.push(w.then_some(Value::Bool(b == 1)));
                    }
                    v
                }
                3 => {
                    let modes = self.take(count)?;
                    ensure!(modes.iter().all(|m| *m <= 1), "number mode");
                    let mut scales = Vec::new();
                    for m in modes {
                        if *m == 0 {
                            let scale = self.count()?;
                            ensure!(scale <= 38, "decimal scale");
                            scales.push(scale);
                        }
                    }
                    // Deltas chain through every number, wanted or not.
                    let decimal_wanted = modes.iter().zip(&wanted).filter(|(m, _)| **m == 0);
                    let mut numbers = Vec::with_capacity(scales.len());
                    let mut previous = 0i128;
                    for (scale, (_, w)) in scales.into_iter().zip(decimal_wanted) {
                        previous = previous
                            .checked_add(self.signed()?)
                            .context("delta overflow")?;
                        numbers.push(if *w {
                            Some(Number::from_str(&decimal_text(previous, scale))?)
                        } else {
                            None
                        });
                    }
                    let mut numbers = numbers.into_iter();
                    let mut v = Vec::with_capacity(count);
                    for (mode, w) in modes.iter().zip(&wanted) {
                        let number = if *mode == 0 {
                            numbers.next().unwrap()
                        } else {
                            let literal = self.raw_string()?;
                            if *w {
                                Some(Number::from_str(std::str::from_utf8(literal)?)?)
                            } else {
                                None
                            }
                        };
                        v.push(number.map(Value::Number));
                    }
                    v
                }
                4 => {
                    let mut v = Vec::with_capacity(count);
                    for w in &wanted {
                        v.push(self.word(*w)?.map(Value::String));
                    }
                    v
                }
                5 => {
                    let mut lengths = Vec::with_capacity(count);
                    let mut total = 0usize;
                    for _ in 0..count {
                        let length = self.count()?;
                        total = total.checked_add(length).context("array length overflow")?;
                        lengths.push(length);
                    }
                    ensure!(total <= MAX_ITEMS, "array items limit");
                    let mut inner = Vec::with_capacity(total);
                    for (length, w) in lengths.iter().zip(&wanted) {
                        inner.extend(std::iter::repeat_n(*w, *length));
                    }
                    let mut flat = self.column(total, depth + 1, &inner)?.into_iter();
                    let mut v = Vec::with_capacity(count);
                    for (length, w) in lengths.into_iter().zip(&wanted) {
                        if !*w {
                            flat.by_ref().take(length).for_each(drop);
                            v.push(None);
                            continue;
                        }
                        let mut array = Vec::with_capacity(length);
                        for _ in 0..length {
                            array.push(flat.next().flatten().context("missing array value")?);
                        }
                        v.push(Some(Value::Array(array)));
                    }
                    v
                }
                6 => {
                    let mode = self.byte()?;
                    ensure!(mode <= 1, "object mode");
                    if mode == 1 {
                        let mut lengths = Vec::with_capacity(count);
                        let mut total = 0usize;
                        for _ in 0..count {
                            let n = self.count()?;
                            total = total.checked_add(n).context("object entry overflow")?;
                            lengths.push(n);
                        }
                        ensure!(total <= MAX_ITEMS, "object entries limit");
                        let mut inner = Vec::with_capacity(total);
                        for (length, w) in lengths.iter().zip(&wanted) {
                            inner.extend(std::iter::repeat_n(*w, *length));
                        }
                        let mut keys = Vec::with_capacity(total);
                        for w in &inner {
                            keys.push(self.word(*w)?);
                        }
                        let values = self.column(total, depth + 1, &inner)?;
                        let mut pairs = keys.into_iter().zip(values);
                        let mut objects = Vec::with_capacity(count);
                        for (length, w) in lengths.into_iter().zip(&wanted) {
                            if !*w {
                                pairs.by_ref().take(length).for_each(drop);
                                objects.push(None);
                                continue;
                            }
                            let mut object = Map::new();
                            for _ in 0..length {
                                let (key, value) = pairs.next().context("missing entry")?;
                                let key = key.context("missing key")?;
                                let value = value.context("missing object value")?;
                                ensure!(
                                    object.insert(key, value).is_none(),
                                    "duplicate object key"
                                );
                            }
                            objects.push(Some(Value::Object(object)));
                        }
                        objects
                    } else {
                        let keys = self.count()?;
                        let any = wanted.iter().any(|w| *w);
                        let mut objects = vec![Map::new(); if any { count } else { 0 }];
                        for _ in 0..keys {
                            let key = self.raw_string()?;
                            let key = if any { std::str::from_utf8(key)? } else { "" };
                            let field = self.column(count, depth + 1, &wanted)?;
                            for (object, value) in objects.iter_mut().zip(field) {
                                if let Some(value) = value {
                                    ensure!(!object.contains_key(key), "duplicate key");
                                    object.insert(key.to_owned(), value);
                                }
                            }
                        }
                        let mut objects = objects.into_iter();
                        wanted
                            .iter()
                            .map(|w| {
                                let object = if any { objects.next() } else { None };
                                object.filter(|_| *w).map(Value::Object)
                            })
                            .collect()
                    }
                }
                _ => unreachable!(),
            };
            for (position, value) in positions.into_iter().zip(values) {
                if value.is_some() {
                    result[position] = value;
                }
            }
        }
        Ok(result)
    }
}

pub fn decode(data: &[u8]) -> Result<Vec<Value>> {
    decode_with(data, &|_| bail!("frame uses an external dictionary"))
}

/// Header and dictionary; with `eager`, every word is resolved now (full decode).
fn reader<'a>(
    data: &'a [u8],
    external: &'a dyn Fn(u32) -> Result<String>,
    eager: bool,
) -> Result<(Reader<'a>, usize)> {
    ensure!(data.len() <= MAX_BYTES, "packed frame limit");
    let mut reader = Reader {
        data,
        items: 0,
        dictionary: Vec::new(),
        external,
    };
    ensure!(reader.take(4)? == MAGIC, "unknown packed format");
    let n = reader.count()?;
    let size = reader.count()?;
    let mut string_bytes = 0usize;
    for _ in 0..size {
        let word = match reader.byte()? {
            // Local words are checked up front on both paths: UTF-8 and budget.
            0 => {
                let s = std::str::from_utf8(reader.raw_string()?)?;
                if !eager {
                    string_bytes += s.len();
                    ensure!(string_bytes <= MAX_BYTES, "dictionary budget exceeded");
                }
                Word::Local(s)
            }
            1 => Word::External(u32::try_from(reader.uint()?)?),
            t @ (32 | 64) => Word::Base58(reader.take(t as usize)?),
            _ => bail!("dictionary tag"),
        };
        reader.dictionary.push(word);
        if eager {
            string_bytes += reader.settle(reader.dictionary.len() - 1)?;
            ensure!(string_bytes <= MAX_BYTES, "dictionary budget exceeded");
        }
    }
    Ok((reader, n))
}

pub fn decode_with(data: &[u8], external: &dyn Fn(u32) -> Result<String>) -> Result<Vec<Value>> {
    let (mut reader, n) = reader(data, external, true)?;
    let rows = reader
        .column(n, 0, &vec![true; n])?
        .into_iter()
        .map(|v| v.context("missing root value"))
        .collect::<Result<Vec<_>>>()?;
    ensure!(reader.data.is_empty(), "trailing packed bytes");
    Ok(rows)
}

/// Number of rows of a frame, from its header.
pub fn row_count(data: &[u8]) -> Result<usize> {
    let mut reader = Reader {
        data,
        items: 0,
        dictionary: Vec::new(),
        external: &|_| bail!("unused"),
    };
    ensure!(reader.take(4)? == MAGIC, "unknown packed format");
    reader.count()
}

/// The rows at `rows` (any order, duplicates allowed). The frame is still parsed
/// in full, but values and dictionary words are only built for these rows.
/// For a valid frame, equal to `decode_with(data, external)?[r]` for each `r`.
/// On a corrupt frame it may succeed where `decode_with` fails: the values of
/// skipped rows (numbers, external and base58 words) are not validated.
pub fn decode_rows(
    data: &[u8],
    rows: &[u32],
    external: &dyn Fn(u32) -> Result<String>,
) -> Result<Vec<Value>> {
    let (mut reader, n) = reader(data, external, false)?;
    let mut want = vec![false; n];
    for &r in rows {
        *want
            .get_mut(r as usize)
            .with_context(|| format!("row {r} out of frame ({n} rows)"))? = true;
    }
    let mut values = reader.column(n, 0, &want)?;
    ensure!(reader.data.is_empty(), "trailing packed bytes");
    let mut left = vec![0u32; n];
    for &r in rows {
        left[r as usize] += 1;
    }
    rows.iter()
        .map(|&r| {
            let r = r as usize;
            left[r] -= 1;
            let v = if left[r] == 0 {
                values[r].take()
            } else {
                values[r].clone()
            };
            v.context("missing root value")
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn roundtrip_mixed_schema_and_exact_numbers() -> Result<()> {
        let rows: Vec<Value> = serde_json::from_str(
            r#"[{"n":18446744073709.551615,"s":"So11111111111111111111111111111111111111112","a":[{"x":true},null,{}]}, {"n":-0.000001,"a":[],"extra":null}, {"n":1.2300,"s":"same"},{"n":-0.0,"s":"same"},{"n":1e-9},{"n":1E-9},{"n":1.0},null,false,[], {"s":"1111111111111111111111111111111"}]"#,
        )?;
        assert_eq!(decode(&encode(&rows)?)?, rows);
        Ok(())
    }
    #[test]
    fn shared_dictionary_across_columns_and_map_keys() -> Result<()> {
        let w = "So11111111111111111111111111111111111111112";
        let rows: Vec<Value> = (0..300)
            .map(|i| {
                let mut m = Map::new();
                m.insert(format!("k{i}"), serde_json::json!({"amount": i}));
                m.insert(w.into(), serde_json::json!({"amount": 1}));
                serde_json::json!({"signer": w, "b":[{"trader": w}], "r": m})
            })
            .collect();
        let packed = encode(&rows)?;
        assert_eq!(decode(&packed)?, rows);
        Ok(())
    }
    #[test]
    fn rejects_corrupt_frames() -> Result<()> {
        let good = encode(&[serde_json::json!({"a":[1,2,"x"],"m":{"k":1}})])?;
        for n in 0..good.len() {
            assert!(decode(&good[..n]).is_err());
        }
        let mut extra = good.clone();
        extra.push(0);
        assert!(decode(&extra).is_err());
        Ok(())
    }
}

#[cfg(test)]
mod external_tests {
    use super::*;
    #[test]
    fn external_dictionary_roundtrip() -> Result<()> {
        let a = bs58::encode([9u8; 32]).into_string();
        let rows = vec![serde_json::json!({"w": a, "m": {a.clone(): 1}, "x": "plain"})];
        let packed = encode_with(&rows, &mut |k| (k == &[9u8; 32]).then_some(7))?;
        assert!(decode(&packed).is_err());
        let back = decode_with(&packed, &|id| {
            ensure!(id == 7, "id");
            Ok(bs58::encode([9u8; 32]).into_string())
        })?;
        assert_eq!(back, rows);
        Ok(())
    }
}
