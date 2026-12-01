//! Sealed frames read straight into flat columns, for `sealed::read`.
//!
//! [`packed2::project`] builds a tree of [`Item`](packed2::Item)s per row (a
//! `Vec` per object and array), `sealed::words` a hash map of the words they
//! use, then `row::from_item` a [`Row`]. A frame is already laid out field by
//! field, by value kind: this module reads it column by column into one
//! compact [`Val`] per (field, row), with the breakdown operations and fee
//! recipients in flat arrays and strings left as dictionary ids.
//!
//! The contract, checked by the tests below and by `examples/decoder_diff.rs`
//! on real stores: [`Flat::decode`] answers `None` for any frame it does not
//! read exactly as `project` does, another layout or anything `project` could
//! reject (every check of `project` and of its skips is made, on every row
//! whether asked for or not, so a frame read here is one `project` accepts).
//! Otherwise [`Flat::row`] equals `row::from_item` of the projected row and
//! [`Flat::used`] the words `sealed::used_words` collects. After a `None` the
//! caller projects the frame: same result as before, one parse more.
//!
//! Fail closed, as `project` does: only the rows asked for are kept (their
//! words alone resolved), [`Flat::object`] of another row is the error of
//! `project` ("missing root value"), and [`Words::text`] of a word not
//! resolved an error ("dictionary word"), never a default value.
use crate::row::{self, Row, V};
use std::borrow::Cow;
use token_history::packed2::{self, MAX_BYTES, MAX_DEPTH, MAX_ITEMS, Spec, WordRef};

/// One value of a projected field. `Copy`, 16 bytes: numbers keep their
/// spelling as `project` does (plain decimals as digits and scale, any other
/// spelling as its text), strings their dictionary id.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) enum Val {
    /// Not in the object (`None` in a [`Row`]).
    #[default]
    Absent,
    Null,
    Bool(bool),
    /// A plain decimal whose digits fit an `i64`: digits, scale.
    Dec(i64, u8),
    /// A plain decimal beyond `i64`: index in [`Flat::big`].
    Big(u32),
    /// Any other number spelling: index in [`Flat::lits`].
    Lit(u32),
    Word(u32),
    /// An array or object (`V::Other`).
    Other,
    /// A breakdown element or recipient value that is an object: index of
    /// its fields ([`Flat::ops`], [`Flat::amounts`]).
    Obj(u32),
}

/// The frame does not take this path (see the module contract).
#[derive(Debug)]
pub(crate) struct Bail;
type R<T> = Result<T, Bail>;

const NONE: u32 = u32::MAX;
/// Operation fields of `row::OP_SPEC`, in its order: the `row::OpFields`,
/// then the elision mask.
const OP_FIELDS: usize = row::OP_FIELDS + 1;
const OP_ACTION: usize = 0;
const OP_TRADER: usize = 1;
const OP_TOKEN: usize = 2;
const OP_QUOTE: usize = 3;
const OP_ELIDED: usize = row::OP_FIELDS;

/// A key of a recipients map: a dictionary word (sparse objects), or the key
/// text (dense objects), index in [`Flat::lits`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Key {
    Word(u32),
    Text(u32),
}

/// A frame read into columns.
pub(crate) struct Flat<'a> {
    words: Vec<WordRef<'a>>,
    /// Frame row → its object among the rows asked for (the projected rows
    /// are objects), the index of its values; `NONE` for a row not asked
    /// for.
    obj: Vec<u32>,
    /// Objects kept: the rows asked for (only they are allocated a row of
    /// columns, as `project` builds only them).
    nobj: usize,
    /// Spec fields (`row_spec`): `nf` columns of `nobj` values.
    nf: usize,
    cols: Vec<Val>,
    big: Vec<(i128, u8)>,
    lits: Vec<&'a str>,
    /// Breakdown of each object kept: its elements `(first, count)` in `elems`,
    /// `count == NONE` when it is not an array.
    bd: Vec<(u32, u32)>,
    elems: Vec<Val>,
    /// Fields of the object elements, `OP_FIELDS` columns of `nops`.
    ops: Vec<Val>,
    nops: usize,
    /// Recipients of each object kept: `(first, count)` in `entries`, `count ==
    /// NONE` when they are not a map (or not read).
    rec: Vec<(u32, u32)>,
    entries: Vec<(Key, Val)>,
    /// `amount` of the recipient values that are objects.
    amounts: Vec<Val>,
    /// Dictionary ids the asked rows use (sorted).
    used: Vec<u32>,
}

/// Where the fields of `row_spec(market)` go.
struct Layout {
    names: Vec<&'static str>,
    breakdown: usize,
    op: [&'static str; OP_FIELDS],
    /// `(recipients slot, amount field name)` with `with_market`.
    recipients: Option<(usize, &'static str)>,
}

/// The layout of `spec` when it is the one [`Row`] reads (`row::ROW_SPEC`,
/// `row::ROW_SPEC_MARKET`); `None` otherwise.
fn layout(spec: &Spec) -> Option<Layout> {
    let Spec::Fields(fields) = spec else {
        return None;
    };
    let scalars = |s: &Spec| -> Option<Vec<&'static str>> {
        let Spec::Fields(f) = s else { return None };
        f.iter()
            .map(|(n, s)| matches!(s, Spec::Value).then_some(*n))
            .collect()
    };
    let names: Vec<&'static str> = fields.iter().map(|f| f.0).collect();
    let (b, m) = (row::FIELDS, row::FIELDS + 1 + row::MARKET);
    for (k, (_, s)) in fields.iter().enumerate() {
        let ok = match s {
            Spec::Value => k != b && k != m,
            Spec::Items(_) => k == b,
            Spec::Map(_) => k == m,
            Spec::Fields(_) => false,
        };
        if !ok {
            return None;
        }
    }
    let Spec::Items(inner) = fields.get(b)?.1 else {
        return None;
    };
    let op: [&'static str; OP_FIELDS] = scalars(inner)?.try_into().ok()?;
    let recipients = match fields.len() {
        n if n == b + 1 => None,
        n if n == m + 1 => {
            let Spec::Map(inner) = fields[m].1 else {
                return None;
            };
            let amount: [&'static str; 1] = scalars(inner)?.try_into().ok()?;
            Some((m, amount[0]))
        }
        _ => return None,
    };
    Some(Layout {
        names,
        breakdown: b,
        op,
        recipients,
    })
}

// ---- Parsing ---------------------------------------------------------------

/// The cursor of `packed2::Reader`, with the same checks.
struct P<'a> {
    data: &'a [u8],
    at: usize,
    items: usize,
    words: usize,
}

impl<'a> P<'a> {
    #[inline]
    fn take(&mut self, n: usize) -> R<&'a [u8]> {
        let end = self.at.checked_add(n).ok_or(Bail)?;
        let v = self.data.get(self.at..end).ok_or(Bail)?;
        self.at = end;
        Ok(v)
    }
    #[inline]
    fn byte(&mut self) -> R<u8> {
        let b = *self.data.get(self.at).ok_or(Bail)?;
        self.at += 1;
        Ok(b)
    }
    #[inline]
    fn uint(&mut self) -> R<u128> {
        match self.short() {
            Some(v) => Ok(u128::from(v)),
            None => self.uint_long(),
        }
    }
    /// A varint of up to 8 bytes (56 bits) from one load: the first byte
    /// below 128 ends it, the 7-bit groups are gathered with shifts. `None`
    /// (nothing read) for a longer one or near the end: `uint_long` then.
    #[inline(always)]
    fn short(&mut self) -> Option<u64> {
        let chunk = self.data.get(self.at..self.at + 8)?;
        let w = u64::from_le_bytes(chunk.try_into().expect("8 bytes"));
        let stops = !w & 0x8080_8080_8080_8080;
        if stops == 0 {
            return None;
        }
        let bits = stops.trailing_zeros() + 1;
        let x = if bits == 64 {
            w
        } else {
            w & ((1u64 << bits) - 1)
        };
        let v = (x & 0x7f)
            | (x >> 1 & 0x3f80)
            | (x >> 2 & 0x1f_c000)
            | (x >> 3 & 0xfe0_0000)
            | (x >> 4 & 0x7_f000_0000)
            | (x >> 5 & 0x3f8_0000_0000)
            | (x >> 6 & 0x1_fc00_0000_0000)
            | (x >> 7 & 0xfe_0000_0000_0000);
        self.at += bits as usize / 8;
        Some(v)
    }
    /// `k` varints, parsed (the checks of `uint`) and dropped.
    fn skip_uints(&mut self, mut k: usize) -> R<()> {
        let (d, mut i, mut run) = (self.data, self.at, 0);
        while k > 0 {
            let b = *d.get(i).ok_or(Bail)?;
            i += 1;
            if b < 128 {
                k -= 1;
                run = 0;
                continue;
            }
            run += 1;
            if run == 18 {
                // The 19th byte: 2 bits left (`uint_long`).
                let b = *d.get(i).ok_or(Bail)?;
                i += 1;
                if b > 3 {
                    return Err(Bail);
                }
                k -= 1;
                run = 0;
            }
        }
        self.at = i;
        Ok(())
    }
    /// `k` decimal scales (`count() <= 38` each): the bytes themselves when
    /// each is one byte (the usual case), `None` otherwise (nothing read).
    #[inline]
    fn short_scales(&mut self, k: usize) -> Option<&'a [u8]> {
        let s = self.data.get(self.at..self.at.checked_add(k)?)?;
        if s.iter().fold(0u8, |m, b| m.max(*b)) <= 38 {
            self.at += k;
            Some(s)
        } else {
            None
        }
    }
    fn uint_long(&mut self) -> R<u128> {
        let mut n = 0u128;
        for shift in (0..=126).step_by(7) {
            let b = self.byte()?;
            if shift == 126 && b > 3 {
                return Err(Bail);
            }
            n |= u128::from(b & 127) << shift;
            if b < 128 {
                return Ok(n);
            }
        }
        Err(Bail)
    }
    #[inline]
    fn count(&mut self) -> R<usize> {
        let n = match self.short() {
            Some(v) => u128::from(v),
            None => self.uint_long()?,
        };
        if n > MAX_ITEMS as u128 {
            return Err(Bail);
        }
        Ok(n as usize)
    }
    #[inline]
    fn signed(&mut self) -> R<i128> {
        if let Some(n) = self.short() {
            // Below 2^56: the same zigzag in 64 bits.
            return Ok(i128::from((n >> 1) as i64 ^ -((n & 1) as i64)));
        }
        let n = self.uint_long()?;
        Ok((n >> 1) as i128 ^ -((n & 1) as i128))
    }
    #[inline]
    fn word(&mut self) -> R<u32> {
        let id = self.count()?;
        if id >= self.words {
            return Err(Bail);
        }
        Ok(id as u32)
    }
    #[inline]
    fn raw(&mut self) -> R<&'a [u8]> {
        let n = self.count()?;
        self.take(n)
    }
    fn text(&mut self) -> R<&'a str> {
        std::str::from_utf8(self.raw()?).map_err(|_| Bail)
    }
    /// `Reader::enter`: the tags of a column of `n` values.
    #[inline]
    fn enter(&mut self, n: usize, depth: usize) -> R<&'a [u8]> {
        self.items = self.items.checked_add(n).ok_or(Bail)?;
        if depth > MAX_DEPTH || self.items > MAX_ITEMS {
            return Err(Bail);
        }
        let tags = self.take(n)?;
        // No early exit: the scan vectorizes.
        if tags.iter().fold(0u8, |m, t| m.max(*t)) > 6 {
            return Err(Bail);
        }
        Ok(tags)
    }
    /// `Reader::lengths`: `count` lengths, their total.
    fn lengths(&mut self, count: usize, out: &mut Vec<u32>) -> R<usize> {
        out.clear();
        let mut total = 0usize;
        for _ in 0..count {
            let n = self.count()?;
            total = total.checked_add(n).ok_or(Bail)?;
            out.push(n as u32);
        }
        if total > MAX_ITEMS {
            return Err(Bail);
        }
        Ok(total)
    }
    /// `Reader::skip`, the same checks.
    fn skip(&mut self, n: usize, depth: usize) -> R<()> {
        let tags = self.enter(n, depth)?;
        let count = counts(tags);
        if count[2] > 0 {
            self.take(count[2])?;
        }
        if count[3] > 0 {
            let modes = self.take(count[3])?;
            if modes.iter().fold(0u8, |m, x| m.max(*x)) > 1 {
                return Err(Bail);
            }
            let decimals = modes.len() - modes.iter().map(|m| usize::from(*m)).sum::<usize>();
            if self.short_scales(decimals).is_none() {
                for _ in 0..decimals {
                    if self.count()? > 38 {
                        return Err(Bail);
                    }
                }
            }
            self.skip_uints(decimals)?;
            for _ in 0..modes.len() - decimals {
                self.raw()?;
            }
        }
        for _ in 0..count[4] {
            self.word()?;
        }
        if count[5] > 0 {
            let total = self.skip_lengths(count[5])?;
            self.skip(total, depth + 1)?;
        }
        if count[6] > 0 {
            match self.byte()? {
                1 => {
                    let total = self.skip_lengths(count[6])?;
                    for _ in 0..total {
                        self.word()?;
                    }
                    self.skip(total, depth + 1)?;
                }
                0 => {
                    for _ in 0..self.count()? {
                        self.raw()?;
                        self.skip(count[6], depth + 1)?;
                    }
                }
                _ => return Err(Bail),
            }
        }
        Ok(())
    }
    fn skip_lengths(&mut self, count: usize) -> R<usize> {
        let mut total = 0usize;
        for _ in 0..count {
            total = total.checked_add(self.count()?).ok_or(Bail)?;
        }
        if total > MAX_ITEMS {
            return Err(Bail);
        }
        Ok(total)
    }
}

/// The decoder: the cursor, the dictionary, scratch buffers.
struct D<'a> {
    p: P<'a>,
    words: Vec<WordRef<'a>>,
    /// With every row asked for, the words of the values read are marked
    /// here as they are read (every projected value is then used).
    mark: bool,
    used: Vec<bool>,
    big: Vec<(i128, u8)>,
    lits: Vec<&'a str>,
    scales: Vec<u8>,
    lens: Vec<u32>,
}

impl<'a> D<'a> {
    /// A column of `out.len()` values read with `Spec::Value` (what
    /// `Reader::project` checks, for every value): scalars, `Other` for an
    /// array or object.
    fn values(&mut self, depth: usize, out: &mut [Val]) -> R<()> {
        let tags = self.p.enter(out.len(), depth)?;
        let count = counts(tags);
        if count[1] > 0 {
            fill(tags, 1, out, Val::Null);
        }
        self.scalars(tags, &count, out)?;
        if count[5] > 0 {
            let total = self.p.skip_lengths(count[5])?;
            self.p.skip(total, depth + 1)?;
            fill(tags, 5, out, Val::Other);
        }
        if count[6] > 0 {
            self.nested_objects(count[6], depth)?;
            fill(tags, 6, out, Val::Other);
        }
        Ok(())
    }

    /// Tags 2 to 4 of a column (in this order, as stored).
    #[inline]
    fn scalars(&mut self, tags: &[u8], count: &[usize; 7], out: &mut [Val]) -> R<()> {
        if count[2] > 0 {
            let bytes = self.p.take(count[2])?;
            if bytes.iter().fold(0u8, |m, b| m.max(*b)) > 1 {
                return Err(Bail);
            }
            let mut k = 0;
            for (t, o) in tags.iter().zip(out.iter_mut()) {
                if *t == 2 {
                    *o = Val::Bool(bytes[k] == 1);
                    k += 1;
                }
            }
        }
        if count[3] > 0 {
            self.numbers(tags, count[3], out)?;
        }
        if count[4] > 0 {
            for (t, o) in tags.iter().zip(out.iter_mut()) {
                if *t == 4 {
                    let id = self.p.word()?;
                    if self.mark {
                        self.used[id as usize] = true;
                    }
                    *o = Val::Word(id);
                }
            }
        }
        Ok(())
    }

    /// `Reader::numbers`: modes, scales, the delta chain of the decimals,
    /// then the literals (UTF-8 checked for every one).
    fn numbers(&mut self, tags: &[u8], count: usize, out: &mut [Val]) -> R<()> {
        let modes = self.p.take(count)?;
        if modes.iter().fold(0u8, |m, x| m.max(*x)) > 1 {
            return Err(Bail);
        }
        let decimals = modes.len() - modes.iter().map(|m| usize::from(*m)).sum::<usize>();
        let mut scales = std::mem::take(&mut self.scales);
        scales.clear();
        let short = self.p.short_scales(decimals);
        if short.is_none() {
            for _ in 0..decimals {
                let s = self.p.count()?;
                if s > 38 {
                    return Err(Bail);
                }
                scales.push(s as u8);
            }
        }
        let r = self.decimals(tags, modes, decimals, short.unwrap_or(&scales), out);
        self.scales = scales;
        r
    }

    /// The decimals then the literals of [`D::numbers`].
    fn decimals(
        &mut self,
        tags: &[u8],
        modes: &[u8],
        decimals: usize,
        scales: &[u8],
        out: &mut [Val],
    ) -> R<()> {
        let count = modes.len();
        let mut previous = 0i128;
        if decimals == tags.len() {
            // Every value a plain decimal (most columns).
            for (o, &scale) in out.iter_mut().zip(scales) {
                previous = previous.checked_add(self.p.signed()?).ok_or(Bail)?;
                *o = match i64::try_from(previous) {
                    Ok(n) => Val::Dec(n, scale),
                    Err(_) => {
                        self.big.push((previous, scale));
                        Val::Big(self.big.len() as u32 - 1)
                    }
                };
            }
            return Ok(());
        }
        let (mut k, mut d) = (0, 0);
        for (t, o) in tags.iter().zip(out.iter_mut()) {
            if *t != 3 {
                continue;
            }
            let m = modes[k];
            k += 1;
            if m == 0 {
                previous = previous.checked_add(self.p.signed()?).ok_or(Bail)?;
                let scale = scales[d];
                d += 1;
                *o = match i64::try_from(previous) {
                    Ok(n) => Val::Dec(n, scale),
                    Err(_) => {
                        self.big.push((previous, scale));
                        Val::Big(self.big.len() as u32 - 1)
                    }
                };
            }
        }
        if decimals < count {
            let mut k = 0;
            for (t, o) in tags.iter().zip(out.iter_mut()) {
                if *t != 3 {
                    continue;
                }
                let m = modes[k];
                k += 1;
                if m == 1 {
                    self.lits.push(self.p.text()?);
                    *o = Val::Lit(self.lits.len() as u32 - 1);
                }
            }
        }
        Ok(())
    }

    /// Objects of a column whose spec does not open them (`project` with
    /// `fields == None`): parsed and skipped.
    fn nested_objects(&mut self, count: usize, depth: usize) -> R<()> {
        match self.p.byte()? {
            1 => {
                let total = self.p.skip_lengths(count)?;
                for _ in 0..total {
                    self.p.word()?;
                }
                self.p.skip(total, depth + 1)
            }
            0 => {
                for _ in 0..self.p.count()? {
                    self.p.raw()?;
                    self.p.skip(count, depth + 1)?;
                }
                Ok(())
            }
            _ => Err(Bail),
        }
    }

    /// The tag-6 group (`count` objects) of a column read with a `Fields`
    /// spec of scalar fields `names`: field `s` of object `o` at
    /// `out[s * count + o]`.
    fn fields(&mut self, count: usize, depth: usize, names: &[&str], out: &mut [Val]) -> R<()> {
        debug_assert_eq!(out.len(), names.len() * count);
        match self.p.byte()? {
            0 => {
                let mut seen = 0u64;
                for _ in 0..self.p.count()? {
                    let key = self.p.raw()?;
                    match names.iter().position(|n| n.as_bytes() == key) {
                        Some(s) => {
                            // A key twice in a frame: `project` may reject it.
                            if seen & (1 << s) != 0 {
                                return Err(Bail);
                            }
                            seen |= 1 << s;
                            self.values(depth + 1, &mut out[s * count..(s + 1) * count])?;
                        }
                        None => self.p.skip(count, depth + 1)?,
                    }
                }
                Ok(())
            }
            1 => {
                // Keys are dictionary words; only local words name a field.
                let mut lens = std::mem::take(&mut self.lens);
                let total = self.p.lengths(count, &mut lens)?;
                let mut slots = Vec::with_capacity(total);
                for _ in 0..total {
                    let id = self.p.word()?;
                    slots.push(match self.local(id) {
                        Some(k) => names
                            .iter()
                            .position(|n| *n == k)
                            .map_or(NONE, |s| s as u32),
                        None => NONE,
                    });
                }
                let mut values = vec![Val::Absent; total];
                // Values of other keys are not projected: not used.
                let mark = std::mem::replace(&mut self.mark, false);
                self.values(depth + 1, &mut values)?;
                self.mark = mark;
                let mut e = 0;
                for (o, &n) in lens.iter().enumerate() {
                    for _ in 0..n {
                        if slots[e] != NONE {
                            let at = slots[e] as usize * count + o;
                            if !matches!(out[at], Val::Absent) || matches!(values[e], Val::Absent) {
                                return Err(Bail);
                            }
                            out[at] = values[e];
                            if let (true, Val::Word(id)) = (self.mark, values[e]) {
                                self.used[id as usize] = true;
                            }
                        }
                        e += 1;
                    }
                }
                self.lens = lens;
                Ok(())
            }
            _ => Err(Bail),
        }
    }

    /// `Reader::local_key`: the text of a word stored in the frame.
    fn local(&self, id: u32) -> Option<&'a str> {
        match self.words[id as usize] {
            WordRef::Text(s) => Some(s),
            _ => None,
        }
    }
}

/// How many values of each tag.
#[inline]
fn counts(tags: &[u8]) -> [usize; 7] {
    let mut count = [0usize; 7];
    match tags.first() {
        Some(&t) if tags.iter().fold(0u8, |d, x| d | (x ^ t)) == 0 => {
            count[t as usize] = tags.len()
        }
        _ => {
            for t in tags {
                count[*t as usize] += 1;
            }
        }
    }
    count
}

/// Sets `v` at the positions of tag `tag`.
#[inline]
fn fill(tags: &[u8], tag: u8, out: &mut [Val], v: Val) {
    for (t, o) in tags.iter().zip(out.iter_mut()) {
        if *t == tag {
            *o = v;
        }
    }
}

impl<'a> Flat<'a> {
    /// The frame `data` read with `row_spec(market)`, rows `positions`
    /// (every row when `None`) asked for; `None` when it does not take this
    /// path (see the module contract).
    pub(crate) fn decode(data: &'a [u8], positions: Option<&[u32]>, market: bool) -> Option<Self> {
        static LAYOUTS: [std::sync::OnceLock<Option<Layout>>; 2] =
            [std::sync::OnceLock::new(), std::sync::OnceLock::new()];
        let layout = LAYOUTS[usize::from(market)]
            .get_or_init(|| layout(row::row_spec(market)))
            .as_ref()?;
        Self::read(data, positions, layout).ok()
    }

    fn read(data: &'a [u8], positions: Option<&[u32]>, layout: &Layout) -> R<Self> {
        if data.len() > MAX_BYTES {
            return Err(Bail);
        }
        let mut p = P {
            data,
            at: 0,
            items: 0,
            words: 0,
        };
        if p.take(4)? != packed2::MAGIC {
            return Err(Bail);
        }
        let n = p.count()?;
        let size = p.count()?;
        let mut words = Vec::with_capacity(size.min(data.len()));
        let mut string_bytes = 0usize;
        for _ in 0..size {
            words.push(match p.byte()? {
                0 => {
                    let s = p.text()?;
                    string_bytes += s.len();
                    if string_bytes > MAX_BYTES {
                        return Err(Bail);
                    }
                    WordRef::Text(s)
                }
                1 => WordRef::External(u32::try_from(p.uint()?).map_err(|_| Bail)?),
                t @ (32 | 64) => WordRef::Base58(p.take(t as usize)?),
                _ => return Err(Bail),
            });
        }
        p.words = words.len();
        // The root column first: a frame claiming more rows than it holds
        // is rejected before anything is allocated for them.
        let tags = p.enter(n, 0)?;
        // Rows asked for: objects only (`from_item` rejects another value,
        // `project` an absent one), and in the frame.
        let mut want = vec![positions.is_none(); n];
        for &r in positions.into_iter().flatten() {
            *want.get_mut(r as usize).ok_or(Bail)? = true;
        }
        if tags.iter().zip(&want).any(|(t, w)| *w && *t != 6) {
            return Err(Bail);
        }
        // Each row asked for: its index among the objects kept; and, when
        // some objects are not asked for, the objects kept.
        let mut obj = vec![NONE; n];
        let mut keep = Vec::new();
        let (mut objects, mut kept) = (0u32, 0u32);
        for ((o, t), w) in obj.iter_mut().zip(tags).zip(&want) {
            if *t == 6 {
                if *w {
                    *o = kept;
                    kept += 1;
                    if positions.is_some() {
                        keep.push(objects);
                    }
                }
                objects += 1;
            }
        }
        drop(want);
        let keep = (kept != objects).then_some(keep);
        let mut d = D {
            p,
            mark: positions.is_none(),
            used: vec![false; words.len()],
            words,
            big: Vec::new(),
            lits: Vec::new(),
            scales: Vec::new(),
            lens: Vec::new(),
        };
        let mut f = Flat {
            words: Vec::new(),
            obj,
            nobj: kept as usize,
            nf: layout.names.len(),
            cols: Vec::new(),
            big: Vec::new(),
            lits: Vec::new(),
            bd: Vec::new(),
            elems: Vec::new(),
            ops: Vec::new(),
            nops: 0,
            rec: Vec::new(),
            entries: Vec::new(),
            amounts: Vec::new(),
            used: Vec::new(),
        };
        // The other root values, parsed as `project` parses them with a
        // `Fields` spec.
        let mut count = [0usize; 7];
        for t in tags {
            count[*t as usize] += 1;
        }
        if count[2] + count[3] + count[4] > 0 {
            d.scalars(tags, &count, &mut vec![Val::Absent; n])?;
        }
        if count[5] > 0 {
            let total = d.p.skip_lengths(count[5])?;
            d.p.skip(total, 1)?;
        }
        if objects > 0 {
            f.root(&mut d, layout, objects as usize, keep.as_deref())?;
        }
        if d.p.at != data.len() {
            return Err(Bail);
        }
        f.words = d.words;
        f.big = d.big;
        f.lits = d.lits;
        f.asked(layout, d.mark, d.used)?;
        Ok(f)
    }

    /// The row objects (root tag-6 group, `total` objects): dense objects
    /// only (a sparse root is left to `project`, which may answer
    /// `SparseProjection`). With `keep` (the objects asked for, when not
    /// all), each column is read whole then only theirs kept.
    fn root(
        &mut self,
        d: &mut D<'a>,
        layout: &Layout,
        total: usize,
        keep: Option<&[u32]>,
    ) -> R<()> {
        let n = self.nobj;
        if d.p.byte()? != 0 {
            return Err(Bail);
        }
        self.cols = vec![Val::Absent; self.nf * n];
        let mut whole = match keep {
            Some(_) => vec![Val::Absent; total],
            None => Vec::new(),
        };
        let mut seen = vec![false; self.nf];
        for _ in 0..d.p.count()? {
            let key = d.p.raw()?;
            let Some(s) = layout.names.iter().position(|f| f.as_bytes() == key) else {
                d.p.skip(total, 1)?;
                continue;
            };
            if std::mem::replace(&mut seen[s], true) {
                return Err(Bail);
            }
            let mut col = std::mem::take(&mut self.cols);
            let out = match keep {
                None => &mut col[s * n..(s + 1) * n],
                Some(_) => {
                    whole.fill(Val::Absent);
                    &mut whole[..]
                }
            };
            if s == layout.breakdown {
                self.read_breakdown(d, layout, out)?;
            } else if layout.recipients.is_some_and(|r| r.0 == s) {
                self.read_recipients(d, layout.recipients.unwrap().1, out)?;
            } else {
                d.values(1, out)?;
            }
            if let Some(keep) = keep {
                for (o, &j) in col[s * n..(s + 1) * n].iter_mut().zip(keep) {
                    *o = whole[j as usize];
                }
            }
            self.cols = col;
        }
        if let Some(keep) = keep {
            if !self.bd.is_empty() {
                self.bd = keep.iter().map(|&j| self.bd[j as usize]).collect();
            }
            if !self.rec.is_empty() {
                self.rec = keep.iter().map(|&j| self.rec[j as usize]).collect();
            }
        }
        Ok(())
    }

    /// `breakdown` (`Spec::Items(OP_SPEC)`): arrays of operation objects.
    fn read_breakdown(&mut self, d: &mut D<'a>, layout: &Layout, out: &mut [Val]) -> R<()> {
        let tags = d.p.enter(out.len(), 1)?;
        let mut count = [0usize; 7];
        for (t, o) in tags.iter().zip(out.iter_mut()) {
            count[*t as usize] += 1;
            if *t == 1 {
                *o = Val::Null;
            }
        }
        d.scalars(tags, &count, out)?;
        self.bd = vec![(0, NONE); out.len()];
        if count[5] > 0 {
            let mut lens = std::mem::take(&mut d.lens);
            let total = d.p.lengths(count[5], &mut lens)?;
            let mut first = 0u32;
            let mut a = 0;
            for ((t, o), b) in tags.iter().zip(out.iter_mut()).zip(self.bd.iter_mut()) {
                if *t == 5 {
                    *o = Val::Other;
                    *b = (first, lens[a]);
                    first += lens[a];
                    a += 1;
                }
            }
            d.lens = lens;
            self.elements(d, layout, total)?;
        }
        if count[6] > 0 {
            d.nested_objects(count[6], 1)?;
            fill(tags, 6, out, Val::Other);
        }
        Ok(())
    }

    /// The elements of every breakdown array (depth 2): operation objects
    /// read with `OP_SPEC`, other values as scalars.
    fn elements(&mut self, d: &mut D<'a>, layout: &Layout, total: usize) -> R<()> {
        let tags = d.p.enter(total, 2)?;
        let mut count = [0usize; 7];
        for t in tags {
            count[*t as usize] += 1;
        }
        // `project` rejects an absent element of a row asked for.
        if count[0] > 0 {
            return Err(Bail);
        }
        let mut elems = vec![Val::Absent; total];
        fill(tags, 1, &mut elems, Val::Null);
        d.scalars(tags, &count, &mut elems)?;
        if count[5] > 0 {
            let inner = d.p.skip_lengths(count[5])?;
            d.p.skip(inner, 3)?;
            fill(tags, 5, &mut elems, Val::Other);
        }
        self.nops = count[6];
        if count[6] > 0 {
            let mut k = 0u32;
            for (t, e) in tags.iter().zip(elems.iter_mut()) {
                if *t == 6 {
                    *e = Val::Obj(k);
                    k += 1;
                }
            }
            self.ops = vec![Val::Absent; OP_FIELDS * count[6]];
            let mut ops = std::mem::take(&mut self.ops);
            d.fields(count[6], 2, &layout.op, &mut ops)?;
            self.ops = ops;
        }
        self.elems = elems;
        Ok(())
    }

    /// `recipients` (`Spec::Map(AMOUNT_SPEC)`).
    fn read_recipients(&mut self, d: &mut D<'a>, amount: &'static str, out: &mut [Val]) -> R<()> {
        let n = out.len();
        let tags = d.p.enter(n, 1)?;
        let mut count = [0usize; 7];
        for (t, o) in tags.iter().zip(out.iter_mut()) {
            count[*t as usize] += 1;
            if *t == 1 {
                *o = Val::Null;
            }
        }
        d.scalars(tags, &count, out)?;
        self.rec = vec![(0, NONE); n];
        if count[5] > 0 {
            let total = d.p.skip_lengths(count[5])?;
            d.p.skip(total, 2)?;
            fill(tags, 5, out, Val::Other);
        }
        if count[6] == 0 {
            return Ok(());
        }
        fill(tags, 6, out, Val::Other);
        // Objects of the column, in order.
        let objects: Vec<usize> = (0..n).filter(|&i| tags[i] == 6).collect();
        let m = objects.len();
        for &o in &objects {
            self.rec[o] = (0, 0);
        }
        match d.p.byte()? {
            1 => {
                let mut lens = std::mem::take(&mut d.lens);
                let total = d.p.lengths(m, &mut lens)?;
                let mut keys = Vec::with_capacity(total);
                for _ in 0..total {
                    let id = d.p.word()?;
                    if d.mark {
                        d.used[id as usize] = true;
                    }
                    keys.push(Key::Word(id));
                }
                let values = self.map_values(d, total, amount, true)?;
                let mut e = 0u32;
                for (o, &len) in objects.iter().zip(lens.iter()) {
                    self.rec[*o] = (e, len);
                    e += len;
                }
                self.entries = keys.into_iter().zip(values).collect();
                d.lens = lens;
            }
            0 => {
                // Entries key by key; then grouped by object, in key order.
                let mut all: Vec<(u32, Key, Val)> = Vec::new();
                for _ in 0..d.p.count()? {
                    let key = d.p.text()?;
                    d.lits.push(key);
                    let key = Key::Text(d.lits.len() as u32 - 1);
                    let values = self.map_values(d, m, amount, false)?;
                    for (o, v) in objects.iter().zip(values) {
                        if !matches!(v, Val::Absent) {
                            all.push((*o as u32, key, v));
                        }
                    }
                }
                all.sort_by_key(|e| e.0);
                let mut e = 0;
                while e < all.len() {
                    let o = all[e].0;
                    let start = e;
                    while e < all.len() && all[e].0 == o {
                        e += 1;
                    }
                    self.rec[o as usize] = (start as u32, (e - start) as u32);
                }
                self.entries = all.into_iter().map(|(_, k, v)| (k, v)).collect();
            }
            _ => return Err(Bail),
        }
        Ok(())
    }

    /// `n` map values (depth 2) read with `AMOUNT_SPEC`: scalars, or
    /// `Obj(k)` with the amount at `amounts[k]`. With `present`, every value
    /// must be there (`project`: "missing map value").
    fn map_values(
        &mut self,
        d: &mut D<'a>,
        n: usize,
        amount: &'static str,
        present: bool,
    ) -> R<Vec<Val>> {
        let tags = d.p.enter(n, 2)?;
        let mut count = [0usize; 7];
        for t in tags {
            count[*t as usize] += 1;
        }
        if present && count[0] > 0 {
            return Err(Bail);
        }
        let mut out = vec![Val::Absent; n];
        fill(tags, 1, &mut out, Val::Null);
        d.scalars(tags, &count, &mut out)?;
        if count[5] > 0 {
            let total = d.p.skip_lengths(count[5])?;
            d.p.skip(total, 3)?;
            fill(tags, 5, &mut out, Val::Other);
        }
        if count[6] > 0 {
            let first = self.amounts.len() as u32;
            let mut k = first;
            for (t, o) in tags.iter().zip(out.iter_mut()) {
                if *t == 6 {
                    *o = Val::Obj(k);
                    k += 1;
                }
            }
            let mut amounts = vec![Val::Absent; count[6]];
            d.fields(count[6], 2, &[amount], &mut amounts)?;
            self.amounts.extend(amounts);
        }
        Ok(out)
    }

    /// For the rows asked for (the objects kept): elided operation fields
    /// restored (as `from_item` does; any error there is left to the
    /// projection) and the words they use, unless `marked` while reading
    /// (every row asked for).
    fn asked(&mut self, layout: &Layout, marked: bool, mut used: Vec<bool>) -> R<()> {
        fn mark(used: &mut [bool], v: Val) {
            if let Val::Word(id) = v {
                used[id as usize] = true;
            }
        }
        self.expand()?;
        if !marked {
            for &v in &self.cols {
                mark(&mut used, v);
            }
            for j in 0..self.nobj {
                if let Some(&(first, len)) = self.bd.get(j)
                    && len != NONE
                {
                    for e in first..first + len {
                        match self.elems[e as usize] {
                            Val::Obj(k) => {
                                for s in 0..OP_FIELDS {
                                    mark(&mut used, self.ops[s * self.nops + k as usize]);
                                }
                            }
                            v => mark(&mut used, v),
                        }
                    }
                }
                if layout.recipients.is_some()
                    && let Some(&(first, len)) = self.rec.get(j)
                    && len != NONE
                {
                    for &(key, value) in &self.entries[first as usize..(first + len) as usize] {
                        if let Key::Word(id) = key {
                            used[id as usize] = true;
                        }
                        match value {
                            Val::Obj(k) => mark(&mut used, self.amounts[k as usize]),
                            v => mark(&mut used, v),
                        }
                    }
                }
            }
        }
        self.used = (0..used.len() as u32)
            .filter(|&i| used[i as usize])
            .collect();
        Ok(())
    }

    /// `from_item`'s restoration of the elided fields of the operations of
    /// the objects kept (`history::ELISIONS`), field by field.
    fn expand(&mut self) -> R<()> {
        let nops = self.nops;
        if nops == 0 {
            return Ok(());
        }
        // The mask of each operation of these rows, and its row.
        let mut masks = vec![0u8; nops];
        let mut rows = vec![0u32; nops];
        let mut any = false;
        for j in 0..self.nobj {
            let Some(&(first, len)) = self.bd.get(j) else {
                continue;
            };
            if len == NONE {
                continue;
            }
            for e in first..first + len {
                let Val::Obj(k) = self.elems[e as usize] else {
                    continue;
                };
                let k = k as usize;
                let mask = match self.ops[OP_ELIDED * nops + k] {
                    Val::Absent => continue,
                    Val::Dec(n, 0) => u64::try_from(n).ok(),
                    Val::Big(i) => {
                        let (n, s) = self.big[i as usize];
                        (s == 0).then(|| u64::try_from(n).ok()).flatten()
                    }
                    Val::Lit(i) => self.lits[i as usize].parse::<u64>().ok(),
                    _ => None,
                };
                match mask {
                    Some(m) if m != 0 && m < 16 => {
                        masks[k] = m as u8;
                        rows[k] = j as u32;
                        any = true;
                    }
                    _ => return Err(Bail),
                }
            }
        }
        if !any {
            return Ok(());
        }
        let n = self.nobj;
        for (field, parent, bit) in [
            (OP_TRADER, row::TX_SIGNER, 1),
            (OP_ACTION, row::ACTION, 2),
            (OP_QUOTE, row::QUOTE_AMOUNT, 4),
            (OP_TOKEN, row::TOKEN_AMOUNT, 8),
        ] {
            let ops = &mut self.ops[field * nops..(field + 1) * nops];
            let col = &self.cols[parent * n..(parent + 1) * n];
            for ((op, &mask), &j) in ops.iter_mut().zip(&masks).zip(&rows) {
                if mask & bit != 0 {
                    let v = col[j as usize];
                    if !matches!(op, Val::Absent) || matches!(v, Val::Absent) {
                        return Err(Bail);
                    }
                    *op = v;
                }
            }
        }
        Ok(())
    }
}

// ---- Reading a decoded frame ------------------------------------------------

/// A dictionary word not resolved ([`Words::text`]): the error of
/// `sealed::words`' lookup. Zero-sized, so that the accessors' results stay
/// in registers.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Unresolved;
impl std::fmt::Display for Unresolved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("dictionary word")
    }
}
impl std::error::Error for Unresolved {}
type W<T> = Result<T, Unresolved>;

/// Text of the words a frame uses, by dictionary id: what `sealed::words`
/// builds (global words from the cache), in a vector; `None` for a word the
/// rows asked for do not use (not resolved).
pub(crate) struct Words<'t> {
    text: Vec<Option<Cow<'t, str>>>,
}
impl Words<'_> {
    /// The text of word `id`; a word not resolved is the error of
    /// `sealed::words`' lookup, never a default text.
    #[inline]
    pub(crate) fn text(&self, id: u32) -> W<&str> {
        match self.text.get(id as usize) {
            Some(Some(s)) => Ok(s),
            _ => Err(Unresolved),
        }
    }
}

impl<'a> Flat<'a> {
    /// Dictionary ids the rows asked for use (`sealed::used_words`).
    pub(crate) fn used(&self) -> &[u32] {
        &self.used
    }
    pub(crate) fn word_count(&self) -> usize {
        self.words.len()
    }
    /// The global ids among [`Flat::used`].
    pub(crate) fn external(&self, out: &mut Vec<u32>) {
        for &id in &self.used {
            if let WordRef::External(e) = self.words[id as usize] {
                out.push(e);
            }
        }
    }
    /// `sealed::words`: the text of the used words, global ones from `external`.
    pub(crate) fn words<'t>(
        &'t self,
        external: &'t std::collections::HashMap<u32, String>,
    ) -> anyhow::Result<Words<'t>> {
        use anyhow::Context;
        let mut text = vec![None; self.words.len()];
        for &id in &self.used {
            text[id as usize] = Some(match self.words[id as usize] {
                WordRef::Text(s) => Cow::Borrowed(s),
                WordRef::Base58(bytes) => Cow::Owned(crate::b58::encode(bytes)),
                WordRef::External(e) => {
                    Cow::Borrowed(external.get(&e).context("dictionary word")?.as_str())
                }
            });
        }
        Ok(Words { text })
    }
    /// The object of frame row `pos`. A row not asked for at decode (or out
    /// of the frame) is the error `sealed::read` gets from the projection,
    /// at the same point: its values were not kept.
    #[inline]
    pub(crate) fn object(&self, pos: u32) -> anyhow::Result<usize> {
        match self.obj.get(pos as usize) {
            Some(&j) if j != NONE => Ok(j as usize),
            _ => Err(anyhow::anyhow!("missing root value")),
        }
    }
    /// Read with `row_spec(true)`: the market fields are there.
    #[inline]
    pub(crate) fn has_market(&self) -> bool {
        self.nf > row::FIELDS + 1
    }
    /// Field `s` (index in `row_spec`) of object `j`.
    #[inline]
    pub(crate) fn get(&self, s: usize, j: usize) -> Val {
        self.cols[s * self.nobj + j]
    }
    /// The breakdown elements of object `j`, `None` when not an array.
    #[inline]
    pub(crate) fn breakdown(&self, j: usize) -> Option<std::ops::Range<u32>> {
        match self.bd.get(j) {
            Some(&(first, len)) if len != NONE => Some(first..first + len),
            _ => None,
        }
    }
    #[inline]
    pub(crate) fn element(&self, e: u32) -> Val {
        self.elems[e as usize]
    }
    /// Field `s` (`OP_SPEC` order: action, trader, tokenAmount, quoteAmount,
    /// tokenChange, quoteChange)
    /// of operation object `k`, elided fields restored.
    #[inline]
    pub(crate) fn op(&self, k: u32, s: usize) -> Val {
        self.ops[s * self.nops + k as usize]
    }
    #[inline]
    pub(crate) fn lit(&self, i: u32) -> &'a str {
        self.lits[i as usize]
    }
    #[inline]
    pub(crate) fn big(&self, i: u32) -> (i128, u8) {
        self.big[i as usize]
    }

    /// `row::scalar`: the [`V`] of a value.
    pub(crate) fn v<'t>(&'t self, v: Val, w: &'t Words<'_>) -> W<Option<V<'t>>> {
        Ok(Some(match v {
            Val::Absent => return Ok(None),
            Val::Null => V::Null,
            Val::Bool(b) => V::Bool(b),
            Val::Dec(n, s) => V::Dec(i128::from(n), s),
            Val::Big(i) => V::Dec(self.big[i as usize].0, self.big[i as usize].1),
            Val::Lit(i) => V::Num(Cow::Borrowed(self.lits[i as usize])),
            Val::Word(id) => V::Str(Cow::Borrowed(w.text(id)?)),
            Val::Other | Val::Obj(_) => V::Other,
        }))
    }

    /// `row::from_item` of object `j` (its elided fields restored at decode).
    pub(crate) fn row<'t>(&'t self, j: usize, w: &'t Words<'_>) -> anyhow::Result<Row<'t>> {
        let mut row = Row::default();
        for (k, slot) in row.f.iter_mut().enumerate() {
            *slot = self.v(self.get(k, j), w)?;
        }
        if let Some(elements) = self.breakdown(j) {
            let mut ops = Vec::with_capacity(elements.len());
            for e in elements {
                ops.push(match self.element(e) {
                    Val::Obj(k) => {
                        let mut op: [Option<V<'t>>; row::OP_FIELDS] = Default::default();
                        for (s, slot) in op.iter_mut().enumerate() {
                            *slot = self.v(self.op(k, s), w)?;
                        }
                        Some(op)
                    }
                    _ => None,
                });
            }
            row.ops = Some(ops);
        }
        if self.nf > row::FIELDS + 1 {
            for (k, slot) in row.x.iter_mut().enumerate() {
                *slot = self.v(self.get(row::FIELDS + 1 + k, j), w)?;
            }
            if let Some(&(first, len)) = self.rec.get(j)
                && len != NONE
            {
                let entries = &self.entries[first as usize..(first + len) as usize];
                let mut recipients = Vec::with_capacity(entries.len());
                for &(key, value) in entries {
                    let key = match key {
                        Key::Word(id) => w.text(id)?,
                        Key::Text(i) => self.lits[i as usize],
                    };
                    let amount = match value {
                        Val::Obj(k) => self.v(self.amounts[k as usize], w)?,
                        _ => None,
                    };
                    recipients.push((Cow::Borrowed(key), amount));
                }
                row.recipients = Some(recipients);
            }
        }
        Ok(row)
    }

    // Accessors of `row` on values, without building a `V`.

    /// `row::as_i64`.
    #[inline]
    pub(crate) fn as_i64(&self, v: Val) -> Option<i64> {
        match v {
            Val::Dec(n, 0) => Some(n),
            Val::Big(i) => match self.big(i) {
                (n, 0) => i64::try_from(n).ok(),
                _ => None,
            },
            Val::Lit(i) => self.lit(i).parse().ok(),
            _ => None,
        }
    }
    /// `row::as_u64`.
    #[inline]
    pub(crate) fn as_u64(&self, v: Val) -> Option<u64> {
        match v {
            Val::Dec(n, 0) => u64::try_from(n).ok(),
            Val::Big(i) => match self.big(i) {
                (n, 0) => u64::try_from(n).ok(),
                _ => None,
            },
            Val::Lit(i) => self.lit(i).parse().ok(),
            _ => None,
        }
    }
    /// `row::dec` (`Err` only for a word not resolved, see [`Words::text`]).
    #[inline]
    pub(crate) fn dec(&self, v: Val, w: &Words) -> W<Option<(i128, u32)>> {
        Ok(match v {
            Val::Dec(n, s) => (s <= 30).then_some((i128::from(n), u32::from(s))),
            Val::Big(i) => {
                let (n, s) = self.big(i);
                (s <= 30).then_some((n, u32::from(s)))
            }
            Val::Lit(i) => row::dec_str(self.lit(i)),
            Val::Word(id) => row::dec_str(w.text(id)?),
            _ => None,
        })
    }
    /// `row::raw_units`, in `i64` when exact.
    #[inline]
    pub(crate) fn raw_units(&self, v: Val, decimals: u8, w: &Words) -> W<Option<i64>> {
        Ok(self.signed_raw_units(v, decimals, w)?.filter(|r| *r >= 0))
    }
    /// `row::signed_raw_units`.
    pub(crate) fn signed_raw_units(&self, v: Val, decimals: u8, w: &Words) -> W<Option<i64>> {
        if let Val::Dec(n, s) = v
            && s <= 30
        {
            let (d, s) = (u32::from(decimals), u32::from(s));
            // Same result as in i128: a product or quotient beyond i64 is
            // rejected there too.
            if s <= d && d - s <= 18 {
                return Ok(n.checked_mul(10i64.pow(d - s)));
            }
            if s > d && s - d <= 18 {
                let p = 10i64.pow(s - d);
                return Ok((n % p == 0).then_some(n / p));
            }
        }
        let Some((n, scale)) = self.dec(v, w)? else {
            return Ok(None);
        };
        let d = decimals as u32;
        let r = if scale <= d {
            10i128.checked_pow(d - scale).and_then(|p| n.checked_mul(p))
        } else {
            10i128
                .checked_pow(scale - d)
                .and_then(|p| (n % p == 0).then(|| n / p))
        };
        Ok(r.and_then(|r| i64::try_from(r).ok()))
    }
    /// `row::mul_micro`, with the rounding sum wrapped as release builds of
    /// `row::mul_micro` wrap it (a product near `i128::MAX`), instead of
    /// the overflow panic of debug builds.
    pub(crate) fn mul_micro(&self, a: Val, b: Val, w: &Words) -> W<Option<i64>> {
        let (Some((x, sx)), Some((y, sy))) = (self.dec(a, w)?, self.dec(b, w)?) else {
            return Ok(None);
        };
        Ok(mul_micro(x, sx, y, sy))
    }
    /// `row::price`: a number read as `f64`, `NaN` when absent or not one.
    #[inline]
    pub(crate) fn price(&self, v: Val, w: &Words) -> W<f64> {
        Ok(match v {
            Val::Dec(n, s) => decimal_f64(i128::from(n), u32::from(s)),
            Val::Big(i) => {
                let (n, s) = self.big(i);
                decimal_f64(n, u32::from(s))
            }
            Val::Lit(i) => self.lit(i).parse().unwrap_or(f64::NAN),
            Val::Word(id) => {
                let t = w.text(id)?;
                match row::dec_str(t) {
                    Some(_) => t.parse().unwrap_or(f64::NAN),
                    None => f64::NAN,
                }
            }
            _ => f64::NAN,
        })
    }
    /// `batch::bps`.
    #[inline]
    pub(crate) fn bps(&self, v: Val, w: &Words) -> W<f64> {
        Ok(self
            .dec(v, w)?
            .map_or(f64::NAN, |(n, s)| decimal_f64(n, s) * 10_000.0))
    }
}

/// `ops::mul_micro` of `x / 10^sx` by `y / 10^sy`, the rounding sum wrapped.
#[inline]
fn mul_micro(x: i128, sx: u32, y: i128, sy: u32) -> Option<i64> {
    let p = x.checked_mul(y)?;
    let s = sx + sy;
    let r = if s <= 6 {
        p.checked_mul(10i128.checked_pow(6 - s)?)?
    } else {
        let d = 10i128.checked_pow(s - 6)?;
        p.wrapping_add(d / 2) / d
    };
    i64::try_from(r).ok()
}

/// `row::decimal_f64` without allocating: its exact case, then
/// [`nearest`] (17 to 19 digits, the usual prices), then the text of
/// `history::dec_text` parsed from a stack buffer. `|i128::MIN|` wraps to
/// itself, as `i128::abs` does in release builds (no overflow panic).
#[inline]
pub(crate) fn decimal_f64(n: i128, scale: u32) -> f64 {
    if n.wrapping_abs() < row::EXACT && (scale as usize) < row::POW10.len() {
        return n as f64 / row::POW10[scale as usize];
    }
    if let Some(v) = nearest(n, scale) {
        return v;
    }
    let mut buf = [0u8; 96];
    dec_text(n, scale, &mut buf).parse().unwrap_or(f64::NAN)
}

/// Powers of 5 up to 5^31 (below 2^72).
const POW5: [u128; 32] = {
    let mut p = [1u128; 32];
    let mut i = 1;
    while i < 32 {
        p[i] = p[i - 1] * 5;
        i += 1;
    }
    p
};

/// `n / 10^scale` rounded to the nearest `f64`, ties to even: the value
/// parsing its exact decimal text gives (Rust's float parsing rounds
/// correctly). For `2^53 <= |n| < 2^64` and `4 <= scale <= 31`, else `None`.
///
/// `n / 10^scale = (n / 5^scale) / 2^scale`: the quotient of `n << k` by
/// `5^scale` (`k` so that it has 54 or 55 bits, in 128 bits since
/// `5^scale < 2^72`) and its remainder give the 53 bits and the rounding.
#[inline]
fn nearest(n: i128, scale: u32) -> Option<f64> {
    let u = n.unsigned_abs();
    if !(1u128 << 53..1u128 << 64).contains(&u) || !(4..=31).contains(&scale) {
        return None;
    }
    let d = POW5[scale as usize];
    let (a, b) = (128 - u.leading_zeros(), 128 - d.leading_zeros());
    // a <= 64, b >= 10 (5^4): k >= 0; u << k < 2^(54 + b) <= 2^126.
    let k = 54 + b - a;
    let x = u << k;
    let q = x / d;
    let r = x - q * d;
    // 2^53 < q < 2^55: 1 or 2 bits beyond the 53 kept.
    let e = 128 - q.leading_zeros() - 53;
    let mut m = (q >> e) as u64;
    let (rest, half) = (q & ((1 << e) - 1), 1u128 << (e - 1));
    if rest > half || (rest == half && (r > 0 || m & 1 == 1)) {
        m += 1;
    }
    // The value is m * 2^(e - k - scale), m in [2^52, 2^53].
    let mut exp = 52 + e as i32 - k as i32 - scale as i32;
    if m == 1 << 53 {
        m >>= 1;
        exp += 1;
    }
    let v = f64::from_bits(((exp + 1023) as u64) << 52 | (m & ((1 << 52) - 1)));
    Some(if n < 0 { -v } else { v })
}

/// `history::dec_text(n, scale)` written in `buf`.
fn dec_text(n: i128, scale: u32, buf: &mut [u8; 96]) -> &str {
    // Digits of |n| (39 at most), from the end.
    let mut digits = [0u8; 40];
    let mut k = digits.len();
    let mut u = n.unsigned_abs();
    while u > u128::from(u64::MAX) {
        k -= 1;
        digits[k] = b'0' + (u % 10) as u8;
        u /= 10;
    }
    let mut v = u as u64;
    loop {
        k -= 1;
        digits[k] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    let d = &digits[k..];
    let mut out = 0;
    if n < 0 {
        buf[0] = b'-';
        out = 1;
    }
    let s = (scale as usize).min(40);
    if s == 0 {
        buf[out..out + d.len()].copy_from_slice(d);
        out += d.len();
    } else {
        // Zeros in front up to `s + 1` digits, the point `s` digits from
        // the end, trailing zeros (then the point) trimmed.
        let total = d.len().max(s + 1);
        let pad = total - d.len();
        let digit = |i: usize| if i < pad { b'0' } else { d[i - pad] };
        for i in 0..total - s {
            buf[out] = digit(i);
            out += 1;
        }
        let mut end = total;
        while end > total - s && digit(end - 1) == b'0' {
            end -= 1;
        }
        if end > total - s {
            buf[out] = b'.';
            out += 1;
            for i in total - s..end {
                buf[out] = digit(i);
                out += 1;
            }
        }
    }
    std::str::from_utf8(&buf[..out]).expect("ASCII digits")
}

/// `sealed::resolve` with the faster base58 (same text).
pub(crate) fn resolve(
    store: &token_history::thp2::Store,
    ids: &mut Vec<u32>,
    external: &mut std::collections::HashMap<u32, String>,
) -> anyhow::Result<()> {
    ids.retain(|e| !external.contains_key(e));
    if !ids.is_empty() {
        for (id, k) in token_history::pread::records::<32>(&store.addrs, ids)? {
            external.insert(id, crate::b58::encode(&k));
        }
    }
    ids.clear();
    Ok(())
}

/// `sealed::select` for a flat frame: the rows of a block, its wallet's
/// positions or every row, through `Scan::flat_row`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn select<'s>(
    t: &crate::Target,
    hour: i64,
    (blk, rows): (u32, u32),
    positions: Option<&[u32]>,
    f: &Flat<'_>,
    w: &Words<'_>,
    sig: &dyn Fn(u32) -> Option<&'s [u8]>,
    scan: &mut crate::batch::Scan,
) -> anyhow::Result<()> {
    let mut memo = crate::batch::Memo::new(f, w, t.key)?;
    match positions {
        Some(positions) => {
            for &pos in positions {
                let j = f.object(pos)?;
                if t.wallet && !memo.trades_of(f, j) {
                    anyhow::bail!("wallets.t2 out of sync with blocks (hour {hour}, block {blk})");
                }
                scan.flat_row(t, hour, f, w, &mut memo, j, (blk, pos), sig(pos))?;
            }
        }
        None => {
            for pos in 0..rows {
                let j = f.object(pos)?;
                scan.flat_row(t, hour, f, w, &mut memo, j, (blk, pos), sig(pos))?;
            }
        }
    }
    Ok(())
}

// ---- Switch ------------------------------------------------------------------

/// `HISTORY_COLUMNS_DECODER`: the decoder of sealed frames, for the whole
/// process, read once at the first sealed read (see [`decoder_choice`]).
/// `tree`, `old` or `off` (any case) reads them as before
/// (`packed2::project`, then `Row`s); `flat`, `new`, `on`, empty or unset,
/// here (frames of another layout still are projected). Any other value
/// warns once on stderr and reads them as before: a typo made to turn this
/// decoder off must not leave it on.
pub const DECODER_ENV: &str = "HISTORY_COLUMNS_DECODER";

/// The decoder a value of [`DECODER_ENV`] selects (`None`: unset): `Ok(true)`
/// for this one, `Ok(false)` for the old one, `Err(warning)` for a value
/// not understood (the old decoder then).
pub fn decoder_choice(value: Option<&std::ffi::OsStr>) -> Result<bool, String> {
    let Some(value) = value else {
        return Ok(true);
    };
    match value
        .to_str()
        .map(|v| v.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("" | "flat" | "new" | "on") => Ok(true),
        Some("tree" | "old" | "off") => Ok(false),
        _ => Err(format!(
            "{DECODER_ENV}={value:?} is not one of tree, old, off (old decoder) or flat, new, \
             on (new decoder): reading sealed history with the OLD decoder"
        )),
    }
}

/// The process's choice ([`DECODER_ENV`]), made once.
fn process_flat() -> bool {
    static FLAT: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *FLAT.get_or_init(
        || match decoder_choice(std::env::var_os(DECODER_ENV).as_deref()) {
            Ok(flat) => flat,
            Err(warning) => {
                eprintln!("warning: {warning}");
                false
            }
        },
    )
}

thread_local! {
    /// [`set_flat`] of the calling thread.
    static THREAD: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// True when sealed frames are read here (see [`DECODER_ENV`]).
#[inline]
pub(crate) fn enabled() -> bool {
    THREAD.with(|t| t.get()).unwrap_or_else(process_flat)
}

/// Frames decoded by the calling thread since its last [`frame_counts`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrameCounts {
    /// Read here.
    pub flat: u64,
    /// Left by this decoder to the projection (another layout).
    pub fallback: u64,
    /// Projected with this decoder off.
    pub tree: u64,
}
impl FrameCounts {
    /// Frames the old decoder read (`packed2::project`, then the full
    /// decode of a sparse frame).
    pub fn old(&self) -> u64 {
        self.fallback + self.tree
    }
}

/// How `sealed::shape` decoded a frame.
pub(crate) enum Decoded {
    Flat,
    Fallback,
    Tree,
}

thread_local! {
    static FRAMES: std::cell::Cell<FrameCounts> = const {
        std::cell::Cell::new(FrameCounts { flat: 0, fallback: 0, tree: 0 })
    };
}

/// Counts one frame (`sealed::shape`): on the calling thread, so that a
/// comparison of the decoders on one thread proves which one it ran.
#[inline]
pub(crate) fn counted(how: Decoded) {
    FRAMES.with(|c| {
        let mut n = c.get();
        match how {
            Decoded::Flat => n.flat += 1,
            Decoded::Fallback => n.fallback += 1,
            Decoded::Tree => n.tree += 1,
        }
        c.set(n);
    });
}

/// The frames the calling thread decoded since its last call.
#[doc(hidden)]
pub fn frame_counts() -> FrameCounts {
    FRAMES.with(|c| c.replace(FrameCounts::default()))
}

/// Overrides [`DECODER_ENV`] for the reads of the calling thread (`None`:
/// back to it). For tests and benchmarks that compare the two decoders:
/// check with [`frame_counts`] that the reads decoded on this thread.
#[doc(hidden)]
pub fn set_flat(on: Option<bool>) {
    THREAD.with(|t| t.set(on));
}

/// The first difference between two batches, comparing every column bit for
/// bit (`NaN`s included) and the capacity contract; `None` when identical.
#[doc(hidden)]
pub fn batch_difference(
    a: &funrun_proto::columns::HourBatch,
    b: &funrun_proto::columns::HourBatch,
) -> Option<String> {
    fn bits(v: &[f64]) -> Vec<u64> {
        v.iter().map(|x| x.to_bits()).collect()
    }
    macro_rules! same {
        ($x:expr, $y:expr, $name:expr) => {
            if $x != $y {
                return Some(format!("{}: {:?} != {:?}", $name, $x, $y));
            }
        };
    }
    macro_rules! cols {
        ($a:expr, $b:expr, [$($f:ident),*], [$($g:ident),*]) => {
            $( same!($a.$f, $b.$f, stringify!($f)); same!($a.$f.capacity(), $b.$f.capacity(), concat!(stringify!($f), " capacity")); )*
            $( same!(bits(&$a.$g), bits(&$b.$g), stringify!($g)); same!($a.$g.capacity(), $b.$g.capacity(), concat!(stringify!($g), " capacity")); )*
        };
    }
    same!(
        (a.hour, a.source, a.complete, a.skipped, a.len),
        (b.hour, b.source, b.complete, b.skipped, b.len),
        "header"
    );
    same!(a.addresses, b.addresses, "addresses");
    cols!(
        a,
        b,
        [
            line,
            op,
            side,
            protocol,
            mint,
            pool,
            trader,
            quote_mint,
            token_raw,
            token_decimals,
            quote_raw,
            quote_decimals,
            token_owner
        ],
        [
            slot,
            time_ms,
            received_ms,
            token_amount,
            quote_amount,
            price,
            price_sol,
            price_usd,
            quote_price_usd,
            usd_value,
            quote_price_sol
        ]
    );
    same!(a.signatures, b.signatures, "signatures");
    match (&a.market, &b.market) {
        (Some(x), Some(y)) => {
            cols!(
                x,
                y,
                [
                    token_reserve,
                    quote_reserve,
                    virtual_token_reserve,
                    virtual_quote_reserve,
                    creator_fee_recipient,
                    signer,
                    priority_fee_raw,
                    flags,
                    event,
                    virtual_token_reserve_signed,
                    virtual_quote_reserve_signed
                ],
                [pool_fee_bps, route_fee_bps, holder_rewards_bps]
            );
        }
        (x, y) => same!(x.is_some(), y.is_some(), "market"),
    }
    match (&a.order, &b.order) {
        (Some(x), Some(y)) => {
            cols!(x, y, [tx_index, event_index, flags], [block_time_ms]);
        }
        (x, y) => same!(x.is_some(), y.is_some(), "order"),
    }
    same!(a.tx, b.tx, "tx");
    None
}

/// Parses a frame with `Reader::skip`'s checks only (benchmarks: the cost
/// of reading every byte once).
#[doc(hidden)]
pub fn skip_frame(data: &[u8]) -> bool {
    let read = || -> R<()> {
        let mut p = P {
            data,
            at: 0,
            items: 0,
            words: 0,
        };
        p.take(4)?;
        let n = p.count()?;
        let size = p.count()?;
        for _ in 0..size {
            match p.byte()? {
                0 => {
                    p.raw()?;
                }
                1 => {
                    p.uint()?;
                }
                t @ (32 | 64) => {
                    p.take(t as usize)?;
                }
                _ => return Err(Bail),
            }
        }
        p.words = size;
        p.skip(n, 0)?;
        (p.at == data.len()).then_some(()).ok_or(Bail)
    };
    read().is_ok()
}

#[cfg(test)]
mod fuzz;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::collections::HashMap;
    use token_history::packed2::Item;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
        fn pick<T: Copy>(&mut self, v: &[T]) -> T {
            v[self.below(v.len() as u64) as usize]
        }
    }

    fn address(i: u64) -> String {
        bs58::encode([i as u8 + 1; 32]).into_string()
    }

    const NUMBERS: &[&str] = &[
        "0",
        "1",
        "-1",
        "-0.0",
        "1.50",
        "0.000018918543928733615",
        "6.501723931820178e-8",
        "1E-9",
        "300",
        "9223372036854775807",
        "9223372036854775808",
        "18446744073709551615",
        "18446744073709551616",
        "123456789012345678901234567890.5",
        "85070591730234615865843651857942052863",
        "170141183460469231731687303715884105727",
        "1e400",
        "0.1234567890123456789012345678901234567",
    ];

    /// A value of any kind, scalars more often.
    fn value(g: &mut Rng, depth: u32) -> Value {
        match g.below(if depth > 2 { 7 } else { 9 }) {
            0 => Value::Null,
            1 => g.below(2).eq(&0).into(),
            2 | 3 => serde_json::from_str(g.pick(NUMBERS)).unwrap(),
            4 => address(g.below(12)).into(),
            5 => g
                .pick(&[
                    "buy", "sell", "pump", "pump-amm", "create", "x", "", "5", "1.5",
                ])
                .into(),
            6 => serde_json::from_str(g.pick(&["\"7.5\"", "\"0\""])).unwrap(),
            7 => Value::Array((0..g.below(3)).map(|_| value(g, depth + 1)).collect()),
            _ => {
                let mut m = serde_json::Map::new();
                for _ in 0..g.below(3) {
                    m.insert(format!("k{}", g.below(4)), value(g, depth + 1));
                }
                Value::Object(m)
            }
        }
    }

    const ROW_FIELDS: &[&str] = &[
        "mint",
        "pool",
        "poolId",
        "quoteMint",
        "timestamp",
        "block",
        "_archiveLine",
        "_liveLine",
        "_receivedMs",
        "decimals",
        "quoteDecimals",
        "action",
        "initialBuy",
        "txSigner",
        "quoteAmount",
        "tokenAmount",
        "priceSol",
        "priceUsd",
        "quotePriceUsd",
        "signature",
        "price",
        "quotePriceSol",
        "tokensInPool",
        "virtualTokensInPool",
        "poolFeeRate",
        "creatorFeeAddress",
        "cashbackEnabled",
        "type",
        "feeMint",
        "supply",
        "tokenExtensions",
    ];

    /// A provider-like row: spec fields (and others) of any kind, a
    /// breakdown of operation objects (elision masks valid or not) and other
    /// values, recipients maps.
    fn row(g: &mut Rng, wide: bool) -> Value {
        let mut o = serde_json::Map::new();
        for k in ROW_FIELDS {
            if g.below(4) != 0 {
                o.insert((*k).into(), value(g, 1));
            }
        }
        // The parents of elided fields, nearly always.
        for k in ["txSigner", "action", "quoteAmount", "tokenAmount"] {
            if g.below(40) != 0 && !o.contains_key(k) {
                o.insert(k.into(), value(g, 1));
            }
        }
        if wide {
            for k in 0..30 {
                o.insert(format!("w{}_{k}", g.next()), 1.into());
            }
        }
        if g.below(6) != 0 {
            let ops: Vec<Value> = (0..g.below(4))
                .map(|_| {
                    if g.below(8) == 0 {
                        return value(g, 2);
                    }
                    let mut op = serde_json::Map::new();
                    for k in ["action", "trader", "tokenAmount", "quoteAmount", "other"] {
                        if g.below(4) != 0 {
                            op.insert(k.into(), value(g, 2));
                        }
                    }
                    if g.below(3) == 0 {
                        // Elision mask: valid (the fields gone), rarely not.
                        let bad = g.below(30) == 0;
                        let m = if bad {
                            g.pick(&["0", "16", "\"3\"", "1.5", "null", "3"])
                        } else {
                            g.pick(&["1", "2", "3", "15", "8", "12"])
                        };
                        op.insert("~".into(), serde_json::from_str(m).unwrap());
                        if !bad {
                            for (b, f) in [
                                (1, "trader"),
                                (2, "action"),
                                (4, "quoteAmount"),
                                (8, "tokenAmount"),
                            ] {
                                if m.parse::<u64>().is_ok_and(|m| m & b != 0) {
                                    op.remove(f);
                                }
                            }
                        }
                    }
                    Value::Object(op)
                })
                .collect();
            o.insert(
                "breakdown".into(),
                if g.below(10) == 0 {
                    value(g, 1)
                } else {
                    ops.into()
                },
            );
        }
        if g.below(3) == 0 {
            let mut m = serde_json::Map::new();
            for _ in 0..g.below(4) {
                let v = match g.below(4) {
                    0 => value(g, 2),
                    _ => json!({"amount": value(g, 3), "share": "1"}),
                };
                m.insert(address(20 + g.below(30)), v);
            }
            o.insert(
                "recipients".into(),
                if g.below(8) == 0 {
                    value(g, 1)
                } else {
                    m.into()
                },
            );
        }
        Value::Object(o)
    }

    /// The contract: when `decode` reads the frame, `project` reads it too
    /// and every asked row gives the same `Row`, the same words.
    fn check(raw: &[u8], positions: Option<&[u32]>, market: bool) -> bool {
        let Some(f) = Flat::decode(raw, positions, market) else {
            return false;
        };
        let p = packed2::project(raw, positions, row::row_spec(market))
            .expect("flat reads a frame project rejects");
        let mut ids = Vec::new();
        for item in p.rows.iter().flatten() {
            row::words(item, &mut ids);
        }
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(f.used(), &ids[..], "used words");
        let mut external = HashMap::new();
        let mut text: HashMap<u32, String> = HashMap::new();
        for &id in &ids {
            let t = match p.word(id).unwrap() {
                WordRef::Text(s) => s.to_owned(),
                WordRef::Base58(b) => bs58::encode(b).into_string(),
                WordRef::External(e) => {
                    let s = format!("global-{e}");
                    external.insert(e, s.clone());
                    s
                }
            };
            text.insert(id, t);
        }
        let mut ext = Vec::new();
        f.external(&mut ext);
        assert_eq!(ext.len(), external.len());
        let w = f.words(&external).unwrap();
        let word = |id: u32| -> anyhow::Result<&str> { Ok(text[&id].as_str()) };
        let n = packed2::row_count(raw).unwrap() as u32;
        let rows: Vec<u32> = positions.map_or_else(|| (0..n).collect(), <[u32]>::to_vec);
        for r in rows {
            let item = p.rows[r as usize].as_ref().unwrap();
            let expected = row::from_item(item, &word).expect("flat reads a row from_item rejects");
            let j = f.object(r).expect("a row asked for");
            assert_eq!(f.row(j, &w).unwrap(), expected, "row {r}");
            if !matches!(item, Item::Fields(_)) {
                panic!("not an object");
            }
        }
        true
    }

    fn frame(g: &mut Rng, rows: usize, wide: bool) -> Vec<u8> {
        let rows: Vec<Value> = (0..rows).map(|_| row(g, wide)).collect();
        // Half the addresses through the global dictionary.
        packed2::encode_with(&rows, &mut |k| {
            (k[0] % 2 == 0).then_some(u32::from(k[0]) * 7)
        })
        .unwrap()
    }

    #[test]
    fn frames_read_as_project_reads_them() {
        let mut g = Rng(0x1234_5678_9abc_def1);
        let (mut read, mut total) = (0, 0);
        for i in 0..400 {
            let n = 1 + g.below(40) as usize;
            let raw = frame(&mut g, n, i % 25 == 0);
            for market in [false, true] {
                total += 1;
                read += usize::from(check(&raw, None, market));
                let mut some: Vec<u32> = (0..1 + g.below(4))
                    .map(|_| g.below(n as u64) as u32)
                    .collect();
                some.sort_unstable();
                check(&raw, Some(&some), market);
                // Duplicates, any order (wallets.t2 copies).
                let any: Vec<u32> = (0..3).map(|_| g.below(n as u64) as u32).collect();
                check(&raw, Some(&any), market);
            }
        }
        // Most frames take the flat path (invalid masks, wide rows don't).
        assert!(read * 3 > total, "{read} of {total}");
    }

    #[test]
    fn corrupt_frames_read_only_when_project_agrees() {
        let mut g = Rng(0x0bad_cafe_f00d_1234);
        let mut read = 0;
        for _ in 0..150 {
            let n = 1 + g.below(12) as usize;
            let good = frame(&mut g, n, false);
            for _ in 0..60 {
                let mut raw = good.clone();
                match g.below(4) {
                    0 => {
                        let i = g.below(raw.len() as u64) as usize;
                        raw[i] = g.next() as u8;
                    }
                    1 => raw.truncate(g.below(raw.len() as u64) as usize),
                    2 => {
                        let i = g.below(raw.len() as u64) as usize;
                        raw.insert(i, g.next() as u8);
                    }
                    _ => {
                        let i = g.below(raw.len() as u64) as usize;
                        raw.remove(i);
                    }
                }
                let market = g.below(2) == 0;
                read += usize::from(check(&raw, None, market));
                check(&raw, Some(&[0]), market);
            }
        }
        assert!(read > 0);
    }

    #[test]
    fn limits_and_trailing_bytes_are_rejected() {
        let row =
            |v: Value| json!({"mint": address(1), "timestamp": 5, "breakdown": [], "deep": v});
        // One row, one key holding arrays nested `levels` deep (more than
        // the encoder writes): `[[...[null]...]]`.
        let nested = |levels: usize| {
            let mut out = packed2::MAGIC.to_vec();
            out.extend([1, 0, 6, 0, 1, 4]);
            out.extend(b"deep");
            for _ in 0..levels {
                out.extend([5, 1]);
            }
            out.push(1);
            out
        };
        for levels in [MAX_DEPTH - 1, MAX_DEPTH, MAX_DEPTH + 1] {
            let raw = nested(levels);
            let ok = packed2::project(&raw, None, row::row_spec(false)).is_ok();
            assert_eq!(ok, levels < MAX_DEPTH, "{levels}");
            assert_eq!(Flat::decode(&raw, None, false).is_some(), ok, "{levels}");
            if ok {
                assert!(check(&raw, None, false));
            }
        }
        let raw = packed2::encode(&[row(json!(1)), row(json!({"a": [1, 2]}))]).unwrap();
        assert!(check(&raw, None, false));
        let mut extra = raw.clone();
        extra.push(0);
        assert!(Flat::decode(&extra, None, false).is_none());
        assert!(Flat::decode(&raw, Some(&[2]), false).is_none());
        for n in 0..raw.len() {
            assert!(Flat::decode(&raw[..n], None, false).is_none());
        }
        // A sparse root (rows of their own keys) is left to `project`.
        let wide: Vec<Value> = (0..8)
            .map(|i| {
                let mut r = row(json!(i));
                for k in 0..40 {
                    r[format!("k{i}_{k}")] = k.into();
                }
                r
            })
            .collect();
        let raw = packed2::encode(&wide).unwrap();
        assert!(Flat::decode(&raw, None, false).is_none());
        assert!(
            packed2::project(&raw, None, row::row_spec(false))
                .err()
                .unwrap()
                .is::<packed2::SparseProjection>()
        );
    }

    #[test]
    fn nearest_rounds_as_parsing_the_text() {
        let mut g = Rng(0xfeed_beef_1234_5678);
        let check = |n: i128, s: u32| {
            if let Some(v) = nearest(n, s) {
                let t = token_history::history::dec_text(n, s);
                assert_eq!(v.to_bits(), t.parse::<f64>().unwrap().to_bits(), "{n} {s}");
            }
        };
        for _ in 0..300_000 {
            let s = 4 + g.below(28) as u32;
            let bits = 53 + g.below(11);
            let n = (g.next() >> (64 - bits)) | 1 << (bits - 1);
            check(n as i128, s);
            check(-(n as i128), s);
        }
        // Exact halves between two doubles (scale 4 only, in this range):
        // (2m + 1) * 5^4, then neighbours.
        for _ in 0..100_000 {
            let m = (1u64 << 52) | (g.next() >> 12);
            let n = (2 * m as u128 + 1) * 625;
            for d in [-2i128, -1, 0, 1, 2] {
                check(n as i128 + d, 4);
            }
        }
        // The edges of the range.
        for n in [
            1i128 << 53,
            (1 << 53) + 1,
            (1 << 64) - 1,
            (1 << 63) - 1,
            1 << 63,
        ] {
            for s in [4, 5, 17, 22, 23, 30, 31] {
                check(n, s);
            }
        }
        assert!(nearest(1 << 53, 3).is_none() && nearest(1 << 53, 32).is_none());
        assert!(nearest((1 << 53) - 1, 10).is_none() && nearest(1 << 64, 10).is_none());
    }

    #[test]
    fn layouts_of_both_specs() {
        assert!(layout(row::row_spec(false)).is_some_and(|l| l.recipients.is_none()));
        assert!(layout(row::row_spec(true)).is_some_and(|l| l.recipients.is_some()));
    }

    #[test]
    fn numbers_as_row_reads_them() {
        let texts = [
            "0",
            "-0",
            "1",
            "-1",
            "1.0",
            "1.50",
            "0.000123000",
            "-0.5",
            "12345678901234567890",
            "1e3",
            "1E-9",
            "2.5e-3",
            "1e40",
            "1e-40",
            "9223372036854775807",
            "9223372036854775808",
            "-9223372036854775808",
            "18446744073709551615",
            "18446744073709551616",
            "0.1",
            ".5",
            "5.",
            "+5",
            "-",
            "",
            "abc",
            "1e",
            "1.2.3",
            "170141183460469231731687303715884105727",
            "1e2147483647",
            "0.000018918543928733615",
            "6.501723931820178e-8",
            "150.5",
        ];
        // Values as the flat decoder stores them, and as `V`.
        let empty = packed2::encode(&[json!({})]).unwrap();
        let mut f = Flat::read(&empty, None, &layout(row::row_spec(false)).unwrap()).unwrap();
        f.lits = texts.to_vec();
        let mut vals: Vec<Val> = (0..texts.len() as u32).map(Val::Lit).collect();
        let mut g = Rng(77);
        for _ in 0..3000 {
            let scale = g.below(40) as u8;
            let n: i128 = match g.below(4) {
                0 => g.below(1000) as i128 - 500,
                1 => (g.next() >> g.below(64)) as i64 as i128,
                2 => i128::from(g.next()) << g.below(60) | i128::from(g.next()),
                _ => -(i128::from(g.next() >> 1) * 1_000_003),
            };
            match i64::try_from(n) {
                Ok(m) => vals.push(Val::Dec(m, scale)),
                Err(_) => {
                    f.big.push((n, scale));
                    vals.push(Val::Big(f.big.len() as u32 - 1));
                }
            }
        }
        vals.extend([Val::Absent, Val::Null, Val::Bool(true), Val::Other]);
        let w = Words { text: Vec::new() };
        for &v in &vals {
            let x = f.v(v, &w).unwrap();
            let x = x.as_ref();
            assert_eq!(f.as_i64(v), row::as_i64(x), "{v:?}");
            assert_eq!(f.as_u64(v), row::as_u64(x), "{v:?}");
            assert_eq!(f.dec(v, &w).unwrap(), row::dec(x), "{v:?}");
            let price = f.price(v, &w).unwrap();
            assert_eq!(price.to_bits(), row::price(x).to_bits(), "{v:?}");
            let bps = row::dec(x).map_or(f64::NAN, |(n, s)| row::decimal_f64(n, s) * 10_000.0);
            assert_eq!(f.bps(v, &w).unwrap().to_bits(), bps.to_bits(), "{v:?}");
            for d in [0u8, 6, 9, 18, 30] {
                let r = f.raw_units(v, d, &w).unwrap();
                assert_eq!(r, row::raw_units(x, d), "{v:?} {d}");
            }
            for &b in &vals[..40] {
                // Products near i128::MAX overflow `p + d / 2` of
                // `row::mul_micro` (a panic in debug builds, a wrap in
                // release); the flat one wraps in both (`mul_micro_wraps`).
                let near = f
                    .dec(v, &w)
                    .unwrap()
                    .zip(f.dec(b, &w).unwrap())
                    .is_some_and(|((x, _), (y, _))| {
                        x.checked_mul(y)
                            .is_some_and(|p| p.unsigned_abs() > u128::MAX / 8)
                    });
                let flat = f.mul_micro(v, b, &w).unwrap();
                if near {
                    continue;
                }
                assert_eq!(
                    flat,
                    row::mul_micro(x, f.v(b, &w).unwrap().as_ref()),
                    "{v:?} {b:?}"
                );
            }
        }
        for &(n, s) in &f.big {
            let mut buf = [0u8; 96];
            assert_eq!(
                dec_text(n, s.into(), &mut buf),
                token_history::history::dec_text(n, s.into())
            );
            assert_eq!(
                decimal_f64(n, s.into()).to_bits(),
                row::decimal_f64(n, s.into()).to_bits()
            );
        }
        for v in &vals {
            if let Val::Dec(n, s) = *v {
                let mut buf = [0u8; 96];
                assert_eq!(
                    dec_text(n.into(), s.into(), &mut buf),
                    token_history::history::dec_text(n.into(), s.into())
                );
                assert_eq!(
                    decimal_f64(n.into(), s.into()).to_bits(),
                    row::decimal_f64(n.into(), s.into()).to_bits()
                );
            }
        }
    }

    /// The old path's error for row `pos` of a projection (`sealed::read`,
    /// `sealed::copied`), `None` when the row is there.
    fn projected_error(p: &packed2::Projection, pos: u32) -> Option<String> {
        use anyhow::Context;
        // `projection.rows[pos]` (an out-of-frame row panics there; the
        // callers check positions against the frame first).
        let item = p.rows.get(pos as usize)?;
        item.as_ref()
            .context("missing root value")
            .err()
            .map(|e| format!("{e:#}"))
    }

    #[test]
    fn rows_not_asked_for_fail_as_the_projection_does() {
        let (a, b) = (address(1), address(3));
        let rows = [
            json!({"mint": a, "pool": "pump", "timestamp": 5, "breakdown": []}),
            json!({"mint": b, "pool": "pump-amm", "timestamp": 6, "breakdown": []}),
            json!(5),
        ];
        let raw = packed2::encode(&rows).unwrap();
        for market in [false, true] {
            let f = Flat::decode(&raw, Some(&[0]), market).expect("flat");
            let p = packed2::project(&raw, Some(&[0]), row::row_spec(market)).unwrap();
            // The row asked for reads.
            assert_eq!(f.object(0).unwrap(), 0);
            assert!(projected_error(&p, 0).is_none());
            // Another object, a row that is not one: the projection's error,
            // never a default row.
            for pos in [1, 2] {
                let e = f.object(pos).unwrap_err();
                assert_eq!(Some(format!("{e:#}")), projected_error(&p, pos), "{pos}");
            }
            // Out of the frame: an error too (the projection would panic).
            assert_eq!(f.object(3).unwrap_err().to_string(), "missing root value");
            assert_eq!(
                f.object(u32::MAX).unwrap_err().to_string(),
                "missing root value"
            );
            // Row 1's mint is not resolved: its word is an error, as the
            // projection's word table answers it, never "".
            let ext = HashMap::new();
            let w = f.words(&ext).unwrap();
            let all = Flat::decode(&raw[..], None, market);
            assert!(
                all.is_none(),
                "row 2 is not an object: every row can't be asked"
            );
            let used: Vec<u32> = f.used().to_vec();
            let b_id = (0..f.word_count() as u32)
                .find(|id| matches!(f.words[*id as usize], WordRef::Base58(k) if bs58::encode(k).into_string() == b))
                .expect("b in the dictionary");
            assert!(!used.contains(&b_id));
            assert_eq!(w.text(b_id).unwrap_err().to_string(), "dictionary word");
            assert_eq!(w.text(u32::MAX).unwrap_err().to_string(), "dictionary word");
            let mut ids = Vec::new();
            row::words(p.rows[0].as_ref().unwrap(), &mut ids);
            assert!(
                !ids.contains(&b_id),
                "the projection does not resolve it either"
            );
            // A value of that word through every accessor: the error.
            let v = Val::Word(b_id);
            assert!(f.v(v, &w).is_err() && f.dec(v, &w).is_err());
            assert!(f.price(v, &w).is_err() && f.bps(v, &w).is_err());
            assert!(f.raw_units(v, 6, &w).is_err() && f.mul_micro(v, v, &w).is_err());
            // The row asked for reads as `from_item` reads it.
            let mut table = HashMap::new();
            for id in ids {
                let WordRef::Base58(k) = p.word(id).unwrap() else {
                    table.insert(
                        id,
                        match p.word(id).unwrap() {
                            WordRef::Text(s) => s.to_owned(),
                            _ => unreachable!(),
                        },
                    );
                    continue;
                };
                table.insert(id, bs58::encode(k).into_string());
            }
            let word = |id: u32| -> anyhow::Result<&str> {
                use anyhow::Context;
                table
                    .get(&id)
                    .map(String::as_str)
                    .context("dictionary word")
            };
            let expected = row::from_item(p.rows[0].as_ref().unwrap(), &word).unwrap();
            assert_eq!(f.row(0, &w).unwrap(), expected);
        }
    }

    /// The scan of rows `read` of a frame decoded with rows `asked`, through
    /// both decoders (`sealed::select`'s loop): the batch, or the error.
    fn scan_rows(
        raw: &[u8],
        asked: &[u32],
        read: &[u32],
        flat: bool,
    ) -> Result<(u32, usize), String> {
        use crate::{Target, batch::Scan};
        use funrun_proto::columns::{BatchSource, SideFilter};
        let a = address(1);
        let t = Target {
            key: &a,
            wallet: false,
            side: SideFilter::Any,
            since: 0,
            until: i64::MAX,
            with_signatures: false,
            market: true,
            events: false,
            order: false,
            tx: false,
            signed_virtual: false,
            quote_price_sol: false,
            token_owner: false,
        };
        let mut scan = Scan::new(&t);
        let ext = HashMap::new();
        let r: anyhow::Result<()> = (|| {
            if flat {
                let f = Flat::decode(raw, Some(asked), true).expect("flat");
                let w = f.words(&ext)?;
                let mut memo = crate::batch::Memo::new(&f, &w, t.key)?;
                for &pos in read {
                    let j = f.object(pos)?;
                    scan.flat_row(&t, 0, &f, &w, &mut memo, j, (0, pos), None)?;
                }
            } else {
                use anyhow::Context;
                let p = packed2::project(raw, Some(asked), row::row_spec(true))?;
                let mut ids = Vec::new();
                for item in p.rows.iter().flatten() {
                    row::words(item, &mut ids);
                }
                let mut table = HashMap::new();
                for id in ids {
                    table.insert(
                        id,
                        match p.word(id)? {
                            WordRef::Text(s) => s.to_owned(),
                            WordRef::Base58(k) => bs58::encode(k).into_string(),
                            WordRef::External(_) => unreachable!(),
                        },
                    );
                }
                let word = |id: u32| -> anyhow::Result<&str> {
                    table
                        .get(&id)
                        .map(String::as_str)
                        .context("dictionary word")
                };
                for &pos in read {
                    let item = p.rows[pos as usize]
                        .as_ref()
                        .context("missing root value")?;
                    let r = row::from_item(item, &word)?;
                    scan.row(&t, 0, &r, (0, pos), None)?;
                }
            }
            Ok(())
        })();
        // The point of an error: what the scan held then.
        let b = scan.finish(0, BatchSource::Sealed, true);
        match r {
            Ok(()) => Ok((b.skipped, b.len)),
            Err(e) => Err(format!("{e:#} after {} ops, {} skipped", b.len, b.skipped)),
        }
    }

    #[test]
    fn a_selection_drifting_from_the_decode_fails_at_the_same_row() {
        let a = address(1);
        let trade = |line: u64| {
            json!({"mint": a, "pool": "pump-amm", "poolId": address(2), "quoteMint": address(4),
                "quoteDecimals": 9, "decimals": 6, "timestamp": 5, "block": 7, "_archiveLine": line,
                "action": "buy", "breakdown": [{"action": "buy", "trader": address(5),
                "tokenAmount": 1, "quoteAmount": 2}, 5]})
        };
        let rows = [trade(1), trade(2), json!(5), trade(3)];
        let raw = packed2::encode(&rows).unwrap();
        for (asked, read) in [
            (&[0u32][..], &[0u32, 1][..]),
            (&[0], &[0, 2]),
            (&[1, 3], &[3, 1, 0]),
            (&[0, 1], &[0, 1, 1]),
            (&[0, 0, 3], &[3, 0]),
        ] {
            let (tree, flat) = (
                scan_rows(&raw, asked, read, false),
                scan_rows(&raw, asked, read, true),
            );
            assert_eq!(tree, flat, "{asked:?} {read:?}");
            let drift = read.iter().any(|r| !asked.contains(r));
            assert_eq!(tree.is_err(), drift, "{tree:?}");
        }
    }

    #[test]
    fn extreme_numbers_wrap_as_release_builds() {
        // `i128::abs(i128::MIN)` wraps to itself in release: the exact case
        // up to scale 22, the text beyond.
        for s in 0..=38u32 {
            let expected = if s < 23 {
                i128::MIN as f64 / row::POW10[s as usize]
            } else {
                token_history::history::dec_text(i128::MIN, s)
                    .parse()
                    .unwrap()
            };
            assert_eq!(
                decimal_f64(i128::MIN, s).to_bits(),
                expected.to_bits(),
                "{s}"
            );
        }
        // `p + d / 2` beyond i128::MAX wraps, then divides.
        let d = 10i128.pow(24);
        assert_eq!(
            mul_micro(i128::MAX, 30, 1, 0),
            Some((i128::MAX.wrapping_add(d / 2) / d) as i64)
        );
    }

    #[test]
    fn decoder_switch_values() {
        use std::ffi::OsStr;
        let choice = |v: &str| decoder_choice(Some(OsStr::new(v)));
        assert_eq!(decoder_choice(None), Ok(true));
        for v in ["", " ", "flat", "new", "on", "FLAT", "New", " On\n"] {
            assert_eq!(choice(v), Ok(true), "{v:?}");
        }
        for v in ["tree", "old", "off", "TREE", "Tree", " off ", "OLD"] {
            assert_eq!(choice(v), Ok(false), "{v:?}");
        }
        // A typo while turning it off: the old decoder, with a warning.
        for v in [
            "tre", "of", "0", "false", "no", "disable", "tree,", "flat2", "ön",
        ] {
            let w = choice(v).unwrap_err();
            assert!(w.contains(DECODER_ENV) && w.contains("OLD"), "{w}");
        }
        use std::os::unix::ffi::OsStrExt;
        assert!(decoder_choice(Some(OsStr::from_bytes(b"tree\xff"))).is_err());
    }
}
