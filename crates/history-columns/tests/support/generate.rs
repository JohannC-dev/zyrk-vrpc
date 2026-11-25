//! Generated sealed rows and frames for the differential tests of the two
//! sealed-frame decoders (`tests/decoder_fuzz.rs` on stores, `src/flat/fuzz.rs`
//! on frames). Rows follow the fields of `row::ROW_SPEC` (and the market
//! ones), with adversarial variations: null versus absent, wrong types,
//! number spellings of every kind and decimals up to i128 with scale 0-38,
//! elision masks valid or not, signatures in the row and in the sidecar,
//! creates, fee distributions, events, rows of zero or several operations,
//! elements that are not objects. Frames are written by a THP2 writer of
//! its own: dense or sparse objects, keys shuffled or repeated, words
//! inline, base58 or global (a global id possibly missing).
#![allow(dead_code)]
use std::collections::HashMap;
use token_history::{
    packed2::{MAGIC, uint},
    serve::ops::{SOL_MINT, USDC_MINT},
};

pub const HOUR_MS: i64 = 3_600_000;

/// Deterministic xorshift.
#[derive(Clone)]
pub struct Rng(pub u64);
impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    /// True `percent`% of the time.
    pub fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
    pub fn pick<T: Clone>(&mut self, v: &[T]) -> T {
        v[self.below(v.len() as u64) as usize].clone()
    }
    pub fn shuffle<T>(&mut self, v: &mut [T]) {
        for i in (1..v.len()).rev() {
            v.swap(i, self.below(i as u64 + 1) as usize);
        }
    }
}

/// A generated value. Objects keep their entries in order, repeated keys
/// included; numbers are stored as a plain decimal (`Dec`) or as their text
/// (`Lit`, any text).
#[derive(Clone, Debug, PartialEq)]
pub enum G {
    Null,
    Bool(bool),
    Dec(i128, u8),
    Lit(String),
    Str(String),
    Arr(Vec<G>),
    Obj(Vec<(String, G)>),
}
impl G {
    pub fn str(s: &str) -> G {
        G::Str(s.into())
    }
    pub fn int(n: i128) -> G {
        G::Dec(n, 0)
    }
    /// The first value of key `k`.
    pub fn get(&self, k: &str) -> Option<&G> {
        match self {
            G::Obj(e) => e.iter().find(|e| e.0 == k).map(|e| &e.1),
            _ => None,
        }
    }
    pub fn set(&mut self, k: &str, v: G) {
        if let G::Obj(e) = self {
            match e.iter_mut().find(|e| e.0 == k) {
                Some(e) => e.1 = v,
                None => e.push((k.into(), v)),
            }
        }
    }
    pub fn remove(&mut self, k: &str) -> Option<G> {
        let G::Obj(e) = self else { return None };
        let i = e.iter().position(|e| e.0 == k)?;
        Some(e.remove(i).1)
    }
    pub fn as_str(&self) -> Option<&str> {
        match self {
            G::Str(s) => Some(s),
            _ => None,
        }
    }
}

/// 32 bytes, base58: an address (`kind` keeps the families apart).
pub fn address(kind: u8, i: u64) -> String {
    let mut k = [0u8; 32];
    k[0] = kind.max(1);
    k[1..9].copy_from_slice(&i.to_le_bytes());
    for (j, b) in k.iter_mut().enumerate().skip(9) {
        *b = (i as u8)
            .wrapping_mul(31)
            .wrapping_add((j as u8).wrapping_mul(7))
            .wrapping_add(kind);
    }
    bs58::encode(k).into_string()
}
/// 64 bytes, base58: a signature.
pub fn signature_bytes(i: u64) -> [u8; 64] {
    let mut s = [0u8; 64];
    for (j, b) in s.iter_mut().enumerate() {
        *b = (i.wrapping_mul(0x9e37_79b9).wrapping_add(j as u64 * 13) >> 3) as u8 | 1;
    }
    s
}
pub fn signature(i: u64) -> String {
    bs58::encode(signature_bytes(i)).into_string()
}

/// The addresses of one generated store.
pub struct World {
    /// Stored hours (hours since the epoch), first one first.
    pub hour: i64,
    /// Mints the reads ask for.
    pub mints: Vec<String>,
    /// Wallets the reads ask for: the first trades in most rows (a copy in
    /// `wallets.t2`).
    pub wallets: Vec<String>,
    /// Pools, quote mints, recipients, routers: addresses never asked for.
    pub others: Vec<String>,
    /// A wallet the store does not know (absent from `keys`).
    pub stranger: String,
}
impl World {
    pub fn new(g: &mut Rng, hour: i64) -> World {
        let seed = g.next() % 1_000_000;
        World {
            hour,
            mints: (0..3).map(|i| address(10, seed + i)).collect(),
            wallets: (0..5).map(|i| address(20, seed + i)).collect(),
            others: (0..8).map(|i| address(30, seed + i)).collect(),
            stranger: address(40, seed),
        }
    }
    /// Every address the store's `keys` holds.
    pub fn known(&self) -> Vec<String> {
        let mut v = self.mints.clone();
        v.extend(self.wallets.iter().cloned());
        v.extend(self.others.iter().cloned());
        v.push(SOL_MINT.into());
        v.push(USDC_MINT.into());
        v
    }
    fn wallet(&self, g: &mut Rng) -> String {
        if g.chance(45) {
            self.wallets[0].clone()
        } else if g.chance(85) {
            g.pick(&self.wallets)
        } else {
            g.pick(&self.others)
        }
    }
}

// ---- Values ----------------------------------------------------------------

/// Texts a number may be stored as (`Lit`): spellings of every kind,
/// including some no JSON writer emits.
const LITERALS: &[&str] = &[
    "1e3",
    "2.5E-3",
    "1E+2",
    "1e400",
    "-1e-400",
    "6.501723931820178e-8",
    "1.50",
    "-0",
    "-0.0",
    "0.000",
    "5",
    "-5",
    "18446744073709551615",
    "18446744073709551616",
    "9223372036854775808",
    "-9223372036854775809",
    "170141183460469231731687303715884105728",
    "123456789012345678901234567890.123456789",
    "0.1234567890123456789012345678901234567",
];
/// Texts no JSON writer emits (the full decode of a frame rejects them).
const NOT_JSON: &[&str] = &[
    "", " 5", "+5", "5.", ".5", "1_000", "NaN", "inf", "0x10", "abc",
];

thread_local! {
    /// Values a reader may reject (extreme decimals, bad masks, rows that
    /// are not objects, repeated keys) on: see [`Knobs::noisy`].
    static NOISY: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
}
fn noisy() -> bool {
    NOISY.with(|n| n.get())
}
thread_local! {
    static EXTREME: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
fn extreme() -> bool {
    EXTREME.with(|n| n.get())
}
/// The digits of `i128::MIN` at some scale.
fn extreme_literal(g: &mut Rng) -> String {
    let d = "170141183460469231731687303715884105728";
    match g.below(39) as usize {
        0 => format!("-{d}"),
        s => format!("-{}.{}", &d[..d.len() - s], &d[d.len() - s..]),
    }
}

/// A number: realistic mostly, then large, extreme, or a literal.
pub fn number(g: &mut Rng) -> G {
    match g.below(20) {
        0..=10 => G::Dec(g.below(10_000_000_000) as i128 - 1_000, g.below(13) as u8),
        11 | 12 => {
            // Up to i128 (2^124 when clean: no delta overflows), any scale.
            let n = (g.next() as i128) << g.below(if noisy() { 64 } else { 60 }) | g.next() as i128;
            G::Dec(if g.chance(30) { -n } else { n }, g.below(39) as u8)
        }
        13 if !noisy() => G::Dec(
            g.pick(&[
                i64::MIN as i128,
                i64::MAX as i128,
                u64::MAX as i128 + 1,
                0,
                -1,
            ]),
            g.pick(&[0u8, 0, 6, 9, 18, 19, 22, 23, 30, 31, 38]),
        ),
        13 => G::Dec(
            g.pick(&[
                i128::MIN,
                i128::MAX,
                i128::MIN + 1,
                i128::MAX / 2 + 1,
                i64::MIN as i128,
                i64::MAX as i128,
                i64::MAX as i128 + 1,
                u64::MAX as i128,
                u64::MAX as i128 + 1,
                0,
                1,
                -1,
            ]),
            g.pick(&[0u8, 0, 1, 6, 9, 18, 19, 22, 23, 30, 31, 38]),
        ),
        14 if noisy() => G::Lit(g.pick(NOT_JSON).into()),
        14 | 15 => G::Lit(g.pick(LITERALS).into()),
        16 => G::Str(g.pick(&["7.5", "0", "-1", "abc", "1e3", ""]).into()),
        17 => G::Null,
        18 => G::Dec(g.below(1 << 40) as i128, 31 + g.below(8) as u8),
        _ => G::Dec(0, g.below(39) as u8),
    }
}

/// An amount: digits at a token's or SOL's decimals mostly.
pub fn amount(g: &mut Rng) -> G {
    match g.below(if noisy() { 10 } else { 30 }) {
        0 => G::Dec(g.below(1_000_000_000_000) as i128, g.pick(&[9u8, 12])),
        1..=3 => number(g),
        // Raw units within i64 at up to 9 decimals.
        _ => G::Dec(g.below(1_000_000_000) as i128, g.pick(&[0u8, 2, 3, 6, 6])),
    }
}

/// An integer field (`timestamp`, `block`, lines): `typical` mostly, then
/// other spellings of it, other kinds, extremes.
pub fn int(g: &mut Rng, typical: i128) -> G {
    match g.below(if noisy() { 40 } else { 160 }) {
        0 => G::Dec(typical * 10, 1),
        1 => G::Lit(typical.to_string()),
        2 => G::Lit(format!("{typical}e0")),
        3 => G::Str(typical.to_string()),
        4 => G::Null,
        5 => G::Bool(true),
        6 => G::Dec(-typical, 0),
        7 => G::Dec(
            g.pick(&[
                i64::MIN as i128,
                i64::MAX as i128,
                i64::MAX as i128 + 1,
                u64::MAX as i128,
                u64::MAX as i128 + 1,
                if noisy() { i128::MAX } else { 1 << 100 },
            ]),
            0,
        ),
        8 => G::Arr(vec![G::int(typical)]),
        _ => G::int(typical),
    }
}

/// Any value, small.
fn anything(g: &mut Rng, depth: u32) -> G {
    match g.below(if depth > 2 { 5 } else { 7 }) {
        0 => G::Null,
        1 => G::Bool(g.chance(50)),
        2 => number(g),
        3 => G::Str(g.pick(&["buy", "sell", "x", "", "pump"]).into()),
        4 => G::Str(address(50, g.below(4))),
        5 => G::Arr((0..g.below(3)).map(|_| anything(g, depth + 1)).collect()),
        _ => G::Obj(
            (0..g.below(3))
                .map(|_| (format!("k{}", g.below(3)), anything(g, depth + 1)))
                .collect(),
        ),
    }
}

/// `key` set to `v` most of the time; absent, null or anything else
/// otherwise (`odd`% of the time).
fn field(
    g: &mut Rng,
    o: &mut Vec<(String, G)>,
    key: &str,
    odd: u64,
    v: impl FnOnce(&mut Rng) -> G,
) {
    if !g.chance(if noisy() { odd } else { odd / 3 }) {
        let v = v(g);
        o.push((key.into(), v));
        return;
    }
    match g.below(3) {
        0 => {}
        1 => o.push((key.into(), G::Null)),
        _ => {
            let v = anything(g, 1);
            o.push((key.into(), v));
        }
    }
}

const EVENTS: &[&str] = &["add", "remove", "changeLiquidity", "migrate", "createPool"];

/// Extreme timestamps (beyond any hour): the debug overflows of the old path.
pub const EXTREME_TS: &[i128] = &[
    i64::MIN as i128,
    i64::MIN as i128 + 1,
    i64::MAX as i128,
    i64::MAX as i128 - 3_600_000,
];

/// What a generated store may hold.
#[derive(Clone, Copy, Default)]
pub struct Knobs {
    /// Extreme timestamps (and `i128::MIN` prices) on plain trade rows:
    /// the old path panics in debug builds on some.
    pub extreme: bool,
    /// Values a reader may reject now and then: extreme decimals (delta
    /// overflows), invalid elision masks, rows that are not objects,
    /// repeated keys. Without, rows only differ in what they read as.
    pub noisy: bool,
}

/// One provider row as stored (`history::reduce` applied: elided fields
/// and masks; the signature handled by [`sidecar`]).
pub fn row(g: &mut Rng, w: &World, hour: i64, knobs: Knobs) -> G {
    let mut o: Vec<(String, G)> = Vec::new();
    let action = match g.below(40) {
        0..=27 => g.pick(&["buy", "sell"]).to_string(),
        28 | 29 => "create".into(),
        30..=32 => "distributeFees".into(),
        33..=35 => g.pick(EVENTS).to_string(),
        36 => g.pick(&["weird", "", "BUY"]).to_string(),
        _ => String::new(),
    };
    let plain = matches!(action.as_str(), "buy" | "sell");
    field(g, &mut o, "mint", 8, |g| match g.below(20) {
        0 => G::str(""),
        1 => G::Str(g.pick(&w.others)),
        _ => G::Str(g.pick(&w.mints)),
    });
    field(g, &mut o, "pool", 8, |g| {
        G::str(g.pick(&[
            "pump-amm", "pump-amm", "pump-amm", "pump", "pump", "pump", "raydium",
        ]))
    });
    field(g, &mut o, "poolId", 20, |g| G::Str(g.pick(&w.others)));
    field(g, &mut o, "quoteMint", 8, |g| match g.below(10) {
        0..=5 => G::str(SOL_MINT),
        6 | 7 => G::str(USDC_MINT),
        _ => G::Str(g.pick(&w.others)),
    });
    let in_hour = hour * HOUR_MS + g.below(HOUR_MS as u64) as i64;
    let ts = match g.below(30) {
        0 => in_hour - HOUR_MS / 2,
        1 => in_hour + HOUR_MS,
        _ => in_hour,
    };
    if knobs.extreme && plain && g.chance(15) {
        o.push(("timestamp".into(), G::int(g.pick(EXTREME_TS))));
    } else {
        field(g, &mut o, "timestamp", 6, |g| int(g, ts.into()));
    }
    field(g, &mut o, "block", 6, |g| {
        let block = 400_000_000 + g.below(1000) as i128;
        int(g, block)
    });
    let line = g.below(5000) as i128;
    match g.below(if noisy() { 20 } else { 50 }) {
        0 => {}
        1 => o.push(("_archiveLine".into(), G::Null)),
        2 | 3 => {
            o.push(("_archiveLine".into(), G::Null));
            o.push(("_liveLine".into(), int(g, line + 7)));
        }
        4 => o.push(("_liveLine".into(), int(g, line + 7))),
        5 => {
            o.push(("_archiveLine".into(), int(g, line)));
            o.push(("_liveLine".into(), int(g, line + 9)));
        }
        6 => o.push(("_archiveLine".into(), int(g, -line - 1))),
        _ => o.push(("_archiveLine".into(), int(g, line))),
    }
    match g.below(10) {
        0..=3 => {}
        4..=6 => o.push(("_receivedMs".into(), G::int(ts as i128 + 250))),
        7 => o.push(("_receivedMs".into(), G::int(-(g.below(1000) as i128) - 1))),
        _ => {
            let v = int(g, ts as i128 + 3);
            o.push(("_receivedMs".into(), v));
        }
    }
    field(g, &mut o, "decimals", 8, |g| match g.below(20) {
        0 => G::int(9),
        1 => G::int(g.pick(&[0, 255, 256, 300, -1])),
        _ => G::int(6),
    });
    match g.below(20) {
        0..=10 => {}
        11 | 12 => o.push(("quoteDecimals".into(), G::int(9))),
        13 => o.push(("quoteDecimals".into(), G::int(6))),
        14 | 15 => o.push((
            "quoteDecimals".into(),
            G::int(g.pick(&[256, 300, 1000, 65_536, u64::MAX as i128])),
        )),
        16 => o.push((
            "quoteDecimals".into(),
            G::int(g.below(if noisy() { 256 } else { 13 }) as i128),
        )),
        17 => o.push(("quoteDecimals".into(), G::Null)),
        _ => o.push(("quoteDecimals".into(), int(g, 9))),
    }
    if !action.is_empty() {
        o.push(("action".into(), G::Str(action.clone())));
    } else if g.chance(50) {
        o.push(("action".into(), anything(g, 1)));
    }
    if action == "create" || g.chance(5) {
        field(g, &mut o, "initialBuy", 20, amount);
    }
    // The old copy of a `changeLiquidity` row (`ops::liquidity_twin`).
    if matches!(action.as_str(), "add" | "remove") && g.chance(2) || g.chance(60) {
        let m = "'add' and 'remove' events will be turned off on December 1, 2026.";
        field(g, &mut o, "serviceMessage", 10, |_| G::str(m));
    }
    field(g, &mut o, "txSigner", 12, |g| G::Str(w.wallet(g)));
    field(g, &mut o, "quoteAmount", 15, amount);
    field(g, &mut o, "tokenAmount", 15, amount);
    let price = |g: &mut Rng| match g.below(20) {
        0 => G::int(0),
        1 => G::Dec(0, 9),
        // `i128::MIN` digits, any scale: as a literal (a decimal there
        // would overflow the column's delta chain).
        2 if knobs.extreme && plain => G::Lit(extreme_literal(g)),
        3 => G::Dec(-15, 1),
        _ => G::Dec(g.below(1 << 60) as i128, 4 + g.below(24) as u8),
    };
    for k in ["priceSol", "priceUsd", "quotePriceUsd", "price"] {
        field(g, &mut o, k, 25, price);
    }
    if g.chance(30) {
        // The same value as `priceSol`.
        if let Some(p) = o.iter().find(|e| e.0 == "priceSol").map(|e| e.1.clone()) {
            o.retain(|e| e.0 != "price");
            o.push(("price".into(), p));
        }
    }
    match g.below(10) {
        0..=5 => o.push(("signature".into(), G::Str(signature(g.next())))),
        6 => o.push(("signature".into(), G::str("not-base58-0OIl"))),
        7 => o.push(("signature".into(), G::Null)),
        _ => {}
    }
    let mut r = G::Obj(o);
    match g.below(20) {
        0 => {}
        1 => r.set("breakdown", anything(g, 1)),
        2 => r.set("breakdown", G::Obj(vec![("action".into(), G::str("buy"))])),
        _ => {
            let n = g.pick(&[0usize, 1, 1, 1, 1, 2, 2, 3, 4]);
            let ops = (0..n).map(|_| op(g, w, &r)).collect();
            r.set("breakdown", G::Arr(ops));
        }
    }
    if action == "create" && g.chance(40) {
        r.remove("breakdown");
    }
    market(g, w, &mut r, &action);
    if g.chance(8) {
        r.set("other", anything(g, 1));
    }
    if g.chance(2) {
        // Many keys of its own: a sparse root when several rows do.
        for k in 0..30 {
            r.set(&format!("w{}_{k}", g.below(1000)), G::int(k));
        }
    }
    let G::Obj(e) = &mut r else { unreachable!() };
    if g.chance(50) {
        g.shuffle(e);
    }
    r
}

/// One element of `breakdown`: an operation object (elided as
/// `history::reduce` does, or with a mask that is not valid), or another
/// value.
fn op(g: &mut Rng, w: &World, row: &G) -> G {
    if g.chance(12) {
        return anything(g, 2);
    }
    let mut o = G::Obj(Vec::new());
    let mut action = || match g.below(12) {
        0 => G::str(g.pick(&["add", "remove", "changeLiquidity", "create", "weird"])),
        1 => anything(g, 3),
        _ => G::str(g.pick(&["buy", "sell"])),
    };
    let a = action();
    o.set("action", a);
    if !g.chance(8) {
        o.set("trader", G::Str(w.wallet(g)));
    }
    if !g.chance(8) {
        o.set("tokenAmount", amount(g));
    }
    if !g.chance(8) {
        o.set("quoteAmount", amount(g));
    }
    // Signed changes (`changeLiquidity`), on any operation now and then.
    for k in ["tokenChange", "quoteChange"] {
        if o.get("action") == Some(&G::str("changeLiquidity")) || g.chance(30) {
            let v = match amount(g) {
                G::Dec(n, s) if g.chance(2) => G::Dec(-n, s),
                v => v,
            };
            o.set(k, v);
        }
    }
    if g.chance(5) {
        o.set("other", anything(g, 3));
    }
    // Fields equal to the row's: elided (`history::reduce`).
    let parents = [
        ("trader", "txSigner", 1u64),
        ("action", "action", 2),
        ("quoteAmount", "quoteAmount", 4),
        ("tokenAmount", "tokenAmount", 8),
    ];
    if g.chance(50) {
        for (f, p, _) in parents {
            if g.chance(50)
                && let Some(v) = row.get(p)
            {
                o.set(f, v.clone());
            }
        }
        let mut mask = 0u64;
        for (f, p, bit) in parents {
            if o.get(f).is_some() && o.get(f) == row.get(p) {
                o.remove(f);
                mask |= bit;
            }
        }
        if mask != 0 {
            o.set("~", G::int(mask.into()));
        }
    }
    if g.chance(if noisy() { 6 } else { 0 }) {
        // Masks a reader must reject or read as the old path does.
        let bad = match g.below(8) {
            0 => G::int(0),
            1 => G::int(16),
            2 => G::str("3"),
            3 => G::Dec(15, 1),
            4 => G::Null,
            5 => G::Lit("3".into()),
            // A bit whose field is still there, or whose parent is absent.
            _ => G::int(g.pick(&[1, 2, 4, 8, 15]).into()),
        };
        o.set("~", bad);
    }
    o
}

/// The market fields (`with_market`), fee distributions' `recipients`.
fn market(g: &mut Rng, w: &World, r: &mut G, action: &str) {
    if !g.chance(60) {
        return;
    }
    for k in [
        "tokensInPool",
        "quoteInPool",
        "vTokensInBondingCurve",
        "vQuoteInBondingCurve",
    ] {
        if g.chance(60) {
            let v = if g.chance(10) { G::Null } else { amount(g) };
            r.set(k, v);
        }
    }
    // Inverted pools: `virtualTokensInPool` without `virtualQuoteInPool`,
    // which may also be null (not absent).
    if g.chance(50) {
        let v = if g.chance(40) { G::int(0) } else { amount(g) };
        r.set("virtualTokensInPool", v);
    }
    match g.below(3) {
        0 => {}
        1 => r.set("virtualQuoteInPool", G::Null),
        _ => r.set("virtualQuoteInPool", amount(g)),
    }
    for k in ["poolFeeRate", "solRouteFeeRate", "holderRewardsRate"] {
        if g.chance(60) {
            let v = match g.below(6) {
                0 if extreme() => G::Lit(extreme_literal(g)),
                0 => G::str("x"),
                1 => G::Lit("1e-3".into()),
                2 => number(g),
                _ => G::Dec(g.below(200) as i128, 4),
            };
            r.set(k, v);
        }
    }
    match g.below(5) {
        0 => {}
        1 => r.set("creatorFeeAddress", G::Null),
        2 => r.set("creatorFeeAddress", anything(g, 2)),
        _ => r.set("creatorFeeAddress", G::Str(w.wallet(g))),
    }
    for k in ["cashbackEnabled", "mayhemMode"] {
        match g.below(4) {
            0 => {}
            1 => r.set(k, anything(g, 2)),
            _ => r.set(k, G::Bool(g.chance(50))),
        }
    }
    if g.chance(60) {
        let v = if g.chance(70) {
            G::Dec(g.below(100_000) as i128, 9)
        } else {
            number(g)
        };
        r.set("priorityFee", v);
    }
    if action == "distributeFees" || g.chance(5) {
        r.set(
            "type",
            G::str(g.pick(&["holders", "shareholders", "creator", "social", "other"])),
        );
        r.set(
            "feeMint",
            match g.below(4) {
                0 => G::str("sol"),
                1 => G::str("11111111111111111111111111111111"),
                2 => G::Str(g.pick(&w.mints)),
                _ => G::str(SOL_MINT),
            },
        );
        let recipients = match g.below(10) {
            0 => anything(g, 1),
            _ => G::Obj(
                (0..g.below(5))
                    .map(|_| {
                        let v = match g.below(5) {
                            0 => anything(g, 3),
                            1 => G::Obj(vec![("share".into(), G::str("100%"))]),
                            _ => G::Obj(vec![
                                ("amount".into(), amount(g)),
                                ("share".into(), G::str("1")),
                            ]),
                        };
                        (g.pick(&w.wallets), v)
                    })
                    .collect(),
            ),
        };
        r.set("recipients", recipients);
    }
}

/// The stored signature of a row (`sigs.bin`, 64 bytes): the row's own,
/// then removed from the row (`history::reduce`), or none (zeros), or
/// bytes beside a signature kept in the row (a duplicate).
pub fn sidecar(g: &mut Rng, r: &mut G) -> [u8; 64] {
    let own = r
        .get("signature")
        .and_then(G::as_str)
        .and_then(|s| bs58::decode(s).into_vec().ok())
        .filter(|b| b.len() == 64);
    match own {
        Some(b) if g.chance(75) => {
            r.remove("signature");
            b.try_into().unwrap()
        }
        _ if g.chance(10) => signature_bytes(g.next()),
        _ => [0; 64],
    }
}

// ---- Frames ----------------------------------------------------------------

/// How the frame stores a dictionary word.
#[derive(Clone, Copy)]
enum Word {
    Text,
    Base58(usize),
    External(u32),
}

/// Writes THP2 frames of [`G`] rows.
pub struct Writer<'a> {
    pub g: &'a mut Rng,
    /// Global ids of the store (`keys`).
    pub global: &'a HashMap<String, u32>,
    /// A global id the store does not hold, used for a word now and then.
    pub missing: Option<u32>,
    words: Vec<String>,
    ids: HashMap<String, usize>,
}

impl<'a> Writer<'a> {
    pub fn new(g: &'a mut Rng, global: &'a HashMap<String, u32>, missing: Option<u32>) -> Self {
        Writer {
            g,
            global,
            missing,
            words: Vec::new(),
            ids: HashMap::new(),
        }
    }

    fn id(&mut self, s: &str) -> usize {
        if let Some(&i) = self.ids.get(s) {
            return i;
        }
        self.words.push(s.into());
        self.ids.insert(s.into(), self.words.len() - 1);
        self.words.len() - 1
    }

    /// The frame of `rows`.
    pub fn frame(mut self, rows: &[G]) -> Vec<u8> {
        let mut body = Vec::new();
        let values: Vec<Option<&G>> = rows.iter().map(Some).collect();
        self.column(&mut body, &values);
        let mut out = MAGIC.to_vec();
        uint(&mut out, rows.len() as u128);
        uint(&mut out, self.words.len() as u128);
        for s in std::mem::take(&mut self.words) {
            match self.store(&s) {
                Word::Text => {
                    out.push(0);
                    uint(&mut out, s.len() as u128);
                    out.extend(s.as_bytes());
                }
                Word::Base58(n) => {
                    out.push(n as u8);
                    out.extend(bs58::decode(&s).into_vec().unwrap());
                }
                Word::External(id) => {
                    out.push(1);
                    uint(&mut out, id.into());
                }
            }
        }
        out.extend(body);
        out
    }

    fn store(&mut self, s: &str) -> Word {
        let raw = bs58::decode(s)
            .into_vec()
            .ok()
            .filter(|v| (v.len() == 32 || v.len() == 64) && bs58::encode(v).into_string() == s);
        let Some(raw) = raw else {
            return Word::Text;
        };
        if raw.len() == 64 {
            return if self.g.chance(85) {
                Word::Base58(64)
            } else {
                Word::Text
            };
        }
        if let Some(m) = self.missing
            && self.g.chance(2)
        {
            return Word::External(m);
        }
        match self.global.get(s) {
            Some(&id) if self.g.chance(75) => Word::External(id),
            _ if self.g.chance(92) => Word::Base58(32),
            _ => Word::Text,
        }
    }

    fn column(&mut self, out: &mut Vec<u8>, values: &[Option<&G>]) {
        let kind = |v: Option<&G>| match v {
            None => 0u8,
            Some(G::Null) => 1,
            Some(G::Bool(_)) => 2,
            Some(G::Dec(..) | G::Lit(_)) => 3,
            Some(G::Str(_)) => 4,
            Some(G::Arr(_)) => 5,
            Some(G::Obj(_)) => 6,
        };
        out.extend(values.iter().map(|v| kind(*v)));
        for tag in 2..=6u8 {
            let group: Vec<&G> = values
                .iter()
                .filter(|v| kind(**v) == tag)
                .filter_map(|v| *v)
                .collect();
            if group.is_empty() {
                continue;
            }
            match tag {
                2 => out.extend(group.iter().map(|v| u8::from(matches!(v, G::Bool(true))))),
                3 => {
                    out.extend(group.iter().map(|v| u8::from(matches!(v, G::Lit(_)))));
                    for v in &group {
                        if let G::Dec(_, s) = v {
                            uint(out, (*s).into());
                        }
                    }
                    let mut previous = 0i128;
                    for v in &group {
                        if let G::Dec(n, _) = v {
                            let d = n.wrapping_sub(previous);
                            uint(out, ((d << 1) ^ (d >> 127)) as u128);
                            previous = *n;
                        }
                    }
                    for v in &group {
                        if let G::Lit(s) = v {
                            uint(out, s.len() as u128);
                            out.extend(s.as_bytes());
                        }
                    }
                }
                4 => {
                    for v in &group {
                        let G::Str(s) = v else { unreachable!() };
                        let id = self.id(s);
                        uint(out, id as u128);
                    }
                }
                5 => {
                    let mut inner = Vec::new();
                    for v in &group {
                        let G::Arr(a) = v else { unreachable!() };
                        uint(out, a.len() as u128);
                        inner.extend(a.iter().map(Some));
                    }
                    self.column(out, &inner);
                }
                _ => self.objects(out, &group),
            }
        }
    }

    /// A tag-6 group: sparse (keys through the dictionary) when objects
    /// share few keys, as `packed2::encode` decides, or now and then the
    /// other way; dense keys in first-seen order, shuffled or repeated now
    /// and then.
    fn objects(&mut self, out: &mut Vec<u8>, group: &[&G]) {
        let entries = |v: &G| match v {
            G::Obj(e) => e.clone(),
            _ => unreachable!(),
        };
        let mut keys: Vec<String> = Vec::new();
        let mut total = 0;
        for v in group {
            for (k, _) in entries(v) {
                total += 1;
                if !keys.contains(&k) {
                    keys.push(k);
                }
            }
        }
        let sparse = keys.len() * group.len() > total * 4;
        if sparse != self.g.chance(4) {
            out.push(1);
            for v in group {
                uint(out, entries(v).len() as u128);
            }
            let mut values = Vec::new();
            for v in group {
                for (k, _) in entries(v) {
                    let id = self.id(&k);
                    uint(out, id as u128);
                }
                let G::Obj(e) = v else { unreachable!() };
                values.extend(e.iter().map(|e| Some(&e.1)));
            }
            self.column(out, &values);
            return;
        }
        out.push(0);
        if self.g.chance(30) {
            self.g.shuffle(&mut keys);
        }
        if !keys.is_empty() && noisy() && self.g.chance(1) {
            let k = self.g.pick(&keys);
            keys.push(k);
        }
        uint(out, keys.len() as u128);
        for k in &keys {
            uint(out, k.len() as u128);
            out.extend(k.as_bytes());
            let field: Vec<Option<&G>> = group.iter().map(|v| v.get(k)).collect();
            self.column(out, &field);
        }
    }
}

/// A byte-level corruption of `raw`: a byte changed, inserted, removed, or
/// the frame cut.
pub fn corrupt(g: &mut Rng, raw: &mut Vec<u8>) {
    let i = g.below(raw.len() as u64) as usize;
    match g.below(4) {
        0 => raw[i] = g.next() as u8,
        1 => raw.insert(i, g.next() as u8),
        2 => {
            raw.remove(i);
        }
        _ => raw.truncate(i),
    }
}

/// The rows of one block: generated rows, now and then a value that is
/// not an object.
pub fn rows(g: &mut Rng, w: &World, hour: i64, n: usize, knobs: Knobs) -> Vec<G> {
    NOISY.with(|v| v.set(knobs.noisy));
    EXTREME.with(|v| v.set(knobs.extreme));
    let rows = (0..n)
        .map(|_| {
            if knobs.noisy && g.chance(1) {
                anything(g, 1)
            } else {
                row(g, w, hour, knobs)
            }
        })
        .collect();
    NOISY.with(|v| v.set(true));
    EXTREME.with(|v| v.set(false));
    rows
}

/// Whether `key` trades in `r` (`Row::trades_of`): a create it signed, or
/// a buy or sell of its own (the trader elided, the row's signer).
pub fn trades(r: &G, key: &str) -> bool {
    let signer = r.get("txSigner");
    if r.get("action").and_then(G::as_str) == Some("create")
        && signer.and_then(G::as_str) == Some(key)
    {
        return true;
    }
    let Some(G::Arr(ops)) = r.get("breakdown") else {
        return false;
    };
    ops.iter().any(|op| {
        let mask = match op.get("~") {
            Some(G::Dec(m, 0)) => *m,
            _ => 0,
        };
        let pick = |f: &str, p: &str, bit: i128| {
            if mask & bit != 0 { r.get(p) } else { op.get(f) }
        };
        pick("trader", "txSigner", 1).and_then(G::as_str) == Some(key)
            && matches!(
                pick("action", "action", 2).and_then(G::as_str),
                Some("buy" | "sell")
            )
    })
}
