//! Plans compiled for the hours they run over: filters, keys and measures
//! evaluated on the trades of a piece, accumulated per hour (ids of the
//! hour's dictionary), merged hour after hour into a call's groups (ids of
//! the call's dictionary), then finished: `quote: "auto"`, ratios,
//! `having`, `top`, order, limit, columns.
//!
//! Exact where it can be: integer sums on raw amounts (128 bits, an error
//! beyond 64 at the end), first/last by trade order `(hour, line, op)`,
//! distinct counts by address. Float sums add a group's trades of an hour in
//! the order of its pieces, then the hours in increasing order: the same
//! bits whatever the threads, within rounding of a loop over the trades.
use super::hour::{FxMap, FxSet, Key, Keys, NONE, ORDER_UNKNOWN, Piece, Seq, seq};
use crate::flat::decimal_f64;
use anyhow::{Result, bail};
use funrun_proto::compute::{
    self as pc, Agg, Cmp, Column, Field, Filter, GroupKey, Kind, Lit, Measure, OrderBy, Plan,
    Quote, Subject, Window,
};
use std::cmp::Ordering;
use std::sync::Arc;

/// Parts of a group key: up to four keys, then the quote (`quote: "auto"`).
pub(crate) type GK = [u64; 5];
const QUOTE_PART: usize = 4;

/// A creation's order: file hour, provider line, operation (the first
/// `create` event a read meets).
#[inline]
fn creation_order(hour: i64, line: u32, op: u16) -> u128 {
    ((hour as u64 as u128) << 64) | ((line as u128) << 16) | op as u128
}

/// What a measure answers, finished.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Val {
    Count(u64),
    Int(Option<u128>),
    F(f64),
}
impl Val {
    pub fn as_f64(self) -> f64 {
        self.f64()
    }
    fn f64(self) -> f64 {
        match self {
            Val::Count(n) => n as f64,
            Val::Int(Some(n)) => n as f64,
            Val::Int(None) => f64::NAN,
            Val::F(f) => f,
        }
    }
}

/// `v` compared with `f`, exactly; `None` when `f` is NaN.
fn cmp_int_f64(v: u128, f: f64) -> Option<Ordering> {
    if f.is_nan() {
        return None;
    }
    if f < 0.0 {
        return Some(Ordering::Greater);
    }
    if f >= 3.402_823_669_209_385e38 {
        return Some(Ordering::Less);
    }
    let fl = f.floor();
    Some(match v.cmp(&(fl as u128)) {
        Ordering::Equal if f > fl => Ordering::Less,
        o => o,
    })
}

fn holds(o: Option<Ordering>, c: Cmp) -> bool {
    let Some(o) = o else { return false };
    match c {
        Cmp::Eq => o == Ordering::Equal,
        Cmp::Ne => o != Ordering::Equal,
        Cmp::Gt => o == Ordering::Greater,
        Cmp::Gte => o != Ordering::Less,
        Cmp::Lt => o == Ordering::Less,
        Cmp::Lte => o != Ordering::Greater,
    }
}

/// A value compared with a literal of a filter.
fn val_cmp(v: Val, lit: &Lit) -> Option<Ordering> {
    match (v, lit) {
        (Val::Count(n), Lit::Int(i)) => Some((n as u128).cmp(i)),
        (Val::Count(n), Lit::Num(f)) => cmp_int_f64(n as u128, *f),
        (Val::Int(Some(n)), Lit::Int(i)) => Some(n.cmp(i)),
        (Val::Int(Some(n)), Lit::Num(f)) => cmp_int_f64(n, *f),
        (Val::Int(None), _) => None,
        (Val::F(x), Lit::Num(f)) => x.partial_cmp(f),
        (Val::F(x), Lit::Int(i)) => x.partial_cmp(&(*i as f64)),
        _ => None,
    }
}

// ---- trade filters ---------------------------------------------------------------

/// A compiled trade filter. A comparison with an unknown value (a trade
/// without trader, a token whose creation is unknown, a token without a
/// stage value) is false, `ne` and `notIn` included; `not` negates.
#[derive(Clone, Debug)]
enum CF {
    And(Vec<CF>),
    Or(Vec<CF>),
    Not(Box<CF>),
    /// Side or protocol in a set of codes (bit mask).
    Code(Field, u8),
    /// An address in a set (`negate`: not in it); memo slot per hour.
    Addr(Field, Arc<FxSet<Key>>, bool, usize),
    Num(Field, Cmp, f64),
    Int(Field, Cmp, u128),
    IntF(Field, Cmp, f64),
    NumIn(Field, Arc<Vec<f64>>, bool),
    IntIn(Field, Arc<FxSet<u128>>, bool),
    /// `isCreator` is this.
    Creator(bool),
    Stage(usize, usize, Cmp, Lit),
    StageIn(usize, usize, Arc<Vec<Lit>>, bool),
    /// Bits of `marketFlags` or `orderFlags`.
    Bits(Field, pc::Bits, u64),
}

struct Compile<'a> {
    memos: &'a mut usize,
}

fn code_of(l: &Lit) -> u8 {
    match l {
        Lit::Code(c) => 1 << c,
        _ => 0,
    }
}

impl Compile<'_> {
    fn filter(&mut self, f: &Filter) -> CF {
        match f {
            Filter::And(v) => CF::And(v.iter().map(|f| self.filter(f)).collect()),
            Filter::Or(v) => CF::Or(v.iter().map(|f| self.filter(f)).collect()),
            Filter::Not(f) => CF::Not(Box::new(self.filter(f))),
            Filter::Cmp(Subject::Trade(field), cmp, lit) => self.cmp(*field, *cmp, lit),
            Filter::In(Subject::Trade(field), lits, negate) => self.in_(*field, lits, *negate),
            Filter::Bits(field, op, mask) => CF::Bits(*field, *op, *mask),
            // `having` subjects never reach a trade filter (parse checks).
            Filter::Cmp(..) | Filter::In(..) => CF::And(Vec::new()),
        }
    }
    fn cmp(&mut self, field: Field, cmp: Cmp, lit: &Lit) -> CF {
        match field {
            Field::Side | Field::Protocol => {
                let m = code_of(lit);
                CF::Code(field, if cmp == Cmp::Ne { !m & 3 } else { m })
            }
            Field::Token | Field::Trader | Field::QuoteMint => {
                let Lit::Text(t) = lit else { unreachable!() };
                let set: FxSet<Key> = [Key::of(t)].into_iter().collect();
                *self.memos += 1;
                CF::Addr(field, Arc::new(set), cmp == Cmp::Ne, *self.memos - 1)
            }
            Field::IsCreator => {
                let Lit::Bool(b) = lit else { unreachable!() };
                match cmp {
                    Cmp::Ne => CF::Creator(!b),
                    _ => CF::Creator(*b),
                }
            }
            Field::QuoteRaw
            | Field::TokenRaw
            | Field::MarketFlags
            | Field::OrderFlags
            | Field::SignalFlags => match lit {
                Lit::Int(i) => CF::Int(field, cmp, *i),
                Lit::Num(f) => CF::IntF(field, cmp, *f),
                _ => unreachable!(),
            },
            Field::Stage(s, m) => CF::Stage(s, m, cmp, lit.clone()),
            _ => {
                let Lit::Num(f) = lit else { unreachable!() };
                CF::Num(field, cmp, *f)
            }
        }
    }
    fn in_(&mut self, field: Field, lits: &[Lit], negate: bool) -> CF {
        match field {
            Field::Side | Field::Protocol => {
                let m = lits.iter().fold(0u8, |m, l| m | code_of(l));
                CF::Code(field, if negate { !m & 3 } else { m })
            }
            Field::Token | Field::Trader | Field::QuoteMint => {
                let set: FxSet<Key> = lits
                    .iter()
                    .filter_map(|l| match l {
                        Lit::Text(t) => Some(Key::of(t)),
                        _ => None,
                    })
                    .collect();
                *self.memos += 1;
                CF::Addr(field, Arc::new(set), negate, *self.memos - 1)
            }
            Field::IsCreator => {
                let wants: Vec<bool> = lits
                    .iter()
                    .filter_map(|l| match l {
                        Lit::Bool(b) => Some(*b),
                        _ => None,
                    })
                    .collect();
                let (t, f) = (wants.contains(&true), wants.contains(&false));
                match (t != negate, f != negate) {
                    (true, true) => CF::And(Vec::new()),
                    (true, false) => CF::Creator(true),
                    (false, true) => CF::Creator(false),
                    (false, false) => CF::Or(Vec::new()),
                }
            }
            Field::QuoteRaw
            | Field::TokenRaw
            | Field::MarketFlags
            | Field::OrderFlags
            | Field::SignalFlags => {
                // An integer field equals only integer values.
                let set: FxSet<u128> = lits
                    .iter()
                    .filter_map(|l| match l {
                        Lit::Int(i) => Some(*i),
                        Lit::Num(f) if f.fract() == 0.0 && *f >= 0.0 && *f < 3.4e38 => {
                            Some(*f as u128)
                        }
                        _ => None,
                    })
                    .collect();
                CF::IntIn(field, Arc::new(set), negate)
            }
            Field::Stage(s, m) => CF::StageIn(s, m, Arc::new(lits.to_vec()), negate),
            _ => {
                let v: Vec<f64> = lits
                    .iter()
                    .filter_map(|l| match l {
                        Lit::Num(f) => Some(*f),
                        _ => None,
                    })
                    .collect();
                CF::NumIn(field, Arc::new(v), negate)
            }
        }
    }
}

// ---- compiled plans --------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) struct CMeasure {
    pub agg: Agg,
    filter: Option<CF>,
    /// Index of its distinct set among the group's sets.
    set: usize,
    /// Plans with anchors: its window around the anchor.
    pub window: Option<(i64, i64)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum QuoteRule {
    Mint,
    Auto,
    Any,
}

/// One plan (or one stage of a plan), ready to run.
#[derive(Clone, Debug)]
pub(crate) struct CPlan {
    pub range: Window,
    pub created: Option<Window>,
    /// `created`, else the range: where creations are looked for.
    pub creation_window: Window,
    tokens: Option<Arc<FxSet<Key>>>,
    quote: QuoteRule,
    quote_key: Option<Key>,
    filter: Option<CF>,
    keys: Vec<GroupKey>,
    measures: Vec<CMeasure>,
    sets: usize,
    pub needs_creations: bool,
    /// Stages read by this plan's filters: index in the call's stages, in
    /// the plan's stage order.
    pub stages: Vec<usize>,
    memos: usize,
    /// The plan as parsed (finish: having, top, order).
    pub plan: Arc<Plan>,
    /// A stage: its `having`.
    stage_having: Option<Filter>,
    /// The plan has anchors (`anchor.rs`), and their `where`.
    pub anchored: bool,
    anchor_filter: Option<CF>,
}

impl CPlan {
    /// `stage`: compile stage `s` of `plan` instead of the plan itself;
    /// `stage_ids`: the call's indexes of the plan's stages.
    pub fn new(plan: &Arc<Plan>, stage: Option<usize>, stage_ids: Vec<usize>) -> CPlan {
        let mut memos = 0usize;
        let mut c = Compile { memos: &mut memos };
        let (filter, keys, measures, having) = match stage {
            None => (
                plan.filter.as_ref().map(|f| c.filter(f)),
                plan.group_by.clone(),
                plan.measures.clone(),
                None,
            ),
            Some(s) => {
                let st = &plan.stages[s];
                (
                    st.filter.as_ref().map(|f| c.filter(f)),
                    vec![GroupKey::Token],
                    st.measures.clone(),
                    st.having.clone(),
                )
            }
        };
        let mut sets = 0usize;
        let measures = measures
            .iter()
            .map(|m: &Measure| {
                let set = if matches!(m.agg, Agg::CountDistinct(_)) {
                    sets += 1;
                    sets - 1
                } else {
                    usize::MAX
                };
                CMeasure {
                    agg: m.agg,
                    filter: m.filter.as_ref().map(|f| c.filter(f)),
                    set,
                    window: m.window,
                }
            })
            .collect();
        let anchored = stage.is_none() && plan.anchors.is_some();
        let anchor_filter = if anchored {
            plan.anchors
                .as_ref()
                .and_then(|a| a.filter.as_ref())
                .map(|f| c.filter(f))
        } else {
            None
        };
        let (quote, quote_key) = match &plan.quote {
            Quote::Mint(m) => (QuoteRule::Mint, Some(Key::of(m))),
            Quote::Auto => (QuoteRule::Auto, None),
            Quote::Any => (QuoteRule::Any, None),
        };
        CPlan {
            range: plan.range,
            created: plan.created,
            creation_window: plan.creation_window(),
            tokens: plan
                .tokens
                .as_ref()
                .map(|t| Arc::new(t.iter().map(|s| Key::of(s)).collect())),
            quote,
            quote_key,
            filter,
            keys,
            measures,
            sets,
            needs_creations: plan.needs_creations(),
            stages: if stage.is_some() {
                Vec::new()
            } else {
                stage_ids
            },
            memos,
            plan: plan.clone(),
            stage_having: having,
            anchored,
            anchor_filter,
        }
    }

    pub fn measures(&self) -> &[CMeasure] {
        &self.measures
    }
    pub fn keys(&self) -> &[GroupKey] {
        &self.keys
    }

    fn stride(&self) -> usize {
        self.measures.len()
    }
    /// Key parts holding an address (remapped between dictionaries).
    fn address_parts(&self) -> Vec<usize> {
        let mut v: Vec<usize> = self
            .keys
            .iter()
            .enumerate()
            .filter(|(_, k)| matches!(k, GroupKey::Token | GroupKey::Trader | GroupKey::QuoteMint))
            .map(|(i, _)| i)
            .collect();
        if self.quote == QuoteRule::Auto {
            v.push(QUOTE_PART);
        }
        v
    }
}

// ---- creations and stage values --------------------------------------------------

/// A token's creation seen in an hour: its order, time and creator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Creation {
    pub order: u128,
    pub time: i64,
    pub creator: Option<Key>,
}
impl Creation {
    pub fn new(hour: i64, line: u32, time: i64, creator: Option<Key>) -> Creation {
        Creation {
            order: creation_order(hour, line, funrun_proto::columns::EVENT_OP),
            time,
            creator,
        }
    }
}

/// Every creation seen by a call, by mint, in trade order.
#[derive(Default)]
pub(crate) struct Creations {
    pub by_mint: FxMap<Key, Vec<Creation>>,
}
impl Creations {
    pub fn add(&mut self, mint: Key, c: Creation) {
        self.by_mint.entry(mint).or_default().push(c);
    }
    pub fn finish(&mut self) {
        for v in self.by_mint.values_mut() {
            v.sort_by_key(|c| c.order);
            v.dedup();
        }
    }
    /// Bytes held.
    pub fn bytes(&self) -> u64 {
        table_bytes(
            self.by_mint.capacity(),
            std::mem::size_of::<(Key, Vec<Creation>)>(),
        ) + self
            .by_mint
            .values()
            .map(|v| vec_bytes(v) + 16)
            .sum::<u64>()
    }
    /// The first creation of `mint` in window `w`.
    pub(crate) fn first_in(&self, mint: &Key, w: Window) -> Option<&Creation> {
        self.by_mint.get(mint)?.iter().find(|c| w.contains(c.time))
    }
}

/// A stage's values by token (tokens failing its `having` left out).
pub(crate) type StageValues = FxMap<Key, Arc<[Val]>>;

/// Bytes a stage's values hold.
pub(crate) fn stage_bytes(v: &StageValues) -> u64 {
    use std::mem::size_of;
    table_bytes(v.capacity(), size_of::<(Key, Arc<[Val]>)>())
        + v.values()
            .map(|x| (16 + 16 + x.len() * size_of::<Val>()) as u64)
            .sum::<u64>()
}

/// What the plans of a pass read besides the trades.
pub(crate) struct Shared<'a> {
    pub creations: &'a Creations,
    /// Values of each stage of the call.
    pub stages: &'a [StageValues],
}

/// A token as a plan sees it in one hour.
#[derive(Clone)]
struct Tok {
    pass: bool,
    created: Option<i64>,
    creator: Option<Key>,
    stages: Vec<Option<Arc<[Val]>>>,
}

// ---- accumulators ----------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
pub(crate) enum Acc {
    None,
    Count(u64),
    SumI(u128),
    SumF(f64),
    MinI(Option<u64>),
    MaxI(Option<u64>),
    MinF(f64),
    MaxF(f64),
    AvgI(u128, u64),
    AvgF(f64, u64),
    FirstI(Seq, Option<u64>),
    FirstF(Seq, f64),
    LastI(Seq, Option<u64>),
    LastF(Seq, f64),
    /// Its values are in the group's distinct sets.
    Distinct,
}

pub(crate) fn acc_new(m: &CMeasure) -> Acc {
    let int = m.agg.field().is_some_and(Field::integer);
    match m.agg {
        Agg::Count => Acc::Count(0),
        Agg::CountDistinct(_) => Acc::Distinct,
        Agg::Sum(_) if int => Acc::SumI(0),
        Agg::Sum(_) => Acc::SumF(0.0),
        Agg::Min(_) if int => Acc::MinI(None),
        Agg::Min(_) => Acc::MinF(f64::NAN),
        Agg::Max(_) if int => Acc::MaxI(None),
        Agg::Max(_) => Acc::MaxF(f64::NAN),
        Agg::Avg(_) if int => Acc::AvgI(0, 0),
        Agg::Avg(_) => Acc::AvgF(0.0, 0),
        Agg::First(_) if int => Acc::FirstI((u128::MAX, u64::MAX), None),
        Agg::First(_) => Acc::FirstF((u128::MAX, u64::MAX), f64::NAN),
        Agg::Last(_) if int => Acc::LastI((0, 0), None),
        Agg::Last(_) => Acc::LastF((0, 0), f64::NAN),
        // Anchored measures are not accumulated per group (`anchor.rs`).
        Agg::Ratio(..) | Agg::Anchor(_) | Agg::AsOf { .. } => Acc::None,
    }
}

pub(crate) fn acc_merge(a: &mut Acc, b: Acc) {
    match (a, b) {
        (Acc::Count(x), Acc::Count(y)) => *x += y,
        (Acc::SumI(x), Acc::SumI(y)) => *x += y,
        (Acc::SumF(x), Acc::SumF(y)) => *x += y,
        (Acc::MinI(x), Acc::MinI(Some(y))) => *x = Some(x.map_or(y, |x| x.min(y))),
        (Acc::MaxI(x), Acc::MaxI(Some(y))) => *x = Some(x.map_or(y, |x| x.max(y))),
        (Acc::MinF(x), Acc::MinF(y)) if !y.is_nan() => {
            if x.is_nan() || y < *x {
                *x = y
            }
        }
        (Acc::MaxF(x), Acc::MaxF(y)) if !y.is_nan() => {
            if x.is_nan() || y > *x {
                *x = y
            }
        }
        (Acc::AvgI(s, n), Acc::AvgI(t, m)) => {
            *s += t;
            *n += m
        }
        (Acc::AvgF(s, n), Acc::AvgF(t, m)) => {
            *s += t;
            *n += m
        }
        (Acc::FirstI(o, v), Acc::FirstI(p, w)) if w.is_some() && p < *o => {
            *o = p;
            *v = w
        }
        (Acc::FirstF(o, v), Acc::FirstF(p, w)) if !w.is_nan() && p < *o => {
            *o = p;
            *v = w
        }
        (Acc::LastI(o, v), Acc::LastI(p, w)) if w.is_some() && (v.is_none() || p > *o) => {
            *o = p;
            *v = w
        }
        (Acc::LastF(o, v), Acc::LastF(p, w)) if !w.is_nan() && (v.is_nan() || p > *o) => {
            *o = p;
            *v = w
        }
        _ => {}
    }
}

/// Groups of one plan: per hour (ids of the hour's dictionary) or per call.
pub(crate) struct Groups {
    map: FxMap<GK, u32>,
    pub keys: Vec<GK>,
    accs: Vec<Acc>,
    /// `sets` per group.
    distinct: Vec<FxSet<u32>>,
    /// `quote: "auto"`: trades per (token, quote), before `where`.
    quotes: FxMap<(u32, u32), u64>,
    /// Rejected operations of the tokens read, in the range.
    pub skipped: u64,
    /// Trades that reached a group.
    pub trades: u64,
    stride: usize,
    sets: usize,
    /// Bytes of the distinct sets' tables (the rest: [`Groups::mem`]).
    sets_bytes: u64,
    /// Anchored plans: a job's kept trades (`anchor.rs`).
    pub items: Vec<super::anchor::Item>,
    /// Anchored plans, once run: their rows.
    pub anchor_rows: Option<Vec<Row>>,
}

/// Bytes a hash table of `cap` (its `capacity()`) entries of `elem` bytes
/// allocates (hashbrown: power-of-two buckets, 7/8 full at most, one control
/// byte each plus a group), and the allocator's header.
pub(crate) fn table_bytes(cap: usize, elem: usize) -> u64 {
    if cap == 0 {
        return 0;
    }
    let buckets = if cap < 8 {
        cap + 1
    } else {
        (cap * 8 / 7).next_power_of_two()
    };
    (buckets * elem + buckets + 16 + 16) as u64
}

/// Bytes of a vector's allocation.
pub(crate) fn vec_bytes<T>(v: &Vec<T>) -> u64 {
    (v.capacity() * std::mem::size_of::<T>()) as u64
}

impl Groups {
    pub fn new(p: &CPlan) -> Groups {
        Groups {
            map: FxMap::default(),
            keys: Vec::new(),
            accs: Vec::new(),
            distinct: Vec::new(),
            quotes: FxMap::default(),
            skipped: 0,
            trades: 0,
            stride: p.stride(),
            sets: p.sets,
            sets_bytes: 0,
            items: Vec::new(),
            anchor_rows: None,
        }
    }
    pub fn len(&self) -> usize {
        self.keys.len()
    }
    /// Bytes held: every table and vector by its capacity (what is
    /// allocated, not what is used).
    pub fn mem(&self) -> u64 {
        use std::mem::size_of;
        table_bytes(self.map.capacity(), size_of::<(GK, u32)>())
            + vec_bytes(&self.keys)
            + vec_bytes(&self.accs)
            + vec_bytes(&self.distinct)
            + table_bytes(self.quotes.capacity(), size_of::<((u32, u32), u64)>())
            + vec_bytes(&self.items)
            + self.sets_bytes
            + self.anchor_rows.as_ref().map_or(0, |r| {
                vec_bytes(r) + r.len() as u64 * (self.stride * size_of::<Val>()) as u64
            })
    }
    #[inline]
    fn slot(&mut self, k: GK, p: &CPlan) -> usize {
        if let Some(&s) = self.map.get(&k) {
            return s as usize;
        }
        let s = self.keys.len();
        self.map.insert(k, s as u32);
        self.keys.push(k);
        self.accs.extend(p.measures.iter().map(acc_new));
        for _ in 0..self.sets {
            self.distinct.push(FxSet::default());
        }
        s
    }
    #[inline]
    fn insert_distinct(&mut self, slot: usize, set: usize, v: u32) {
        let s = &mut self.distinct[slot * self.sets + set];
        let before = s.capacity();
        if s.insert(v) && s.capacity() != before {
            self.sets_bytes += table_bytes(s.capacity(), 4) - table_bytes(before, 4);
        }
    }
}

// ---- one hour --------------------------------------------------------------------

/// A plan's view of one hour: its tokens, address memos, the quote's id.
pub(crate) struct HourPlan<'a> {
    p: &'a CPlan,
    hour: i64,
    toks: FxMap<u32, Tok>,
    /// Per address filter: 0 unknown, 1 no, 2 yes, per id of the hour.
    memos: Vec<Vec<u8>>,
    quote_id: u32,
}

impl<'a> HourPlan<'a> {
    pub fn new(p: &'a CPlan, hour: i64, keys: &Keys) -> HourPlan<'a> {
        HourPlan {
            p,
            hour,
            toks: FxMap::default(),
            memos: vec![Vec::new(); p.memos],
            quote_id: p
                .quote_key
                .as_ref()
                .and_then(|k| keys.get(k))
                .unwrap_or(NONE),
        }
    }

    fn tok(&mut self, mint: u32, keys: &Keys, sh: &Shared) -> Tok {
        let p = self.p;
        self.toks
            .entry(mint)
            .or_insert_with(|| {
                let key = &keys.list[mint as usize];
                let mut pass = p.tokens.as_ref().is_none_or(|t| t.contains(key));
                let c = if p.needs_creations {
                    sh.creations.first_in(key, p.creation_window)
                } else {
                    None
                };
                if p.created.is_some() && c.is_none() {
                    pass = false;
                }
                Tok {
                    pass,
                    created: c.map(|c| c.time),
                    creator: c.and_then(|c| c.creator.clone()),
                    stages: p
                        .stages
                        .iter()
                        .map(|&s| sh.stages[s].get(key).cloned())
                        .collect(),
                }
            })
            .clone()
    }

    /// Adds the trades of `piece` to `g`.
    pub fn consume(&mut self, piece: &Piece, keys: &Keys, sh: &Shared, g: &mut Groups) {
        let p = self.p;
        let range = p.range;
        let mut at = 0usize;
        for run in &piece.runs {
            let n = run.n as usize;
            let tok = self.tok(run.mint, keys, sh);
            if !tok.pass {
                at += n;
                continue;
            }
            g.skipped += run
                .skipped
                .iter()
                .filter(|t| t.is_none_or(|t| range.contains(t)))
                .count() as u64;
            for i in at..at + n {
                let t = piece.time[i];
                if !range.contains(t) {
                    continue;
                }
                let q = piece.quote[i];
                match p.quote {
                    QuoteRule::Mint if q != self.quote_id => continue,
                    QuoteRule::Auto => *g.quotes.entry((run.mint, q)).or_default() += 1,
                    _ => {}
                }
                let r = R {
                    piece,
                    i,
                    mint: run.mint,
                    tok: &tok,
                };
                if let Some(f) = &p.filter
                    && !self.eval(f, &r, keys)
                {
                    continue;
                }
                if p.anchored {
                    let mut mask = 0u32;
                    for (mi, m) in p.measures.iter().enumerate() {
                        if m.filter.as_ref().is_none_or(|f| self.eval(f, &r, keys)) {
                            mask |= 1 << mi;
                        }
                    }
                    let candidate = p
                        .anchor_filter
                        .as_ref()
                        .is_none_or(|f| self.eval(f, &r, keys));
                    g.trades += 1;
                    g.items.push(super::anchor::Item {
                        seq: r.seq(self.hour),
                        time: t,
                        eff: t,
                        quote_raw: piece.quote_raw[i],
                        token_raw: piece.token_raw[i],
                        created: tok.created.unwrap_or(i64::MIN),
                        mint: run.mint,
                        trader: piece.trader[i],
                        quote: q,
                        mask,
                        side: piece.side[i],
                        protocol: piece.protocol[i],
                        quote_decimals: piece.quote_decimals[i],
                        token_decimals: piece.token_decimals[i],
                        candidate,
                    });
                    continue;
                }
                let Some(k) = self.key(&r) else { continue };
                g.trades += 1;
                let slot = g.slot(k, p);
                for (mi, m) in p.measures.iter().enumerate() {
                    if let Some(f) = &m.filter
                        && !self.eval(f, &r, keys)
                    {
                        continue;
                    }
                    self.update(g, slot, mi, m, &r);
                }
            }
            at += n;
        }
    }

    #[inline]
    fn key(&self, r: &R) -> Option<GK> {
        let mut k = [0u64; 5];
        for (j, gk) in self.p.keys.iter().enumerate() {
            k[j] = match gk {
                GroupKey::Token => r.mint as u64,
                GroupKey::Trader => r.piece.trader[r.i] as u64,
                GroupKey::QuoteMint => r.piece.quote[r.i] as u64,
                GroupKey::Side => r.piece.side[r.i] as u64,
                GroupKey::Protocol => r.piece.protocol[r.i] as u64,
                GroupKey::Time(w) => (r.piece.time[r.i].div_euclid(*w) * w) as u64,
                GroupKey::Age(w) => {
                    let age = r.piece.time[r.i] - r.tok.created?;
                    (age.div_euclid(*w) * w) as u64
                }
            };
        }
        if self.p.quote == QuoteRule::Auto {
            k[QUOTE_PART] = r.piece.quote[r.i] as u64;
        }
        Some(k)
    }

    #[inline]
    fn update(&self, g: &mut Groups, slot: usize, mi: usize, m: &CMeasure, r: &R) {
        let a = slot * g.stride + mi;
        match m.agg {
            Agg::Count => {
                if let Acc::Count(n) = &mut g.accs[a] {
                    *n += 1
                }
            }
            Agg::CountDistinct(f) => {
                let v = match f {
                    Field::Token => r.mint,
                    Field::Trader => r.piece.trader[r.i],
                    _ => r.piece.quote[r.i],
                };
                if v != NONE {
                    g.insert_distinct(slot, m.set, v);
                }
            }
            Agg::Ratio(..) => {}
            agg => {
                let f = agg.field().unwrap();
                let ord = r.seq(self.hour);
                if f.integer() {
                    let v = r.int(f);
                    let acc = &mut g.accs[a];
                    match acc {
                        Acc::SumI(s) => *s += v as u128,
                        Acc::MinI(x) => *x = Some(x.map_or(v, |x| x.min(v))),
                        Acc::MaxI(x) => *x = Some(x.map_or(v, |x| x.max(v))),
                        Acc::AvgI(s, n) => {
                            *s += v as u128;
                            *n += 1
                        }
                        _ => acc_merge(
                            acc,
                            match agg {
                                Agg::First(_) => Acc::FirstI(ord, Some(v)),
                                _ => Acc::LastI(ord, Some(v)),
                            },
                        ),
                    }
                } else {
                    let Some(v) = r.float(f) else { return };
                    if v.is_nan() {
                        return;
                    }
                    let acc = &mut g.accs[a];
                    match acc {
                        Acc::SumF(s) => *s += v,
                        Acc::AvgF(s, n) => {
                            *s += v;
                            *n += 1
                        }
                        _ => acc_merge(
                            acc,
                            match agg {
                                Agg::Min(_) => Acc::MinF(v),
                                Agg::Max(_) => Acc::MaxF(v),
                                Agg::First(_) => Acc::FirstF(ord, v),
                                _ => Acc::LastF(ord, v),
                            },
                        ),
                    }
                }
            }
        }
    }

    fn addr_ok(&mut self, slot: usize, id: u32, set: &FxSet<Key>, keys: &Keys) -> bool {
        let memo = &mut self.memos[slot];
        if memo.len() < keys.len() {
            memo.resize(keys.len(), 0);
        }
        match memo[id as usize] {
            0 => {
                let ok = set.contains(&keys.list[id as usize]);
                memo[id as usize] = 1 + u8::from(ok);
                ok
            }
            v => v == 2,
        }
    }

    fn eval(&mut self, f: &CF, r: &R, keys: &Keys) -> bool {
        match f {
            CF::And(v) => v.iter().all(|f| self.eval(f, r, keys)),
            CF::Or(v) => v.iter().any(|f| self.eval(f, r, keys)),
            CF::Not(f) => !self.eval(f, r, keys),
            CF::Code(field, mask) => {
                let c = match field {
                    Field::Side => r.piece.side[r.i],
                    _ => r.piece.protocol[r.i],
                };
                c < 8 && mask & (1 << c) != 0
            }
            CF::Addr(field, set, negate, slot) => {
                let id = match field {
                    Field::Token => r.mint,
                    Field::Trader => r.piece.trader[r.i],
                    _ => r.piece.quote[r.i],
                };
                if id == NONE {
                    return false;
                }
                self.addr_ok(*slot, id, set, keys) != *negate
            }
            CF::Num(field, cmp, lit) => r
                .float(*field)
                .is_some_and(|v| holds(v.partial_cmp(lit), *cmp)),
            CF::Int(field, cmp, lit) => holds(Some((r.int(*field) as u128).cmp(lit)), *cmp),
            CF::IntF(field, cmp, lit) => holds(cmp_int_f64(r.int(*field) as u128, *lit), *cmp),
            CF::NumIn(field, set, negate) => r
                .float(*field)
                .is_some_and(|v| !v.is_nan() && set.contains(&v) != *negate),
            CF::IntIn(field, set, negate) => set.contains(&(r.int(*field) as u128)) != *negate,
            CF::Creator(want) => r.is_creator(keys) == *want,
            CF::Stage(s, m, cmp, lit) => r
                .stage(*s, *m)
                .is_some_and(|v| holds(val_cmp(v, lit), *cmp)),
            CF::Bits(field, op, mask) => {
                let v = r.int(*field) & mask;
                match op {
                    pc::Bits::All => v == *mask,
                    pc::Bits::Any => v != 0,
                    pc::Bits::None => v == 0,
                }
            }
            CF::StageIn(s, m, lits, negate) => r.stage(*s, *m).is_some_and(|v| {
                lits.iter().any(|l| val_cmp(v, l) == Some(Ordering::Equal)) != *negate
            }),
        }
    }
}

/// One trade of a piece.
struct R<'a> {
    piece: &'a Piece,
    i: usize,
    mint: u32,
    tok: &'a Tok,
}
impl R<'_> {
    #[inline]
    fn int(&self, f: Field) -> u64 {
        match f {
            Field::QuoteRaw => self.piece.quote_raw[self.i],
            Field::MarketFlags => self.piece.market_flags[self.i] as u64,
            Field::OrderFlags => self
                .piece
                .order_flags
                .get(self.i)
                .copied()
                .unwrap_or(ORDER_UNKNOWN) as u64,
            Field::SignalFlags => {
                self.piece
                    .signal_flags
                    .get(self.i)
                    .copied()
                    .unwrap_or(crate::signals::flags::UNCHECKED) as u64
            }
            _ => self.piece.token_raw[self.i],
        }
    }
    /// The trade's place in its token's sequence.
    #[inline]
    fn seq(&self, hour: i64) -> Seq {
        let p = self.piece;
        let i = self.i;
        seq(
            hour,
            p.slot[i],
            p.order_tx.get(i).copied().unwrap_or(u32::MAX),
            p.order_event.get(i).copied().unwrap_or(u16::MAX),
            p.line[i],
            p.op[i],
        )
    }
    #[inline]
    fn quote_amount(&self) -> f64 {
        decimal_f64(
            self.piece.quote_raw[self.i] as i128,
            self.piece.quote_decimals[self.i] as u32,
        )
    }
    #[inline]
    fn token_amount(&self) -> f64 {
        decimal_f64(
            self.piece.token_raw[self.i] as i128,
            self.piece.token_decimals[self.i] as u32,
        )
    }
    /// A float field (`None`: unknown).
    #[inline]
    fn float(&self, f: Field) -> Option<f64> {
        Some(match f {
            Field::TimeMs => self.piece.time[self.i] as f64,
            Field::AgeMs => (self.piece.time[self.i] - self.tok.created?) as f64,
            Field::QuoteAmount => self.quote_amount(),
            Field::TokenAmount => self.token_amount(),
            Field::ExecPrice => self.quote_amount() / self.token_amount(),
            Field::QuoteRaw | Field::TokenRaw => self.int(f) as f64,
            _ => return None,
        })
    }
    fn is_creator(&self, keys: &Keys) -> bool {
        let t = self.piece.trader[self.i];
        t != NONE
            && self
                .tok
                .creator
                .as_ref()
                .is_some_and(|c| *c == keys.list[t as usize])
    }
    fn stage(&self, s: usize, m: usize) -> Option<Val> {
        // `s` indexes the plan's stages, in plan order.
        self.tok.stages.get(s)?.as_ref().map(|v| v[m])
    }
}

// ---- merging hours into the call -------------------------------------------------

impl Groups {
    /// Adds the groups of one hour (ids of `hour_keys`) into the call's
    /// (ids of `call_keys`).
    pub fn merge(&mut self, p: &CPlan, h: Groups, hour_keys: &Keys, call_keys: &mut Keys) {
        let parts = p.address_parts();
        let mut remap = vec![NONE; hour_keys.len()];
        let mut map = |id: u32, call_keys: &mut Keys| -> u32 {
            if id == NONE {
                return NONE;
            }
            let r = &mut remap[id as usize];
            if *r == NONE {
                *r = call_keys.id(&hour_keys.list[id as usize]);
            }
            *r
        };
        self.skipped += h.skipped;
        self.trades += h.trades;
        let mut quotes: Vec<((u32, u32), u64)> = h.quotes.into_iter().collect();
        quotes.sort_unstable();
        for ((t, q), n) in quotes {
            let k = (map(t, call_keys), map(q, call_keys));
            *self.quotes.entry(k).or_default() += n;
        }
        let stride = self.stride;
        let sets = self.sets;
        let mut distinct = h.distinct.into_iter();
        for (hs, mut k) in h.keys.into_iter().enumerate() {
            for &j in &parts {
                k[j] = map(k[j] as u32, call_keys) as u64;
            }
            let slot = self.slot(k, p);
            for m in 0..stride {
                let b = h.accs[hs * stride + m];
                acc_merge(&mut self.accs[slot * stride + m], b);
            }
            for s in 0..sets {
                let set = distinct.next().unwrap();
                for v in set {
                    let v = map(v, call_keys);
                    self.insert_distinct(slot, s, v);
                }
            }
        }
    }
}

// ---- finishing -------------------------------------------------------------------

pub(crate) fn finish_acc(a: &Acc, set: Option<&FxSet<u32>>) -> Val {
    match a {
        Acc::Count(n) => Val::Count(*n),
        Acc::Distinct => Val::Count(set.map_or(0, |s| s.len() as u64)),
        Acc::SumI(s) => Val::Int(Some(*s)),
        Acc::SumF(s) => Val::F(*s),
        Acc::MinI(v) | Acc::MaxI(v) => Val::Int(v.map(u128::from)),
        Acc::MinF(v) | Acc::MaxF(v) => Val::F(*v),
        Acc::AvgI(s, n) => Val::F(if *n == 0 {
            f64::NAN
        } else {
            *s as f64 / *n as f64
        }),
        Acc::AvgF(s, n) => Val::F(if *n == 0 { f64::NAN } else { s / *n as f64 }),
        Acc::FirstI(_, v) | Acc::LastI(_, v) => Val::Int(v.map(u128::from)),
        Acc::FirstF(_, v) | Acc::LastF(_, v) => Val::F(*v),
        Acc::None => Val::F(f64::NAN),
    }
}

/// A group, finished.
pub(crate) struct Row {
    pub key: GK,
    pub vals: Vec<Val>,
}

/// The order of two values of a measure: larger first when `desc`, an
/// unknown value (null, NaN) last either way.
fn val_order(a: Val, b: Val, desc: bool) -> Ordering {
    let known = |v: Val| match v {
        Val::Int(None) => false,
        Val::F(f) => !f.is_nan(),
        _ => true,
    };
    match (known(a), known(b)) {
        (false, false) => return Ordering::Equal,
        (false, true) => return Ordering::Greater,
        (true, false) => return Ordering::Less,
        _ => {}
    }
    let o = match (a, b) {
        (Val::Count(x), Val::Count(y)) => x.cmp(&y),
        (Val::Int(Some(x)), Val::Int(Some(y))) => x.cmp(&y),
        _ => a.f64().total_cmp(&b.f64()),
    };
    if desc { o.reverse() } else { o }
}

const SIDES: [&str; 2] = ["buy", "sell"];
const PROTOCOLS: [&str; 4] = ["pumpfun", "pumpswap", "meteora-dbc", "meteora-damm-v2"];

/// The text of a key part (addresses, side, protocol), for order and output.
fn part_text(gk: GroupKey, v: u64, keys: &Keys) -> Option<String> {
    match gk {
        GroupKey::Token | GroupKey::Trader | GroupKey::QuoteMint => {
            (v as u32 != NONE).then(|| keys.list[v as usize].text())
        }
        GroupKey::Side => SIDES.get(v as usize).map(|s| s.to_string()),
        GroupKey::Protocol => PROTOCOLS.get(v as usize).map(|s| s.to_string()),
        GroupKey::Time(_) | GroupKey::Age(_) => None,
    }
}

impl Groups {
    /// `quote: "auto"`: keeps, per token, the groups of its quote (SOL when
    /// it has a SOL trade, else its quote with the most trades, ties to the
    /// smaller mint); the others are marked dropped.
    fn auto_quote(&mut self, p: &CPlan, keys: &mut Keys) {
        if p.quote != QuoteRule::Auto {
            return;
        }
        let token_part = p.keys.iter().position(|k| *k == GroupKey::Token).unwrap();
        let sol = keys.id(&Key::of(pc::SOL_MINT));
        let mut by_token: FxMap<u32, Vec<(u32, u64)>> = FxMap::default();
        for (&(t, q), &n) in &self.quotes {
            by_token.entry(t).or_default().push((q, n));
        }
        let mut best: FxMap<u32, u32> = FxMap::default();
        for (t, mut qs) in by_token {
            let chosen = if qs.iter().any(|(q, n)| *q == sol && *n > 0) {
                sol
            } else {
                qs.sort_by(|a, b| {
                    b.1.cmp(&a.1).then_with(|| {
                        keys.list[a.0 as usize]
                            .text()
                            .cmp(&keys.list[b.0 as usize].text())
                    })
                });
                qs[0].0
            };
            best.insert(t, chosen);
        }
        for k in self.keys.iter_mut() {
            let ok = best
                .get(&(k[token_part] as u32))
                .is_some_and(|q| *q as u64 == k[QUOTE_PART]);
            k[QUOTE_PART] = if ok { 0 } else { u64::MAX };
        }
    }

    /// The finished groups that pass `having` (all without one), their
    /// bytes checked by `memory` as they are built.
    fn rows(
        &self,
        p: &CPlan,
        having_: Option<&Filter>,
        keys: &Keys,
        memory: &dyn Fn(u64) -> Result<()>,
    ) -> Result<Vec<Row>> {
        let stride = self.stride;
        let held = self.mem();
        let row = row_bytes(stride);
        let mut out = Vec::new();
        for (slot, k) in self.keys.iter().enumerate() {
            if slot % 65_536 == 0 {
                memory(held + vec_bytes(&out) + out.len() as u64 * row)?;
            }
            if k[QUOTE_PART] == u64::MAX {
                continue;
            }
            let mut vals: Vec<Val> = p
                .measures
                .iter()
                .enumerate()
                .map(|(mi, m)| {
                    let set =
                        (m.set != usize::MAX).then(|| &self.distinct[slot * self.sets + m.set]);
                    finish_acc(&self.accs[slot * stride + mi], set)
                })
                .collect();
            for (mi, m) in p.measures.iter().enumerate() {
                if let Agg::Ratio(a, b) = m.agg {
                    vals[mi] = Val::F(vals[a].f64() / vals[b].f64());
                }
            }
            let r = Row { key: *k, vals };
            if having_.is_some_and(|h| !having(h, &p.keys, &r, keys)) {
                continue;
            }
            out.push(r);
        }
        memory(held + vec_bytes(&out) + out.len() as u64 * row)?;
        Ok(out)
    }
}

/// Bytes of a finished row's values (the row itself is in its vector).
fn row_bytes(measures: usize) -> u64 {
    (measures * std::mem::size_of::<Val>() + 16) as u64
}

/// Rows a plan answers from `rows` (after `having`): its `top` and `limit`,
/// counted from the key ids alone (equal ids, equal texts).
fn final_count(plan: &Plan, rows: &[Row]) -> usize {
    let n = match &plan.top {
        Some(t) => {
            let mut parts: FxMap<[u64; 4], usize> = FxMap::default();
            for r in rows {
                let mut k = [0u64; 4];
                for (i, &j) in t.per.iter().enumerate() {
                    k[i] = r.key[j];
                }
                *parts.entry(k).or_default() += 1;
            }
            parts.values().map(|&c| c.min(t.n)).sum()
        }
        None => rows.len(),
    };
    plan.limit.map_or(n, |l| n.min(l))
}

/// `having` on a finished group.
fn having(f: &Filter, keys_of: &[GroupKey], r: &Row, keys: &Keys) -> bool {
    match f {
        Filter::And(v) => v.iter().all(|f| having(f, keys_of, r, keys)),
        Filter::Or(v) => v.iter().any(|f| having(f, keys_of, r, keys)),
        Filter::Not(f) => !having(f, keys_of, r, keys),
        Filter::Cmp(Subject::Measure(m), c, lit) => holds(val_cmp(r.vals[*m], lit), *c),
        Filter::In(Subject::Measure(m), lits, neg) => {
            let v = r.vals[*m];
            let known = !matches!(v, Val::Int(None)) && !matches!(v, Val::F(f) if f.is_nan());
            known && lits.iter().any(|l| val_cmp(v, l) == Some(Ordering::Equal)) != *neg
        }
        Filter::Cmp(Subject::Key(k), c, lit) => {
            holds(key_cmp(keys_of[*k], r.key[*k], lit, keys), *c)
        }
        Filter::In(Subject::Key(k), lits, neg) => {
            let v = r.key[*k];
            let known = !matches!(keys_of[*k], GroupKey::Trader) || v as u32 != NONE;
            known
                && lits
                    .iter()
                    .any(|l| key_cmp(keys_of[*k], v, l, keys) == Some(Ordering::Equal))
                    != *neg
        }
        Filter::Cmp(Subject::Trade(_), ..)
        | Filter::In(Subject::Trade(_), ..)
        | Filter::Bits(..) => true,
    }
}

fn key_cmp(gk: GroupKey, v: u64, lit: &Lit, keys: &Keys) -> Option<Ordering> {
    match (gk, lit) {
        (GroupKey::Token | GroupKey::Trader | GroupKey::QuoteMint, Lit::Text(t)) => {
            (v as u32 != NONE).then(|| {
                if keys.list[v as usize] == Key::of(t) {
                    Ordering::Equal
                } else {
                    Ordering::Less
                }
            })
        }
        (GroupKey::Side | GroupKey::Protocol, Lit::Code(c)) => Some(if v == *c as u64 {
            Ordering::Equal
        } else {
            Ordering::Less
        }),
        (GroupKey::Time(_) | GroupKey::Age(_), Lit::Num(f)) => (v as i64 as f64).partial_cmp(f),
        _ => None,
    }
}

/// The finished result of a plan: its columns and rows.
/// `memory(extra)`: checks the call's memory with `extra` bytes more (the
/// rows and texts about to be built); `max_rows` is checked before any text.
/// Texts, order and columns on up to `threads` threads (the same result).
pub(crate) fn finish(
    p: &CPlan,
    mut g: Groups,
    keys: &mut Keys,
    max_rows: usize,
    par: super::Par,
    memory: &dyn Fn(u64) -> Result<()>,
) -> Result<(Vec<(String, Column)>, usize)> {
    let plan = &p.plan;
    let mut rows = match g.anchor_rows.take() {
        Some(mut rows) => {
            if let Some(h) = &plan.having {
                rows.retain(|r| having(h, &plan.group_by, r, keys));
            }
            rows
        }
        None => {
            g.auto_quote(p, keys);
            g.rows(p, plan.having.as_ref(), keys, memory)?
        }
    };
    drop(g);
    let final_rows = final_count(plan, &rows);
    if final_rows > max_rows {
        bail!(super::ComputeError::new(
            pc::codes::RESULT_LIMIT,
            format!(
                "the result has {final_rows} rows, more than {max_rows}: add a limit, a top or a having, or group less finely",
            ),
        ));
    }
    rows.shrink_to_fit();
    // The texts of every row (sorting needs them), the order, the columns.
    let text_keys = plan
        .group_by
        .iter()
        .filter(|k| !matches!(k, GroupKey::Time(_) | GroupKey::Age(_)))
        .count() as u64;
    let n = rows.len() as u64;
    memory(
        vec_bytes(&rows)
            + n * row_bytes(p.measures.len())
            + n * (24 + 16 + text_keys * (24 + 64) + 8)
            + final_rows as u64 * plan.measures.len() as u64 * 16,
    )?;
    // Key texts once per remaining group (address order is text order),
    // per key part.
    let mut texts: Vec<Vec<Option<String>>> = plan
        .group_by
        .iter()
        .enumerate()
        .map(|(j, &k)| {
            let keys = &*keys;
            par_map(rows.len(), par, &|i| part_text(k, rows[i].key[j], keys))
        })
        .collect();
    let key_order = |a: usize, b: usize, j: usize| -> Ordering {
        match plan.group_by[j] {
            GroupKey::Time(_) | GroupKey::Age(_) => {
                (rows[a].key[j] as i64).cmp(&(rows[b].key[j] as i64))
            }
            GroupKey::Side | GroupKey::Protocol => rows[a].key[j].cmp(&rows[b].key[j]),
            // Null (no trader) last.
            _ => match (&texts[j][a], &texts[j][b]) {
                (Some(x), Some(y)) => x.cmp(y),
                (None, Some(_)) => Ordering::Greater,
                (Some(_), None) => Ordering::Less,
                (None, None) => Ordering::Equal,
            },
        }
    };
    let by_keys = |a: usize, b: usize| -> Ordering {
        (0..plan.group_by.len())
            .map(|j| key_order(a, b, j))
            .find(|o| *o != Ordering::Equal)
            .unwrap_or(Ordering::Equal)
    };
    // Every order below ends with the keys (one row per key): a total
    // order, so the sort's result does not depend on how it is cut.
    let mut idx: Vec<usize> = (0..rows.len()).collect();
    if let Some(t) = &plan.top {
        // Partitions by `per`, each by `by` descending (ties: key order).
        par_sort(&mut idx, par, &|a, b| {
            t.per
                .iter()
                .map(|&j| key_order(a, b, j))
                .find(|o| *o != Ordering::Equal)
                .unwrap_or(Ordering::Equal)
                .then_with(|| val_order(rows[a].vals[t.by], rows[b].vals[t.by], true))
                .then_with(|| by_keys(a, b))
        });
        let mut kept = Vec::new();
        let mut i = 0;
        while i < idx.len() {
            let mut j = i;
            while j < idx.len()
                && t.per
                    .iter()
                    .all(|&k| key_order(idx[i], idx[j], k) == Ordering::Equal)
            {
                j += 1;
            }
            kept.extend_from_slice(&idx[i..j.min(i + t.n)]);
            i = j;
        }
        idx = kept;
    }
    let ordered = |a: usize, b: usize| -> Ordering {
        for o in &plan.order_by {
            let c = match *o {
                OrderBy::Key(k, desc) => {
                    let c = key_order(a, b, k);
                    if desc { c.reverse() } else { c }
                }
                OrderBy::Measure(m, desc) => val_order(rows[a].vals[m], rows[b].vals[m], desc),
            };
            if c != Ordering::Equal {
                return c;
            }
        }
        match &plan.top {
            // Without an order, a top keeps its own (largest first).
            Some(t) if plan.order_by.is_empty() => {
                val_order(rows[a].vals[t.by], rows[b].vals[t.by], true).then_with(|| by_keys(a, b))
            }
            _ => by_keys(a, b),
        }
    };
    par_sort(&mut idx, par, &ordered);
    if let Some(l) = plan.limit {
        idx.truncate(l);
    }
    debug_assert_eq!(idx.len(), final_rows);
    // The columns, one per thread at a time; each row's texts move into
    // its key's column.
    let idx = &idx;
    let rows = &rows;
    enum Job<'a> {
        Key(usize, &'a mut Vec<Option<String>>),
        Measure(usize),
    }
    let mut jobs: Vec<Job> = texts
        .iter_mut()
        .enumerate()
        .map(|(j, t)| Job::Key(j, t))
        .chain((0..plan.measures.len()).map(Job::Measure))
        .collect();
    let build = |job: &mut Job| -> Result<Column> {
        Ok(match job {
            Job::Key(j, texts) => match plan.group_by[*j] {
                GroupKey::Time(_) | GroupKey::Age(_) => {
                    Column::F64(idx.iter().map(|&i| rows[i].key[*j] as i64 as f64).collect())
                }
                _ => Column::Text(idx.iter().map(|&i| texts[i].take()).collect()),
            },
            Job::Measure(mi) => {
                let (mi, m) = (*mi, &plan.measures[*mi]);
                match m.agg.kind() {
                    Kind::Count | Kind::Float => {
                        Column::F64(idx.iter().map(|&i| rows[i].vals[mi].f64()).collect())
                    }
                    Kind::Int => Column::Int(
                        idx.iter()
                            .map(|&i| match rows[i].vals[mi] {
                                Val::Int(Some(v)) => u64::try_from(v).map(Some).map_err(|_| {
                                    anyhow::Error::from(super::ComputeError::new(
                                        pc::codes::OVERFLOW,
                                        format!(
                                            "measure {}: the exact sum does not fit in 64 bits (measure quoteAmount or tokenAmount instead)",
                                            m.name
                                        ),
                                    ))
                                }),
                                _ => Ok(None),
                            })
                            .collect::<Result<_>>()?,
                    ),
                }
            }
        })
    };
    let built: Vec<Result<Column>> = if par.threads <= 1 || idx.len() < par_min() {
        jobs.iter_mut().map(build).collect()
    } else {
        let next = std::sync::atomic::AtomicUsize::new(0);
        let slots: Vec<std::sync::Mutex<Option<&mut Job>>> = jobs
            .iter_mut()
            .map(|j| std::sync::Mutex::new(Some(j)))
            .collect();
        let out: Vec<std::sync::Mutex<Option<Result<Column>>>> =
            slots.iter().map(|_| std::sync::Mutex::new(None)).collect();
        std::thread::scope(|s| {
            for _ in 0..par.threads.min(slots.len()) {
                s.spawn(|| {
                    par.charged(|| {
                        loop {
                            let k = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            let Some(slot) = slots.get(k) else { break };
                            let job = slot.lock().unwrap().take().unwrap();
                            *out[k].lock().unwrap() = Some(build(job));
                        }
                    })
                });
            }
        });
        out.into_iter()
            .map(|o| o.into_inner().unwrap().unwrap())
            .collect()
    };
    let names = plan
        .group_by
        .iter()
        .map(|k| k.name().to_string())
        .chain(plan.measures.iter().map(|m| m.name.clone()));
    let mut cols = Vec::with_capacity(built.len());
    // The first error in column order, as when built one after another.
    for (name, col) in names.zip(built) {
        cols.push((name, col?));
    }
    Ok((cols, idx.len()))
}

/// Rows below which the finishing runs on one thread.
fn par_min() -> usize {
    super::PARALLEL_FINISH_MIN_ROWS.load(std::sync::atomic::Ordering::Relaxed)
}

/// `f(0..n)` on up to `threads` threads, in order.
fn par_map<T: Send>(n: usize, par: super::Par, f: &(dyn Fn(usize) -> T + Sync)) -> Vec<T> {
    if par.threads <= 1 || n < par_min().max(2) {
        return (0..n).map(f).collect();
    }
    let chunk = n.div_ceil(par.threads);
    std::thread::scope(|s| {
        let parts: Vec<_> = (0..n)
            .step_by(chunk)
            .map(|a| {
                s.spawn(move || par.charged(|| (a..(a + chunk).min(n)).map(f).collect::<Vec<T>>()))
            })
            .collect();
        let mut out = Vec::with_capacity(n);
        for p in parts {
            out.extend(p.join().unwrap());
        }
        out
    })
}

/// Sorts `v` by `cmp`, a total order (no two items equal: the result is
/// that of any sort), on up to `threads` threads: runs sorted in parallel,
/// then merged pairwise.
fn par_sort(v: &mut Vec<usize>, par: super::Par, cmp: &(dyn Fn(usize, usize) -> Ordering + Sync)) {
    let n = v.len();
    if par.threads <= 1 || n < par_min().max(2) {
        v.sort_by(|&a, &b| cmp(a, b));
        return;
    }
    let chunk = n.div_ceil(par.threads);
    std::thread::scope(|s| {
        for c in v.chunks_mut(chunk) {
            s.spawn(move || par.charged(|| c.sort_by(|&a, &b| cmp(a, b))));
        }
    });
    let mut runs: Vec<Vec<usize>> = v.chunks(chunk).map(<[usize]>::to_vec).collect();
    while runs.len() > 1 {
        let mut pairs = Vec::new();
        let mut it = runs.into_iter();
        while let Some(a) = it.next() {
            pairs.push((a, it.next()));
        }
        runs = std::thread::scope(|s| {
            let hs: Vec<_> = pairs
                .into_iter()
                .map(|(a, b)| {
                    s.spawn(move || {
                        par.charged(|| match b {
                            None => a,
                            Some(b) => {
                                let mut out = Vec::with_capacity(a.len() + b.len());
                                let (mut i, mut j) = (0, 0);
                                while i < a.len() && j < b.len() {
                                    if cmp(b[j], a[i]) == Ordering::Less {
                                        out.push(b[j]);
                                        j += 1;
                                    } else {
                                        out.push(a[i]);
                                        i += 1;
                                    }
                                }
                                out.extend_from_slice(&a[i..]);
                                out.extend_from_slice(&b[j..]);
                                out
                            }
                        })
                    })
                })
                .collect();
            hs.into_iter().map(|h| h.join().unwrap()).collect()
        });
    }
    *v = runs.pop().unwrap_or_default();
}

/// A stage's values by token, after its `having`.
pub(crate) fn finish_stage(
    p: &CPlan,
    mut g: Groups,
    keys: &mut Keys,
    memory: &dyn Fn(u64) -> Result<()>,
) -> Result<StageValues> {
    g.auto_quote(p, keys);
    // A stage's keys are its tokens: `having` reads them as the plan's.
    let rows = g.rows(p, p.stage_having.as_ref(), keys, memory)?;
    drop(g);
    let mut out = StageValues::default();
    for r in rows {
        out.insert(keys.list[r.key[0] as usize].clone(), r.vals.into());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integers_compare_exactly_with_floats() {
        assert_eq!(cmp_int_f64(3, 2.5), Some(Ordering::Greater));
        assert_eq!(cmp_int_f64(2, 2.5), Some(Ordering::Less));
        assert_eq!(cmp_int_f64(2, 2.0), Some(Ordering::Equal));
        assert_eq!(cmp_int_f64(0, -1.0), Some(Ordering::Greater));
        assert_eq!(cmp_int_f64(1, f64::NAN), None);
        // 2^53 + 1 is not a float: exact all the same.
        assert_eq!(
            cmp_int_f64((1u128 << 53) + 1, 9_007_199_254_740_992.0),
            Some(Ordering::Greater)
        );
    }

    #[test]
    fn unknown_values_sort_last_both_ways() {
        let a = Val::F(1.0);
        let n = Val::F(f64::NAN);
        assert_eq!(val_order(a, n, true), Ordering::Less);
        assert_eq!(val_order(a, n, false), Ordering::Less);
        assert_eq!(
            val_order(Val::Int(Some(2)), Val::Int(Some(1)), true),
            Ordering::Less
        );
    }

    /// The parallel sort and map give what one thread gives, for every
    /// count of threads and sizes around the cuts.
    #[test]
    fn parallel_sort_and_map_equal_one_thread() {
        let cpu = std::sync::atomic::AtomicU64::new(0);
        let mut x = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for n in [0usize, 1, 2, 3, 7, 1000, 4097] {
            // Values with many ties, broken by the index: a total order.
            let vals: Vec<u64> = (0..n).map(|_| next() % 50).collect();
            let cmp = |a: usize, b: usize| vals[b].cmp(&vals[a]).then(a.cmp(&b));
            let mut want: Vec<usize> = (0..n).collect();
            want.sort_by(|&a, &b| cmp(a, b));
            for threads in [1, 2, 3, 4, 8] {
                let par = super::super::Par { threads, cpu: &cpu };
                let mut got: Vec<usize> = (0..n).rev().collect();
                // Below the threshold, one thread: forced through the cut.
                super::super::PARALLEL_FINISH_MIN_ROWS
                    .store(0, std::sync::atomic::Ordering::Relaxed);
                par_sort(&mut got, par, &cmp);
                assert_eq!(got, want, "n {n}, threads {threads}");
                let m = par_map(n, par, &|i| vals[i] * 3 + i as u64);
                let w: Vec<u64> = (0..n).map(|i| vals[i] * 3 + i as u64).collect();
                assert_eq!(m, w, "n {n}, threads {threads}");
            }
        }
    }
}
