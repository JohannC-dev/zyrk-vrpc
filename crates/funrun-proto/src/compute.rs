//! `ctx.compute(plan)`: an aggregate over the trades of every token (or of
//! a list of tokens) in a window, described as data and run natively by the
//! history reader, which reads each hour once for all tokens. No guest code
//! runs natively: a plan only combines the operators of this module.
//!
//! The semantics are those of the same computation written in JavaScript
//! over `ctx.data.tokenTrades` (same trades, amounts, quote rules, rejected
//! operations and window `[since, until)`); `docs/FUNCTIONS.md` documents
//! them for users, `history_columns::compute` runs them and its tests check
//! them against such a reference.
//!
//! This module parses and validates a plan ([`parse`]) and holds what a
//! run answers ([`ComputeResult`]). Unknown fields are refused everywhere,
//! with the path of the offending field in the message.
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

pub const SOL_MINT: &str = "So11111111111111111111111111111111111111112";
pub const HOUR_MS: i64 = 3_600_000;
pub const DAY_MS: i64 = 24 * HOUR_MS;
/// Longest window, as `ctx.data` reads.
pub const MAX_WINDOW_MS: i64 = 31 * DAY_MS;
/// Plans of one call (they share one read of the hours).
pub const MAX_PLANS: usize = 8;
pub const MAX_MEASURES: usize = 16;
pub const MAX_STAGES: usize = 4;
pub const MAX_GROUP_KEYS: usize = 4;
pub const MAX_TOKENS: usize = 10_000;
/// Values of one `in` / `notIn` list.
pub const MAX_IN_VALUES: usize = 10_000;
/// Comparisons and combinators of all the filters of a plan.
pub const MAX_FILTER_NODES: usize = 256;
/// Narrowest time or age bucket.
pub const MIN_BUCKET_MS: i64 = 1_000;
/// Rows of one result, at most (after `having`, `top` and `limit`).
pub const MAX_RESULT_ROWS: usize = 100_000;
/// Groups kept by a `top`, per partition, at most.
pub const MAX_TOP: usize = 10_000;
/// Rows of a result written to storage (`output`), at most.
pub const MAX_OUTPUT_ROWS: usize = 2_000_000;
/// Bytes of JSON lines a result written to storage may have: one storage
/// object (`max_object_bytes` of the orchestrator's storage, 64 MiB), about
/// 250 000 rows of a copy-trading plan. Checked before anything is written.
pub const MAX_OUTPUT_BYTES: u64 = 64 << 20;
/// Media type of a result written to storage: JSON lines.
pub const OUTPUT_CONTENT_TYPE: &str = "application/x-ndjson";

/// Error codes of `ctx.compute` (besides the read errors of `ctx.data`:
/// `invalid_window`, `partial_coverage`, `history_preparing`,
/// `storage_busy`, `history_unavailable`).
pub mod codes {
    /// The plan is not valid (the message names the field).
    pub const INVALID_PLAN: &str = "invalid_plan";
    /// The result has more rows than allowed: add a `limit`, a `top`, a
    /// `having`, or narrow the plan.
    pub const RESULT_LIMIT: &str = "compute_result_limit";
    /// The groups (and distinct values) of the plan need more memory than
    /// one call may use.
    pub const MEMORY_LIMIT: &str = "compute_memory_limit";
    /// The call used its server time or rows budget (per call, or the
    /// account's daily budget).
    pub const LIMIT: &str = "compute_limit";
    /// An exact integer sum does not fit in 64 bits.
    pub const OVERFLOW: &str = "compute_overflow";
    /// This reader cannot run plans.
    pub const UNSUPPORTED: &str = "compute_unsupported";
}

/// A window `[since, until)` in ms, resolved (relative forms are resolved
/// against the call's clock).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Window {
    pub since: i64,
    pub until: i64,
}
impl Window {
    pub fn contains(&self, t: i64) -> bool {
        (self.since..self.until).contains(&t)
    }
}

/// Which trades count, by their quote mint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Quote {
    /// Trades quoted in this mint (SOL by default).
    Mint(String),
    /// Per token: SOL when it has a SOL trade in the range, else its quote
    /// with the most trades (ties: the smaller mint), as `tokenTotals`.
    Auto,
    /// Every quote.
    Any,
}

/// A field of a trade.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Field {
    Side,
    Protocol,
    Token,
    Trader,
    QuoteMint,
    TimeMs,
    /// `timeMs` minus the creation time of the trade's token; unknown when
    /// the creation was not seen.
    AgeMs,
    QuoteRaw,
    TokenRaw,
    QuoteAmount,
    TokenAmount,
    /// `quoteAmount / tokenAmount`.
    ExecPrice,
    /// The trader signed the creation of the token.
    IsCreator,
    /// `market.flags` of `ctx.data` (`MarketFlag` of the SDK), the chain
    /// bits (`chainBreak`, `chainUnchecked`) as a read without `withOrder`
    /// of the token's whole hour sets them (in provider order, whatever the
    /// plan's range: a read whose window starts within an hour sees the
    /// pool's first trade there unchecked).
    MarketFlags,
    /// `order.flags` (`orderFlags`): `unknownNotCovered` for an open hour or
    /// an hour whose on-chain order is not known yet.
    OrderFlags,
    /// `signalFlags` of `ctx.data` (`SignalFlag`, `columns::signal_flags`):
    /// `unchecked` for a trade of an hour without signals (open hour, next
    /// hour not sealed yet, file not written yet).
    SignalFlags,
    /// A measure of a stage (`with`), by the trade's token: `(stage, measure)`.
    Stage(usize, usize),
}

/// Bits of [`Field::MarketFlags`] a plan can test: every `market.flags` bit.
pub const MARKET_FLAG_BITS: u64 = 0xffff;

impl Field {
    pub fn name(self) -> &'static str {
        match self {
            Field::Side => "side",
            Field::Protocol => "protocol",
            Field::Token => "token",
            Field::Trader => "trader",
            Field::QuoteMint => "quoteMint",
            Field::TimeMs => "timeMs",
            Field::AgeMs => "ageMs",
            Field::QuoteRaw => "quoteRaw",
            Field::TokenRaw => "tokenRaw",
            Field::QuoteAmount => "quoteAmount",
            Field::TokenAmount => "tokenAmount",
            Field::ExecPrice => "execPrice",
            Field::IsCreator => "isCreator",
            Field::MarketFlags => "marketFlags",
            Field::OrderFlags => "orderFlags",
            Field::SignalFlags => "signalFlags",
            Field::Stage(..) => "stage",
        }
    }
    const TRADE: [Field; 16] = [
        Field::Side,
        Field::Protocol,
        Field::Token,
        Field::Trader,
        Field::QuoteMint,
        Field::TimeMs,
        Field::AgeMs,
        Field::QuoteRaw,
        Field::TokenRaw,
        Field::QuoteAmount,
        Field::TokenAmount,
        Field::ExecPrice,
        Field::IsCreator,
        Field::MarketFlags,
        Field::OrderFlags,
        Field::SignalFlags,
    ];
    fn of(name: &str) -> Option<Field> {
        Field::TRADE.into_iter().find(|f| f.name() == name)
    }
    /// Exact integer field (`bigint` in JS).
    pub fn integer(self) -> bool {
        matches!(self, Field::QuoteRaw | Field::TokenRaw)
    }
    pub fn numeric(self) -> bool {
        matches!(
            self,
            Field::TimeMs
                | Field::AgeMs
                | Field::QuoteRaw
                | Field::TokenRaw
                | Field::QuoteAmount
                | Field::TokenAmount
                | Field::ExecPrice
        )
    }
    pub fn address(self) -> bool {
        matches!(self, Field::Token | Field::Trader | Field::QuoteMint)
    }
    pub fn flags(self) -> bool {
        matches!(
            self,
            Field::MarketFlags | Field::OrderFlags | Field::SignalFlags
        )
    }
    /// Amounts in the trade's quote: they add up only within one quote.
    pub fn in_quote(self) -> bool {
        matches!(
            self,
            Field::QuoteRaw | Field::QuoteAmount | Field::ExecPrice
        )
    }
}

/// A value a filter compares with.
#[derive(Clone, Debug, PartialEq)]
pub enum Lit {
    Num(f64),
    /// An exact integer (an integer number, or a decimal string).
    Int(u128),
    Text(String),
    Bool(bool),
    /// `side`: 0 buy, 1 sell; `protocol`: 0 pumpfun, 1 pumpswap.
    Code(u8),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cmp {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
}

/// What a filter tests: a trade field (in `where`), or a key or measure of
/// a group (in `having`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Subject {
    Trade(Field),
    Key(usize),
    Measure(usize),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Filter {
    And(Vec<Filter>),
    Or(Vec<Filter>),
    Not(Box<Filter>),
    Cmp(Subject, Cmp, Lit),
    In(Subject, Vec<Lit>, bool),
    /// Bits of a flags field: all of the mask set, any, or none.
    Bits(Field, Bits, u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bits {
    All,
    Any,
    None,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum GroupKey {
    Token,
    Trader,
    QuoteMint,
    Side,
    Protocol,
    /// `floor(timeMs / n) * n`.
    Time(i64),
    /// `floor(ageMs / n) * n`; trades of a token whose creation is unknown
    /// are left out.
    Age(i64),
}
impl GroupKey {
    pub fn name(self) -> &'static str {
        match self {
            GroupKey::Token => "token",
            GroupKey::Trader => "trader",
            GroupKey::QuoteMint => "quoteMint",
            GroupKey::Side => "side",
            GroupKey::Protocol => "protocol",
            GroupKey::Time(_) => "time",
            GroupKey::Age(_) => "age",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Agg {
    Count,
    CountDistinct(Field),
    Sum(Field),
    Min(Field),
    Max(Field),
    Avg(Field),
    First(Field),
    Last(Field),
    /// `a / b` of two other measures of the plan, as JavaScript divides
    /// `Number(a) / Number(b)`.
    Ratio(usize, usize),
    /// A field of the group's anchor trade (plans with `anchors`).
    Anchor(Field),
    /// The value of `field` for the token's trade as of `anchor + offset`
    /// (plans with `anchors`): the last trade at or before that time, back to
    /// `within` ms before it; or (`after`) the first at or after it, up to
    /// `within` ms after it. Ties at one time: the last (first) in trade
    /// order. Unknown when there is none.
    AsOf {
        field: Field,
        offset_ms: i64,
        after: bool,
        within_ms: i64,
    },
}

/// How a measure is answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A count: a number, 0 for none.
    Count,
    /// An exact integer: `bigint`, `null` for none (min, max, first,
    /// last), 0 for an empty sum.
    Int,
    /// A float, `NaN` for none.
    Float,
}

impl Agg {
    pub fn kind(self) -> Kind {
        match self {
            Agg::Count | Agg::CountDistinct(_) => Kind::Count,
            Agg::Sum(f) | Agg::Min(f) | Agg::Max(f) | Agg::First(f) | Agg::Last(f)
                if f.integer() =>
            {
                Kind::Int
            }
            Agg::Anchor(f) | Agg::AsOf { field: f, .. } if f.integer() => Kind::Int,
            _ => Kind::Float,
        }
    }
    pub fn field(self) -> Option<Field> {
        match self {
            Agg::Count | Agg::Ratio(..) => None,
            Agg::CountDistinct(f)
            | Agg::Sum(f)
            | Agg::Min(f)
            | Agg::Max(f)
            | Agg::Avg(f)
            | Agg::First(f)
            | Agg::Last(f)
            | Agg::Anchor(f)
            | Agg::AsOf { field: f, .. } => Some(f),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Measure {
    pub name: String,
    pub agg: Agg,
    /// Only the trades of the group that pass this filter.
    pub filter: Option<Filter>,
    /// Plans with `anchors`: the token's trades with time in
    /// `[anchor + from, anchor + to)`.
    pub window: Option<(i64, i64)>,
}

/// `anchors` of a plan: one trade per group of `keys` (the first in its
/// token's sequence) among the trades that pass the plan's quote rule and
/// `where`, and this `where`. The plan's measures then read that trade
/// (`anchor`) and the trades of its token around it (`asOf`, `window`),
/// one result row per anchor.
#[derive(Clone, Debug, PartialEq)]
pub struct Anchors {
    pub keys: Vec<GroupKey>,
    pub filter: Option<Filter>,
}

/// Farthest an anchored window or as-of lookup reaches from its anchor.
pub const MAX_ANCHOR_REACH_MS: i64 = HOUR_MS;

#[derive(Clone, Debug, PartialEq)]
pub struct Top {
    pub by: usize,
    pub n: usize,
    /// Keys (indexes in `group_by`) of the partitions: the top of each.
    pub per: Vec<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderBy {
    Key(usize, bool),
    Measure(usize, bool),
}

/// A stage of a plan (`with`): measures per token over the plan's range,
/// tokens, creations and quote, readable from the plan's filters as
/// `"<stage>.<measure>"`.
#[derive(Clone, Debug, PartialEq)]
pub struct Stage {
    pub name: String,
    pub filter: Option<Filter>,
    pub measures: Vec<Measure>,
    pub having: Option<Filter>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Plan {
    pub range: Window,
    pub tokens: Option<Vec<String>>,
    /// Only the tokens created in this window (creations seen in its hours).
    pub created: Option<Window>,
    pub quote: Quote,
    pub filter: Option<Filter>,
    pub group_by: Vec<GroupKey>,
    /// In name order (the JSON object of a plan carries no order).
    pub measures: Vec<Measure>,
    pub having: Option<Filter>,
    pub top: Option<Top>,
    pub order_by: Vec<OrderBy>,
    pub limit: Option<usize>,
    pub allow_partial: bool,
    pub stages: Vec<Stage>,
    pub anchors: Option<Anchors>,
}

impl Plan {
    /// The plan needs each token's creation (`ageMs`, `isCreator`, an age
    /// key or `created`).
    pub fn needs_creations(&self) -> bool {
        fn uses(f: &Option<Filter>) -> bool {
            f.as_ref()
                .is_some_and(|f| f.trade_fields().any(creation_field))
        }
        fn creation_field(f: Field) -> bool {
            matches!(f, Field::AgeMs | Field::IsCreator)
        }
        self.created.is_some()
            || uses(&self.filter)
            || self.group_by.iter().any(|k| matches!(k, GroupKey::Age(_)))
            || self
                .measures
                .iter()
                .any(|m| uses(&m.filter) || m.agg.field().is_some_and(creation_field))
            || self.stages.iter().any(|s| {
                uses(&s.filter)
                    || s.measures
                        .iter()
                        .any(|m| uses(&m.filter) || m.agg.field().is_some_and(creation_field))
            })
            || self.anchors.as_ref().is_some_and(|a| uses(&a.filter))
    }
    /// The plan reads its tokens' trade sequence: `first`, `last`, anchors.
    pub fn needs_sequence(&self) -> bool {
        let seq = |ms: &[Measure]| {
            ms.iter()
                .any(|m| matches!(m.agg, Agg::First(_) | Agg::Last(_)))
        };
        self.anchors.is_some()
            || seq(&self.measures)
            || self.stages.iter().any(|s| seq(&s.measures))
    }
    /// The plan reads `market.flags` or `order.flags`.
    pub fn needs(&self, f: Field) -> bool {
        let uses =
            |x: &Option<Filter>| x.as_ref().is_some_and(|x| x.trade_fields().any(|g| g == f));
        uses(&self.filter)
            || self
                .measures
                .iter()
                .any(|m| uses(&m.filter) || m.agg.field() == Some(f))
            || self.stages.iter().any(|s| {
                uses(&s.filter)
                    || s.measures
                        .iter()
                        .any(|m| uses(&m.filter) || m.agg.field() == Some(f))
            })
            || self.anchors.as_ref().is_some_and(|a| uses(&a.filter))
    }
    /// The window whose hours this plan reads: its range, and the creation
    /// window.
    pub fn hull(&self) -> Window {
        match self.created {
            Some(c) => Window {
                since: c.since.min(self.range.since),
                until: c.until.max(self.range.until),
            },
            None => self.range,
        }
    }
    /// The window where creations are looked for.
    pub fn creation_window(&self) -> Window {
        self.created.unwrap_or(self.range)
    }
}

impl Filter {
    /// Trade fields read by this filter.
    pub fn trade_fields(&self) -> Box<dyn Iterator<Item = Field> + '_> {
        match self {
            Filter::And(v) | Filter::Or(v) => Box::new(v.iter().flat_map(|f| f.trade_fields())),
            Filter::Not(f) => f.trade_fields(),
            Filter::Cmp(Subject::Trade(f), ..)
            | Filter::In(Subject::Trade(f), ..)
            | Filter::Bits(f, ..) => Box::new(std::iter::once(*f)),
            _ => Box::new(std::iter::empty()),
        }
    }
}

/// A plan the reader refuses: `invalid_plan` (or `invalid_window`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlanError {
    pub code: &'static str,
    pub message: String,
}
impl std::fmt::Display for PlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for PlanError {}

fn bad(path: &str, message: impl std::fmt::Display) -> PlanError {
    PlanError {
        code: codes::INVALID_PLAN,
        message: if path.is_empty() {
            message.to_string()
        } else {
            format!("{path}: {message}")
        },
    }
}

type R<T> = Result<T, PlanError>;

/// A duration: milliseconds (a positive integer), or text `"<n>ms"`,
/// `"<n>s"`, `"<n>m"`, `"<n>h"`, `"<n>d"`.
pub fn duration_ms(v: &Value) -> Option<i64> {
    if let Some(n) = v.as_i64() {
        return (n > 0).then_some(n);
    }
    let s = v.as_str()?;
    let (digits, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit())?);
    let n: i64 = digits.parse().ok().filter(|n| *n > 0)?;
    let scale = match unit {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => HOUR_MS,
        "d" => DAY_MS,
        _ => return None,
    };
    n.checked_mul(scale).filter(|v| *v <= 366 * DAY_MS)
}

fn object<'a>(v: &'a Value, path: &str, allowed: &[&str]) -> R<&'a Map<String, Value>> {
    let o = v
        .as_object()
        .ok_or_else(|| bad(path, "expected an object"))?;
    if let Some(k) = o.keys().find(|k| !allowed.contains(&k.as_str())) {
        return Err(bad(
            path,
            format!("unknown field \"{k}\" (allowed: {})", allowed.join(", ")),
        ));
    }
    Ok(o)
}

fn time(v: &Value, path: &str) -> R<i64> {
    v.as_f64()
        .filter(|n| n.is_finite() && *n >= 0.0 && *n < 9.0e15 && n.fract() == 0.0)
        .map(|n| n as i64)
        .ok_or_else(|| bad(path, "expected milliseconds since the epoch (an integer)"))
}

/// `{since, until?}` or `{last, until?}`; `until` defaults to `now`.
fn window(v: &Value, path: &str, now: i64) -> R<Window> {
    let o = object(v, path, &["since", "until", "last"])?;
    let until = match o.get("until") {
        Some(u) => time(u, &format!("{path}.until"))?,
        None => now,
    };
    let since = match (o.get("since"), o.get("last")) {
        (Some(s), None) => time(s, &format!("{path}.since"))?,
        (None, Some(l)) => {
            let d = duration_ms(l).ok_or_else(|| {
                bad(
                    &format!("{path}.last"),
                    "expected a duration such as \"15m\", \"6h\" or \"30d\"",
                )
            })?;
            until.saturating_sub(d).max(0)
        }
        _ => return Err(bad(path, "give exactly one of since and last")),
    };
    if until <= since || until - since > MAX_WINDOW_MS {
        return Err(PlanError {
            code: "invalid_window",
            message: format!(
                "{path}: the window must be non-empty and span at most 31 days (since {since}, until {until})"
            ),
        });
    }
    Ok(Window { since, until })
}

fn address(v: &Value, path: &str) -> R<String> {
    let s = v
        .as_str()
        .ok_or_else(|| bad(path, "expected an address (text)"))?;
    if s.is_empty() || s.len() > 64 {
        return Err(bad(path, "expected an address (1 to 64 characters)"));
    }
    Ok(s.to_owned())
}

/// What a filter may name.
struct Scope<'a> {
    /// `where`: trade fields (and stage measures).
    trade: bool,
    stages: &'a [Stage],
    /// `having`: keys and measures.
    keys: &'a [GroupKey],
    measures: &'a [Measure],
}

fn lit(subject: Subject, scope: &Scope, v: &Value, path: &str) -> R<Lit> {
    let num = |v: &Value| {
        v.as_f64()
            .filter(|n| n.is_finite())
            .map(Lit::Num)
            .ok_or_else(|| bad(path, "expected a finite number"))
    };
    let int = |v: &Value| -> R<Lit> {
        if let Some(n) = v.as_u64() {
            return Ok(Lit::Int(n as u128));
        }
        if let Some(s) = v.as_str()
            && !s.is_empty()
            && s.len() <= 39
            && s.bytes().all(|b| b.is_ascii_digit())
            && let Ok(n) = s.parse::<u128>()
        {
            return Ok(Lit::Int(n));
        }
        if let Some(f) = v.as_f64()
            && f.is_finite()
        {
            // A non-integer or negative bound of an integer field compares
            // as a float (`quoteRaw > 0.5`).
            return Ok(Lit::Num(f));
        }
        Err(bad(
            path,
            "expected a number, or an integer as decimal text (exact beyond 2^53)",
        ))
    };
    let field_lit = |f: Field| -> R<Lit> {
        match f {
            Field::Side => match v.as_str() {
                Some("buy") => Ok(Lit::Code(0)),
                Some("sell") => Ok(Lit::Code(1)),
                _ => Err(bad(path, "side is \"buy\" or \"sell\"")),
            },
            Field::Protocol => match v.as_str() {
                Some("pumpfun") => Ok(Lit::Code(0)),
                Some("pumpswap") => Ok(Lit::Code(1)),
                Some("meteora-dbc") => Ok(Lit::Code(2)),
                Some("meteora-damm-v2") => Ok(Lit::Code(3)),
                _ => Err(bad(
                    path,
                    "protocol is \"pumpfun\", \"pumpswap\", \"meteora-dbc\" or \"meteora-damm-v2\"",
                )),
            },
            // `"SOL"` names the SOL mint, as `quote` does.
            Field::QuoteMint if v.as_str() == Some("SOL") => Ok(Lit::Text(SOL_MINT.into())),
            Field::Token | Field::Trader | Field::QuoteMint => Ok(Lit::Text(address(v, path)?)),
            Field::MarketFlags | Field::OrderFlags | Field::SignalFlags => v
                .as_u64()
                .filter(|n| *n <= 0xffff)
                .map(|n| Lit::Int(n as u128))
                .ok_or_else(|| bad(path, "expected an integer of flag bits")),
            Field::IsCreator => v
                .as_bool()
                .map(Lit::Bool)
                .ok_or_else(|| bad(path, "expected true or false")),
            Field::QuoteRaw | Field::TokenRaw => int(v),
            Field::Stage(s, m) => match scope.stages[s].measures[m].agg.kind() {
                Kind::Int => int(v),
                _ => num(v),
            },
            _ => num(v),
        }
    };
    match subject {
        Subject::Trade(f) => field_lit(f),
        Subject::Key(k) => match scope.keys[k] {
            GroupKey::Token => field_lit(Field::Token),
            GroupKey::Trader => field_lit(Field::Trader),
            GroupKey::QuoteMint => field_lit(Field::QuoteMint),
            GroupKey::Side => field_lit(Field::Side),
            GroupKey::Protocol => field_lit(Field::Protocol),
            GroupKey::Time(_) | GroupKey::Age(_) => num(v),
        },
        Subject::Measure(m) => match scope.measures[m].agg.kind() {
            Kind::Int => int(v),
            _ => num(v),
        },
    }
}

fn subject(name: &str, scope: &Scope, path: &str) -> R<Subject> {
    if scope.trade {
        if let Some(f) = Field::of(name) {
            return Ok(Subject::Trade(f));
        }
        if let Some((s, m)) = name.split_once('.') {
            let si = scope
                .stages
                .iter()
                .position(|x| x.name == s)
                .ok_or_else(|| bad(path, format!("no stage named \"{s}\" in with")))?;
            let mi = scope.stages[si]
                .measures
                .iter()
                .position(|x| x.name == m)
                .ok_or_else(|| bad(path, format!("stage \"{s}\" has no measure \"{m}\"")))?;
            return Ok(Subject::Trade(Field::Stage(si, mi)));
        }
        let names: Vec<&str> = Field::TRADE.iter().map(|f| f.name()).collect();
        return Err(bad(
            path,
            format!(
                "unknown trade field \"{name}\" (fields: {}, or \"<stage>.<measure>\")",
                names.join(", ")
            ),
        ));
    }
    if let Some(m) = scope.measures.iter().position(|m| m.name == name) {
        return Ok(Subject::Measure(m));
    }
    if let Some(k) = scope.keys.iter().position(|k| k.name() == name) {
        return Ok(Subject::Key(k));
    }
    Err(bad(
        path,
        format!("\"{name}\" is neither a measure nor a groupBy key of this plan"),
    ))
}

fn ordered(subject: Subject, scope: &Scope) -> bool {
    match subject {
        Subject::Trade(f) => f.numeric() || matches!(f, Field::Stage(..)),
        Subject::Key(k) => matches!(scope.keys[k], GroupKey::Time(_) | GroupKey::Age(_)),
        Subject::Measure(_) => true,
    }
}

fn filter(v: &Value, scope: &Scope, path: &str, nodes: &mut usize) -> R<Filter> {
    let o = v
        .as_object()
        .ok_or_else(|| bad(path, "expected a filter object"))?;
    let mut all = Vec::new();
    for (k, x) in o {
        *nodes += 1;
        if *nodes > MAX_FILTER_NODES {
            return Err(bad(
                path,
                format!("more than {MAX_FILTER_NODES} conditions in the plan's filters"),
            ));
        }
        let p = format!("{path}.{k}");
        match k.as_str() {
            "and" | "or" => {
                let list = x
                    .as_array()
                    .filter(|a| !a.is_empty())
                    .ok_or_else(|| bad(&p, "expected a non-empty array of filters"))?;
                let fs = list
                    .iter()
                    .enumerate()
                    .map(|(i, f)| filter(f, scope, &format!("{p}[{i}]"), nodes))
                    .collect::<R<Vec<_>>>()?;
                all.push(if k == "and" {
                    Filter::And(fs)
                } else {
                    Filter::Or(fs)
                });
            }
            "not" => all.push(Filter::Not(Box::new(filter(x, scope, &p, nodes)?))),
            name => {
                let s = subject(name, scope, &p)?;
                match x {
                    Value::Object(ops) => {
                        if ops.is_empty() {
                            return Err(bad(&p, "expected at least one comparison"));
                        }
                        for (op, val) in ops {
                            let q = format!("{p}.{op}");
                            let cmp = match op.as_str() {
                                "eq" => Some(Cmp::Eq),
                                "ne" => Some(Cmp::Ne),
                                "gt" => Some(Cmp::Gt),
                                "gte" => Some(Cmp::Gte),
                                "lt" => Some(Cmp::Lt),
                                "lte" => Some(Cmp::Lte),
                                "in" | "notIn" => None,
                                "hasAll" | "hasAny" | "hasNone" => {
                                    let Subject::Trade(f) = s else {
                                        return Err(bad(
                                            &q,
                                            "bit tests apply to marketFlags and orderFlags",
                                        ));
                                    };
                                    if !f.flags() {
                                        return Err(bad(
                                            &q,
                                            "bit tests apply to marketFlags and orderFlags",
                                        ));
                                    }
                                    let mask = val
                                        .as_u64()
                                        .filter(|m| *m > 0 && *m <= 0xffff)
                                        .ok_or_else(|| {
                                            bad(&q, "expected a mask of flag bits (an integer)")
                                        })?;
                                    let op = match op.as_str() {
                                        "hasAll" => Bits::All,
                                        "hasAny" => Bits::Any,
                                        _ => Bits::None,
                                    };
                                    all.push(Filter::Bits(f, op, mask));
                                    continue;
                                }
                                _ => {
                                    return Err(bad(
                                        &q,
                                        "unknown comparison (eq, ne, gt, gte, lt, lte, in, notIn, hasAll, hasAny, hasNone)",
                                    ));
                                }
                            };
                            match cmp {
                                Some(c) => {
                                    if !matches!(c, Cmp::Eq | Cmp::Ne) && !ordered(s, scope) {
                                        return Err(bad(
                                            &q,
                                            "this field compares with eq, ne, in or notIn only",
                                        ));
                                    }
                                    all.push(Filter::Cmp(s, c, lit(s, scope, val, &q)?));
                                }
                                None => {
                                    let list = val
                                        .as_array()
                                        .filter(|a| a.len() <= MAX_IN_VALUES)
                                        .ok_or_else(|| {
                                            bad(&q, format!("expected an array of at most {MAX_IN_VALUES} values"))
                                        })?;
                                    let vals = list
                                        .iter()
                                        .enumerate()
                                        .map(|(i, x)| lit(s, scope, x, &format!("{q}[{i}]")))
                                        .collect::<R<Vec<_>>>()?;
                                    all.push(Filter::In(s, vals, op == "notIn"));
                                }
                            }
                        }
                    }
                    other => all.push(Filter::Cmp(s, Cmp::Eq, lit(s, scope, other, &p)?)),
                }
            }
        }
    }
    if all.is_empty() {
        return Err(bad(path, "an empty filter"));
    }
    Ok(if all.len() == 1 {
        all.pop().unwrap()
    } else {
        Filter::And(all)
    })
}

fn measure_field(v: &Value, path: &str, distinct: bool) -> R<Field> {
    let name = v
        .as_str()
        .ok_or_else(|| bad(path, "expected a field name"))?;
    let f = Field::of(name).ok_or_else(|| bad(path, format!("unknown field \"{name}\"")))?;
    if distinct {
        if !f.address() {
            return Err(bad(path, "countDistinct counts token, trader or quoteMint"));
        }
    } else if !f.numeric() {
        return Err(bad(
            path,
            "expected a numeric field (quoteRaw, tokenRaw, quoteAmount, tokenAmount, execPrice, timeMs, ageMs)",
        ));
    }
    Ok(f)
}

const AGGS: [&str; 11] = [
    "count",
    "countDistinct",
    "sum",
    "min",
    "max",
    "avg",
    "first",
    "last",
    "ratio",
    "anchor",
    "asOf",
];
/// Keys of a measure besides its aggregate.
const MEASURE_OPTS: [&str; 5] = ["where", "window", "offsetMs", "direction", "withinMs"];

fn measures(v: &Value, path: &str, scope_stages: &[Stage], nodes: &mut usize) -> R<Vec<Measure>> {
    let o = v
        .as_object()
        .ok_or_else(|| bad(path, "expected an object of named measures"))?;
    if o.is_empty() || o.len() > MAX_MEASURES {
        return Err(bad(path, format!("1 to {MAX_MEASURES} measures")));
    }
    // Names first: ratios name other measures.
    let names: Vec<&String> = o.keys().collect();
    for n in &names {
        if n.is_empty()
            || n.len() > 64
            || n.contains('.')
            || n.contains('@')
            || matches!(
                n.as_str(),
                "token"
                    | "trader"
                    | "quoteMint"
                    | "side"
                    | "protocol"
                    | "time"
                    | "age"
                    | "and"
                    | "or"
                    | "not"
            )
        {
            return Err(bad(
                &format!("{path}.{n}"),
                "a measure name has 1 to 64 characters, no dot nor @ (asOf offsets name their columns name@offset), and is not a key name (token, trader, quoteMint, side, protocol, time, age) or and/or/not",
            ));
        }
    }
    // Built with ratio names, then sorted by name, then ratios resolved.
    let mut out: Vec<(Measure, Option<[String; 2]>)> = Vec::new();
    for (name, m) in o {
        let p = format!("{path}.{name}");
        let mo = m.as_object().ok_or_else(|| {
            bad(
                &p,
                "expected a measure object such as {\"sum\": \"quoteAmount\"}",
            )
        })?;
        let ops: Vec<&str> = mo
            .keys()
            .map(String::as_str)
            .filter(|k| AGGS.contains(k))
            .collect();
        if let Some(k) = mo
            .keys()
            .find(|k| !AGGS.contains(&k.as_str()) && !MEASURE_OPTS.contains(&k.as_str()))
        {
            return Err(bad(
                &p,
                format!(
                    "unknown field \"{k}\" (one of {}, and {})",
                    AGGS.join(", "),
                    MEASURE_OPTS.join(", ")
                ),
            ));
        }
        let [op] = ops.as_slice() else {
            return Err(bad(&p, format!("exactly one of {}", AGGS.join(", "))));
        };
        let q = format!("{p}.{op}");
        let arg = &mo[*op];
        let as_of = *op == "asOf";
        if !as_of
            && let Some(k) = ["offsetMs", "direction", "withinMs"]
                .iter()
                .find(|k| mo.contains_key(**k))
        {
            return Err(bad(&p, format!("{k} belongs to an asOf measure")));
        }
        let mut ratio = None;
        let mut aggs: Vec<(String, Agg)> = Vec::new();
        match *op {
            "count" => {
                if arg != &Value::Bool(true) {
                    return Err(bad(&q, "write {\"count\": true}"));
                }
                aggs.push((name.clone(), Agg::Count));
            }
            "countDistinct" => aggs.push((
                name.clone(),
                Agg::CountDistinct(measure_field(arg, &q, true)?),
            )),
            "sum" => aggs.push((name.clone(), Agg::Sum(measure_field(arg, &q, false)?))),
            "min" => aggs.push((name.clone(), Agg::Min(measure_field(arg, &q, false)?))),
            "max" => aggs.push((name.clone(), Agg::Max(measure_field(arg, &q, false)?))),
            "avg" => aggs.push((name.clone(), Agg::Avg(measure_field(arg, &q, false)?))),
            "first" => aggs.push((name.clone(), Agg::First(measure_field(arg, &q, false)?))),
            "last" => aggs.push((name.clone(), Agg::Last(measure_field(arg, &q, false)?))),
            "anchor" => aggs.push((name.clone(), Agg::Anchor(measure_field(arg, &q, false)?))),
            "asOf" => {
                let field = measure_field(arg, &q, false)?;
                let after = match mo.get("direction").map(|d| d.as_str()) {
                    None | Some(Some("before")) => false,
                    Some(Some("after")) => true,
                    _ => {
                        return Err(bad(
                            &format!("{p}.direction"),
                            "\"before\" (default) or \"after\"",
                        ));
                    }
                };
                let within_ms = match mo.get("withinMs") {
                    None => MAX_ANCHOR_REACH_MS,
                    Some(w) => w
                        .as_i64()
                        .filter(|w| (1..=MAX_ANCHOR_REACH_MS).contains(w))
                        .ok_or_else(|| bad(&format!("{p}.withinMs"), "1 to 3 600 000 ms"))?,
                };
                let offset = |v: &Value| {
                    v.as_i64()
                        .filter(|o| o.abs() <= MAX_ANCHOR_REACH_MS)
                        .ok_or_else(|| bad(&format!("{p}.offsetMs"), "an offset in ms from the anchor, within an hour each way, or an array of them"))
                };
                match mo.get("offsetMs") {
                    None => return Err(bad(&p, "an asOf measure needs offsetMs")),
                    Some(Value::Array(a)) => {
                        if a.is_empty() || a.len() > 8 {
                            return Err(bad(&format!("{p}.offsetMs"), "1 to 8 offsets"));
                        }
                        for x in a {
                            let o = offset(x)?;
                            aggs.push((
                                format!("{name}@{o}"),
                                Agg::AsOf {
                                    field,
                                    offset_ms: o,
                                    after,
                                    within_ms,
                                },
                            ));
                        }
                    }
                    Some(x) => {
                        let o = offset(x)?;
                        aggs.push((
                            name.clone(),
                            Agg::AsOf {
                                field,
                                offset_ms: o,
                                after,
                                within_ms,
                            },
                        ));
                    }
                }
            }
            "ratio" => {
                let pair = arg
                    .as_array()
                    .filter(|a| a.len() == 2)
                    .ok_or_else(|| bad(&q, "expected [numerator, denominator] measure names"))?;
                let mut names2 = [String::new(), String::new()];
                for (i, x) in pair.iter().enumerate() {
                    names2[i] = x
                        .as_str()
                        .ok_or_else(|| bad(&q, "expected measure names"))?
                        .to_owned();
                }
                if mo.contains_key("where") || mo.contains_key("window") {
                    return Err(bad(&p, "a ratio has no where nor window (its measures do)"));
                }
                ratio = Some(names2);
                aggs.push((name.clone(), Agg::Ratio(0, 0)));
            }
            _ => unreachable!(),
        };
        let scope = Scope {
            trade: true,
            stages: scope_stages,
            keys: &[],
            measures: &[],
        };
        let filter = mo
            .get("where")
            .map(|w| filter(w, &scope, &format!("{p}.where"), nodes))
            .transpose()?;
        let window = match mo.get("window") {
            None => None,
            Some(w) => {
                let wp = format!("{p}.window");
                let pair = w
                    .as_array()
                    .filter(|a| a.len() == 2)
                    .and_then(|a| Some((a[0].as_i64()?, a[1].as_i64()?)))
                    .ok_or_else(|| bad(&wp, "expected [fromMs, toMs] around the anchor"))?;
                if pair.0 >= pair.1 || pair.0 < -MAX_ANCHOR_REACH_MS || pair.1 > MAX_ANCHOR_REACH_MS
                {
                    return Err(bad(&wp, "fromMs < toMs, both within an hour of the anchor"));
                }
                if matches!(aggs[0].1, Agg::Anchor(_) | Agg::AsOf { .. }) {
                    return Err(bad(&wp, "anchor and asOf measures take no window"));
                }
                Some(pair)
            }
        };
        if matches!(aggs[0].1, Agg::Anchor(_)) && filter.is_some() {
            return Err(bad(&p, "an anchor measure has no where (the anchors have)"));
        }
        for (n, agg) in aggs {
            out.push((
                Measure {
                    name: n,
                    agg,
                    filter: filter.clone(),
                    window,
                },
                ratio.clone(),
            ));
        }
    }
    if out.len() > MAX_MEASURES {
        return Err(bad(
            path,
            format!("1 to {MAX_MEASURES} measures (offsets lists count each)"),
        ));
    }
    out.sort_by(|a, b| a.0.name.cmp(&b.0.name));
    let names: Vec<String> = out.iter().map(|m| m.0.name.clone()).collect();
    // Column names are unique (an offset listed twice names one column twice).
    if let Some(w) = names.windows(2).find(|w| w[0] == w[1]) {
        return Err(bad(
            path,
            format!(
                "column \"{}\" is named twice: list each asOf offset once",
                w[0]
            ),
        ));
    }
    let mut done = Vec::with_capacity(out.len());
    for (mut m, r) in out.clone() {
        if let Some([a, b]) = r {
            let q = format!("{path}.{}.ratio", m.name);
            let mut idx = [0usize; 2];
            for (i, n) in [a, b].iter().enumerate() {
                let j = names
                    .iter()
                    .position(|x| x == n)
                    .ok_or_else(|| bad(&q, format!("no measure named \"{n}\"")))?;
                if out[j].1.is_some() {
                    return Err(bad(&q, "a ratio divides measures that are not ratios"));
                }
                idx[i] = j;
            }
            m.agg = Agg::Ratio(idx[0], idx[1]);
        }
        done.push(m);
    }
    Ok(done)
}

fn parse_keys(v: &Value, path: &str, range: Window) -> R<Vec<GroupKey>> {
    let a = v
        .as_array()
        .ok_or_else(|| bad(path, "expected an array of keys"))?;
    if a.len() > MAX_GROUP_KEYS {
        return Err(bad(path, format!("at most {MAX_GROUP_KEYS} keys")));
    }
    let mut keys: Vec<GroupKey> = Vec::new();
    for (i, k) in a.iter().enumerate() {
        let p = format!("{path}[{i}]");
        let key = match k {
            Value::String(s) => match s.as_str() {
                "token" => GroupKey::Token,
                "trader" => GroupKey::Trader,
                "quoteMint" => GroupKey::QuoteMint,
                "side" => GroupKey::Side,
                "protocol" => GroupKey::Protocol,
                _ => {
                    return Err(bad(
                        &p,
                        "a key is token, trader, quoteMint, side, protocol, {\"time\": \"1m\"} or {\"age\": \"1m\"}",
                    ));
                }
            },
            Value::Object(o) if o.len() == 1 => {
                let (name, d) = o.iter().next().unwrap();
                let ms = duration_ms(d)
                    .filter(|ms| *ms >= MIN_BUCKET_MS)
                    .ok_or_else(|| {
                        bad(
                            &format!("{p}.{name}"),
                            "expected a bucket width of 1s or more, such as \"1m\", \"5m\", \"1h\" or \"1d\"",
                        )
                    })?;
                match name.as_str() {
                    "time" => {
                        if (range.until - range.since) / ms > 2_000_000 {
                            return Err(bad(&p, "more than 2 000 000 time buckets in the range"));
                        }
                        GroupKey::Time(ms)
                    }
                    "age" => GroupKey::Age(ms),
                    _ => return Err(bad(&p, "a bucket key is {\"time\": …} or {\"age\": …}")),
                }
            }
            _ => {
                return Err(bad(
                    &p,
                    "a key is token, trader, quoteMint, side, protocol, {\"time\": \"1m\"} or {\"age\": \"1m\"}",
                ));
            }
        };
        if keys.iter().any(|x| x.name() == key.name()) {
            return Err(bad(&p, format!("key {} given twice", key.name())));
        }
        keys.push(key);
    }
    Ok(keys)
}

const PLAN_FIELDS: [&str; 14] = [
    "range",
    "tokens",
    "created",
    "quote",
    "where",
    "groupBy",
    "measures",
    "having",
    "top",
    "orderBy",
    "limit",
    "allowPartial",
    "with",
    "anchors",
];

fn plan(v: &Value, path: &str, now: i64) -> R<Plan> {
    let o = object(v, path, &PLAN_FIELDS)?;
    let p = |k: &str| {
        if path.is_empty() {
            k.to_owned()
        } else {
            format!("{path}.{k}")
        }
    };
    let range = window(
        o.get("range")
            .ok_or_else(|| bad(path, "range is required ({since, until} or {last})"))?,
        &p("range"),
        now,
    )?;
    let tokens = o
        .get("tokens")
        .map(|t| -> R<Vec<String>> {
            let a = t
                .as_array()
                .filter(|a| !a.is_empty() && a.len() <= MAX_TOKENS)
                .ok_or_else(|| bad(&p("tokens"), format!("1 to {MAX_TOKENS} mints")))?;
            let mut v = a
                .iter()
                .enumerate()
                .map(|(i, x)| address(x, &format!("{}[{i}]", p("tokens"))))
                .collect::<R<Vec<_>>>()?;
            v.sort();
            v.dedup();
            Ok(v)
        })
        .transpose()?;
    let created = o
        .get("created")
        .map(|c| window(c, &p("created"), now))
        .transpose()?;
    if let Some(c) = created {
        let hull = Window {
            since: c.since.min(range.since),
            until: c.until.max(range.until),
        };
        if hull.until - hull.since > MAX_WINDOW_MS {
            return Err(PlanError {
                code: "invalid_window",
                message: format!(
                    "{}: range and created together span at most 31 days",
                    p("created")
                ),
            });
        }
    }
    let quote = match o.get("quote") {
        None => Quote::Mint(SOL_MINT.into()),
        Some(Value::String(s)) if s == "SOL" => Quote::Mint(SOL_MINT.into()),
        Some(Value::String(s)) if s == "auto" => Quote::Auto,
        Some(Value::String(s)) if s == "any" => Quote::Any,
        Some(q) => Quote::Mint(address(q, &p("quote"))?),
    };
    let mut nodes = 0usize;
    // Stages first: the plan's filters can name their measures.
    let mut stages: Vec<Stage> = Vec::new();
    if let Some(w) = o.get("with") {
        let wo = w
            .as_object()
            .filter(|x| !x.is_empty() && x.len() <= MAX_STAGES)
            .ok_or_else(|| bad(&p("with"), format!("1 to {MAX_STAGES} named stages")))?;
        for (name, s) in wo {
            let sp = format!("{}.{name}", p("with"));
            if name.is_empty() || name.len() > 64 || name.contains('.') || Field::of(name).is_some()
            {
                return Err(bad(
                    &sp,
                    "a stage name has 1 to 64 characters, no dot, and is not a trade field",
                ));
            }
            let so = object(s, &sp, &["where", "measures", "having"])?;
            let none: [Stage; 0] = [];
            let scope = Scope {
                trade: true,
                stages: &none,
                keys: &[],
                measures: &[],
            };
            let stage_filter = so
                .get("where")
                .map(|f| filter(f, &scope, &format!("{sp}.where"), &mut nodes))
                .transpose()?;
            let ms = measures(
                so.get("measures")
                    .ok_or_else(|| bad(&sp, "measures is required"))?,
                &format!("{sp}.measures"),
                &none,
                &mut nodes,
            )?;
            // A stage measures each token over the plan's range: nothing
            // around an anchor.
            if let Some(m) = ms
                .iter()
                .find(|m| matches!(m.agg, Agg::Anchor(_) | Agg::AsOf { .. }) || m.window.is_some())
            {
                return Err(bad(
                    &format!("{sp}.measures.{}", m.name.split('@').next().unwrap_or("")),
                    "a with stage measures each token over the range: anchor, asOf and window measures belong to a plan with anchors",
                ));
            }
            let keys = [GroupKey::Token];
            let hscope = Scope {
                trade: false,
                stages: &none,
                keys: &keys,
                measures: &ms,
            };
            let having = so
                .get("having")
                .map(|f| filter(f, &hscope, &format!("{sp}.having"), &mut nodes))
                .transpose()?;
            stages.push(Stage {
                name: name.clone(),
                filter: stage_filter,
                measures: ms,
                having,
            });
        }
    }
    let scope = Scope {
        trade: true,
        stages: &stages,
        keys: &[],
        measures: &[],
    };
    let filter_ = o
        .get("where")
        .map(|f| filter(f, &scope, &p("where"), &mut nodes))
        .transpose()?;
    let mut group_by = o
        .get("groupBy")
        .map(|g| parse_keys(g, &p("groupBy"), range))
        .transpose()?
        .unwrap_or_default();
    let anchors = o
        .get("anchors")
        .map(|a| -> R<Anchors> {
            let ap = p("anchors");
            let ao = object(a, &ap, &["by", "where", "pick"])?;
            let keys = parse_keys(
                ao.get("by")
                    .ok_or_else(|| bad(&ap, "by is required (keys of one anchor, with token)"))?,
                &format!("{ap}.by"),
                range,
            )?;
            if !keys.contains(&GroupKey::Token)
                || keys
                    .iter()
                    .any(|k| matches!(k, GroupKey::Time(_) | GroupKey::Age(_)))
            {
                return Err(bad(
                    &format!("{ap}.by"),
                    "anchor keys include token, and no time or age bucket",
                ));
            }
            // Only the first: the last of a group is known once every trade
            // is read, while its measures look up to an hour past it.
            match ao.get("pick").map(Value::as_str) {
                None | Some(Some("first")) => {}
                Some(Some("last")) => {
                    return Err(bad(
                        &format!("{ap}.pick"),
                        "pick \"last\" is not supported: anchors are the first trade of each group in its token's sequence (\"first\", the default)",
                    ));
                }
                _ => {
                    return Err(bad(
                        &format!("{ap}.pick"),
                        "\"first\" (the default): the first trade of each group in its token's sequence",
                    ));
                }
            }
            let filter = ao
                .get("where")
                .map(|f| filter(f, &scope, &format!("{ap}.where"), &mut nodes))
                .transpose()?;
            Ok(Anchors { keys, filter })
        })
        .transpose()?;
    if let Some(a) = &anchors {
        if o.contains_key("groupBy") && group_by != a.keys {
            return Err(bad(
                &p("groupBy"),
                "a plan with anchors has one row per anchor: groupBy is anchors.by (or left out)",
            ));
        }
        group_by = a.keys.clone();
    }
    let measures = measures(
        o.get("measures")
            .ok_or_else(|| bad(path, "measures is required"))?,
        &p("measures"),
        &stages,
        &mut nodes,
    )?;
    let hscope = Scope {
        trade: false,
        stages: &stages,
        keys: &group_by,
        measures: &measures,
    };
    let having = o
        .get("having")
        .map(|f| filter(f, &hscope, &p("having"), &mut nodes))
        .transpose()?;
    let resolve = |name: &str, path: &str| -> R<OrderBy> {
        if let Some(m) = measures.iter().position(|m| m.name == name) {
            return Ok(OrderBy::Measure(m, false));
        }
        if let Some(k) = group_by.iter().position(|k| k.name() == name) {
            return Ok(OrderBy::Key(k, false));
        }
        Err(bad(
            path,
            format!("\"{name}\" is neither a measure nor a groupBy key"),
        ))
    };
    let top =
        o.get("top")
            .map(|t| -> R<Top> {
                let tp = p("top");
                let to = object(t, &tp, &["by", "n", "per"])?;
                let by = match to.get("by").and_then(Value::as_str) {
                    Some(n) => measures.iter().position(|m| m.name == n).ok_or_else(|| {
                        bad(&format!("{tp}.by"), format!("no measure named \"{n}\""))
                    })?,
                    None => return Err(bad(&format!("{tp}.by"), "expected a measure name")),
                };
                let n = to
                    .get("n")
                    .and_then(Value::as_u64)
                    .filter(|n| (1..=MAX_TOP as u64).contains(n))
                    .ok_or_else(|| bad(&format!("{tp}.n"), format!("1 to {MAX_TOP}")))?
                    as usize;
                let per = match to.get("per") {
                    None => Vec::new(),
                    Some(v) => v
                        .as_array()
                        .ok_or_else(|| bad(&format!("{tp}.per"), "expected key names"))?
                        .iter()
                        .map(|k| {
                            let name = k.as_str().unwrap_or("");
                            group_by
                                .iter()
                                .position(|g| g.name() == name)
                                .ok_or_else(|| {
                                    bad(
                                        &format!("{tp}.per"),
                                        format!("\"{name}\" is not a groupBy key"),
                                    )
                                })
                        })
                        .collect::<R<Vec<_>>>()?,
                };
                Ok(Top { by, n, per })
            })
            .transpose()?;
    let order_by = match o.get("orderBy") {
        None => Vec::new(),
        Some(v) => {
            let op = p("orderBy");
            let a = v
                .as_array()
                .filter(|a| a.len() <= 8)
                .ok_or_else(|| bad(&op, "expected at most 8 entries"))?;
            a.iter()
                .enumerate()
                .map(|(i, e)| {
                    let ep = format!("{op}[{i}]");
                    let (name, desc) = match e {
                        Value::String(s) => (s.as_str(), false),
                        Value::Object(_) => {
                            let eo = object(e, &ep, &["by", "desc"])?;
                            let name = eo
                                .get("by")
                                .and_then(Value::as_str)
                                .ok_or_else(|| bad(&ep, "expected {by, desc?}"))?;
                            let desc = match eo.get("desc") {
                                None => false,
                                Some(Value::Bool(b)) => *b,
                                _ => {
                                    return Err(bad(
                                        &format!("{ep}.desc"),
                                        "expected true or false",
                                    ));
                                }
                            };
                            (name, desc)
                        }
                        _ => return Err(bad(&ep, "expected a name or {by, desc?}")),
                    };
                    Ok(match resolve(name, &ep)? {
                        OrderBy::Measure(m, _) => OrderBy::Measure(m, desc),
                        OrderBy::Key(k, _) => OrderBy::Key(k, desc),
                    })
                })
                .collect::<R<Vec<_>>>()?
        }
    };
    let limit = o
        .get("limit")
        .map(|l| {
            l.as_u64()
                .filter(|n| (1..=MAX_RESULT_ROWS as u64).contains(n))
                .map(|n| n as usize)
                .ok_or_else(|| bad(&p("limit"), format!("1 to {MAX_RESULT_ROWS}")))
        })
        .transpose()?;
    let allow_partial = match o.get("allowPartial") {
        None => false,
        Some(Value::Bool(b)) => *b,
        _ => return Err(bad(&p("allowPartial"), "expected true or false")),
    };
    // Measures fit the plan: with anchors, each reads the anchor, an as-of
    // trade or a window around it; without, none does.
    for m in &measures {
        let mp = format!("{}.{}", p("measures"), m.name);
        let around = matches!(m.agg, Agg::Anchor(_) | Agg::AsOf { .. }) || m.window.is_some();
        match (&anchors, around, m.agg) {
            (_, _, Agg::Ratio(..)) => {}
            (None, true, _) => {
                return Err(bad(
                    &mp,
                    "anchor, asOf and window measures need anchors in the plan",
                ));
            }
            (Some(_), false, _) => {
                return Err(bad(
                    &mp,
                    "in a plan with anchors, a measure reads the anchor ({\"anchor\": field}), the token's trade as of a time ({\"asOf\": field, \"offsetMs\": n}), or its trades in a window ({\"sum\": field, \"window\": [fromMs, toMs]}); measure the groups themselves in another plan of the call",
                ));
            }
            _ => {}
        }
    }
    if anchors.is_some() && quote == Quote::Auto {
        return Err(bad(
            &p("quote"),
            "quote \"auto\" chooses a quote per token once every trade is read: with anchors, pick a quote (SOL by default) or \"any\"",
        ));
    }
    if anchors.is_some() && !stages.is_empty() {
        return Err(bad(
            path,
            "a plan with anchors has no with stages (run them in another plan of the call)",
        ));
    }
    let plan = Plan {
        range,
        tokens,
        created,
        quote,
        filter: filter_,
        group_by,
        measures,
        having,
        top,
        order_by,
        limit,
        allow_partial,
        stages,
        anchors,
    };
    check_quote(&plan, path)?;
    Ok(plan)
}

/// `quote: "any"` sums quote amounts only per quote; `quote: "auto"`
/// chooses a quote per token, so it needs the token as a key.
fn check_quote(plan: &Plan, path: &str) -> R<()> {
    let by_token = plan.group_by.contains(&GroupKey::Token);
    let by_quote = plan.group_by.contains(&GroupKey::QuoteMint);
    let in_quote = |ms: &[Measure]| {
        ms.iter()
            .any(|m| m.agg.field().is_some_and(Field::in_quote))
    };
    match plan.quote {
        Quote::Any if !by_quote && in_quote(&plan.measures) => Err(bad(
            path,
            "quote \"any\" mixes currencies: measure quote amounts only with quoteMint in groupBy (or pick a quote)",
        )),
        Quote::Any if plan.stages.iter().any(|s| in_quote(&s.measures)) => Err(bad(
            path,
            "quote \"any\" mixes currencies: stages cannot measure quote amounts with it",
        )),
        Quote::Auto if !by_token => Err(bad(
            path,
            "quote \"auto\" chooses a quote per token: put token in groupBy",
        )),
        _ => Ok(()),
    }
}

/// Parses a call's argument: one plan, or an array of up to [`MAX_PLANS`]
/// plans run over one read. `now`: the call's clock (relative windows).
pub fn parse(v: &Value, now: i64) -> Result<Vec<Plan>, PlanError> {
    match v {
        Value::Array(a) => {
            if a.is_empty() || a.len() > MAX_PLANS {
                return Err(bad("", format!("1 to {MAX_PLANS} plans")));
            }
            let plans = a
                .iter()
                .enumerate()
                .map(|(i, p)| plan(p, &format!("[{i}]"), now))
                .collect::<Result<Vec<_>, _>>()?;
            // One read covers every plan's hours: their hull is bounded too.
            let since = plans.iter().map(|p| p.hull().since).min().unwrap_or(0);
            let until = plans.iter().map(|p| p.hull().until).max().unwrap_or(0);
            if until - since > MAX_WINDOW_MS {
                return Err(PlanError {
                    code: "invalid_window",
                    message: "the plans of one call read their hours once: together they span at most 31 days (split them into several calls)".into(),
                });
            }
            Ok(plans)
        }
        _ => Ok(vec![plan(v, "", now)?]),
    }
}

// ---- Results -------------------------------------------------------------------

/// One column of a result.
#[derive(Clone, Debug, PartialEq)]
pub enum Column {
    /// Addresses (`None`: a trade without trader), `side` (`"buy"`,
    /// `"sell"`), `protocol` (`"pumpfun"`, `"pumpswap"`).
    Text(Vec<Option<String>>),
    /// Bucket starts, counts, floats (`NaN`: none).
    F64(Vec<f64>),
    /// Exact integers (`None`: none).
    Int(Vec<Option<u64>>),
}
impl Column {
    pub fn len(&self) -> usize {
        match self {
            Column::Text(v) => v.len(),
            Column::F64(v) => v.len(),
            Column::Int(v) => v.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Bytes this column costs a guest (`read_bytes`).
    pub fn bytes(&self) -> u64 {
        match self {
            Column::Text(v) => v
                .iter()
                .map(|s| s.as_ref().map_or(0, |s| s.len() as u64) + 16)
                .sum(),
            Column::F64(v) => 8 * v.len() as u64,
            Column::Int(v) => 16 * v.len() as u64,
        }
    }
    fn json(&self) -> Value {
        match self {
            Column::Text(v) => json!({"type": "text", "values": v}),
            Column::F64(v) => {
                json!({"type": "f64", "values": v.iter().map(|x| f64_json(*x)).collect::<Vec<_>>()})
            }
            Column::Int(v) => {
                json!({"type": "int", "values": v.iter().map(|x| x.map(|n| n.to_string())).collect::<Vec<_>>()})
            }
        }
    }
    fn from_json(v: &Value) -> Option<Column> {
        let values = v["values"].as_array()?;
        Some(match v["type"].as_str()? {
            "text" => Column::Text(
                values
                    .iter()
                    .map(|x| match x {
                        Value::Null => Some(None),
                        Value::String(s) => Some(Some(s.clone())),
                        _ => None,
                    })
                    .collect::<Option<_>>()?,
            ),
            "f64" => Column::F64(values.iter().map(f64_from_json).collect::<Option<_>>()?),
            "int" => Column::Int(
                values
                    .iter()
                    .map(|x| match x {
                        Value::Null => Some(None),
                        Value::String(s) => s.parse().ok().map(Some),
                        _ => None,
                    })
                    .collect::<Option<_>>()?,
            ),
            _ => return None,
        })
    }
}

/// A number as JavaScript's `JSON.stringify` writes it: the shortest text
/// that reads back to it, in decimal from 1e-6 to 1e21, else with an
/// exponent (`1e+21`, `1.5e-7`); `null` for NaN and infinities.
pub fn js_number(x: f64) -> String {
    if !x.is_finite() {
        return "null".into();
    }
    if x == 0.0 {
        return "0".into();
    }
    let a = x.abs();
    if (1e-6..1e21).contains(&a) {
        // Rust's `Display` of an f64 is the shortest round-trip text, in
        // decimal: JavaScript's within this range.
        return format!("{x}");
    }
    let e = format!("{x:e}");
    match e.split_once('e') {
        Some((m, exp)) if !exp.starts_with('-') => format!("{m}e+{exp}"),
        _ => e,
    }
}

/// JSON has no NaN or infinities: they travel as text.
fn f64_json(x: f64) -> Value {
    if x.is_nan() {
        "NaN".into()
    } else if x.is_infinite() {
        (if x > 0.0 { "Infinity" } else { "-Infinity" }).into()
    } else {
        json!(x)
    }
}
fn f64_from_json(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => match s.as_str() {
            "NaN" => Some(f64::NAN),
            "Infinity" => Some(f64::INFINITY),
            "-Infinity" => Some(f64::NEG_INFINITY),
            _ => None,
        },
        _ => v.as_f64(),
    }
}

/// What one run of a call cost and read.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Stats {
    /// Hours read (each once for every plan of the call).
    pub hours: u64,
    /// Of which from pre-decoded columns, from sealed hours, open hours.
    pub derived_hours: u64,
    pub sealed_hours: u64,
    pub open_hours: u64,
    /// Passes over the hours (creations, stages, plans).
    pub passes: u64,
    /// Trades read (every pass).
    pub trades: u64,
    /// Groups before `having`.
    pub groups: u64,
    /// Server CPU time of the call, every thread.
    pub cpu_ms: f64,
    pub wall_ms: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ComputeResult {
    pub length: usize,
    /// Keys in `groupBy` order, then measures in plan order.
    pub columns: Vec<(String, Column)>,
    pub keys: Vec<String>,
    pub measures: Vec<String>,
    /// The coverage of the window read, as `ctx.data` reads report it.
    pub coverage: Value,
    /// Covered, and no rejected operation counted.
    pub complete: bool,
    /// Operations of the tokens read that normalization rejects, in the range.
    pub skipped: u64,
    pub stats: Stats,
}

impl ComputeResult {
    pub fn bytes(&self) -> u64 {
        self.columns
            .iter()
            .map(|(n, c)| n.len() as u64 + c.bytes())
            .sum()
    }
    /// The JSON a local run reads back ([`ComputeResult::from_json`]).
    pub fn to_json(&self) -> Value {
        let mut cols = Map::new();
        for (n, c) in &self.columns {
            cols.insert(n.clone(), c.json());
        }
        json!({
            "length": self.length,
            "keys": self.keys,
            "measures": self.measures,
            "columns": cols,
            "coverage": self.coverage,
            "complete": self.complete,
            "skipped": self.skipped,
            "stats": self.stats,
        })
    }
    /// `self.to_json().to_string()`, written without the JSON tree (a few
    /// times the result's memory) and dropping each column once written: at
    /// most about the result and its text at once.
    pub fn into_json_text(mut self) -> String {
        let columns = std::mem::take(&mut self.columns);
        let head = self.to_json();
        // Columns in the order `to_json`'s map puts them.
        let order: Map<String, Value> = columns
            .iter()
            .enumerate()
            .map(|(i, (n, _))| (n.clone(), Value::from(i)))
            .collect();
        let key = |out: &mut String, k: &str| {
            out.push_str(&Value::String(k.into()).to_string());
            out.push(':');
        };
        // About the text's size (no doubling far beyond it).
        let guess: u64 = columns
            .iter()
            .map(|(_, c)| c.bytes() + 2 * c.len() as u64)
            .sum();
        let mut columns: Vec<Option<Column>> = columns.into_iter().map(|c| Some(c.1)).collect();
        let mut out = String::with_capacity(guess as usize + 4096);
        out.push('{');
        for (i, (k, v)) in head.as_object().into_iter().flatten().enumerate() {
            if i > 0 {
                out.push(',');
            }
            key(&mut out, k);
            if k != "columns" {
                out.push_str(&v.to_string());
                continue;
            }
            out.push('{');
            for (j, (name, at)) in order.iter().enumerate() {
                if j > 0 {
                    out.push(',');
                }
                key(&mut out, name);
                let c = at
                    .as_u64()
                    .and_then(|at| columns[at as usize].take())
                    .unwrap_or(Column::F64(Vec::new()));
                let (kind, n) = match &c {
                    Column::Text(v) => ("text", v.len()),
                    Column::F64(v) => ("f64", v.len()),
                    Column::Int(v) => ("int", v.len()),
                };
                out.push_str(r#"{"type":"#);
                out.push_str(&Value::String(kind.into()).to_string());
                out.push_str(r#","values":["#);
                for r in 0..n {
                    if r > 0 {
                        out.push(',');
                    }
                    let x = match &c {
                        Column::Text(v) => v[r].clone().map_or(Value::Null, Value::String),
                        Column::F64(v) => f64_json(v[r]),
                        Column::Int(v) => {
                            v[r].map_or(Value::Null, |n| Value::String(n.to_string()))
                        }
                    };
                    out.push_str(&x.to_string());
                }
                out.push_str("]}");
            }
            out.push('}');
        }
        out.push('}');
        out
    }
    /// Rows `from..` as JSON lines (one object per row, keys then measures
    /// by name; exact integers as decimal text; `null` for none, NaN and
    /// infinities), until `out` holds `max_bytes` or more. Answers the next
    /// row.
    pub fn jsonl(&self, from: usize, max_bytes: usize, out: &mut Vec<u8>) -> usize {
        let mut row = from;
        while row < self.length && out.len() < max_bytes {
            out.push(b'{');
            for (k, (name, col)) in self.columns.iter().enumerate() {
                if k > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(Value::String(name.clone()).to_string().as_bytes());
                out.push(b':');
                let v = match col {
                    Column::Text(v) => v[row].clone().map_or(Value::Null, Value::String),
                    Column::F64(v) => {
                        // As `JSON.stringify` writes a number (a local run
                        // writes the same bytes).
                        out.extend_from_slice(js_number(v[row]).as_bytes());
                        continue;
                    }
                    Column::Int(v) => v[row].map_or(Value::Null, |n| Value::String(n.to_string())),
                };
                out.extend_from_slice(v.to_string().as_bytes());
            }
            out.extend_from_slice(b"}\n");
            row += 1;
        }
        row
    }

    /// Bytes of every row as JSON lines ([`ComputeResult::jsonl`]), without
    /// holding them.
    pub fn jsonl_bytes(&self) -> u64 {
        let (mut row, mut total) = (0usize, 0u64);
        let mut buf = Vec::with_capacity(1 << 20);
        while row < self.length {
            buf.clear();
            row = self.jsonl(row, 1 << 20, &mut buf);
            total += buf.len() as u64;
        }
        total
    }

    pub fn from_json(v: &Value) -> Option<ComputeResult> {
        let keys: Vec<String> = serde_json::from_value(v["keys"].clone()).ok()?;
        let measures: Vec<String> = serde_json::from_value(v["measures"].clone()).ok()?;
        let cols = v["columns"].as_object()?;
        let columns = keys
            .iter()
            .chain(&measures)
            .map(|n| Some((n.clone(), Column::from_json(cols.get(n)?)?)))
            .collect::<Option<Vec<_>>>()?;
        Some(ComputeResult {
            length: v["length"].as_u64()? as usize,
            columns,
            keys,
            measures,
            coverage: v["coverage"].clone(),
            complete: v["complete"].as_bool()?,
            skipped: v["skipped"].as_u64()?,
            stats: serde_json::from_value(v["stats"].clone()).ok()?,
        })
    }
}

/// Memory a call may hold, estimated (reads in progress, groups, distinct
/// values, rows and texts of the results), in the sandbox and for
/// `POST /v1/compute` alike. The estimate is within about 20 % of the
/// resident memory it causes, above it (`docs/research/compute-memory.md`).
pub const COMPUTE_MEMORY_BYTES: u64 = 768 << 20;

/// What a call may spend, set by the sandbox from `ExecLimits`.
#[derive(Clone, Debug)]
pub struct Budget {
    /// Server CPU time, every thread, for the call.
    pub cpu_ns: u64,
    /// Trades read, every pass.
    pub trades: u64,
    /// Bytes the call may hold (estimated: [`COMPUTE_MEMORY_BYTES`]).
    pub memory_bytes: u64,
    /// Rows of each result.
    pub result_rows: usize,
    /// Worker threads.
    pub threads: usize,
}
impl Default for Budget {
    fn default() -> Self {
        Budget {
            cpu_ns: 300 * 1_000_000_000,
            trades: 2_000_000_000,
            memory_bytes: COMPUTE_MEMORY_BYTES,
            result_rows: MAX_RESULT_ROWS,
            threads: 2,
        }
    }
}

/// How a call is driven: its budget, cancellation, and the meters its
/// threads update as it goes (read by the caller, e.g. a watchdog).
pub struct Control<'a> {
    pub budget: Budget,
    /// Checked between chunks of work: `true` stops the call (`cancelled`).
    pub cancelled: &'a (dyn Fn() -> bool + Sync),
    /// Server CPU time used so far by the call, every thread (ns).
    pub cpu_ns: &'a std::sync::atomic::AtomicU64,
    /// Trades read so far.
    pub trades: &'a std::sync::atomic::AtomicU64,
    /// The call's clock (relative windows were resolved against it).
    pub now_ms: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_762_000_000_000;

    fn err(v: Value) -> String {
        parse(&v, NOW).unwrap_err().message
    }

    #[test]
    fn numbers_as_javascript_writes_them() {
        for (x, t) in [
            (0.0, "0"),
            (-0.0, "0"),
            (1.0, "1"),
            (0.1 + 0.2, "0.30000000000000004"),
            (1e21, "1e+21"),
            (1.5e-7, "1.5e-7"),
            (1e-6, "0.000001"),
            (123456789.125, "123456789.125"),
            (-2.5e22, "-2.5e+22"),
            (f64::NAN, "null"),
        ] {
            assert_eq!(js_number(x), t, "{x}");
        }
    }

    /// The size a storage output is checked against is the bytes it writes.
    #[test]
    fn jsonl_bytes_are_the_lines_written() {
        let n = 30_000;
        let r = ComputeResult {
            length: n,
            columns: vec![
                (
                    "token".into(),
                    Column::Text((0..n).map(|i| Some(format!("mint{i:040}"))).collect()),
                ),
                (
                    "v".into(),
                    Column::F64((0..n).map(|i| i as f64 / 7.0).collect()),
                ),
                (
                    "raw".into(),
                    Column::Int((0..n).map(|i| (i % 3 > 0).then_some(i as u64)).collect()),
                ),
            ],
            keys: vec!["token".into()],
            measures: vec!["raw".into(), "v".into()],
            coverage: Value::Null,
            complete: true,
            skipped: 0,
            stats: Stats::default(),
        };
        let mut all = Vec::new();
        assert_eq!(r.jsonl(0, usize::MAX, &mut all), n);
        assert!(all.len() > 2 << 20);
        assert_eq!(r.jsonl_bytes(), all.len() as u64);
    }

    /// The JSON text written without the tree is the tree's.
    #[test]
    fn json_text_is_the_json_trees() {
        let n = 50;
        let r = ComputeResult {
            length: n,
            columns: vec![
                (
                    "zeta \"q\"".into(),
                    Column::Text(
                        (0..n)
                            .map(|i| (i % 4 > 0).then(|| format!("m{i}é")))
                            .collect(),
                    ),
                ),
                (
                    "v".into(),
                    Column::F64(
                        (0..n)
                            .map(|i| match i % 5 {
                                0 => f64::NAN,
                                1 => f64::INFINITY,
                                2 => -0.0,
                                _ => i as f64 / 7.0 * 1e20,
                            })
                            .collect(),
                    ),
                ),
                (
                    "a".into(),
                    Column::Int(
                        (0..n)
                            .map(|i| (i % 3 > 0).then_some(u64::MAX - i as u64))
                            .collect(),
                    ),
                ),
                ("empty".into(), Column::F64(Vec::new())),
            ],
            keys: vec!["zeta \"q\"".into()],
            measures: vec!["v".into(), "a".into()],
            coverage: json!({"x": 1, "b": [null, 2.5]}),
            complete: false,
            skipped: 3,
            stats: Stats::default(),
        };
        assert_eq!(r.clone().into_json_text(), r.to_json().to_string());
    }

    #[test]
    fn review_refusals() {
        let anchored = |extra: Value| {
            let mut p = json!({"range": {"last": "1h"}, "anchors": {"by": ["token"]},
                "measures": {"p": {"anchor": "execPrice"}}});
            for (k, v) in extra.as_object().unwrap() {
                p[k] = v.clone();
            }
            p
        };
        // pick "last" was accepted and ignored.
        assert!(
            err(anchored(
                json!({"anchors": {"by": ["token"], "pick": "last"}})
            ))
            .contains("not supported")
        );
        assert!(
            parse(
                &anchored(json!({"anchors": {"by": ["token"], "pick": "first"}})),
                NOW
            )
            .is_ok()
        );
        // Measures around an anchor inside a stage were let through.
        for m in [
            json!({"sum": "quoteAmount", "window": [0, 1000]}),
            json!({"asOf": "execPrice", "offsetMs": 1000}),
            json!({"anchor": "execPrice"}),
        ] {
            let e = err(
                json!({"range": {"last": "1h"}, "with": {"s": {"measures": {"m": m}}},
                "measures": {"n": {"count": true}}}),
            );
            assert!(
                e.contains("with.s.measures.m") && e.contains("anchors"),
                "{e}"
            );
        }
        // Two columns with one name.
        let e = err(anchored(
            json!({"measures": {"p": {"asOf": "execPrice", "offsetMs": [1000, 1000]}}}),
        ));
        assert!(e.contains("named twice"), "{e}");
        let e = err(anchored(
            json!({"measures": {"p": {"asOf": "execPrice", "offsetMs": [1000]}, "p@1000": {"anchor": "execPrice"}}}),
        ));
        assert!(e.contains("nor @"), "{e}");
        // The plans of a call read one hull: 31 days at most.
        let day = DAY_MS;
        let e = parse(
            &json!([
                {"range": {"since": NOW - 40 * day, "until": NOW - 39 * day}, "measures": {"n": {"count": true}}},
                {"range": {"since": NOW - day, "until": NOW}, "measures": {"n": {"count": true}}}
            ]),
            NOW,
        )
        .unwrap_err();
        assert_eq!(e.code, "invalid_window");
        assert!(parse(
            &json!([
                {"range": {"since": NOW - 30 * day, "until": NOW - 29 * day}, "measures": {"n": {"count": true}}},
                {"range": {"since": NOW - day, "until": NOW}, "measures": {"n": {"count": true}}}
            ]),
            NOW,
        )
        .is_ok());
    }

    #[test]
    fn durations() {
        assert_eq!(duration_ms(&json!("15m")), Some(900_000));
        assert_eq!(duration_ms(&json!("1d")), Some(DAY_MS));
        assert_eq!(duration_ms(&json!("500ms")), Some(500));
        assert_eq!(duration_ms(&json!(60_000)), Some(60_000));
        for bad in [
            json!("15"),
            json!("m"),
            json!("1w"),
            json!(0),
            json!("-1m"),
            json!(1.5),
        ] {
            assert_eq!(duration_ms(&bad), None, "{bad}");
        }
    }

    #[test]
    fn the_hot_tokens_plan_parses() {
        let p = parse(
            &json!({
                "range": {"last": "15m"},
                "groupBy": ["token"],
                "measures": {
                    "volume": {"sum": "quoteAmount"},
                    "buyers": {"countDistinct": "trader", "where": {"side": "buy"}},
                },
                "having": {"buyers": {"gte": 30}},
                "top": {"by": "volume", "n": 20},
            }),
            NOW,
        )
        .unwrap();
        assert_eq!(p.len(), 1);
        let p = &p[0];
        assert_eq!(
            p.range,
            Window {
                since: NOW - 900_000,
                until: NOW
            }
        );
        assert_eq!(p.quote, Quote::Mint(SOL_MINT.into()));
        // Measures come in name order (JSON objects carry no order here).
        assert_eq!(p.measures[0].name, "buyers");
        assert_eq!(p.measures[0].agg, Agg::CountDistinct(Field::Trader));
        assert_eq!(
            p.measures[0].filter,
            Some(Filter::Cmp(
                Subject::Trade(Field::Side),
                Cmp::Eq,
                Lit::Code(0)
            ))
        );
        assert_eq!(
            p.having,
            Some(Filter::Cmp(Subject::Measure(0), Cmp::Gte, Lit::Num(30.0)))
        );
        assert_eq!(
            p.top,
            Some(Top {
                by: 1,
                n: 20,
                per: vec![]
            })
        );
        assert!(!p.needs_creations());
    }

    #[test]
    fn stages_ratios_and_creations() {
        let p = parse(
            &json!({
                "range": {"since": 0, "until": DAY_MS},
                "created": {"since": 0, "until": DAY_MS - HOUR_MS},
                "with": {"outcome": {"measures": {"vol1h": {"sum": "quoteAmount", "where": {"ageMs": {"lt": 3_600_000}}}}}},
                "where": {"side": "buy", "ageMs": {"lt": 30_000}},
                "groupBy": ["trader"],
                "measures": {
                    "sniped": {"countDistinct": "token"},
                    "winners": {"countDistinct": "token", "where": {"outcome.vol1h": {"gte": 100}}},
                    "bought": {"sum": "tokenRaw"},
                    "share": {"ratio": ["winners", "sniped"]},
                },
            }),
            NOW,
        )
        .unwrap();
        let p = &p[0];
        assert!(p.needs_creations());
        assert_eq!(p.stages.len(), 1);
        let names: Vec<&str> = p.measures.iter().map(|m| m.name.as_str()).collect();
        assert_eq!(names, ["bought", "share", "sniped", "winners"]);
        assert_eq!(
            p.measures[3].filter,
            Some(Filter::Cmp(
                Subject::Trade(Field::Stage(0, 0)),
                Cmp::Gte,
                Lit::Num(100.0)
            ))
        );
        assert_eq!(p.measures[0].agg.kind(), Kind::Int);
        assert_eq!(p.measures[1].agg, Agg::Ratio(3, 2));
    }

    /// `protocol` names the four pools; anything else is refused.
    #[test]
    fn protocol_filters_name_meteora_pools() {
        for (name, code) in [
            ("pumpfun", 0),
            ("pumpswap", 1),
            ("meteora-dbc", 2),
            ("meteora-damm-v2", 3),
        ] {
            let p = parse(
                &json!({"range": {"last": "1h"}, "where": {"protocol": name}, "measures": {"n": {"count": true}}}),
                NOW,
            )
            .unwrap();
            assert_eq!(
                p[0].filter,
                Some(Filter::Cmp(
                    Subject::Trade(Field::Protocol),
                    Cmp::Eq,
                    Lit::Code(code)
                )),
                "{name}"
            );
        }
        let e = err(
            json!({"range": {"last": "1h"}, "where": {"protocol": "raydium"}, "measures": {"n": {"count": true}}}),
        );
        assert!(e.contains("meteora-damm-v2"), "{e}");
    }

    #[test]
    fn integer_bounds_are_exact() {
        let p = parse(
            &json!({"range": {"last": "1h"}, "where": {"tokenRaw": {"gte": "18446744073709551617"}}, "measures": {"n": {"count": true}}}),
            NOW,
        )
        .unwrap();
        assert_eq!(
            p[0].filter,
            Some(Filter::Cmp(
                Subject::Trade(Field::TokenRaw),
                Cmp::Gte,
                Lit::Int(18_446_744_073_709_551_617)
            ))
        );
    }

    #[test]
    fn errors_name_the_field() {
        assert!(
            err(json!({"range": {"last": "1h"}, "measures": {"v": {"sum": "quoteRaww"}}}))
                .contains("measures.v.sum: unknown field")
        );
        assert!(
            err(json!({"range": {"last": "1h"}, "measures": {"v": {"count": true}}, "bogus": 1}))
                .contains("unknown field \"bogus\"")
        );
        assert!(err(json!({"range": {"last": "1h"}, "measures": {"v": {"count": true}}, "where": {"side": "long"}})).contains("where.side"));
        assert!(err(json!({"range": {"last": "1h"}, "measures": {"v": {"count": true}}, "having": {"w": {"gt": 1}}})).contains("neither a measure"));
        assert!(err(json!({"range": {"last": "1h"}, "measures": {"v": {"sum": "quoteAmount"}}, "quote": "any"})).contains("mixes currencies"));
        assert!(err(json!({"range": {"last": "1h"}, "measures": {"v": {"count": true}}, "quote": "auto"})).contains("put token in groupBy"));
        assert!(err(json!({"range": {"last": "1h"}, "measures": {"v": {"count": true}}, "where": {"token": {"gt": "x"}}})).contains("eq, ne, in or notIn"));
        assert!(
            err(json!({"range": {"last": "1h"}, "measures": {"v": {"ratio": ["v", "v"]}}}))
                .contains("not ratios")
        );
        assert!(
            err(json!({"range": {"last": "1h"}, "measures": {"token": {"count": true}}}))
                .contains("not a key name")
        );
        let w = parse(
            &json!({"range": {"last": "32d"}, "measures": {"v": {"count": true}}}),
            NOW,
        )
        .unwrap_err();
        assert_eq!(w.code, "invalid_window");
        assert!(err(json!([])).contains("1 to 8 plans"));
    }

    /// The answer and JSON lines a local run must reproduce
    /// (`funrun/sdk/test/fixtures/compute-answer.json`, read by
    /// `funrun/sdk/test/compute.test.ts`). The file is compared as JSON (so
    /// prettier may format it); `UPDATE_FIXTURES=1` rewrites it.
    #[test]
    fn local_runs_read_the_same_answer() {
        let r = ComputeResult {
            length: 3,
            columns: vec![
                (
                    "token".into(),
                    Column::Text(vec![Some("A".into()), Some("B".into()), None]),
                ),
                ("p".into(), Column::F64(vec![0.1 + 0.2, f64::NAN, 1e21])),
                ("s".into(), Column::Int(vec![Some(u64::MAX), None, Some(7)])),
            ],
            keys: vec!["token".into()],
            measures: vec!["p".into(), "s".into()],
            coverage: json!({"complete": true}),
            complete: true,
            skipped: 0,
            stats: Stats::default(),
        };
        let mut lines = Vec::new();
        assert_eq!(r.jsonl(0, usize::MAX, &mut lines), 3);
        let fixture = json!({
            "plan": {"range": {"since": 0, "until": 3_600_000}, "groupBy": ["token"],
                     "measures": {"p": {"last": "execPrice"}, "s": {"sum": "quoteRaw"}}},
            "result": r.to_json(),
            "jsonl": String::from_utf8(lines).unwrap(),
        });
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../funrun/sdk/test/fixtures/compute-answer.json"
        );
        if std::env::var_os("UPDATE_FIXTURES").is_some() {
            let text = serde_json::to_string_pretty(&fixture).unwrap() + "\n";
            std::fs::write(path, text).unwrap();
        }
        let saved: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        assert_eq!(
            saved, fixture,
            "{path} is out of date: rerun with UPDATE_FIXTURES=1, then prettier"
        );
    }

    #[test]
    fn results_round_trip_through_json() {
        let r = ComputeResult {
            length: 2,
            columns: vec![
                ("token".into(), Column::Text(vec![Some("a".into()), None])),
                ("v".into(), Column::F64(vec![f64::NAN, 1.5])),
                ("s".into(), Column::Int(vec![None, Some(u64::MAX)])),
            ],
            keys: vec!["token".into()],
            measures: vec!["v".into(), "s".into()],
            coverage: json!({"complete": true}),
            complete: true,
            skipped: 0,
            stats: Stats::default(),
        };
        let back = ComputeResult::from_json(&r.to_json()).unwrap();
        assert_eq!(back.columns[2], r.columns[2]);
        let Column::F64(v) = &back.columns[1].1 else {
            panic!()
        };
        assert!(v[0].is_nan() && v[1] == 1.5);
    }
}
