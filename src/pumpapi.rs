//! Provider fields omitted by the experimental economic-history projection.
//! This projection does not establish chain order or finality.
pub const OMIT: &[&str] = &[
    "name",
    "symbol",
    "uri",
    "price",
    "priceSol",
    "priceUsd",
    "marketCapSol",
    "marketCapUsd",
    "marketCapQuote",
    "preBalances",
    "postBalances",
    "addressLookupTables",
    "tradersInvolved",
    "programsUsed",
];

/// THP2 projection v2 (live journal and archive import): the provider price
/// fields `price`, `priceSol` and `priceUsd` are kept verbatim. Their
/// semantics (spot vs execution, instant) are not validated; consumers get
/// them as provider-reported values only. Hours sealed before this change
/// simply lack the fields.
pub const OMIT_V2: &[&str] = &[
    "name",
    "symbol",
    "uri",
    "marketCapSol",
    "marketCapUsd",
    "marketCapQuote",
    "preBalances",
    "postBalances",
    "addressLookupTables",
    "tradersInvolved",
    "programsUsed",
];
