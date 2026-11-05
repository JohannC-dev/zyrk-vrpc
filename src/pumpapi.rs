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
