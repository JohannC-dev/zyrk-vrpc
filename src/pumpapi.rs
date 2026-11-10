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

/// What the live journal and the archive projection drop: [`OMIT_V2`] but
/// the token names (`name`, `symbol`, `uri`), which they keep, capped
/// ([`crate::token_meta::cap_row`]). Sealing an hour moves the names into
/// `tokens.t2` ([`crate::token_meta`]): the blocks still never hold them.
pub const OMIT_PROJECTED: &[&str] = &[
    "marketCapSol",
    "marketCapUsd",
    "marketCapQuote",
    "preBalances",
    "postBalances",
    "addressLookupTables",
    "tradersInvolved",
    "programsUsed",
];

/// Applies [`OMIT_PROJECTED`] and caps the names.
pub fn project(o: &mut serde_json::Map<String, serde_json::Value>) {
    for k in OMIT_PROJECTED {
        o.remove(*k);
    }
    crate::token_meta::cap_row(o);
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_projection_drops_omit_v2_but_the_names() {
        let projected: Vec<&str> = super::OMIT_V2
            .iter()
            .copied()
            .filter(|k| !crate::token_meta::FIELDS.contains(k))
            .collect();
        assert_eq!(projected, super::OMIT_PROJECTED);
    }
}
