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

/// Supported PumpAPI `pool` values.
pub const POOL_PUMP: &str = "pump";
pub const POOL_PUMP_AMM: &str = "pump-amm";
pub const POOL_METEORA_DBC: &str = "meteora-launchpad";
pub const POOL_METEORA_DAMM_V2: &str = "meteora-damm-v2";

/// Whether a PumpAPI `pool` name is indexed by Zyrk.
#[inline]
pub fn is_supported_pool(pool: Option<&str>) -> bool {
    matches!(
        pool,
        Some(POOL_PUMP | POOL_PUMP_AMM | POOL_METEORA_DBC | POOL_METEORA_DAMM_V2)
    )
}

/// Whether a raw PumpAPI row should be ingested (live journal and archive).
/// A Meteora row must name its token (non-empty `mint`): `createConfig` and
/// any other Meteora action without one are skipped.
#[inline]
pub fn accept_row(row: &serde_json::Value) -> bool {
    use serde_json::Value;
    let pool = row.get("pool").and_then(Value::as_str);
    if !is_supported_pool(pool) {
        return false;
    }
    if row.get("action").and_then(Value::as_str) == Some("createConfig") {
        return false;
    }
    match pool {
        Some(POOL_METEORA_DBC | POOL_METEORA_DAMM_V2) => row
            .get("mint")
            .and_then(Value::as_str)
            .is_some_and(|m| !m.is_empty()),
        _ => true,
    }
}

/// Provider `pool` string -> numeric protocol code (`HourBatch.protocol`).
/// `0` pumpfun, `1` pumpswap, `2` meteora-dbc, `3` meteora-damm-v2.
#[inline]
pub fn protocol_code(pool: &str) -> Option<u8> {
    match pool {
        POOL_PUMP => Some(0),
        POOL_PUMP_AMM => Some(1),
        POOL_METEORA_DBC => Some(2),
        POOL_METEORA_DAMM_V2 => Some(3),
        _ => None,
    }
}

/// Numeric protocol code -> provider `pool` string (fallback when `poolId` is absent).
#[inline]
pub fn protocol_provider_name(code: u8) -> &'static str {
    match code {
        0 => POOL_PUMP,
        1 => POOL_PUMP_AMM,
        2 => POOL_METEORA_DBC,
        3 => POOL_METEORA_DAMM_V2,
        _ => POOL_PUMP_AMM,
    }
}

/// Provider `pool` string -> public API / SDK protocol name.
#[inline]
pub fn protocol_public_name(pool: &str) -> &'static str {
    match pool {
        POOL_PUMP => "pumpfun",
        POOL_PUMP_AMM => "pumpswap",
        POOL_METEORA_DBC => "meteora-dbc",
        POOL_METEORA_DAMM_V2 => "meteora-damm-v2",
        _ => "pumpswap",
    }
}

/// Public API / SDK protocol name -> provider `pool` string.
#[inline]
pub fn protocol_from_public(name: &str) -> Option<&'static str> {
    match name {
        "pumpfun" => Some(POOL_PUMP),
        "pumpswap" => Some(POOL_PUMP_AMM),
        "meteora-dbc" => Some(POOL_METEORA_DBC),
        "meteora-damm-v2" => Some(POOL_METEORA_DAMM_V2),
        _ => None,
    }
}

/// Applies [`OMIT_PROJECTED`] and caps the names.
pub fn project(o: &mut serde_json::Map<String, serde_json::Value>) {
    for k in OMIT_PROJECTED {
        o.remove(*k);
    }
    crate::token_meta::cap_row(o);
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    #[test]
    fn the_projection_drops_omit_v2_but_the_names() {
        let projected: Vec<&str> = super::OMIT_V2
            .iter()
            .copied()
            .filter(|k| !crate::token_meta::FIELDS.contains(k))
            .collect();
        assert_eq!(projected, super::OMIT_PROJECTED);
    }

    #[test]
    fn meteora_pools_and_protocol_mappings() {
        assert!(super::accept_row(&json!({"pool": "pump", "action": "buy"})));
        assert!(super::accept_row(
            &json!({"pool": "pump-amm", "action": "createPool"})
        ));
        assert!(super::accept_row(
            &json!({"pool": "meteora-launchpad", "action": "create", "mint": "M"})
        ));
        assert!(super::accept_row(
            &json!({"pool": "meteora-launchpad", "action": "buy", "mint": "M"})
        ));
        // A Meteora row without a mint (a config, a future action) is skipped.
        assert!(!super::accept_row(
            &json!({"pool": "meteora-launchpad", "action": "buy"})
        ));
        assert!(!super::accept_row(
            &json!({"pool": "meteora-damm-v2", "action": "claimFee", "mint": ""})
        ));
        assert!(!super::accept_row(
            &json!({"pool": "meteora-launchpad", "action": "createConfig"})
        ));
        assert!(super::accept_row(
            &json!({"pool": "meteora-damm-v2", "action": "migrate", "mint": "M"})
        ));
        assert!(super::accept_row(
            &json!({"pool": "meteora-damm-v2", "action": "sell", "mint": "M"})
        ));
        assert!(!super::accept_row(
            &json!({"pool": "raydium-clmm", "action": "buy"})
        ));
        assert!(!super::accept_row(&json!({"action": "transfer"})));

        for (provider, code, public) in [
            ("pump", 0, "pumpfun"),
            ("pump-amm", 1, "pumpswap"),
            ("meteora-launchpad", 2, "meteora-dbc"),
            ("meteora-damm-v2", 3, "meteora-damm-v2"),
        ] {
            assert_eq!(super::protocol_code(provider), Some(code));
            assert_eq!(super::protocol_provider_name(code), provider);
            assert_eq!(super::protocol_public_name(provider), public);
            assert_eq!(super::protocol_from_public(public), Some(provider));
        }
        assert_eq!(super::protocol_code("raydium"), None);
        assert_eq!(super::protocol_from_public("raydium"), None);
    }
}
