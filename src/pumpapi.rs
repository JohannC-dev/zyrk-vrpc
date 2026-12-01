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
/// simply lack the fields. `recentBlockhash` (on every row since November
/// 2026) is no field any reader or feature uses, and the costliest one: a
/// 32-byte hash shared by few rows, +11.6 bytes a stored row (+16 %),
/// measured on 57 410 live rows of 2026-11-25 (73.6 → 85.2 B/row, blocks of
/// 2048 rows at zstd 19). `txIndex` is kept (+1.5 B/row): the chain order
/// of the row's transaction in its block.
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
    "recentBlockhash",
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
    "recentBlockhash",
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

/// The old `add` / `remove` copies of `changeLiquidity` rows on the live
/// stream. From November 2026 until the provider stops them (2026-12-01),
/// each liquidity change comes twice: its `changeLiquidity` row, then the
/// old row of the same transaction and pool (same reserves, unsigned
/// amounts, usually a `serviceMessage`). The live ingester keeps the first
/// and drops the copy: any `add` / `remove` row with `serviceMessage`
/// (`ops::liquidity_twin`, the rule readers apply to the hours stored with
/// copies, and the archive import), and one without it that follows its
/// `changeLiquidity` row (seen on rows without amounts). Bounded: the copy
/// follows its row at once.
#[derive(Default)]
pub struct LiquidityTwins {
    recent: std::collections::VecDeque<(String, String)>,
}

impl LiquidityTwins {
    const KEEP: usize = 1024;

    /// True for the old copy of a `changeLiquidity` row, to drop: marked
    /// (`serviceMessage`), or following that row (same `signature` and
    /// `poolId`). Remembers `changeLiquidity` rows.
    pub fn is_copy(&mut self, row: &serde_json::Value) -> bool {
        use serde_json::Value;
        let s = |k: &str| row.get(k).and_then(Value::as_str);
        let (Some(action), Some(sig)) = (s("action"), s("signature")) else {
            return false;
        };
        let key = (sig.to_owned(), s("poolId").unwrap_or("").to_owned());
        match action {
            "changeLiquidity" => {
                if self.recent.len() >= Self::KEEP {
                    self.recent.pop_front();
                }
                self.recent.push_back(key);
                false
            }
            "add" | "remove" => {
                row.get(crate::serve::ops::SERVICE_MESSAGE).is_some() || self.recent.contains(&key)
            }
            _ => false,
        }
    }
}

/// Applies [`OMIT_PROJECTED`] and caps the names. Before the balances go,
/// the row's router hops ([`crate::router_hops`]): its operations get
/// `recipient` / `source`, their transfers are returned (for the hour's
/// transfer sidecar).
#[must_use = "the router hops of the row belong to its hour's transfers"]
pub fn project(
    o: &mut serde_json::Map<String, serde_json::Value>,
) -> Vec<crate::transfers::TransferRow> {
    let hops = crate::router_hops::apply_map(o);
    for k in OMIT_PROJECTED {
        o.remove(*k);
    }
    crate::token_meta::cap_row(o);
    hops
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

    /// `recentBlockhash` is dropped, `txIndex` and the liquidity changes kept.
    #[test]
    fn the_projection_keeps_tx_index_not_the_blockhash() {
        let mut row = json!({"action": "changeLiquidity", "txIndex": 312,
            "recentBlockhash": "9sii3YPc4TMEYjuB7woWwZHLNgHnFNZkiYZH1zpN6BG5",
            "tokenChange": -1.5, "quoteChange": 0.0,
            "breakdown": [{"action": "changeLiquidity", "tokenChange": -1.5, "quoteChange": 0.0}]});
        assert!(super::project(row.as_object_mut().unwrap()).is_empty());
        assert_eq!(
            row,
            json!({"action": "changeLiquidity", "txIndex": 312, "tokenChange": -1.5, "quoteChange": 0.0,
                "breakdown": [{"action": "changeLiquidity", "tokenChange": -1.5, "quoteChange": 0.0}]})
        );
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
