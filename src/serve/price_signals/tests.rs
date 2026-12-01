use super::model::qualifies;
use super::*;
use crate::serve::ops::Side;
use crate::serve::query::HOUR;
const MINT: &str = "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E";
fn spec(mode: Mode) -> RuleSpec {
    RuleSpec {
        scope: "global".into(),
        mint: None,
        mode,
        factor: Factor::whole(2),
        duration_ms: 15_000,
    }
}
fn op(t: i64, price: i64) -> Op {
    Op {
        mint: MINT.into(),
        pool_id: "pool-a".into(),
        protocol: "pump".into(),
        quote_mint: SOL_MINT.into(),
        trader: None,
        token_owner: None,
        side: Side::Buy,
        token_raw: 1_000_000,
        quote_raw: price * MIN_QUOTE_RAW,
        decimals: 6,
        quote_decimals: 9,
        ts_ms: t,
        slot: 1,
        op_index: 0,
        ops_in_row: 1,
        signature: None,
        received_ms: Some(t),
        price: None,
        price_sol: None,
        price_usd: None,
        quote_price_usd: None,
        quote_price_sol: None,
        usd_micro: None,
        market: None,
    }
}
fn feed(e: &mut Engine, seq: i64, t: i64, p: i64) {
    e.observe(&op(t, p), seq, t, 30_000);
}
fn items(e: &mut Engine, t: i64) -> Vec<Value> {
    e.events(0, 5000, t, None)["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["type"] == "signal" && v["invalidated"] != true)
        .cloned()
        .collect()
}

#[test]
fn shared_rules_warm_up_and_simple_episodes_rearm() {
    let mut e = Engine::new(0);
    let a = e.upsert("a", spec(Mode::Rise), 0).unwrap();
    let b = e.upsert("b", spec(Mode::Rise), 0).unwrap();
    assert_eq!(a["ruleId"], b["ruleId"]);
    for (i, t, p) in [(1, 0, 1), (2, 14_999, 2), (3, 15_000, 2)] {
        feed(&mut e, i, t, p);
    }
    assert!(
        items(&mut e, 15_000).is_empty(),
        "readiness alone must not fire"
    );
    feed(&mut e, 4, 15_001, 1);
    feed(&mut e, 5, 15_002, 2);
    e.maintain(16_002);
    feed(&mut e, 6, 16_003, 2);
    let got = items(&mut e, 16_003);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0]["legs"].as_array().unwrap().len(), 1);
    assert_eq!(
        e.factor_searches, 6,
        "one factor search per operation, not per lease"
    );
    e.release("a", 16_004);
    assert_eq!(e.registry.rules.len(), 1);
    e.release("b", 16_005);
    assert!(e.registry.rules.is_empty());
    assert!(e.series.is_empty());
}
#[test]
fn combined_expiration_rearms_before_new_proof_and_timer_expires() {
    let mut e = Engine::new(0);
    e.upsert("a", spec(Mode::Both), 0).unwrap();
    for (i, t, p) in [
        (1, 0, 1),
        (2, 16_000, 1),
        (3, 17_000, 2),
        (4, 18_000, 1),
        (5, 31_001, 2),
    ] {
        feed(&mut e, i, t, p);
    }
    let got = items(&mut e, 31_001);
    assert_eq!(got.len(), 2);
    assert_eq!(got[1]["observedAtMs"], 31_001);
    e.upsert("a", spec(Mode::Both), 50_000).unwrap();
    e.maintain(77_000);
    assert!(
        e.series
            .values()
            .all(|s| s.episodes.values().all(|e| !e.active()))
    );
    e.maintain(110_000);
    assert!(e.registry.rules.is_empty());
    assert!(e.series.is_empty());
}
#[test]
fn gaps_and_backwards_time_discard_buffered_notifications() {
    let mut e = Engine::new(0);
    e.upsert("a", spec(Mode::Rise), 0).unwrap();
    feed(&mut e, 1, 15_000, 1);
    feed(&mut e, 2, 15_001, 2);
    assert_eq!(items(&mut e, 15_001).len(), 1);
    e.invalidate(15_002, "source_gap");
    assert!(items(&mut e, 15_002).is_empty());
    assert_eq!(e.events(0, 10, 15_002, None)["gap"], true);
    feed(&mut e, 3, 15_003, 1);
    feed(&mut e, 4, 15_004, 2);
    assert!(items(&mut e, 15_004).is_empty());
    let old = op(15_003, 1);
    e.observe(&old, 5, 15_005, 30_000);
    assert_eq!(e.coverage.reason, "timestamp_reversal");
    assert!(e.series.is_empty());
}
#[test]
fn dust_other_pools_stale_and_future_operations_cannot_make_a_signal() {
    let mut e = Engine::new(0);
    e.upsert("a", spec(Mode::Both), 0).unwrap();
    feed(&mut e, 1, 15_000, 1);
    let mut dust = op(15_001, 100);
    dust.quote_raw = 1;
    e.observe(&dust, 2, 15_001, 30_000);
    let mut other = op(15_002, 100);
    other.pool_id = "pool-b".into();
    e.observe(&other, 3, 15_002, 30_000);
    feed(&mut e, 4, 15_003, 1);
    assert!(items(&mut e, 15_003).is_empty());
    let old = op(1, 1);
    e.observe(&old, 5, 40_000, 30_000);
    assert!(e.series.is_empty());
    let future = op(50_000, 1);
    e.observe(&future, 6, 40_001, 30_000);
    assert!(e.series.is_empty());
}
#[test]
fn capacity_is_visible_and_recovery_requires_new_coverage() {
    let mut e = Engine::new(0);
    e.upsert("a", spec(Mode::Rise), 0).unwrap();
    for i in 0..17_000 {
        feed(&mut e, i + 1, i, i + 1);
        if e.coverage.reason == "capacity_limited" {
            break;
        }
    }
    assert_eq!(e.coverage.reason, "capacity_limited");
    assert_eq!(e.series.bytes, 0);
    assert!(e.series.is_empty());
    let resume = e.coverage.paused_until;
    e.upsert("a", spec(Mode::Rise), resume - 1).unwrap();
    assert_eq!(
        e.rule_status(e.registry.next, resume - 1)["state"],
        "capacity_limited"
    );
    e.maintain(resume + 1000);
    assert_eq!(e.coverage.reason, "capacity_recovery");
    assert_eq!(
        e.rule_status(e.registry.next, resume + 1000)["state"],
        "warming_up"
    );
}
#[test]
fn thresholds_use_exact_large_integer_ratios_and_inclusive_duration() {
    let a = Point {
        time: 0,
        seq: 1,
        quote: 1,
        token: i64::MAX as u64,
    };
    let b = Point {
        time: 15_000,
        seq: 2,
        quote: i64::MAX as u64,
        token: 1,
    };
    assert!(qualifies(a, b, Factor::whole(11), true));
    assert!(!qualifies(b, a, Factor::whole(11), true));
    let mut e = Engine::new(0);
    e.upsert("a", spec(Mode::Rise), 0).unwrap();
    feed(&mut e, 1, 0, 1);
    feed(&mut e, 2, 15_000, 2);
    assert_eq!(items(&mut e, 15_000).len(), 1);
    let mut e = Engine::new(0);
    e.upsert("a", spec(Mode::Rise), 0).unwrap();
    feed(&mut e, 1, 0, 1);
    feed(&mut e, 2, 15_001, 2);
    assert!(items(&mut e, 15_001).is_empty());
}
#[test]
fn identified_bad_rows_only_reset_the_affected_mint() {
    let mut e = Engine::new(0);
    e.upsert("a", spec(Mode::Rise), 0).unwrap();
    feed(&mut e, 1, 15_000, 1);
    let mut other = op(15_000, 1);
    other.mint = SOL_MINT.into();
    e.observe(&other, 2, 15_000, 30_000);
    e.invalidate_row(&json!({"mint":MINT,"quoteMint":SOL_MINT}), 15_001);
    let status = e.rule_status(e.registry.next, 15_001);
    assert_eq!(status["state"], "ready");
    assert_eq!(status["warmingMints"], 1);
    other.quote_raw *= 2;
    other.ts_ms = 15_002;
    other.received_ms = Some(15_002);
    e.observe(&other, 3, 15_002, 30_000);
    feed(&mut e, 4, 15_002, 1);
    feed(&mut e, 5, 15_003, 2);
    let got = items(&mut e, 15_003);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0]["series"]["mint"], SOL_MINT);
    e.invalidate_row(&json!({}), 15_004);
    assert!(e.series.is_empty());
    assert_eq!(
        e.rule_status(e.registry.next, 15_004)["state"],
        "warming_up"
    );
}

#[test]
fn hour_window_and_target_scope_preserve_the_inclusive_boundary() {
    let mut e = Engine::new(0);
    let mut rule = spec(Mode::Rise);
    rule.duration_ms = HOUR;
    rule.scope = "token".into();
    rule.mint = Some(MINT.into());
    e.upsert("a", rule.clone(), 0).unwrap();
    feed(&mut e, 1, 0, 1);
    for now in (20_000..HOUR).step_by(20_000) {
        e.upsert("a", rule.clone(), now).unwrap();
    }
    let mut other = op(HOUR, 10);
    other.mint = SOL_MINT.into();
    e.observe(&other, 2, HOUR, 30_000);
    assert!(items(&mut e, HOUR).is_empty());
    feed(&mut e, 3, HOUR, 2);
    let got = items(&mut e, HOUR);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0]["legs"][0]["proof"]["elapsedMs"], HOUR);
    let joined = e.upsert("b", rule, HOUR).unwrap();
    assert_eq!(joined["afterSeq"], got[0]["publishSeq"]);
    assert!(
        e.events(joined["afterSeq"].as_i64().unwrap(), 10, HOUR, None)["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn maintenance_does_not_rearm_a_delayed_but_admissible_trade() {
    let mut e = Engine::new(0);
    e.upsert("a", spec(Mode::Rise), 0).unwrap();
    feed(&mut e, 1, 14_900, 1);
    feed(&mut e, 2, 15_000, 2);
    e.maintain(30_001);
    let late = op(15_001, 2);
    e.observe(&late, 3, 30_002, 30_000);
    assert_eq!(items(&mut e, 30_002).len(), 1);
}

#[test]
fn all_modes_match_independent_exhaustive_episode_oracle() {
    fn truth(points: &[Point], now: i64, f: u32, mode: Mode, endpoint_only: bool) -> bool {
        let mut found = [false; 2];
        for (i, b) in points.iter().enumerate() {
            if endpoint_only && i + 1 != points.len() {
                continue;
            }
            for a in &points[..i] {
                if a.time < now - 15_000 {
                    continue;
                }
                // Prices here are small: ratios fit in u128 with the 10 000 scale.
                let up = b.quote as u128 * a.token as u128 * 10_000;
                let down = a.quote as u128 * b.token as u128 * 10_000;
                found[0] |= up >= down / 10_000 * f as u128;
                found[1] |= down >= up / 10_000 * f as u128;
            }
        }
        match mode {
            Mode::Rise => found[0],
            Mode::Fall => found[1],
            Mode::Both => found[0] && found[1],
        }
    }
    for mode in [Mode::Rise, Mode::Fall, Mode::Both] {
        // Integer factors 2..11 as before, plus decimal ones down to the minimum.
        let units = (2..=11)
            .map(|f| f * 10_000)
            .chain([10_100, 11_112, 12_000, 12_500, 15_000, 25_001]);
        for factor in units {
            let mut e = Engine::new(0);
            let mut rule = spec(mode);
            rule.factor = Factor(factor);
            e.upsert("a", rule.clone(), 0).unwrap();
            let (mut points, mut expected, mut active, mut random) = (vec![], vec![], false, 17u64);
            for i in 0..150 {
                let now = i * 500;
                if now == 50_000 {
                    e.upsert("a", rule.clone(), now).unwrap();
                }
                if !truth(&points, now, factor, mode, mode != Mode::Both) {
                    active = false;
                }
                random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
                // The original integer sequences, finer prices for decimal factors.
                let price = if factor % 10_000 == 0 {
                    1 + random % 30
                } else {
                    100 + random % 3000
                } as i64;
                let o = op(now, price);
                points.push(Point {
                    time: now,
                    seq: i + 1,
                    quote: o.quote_raw as u64,
                    token: o.token_raw as u64,
                });
                let yes = truth(&points, now, factor, mode, mode != Mode::Both);
                if now >= 15_000 && yes && !active {
                    expected.push(now);
                }
                active = yes;
                e.observe(&o, i + 1, now, 30_000);
            }
            let actual: Vec<_> = items(&mut e, 74_500)
                .iter()
                .map(|v| v["observedAtMs"].as_i64().unwrap())
                .collect();
            assert_eq!(actual, expected, "mode={mode:?} factor={factor}");
        }
    }
}

#[test]
fn decimal_factors_fire_below_two_and_echo_their_rule() {
    let mut e = Engine::new(0);
    let mut rise = spec(Mode::Rise);
    rise.factor = Factor(12_000);
    let mut fall = spec(Mode::Fall);
    // −10 %: 1 / 0.9 rounded down to four decimals (fires from −9.999 %).
    fall.factor = Factor(11_111);
    e.upsert("rise", rise, 0).unwrap();
    e.upsert("fall", fall, 0).unwrap();
    // +19 % does not reach ×1.2, +20 % does.
    feed(&mut e, 1, 15_000, 100);
    feed(&mut e, 2, 15_001, 119);
    assert!(items(&mut e, 15_001).is_empty());
    feed(&mut e, 3, 15_002, 120);
    let got = items(&mut e, 15_002);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0]["rule"]["factor"].to_string(), "1.2");
    // From 120: 109 is −9.2 %, 108 is −10 %.
    feed(&mut e, 4, 15_003, 109);
    assert_eq!(items(&mut e, 15_003).len(), 1);
    feed(&mut e, 5, 15_004, 108);
    let got = items(&mut e, 15_004);
    assert_eq!(got.len(), 2);
    assert_eq!(got[1]["rule"]["factor"].to_string(), "1.1111");
    assert_eq!(got[1]["legs"][0]["direction"], "fall");
}
