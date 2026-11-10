//! Local replay in provider order; the source's physical block order is not chronological.
use anyhow::{Context, Result, ensure};
use serde_json::json;
use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
};
use token_history::{
    serve::{
        ops::{self, Op},
        price_signals::{Engine, Factor, Mode, RuleSpec},
    },
    thp2::{Store, hour_id},
};
#[derive(Clone)]
struct Input {
    line: u64,
    index: u32,
    time: i64,
    series: Option<usize>,
    quote: i64,
    token: i64,
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    ensure!(
        args.len() == 3,
        "usage: price_signal_live_replay LOCAL_SOURCE FIRST_HOUR HOURS"
    );
    let mut source = Store::open(Path::new(&args[0]))?;
    let first = hour_id(&args[1])?;
    let hours: i64 = args[2].parse()?;
    ensure!((1..=48).contains(&hours), "hours outside replay budget");
    let start = first * 3_600_000;
    let mut now = start;
    let mut engine = Engine::new(now);
    let mut rules = vec![];
    for factor in [2u32, 4, 11] {
        for mode in [Mode::Rise, Mode::Fall, Mode::Both] {
            for duration_ms in [15_000, 3_600_000] {
                rules.push(RuleSpec {
                    scope: "global".into(),
                    mint: None,
                    mode,
                    factor: Factor::whole(factor),
                    duration_ms,
                });
            }
        }
    }
    let (mut rows, mut operations, mut skipped, mut signals, mut after, mut renewal, mut seq) =
        (0u64, 0u64, 0u64, 0u64, 0i64, 0i64, 0i64);
    let mut peak_bytes = 0;
    let mut peak_series = 0;
    let mut resets_by_reason = BTreeMap::<String, u64>::new();
    let mut last_resets = 0;
    let mut gaps = 0;
    let mut last_drain = start;
    let mut delivered_by_duration = BTreeMap::<i64, u64>::new();
    for hour in first..first + hours {
        let mut catalog = Vec::<Op>::new();
        let mut ids = HashMap::new();
        let mut input = vec![];
        let mut invalid_rows = vec![];
        let blocks: Vec<u32> = source
            .db
            .prepare("SELECT id FROM blocks WHERE hour=? ORDER BY id")?
            .query_map([hour], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        ensure!(!blocks.is_empty(), "source hour missing");
        for block in blocks {
            for row in source.block(hour, block)?.1.iter() {
                rows += 1;
                let time = row["timestamp"].as_i64().context("missing timestamp")?;
                let line = row
                    .get("_archiveLine")
                    .or_else(|| row.get("_liveLine"))
                    .and_then(|v| v.as_u64())
                    .context("missing provider line")?;
                let mut normalized = vec![];
                let outcome = ops::row_ops(row, &mut normalized);
                skipped += outcome.skipped_ops;
                if outcome.skipped_ops > 0 {
                    input.push(Input {
                        line,
                        index: 0,
                        time,
                        series: None,
                        quote: invalid_rows.len() as i64,
                        token: 0,
                    });
                    invalid_rows.push(json!({"mint":row["mint"],"quoteMint":row["quoteMint"]}));
                }
                for op in normalized {
                    operations += 1;
                    let key = (
                        op.mint.clone(),
                        op.pool_id.clone(),
                        op.protocol.clone(),
                        op.quote_mint.clone(),
                        op.decimals,
                        op.quote_decimals,
                    );
                    let id = *ids.entry(key).or_insert_with(|| {
                        let id = catalog.len();
                        catalog.push(op.clone());
                        id
                    });
                    input.push(Input {
                        line,
                        index: op.op_index + 1,
                        time,
                        series: Some(id),
                        quote: op.quote_raw,
                        token: op.token_raw,
                    });
                }
                ensure!(
                    input.len() <= 2_000_000,
                    "one-hour replay input exceeds budget"
                );
            }
        }
        input.sort_unstable_by_key(|r| (r.line, r.index));
        for row in input {
            now = now.max(row.time);
            if now >= renewal {
                for (id, rule) in rules.iter().enumerate() {
                    engine.upsert(&format!("replay-{id}"), rule.clone(), now)?;
                }
                renewal = now + 20_000;
            }
            if let Some(id) = row.series {
                let op = &mut catalog[id];
                op.quote_raw = row.quote;
                op.token_raw = row.token;
                op.ts_ms = row.time;
                op.received_ms = Some(now);
                seq += 1;
                engine.observe(op, seq, now, 30_000);
            } else {
                engine.invalidate_row(&invalid_rows[row.quote as usize], now);
            }
            if now - last_drain >= 250 {
                let page = engine.events(after, 5000, now, None);
                last_drain = now;
                if page["gap"] == true {
                    gaps += 1;
                    after = page["headSeq"].as_i64().unwrap();
                } else {
                    for event in page["items"].as_array().unwrap() {
                        after = event["publishSeq"].as_i64().unwrap();
                        if event["type"] != "signal" || event["invalidated"] == true {
                            continue;
                        }
                        signals += 1;
                        *delivered_by_duration
                            .entry(event["rule"]["durationMs"].as_i64().unwrap())
                            .or_default() += 1;
                    }
                }
                peak_bytes =
                    peak_bytes.max(page["statistics"]["estimatedStateBytes"].as_u64().unwrap());
                peak_series = peak_series.max(page["statistics"]["series"].as_u64().unwrap());
                let resets = page["statistics"]["resets"].as_u64().unwrap();
                if resets > last_resets {
                    let reason = page["rules"][0]["reason"]
                        .as_str()
                        .unwrap_or("no_rules")
                        .to_owned();
                    *resets_by_reason.entry(reason).or_default() += resets - last_resets;
                    last_resets = resets;
                }
            }
        }
    }
    let final_state = engine.events(after, 5000, now, None);
    println!(
        "{}",
        json!({"scope":"provider-ordered local historical replay with simulated reception; not end-to-end live latency","hours":hours,"rows":rows,"normalizedOperations":operations,
        "skippedNormalization":skipped,"deliveredSampleSignals":signals,"sampledDeliveryGaps":gaps,"signalsByDurationMs":delivered_by_duration,
        "activeRules":rules.len(),"sampledPeakEstimatedStateBytes":peak_bytes,"sampledPeakSeries":peak_series,"sampledResetReasons":resets_by_reason,
        "finalStatistics":final_state["statistics"],"sourceBlocksRead":source.blocks_read,"sourceBytesRead":source.compressed_read})
    );
    Ok(())
}
