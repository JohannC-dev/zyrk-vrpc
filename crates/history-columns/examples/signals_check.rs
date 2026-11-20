//! On a real store with its signals files (`thp2-derived fill`): marks
//! counted per token by `ctx.compute` (every hour, `signalFlags` in
//! `where`) against the same counts from `ctx.data` reads naming
//! `signalFlags` (every token with a mark, and as many unmarked ones), and
//! a whole-day count by bit. Read-only.
//! `cargo run --release --example signals_check -- STORE [--tokens N]`
use funrun_proto::columns::{
    HistoryReader, ReadRequest, Scope, SideFilter, column, signal_flags as sf,
};
use funrun_proto::compute::{Budget, Column, Control};
use history_columns::{ColumnsReader, Live};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;

const BITS: [u8; 4] = [sf::RESERVE_JUMP, sf::BUNDLE, sf::WASH, sf::UNCHECKED];

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let dir = std::path::Path::new(&args[1]);
    let max: usize = args
        .iter()
        .position(|a| a == "--tokens")
        .map_or(4000, |i| args[i + 1].parse().unwrap());
    let reader = ColumnsReader::open(dir, Live::Off)?;
    // `--show MINT`: its marked trades with their neighbours, every column.
    if let Some(i) = args.iter().position(|a| a == "--show") {
        let mut after = None;
        let mut rows = Vec::new();
        loop {
            let rq = ReadRequest {
                scope: Scope::Token(args[i + 1].clone()),
                since_ms: 498_328 * 3_600_000,
                until_ms: 498_352 * 3_600_000,
                side: SideFilter::Any,
                with_signatures: false,
                allow_partial: true,
                after_hour: after,
                with_market: true,
                with_events: false,
                with_order: false,
                with_tx: false,
                columns: Some(column::NAMED),
                market_columns_listed: false,
            };
            let Some(b) = reader
                .read_hour(&rq)
                .map_err(|e| anyhow::anyhow!("{e:?}"))?
            else {
                break;
            };
            after = Some(b.hour);
            let m = b.market.as_ref().unwrap();
            for k in 0..b.len {
                rows.push((b.signal_flags[k], format!(
                    "{}:{}:{} slot {} {} trader {} tokenRaw {} quoteRaw {} quoteReserve {} vq {} vqSigned {} flags {} signal {}",
                    b.hour, b.line[k], b.op[k], b.slot[k], if b.side[k] == 0 { "buy" } else { "sell" },
                    if b.trader[k] >= 0 { &b.addresses[b.trader[k] as usize][..8] } else { "-" },
                    b.token_raw[k], b.quote_raw[k], m.quote_reserve[k], m.virtual_quote_reserve[k],
                    m.virtual_quote_reserve_signed[k], m.flags[k], b.signal_flags[k])));
            }
        }
        for (j, (f, _)) in rows.iter().enumerate() {
            if *f & 7 != 0 {
                for r in &rows[j.saturating_sub(2)..(j + 3).min(rows.len())] {
                    println!("{}", r.1);
                }
                println!("--");
            }
        }
        return Ok(());
    }
    let hours: Vec<i64> = {
        let db = rusqlite::Connection::open(dir.join("index.sqlite"))?;
        let mut st = db.prepare("SELECT hour FROM hours ORDER BY hour")?;
        st.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?
    };
    let (since, until) = (
        hours[0] * 3_600_000,
        (hours.last().unwrap() + 1) * 3_600_000,
    );
    let bit = |b: u8| json!({"count": true, "where": {"signalFlags": {"hasAny": b}}});
    let plan = json!({"range": {"since": since, "until": until}, "quote": "any", "groupBy": ["token"],
        "allowPartial": true, "measures": {"a": bit(BITS[0]), "b": bit(BITS[1]), "c": bit(BITS[2]),
        "d": bit(BITS[3]), "n": {"count": true}}});
    let plan = funrun_proto::compute::parse(&plan, until)?.remove(0);
    let (cpu, trades) = (AtomicU64::new(0), AtomicU64::new(0));
    let never = || false;
    let control = Control {
        budget: Budget {
            threads: 2,
            ..Budget::default()
        },
        cancelled: &never,
        cpu_ns: &cpu,
        trades: &trades,
        now_ms: until,
    };
    let t0 = std::time::Instant::now();
    let r = reader
        .compute_plans(&[plan], &control)
        .map_err(|e| anyhow::anyhow!("{e:?}"))?
        .remove(0);
    println!(
        "compute: {} tokens, {:.1} s service CPU, {:.1} s wall, {} derived hours",
        r.length,
        r.stats.cpu_ms / 1e3,
        t0.elapsed().as_secs_f64(),
        r.stats.derived_hours
    );
    let Column::Text(keys) = &r.columns[0].1 else {
        panic!()
    };
    let col = |j: usize| match &r.columns[j].1 {
        Column::F64(v) => v.clone(),
        _ => panic!(),
    };
    let cols: Vec<Vec<f64>> = (1..=5).map(col).collect();
    let mut by: BTreeMap<String, [u64; 5]> = BTreeMap::new();
    let mut total = [0u64; 5];
    for (i, k) in keys.iter().enumerate() {
        let mut c = [0u64; 5];
        for j in 0..5 {
            c[j] = cols[j][i] as u64;
            total[j] += c[j];
        }
        by.insert(k.clone().unwrap(), c);
    }
    println!(
        "day: trades {} reserveJump {} bundle {} wash {} unchecked {}",
        total[4], total[0], total[1], total[2], total[3]
    );
    let tokens_with = |j: usize| by.values().filter(|c| c[j] > 0).count();
    println!(
        "tokens with a mark: reserveJump {} bundle {} wash {}",
        tokens_with(0),
        tokens_with(1),
        tokens_with(2)
    );
    // Tokens to read: marked first, then unmarked, `max` in all.
    let mut pick: Vec<&String> = by
        .iter()
        .filter(|(_, c)| c[..3].iter().any(|&x| x > 0))
        .map(|x| x.0)
        .collect();
    pick.truncate(max / 2);
    let un: Vec<&String> = by
        .iter()
        .filter(|(_, c)| c[..3].iter().all(|&x| x == 0))
        .map(|x| x.0)
        .step_by(7)
        .take(max - pick.len())
        .collect();
    pick.extend(un);
    let t1 = std::time::Instant::now();
    let mut bad = 0;
    for m in &pick {
        let mut c = [0u64; 5];
        let mut after = None;
        loop {
            let rq = ReadRequest {
                scope: Scope::Token((*m).clone()),
                since_ms: since,
                until_ms: until,
                side: SideFilter::Any,
                with_signatures: false,
                allow_partial: true,
                after_hour: after,
                with_market: false,
                with_events: false,
                with_order: false,
                with_tx: false,
                columns: Some(
                    column::LINE | column::OP | column::SIGNAL_FLAGS | column::QUOTE_MINT,
                ),
                market_columns_listed: false,
            };
            let Some(b) = reader
                .read_hour(&rq)
                .map_err(|e| anyhow::anyhow!("{e:?}"))?
            else {
                break;
            };
            after = Some(b.hour);
            for &f in &b.signal_flags {
                for (j, bit) in BITS.iter().enumerate() {
                    c[j] += (f & bit != 0) as u64;
                }
                c[4] += 1;
            }
        }
        if c != by[*m] {
            bad += 1;
            if bad < 10 {
                println!("DIFF {m}: data {c:?} compute {:?}", by[*m]);
            }
        }
    }
    println!(
        "ctx.data reads: {} tokens, {} differ, {:.1} s",
        pick.len(),
        bad,
        t1.elapsed().as_secs_f64()
    );
    if bad > 0 {
        std::process::exit(1);
    }
    Ok(())
}
