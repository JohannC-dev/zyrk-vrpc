//! Measures the manipulation signals on a store (read-only): marks per
//! rule, tokens, bytes per hour, build CPU, examples.
//! `cargo run --release --example signals_measure -- DIR [--examples N]`
use history_columns::signals::{Builder, encode, flags, rules};
use std::collections::{HashMap, HashSet};

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let dir = std::path::Path::new(&args[1]);
    let n_ex: usize = args
        .iter()
        .position(|a| a == "--examples")
        .map_or(5, |i| args[i + 1].parse().unwrap());
    let mut b = Builder::open(dir)?;
    let mut hours = b.hours()?;
    hours.reverse(); // oldest first: neighbours cached
    let (mut trades, mut marked, mut bytes) = (0u64, 0u64, 0u64);
    let mut per = [0u64; 3];
    let mut tokens: [HashSet<String>; 3] = Default::default();
    let mut vol = [0f64; 4];
    let mut read_cpu = Vec::new();
    let mut rules_cpu = Vec::new();
    let mut hour_bytes = Vec::new();
    let mut ex: [Vec<String>; 3] = Default::default();
    let mut bundles_here = 0usize;
    let mut jumps = [0u64; 3];
    let mut launches = 0usize;
    let mut bundle_ex = Vec::new();
    let sol = "So11111111111111111111111111111111111111112";
    for &h in &hours {
        let Some((deps, m, read, cpu)) = b.compute(h)? else {
            continue;
        };
        let cur = b.cached(h).unwrap();
        let by_key: HashMap<u64, usize> = cur
            .trades
            .iter()
            .enumerate()
            .map(|(i, t)| (rules::key(t.line, t.op), i))
            .collect();
        let solid = cur.id_of(sol);
        trades += cur.trades.len() as u64;
        marked += m.marks.len() as u64;
        let enc = encode(h, &deps, &m.marks)?;
        bytes += enc.len() as u64;
        hour_bytes.push(enc.len());
        read_cpu.push(read);
        rules_cpu.push(cpu);
        for t in &cur.trades {
            if Some(t.quote) == solid {
                vol[3] += t.quote_raw as f64;
            }
        }
        for &(k, f) in &m.marks {
            let t = &cur.trades[by_key[&k]];
            let mint = &cur.name(t.mint);
            for (r, bit) in [flags::RESERVE_JUMP, flags::BUNDLE, flags::WASH]
                .iter()
                .enumerate()
            {
                if f & bit != 0 {
                    per[r] += 1;
                    if Some(t.quote) == solid {
                        vol[r] += t.quote_raw as f64;
                    }
                    if r == 0 {
                        let k = if t.protocol == 0 {
                            0
                        } else if t.market_flags & 512 != 0 {
                            2
                        } else {
                            1
                        };
                        jumps[k] += 1;
                    }
                    let first = tokens[r].insert(mint.to_string());
                    if first
                        && ex[r].len() < n_ex
                        && (r != 0
                            || ex[r].len() < 2
                            || t.protocol == 0
                            || t.market_flags & 512 == 0)
                    {
                        let trader = if t.trader == u32::MAX {
                            "-".into()
                        } else {
                            cur.name(t.trader)
                        };
                        ex[r].push(format!(
                            "{mint} id {h}:{}:{} side {} protocol {} inverted {} slot {} trader {trader} tokenRaw {} quoteRaw {}",
                            t.line, t.op, t.side, t.protocol, t.market_flags & 512 != 0, t.slot, t.token_raw, t.quote_raw
                        ));
                    }
                }
            }
        }
        launches += cur.creates.len();
        for bd in &m.bundles {
            if bd.here {
                bundles_here += 1;
                if bundle_ex.len() < n_ex {
                    bundle_ex.push(format!("{bd:?}"));
                }
            }
        }
        eprintln!(
            "hour {h}: trades {} marks {} bytes {} read {read:.2}s rules {cpu:.2}s extract {} MB names {}",
            cur.trades.len(),
            m.marks.len(),
            enc.len(),
            cur.bytes() / 1_000_000,
            cur.names()
        );
    }
    let med = |v: &mut Vec<f64>| {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        v[v.len() / 2]
    };
    let days = hours.len() as f64 / 24.0;
    println!(
        "hours {} trades {trades} marked {marked} ({:.3} %)",
        hours.len(),
        marked as f64 / trades as f64 * 100.0
    );
    for (r, name) in ["reserveJump", "bundle", "wash"].iter().enumerate() {
        println!(
            "  {name}: trades {} ({:.3} %), tokens {}, share of SOL volume {:.2} %",
            per[r],
            per[r] as f64 / trades as f64 * 100.0,
            tokens[r].len(),
            vol[r] / vol[3] * 100.0
        );
        for e in &ex[r] {
            println!("    ex {e}");
        }
    }
    println!(
        "  reserveJump by pool: curve {}, pumpswap {}, inverted {}",
        jumps[0], jumps[1], jumps[2]
    );
    println!("  bundled launches (creation in the hour): {bundles_here} of {launches} creations");
    for e in &bundle_ex {
        println!("    ex {e}");
    }
    hour_bytes.sort();
    println!(
        "bytes total {bytes} per day {:.0} per hour median {} max {}; 60 days {:.1} MB",
        bytes as f64 / days,
        hour_bytes[hour_bytes.len() / 2],
        hour_bytes.last().unwrap(),
        bytes as f64 / days * 60.0 / 1e6
    );
    println!(
        "cpu per hour: read median {:.2}s, rules median {:.2}s",
        med(&mut read_cpu),
        med(&mut rules_cpu)
    );
    Ok(())
}
