//! Debugging: the trades of one mint in one minute, by the all-tokens
//! reading and by a token read.
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live};
use std::path::Path;
fn main() -> anyhow::Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let mint = &a[2];
    let minute: i64 = a[3].parse()?;
    let hour = minute.div_euclid(3_600_000);
    let mut all = Vec::new();
    for h in hour - 1..=hour + 1 {
        for t in history_columns::testing::all_tokens_trades(dir, h, mint).unwrap_or_default() {
            if (minute..minute + 60_000).contains(&t.2) {
                all.push((h, t));
            }
        }
    }
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let mut tok = Vec::new();
    let mut after = None;
    loop {
        let r = ReadRequest {
            scope: Scope::Token(mint.clone()),
            since_ms: minute,
            until_ms: minute + 60_000,
            side: SideFilter::Any,
            with_signatures: false,
            allow_partial: true,
            after_hour: after,
            with_market: true,
            with_events: true,
            with_order: false,
            with_tx: false,
        };
        let Some(b) = reader.read_hour(&r).unwrap() else {
            break;
        };
        after = Some(b.hour);
        for i in 0..b.len {
            if b.side[i] < 2 {
                tok.push((
                    b.hour,
                    (
                        b.line[i],
                        b.op[i],
                        b.time_ms[i] as i64,
                        b.side[i],
                        b.quote_raw[i],
                        b.token_raw[i],
                    ),
                ));
            }
        }
    }
    println!("all-tokens {} token-read {}", all.len(), tok.len());
    let ts: std::collections::HashSet<_> = tok.iter().map(|(h, t)| (*h, t.0, t.1)).collect();
    for (h, t) in &all {
        if !ts.contains(&(*h, t.0, t.1)) {
            println!("only in all-tokens: hour {h} {t:?}");
        }
    }
    let al: std::collections::HashSet<_> = all.iter().map(|(h, t)| (*h, t.0, t.1)).collect();
    for (h, t) in &tok {
        if !al.contains(&(*h, t.0, t.1)) {
            println!("only in token read: hour {h} {t:?}");
        }
    }
    Ok(())
}
