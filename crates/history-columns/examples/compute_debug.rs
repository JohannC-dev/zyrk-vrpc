//! Debugging: market flags of one mint in one hour file, by the all-tokens
//! reading and by a plain token read of the whole hour.
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live};
use std::path::Path;
fn main() -> anyhow::Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let mint = &a[2];
    let hour: i64 = a[3].parse()?;
    let all = history_columns::testing::all_tokens_trades(dir, hour, mint)?;
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let r = ReadRequest {
        scope: Scope::Token(mint.clone()),
        since_ms: (hour - 2) * 3_600_000,
        until_ms: (hour + 3) * 3_600_000,
        side: SideFilter::Any,
        with_signatures: false,
        allow_partial: true,
        after_hour: Some(hour - 1),
        with_market: true,
        with_events: false,
        with_order: false,
        with_tx: false,
    };
    let b = reader.read_hour(&r).unwrap().unwrap();
    assert_eq!(b.hour, hour);
    let m = b.market.as_ref().unwrap();
    let mut tok = std::collections::HashMap::new();
    for i in 0..b.len {
        tok.insert((b.line[i], b.op[i]), m.flags[i]);
    }
    let mut n = 0;
    let blocks: std::collections::BTreeSet<u32> = all.iter().map(|t| t.8).collect();
    println!("all {} read {} blocks {:?}", all.len(), b.len, blocks);
    for t in &all {
        let f = tok.get(&(t.0, t.1)).copied();
        if f != Some(t.7) {
            n += 1;
            if n < 12 {
                println!(
                    "line {} op {} block {} all {:#x} read {:?}",
                    t.0,
                    t.1,
                    t.8,
                    t.7,
                    f.map(|x| format!("{x:#x}"))
                );
            }
        }
    }
    println!("differences {n}");
    Ok(())
}
