//! Fetches finalized blocks `FROM..=TO` with the RPC order source
//! (`getBlock`, signatures only), endpoints from `ORDER_RPC_URLS`, and prints
//! what it cost: blocks, transactions, bytes, requests, seconds.
//!
//! `ORDER_RPC_URLS=https://... cargo run --release --example order_rpc_blocks -- FROM TO [WORKERS]`
use token_history::order::{hour::BlockSource, rpc::Rpc};

fn main() -> anyhow::Result<()> {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let (from, to): (u64, u64) = (a[0].parse()?, a[1].parse()?);
    let workers = a.get(2).map(|w| w.parse()).transpose()?.unwrap_or(4);
    let mut rpc = Rpc::from_env(workers)?;
    let (mut blocks, mut txs, mut first_last) = (0u64, 0u64, None::<(u64, u64)>);
    rpc.blocks(from, to, &mut |b| {
        blocks += 1;
        txs += b.txs.len() as u64;
        first_last = Some((first_last.map_or(b.slot, |f| f.0), b.slot));
        Ok(())
    })?;
    let s = rpc.stats();
    println!(
        "{}",
        serde_json::json!({"slots": to - from + 1, "blocks": blocks, "skipped": to - from + 1 - blocks,
            "txs_per_block": txs as f64 / blocks.max(1) as f64, "bytes_per_block": s.bytes / blocks.max(1),
            "first_last": first_last, "stats": s})
    );
    Ok(())
}
