//! Save one finalized RPC block for a reproducible offline import/debug session.
use std::{fs::OpenOptions, time::Duration};

use anyhow::{Context, Result, ensure};
use token_history::rpc::{BlockSource, Rpc};

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let slot: u64 = args
        .next()
        .context("usage: capture_block SLOT NEW_FILE")?
        .parse()?;
    let file = args.next().context("missing output file")?;
    ensure!(args.next().is_none(), "unexpected argument");
    let endpoint = std::env::var("TOKEN_HISTORY_RPC")
        .unwrap_or_else(|_| "https://api.mainnet-beta.solana.com".into());
    let mut rpc = Rpc::new(endpoint, Duration::from_secs(1))?;
    let genesis = rpc.genesis()?;
    ensure!(slot <= rpc.finalized_slot()?, "slot is not finalized");
    let result = rpc.block(slot)?;
    let output = OpenOptions::new().write(true).create_new(true).open(file)?;
    serde_json::to_writer(
        output,
        &serde_json::json!({"slot":slot,"genesis":genesis,"result":result}),
    )?;
    println!("Captured finalized slot {slot}; genesis {genesis}");
    Ok(())
}
