use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

pub const SOL: &str = "So11111111111111111111111111111111111111112";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Instrument {
    pub program: String,
    pub pool: String,
    pub mint: String,
    pub quote: String,
    pub base_decimals: u8,
    pub quote_decimals: u8,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Trade {
    pub tx_index: u32,
    pub event_index: u32,
    pub signature: String,
    pub instrument: Instrument,
    pub buy: bool,
    pub base_raw: u64,
    pub quote_raw: u64,
}

// Both RPC and a future local replay adapter supply this finalized, ordered unit.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FinalizedBlock {
    pub slot: u64,
    pub parent_slot: u64,
    pub hash: String,
    pub parent_hash: String,
    pub time: i64,
    pub trades: Vec<Trade>,
}

pub fn key(value: &str) -> Result<Vec<u8>> {
    let bytes = bs58::decode(value)
        .into_vec()
        .context("invalid base58 key")?;
    ensure!(bytes.len() == 32, "key must have 32 bytes");
    Ok(bytes)
}

impl FinalizedBlock {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.slot < i64::MAX as u64 && self.parent_slot < self.slot,
            "invalid slot/parent"
        );
        ensure!(self.time >= 0, "negative block time");
        key(&self.hash)?;
        key(&self.parent_hash)?;
        let mut previous = None;
        for trade in &self.trades {
            let identity = (trade.tx_index, trade.event_index);
            ensure!(
                previous.is_none_or(|p| p < identity),
                "trades must have unique ordered identities"
            );
            previous = Some(identity);
            ensure!(
                bs58::decode(&trade.signature).into_vec()?.len() == 64,
                "invalid signature"
            );
            let i = &trade.instrument;
            ensure!(
                matches!(
                    i.program.as_str(),
                    pump_decode::PUMP_FUN | pump_decode::PUMP_SWAP
                ),
                "only Pump.fun/PumpSwap trades are accepted"
            );
            for k in [&i.program, &i.pool, &i.mint, &i.quote] {
                key(k)?;
            }
            ensure!(i.mint != i.quote, "base and quote must differ");
            ensure!(
                i.base_decimals <= 18 && i.quote_decimals <= 18,
                "unsupported decimals above 18"
            );
            ensure!(
                trade.base_raw > 0 && trade.quote_raw > 0,
                "zero-sized trade"
            );
        }
        Ok(())
    }
}
