//! Inspect committed Anchor CPI events in a saved SQD response, for source audits.
use anyhow::{Context, Result};
use pump_decode::{Decoder, decode_pubkey};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufRead, BufReader},
};
fn main() -> Result<()> {
    let path = std::env::args()
        .nth(1)
        .context("usage: sqd_events SQD.jsonl")?;
    let decoder = Decoder::new();
    for line in BufReader::new(File::open(path)?).lines() {
        let block: Value = serde_json::from_str(&line?)?;
        let transactions: BTreeMap<_, _> = block["transactions"]
            .as_array()
            .context("transactions")?
            .iter()
            .filter(|tx| tx["err"].is_null())
            .map(|tx| {
                (
                    tx["transactionIndex"].as_u64().unwrap(),
                    &tx["signatures"][0],
                )
            })
            .collect();
        for ix in block["instructions"].as_array().context("instructions")? {
            if ix["isCommitted"] != true || !ix["error"].is_null() {
                continue;
            }
            let index = ix["transactionIndex"]
                .as_u64()
                .context("transaction index")?;
            let Some(sig) = transactions.get(&index) else {
                continue;
            };
            let Some(program) = ix["programId"].as_str().and_then(decode_pubkey) else {
                continue;
            };
            let data = bs58::decode(ix["data"].as_str().context("data")?).into_vec()?;
            if let Some(event) = decoder.decode_event_for_program(&program, &data) {
                println!(
                    "{}",
                    json!({"slot":block["header"]["number"],"transactionIndex":index,"signature":sig,"instructionAddress":ix["instructionAddress"],"program":event.program.label(),"event":event.name,"fields":event.fields})
                );
            }
        }
    }
    Ok(())
}
