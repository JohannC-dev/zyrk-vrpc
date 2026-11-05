use anyhow::{Result, bail};
use base64::Engine;
use pump_decode::{Decoder, PUMP_FUN, PUMP_SWAP};
use serde_json::{Value, json};
use token_history::{
    decode,
    model::{FinalizedBlock, Instrument, SOL, Trade},
    rpc::{BlockSource, ingest},
    store::Store,
};

fn key(byte: u8) -> String {
    bs58::encode([byte; 32]).into_string()
}
fn signature(byte: u8) -> String {
    bs58::encode([byte; 64]).into_string()
}

fn trade(index: u32, base: u64, quote: u64) -> Trade {
    Trade {
        tx_index: 0,
        event_index: index,
        signature: signature(1),
        buy: true,
        base_raw: base,
        quote_raw: quote,
        instrument: Instrument {
            program: PUMP_FUN.into(),
            pool: key(4),
            mint: key(5),
            quote: SOL.into(),
            base_decimals: 6,
            quote_decimals: 9,
        },
    }
}

fn block(slot: u64, time: i64, trades: Vec<Trade>) -> FinalizedBlock {
    FinalizedBlock {
        slot,
        parent_slot: slot - 1,
        hash: key(slot as u8),
        parent_hash: key((slot - 1) as u8),
        time,
        trades,
    }
}

fn db() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(&dir.path().join("history.sqlite"), 64 * 1024 * 1024).unwrap();
    store.initialize(&key(99), 10).unwrap();
    (dir, store)
}

#[test]
fn restart_replay_multi_trade_ohlcv_and_retention() -> Result<()> {
    let (dir, mut store) = db();
    let first = block(
        10,
        120,
        vec![
            trade(0, 1_000_000, 2_000_000_000),
            trade(1, 2_000_000, 6_000_000_000),
        ],
    );
    assert!(store.commit(&first, 10)?);
    drop(store);
    let mut store = Store::open(&dir.path().join("history.sqlite"), 64 * 1024 * 1024)?;
    assert!(!store.commit(&first, 10)?);
    assert_eq!(store.cursor()?.unwrap().trades, 2);
    store.commit(
        &block(11, 181, vec![trade(0, 1_000_000, 1_000_000_000)]),
        11,
    )?;
    let curve = store.curve(&key(5), SOL, 120, 240, 120)?;
    let candle = &curve["candles"][0];
    assert_eq!(candle["open"], 2.0);
    assert_eq!(candle["high"], 3.0);
    assert_eq!(candle["low"], 1.0);
    assert_eq!(candle["close"], 1.0);
    assert_eq!(candle["quote_volume"], 9.0);
    assert_eq!(candle["trades"], 3);
    assert_eq!(
        store.top(SOL, 120, 240, 8.0, 10)?["tokens"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(store.top(SOL, 120, 240, 10.0, 10)?["tokens"], json!([]));
    assert_eq!(store.prune(180)?, 1);
    assert_eq!(
        store.top(SOL, 120, 240, 0.0, 10)?["tokens"][0]["quote_volume"],
        1.0
    );
    assert!(store.commit(&first, 12).is_err());
    assert_eq!(store.cursor()?.unwrap().next_slot, 12);
    Ok(())
}

#[test]
fn failed_commit_is_atomic_and_forks_and_network_switches_are_rejected() -> Result<()> {
    let (_dir, mut store) = db();
    let mut bad = block(10, 120, vec![trade(0, 1, 1), trade(1, 2, 2)]);
    bad.trades[1].instrument.base_decimals = 8;
    assert!(store.commit(&bad, 10).is_err());
    assert_eq!(store.cursor()?.unwrap().next_slot, 10);
    assert_eq!(store.status()?["instruments"], 0);
    assert_eq!(
        store.curve(&key(5), SOL, 120, 180, 60)?["candles"],
        json!([])
    );
    store.commit(&block(10, 120, vec![trade(0, 1, 1)]), 10)?;
    let mut fork = block(11, 180, vec![]);
    fork.parent_hash = key(50);
    assert!(store.commit(&fork, 11).is_err());
    assert!(store.commit(&block(12, 180, vec![]), 11).is_err());
    assert!(store.initialize(&key(98), 10).is_err());
    assert!(store.commit(&block(11, 180, vec![]), 10).is_err());
    assert_eq!(store.cursor()?.unwrap().next_slot, 11);
    Ok(())
}

#[test]
fn quantities_above_signed_integer_range_are_preserved() -> Result<()> {
    let (dir, mut store) = db();
    store.commit(&block(10, 120, vec![trade(0, u64::MAX, u64::MAX - 1)]), 10)?;
    let read = rusqlite::Connection::open(dir.path().join("history.sqlite"))?;
    let (base, quote): (Vec<u8>, Vec<u8>) =
        read.query_row("SELECT base_raw,quote_raw FROM trades", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    assert_eq!(u64::from_le_bytes(base.try_into().unwrap()), u64::MAX);
    assert_eq!(u64::from_le_bytes(quote.try_into().unwrap()), u64::MAX - 1);
    Ok(())
}

#[test]
fn pools_and_quote_currencies_are_not_mixed() -> Result<()> {
    let (_dir, mut store) = db();
    let a = trade(0, 1_000_000, 2_000_000_000);
    let mut b = trade(1, 1_000_000, 3_000_000_000);
    b.instrument.pool = key(6);
    let mut c = trade(2, 1_000_000, 900_000_000_000);
    c.instrument.quote = key(7);
    store.commit(&block(10, 120, vec![a, b, c]), 10)?;
    assert_eq!(
        store.curve(&key(5), SOL, 120, 180, 60)?["candles"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        store.top(SOL, 120, 180, 0.0, 10)?["tokens"][0]["quote_volume"],
        5.0
    );
    assert!(store.top(SOL, 121, 180, 0.0, 10).is_err());
    Ok(())
}

struct Source {
    missing: bool,
    manifest: Vec<u64>,
}
impl BlockSource for Source {
    fn finalized_slot(&mut self) -> Result<u64> {
        Ok(12)
    }
    fn first_available(&mut self) -> Result<u64> {
        Ok(1)
    }
    fn slots(&mut self, start: u64, end: u64) -> Result<Vec<u64>> {
        Ok(self
            .manifest
            .iter()
            .copied()
            .filter(|s| *s >= start && *s <= end)
            .collect())
    }
    fn block(&mut self, slot: u64) -> Result<Value> {
        if slot == 11 && self.missing {
            bail!("unavailable block")
        }
        Ok(
            json!({"parentSlot":slot-1,"blockhash":key(slot as u8),"previousBlockhash":key((slot-1) as u8),"blockTime":120,"transactions":[]}),
        )
    }
}

#[test]
fn unavailable_block_stops_cursor_and_retry_fills_it() -> Result<()> {
    let (_dir, mut store) = db();
    let mut source = Source {
        missing: true,
        manifest: vec![10, 11, 12],
    };
    assert!(ingest(&mut source, &mut store, None, 100, 21).is_err());
    assert_eq!(store.cursor()?.unwrap().next_slot, 11);
    source.missing = false;
    assert_eq!(ingest(&mut source, &mut store, None, 100, 21)?.blocks, 2);
    assert_eq!(store.cursor()?.unwrap().next_slot, 13);
    assert_eq!(store.cursor()?.unwrap().blocks, 3);
    Ok(())
}

#[test]
fn manifest_cannot_hide_a_produced_block_between_commits() -> Result<()> {
    let (_dir, mut store) = db();
    let mut source = Source {
        missing: false,
        manifest: vec![10, 12],
    };
    assert!(ingest(&mut source, &mut store, None, 100, 21).is_err());
    assert_eq!(store.cursor()?.unwrap().next_slot, 11);
    Ok(())
}

// Real mainnet instruction/event/log bytes from pump-decode fixtures. The surrounding
// RPC envelope and mint-decimal metadata are synthetic; no live coverage is implied.
fn fixture_transactions() -> Vec<Value> {
    let fixtures: Vec<Value> = serde_json::from_str(include_str!(
        "../crates/pump-decode/tests/fixtures/transactions.json"
    ))
    .unwrap();
    fixtures.into_iter().filter(|f|f["top_level"].as_array().unwrap().len()==1).map(|f| {
        let mut keys=Vec::<String>::new();
        for ix in f["top_level"].as_array().unwrap().iter().chain(f["inner"].as_array().unwrap()) {
            for k in std::iter::once(&ix["program"]).chain(ix["accounts"].as_array().unwrap()) {
                let k=k.as_str().unwrap().to_string(); if !keys.contains(&k) {keys.push(k);}
            }
        }
        let compiled=|ix:&Value|json!({"programIdIndex":keys.iter().position(|k|Some(k.as_str())==ix["program"].as_str()).unwrap(),
            "accounts":ix["accounts"].as_array().unwrap().iter().map(|a|keys.iter().position(|k|Some(k.as_str())==a.as_str()).unwrap()).collect::<Vec<_>>(),"data":ix["data"]});
        let top:Vec<_>=f["top_level"].as_array().unwrap().iter().map(compiled).collect();
        let inner:Vec<_>=f["inner"].as_array().unwrap().iter().map(compiled).collect();
        let balances:Vec<_>=keys.iter().enumerate().map(|(index,k)|json!({"accountIndex":index,"mint":k,"uiTokenAmount":{"decimals":if k==SOL{9}else{6}}})).collect();
        json!({"transaction":{"signatures":[f["signature"]],"message":{"accountKeys":keys,"instructions":top}},
            "meta":{"err":null,"innerInstructions":[{"index":0,"instructions":inner}],"logMessages":f["logs"],"preTokenBalances":balances,"postTokenBalances":[]}})
    }).collect()
}

fn rpc_block(transactions: Vec<Value>) -> Value {
    json!({"parentSlot":9,"blockhash":key(10),"previousBlockhash":key(9),"blockTime":120,"transactions":transactions})
}

#[test]
fn actual_pump_and_pumpswap_events_decode_without_log_cpi_duplicates() -> Result<()> {
    let transactions = fixture_transactions();
    let decoded = decode::block(10, &rpc_block(transactions.clone()))?;
    assert!(
        decoded
            .trades
            .iter()
            .any(|t| t.instrument.program == PUMP_FUN)
    );
    assert!(
        decoded
            .trades
            .iter()
            .any(|t| t.instrument.program == PUMP_SWAP)
    );
    let decoder = Decoder::new();
    let expected = transactions
        .iter()
        .flat_map(|t| {
            decoder.decode_logs(
                t["meta"]["logMessages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap()),
            )
        })
        .filter(|e| matches!(e.name.as_str(), "TradeEvent" | "BuyEvent" | "SellEvent"))
        .count();
    assert!(expected > 0);
    assert_eq!(decoded.trades.len(), expected);
    Ok(())
}

#[test]
fn failed_transactions_and_caught_failures_do_not_create_trades() -> Result<()> {
    for mut tx in fixture_transactions() {
        tx["meta"]["err"] = json!({"InstructionError":[0,"Custom"]});
        assert!(
            decode::block(10, &rpc_block(vec![tx.clone()]))?
                .trades
                .is_empty()
        );
        tx["meta"]["err"] = Value::Null;
        // Wrap execution in a router that catches the Pump failure.
        let logs = tx["meta"]["logMessages"].as_array_mut().unwrap();
        for l in logs.iter_mut() {
            let line = l.as_str().unwrap();
            if let Some((prefix, depth)) = line.split_once(" invoke [") {
                *l = json!(format!(
                    "{prefix} invoke [{}]",
                    depth.trim_end_matches(']').parse::<u32>()? + 1
                ));
            }
        }
        let last = logs
            .iter()
            .rposition(|l| {
                l.as_str() == Some(&format!("Program {PUMP_FUN} success"))
                    || l.as_str() == Some(&format!("Program {PUMP_SWAP} success"))
            })
            .unwrap();
        logs[last] = json!(
            logs[last]
                .as_str()
                .unwrap()
                .replace(" success", " failed: custom program error: 1")
        );
        logs.insert(0, json!(format!("Program {} invoke [1]", key(77))));
        logs.push(json!(format!("Program {} success", key(77))));
        assert!(decode::block(10, &rpc_block(vec![tx]))?.trades.is_empty());
    }
    Ok(())
}

#[test]
fn cpi_events_work_without_data_logs_and_truncated_logs_fail_closed() -> Result<()> {
    let mut txs = fixture_transactions();
    let expected = decode::block(10, &rpc_block(txs.clone()))?;
    for tx in &mut txs {
        tx["meta"]["logMessages"]
            .as_array_mut()
            .unwrap()
            .retain(|v| !v.as_str().unwrap().starts_with("Program data: "));
    }
    assert_eq!(decode::block(10, &rpc_block(txs.clone()))?, expected);
    txs[0]["meta"]["logMessages"]
        .as_array_mut()
        .unwrap()
        .push(json!("Log truncated"));
    assert!(decode::block(10, &rpc_block(txs)).is_err());
    Ok(())
}

#[test]
fn forged_data_from_other_program_is_not_a_trade() -> Result<()> {
    let mut tx = fixture_transactions().remove(0);
    let data = base64::engine::general_purpose::STANDARD.encode([0u8; 16]);
    let logs = tx["meta"]["logMessages"].as_array_mut().unwrap();
    logs.push(json!(format!("Program {} invoke [1]", key(88))));
    logs.push(json!(format!("Program data: {data}")));
    logs.push(json!(format!("Program {} success", key(88))));
    decode::block(10, &rpc_block(vec![tx]))?;
    Ok(())
}

#[test]
fn mainnet_multihop_curve_and_v1_transactions() -> Result<()> {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/mainnet-465321835.json"))?;
    assert_eq!(fixture["result"]["transactions"][0]["version"], 1);
    let decoded = decode::block(465321835, &fixture["result"])?;
    let trade = decoded.trades.iter().find(|t| t.tx_index == 1).unwrap();
    assert_eq!(
        trade.instrument.mint,
        "5Qfj5KTZPZMUTr1esg9hiWwiKXXzQejfYxSHCmi1pump"
    );
    assert_eq!(
        trade.instrument.quote,
        "3NZ9JMVBmGAqocybic2c7LQCJScmgsAZ6vQqTDzcqmJh"
    );
    assert_eq!(trade.instrument.quote_decimals, 8);
    assert!(trade.quote_raw > 0);
    Ok(())
}

#[test]
fn mainnet_multihop_intermediate_accounts_and_shared_event_discriminants() -> Result<()> {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/mainnet-465321836.json"))?;
    let decoded = decode::block(465321836, &fixture["result"])?;
    let hops: Vec<_> = decoded.trades.iter().filter(|t| t.tx_index == 1).collect();
    assert_eq!(hops.len(), 3);
    assert_eq!((hops[0].base_raw, hops[0].quote_raw), (255_867_322, 5_079));
    assert_eq!(
        (hops[1].base_raw, hops[1].quote_raw),
        (8_672_228_273, 255_867_322)
    );
    assert_eq!(
        (hops[2].base_raw, hops[2].quote_raw),
        (267_093_500_618, 8_672_228_273)
    );
    assert_eq!(hops[0].instrument.mint, hops[1].instrument.quote);
    assert_eq!(hops[1].instrument.mint, hops[2].instrument.quote);
    assert!(
        hops.iter()
            .all(|t| t.buy && t.instrument.program == PUMP_SWAP)
    );
    Ok(())
}

#[test]
fn omitted_initial_block_and_empty_ranges_do_not_advance_durable_cursor() -> Result<()> {
    let (_dir, mut store) = db();
    let mut source = Source {
        missing: false,
        manifest: vec![11, 12],
    };
    assert!(ingest(&mut source, &mut store, None, 100, 21).is_err());
    assert_eq!(store.cursor()?.unwrap().next_slot, 10);
    source.manifest.clear();
    let report = ingest(&mut source, &mut store, None, 100, 21)?;
    assert_eq!(report.scanned_through, Some(12));
    assert_eq!(store.cursor()?.unwrap().next_slot, 10);
    source.manifest = vec![10, 11, 12];
    assert_eq!(ingest(&mut source, &mut store, None, 100, 21)?.blocks, 3);
    Ok(())
}

#[test]
fn mainnet_buy_and_burn_is_a_trade_before_the_burn() -> Result<()> {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/mainnet-465321846.json"))?;
    let decoded = decode::block(465321846, &fixture["result"])?;
    assert_eq!(decoded.trades.len(), 1);
    assert!(decoded.trades[0].buy);
    assert_eq!(decoded.trades[0].instrument.program, PUMP_SWAP);
    assert!(decoded.trades[0].base_raw > 0 && decoded.trades[0].quote_raw > 0);
    Ok(())
}

#[test]
fn another_provider_cannot_insert_trades_from_other_programs() -> Result<()> {
    let (_dir, mut store) = db();
    let mut foreign = trade(0, 1, 1);
    foreign.instrument.program = key(77);
    assert!(store.commit(&block(10, 120, vec![foreign]), 10).is_err());
    assert_eq!(store.cursor()?.unwrap().trades, 0);
    assert_eq!(store.cursor()?.unwrap().next_slot, 10);
    Ok(())
}
