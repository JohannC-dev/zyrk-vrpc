use anyhow::Result;
use serde_json::{Value, json};
use std::collections::HashMap;
use token_history::model::{FinalizedBlock, Instrument, Trade};
use token_history::serve::{
    db::Writer,
    finality::{FinalizedSource, verify_pass},
    http::parse_query,
    ops::{Origin, SOL_MINT},
    query::{self, Params},
};

const MINT: &str = "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E";
const BUYER: &str = "Ffhmu4ax9KhXoRqLEh4D754XwbpbGtuzCrwZssegrtHe";
const HASH: &str = "5CeDYrzArdSpoDZ5oCcSje5CeUoH449CzaoEdi3fqCvM";

fn example() -> Value {
    let d: Value = serde_json::from_str(
        &std::fs::read_to_string("audits/pumpapi/examples-2026-10-14-00.json").unwrap(),
    )
    .unwrap();
    d["multiple_breakdown"].clone()
}

/// Ligne synthétique d'un achat simple, signature et slot paramétrables.
fn buy_row(sig: &str, slot: i64, ts: i64, sol: &str, trader: &str) -> Value {
    let mut r = example();
    r["signature"] = sig.into();
    r["block"] = slot.into();
    r["timestamp"] = ts.into();
    r["breakdown"] = json!([{"action":"buy","quoteAmount": serde_json::from_str::<Value>(sol).unwrap(),
        "tokenAmount": serde_json::from_str::<Value>("1000.5").unwrap(), "trader": trader}]);
    r
}

fn trade(sig: &str, tx: u32, ev: u32, buy: bool, base: u64, quote: u64) -> Trade {
    Trade {
        tx_index: tx,
        event_index: ev,
        signature: sig.into(),
        instrument: Instrument {
            program: "pump-amm".into(),
            pool: "p".into(),
            mint: MINT.into(),
            quote: SOL_MINT.into(),
            base_decimals: 6,
            quote_decimals: 9,
        },
        buy,
        base_raw: base,
        quote_raw: quote,
    }
}

struct Fake {
    head: u64,
    blocks: HashMap<u64, Vec<Trade>>,
    calls: u64,
}
impl FinalizedSource for Fake {
    fn finalized_slot(&mut self) -> Result<u64> {
        Ok(self.head)
    }
    fn finalized_block(&mut self, slot: u64) -> Result<Option<FinalizedBlock>> {
        self.calls += 1;
        Ok(self.blocks.get(&slot).map(|t| FinalizedBlock {
            slot,
            parent_slot: slot - 1,
            hash: HASH.into(),
            parent_hash: HASH.into(),
            time: 0,
            trades: t.clone(),
        }))
    }
}

fn p(q: &str) -> Params {
    parse_query(q)
}

fn publish(w: &mut Writer, sig: &str, slot: u64, ts: i64, extra: Vec<Trade>) -> Result<()> {
    let row = buy_row(sig, slot as i64, ts, "1", BUYER);
    w.ingest_rows([&row], Origin::Live, None)?;
    let mut trades = vec![trade(sig, 0, 0, true, 1_000_500_000, 1_000_000_000)];
    trades.extend(extra);
    let mut src = Fake {
        head: slot,
        blocks: HashMap::from([(slot, trades)]),
        calls: 0,
    };
    verify_pass(w, &mut src, 1)?;
    Ok(())
}

#[test]
fn publication_sequence_survives_complete_purge() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    publish(&mut w, "first", 100, 120_000, vec![])?;
    assert_eq!(
        query::events(&w.db, 0, 10, 1000)?["items"][0]["publishSeq"],
        1
    );
    assert_eq!(w.purge(1, 200_000_000)?.0, 1);
    publish(&mut w, "second", 101, 200_000_000, vec![])?;
    let events = query::events(&w.db, 1, 10, 1000)?;
    assert_eq!(events["headSeq"], 2);
    assert_eq!(events["items"].as_array().unwrap().len(), 1);
    assert_eq!(events["items"][0]["publishSeq"], 2);
    Ok(())
}

#[test]
fn missing_canonical_trade_revokes_lifetime_completeness() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    w.db.execute("INSERT INTO token_coverage VALUES(?1,0,1,1,NULL)", [MINT])?;
    publish(&mut w, "first", 100, 120_000, vec![])?;
    assert_eq!(
        query::token_totals(&w.db, MINT, &p(""))?["sinceCreation"]["complete"],
        true
    );
    publish(
        &mut w,
        "second",
        101,
        180_000,
        vec![trade("missing", 1, 0, true, 1, 1)],
    )?;
    assert_eq!(
        query::token_totals(&w.db, MINT, &p(""))?["sinceCreation"]["complete"],
        false
    );
    assert_eq!(
        query::events(&w.db, 1, 10, 1000)?["items"][0]["sinceCreationComplete"],
        false
    );
    assert_eq!(
        serde_json::to_value(query::coverage(
            &w.db,
            0,
            300_000,
            query::Scope::Mint(MINT)
        )?)?["complete"],
        false
    );
    Ok(())
}

#[test]
fn legacy_proofs_are_withdrawn_and_reverified() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    w.db.execute("INSERT INTO token_coverage VALUES(?1,0,1,1,NULL)", [MINT])?;
    publish(&mut w, "legacy", 100, 120_000, vec![])?;
    w.db.execute_batch(
        "ALTER TABLE canonical_trades DROP COLUMN quote_mint;
        ALTER TABLE canonical_trades DROP COLUMN base_decimals;
        ALTER TABLE canonical_trades DROP COLUMN quote_decimals;
        ALTER TABLE canonical_trades DROP COLUMN ts_ms;
        DELETE FROM meta WHERE key='publication_high_water'; PRAGMA user_version=1;",
    )?;
    drop(w);
    let mut w = Writer::open(dir.path())?;
    assert_eq!(
        query::events(&w.db, 0, 10, 1000)?["items"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        query::token_totals(&w.db, MINT, &p(""))?["sinceCreation"]["complete"],
        false
    );
    let mut wrong = trade("legacy", 0, 0, true, 1_000_500_000, 1_000_000_000);
    wrong.instrument.quote = token_history::serve::ops::USDC_MINT.into();
    let mut src = Fake {
        head: 100,
        blocks: HashMap::from([(100, vec![wrong])]),
        calls: 0,
    };
    verify_pass(&mut w, &mut src, 1)?;
    assert!(
        query::events(&w.db, 0, 10, 1000)?["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(query::events(&w.db, 0, 10, 1000)?["headSeq"], 1);
    let gap_end: i64 = w.db.query_row(
        "SELECT to_ms FROM gaps WHERE source='schema migration'",
        [],
        |r| r.get(0),
    )?;
    let mut created = buy_row("new-token", 101, gap_end + 1, "1", BUYER);
    created["mint"] = BUYER.into();
    created["action"] = "create".into();
    created["breakdown"] = json!([]);
    w.ingest_rows([&created], Origin::Live, None)?;
    assert_eq!(
        query::token_totals(&w.db, BUYER, &p(""))?["sinceCreation"]["complete"],
        true
    );
    Ok(())
}

#[test]
fn usd_missing_is_detected_before_filtering() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    publish(&mut w, "unvalued", 100, 90_000, vec![])?;
    w.db.execute(
        "UPDATE minute_volume SET buy_usd_micro=0,sell_usd_micro=0,usd_missing=1",
        [],
    )?;
    let result = query::volume_search(
        &w.db,
        &p("since=60&until=120&currency=USD&min=1&allow_partial=true"),
    )?;
    assert!(result["items"].as_array().unwrap().is_empty());
    assert_eq!(result["partial"], true);
    assert_eq!(result["coverage"]["usdUnvaluedOperations"], 1);
    Ok(())
}

#[test]
fn failed_verifier_health_update_is_atomic() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    w.set_meta("verifier_last_ok_ms", "1")?;
    w.set_meta("verifier_error", "previous failure")?;
    w.db.execute_batch(
        "CREATE TRIGGER reject_health_clear BEFORE UPDATE ON meta
        WHEN NEW.key='verifier_error' AND NEW.value=''
        BEGIN SELECT RAISE(ABORT,'health update failed'); END;",
    )?;
    let mut src = Fake {
        head: 100,
        blocks: HashMap::new(),
        calls: 0,
    };
    assert!(verify_pass(&mut w, &mut src, 1).is_err());
    assert_eq!(query::meta_i64(&w.db, "verifier_last_ok_ms")?, Some(1));
    Ok(())
}

#[test]
fn skipped_provider_operation_makes_window_incomplete() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    let mut row = buy_row("bad", 100, 90_000, "1", BUYER);
    row["breakdown"][0]["quoteAmount"] = "invalid".into();
    assert_eq!(w.ingest_rows([&row], Origin::Live, None)?.skipped_ops, 1);
    let result = query::token_operations(
        &w.db,
        MINT,
        &p("since_ms=60000&until_ms=120000&allow_partial=true"),
    )?;
    assert_eq!(result["partial"], true);
    assert_eq!(result["coverage"]["complete"], false);
    Ok(())
}

#[test]
fn inverted_usdc_pool_preserves_units_and_usd_volume() -> Result<()> {
    use token_history::serve::ops::USDC_MINT;
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    let mut row = buy_row("inverted", 100, 90_000, "1.25", BUYER);
    row["quoteMint"] = USDC_MINT.into();
    row["quoteDecimals"] = 6.into();
    row["quotePriceUsd"] = json!(2);
    w.ingest_rows([&row], Origin::Live, None)?;
    let mut inverted = trade("inverted", 0, 0, false, 1_250_000, 1_000_500_000);
    inverted.instrument.mint = USDC_MINT.into();
    inverted.instrument.quote = MINT.into();
    inverted.instrument.base_decimals = 6;
    inverted.instrument.quote_decimals = 6;
    let mut src = Fake {
        head: 100,
        blocks: HashMap::from([(100, vec![inverted])]),
        calls: 0,
    };
    assert_eq!(verify_pass(&mut w, &mut src, 1)?.published, 1);
    let ops = query::token_operations(
        &w.db,
        MINT,
        &p("since_ms=60000&until_ms=120000&allow_partial=true"),
    )?;
    assert_eq!(ops["items"][0]["quote"]["mint"], USDC_MINT);
    assert_eq!(ops["items"][0]["quote"]["amount"], "1.25");
    assert_eq!(ops["items"][0]["quote"]["decimals"], 6);
    let native = query::volume_search(
        &w.db,
        &p(&format!(
            "since=60&until=120&quote={USDC_MINT}&allow_partial=true"
        )),
    )?;
    assert_eq!(native["unit"], USDC_MINT);
    assert_eq!(native["scale"], 6);
    assert_eq!(native["items"][0]["volume"], "1.25");
    let usd = query::volume_search(
        &w.db,
        &p("since=60&until=120&currency=USD&allow_partial=true"),
    )?;
    assert_eq!(usd["unit"], "USD");
    assert_eq!(usd["scale"], 6);
    assert_eq!(usd["items"][0]["volume"], "2.5");
    Ok(())
}

#[test]
fn skipped_data_never_regains_lifetime_completeness_after_purge() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut w = Writer::open(dir.path())?;
    w.db.execute("INSERT INTO token_coverage VALUES(?1,0,1,1,NULL)", [MINT])?;
    let mut bad = buy_row("bad", 100, 90_000, "1", BUYER);
    bad["breakdown"][0]["tokenAmount"] = json!("invalid");
    assert_eq!(w.ingest_rows([&bad], Origin::Live, None)?.skipped_ops, 1);
    assert_eq!(
        query::token_totals(&w.db, MINT, &p(""))?["sinceCreation"]["complete"],
        false
    );
    w.db.execute(
        "UPDATE token_coverage SET complete=1,reason=NULL WHERE mint=?1",
        [MINT],
    )?;
    let row = buy_row("skipped", 101, 120_000, "1", BUYER);
    w.ingest_rows([&row], Origin::Live, None)?;
    let mut src = Fake {
        head: 101,
        blocks: HashMap::new(),
        calls: 0,
    };
    assert_eq!(verify_pass(&mut w, &mut src, 1)?.unverifiable, 1);
    w.purge(1, 200_000_000)?;
    assert_eq!(
        query::token_totals(&w.db, MINT, &p(""))?["sinceCreation"]["complete"],
        false
    );
    Ok(())
}
