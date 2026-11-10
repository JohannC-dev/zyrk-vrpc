use super::*;
use serde_json::json;

fn k(i: u8) -> Key {
    [i; 32]
}
fn addr(i: u8) -> String {
    bs58::encode([i; 32]).into_string()
}
#[allow(clippy::too_many_arguments)]
fn trade(
    tx: u32,
    ordinal: u16,
    proto: u8,
    pool: u8,
    user: u8,
    side: u8,
    token: u64,
    quote: u64,
) -> ChainEvent {
    ChainEvent {
        tx,
        ordinal,
        kind: Kind::Trade,
        proto,
        pool: k(pool),
        mint: None,
        user: Some(k(user)),
        trades: vec![TradeKey {
            side,
            tokens: vec![token],
            quotes: vec![quote],
        }],
    }
}
fn block(events: Vec<ChainEvent>) -> ChainBlock {
    let mut txs: Vec<ChainTx> = events
        .iter()
        .map(|e| ChainTx {
            index: e.tx,
            signature: Some([e.tx as u8 + 1; 64]),
            fee_payer: e.user,
        })
        .collect();
    txs.dedup_by_key(|t| t.index);
    ChainBlock {
        slot: 10,
        time: 1_700_000_000,
        hash: "h".into(),
        parent_hash: "p".into(),
        txs,
        events,
    }
}
/// A pumpswap row of one or more operations (token at 6, SOL at 9 decimals).
fn row(line: u64, pool: u8, ops: &[(&str, u8, &str, &str)]) -> Value {
    json!({"_liveLine": line, "block": 10, "timestamp": 1, "action": ops[0].0, "pool": "pump-amm",
        "poolId": addr(pool), "mint": addr(200), "quoteMint": crate::serve::ops::SOL_MINT, "decimals": 6,
        "txSigner": addr(ops[0].1),
        "breakdown": ops.iter().map(|(a, t, tok, q)| json!({"action": a, "trader": addr(*t),
            "tokenAmount": serde_json::from_str::<Value>(tok).unwrap(),
            "quoteAmount": serde_json::from_str::<Value>(q).unwrap()})).collect::<Vec<_>>()})
}

#[test]
fn joins_rows_to_their_transactions_in_chain_order() {
    // Provider order: line 1 (tx 7) before line 2 (tx 3).
    let b = block(vec![
        trade(3, 0, 1, 50, 2, 0, 2_000_000, 20_000_000),
        trade(7, 0, 1, 50, 1, 0, 1_000_000, 10_000_000),
        trade(7, 1, 1, 50, 1, 1, 500_000, 4_000_000),
    ]);
    let a = RowKeys::of(
        0,
        &row(
            1,
            50,
            &[("buy", 1, "1", "0.01"), ("sell", 1, "0.5", "0.004")],
        ),
    );
    let c = RowKeys::of(1, &row(2, 50, &[("buy", 2, "2", "0.02")]));
    let (o, unmatched) = match_slot(&b, &[&a, &c]);
    assert_eq!(unmatched, 0);
    assert_eq!(
        o[0],
        RowOrder {
            flags: flags::KNOWN,
            tx: 7,
            events: vec![0, 1]
        }
    );
    assert_eq!(
        o[1],
        RowOrder {
            flags: flags::KNOWN,
            tx: 3,
            events: vec![0]
        }
    );
    assert_eq!(o[0].event_of(1), 1);
}

#[test]
fn a_different_quote_is_flagged_and_unknown_rows_stay_unknown() {
    let b = block(vec![trade(4, 2, 1, 50, 1, 0, 1_000_000, 10_000_001)]);
    let a = RowKeys::of(0, &row(1, 50, &[("buy", 1, "1", "0.01")]));
    let wrong_amount = RowKeys::of(1, &row(2, 50, &[("buy", 1, "1.5", "0.01")]));
    let other_pool = RowKeys::of(2, &row(3, 51, &[("buy", 1, "1", "0.01")]));
    let (o, _) = match_slot(&b, &[&a, &wrong_amount, &other_pool]);
    assert_eq!(o[0].flags, flags::KNOWN | flags::AMOUNT_DIFFERS);
    assert_eq!((o[0].tx, o[0].event_of(0)), (4, 2));
    assert_eq!(o[1], RowOrder::unknown(flags::UNKNOWN_NO_MATCH));
    assert_eq!(o[2], RowOrder::unknown(flags::UNKNOWN_NO_MATCH));
}

#[test]
fn identical_rows_take_transactions_in_arrival_order_and_are_flagged() {
    let b = block(vec![
        trade(2, 0, 1, 50, 1, 0, 1_000_000, 10_000_000),
        trade(9, 0, 1, 50, 1, 0, 1_000_000, 10_000_000),
    ]);
    let late = RowKeys::of(0, &row(8, 50, &[("buy", 1, "1", "0.01")]));
    let early = RowKeys::of(1, &row(3, 50, &[("buy", 1, "1", "0.01")]));
    let (o, _) = match_slot(&b, &[&late, &early]);
    assert_eq!((o[1].tx, o[0].tx), (2, 9));
    assert!(o.iter().all(|r| r.flags == flags::KNOWN | flags::AMBIGUOUS));
}

#[test]
fn a_signature_names_the_transaction() {
    let b = block(vec![
        trade(2, 0, 1, 50, 1, 0, 1_000_000, 10_000_000),
        trade(9, 0, 1, 50, 1, 0, 1_000_000, 10_000_000),
    ]);
    let mut v = row(1, 50, &[("buy", 1, "1", "0.01")]);
    v["signature"] = bs58::encode([10u8; 64]).into_string().into();
    let r = RowKeys::of(0, &v);
    let (o, _) = match_slot(&b, &[&r]);
    assert_eq!(
        o[0],
        RowOrder {
            flags: flags::KNOWN | flags::BY_SIGNATURE,
            tx: 9,
            events: vec![0]
        }
    );
    v["signature"] = bs58::encode([99u8; 64]).into_string().into();
    let (o, _) = match_slot(&b, &[&RowKeys::of(0, &v)]);
    assert_eq!(o[0], RowOrder::unknown(flags::UNKNOWN_NO_MATCH));
}

#[test]
fn pumpswap_events_read_both_pool_orientations() {
    let f = json!({"pool": addr(50), "user": addr(1), "base_amount_in": 6_399_778u64,
        "quote_amount_out": 15_858_899_169u64, "user_quote_amount_out": 15_811_322_471u64});
    let (kind, proto, pool, _, user, trades) =
        event_keys(&pump_decode::Program::PumpSwap, "SellEvent", &f).unwrap();
    assert_eq!(
        (kind, proto, pool, user),
        (Kind::Trade, 1, k(50), Some(k(1)))
    );
    // A pool whose base is SOL: the provider's buy of the token.
    assert!(
        trades.iter().any(|t| t.side == 0
            && t.tokens.contains(&15_858_899_169)
            && t.quotes == vec![6_399_778])
    );
    assert!(
        trades
            .iter()
            .any(|t| t.side == 1 && t.tokens == vec![6_399_778])
    );
    let tf = json!({"mint": addr(7), "user": addr(1), "is_buy": true, "token_amount": 5u64, "sol_amount": 0u64, "quote_amount": 3u64});
    let (_, proto, pool, _, _, trades) =
        event_keys(&pump_decode::Program::PumpFun, "TradeEvent", &tf).unwrap();
    assert_eq!((proto, pool, trades[0].quotes.clone()), (0, k(7), vec![3]));
}

#[test]
fn rows_without_trades_join_their_event() {
    let mut b = block(vec![trade(1, 1, 0, 7, 1, 0, 5, 3)]);
    b.events.insert(
        0,
        ChainEvent {
            tx: 1,
            ordinal: 0,
            kind: Kind::Create,
            proto: 0,
            pool: k(7),
            mint: Some(k(7)),
            user: Some(k(1)),
            trades: vec![],
        },
    );
    let create = json!({"_liveLine": 1, "block": 10, "action": "create", "pool": "pump", "mint": addr(7), "txSigner": addr(1)});
    let fees = json!({"_liveLine": 2, "block": 10, "action": "distributeFees", "pool": "pump", "mint": addr(7)});
    let (o, _) = match_slot(&b, &[&RowKeys::of(0, &create), &RowKeys::of(1, &fees)]);
    assert_eq!(
        o[0],
        RowOrder {
            flags: flags::KNOWN,
            tx: 1,
            events: vec![0]
        }
    );
    assert_eq!(o[1], RowOrder::unknown(flags::UNKNOWN_NO_MATCH));
    let nothing = json!({"_liveLine": 3, "action": "buy", "pool": "pump", "mint": addr(7)});
    assert_eq!(
        match_slot(&b, &[&RowKeys::of(0, &nothing)]).0[0].flags,
        flags::UNKNOWN_NO_KEY
    );
    let odd = json!({"_liveLine": 3, "block": 10, "action": "transfer", "pool": "other"});
    assert_eq!(
        match_slot(&b, &[&RowKeys::of(0, &odd)]).0[0].flags,
        flags::UNKNOWN_NO_KEY
    );
}

#[test]
fn order_file_round_trips_and_rejects_damage() {
    let dir = tempfile::tempdir().unwrap();
    let orders: Vec<RowOrder> = (0..10_000u32)
        .map(|i| match i % 5 {
            0 => RowOrder::unknown(flags::UNKNOWN_NO_MATCH),
            1 => RowOrder {
                flags: flags::KNOWN | flags::AMBIGUOUS,
                tx: 70_000 + i,
                events: vec![NO_EVENT, 3],
            },
            _ => RowOrder {
                flags: flags::KNOWN,
                tx: i % 1500,
                events: vec![(i % 4) as u16],
            },
        })
        .collect();
    let times = vec![
        (100, 1_700_000_000),
        (101, 1_700_000_000),
        (105, 1_700_000_002),
    ];
    let rev = order_revision("2026-11-07-12", 10_000, "{}");
    let bytes = write_order_file(
        dir.path(),
        rev,
        &orders,
        &times,
        &[(100, 110)],
        &json!({"x": 1}),
    )
    .unwrap();
    let f = OrderFile::open(dir.path()).unwrap().unwrap();
    assert_eq!((f.revision, f.rows, f.bytes()), (rev, 10_000, bytes));
    assert_eq!(
        (f.block_time(105), f.block_time(104)),
        (Some(1_700_000_002), None)
    );
    assert_eq!(f.covered, vec![(100, 110)]);
    assert_eq!(f.stats().unwrap(), json!({"x": 1}));
    let mut r = OrderReader::new(f);
    for i in [0u32, 1, 2, 4095, 4096, 9_999] {
        assert_eq!(r.get(i).unwrap(), orders[i as usize]);
    }
    assert_eq!(r.get(10_000).unwrap().flags, flags::UNKNOWN_NOT_COVERED);
    // Rows decoded one by one equal the whole-chunk decoding, every row.
    for k in 0..3 {
        let whole = r.file.chunk(k).unwrap();
        let indexed = r.file.indexed_chunk(k).unwrap();
        for (i, o) in whole.iter().enumerate() {
            assert_eq!(&indexed.get(i).unwrap(), o);
        }
    }
    assert_eq!(
        (0..10_000).map(|i| r.get(i).unwrap()).collect::<Vec<_>>(),
        orders
    );
    assert!(OrderFile::open(&dir.path().join("none")).unwrap().is_none());
    // Truncation or a flipped byte: an error, never a wrong order.
    let p = dir.path().join(ORDER_FILE);
    let data = std::fs::read(&p).unwrap();
    std::fs::write(&p, &data[..data.len() - 3]).unwrap();
    assert!(OrderFile::open(dir.path()).is_err());
    for at in [10usize, data.len() / 2, data.len() - 20] {
        let mut d = data.clone();
        d[at] ^= 0x55;
        std::fs::write(&p, &d).unwrap();
        let read = OrderFile::open(dir.path()).and_then(|f| {
            let mut r = OrderReader::new(f.context("file")?);
            (0..10_000).map(|i| r.get(i)).collect::<Result<Vec<_>>>()
        });
        assert!(read.is_err() || read.unwrap() == orders, "byte {at}");
    }
}

#[test]
fn float_rounded_provider_amounts_still_join() {
    assert!(same_amount(
        262_470_383_846_704_131,
        262_470_383_846_704_130
    ));
    assert!(!same_amount(1_000_001, 1_000_000));
    assert!(!same_amount(
        262_470_383_846_704_131,
        262_470_383_000_000_000
    ));
}

struct Blocks(Vec<ChainBlock>, bool);
impl hour::BlockSource for Blocks {
    fn blocks(
        &mut self,
        from: u64,
        to: u64,
        f: &mut dyn FnMut(ChainBlock) -> Result<()>,
    ) -> Result<()> {
        for b in self.0.iter().filter(|b| (from..=to).contains(&b.slot)) {
            f(b.clone())?;
        }
        Ok(())
    }
    fn exact_coverage(&self) -> bool {
        self.1
    }
}

#[test]
fn a_row_of_a_slot_without_finalized_block_is_flagged() {
    let mut b = block(vec![trade(4, 0, 1, 50, 1, 0, 1_000_000, 10_000_000)]);
    b.slot = 10;
    let on_chain = RowKeys::of(0, &row(1, 50, &[("buy", 1, "1", "0.01")]));
    let mut v = row(2, 50, &[("buy", 1, "1", "0.01")]);
    v["block"] = 11.into();
    let forked = RowKeys::of(1, &v);
    let rows = [on_chain, forked];
    for (exact, flag) in [
        (true, flags::NOT_FINALIZED),
        (false, flags::UNKNOWN_NOT_COVERED),
    ] {
        let mut stats = MatchStats::default();
        let (o, times, covered) =
            hour::order_rows(&rows, &mut Blocks(vec![b.clone()], exact), &mut stats).unwrap();
        assert_eq!((o[0].tx, o[1].flags), (4, flag));
        assert_eq!((times, covered), (vec![(10, b.time)], vec![(10, 11)]));
        assert_eq!(stats.not_finalized, u64::from(exact));
    }
}

/// A creator fee row without mint (`recipients` = the creator).
fn creator_fee_row(line: u64, creator: u8, amount: &str) -> Value {
    let mut r = serde_json::Map::new();
    r.insert(
        addr(creator),
        serde_json::from_str(&format!(r#"{{"amount":{amount}}}"#)).unwrap(),
    );
    json!({"_liveLine": line, "block": 10, "timestamp": 1, "action": "distributeFees",
        "type": "creator", "pool": "pump-amm", "mint": null, "feeMint": "sol",
        "txSigner": addr(creator), "recipients": r})
}
fn collect(tx: u32, creator: u8, raw: u64) -> ChainEvent {
    ChainEvent {
        tx,
        ordinal: 0,
        kind: Kind::CreatorFee,
        proto: 0,
        pool: k(creator),
        mint: None,
        user: Some(k(creator)),
        trades: vec![TradeKey {
            side: 0,
            tokens: vec![],
            quotes: vec![raw],
        }],
    }
}

#[test]
fn creator_fees_without_mint_join_their_collection_by_creator_and_amount() {
    // Two collections of the same creator in the slot, and another creator.
    let b = block(vec![
        collect(3, 7, 2_000_000_000),
        collect(5, 7, 1_500_000),
        collect(6, 8, 42),
    ]);
    let rows = [
        RowKeys::of(0, &creator_fee_row(1, 7, "0.0015")),
        RowKeys::of(1, &creator_fee_row(2, 7, "2")),
        RowKeys::of(2, &creator_fee_row(3, 8, "0.5")),
        RowKeys::of(3, &creator_fee_row(4, 9, "1")),
    ];
    assert_eq!(rows[0].kind, Some(Kind::CreatorFee));
    assert_eq!(rows[0].pool, Some(k(7)));
    let (o, _) = match_slot(&b, &rows.iter().collect::<Vec<_>>());
    assert_eq!((o[0].flags, o[0].tx), (flags::KNOWN, 5));
    assert_eq!((o[1].flags, o[1].tx), (flags::KNOWN, 3));
    // The creator's only collection, with another amount.
    assert_eq!(
        (o[2].flags, o[2].tx),
        (flags::KNOWN | flags::AMOUNT_DIFFERS, 6)
    );
    assert_eq!(o[3].flags, flags::UNKNOWN_NO_MATCH);
    let mut stats = MatchStats::default();
    for (o, r) in o.iter().zip(&rows) {
        stats.add(o, r);
    }
    assert_eq!(
        (
            stats.creator_fees,
            stats.creator_fees_known,
            stats.creator_fees_amount_differs
        ),
        (4, 3, 1)
    );
}

#[test]
fn collect_creator_fee_events_are_keyed_by_creator() {
    let creator = addr(4);
    let f = json!({"creator": creator, "creator_fee": 77, "quote_mint": addr(0), "timestamp": 1});
    let (kind, proto, pool, mint, _, t) =
        event_keys(&pump_decode::Program::PumpFun, "CollectCreatorFeeEvent", &f).unwrap();
    assert_eq!((kind, proto, pool, mint), (Kind::CreatorFee, 0, k(4), None));
    assert_eq!(t[0].quotes, vec![77]);
    let f = json!({"coin_creator": creator, "coin_creator_fee": 9});
    let (kind, proto, pool, ..) = event_keys(
        &pump_decode::Program::PumpSwap,
        "CollectCoinCreatorFeeEvent",
        &f,
    )
    .unwrap();
    assert_eq!((kind, proto, pool), (Kind::CreatorFee, 0, k(4)));
}
