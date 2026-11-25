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
    // With its fees: the amount in the curve, then what the buyer paid (the
    // provider's since 2026-11-21).
    let tf = json!({"mint": addr(7), "user": addr(1), "is_buy": false, "token_amount": 5u64,
        "sol_amount": 1_000_000_000u64, "fee": 9_500_000u64, "creator_fee": 3_000_000u64});
    let (_, _, _, _, _, trades) =
        event_keys(&pump_decode::Program::PumpFun, "TradeEvent", &tf).unwrap();
    assert_eq!(trades[0].quotes, vec![1_000_000_000, 987_500_000]);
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

/// A fake SQD portal: answers each request with `reply(path, body)` =
/// `(status, body, cut)`; `cut` announces more bytes than it sends, then
/// closes (a body cut by the network).
fn fake_portal(
    reply: impl Fn(&str, &Value) -> (u16, String, bool) + Send + 'static,
) -> (String, std::thread::JoinHandle<()>) {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let handle = std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut first = String::new();
            if reader.read_line(&mut first).unwrap_or(0) == 0 {
                continue;
            }
            let path = first.split(' ').nth(1).unwrap_or("").to_owned();
            if path == "/stop" {
                return;
            }
            let mut len = 0usize;
            loop {
                let mut h = String::new();
                reader.read_line(&mut h).unwrap();
                if h == "\r\n" {
                    break;
                }
                if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                    len = v.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; len];
            reader.read_exact(&mut body).unwrap();
            let q = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let (status, text, cut) = reply(&path, &q);
            let announced = if cut { text.len() + 1000 } else { text.len() };
            let _ = write!(
                stream,
                "HTTP/1.1 {status} X\r\ncontent-length: {announced}\r\nconnection: close\r\n\r\n{text}"
            );
        }
    });
    (url, handle)
}

fn portal_block(slot: u64) -> String {
    json!({"header": {"number": slot, "hash": format!("h{slot}"),
        "parentHash": format!("h{}", slot - 1), "timestamp": 1_700_000_000 + slot as i64},
        "transactions": [], "instructions": []})
    .to_string()
        + "\n"
}

fn stop(url: &str, h: std::thread::JoinHandle<()>) {
    let _ = ureq::get(format!("{url}/stop")).call();
    h.join().unwrap();
}

#[test]
fn an_empty_portal_batch_before_the_end_is_an_error_unless_finalized_past_it() {
    for (head, ok) in [(105u64, false), (500, true)] {
        let (url, h) = fake_portal(move |path, q| match path {
            "/finalized-head" => (200, json!({"number": head}).to_string(), false),
            _ if q["fromBlock"] == 100 => (200, portal_block(100) + &portal_block(101), false),
            // Nothing after 101: skipped slots, or a portal whose data lags.
            _ => (200, String::new(), false),
        });
        let mut p = sqd::Portal::new(&url).unwrap();
        let mut got = vec![];
        let r = p.blocks(100, 110, &mut |b| {
            got.push(b.slot);
            Ok(())
        });
        assert_eq!(r.is_ok(), ok, "head {head}: {r:?}");
        assert_eq!(got, vec![100, 101]);
        stop(&url, h);
    }
    // Far below the head, a long run without any block is refused too.
    let (url, h) = fake_portal(|path, q| match path {
        "/finalized-head" => (200, json!({"number": 10_000}).to_string(), false),
        _ if q["fromBlock"] == 100 => (200, portal_block(100), false),
        _ => (200, String::new(), false),
    });
    let mut p = sqd::Portal::new(&url).unwrap();
    assert!(p.blocks(100, 1_000, &mut |_| Ok(())).is_err());
    stop(&url, h);
}

#[test]
fn a_huge_portal_line_is_refused_not_buffered_or_retried() {
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let seen = calls.clone();
    let (url, h) = fake_portal(move |_, _| {
        seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        (200, portal_block(100) + &"x".repeat(10_000) + "\n", false)
    });
    let mut p = sqd::Portal::new(&url).unwrap();
    p.line_limit = 4096;
    let e = p.blocks(100, 104, &mut |_| Ok(())).unwrap_err();
    assert!(format!("{e:#}").contains("longer than 4096"), "{e:#}");
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    stop(&url, h);
}

#[test]
fn a_cut_portal_body_resumes_after_its_last_block() {
    let calls = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
    let seen = calls.clone();
    let (url, h) = fake_portal(move |_, q| {
        seen.lock().unwrap().push(q["fromBlock"].clone());
        if q["fromBlock"] == 100 {
            // Two whole blocks, then the connection drops mid-body.
            (
                200,
                portal_block(100) + &portal_block(101) + "{\"head",
                true,
            )
        } else {
            (200, (102..=104).map(portal_block).collect(), false)
        }
    });
    let mut p = sqd::Portal::new(&url).unwrap();
    p.max_wait = std::time::Duration::from_secs(30);
    let mut got = vec![];
    p.blocks(100, 104, &mut |b| {
        got.push(b.slot);
        Ok(())
    })
    .unwrap();
    assert_eq!(got, vec![100, 101, 102, 103, 104]);
    assert_eq!(*calls.lock().unwrap(), vec![json!(100), json!(102)]);
    stop(&url, h);
}

#[test]
fn corrupt_order_files_never_panic() {
    // Coverage and times whose deltas overflow: an error, not a wrap or a panic.
    let mut raw = vec![];
    put_varint(&mut raw, 1);
    put_varint(&mut raw, u64::MAX);
    put_varint(&mut raw, 5);
    put_varint(&mut raw, 0);
    assert!(decode_times(&raw).is_err());
    let mut raw = vec![];
    put_varint(&mut raw, 0);
    put_varint(&mut raw, 2);
    for _ in 0..2 {
        put_varint(&mut raw, u64::MAX / 2 + 1);
        put_varint(&mut raw, 0);
    }
    assert!(decode_times(&raw).is_err());
    // A footer declaring huge chunks is refused at open.
    let dir = tempfile::tempdir().unwrap();
    let orders = vec![RowOrder::unknown(flags::UNKNOWN_NO_MATCH); 10];
    let rev = order_revision("2026-11-07-12", 10, "{}");
    write_order_file(dir.path(), rev, &orders, &[], &[], &json!({})).unwrap();
    let p = dir.path().join(ORDER_FILE);
    let mut data = std::fs::read(&p).unwrap();
    let at = data.len() - 8 - TAIL + 36;
    data[at..at + 4].copy_from_slice(&(1u32 << 20).to_le_bytes());
    std::fs::write(&p, &data).unwrap();
    assert!(OrderFile::open(dir.path()).is_err());
}

/// A fake JSON-RPC node: `blocks` are the finalized slots it knows, `head`
/// its finalized slot; `busy` answers 429 to everything.
fn fake_rpc(head: u64, blocks: Vec<u64>, busy: bool) -> (String, std::thread::JoinHandle<()>) {
    fake_rpc_from(head, blocks, busy, None)
}

/// `fake_rpc` whose `getFirstAvailableBlock` answers `floor` (an error
/// without).
fn fake_rpc_from(
    head: u64,
    blocks: Vec<u64>,
    busy: bool,
    floor: Option<u64>,
) -> (String, std::thread::JoinHandle<()>) {
    fake_portal(move |_, q| {
        if busy {
            return (429, String::new(), false);
        }
        let result = match q["method"].as_str() {
            Some("getSlot") => json!(head),
            Some("getFirstAvailableBlock") if floor.is_some() => json!(floor),
            Some("getBlocks") => {
                let (a, b) = (
                    q["params"][0].as_u64().unwrap(),
                    q["params"][1].as_u64().unwrap(),
                );
                json!(
                    blocks
                        .iter()
                        .filter(|s| (a..=b).contains(s))
                        .collect::<Vec<_>>()
                )
            }
            _ => return (200, json!({"error": {"code": -32601}}).to_string(), false),
        };
        (
            200,
            json!({"jsonrpc": "2.0", "id": 1, "result": result}).to_string(),
            false,
        )
    })
}

fn rpcs(urls: Vec<String>) -> finality::Rpcs {
    let mut r = finality::Rpcs::new(urls).unwrap();
    r.interval = std::time::Duration::ZERO;
    r.backoff = std::time::Duration::from_millis(10);
    r.max_wait = std::time::Duration::from_millis(50);
    r
}

#[test]
fn finality_flags_rows_of_slots_without_block_and_leaves_order_unknown() {
    // 1000..=1199, slot 1050 skipped by the finalized chain.
    let blocks: Vec<u64> = (1000..1200).filter(|s| *s != 1050).collect();
    let (url, h) = fake_rpc(10_000, blocks, false);
    let row = |n: u32, slot: u64| {
        RowKeys::of(n, &json!({"block": slot, "pool": "pump", "action": "buy"}))
    };
    let rows = vec![row(0, 1000), row(1, 1050), row(2, 1199), row(3, 1100)];
    let mut src = rpcs(vec![url.clone()]);
    let mut stats = MatchStats::default();
    let (orders, times, ranges) = hour::order_rows(&rows, &mut src, &mut stats).unwrap();
    let f: Vec<u8> = orders.iter().map(|o| o.flags).collect();
    use flags::*;
    assert_eq!(
        f,
        vec![
            UNKNOWN_NOT_COVERED,
            NOT_FINALIZED,
            UNKNOWN_NOT_COVERED,
            UNKNOWN_NOT_COVERED
        ]
    );
    assert!(orders.iter().all(|o| !o.known()));
    assert!(times.is_empty(), "no block times from finality");
    assert_eq!(ranges, vec![(1000, 1199)]);
    assert_eq!(stats.not_finalized, 1);
    stop(&url, h);
}

#[test]
fn finality_never_calls_a_slot_skipped_before_the_range_is_finalized() {
    let (url, h) = fake_rpc(1199 + finality::MARGIN - 1, vec![1000], false);
    let mut src = rpcs(vec![url.clone()]);
    assert!(src.finalized_blocks(1000, 1199).is_err());
    stop(&url, h);
}

#[test]
fn finality_falls_back_to_the_next_rpc_on_overload_or_missing_history() {
    let blocks: Vec<u64> = (1000..1200).collect();
    let (busy, h1) = fake_rpc(0, vec![], true);
    // A node without that history: finalized head is fine, but no blocks.
    let (empty, h2) = fake_rpc(10_000, vec![], false);
    let (good, h3) = fake_rpc(10_000, blocks.clone(), false);
    let mut src = rpcs(vec![busy.clone(), empty.clone(), good.clone()]);
    assert_eq!(src.finalized_blocks(1000, 1199).unwrap(), blocks);
    assert!(src.stats.retries >= 2, "{:?}", src.stats);
    // Every node failing: an error after `max_wait`, never an empty answer.
    let mut src = rpcs(vec![busy.clone(), empty.clone()]);
    assert!(src.finalized_blocks(1000, 1199).is_err());
    for (u, h) in [(busy, h1), (empty, h2), (good, h3)] {
        stop(&u, h);
    }
}

#[test]
fn finality_splits_ranges_longer_than_one_request() {
    let end = finality::MAX_RANGE + 9;
    let blocks: Vec<u64> = (0..=end).collect();
    let (url, h) = fake_rpc(end + 1000, blocks, false);
    let mut src = rpcs(vec![url.clone()]);
    assert_eq!(src.finalized_blocks(0, end).unwrap().len() as u64, end + 1);
    // getSlot, getFirstAvailableBlock once, then two getBlocks; the range
    // asked is widened by PAD at the end (none before slot 0).
    assert_eq!(
        (src.stats.requests, src.stats.slots_checked),
        (4, end + 1 + finality::PAD)
    );
    stop(&url, h);
}

/// Real trades of slots a node did not return are never called skipped: a
/// partial answer (lagging node, pruned edge, hole) is refused and the next
/// RPC asked.
#[test]
fn finality_refuses_partial_answers() {
    let all: Vec<u64> = (900..1300).collect();
    let without = |lo: u64, hi: u64| -> Vec<u64> {
        all.iter()
            .copied()
            .filter(|s| !(lo..hi).contains(s))
            .collect()
    };
    let cases = [
        // A node behind (load balancer): nothing after 1150.
        ("lagging", without(1150, 1300)),
        // The edge of a pruned history: nothing before 1100.
        ("pruned", without(900, 1100)),
        // A hole of 80 slots (more than MAX_GAP) inside the range.
        ("hole", without(1050, 1130)),
    ];
    for (what, partial) in cases {
        let (bad, h1) = fake_rpc(10_000, partial, false);
        let mut src = rpcs(vec![bad.clone()]);
        assert!(src.finalized_blocks(1000, 1199).is_err(), "{what} accepted");
        let (good, h2) = fake_rpc(10_000, all.clone(), false);
        let mut src = rpcs(vec![bad.clone(), good.clone()]);
        assert_eq!(
            src.finalized_blocks(1000, 1199).unwrap(),
            (1000..1200).collect::<Vec<_>>(),
            "{what}"
        );
        stop(&bad, h1);
        stop(&good, h2);
    }
    // Leader-sized skips (4 or 8 slots in a row) are fine.
    let skips: Vec<u64> = all
        .iter()
        .copied()
        .filter(|s| !(1040..1044).contains(s) && !(1100..1108).contains(s))
        .collect();
    let (url, h) = fake_rpc(10_000, skips.clone(), false);
    let mut src = rpcs(vec![url.clone()]);
    let got = src.finalized_blocks(1000, 1199).unwrap();
    assert_eq!(got.len(), 200 - 12);
    stop(&url, h);
}

#[test]
fn finality_widens_a_one_slot_range() {
    // A node without that history answers an empty list: for one slot that
    // looked like a skipped slot (a real trade flagged notFinalized).
    let (empty, h1) = fake_rpc(10_000, vec![], false);
    let mut src = rpcs(vec![empty.clone()]);
    assert!(src.finalized_blocks(1050, 1050).is_err());
    let rows = vec![RowKeys::of(
        0,
        &json!({"block": 1050, "pool": "pump", "action": "buy"}),
    )];
    assert!(hour::order_rows(&rows, &mut src, &mut MatchStats::default()).is_err());
    // A real skipped slot among its neighbours is still found.
    let blocks: Vec<u64> = (1000..1100).filter(|s| *s != 1050).collect();
    let (good, h2) = fake_rpc(10_000, blocks, false);
    let mut src = rpcs(vec![good.clone()]);
    assert_eq!(src.finalized_blocks(1050, 1050).unwrap(), Vec::<u64>::new());
    assert_eq!(src.finalized_blocks(1049, 1049).unwrap(), vec![1049]);
    assert_eq!(src.stats.slots_checked, 2 * (2 * finality::PAD + 1));
    stop(&empty, h1);
    stop(&good, h2);
}

#[test]
fn finality_skips_a_node_whose_history_starts_later() {
    let all: Vec<u64> = (900..1300).collect();
    // Claims the range in getBlocks, but says its ledger starts at 5000.
    let (pruned, h1) = fake_rpc_from(10_000, all.clone(), false, Some(5000));
    let (good, h2) = fake_rpc_from(10_000, all, false, Some(0));
    let mut src = rpcs(vec![pruned.clone(), good.clone()]);
    assert_eq!(src.finalized_blocks(1000, 1199).unwrap().len(), 200);
    assert!(src.stats.retries >= 1);
    // Alone, it is never used, though its getBlocks would answer.
    let mut src = rpcs(vec![pruned.clone()]);
    assert!(src.finalized_blocks(1000, 1199).is_err());
    stop(&pruned, h1);
    stop(&good, h2);
}

#[test]
fn an_hour_with_too_many_not_finalized_rows_is_refused() {
    let mut s = MatchStats {
        rows: 1_000_000,
        not_finalized: 74,
        ..Default::default()
    };
    assert!(hour::check_not_finalized(&s).is_ok());
    s.not_finalized = 10_001;
    assert!(hour::check_not_finalized(&s).is_err());
    // Small hours: up to MAX_NOT_FINALIZED_ROWS.
    let s = MatchStats {
        rows: 300,
        not_finalized: 250,
        ..Default::default()
    };
    assert!(hour::check_not_finalized(&s).is_err());
}

#[test]
fn finality_logs_only_the_host_of_an_rpc_url() {
    assert_eq!(
        finality::host_of("https://user:key@rpc.example.com/v1/SECRETKEY?api-key=x"),
        "https://rpc.example.com"
    );
    assert_eq!(
        finality::host_of("http://127.0.0.1:8899"),
        "http://127.0.0.1:8899"
    );
}

/// One raw HTTP exchange per connection: the request (head, JSON body) to
/// `reply`, which answers raw bytes.
fn raw_portal(
    reply: impl Fn(&str, &Value) -> Vec<u8> + Send + 'static,
) -> (String, std::thread::JoinHandle<()>) {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let handle = std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut head = String::new();
            loop {
                let mut h = String::new();
                if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
                head.push_str(&h.to_ascii_lowercase());
            }
            if head.starts_with("get /stop") {
                return;
            }
            let len = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length:"))
                .map_or(0, |v| v.trim().parse().unwrap());
            let mut body = vec![0; len];
            reader.read_exact(&mut body).unwrap();
            let q = serde_json::from_slice(&body).unwrap_or(Value::Null);
            stream.write_all(&reply(&head, &q)).unwrap();
        }
    });
    (url, handle)
}

#[test]
fn backfill_asks_zstd_without_signatures_and_waits_the_portal_hint() {
    let tries = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let seen = tries.clone();
    let (url, h) = raw_portal(move |head, q| {
        assert!(head.contains("accept-encoding: zstd"), "{head}");
        assert!(q["fields"]["transaction"].get("signatures").is_none());
        if seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            return b"HTTP/1.1 529 Busy\r\nretry-after: 2\r\ncontent-length: 0\r\n\r\n".to_vec();
        }
        let body = zstd::encode_all(
            (100..=102).map(portal_block).collect::<String>().as_bytes(),
            3,
        )
        .unwrap();
        let mut r = format!(
            "HTTP/1.1 200 OK\r\ncontent-encoding: zstd\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        r.extend(body);
        r
    });
    let mut p = sqd::Portal::new(&url).unwrap();
    hour::BlockSource::want_signatures(&mut p, false);
    let t = std::time::Instant::now();
    let mut got = vec![];
    p.blocks(100, 102, &mut |b| {
        got.push(b.slot);
        Ok(())
    })
    .unwrap();
    assert!(t.elapsed() >= std::time::Duration::from_secs(2));
    assert_eq!(got, vec![100, 101, 102]);
    assert_eq!(p.stats.retries, 1);
    assert!(p.stats.wire_bytes > 0 && p.stats.wire_bytes < p.stats.bytes);
    stop(&url, h);
}
