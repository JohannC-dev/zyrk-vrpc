//! `with_market` / `with_events` reads: pool reserves, fees, signer and pool
//! events, the same through the block scan, the wallet copy and the open hour,
//! and the existing columns unchanged by them.
mod support;
use anyhow::Result;
use funrun_proto::columns::{
    HistoryReader, HourBatch, ReadRequest, SIDE_EVENT, Scope, SideFilter, market_flags as mf,
};
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use support::*;
use token_history::serve::{open::OpenHours, query::now_ms};

const H0: i64 = 500_000;
const OPEN: i64 = H0 + 2;

fn mint() -> String {
    address("mint", 7)
}
fn dev() -> String {
    address("dev", 0)
}
fn bot() -> String {
    address("bot", 0)
}
fn lp() -> String {
    address("lp", 0)
}
fn curve() -> String {
    address("curve", 0)
}
fn amm() -> String {
    address("amm", 0)
}
fn n(s: &str) -> Value {
    serde_json::from_str(s).unwrap()
}

/// A provider row of `mint()` on `pool`, with the market fields.
#[allow(clippy::too_many_arguments)]
fn row(
    hour: i64,
    line: u64,
    action: &str,
    pool: &str,
    pool_id: &str,
    ops: &[(&str, &str, &str, &str)],
    reserves: (&str, &str),
    extra: Value,
) -> Value {
    let mut r = json!({"mint": mint(), "pool": pool, "poolId": pool_id, "quoteMint": token_history::serve::ops::SOL_MINT,
        "decimals": 6, "signature": signature(line + hour as u64), "block": 400_000_000 + line,
        "timestamp": hour * H + line as i64 * 1000, "_archiveLine": line, "action": action,
        "txSigner": ops.first().map_or(dev(), |o| o.1.to_owned()), "price": n("0.000000028"),
        "tokensInPool": n(reserves.0), "quoteInPool": n(reserves.1),
        "poolFeeRate": n("0.0125"), "solRouteFeeRate": n("0.0125"), "holderRewardsRate": n("0.003"),
        "creatorFeeAddress": dev(), "cashbackEnabled": false, "mayhemMode": true,
        "priorityFee": n("0.000038334")});
    if !ops.is_empty() {
        r["breakdown"] = ops
            .iter()
            .map(|(a, t, tok, q)| json!({"action": a, "trader": t, "tokenAmount": n(tok), "quoteAmount": n(q)}))
            .collect();
    }
    for (k, v) in extra.as_object().unwrap() {
        r[k] = v.clone();
    }
    r
}

/// Rows of one hour: a create with the dev's buy, 24 chaining buys of the
/// bot on the curve, a two-operation row, then the migration, a liquidity
/// add, buys on the pumpswap pool and one that does not chain.
fn hour_rows(hour: i64) -> Vec<Value> {
    let (b, d) = (bot(), dev());
    let mut v = vec![row(
        hour,
        1,
        "create",
        "pump",
        &curve(),
        &[("buy", &d, "7018806.171954", "0.197530863")],
        ("786081193.828046", "0.197530863"),
        json!({"vTokensInBondingCurve": n("1065981193.828046"), "vQuoteInBondingCurve": n("30.197530863"), "initialBuy": n("7018806.171954")}),
    )];
    let mut tokens: i64 = 786_081_193_828_046;
    for i in 0..24u64 {
        tokens -= 1_000_000_000;
        let t = format!("{}.{:06}", tokens / 1_000_000, tokens % 1_000_000);
        let vt = tokens + 279_900_000_000_000;
        let vt = format!("{}.{:06}", vt / 1_000_000, vt % 1_000_000);
        v.push(row(
            hour,
            2 + i,
            "buy",
            "pump",
            &curve(),
            &[("buy", &b, "1000.0", "0.001")],
            (&t, "1.0"),
            json!({"vTokensInBondingCurve": n(&vt), "vQuoteInBondingCurve": n("31.0")}),
        ));
    }
    // A buy and a sell of the bot in one row: reserves after both.
    tokens -= 400_000_000;
    let t = format!("{}.{:06}", tokens / 1_000_000, tokens % 1_000_000);
    v.push(row(
        hour,
        40,
        "buy",
        "pump",
        &curve(),
        &[
            ("buy", &b, "500.0", "0.0005"),
            ("sell", &b, "100.0", "0.0001"),
        ],
        (&t, "1.0"),
        json!({}),
    ));
    // Another token of the dev, created without an initial buy.
    v.push(row(
        hour,
        45,
        "create",
        "pump",
        &address("curve", 1),
        &[],
        ("793100000.0", "0.0"),
        json!({"mint": address("mint", 8), "txSigner": d, "creatorFeeAddress": address("creator", 1)}),
    ));
    let amm_extra = json!({"poolCreatedBy": "pump", "virtualQuoteInPool": n("17.5")});
    v.push(row(
        hour,
        50,
        "migrate",
        "pump-amm",
        &amm(),
        &[],
        ("206900000.0", "84.99"),
        amm_extra.clone(),
    ));
    v.push(row(
        hour,
        51,
        "add",
        "pump-amm",
        &amm(),
        &[("add", &lp(), "500.0", "0.2")],
        ("206900500.0", "85.19"),
        amm_extra.clone(),
    ));
    v.push(row(
        hour,
        52,
        "buy",
        "pump-amm",
        &amm(),
        &[("buy", &b, "1000.0", "0.4")],
        ("206899500.0", "85.59"),
        amm_extra.clone(),
    ));
    // Does not chain with the previous row (a missing event).
    v.push(row(
        hour,
        53,
        "sell",
        "pump-amm",
        &amm(),
        &[("sell", &b, "10.0", "0.004")],
        ("206000000.0", "85.0"),
        amm_extra.clone(),
    ));
    // The provider removes liquidity, then another pool of the token is created.
    v.push(row(
        hour,
        54,
        "remove",
        "pump-amm",
        &amm(),
        &[("remove", &lp(), "300.0", "0.12")],
        ("205999700.0", "84.88"),
        amm_extra.clone(),
    ));
    v.push(row(
        hour,
        55,
        "createPool",
        "pump-amm",
        &address("amm", 1),
        &[],
        ("1000.0", "0.5"),
        json!({"poolCreatedBy": "custom", "txSigner": lp()}),
    ));
    v
}

fn req(scope: Scope, market: bool, events: bool) -> ReadRequest {
    ReadRequest {
        with_market: market,
        with_events: events,
        with_order: false,
        ..request(&scope, SideFilter::Any, H0 * H, (OPEN + 1) * H, true, false)
    }
}

fn read(reader: &dyn HistoryReader, r: ReadRequest) -> Vec<HourBatch> {
    batches(reader, r).unwrap()
}

/// Every market column of every row, with addresses resolved.
fn market_rows(bs: &[HourBatch]) -> Vec<Value> {
    let mut out = Vec::new();
    for b in bs {
        let m = b.market.as_ref().expect("market columns");
        let name = |i: i32| -> Value {
            if i < 0 {
                Value::Null
            } else {
                b.addresses[i as usize].clone().into()
            }
        };
        for i in 0..b.len {
            out.push(
                json!({"hour": b.hour, "line": b.line[i], "op": b.op[i], "side": b.side[i],
                "pool": name(b.pool[i]), "trader": name(b.trader[i]),
                "tokenRaw": b.token_raw[i], "quoteRaw": b.quote_raw[i],
                "tokenReserve": m.token_reserve[i], "quoteReserve": m.quote_reserve[i],
                "vToken": m.virtual_token_reserve[i], "vQuote": m.virtual_quote_reserve[i],
                "poolFeeBps": m.pool_fee_bps[i], "routeFeeBps": m.route_fee_bps[i],
                "holderBps": m.holder_rewards_bps[i], "creator": name(m.creator_fee_recipient[i]),
                "signer": name(m.signer[i]), "priority": m.priority_fee_raw[i],
                "flags": m.flags[i], "event": m.event[i]}),
            );
        }
    }
    out
}

fn open_hour(dir: &std::path::Path) -> Result<Arc<OpenHours>> {
    let rows: Vec<Value> = hour_rows(OPEN)
        .into_iter()
        .enumerate()
        .map(|(i, r)| live(r, i as u64 + 1))
        .collect();
    append(dir, OPEN, &rows)?;
    set_rx(dir, OPEN * H + 3_000_000)?;
    let open = Arc::new(OpenHours::new());
    open.tick(dir, now_ms())?;
    Ok(open)
}

#[test]
fn market_columns_give_the_pool_state_after_each_row() -> Result<()> {
    let hours: BTreeMap<i64, Vec<Value>> =
        [(H0, hour_rows(H0)), (H0 + 1, hour_rows(H0 + 1))].into();
    let built = build(&hours, 7, 64)?;
    let dir = built.dir.path();
    let open = open_hour(dir)?;
    let reader = ColumnsReader::open(dir, Live::Shared(open))?;
    let token = read(&reader, req(Scope::Token(mint()), true, true));
    let rows = market_rows(&token);
    let of = |hour: i64, line: u64| {
        rows.iter()
            .find(|r| r["hour"] == hour && r["line"] == line)
            .unwrap()
    };
    for hour in [H0, H0 + 1, OPEN] {
        // Lines of the open hour are shifted by the live numbering.
        let l = |line: u64| {
            if hour == OPEN {
                line_of_open(line)
            } else {
                line
            }
        };
        let create = of(hour, l(1));
        assert_eq!(create["tokenReserve"], 786_081_193_828_046u64);
        assert_eq!(create["quoteReserve"], 197_530_863u64);
        assert_eq!(create["vToken"], 1_065_981_193_828_046u64);
        assert_eq!(create["vQuote"], 30_197_530_863u64);
        assert_eq!(create["poolFeeBps"], 125.0);
        assert_eq!(create["holderBps"], 30.0);
        assert_eq!(create["priority"], 38_334u64);
        assert_eq!(create["signer"], dev());
        assert_eq!(create["creator"], dev());
        let f = create["flags"].as_u64().unwrap() as u16;
        assert_eq!(
            f,
            mf::RESERVES
                | mf::VIRTUAL_RESERVES
                | mf::CREATOR_INITIAL_BUY
                | mf::MAYHEM
                | mf::CHAIN_UNCHECKED
        );
        // The bot's buys chain with the row before.
        for line in 2..26 {
            let f = of(hour, l(line))["flags"].as_u64().unwrap() as u16;
            assert_eq!(
                f & (mf::CHAIN_BREAK | mf::CHAIN_UNCHECKED | mf::CREATOR_INITIAL_BUY),
                0,
                "{hour} {line}"
            );
            assert_eq!(of(hour, l(line))["signer"], bot());
        }
        // Both operations of the two-operation row: flagged, and they chain as a row.
        let multi: Vec<_> = rows
            .iter()
            .filter(|r| r["hour"] == hour && r["line"] == l(40))
            .collect();
        assert_eq!(multi.len(), 2);
        for r in multi {
            let f = r["flags"].as_u64().unwrap() as u16;
            assert_eq!(f & (mf::MULTI_OP_ROW | mf::CHAIN_BREAK), mf::MULTI_OP_ROW);
        }
        // Migration and liquidity add: events on the new pool.
        let migrate = of(hour, l(50));
        assert_eq!(
            (migrate["side"].as_u64(), migrate["event"].as_u64()),
            (Some(SIDE_EVENT.into()), Some(mf::EVENT_MIGRATE.into()))
        );
        assert_eq!(migrate["pool"], amm());
        assert_eq!(migrate["tokenReserve"], 206_900_000_000_000u64);
        let add = of(hour, l(51));
        assert_eq!(add["event"], mf::EVENT_ADD);
        assert_eq!(add["trader"], lp());
        assert_eq!(add["flags"].as_u64().unwrap() as u16 & mf::CHAIN_BREAK, 0);
        assert_eq!(
            of(hour, l(52))["flags"].as_u64().unwrap() as u16 & mf::CHAIN_BREAK,
            0
        );
        assert_eq!(
            of(hour, l(53))["flags"].as_u64().unwrap() as u16 & mf::CHAIN_BREAK,
            mf::CHAIN_BREAK
        );
    }

    // The creation: an event after the dev's initial buy of the same line.
    for hour in [H0, H0 + 1, OPEN] {
        let l = |line: u64| {
            if hour == OPEN {
                line_of_open(line)
            } else {
                line
            }
        };
        let line: Vec<_> = rows
            .iter()
            .filter(|r| r["hour"] == hour && r["line"] == l(1))
            .collect();
        assert_eq!(line.len(), 2);
        assert_eq!(
            (line[0]["side"].as_u64(), line[0]["op"].as_u64()),
            (Some(0), Some(0))
        );
        assert_eq!(line[1]["event"], mf::EVENT_CREATE);
        assert_eq!(line[1]["op"], u64::from(funrun_proto::columns::EVENT_OP));
        assert_eq!(
            (line[1]["signer"].clone(), line[1]["trader"].clone()),
            (dev().into(), Value::Null)
        );
    }
    // The dev's creations, with or without an initial buy, through its wallet read.
    for wallet_file in [true, false] {
        if !wallet_file {
            for h in [H0, H0 + 1] {
                let f = dir
                    .join("hours")
                    .join(token_history::thp2::hour_name(h * H))
                    .join("wallets.t2");
                let _ = std::fs::remove_file(f);
            }
        }
        let dev_rows = market_rows(&read(&reader, req(Scope::Wallet(dev()), true, true)));
        let creations: Vec<_> = dev_rows
            .iter()
            .filter(|r| r["event"] == mf::EVENT_CREATE)
            .collect();
        assert_eq!(creations.len(), 6, "{wallet_file}");
        assert!(
            creations
                .iter()
                .any(|r| r["creator"] == address("creator", 1))
        );
        assert_eq!(
            dev_rows.iter().filter(|r| r["side"] == 0).count(),
            3,
            "its initial buys"
        );
        let plain = read(&reader, req(Scope::Wallet(dev()), false, false));
        assert_eq!(
            plain.iter().map(|b| b.len).sum::<usize>(),
            3,
            "no event without the option"
        );
    }
    let built = build(&hours, 7, 64)?;
    let dir = built.dir.path();
    let open = open_hour(dir)?;
    let reader = ColumnsReader::open(dir, Live::Shared(open))?;

    // The bot's read (sealed hours through its wallet copy, then the open
    // hour) gives the same market columns as the token read.
    let wallet = read(&reader, req(Scope::Wallet(bot()), true, false));
    let s = token_history::thp2::Store::open(dir)?;
    let files = s.hour_files(H0)?.unwrap();
    let wf = token_history::wallet_file::current(&files, dir)?.unwrap();
    assert!(
        wf.lookup(s.id(&bot())?.unwrap())?.unwrap().copy.is_some(),
        "the bot has a copy"
    );
    let strip = |v: &Value| {
        let mut v = v.clone();
        v["flags"] = (v["flags"].as_u64().unwrap()
            & !u64::from(mf::CHAIN_BREAK | mf::CHAIN_UNCHECKED))
        .into();
        v
    };
    let mine: Vec<Value> = rows
        .iter()
        .filter(|r| r["trader"] == bot())
        .map(strip)
        .collect();
    let theirs: Vec<Value> = market_rows(&wallet).iter().map(strip).collect();
    assert_eq!(theirs, mine);
    assert!(
        market_rows(&wallet)
            .iter()
            .all(|r| r["flags"].as_u64().unwrap() as u16 & mf::CHAIN_UNCHECKED != 0)
    );
    // Same through the block scan of the hour.
    std::fs::remove_file(
        dir.join("hours")
            .join(token_history::thp2::hour_name(H0 * H))
            .join("wallets.t2"),
    )?;
    assert_eq!(
        market_rows(&read(&reader, req(Scope::Wallet(bot()), true, false)))
            .iter()
            .map(strip)
            .collect::<Vec<_>>(),
        mine
    );

    // Without the options: the same trades and columns, no market, no event.
    let plain = read(&reader, req(Scope::Token(mint()), false, false));
    assert!(plain.iter().all(|b| b.market.is_none()));
    let market_only = read(&reader, req(Scope::Token(mint()), true, false));
    assert!(
        market_only
            .iter()
            .all(|b| b.side.iter().all(|s| *s != SIDE_EVENT))
    );
    let base = |bs: &[HourBatch]| -> Vec<_> { bs.iter().flat_map(from_batch).collect() };
    assert!(
        base(&market_only) == base(&plain),
        "same trades and columns"
    );
    assert_eq!(
        market_only
            .iter()
            .map(|b| (b.hour, b.complete, b.skipped, b.len))
            .collect::<Vec<_>>(),
        plain
            .iter()
            .map(|b| (b.hour, b.complete, b.skipped, b.len))
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// The event rows of the open hour (journal, read through the shared index
/// and through a published snapshot) are those of the same rows sealed:
/// every kind, every column but the line numbering.
#[test]
fn open_hour_events_equal_sealed_hour_events() -> Result<()> {
    let hours: BTreeMap<i64, Vec<Value>> = [(H0, hour_rows(H0))].into();
    let built = build(&hours, 7, 64)?;
    let dir = built.dir.path();
    let open = open_hour(dir)?;
    let snap = tempfile::tempdir()?;
    let mut publisher = history_columns::snapshot::Publisher::new(dir, snap.path())?;
    publisher.tick(now_ms())?;
    let events = |reader: &dyn HistoryReader, hour: i64| -> Vec<Value> {
        let mut batches = read(reader, req(Scope::Token(mint()), true, true));
        batches.retain(|b| b.hour == hour);
        market_rows(&batches)
            .into_iter()
            .filter(|r| r["side"] == SIDE_EVENT)
            .map(|mut r| {
                let line = r["line"].as_u64().unwrap();
                r["line"] = if hour == OPEN {
                    hour_rows(OPEN)[line as usize - 1]["_archiveLine"].clone()
                } else {
                    line.into()
                };
                r.as_object_mut().unwrap().remove("hour");
                r
            })
            .collect()
    };
    let sealed = events(&ColumnsReader::open(dir, Live::Off)?, H0);
    let kinds: Vec<u64> = sealed
        .iter()
        .map(|r| r["event"].as_u64().unwrap())
        .collect();
    assert_eq!(
        kinds,
        [
            mf::EVENT_CREATE,
            mf::EVENT_MIGRATE,
            mf::EVENT_ADD,
            mf::EVENT_REMOVE,
            mf::EVENT_CREATE_POOL
        ]
        .map(u64::from)
    );
    let remove = &sealed[3];
    assert_eq!(remove["trader"], lp());
    assert_eq!(remove["tokenReserve"], 205_999_700_000_000u64);
    assert_eq!(sealed[4]["pool"], address("amm", 1));
    for reader in [
        ColumnsReader::open(dir, Live::Shared(open.clone()))?,
        ColumnsReader::open(dir, Live::Snapshot(snap.path().into()))?,
    ] {
        assert_eq!(events(&reader, OPEN), sealed);
    }
    // The live publication of token-api carries the same events, values and ids.
    let mut stream = token_history::serve::journal::Stream::new(0);
    for (i, r) in hour_rows(OPEN).into_iter().enumerate() {
        stream.publish_row(&live(r, i as u64 + 1), OPEN, now_ms(), 30_000)?;
    }
    let page = stream.page(
        0,
        100,
        now_ms(),
        Some(token_history::serve::journal::Filter::Pool),
    );
    let published: Vec<Value> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["mint"] == mint())
        .map(|e| {
            let line: u64 = e["order"]["ord"].as_str().unwrap().split(':').nth(1).unwrap().parse().unwrap();
            assert_eq!(e["order"]["ord"], format!("{OPEN}:{line}:65535"));
            json!({"line": hour_rows(OPEN)[line as usize - 1]["_archiveLine"],
                "event": e["code"], "pool": e["pool"], "trader": e["trader"],
                "tokenRaw": e["token"]["raw"].as_str().unwrap().parse::<u64>().unwrap(),
                "quoteRaw": e["quote"]["raw"].as_str().unwrap().parse::<u64>().unwrap(),
                "tokenReserve": e["market"]["tokenReserveRaw"].as_str().unwrap().parse::<u64>().unwrap(),
                "quoteReserve": e["market"]["quoteReserveRaw"].as_str().unwrap().parse::<u64>().unwrap(),
                "signer": e["market"]["signer"]})
        })
        .collect();
    let expected: Vec<Value> = sealed
        .iter()
        .map(|r| {
            json!({"line": r["line"], "event": r["event"], "pool": r["pool"], "trader": r["trader"],
                "tokenRaw": r["tokenRaw"], "quoteRaw": r["quoteRaw"], "tokenReserve": r["tokenReserve"],
                "quoteReserve": r["quoteReserve"], "signer": r["signer"]})
        })
        .collect();
    assert_eq!(published, expected);
    Ok(())
}

/// The live line of an hour row (see `open_hour`): its rank in the hour, from 1.
fn line_of_open(archive_line: u64) -> u64 {
    hour_rows(OPEN)
        .iter()
        .position(|r| r["_archiveLine"] == archive_line)
        .unwrap() as u64
        + 1
}
