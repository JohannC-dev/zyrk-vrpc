//! `with_market` / `with_events` reads: pool reserves, fees, signer and pool
//! events, the same through the block scan, the wallet copy and the open hour,
//! and the existing columns unchanged by them.
mod support;
use anyhow::Result;
use funrun_proto::columns::{
    HistoryReader, HourBatch, ReadRequest, SIDE_EVENT, Scope, SideFilter, column,
    market_flags as mf,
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
        // The curve's quote reserve grows by each buy's quote amount.
        let q = format!("0.{:09}", 197_530_863 + 1_000_000 * (i + 1));
        v.push(row(
            hour,
            2 + i,
            "buy",
            "pump",
            &curve(),
            &[("buy", &b, "1000.0", "0.001")],
            (&t, &q),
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
        with_tx: false,
        ..request(&scope, SideFilter::Any, H0 * H, (OPEN + 1) * H, true, false)
    }
}

/// An hour before the provider's real-amount rule (2026-11-21 11h UTC).
fn old_hour() -> i64 {
    token_history::serve::amounts::REAL_SINCE_MS / H - 3
}

/// [`req`] over the hour [`old_hour`].
fn req_old(scope: Scope) -> ReadRequest {
    ReadRequest {
        with_market: true,
        ..request(
            &scope,
            SideFilter::Any,
            old_hour() * H,
            (old_hour() + 1) * H,
            true,
            false,
        )
    }
}

fn read(reader: &dyn HistoryReader, r: ReadRequest) -> Vec<HourBatch> {
    batches(reader, r).unwrap()
}

/// Every market column of every row, with addresses resolved.
fn market_rows(bs: &[HourBatch]) -> Vec<Value> {
    let mut out = Vec::new();
    for b in bs {
        // An empty batch has no columns to fill.
        let Some(m) = b.market.as_ref() else {
            assert_eq!(b.len, 0, "market columns");
            continue;
        };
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
                | mf::VIRTUAL_TOKEN_RESERVE
                | mf::VIRTUAL_QUOTE_RESERVE
                | mf::CREATOR_INITIAL_BUY
                | mf::MAYHEM
                | mf::CHAIN_UNCHECKED
                | mf::QUOTE_CHAIN_UNCHECKED
        );
        // The bot's buys chain with the row before, on both sides.
        for line in 2..26 {
            let f = of(hour, l(line))["flags"].as_u64().unwrap() as u16;
            assert_eq!(
                f & (mf::CHAIN_BREAK
                    | mf::CHAIN_UNCHECKED
                    | mf::CREATOR_INITIAL_BUY
                    | mf::QUOTE_CHAIN_BREAK
                    | mf::QUOTE_CHAIN_UNCHECKED),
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
        // A pool created by pump.fun: the virtual quote side only, kept.
        for r in [migrate, of(hour, l(52))] {
            let f = r["flags"].as_u64().unwrap() as u16;
            let v = mf::VIRTUAL_RESERVES | mf::VIRTUAL_TOKEN_RESERVE | mf::VIRTUAL_QUOTE_RESERVE;
            assert_eq!(f & v, mf::VIRTUAL_QUOTE_RESERVE, "{r}");
            assert_eq!(
                (r["vToken"].as_u64(), r["vQuote"].as_u64()),
                (Some(0), Some(17_500_000_000))
            );
        }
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
        // The quote side: the effective reserve before the buy (85.59 − 0.4
        // + 17.5) is the add's (85.19 − 0.2 + 17.5) plus its 0.2; the sell's
        // (85.0 + 0.004 + 17.5) misses 0.586 SOL, far beyond its fees.
        let quote = mf::QUOTE_CHAIN_BREAK | mf::QUOTE_CHAIN_UNCHECKED;
        assert_eq!(of(hour, l(52))["flags"].as_u64().unwrap() as u16 & quote, 0);
        assert_eq!(
            of(hour, l(53))["flags"].as_u64().unwrap() as u16 & quote,
            mf::QUOTE_CHAIN_BREAK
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
            & !u64::from(
                mf::CHAIN_BREAK
                    | mf::CHAIN_UNCHECKED
                    | mf::QUOTE_CHAIN_BREAK
                    | mf::QUOTE_CHAIN_UNCHECKED,
            ))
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
    assert!(market_rows(&wallet).iter().all(|r| {
        let f = r["flags"].as_u64().unwrap() as u16;
        f & mf::CHAIN_UNCHECKED != 0 && f & mf::QUOTE_CHAIN_UNCHECKED != 0
    }));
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

/// The creations of a wallet in the open hour: the same through the shared
/// open-hour index and the sandboxes' published snapshot.
#[test]
fn a_wallet_read_gets_its_open_hour_creations_through_the_snapshot_too() -> Result<()> {
    let hours: BTreeMap<i64, Vec<Value>> = [(H0, hour_rows(H0))].into();
    let built = build(&hours, 7, 64)?;
    let dir = built.dir.path();
    let open = open_hour(dir)?;
    let snap = tempfile::tempdir()?;
    let mut publisher = history_columns::snapshot::Publisher::new(dir, snap.path())?;
    publisher.tick(now_ms())?;
    let creations = |reader: &dyn HistoryReader| -> Vec<Value> {
        market_rows(&read(reader, req(Scope::Wallet(dev()), true, true)))
            .into_iter()
            .filter(|r| r["event"] == mf::EVENT_CREATE)
            .collect()
    };
    let shared = creations(&ColumnsReader::open(dir, Live::Shared(open))?);
    assert_eq!(shared.len(), 4, "two sealed, two open");
    assert_eq!(
        creations(&ColumnsReader::open(
            dir,
            Live::Snapshot(snap.path().into())
        )?),
        shared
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

/// What a buyer of `x` tokens out of an inverted pool at 30 bps really gets
/// (the real-amount rule: the provider's `tokenAmount` since 2026-11-21).
fn net_buy(x: u64) -> u64 {
    x - token_history::serve::amounts::inverted_token_fee(x, 30)
}

/// Rows of an inverted PumpSwap pool of `mint 9` (custom, token on the
/// on-chain quote side: `virtualTokensInPool` and no `virtualQuoteInPool`),
/// whose provider reserves leave out the token fees, then fee distributions.
fn inverted_rows(hour: i64) -> Vec<Value> {
    let b = bot();
    let pool = address("amm", 9);
    let inv = |extra: Value| {
        let mut e = json!({"mint": address("mint", 9), "poolCreatedBy": "custom",
            "virtualTokensInPool": 0, "poolFeeRate": n("0.003")});
        for (k, v) in extra.as_object().unwrap() {
            e[k] = v.clone();
        }
        e
    };
    // Token reserves in raw units (6 decimals); X = 1 000 tokens = 1e9 raw.
    // After a buy of X the provider writes R - X, the pool really holds
    // R - X + ceil(X × 25 / 10 000): the next row starts from there.
    let r1: i64 = 500_000_000_000_000;
    let r2 = r1 + 2_500_000 - 1_000_000_000; // buy of X after a buy of X
    let r3 = r2 + 2_500_000 + 500_000_000; // sell of X/2 after a buy of X
    let sell_fee = (500_000_000i64 * 10_000 / 10_030 * 5 + 9_999) / 10_000;
    let r4 = r3 - sell_fee - 1_000_000_000; // buy of X after the sell
    let tok = |r: i64| format!("{}.{:06}", r / 1_000_000, r % 1_000_000);
    let buy = |line: u64, r: i64, extra: Value| {
        row(
            hour,
            line,
            "buy",
            "pump-amm",
            &pool,
            &[("buy", &b, &tok(net_buy(1_000_000_000) as i64), "0.4")],
            (&tok(r), "85.0"),
            inv(extra),
        )
    };
    vec![
        buy(60, r1, json!({})),
        buy(61, r2, json!({})),
        row(
            hour,
            62,
            "sell",
            "pump-amm",
            &pool,
            &[("sell", &b, "500.0", "0.2")],
            (&tok(r3), "84.8"),
            inv(json!({})),
        ),
        // No fee rate: what it took from the pool and the correction after
        // it are unknown.
        buy(63, r4, json!({"poolFeeRate": null})),
        // Even an off reserve cannot be judged after it.
        buy(64, 1, json!({})),
        // Fee distributions: to the holders of mint 9, and creator fees of a
        // vault that names no token.
        json!({"action": "distributeFees", "type": "holders", "mint": address("mint", 9),
            "feeMint": "sol", "pool": "pump-amm", "poolId": pool, "timestamp": hour * H + 65_000,
            "block": 400_000_065u64, "_archiveLine": 65, "txSigner": dev(),
            "recipients": {(lp()): {"amount": n("0.25")}}}),
        json!({"action": "distributeFees", "type": "creator", "mint": null, "feeMint": "sol",
            "pool": "pump", "timestamp": hour * H + 66_000, "block": 400_000_066u64,
            "_archiveLine": 66, "txSigner": dev(), "recipients": {(dev()): {"amount": n("0.5")}}}),
    ]
}

#[test]
fn inverted_pools_chain_with_their_token_fees_and_fee_rows_are_events() -> Result<()> {
    let hours: BTreeMap<i64, Vec<Value>> = [(H0, inverted_rows(H0))].into();
    let built = build(&hours, 7, 64)?;
    let reader = ColumnsReader::open(built.dir.path(), Live::Off)?;
    let bs = read(&reader, req(Scope::Token(address("mint", 9)), true, true));
    let rows = market_rows(&bs);
    let flags = |line: u64| -> u16 {
        rows.iter()
            .find(|r| r["line"] == line)
            .unwrap_or_else(|| panic!("line {line}"))["flags"]
            .as_u64()
            .unwrap() as u16
    };
    let chain = mf::CHAIN_BREAK | mf::CHAIN_UNCHECKED;
    for line in [60, 61, 62, 63, 64] {
        assert_ne!(flags(line) & mf::INVERTED_POOL, 0, "line {line}");
        assert_eq!(flags(line) & mf::FEE_WITHOUT_TOKEN, 0);
    }
    assert_eq!(flags(60) & chain, mf::CHAIN_UNCHECKED, "first of the pool");
    assert_eq!(flags(61) & chain, 0, "buy after a buy, with the LP fee");
    assert_eq!(flags(62) & chain, 0, "sell after a buy");
    // A buy's real tokens (what the buyer got) leave its token fee out: without
    // the row's fee rate, what left the pool is unknown.
    assert_eq!(
        flags(63) & chain,
        mf::CHAIN_UNCHECKED,
        "buy without fee rate: unknown"
    );
    assert_eq!(
        flags(64) & chain,
        mf::CHAIN_UNCHECKED,
        "after a row without fee rate: unknown, not a break"
    );
    // The holders' fee distribution is an event of the token, after which the
    // pool's reserves are not judged.
    let fee = rows.iter().find(|r| r["line"] == 65).unwrap();
    assert_eq!(fee["event"], mf::EVENT_FEE_HOLDERS);
    assert_eq!(fee["side"], SIDE_EVENT);
    assert_eq!(fee["trader"], lp());
    assert_eq!(fee["quoteRaw"], 250_000_000u64);
    assert_eq!(
        fee["flags"].as_u64().unwrap() as u16 & mf::FEE_WITHOUT_TOKEN,
        0
    );
    // Creator fees name no token: in no token read, not even one of the
    // empty mint (`FEE_WITHOUT_TOKEN` marks them for a later wallet read of
    // fee recipients; no read returns them today).
    assert!(rows.iter().all(|r| r["line"] != 66));
    let none = read(&reader, req(Scope::Token(String::new()), true, true));
    assert!(market_rows(&none).is_empty());
    Ok(())
}

/// PumpSwap rows carry one virtual side, both or none: each side is kept on
/// its own, as the live and HTTP operations give it (`ops::row_market`), a
/// negative one absent from the unsigned columns and kept with its sign in
/// the signed ones (only sent when named in `columns`).
#[test]
fn pumpswap_virtual_reserves_keep_each_side() -> Result<()> {
    let b = bot();
    let pool = address("amm", 10);
    let m = address("mint", 10);
    let cases: [(u64, Value, Option<u64>, Option<u64>); 6] = [
        (
            70,
            json!({"virtualQuoteInPool": n("17.58277295")}),
            None,
            Some(17_582_772_950),
        ),
        (
            71,
            json!({"virtualTokensInPool": n("12.5"), "virtualQuoteInPool": n("3.0")}),
            Some(12_500_000),
            Some(3_000_000_000),
        ),
        (72, json!({}), None, None),
        (
            73,
            json!({"virtualTokensInPool": n("-5.0"), "virtualQuoteInPool": n("1.0")}),
            None,
            Some(1_000_000_000),
        ),
        (74, json!({"virtualTokensInPool": 0}), Some(0), None),
        // Fees parked in the pool's SOL vault (research/pumpswap-chain).
        (
            75,
            json!({"virtualQuoteInPool": n("-0.154247351")}),
            None,
            None,
        ),
    ];
    // The provider's values with their sign, `0` when absent.
    let signed: [(u64, i64, i64); 6] = [
        (70, 0, 17_582_772_950),
        (71, 12_500_000, 3_000_000_000),
        (72, 0, 0),
        (73, -5_000_000, 1_000_000_000),
        (74, 0, 0),
        (75, 0, -154_247_351),
    ];
    let rows: Vec<Value> = cases
        .iter()
        .map(|(line, extra, _, _)| {
            let mut e = json!({"mint": m, "poolCreatedBy": "pump"});
            for (k, v) in extra.as_object().unwrap() {
                e[k] = v.clone();
            }
            row(
                H0,
                *line,
                "buy",
                "pump-amm",
                &pool,
                &[("buy", &b, "1000.0", "0.4")],
                ("206899500.0", "85.59"),
                e,
            )
        })
        .collect();
    let hours: BTreeMap<i64, Vec<Value>> = [(H0, rows.clone())].into();
    let built = build(&hours, 7, 64)?;
    let reader = ColumnsReader::open(built.dir.path(), Live::Off)?;
    let plain = read(&reader, req(Scope::Token(m.clone()), true, false));
    let got = market_rows(&plain);
    // Not asked for: not filled, not sent.
    for mk in plain.iter().filter_map(|b| b.market.as_ref()) {
        assert!(mk.virtual_token_reserve_signed.is_empty());
        assert!(mk.virtual_quote_reserve_signed.is_empty());
    }
    // Named in `columns`: with every market column of `with_market`.
    let mut r = req(Scope::Token(m), true, false);
    r.columns = Some(column::LINE | column::MARKET_SIGNED);
    let named = read(&reader, r);
    let mut seen = 0;
    for b in &named {
        assert!(b.consistent());
        let Some(mk) = b.market.as_ref() else {
            continue;
        };
        for i in 0..b.len {
            let &(_, t, q) = signed.iter().find(|s| s.0 == u64::from(b.line[i])).unwrap();
            assert_eq!(mk.virtual_token_reserve_signed[i], t, "line {}", b.line[i]);
            assert_eq!(mk.virtual_quote_reserve_signed[i], q, "line {}", b.line[i]);
            // Same flags and unsigned values as without them.
            let r = got.iter().find(|r| r["line"] == b.line[i]).unwrap();
            assert_eq!(r["flags"], mk.flags[i]);
            assert_eq!(r["vQuote"], mk.virtual_quote_reserve[i]);
            seen += 1;
        }
    }
    assert_eq!(seen, signed.len());
    let v = mf::VIRTUAL_RESERVES | mf::VIRTUAL_TOKEN_RESERVE | mf::VIRTUAL_QUOTE_RESERVE;
    for ((line, _, token, quote), provider) in cases.iter().zip(&rows) {
        let r = got.iter().find(|r| r["line"] == *line).unwrap();
        let f = r["flags"].as_u64().unwrap() as u16;
        let mut want = 0;
        if token.is_some() {
            want |= mf::VIRTUAL_TOKEN_RESERVE;
        }
        if quote.is_some() {
            want |= mf::VIRTUAL_QUOTE_RESERVE;
        }
        if token.is_some() && quote.is_some() {
            want |= mf::VIRTUAL_RESERVES;
        }
        assert_eq!(f & v, want, "line {line}");
        assert_eq!(r["vToken"], token.unwrap_or(0), "line {line}");
        assert_eq!(r["vQuote"], quote.unwrap_or(0), "line {line}");
        // The live and HTTP operations give the same sides.
        let live = token_history::serve::ops::row_market(provider, "pump-amm", 6, 9);
        let side = |bit: u16, col: &str| -> Value {
            if f & bit != 0 {
                r[col].as_u64().unwrap().to_string().into()
            } else {
                Value::Null
            }
        };
        assert_eq!(
            live["virtualTokenReserveRaw"],
            side(mf::VIRTUAL_TOKEN_RESERVE, "vToken"),
            "line {line}"
        );
        assert_eq!(
            live["virtualQuoteReserveRaw"],
            side(mf::VIRTUAL_QUOTE_RESERVE, "vQuote"),
            "line {line}"
        );
        // The signed values: present when given, negative ones included.
        let &(_, t, q) = signed.iter().find(|s| s.0 == *line).unwrap();
        let given = |k: &str, v: i64| -> Value {
            if provider.get(k).is_some() {
                v.to_string().into()
            } else {
                Value::Null
            }
        };
        assert_eq!(
            live["virtualTokenReserveSignedRaw"],
            given("virtualTokensInPool", t),
            "line {line}"
        );
        assert_eq!(
            live["virtualQuoteReserveSignedRaw"],
            given("virtualQuoteInPool", q),
            "line {line}"
        );
    }
    Ok(())
}

/// A real sequence of an inverted PumpSwap pool (pool `D3kW6XcE…`, mint
/// `5QrY7AtzW…`, 2026-11-07 12h, slots 466510728 to 466510736): a buy, then
/// two rows of a buy and a sell each. The provider's token reserve after a
/// multi-operation row leaves out the token fee of its last trade only;
/// `CHAIN_BREAK` flagged both rows before. The sells are on-chain `buy`
/// (amount before fees, the LP fee stays).
/// Rows sent before the real-amount rule (2026-11-21 11h, provider amounts:
/// a buy's tokens before the token fee, converted at read): since the rule
/// such rows are `CHAIN_UNCHECKED` (`batch::new_inverted_multi`).
#[test]
fn multi_operation_rows_of_inverted_pools_chain() -> Result<()> {
    let b = bot();
    let pool = address("amm", 11);
    let m = address("mint", 11);
    let extra = json!({"mint": m, "poolCreatedBy": "custom", "poolFeeRate": n("0.003"),
        "solRouteFeeRate": n("0.003"), "virtualTokensInPool": n("-1.5")});
    let tok = |r: u64| format!("{}.{:06}", r / 1_000_000, r % 1_000_000);
    let sol = |r: u64| format!("{}.{:09}", r / 1_000_000_000, r % 1_000_000_000);
    let rows = vec![
        row(
            old_hour(),
            80,
            "buy",
            "pump-amm",
            &pool,
            &[("buy", &b, &tok(2_313_715_623_095), &sol(1_187_110_519))],
            (&tok(185_902_090_686_026), &sol(96_568_895_975)),
            extra.clone(),
        ),
        row(
            old_hour(),
            81,
            "buy",
            "pump-amm",
            &pool,
            &[
                ("buy", &b, &tok(9_397_304_660_155), &sol(5_141_263_412)),
                ("sell", &b, &tok(9_195_023_329_107), &sol(5_021_120_323)),
            ],
            (&tok(185_729_086_905_687), &sol(96_689_039_064)),
            extra.clone(),
        ),
        row(
            old_hour(),
            82,
            "buy",
            "pump-amm",
            &pool,
            &[
                ("buy", &b, &tok(7_498_863_526_259), &sol(4_068_202_031)),
                ("sell", &b, &tok(7_402_644_325_182), &sol(4_006_138_961)),
            ],
            (&tok(185_647_031_103_042), &sol(96_751_102_134)),
            extra,
        ),
    ];
    let hours: BTreeMap<i64, Vec<Value>> = [(old_hour(), rows)].into();
    let built = build(&hours, 7, 64)?;
    let reader = ColumnsReader::open(built.dir.path(), Live::Off)?;
    let got = market_rows(&read(&reader, req_old(Scope::Token(m))));
    let flags = |line: u64| -> Vec<u16> {
        got.iter()
            .filter(|r| r["line"] == line)
            .map(|r| r["flags"].as_u64().unwrap() as u16)
            .collect()
    };
    let token = mf::CHAIN_BREAK | mf::CHAIN_UNCHECKED;
    let quote = mf::QUOTE_CHAIN_BREAK | mf::QUOTE_CHAIN_UNCHECKED;
    assert_eq!(
        flags(80)[0] & (token | quote),
        mf::CHAIN_UNCHECKED | mf::QUOTE_CHAIN_UNCHECKED,
        "first of the pool"
    );
    for line in [81, 82] {
        let f = flags(line);
        assert_eq!(f.len(), 2);
        for f in f {
            assert_eq!(
                f & (mf::INVERTED_POOL | mf::MULTI_OP_ROW),
                mf::INVERTED_POOL | mf::MULTI_OP_ROW
            );
            // The SOL side of inverted pools takes no fee: it chains too.
            assert_eq!(f & (token | quote), 0, "line {line}");
        }
    }
    Ok(())
}

/// Rows of tokens quoted in a memecoin, shaped like the provider's (pump.fun
/// curves quoted in a token, 2026-11-07): `child` quoted in `quote` (itself a
/// token traded on PumpSwap in `pump_token`), created without an initial buy
/// as most such tokens are; a second token of the dev created with one;
/// fees to the holders of `child` paid in `quote`, and to those of `quote`.
fn memecoin_rows(hour: i64) -> Vec<Value> {
    let (b, d) = (bot(), dev());
    let (child, child2, quote, pump_token) = (
        address("mint", 20),
        address("mint", 21),
        address("quote", 1),
        address("quote", 2),
    );
    let in_quote = |mint: &str, q: &str| json!({"mint": mint, "quoteMint": q, "quoteDecimals": 6, "quoteSymbol": "Q", "quoteSupply": n("955610763.700864")});
    let with = |mut r: Value, extra: Value| {
        for (k, v) in extra.as_object().unwrap() {
            r[k] = v.clone();
        }
        r
    };
    let fee = |line: u64, mint: &str, fee_mint: &str| {
        json!({"_archiveLine": line, "action": "distributeFees", "type": "holders", "pool": "pump",
            "mint": mint, "feeMint": fee_mint, "block": 400_000_000 + line,
            "timestamp": hour * H + line as i64 * 1000, "txSigner": address("keeper", 0),
            "recipients": {address("holder", 1): {"amount": n("280.379237")}, address("holder", 2): {"amount": n("3.963575")}}})
    };
    vec![
        with(
            row(
                hour,
                1,
                "create",
                "pump",
                &address("curve", 20),
                &[],
                ("1000000000.0", "0.0"),
                json!({"initialBuy": n("0.0")}),
            ),
            in_quote(&child, &quote),
        ),
        with(
            row(
                hour,
                2,
                "buy",
                "pump",
                &address("curve", 20),
                &[("buy", &b, "42571483.582006", "99331.399805")],
                ("957428516.417994", "99331.399805"),
                json!({}),
            ),
            in_quote(&child, &quote),
        ),
        with(
            row(
                hour,
                3,
                "create",
                "pump",
                &address("curve", 21),
                &[("buy", &d, "91940820.090286", "187631.177946")],
                ("701159179.909714", "187631.177946"),
                json!({"initialBuy": n("91940820.090286")}),
            ),
            in_quote(&child2, &quote),
        ),
        with(
            row(
                hour,
                4,
                "sell",
                "pump-amm",
                &address("amm", 1),
                &[("sell", &b, "5000.0", "12.5")],
                ("206899500.0", "85.59"),
                json!({}),
            ),
            in_quote(&quote, &pump_token),
        ),
        fee(5, &child, &quote),
        fee(6, &quote, &pump_token),
    ]
}

/// A token quoted in a memecoin, the memecoin itself and the creations of
/// their dev read like SOL-quoted ones, sealed and in the open hour (shared
/// index and snapshot): trades and fee rows, creation rows with and without
/// initial buy. A token read gives the rows of its own mint only: the trades
/// of `child` (quoted in `quote`) are not in the read of `quote`.
#[test]
fn memecoin_quoted_tokens_and_their_creations_read_in_every_hour() -> Result<()> {
    let hours: BTreeMap<i64, Vec<Value>> = [(H0, memecoin_rows(H0))].into();
    let built = build(&hours, 4, 64)?;
    let dir = built.dir.path();
    let rows: Vec<Value> = memecoin_rows(OPEN)
        .into_iter()
        .enumerate()
        .map(|(i, r)| live(r, i as u64 + 1))
        .collect();
    append(dir, OPEN, &rows)?;
    set_rx(dir, OPEN * H + 3_000_000)?;
    let open = Arc::new(OpenHours::new());
    open.tick(dir, now_ms())?;
    let snap = tempfile::tempdir()?;
    let mut publisher = history_columns::snapshot::Publisher::new(dir, snap.path())?;
    publisher.tick(now_ms())?;
    let (child, child2, quote) = (
        address("mint", 20),
        address("mint", 21),
        address("quote", 1),
    );
    let readers: [(&str, Box<dyn HistoryReader>); 2] = [
        (
            "shared",
            Box::new(ColumnsReader::open(dir, Live::Shared(open))?),
        ),
        (
            "snapshot",
            Box::new(ColumnsReader::open(
                dir,
                Live::Snapshot(snap.path().into()),
            )?),
        ),
    ];
    // (side, event, mint, quote mint, quote decimals, flags) of each row.
    let shape = |bs: &[HourBatch]| -> Vec<(u8, u8, String, String, u8, u16)> {
        let mut v = Vec::new();
        for b in bs {
            for i in 0..b.len {
                let m = b.market.as_ref();
                v.push((
                    b.side[i],
                    m.map_or(0, |m| m.event[i]),
                    b.addresses[b.mint[i] as usize].clone(),
                    b.addresses[b.quote_mint[i] as usize].clone(),
                    b.quote_decimals[i],
                    m.map_or(0, |m| m.flags[i]),
                ));
            }
        }
        v
    };
    for (name, reader) in &readers {
        let r = &**reader;
        for (hour, open_hour) in [(H0, false), (OPEN, true)] {
            let of_hour = |bs: Vec<HourBatch>| -> Vec<HourBatch> {
                bs.into_iter().filter(|b| b.hour == hour).collect()
            };
            let at = format!("{name}, hour {hour} (open: {open_hour})");
            // The child token: its trade, then with events its creation and fees.
            let plain = shape(&of_hour(read(
                r,
                req(Scope::Token(child.clone()), false, false),
            )));
            assert_eq!(plain.len(), 1, "{at}: child trades {plain:?}");
            assert_eq!(
                (plain[0].0, &plain[0].3, plain[0].4),
                (0, &quote, 6),
                "{at}"
            );
            let ev = shape(&of_hour(read(
                r,
                req(Scope::Token(child.clone()), true, true),
            )));
            let kinds: Vec<(u8, u8)> = ev.iter().map(|x| (x.0, x.1)).collect();
            assert_eq!(
                kinds,
                [
                    (SIDE_EVENT, mf::EVENT_CREATE),
                    (0, 0),
                    (SIDE_EVENT, mf::EVENT_FEE_HOLDERS)
                ],
                "{at}: child with events"
            );
            assert_eq!(ev[2].3, quote, "{at}: fees paid in the quote");
            // The memecoin: its own trade and fees, not the child's trades.
            let q = shape(&of_hour(read(
                r,
                req(Scope::Token(quote.clone()), true, true),
            )));
            let kinds: Vec<(u8, u8, &str)> = q.iter().map(|x| (x.0, x.1, x.2.as_str())).collect();
            assert_eq!(
                kinds,
                [
                    (1, 0, quote.as_str()),
                    (SIDE_EVENT, mf::EVENT_FEE_HOLDERS, quote.as_str())
                ],
                "{at}: quote token"
            );
            // The dev: both creations with events, the initial buy in both reads.
            let w = shape(&of_hour(read(r, req(Scope::Wallet(dev()), true, true))));
            let creations: Vec<&str> = w
                .iter()
                .filter(|x| x.0 == SIDE_EVENT && x.1 == mf::EVENT_CREATE)
                .map(|x| x.2.as_str())
                .collect();
            assert_eq!(
                creations,
                [child.as_str(), child2.as_str()],
                "{at}: creations"
            );
            let buys: Vec<&(u8, u8, String, String, u8, u16)> =
                w.iter().filter(|x| x.0 == 0).collect();
            assert_eq!(buys.len(), 1, "{at}: initial buy");
            assert_eq!(
                (&buys[0].2, buys[0].5 & mf::CREATOR_INITIAL_BUY),
                (&child2, mf::CREATOR_INITIAL_BUY),
                "{at}"
            );
            let plain = shape(&of_hour(read(r, req(Scope::Wallet(dev()), false, false))));
            assert_eq!(plain.len(), 1, "{at}: without events, only the initial buy");
            assert_eq!(plain[0].2, child2, "{at}");
        }
    }
    Ok(())
}

/// Rows shaped like the provider's before 2026-10-29 18:15 UTC (archive of
/// 2026-10-18 15h, "Zcash ATM" quoted in ZEC `A7bdi…`): no `quoteDecimals`,
/// `quoteSymbol` nor quote prices. A creation with the dev's initial buy, a
/// buy, and a buy of another token quoted in a mint missing from the quote
/// table.
fn old_quote_rows(hour: i64) -> Vec<Value> {
    let (b, d) = (bot(), dev());
    let zec = |mut r: Value, mint: &str, q: &str| {
        r["mint"] = mint.into();
        r["quoteMint"] = q.into();
        r
    };
    let (child, other) = (address("mint", 30), address("mint", 31));
    vec![
        zec(
            row(
                hour,
                1,
                "create",
                "pump",
                &address("curve", 30),
                &[("buy", &d, "11127761.48879", "0.031713")],
                ("781972238.51121", "0.031713"),
                json!({"initialBuy": n("11127761.48879"), "quoteSupply": n("101656.66956216"),
                    "vTokensInBondingCurve": n("1061872238.51121"), "vQuoteInBondingCurve": n("3.05794198")}),
            ),
            &child,
            ZEC,
        ),
        zec(
            row(
                hour,
                2,
                "buy",
                "pump",
                &address("curve", 30),
                &[("buy", &b, "242239410.161007", "0.9037633")],
                ("539732828.350203", "0.9354763"),
                json!({"vTokensInBondingCurve": n("819632828.350203"), "vQuoteInBondingCurve": n("3.96170528")}),
            ),
            &child,
            ZEC,
        ),
        zec(
            row(
                hour,
                3,
                "buy",
                "pump",
                &address("curve", 31),
                &[("buy", &b, "1000.0", "0.5")],
                ("1000.0", "1.0"),
                json!({}),
            ),
            &other,
            "Unknownquote11111111111111111111111111111111",
        ),
    ]
}

const ZEC: &str = "A7bdiYdS5GjqGFtxf17ppRHtDKPkkRqbKtR27dxvQXaS";

/// Rows without `quoteDecimals` (sent before 2026-10-29 18:15 UTC) read at
/// the decimals of the quote table, sealed and in the open hour (shared
/// index and snapshot), in token and wallet reads, with and without events;
/// the same rows with `quoteDecimals` read the same. A quote missing from the
/// table stays rejected (`skipped`). Before: every trade of `child` was
/// rejected (the customer's "1 328 rows, all fee rows, skipped 7 509").
#[test]
fn rows_without_quote_decimals_read_at_the_quote_table_decimals() -> Result<()> {
    fn with_decimals(hour: i64) -> Vec<Value> {
        old_quote_rows(hour)
            .into_iter()
            .map(|mut r| {
                if r["quoteMint"] == ZEC {
                    r["quoteDecimals"] = 8.into();
                }
                r
            })
            .collect()
    }
    let (child, other) = (address("mint", 30), address("mint", 31));
    // (side, event, mint, quote mint, quote decimals, token raw, quote raw, flags).
    type Shape = (u8, u8, String, String, u8, u64, u64, u16);
    let shape = |bs: &[HourBatch]| -> (Vec<Shape>, u32) {
        let mut v = Vec::new();
        for b in bs {
            for i in 0..b.len {
                let m = b.market.as_ref();
                v.push((
                    b.side[i],
                    m.map_or(0, |m| m.event[i]),
                    b.addresses[b.mint[i] as usize].clone(),
                    b.addresses[b.quote_mint[i] as usize].clone(),
                    b.quote_decimals[i],
                    b.token_raw[i],
                    b.quote_raw[i],
                    m.map_or(0, |m| m.flags[i]),
                ));
            }
        }
        (v, bs.iter().map(|b| b.skipped).sum())
    };
    let mut reads = Vec::new();
    for rows_of in [old_quote_rows as fn(i64) -> Vec<Value>, with_decimals] {
        let hours: BTreeMap<i64, Vec<Value>> = [(H0, rows_of(H0))].into();
        let built = build(&hours, 2, 64)?;
        let dir = built.dir.path();
        let live_rows: Vec<Value> = rows_of(OPEN)
            .into_iter()
            .enumerate()
            .map(|(i, r)| live(r, i as u64 + 1))
            .collect();
        append(dir, OPEN, &live_rows)?;
        set_rx(dir, OPEN * H + 3_000_000)?;
        let open = Arc::new(OpenHours::new());
        open.tick(dir, now_ms())?;
        let snap = tempfile::tempdir()?;
        let mut publisher = history_columns::snapshot::Publisher::new(dir, snap.path())?;
        publisher.tick(now_ms())?;
        let readers: [Box<dyn HistoryReader>; 2] = [
            Box::new(ColumnsReader::open(dir, Live::Shared(open))?),
            Box::new(ColumnsReader::open(
                dir,
                Live::Snapshot(snap.path().into()),
            )?),
        ];
        let mut got = Vec::new();
        for reader in &readers {
            let r = &**reader;
            for (scope, market, events) in [
                (Scope::Token(child.clone()), false, false),
                (Scope::Token(child.clone()), true, true),
                (Scope::Token(other.clone()), false, false),
                (Scope::Wallet(dev()), true, true),
                (Scope::Wallet(bot()), false, false),
            ] {
                for hour in [H0, OPEN] {
                    let bs: Vec<HourBatch> = read(r, req(scope.clone(), market, events))
                        .into_iter()
                        .filter(|b| b.hour == hour)
                        .collect();
                    got.push((format!("{scope:?} {market} {events} {hour}"), shape(&bs)));
                }
            }
        }
        reads.push(got);
    }
    assert_eq!(reads[0], reads[1], "without and with quoteDecimals");
    // The open hour reads like the sealed one (same rows).
    for pair in reads[0].chunks(2) {
        assert_eq!(pair[0].1, pair[1].1, "{} / {}", pair[0].0, pair[1].0);
    }
    let at = |k: &str| {
        reads[0]
            .iter()
            .find(|r| r.0.starts_with(k))
            .unwrap()
            .1
            .clone()
    };
    let (plain, skipped) = at(&format!("Token({child:?}) false false"));
    assert_eq!(skipped, 0);
    let trades: Vec<(u8, &str, u8, u64, u64)> = plain
        .iter()
        .map(|x| (x.0, x.3.as_str(), x.4, x.5, x.6))
        .collect();
    assert_eq!(
        trades,
        [
            (0, ZEC, 8, 11_127_761_488_790, 3_171_300),
            (0, ZEC, 8, 242_239_410_161_007, 90_376_330)
        ]
    );
    let (ev, _) = at(&format!("Token({child:?}) true true"));
    let kinds: Vec<(u8, u8)> = ev.iter().map(|x| (x.0, x.1)).collect();
    // The initial buy, then the creation of the same row, then the buy.
    assert_eq!(kinds, [(0, 0), (SIDE_EVENT, mf::EVENT_CREATE), (0, 0)]);
    assert_eq!(ev[0].7 & mf::CREATOR_INITIAL_BUY, mf::CREATOR_INITIAL_BUY);
    let (dev_rows, _) = at("Wallet(");
    assert!(
        dev_rows
            .iter()
            .any(|x| x.0 == SIDE_EVENT && x.1 == mf::EVENT_CREATE && x.2 == child),
        "{dev_rows:?}"
    );
    // The quote missing from the table: rejected, as before.
    let (o, skipped) = at(&format!("Token({other:?}) false false"));
    assert_eq!((o.len(), skipped), (0, 1));
    Ok(())
}

/// The sequence of [`multi_operation_rows_of_inverted_pools_chain`], the
/// reserves of its last row moved by `token`/`sol` raw units.
fn inverted_multi_rows(token: i64, sol: i64) -> (String, Vec<Value>) {
    let b = bot();
    let pool = address("amm", 11);
    let m = address("mint", 11);
    let extra = json!({"mint": m, "poolCreatedBy": "custom", "poolFeeRate": n("0.003"),
        "solRouteFeeRate": n("0.003"), "virtualTokensInPool": n("-1.5")});
    let tok = |r: u64| format!("{}.{:06}", r / 1_000_000, r % 1_000_000);
    let sol_s = |r: u64| format!("{}.{:09}", r / 1_000_000_000, r % 1_000_000_000);
    let moved = |r: u64, by: i64| (r as i64 + by) as u64;
    let rows = vec![
        row(
            old_hour(),
            80,
            "buy",
            "pump-amm",
            &pool,
            &[("buy", &b, &tok(2_313_715_623_095), &sol_s(1_187_110_519))],
            (&tok(185_902_090_686_026), &sol_s(96_568_895_975)),
            extra.clone(),
        ),
        row(
            old_hour(),
            81,
            "buy",
            "pump-amm",
            &pool,
            &[
                ("buy", &b, &tok(9_397_304_660_155), &sol_s(5_141_263_412)),
                ("sell", &b, &tok(9_195_023_329_107), &sol_s(5_021_120_323)),
            ],
            (&tok(185_729_086_905_687), &sol_s(96_689_039_064)),
            extra.clone(),
        ),
        row(
            old_hour(),
            82,
            "buy",
            "pump-amm",
            &pool,
            &[
                ("buy", &b, &tok(7_498_863_526_259), &sol_s(4_068_202_031)),
                ("sell", &b, &tok(7_402_644_325_182), &sol_s(4_006_138_961)),
            ],
            (
                &tok(moved(185_647_031_103_042, token)),
                &sol_s(moved(96_751_102_134, sol)),
            ),
            extra,
        ),
    ];
    (m, rows)
}

/// The fee values `chain()` accepts on inverted multi-operation rows hide
/// no real jump: a token reserve off by more than any fee is still
/// `CHAIN_BREAK`; a SOL reserve off by a few thousand lamports (far below
/// the 0.3 % fee tolerance of normal pools) is `QUOTE_CHAIN_BREAK`, as the
/// SOL side of an inverted pool takes no fee.
#[test]
fn real_jumps_of_inverted_multi_operation_rows_still_show() -> Result<()> {
    let flags_of_82 = |token: i64, sol: i64| -> Result<Vec<u16>> {
        let (m, rows) = inverted_multi_rows(token, sol);
        let hours: BTreeMap<i64, Vec<Value>> = [(old_hour(), rows)].into();
        let built = build(&hours, 7, 64)?;
        let reader = ColumnsReader::open(built.dir.path(), Live::Off)?;
        let got = market_rows(&read(&reader, req_old(Scope::Token(m))));
        Ok(got
            .iter()
            .filter(|r| r["line"] == 82)
            .map(|r| r["flags"].as_u64().unwrap() as u16)
            .collect())
    };
    let token = mf::CHAIN_BREAK | mf::CHAIN_UNCHECKED;
    let quote = mf::QUOTE_CHAIN_BREAK | mf::QUOTE_CHAIN_UNCHECKED;
    // Unchanged: chains on both sides.
    for f in flags_of_82(0, 0)? {
        assert_eq!(f & (token | quote), 0);
    }
    // 50 000 tokens (raw 6 decimals) more than the provider's: no fee value
    // of the row explains it.
    for f in flags_of_82(50_000_000_000, 0)? {
        assert_eq!(f & token, mf::CHAIN_BREAK);
    }
    // 5 000 lamports more on the SOL side only.
    for f in flags_of_82(0, 5_000)? {
        assert_eq!(f & (token | quote), mf::QUOTE_CHAIN_BREAK);
    }
    Ok(())
}

/// Liquidity rows of both provider formats. `old`: the hour's rows plus a
/// one-sided deposit (quote only) and a one-sided withdrawal (token only),
/// then a withdrawal and a one-sided deposit (token only) on a Meteora DAMM
/// v2 pool (amounts and reserves of live rows of 2026-11-25), as `add` /
/// `remove` rows. `new`: the same rows as `changeLiquidity` rows
/// (signed `tokenChange` / `quoteChange`, row and operations, `txIndex`,
/// `recentBlockhash`), each followed at the end of the hour by its old
/// copy (`serviceMessage`, line + 1000) when `twins`.
fn liquidity_rows(hour: i64, new: bool, twins: bool) -> Vec<Value> {
    let amm_extra = json!({"poolCreatedBy": "pump", "virtualQuoteInPool": n("17.5")});
    let mut rows = hour_rows(hour);
    rows.push(row(
        hour,
        56,
        "add",
        "pump-amm",
        &amm(),
        &[("add", &lp(), "0", "0.3")],
        ("205999700.0", "85.18"),
        amm_extra.clone(),
    ));
    rows.push(row(
        hour,
        57,
        "remove",
        "pump-amm",
        &amm(),
        &[("remove", &lp(), "250.0", "0")],
        ("205999450.0", "85.18"),
        amm_extra,
    ));
    let damm_extra = json!({"poolCreatedBy": "meteora-launchpad"});
    rows.push(row(
        hour,
        58,
        "remove",
        "meteora-damm-v2",
        &address("damm", 0),
        &[("remove", &lp(), "8887.25877", "0.000398672")],
        ("30849461.836267", "1044.82070744"),
        damm_extra.clone(),
    ));
    rows.push(row(
        hour,
        59,
        "add",
        "meteora-damm-v2",
        &address("damm", 0),
        &[("add", &lp(), "1463.069788", "0")],
        ("30850924.906055", "1044.82070744"),
        damm_extra.clone(),
    ));
    // A zap: two deposits of one provider (the event: their total).
    rows.push(row(
        hour,
        60,
        "add",
        "meteora-damm-v2",
        &address("damm", 0),
        &[
            ("add", &lp(), "100.0", "0"),
            ("add", &lp(), "50.5", "0.004"),
        ],
        ("30851075.406055", "1044.82470744"),
        damm_extra.clone(),
    ));
    // A trade, then withdrawals of two providers: a remove, no trader.
    rows.push(row(
        hour,
        61,
        "remove",
        "meteora-damm-v2",
        &address("damm", 0),
        &[
            ("buy", &bot(), "10.0", "0.0004"),
            ("remove", &lp(), "20.0", "0.001"),
            ("remove", &bot(), "5.0", "0.0005"),
        ],
        ("30851050.406055", "1044.82390744"),
        damm_extra,
    ));
    if !new {
        return rows;
    }
    let mut copies = Vec::new();
    let mut out = Vec::new();
    for r in rows {
        let action = r["action"].as_str().unwrap().to_owned();
        if action != "add" && action != "remove" {
            out.push(r);
            continue;
        }
        let signed = |v: &Value| -> Value {
            let zero = token_history::history::dec(v).unwrap().0 == 0;
            if action == "remove" && !zero {
                n(&format!("-{v}"))
            } else {
                v.clone()
            }
        };
        let mut c = r.clone();
        let o = c.as_object_mut().unwrap();
        o.insert("action".into(), "changeLiquidity".into());
        let first = r["breakdown"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["action"] == action.as_str())
            .unwrap()
            .clone();
        o.insert("tokenChange".into(), signed(&first["tokenAmount"]));
        o.insert("quoteChange".into(), signed(&first["quoteAmount"]));
        o.insert("txIndex".into(), 312.into());
        o.insert(
            "recentBlockhash".into(),
            "9sii3YPc4TMEYjuB7woWwZHLNgHnFNZkiYZH1zpN6BG5".into(),
        );
        for op in o["breakdown"].as_array_mut().unwrap() {
            if op["action"] != action.as_str() {
                continue;
            }
            let op = op.as_object_mut().unwrap();
            let (t, q) = (
                op.remove("tokenAmount").unwrap(),
                op.remove("quoteAmount").unwrap(),
            );
            op.insert("action".into(), "changeLiquidity".into());
            op.insert("tokenChange".into(), signed(&t));
            op.insert("quoteChange".into(), signed(&q));
        }
        let mut copy = r.clone();
        // The copy with its liquidity operations only: a trade repeated in it would be
        // read twice, the copy's operations being kept).
        copy["breakdown"]
            .as_array_mut()
            .unwrap()
            .retain(|op| op["action"] == action.as_str());
        copy["serviceMessage"] = "'add' and 'remove' events will be turned off on December 1, 2026. Switch to 'changeLiquidity' (already available)".into();
        copy["txIndex"] = 312.into();
        copy["_archiveLine"] = (r["_archiveLine"].as_u64().unwrap() + 1000).into();
        out.push(c);
        copies.push(copy);
    }
    if twins {
        out.extend(copies);
    }
    out
}

/// A `changeLiquidity` row reads as the `add` / `remove` row it replaces:
/// the same batches (events, amounts, reserves, chain flags, rejected
/// counts) for every flag combination, sealed (blocks and wallet copies)
/// and open (journal), with or without the old copy beside it, in an hour
/// of each format; the live publication gives the kinds `add` / `remove`
/// with the same amounts.
#[test]
fn change_liquidity_rows_read_as_add_and_remove() -> Result<()> {
    let store = |new: [bool; 2], twins: bool| -> Result<(Built, ColumnsReader)> {
        let hours: BTreeMap<i64, Vec<Value>> = [
            (H0, liquidity_rows(H0, new[0], twins)),
            (H0 + 1, liquidity_rows(H0 + 1, new[1], twins)),
        ]
        .into();
        let built = build(&hours, 7, 64)?;
        let dir = built.dir.path();
        let rows: Vec<Value> = liquidity_rows(OPEN, new[1], twins)
            .into_iter()
            .enumerate()
            .map(|(i, r)| live(r, i as u64 + 1))
            .collect();
        append(dir, OPEN, &rows)?;
        set_rx(dir, OPEN * H + 3_000_000)?;
        let open = Arc::new(OpenHours::new());
        open.tick(dir, now_ms())?;
        let reader = ColumnsReader::open(dir, Live::Shared(open))?;
        Ok((built, reader))
    };
    let (_old, old) = store([false, false], false)?;
    let scopes = [
        Scope::Token(mint()),
        Scope::Wallet(bot()),
        Scope::Wallet(lp()),
    ];
    let expected: Vec<Vec<HourBatch>> = scopes
        .iter()
        .flat_map(|s| every_flag(s, H0 * H, (OPEN + 1) * H))
        .map(|r| read(&old, r))
        .collect();
    // The old rows themselves: complete, the one-sided changes as events.
    let events: Vec<Value> = market_rows(&read(&old, req(Scope::Token(mint()), true, true)))
        .into_iter()
        .filter(|r| {
            r["hour"] == H0 && (r["event"] == mf::EVENT_ADD || r["event"] == mf::EVENT_REMOVE)
        })
        .map(|r| {
            json!([
                r["line"],
                r["event"],
                r["tokenRaw"],
                r["quoteRaw"],
                r["trader"]
            ])
        })
        .collect();
    assert_eq!(
        events,
        [
            json!([51, mf::EVENT_ADD, 500_000_000u64, 200_000_000u64, lp()]),
            json!([54, mf::EVENT_REMOVE, 300_000_000u64, 120_000_000u64, lp()]),
            json!([56, mf::EVENT_ADD, 0, 300_000_000u64, lp()]),
            json!([57, mf::EVENT_REMOVE, 250_000_000u64, 0, lp()]),
            json!([58, mf::EVENT_REMOVE, 8_887_258_770u64, 398_672u64, lp()]),
            json!([59, mf::EVENT_ADD, 1_463_069_788u64, 0, lp()]),
            // The zap: the total of its two deposits.
            json!([60, mf::EVENT_ADD, 150_500_000u64, 4_000_000u64, lp()]),
            // Two providers after a trade: a remove, their total, no trader.
            json!([61, mf::EVENT_REMOVE, 25_000_000u64, 1_500_000u64, null]),
        ]
    );
    for (new, twins) in [
        ([true, true], false),
        ([true, true], true),
        ([false, true], true),
    ] {
        let (_b, reader) = store(new, twins)?;
        let got: Vec<Vec<HourBatch>> = scopes
            .iter()
            .flat_map(|s| every_flag(s, H0 * H, (OPEN + 1) * H))
            .map(|r| read(&reader, r))
            .collect();
        for (i, (g, e)) in got.iter().zip(&expected).enumerate() {
            assert_eq!(g.len(), e.len(), "request {i}, new {new:?} twins {twins}");
            for (a, b) in g.iter().zip(e) {
                let d = history_columns::batch_difference(a, b);
                assert!(d.is_none(), "request {i}, new {new:?} twins {twins}: {d:?}");
            }
        }
        // Nothing rejected; the sealed hours complete (an open one never is).
        for b in got.iter().flatten() {
            assert_eq!(
                (b.skipped, b.complete),
                (0, b.hour < OPEN),
                "hour {}",
                b.hour
            );
        }
    }
    // The live publication (`journal::Stream`, the `poolEvent` triggers of
    // funrun): `add` / `remove`, the copies not published.
    let publish = |rows: Vec<Value>| -> Result<Vec<Value>> {
        let mut stream = token_history::serve::journal::Stream::new(0);
        for (i, r) in rows.into_iter().enumerate() {
            stream.publish_row(&live(r, i as u64 + 1), OPEN, now_ms(), 30_000)?;
        }
        let page = stream.page(
            0,
            100,
            now_ms(),
            Some(token_history::serve::journal::Filter::Pool),
        );
        Ok(page["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| {
                json!([
                    e["kind"],
                    e["code"],
                    e["ord"],
                    e["order"]["ord"],
                    e["trader"],
                    e["token"],
                    e["quote"],
                    e["market"]
                ])
            })
            .collect())
    };
    let published = publish(liquidity_rows(OPEN, false, false))?;
    let kinds: Vec<&str> = published.iter().filter_map(|e| e[0].as_str()).collect();
    assert_eq!(
        kinds,
        [
            "create",
            "create",
            "migrate",
            "add",
            "remove",
            "createPool",
            "add",
            "remove",
            "remove",
            "add",
            "add",
            "remove"
        ]
    );
    assert_eq!(publish(liquidity_rows(OPEN, true, true))?, published);
    Ok(())
}
