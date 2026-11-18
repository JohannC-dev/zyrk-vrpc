//! `with_order`: trades of a sealed hour carry their on-chain order from the
//! hour's `order.t2` and come in that order; without a current file, the
//! order is unknown and the batch keeps provider order.
mod support;
use anyhow::Result;
use funrun_proto::columns::{HourBatch, Scope, SideFilter, order_flags};
use history_columns::{ColumnsReader, Live};
use serde_json::Value;
use std::collections::BTreeMap;
use support::*;
use token_history::order::{
    self, ChainBlock, ChainEvent, ChainTx, Kind, TradeKey, hour::BlockSource,
};

const H0: i64 = 490_000;

/// 24 rows, four per slot; in each slot the chain runs the rows backwards.
fn rows() -> Vec<Value> {
    (0..24u64)
        .map(|i| {
            let side = if i % 3 == 0 { "sell" } else { "buy" };
            let mut r = trade(
                &address("mint", i % 2),
                H0 * H + i as i64 * 1000,
                i,
                &[(side, &address("bot", i % 3), &format!("{}", i + 1), "0.5")],
            );
            r["block"] = (1000 + i / 4).into();
            r
        })
        .collect()
}

struct Chain(Vec<ChainBlock>);
impl BlockSource for Chain {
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
}

fn key(s: &str) -> [u8; 32] {
    bs58::decode(s).into_vec().unwrap().try_into().unwrap()
}

fn chain(rows: &[Value]) -> Chain {
    let mut blocks: BTreeMap<u64, ChainBlock> = BTreeMap::new();
    for r in rows {
        let slot = r["block"].as_u64().unwrap();
        let line = r["_archiveLine"].as_u64().unwrap();
        let b = blocks.entry(slot).or_insert_with(|| ChainBlock {
            slot,
            time: 1_764_000_000 + slot as i64,
            hash: format!("h{slot}"),
            parent_hash: format!("h{}", slot - 1),
            txs: Vec::new(),
            events: Vec::new(),
        });
        // Later lines first: transaction 100 - line.
        let tx = 100 - line as u32;
        let op = &r["breakdown"][0];
        let side = u8::from(op["action"] == "sell");
        b.txs.push(ChainTx {
            index: tx,
            signature: Some(
                bs58::decode(r["signature"].as_str().unwrap())
                    .into_vec()
                    .unwrap()
                    .try_into()
                    .unwrap(),
            ),
            fee_payer: Some(key(r["txSigner"].as_str().unwrap())),
        });
        b.events.push(ChainEvent {
            tx,
            ordinal: 1,
            kind: Kind::Trade,
            proto: 1,
            pool: key(r["poolId"].as_str().unwrap()),
            mint: None,
            user: Some(key(op["trader"].as_str().unwrap())),
            trades: vec![TradeKey {
                side,
                tokens: vec![(line + 1) * 1_000_000],
                quotes: vec![500_000_000],
            }],
        });
    }
    for b in blocks.values_mut() {
        b.txs.sort_by_key(|t| t.index);
        b.events.sort_by_key(|e| e.tx);
    }
    Chain(blocks.into_values().collect())
}

fn read(reader: &ColumnsReader, scope: Scope, with_order: bool) -> Vec<HourBatch> {
    let mut r = request(&scope, SideFilter::Any, H0 * H, (H0 + 1) * H, false, false);
    r.with_order = with_order;
    batches(reader, r).unwrap()
}

#[test]
fn trades_come_in_chain_order_with_their_indices() -> Result<()> {
    let rows = rows();
    let built = build(&BTreeMap::from([(H0, rows.clone())]), 5, 64)?;
    let dir = built.dir.path();
    let done = order::hour::order_hour(dir, H0, &mut chain(&rows))?.expect("ordered");
    assert_eq!(
        (done.stats.rows, done.stats.known, done.stats.by_signature),
        (24, 24, 24)
    );
    let reader = ColumnsReader::open(dir, Live::Off)?;
    // Both sealed-frame decoders, with the hour's `order.t2`.
    let scopes = [
        Scope::Token(address("mint", 0)),
        Scope::Token(address("mint", 1)),
        Scope::Wallet(address("bot", 1)),
    ];
    let (batches, _, (flat, _)) = decoders_agree(&reader, &scopes, H0 * H, (H0 + 1) * H);
    assert!(batches > 0 && flat > 0);
    for scope in [
        Scope::Token(address("mint", 0)),
        Scope::Wallet(address("bot", 1)),
    ] {
        let b = read(&reader, scope.clone(), true);
        assert_eq!(b.len(), 1);
        let (b, o) = (&b[0], b[0].order.as_ref().expect("order columns"));
        assert!(b.len > 0 && b.consistent());
        for i in 0..b.len {
            assert_eq!(o.tx_index[i], 100 - b.line[i], "{scope:?}");
            assert_eq!(o.event_index[i], 1);
            assert_eq!(o.flags[i], order_flags::KNOWN | order_flags::BY_SIGNATURE);
            assert_eq!(o.block_time_ms[i], (1_764_000_000.0 + b.slot[i]) * 1000.0);
        }
        // Chain order: slot, then transaction; provider lines go backwards
        // inside a slot.
        let keys: Vec<(f64, u32)> = (0..b.len).map(|i| (b.slot[i], o.tx_index[i])).collect();
        assert!(keys.windows(2).all(|w| w[0] <= w[1]), "{keys:?}");
        assert!(b.line.windows(2).any(|w| w[0] > w[1]));
        // Without `with_order`: provider order, no columns.
        let plain = &read(&reader, scope, false)[0];
        assert!(plain.order.is_none() && plain.line.windows(2).all(|w| w[0] < w[1]));
    }
    Ok(())
}

#[test]
fn without_a_current_order_file_the_order_is_unknown() -> Result<()> {
    let rows = rows();
    let built = build(&BTreeMap::from([(H0, rows.clone())]), 5, 0)?;
    let dir = built.dir.path();
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let unknown = |b: &HourBatch| {
        let o = b.order.as_ref().unwrap();
        b.line.windows(2).all(|w| w[0] < w[1])
            && o.flags
                .iter()
                .all(|f| *f == order_flags::UNKNOWN_NOT_COVERED)
            && o.tx_index.iter().all(|t| *t == u32::MAX)
            && o.block_time_ms.iter().all(|t| t.is_nan())
    };
    assert!(unknown(
        &read(&reader, Scope::Token(address("mint", 1)), true)[0]
    ));
    // Joined by content (signatures dropped), then the hour is repaired:
    // the file no longer describes its rows and is ignored.
    let done = order::hour::order_hour(dir, H0, &mut chain(&rows))?.unwrap();
    assert_eq!((done.stats.known, done.stats.by_signature), (24, 0));
    let b = &read(&reader, Scope::Token(address("mint", 1)), true)[0];
    assert!(
        b.order
            .as_ref()
            .unwrap()
            .flags
            .iter()
            .all(|f| f & order_flags::KNOWN != 0)
    );
    rusqlite::Connection::open(dir.join("index.sqlite"))?
        .execute("UPDATE hours SET receipt='repaired' WHERE hour=?1", [H0])?;
    let reader = ColumnsReader::open(dir, Live::Off)?;
    assert!(unknown(
        &read(&reader, Scope::Token(address("mint", 1)), true)[0]
    ));
    Ok(())
}
