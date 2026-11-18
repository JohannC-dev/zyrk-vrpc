//! `with_tx`: the trades of one transaction share `tx.id` (the provider
//! line of its first row), from `tx.t2`, across mints; their place in it is
//! the provider order without `order.t2`. And every read is deterministic:
//! the same read gives the same bytes again, from other threads, another
//! reader, another block layout (the re-cut of `upgrade-hours`).
mod support;
use anyhow::Result;
use funrun_proto::columns::{HourBatch, NO_TX_ID, Scope, SideFilter, tx_flags};
use history_columns::{ColumnsReader, Live, export::encode_hour};
use serde_json::Value;
use std::collections::BTreeMap;
use support::*;

const H0: i64 = 490_100;

/// 24 rows on two mints; rows 2k and 2k + 1 are one transaction (a route
/// through both mints' pools, same signer).
fn rows() -> Vec<Value> {
    (0..24u64)
        .map(|i| {
            let side = if i % 3 == 0 { "sell" } else { "buy" };
            let mut r = trade(
                &address("mint", i % 2),
                H0 * H + i as i64 * 1000,
                i,
                &[(
                    side,
                    &address("bot", i / 2 % 3),
                    &format!("{}", i + 1),
                    "0.5",
                )],
            );
            r["signature"] = signature(10_000 + i / 2).into();
            r["block"] = (1000 + i / 4).into();
            r
        })
        .collect()
}

fn read(reader: &ColumnsReader, scope: Scope, all: bool) -> Vec<HourBatch> {
    let mut r = request(&scope, SideFilter::Any, H0 * H, (H0 + 1) * H, false, false);
    r.with_tx = true;
    if all {
        r.with_order = true;
        r.with_events = true;
        r.with_market = true;
        r.with_signatures = true;
    }
    batches(reader, r).unwrap()
}

fn bytes(b: &[HourBatch]) -> Vec<Vec<u8>> {
    b.iter().map(encode_hour).collect()
}

#[test]
fn trades_of_one_transaction_share_their_id_across_mints() -> Result<()> {
    // Signatures kept (`sigs.bin`): an hour sealed before transaction ids,
    // derived as `upgrade-hours` does.
    let built = build(&BTreeMap::from([(H0, rows())]), 5, 64)?;
    let dir = built.dir.path();
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let before = &read(&reader, Scope::Token(address("mint", 0)), false)[0];
    let t = before.tx.as_ref().expect("tx columns");
    assert!(t.id.iter().all(|i| *i == NO_TX_ID));
    assert!(t.flags.iter().all(|f| *f == tx_flags::UNKNOWN));

    let st = token_history::tx::derive_hour(dir, H0)?.expect("derived");
    assert_eq!(
        (
            st.rows,
            st.by_signature,
            st.transactions,
            st.multi_row_transactions
        ),
        (24, 24, 12, 12)
    );
    // A token read sees its half of each transaction: its id is the first
    // line of the transaction, whatever the mint.
    for mint in 0..2u32 {
        let b = &read(&reader, Scope::Token(address("mint", mint as u64)), false)[0];
        let t = b.tx.as_ref().unwrap();
        assert!(b.len == 12 && b.consistent());
        for i in 0..b.len {
            assert_eq!(t.id[i], b.line[i] - b.line[i] % 2);
            assert_eq!(
                t.flags[i],
                tx_flags::BY_SIGNATURE | tx_flags::PROVIDER_INDEX
            );
            // Line 2k: positions 0 (event) and 1 (its trade); line 2k + 1
            // comes after: 2 + 1.
            assert_eq!(t.index[i], if mint == 0 { 1 } else { 3 });
        }
    }
    // A wallet in both rows of its transactions sees both, same id.
    let b = &read(&reader, Scope::Wallet(address("bot", 1)), false)[0];
    let t = b.tx.as_ref().unwrap();
    let mut by_tx: BTreeMap<u32, Vec<u16>> = BTreeMap::new();
    for i in 0..b.len {
        by_tx.entry(t.id[i]).or_default().push(t.index[i]);
    }
    assert!(!by_tx.is_empty());
    assert!(by_tx.values().all(|v| v == &vec![1, 3]), "{by_tx:?}");
    Ok(())
}

#[test]
fn reads_are_byte_identical_across_threads_readers_and_layouts() -> Result<()> {
    let rows = rows();
    let a = build(&BTreeMap::from([(H0, rows.clone())]), 5, 64)?;
    let b = build(&BTreeMap::from([(H0, rows)]), 3, 64)?;
    for d in [a.dir.path(), b.dir.path()] {
        token_history::tx::derive_hour(d, H0)?.expect("derived");
    }
    let scopes = [
        Scope::Token(address("mint", 0)),
        Scope::Wallet(address("bot", 1)),
    ];
    // Both sealed-frame decoders, with the hour's `tx.t2`.
    for d in [a.dir.path(), b.dir.path()] {
        let reader = ColumnsReader::open(d, Live::Off)?;
        let (batches, _, (flat, _)) = decoders_agree(&reader, &scopes, H0 * H, (H0 + 1) * H);
        assert!(batches > 0 && flat > 0);
    }
    for scope in &scopes {
        for all in [false, true] {
            let reader = ColumnsReader::open(a.dir.path(), Live::Off)?;
            let first = bytes(&read(&reader, scope.clone(), all));
            assert!(!first.is_empty());
            // Again, same reader.
            assert_eq!(bytes(&read(&reader, scope.clone(), all)), first);
            // Four threads at once.
            std::thread::scope(|s| {
                let handles: Vec<_> = (0..4)
                    .map(|_| s.spawn(|| bytes(&read(&reader, scope.clone(), all))))
                    .collect();
                for h in handles {
                    assert_eq!(h.join().unwrap(), first);
                }
            });
            // Another reader (as another process would open the store).
            let other = ColumnsReader::open(a.dir.path(), Live::Off)?;
            assert_eq!(bytes(&read(&other, scope.clone(), all)), first);
            // Same rows cut in other blocks.
            let recut = ColumnsReader::open(b.dir.path(), Live::Off)?;
            assert_eq!(
                bytes(&read(&recut, scope.clone(), all)),
                first,
                "{scope:?} {all}"
            );
        }
    }
    Ok(())
}

#[test]
fn the_open_hour_gives_the_ids_its_seal_will_give() -> Result<()> {
    use std::sync::Arc;
    use token_history::serve::{open::OpenHours, query::now_ms};
    let open_hour = H0 + 1;
    let built = build(&BTreeMap::from([(H0, rows())]), 5, 64)?;
    let dir = built.dir.path();
    // The same rows journaled in the open hour, lines 0..24 (live numbering).
    let journal: Vec<Value> = rows()
        .into_iter()
        .enumerate()
        .map(|(i, mut r)| {
            r["timestamp"] = (open_hour * H + i as i64 * 1000).into();
            live(r, i as u64)
        })
        .collect();
    append(dir, open_hour, &journal)?;
    set_rx(dir, open_hour * H + 3_000_000)?;
    let open = Arc::new(OpenHours::new());
    open.tick(dir, now_ms())?;
    token_history::tx::derive_hour(dir, H0)?.expect("derived");
    let reader = ColumnsReader::open(dir, Live::Shared(open))?;
    let mut r = request(
        &Scope::Wallet(address("bot", 1)),
        SideFilter::Any,
        H0 * H,
        (open_hour + 1) * H,
        true,
        false,
    );
    r.with_tx = true;
    let b = batches(&reader, r).unwrap();
    assert_eq!(b.len(), 2);
    let ids = |b: &HourBatch| -> Vec<(u32, u32, u16, u8)> {
        let t = b.tx.as_ref().unwrap();
        (0..b.len)
            .map(|i| (b.line[i], t.id[i], t.index[i], t.flags[i]))
            .collect()
    };
    assert!(!ids(&b[0]).is_empty());
    assert_eq!(ids(&b[0]), ids(&b[1]), "sealed vs live");
    Ok(())
}
