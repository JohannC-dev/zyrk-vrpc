//! `history2 order-hours`: the on-chain order (`order.t2`) of stored hours.
//!
//! Beside the collector, never inside it: it only reads the index and blocks,
//! and writes one new file per hour (temporary name, synced, renamed, then
//! checked against the hour's current rows). Live use: `--loop SECS` orders
//! each newly sealed hour, newest first; without it, a backfill of the
//! hours missing an order.
use super::*;
use token_history::order::{hour, sqd};

/// The lock `order-hours` holds for its whole run.
pub const ORDER_LOCK: &str = "live/order-hours.lock";

pub fn order_hours(dir: &Path, a: &Args) -> Result<()> {
    fs::create_dir_all(dir.join("live"))?;
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(ORDER_LOCK))?;
    ensure!(lock.try_lock().is_ok(), "another order-hours is running");
    let max: usize = a.num("--max-hours", usize::MAX)?;
    let every: u64 = a.num("--loop", 0)?;
    let force = a.0.iter().any(|x| x == "--force");
    let oldest_first = a.0.iter().any(|x| x == "--oldest-first");
    let only: Option<Vec<i64>> = a
        .opt("--hours")
        .map(|s| s.split(',').map(hour_id).collect::<Result<_>>())
        .transpose()?;
    let mut source: Box<dyn hour::BlockSource> = match a.opt("--saved") {
        Some(files) => Box::new(hour::SavedBlocks(
            files.split(',').map(Into::into).collect(),
        )),
        None => Box::new(sqd::Parallel::new(
            a.opt("--portal").unwrap_or(sqd::DEFAULT_URL),
            a.num("--fetchers", 3)?,
        )?),
    };
    let mut done = 0usize;
    loop {
        let store = Store::open(dir)?;
        let mut hours: Vec<i64> = store.hours.keys().copied().collect();
        hours.retain(|h| only.as_ref().is_none_or(|o| o.contains(h)));
        hours.sort_unstable();
        if !oldest_first {
            hours.reverse();
        }
        let mut pending = Vec::new();
        for h in hours {
            if let Some(row) = token_history::thp2::hour_row(&store.db, h)?
                && (force || !hour::has_current_order(dir, &row))
            {
                pending.push(h);
            }
        }
        drop(store);
        let mut failed = 0;
        let pending: Vec<i64> = pending.into_iter().take(max.saturating_sub(done)).collect();
        // The next hour's rows are read from disk while this one downloads.
        let mut ahead: Option<std::thread::JoinHandle<Result<Option<hour::Loaded>>>> = None;
        for (i, &h) in pending.iter().enumerate() {
            let loaded = match ahead.take() {
                Some(t) => t
                    .join()
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("row reader panicked"))),
                None => hour::load_hour(dir, h),
            };
            if let Some(&next) = pending.get(i + 1) {
                let d = dir.to_owned();
                ahead = Some(std::thread::spawn(move || hour::load_hour(&d, next)));
            }
            match loaded.and_then(|l| hour::order_loaded(dir, h, l, source.as_mut())) {
                Ok(Some(r)) => {
                    done += 1;
                    println!("{}", serde_json::to_string(&r)?);
                }
                Ok(None) => eprintln!(
                    "order-hours: {} changed or removed, skipped",
                    hour_name(h * HOUR_MS)
                ),
                Err(e) => {
                    failed += 1;
                    eprintln!("order-hours: {}: {e:#}", hour_name(h * HOUR_MS));
                }
            }
        }
        if every == 0 || done >= max {
            println!("{}", json!({"ordered_hours": done, "failed": failed}));
            ensure!(failed == 0, "{failed} hours failed");
            return Ok(());
        }
        std::thread::sleep(std::time::Duration::from_secs(every));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter, order_flags};
    use token_history::order::{ChainBlock, ChainEvent, ChainTx, Kind, RowKeys, TradeKey};

    fn wallet(i: u8) -> String {
        bs58::encode([i; 32]).into_string()
    }
    /// Rows of one hour over 4 slots, most in one mint (blocks to re-cut);
    /// each row is its own transaction.
    fn rows(hour: i64, n: u64) -> Vec<Value> {
        (0..n)
            .map(|i| {
                let side = if i % 3 == 0 { "sell" } else { "buy" };
                let mint = if i % 4 == 0 { [7u8; 32] } else { [99u8; 32] };
                json!({"mint":bs58::encode(mint).into_string(),"pool":"pump-amm",
                    "poolId":bs58::encode([50 + (i % 2) as u8; 32]).into_string(),
                    "quoteMint":token_history::serve::ops::SOL_MINT,"decimals":6,"block":1000 + i % 4,
                    "signature":bs58::encode([(i % 200) as u8 + 1; 64]).into_string(),
                    "timestamp":hour*HOUR_MS+(i as i64)*1000,"_archiveLine":i,"action":side,
                    "txSigner":wallet(1 + (i % 2) as u8),
                    "breakdown":[{"action":side,"trader":wallet(1 + (i % 2) as u8),"tokenAmount":(i+1).to_string(),"quoteAmount":"0.001"}]})
            })
            .collect()
    }
    /// The chain of these rows: in each slot, transactions run backwards.
    struct Chain(Vec<ChainBlock>);
    impl hour::BlockSource for Chain {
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
    fn chain(rows: &[Value]) -> Chain {
        let mut blocks: BTreeMap<u64, ChainBlock> = BTreeMap::new();
        for r in rows {
            let k = RowKeys::of(0, r);
            let slot = k.slot.unwrap();
            let tx = 1000 - k.line as u32;
            let b = blocks.entry(slot).or_insert_with(|| ChainBlock {
                slot,
                time: 1_770_000_000 + slot as i64,
                hash: String::new(),
                parent_hash: String::new(),
                txs: vec![],
                events: vec![],
            });
            b.txs.push(ChainTx {
                index: tx,
                signature: k.signature,
                fee_payer: k.signer,
            });
            for op in &k.ops {
                b.events.push(ChainEvent {
                    tx,
                    ordinal: 2,
                    kind: Kind::Trade,
                    proto: 1,
                    pool: k.pool.unwrap(),
                    mint: None,
                    user: op.trader,
                    trades: vec![TradeKey {
                        side: op.side,
                        tokens: vec![op.token],
                        quotes: vec![op.quote],
                    }],
                });
            }
        }
        Chain(blocks.into_values().collect())
    }
    /// (scope, line, op, tx, event, flags) of every trade read with the order.
    /// (scope, line, op, slot, tx, event, flags).
    type Read = (String, u32, u16, f64, u32, u16, u8);
    fn reads(d: &Path, since: i64) -> Result<Vec<Read>> {
        let reader = history_columns::ColumnsReader::open(d, history_columns::Live::Off)?;
        let mut out = Vec::new();
        let scopes = [
            Scope::Wallet(wallet(1)),
            Scope::Wallet(wallet(2)),
            Scope::Token(bs58::encode([99u8; 32]).into_string()),
        ];
        for scope in scopes {
            let mut r = ReadRequest {
                scope: scope.clone(),
                since_ms: since,
                until_ms: since + 2 * HOUR_MS,
                side: SideFilter::Any,
                with_signatures: false,
                allow_partial: true,
                after_hour: None,
                with_market: false,
                with_events: false,
                with_order: true,
            };
            while let Some(b) = reader.read_hour(&r).map_err(|e| anyhow::anyhow!("{e:?}"))? {
                r.after_hour = Some(b.hour);
                let o = b.order.as_ref().context("order columns")?;
                for i in 0..b.len {
                    out.push((
                        format!("{scope:?}"),
                        b.line[i],
                        b.op[i],
                        b.slot[i],
                        o.tx_index[i],
                        o.event_index[i],
                        o.flags[i],
                    ));
                }
            }
        }
        Ok(out)
    }

    #[test]
    fn the_order_survives_the_re_cut_of_upgrade_hours() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24;
        for (h, n) in [(base, 60u64), (base + 1, 41)] {
            let rows = rows(h, n);
            let r = seal_hour(
                d,
                &hour_name(h * HOUR_MS),
                "{}".into(),
                Some(n),
                &Opts {
                    block_rows: 4,
                    max_block_rows: 64,
                    level: 1,
                    sig_bytes: SIG,
                    workers: 1,
                    hours: usize::MAX,
                },
                &dict,
                &mut |emit| {
                    for r in &rows {
                        emit(r.clone())?;
                    }
                    Ok(())
                },
            )?;
            append_hour(d, &db, &dict, &mut persisted, &r)?;
            let done = hour::order_hour(d, h, &mut chain(&rows))?.unwrap();
            assert_eq!((done.stats.known, done.stats.by_signature), (n, n));
        }
        let before = reads(d, base * HOUR_MS)?;
        assert!(before.len() > 60);
        for (_, line, _, _, tx, ev, f) in &before {
            assert_eq!(
                (*tx, *ev, *f),
                (
                    1000 - line,
                    2,
                    order_flags::KNOWN | order_flags::BY_SIGNATURE
                )
            );
        }
        // On-chain order inside each batch: slot, then transaction.
        assert!(
            before
                .windows(2)
                .any(|w| w[0].0 == w[1].0 && w[0].1 > w[1].1)
        );
        let a = Args(
            ["history2", "upgrade-hours", "x", "--max-block-rows", "3"]
                .map(String::from)
                .to_vec(),
        );
        maintenance::build_wallet_files(d, &a)?;
        assert!(!maintenance::needs_cut(&db, base, 3)?);
        // Same rows, same row numbers: the order file is still current.
        assert_eq!(reads(d, base * HOUR_MS)?, before);
        let store = Store::open(d)?;
        let row = token_history::thp2::hour_row(&store.db, base)?.unwrap();
        assert!(hour::has_current_order(d, &row));
        // A new seal of the hour removes its order until it is computed again.
        let rows0 = rows(base, 60);
        seal_hour(
            d,
            &hour_name(base * HOUR_MS),
            "{}".into(),
            Some(60),
            &Opts {
                block_rows: 4,
                max_block_rows: 64,
                level: 1,
                sig_bytes: SIG,
                workers: 1,
                hours: usize::MAX,
            },
            &dict,
            &mut |emit| {
                for r in &rows0 {
                    emit(r.clone())?;
                }
                Ok(())
            },
        )?;
        assert!(
            !d.join("hours")
                .join(hour_name(base * HOUR_MS))
                .join(token_history::order::ORDER_FILE)
                .exists()
        );
        Ok(())
    }
}
