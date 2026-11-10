//! `history2 order-hours`: the on-chain order (`order.t2`) of stored hours.
//!
//! Beside the collector, never inside it: it only reads the index and blocks,
//! and writes one new file per hour (temporary name, synced, renamed, then
//! checked against the hour's current rows). Live use: `--loop SECS` orders
//! each newly sealed hour, newest first; without it, a backfill of the
//! hours missing an order.
use super::*;
use std::collections::BTreeMap;
use token_history::order::{ChainBlock, hour, sqd, summary as sqd_summary};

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
        for h in pending {
            if done >= max {
                break;
            }
            match hour::order_hour(dir, h, source.as_mut()) {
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

/// First produced block at or after `slot`: (slot, block time s).
fn block_at(p: &mut sqd::Parallel, slot: u64) -> Result<(u64, i64)> {
    let mut got = None;
    let portal = &mut p.portals[0];
    let r = portal.blocks(slot, slot + 30, &mut |b| {
        if got.is_none() {
            got = Some((b.slot, b.time));
        }
        Ok(())
    });
    if let Some(g) = got {
        return Ok(g);
    }
    r?;
    bail!("no block in slots {slot}..={}", slot + 30)
}

/// A slot whose block time is at most `t` and within ~30 s of it: secant
/// steps between two known blocks, the slope measured, not assumed.
fn slot_near(p: &mut sqd::Parallel, t: i64) -> Result<u64> {
    let head = p.portals[0].finalized_head()?.saturating_sub(200);
    let (mut s1, mut t1) = block_at(p, head)?;
    let (mut s0, mut t0) = block_at(p, s1.saturating_sub(500_000))?;
    for _ in 0..12 {
        let rate = (s1 - s0) as f64 / ((t1 - t0).max(1)) as f64;
        let guess = (s0 as f64 + (t - 20 - t0) as f64 * rate).max(0.0) as u64;
        let (s, ts) = block_at(p, guess)?;
        eprintln!("order-fetch: time {t}: slot {s} at {ts}");
        if ts <= t && t - ts <= 30 {
            return Ok(s);
        }
        // Keep the two points closest to t.
        if (ts - t).abs() < (t0 - t).abs().max((t1 - t).abs()) {
            if (t0 - t).abs() > (t1 - t).abs() {
                (s0, t0) = (s, ts);
            } else {
                (s1, t1) = (s, ts);
            }
            if s0 > s1 {
                std::mem::swap(&mut s0, &mut s1);
                std::mem::swap(&mut t0, &mut t1);
            }
        } else {
            bail!("slot of time {t}: no progress");
        }
    }
    bail!("slot of time {t} not found")
}

/// `history2 order-fetch --hours A..B --out DIR [--fetchers N] [--margin S]`:
/// chain summaries of the hours `A..=B` of block time (plus `--margin`
/// seconds each side, 120 by default), for `order-ingest` on the machine
/// that has the rows. Resumable: a complete hour already in `DIR` is not
/// fetched again, and a run restarts at the slot after the last one kept.
pub fn order_fetch(a: &Args) -> Result<()> {
    let out = Path::new(a.opt("--out").context("--out DIR")?);
    fs::create_dir_all(out)?;
    if let Some((x, y)) = a.opt("--slots").and_then(|s| s.split_once("..")) {
        // Measurement: a bare slot range, nothing written.
        let mut p = sqd::Parallel::new(
            a.opt("--portal").unwrap_or(sqd::DEFAULT_URL),
            a.num("--fetchers", 3)?,
        )?;
        let t0 = std::time::Instant::now();
        p.blocks(x.parse()?, y.parse()?, &mut |_| Ok(()))?;
        println!(
            "{}",
            json!({"seconds": t0.elapsed().as_secs_f64(), "fetch": p.stats(),
            "per_fetcher_seconds": p.portals.iter().map(|q| q.stats.seconds).collect::<Vec<_>>()})
        );
        return Ok(());
    }
    let (h0, h1) = a
        .opt("--hours")
        .and_then(|s| s.split_once(".."))
        .context("--hours A..B")?;
    let (h0, h1) = (hour_id(h0)?, hour_id(h1)?);
    ensure!(h0 <= h1, "empty hour range");
    let margin: i64 = a.num("--margin", 120)?;
    let mut p = sqd::Parallel::new(
        a.opt("--portal").unwrap_or(sqd::DEFAULT_URL),
        a.num("--fetchers", 3)?,
    )?;
    let have: BTreeMap<String, sqd_summary::Manifest> = sqd_summary::manifests(out)?
        .into_iter()
        .map(|m| (m.name.clone(), m))
        .collect();
    let name = |h: i64| hour_name(h * HOUR_MS);
    let t0 = std::time::Instant::now();
    let mut h = h0;
    while h <= h1 {
        if have.contains_key(&name(h)) {
            h += 1;
            continue;
        }
        let mut z = h;
        while z < h1 && !have.contains_key(&name(z + 1)) {
            z += 1;
        }
        let from = match have.get(&name(h - 1)) {
            Some(m) => m.last_slot + 1,
            None => slot_near(&mut p, h * 3600 - margin)?,
        };
        let to = match have.get(&name(z + 1)) {
            Some(m) => m.first_slot - 1,
            None => slot_near(&mut p, (z + 1) * 3600 + margin)?,
        };
        eprintln!("order-fetch: {}..{} slots {from}..={to}", name(h), name(z));
        let mut bucket: Vec<ChainBlock> = Vec::new();
        // `from` and `to` lie outside the hours `h..=z` (margins, or the
        // neighbouring files): the buckets of these hours are complete; the
        // margins are kept under a name of their own.
        let flush = |bucket: &mut Vec<ChainBlock>| -> Result<()> {
            if bucket.is_empty() {
                return Ok(());
            }
            let bh = bucket[0].time.div_euclid(3600);
            let n = if (h..=z).contains(&bh) {
                name(bh)
            } else {
                format!("{}.{}", name(bh), bucket[0].slot)
            };
            let m = sqd_summary::write(out, &n, bucket)?;
            println!(
                "{}",
                json!({"hour": n, "blocks": m.blocks, "bytes": m.bytes,
                "seconds": t0.elapsed().as_secs_f64()})
            );
            bucket.clear();
            Ok(())
        };
        p.blocks(from, to, &mut |b| {
            if bucket
                .last()
                .is_some_and(|l| l.time.div_euclid(3600) != b.time.div_euclid(3600))
            {
                flush(&mut bucket)?;
            }
            bucket.push(b);
            Ok(())
        })?;
        flush(&mut bucket)?;
        eprintln!("{}", serde_json::to_string(&p.stats())?);
        h = z + 1;
    }
    println!(
        "{}",
        json!({"seconds": t0.elapsed().as_secs_f64(), "fetch": p.stats()})
    );
    Ok(())
}

/// `history2 order-ingest OUT --in DIR [--hours NAMES] [--force]`: the order
/// of the stored hours whose row slots the summaries of `DIR` cover whole
/// (checked: SHA-256 of each file, every block linked to the previous one,
/// files linked to each other). Same install as `order-hours` (revision tied
/// to the rows: an hour changed meanwhile is skipped, never mis-ordered);
/// an hour already ordered for its current rows is left as is.
pub fn order_ingest(dir: &Path, a: &Args) -> Result<()> {
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open({
            fs::create_dir_all(dir.join("live"))?;
            dir.join(ORDER_LOCK)
        })?;
    ensure!(lock.try_lock().is_ok(), "another order-hours is running");
    let force = a.0.iter().any(|x| x == "--force");
    let src_dir = Path::new(a.opt("--in").context("--in DIR")?);
    let only: Option<Vec<i64>> = a
        .opt("--hours")
        .map(|s| s.split(',').map(hour_id).collect::<Result<_>>())
        .transpose()?;
    let mut src = sqd_summary::SummaryBlocks::open(src_dir)?;
    let store = Store::open(dir)?;
    let mut hours: Vec<i64> = store.hours.keys().copied().collect();
    hours.sort_unstable();
    drop(store);
    let (mut done, mut skipped, mut failed) = (0, 0, 0);
    for h in hours {
        if only.as_ref().is_some_and(|o| !o.contains(&h)) {
            continue;
        }
        let store = Store::open(dir)?;
        let Some(row) = token_history::thp2::hour_row(&store.db, h)? else {
            continue;
        };
        if !force && hour::has_current_order(dir, &row) {
            continue;
        }
        drop(store);
        match hour::order_hour(dir, h, &mut src) {
            Ok(Some(r)) => {
                done += 1;
                println!("{}", serde_json::to_string(&r)?);
            }
            Ok(None) => skipped += 1,
            // Only hours the summaries cover whole: else left to order-hours.
            Err(e) if format!("{e:#}").contains("summaries do not cover") => skipped += 1,
            Err(e) => {
                failed += 1;
                eprintln!("order-ingest: {}: {e:#}", hour_name(h * HOUR_MS));
            }
        }
    }
    println!(
        "{}",
        json!({"ordered_hours": done, "not_covered": skipped, "failed": failed,
        "files_read": src.files_read})
    );
    ensure!(failed == 0, "{failed} hours failed");
    Ok(())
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
