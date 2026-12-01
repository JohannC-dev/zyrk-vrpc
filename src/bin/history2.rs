//! THP2 history: token-clustered blocks, signature sidecar, global token/wallet
//! indexes and exact minute aggregates, rebuilt from a verified THP1 dataset.
//! Provider order only; no chain order or finality is inferred.
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OpenFlags, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::{self, File},
    io::{BufRead, BufReader, BufWriter, Read, Write},
    os::unix::fs::FileExt,
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Instant,
};
use token_history::{
    history::*,
    packed, packed2,
    thp2::{
        HOURS_INSERT, SCHEMA, Store, TokenCol, TokenLayout, content_revision, delete_token_rows,
        hour_id, hour_name, in_read_tx, migrate_index, parse_entries, put_token_row,
    },
    wallet_file,
};

#[path = "history2/archives.rs"]
mod live_archives;

#[path = "history2/writer.rs"]
mod live_writer;

#[path = "history2/maintenance.rs"]
mod maintenance;

#[path = "history2/order.rs"]
mod order;

#[path = "history2/chain_backfill.rs"]
mod chain_backfill;

#[path = "history2/chain_repair.rs"]
mod chain_repair;

#[path = "history2/live_keep.rs"]
mod live_keep;

#[path = "history2/rebuild.rs"]
mod rebuild;

const FRAME_LIMIT: u64 = 256 << 20;
const BUCKETS: usize = 32;
/// Rows of one mint per block at most: a wallet's row in a big token costs the
/// decoding of its block (measured in docs/WALLET_READ_COST.md, P3).
const MAX_BLOCK_ROWS: usize = 2048;

#[derive(Clone)]
struct Opts {
    block_rows: usize,
    max_block_rows: usize,
    level: i32,
    sig_bytes: usize,
    workers: usize,
    hours: usize,
}

#[derive(Clone)]
struct BlockMeta {
    offset: u64,
    length: u64,
    rows: u32,
    row_start: u32,
}

#[derive(Default)]
struct HourResult {
    name: String,
    /// SHA-256 (hex) of the chain patch sealed with the hour, if any
    /// (`chain-backfill`): its repair request is answered by this seal.
    chain_patch: Option<String>,
    rows: u64,
    blocks: Vec<BlockMeta>,
    mints: Vec<MintBlocks>,
    /// `wallets.t2` written next to the blocks, and the time it took.
    wallet_file: wallet_file::Written,
    /// Bytes of `tokens.t2` (token names), 0 when the rows had none.
    names_bytes: u64,
    /// Bytes of `tx.t2` (transaction ids), 0 when no row had a signature.
    tx_bytes: u64,
    wallet_file_seconds: f64,
    curves: HashMap<String, Curves>,
    unattributed: Unattributed,
    data_bytes: u64,
    sig_bytes: u64,
    receipt: String,
    reduced_bytes: u64,
    /// Row stats of the hour (`hours.ts_min`, `ts_max`, `norm_skips`),
    /// computed in pass 1 from the rows as stored.
    stats: token_history::hour_bounds::HourStats,
    /// `hours.content_hash`: the rows as stored, in stored order.
    content_hash: [u8; 32],
}

/// A mint and its blocks of the hour `(block, first row, rows)`.
type MintBlocks = (String, Vec<(u32, u32, u32)>);
/// THP1 frames `(offset, length, rows)` and the data file.
type Thp1Frames = (Vec<(u64, u64, usize)>, File);

fn read_thp1_frames(dir: &Path) -> Result<Thp1Frames> {
    let db =
        Connection::open_with_flags(dir.join("index.sqlite"), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let mut st = db.prepare("SELECT offset,length,rows FROM frames ORDER BY id")?;
    let frames = st
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<_, _>>()?;
    Ok((frames, File::open(dir.join("events.thp.zst"))?))
}
fn thp1_frame(file: &File, (offset, length, rows): (u64, u64, usize)) -> Result<Vec<Value>> {
    ensure!(length <= FRAME_LIMIT, "frame length limit");
    let mut c = vec![0; length as usize];
    file.read_exact_at(&mut c, offset)?;
    let mut d = zstd::stream::read::Decoder::new(c.as_slice())?;
    d.window_log_max(27)?;
    let mut bytes = Vec::new();
    d.take(FRAME_LIMIT + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 <= FRAME_LIMIT, "frame decode limit");
    let v = packed::decode(&bytes)?;
    ensure!(v.len() == rows, "frame row count mismatch");
    Ok(v)
}
fn row_hash(row: &Value) -> Result<(u64, [u8; 32])> {
    let line = line_of(row).unwrap_or(u64::MAX);
    Ok((line, Sha256::digest(serde_json::to_vec(row)?).into()))
}
fn bucket(mint: &str) -> usize {
    (Sha256::digest(mint.as_bytes())[0] as usize) % BUCKETS
}

/// Address dictionary (key -> id, id -> key). Ids are offsets in `addrs.bin`:
/// 32-byte keys live once, in `flat` (same layout as the file), and `table`
/// holds only the ids of the live ones (about 37 B per address in all, against
/// some 300 B with a map of owned keys plus a list of them). Other keys (not
/// addresses, rare) sit in `long` with zeros in `flat`, as in the file. A
/// removed key keeps its bytes (ids are offsets); seen again, it gets a new id.
#[derive(Default)]
pub(crate) struct AddrDict {
    flat: Vec<u8>,
    table: hashbrown::HashTable<u32>,
    long: HashMap<Vec<u8>, u32>,
    long_ids: HashMap<u32, Vec<u8>>,
    hasher: std::hash::RandomState,
}
impl AddrDict {
    fn hash(&self, key: &[u8]) -> u64 {
        use std::hash::BuildHasher;
        self.hasher.hash_one(key)
    }
    fn slot(&self, id: u32) -> &[u8] {
        &self.flat[id as usize * 32..id as usize * 32 + 32]
    }
    fn len(&self) -> usize {
        self.flat.len() / 32
    }
    fn get_id(&self, key: &[u8]) -> Option<u32> {
        if key.len() != 32 {
            return self.long.get(key).copied();
        }
        let flat = &self.flat;
        self.table
            .find(self.hash(key), |&id| {
                &flat[id as usize * 32..id as usize * 32 + 32] == key
            })
            .copied()
    }
    /// Records `key` at `id` (the key must not be live already).
    fn insert_at(&mut self, key: &[u8], id: u32) {
        if key.len() != 32 {
            self.long.insert(key.to_vec(), id);
            self.long_ids.insert(id, key.to_vec());
            return;
        }
        let h = self.hash(key);
        let (flat, hasher) = (&self.flat, &self.hasher);
        self.table.insert_unique(h, id, |&i| {
            use std::hash::BuildHasher;
            hasher.hash_one(&flat[i as usize * 32..i as usize * 32 + 32])
        });
    }
    fn id_or_insert(&mut self, key: &[u8]) -> u32 {
        if let Some(id) = self.get_id(key) {
            return id;
        }
        let id = self.len() as u32;
        self.flat
            .extend_from_slice(if key.len() == 32 { key } else { &[0u8; 32] });
        self.insert_at(key, id);
        id
    }
    fn remove(&mut self, key: &[u8]) {
        if key.len() != 32 {
            if let Some(id) = self.long.remove(key) {
                self.long_ids.remove(&id);
            }
            return;
        }
        let flat = &self.flat;
        if let Ok(e) = self.table.find_entry(self.hash(key), |&id| {
            &flat[id as usize * 32..id as usize * 32 + 32] == key
        }) {
            e.remove();
        }
    }
    /// The key of `id` (also of a removed key), if `id` exists.
    fn key(&self, id: u32) -> Option<&[u8]> {
        if id as usize >= self.len() {
            return None;
        }
        Some(
            self.long_ids
                .get(&id)
                .map_or(self.slot(id), |k| k.as_slice()),
        )
    }
    /// Live `(key, id)` pairs, in no order.
    fn entries(&self) -> impl Iterator<Item = (&[u8], u32)> {
        self.table
            .iter()
            .map(|&id| (self.slot(id), id))
            .chain(self.long.iter().map(|(k, &id)| (k.as_slice(), id)))
    }
    /// `addrs.bin` bytes from id `from` on.
    fn flat_from(&self, from: usize) -> &[u8] {
        &self.flat[from * 32..]
    }
}

type Dict = Mutex<AddrDict>;
fn dict_id(d: &Dict, key: Vec<u8>) -> u32 {
    d.lock().unwrap().id_or_insert(&key)
}

fn build_hour(src: &Path, out: &Path, name: &str, o: &Opts, dict: &Dict) -> Result<HourResult> {
    let sdir = src.join("hours").join(name);
    let receipt = fs::read_to_string(sdir.join("receipt.json"))?;
    let report: Value = serde_json::from_str(&fs::read_to_string(sdir.join("report.json"))?)?;
    let expected = report["rows"].as_u64().context("source rows")?;
    let (frames, file) = read_thp1_frames(&sdir)?;
    seal_hour(out, name, receipt, Some(expected), o, dict, &mut |emit| {
        for &f in &frames {
            for row in thp1_frame(&file, f)? {
                emit(row)?;
            }
        }
        Ok(())
    })
}

/// Provider line of a row: `_archiveLine` (archive import) or `_liveLine` (WS).
pub fn line_of(row: &Value) -> Option<u64> {
    row.get("_archiveLine")
        .or_else(|| row.get("_liveLine"))
        .and_then(Value::as_u64)
}

type Feed<'a> = dyn FnMut(&mut dyn FnMut(Value) -> Result<()>) -> Result<()> + 'a;

/// Writes one THP2 hour (blocks, signatures, `wallets.t2`) from any row source
/// and returns what the index needs. Bounded memory: rows are spilled into
/// hash buckets, and the wallet file's rows into their own spill.
fn seal_hour(
    out: &Path,
    name: &str,
    receipt: String,
    expected: Option<u64>,
    o: &Opts,
    dict: &Dict,
    feed: &mut Feed,
) -> Result<HourResult> {
    hour_id(name)?;
    let hdir = out.join("hours").join(name);
    let tmp = out.join("tmp").join(name);
    // A partial hour from an interrupted seal is rewritten from its source.
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&hdir)?;
    // The order of the rows being replaced (`history2 order-hours` computes
    // the new one once the hour is committed).
    token_history::order::remove_order(out, name);
    fs::remove_file(hdir.join(token_history::tx::TX_FILE)).ok();
    // The pre-decoded columns of the rows being replaced (`thp2-derived`
    // writes the new ones; readers refuse these anyway: another content hash).
    token_history::thp2::remove_derived(out, name);
    // The transfers and burns of the rows being replaced (the caller writes
    // the new transfers once sealed).
    token_history::thp2::remove_hour_sidecars(out, name);
    fs::create_dir_all(&tmp)?;
    // Pass 1: spill compact JSON lines into hash buckets (zstd level 1).
    let mut spills = (0..BUCKETS)
        .map(|i| -> Result<_> {
            Ok(zstd::stream::write::Encoder::new(
                File::create(tmp.join(format!("{i}.zst")))?,
                1,
            )?)
        })
        .collect::<Result<Vec<_>>>()?;
    let mut source_hashes = Vec::with_capacity(expected.unwrap_or(0) as usize);
    let mut names = token_history::token_meta::Builder::default();
    let mut stats = token_history::hour_bounds::Acc::default();
    feed(&mut |mut row| {
        ensure!(
            row.is_object() && line_of(&row).is_some(),
            "row without provider line"
        );
        // Token names go to `tokens.t2`, never into the blocks.
        let line = line_of(&row).unwrap_or_default();
        names.take(&mut row, line);
        // The row as readers will decode it: its hash is checked against
        // the blocks written below (same multiset), and its stats are the
        // hour's.
        let stored = as_stored(&row, o.sig_bytes)?;
        stats.add(&stored);
        source_hashes.push(row_hash(&stored)?);
        let w = &mut spills[bucket(mint_key(&row))];
        serde_json::to_writer(&mut *w, &row)?;
        w.write_all(b"\n")?;
        Ok(())
    })?;
    for s in spills {
        s.finish()?.sync_all()?;
    }
    if let Some(e) = expected {
        ensure!(source_hashes.len() as u64 == e, "source row count");
    }
    let expected = source_hashes.len() as u64;
    // Pass 2: per bucket, sort by (mint, provider line), cut blocks, verify, write.
    let mut data = BufWriter::new(File::create(hdir.join("blocks.t2"))?);
    let mut sigs = BufWriter::new(File::create(hdir.join("sigs.bin"))?);
    let mut r = HourResult {
        name: name.to_owned(),
        receipt,
        stats: stats.finish(),
        ..Default::default()
    };
    let mut out_hashes = Vec::with_capacity(expected as usize);
    let mut content = token_history::thp2::ContentHash::default();
    let mut roles = Vec::new();
    let mut wallets = wallet_file::Builder::new(&tmp.join("wallets.spill"), hour_id(name)?)?;
    let mut wallet_id = |w: &str| Ok(dict_id(dict, address_key(w)));
    // Transactions by signature, row number = position in the blocks.
    let mut tx_keys = Vec::with_capacity(expected as usize);
    for i in 0..BUCKETS {
        let path = tmp.join(format!("{i}.zst"));
        let mut rows = Vec::new();
        for line in BufReader::new(zstd::stream::read::Decoder::new(File::open(&path)?)?).lines() {
            rows.push(serde_json::from_str::<Value>(&line?)?);
        }
        fs::remove_file(&path)?;
        rows.sort_by(|a, b| (mint_key(a), line_of(a)).cmp(&(mint_key(b), line_of(b))));
        // Group rows of one mint; a block holds whole small mints or a slice of a big one.
        let mut groups: Vec<(usize, usize)> = Vec::new();
        let mut s = 0;
        for j in 1..=rows.len() {
            if j == rows.len() || mint_key(&rows[j]) != mint_key(&rows[s]) {
                groups.push((s, j));
                s = j;
            }
        }
        let mut pending: Vec<(usize, usize)> = Vec::new();
        let mut pending_rows = 0;
        let mut cuts: Vec<Vec<(usize, usize)>> = Vec::new();
        for (a, b) in groups {
            let mut a = a;
            while b - a > o.max_block_rows {
                if !pending.is_empty() {
                    cuts.push(std::mem::take(&mut pending));
                    pending_rows = 0;
                }
                cuts.push(vec![(a, a + o.max_block_rows)]);
                a += o.max_block_rows;
            }
            if pending_rows + (b - a) > o.block_rows && !pending.is_empty() {
                cuts.push(std::mem::take(&mut pending));
                pending_rows = 0;
            }
            pending.push((a, b));
            pending_rows += b - a;
        }
        if !pending.is_empty() {
            cuts.push(pending);
        }
        let mut rows: Vec<Option<Value>> = rows.into_iter().map(Some).collect();
        for parts in cuts {
            let block = r.blocks.len() as u32;
            let mut original = Vec::new();
            for &(a, b) in &parts {
                let mint = mint_key(rows[a].as_ref().unwrap()).to_owned();
                let start = original.len() as u32;
                for x in rows[a..b].iter_mut() {
                    original.push(x.take().unwrap());
                }
                match r.mints.last_mut() {
                    Some((m, v)) if *m == mint => v.push((block, start, (b - a) as u32)),
                    _ => r.mints.push((mint, vec![(block, start, (b - a) as u32)])),
                }
            }
            let mut reduced = Vec::with_capacity(original.len());
            let mut block_sigs = Vec::with_capacity(original.len() * SIG);
            for (pos, row) in original.iter().enumerate() {
                tx_keys.push(token_history::tx::TxKey::of(row));
                let (v, s) = reduce(row.clone())?;
                let t = Instant::now();
                wallets.add(block, pos as u32, row, &v, &mut wallet_id)?;
                r.wallet_file_seconds += t.elapsed().as_secs_f64();
                reduced.push(v);
                block_sigs.extend_from_slice(&s[..o.sig_bytes]);
                wallet_roles(row, &mut roles, &mut r.unattributed);
                let m = mint_key(row);
                if !m.is_empty() {
                    r.curves.entry(m.to_owned()).or_default().add_row(row);
                }
            }
            // Addresses inline (32 raw bytes): a cold read needs no addrs.bin lookup.
            let encoded = packed2::encode(&reduced)?;
            r.reduced_bytes += encoded.len() as u64;
            // One-shot frame: it records its size, so readers decode it without a window buffer.
            let compressed = zstd::bulk::compress(&encoded, o.level)?;
            // Verify the compressed frame restores every original row exactly.
            let back =
                packed2::decode_with(&zstd::stream::decode_all(compressed.as_slice())?, &|id| {
                    let g = dict.lock().unwrap();
                    let k = g.key(id).context("dictionary id")?;
                    ensure!(
                        !g.long_ids.contains_key(&id),
                        "dictionary id is not an address"
                    );
                    Ok(bs58::encode(k).into_string())
                })?;
            ensure!(back.len() == original.len(), "block row count");
            for (k, (b, orig)) in back.into_iter().zip(&original).enumerate() {
                let w = o.sig_bytes;
                let e = expand_stored(b, &block_sigs[k * w..(k + 1) * w])?;
                ensure!(
                    e == as_stored(orig, w)?,
                    "block roundtrip mismatch in {name}"
                );
                let h = row_hash(&e)?;
                content.row(&h.1);
                out_hashes.push(h);
            }
            data.write_all(&compressed)?;
            sigs.write_all(&block_sigs)?;
            r.blocks.push(BlockMeta {
                offset: r.data_bytes,
                length: compressed.len() as u64,
                rows: original.len() as u32,
                row_start: r.rows as u32,
            });
            r.data_bytes += compressed.len() as u64;
            r.sig_bytes += block_sigs.len() as u64;
            r.rows += original.len() as u64;
        }
    }
    data.into_inner()?.sync_all()?;
    sigs.into_inner()?.sync_all()?;
    let revision = content_revision(name, r.rows, r.blocks.len() as u64, &r.receipt);
    let t = Instant::now();
    r.wallet_file = wallets.finish(&hdir.join(wallet_file::NAME), &revision, wallet_file::LEVEL)?;
    r.wallet_file_seconds += t.elapsed().as_secs_f64();
    r.names_bytes = names.write(&hdir)?;
    let txs = token_history::tx::assign(&tx_keys);
    let tx_stats = token_history::tx::stats(&txs, tx_keys.iter().map(|k| k.line));
    drop(tx_keys);
    if tx_stats.unknown < tx_stats.rows {
        r.tx_bytes = token_history::tx::write_tx_file(
            &hdir,
            token_history::tx::tx_revision(name, r.rows, &r.receipt),
            &txs,
            &tx_stats,
        )?;
    }
    // The hour's directory and files survive a power loss before its index
    // row is committed.
    token_history::thp2::sync_dir(&hdir)?;
    token_history::thp2::sync_dir(&out.join("hours"))?;
    fs::remove_dir(&tmp)?;
    source_hashes.sort_unstable();
    r.content_hash = content.finish(r.rows);
    out_hashes.sort_unstable();
    ensure!(
        source_hashes == out_hashes,
        "row multiset differs from source in {name}"
    );
    Ok(r)
}

fn put_uint(out: &mut Vec<u8>, n: u64) {
    packed2::uint(out, n as u128)
}

fn build(src: &Path, out: &Path, o: Opts) -> Result<()> {
    let started = Instant::now();
    ensure!(
        (0..=SIG).contains(&o.sig_bytes),
        "--sig-bytes must be in 0..=64"
    );
    ensure!(!out.exists(), "output directory must be new");
    let mut names: Vec<String> = fs::read_dir(src.join("hours"))?
        .map(|e| Ok(e?.file_name().to_string_lossy().into_owned()))
        .collect::<Result<_>>()?;
    names.sort();
    names.truncate(o.hours);
    for n in &names {
        ensure!(
            src.join("hours").join(n).join("report.json").exists(),
            "incomplete source hour {n}"
        );
    }
    fs::create_dir_all(out)?;
    token_history::index_file::create(out, SCHEMA)?;
    let db = token_history::index_file::open_write(out)?;
    let next = AtomicUsize::new(0);
    let (tx, rx) = mpsc::channel::<(usize, Result<HourResult>)>();
    let names_ref = &names;
    let o_ref = &o;
    let errors = Mutex::new(Vec::<String>::new());
    let dict: Dict = Mutex::new(AddrDict::default());
    let dict_ref = &dict;
    let mut mint_set = std::collections::HashSet::new();
    let mut wallet_file_bytes = 0u64;
    let mut unattributed = Unattributed::default();
    let (mut rows, mut data_bytes, mut sig_bytes, mut reduced_bytes) = (0u64, 0u64, 0u64, 0u64);
    std::thread::scope(|scope| -> Result<()> {
        for _ in 0..o.workers {
            let tx = tx.clone();
            let next = &next;
            scope.spawn(move || {
                loop {
                    let i = next.fetch_add(1, Ordering::SeqCst);
                    if i >= names_ref.len() {
                        break;
                    }
                    let r = build_hour(src, out, &names_ref[i], o_ref, dict_ref);
                    let failed = r.is_err();
                    if tx.send((i, r)).is_err() || failed {
                        next.store(usize::MAX / 2, Ordering::SeqCst);
                        break;
                    }
                }
            });
        }
        drop(tx);
        let mut waiting = BTreeMap::new();
        let mut cur = 0usize;
        for (i, r) in rx {
            waiting.insert(i, r);
            while let Some(r) = waiting.remove(&cur) {
                cur += 1;
                let r = match r {
                    Ok(r) => r,
                    Err(e) => {
                        errors.lock().unwrap().push(format!("{e:#}"));
                        next.store(usize::MAX / 2, Ordering::SeqCst);
                        continue;
                    }
                };
                let hour = hour_id(&r.name)?;
                let d = hour.div_euclid(24);
                let hod = hour.rem_euclid(24) as u64;
                let t = db.unchecked_transaction()?;
                let (ts_min, ts_max, norm_skips) = r.stats.columns();
                t.execute(
                    HOURS_INSERT,
                    params![
                        hour,
                        r.name,
                        r.rows,
                        r.blocks.len(),
                        r.data_bytes,
                        r.sig_bytes,
                        r.receipt,
                        ts_min,
                        ts_max,
                        norm_skips,
                        r.content_hash.as_slice()
                    ],
                )?;
                {
                    let mut st = t.prepare("INSERT INTO blocks VALUES(?1,?2,?3,?4,?5,?6)")?;
                    for (id, b) in r.blocks.iter().enumerate() {
                        st.execute(params![hour, id, b.offset, b.length, b.rows, b.row_start])?;
                    }
                    for (mint, parts) in &r.mints {
                        let id = dict_id(&dict, address_key(mint));
                        mint_set.insert(id);
                        let mut e = Vec::new();
                        for (b, s, c) in parts {
                            for x in [hod, *b as u64, *s as u64, *c as u64] {
                                put_uint(&mut e, x);
                            }
                        }
                        let curves = r.curves.get(mint).cloned().unwrap_or_default();
                        put_token_row(
                            &t,
                            TokenLayout::Split,
                            (id, d, hod as i64),
                            &e,
                            &curves.encode()?,
                        )?;
                    }
                }
                t.commit()?;
                wallet_file_bytes += r.wallet_file.bytes;
                unattributed.ops_without_trader += r.unattributed.ops_without_trader;
                unattributed.create_initial_buy_without_breakdown +=
                    r.unattributed.create_initial_buy_without_breakdown;
                rows += r.rows;
                data_bytes += r.data_bytes;
                sig_bytes += r.sig_bytes;
                reduced_bytes += r.reduced_bytes;
                eprintln!(
                    "{} rows={} blocks={} data={} sigs={} t={:.0}s",
                    r.name,
                    r.rows,
                    r.blocks.len(),
                    r.data_bytes,
                    r.sig_bytes,
                    started.elapsed().as_secs_f64()
                );
            }
        }
        Ok(())
    })?;
    let errors = errors.into_inner().unwrap();
    let mint_count = mint_set.len();
    ensure!(errors.is_empty(), "build failed: {errors:?}");
    let t = db.unchecked_transaction()?;
    let dict = dict.into_inner().unwrap();
    {
        let mut v: Vec<_> = dict.entries().collect();
        v.sort_unstable();
        let mut st = t.prepare("INSERT INTO keys VALUES(?1,?2)")?;
        for (k, id) in v {
            st.execute(params![k, id])?;
        }
    }
    // addrs.bin: 32 bytes per id, direct offset. Frames only reference 32-byte
    // keys; a non-address key (e.g. empty mint) is written as zeros and never
    // decoded from a frame. Zeros are also the real System Program address.
    fs::write(out.join("addrs.bin"), dict.flat_from(0))?;
    File::open(out.join("addrs.bin"))?.sync_all()?;
    let report = json!({
        "format": "THP2", "source": src, "hours": names.len(), "rows": rows,
        "block_rows": o.block_rows, "max_block_rows": o.max_block_rows, "zstd_level": o.level, "sig_bytes_per_row": o.sig_bytes,
        "mints": mint_count, "dictionary_keys": dict.len(), "wallet_file_bytes": wallet_file_bytes,
        "ops_without_trader": unattributed.ops_without_trader,
        "create_initial_buy_without_breakdown": unattributed.create_initial_buy_without_breakdown,
        "data_bytes": data_bytes, "sig_bytes": sig_bytes, "reduced_before_zstd_bytes": reduced_bytes,
        "provider_order_only": true,
    });
    t.execute("INSERT INTO meta VALUES('report',?1)", [report.to_string()])?;
    t.commit()?;
    db.execute_batch("VACUUM")?;
    drop(db);
    fs::remove_dir(out.join("tmp")).ok();
    let index_bytes =
        fs::metadata(out.join("index.sqlite"))?.len() + dict.flat_from(0).len() as u64;
    let mut report = report;
    report["index_bytes"] = index_bytes.into();
    report["addrs_bin_bytes"] = dict.flat_from(0).len().into();
    report["total_bytes"] = (data_bytes + sig_bytes + wallet_file_bytes + index_bytes).into();
    report["elapsed_seconds"] = started.elapsed().as_secs_f64().into();
    fs::write(out.join("report.json"), serde_json::to_vec_pretty(&report)?)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

// ---------- reading ----------

struct Args(Vec<String>);
impl Args {
    fn opt(&self, k: &str) -> Option<&str> {
        self.0
            .iter()
            .position(|a| a == k)
            .and_then(|i| self.0.get(i + 1))
            .map(String::as_str)
    }
    fn num<T: std::str::FromStr>(&self, k: &str, d: T) -> Result<T>
    where
        T::Err: std::error::Error + Send + Sync + 'static,
    {
        Ok(match self.opt(k) {
            Some(v) => v.parse()?,
            None => d,
        })
    }
}
fn day_range(a: &Args) -> Result<(u64, u64, i64, i64)> {
    let since: u64 = a.num("--since-ms", 0)?;
    let until: u64 = a.num("--until-ms", u64::MAX)?;
    // Rows can sit in a provider hour file adjacent to their timestamp hour.
    let sd = (since / 3_600_000 / 24) as i64 - 1;
    let ud = (until / 3_600_000 / 24).min(i64::MAX as u64 / 2) as i64 + 1;
    Ok((since, until, sd, ud))
}
fn in_range(row: &Value, since: u64, until: u64) -> bool {
    row.get("timestamp")
        .and_then(Value::as_u64)
        .is_some_and(|t| t >= since && t < until)
}

fn token(dir: &Path, mint: &str, a: &Args) -> Result<()> {
    let t0 = Instant::now();
    let mut s = Store::open(dir)?;
    let (since, until, sd, ud) = day_range(a)?;
    let limit: usize = a.num("--limit", usize::MAX)?;
    let mut out = BufWriter::new(std::io::stdout().lock());
    let mut n = 0usize;
    if let Some(id) = s.id(mint)? {
        'outer: for (day, blob) in s.token_days(id, TokenCol::Blocks, sd, ud)? {
            let mut es = parse_entries(&blob, 4)?;
            es.sort_unstable();
            for e in es {
                let (hour, block, start, count) = (
                    day * 24 + e[0] as i64,
                    e[1] as u32,
                    e[2] as usize,
                    e[3] as usize,
                );
                let (_, rows) = s.block(hour, block)?;
                for row in &rows[start..start + count] {
                    ensure!(mint_key(row) == mint, "token index points to another mint");
                    if in_range(row, since, until) {
                        if n >= limit {
                            break 'outer;
                        }
                        serde_json::to_writer(&mut out, row)?;
                        out.write_all(b"\n")?;
                        n += 1;
                    }
                }
            }
        }
    }
    out.flush()?;
    eprintln!(
        "{}",
        json!({"rows": n, "blocks_read": s.blocks_read, "bytes_read": s.compressed_read, "seconds": t0.elapsed().as_secs_f64()})
    );
    Ok(())
}

fn curve(dir: &Path, mint: &str, a: &Args) -> Result<()> {
    let t0 = Instant::now();
    let s = Store::open(dir)?;
    let (since, until, sd, ud) = day_range(a)?;
    let bucket: u64 = a.num("--bucket-secs", 60)?;
    ensure!(
        bucket >= 60 && bucket.is_multiple_of(60) && bucket <= 86_400,
        "bucket must be a multiple of 60 s, at most one day"
    );
    let mut all = Curves::default();
    let mut bytes = 0usize;
    if let Some(id) = s.id(mint)? {
        for (_, blob) in s.token_days(id, TokenCol::Curves, sd, ud)? {
            bytes += blob.len();
            all.merge(Curves::decode(&blob)?);
        }
    }
    let per = (bucket / 60) as u32;
    let mut series = Vec::new();
    let mut total = 0;
    for ((pool, quote), s) in &all.series {
        let mut agg: BTreeMap<u32, Candle> = BTreeMap::new();
        for (m, c) in &s.minutes {
            let ms = *m as u64 * 60_000;
            if ms < since || ms >= until {
                continue;
            }
            let k = m / per * per;
            match agg.get_mut(&k) {
                None => {
                    agg.insert(k, c.clone());
                }
                Some(x) => merge_candle(x, c.clone()),
            }
        }
        total += agg.len();
        let candles: Vec<Value> = agg
            .iter()
            .map(|(m, c)| {
                let f = |x: f64| if x.is_nan() { Value::Null } else { json!(x) };
                json!({"t": *m as u64 * 60, "open": f(c.open), "high": f(c.high), "low": f(c.low), "close": f(c.close),
                    "buys": c.buys, "sells": c.sells,
                    "buyQuote": dec_text(c.buy_quote, AGG_SCALE), "sellQuote": dec_text(c.sell_quote, AGG_SCALE),
                    "buyToken": dec_text(c.buy_token, AGG_SCALE), "sellToken": dec_text(c.sell_token, AGG_SCALE)})
            })
            .collect();
        series.push(json!({"pool": pool, "quoteMint": quote, "candles": candles}));
    }
    let out = json!({"mint": mint, "bucket_secs": bucket, "series": series,
        "skipped_ops": all.skipped_ops,
        "note": "provider order and timestamps; ratio prices quote/token per operation, indicative"});
    println!("{out}");
    eprintln!(
        "{}",
        json!({"candles": total, "index_bytes_read": bytes, "seconds": t0.elapsed().as_secs_f64()})
    );
    Ok(())
}

/// Independent check: every source row restored exactly, token index covers
/// every row exactly once, curves and `wallets.t2` recomputed from blocks.
/// Drops full signatures of hours that ended more than `--keep-hours` ago
/// (default 2). The index is updated first, then the sidecar is removed, so a
/// reader never points at a missing file. Event identity does not depend on it.
fn drop_sigs(dir: &Path, a: &Args) -> Result<()> {
    ensure!(dir.join("report.json").exists(), "incomplete THP2 store");
    let keep: i64 = a.num("--keep-hours", 2)?;
    let now_ms: i64 = a.num(
        "--now-ms",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis() as i64,
    )?;
    let db = token_history::index_file::open_write(dir)?;
    let old: Vec<(i64, String, u64)> = db
        .prepare("SELECT hour,name,sig_bytes FROM hours WHERE sig_bytes>0 AND (hour+1)*3600000 <= ?1 ORDER BY hour")?
        .query_map([now_ms - keep * 3_600_000], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<_, _>>()?;
    let mut freed = 0u64;
    for (hour, name, bytes) in &old {
        db.execute("UPDATE hours SET sig_bytes=0 WHERE hour=?1", [hour])?;
        let p = dir.join("hours").join(name).join("sigs.bin");
        if p.exists() {
            fs::remove_file(&p)?;
        }
        freed += bytes;
    }
    println!(
        "{}",
        json!({"hours_dropped": old.len(), "bytes_freed": freed, "keep_hours": keep})
    );
    Ok(())
}

/// Most active mints (indexed rows) and wallets (rows traded), to pick test cases.
fn top(dir: &Path, a: &Args) -> Result<()> {
    let s = Store::open(dir)?;
    let limit: usize = a.num("--limit", 10)?;
    let addr = |id: u32| -> Result<String> {
        let mut k = [0u8; 32];
        s.addrs.read_exact_at(&mut k, id as u64 * 32)?;
        Ok(if k == [0u8; 32] {
            format!("<key {id}>")
        } else {
            bs58::encode(k).into_string()
        })
    };
    let mut mints: HashMap<u32, u64> = HashMap::new();
    in_read_tx(&s.db, || {
        for row in
            s.db.prepare(&format!(
                "SELECT mint,blocks FROM {}",
                TokenLayout::of(&s.db)?.blocks()
            ))?
            .query_map([], |r| Ok((r.get::<_, u32>(0)?, r.get::<_, Vec<u8>>(1)?)))?
        {
            let (m, b) = row?;
            *mints.entry(m).or_default() += parse_entries(&b, 4)?.iter().map(|e| e[3]).sum::<u64>();
        }
        Ok(())
    })?;
    // Rows traded per wallet, from the wallet files of the stored hours.
    let mut buys: HashMap<u32, u64> = HashMap::new();
    let mut hours: Vec<i64> = s.hours.keys().copied().collect();
    hours.sort_unstable();
    for h in hours {
        let Some(files) = s.hour_files(h)? else {
            continue;
        };
        if let Some(wf) = wallet_file::current(&files, dir)? {
            for (w, p) in wf.all()? {
                *buys.entry(w).or_default() += p.entries.len() as u64;
            }
        }
    }
    let pick = |m: HashMap<u32, u64>| -> Result<Vec<Value>> {
        let mut v: Vec<_> = m.into_iter().filter(|x| x.1 > 0).collect();
        v.sort_unstable_by_key(|x| (std::cmp::Reverse(x.1), x.0));
        let n = v.len();
        // top entries, then the median and a single-entry case for small examples
        let mut idx: Vec<usize> = (0..limit.min(n)).collect();
        idx.extend([n / 2, n.saturating_sub(1)]);
        idx.into_iter()
            .filter(|i| *i < n)
            .map(|i| Ok(json!({"rank": i, "key": addr(v[i].0)?, "count": v[i].1})))
            .collect()
    };
    println!(
        "{}",
        json!({"mints_by_rows": pick(mints)?, "wallets_by_rows": pick(buys)?})
    );
    Ok(())
}

fn verify(dir: &Path, src: Option<&Path>) -> Result<()> {
    let t0 = Instant::now();
    let mut s = Store::open(dir)?;
    let hours: Vec<(i64, String, u64, u32)> =
        s.db.prepare("SELECT hour,name,rows,blocks FROM hours ORDER BY hour")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<Result<_, _>>()?;
    let mints: HashMap<u32, Vec<u8>> =
        s.db.prepare("SELECT id,addr FROM keys")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?;
    let mut total = 0u64;
    let mut ops_total = 0u64;
    let mut days: BTreeMap<i64, Vec<(i64, String, u64, u32)>> = BTreeMap::new();
    for h in hours {
        days.entry(h.0.div_euclid(24)).or_default().push(h);
    }
    for (day, hs) in days {
        let mut expect_curves: HashMap<u32, Curves> = HashMap::new();
        // token index -> rows covered exactly once and pointing at the right mint
        let tok: Vec<(u32, Vec<u8>)> = in_read_tx(&s.db, || {
            Ok(s.db
                .prepare(&format!(
                    "SELECT mint,blocks FROM {} WHERE day=?1",
                    TokenLayout::of(&s.db)?.blocks()
                ))?
                .query_map([day], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<_, _>>()?)
        })?;
        for (hour, name, rows, nblocks) in &hs {
            let mut cov = vec![0u8; *rows as usize];
            let mut out_hashes = Vec::with_capacity(*rows as usize);
            for b in 0..*nblocks {
                let block = s.block(*hour, b)?.1.to_vec();
                for row in &block {
                    out_hashes.push(row_hash(row)?);
                    ops_total += row
                        .get("breakdown")
                        .and_then(Value::as_array)
                        .map_or(0, |v| v.len() as u64);
                }
            }
            ensure!(
                wallet_file::matches_blocks(&s, *hour)?,
                "wallets.t2 differs from the blocks of {name}"
            );
            // Source rows (THP1) vs restored rows, as multisets of (line, sha256).
            // Without a source dataset, the row count is checked against the
            // source report kept with the hour (rows were compared at build time).
            out_hashes.sort_unstable();
            if let Some(src) = src {
                let sdir = src.join("hours").join(name);
                let (frames, file) = read_thp1_frames(&sdir)?;
                let mut src_hashes = Vec::with_capacity(*rows as usize);
                for f in frames {
                    for row in thp1_frame(&file, f)? {
                        src_hashes.push(row_hash(&as_stored(&row, s.widths[hour])?)?);
                    }
                }
                src_hashes.sort_unstable();
                ensure!(
                    src_hashes == out_hashes,
                    "rows differ from source in {name}"
                );
            } else {
                let p = dir.join("hours").join(name).join("source-report.json");
                let rep: Value = serde_json::from_slice(&fs::read(&p)?)?;
                ensure!(
                    rep["rows"].as_u64() == Some(out_hashes.len() as u64),
                    "row count differs from source report in {name}"
                );
            }
            ensure!(
                out_hashes.windows(2).all(|w| w[0].0 != w[1].0),
                "duplicate _archiveLine in {name}: event identity not unique"
            );
            total += *rows;
            // Token coverage for this hour.
            for (mid, blob) in &tok {
                let addr = &mints[mid];
                for e in parse_entries(blob, 4)? {
                    if day * 24 + e[0] as i64 != *hour {
                        continue;
                    }
                    let (bs, rs) = {
                        let (st, r) = s.block(*hour, e[1] as u32)?;
                        (st, r.to_vec())
                    };
                    for k in e[2]..e[2] + e[3] {
                        let row = &rs[k as usize];
                        ensure!(
                            &address_key(mint_key(row)) == addr,
                            "token index mint mismatch"
                        );
                        let g = (bs as u64 + k) as usize;
                        ensure!(cov[g] == 0, "row indexed twice");
                        cov[g] = 1;
                        if !mint_key(row).is_empty() {
                            expect_curves.entry(*mid).or_default().add_row(row);
                        }
                    }
                }
            }
            ensure!(
                cov.iter().all(|c| *c == 1),
                "row missing from token index in {name}"
            );
            eprintln!(
                "verified {name} rows={rows} t={:.0}s",
                t0.elapsed().as_secs_f64()
            );
        }
        // A day's rows merged in hour order, as readers do.
        let mut got: BTreeMap<u32, Curves> = BTreeMap::new();
        let day_curves: Vec<(u32, Vec<u8>)> = in_read_tx(&s.db, || {
            Ok(s.db
                .prepare(&format!(
                    "SELECT mint,curves FROM {} WHERE day=?1 ORDER BY mint, hod",
                    TokenLayout::of(&s.db)?.rows()
                ))?
                .query_map([day], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<_, _>>()?)
        })?;
        for (mid, blob) in day_curves {
            got.entry(mid).or_default().merge(Curves::decode(&blob)?);
        }
        for (mid, c) in got {
            let e = expect_curves.remove(&mid).unwrap_or_default();
            ensure!(
                c.encode()? == e.encode()?,
                "curves differ for mint id {mid} day {day}"
            );
        }
        ensure!(
            expect_curves.values().all(|c| c.series.is_empty()),
            "missing curves"
        );
    }
    println!(
        "{}",
        json!({"verified_rows": total, "breakdown_ops": ops_total, "seconds": t0.elapsed().as_secs_f64()})
    );
    Ok(())
}

// ---------- incremental store (live) ----------

// Idempotent; applied on every open so pre-existing stores gain these too.
const LIVE_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS gaps(from_ms INTEGER NOT NULL, to_ms INTEGER NOT NULL, reason TEXT NOT NULL);";

/// Opens (or creates) a store for appending. Loads the address dictionary and
/// truncates `addrs.bin` to the committed keys (an interrupted append may have
/// written ids that no committed block references).
fn open_rw(dir: &Path) -> Result<(token_history::index_file::Writer, Dict, usize)> {
    let db = open_index(dir)?;
    let (dict, n) = load_dict(dir, &db)?;
    Ok((db, dict, n))
}

/// Busy timeout of the collector's index connection (60 s with the rollback
/// journal, when a commit waited for the longest reader). In WAL mode a
/// commit never waits for a reader, only for another writer's transaction:
/// the collector's background steps (a recompression's commit, the row
/// stats fill), `recurve-hours` (a day's token rows) or `split-token-rows`,
/// seconds at most; the seal and the archive publication retry a busy
/// commit, the other statements of a pass fail it (logged, next pass).
const INDEX_BUSY: std::time::Duration = std::time::Duration::from_secs(30);

/// Creates or upgrades the index, without loading the dictionary: the
/// collector only needs the schema (`gaps`). A new store's index is made in
/// WAL mode in `index/` ([`token_history::index_file`]); one of the old
/// layout (a plain file, rollback journal) is moved there by `live` at its
/// start ([`migrate_to_wal`]), before any other connection of the collector.
fn open_index(dir: &Path) -> Result<token_history::index_file::Writer> {
    use token_history::index_file;
    let fresh = fs::symlink_metadata(dir.join("index.sqlite")).is_err();
    fs::create_dir_all(dir.join("hours"))?;
    fs::create_dir_all(dir.join(index_file::DIR))?;
    if fresh {
        index_file::create(dir, SCHEMA)?;
    }
    let db = index_file::open_write(dir)?;
    db.busy_timeout(INDEX_BUSY)?;
    // A version 1 index starts its split here (one short transaction); the
    // materializer moves its rows between seals (`split_for`).
    migrate_index(&db)?;
    // Stores made before store ids get one (the per-day wallet indexes
    // record it).
    db.execute_batch(token_history::thp2::STORE_ID)?;
    // And a day index epoch (no index is trusted without one).
    db.execute_batch(token_history::wallet_day_index::EPOCH_INIT)?;
    db.execute_batch(LIVE_SCHEMA)?;
    // An hour's index rows fit in the cache: written to the WAL at commit.
    db.execute_batch("PRAGMA cache_size=-262144")?;
    if !dir.join("report.json").exists() {
        let r = json!({"format": "THP2", "sig_bytes_per_row": SIG, "provider_order_only": true,
            "note": "incremental store; sizes are those of the files on disk"});
        fs::write(dir.join("report.json"), serde_json::to_vec_pretty(&r)?)?;
    }
    Ok(db)
}

/// Moves an index of the old layout into `index/` in WAL mode
/// ([`token_history::index_file::migrate`]), at the collector's start:
/// `live`, `live/run.lock` held, before it opens the index or starts the
/// materializer. The copy and the new link are made under the store's
/// write lock held exclusive (`index/write.lock`): every connection that
/// writes the index (the collector's, `split-token-rows`,
/// `fill-hour-bounds`, `build-wallet-days`, `drop-sigs`, `recurve-hours`…)
/// holds it shared, so none writes the old file meanwhile (its writes
/// would be lost), and one opened during the move waits, then writes the
/// new file. Skipped, the store left as it is (read and written as before,
/// with a rollback journal), while such a connection is open, while
/// `upgrade-hours` or `recurve-hours` runs, or without room for the copy;
/// logged, tried again at the next start.
fn migrate_to_wal(dir: &Path) {
    use token_history::index_file;
    if index_file::is_split(dir) || !dir.join("index.sqlite").exists() {
        return;
    }
    let result = (|| -> Result<Option<Value>> {
        let Some(_lock) = maintenance::try_upgrade_lock(dir)? else {
            bail!(
                "{} is held: the index is moved at a later start",
                maintenance::UPGRADE_LOCK
            );
        };
        // A materializer of a previous run still exiting.
        let writer = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join("live/writer.lock"))?;
        writer.try_lock().map_err(|_| {
            anyhow::anyhow!("live/writer.lock is held: the index is moved at a later start")
        })?;
        let size = fs::metadata(dir.join("index.sqlite"))?.len();
        let free = maintenance::free_bytes(dir)?;
        ensure!(
            free >= size + size / 10 + (256 << 20),
            "not enough free space to copy the index: {free} bytes free, {size} bytes of index"
        );
        index_file::migrate(dir)
    })();
    match result {
        Ok(Some(v)) => eprintln!("{v}"),
        Ok(None) => {}
        Err(e) => eprintln!("{}", json!({"index_wal_migration_error": format!("{e:#}")})),
    }
}

fn load_dict(dir: &Path, db: &Connection) -> Result<(Dict, usize)> {
    // ids are offsets in addrs.bin. Ids of tokens pruned from the lookup
    // table leave holes; the committed length is the highest id + 1.
    let n: Option<u32> = db.query_row("SELECT max(id) FROM keys", [], |r| r.get(0))?;
    let n = n.map_or(0, |m| m as usize + 1);
    let mut d = AddrDict {
        flat: fs::read(dir.join("addrs.bin")).unwrap_or_default(),
        ..Default::default()
    };
    ensure!(
        d.flat.len() >= n * 32,
        "addrs.bin shorter than the dictionary"
    );
    d.flat.truncate(n * 32);
    d.flat.shrink_to_fit();
    let live: usize = db.query_row("SELECT count(*) FROM keys", [], |r| r.get(0))?;
    d.table.reserve(live, |_| 0);
    {
        let mut st = db.prepare("SELECT addr,id FROM keys")?;
        let mut q = st.query([])?;
        while let Some(r) = q.next()? {
            let (k, id): (Vec<u8>, u32) = (r.get(0)?, r.get(1)?);
            if k.len() == 32 {
                ensure!(
                    d.slot(id) == k.as_slice(),
                    "addrs.bin differs from keys at id {id}"
                );
            } else {
                d.flat[id as usize * 32..id as usize * 32 + 32].fill(0);
            }
            d.insert_at(&k, id);
        }
    }
    let list_len = d.len();
    let f = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("addrs.bin"))?;
    ensure!(
        f.metadata()?.len() >= n as u64 * 32,
        "addrs.bin shorter than the dictionary"
    );
    f.set_len(n as u64 * 32)?;
    f.sync_all()?;
    debug_assert_eq!(list_len, n);
    Ok((Mutex::new(d), n))
}

/// Adds one sealed hour to the store. Its files, `wallets.t2` included, are
/// already written. Short transactions only: the new dictionary keys (after
/// `addrs.bin`), the hour's token rows (one per mint, inserted, never a
/// day rewritten) by [`TOKEN_ROWS_PER_COMMIT`], then `hours` and `blocks`,
/// which publish the hour.
fn append_hour(
    dir: &Path,
    db: &Connection,
    dict: &Dict,
    persisted: &mut usize,
    r: &HourResult,
) -> Result<()> {
    let hour = hour_id(&r.name)?;
    let (day, hod) = (hour.div_euclid(24), hour.rem_euclid(24) as u64);
    let mut tokens = Vec::with_capacity(r.mints.len());
    for (mint, parts) in &r.mints {
        let mut e = Vec::new();
        for (b, s, c) in parts {
            for x in [hod, *b as u64, *s as u64, *c as u64] {
                put_uint(&mut e, x);
            }
        }
        let curves = r.curves.get(mint).cloned().unwrap_or_default().encode()?;
        tokens.push((dict_id(dict, address_key(mint)), e, curves));
    }
    tokens.sort_unstable_by_key(|x| x.0);
    let (fresh, flat): (Vec<Vec<u8>>, Vec<u8>) = {
        let g = dict.lock().unwrap();
        let keys = (*persisted..g.len())
            .map(|id| g.key(id as u32).unwrap().to_vec())
            .collect();
        (keys, g.flat_from(*persisted).to_vec())
    };
    if !fresh.is_empty() {
        use std::io::Seek;
        let mut f = fs::OpenOptions::new()
            .write(true)
            .open(dir.join("addrs.bin"))?;
        ensure!(
            f.metadata()?.len() == *persisted as u64 * 32,
            "addrs.bin out of sync"
        );
        f.seek(std::io::SeekFrom::End(0))?;
        let publish = (|| -> Result<()> {
            f.write_all(&flat)?;
            f.sync_all()?;
            let t = db.unchecked_transaction()?;
            {
                let mut st = t.prepare("INSERT INTO keys VALUES(?1,?2)")?;
                for (i, k) in fresh.iter().enumerate() {
                    st.execute(params![k, (*persisted + i) as u32])?;
                }
            }
            commit(t, "keys")?;
            Ok(())
        })();
        if let Err(error) = publish {
            // No committed key references these appended addresses. Keep the
            // in-memory dictionary so the same prepared hour can be retried.
            f.set_len(*persisted as u64 * 32)?;
            f.sync_all()?;
            return Err(error);
        }
        // Committed keys of an hour not yet published are harmless: readers
        // find no row of theirs until the hour is.
        *persisted += fresh.len();
    }
    // Token rows first, by short transactions: readers ignore them until the
    // hours row below publishes the hour. Rows left by an interrupted seal of
    // this hour go first.
    delete_token_hour(db, day, hod as i64)?;
    for chunk in tokens.chunks(TOKEN_ROWS_PER_COMMIT) {
        let t = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
        let layout = TokenLayout::of(&t)?;
        for (id, entries, curves) in chunk {
            put_token_row(&t, layout, (*id, day, hod as i64), entries, curves)?;
        }
        commit(t, "token rows")?;
    }
    // The hour's files are in place: a day index built before them no longer
    // describes this hour for certain (its revision may not change). One
    // `unlink` of a file that exists only for a complete day; when it fails,
    // every day index is made untrusted by this very commit (the store's
    // day index epoch), the error logged.
    let days = token_history::wallet_day_index::invalidate(dir, hour);
    let t = db.unchecked_transaction()?;
    days.commit_with(&t)?;
    // The hour's row stats in the row that publishes it.
    let (ts_min, ts_max, norm_skips) = r.stats.columns();
    t.execute(
        HOURS_INSERT,
        params![
            hour,
            r.name,
            r.rows,
            r.blocks.len(),
            r.data_bytes,
            r.sig_bytes,
            r.receipt,
            ts_min,
            ts_max,
            norm_skips,
            r.content_hash.as_slice()
        ],
    )?;
    {
        let mut st = t.prepare("INSERT INTO blocks VALUES(?1,?2,?3,?4,?5,?6)")?;
        for (id, b) in r.blocks.iter().enumerate() {
            st.execute(params![hour, id, b.offset, b.length, b.rows, b.row_start])?;
        }
    }
    commit(t, "hour")?;
    Ok(())
}

/// Commits, and with `THP2_DEBUG_COMMIT` logs how long it took (in WAL mode
/// no reader waits for it; a store of the old layout makes readers wait
/// that long).
fn commit(t: rusqlite::Transaction, what: &str) -> Result<()> {
    let t0 = Instant::now();
    t.commit()?;
    if std::env::var_os("THP2_DEBUG_COMMIT").is_some() {
        eprintln!(
            "{}",
            json!({"commit": what, "seconds": t0.elapsed().as_secs_f64()})
        );
    }
    Ok(())
}

/// Token rows a commit writes or deletes at most: one page each
/// (rows of a mint are clustered), so a commit stays short.
const TOKEN_ROWS_PER_COMMIT: usize = 500;

/// Deletes the token rows of one hour (`hod >= 0`), by short transactions.
/// Callers make the hour invisible first (no `hours` row).
fn delete_token_hour(db: &Connection, day: i64, hod: i64) -> Result<()> {
    while delete_token_rows(
        db,
        "day=?1 AND hod=?2",
        params![day, hod],
        TOKEN_ROWS_PER_COMMIT,
    )? > 0
    {}
    Ok(())
}

fn drop_old_sigs(
    dir: &Path,
    db: &Connection,
    keep_hours: i64,
    now_ms: i64,
) -> Result<(usize, u64)> {
    let old: Vec<(i64, String, u64)> = db
        .prepare("SELECT hour,name,sig_bytes FROM hours WHERE sig_bytes>0 AND (hour+1)*3600000 <= ?1 ORDER BY hour")?
        .query_map([now_ms - keep_hours * 3_600_000], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<_, _>>()?;
    let mut freed = 0;
    for (hour, name, bytes) in &old {
        db.execute("UPDATE hours SET sig_bytes=0 WHERE hour=?1", [hour])?;
        let p = dir.join("hours").join(name).join("sigs.bin");
        if p.exists() {
            fs::remove_file(&p)?;
        }
        freed += bytes;
    }
    Ok((old.len(), freed))
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}
/// Rows of a live journal: concatenated zstd frames of JSON lines. A frame cut
/// by a crash ends the journal (its rows are lost and covered by a gap).
fn read_journal(path: &Path, emit: &mut dyn FnMut(Value) -> Result<()>) -> Result<bool> {
    let mut d = zstd::stream::read::Decoder::new(File::open(path)?)?;
    let mut raw = Vec::new();
    let clean = d.read_to_end(&mut raw).is_ok();
    let mut lines = raw.split(|b| *b == b'\n').peekable();
    while let Some(l) = lines.next() {
        if l.is_empty() {
            continue;
        }
        match serde_json::from_slice::<Value>(l) {
            Ok(v) => emit(v)?,
            Err(_) if lines.peek().is_none() && !clean => break,
            Err(e) => bail!("corrupt journal line in {}: {e}", path.display()),
        }
    }
    Ok(clean)
}

const HOUR_MS: i64 = 3_600_000;
/// A live hour is sealed this long after its end (late events still arrive).
const GRACE_MS: i64 = 3 * 60_000;
/// The first live hour also takes the events of this window before the handoff
/// that the archive of the previous hour does not contain (file boundary jitter).
const HANDOFF_WINDOW_MS: i64 = 60_000;
/// Sealed live journals kept for the serving consumer before deletion.
/// The contract asks for 60 s after the seal; two hours covers a slow consumer.
const SEALED_KEEP_MS: i64 = 2 * HOUR_MS;
const ARCHIVE_ORIGIN: &str = "https://replay.pumpapi.io/";
/// Largest archive line decoded (one event: a few KB).
const ARCHIVE_LINE_LIMIT: usize = 16 << 20;
/// Largest archive hour the manifest may announce (~600 MB measured on
/// 9 November): a larger size is refused before any download.
const ARCHIVE_MAX_BYTES: u64 = 4 << 30;

/// Archive projection, identical to the THP1 import: every input line counts
/// for `_archiveLine` (1-based), supported pools (Pump.fun, PumpSwap, Meteora DBC / DAMM v2) are kept.
/// The old copies of `changeLiquidity` rows are dropped, as live
/// (`ops::liquidity_twin`; the archives had none on 2026-11-25).
fn project_archive(line_no: u64, row: Value) -> Result<Option<Value>> {
    Ok(project_archive_hops(line_no, row)?.map(|(r, _)| r))
}

/// [`project_archive`] with the row's router hops
/// (`token_history::router_hops`), for the hour's transfers.
fn project_archive_hops(
    line_no: u64,
    mut row: Value,
) -> Result<Option<(Value, Vec<token_history::transfers::TransferRow>)>> {
    if !token_history::pumpapi::accept_row(&row)
        || token_history::serve::ops::liquidity_twin(
            row.get("action").and_then(Value::as_str),
            row.get(token_history::serve::ops::SERVICE_MESSAGE)
                .is_some(),
        )
    {
        return Ok(None);
    }
    let o = row.as_object_mut().context("event object")?;
    ensure!(
        !o.contains_key("_archiveLine") && !o.contains_key("_namesTruncated"),
        "reserved provenance key"
    );
    let hops = token_history::pumpapi::project(o);
    o.insert("_archiveLine".into(), line_no.into());
    Ok(Some((row, hops)))
}

fn agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .timeout_global(Some(std::time::Duration::from_secs(1800)))
        .build()
        .into()
}

#[cfg(test)]
thread_local! {
    /// Tests: day manifests by prefix (`2026/11/21/`) instead of the
    /// provider (a missing day: 404; a string: that error).
    static TEST_MANIFESTS: std::cell::RefCell<Option<HashMap<String, Value>>> =
        const { std::cell::RefCell::new(None) };
}

/// Archive file (key, size) of one hour, from the day manifest; None if not
/// published yet.
fn archive_entry(hour: i64) -> Result<Option<(String, u64)>> {
    archive_entry_in(hour, &mut |prefix| {
        day_manifest(prefix, std::time::Duration::from_secs(1800))
    })
}

/// [`archive_entry`] with the day manifests of `manifest` (by prefix
/// `YYYY/MM/DD/`, None when not published).
fn archive_entry_in(
    hour: i64,
    manifest: &mut dyn FnMut(&str) -> Result<Option<Value>>,
) -> Result<Option<(String, u64)>> {
    let name = hour_name(hour * HOUR_MS);
    let (day, hh) = name.rsplit_once('-').unwrap();
    let prefix = format!("{}/", day.replace('-', "/"));
    let key = format!("{prefix}{hh}.jsonl.zst");
    match manifest(&prefix)? {
        None => Ok(None),
        Some(m) => manifest_entry(&m, &key),
    }
}

/// The day manifest of `prefix` (`YYYY/MM/DD/`), None when the day has none
/// yet (its first hour not published: 404); `timeout` for the whole request.
fn day_manifest(prefix: &str, timeout: std::time::Duration) -> Result<Option<Value>> {
    #[cfg(test)]
    if let Some(m) = TEST_MANIFESTS.with(|t| t.borrow().as_ref().map(|t| t.get(prefix).cloned())) {
        return match m {
            None => Ok(None),
            Some(Value::String(e)) => bail!("{e}"),
            Some(m) => Ok(Some(m)),
        };
    }
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(timeout))
        .build()
        .into();
    let mut r = match agent.get(format!("{ARCHIVE_ORIGIN}{prefix}")).call() {
        Err(ureq::Error::StatusCode(404)) => return Ok(None),
        r => r?,
    };
    let m: Value = r.body_mut().read_json()?;
    ensure!(m["prefix"] == prefix, "unexpected manifest prefix");
    Ok(Some(m))
}

/// The (key, size) of `key` in a day manifest; a size above
/// [`ARCHIVE_MAX_BYTES`] is refused (it sizes the download and its checks).
fn manifest_entry(m: &Value, key: &str) -> Result<Option<(String, u64)>> {
    let Some(f) = m["files"]
        .as_array()
        .context("manifest files")?
        .iter()
        .find(|f| f["key"] == key)
    else {
        return Ok(None);
    };
    let size = f["size"].as_u64().context("manifest size")?;
    ensure!(
        size <= ARCHIVE_MAX_BYTES,
        "manifest announces {size} bytes for {key} (more than {ARCHIVE_MAX_BYTES})"
    );
    Ok(Some((key.to_owned(), size)))
}

/// Downloads one archive hour (size and SHA-256 checked), seals it and adds it
/// to the store. The download is deleted afterwards.
/// Downloads `url` to `part`, checking the manifest size; returns its SHA-256.
/// Context of an error of the provider's HTTP side during a download (the
/// request, the body read: a peer that disconnects gives `UnexpectedEof`):
/// never a sign of a bad archive (`rebuild::transient`).
#[derive(Debug, Clone, Copy)]
struct DownloadError;
impl std::fmt::Display for DownloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("provider HTTP error")
    }
}

fn download_archive(part: &Path, url: &str, size: u64) -> Result<String> {
    let mut last = None;
    for attempt in 0..4u32 {
        if attempt > 0 {
            std::thread::sleep(std::time::Duration::from_secs(10 << attempt));
        }
        let r = (|| -> Result<String> {
            let mut resp = agent()
                .get(url)
                .header("Accept-Encoding", "identity")
                .call()
                .context(DownloadError)?;
            let mut input = resp.body_mut().as_reader().take(size + 1);
            let mut f = File::create(part)?;
            let mut digest = Sha256::new();
            let mut buf = vec![0u8; 1 << 17];
            let mut n = 0u64;
            loop {
                let k = input.read(&mut buf).context(DownloadError)?;
                if k == 0 {
                    break;
                }
                n += k as u64;
                ensure!(n <= size, "archive exceeds manifest size");
                f.write_all(&buf[..k])?;
                digest.update(&buf[..k]);
            }
            ensure!(n == size, "short download: {n} of {size}");
            f.sync_all()?;
            Ok(format!("{:x}", digest.finalize()))
        })();
        match r {
            Ok(s) => return Ok(s),
            Err(e) => last = Some(e),
        }
    }
    // The last error kept as the cause (a network error passes).
    Err(last
        .unwrap_or_else(|| anyhow::anyhow!("no attempt"))
        .context(format!("download of {url} failed")))
}

/// Compares a live hour of the store with the provider archive of the same
/// hour, event by event (content without signature and provenance fields).
/// Read-only for the store; the archive is downloaded to WORK and deleted.
/// `tokens.t2` of an hour from its provider archive file (zstd JSON lines):
/// the names of the projected rows, by their archive line. Returns the
/// tokens named and the file size.
fn names_from_archive_file(part: &Path, hdir: &Path) -> Result<(usize, u64)> {
    let mut names = token_history::token_meta::Builder::default();
    let mut d = zstd::stream::read::Decoder::new(File::open(part)?)?;
    d.window_log_max(token_history::lines::ZSTD_WINDOW_LOG_MAX)?;
    let mut lines = 0u64;
    for line in token_history::lines::capped(BufReader::new(d), ARCHIVE_LINE_LIMIT) {
        let line = line?;
        lines += 1;
        if line.is_empty() {
            continue;
        }
        let v: Value =
            serde_json::from_slice(&line).with_context(|| format!("archive line {lines}"))?;
        if let Some(mut row) = project_archive(lines, v)? {
            names.take(&mut row, lines);
        }
    }
    let n = names.len();
    Ok((n, names.write(hdir)?))
}

/// `history2 names-from-archives OUT [--hours H,..] [--max-hours N] [--force]
/// [--work DIR]`: writes `tokens.t2` (token names) and `tx.t2` (transaction
/// ids) for stored hours sealed before they were kept, from their PumpAPI
/// archives, in one download (~600 MB per hour, deleted after use). Newest
/// hours first; an hour that already has both is skipped unless `--force`.
/// `tx.t2` joins the stored rows to the archive's by content (signature of
/// the archive row with the same content). Blocks, index and `wallets.t2`
/// are only read.
/// Removes the directory of an hour whose index rows are already gone. An
/// `upgrade-hours` working on it may create a temporary file meanwhile
/// (`remove_dir_all` then fails with "directory not empty"): tried again a
/// few times; if it still fails, the directory is left to the startup sweep
/// (an orphan hour directory) rather than failing a removal already
/// committed in the index.
fn remove_hour_dir(path: &Path) -> Result<()> {
    for attempt in 0..5 {
        match fs::remove_dir_all(path) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::DirectoryNotEmpty && attempt < 4 => {
                std::thread::sleep(std::time::Duration::from_millis(20 << attempt));
            }
            Err(e) if e.kind() == std::io::ErrorKind::DirectoryNotEmpty => {
                eprintln!(
                    "{}",
                    json!({"hour_dir_kept": path.display().to_string(), "error": e.to_string(),
                    "hint": "removed by the collector's startup sweep"})
                );
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

fn names_from_archives(dir: &Path, a: &Args) -> Result<()> {
    // Held for the run: the collector's tmp/ sweeps spare tmp/names meanwhile.
    let _lock = maintenance::names_lock(dir)?.context("another names-from-archives is running")?;
    let s = Store::open(dir)?;
    let force = a.0.iter().any(|x| x == "--force");
    let max: usize = a.num("--max-hours", usize::MAX)?;
    let work = a
        .opt("--work")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| dir.join("tmp").join(maintenance::NAMES_WORK));
    let only: Option<Vec<i64>> = a
        .opt("--hours")
        .map(|v| v.split(',').map(hour_id).collect::<Result<_>>())
        .transpose()?;
    let mut hours: Vec<(i64, String)> = s.hours.iter().map(|(h, n)| (*h, n.clone())).collect();
    hours.sort_unstable_by(|x, y| y.0.cmp(&x.0));
    let mut done = 0;
    for (hour, name) in hours {
        if done >= max {
            break;
        }
        if only.as_ref().is_some_and(|o| !o.contains(&hour)) {
            continue;
        }
        let hdir = dir.join("hours").join(&name);
        let want_names = force || !hdir.join(token_history::token_meta::FILE).exists();
        let want_tx = match token_history::thp2::hour_row(&s.db, hour)? {
            Some(row) => force || token_history::tx::TxFile::current(dir, &row)?.is_none(),
            None => false,
        };
        if !want_names && !want_tx {
            continue;
        }
        let t = Instant::now();
        let r = (|| -> Result<_> {
            let Some((key, size)) = archive_entry(hour)? else {
                return Ok(None);
            };
            fs::create_dir_all(&work)?;
            let part = work.join(format!("{name}.archive"));
            download_archive(&part, &format!("{ARCHIVE_ORIGIN}{key}"), size)?;
            let r = (|| -> Result<_> {
                let names = if want_names {
                    Some(names_from_archive_file(&part, &hdir)?)
                } else {
                    None
                };
                let tx = if want_tx {
                    Some(tx_from_archive_file(&part, dir, hour)?)
                } else {
                    None
                };
                Ok((names, tx))
            })();
            fs::remove_file(&part)?;
            r.map(Some)
        })();
        match r {
            Ok(Some((names, tx))) => {
                done += 1;
                eprintln!(
                    "{}",
                    json!({"names": name, "tokens": names.map(|n| n.0), "bytes": names.map(|n| n.1),
                        "tx": tx, "seconds": t.elapsed().as_secs_f64()})
                );
            }
            Ok(None) => eprintln!("{}", json!({"names": name, "skipped": "no archive"})),
            Err(e) => eprintln!("{}", json!({"names": name, "error": format!("{e:#}")})),
        }
    }
    Ok(())
}

/// `tx.t2` of a stored hour from its provider archive: each stored row takes
/// the signature of the archive row with the same content ([`content_key`]).
/// A content shared by rows of different signatures stays unknown, as do
/// rows absent from the archive; `order.t2` still groups them when current.
fn tx_from_archive_file(
    part: &Path,
    dir: &Path,
    hour: i64,
) -> Result<Option<token_history::tx::TxStats>> {
    // Content → its signature, `None` once two archive rows disagree.
    let mut sigs: HashMap<[u8; 32], Option<token_history::order::Sig>> = HashMap::new();
    let mut d = zstd::stream::read::Decoder::new(File::open(part)?)?;
    d.window_log_max(token_history::lines::ZSTD_WINDOW_LOG_MAX)?;
    let mut lines = 0u64;
    for line in token_history::lines::capped(BufReader::new(d), ARCHIVE_LINE_LIMIT) {
        let line = line?;
        lines += 1;
        if line.is_empty() {
            continue;
        }
        if let Some(mut row) = project_archive(lines, serde_json::from_slice(&line)?)? {
            let Some(sig) = row["signature"]
                .as_str()
                .and_then(token_history::tx::signature)
            else {
                continue;
            };
            if let Some(o) = row.as_object_mut() {
                token_history::token_meta::take(o);
            }
            sigs.entry(content_key(&row)?)
                .and_modify(|s| {
                    if *s != Some(sig) {
                        *s = None
                    }
                })
                .or_insert(Some(sig));
        }
    }
    token_history::tx::derive_hour_with(dir, hour, &mut |row| {
        sigs.get(&content_key(row).ok()?).copied().flatten()
    })
}

fn compare_archive(dir: &Path, name: &str, work: &Path) -> Result<()> {
    let hour = hour_id(name)?;
    let (key, size) = archive_entry(hour)?.context("archive not published yet")?;
    fs::create_dir_all(work)?;
    let part = work.join(format!("{name}.archive"));
    let sha = download_archive(&part, &format!("{ARCHIVE_ORIGIN}{key}"), size)?;
    let mut count: HashMap<[u8; 32], i64> = HashMap::new();
    let (mut archive_rows, mut lines) = (0u64, 0u64);
    let mut d = zstd::stream::read::Decoder::new(File::open(&part)?)?;
    d.window_log_max(token_history::lines::ZSTD_WINDOW_LOG_MAX)?;
    for line in token_history::lines::capped(BufReader::new(d), ARCHIVE_LINE_LIMIT) {
        let line = line?;
        lines += 1;
        if line.is_empty() {
            continue;
        }
        if let Some(mut row) = project_archive(lines, serde_json::from_slice(&line)?)? {
            archive_rows += 1;
            // The blocks hold no names (`tokens.t2` does).
            if let Some(o) = row.as_object_mut() {
                token_history::token_meta::take(o);
            }
            *count.entry(content_key(&row)?).or_default() += 1;
        }
    }
    fs::remove_file(&part)?;
    let mut s = Store::open(dir)?;
    let nblocks: u32 =
        s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
            r.get(0)
        })?;
    let mut live_rows = 0u64;
    let mut only_live = Vec::new();
    for b in 0..nblocks {
        for row in s.block(hour, b)?.1 {
            live_rows += 1;
            let k = content_key(row)?;
            match count.get_mut(&k) {
                Some(c) if *c > 0 => *c -= 1,
                _ => only_live.push(row.clone()),
            }
        }
    }
    let only_archive: i64 = count.values().filter(|c| **c > 0).sum();
    let ex = |v: &[Value]| -> Vec<Value> {
        v.iter().take(3).map(|r| json!({"timestamp": r["timestamp"], "action": r["action"], "mint": r["mint"], "block": r["block"]})).collect()
    };
    println!(
        "{}",
        json!({"hour": name, "archive_sha256": sha, "archive_lines": lines,
        "archive_rows": archive_rows, "live_rows": live_rows, "in_both": live_rows - only_live.len() as u64,
        "only_in_live": only_live.len(), "only_in_archive": only_archive, "only_in_live_examples": ex(&only_live)})
    );
    Ok(())
}

/// Downloads and seals one archive hour (files only; the index is untouched),
/// with the chain patch of the hour in store `patch_dir` if any.
/// Safe to run in parallel: the dictionary is shared.
fn fetch_archive_hour(
    dir: &Path,
    patch_dir: &Path,
    hour: i64,
    key: &str,
    size: u64,
    o: &Opts,
    dict: &Dict,
) -> Result<HourResult> {
    let name = hour_name(hour * HOUR_MS);
    let tmp = dir.join("tmp");
    fs::create_dir_all(&tmp)?;
    let url = format!("{ARCHIVE_ORIGIN}{key}");
    // A copy `chain-backfill` downloaded already (size and SHA-256 checked)
    // saves the download; it is consumed by this seal.
    let (part, sha, cached) = match chain_backfill::cached_archive(patch_dir, &name, size) {
        Some((p, sha)) => (p, sha, true),
        None => {
            let part = tmp.join(format!("{name}.archive"));
            let sha = download_archive(&part, &url, size)?;
            (part, sha, false)
        }
    };
    // Trades the provider never sent, recovered from the chain
    // (`chain-backfill`): read after the archive lines, as lines
    // `lines + 1 ..`, by every import of the hour. A patch that is not
    // valid is left out (logged): the hour is imported as before; one that
    // cannot be read now (I/O) fails the import, tried again later.
    let patch = match chain_backfill::read_patch(patch_dir, &name) {
        Ok(p) => p,
        Err(e) if chain_backfill::is_invalid(&e) => {
            eprintln!(
                "{}",
                json!({"chain_patch_refused": name, "error": format!("{e:#}")})
            );
            None
        }
        Err(e) => return Err(e),
    };
    // The provider's rows of a transaction the patch has at another block
    // (the phantom of a skipped slot, `NOT_FINALIZED`): the patch row is
    // the transaction as finalized, the phantom is left out.
    let landed: HashMap<(String, String), u64> = patch
        .iter()
        .flat_map(|p| &p.0)
        .filter_map(|r| {
            Some((
                (
                    r["signature"].as_str()?.to_owned(),
                    r["poolId"].as_str()?.to_owned(),
                ),
                r["block"].as_u64()?,
            ))
        })
        .collect();
    // Rows the live stream gave for an hour sealed from live, kept when
    // the archive lacks them (`live_keep`).
    let mut live = live_keep::LiveRows::open(patch_dir, hour)?;
    let patch_keys: HashSet<(String, String, u64)> = patch
        .iter()
        .flat_map(|p| &p.0)
        .filter_map(|r| {
            Some((
                r["signature"].as_str()?.to_owned(),
                r["poolId"].as_str()?.to_owned(),
                r["block"].as_u64()?,
            ))
        })
        .collect();
    let mut lines = 0u64;
    let mut phantoms = 0u64;
    let live_kept = std::cell::Cell::new(0u64);
    let mut raw_transfers: Vec<token_history::transfers::TransferRow> = Vec::new();
    let live_checked = live.as_ref().map_or(0, |l| l.len());
    let mut attempt = |patch: Option<&(Vec<Value>, String)>| -> Result<HourResult> {
        let mut receipt = json!({"key": key, "url": url, "source_bytes": size, "source_sha256": sha,
            "provider_order_only": true, "projection": "pumpapi-economic-v2"});
        if let Some((rows, sha)) = patch {
            receipt["chain_patch"] = json!({"rows": rows.len(), "sha256": sha});
        }
        // Live rows compared (a later import of the hour reads them again
        // from the store).
        if live_checked > 0 {
            receipt["live_rows_checked"] = live_checked.into();
        }
        lines = 0;
        phantoms = 0;
        live_kept.set(0);
        if let Some(l) = live.as_mut() {
            l.reset();
        }
        raw_transfers.clear();
        seal_hour(
            dir,
            &name,
            receipt.to_string(),
            None,
            o,
            dict,
            &mut |emit| {
                let mut d = zstd::stream::read::Decoder::new(File::open(&part)?)?;
                d.window_log_max(token_history::lines::ZSTD_WINDOW_LOG_MAX)?;
                for line in token_history::lines::capped(BufReader::new(d), ARCHIVE_LINE_LIMIT) {
                    let line = line?;
                    lines += 1;
                    if line.is_empty() {
                        continue;
                    }
                    let v: Value = serde_json::from_slice(&line)
                        .with_context(|| format!("archive line {lines}"))?;
                    if token_history::pumpapi::accept_row(&v) {
                        if let Some(l) = live.as_mut() {
                            l.see(&v);
                        }
                        if patch.is_some()
                            && let (Some(s), Some(p), Some(b)) = (
                                v["signature"].as_str(),
                                v["poolId"].as_str(),
                                v["block"].as_u64(),
                            )
                            && landed
                                .get(&(s.to_owned(), p.to_owned()))
                                .is_some_and(|l| *l != b)
                        {
                            phantoms += 1;
                            continue;
                        }
                        if let Some((row, hops)) = project_archive_hops(lines, v)? {
                            raw_transfers.extend(hops);
                            emit(row)?;
                        }
                    } else {
                        raw_transfers
                            .extend(token_history::transfers::extract_pumpapi_transfers(&v));
                    }
                }
                let mut next = lines + 1;
                if let Some((rows, _)) = patch {
                    next += rows.len() as u64;
                    for (row, hops) in chain_backfill::patch_rows_hops(rows, lines)? {
                        raw_transfers.extend(hops);
                        emit(row)?;
                    }
                }
                if let Some(l) = live.as_mut() {
                    // Patch rows take the place of their live copies: by
                    // signature, or by content when the live row lost it.
                    if let Some((rows, _)) = patch {
                        for r in rows {
                            l.see(r);
                        }
                    }
                    let skip = if patch.is_some() {
                        patch_keys.clone()
                    } else {
                        HashSet::new()
                    };
                    live_kept.set(l.emit_unmatched(patch_dir, next, &skip, emit)?);
                }
                Ok(())
            },
        )
    };
    // The patch must never cost the hour: sealed again without it.
    let (r, used) = match attempt(patch.as_ref()) {
        Ok(r) => (r, patch.map(|p| p.1)),
        Err(e) if patch.is_some() => {
            eprintln!(
                "{}",
                json!({"chain_patch_seal_failed": name, "error": format!("{e:#}")})
            );
            (attempt(None)?, None)
        }
        Err(e) => return Err(e),
    };
    if let Some(l) = &live {
        eprintln!(
            "{}",
            json!({"live_rows_kept": name, "live_rows": l.len(), "kept": live_kept.get(),
                "source": l.source()})
        );
    }
    let mut r = r;
    r.chain_patch = used;
    finish_archive_hour(
        dir,
        patch_dir,
        hour,
        &name,
        &url,
        &sha,
        &part,
        cached,
        r,
        raw_transfers,
        (lines, phantoms, live_kept.get()),
        o,
        dict,
    )
}

/// The end of [`fetch_archive_hour`]: the hour's transfers and source
/// report written, the archive copy removed.
#[allow(clippy::too_many_arguments)]
fn finish_archive_hour(
    dir: &Path,
    patch_dir: &Path,
    hour: i64,
    name: &str,
    url: &str,
    sha: &str,
    part: &Path,
    cached: bool,
    r: HourResult,
    mut raw_transfers: Vec<token_history::transfers::TransferRow>,
    (lines, phantoms, live_kept): (u64, u64, u64),
    o: &Opts,
    dict: &Dict,
) -> Result<HourResult> {
    retain_tracked_transfers(&mut raw_transfers, &r, dict);
    // Written even without rows: the hour's transfers are known (readers
    // count it as covered).
    let tpath = token_history::transfers::transfers_path(dir, hour);
    token_history::transfers::write_transfers_file(&tpath, raw_transfers, o.level)?;
    let rows = r.rows;
    fs::write(
        dir.join("hours").join(name).join("source-report.json"),
        serde_json::to_vec(
            &json!({"rows": rows, "lines": lines, "source": url, "source_sha256": sha,
                "chain_phantoms_dropped": phantoms, "live_rows_kept": live_kept}),
        )?,
    )?;
    if cached {
        chain_backfill::drop_cached_archive(patch_dir, name);
    } else {
        fs::remove_file(part)?;
    }
    Ok(r)
}

/// Content key used to drop handoff events already present in the archive:
/// the event without signature and provenance fields.
fn content_key(row: &Value) -> Result<[u8; 32]> {
    let mut v = row.clone();
    if let Some(o) = v.as_object_mut() {
        for k in [
            "signature",
            SIG_PREFIX,
            "_liveLine",
            "_receivedMs",
            "_archiveLine",
            "localTimestamp",
        ] {
            o.remove(k);
        }
        // Derived by the projection (router hops): rows stored before it
        // match their archive copies.
        if let Some(Value::Array(ops)) = o.get_mut("breakdown") {
            for op in ops.iter_mut().filter_map(Value::as_object_mut) {
                op.remove(token_history::router_hops::RECIPIENT);
                op.remove(token_history::router_hops::SOURCE);
            }
        }
    }
    Ok(Sha256::digest(serde_json::to_vec(&v)?).into())
}

/// Keeps the transfers of mints the store knows: a mint of the hour being
/// sealed (`r`) or one already in the dictionary.
fn retain_tracked_transfers(
    rows: &mut Vec<token_history::transfers::TransferRow>,
    r: &HourResult,
    dict: &Dict,
) {
    if rows.is_empty() {
        return;
    }
    let hour_mints: std::collections::HashSet<&str> =
        r.mints.iter().map(|(m, _)| m.as_str()).collect();
    let dict_guard = dict.lock().unwrap();
    rows.retain(|t| {
        hour_mints.contains(t.mint.as_str())
            || bs58::decode(&t.mint)
                .into_vec()
                .ok()
                .is_some_and(|k| dict_guard.get_id(&k).is_some())
    });
}

/// Writes `transfers/<h>/transfers.t2` from `live/transfers/<h>.jsonl.zst`
/// and removes the journal once written (never on an error: the next pass
/// retries). The handoff hour `b` drops the transfers already in archive
/// hour `b - 1`. `r`: the hour being sealed (its mints count as tracked).
fn seal_live_transfers(
    dir: &Path,
    h: i64,
    b: i64,
    r: Option<&HourResult>,
    dict: &Dict,
    level: i32,
) -> Result<()> {
    if write_live_transfers(dir, h, b, r, dict, level)? {
        fs::remove_file(token_history::transfers::live_transfers_path(dir, h))?;
    }
    Ok(())
}

/// [`seal_live_transfers`] without the journal's removal: `false` when there
/// is no journal. The writer removes the journal only once the hour is
/// published, so a seal interrupted before that seals it again from it.
fn write_live_transfers(
    dir: &Path,
    h: i64,
    b: i64,
    r: Option<&HourResult>,
    dict: &Dict,
    level: i32,
) -> Result<bool> {
    use token_history::transfers as tr;
    let live = tr::live_transfers_path(dir, h);
    if !live.exists() {
        return Ok(false);
    }
    let mut rows = tr::read_live_transfers(dir, h, None)?;
    if h == b && !rows.is_empty() {
        let known: std::collections::HashSet<_> = tr::read_all_transfers(dir, b - 1)?
            .iter()
            .map(tr::TransferRow::dedup_key)
            .collect();
        if !known.is_empty() {
            rows.retain(|t| !known.contains(&t.dedup_key()));
        }
    }
    match r {
        Some(r) => retain_tracked_transfers(&mut rows, r, dict),
        None => {
            let d = dict.lock().unwrap();
            rows.retain(|t| {
                bs58::decode(&t.mint)
                    .into_vec()
                    .ok()
                    .is_some_and(|k| d.get_id(&k).is_some())
            });
        }
    }
    // Even without rows: the hour's transfers are known.
    tr::write_transfers_file(&tr::transfers_path(dir, h), rows, level)?;
    Ok(true)
}

/// Live transfer journals left behind: of a published hour whose seal could
/// not write (or remove) them, retried; of an hour that will never be sealed
/// from the live journal (no trade journal, closed long ago), removed.
fn sweep_live_transfers(
    dir: &Path,
    db: &Connection,
    dict: &Dict,
    open: &[i64],
    b: i64,
    level: i32,
) -> Result<()> {
    let tdir = dir
        .join("live")
        .join(token_history::transfers::TRANSFERS_DIR);
    let Ok(rd) = fs::read_dir(&tdir) else {
        return Ok(());
    };
    for e in rd.flatten() {
        let n = e.file_name().to_string_lossy().into_owned();
        let Some(Ok(h)) = n.strip_suffix(".jsonl.zst").map(hour_id) else {
            continue;
        };
        if open.contains(&h) || now_ms() < (h + 1) * HOUR_MS + GRACE_MS + 30_000 {
            continue;
        }
        if hour_present(db, h)? {
            // Written, the journal's removal interrupted: only the removal.
            if token_history::transfers::transfers_valid(dir, h) {
                fs::remove_file(e.path()).ok();
            } else if let Err(e) = seal_live_transfers(dir, h, b, None, dict, level) {
                eprintln!(
                    "{}",
                    json!({"seal_transfers_error": n, "error": format!("{e:#}")})
                );
            }
        } else if !dir.join("live").join(&n).exists() && now_ms() >= (h + 1) * HOUR_MS + 6 * HOUR_MS
        {
            fs::remove_file(e.path()).ok();
        }
    }
    Ok(())
}

fn hour_present(db: &Connection, hour: i64) -> Result<bool> {
    Ok(
        db.query_row("SELECT count(*) FROM hours WHERE hour=?1", [hour], |r| {
            r.get::<_, i64>(0)
        })? > 0,
    )
}

/// Removes every UTC day strictly before `first_day`: index rows, hours,
/// blocks and data files, by short transactions (an hour's `hours` and
/// `blocks` rows first, which hides it, then its token rows), then the lookup
/// keys of tokens gone from the window.
/// The address dictionary is not compacted.
fn prune_days(dir: &Path, db: &Connection, dict: &Dict, first_day: i64) -> Result<()> {
    let old: Vec<(i64, String)> = db
        .prepare("SELECT hour,name FROM hours WHERE hour < ?1 ORDER BY hour")?
        .query_map([first_day * 24], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    if old.is_empty() {
        return Ok(());
    }
    // Tokens leaving the window entirely: their mint and pool addresses leave
    // the lookup table (wallets stay). The 32 bytes in addrs.bin are kept: ids
    // are offsets, and an address seen again simply gets a new id.
    let gone: Vec<(u32, Vec<u8>)> = in_read_tx(db, || {
        let layout = TokenLayout::of(db)?;
        Ok(db
            .prepare(&format!(
                "SELECT mint, curves FROM {} WHERE day < ?1 AND mint NOT IN (SELECT mint FROM {} WHERE day >= ?1)",
                layout.rows(),
                layout.blocks()
            ))?
            .query_map([first_day], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?)
    })?;
    let mut drop_keys = std::collections::BTreeSet::new();
    let addrs = File::open(dir.join("addrs.bin"))?;
    for (mint, curves) in &gone {
        // ids are offsets in addrs.bin (the keys table is indexed by address).
        let mut k = [0u8; 32];
        addrs.read_exact_at(&mut k, *mint as u64 * 32)?;
        if k != [0u8; 32] {
            drop_keys.insert(k.to_vec());
        }
        for (pool, _) in Curves::decode(curves)?.series.keys() {
            if !pool.is_empty() {
                drop_keys.insert(address_key(pool));
            }
        }
    }
    for (hour, name) in &old {
        // The hour leaves first (readers stop using its rows), then its rows.
        let t = db.unchecked_transaction()?;
        t.execute("DELETE FROM blocks WHERE hour=?1", [hour])?;
        t.execute("DELETE FROM hours WHERE hour=?1", [hour])?;
        t.commit()?;
        delete_token_hour(db, hour.div_euclid(24), hour.rem_euclid(24))?;
        let _ = fs::remove_dir_all(dir.join("hours").join(name));
        token_history::order::remove_order(dir, name);
        token_history::thp2::remove_derived(dir, name);
        token_history::thp2::remove_hour_sidecars(dir, name);
    }
    // Whole days of an index version 0 (outside the window by now).
    while delete_token_rows(db, "day < ?1", [first_day], TOKEN_ROWS_PER_COMMIT)? > 0 {}
    let keys: Vec<&Vec<u8>> = drop_keys.iter().collect();
    for chunk in keys.chunks(TOKEN_ROWS_PER_COMMIT) {
        let t = db.unchecked_transaction()?;
        {
            let mut st = t.prepare_cached("DELETE FROM keys WHERE addr=?1")?;
            let mut g = dict.lock().unwrap();
            for k in chunk {
                st.execute([k])?;
                g.remove(k);
            }
        }
        commit(t, "pruned keys")?;
    }
    db.execute(
        "DELETE FROM gaps WHERE to_ms <= ?1",
        [first_day * 24 * HOUR_MS],
    )?;
    // Their per-day wallet indexes (each of these days lost its hours).
    token_history::wallet_day_index::prune_before(dir, first_day);
    eprintln!(
        "{}",
        json!({"pruned_hours": old.len(), "token_keys_removed": drop_keys.len(), "before_day": hour_name(first_day * 24 * HOUR_MS)})
    );
    Ok(())
}

// A complete archive replaces any recorded live gap in this hour. Recording it
// also prevents the later live catch-up from downloading the same archive again.
fn record_archive_coverage(dir: &Path, db: &Connection, h: i64, patch: Option<&str>) -> Result<()> {
    let (hs, he) = (h * HOUR_MS, (h + 1) * HOUR_MS);
    let t = db.unchecked_transaction()?;
    t.execute(
        "INSERT INTO gaps SELECT ?2, to_ms, reason FROM gaps WHERE from_ms < ?1 AND to_ms > ?2",
        params![hs, he],
    )?;
    t.execute(
        "UPDATE gaps SET to_ms = ?1 WHERE from_ms < ?1 AND to_ms > ?1",
        params![hs],
    )?;
    t.execute(
        "UPDATE gaps SET from_ms = ?2 WHERE from_ms >= ?1 AND from_ms < ?2 AND to_ms > ?2",
        params![hs, he],
    )?;
    t.execute(
        "DELETE FROM gaps WHERE from_ms >= ?1 AND to_ms <= ?2",
        params![hs, he],
    )?;
    t.commit()?;
    // Only acknowledge requests already recorded by the collector. A future
    // reconnect can still report a gap starting before this publication.
    // The gap requests of the hour are answered, and the chain requests this
    // seal covers (`chain_backfill::answered`): a patch written after the
    // import read it keeps its request.
    let lv = dir.join("live");
    let done =
        chain_backfill::repair_keys(&fs::read_to_string(lv.join("repaired")).unwrap_or_default());
    // The patch on disk: invalid ones are answered (logged at import), one
    // that cannot be read now keeps every chain request open.
    let (current, readable) = match chain_backfill::read_patch(dir, &hour_name(h * HOUR_MS)) {
        Ok(p) => (p.map(|p| p.1), true),
        Err(e) => (None, chain_backfill::is_invalid(&e)),
    };
    let todo: Vec<String> = chain_backfill::repair_keys(
        &fs::read_to_string(lv.join("repair_requests")).unwrap_or_default(),
    )
    .into_iter()
    .filter(|k| k.0 == h && !done.contains(k))
    .filter(|k| {
        // A rebuild asks for one more archive import of the hour: any.
        k.1.is_empty()
            || rebuild::is_rebuild(&k.1)
            || (readable && chain_backfill::answered(&k.1, patch, current.as_deref()))
    })
    .map(|(h, tag)| {
        if tag.is_empty() {
            format!("{h}")
        } else {
            format!("{h} {tag}")
        }
    })
    .collect();
    if todo.is_empty() {
        return Ok(());
    }
    chain_backfill::append_lines(&lv.join("repaired"), &todo)
}

/// Removes the sealed journals moved more than `keep_ms` ago (mtime set at
/// the move): an hour sealed late keeps its journal as long as any other.
fn prune_sealed_journals(sealed: &Path, keep_ms: i64, pending: &HashSet<i64>) -> Result<u64> {
    let mut removed = 0;
    let Ok(rd) = fs::read_dir(sealed) else {
        return Ok(0);
    };
    for e in rd.flatten() {
        let n = e.file_name().to_string_lossy().into_owned();
        let age = e
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .map_or(0, |d| d.as_millis() as i64);
        let Some(h) = n.strip_suffix(".jsonl.zst").and_then(|n| hour_id(n).ok()) else {
            continue;
        };
        // An hour whose gap repair is pending keeps its journal (its live
        // rows, `live_keep`), for a while.
        let keep = if pending.contains(&h) {
            keep_ms.max(live_keep::JOURNAL_REPAIR_KEEP_MS)
        } else {
            keep_ms
        };
        if age > keep {
            fs::remove_file(e.path())?;
            removed += 1;
        }
    }
    Ok(removed)
}

/// The request the writer serves this pass, `(hour, tag)`: the newest gap
/// or chain request that can be served (`published`: its archive is), or,
/// when there is none and no live hour was sealed this pass (`sealing`),
/// one rebuild if [`rebuild::may_start`].
fn next_reimport(
    dir: &Path,
    db: &Connection,
    open: &[i64],
    sealing: bool,
    now: i64,
    published: &mut dyn FnMut(i64, bool) -> Result<bool>,
) -> Result<Option<(i64, String)>> {
    let lv = dir.join("live");
    // A request is `<hour>` (a gap), `<hour> chain:<sha8>` (a chain patch,
    // `chain-backfill`) or `<hour> rebuild:<id>` (`rebuild-hours`): each is
    // done once, an hour may be asked again.
    let req = chain_backfill::repair_keys(
        &fs::read_to_string(lv.join("repair_requests")).unwrap_or_default(),
    );
    let done =
        chain_backfill::repair_keys(&fs::read_to_string(lv.join("repaired")).unwrap_or_default());
    // Not before the hour is sealed (live), nor while its journal waits.
    let sealed = |h: i64| {
        !open.contains(&h)
            && !lv
                .join(format!("{}.jsonl.zst", hour_name(h * HOUR_MS)))
                .exists()
            && now >= (h + 1) * HOUR_MS + 60_000
    };
    for (h, tag) in req.iter().rev().filter(|k| {
        !done.contains(*k) && chain_backfill::valid_tag(&k.1) && !rebuild::is_rebuild(&k.1)
    }) {
        let h = *h;
        if !sealed(h) {
            continue;
        }
        // A chain patch of an hour not stored: past the retention, done
        // (never an old hour brought back); a younger one waits for its
        // seal (live, or the archive catch-up, which both leave the request
        // pending: it is answered by the archive import that follows).
        if !chain_backfill::chain_gate(dir, db, h, tag)? {
            continue;
        }
        // A patch that does not read: logged, the hour imported without it
        // (`fetch_archive_hour`); it is checked before the hour is removed.
        let name = hour_name(h * HOUR_MS);
        if !tag.is_empty()
            && let Err(e) = chain_backfill::read_patch(dir, &name)
        {
            eprintln!(
                "{}",
                json!({"chain_patch_refused": name, "error": format!("{e:#}")})
            );
        }
        if published(h, false)? {
            return Ok(Some((h, tag.clone())));
        }
    }
    // Rebuilds (`rebuild-hours`): only when nothing above had work this
    // pass, spaced.
    if !rebuild::may_start(dir, sealing, now, rebuild::min_gap_ms()) {
        return Ok(None);
    }
    let mut state = rebuild::State::load(dir);
    for (h, tag) in rebuild::pending(&req, &done) {
        if !sealed(h) || !state.ready(h, &tag, now) {
            continue;
        }
        // An error (a full disk, the index): logged, that hour skipped.
        match rebuild::gate(dir, db, h, &tag, now) {
            Ok(true) => {}
            Ok(false) => continue,
            Err(e) => {
                eprintln!(
                    "{}",
                    json!({"rebuild_gate_error": hour_name(h * HOUR_MS), "tag": tag,
                        "error": format!("{e:#}")})
                );
                continue;
            }
        }
        // Not published: that hour waits (30 min), the others go on. A
        // manifest that does not read (the provider down, slow): that hour
        // waits and no other is looked for this pass.
        match published(h, true) {
            Ok(true) => return Ok(Some((h, tag))),
            Ok(false) => state.unpublished(dir, h, &tag, now, None),
            Err(e) => {
                state.unpublished(dir, h, &tag, now, Some(&e));
                break;
            }
        }
    }
    Ok(None)
}

/// Imports hour `h` again from its archive (a gap repair, a chain patch, a
/// rebuild): staged beside the stored hour, which is removed only to swap
/// them (seconds, not the minutes of a download and seal); the import
/// answers the hour's requests (`record_archive_coverage`).
fn reimport_from_archive(
    dir: &Path,
    db: &Connection,
    dict: &Dict,
    persisted: &mut usize,
    o: &Opts,
    h: i64,
    entry: Option<(String, u64)>,
) -> Result<()> {
    let name = hour_name(h * HOUR_MS);
    let t0 = Instant::now();
    let mut prepared = live_archives::Prepared::fetch_entry(dir, h, entry, o, dict)?;
    if hour_present(db, h)? {
        remove_hours(dir, std::slice::from_ref(&name))?;
    }
    loop {
        match prepared.publish(dir, db, dict, persisted) {
            Err(e) if live_archives::is_busy(&e) => {
                eprintln!(
                    "{}",
                    json!({"repair_retry": name, "error": format!("{e:#}")})
                );
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
            other => break other?,
        }
    }
    record_archive_coverage(dir, db, h, prepared.result.chain_patch.as_deref())?;
    eprintln!(
        "{}",
        json!({"archive_imported": name, "rows": prepared.result.rows,
            "seconds": t0.elapsed().as_secs_f64()})
    );
    Ok(())
}

/// Materializes one recent journal and one repair (or, when idle, one
/// rebuild), then performs retention.
fn writer_pass(
    dir: &Path,
    db: &Connection,
    dict: &Dict,
    persisted: &mut usize,
    open: &[i64],
    handoff: i64,
    o: &Opts,
) -> Result<()> {
    let b = handoff / HOUR_MS;
    let jdir = dir.join("live");
    let mut hours: Vec<i64> = fs::read_dir(&jdir)?
        .filter_map(|e| {
            e.ok()?
                .file_name()
                .to_str()?
                .strip_suffix(".jsonl.zst")
                .map(str::to_owned)
        })
        .map(|n| hour_id(&n))
        .collect::<Result<_>>()?;
    hours.sort_unstable_by(|a, b| b.cmp(a));
    // A live hour sealed (or moved) this pass: rebuilds wait.
    let mut sealing = false;
    for h in hours {
        // Time rule, independent of messages: the ingester closes an hour at
        // end + GRACE; it is sealed only 30 s later.
        if open.contains(&h) || now_ms() < (h + 1) * HOUR_MS + GRACE_MS + 30_000 {
            continue;
        }
        if h == b && !hour_present(db, b - 1)? {
            continue;
        }
        sealing = true;
        let name = hour_name(h * HOUR_MS);
        let path = jdir.join(format!("{name}.jsonl.zst"));
        if !hour_present(db, h)? {
            ensure!(h >= b, "live journal {name} is before the handoff hour");
            // Handoff hour: drop events of the window already in archive hour b-1.
            let mut known = std::collections::HashSet::new();
            if h == b && hour_present(db, b - 1)? {
                let mut s = Store::open(dir)?;
                let nblocks: u32 =
                    s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [b - 1], |r| {
                        r.get(0)
                    })?;
                for blk in 0..nblocks {
                    for row in s.block(b - 1, blk)?.1 {
                        if row["timestamp"]
                            .as_i64()
                            .is_some_and(|t| t >= handoff - HANDOFF_WINDOW_MS)
                        {
                            known.insert(content_key(row)?);
                        }
                    }
                }
            }
            let (mut window, mut dropped) = (0u64, 0u64);
            let t0 = Instant::now();
            let mut receipt = json!({"source": "wss://stream.pumpapi.io/", "provider_order_only": true,
                "identity": "(hour, _liveLine)", "hour_by": "event timestamp", "handoff_ms": handoff});
            if h == b {
                // The open index withholds every window row; a live cursor on
                // this hour stays valid only if the seal keeps none of them.
                let mut kept = 0u64;
                read_journal(&path, &mut |row| {
                    if row["timestamp"].as_i64().is_some_and(|t| t < handoff)
                        && !known.contains(&content_key(&row)?)
                    {
                        kept += 1;
                    }
                    Ok(())
                })?;
                receipt["handoff_window_kept"] = kept.into();
            }
            let receipt = receipt.to_string();
            let r = seal_hour(dir, &name, receipt, None, o, dict, &mut |emit| {
                read_journal(&path, &mut |row| {
                    if row["timestamp"].as_i64().is_some_and(|t| t < handoff) {
                        window += 1;
                        if known.contains(&content_key(&row)?) {
                            dropped += 1;
                            return Ok(());
                        }
                    }
                    emit(row)
                })
                .map(|_| ())
            })?;
            let rows = r.rows;
            fs::write(
                dir.join("hours").join(&name).join("source-report.json"),
                serde_json::to_vec(&json!({"rows": rows, "source": "live journal",
                    "handoff_window_rows": window, "handoff_already_in_archive": dropped}))?,
            )?;
            // The hour's transfers are on disk before the hour is published
            // (readers of a published hour find them); the live transfer
            // journal goes only once the hour is published (an interrupted
            // publication seals the hour again, from the journal).
            let transfers =
                write_live_transfers(dir, h, b, Some(&r), dict, o.level).and_then(|journal| {
                    // No transfer in the hour: an empty file (known, none).
                    if !journal {
                        token_history::transfers::write_transfers_file(
                            &token_history::transfers::transfers_path(dir, h),
                            Vec::new(),
                            o.level,
                        )?;
                    }
                    Ok(journal)
                });
            // Another writer's transaction (or, in a store of the old
            // layout, a long reader) can hold the lock past busy_timeout;
            // the prepared hour is retried, never dropped.
            let t1 = Instant::now();
            loop {
                match append_hour(dir, db, dict, persisted, &r) {
                    Err(e) if live_archives::is_busy(&e) => {
                        eprintln!("{}", json!({"seal_retry": name, "error": format!("{e:#}")}));
                        std::thread::sleep(std::time::Duration::from_secs(5));
                    }
                    other => break other?,
                }
            }
            match transfers {
                Ok(true) => {
                    let live = token_history::transfers::live_transfers_path(dir, h);
                    if let Err(e) = fs::remove_file(&live) {
                        // The sweep removes it (the hour's file is valid).
                        eprintln!(
                            "{}",
                            json!({"seal_transfers_error": name, "error": format!("{e:#}")})
                        );
                    }
                }
                Ok(false) => {}
                // The journal stays: the sweep writes the file again.
                Err(e) => eprintln!(
                    "{}",
                    json!({"seal_transfers_error": name, "error": format!("{e:#}")})
                ),
            }
            eprintln!(
                "{}",
                json!({"sealed": name, "rows": rows, "handoff_window_rows": window,
                "handoff_already_in_archive": dropped, "seconds": t0.elapsed().as_secs_f64(),
                "wallet_file_seconds": r.wallet_file_seconds, "wallet_file_bytes": r.wallet_file.bytes, "names_bytes": r.names_bytes,
                "index_seconds": t1.elapsed().as_secs_f64()})
            );
        }
        // Kept for the serving consumer (token-api) for SEALED_KEEP_MS after
        // its move, then pruned: the move time is the file's mtime.
        let sealed = jdir.join("sealed");
        fs::create_dir_all(&sealed)?;
        let moved = sealed.join(format!("{name}.jsonl.zst"));
        // mtime first: a crash between the two never leaves an old one.
        File::options()
            .write(true)
            .open(&path)?
            .set_modified(std::time::SystemTime::now())?;
        fs::rename(&path, &moved)?;
        // Yield to archive catch-up between completed live hours.
        break;
    }
    prune_sealed_journals(
        &jdir.join("sealed"),
        SEALED_KEEP_MS,
        &live_keep::pending_gap_repairs(dir),
    )?;
    sweep_live_transfers(dir, db, dict, open, b, o.level)?;
    // Gap repair: hours touched by a live gap are replaced by their archive
    // once sealed and published (requests appended by the ingester); a
    // chain patch or a rebuild likewise.
    // Rebuilds read each day manifest once per pass, with a short timeout.
    let mut days: HashMap<String, Option<Value>> = HashMap::new();
    let next = next_reimport(dir, db, open, sealing, now_ms(), &mut |h, rebuild| {
        Ok(if rebuild {
            archive_entry_in(h, &mut |prefix| {
                if let Some(m) = days.get(prefix) {
                    return Ok(m.clone());
                }
                let m = day_manifest(prefix, rebuild::MANIFEST_TIMEOUT)?;
                days.insert(prefix.to_owned(), m.clone());
                Ok(m)
            })?
        } else {
            archive_entry(h)?
        }
        .is_some())
    })?;
    if let Some((h, tag)) = next {
        let name = hour_name(h * HOUR_MS);
        if rebuild::is_rebuild(&tag) {
            let t0 = Instant::now();
            // The archive entry from the manifest just read (no second,
            // long read of it).
            let entry = archive_entry_in(h, &mut |prefix| Ok(days.get(prefix).cloned().flatten()));
            match entry
                .and_then(|e| e.context("archive not published yet"))
                .and_then(|e| reimport_from_archive(dir, db, dict, persisted, o, h, Some(e)))
            {
                Ok(()) => eprintln!(
                    "{}",
                    json!({"rebuilt_from_archive": name, "tag": tag,
                        "seconds": t0.elapsed().as_secs_f64()})
                ),
                Err(e) => rebuild::State::load(dir).failed(dir, h, &tag, &e, now_ms()),
            }
            // Spaced from its end, failed or not. Errors are logged: the
            // pass goes on to the retention.
            if let Err(e) = rebuild::stamp(dir, now_ms()) {
                eprintln!(
                    "{}",
                    json!({"rebuild_state_error": "rebuild_last_ms", "error": format!("{e:#}")})
                );
            }
        } else {
            reimport_from_archive(dir, db, dict, persisted, o, h, None)?;
            eprintln!("{}", json!({"repaired_from_archive": name}));
        }
    }
    // Rolling retention by whole UTC days.
    let keep_days = token_history::ingestion::retention_days(dir);
    prune_days(dir, db, dict, now_ms().div_euclid(HOUR_MS * 24) - keep_days)?;
    let (n, freed) = drop_old_sigs(dir, db, 2, now_ms())?;
    if n > 0 {
        eprintln!(
            "{}",
            json!({"signatures_dropped_hours": n, "bytes_freed": freed})
        );
    }
    Ok(())
}

struct Journal {
    file: File,
    buf: Vec<u8>,
    next_line: u64,
}
impl Journal {
    fn open(dir: &Path, hour: i64) -> Result<(Journal, Option<i64>)> {
        let path = dir
            .join("live")
            .join(format!("{}.jsonl.zst", hour_name(hour * HOUR_MS)));
        let (mut next_line, mut last_rx) = (0u64, None);
        if path.exists() {
            let mut good = Vec::new();
            let clean = read_journal(&path, &mut |v| {
                next_line = next_line.max(v["_liveLine"].as_u64().unwrap_or(0) + 1);
                last_rx = v["_receivedMs"].as_i64().max(last_rx);
                serde_json::to_writer(&mut good, &v)?;
                good.push(b'\n');
                Ok(())
            })?;
            if !clean {
                // Drop a frame cut by a crash: keep only the readable rows.
                // Several bounded frames, like live flushes: the serving index
                // decodes one frame per posting and caps a frame's raw size.
                let tmp = path.with_extension("tmp");
                let mut out = Vec::new();
                let mut rest = good.as_slice();
                while !rest.is_empty() {
                    let cut = rest
                        .iter()
                        .enumerate()
                        .skip((1 << 20).min(rest.len() - 1))
                        .find(|(_, b)| **b == b'\n')
                        .map_or(rest.len(), |(i, _)| i + 1);
                    out.extend(zstd::stream::encode_all(&rest[..cut], 3)?);
                    rest = &rest[cut..];
                }
                fs::write(&tmp, out)?;
                File::open(&tmp)?.sync_all()?;
                fs::rename(&tmp, &path)?;
            }
        }
        let file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        Ok((
            Journal {
                file,
                buf: Vec::new(),
                next_line,
            },
            last_rx,
        ))
    }
    fn flush(&mut self) -> Result<()> {
        if !self.buf.is_empty() {
            // One zstd frame per flush: a crash can only cut the last frame.
            self.file
                .write_all(&zstd::stream::encode_all(self.buf.as_slice(), 3)?)?;
            self.file.sync_data()?;
            self.buf.clear();
        }
        Ok(())
    }
}

/// Last reception time, persisted after each flush so that the downtime before
/// the next run is recorded as a gap.
fn save_rx(dir: &Path, rx: Option<i64>) -> Result<()> {
    if let Some(rx) = rx {
        let p = dir.join("live").join("last_rx");
        fs::write(p.with_extension("tmp"), rx.to_string())?;
        fs::rename(p.with_extension("tmp"), p)?;
    }
    Ok(())
}

fn record_gap(
    dir: &Path,
    db: &Connection,
    pending: &mut PendingGaps,
    from: i64,
    to: i64,
    reason: &str,
) -> Result<()> {
    if to > from {
        // Ask the writer to replace the touched hours by their archives.
        let lines: Vec<String> = (from.div_euclid(HOUR_MS)..=(to - 1).div_euclid(HOUR_MS))
            .map(|h| h.to_string())
            .collect();
        chain_backfill::append_lines(&dir.join("live").join("repair_requests"), &lines)?;
        pending.add(from, to, reason)?;
        pending.write(db)?;
        eprintln!(
            "{}",
            json!({"gap_ms": to - from, "from_ms": from, "to_ms": to, "reason": reason})
        );
    }
    Ok(())
}

/// How long the collector waits for the index's write lock per attempt. A
/// seal's transaction (or, in a store of the old layout, the materializer's
/// dictionary load) can hold it for long: waiting stopped the reception,
/// and the busy timeout ended the process (`database is locked`), then
/// every restart again.
const GAP_LOCK_WAIT: std::time::Duration = std::time::Duration::from_millis(200);

/// Gaps not yet in `gaps`, also in `live/pending_gaps.jsonl` until they are,
/// so that a stop before the write keeps them. Written once the index lock
/// is free, retried every second, never waited for.
struct PendingGaps {
    path: std::path::PathBuf,
    gaps: Vec<(i64, i64, String)>,
}

impl PendingGaps {
    fn load(dir: &Path) -> Result<Self> {
        let path = dir.join("live").join("pending_gaps.jsonl");
        let mut gaps = Vec::new();
        match fs::read_to_string(&path) {
            Ok(text) => {
                // A stop while appending can leave a torn last line.
                for v in text
                    .lines()
                    .filter_map(|l| serde_json::from_str::<Value>(l).ok())
                {
                    if let (Some(from), Some(to), Some(reason)) = (
                        v["from_ms"].as_i64(),
                        v["to_ms"].as_i64(),
                        v["reason"].as_str(),
                    ) {
                        gaps.push((from, to, reason.to_string()));
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        Ok(Self { path, gaps })
    }

    fn add(&mut self, from: i64, to: i64, reason: &str) -> Result<()> {
        let mut fd = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        // On its own line even after a torn one.
        writeln!(
            fd,
            "\n{}",
            json!({"from_ms": from, "to_ms": to, "reason": reason})
        )?;
        fd.sync_all()?;
        self.gaps.push((from, to, reason.to_string()));
        Ok(())
    }

    /// Writes the pending gaps in one transaction; the index busy leaves them
    /// pending (`Ok`). A gap already there (written before a stop that kept
    /// the file) is not added twice.
    fn write(&mut self, db: &Connection) -> Result<()> {
        if self.gaps.is_empty() {
            return Ok(());
        }
        let result = (|| -> rusqlite::Result<()> {
            db.execute_batch("BEGIN IMMEDIATE")?;
            for (from, to, reason) in &self.gaps {
                db.execute(
                    "INSERT INTO gaps SELECT ?1,?2,?3 WHERE NOT EXISTS
                     (SELECT 1 FROM gaps WHERE from_ms=?1 AND to_ms=?2 AND reason=?3)",
                    params![from, to, reason],
                )?;
            }
            db.execute_batch("COMMIT")
        })();
        if let Err(error) = result {
            // A failed COMMIT leaves the transaction open: never kept.
            if !db.is_autocommit() {
                db.execute_batch("ROLLBACK")?;
            }
            let error = anyhow::Error::from(error);
            if live_archives::is_busy(&error) {
                return Ok(());
            }
            return Err(error.context("recording a live gap"));
        }
        self.gaps.clear();
        match fs::remove_file(&self.path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
            _ => Ok(()),
        }
    }
}

struct Journals {
    open: BTreeMap<i64, Journal>,
}
impl Journals {
    fn flush_all(&mut self) -> Result<()> {
        for j in self.open.values_mut() {
            j.flush()?;
        }
        Ok(())
    }
    /// Closes hours past their grace period; returns true if any closed.
    fn close_expired(&mut self, now: i64) -> Result<bool> {
        let expired: Vec<i64> = self
            .open
            .keys()
            .copied()
            .filter(|h| now >= (h + 1) * HOUR_MS + GRACE_MS)
            .collect();
        for h in &expired {
            self.open.remove(h).unwrap().flush()?;
        }
        Ok(!expired.is_empty())
    }
}

/// Live ingestion from the PumpAPI WebSocket into the THP2 store, with a
/// one-time catch-up from archives up to a handoff hour. Single writer.
fn live(dir: &Path, a: &Args) -> Result<()> {
    // First thing: sidecar services mount these sub-directories (Docker subpath),
    // which must exist before they start.
    fs::create_dir_all(dir.join(token_history::order::ORDER_DIR))?;
    fs::create_dir_all(dir.join(token_history::thp2::DERIVED_DIR))?;
    fs::create_dir_all(dir.join(token_history::quotes::QUOTES_DIR))?;
    fs::create_dir_all(dir.join(token_history::transfers::TRANSFERS_DIR))?;
    fs::create_dir_all(dir.join(token_history::transfers::BURNS_DIR))?;
    // A transfer journal frame cut by a crash hides the frames appended
    // after it: cut back to the complete frames before any append.
    for p in token_history::transfers::repair_live_transfers(dir)? {
        eprintln!(
            "{}",
            json!({"live_transfers_repaired": p.display().to_string()})
        );
    }
    let url = a
        .opt("--url")
        .unwrap_or("wss://stream.pumpapi.io/")
        .to_owned();
    let max_seconds: u64 = a.num("--max-seconds", u64::MAX)?;
    let started = Instant::now();
    fs::create_dir_all(dir.join("live"))?;
    let lock = dir.join("live").join("run.lock");
    // OS lock: released by the kernel when the process dies, so a crash never
    // blocks the automatic restart.
    let _lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock)?;
    _lock
        .try_lock()
        .map_err(|_| anyhow::anyhow!("another live ingester holds {}", lock.display()))?;
    // Before any connection of the collector to the index, the
    // materializer not started yet (other writers: the write lock).
    fs::create_dir_all(dir.join(token_history::index_file::DIR))?;
    let _ = token_history::index_file::sweep_temp(dir);
    migrate_to_wal(dir);
    let db = open_index(dir)?;
    // Handoff fixed once: next full hour with at least 2 minutes of margin.
    let hp = dir.join("live").join("handoff_ms");
    let handoff: i64 = match fs::read_to_string(&hp) {
        Ok(s) => s.trim().parse()?,
        Err(_) => {
            let b = (now_ms() + 2 * 60_000).div_euclid(HOUR_MS) * HOUR_MS + HOUR_MS;
            fs::write(&hp, b.to_string())?;
            b
        }
    };
    eprintln!(
        "{}",
        json!({"handoff_ms": handoff, "handoff_hour": hour_name(handoff)})
    );
    let saved_rx: Option<i64> = fs::read_to_string(dir.join("live").join("last_rx"))
        .ok()
        .and_then(|s| s.trim().parse().ok());
    let mut js = Journals {
        open: BTreeMap::new(),
    };
    let mut journal_rx = None;
    for e in fs::read_dir(dir.join("live"))? {
        let n = e?.file_name().to_string_lossy().into_owned();
        if let Some(h) = n.strip_suffix(".jsonl.zst") {
            let h = hour_id(h)?;
            if now_ms() < (h + 1) * HOUR_MS + GRACE_MS {
                let (j, rx) = Journal::open(dir, h)?;
                journal_rx = journal_rx.max(rx);
                js.open.insert(h, j);
            }
        }
    }
    // Live data covers from the handoff; before it, the archives do. A gap is
    // only recorded once live data exists.
    let mut last_rx = journal_rx.max(saved_rx);
    drop(db);
    let mut writer = live_writer::Process::spawn(dir, a)?;
    let term = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGTERM, term.clone())?;
    signal_hook::flag::register(signal_hook::consts::SIGINT, term.clone())?;
    let open_list = |js: &Journals| -> Vec<i64> {
        let mut v: Vec<i64> = js.open.keys().copied().collect();
        // The current hour is always open even before its first event.
        v.push(now_ms().div_euclid(HOUR_MS));
        v.sort_unstable();
        v.dedup();
        v
    };
    writer.send(&open_list(&js))?;
    let gdb = token_history::index_file::open_write(dir)?;
    gdb.busy_timeout(GAP_LOCK_WAIT)?;
    let mut pending = PendingGaps::load(dir)?;
    pending.write(&gdb)?;
    let (mut received, mut kept, mut duplicates, mut before_handoff, mut late) =
        (0u64, 0u64, 0u64, 0u64, 0u64);
    let mut recent: HashMap<[u8; 32], i64> = HashMap::new();
    // Old `add` / `remove` copies of `changeLiquidity` rows (until 2026-12-01).
    let mut twins = token_history::pumpapi::LiquidityTwins::default();
    let mut liquidity_copies = 0u64;
    let mut backoff = 1u64;
    let mut last_log = Instant::now();
    let mut last_flush = Instant::now();
    let mut reason = String::from("ingester not running");
    'session: while started.elapsed().as_secs() < max_seconds && !term.load(Ordering::Relaxed) {
        writer.check()?;
        let (mut ws, _) = match tungstenite::connect(url.as_str()) {
            Ok(x) => x,
            Err(e) => {
                reason = format!("connect failed: {e}");
                eprintln!(
                    "{}",
                    json!({"connect_error": e.to_string(), "retry_s": backoff})
                );
                std::thread::sleep(std::time::Duration::from_secs(backoff));
                backoff = (backoff * 2).min(30);
                continue;
            }
        };
        let timeout = Some(std::time::Duration::from_secs(1));
        match ws.get_mut() {
            tungstenite::stream::MaybeTlsStream::Rustls(s) => {
                s.get_mut().set_read_timeout(timeout)?
            }
            tungstenite::stream::MaybeTlsStream::Plain(s) => s.set_read_timeout(timeout)?,
            _ => {}
        }
        eprintln!("{}", json!({"connected": url}));
        let mut first = true;
        let mut silent = Instant::now();
        loop {
            if started.elapsed().as_secs() >= max_seconds || term.load(Ordering::Relaxed) {
                break 'session;
            }
            // Periodic work: flush (one frame per second), close expired hours.
            if last_flush.elapsed().as_secs() >= 1 {
                writer.check()?;
                js.flush_all()?;
                save_rx(dir, last_rx)?;
                pending.write(&gdb)?;
                last_flush = Instant::now();
                if js.close_expired(now_ms())? {
                    writer.send(&open_list(&js))?;
                }
                if last_log.elapsed().as_secs() >= 60 {
                    last_log = Instant::now();
                    eprintln!(
                        "{}",
                        json!({"received": received, "kept": kept, "duplicates": duplicates,
                        "before_handoff": before_handoff, "late": late, "liquidity_copies": liquidity_copies,
                        "open_hours": js.open.len()})
                    );
                }
            }
            let msg = match ws.read() {
                Ok(m) => m,
                Err(tungstenite::Error::Io(e))
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    if silent.elapsed().as_secs() >= 30 {
                        reason = "no message for 30 s".into();
                        break;
                    }
                    continue;
                }
                Err(e) => {
                    reason = format!("read error: {e}");
                    break;
                }
            };
            let data = match msg {
                tungstenite::Message::Binary(b) => b.to_vec(),
                tungstenite::Message::Text(t) => t.as_str().as_bytes().to_vec(),
                tungstenite::Message::Close(_) => {
                    reason = "closed by server".into();
                    break;
                }
                _ => continue,
            };
            let rx = now_ms();
            silent = Instant::now();
            backoff = 1;
            if first {
                // Only a gap inside the live period matters; before the handoff
                // the archives cover the data.
                if let Some(l) = last_rx.filter(|l| *l >= handoff - HANDOFF_WINDOW_MS) {
                    record_gap(dir, &gdb, &mut pending, l, rx, &reason)?;
                }
                first = false;
            }
            last_rx = Some(rx);
            let v: Value = serde_json::from_slice(&data).context("invalid WS JSON")?;
            let events = match v {
                Value::Array(a) => a,
                v => vec![v],
            };
            let mut live_transfers: BTreeMap<i64, Vec<token_history::transfers::TransferRow>> =
                BTreeMap::new();
            for mut row in events {
                received += 1;
                if !token_history::pumpapi::accept_row(&row) {
                    let ts_rows = token_history::transfers::extract_pumpapi_transfers(&row);
                    if ts_rows.is_empty() {
                        continue;
                    }
                    let ts = row["timestamp"].as_i64().unwrap_or(rx);
                    if ts < handoff - HANDOFF_WINDOW_MS {
                        continue;
                    }
                    // A reconnect replays events: the same 2-minute window
                    // as trades drops the repeats.
                    let k: [u8; 32] = Sha256::digest(serde_json::to_vec(&row)?).into();
                    if recent.insert(k, rx).is_some_and(|t| rx - t < 120_000) {
                        duplicates += 1;
                        continue;
                    }
                    // Hour as trades: a transfer too late for its hour goes to
                    // the oldest open hour, never to an hour being sealed.
                    let mut h = ts.max(handoff).div_euclid(HOUR_MS);
                    if !js.open.contains_key(&h) && rx >= (h + 1) * HOUR_MS + GRACE_MS {
                        late += 1;
                        h = js
                            .open
                            .keys()
                            .next()
                            .copied()
                            .unwrap_or(rx.div_euclid(HOUR_MS));
                    }
                    live_transfers.entry(h).or_default().extend(ts_rows);
                    continue;
                }
                if twins.is_copy(&row) {
                    liquidity_copies += 1;
                    continue;
                }
                let ts = row["timestamp"].as_i64().unwrap_or(rx);
                if ts < handoff - HANDOFF_WINDOW_MS {
                    before_handoff += 1;
                    continue;
                }
                let o2 = row.as_object_mut().context("event object")?;
                ensure!(
                    !o2.contains_key("_liveLine")
                        && !o2.contains_key("_receivedMs")
                        && !o2.contains_key("_archiveLine")
                        && !o2.contains_key("_namesTruncated"),
                    "reserved provenance key"
                );
                // Names stay in the journal (the open hour reads them); the
                // seal moves them into `tokens.t2`.
                let hops = token_history::pumpapi::project(o2);
                // Exact duplicates of the projected event within 2 minutes are dropped.
                let h: [u8; 32] = Sha256::digest(serde_json::to_vec(&row)?).into();
                if recent.insert(h, rx).is_some_and(|t| rx - t < 120_000) {
                    duplicates += 1;
                    continue;
                }
                // Hour by event timestamp, like the archives; the handoff window
                // belongs to the first live hour.
                let mut hour = ts.max(handoff).div_euclid(HOUR_MS);
                if !js.open.contains_key(&hour) && rx >= (hour + 1) * HOUR_MS + GRACE_MS {
                    // Too late for its hour: kept in the oldest open hour.
                    late += 1;
                    hour = js
                        .open
                        .keys()
                        .next()
                        .copied()
                        .unwrap_or(rx.div_euclid(HOUR_MS));
                }
                // The row's router hops go with its hour's transfers.
                if !hops.is_empty() {
                    live_transfers.entry(hour).or_default().extend(hops);
                }
                if let std::collections::btree_map::Entry::Vacant(e) = js.open.entry(hour) {
                    let (j, _) = Journal::open(dir, hour)?;
                    e.insert(j);
                }
                let j = js.open.get_mut(&hour).unwrap();
                let o2 = row.as_object_mut().unwrap();
                o2.insert("_liveLine".into(), j.next_line.into());
                o2.insert("_receivedMs".into(), rx.into());
                j.next_line += 1;
                serde_json::to_writer(&mut j.buf, &row)?;
                j.buf.push(b'\n');
                kept += 1;
            }
            for (h, rows) in live_transfers {
                if let Err(e) = token_history::transfers::append_live_transfers(dir, h, &rows) {
                    eprintln!("{}", json!({"live_transfer_write_error": format!("{e:#}")}));
                }
            }
            if recent.len() > 400_000 {
                recent.retain(|_, t| rx - *t < 120_000);
            }
        }
        js.flush_all()?;
        save_rx(dir, last_rx)?;
        eprintln!("{}", json!({"disconnected": reason, "retry_s": backoff}));
        std::thread::sleep(std::time::Duration::from_secs(backoff));
        backoff = (backoff * 2).min(30);
    }
    // The time until the next run is recorded as a gap by that run.
    js.flush_all()?;
    save_rx(dir, last_rx)?;
    pending.write(&gdb)?;
    drop(writer);
    println!(
        "{}",
        json!({"received": received, "kept": kept, "duplicates": duplicates,
        "before_handoff": before_handoff, "late": late, "seconds": started.elapsed().as_secs_f64()})
    );
    Ok(())
}

/// Removes whole hours from a store (index rows, blocks, token rows, data
/// files). An hour sealed into a whole-day `token_days` row of index version
/// 0 has its curve minutes cut instead: only valid when no event of the hour
/// lies outside it (checked).
fn remove_hours(dir: &Path, names: &[String]) -> Result<()> {
    let mut s = Store::open(dir)?;
    // Per hour and mint, the rejected operations the hour counted in a
    // whole-day row (its minutes go; so must its share of the counter).
    let mut skipped: HashMap<(i64, u32), u64> = HashMap::new();
    for name in names {
        let hour = hour_id(name)?;
        let whole_day: bool = in_read_tx(&s.db, || {
            Ok(s.db.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM {} WHERE day=?1 AND hod=-1)",
                    TokenLayout::of(&s.db)?.blocks()
                ),
                [hour.div_euclid(24)],
                |r| r.get(0),
            )?)
        })?;
        if !whole_day {
            continue;
        }
        let nblocks: u32 =
            s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
                r.get(0)
            })?;
        for b in 0..nblocks {
            for row in s.block(hour, b)?.1.to_vec() {
                let t = row["timestamp"].as_i64().context("timestamp")?;
                ensure!(
                    t.div_euclid(HOUR_MS) == hour,
                    "{name} holds an event outside its hour; minute cut would be wrong"
                );
                if let Some(id) = s.id(mint_key(&row))? {
                    let mut c = Curves::default();
                    c.add_row(&row);
                    *skipped.entry((hour, id)).or_default() += c.skipped_ops;
                }
            }
        }
    }
    drop(s);
    let db = token_history::index_file::open_write(dir)?;
    let t = rusqlite::Transaction::new_unchecked(&db, rusqlite::TransactionBehavior::Immediate)?;
    let layout = TokenLayout::of(&t)?;
    for name in names {
        let hour = hour_id(name)?;
        let (day, hod) = (hour.div_euclid(24), hour.rem_euclid(24) as u64);
        // Whole days of an index version 0: the hour's entries and minutes cut.
        // The hour's own rows go after the commit, once it is hidden.
        let (m0, m1) = ((hour * 60) as u32, (hour * 60 + 60) as u32);
        let toks: Vec<(u32, Vec<u8>, Vec<u8>)> = t
            .prepare(&format!(
                "SELECT mint,blocks,curves FROM {} WHERE day=?1 AND hod=-1",
                layout.rows()
            ))?
            .query_map([day], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<Result<_, _>>()?;
        for (mint, blob, curves) in toks {
            let entries = parse_entries(&blob, 4)?;
            if !entries.iter().any(|e| e[0] == hod) {
                continue;
            }
            let mut nb = Vec::new();
            for e in entries.iter().filter(|e| e[0] != hod) {
                for x in e {
                    put_uint(&mut nb, *x);
                }
            }
            let mut c = Curves::decode(&curves)?;
            for s in c.series.values_mut() {
                s.minutes.retain(|m, _| *m < m0 || *m >= m1);
            }
            c.series.retain(|_, s| !s.minutes.is_empty());
            c.skipped_ops = c
                .skipped_ops
                .saturating_sub(skipped.get(&(hour, mint)).copied().unwrap_or(0));
            if nb.is_empty() {
                token_history::thp2::delete_token_row(&t, layout, (mint, day, -1))?;
            } else {
                put_token_row(&t, layout, (mint, day, -1), &nb, &c.encode()?)?;
            }
        }
        t.execute("DELETE FROM blocks WHERE hour=?1", [hour])?;
        t.execute("DELETE FROM hours WHERE hour=?1", [hour])?;
        // The day's index removed before the rows go, or, when it cannot
        // be, every index made untrusted by this commit.
        token_history::wallet_day_index::invalidate(dir, hour).commit_with(&t)?;
    }
    t.commit()?;
    for name in names {
        let hour = hour_id(name)?;
        delete_token_hour(&db, hour.div_euclid(24), hour.rem_euclid(24))?;
        // Again once the rows are gone (an index a builder published in
        // between covers an hour no longer stored: harmless, tidied). The
        // hour's next seal removes the index or bumps the epoch itself.
        let _ = token_history::wallet_day_index::invalidate(dir, hour);
        remove_hour_dir(&dir.join("hours").join(name))?;
        token_history::order::remove_order(dir, name);
        token_history::thp2::remove_derived(dir, name);
        token_history::thp2::remove_hour_sidecars(dir, name);
    }
    println!("{}", json!({"removed_hours": names}));
    Ok(())
}

/// `history2 tx-hours OUT [--hours H,..] [--force]`: writes `tx.t2`
/// (transaction ids) of stored hours from their stored signatures or
/// current `order.t2`, nothing else (`upgrade-hours` does it too, with the
/// rest of storage v2). Newest first; hours with a current `tx.t2` are
/// skipped unless `--force`.
fn tx_hours(dir: &Path, a: &Args) -> Result<()> {
    let s = Store::open(dir)?;
    let force = a.0.iter().any(|x| x == "--force");
    let only: Option<Vec<i64>> = a
        .opt("--hours")
        .map(|v| v.split(',').map(hour_id).collect::<Result<_>>())
        .transpose()?;
    let mut hours: Vec<i64> = s.hours.keys().copied().collect();
    hours.sort_unstable_by(|x, y| y.cmp(x));
    for hour in hours {
        if only.as_ref().is_some_and(|o| !o.contains(&hour)) {
            continue;
        }
        let Some(row) = token_history::thp2::hour_row(&s.db, hour)? else {
            continue;
        };
        if !force && !token_history::tx::needs_derive(dir, &row) {
            continue;
        }
        let t = Instant::now();
        let st = token_history::tx::derive_hour(dir, hour)?;
        let bytes = token_history::tx::TxFile::current(dir, &row)?.map(|f| f.bytes());
        eprintln!(
            "{}",
            json!({"tx": row.name, "rows": row.rows, "stats": st, "bytes": bytes,
                "seconds": t.elapsed().as_secs_f64()})
        );
    }
    Ok(())
}

fn main() -> Result<()> {
    let v: Vec<String> = std::env::args().collect();
    let a = Args(v.clone());
    match v.get(1).map(String::as_str) {
        Some("build") if v.len() >= 4 => build(
            Path::new(&v[2]),
            Path::new(&v[3]),
            Opts {
                block_rows: a.num("--block-rows", 2048)?,
                max_block_rows: a.num("--max-block-rows", MAX_BLOCK_ROWS)?,
                level: a.num("--level", 9)?,
                sig_bytes: a.num("--sig-bytes", SIG)?,
                workers: a.num("--workers", 3)?,
                hours: a.num("--hours", usize::MAX)?,
            },
        ),
        Some("token") if v.len() >= 4 => token(Path::new(&v[2]), &v[3], &a),
        Some("curve") if v.len() >= 4 => curve(Path::new(&v[2]), &v[3], &a),
        Some("verify") if v.len() >= 3 => verify(Path::new(&v[2]), v.get(3).map(Path::new)),
        Some("top") if v.len() >= 3 => top(Path::new(&v[2]), &a),
        Some("drop-sigs") if v.len() >= 3 => drop_sigs(Path::new(&v[2]), &a),
        Some("live") if v.len() >= 3 => live(Path::new(&v[2]), &a),
        Some("materialize") if v.len() >= 3 => live_writer::run(Path::new(&v[2]), &a),
        Some("names-from-archives") if v.len() >= 3 => names_from_archives(Path::new(&v[2]), &a),
        Some("compare-archive") if v.len() >= 5 => {
            compare_archive(Path::new(&v[2]), &v[3], Path::new(&v[4]))
        }
        Some("remove-hours") if v.len() >= 4 => remove_hours(Path::new(&v[2]), &v[3..]),
        Some("upgrade-hours" | "build-wallet-files") if v.len() >= 3 => {
            maintenance::build_wallet_files(Path::new(&v[2]), &a)
        }
        Some("order-hours") if v.len() >= 3 => order::order_hours(Path::new(&v[2]), &a),
        Some("tx-hours") if v.len() >= 3 => tx_hours(Path::new(&v[2]), &a),
        Some("split-token-rows") if v.len() >= 3 => {
            maintenance::split_token_rows(Path::new(&v[2]), &a)
        }
        Some("recompress") if v.len() >= 3 => maintenance::recompress(Path::new(&v[2]), &a),
        Some("build-wallet-days") if v.len() >= 3 => {
            maintenance::build_wallet_days(Path::new(&v[2]), &a)
        }
        Some("fill-hour-bounds") if v.len() >= 3 => {
            maintenance::fill_hour_bounds(Path::new(&v[2]), &a)
        }
        Some("drop-wallet-tables") if v.len() >= 3 => {
            maintenance::drop_wallet_tables(Path::new(&v[2]), &a)
        }
        Some("recurve-hours") if v.len() >= 3 => maintenance::recurve_hours(Path::new(&v[2]), &a),
        Some("chain-backfill") if v.len() >= 3 => chain_backfill::run(Path::new(&v[2]), &a),
        Some("chain-candidates") => chain_backfill::candidates(&a),
        Some("chain-repair") if v.len() >= 3 => chain_repair::run(Path::new(&v[2]), &a),
        Some("rebuild-hours") if v.len() >= 3 => rebuild::run(Path::new(&v[2]), &a),
        _ => bail!(
            "usage: history2 build THP1_DATASET NEW_OUT [--block-rows N] [--max-block-rows N] [--level L] [--workers W] [--hours N]\n\
             | token OUT MINT [--since-ms T] [--until-ms T] [--limit N]\n\
             | curve OUT MINT [--bucket-secs S] [--since-ms T] [--until-ms T]\n\
             | top OUT [--limit N]\n\
             | drop-sigs OUT [--keep-hours 2] [--now-ms T]\n\
             | live OUT [--url WSS] [--max-seconds N] [--archive-workers N]\n\
             | verify OUT [THP1_DATASET]\n\
             | upgrade-hours OUT [--workers N] [--max-hours N] [--force]   (alias build-wallet-files)\n\
             | recompress OUT [--max-hours N]\n\
             | build-wallet-days OUT [--workers N] [--force] [--partial]\n\
             | fill-hour-bounds OUT [--workers N] [--max-hours N]\n\
             | names-from-archives OUT [--hours NAMES] [--max-hours N] [--force] [--work DIR]\n\
             | tx-hours OUT [--hours NAMES] [--force]\n\
             | order-hours OUT [--hours NAMES] [--max-hours N] [--loop SECS] [--oldest-first] [--force] [--fetchers N] [--portal URL | --saved FILES]\n\
             | split-token-rows OUT [--max-rows N] [--max-bytes B] [--max-batches N]\n\
             | drop-wallet-tables OUT [--force]\n\
             | recurve-hours OUT [--wait-lock-secs S]\n\
             | chain-backfill OUT (--candidates FILE | --from-order HOURS | --apply-only) [--collect-only] [--dry-run] [--no-request] [--work DIR] [--rpc-interval-ms MS] [--max-pages N] [--archive-cache-gb G] [--apply-hours FROM,TO] [--archive-files NAME=PATH,..]\n\
             | chain-candidates --census gaps.csv [--summary summary.json]\n\
             | chain-repair OUT [--loop SECS] [--requests-per-hour N] [--pool-hours H] [--settle-min M] [--archive-cache-gb G]   (TOKEN_HISTORY_CHAIN_REPAIR=on)\n\
             | chain-backfill OUT --validate N --hours NAME [--every K] [--archive-files NAME=PATH]\n\
             | rebuild-hours OUT --from YYYY-MM-DD-HH --to YYYY-MM-DD-HH --id ID [--dry-run]"
        ),
    }
}

#[cfg(test)]
mod addr_dict_tests {
    use super::*;

    #[test]
    fn ids_keys_removal_and_long_keys() {
        let mut d = AddrDict::default();
        let a = [7u8; 32];
        let z = [0u8; 32];
        assert_eq!(d.id_or_insert(&a), 0);
        assert_eq!(d.id_or_insert(b"x"), 1);
        assert_eq!(d.id_or_insert(&z), 2);
        assert_eq!(d.id_or_insert(&a), 0);
        assert_eq!(d.id_or_insert(b"x"), 1);
        assert_eq!(d.id_or_insert(&z), 2);
        assert_eq!(d.key(1), Some(&b"x"[..]));
        assert_eq!(d.flat_from(1), &[0u8; 64][..]);
        for i in 0..10_000u32 {
            let mut k = [1u8; 32];
            k[..4].copy_from_slice(&i.to_le_bytes());
            assert_eq!(d.id_or_insert(&k), 3 + i);
        }
        // Removed: the bytes stay at their id, a new id when seen again.
        d.remove(&a);
        d.remove(b"x");
        assert_eq!(d.key(0), Some(&a[..]));
        assert_eq!(d.get_id(&a), None);
        assert_eq!(d.id_or_insert(&a), 10_003);
        assert_eq!(d.id_or_insert(b"x"), 10_004);
        let mut e: Vec<_> = d.entries().map(|(k, id)| (k.to_vec(), id)).collect();
        e.sort();
        assert_eq!(e.len(), 10_003);
        assert!(e.contains(&(a.to_vec(), 10_003)) && !e.contains(&(a.to_vec(), 0)));
    }

    /// The live transfers of a sealed hour: the handoff hour drops those of
    /// archive hour `b - 1`, untracked mints are dropped, the journal goes
    /// once the file is written and stays when it could not be.
    #[test]
    fn live_transfers_seal_dedups_the_handoff_and_keeps_the_journal_on_error() -> Result<()> {
        use token_history::transfers::*;
        let tmp = tempfile::tempdir()?;
        let d = tmp.path();
        let (a, b_mint) = (
            "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E",
            "Ffhmu4ax9KhXoRqLEh4D754XwbpbGtuzCrwZssegrtHe",
        );
        let dict: Dict = Mutex::new(AddrDict::default());
        dict.lock()
            .unwrap()
            .id_or_insert(&bs58::decode(a).into_vec()?);
        let t = |sig: &str, mint: &str| TransferRow {
            slot: 1,
            time_ms: 1,
            mint: mint.into(),
            from: "W1".into(),
            to: "W2".into(),
            amount: "1".into(),
            signer: None,
            signature: Some(sig.into()),
            kind: None,
        };
        let hb = 500_000i64;
        write_transfers_file(&transfers_path(d, hb - 1), vec![t("s1", a)], 3)?;
        append_live_transfers(d, hb, &[t("s1", a), t("s2", a), t("s3", b_mint)])?;
        // The hour's directory cannot be made: the journal stays.
        let tdir = transfers_path(d, hb).parent().unwrap().to_owned();
        fs::create_dir_all(tdir.parent().unwrap())?;
        fs::write(&tdir, b"x")?;
        assert!(seal_live_transfers(d, hb, hb, None, &dict, 3).is_err());
        assert!(live_transfers_path(d, hb).exists());
        fs::remove_file(&tdir)?;
        seal_live_transfers(d, hb, hb, None, &dict, 3)?;
        assert!(!live_transfers_path(d, hb).exists());
        let got = read_all_transfers(d, hb)?;
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].signature.as_deref(), Some("s2"));
        // Nothing left to do: no journal.
        seal_live_transfers(d, hb, hb, None, &dict, 3)?;
        assert_eq!(read_all_transfers(d, hb)?.len(), 1);
        Ok(())
    }

    #[test]
    fn reopen_restores_the_dictionary() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let d = tmp.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24;
        let rows = storage_v2_tests::rows(base, 30, 0);
        storage_v2_tests::add(d, &db, &dict, &mut persisted, base, &rows)?;
        let before: Vec<_> = {
            let g = dict.lock().unwrap();
            let mut v: Vec<_> = g.entries().map(|(k, id)| (k.to_vec(), id)).collect();
            v.sort();
            v
        };
        assert!(!before.is_empty());
        drop((db, dict));
        let (_db, dict2, n) = open_rw(d)?;
        assert_eq!(n, persisted);
        let g = dict2.lock().unwrap();
        let mut after: Vec<_> = g.entries().map(|(k, id)| (k.to_vec(), id)).collect();
        after.sort();
        assert_eq!(before, after);
        Ok(())
    }
}

#[cfg(test)]
mod storage_v2_tests {
    use super::*;
    use rusqlite::OptionalExtension;
    use token_history::serve::{http::parse_query, query};

    fn wallet(i: u8) -> String {
        bs58::encode([i; 32]).into_string()
    }
    /// Wallet 3 is in every row (active from 20 rows), wallets 1 and 2 in
    /// every other one; every 5th operation of wallet 3 is rejected.
    pub(super) fn rows(hour: i64, n: u64, variant: u64) -> Vec<Value> {
        (0..n)
            .map(|i| {
                let buy = !(i + variant).is_multiple_of(3);
                let side = if buy { "buy" } else { "sell" };
                json!({"mint":bs58::encode([(10 + i % 7) as u8; 32]).into_string(),"pool":"pump-amm",
                    "quoteMint":token_history::serve::ops::SOL_MINT,"decimals":6,"block":1,
                    "signature":bs58::encode([(i % 200) as u8 + 1; 64]).into_string(),
                    "timestamp":hour*HOUR_MS+(i as i64)*1000,"_archiveLine":i,"action":side,"price":"0.5",
                    "txSigner":wallet(1 + (i % 2) as u8),
                    "breakdown":[{"action":side,"trader":wallet(1 + (i % 2) as u8),"tokenAmount":(i+variant+1).to_string(),"quoteAmount":"0.001"},
                                 {"action":"buy","trader":wallet(3),"tokenAmount":"1","quoteAmount":if i.is_multiple_of(5) {"x"} else {"0.5"}}]})
            })
            .collect()
    }
    fn opts() -> Opts {
        Opts {
            block_rows: 4,
            max_block_rows: 8,
            level: 1,
            sig_bytes: SIG,
            workers: 1,
            hours: usize::MAX,
        }
    }
    pub(super) fn add(
        dir: &Path,
        db: &Connection,
        dict: &Dict,
        persisted: &mut usize,
        hour: i64,
        rows: &[Value],
    ) -> Result<()> {
        let r = seal_hour(
            dir,
            &hour_name(hour * HOUR_MS),
            "{}".into(),
            Some(rows.len() as u64),
            &opts(),
            dict,
            &mut |emit| {
                for r in rows {
                    emit(r.clone())?;
                }
                Ok(())
            },
        )?;
        append_hour(dir, db, dict, persisted, &r)
    }
    fn all_pages(dir: &Path, w: &str, buys: bool, since: i64, limit: usize) -> Result<Vec<Value>> {
        let mut p = parse_query(&format!(
            "since_ms={since}&until_ms={}&limit={limit}&allow_partial=true",
            since + 3 * 24 * 3_600_000
        ));
        let mut out = Vec::new();
        loop {
            let mut s = Store::snapshot(dir)?;
            let mut v = if buys {
                query::wallet_buys(&mut s, w, &p)?
            } else {
                query::wallet_operations(&mut s, w, &p)?
            };
            v.as_object_mut().unwrap().remove("workCost");
            let next = v["nextCursor"].as_str().map(str::to_owned);
            out.push(v);
            match next {
                Some(c) => p.insert("cursor".into(), c),
                None => break,
            };
        }
        Ok(out)
    }
    fn every_page(dir: &Path, since: i64) -> Result<Vec<Vec<Value>>> {
        let mut v = Vec::new();
        for w in [wallet(1), wallet(2), wallet(3), wallet(4)] {
            for buys in [false, true] {
                for limit in [1, 4, 1000] {
                    v.push(all_pages(dir, &w, buys, since, limit)?);
                }
            }
        }
        Ok(v)
    }
    fn wallet_files(dir: &Path) -> Result<BTreeMap<String, Vec<u8>>> {
        let mut out = BTreeMap::new();
        for e in fs::read_dir(dir.join("hours"))? {
            let p = e?.path().join(wallet_file::NAME);
            if p.exists() {
                out.insert(p.display().to_string(), fs::read(&p)?);
            }
        }
        Ok(out)
    }
    /// Every hour's wallet file is current and equals its rebuild from blocks.
    fn exact(dir: &Path) -> Result<()> {
        let s = Store::open(dir)?;
        for &h in s.hours.keys() {
            assert!(wallet_file::matches_blocks(&s, h)?, "hour {h}");
        }
        Ok(())
    }

    /// `derived/<hour>/` (thp2-derived's pre-decoded columns) goes with the
    /// hour's rows: seal and repair, `remove-hours`, retention, a blocks
    /// file relocated, and the start sweep (an orphan, a build left over).
    /// The content hash a derived file records is the same for the same
    /// rows whatever the seal, another for other rows.
    #[test]
    fn derived_dirs_follow_the_hours_and_content_hashes_their_rows() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24;
        let derived = |h: i64| {
            d.join(token_history::thp2::DERIVED_DIR)
                .join(hour_name(h * HOUR_MS))
        };
        let put = |h: i64| -> Result<()> {
            fs::create_dir_all(derived(h))?;
            fs::write(derived(h).join("cols.t2"), b"columns")?;
            Ok(())
        };
        let hash = |h: i64| -> Option<Vec<u8>> {
            db.query_row("SELECT content_hash FROM hours WHERE hour=?1", [h], |r| {
                r.get(0)
            })
            .unwrap()
        };
        for (h, n) in [(base, 23), (base + 1, 17), (base + 24, 9)] {
            add(d, &db, &dict, &mut persisted, h, &rows(h, n, 0))?;
            put(h)?;
        }
        let first = hash(base + 1).expect("sealed with a content hash");
        assert_eq!(first.len(), 32);
        // A new seal of the hour (a repair writes one) removes it first, and
        // hashes the same rows the same.
        let again = rows(base + 1, 17, 0);
        let r = seal_hour(
            d,
            &hour_name((base + 1) * HOUR_MS),
            "{}".into(),
            Some(again.len() as u64),
            &opts(),
            &dict,
            &mut |emit| {
                for r in &again {
                    emit(r.clone())?;
                }
                Ok(())
            },
        )?;
        assert!(!derived(base + 1).exists());
        assert_eq!(r.content_hash.as_slice(), first.as_slice());
        put(base + 1)?;
        // remove-hours, then the same rows (same hash), then other rows.
        remove_hours(d, &[hour_name((base + 1) * HOUR_MS)])?;
        assert!(!derived(base + 1).exists());
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base + 1,
            &rows(base + 1, 17, 0),
        )?;
        assert_eq!(hash(base + 1).as_ref(), Some(&first));
        remove_hours(d, &[hour_name((base + 1) * HOUR_MS)])?;
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base + 1,
            &rows(base + 1, 17, 1),
        )?;
        assert_ne!(hash(base + 1).as_ref(), Some(&first));
        put(base + 1)?;
        // A blocks file found again (relocation): derived again.
        let h1 = d.join("hours").join(hour_name((base + 1) * HOUR_MS));
        let file: String = db.query_row(
            "SELECT blocks_file FROM hours WHERE hour=?1",
            [base + 1],
            |r| r.get(0),
        )?;
        fs::copy(h1.join(&file), h1.join("blocks.moved.t2"))?;
        // The hour's transfers and burns: kept by a relocation (only the
        // block files move; the transfers have no other source).
        let sidecar = |h: i64| {
            (
                token_history::transfers::transfers_path(d, h),
                token_history::transfers::burns_path(d, h),
            )
        };
        let (tp, bp) = sidecar(base + 1);
        token_history::transfers::write_transfers_file(&tp, Vec::new(), 3)?;
        token_history::transfers::write_burns_file(&bp, 1, 2, Vec::new(), 3)?;
        assert!(maintenance::relocate_blocks(
            d,
            &db,
            base + 1,
            "blocks.moved.t2"
        )?);
        assert!(!derived(base + 1).exists());
        assert!(tp.exists() && bp.exists());
        put(base + 1)?;
        // Retention drops the first day, its derived files with it, and its
        // transfers and burns.
        prune_days(d, &db, &dict, base / 24 + 1)?;
        assert!(!derived(base).exists() && !derived(base + 1).exists());
        assert!(!tp.exists() && !bp.exists());
        assert!(derived(base + 24).join("cols.t2").exists());
        // The start sweep: an orphan and a stale build (only once stale).
        let orphan = derived(base + 48);
        fs::create_dir_all(&orphan)?;
        let building = derived(base + 24).join(token_history::thp2::DERIVED_BUILDING);
        fs::write(&building, b"partial")?;
        let snap_building = derived(base + 24).join(token_history::thp2::SNAP_BUILDING);
        fs::write(&snap_building, b"partial")?;
        maintenance::sweep_hours(d, &db)?;
        assert!(orphan.exists() && building.exists() && snap_building.exists());
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3 * 3600);
        for p in [&orphan, &building, &snap_building] {
            fs::File::options()
                .write(true)
                .open(p)
                .or_else(|_| fs::File::open(p))?
                .set_modified(old)?;
        }
        maintenance::sweep_hours(d, &db)?;
        assert!(!orphan.exists() && !building.exists() && !snap_building.exists());
        assert!(derived(base + 24).join("cols.t2").exists());
        Ok(())
    }

    /// `hours.content_hash` is added to an index without it, of version 1
    /// or 2, in place: rows kept, NULL for the hours sealed before (derived
    /// files then record none), idempotent.
    #[test]
    fn content_hash_is_added_to_older_indexes() -> Result<()> {
        for version in [1, 2] {
            let dir = tempfile::tempdir()?;
            let d = dir.path();
            let (db, dict, mut persisted) = open_rw(d)?;
            let base = 500_000 * 24;
            add(d, &db, &dict, &mut persisted, base, &rows(base, 5, 0))?;
            db.execute_batch(&format!(
                "ALTER TABLE hours DROP COLUMN content_hash; PRAGMA user_version={version}"
            ))?;
            let col = |db: &Connection| -> bool {
                db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('hours') WHERE name='content_hash')",
                    [],
                    |r| r.get(0),
                )
                .unwrap()
            };
            assert!(!col(&db));
            token_history::thp2::ensure_content_hash(&db)?;
            token_history::thp2::ensure_content_hash(&db)?;
            assert!(col(&db));
            let (rows_, hash): (i64, Option<Vec<u8>>) = db.query_row(
                "SELECT rows, content_hash FROM hours WHERE hour=?1",
                [base],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!((rows_, hash), (5, None), "version {version}");
            let v: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
            assert_eq!(v, version);
        }
        Ok(())
    }

    #[test]
    fn sealing_repair_retention_and_rebuild_keep_wallet_files_exact() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24; // day start
        for (h, n) in [(base, 23), (base + 1, 17), (base + 24, 9)] {
            add(d, &db, &dict, &mut persisted, h, &rows(h, n, 0))?;
        }
        exact(d)?;
        // A seal writes the file a rebuild from the blocks writes, byte for byte.
        let sealed = wallet_files(d)?;
        assert_eq!(sealed.len(), 3);
        let s = Store::open(d)?;
        let first = s.hour_files(base)?.unwrap();
        let wf = wallet_file::current(&first, d)?.unwrap();
        assert_eq!((wf.wallets, wf.entries), (3, 23 + 23));
        assert_eq!(wf.copied, 23, "only wallet 3 is active");
        for &h in s.hours.keys() {
            wallet_file::build_from_blocks(&s, h, wallet_file::LEVEL)?.unwrap();
        }
        drop(s);
        assert_eq!(wallet_files(d)?, sealed);

        // Same pages through the wallet files and through the block scan.
        let since = base * HOUR_MS;
        let with_files = every_page(d, since)?;
        for p in sealed.keys() {
            fs::remove_file(p)?;
        }
        assert_eq!(every_page(d, since)?, with_files);
        // Provider order across hours and pages: (hour, line, op) strictly increasing.
        for pages in &with_files {
            let keys: Vec<(String, u64)> = pages
                .iter()
                .flat_map(|v| v["items"].as_array().unwrap().clone())
                .map(|x| {
                    let ord = x["order"]["ord"].as_str().unwrap().to_owned();
                    let mut k = ord.split(':').map(|n| n.parse::<u64>().unwrap());
                    let h = k.next().unwrap();
                    (
                        format!("{h:012}"),
                        k.next().unwrap() * 1000 + k.next().unwrap(),
                    )
                })
                .collect();
            assert!(keys.windows(2).all(|w| w[0] < w[1]), "{keys:?}");
        }
        // Wallet 3's rejected operations are counted on both paths.
        assert!(
            with_files
                .iter()
                .flatten()
                .any(|v| v["coverage"]["normalizationSkipped"].as_u64() > Some(0))
        );

        // Rebuild: resumable (an interrupted run leaves hours to do), idempotent.
        let a = |extra: &[&str]| {
            let mut v = vec![
                "history2".to_owned(),
                "build-wallet-files".into(),
                d.display().to_string(),
            ];
            v.extend(extra.iter().map(|x| x.to_string()));
            Args(v)
        };
        // Leftovers of an interrupted build are ignored and replaced.
        let h0 = d.join("hours").join(hour_name(base * HOUR_MS));
        fs::write(h0.join("wallets.build.t2.tmp"), b"partial")?;
        fs::write(h0.join("wallets.build.spill.tmp"), b"partial")?;
        maintenance::build_wallet_files(d, &a(&["--max-hours", "1"]))?;
        assert_eq!(wallet_files(d)?.len(), 1);
        maintenance::build_wallet_files(d, &a(&["--workers", "2"]))?;
        assert_eq!(wallet_files(d)?, sealed);
        maintenance::build_wallet_files(d, &a(&[]))?;
        assert_eq!(wallet_files(d)?, sealed);
        assert!(!h0.join("wallets.build.spill.tmp").exists());
        exact(d)?;

        // Hour repair: removal then a different content for the same hour.
        remove_hours(d, &[hour_name((base + 1) * HOUR_MS)])?;
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base + 1,
            &rows(base + 1, 11, 1),
        )?;
        exact(d)?;
        // A file built for the replaced content is stale, not served.
        let h1 = d.join("hours").join(hour_name((base + 1) * HOUR_MS));
        let s = Store::open(d)?;
        let files = s.hour_files(base + 1)?.unwrap();
        assert!(wallet_file::current(&files, d)?.is_some());
        db.execute("UPDATE hours SET receipt='other' WHERE hour=?1", [base + 1])?;
        let files = s.hour_files(base + 1)?.unwrap();
        assert!(wallet_file::current(&files, d)?.is_none());
        db.execute("UPDATE hours SET receipt='{}' WHERE hour=?1", [base + 1])?;
        assert!(h1.join(wallet_file::NAME).exists());
        drop(s);

        // Retention drops the first day only, files included (`order.t2` of
        // `history2 order-hours` too).
        let order = token_history::order::ORDER_FILE;
        let odir = |h: i64| token_history::order::order_hour_dir(d, &hour_name(h * HOUR_MS));
        for h in [base, base + 1, base + 24] {
            fs::create_dir_all(odir(h))?;
            fs::write(odir(h).join(order), b"order")?;
        }
        // One written before order/ existed, in the hour's directory.
        fs::write(h1.join(order), b"old order of h1")?;
        prune_days(d, &db, &dict, base / 24 + 1)?;
        assert_eq!(wallet_files(d)?.len(), 1);
        assert!(!h0.exists() && !h1.exists());
        assert!(!odir(base).exists() && !odir(base + 1).exists());
        assert!(odir(base + 24).join(order).exists());
        fs::remove_dir_all(odir(base + 24))?;
        exact(d)?;
        Ok(())
    }

    #[test]
    fn wallet_day_indexes_follow_seals_repairs_recompression_and_retention() -> Result<()> {
        use token_history::wallet_day_index::{self as days, DayIndex};
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24; // day start
        let day = base / 24;
        for h in (base..base + 24).chain([base + 24, base + 25]) {
            add(
                d,
                &db,
                &dict,
                &mut persisted,
                h,
                &rows(h, 3 + (h % 4) as u64, 0),
            )?;
        }
        let mut seen = maintenance::DaysSeen::default();
        let publisher = days::Publisher::spawn()?;
        let step = |seen: &mut maintenance::DaysSeen| {
            maintenance::wallet_days_step(d, &db, seen, &publisher)
        };
        // The collector's thread builds the complete day only; then nothing to do.
        let mut background = maintenance::WalletDays::default();
        assert!(background.start(d));
        background.wait();
        assert!(days::path(d, day).exists() && !days::path(d, day + 1).exists());
        assert!(!step(&mut seen)?, "current");
        assert!(!step(&mut seen)?, "checked once for these revisions");
        assert!(!step(&mut seen)?);
        let current = || days::is_current(d, &db, day, &days::day_rows(&db, day).unwrap());
        assert!(current());
        // Its content: the wallets of each hour's `wallets.t2`.
        let s = Store::open(d)?;
        let mut want: std::collections::BTreeMap<u32, u32> = Default::default();
        for h in base..base + 24 {
            let f = s.hour_files(h)?.unwrap();
            for w in wallet_file::current(&f, d)?.unwrap().wallet_ids()? {
                *want.entry(w).or_default() |= 1 << (h - base);
            }
        }
        let idx = DayIndex::open(d, day)?.unwrap();
        assert_eq!(idx.all()?, want.into_iter().collect::<Vec<_>>());
        assert_eq!(idx.tables.covered, days::ALL_HOURS);
        // Recompression keeps the hours' revisions: still current.
        maintenance::recompress_hour(d, &db, base + 3, maintenance::COLD_LEVEL)?.unwrap();
        assert!(current());
        assert!(!step(&mut seen)?);
        // A `wallets.t2` rebuilt from the blocks drops the index; rebuilt.
        wallet_file::build_from_blocks(&s, base + 4, wallet_file::LEVEL)?.unwrap();
        assert!(!days::path(d, day).exists());
        assert!(step(&mut seen)?);
        assert!(current());
        // A repair: the removal drops the index, the day is incomplete
        // (nothing built), then sealed anew with other rows: rebuilt.
        remove_hours(d, &[hour_name((base + 5) * HOUR_MS)])?;
        assert!(!days::path(d, day).exists());
        assert!(!step(&mut seen)?);
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base + 5,
            &rows(base + 5, 9, 1),
        )?;
        assert!(!current());
        assert!(step(&mut seen)?);
        assert!(current());
        // An hour whose revision changed (re-sealed in place): stale, rebuilt.
        db.execute("UPDATE hours SET receipt='other' WHERE hour=?1", [base + 6])?;
        assert!(!current());
        wallet_file::build_from_blocks(&s, base + 6, wallet_file::LEVEL)?.unwrap();
        assert!(step(&mut seen)?);
        assert!(current());
        drop(s);
        // By hand: the complete day is current, the other one incomplete
        // unless `--partial`.
        let a = |extra: &[&str]| {
            let mut v = vec![
                "history2".to_owned(),
                "build-wallet-days".into(),
                d.display().to_string(),
            ];
            v.extend(extra.iter().map(|x| x.to_string()));
            Args(v)
        };
        let before = fs::metadata(days::path(d, day))?.modified()?;
        maintenance::build_wallet_days(d, &a(&[]))?;
        assert!(!days::path(d, day + 1).exists());
        assert_eq!(fs::metadata(days::path(d, day))?.modified()?, before);
        maintenance::build_wallet_days(d, &a(&["--partial", "--workers", "2"]))?;
        let partial = DayIndex::open(d, day + 1)?.unwrap();
        assert_eq!(
            (partial.tables.covered, partial.tables.flags),
            (0b11, days::PARTIAL)
        );
        maintenance::build_wallet_days(d, &a(&["--force"]))?;
        assert!(current());
        // Retention drops the first day's index with its hours.
        prune_days(d, &db, &dict, day + 1)?;
        assert!(!d.join(days::DIR).join(days::day_name(day)).exists());
        assert!(days::path(d, day + 1).exists());
        Ok(())
    }

    #[test]
    fn recompression_is_atomic_keeps_rows_cursors_and_wallet_files() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        // Old enough to be cold.
        let base = (now_ms() / HOUR_MS / 24 - 5) * 24;
        for (h, n) in [(base, 40), (base + 1, 25)] {
            add(d, &db, &dict, &mut persisted, h, &rows(h, n, 0))?;
        }
        let since = base * HOUR_MS;
        let before_pages = every_page(d, since)?;
        let cursor = {
            let mut s = Store::snapshot(d)?;
            let p = parse_query(&format!(
                "since_ms={since}&until_ms={}&limit=3&allow_partial=true",
                since + 2 * HOUR_MS
            ));
            query::wallet_operations(&mut s, &wallet(3), &p)?["nextCursor"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let rows_of = |hour: i64| -> Result<Vec<Value>> {
            let mut s = Store::open(d)?;
            let n: u32 =
                s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
                    r.get(0)
                })?;
            let mut v = Vec::new();
            for b in 0..n {
                v.extend(s.block(hour, b)?.1.iter().cloned());
            }
            Ok(v)
        };
        let before_rows = (rows_of(base)?, rows_of(base + 1)?);
        let revision = Store::open(d)?.hour_revision(base)?;
        // A reader that planned the hour and opened its blocks file before
        // the recompression keeps reading consistent bytes.
        let held = Store::open(d)?.hour_files(base)?.unwrap();
        // An interrupted recompression left a temporary file: swept once stale.
        let h0 = d.join("hours").join(hour_name(base * HOUR_MS));
        let stale = h0.join("blocks-z19-dead.t2.tmp");
        fs::write(&stale, b"partial")?;
        File::options()
            .write(true)
            .open(&stale)?
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(7200))?;
        let original = fs::read(h0.join("blocks.t2"))?;
        let mut failures = maintenance::Failures::default();
        assert!(maintenance::recompress_step(d, &db, &mut failures)?);
        assert!(maintenance::recompress_step(d, &db, &mut failures)?);
        assert!(
            !maintenance::recompress_step(d, &db, &mut failures)?,
            "nothing left"
        );
        let cold = blocks_file(&db, base)?;
        assert!(cold.starts_with(maintenance::COLD_PREFIX), "{cold}");
        assert!(!h0.join("blocks.t2").exists());
        assert!(h0.join(&cold).exists());
        let raw = held.raw_block(&held.blocks[0])?;
        assert_eq!(packed2::row_count(&raw)?, held.blocks[0].rows as usize);
        assert_eq!((rows_of(base)?, rows_of(base + 1)?), before_rows);
        assert_eq!(Store::open(d)?.hour_revision(base)?, revision);
        let s = Store::open(d)?;
        let wf = wallet_file::current(&s.hour_files(base)?.unwrap(), d)?.unwrap();
        assert_eq!(wf.level, maintenance::COLD_LEVEL);
        drop(s);
        exact(d)?;
        assert_eq!(every_page(d, since)?, before_pages);
        // A cursor taken before stays valid (same content revision).
        let mut p = parse_query(&format!(
            "since_ms={since}&until_ms={}&limit=3&allow_partial=true",
            since + 2 * HOUR_MS
        ));
        p.insert("cursor".into(), cursor);
        query::wallet_operations(&mut Store::snapshot(d)?, &wallet(3), &p)?;
        // A crash after the commit left the old file: removed at the next
        // startup, however fresh (no rewrite can be in flight then), since
        // the file the index names is there.
        fs::write(h0.join("blocks.t2"), b"old")?;
        assert_eq!(
            maintenance::sweep_hours(d, &db)?.files,
            2,
            "old file, stale tmp"
        );
        assert!(!h0.join("blocks.t2").exists() && !stale.exists());

        // Power loss before the new name reached the disk: the index names
        // the recompressed file, which is gone, and blocks.t2 is still there.
        // Nothing is deleted; the hour is pointed back at blocks.t2 and reads
        // the same.
        fs::remove_file(h0.join(&cold))?;
        fs::write(h0.join("blocks.t2"), &original)?;
        let swept = maintenance::sweep_hours(d, &db)?;
        assert_eq!((swept.relocated, swept.incidents, swept.files), (1, 0, 0));
        assert!(h0.join("blocks.t2").exists());
        assert_eq!(rows_of(base)?, before_rows.0);
        assert_eq!(every_page(d, since)?, before_pages);
        // Neither file usable: an incident, both kept, nothing deleted.
        fs::remove_file(h0.join("blocks.t2"))?;
        fs::write(h0.join(&cold), b"not the hour")?;
        let swept = maintenance::sweep_hours(d, &db)?;
        assert_eq!((swept.relocated, swept.incidents), (0, 1));
        assert!(h0.join(&cold).exists());
        // The hour can still be repaired: removed, then sealed again.
        fs::write(h0.join("blocks.t2"), &original)?;
        remove_hours(d, &[hour_name(base * HOUR_MS)])?;
        add(d, &db, &dict, &mut persisted, base, &rows(base, 40, 0))?;
        assert_eq!(rows_of(base)?, before_rows.0);
        exact(d)?;
        Ok(())
    }

    /// Rewrites a stored hour in the encoding of older binaries: frames of
    /// its blocks and of its `wallets.t2` name every address of the key
    /// table by its id in `addrs.bin`, under a `blocks-z19-` name (an hour
    /// recompressed before inline frames). Same rows, same revision.
    fn make_legacy(d: &Path, db: &Connection, hour: i64) -> Result<String> {
        let ids: HashMap<Vec<u8>, u32> = db
            .prepare("SELECT addr,id FROM keys")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?;
        let mut lookup = |k: &[u8; 32]| ids.get(k.as_slice()).copied();
        let s = Store::open(d)?;
        let plan = s.hour_files(hour)?.unwrap();
        let hdir = d.join("hours").join(&plan.name);
        let name = "blocks-z19-legacy.t2".to_owned();
        let mut out = Vec::new();
        let mut locs = Vec::new();
        for b in &plan.blocks {
            let rows = packed2::decode(&plan.raw_block(b)?)?;
            let frame = packed2::encode_with(&rows, &mut lookup)?;
            assert!(packed2::decode(&frame).is_err(), "frame names global ids");
            let c = zstd::bulk::compress(&frame, maintenance::COLD_LEVEL)?;
            locs.push((b.id, out.len() as u64, c.len() as u64));
            out.extend(c);
        }
        fs::write(hdir.join(&name), &out)?;
        let external = |e: u32| s.address(e);
        let w = hdir.join(wallet_file::NAME);
        let legacy = hdir.join("wallets.legacy.t2");
        wallet_file::legacy_copy(&w, &legacy, &mut lookup, &external)?;
        fs::rename(&legacy, &w)?;
        let wf = wallet_file::WalletFile::open(&w)?;
        assert!(!wf.inline);
        assert!(packed2::decode(&wf.frame(0)?).is_err());
        for (id, offset, length) in locs {
            db.execute(
                "UPDATE blocks SET offset=?3, length=?4 WHERE hour=?1 AND id=?2",
                params![hour, id, offset, length],
            )?;
        }
        db.execute(
            "UPDATE hours SET blocks_file=?2, data_bytes=?3 WHERE hour=?1",
            params![hour, name, out.len() as u64],
        )?;
        fs::remove_file(hdir.join(&plan.row.blocks_file))?;
        Ok(name)
    }

    #[test]
    fn upgrade_hours_converts_old_cold_hours_inline_in_parallel_once() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = (now_ms() / HOUR_MS / 24 - 5) * 24;
        let hours = [base, base + 1, base + 2];
        for (k, &h) in hours.iter().enumerate() {
            add(
                d,
                &db,
                &dict,
                &mut persisted,
                h,
                &rows(h, 20 + 7 * k as u64, 0),
            )?;
        }
        let since = base * HOUR_MS;
        let pages = every_page(d, since)?;
        let all = all_rows(d)?;
        let revisions: Vec<_> = hours
            .iter()
            .map(|&h| Store::open(d)?.hour_revision(h))
            .collect::<Result<_>>()?;
        for &h in &hours {
            make_legacy(d, &db, h)?;
        }
        let args = |v: &[&str]| Args(v.iter().map(|s| s.to_string()).collect());
        // The collector's step in flight (lock held): upgrade-hours does not
        // start beside it; while upgrade-hours runs, the step does nothing.
        let lock = maintenance::try_upgrade_lock(d)?.unwrap();
        assert!(maintenance::build_wallet_files(d, &args(&["--wait-lock-secs", "0"])).is_err());
        let mut failures = maintenance::Failures::default();
        assert!(!maintenance::recompress_step(d, &db, &mut failures)?);
        drop(lock);
        maintenance::build_wallet_files(d, &args(&["--workers", "3"]))?;
        let s = Store::open(d)?;
        for (&h, rev) in hours.iter().zip(&revisions) {
            let plan = s.hour_files(h)?.unwrap();
            assert!(
                plan.row.blocks_file.starts_with(maintenance::COLD_PREFIX),
                "{}",
                plan.row.blocks_file
            );
            for b in &plan.blocks {
                packed2::decode(&plan.raw_block(b)?)?;
            }
            let wf = wallet_file::current(&plan, d)?.unwrap();
            assert!(wf.inline && wf.level == maintenance::COLD_LEVEL);
            assert_eq!(&s.hour_revision(h)?, rev);
        }
        drop(s);
        assert_eq!(all_rows(d)?, all);
        assert_eq!(every_page(d, since)?, pages);
        exact(d)?;
        // Nothing left: neither the collector's step nor a second run
        // changes a file.
        let snapshot = || -> Result<Vec<String>> {
            let mut v = Vec::new();
            for &h in &hours {
                for e in fs::read_dir(d.join("hours").join(hour_name(h * HOUR_MS)))? {
                    let e = e?;
                    v.push(format!(
                        "{} {}",
                        e.file_name().to_string_lossy(),
                        e.metadata()?.len()
                    ));
                }
            }
            v.sort();
            Ok(v)
        };
        let before = (snapshot()?, wallet_files(d)?);
        assert!(!maintenance::recompress_step(d, &db, &mut failures)?);
        maintenance::build_wallet_files(d, &args(&["--workers", "3"]))?;
        assert_eq!((snapshot()?, wallet_files(d)?), before, "idempotent");
        Ok(())
    }

    #[test]
    fn inline_frames_read_like_external_ones_and_old_cold_hours_migrate_once() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = (now_ms() / HOUR_MS / 24 - 5) * 24;
        for (h, n) in [(base, 40), (base + 1, 25)] {
            add(d, &db, &dict, &mut persisted, h, &rows(h, n, 0))?;
        }
        // A new seal writes every frame inline: readable without addrs.bin.
        {
            let s = Store::open(d)?;
            for h in [base, base + 1] {
                let plan = s.hour_files(h)?.unwrap();
                for b in &plan.blocks {
                    packed2::decode(&plan.raw_block(b)?)?;
                }
                let wf = wallet_file::current(&plan, d)?.unwrap();
                assert!(wf.inline);
                for i in 0..wf.frame_count() as u32 {
                    packed2::decode(&wf.frame(i)?)?;
                }
            }
        }
        let since = base * HOUR_MS;
        let rows_of = |hour: i64| -> Result<Vec<Value>> {
            let mut s = Store::open(d)?;
            let n: u32 =
                s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
                    r.get(0)
                })?;
            let mut v = Vec::new();
            for b in 0..n {
                v.extend(s.block(hour, b)?.1.iter().cloned());
            }
            Ok(v)
        };
        let pages = every_page(d, since)?;
        let rows_before = rows_of(base)?;
        let revision = Store::open(d)?.hour_revision(base)?;
        // Hour `base` as an older binary left it (external ids, cold, z19):
        // every read is the same.
        let legacy = make_legacy(d, &db, base)?;
        assert_eq!(rows_of(base)?, rows_before);
        assert_eq!(every_page(d, since)?, pages);
        assert_eq!(Store::open(d)?.hour_revision(base)?, revision);
        exact(d)?;
        // A migration that fails (addrs.bin unreadable, as for a crash before
        // the commit) leaves the old hour in place, readable.
        let addrs = fs::read(d.join("addrs.bin"))?;
        fs::write(d.join("addrs.bin"), [])?;
        let mut failures = maintenance::Failures::default();
        assert!(maintenance::recompress_step(d, &db, &mut failures)?);
        assert_eq!(blocks_file(&db, base)?, legacy);
        let h0 = d.join("hours").join(hour_name(base * HOUR_MS));
        let names = |dir: &Path| -> Result<Vec<String>> {
            let mut v: Vec<String> = fs::read_dir(dir)?
                .map(|e| Ok(e?.file_name().to_string_lossy().into_owned()))
                .collect::<Result<_>>()?;
            v.sort();
            Ok(v)
        };
        assert!(
            !names(&h0)?
                .iter()
                .any(|n| n.ends_with(".tmp") || n.contains("recompress")),
            "{:?}",
            names(&h0)?
        );
        fs::write(d.join("addrs.bin"), &addrs)?;
        assert_eq!(rows_of(base)?, rows_before);
        // The background recompression migrates it (and the other hour),
        // then has nothing left: done once.
        let mut failures = maintenance::Failures::default();
        while maintenance::recompress_step(d, &db, &mut failures)? {}
        for h in [base, base + 1] {
            let f = blocks_file(&db, h)?;
            assert!(f.starts_with(maintenance::COLD_PREFIX), "{f}");
        }
        assert!(!h0.join(&legacy).exists());
        let s = Store::open(d)?;
        let plan = s.hour_files(base)?.unwrap();
        for b in &plan.blocks {
            packed2::decode(&plan.raw_block(b)?)?;
        }
        let wf = wallet_file::current(&plan, d)?.unwrap();
        assert!(wf.inline && wf.level == maintenance::COLD_LEVEL);
        for i in 0..wf.frame_count() as u32 {
            packed2::decode(&wf.frame(i)?)?;
        }
        drop(s);
        assert_eq!(rows_of(base)?, rows_before);
        assert_eq!(every_page(d, since)?, pages);
        assert_eq!(Store::open(d)?.hour_revision(base)?, revision);
        exact(d)?;
        let files = (names(&h0)?, wallet_files(d)?);
        assert!(!maintenance::recompress_step(d, &db, &mut failures)?);
        assert_eq!((names(&h0)?, wallet_files(d)?), files, "idempotent");
        Ok(())
    }

    #[test]
    fn the_background_recompression_never_holds_back_the_sealing_loop() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = (now_ms() / HOUR_MS / 24 - 5) * 24;
        add(d, &db, &dict, &mut persisted, base, &rows(base, 30, 0))?;
        // The index locked by someone else: the step waits on it, the loop
        // does not.
        let other = Connection::open(d.join("index.sqlite"))?;
        other.execute_batch("BEGIN EXCLUSIVE")?;
        let mut bg = maintenance::Background::default();
        let t = Instant::now();
        assert!(bg.start(d));
        assert!(!bg.start(d), "one step at a time");
        assert!(t.elapsed() < std::time::Duration::from_secs(1));
        other.execute_batch("COMMIT")?;
        bg.wait();
        let cold = blocks_file(&db, base)?;
        assert!(cold.starts_with(maintenance::COLD_PREFIX), "{cold}");
        exact(d)?;
        Ok(())
    }

    #[test]
    fn a_failing_recompression_is_skipped_and_later_hours_go_on() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = (now_ms() / HOUR_MS / 24 - 5) * 24;
        for (h, n) in [(base, 30), (base + 1, 25)] {
            add(d, &db, &dict, &mut persisted, h, &rows(h, n, 0))?;
        }
        // The oldest hour's blocks file is damaged: its recompression fails.
        let h0 = d.join("hours").join(hour_name(base * HOUR_MS));
        fs::write(h0.join("blocks.t2"), b"damaged")?;
        let mut failures = maintenance::Failures::default();
        assert!(maintenance::recompress_step(d, &db, &mut failures)?);
        assert!(maintenance::recompress_step(d, &db, &mut failures)?);
        let files: Vec<String> = db
            .prepare("SELECT blocks_file FROM hours ORDER BY hour")?
            .query_map([], |r| r.get(0))?
            .collect::<Result<_, _>>()?;
        assert_eq!(files[0], "blocks.t2");
        assert!(files[1].starts_with(maintenance::COLD_PREFIX));
        // Nothing else to do until the failed hour's retry time.
        assert!(!maintenance::recompress_step(d, &db, &mut failures)?);
        Ok(())
    }

    /// Measurement, not a check (ignored): seals two real hours as the
    /// materializer does into a copy of a production-sized index, with a
    /// reader polling the index meanwhile, then prunes a day.
    /// THP2_BENCH_SOURCE: store holding the real hours; THP2_BENCH_HOURS: two
    /// of its hours, `a,b`; THP2_BENCH_INDEX: index to copy (keys, token_days at
    /// production size); THP2_BENCH_DIR: new scratch directory (same disk).
    #[test]
    #[ignore]
    fn bench_seal_append_and_prune_on_a_production_sized_index() -> Result<()> {
        use std::{
            path::PathBuf,
            sync::{Arc, atomic::AtomicBool},
        };
        let env = |k: &str| std::env::var(k).with_context(|| k.to_owned());
        let src = PathBuf::from(env("THP2_BENCH_SOURCE")?);
        let out = PathBuf::from(env("THP2_BENCH_DIR")?);
        ensure!(!out.exists(), "THP2_BENCH_DIR must be new");
        fs::create_dir_all(&out)?;
        let t = Instant::now();
        fs::copy(env("THP2_BENCH_INDEX")?, out.join("index.sqlite"))?;
        fs::copy(src.join("addrs.bin"), out.join("addrs.bin"))?;
        fs::write(out.join("report.json"), r#"{"format":"THP2"}"#)?;
        eprintln!("{}", json!({"copied_seconds": t.elapsed().as_secs_f64()}));
        let t = Instant::now();
        let (db, dict, mut persisted) = open_rw(&out)?;
        let open_seconds = t.elapsed().as_secs_f64();
        // Hours of a day the index does not hold: the first one inserts the
        // day's token rows, the second updates them (the case of most hours).
        let last: i64 = db.query_row(
            &format!("SELECT max(day) FROM {}", TokenLayout::of(&db)?.blocks()),
            [],
            |r| r.get(0),
        )?;
        let opts = Opts {
            block_rows: 512,
            max_block_rows: MAX_BLOCK_ROWS,
            level: 9,
            sig_bytes: SIG,
            workers: 1,
            hours: usize::MAX,
        };
        // A reader polling like an API request: hour list, a token day row.
        let stop = Arc::new(AtomicBool::new(false));
        let base = Instant::now();
        let reader = {
            let (stop, path) = (stop.clone(), out.join("index.sqlite"));
            std::thread::spawn(move || -> Result<Vec<(f64, f64)>> {
                let c = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
                c.busy_timeout(std::time::Duration::from_secs(30))?;
                let mut lat = Vec::new();
                let mut i = 0u32;
                while !stop.load(Ordering::Relaxed) {
                    let t = Instant::now();
                    let at = base.elapsed().as_secs_f64();
                    c.execute_batch("BEGIN")?;
                    let _: i64 = c.query_row("SELECT count(*) FROM hours", [], |r| r.get(0))?;
                    let _: Option<Vec<u8>> = c
                        .query_row(
                            "SELECT blocks FROM token_blocks WHERE mint=?1 AND day=?2",
                            params![i.wrapping_mul(2_654_435_761) % 20_000_000, last],
                            |r| r.get(0),
                        )
                        .optional()?;
                    c.execute_batch("COMMIT")?;
                    lat.push((at, t.elapsed().as_secs_f64() * 1000.0));
                    i += 1;
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                Ok(lat)
            })
        };
        // Reads that started or ended inside each phase.
        let mut phases: Vec<(String, f64, f64)> = Vec::new();
        let summary = |lat: &[(f64, f64)], (a, b): (f64, f64)| {
            let mut v: Vec<f64> = lat
                .iter()
                .filter(|(at, ms)| *at <= b && at + ms / 1000.0 >= a)
                .map(|x| x.1)
                .collect();
            v.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let q = |p: f64| v.get(((v.len().max(1) - 1) as f64 * p) as usize).copied();
            json!({"reads": v.len(), "p50_ms": q(0.5), "p99_ms": q(0.99), "max_ms": q(1.0)})
        };
        let source = Store::open(&src)?;
        let mut report = Vec::new();
        for (k, real) in env("THP2_BENCH_HOURS")?.split(',').enumerate() {
            let real_hour = hour_id(real)?;
            let hour = (last + 1) * 24 + 10 + k as i64;
            let nblocks: u32 = source.db.query_row(
                "SELECT blocks FROM hours WHERE hour=?1",
                [real_hour],
                |r| r.get(0),
            )?;
            let t = Instant::now();
            let seal_from = base.elapsed().as_secs_f64();
            let mut feed_store = Store::open(&src)?;
            let r = seal_hour(
                &out,
                &hour_name(hour * HOUR_MS),
                "{}".into(),
                None,
                &opts,
                &dict,
                &mut |emit| {
                    for b in 0..nblocks {
                        for row in feed_store.block(real_hour, b)?.1.to_vec() {
                            emit(row)?;
                        }
                    }
                    Ok(())
                },
            )?;
            let seal_seconds = t.elapsed().as_secs_f64();
            phases.push((
                format!("seal {real}"),
                seal_from,
                base.elapsed().as_secs_f64(),
            ));
            let t = Instant::now();
            let a = base.elapsed().as_secs_f64();
            append_hour(&out, &db, &dict, &mut persisted, &r)?;
            phases.push((format!("append {real}"), a, base.elapsed().as_secs_f64()));
            report.push(
                json!({"hour": real, "rows": r.rows, "blocks": r.blocks.len(),
                "blocks_bytes": r.data_bytes, "wallet_file": format!("{:?}", r.wallet_file),
                "seal_seconds": seal_seconds, "wallet_file_seconds": r.wallet_file_seconds,
                "append_seconds": t.elapsed().as_secs_f64()}),
            );
        }
        let first: i64 = db.query_row(
            &format!("SELECT min(day) FROM {}", TokenLayout::of(&db)?.blocks()),
            [],
            |r| r.get(0),
        )?;
        // An hour of the oldest day, so that retention has a day to drop.
        db.execute(
            HOURS_INSERT,
            params![
                first * 24,
                hour_name(first * 24 * HOUR_MS),
                0,
                0,
                0,
                0,
                "{}",
                None::<i64>,
                None::<i64>,
                None::<i64>,
                None::<Vec<u8>>
            ],
        )?;
        let t = Instant::now();
        let a = base.elapsed().as_secs_f64();
        prune_days(&out, &db, &dict, first + 1)?;
        phases.push(("prune one day".into(), a, base.elapsed().as_secs_f64()));
        let prune_seconds = t.elapsed().as_secs_f64();
        stop.store(true, Ordering::Relaxed);
        let lat = reader.join().unwrap()?;
        let slow: Vec<Value> = lat
            .iter()
            .filter(|x| x.1 > 100.0)
            .map(|(at, ms)| json!({"at_s": at, "ms": ms}))
            .collect();
        let bounds: Vec<Value> = phases
            .iter()
            .map(|(n, a, b)| json!({"phase": n, "from_s": a, "to_s": b}))
            .collect();
        eprintln!("{}", json!({"slow_reads": slow, "phases": bounds}));
        let readers: Vec<Value> = phases
            .iter()
            .map(|(n, a, b)| json!({"phase": n, "seconds": b - a, "reader": summary(&lat, (*a, *b))}))
            .chain([json!({"phase": "whole run", "reader": summary(&lat, (0.0, f64::MAX))})])
            .collect();
        println!(
            "{}",
            json!({"open_rw_seconds": open_seconds, "hours": report, "prune_day_seconds": prune_seconds,
            "reader_latency": readers})
        );
        Ok(())
    }

    /// Every token row of an index, in key order, and the statements
    /// dropping its token tables.
    fn take_token_rows(db: &Connection) -> Result<(Vec<TokenRow>, &'static str)> {
        let layout = TokenLayout::of(db)?;
        let rows = db
            .prepare(&format!(
                "SELECT mint,day,hod,blocks,curves FROM {} ORDER BY mint,day,hod",
                layout.rows()
            ))?
            .query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect::<Result<_, _>>()?;
        Ok((
            rows,
            match layout {
                TokenLayout::Inline => "DROP TABLE token_days;",
                TokenLayout::Splitting => {
                    "DROP TABLE token_blocks; DROP TABLE token_curves; DROP TABLE token_days_v1;"
                }
                TokenLayout::Split => "DROP TABLE token_blocks; DROP TABLE token_curves;",
            },
        ))
    }

    /// Rewrites an index as version 1 had it: token rows inline in
    /// `token_days`.
    fn downgrade_to_v1(db: &Connection) -> Result<()> {
        let (rows, drop) = take_token_rows(db)?;
        db.execute_batch(&format!(
            "{drop}
             CREATE TABLE token_days(mint INTEGER NOT NULL, day INTEGER NOT NULL, hod INTEGER NOT NULL, blocks BLOB NOT NULL, curves BLOB NOT NULL, PRIMARY KEY(mint,day,hod)) WITHOUT ROWID;
             CREATE INDEX token_days_day ON token_days(day);
             PRAGMA user_version=1;"
        ))?;
        for (mint, day, hod, blocks, curves) in rows {
            put_token_row(db, TokenLayout::Inline, (mint, day, hod), &blocks, &curves)?;
        }
        Ok(())
    }

    /// Rewrites an index as version 0 had it: whole-day `token_days`, no
    /// `hours.blocks_file`.
    fn downgrade_to_v0(db: &Connection) -> Result<()> {
        let mut days: BTreeMap<(u32, i64), (Vec<u8>, Curves)> = BTreeMap::new();
        let (rows, drop) = take_token_rows(db)?;
        for (mint, day, _, blocks, curves) in rows {
            let e = days.entry((mint, day)).or_default();
            e.0.extend(blocks);
            e.1.merge(Curves::decode(&curves)?);
        }
        db.execute_batch(&format!(
            "{drop}
             CREATE TABLE token_days(mint INTEGER NOT NULL, day INTEGER NOT NULL, blocks BLOB NOT NULL, curves BLOB NOT NULL, PRIMARY KEY(mint,day)) WITHOUT ROWID;
             CREATE INDEX token_days_day ON token_days(day);
             ALTER TABLE hours DROP COLUMN blocks_file;
             PRAGMA user_version=0;"
        ))?;
        for ((mint, day), (blocks, curves)) in days {
            db.execute(
                "INSERT INTO token_days VALUES(?1,?2,?3,?4)",
                params![mint, day, blocks, curves.encode()?],
            )?;
        }
        Ok(())
    }

    /// One big mint (two rows in three) and five small ones.
    fn big_mint_rows(hour: i64, n: u64) -> Vec<Value> {
        rows(hour, n, 0)
            .into_iter()
            .enumerate()
            .map(|(i, mut r)| {
                if i % 3 != 0 {
                    r["mint"] = bs58::encode([99u8; 32]).into_string().into();
                }
                r
            })
            .collect()
    }

    /// Every row of every hour (signatures included), in provider order.
    fn all_rows(d: &Path) -> Result<Vec<Value>> {
        let mut s = Store::open(d)?;
        let mut hours: Vec<i64> = s.hours.keys().copied().collect();
        hours.sort_unstable();
        let mut v = Vec::new();
        for h in hours {
            let ids: Vec<u32> =
                s.db.prepare("SELECT id FROM blocks WHERE hour=?1 ORDER BY row_start")?
                    .query_map([h], |r| r.get(0))?
                    .collect::<Result<_, _>>()?;
            for b in ids {
                v.extend(s.block(h, b)?.1.iter().cloned());
            }
        }
        Ok(v)
    }

    /// Token pages and totals of every mint of the store.
    fn token_reads(d: &Path, since: i64) -> Result<Vec<Value>> {
        let s = Store::open(d)?;
        let mints: Vec<String> =
            s.db.prepare(&format!(
                "SELECT DISTINCT mint FROM {}",
                TokenLayout::of(&s.db)?.blocks()
            ))?
            .query_map([], |r| r.get::<_, u32>(0))?
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .map(|m| s.address(m))
            .collect::<Result<_>>()?;
        drop(s);
        let mut out = Vec::new();
        for m in mints {
            let mut p = parse_query(&format!(
                "since_ms={since}&until_ms={}&limit=4&allow_partial=true",
                since + 3 * 24 * 3_600_000
            ));
            loop {
                let mut v = query::token_operations(&mut Store::snapshot(d)?, &m, &p)?;
                v.as_object_mut().unwrap().remove("workCost");
                let next = v["nextCursor"].as_str().map(str::to_owned);
                v.as_object_mut().unwrap().remove("nextCursor");
                out.push(v);
                match next {
                    Some(c) => p.insert("cursor".into(), c),
                    None => break,
                };
            }
            out.push(query::token_totals(
                &mut Store::snapshot(d)?,
                &m,
                &Default::default(),
            )?);
        }
        Ok(out)
    }

    /// Wallet pages without cursors (a cut changes the hour's revision, so
    /// cursors differ; their pages do not).
    fn pages_without_cursors(d: &Path, since: i64) -> Result<Vec<Vec<Value>>> {
        let mut v = every_page(d, since)?;
        for pages in &mut v {
            for p in pages {
                p.as_object_mut().unwrap().remove("nextCursor");
            }
        }
        Ok(v)
    }

    #[test]
    fn tx_ids_of_an_hour_repaired_while_derived_are_not_installed() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let base = 500_000 * 24;
        let (db, dict, mut persisted) = open_rw(d)?;
        let mut rows = rows(base, 12, 0);
        for r in &mut rows {
            r.as_object_mut().unwrap().remove("signature");
        }
        add(d, &db, &dict, &mut persisted, base, &rows)?;
        let hdir = d.join("hours").join(hour_name(base * HOUR_MS));
        fs::remove_file(hdir.join(token_history::tx::TX_FILE)).ok();
        // The hour is repaired (new receipt) while its rows are read.
        let repaired = std::cell::Cell::new(false);
        let mut sig = |_: &Value| {
            if !repaired.replace(true) {
                Connection::open(d.join("index.sqlite"))
                    .unwrap()
                    .execute("UPDATE hours SET receipt='repaired' WHERE hour=?1", [base])
                    .unwrap();
            }
            Some([1u8; 64])
        };
        assert!(token_history::tx::derive_hour_with(d, base, &mut sig)?.is_none());
        assert!(!hdir.join(token_history::tx::TX_FILE).exists());
        // Unchanged meanwhile: installed.
        assert!(token_history::tx::derive_hour_with(d, base, &mut |_| Some([1u8; 64]))?.is_some());
        assert!(hdir.join(token_history::tx::TX_FILE).exists());
        Ok(())
    }

    #[test]
    fn token_metadata_comes_from_the_last_rows_after_a_re_cut() -> Result<()> {
        // One mint over two sealed blocks (8 and 3 rows, the first cut into
        // pieces numbered after the second): its latest metadata is that of
        // its last row, not of the piece with the highest block id.
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let base = 500_000 * 24;
        let (db, dict, mut persisted) = open_rw(d)?;
        let mut rows = rows(base, 11, 0);
        let mint = bs58::encode([99u8; 32]).into_string();
        for (i, r) in rows.iter_mut().enumerate() {
            r["mint"] = mint.clone().into();
            r["supply"] = (1000 + i as u64).to_string().into();
        }
        add(d, &db, &dict, &mut persisted, base, &rows)?;
        let blocks: u32 = db.query_row("SELECT count(*) FROM blocks", [], |r| r.get(0))?;
        assert_eq!(blocks, 2);
        let meta = |d: &Path| -> Result<Value> {
            Ok(query::token_totals(&mut Store::snapshot(d)?, &mint, &Default::default())?["metadata"].clone())
        };
        let before = meta(d)?;
        assert_eq!(before["supply"], "1010", "{before}");
        // Only the first block cut (the second is left as it is).
        let store = Store::open(d)?;
        maintenance::upgrade_hour_with(
            &store,
            &db,
            base,
            3,
            wallet_file::LEVEL,
            &Default::default(),
        )?
        .unwrap();
        let ids: Vec<(u32, u32)> = db
            .prepare("SELECT id,row_start FROM blocks WHERE hour=?1 ORDER BY id")?
            .query_map([base], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?;
        let last_by_id = ids.last().unwrap();
        let last_by_row = ids.iter().max_by_key(|b| b.1).unwrap();
        assert_ne!(
            last_by_id, last_by_row,
            "{ids:?}: highest id is not the last rows"
        );
        assert_eq!(meta(d)?, before);
        Ok(())
    }

    #[test]
    fn upgrade_hours_cuts_blocks_and_every_read_stays_the_same() -> Result<()> {
        for whole_days in [false, true] {
            let dir = tempfile::tempdir()?;
            let d = dir.path();
            let base = 500_000 * 24;
            {
                let (db, dict, mut persisted) = open_rw(d)?;
                for (h, n) in [(base, 60), (base + 1, 41), (base + 2, 7)] {
                    add(d, &db, &dict, &mut persisted, h, &big_mint_rows(h, n))?;
                }
                if whole_days {
                    downgrade_to_v0(&db)?;
                }
            }
            let (db, _dict, _persisted) = open_rw(d)?;
            let since = base * HOUR_MS;
            let (rows_before, pages, tokens) = (
                all_rows(d)?,
                pages_without_cursors(d, since)?,
                token_reads(d, since)?,
            );
            let max_rows: u32 = db.query_row("SELECT max(rows) FROM blocks", [], |r| r.get(0))?;
            assert_eq!(max_rows, 8, "sealed at 8 rows per mint and block");
            // One hour without its wallet file: built in the same pass.
            fs::remove_file(
                d.join("hours")
                    .join(hour_name((base + 1) * HOUR_MS))
                    .join(wallet_file::NAME),
            )?;
            let a = args(&[
                "history2",
                "upgrade-hours",
                "x",
                "--max-block-rows",
                "3",
                "--max-hours",
                "1",
            ]);
            maintenance::build_wallet_files(d, &a)?;
            assert!(
                !maintenance::needs_cut(&db, base + 2, 3)?,
                "newest hour first"
            );
            assert!(
                maintenance::needs_cut(&db, base, 3)?,
                "resumable: the rest is left"
            );
            let a = args(&["history2", "upgrade-hours", "x", "--max-block-rows", "3"]);
            maintenance::build_wallet_files(d, &a)?;
            let max_rows: u32 = db.query_row("SELECT max(rows) FROM blocks", [], |r| r.get(0))?;
            assert_eq!(max_rows, 3);
            let names: Vec<String> = db
                .prepare("SELECT blocks_file FROM hours ORDER BY hour")?
                .query_map([], |r| r.get(0))?
                .collect::<Result<_, _>>()?;
            for (h, n) in [base, base + 1, base + 2].iter().zip(&names) {
                let hdir = d.join("hours").join(hour_name(h * HOUR_MS));
                assert!(n.starts_with("blocks-z9-") && hdir.join(n).exists(), "{n}");
                assert!(!hdir.join("blocks.t2").exists(), "old file deleted");
            }
            assert_eq!(all_rows(d)?, rows_before, "same rows, order and signatures");
            exact(d)?;
            token_index_exact(d)?;
            assert_eq!(pages_without_cursors(d, since)?, pages);
            assert_eq!(token_reads(d, since)?, tokens);
            // Done: a new run changes nothing.
            maintenance::build_wallet_files(d, &a)?;
            let again: Vec<String> = db
                .prepare("SELECT blocks_file FROM hours ORDER BY hour")?
                .query_map([], |r| r.get(0))?
                .collect::<Result<_, _>>()?;
            assert_eq!(again, names);
        }
        Ok(())
    }

    #[test]
    fn a_cut_racing_a_repair_leaves_nothing_behind() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24;
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base,
            &big_mint_rows(base, 50),
        )?;
        let hdir = d.join("hours").join(hour_name(base * HOUR_MS));
        let files = |p: &Path| -> Result<Vec<String>> {
            let mut v: Vec<String> = fs::read_dir(p)?
                .map(|e| Ok(e?.file_name().to_string_lossy().into_owned()))
                .collect::<Result<_>>()?;
            v.sort();
            Ok(v)
        };
        let before = (files(&hdir)?, fs::read(hdir.join(wallet_file::NAME))?);
        let store = Store::open(d)?;
        // The hour is replaced between the plan and the commit.
        let repaired = || -> Result<()> {
            db.execute("UPDATE hours SET receipt='repaired' WHERE hour=?1", [base])?;
            Ok(())
        };
        let hooks = maintenance::Hooks {
            before_commit: Some(&repaired),
            ..Default::default()
        };
        let r = maintenance::upgrade_hour_with(&store, &db, base, 3, wallet_file::LEVEL, &hooks)?;
        assert!(r.is_none());
        assert_eq!(
            (files(&hdir)?, fs::read(hdir.join(wallet_file::NAME))?),
            before
        );
        assert!(maintenance::needs_cut(&db, base, 3)?);
        assert_eq!(blocks_file(&db, base)?, "blocks.t2");
        Ok(())
    }

    /// Every hour batch funrun reads (`history_columns`, sealed hours) for
    /// the given wallets and every mint of the store, sides any/buy, with
    /// addresses in place of dictionary indices.
    fn funrun_reads(d: &Path, wallets: &[String], since: i64) -> Result<Vec<Value>> {
        use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter};
        let s = Store::open(d)?;
        let mints: Vec<String> =
            s.db.prepare(&format!(
                "SELECT DISTINCT mint FROM {}",
                TokenLayout::of(&s.db)?.blocks()
            ))?
            .query_map([], |r| r.get::<_, u32>(0))?
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .map(|m| s.address(m))
            .collect::<Result<_>>()?;
        drop(s);
        let reader = history_columns::ColumnsReader::open(d, history_columns::Live::Off)?;
        let scopes = wallets
            .iter()
            .map(|w| Scope::Wallet(w.clone()))
            .chain(mints.into_iter().map(Scope::Token));
        let mut out = Vec::new();
        for scope in scopes {
            for side in [SideFilter::Any, SideFilter::Buy] {
                let mut r = ReadRequest {
                    scope: scope.clone(),
                    since_ms: since,
                    until_ms: since + 3 * 24 * HOUR_MS,
                    side,
                    with_signatures: true,
                    allow_partial: true,
                    after_hour: None,
                    with_market: false,
                    with_events: false,
                    with_order: false,
                    with_tx: false,
                    columns: None,
                    market_columns_listed: false,
                };
                while let Some(b) = reader.read_hour(&r).map_err(|e| anyhow::anyhow!("{e:?}"))? {
                    r.after_hour = Some(b.hour);
                    let mut v = serde_json::to_value(&b)?;
                    let name = |i: i64| -> Value {
                        if i < 0 {
                            Value::Null
                        } else {
                            b.addresses[i as usize].clone().into()
                        }
                    };
                    let o = v.as_object_mut().unwrap();
                    o.remove("addresses");
                    o.insert(
                        "mint".into(),
                        b.mint.iter().map(|&i| name(i as i64)).collect(),
                    );
                    o.insert(
                        "quote_mint".into(),
                        b.quote_mint.iter().map(|&i| name(i as i64)).collect(),
                    );
                    o.insert(
                        "pool".into(),
                        b.pool.iter().map(|&i| name(i as i64)).collect(),
                    );
                    o.insert(
                        "trader".into(),
                        b.trader.iter().map(|&i| name(i as i64)).collect(),
                    );
                    out.push(v);
                }
            }
        }
        Ok(out)
    }

    #[test]
    fn funrun_reads_a_re_cut_hour_exactly_as_before() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24;
        for (h, n) in [(base, 60), (base + 1, 41)] {
            add(d, &db, &dict, &mut persisted, h, &big_mint_rows(h, n))?;
        }
        let wallets = [wallet(1), wallet(2), wallet(3), wallet(9)];
        let since = base * HOUR_MS;
        let before = funrun_reads(d, &wallets, since)?;
        assert!(before.len() > 10);
        let a = args(&["history2", "upgrade-hours", "x", "--max-block-rows", "3"]);
        maintenance::build_wallet_files(d, &a)?;
        assert!(!maintenance::needs_cut(&db, base, 3)?);
        // Wallet copies, wallet postings, token blocks: all through the cut layout.
        assert_eq!(funrun_reads(d, &wallets, since)?, before);
        // And without wallet files (the block scan of the hour).
        for f in wallet_files(d)?.keys() {
            fs::remove_file(f)?;
        }
        assert_eq!(funrun_reads(d, &wallets, since)?, before);
        Ok(())
    }

    #[test]
    fn the_startup_sweep_never_removes_the_files_of_an_upgrade_in_flight() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24;
        for (h, n) in [(base, 50), (base + 1, 40)] {
            add(d, &db, &dict, &mut persisted, h, &big_mint_rows(h, n))?;
        }
        let rows_before = all_rows(d)?;
        let store = Store::open(d)?;
        let swept = std::cell::Cell::new(None);
        let sweep = || -> Result<()> {
            swept.set(Some(maintenance::sweep_hours(d, &db)?));
            Ok(())
        };
        let hooks = maintenance::Hooks {
            before_commit: Some(&sweep),
            ..Default::default()
        };
        // As upgrade-hours runs it: its lock held. The sweep touches nothing.
        let lock = maintenance::try_upgrade_lock(d)?.unwrap();
        maintenance::upgrade_hour_with(&store, &db, base, 3, wallet_file::LEVEL, &hooks)?.unwrap();
        assert!(swept.take().unwrap().deferred);
        // Nor can `recompress` or `drop-wallet-tables` run meanwhile.
        let e = maintenance::recompress(d, &Args(vec![])).unwrap_err();
        assert!(format!("{e:#}").contains("upgrade-hours"), "{e:#}");
        let e = maintenance::drop_wallet_tables_with(d, true, &|_| Ok(u64::MAX), &|_| Ok(()))
            .unwrap_err();
        assert!(format!("{e:#}").contains("upgrade-hours"), "{e:#}");
        drop(lock);
        let f = blocks_file(&db, base)?;
        assert!(
            d.join("hours")
                .join(hour_name(base * HOUR_MS))
                .join(&f)
                .exists(),
            "{f}"
        );
        assert_eq!(all_rows(d)?, rows_before);
        exact(d)?;
        token_index_exact(d)?;
        Ok(())
    }

    #[test]
    fn a_crash_after_an_upgrade_commit_leaves_a_readable_hour_finished_by_a_rerun() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24;
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base,
            &big_mint_rows(base, 50),
        )?;
        let since = base * HOUR_MS;
        let (rows_before, pages) = (all_rows(d)?, pages_without_cursors(d, since)?);
        let store = Store::open(d)?;
        let crash = || -> Result<()> { bail!("crash before wallets.t2 is installed") };
        let hooks = maintenance::Hooks {
            after_commit: Some(&crash),
            ..Default::default()
        };
        assert!(
            maintenance::upgrade_hour_with(&store, &db, base, 3, wallet_file::LEVEL, &hooks)
                .is_err()
        );
        // Cut in the index; the wallet file in place has the old revision:
        // not read (the hour is scanned), same answers.
        assert!(!maintenance::needs_cut(&db, base, 3)?);
        let files = store.hour_files(base)?.unwrap();
        assert!(wallet_file::current(&files, d)?.is_none());
        assert_eq!(all_rows(d)?, rows_before);
        assert_eq!(pages_without_cursors(d, since)?, pages);
        token_index_exact(d)?;
        // A rerun installs the file.
        maintenance::build_wallet_files(
            d,
            &args(&["history2", "upgrade-hours", "x", "--max-block-rows", "3"]),
        )?;
        exact(d)?;
        assert_eq!(pages_without_cursors(d, since)?, pages);
        Ok(())
    }

    #[test]
    fn an_upgrade_racing_the_collector_recompression_commits_one_of_them() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        // Cold: older than two days.
        let base = (now_ms() / HOUR_MS / 24 - 5) * 24;
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base,
            &big_mint_rows(base, 50),
        )?;
        let since = base * HOUR_MS;
        let (rows_before, pages) = (all_rows(d)?, pages_without_cursors(d, since)?);
        let store = Store::open(d)?;
        let failures = std::cell::RefCell::new(maintenance::Failures::default());
        let recompress = || -> Result<()> {
            assert!(maintenance::recompress_step(
                d,
                &db,
                &mut failures.borrow_mut()
            )?);
            Ok(())
        };
        let hooks = maintenance::Hooks {
            before_commit: Some(&recompress),
            ..Default::default()
        };
        // The recompression commits first: the upgrade sees the hour changed
        // and leaves nothing behind.
        let r =
            maintenance::upgrade_hour_with(&store, &db, base, 3, maintenance::COLD_LEVEL, &hooks)?;
        assert!(r.is_none());
        let f = blocks_file(&db, base)?;
        assert!(f.starts_with(maintenance::COLD_PREFIX), "{f}");
        let hdir = d.join("hours").join(hour_name(base * HOUR_MS));
        let blocks: Vec<String> = fs::read_dir(&hdir)?
            .map(|e| Ok(e?.file_name().to_string_lossy().into_owned()))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .filter(|n| n.starts_with("blocks"))
            .collect();
        assert_eq!(blocks, [f], "only the recompressed file");
        exact(d)?;
        assert_eq!(all_rows(d)?, rows_before);
        // The next run cuts it.
        maintenance::build_wallet_files(
            d,
            &args(&["history2", "upgrade-hours", "x", "--max-block-rows", "3"]),
        )?;
        assert!(!maintenance::needs_cut(&db, base, 3)?);
        exact(d)?;
        token_index_exact(d)?;
        assert_eq!(all_rows(d)?, rows_before);
        assert_eq!(pages_without_cursors(d, since)?, pages);
        Ok(())
    }

    /// Set by the busy handler of the step's connection: the step reached
    /// its commit (it holds the `upgrade-hours` lock, its new blocks file
    /// written) and waits for the index.
    static STEP_BLOCKED: (std::sync::Mutex<bool>, std::sync::Condvar) =
        (std::sync::Mutex::new(false), std::sync::Condvar::new());

    fn step_busy(_: i32) -> bool {
        let (m, c) = &STEP_BLOCKED;
        *m.lock().unwrap() = true;
        c.notify_all();
        // Back-off between retries, not a synchronisation.
        std::thread::sleep(std::time::Duration::from_millis(1));
        true
    }

    #[test]
    fn the_collector_step_and_upgrade_hours_on_threads_never_rewrite_one_hour_twice() -> Result<()>
    {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = (now_ms() / HOUR_MS / 24 - 5) * 24;
        let hours = [base, base + 1];
        for (k, &h) in hours.iter().enumerate() {
            add(
                d,
                &db,
                &dict,
                &mut persisted,
                h,
                &rows(h, 20 + 7 * k as u64, 0),
            )?;
        }
        let since = base * HOUR_MS;
        let (pages, all) = (every_page(d, since)?, all_rows(d)?);
        let revisions: Vec<_> = hours
            .iter()
            .map(|&h| Store::open(d)?.hour_revision(h))
            .collect::<Result<_>>()?;
        let legacy: Vec<String> = hours
            .iter()
            .map(|&h| make_legacy(d, &db, h))
            .collect::<Result<_>>()?;
        let hdir = |h: i64| d.join("hours").join(hour_name(h * HOUR_MS));
        let blocks_files = |h: i64| -> Result<Vec<String>> {
            let mut v: Vec<String> = fs::read_dir(hdir(h))?
                .map(|e| Ok(e?.file_name().to_string_lossy().into_owned()))
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .filter(|n| n.starts_with("blocks"))
                .collect();
            v.sort();
            Ok(v)
        };
        // Another writer holds the index: the step, once it holds the lock
        // and its new file is written, blocks on its commit (busy handler).
        let blocker = Connection::open(d.join("index.sqlite"))?;
        blocker.execute_batch("BEGIN IMMEDIATE")?;
        *STEP_BLOCKED.0.lock().unwrap() = false;
        std::thread::scope(|s| -> Result<()> {
            let step = s.spawn(|| -> Result<bool> {
                let c = Connection::open(d.join("index.sqlite"))?;
                c.busy_handler(Some(step_busy))?;
                let mut failures = maintenance::Failures::default();
                maintenance::recompress_step(d, &c, &mut failures)
            });
            {
                let (m, c) = &STEP_BLOCKED;
                let mut blocked = m.lock().unwrap();
                while !*blocked {
                    blocked = c.wait(blocked).unwrap();
                }
            }
            // The step is in flight on the oldest hour: its file is there,
            // not committed.
            let mine: Vec<String> = blocks_files(base)?
                .into_iter()
                .filter(|n| n.starts_with(maintenance::COLD_PREFIX))
                .collect();
            assert_eq!(mine.len(), 1, "{mine:?}");
            assert_eq!(blocks_file(&db, base)?, legacy[0]);
            assert!(maintenance::try_upgrade_lock(d)?.is_none(), "step holds it");
            // --wait-lock-secs 0: refused at once; 1: refused after waiting.
            let t = Instant::now();
            let e =
                maintenance::build_wallet_files(d, &args(&["--wait-lock-secs", "0"])).unwrap_err();
            assert!(format!("{e:#}").contains("upgrade-hours"), "{e:#}");
            assert!(t.elapsed() < std::time::Duration::from_secs(1));
            let t = Instant::now();
            assert!(maintenance::build_wallet_files(d, &args(&["--wait-lock-secs", "1"])).is_err());
            assert!(t.elapsed() >= std::time::Duration::from_secs(1));
            // Nothing was touched by the refused runs.
            for (&h, l) in hours.iter().zip(&legacy) {
                assert_eq!(&blocks_file(&db, h)?, l);
            }
            // A run that waits long enough: started while the step holds
            // the lock, it proceeds once the step is done.
            let upgrade = s.spawn(|| {
                maintenance::build_wallet_files(
                    d,
                    &args(&["--wait-lock-secs", "60", "--workers", "3"]),
                )
            });
            assert!(!upgrade.is_finished() && !step.is_finished());
            blocker.execute_batch("COMMIT")?;
            assert!(step.join().unwrap()?, "the step recompressed an hour");
            upgrade.join().unwrap()?;
            // The step's hour kept the step's file: upgrade-hours, which
            // only got the lock after its commit, did not rewrite it.
            assert_eq!(blocks_files(base)?, mine);
            assert_eq!(blocks_file(&db, base)?, mine[0]);
            Ok(())
        })?;
        let s = Store::open(d)?;
        for (&h, rev) in hours.iter().zip(&revisions) {
            let plan = s.hour_files(h)?.unwrap();
            assert!(plan.row.blocks_file.starts_with(maintenance::COLD_PREFIX));
            assert_eq!(
                blocks_files(h)?,
                std::slice::from_ref(&plan.row.blocks_file)
            );
            for b in &plan.blocks {
                packed2::decode(&plan.raw_block(b)?)?;
            }
            let wf = wallet_file::current(&plan, d)?.unwrap();
            assert!(wf.inline && wf.level == maintenance::COLD_LEVEL);
            assert_eq!(&s.hour_revision(h)?, rev);
        }
        drop(s);
        assert_eq!(all_rows(d)?, all);
        assert_eq!(every_page(d, since)?, pages);
        exact(d)?;
        let mut failures = maintenance::Failures::default();
        assert!(!maintenance::recompress_step(d, &db, &mut failures)?);
        Ok(())
    }

    fn blocks_file(db: &Connection, hour: i64) -> Result<String> {
        Ok(
            db.query_row("SELECT blocks_file FROM hours WHERE hour=?1", [hour], |r| {
                r.get(0)
            })?,
        )
    }

    fn args(v: &[&str]) -> Args {
        Args(v.iter().map(|x| x.to_string()).collect())
    }

    /// Token rows as readers see them equal a recomputation from the blocks:
    /// per (mint, hour) row counts, and per (mint, day) curves.
    /// (mint, day, hod, blocks, curves)
    type TokenRow = (u32, i64, i64, Vec<u8>, Vec<u8>);

    fn token_index_exact(d: &Path) -> Result<()> {
        let mut s = Store::open(d)?;
        let mut hours: Vec<i64> = s.hours.keys().copied().collect();
        hours.sort_unstable();
        let mut want_rows: BTreeMap<(u32, i64), u64> = BTreeMap::new();
        let mut want_curves: BTreeMap<(u32, i64), Curves> = BTreeMap::new();
        for &h in &hours {
            // Provider order: blocks by row_start (after a cut, ids are not).
            let ids: Vec<u32> =
                s.db.prepare("SELECT id FROM blocks WHERE hour=?1 ORDER BY row_start")?
                    .query_map([h], |r| r.get(0))?
                    .collect::<Result<_, _>>()?;
            for b in ids {
                for row in s.block(h, b)?.1.to_vec() {
                    let id = s.id(mint_key(&row))?.unwrap();
                    *want_rows.entry((id, h)).or_default() += 1;
                    want_curves
                        .entry((id, h.div_euclid(24)))
                        .or_default()
                        .add_row(&row);
                }
            }
        }
        let mut got_rows: BTreeMap<(u32, i64), u64> = BTreeMap::new();
        let mut got_curves: BTreeMap<(u32, i64), Curves> = BTreeMap::new();
        let rows: Vec<TokenRow> = take_token_rows(&s.db)?.0;
        // Every key holds blocks and curves, in one place.
        let layout = TokenLayout::of(&s.db)?;
        let keys = |src: &str| -> Result<Vec<(u32, i64, i64)>> {
            Ok(s.db
                .prepare(&format!(
                    "SELECT mint,day,hod FROM {src} ORDER BY mint,day,hod"
                ))?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<Result<_, _>>()?)
        };
        let all = keys(layout.blocks())?;
        assert_eq!(all, keys(layout.curves())?);
        assert_eq!(
            all,
            rows.iter().map(|r| (r.0, r.1, r.2)).collect::<Vec<_>>()
        );
        // Rows of a mint seen through its entries, exactly once each.
        let mut seen: std::collections::HashSet<(i64, u32, u64)> = Default::default();
        for (mint, day, hod, blocks, curves) in rows {
            if !s.published(day, hod) {
                continue;
            }
            let address = s.address(mint)?;
            for e in parse_entries(&blocks, 4)? {
                let hour = day * 24 + e[0] as i64;
                *got_rows.entry((mint, hour)).or_default() += e[3];
                // The offsets: every row of the slice is in the block and
                // is the mint's.
                let block = s.block(hour, e[1] as u32)?.1.to_vec();
                let slice = block
                    .get(e[2] as usize..(e[2] + e[3]) as usize)
                    .with_context(|| format!("entry {e:?} out of block"))?;
                assert!(slice.iter().all(|r| mint_key(r) == address), "entry {e:?}");
                for k in e[2]..e[2] + e[3] {
                    assert!(
                        seen.insert((hour, e[1] as u32, k)),
                        "row listed twice {e:?}"
                    );
                }
            }
            got_curves
                .entry((mint, day))
                .or_default()
                .merge(Curves::decode(&curves)?);
        }
        assert_eq!(got_rows, want_rows);
        assert_eq!(got_curves.len(), want_curves.len());
        for (k, c) in want_curves {
            assert_eq!(got_curves[&k].encode()?, c.encode()?, "curves of {k:?}");
        }
        Ok(())
    }

    #[test]
    fn a_real_version_0_index_upgrades_then_repairs_an_hour_of_a_whole_day() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let base = 500_000 * 24;
        {
            let (db, dict, mut persisted) = open_rw(d)?;
            for (h, n) in [(base, 23), (base + 1, 17), (base + 2, 12), (base + 24, 9)] {
                add(d, &db, &dict, &mut persisted, h, &rows(h, n, 0))?;
            }
            downgrade_to_v0(&db)?;
        }
        assert!(Store::open(d).is_err(), "readers wait for the upgrade");
        let (db, dict, mut persisted) = open_rw(d)?;
        let hods: Vec<i64> = db
            .prepare(&format!(
                "SELECT DISTINCT hod FROM {}",
                TokenLayout::of(&db)?.blocks()
            ))?
            .query_map([], |r| r.get(0))?
            .collect::<Result<_, _>>()?;
        assert_eq!(hods, [-1]);
        token_index_exact(d)?;
        let pages = every_page(d, base * HOUR_MS)?;
        // Repair an hour inside a whole day: its entries and minutes leave the
        // day's row, its new content gets its own row.
        remove_hours(d, &[hour_name((base + 1) * HOUR_MS)])?;
        token_index_exact(d)?;
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base + 1,
            &rows(base + 1, 17, 0),
        )?;
        token_index_exact(d)?;
        assert_eq!(every_page(d, base * HOUR_MS)?, pages);
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base + 3,
            &rows(base + 3, 8, 1),
        )?;
        remove_hours(d, &[hour_name((base + 1) * HOUR_MS)])?;
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base + 1,
            &rows(base + 1, 11, 2),
        )?;
        token_index_exact(d)?;
        exact(d)?;
        // Retention drops whole days and hour rows alike.
        prune_days(d, &db, &dict, base / 24 + 1)?;
        token_index_exact(d)?;
        for src in [
            TokenLayout::of(&db)?.blocks(),
            TokenLayout::of(&db)?.curves(),
        ] {
            let left: i64 = db.query_row(
                &format!("SELECT count(*) FROM {src} WHERE day < ?1"),
                [base / 24 + 1],
                |r| r.get(0),
            )?;
            assert_eq!(left, 0);
        }
        Ok(())
    }

    /// Everything readers serve from the token rows: token pages, totals and
    /// info, volume searches (a day, and short windows), funrun's reads, and
    /// wallet pages.
    fn split_reads(d: &Path, since: i64) -> Result<Vec<Value>> {
        let mut out = token_reads(d, since)?;
        let s = Store::open(d)?;
        let mints: Vec<String> =
            s.db.prepare(&format!(
                "SELECT DISTINCT mint FROM {}",
                TokenLayout::of(&s.db)?.blocks()
            ))?
            .query_map([], |r| r.get::<_, u32>(0))?
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .map(|m| s.address(m))
            .collect::<Result<_>>()?;
        drop(s);
        let strip = |mut v: Value| {
            if let Some(o) = v.as_object_mut() {
                o.remove("workCost");
            }
            v
        };
        for m in &mints {
            out.push(strip(query::token_info(&mut Store::snapshot(d)?, m)?));
        }
        for (from, hours) in [(0, 48), (0, 1), (1, 2), (24, 1), (25, 3)] {
            let p = parse_query(&format!(
                "since={}&until={}&allow_partial=true",
                since / 1000 + from * 3600,
                since / 1000 + (from + hours) * 3600
            ));
            out.push(strip(query::volume_search(&Store::snapshot(d)?, &p)?));
        }
        let wallets = [wallet(1), wallet(2), wallet(3)];
        out.extend(funrun_reads(d, &wallets, since)?);
        out.push(json!(every_page(d, since)?));
        Ok(out)
    }

    #[test]
    fn a_version_1_index_reads_the_same_while_the_materializer_splits_it() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let base = 500_000 * 24;
        let since = base * HOUR_MS;
        {
            let (db, dict, mut persisted) = open_rw(d)?;
            for (h, n) in [(base, 23), (base + 1, 17), (base + 2, 12), (base + 24, 9)] {
                add(d, &db, &dict, &mut persisted, h, &rows(h, n, 0))?;
            }
            downgrade_to_v1(&db)?;
        }
        // New readers serve the version 1 index (they are deployed first).
        let want = split_reads(d, since)?;
        token_index_exact(d)?;
        let (db, dict, mut persisted) = open_rw(d)?;
        assert_eq!(TokenLayout::of(&db)?, TokenLayout::Splitting);
        assert_eq!(split_reads(d, since)?, want);
        let step = |db: &Connection| -> Result<bool> {
            let done = token_history::thp2::split_step(db, 3, u64::MAX)?.done;
            token_index_exact(d)?;
            Ok(done)
        };
        for _ in 0..3 {
            assert!(!step(&db)?);
            assert_eq!(split_reads(d, since)?, want);
        }
        // Mid-split: a repair of an hour whose rows are partly moved, with
        // the same content, reads the same.
        remove_hours(d, &[hour_name((base + 1) * HOUR_MS)])?;
        token_index_exact(d)?;
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base + 1,
            &rows(base + 1, 17, 0),
        )?;
        token_index_exact(d)?;
        assert_eq!(split_reads(d, since)?, want);
        // A new hour sealed, then retention of the first day, mid-split: its
        // rows leave both places, blocks and curves.
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base + 25,
            &rows(base + 25, 14, 1),
        )?;
        assert!(!step(&db)?);
        prune_days(d, &db, &dict, base / 24 + 1)?;
        assert_eq!(TokenLayout::of(&db)?, TokenLayout::Splitting);
        for src in ["token_blocks", "token_curves", "token_days_v1"] {
            let left: i64 = db.query_row(
                &format!("SELECT count(*) FROM {src} WHERE day < ?1"),
                [base / 24 + 1],
                |r| r.get(0),
            )?;
            assert_eq!(left, 0, "{src}");
        }
        token_index_exact(d)?;
        exact(d)?;
        let want = split_reads(d, since)?;
        let mut steps = 0;
        while !step(&db)? {
            steps += 1;
            assert_eq!(split_reads(d, since)?, want, "after step {steps}");
        }
        assert!(steps >= 1);
        assert_eq!(TokenLayout::of(&db)?, TokenLayout::Split);
        assert_eq!(split_reads(d, since)?, want);
        // The materializer's slices end the split once, then do nothing.
        assert!(token_history::thp2::split_for(
            &db,
            std::time::Duration::ZERO
        )?);
        let v: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        assert_eq!(v, token_history::thp2::INDEX_VERSION);
        Ok(())
    }

    #[test]
    fn build_wallet_files_beside_repairs_and_retention_installs_only_current_files() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24;
        let hours: Vec<i64> = (0..6).map(|k| base + k * 7).collect();
        for &h in &hours {
            add(d, &db, &dict, &mut persisted, h, &rows(h, 60, 0))?;
        }
        let stop = std::sync::atomic::AtomicBool::new(false);
        /// Stops the builder however the repairs end: an error (`?`) or a
        /// panic before the end would otherwise leave `scope` joining a
        /// builder that never stops (a CI job stuck for 30 minutes).
        struct StopOnDrop<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for StopOnDrop<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }
        std::thread::scope(|scope| -> Result<()> {
            let builder = scope.spawn(|| -> Result<u32> {
                let mut runs = 0;
                // Bounded too: never more than a few seconds of builds.
                while !stop.load(Ordering::Relaxed) && runs < 200 {
                    maintenance::build_wallet_files(
                        d,
                        &args(&[
                            "history2",
                            "build-wallet-files",
                            "x",
                            "--force",
                            "--workers",
                            "2",
                        ]),
                    )?;
                    runs += 1;
                    // Room for the repairs' writes (rollback journal: back
                    // to back readers can starve a writer).
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Ok(runs)
            });
            let _stop = StopOnDrop(&stop);
            for round in 0..4u64 {
                for &h in &hours[1..] {
                    if !hour_present(&db, h)? {
                        continue;
                    }
                    remove_hours(d, &[hour_name(h * HOUR_MS)])?;
                    add(
                        d,
                        &db,
                        &dict,
                        &mut persisted,
                        h,
                        &rows(h, 40 + round * 5, round),
                    )?;
                }
            }
            prune_days(d, &db, &dict, base / 24 + 1)?;
            stop.store(true, Ordering::Relaxed);
            assert!(builder.join().unwrap()? > 0);
            Ok(())
        })?;
        // Every stored hour's file is current and right; a pass that raced
        // a repair installed nothing readers would use.
        exact(d)?;
        maintenance::build_wallet_files(d, &args(&["history2", "build-wallet-files", "x"]))?;
        exact(d)?;
        Ok(())
    }

    #[test]
    fn build_wallet_files_skips_a_failing_hour_and_runs_alone() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24;
        for h in [base, base + 1, base + 2] {
            add(d, &db, &dict, &mut persisted, h, &rows(h, 25, 0))?;
        }
        for f in wallet_files(d)?.keys() {
            fs::remove_file(f)?;
        }
        // The middle hour's blocks are damaged: its build fails, not the run.
        fs::write(
            d.join("hours")
                .join(hour_name((base + 1) * HOUR_MS))
                .join("blocks.t2"),
            b"damaged",
        )?;
        maintenance::build_wallet_files(d, &args(&["history2", "build-wallet-files", "x"]))?;
        assert_eq!(wallet_files(d)?.len(), 2);
        // Two runs at once: the second is refused.
        let held = fs::OpenOptions::new()
            .write(true)
            .open(d.join("live/build-wallet-files.lock"))?;
        held.lock()?;
        assert!(
            maintenance::build_wallet_files(
                d,
                &args(&[
                    "history2",
                    "build-wallet-files",
                    "x",
                    "--wait-lock-secs",
                    "0"
                ])
            )
            .is_err()
        );
        Ok(())
    }

    /// A store of version 1 that still holds the wallet tables of version 0.
    fn with_old_tables(d: &Path) -> Result<(token_history::index_file::Writer, Dict, usize)> {
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24;
        add(d, &db, &dict, &mut persisted, base, &rows(base, 30, 0))?;
        db.execute_batch(
            "CREATE TABLE wallet_days(wallet INTEGER, day INTEGER, postings BLOB, PRIMARY KEY(wallet,day)) WITHOUT ROWID;
             CREATE TABLE wallet_trades(wallet INTEGER, hour INTEGER, line INTEGER, op INTEGER, ts INTEGER, side INTEGER, blk INTEGER, pos INTEGER, PRIMARY KEY(wallet,hour,line,op)) WITHOUT ROWID;
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<5000)
             INSERT INTO wallet_trades SELECT i, i, i, 0, 0, 0, 0, 0 FROM n;",
        )?;
        Ok((db, dict, persisted))
    }

    #[test]
    fn drop_wallet_tables_interrupted_or_short_of_space_leaves_the_index_alone() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, _dict, _p) = with_old_tables(d)?;
        drop(db);
        let index = d.join("index.sqlite");
        let original = fs::read(&index)?;
        let generation = token_history::index_file::real_path(d)?;
        // The copy is made in `index/` (WAL layout).
        let compact = token_history::index_file::temp_path(d, "compact")?;
        let compact_journal = d.join("index/compact.tmp.sqlite-journal");
        let none = |_: &str| -> Result<()> { Ok(()) };
        // A full disk (simulated): refused before writing anything.
        let e =
            maintenance::drop_wallet_tables_with(d, false, &|_| Ok(1 << 20), &none).unwrap_err();
        assert!(e.to_string().contains("free space"), "{e}");
        assert_eq!(fs::read(&index)?, original);
        assert!(!compact.exists());
        assert_eq!(token_history::index_file::real_path(d)?, generation);
        // Interrupted after the copy, before the rename: the copy goes, the
        // index stays.
        let fail = |stage: &str| -> Result<()> {
            ensure!(stage != "copied", "interrupted");
            Ok(())
        };
        assert!(
            maintenance::drop_wallet_tables_with(d, false, &maintenance::free_bytes, &fail)
                .is_err()
        );
        assert_eq!(fs::read(&index)?, original);
        assert!(!compact.exists());
        assert_eq!(token_history::index_file::real_path(d)?, generation);
        // A journal left by a crashed writer: refused, nothing touched.
        fs::write(d.join("index.sqlite-journal"), b"hot")?;
        assert!(
            maintenance::drop_wallet_tables(d, &args(&["history2", "drop-wallet-tables", "x"]))
                .is_err()
        );
        fs::remove_file(d.join("index.sqlite-journal"))?;
        // Leftovers of a killed run do not matter to the next one.
        fs::write(&compact, b"partial")?;
        fs::write(&compact_journal, b"partial")?;
        maintenance::drop_wallet_tables(d, &args(&["history2", "drop-wallet-tables", "x"]))?;
        assert!(!compact.exists());
        assert!(!compact_journal.exists());
        // A new generation, without a -wal or -shm of another file.
        let new = token_history::index_file::real_path(d)?;
        assert_ne!(new, generation);
        assert!(!token_history::index_file::wal_path(&new).exists());
        let tables: Vec<String> = Connection::open(&index)?
            .prepare("SELECT name FROM sqlite_schema WHERE type='table'")?
            .query_map([], |r| r.get(0))?
            .collect::<Result<_, _>>()?;
        assert!(
            tables.iter().all(|t| !t.starts_with("wallet")),
            "{tables:?}"
        );
        exact(d)?;
        Ok(())
    }

    #[test]
    fn stale_temporary_files_and_orphan_hour_dirs_are_swept_live_files_kept() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24;
        add(d, &db, &dict, &mut persisted, base, &rows(base, 25, 0))?;
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(2 * 3600);
        let set_old = |p: &Path| -> Result<()> {
            File::options().write(true).open(p)?.set_modified(old)?;
            Ok(())
        };
        let h0 = d.join("hours").join(hour_name(base * HOUR_MS));
        for t in [
            "wallets.t2.tmp",
            "wallets.build.t2",
            "wallets.build.spill.tmp",
            "wallets.verify.t2",
        ] {
            fs::write(h0.join(t), b"x")?;
            set_old(&h0.join(t))?;
        }
        fs::write(
            h0.join("wallets.build.t2.tmp"),
            b"fresh: a build may be running",
        )?;
        // Any other `*.tmp` left by a crash, however named.
        for t in [
            "wallets.upgrade.t2.tmp",
            "wallets.recompress.t2.tmp",
            "wallets.verify.spill.tmp",
            "tx.t2.tmp",
        ] {
            fs::write(h0.join(t), b"x")?;
            set_old(&h0.join(t))?;
        }
        // An orphan directory (seal of an hour pruned meanwhile), and a fresh one.
        let orphan = d.join("hours").join(hour_name((base - 30) * HOUR_MS));
        fs::create_dir_all(&orphan)?;
        fs::write(orphan.join("blocks.t2"), b"x")?;
        File::open(&orphan)?.set_modified(old)?;
        let fresh = d.join("hours").join(hour_name((base - 31) * HOUR_MS));
        fs::create_dir_all(&fresh)?;
        // order/<hour>/ of an hour gone (stale), a stale temporary order file.
        let gone = token_history::order::order_hour_dir(d, &hour_name((base - 30) * HOUR_MS));
        fs::create_dir_all(&gone)?;
        File::open(&gone)?.set_modified(old)?;
        let o0 = token_history::order::order_hour_dir(d, &hour_name(base * HOUR_MS));
        fs::create_dir_all(&o0)?;
        fs::write(o0.join("order.t2.tmp"), b"x")?;
        set_old(&o0.join("order.t2.tmp"))?;
        let swept = maintenance::sweep_hours(d, &db)?;
        assert_eq!((swept.files, swept.orphan_dirs), (9, 2));
        assert!(!gone.exists() && o0.exists() && !o0.join("order.t2.tmp").exists());
        assert!(!orphan.exists() && fresh.exists());
        assert!(!h0.join("tx.t2.tmp").exists());
        assert!(h0.join("wallets.build.t2.tmp").exists());
        assert!(h0.join("blocks.t2").exists() && h0.join(wallet_file::NAME).exists());
        exact(d)?;
        Ok(())
    }

    #[test]
    fn sealed_journals_are_kept_from_their_move_not_from_their_hour() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let sealed = dir.path().join("sealed");
        fs::create_dir_all(&sealed)?;
        // An hour long past, sealed now (archive catch-up): kept.
        let late = sealed.join(format!("{}.jsonl.zst", hour_name(100 * HOUR_MS)));
        fs::write(&late, b"x")?;
        assert_eq!(
            prune_sealed_journals(&sealed, SEALED_KEEP_MS, &HashSet::new())?,
            0
        );
        assert!(late.exists());
        // Moved three hours ago: removed.
        File::options().write(true).open(&late)?.set_modified(
            std::time::SystemTime::now() - std::time::Duration::from_secs(3 * 3600),
        )?;
        assert_eq!(
            prune_sealed_journals(&sealed, SEALED_KEEP_MS, &HashSet::new())?,
            1
        );
        assert!(!late.exists());
        Ok(())
    }

    #[test]
    fn an_absurd_archive_size_in_the_manifest_is_refused() -> Result<()> {
        let m = json!({"files": [{"key": "a", "size": 620_975_264u64},
            {"key": "b", "size": 1u64 << 40}]});
        assert_eq!(manifest_entry(&m, "a")?, Some(("a".into(), 620_975_264)));
        assert!(manifest_entry(&m, "b").is_err());
        assert_eq!(manifest_entry(&m, "c")?, None);
        Ok(())
    }

    #[test]
    fn the_tmp_sweep_spares_a_running_names_from_archives() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        fs::create_dir_all(d.join("tmp/names"))?;
        fs::write(d.join("tmp/names/2026-10-07-04.archive"), vec![0u8; 700])?;
        fs::write(d.join("tmp/2026-10-07-05.archive"), vec![0u8; 300])?;
        let lock = maintenance::names_lock(d)?.unwrap();
        assert!(maintenance::names_lock(d)?.is_none(), "one run at a time");
        // Collector startup while names-from-archives downloads: kept.
        assert_eq!(maintenance::sweep_tmp(d, 0)?, 300);
        assert!(d.join("tmp/names/2026-10-07-04.archive").exists());
        drop(lock);
        // Its leftovers once it stopped: removed.
        assert_eq!(maintenance::sweep_tmp(d, 0)?, 700);
        assert_eq!(fs::read_dir(d.join("tmp"))?.count(), 0);
        Ok(())
    }

    #[test]
    fn tmp_leftovers_are_swept() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        fs::create_dir_all(d.join("tmp/archive-preparation/2026-10-07-03/tmp"))?;
        fs::write(
            d.join("tmp/archive-preparation/2026-10-07-03/tmp/a"),
            vec![0u8; 1000],
        )?;
        fs::create_dir_all(d.join("tmp/2026-10-07-04"))?;
        fs::write(d.join("tmp/2026-10-07-04.archive"), vec![0u8; 500])?;
        // Recent entries survive a periodic sweep, not the startup one.
        assert_eq!(maintenance::sweep_tmp(d, 24 * HOUR_MS)?, 0);
        assert_eq!(fs::read_dir(d.join("tmp"))?.count(), 3);
        assert_eq!(maintenance::sweep_tmp(d, 0)?, 1500);
        assert_eq!(fs::read_dir(d.join("tmp"))?.count(), 0);
        Ok(())
    }

    #[test]
    fn retention_defaults_to_thirty_days_and_is_capped_at_sixty() -> Result<()> {
        let dir = tempfile::tempdir()?;
        assert_eq!(token_history::ingestion::retention_days(dir.path()), 30);
        fs::create_dir_all(dir.path().join("live"))?;
        fs::write(dir.path().join("live/retention_days"), "45\n")?;
        assert_eq!(token_history::ingestion::retention_days(dir.path()), 45);
        fs::write(dir.path().join("live/retention_days"), "90\n")?;
        assert_eq!(token_history::ingestion::retention_days(dir.path()), 60);
        Ok(())
    }

    #[test]
    fn index_tables_of_version_0_are_dropped_by_a_compact_copy() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24;
        add(d, &db, &dict, &mut persisted, base, &rows(base, 30, 0))?;
        // The tables a version 0 store still holds.
        db.execute_batch(
            "CREATE TABLE wallet_days(wallet INTEGER, day INTEGER, postings BLOB, PRIMARY KEY(wallet,day)) WITHOUT ROWID;
             CREATE TABLE wallet_trades(wallet INTEGER, hour INTEGER, line INTEGER, op INTEGER, ts INTEGER, side INTEGER, blk INTEGER, pos INTEGER, PRIMARY KEY(wallet,hour,line,op)) WITHOUT ROWID;
             CREATE TABLE wallet_trades_hours(hour INTEGER PRIMARY KEY, revision TEXT);
             CREATE TABLE wallet_trades_wallets(hour INTEGER, wallet INTEGER, PRIMARY KEY(hour,wallet)) WITHOUT ROWID;
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<20000)
             INSERT INTO wallet_trades SELECT i, i, i, 0, 0, 0, 0, 0 FROM n;",
        )?;
        drop(db);
        let since = base * HOUR_MS;
        let pages = every_page(d, since)?;
        let tables = |path: &Path| -> Result<Vec<String>> {
            Ok(Connection::open(path)?
                .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")?
                .query_map([], |r| r.get(0))?
                .collect::<Result<_, _>>()?)
        };
        let a = Args(vec![
            "history2".into(),
            "drop-wallet-tables".into(),
            d.display().to_string(),
        ]);
        // Refused while the collector holds its lock.
        fs::create_dir_all(d.join("live"))?;
        let held = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(d.join("live/writer.lock"))?;
        held.lock()?;
        assert!(maintenance::drop_wallet_tables(d, &a).is_err());
        drop(held);
        let before = fs::metadata(d.join("index.sqlite"))?.len();
        maintenance::drop_wallet_tables(d, &a)?;
        assert!(fs::metadata(d.join("index.sqlite"))?.len() < before);
        assert!(!token_history::index_file::temp_path(d, "compact")?.exists());
        let t = tables(&d.join("index.sqlite"))?;
        assert!(t.iter().all(|t| !t.starts_with("wallet")), "{t:?}");
        assert!(t.contains(&"keys".to_owned()) && t.contains(&"gaps".to_owned()));
        assert_eq!(every_page(d, since)?, pages);
        // The writer reopens it and keeps sealing.
        let (db, dict, mut persisted) = open_rw(d)?;
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base + 1,
            &rows(base + 1, 5, 0),
        )?;
        exact(d)?;
        Ok(())
    }

    /// Row stats of an hour (`ts_min`, `ts_max`, `norm_skips`) in the index.
    fn stats_of(d: &Path, hour: i64) -> Result<token_history::hour_bounds::HourStats> {
        let db = Connection::open(d.join("index.sqlite"))?;
        let (lo, hi, n): (Option<i64>, Option<i64>, Option<i64>) = db.query_row(
            "SELECT ts_min,ts_max,norm_skips FROM hours WHERE hour=?1",
            [hour],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        Ok(token_history::hour_bounds::HourStats {
            bounds: lo.zip(hi),
            norm_skips: n.map(|n| n as u64),
        })
    }
    /// The same, recomputed from the hour's stored blocks as readers decode
    /// them, and checked against what a replay of every token reports.
    fn read_back(d: &Path, hour: i64) -> Result<token_history::hour_bounds::HourStats> {
        let mut s = Store::open(d)?;
        let n: u32 =
            s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
                r.get(0)
            })?;
        let mut acc = token_history::hour_bounds::Acc::default();
        for b in 0..n {
            for row in s.block(hour, b)?.1 {
                acc.add(row);
            }
        }
        let st = acc.finish();
        // `normalizationSkipped` of the hour's replay preparation.
        let prepared = token_history::serve::replay::prepare_stats(d, hour, None, (0, 1), false)?;
        assert_eq!(
            Some(prepared["normalizationSkipped"].as_u64().unwrap()),
            st.norm_skips
        );
        Ok(st)
    }

    /// Every path that publishes or rewrites an hour leaves its row stats
    /// those of its stored rows: a seal and a re-seal write them, rewrites
    /// that keep the rows (recompression, block cuts, dropped signatures)
    /// keep them, a writer without them (older version) and a relocation
    /// leave them unknown, the fill writes them back.
    #[test]
    fn every_path_that_writes_an_hour_keeps_its_row_stats_exact() -> Result<()> {
        use token_history::hour_bounds::{Fill, fill_hour};
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        // Old enough to be cold.
        let base = (now_ms() / HOUR_MS / 24 - 5) * 24;
        for (h, n) in [(base, 23), (base + 1, 40)] {
            add(d, &db, &dict, &mut persisted, h, &rows(h, n, 0))?;
        }
        for h in [base, base + 1] {
            let st = stats_of(d, h)?;
            assert_eq!(st, read_back(d, h)?);
            assert!(st.bounds.is_some() && st.norm_skips.unwrap() > 0, "{st:?}");
        }
        assert_eq!(
            stats_of(d, base)?.bounds,
            Some((base * HOUR_MS, base * HOUR_MS + 22_000))
        );
        // Re-seal (a repair): other rows, the stats of the new ones.
        remove_hours(d, &[hour_name(base * HOUR_MS)])?;
        let mut new = rows(base, 9, 1);
        for (i, r) in new.iter_mut().enumerate() {
            r["timestamp"] = (base * HOUR_MS - 16 + i as i64 * 400_000).into();
        }
        add(d, &db, &dict, &mut persisted, base, &new)?;
        let st = stats_of(d, base)?;
        assert_eq!(st, read_back(d, base)?);
        assert_eq!(
            st.bounds,
            Some((base * HOUR_MS - 16, base * HOUR_MS - 16 + 8 * 400_000))
        );
        // Recompression (inline, cold level): same rows, same stats.
        let before = stats_of(d, base + 1)?;
        maintenance::recompress_hour(d, &db, base + 1, maintenance::COLD_LEVEL)?.unwrap();
        assert_eq!(stats_of(d, base + 1)?, before);
        assert_eq!(read_back(d, base + 1)?, before);
        // Blocks cut to 3 rows (`upgrade-hours`): same rows, same stats.
        let blocks = |h: i64| -> Result<i64> {
            Ok(db.query_row("SELECT blocks FROM hours WHERE hour=?1", [h], |r| r.get(0))?)
        };
        let n = blocks(base + 1)?;
        let store = Store::open(d)?;
        maintenance::upgrade_hour(&store, &db, base + 1, 3, 1)?.unwrap();
        drop(store);
        assert!(blocks(base + 1)? > n);
        assert_eq!(stats_of(d, base + 1)?, before);
        assert_eq!(read_back(d, base + 1)?, before);
        // Signatures dropped: same stats.
        drop_old_sigs(d, &db, 0, now_ms())?;
        assert_eq!(stats_of(d, base + 1)?, before);
        assert_eq!(read_back(d, base + 1)?, before);
        // Relocated to another blocks file: unknown, then filled again.
        let name = hour_name((base + 1) * HOUR_MS);
        let file: String = db.query_row(
            "SELECT blocks_file FROM hours WHERE hour=?1",
            [base + 1],
            |r| r.get(0),
        )?;
        let hdir = d.join("hours").join(&name);
        fs::copy(hdir.join(&file), hdir.join("blocks-z9-relocated.t2"))?;
        assert!(maintenance::relocate_blocks(
            d,
            &db,
            base + 1,
            "blocks-z9-relocated.t2"
        )?);
        assert_eq!(stats_of(d, base + 1)?, Default::default());
        let mut s = Store::open(d)?;
        assert_eq!(fill_hour(&mut s, &db, base + 1)?, Fill::Written(before));
        assert_eq!(fill_hour(&mut s, &db, base + 1)?, Fill::Known);
        drop(s);
        // A writer that does not know the columns (older version) re-seals:
        // its row has no stats.
        let row: (String, i64, i64, i64, i64, String) = db.query_row(
            "SELECT name,rows,blocks,data_bytes,sig_bytes,receipt FROM hours WHERE hour=?1",
            [base],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )?;
        db.execute("DELETE FROM hours WHERE hour=?1", [base])?;
        db.execute(
            "INSERT INTO hours(hour,name,rows,blocks,data_bytes,sig_bytes,receipt) VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![base, row.0, row.1, row.2, row.3, row.4, row.5],
        )?;
        assert_eq!(stats_of(d, base)?, Default::default());
        assert_eq!(token_history::hour_bounds::pending(&db)?, vec![base]);
        // `fill-hour-bounds`.
        maintenance::fill_hour_bounds(d, &args(&["history2", "fill-hour-bounds", "x"]))?;
        assert_eq!(stats_of(d, base)?, read_back(d, base)?);
        assert!(token_history::hour_bounds::pending(&db)?.is_empty());
        Ok(())
    }

    /// The fill writes nothing for an hour that changed while it was read:
    /// re-sealed (new row), its blocks file rewritten in place, its stats
    /// written meanwhile.
    #[test]
    fn the_fill_of_an_hour_changed_while_read_writes_nothing() -> Result<()> {
        use token_history::hour_bounds::{Fill, fill_hour_with};
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24;
        add(d, &db, &dict, &mut persisted, base, &rows(base, 12, 0))?;
        let clear = || -> Result<()> {
            db.execute(
                "UPDATE hours SET ts_min=NULL, ts_max=NULL, norm_skips=NULL",
                [],
            )?;
            Ok(())
        };
        let hdir = d.join("hours").join(hour_name(base * HOUR_MS));
        let changes: [(&str, &dyn Fn() -> Result<()>); 3] = [
            ("re-sealed", &|| {
                db.execute("UPDATE hours SET receipt='repaired' WHERE hour=?1", [base])?;
                Ok(())
            }),
            ("rewritten in place", &|| {
                let path = hdir.join("blocks.t2");
                let bytes = fs::read(&path)?;
                std::thread::sleep(std::time::Duration::from_millis(20));
                fs::write(&path, bytes)?;
                Ok(())
            }),
            ("filled meanwhile", &|| {
                db.execute(
                    "UPDATE hours SET ts_min=1, ts_max=2, norm_skips=3 WHERE hour=?1",
                    [base],
                )?;
                Ok(())
            }),
        ];
        for (what, change) in changes {
            clear()?;
            let mut s = Store::open(d)?;
            let (f, _) = fill_hour_with(&mut s, &db, base, Some(change))?;
            let expected = if what == "filled meanwhile" {
                Fill::Known
            } else {
                Fill::Changed
            };
            assert_eq!(f, expected, "{what}");
            let st = stats_of(d, base)?;
            if what == "filled meanwhile" {
                assert_eq!(st.norm_skips, Some(3));
            } else {
                assert_eq!(st, Default::default(), "{what}");
            }
        }
        // The collector's background fill.
        clear()?;
        let mut fill = maintenance::BoundsFill::default();
        assert!(fill.start(d));
        fill.wait();
        assert_eq!(stats_of(d, base)?, read_back(d, base)?);
        Ok(())
    }
}

#[cfg(test)]
mod gap_tests {
    use super::*;

    fn gaps(db: &Connection) -> Vec<(i64, i64, String)> {
        db.prepare("SELECT from_ms,to_ms,reason FROM gaps ORDER BY from_ms")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// Another writer holding the index's write lock (a seal's
    /// transaction; in a store of the old layout, any long reader) no
    /// longer stops the collector: the gap waits in `pending_gaps.jsonl`,
    /// survives a restart, and is written once. A long reader does not
    /// hold it at all (WAL).
    #[test]
    fn a_gap_waits_out_a_long_writer_without_blocking_or_failing() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        fs::create_dir_all(d.join("live"))?;
        drop(open_index(d)?);
        let db = Connection::open(d.join("index.sqlite"))?;
        db.busy_timeout(GAP_LOCK_WAIT)?;
        let long_reader = token_history::index_file::open_read(&d.join("index.sqlite"))?;
        long_reader.execute_batch("BEGIN")?;
        let _: i64 = long_reader.query_row("SELECT count(*) FROM gaps", [], |r| r.get(0))?;
        let reader = Connection::open(d.join("index.sqlite"))?;
        reader.execute_batch("BEGIN IMMEDIATE")?;
        let _: i64 = reader.query_row("SELECT count(*) FROM gaps", [], |r| r.get(0))?;

        let mut pending = PendingGaps::load(d)?;
        let t = Instant::now();
        record_gap(d, &db, &mut pending, 1_000, 5_000, "ingester not running")?;
        assert!(t.elapsed() < std::time::Duration::from_secs(5));
        assert_eq!(pending.gaps.len(), 1);
        assert!(db.is_autocommit());
        assert!(fs::read_to_string(d.join("live/repair_requests"))?.contains('0'));

        // A stop now: the next run loads it; a torn last line is skipped.
        fs::OpenOptions::new()
            .append(true)
            .open(d.join("live/pending_gaps.jsonl"))?
            .write_all(b"{\"from_ms\":7")?;
        let mut pending = PendingGaps::load(d)?;
        assert_eq!(pending.gaps.len(), 1);
        pending.add(6_000, 8_000, "read error")?;
        assert_eq!(PendingGaps::load(d)?.gaps.len(), 2);
        pending.write(&db)?;
        assert_eq!(
            pending.gaps.len(),
            2,
            "still pending while the reader holds the index"
        );

        reader.execute_batch("COMMIT")?;
        pending.write(&db)?;
        assert!(pending.gaps.is_empty());
        assert!(!d.join("live/pending_gaps.jsonl").exists());
        let want = vec![
            (1_000, 5_000, "ingester not running".to_string()),
            (6_000, 8_000, "read error".to_string()),
        ];
        assert_eq!(gaps(&db), want);
        drop(long_reader);

        // Written, then stopped before the file went: not added twice.
        let mut again = PendingGaps::load(d)?;
        again.add(1_000, 5_000, "ingester not running")?;
        again.write(&db)?;
        assert_eq!(gaps(&db), want);
        Ok(())
    }

    /// A store of the old layout (`index.sqlite` a plain file, rollback
    /// journal) is read and written as before until `live` moves it into
    /// `index/` in WAL mode at its start; not while `upgrade-hours` runs.
    #[test]
    fn live_moves_an_old_index_to_wal_unless_upgrade_hours_runs() -> Result<()> {
        use token_history::index_file;
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        fs::create_dir_all(d.join("live"))?;
        {
            let db = Connection::open(d.join("index.sqlite"))?;
            db.execute_batch("PRAGMA journal_mode=DELETE")?;
            db.execute_batch(SCHEMA)?;
        }
        let (db, _, _) = open_rw(d)?;
        record_gap(d, &db, &mut PendingGaps::load(d)?, 1_000, 2_000, "old")?;
        drop(db);
        assert!(!index_file::is_split(d));
        let upgrade = maintenance::try_upgrade_lock(d)?.unwrap();
        migrate_to_wal(d);
        assert!(!index_file::is_split(d));
        drop(upgrade);
        migrate_to_wal(d);
        assert!(index_file::is_split(d));
        let (db, _, _) = open_rw(d)?;
        let mode: String = db.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        assert_eq!(mode, "wal");
        assert_eq!(gaps(&db), vec![(1_000, 2_000, "old".to_string())]);
        Ok(())
    }

    /// The collector's start no longer loads the dictionary.
    #[test]
    fn open_index_creates_the_schema_without_the_dictionary() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = open_index(dir.path())?;
        let n: i64 = db.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name IN ('gaps','keys','hours')",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(n, 3);
        assert!(!dir.path().join("addrs.bin").exists());
        drop(db);
        let (_, _, persisted) = open_rw(dir.path())?;
        assert_eq!(persisted, 0);
        Ok(())
    }
}
