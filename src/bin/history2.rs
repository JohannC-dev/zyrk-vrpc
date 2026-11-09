//! THP2 history: token-clustered blocks, signature sidecar, global token/wallet
//! indexes and exact minute aggregates, rebuilt from a verified THP1 dataset.
//! Provider order only; no chain order or finality is inferred.
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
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
        SCHEMA, Store, TOKEN_DAYS_DAY_INDEX, hour_id, hour_name, parse_entries, parse_postings,
    },
    wallet_trades,
};

#[path = "history2/archives.rs"]
mod live_archives;

#[path = "history2/writer.rs"]
mod live_writer;

const FRAME_LIMIT: u64 = 256 << 20;
const BUCKETS: usize = 32;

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
    rows: u64,
    blocks: Vec<BlockMeta>,
    mints: Vec<(String, Vec<(u32, u32, u32)>)>,
    wallets: HashMap<String, BTreeMap<u32, u8>>,
    /// `wallet_trades` rows of the hour, by trader address.
    trades: Vec<(String, wallet_trades::Trade)>,
    curves: HashMap<String, Curves>,
    unattributed: Unattributed,
    data_bytes: u64,
    sig_bytes: u64,
    receipt: String,
    reduced_bytes: u64,
}

fn read_thp1_frames(dir: &Path) -> Result<(Vec<(u64, u64, usize)>, File)> {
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

type Dict = Mutex<(HashMap<Vec<u8>, u32>, Vec<Vec<u8>>)>;
fn dict_id(d: &Dict, key: Vec<u8>) -> u32 {
    let mut g = d.lock().unwrap();
    let (map, list) = &mut *g;
    if let Some(id) = map.get(&key) {
        return *id;
    }
    let id = list.len() as u32;
    list.push(key.clone());
    map.insert(key, id);
    id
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

/// Writes one THP2 hour (blocks, signatures) from any row source and returns
/// what the index needs. Bounded memory: rows are spilled into hash buckets.
fn seal_hour(
    out: &Path,
    name: &str,
    receipt: String,
    expected: Option<u64>,
    o: &Opts,
    dict: &Dict,
    feed: &mut Feed,
) -> Result<HourResult> {
    let hour = hour_id(name)?;
    let hdir = out.join("hours").join(name);
    let tmp = out.join("tmp").join(name);
    // A partial hour from an interrupted seal is rewritten from its source.
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&hdir)?;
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
    feed(&mut |row| {
        ensure!(
            row.is_object() && line_of(&row).is_some(),
            "row without provider line"
        );
        source_hashes.push(row_hash(&as_stored(&row, o.sig_bytes)?)?);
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
        ..Default::default()
    };
    let mut out_hashes = Vec::with_capacity(expected as usize);
    let mut roles = Vec::new();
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
                wallet_trades::row_trades(row, hour, block, pos as u32, &mut r.trades);
                let (v, s) = reduce(row.clone())?;
                reduced.push(v);
                block_sigs.extend_from_slice(&s[..o.sig_bytes]);
                wallet_roles(row, &mut roles, &mut r.unattributed);
                for (w, role) in roles.drain(..) {
                    *r.wallets.entry(w).or_default().entry(block).or_default() |= role;
                }
                let m = mint_key(row);
                if !m.is_empty() {
                    r.curves.entry(m.to_owned()).or_default().add_row(row);
                }
            }
            let encoded = packed2::encode_with(&reduced, &mut |k| Some(dict_id(dict, k.to_vec())))?;
            r.reduced_bytes += encoded.len() as u64;
            let compressed = zstd::stream::encode_all(encoded.as_slice(), o.level)?;
            // Verify the compressed frame restores every original row exactly.
            let back =
                packed2::decode_with(&zstd::stream::decode_all(compressed.as_slice())?, &|id| {
                    let g = dict.lock().unwrap();
                    let k = g.1.get(id as usize).context("dictionary id")?;
                    ensure!(k.len() == 32, "dictionary id is not an address");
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
                out_hashes.push(row_hash(&e)?);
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
    fs::remove_dir(&tmp)?;
    source_hashes.sort_unstable();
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

#[derive(Default)]
struct Day {
    tokens: HashMap<u32, (Vec<u8>, Curves)>,
    wallets: HashMap<u32, Vec<u8>>,
}

fn flush_day(db: &Connection, day: i64, d: Day) -> Result<()> {
    let tx = db.unchecked_transaction()?;
    {
        let mut st = tx.prepare("INSERT INTO token_days VALUES(?1,?2,?3,?4)")?;
        let mut t: Vec<_> = d.tokens.into_iter().collect();
        t.sort_unstable_by_key(|x| x.0);
        for (id, (blocks, curves)) in t {
            st.execute(params![id, day, blocks, curves.encode()?])?;
        }
        let mut st = tx.prepare("INSERT INTO wallet_days VALUES(?1,?2,?3)")?;
        let mut w: Vec<_> = d.wallets.into_iter().collect();
        w.sort_unstable_by_key(|x| x.0);
        for (id, p) in w {
            st.execute(params![id, day, p])?;
        }
    }
    tx.commit()?;
    Ok(())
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
    let db = Connection::open(out.join("index.sqlite"))?;
    db.execute_batch(SCHEMA)?;
    db.execute_batch(TOKEN_DAYS_DAY_INDEX)?;
    db.execute_batch(wallet_trades::SCHEMA)?;
    let next = AtomicUsize::new(0);
    let (tx, rx) = mpsc::channel::<(usize, Result<HourResult>)>();
    let names_ref = &names;
    let o_ref = &o;
    let errors = Mutex::new(Vec::<String>::new());
    let dict: Dict = Mutex::new((HashMap::new(), Vec::new()));
    let dict_ref = &dict;
    let mut mint_set = std::collections::HashSet::new();
    let mut wallet_set = std::collections::HashSet::new();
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
        let mut day: Option<(i64, Day)> = None;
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
                if day.as_ref().is_some_and(|x| x.0 != d) {
                    let (dd, dv) = day.take().unwrap();
                    flush_day(&db, dd, dv)?;
                }
                let dv = &mut day.get_or_insert_with(|| (d, Day::default())).1;
                let t = db.unchecked_transaction()?;
                t.execute(
                    "INSERT INTO hours VALUES(?1,?2,?3,?4,?5,?6,?7)",
                    params![
                        hour,
                        r.name,
                        r.rows,
                        r.blocks.len(),
                        r.data_bytes,
                        r.sig_bytes,
                        r.receipt
                    ],
                )?;
                {
                    let mut st = t.prepare("INSERT INTO blocks VALUES(?1,?2,?3,?4,?5,?6)")?;
                    for (id, b) in r.blocks.iter().enumerate() {
                        st.execute(params![hour, id, b.offset, b.length, b.rows, b.row_start])?;
                    }
                }
                let trades: Vec<_> = r
                    .trades
                    .iter()
                    .map(|(w, x)| (dict_id(&dict, address_key(w)), x))
                    .collect();
                wallet_trades::insert_hour(&t, hour, trades)?;
                t.commit()?;
                for (mint, parts) in r.mints {
                    let id = dict_id(&dict, address_key(&mint));
                    mint_set.insert(id);
                    let e = dv.tokens.entry(id).or_default();
                    for (b, s, c) in parts {
                        for x in [hod, b as u64, s as u64, c as u64] {
                            put_uint(&mut e.0, x);
                        }
                    }
                    if let Some(c) = r.curves.get(&mint) {
                        e.1.merge(c.clone());
                    }
                }
                let mut ws: Vec<_> = r.wallets.into_iter().collect();
                ws.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                for (w, blocks) in ws {
                    let id = dict_id(&dict, address_key(&w));
                    wallet_set.insert(id);
                    let p = dv.wallets.entry(id).or_default();
                    for (b, role) in blocks {
                        put_uint(p, hod);
                        put_uint(p, b as u64);
                        p.push(role);
                    }
                }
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
        if let Some((dd, dv)) = day.take() {
            flush_day(&db, dd, dv)?;
        }
        Ok(())
    })?;
    let errors = errors.into_inner().unwrap();
    let (mint_count, wallet_count) = (mint_set.len(), wallet_set.len());
    ensure!(errors.is_empty(), "build failed: {errors:?}");
    let t = db.unchecked_transaction()?;
    let (keys, list) = dict.into_inner().unwrap();
    {
        let mut v: Vec<_> = keys.iter().collect();
        v.sort_unstable();
        let mut st = t.prepare("INSERT INTO keys VALUES(?1,?2)")?;
        for (k, id) in v {
            st.execute(params![k, id])?;
        }
    }
    // addrs.bin: 32 bytes per id, direct offset. Frames only reference 32-byte
    // keys; a non-address key (e.g. empty mint) is written as zeros and never
    // decoded from a frame. Zeros are also the real System Program address.
    let mut flat = Vec::with_capacity(list.len() * 32);
    for k in &list {
        flat.extend_from_slice(if k.len() == 32 { k } else { &[0u8; 32] });
    }
    fs::write(out.join("addrs.bin"), &flat)?;
    File::open(out.join("addrs.bin"))?.sync_all()?;
    let report = json!({
        "format": "THP2", "source": src, "hours": names.len(), "rows": rows,
        "block_rows": o.block_rows, "max_block_rows": o.max_block_rows, "zstd_level": o.level, "sig_bytes_per_row": o.sig_bytes,
        "mints": mint_count, "wallets": wallet_count, "dictionary_keys": list.len(),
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
    let index_bytes = fs::metadata(out.join("index.sqlite"))?.len() + flat.len() as u64;
    let mut report = report;
    report["index_bytes"] = index_bytes.into();
    report["addrs_bin_bytes"] = flat.len().into();
    report["total_bytes"] = (data_bytes + sig_bytes + index_bytes).into();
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
        'outer: for (day, blob) in s.days("token_days", "mint", id, "blocks", sd, ud)? {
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
        bucket >= 60 && bucket % 60 == 0 && bucket <= 86_400,
        "bucket must be a multiple of 60 s, at most one day"
    );
    let mut all = Curves::default();
    let mut bytes = 0usize;
    if let Some(id) = s.id(mint)? {
        for (_, blob) in s.days("token_days", "mint", id, "curves", sd, ud)? {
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

fn wallet(dir: &Path, w: &str, a: &Args) -> Result<()> {
    let t0 = Instant::now();
    let mut s = Store::open(dir)?;
    let (since, until, sd, ud) = day_range(a)?;
    let limit: usize = a.num("--limit", 1000)?;
    ensure!(
        (1..=100_000).contains(&limit),
        "limit must be in 1..=100000"
    );
    let role = match a.opt("--role").unwrap_or("buy") {
        "buy" => ROLE_BUY,
        "sell" => ROLE_SELL,
        "signer" => ROLE_SIGNER,
        r => bail!("unknown role {r}"),
    };
    // cursor = hour:block:row:op of the last returned item; resume strictly after it.
    let after: Option<(i64, u32, u32, u32)> = match a.opt("--after") {
        Some(c) => {
            let p: Vec<i64> = c.split(':').map(str::parse).collect::<Result<_, _>>()?;
            ensure!(p.len() == 4, "cursor format hour:block:row:op");
            Some((p[0], p[1] as u32, p[2] as u32, p[3] as u32))
        }
        None => None,
    };
    let mut out = BufWriter::new(std::io::stdout().lock());
    let mut n = 0usize;
    let mut next: Option<String> = None;
    let mut truncated = false;
    let mut postings_scanned = 0;
    if let Some(id) = s.id(w)? {
        'outer: for (day, blob) in s.days("wallet_days", "wallet", id, "postings", sd, ud)? {
            let mut ps = parse_postings(&blob)?;
            ps.sort_unstable();
            for (hod, block, roles) in ps {
                let hour = day * 24 + hod as i64;
                if roles & role == 0 || after.is_some_and(|c| (hour, block) < (c.0, c.1)) {
                    continue;
                }
                postings_scanned += 1;
                let (_, rows) = s.block(hour, block)?;
                let rows = rows.to_vec();
                for (ri, row) in rows.iter().enumerate() {
                    if !in_range(row, since, until) {
                        continue;
                    }
                    let mut items: Vec<(u32, Value)> = Vec::new();
                    if role == ROLE_SIGNER {
                        if row.get("txSigner").and_then(Value::as_str) == Some(w) {
                            items.push((0, json!({"row": row})));
                        }
                    } else if let Some(ops) = row.get("breakdown").and_then(Value::as_array) {
                        let want = if role == ROLE_BUY { "buy" } else { "sell" };
                        for (oi, op) in ops.iter().enumerate() {
                            if op.get("trader").and_then(Value::as_str) == Some(w)
                                && op.get("action").and_then(Value::as_str) == Some(want)
                            {
                                items.push((oi as u32, json!({
                                    "mint": row.get("mint"), "pool": row.get("pool"), "poolId": row.get("poolId"),
                                    "quoteMint": row.get("quoteMint"), "decimals": row.get("decimals"),
                                    "quoteDecimals": row.get("quoteDecimals"),
                                    "tokenAmount": op.get("tokenAmount"), "quoteAmount": op.get("quoteAmount"),
                                    "rowAction": row.get("action"), "opIndex": oi, "opsInRow": ops.len(),
                                    "txSigner": row.get("txSigner"),
                                    "signerIsTrader": row.get("txSigner").and_then(Value::as_str) == Some(w),
                                    "signature": row.get("signature"), "signaturePrefix": row.get(SIG_PREFIX),
                                    "slot": row.get("block"),
                                    "timestamp": row.get("timestamp"), "archiveLine": row.get("_archiveLine"), "liveLine": row.get("_liveLine"),
                                    "hour": s.hours.get(&hour)})));
                            }
                        }
                    }
                    for (oi, mut item) in items {
                        let key = (hour, block, ri as u32, oi);
                        if after.is_some_and(|c| key <= c) {
                            continue;
                        }
                        if n >= limit {
                            truncated = true;
                            break 'outer;
                        }
                        let cur = format!("{}:{}:{}:{}", key.0, key.1, key.2, key.3);
                        item["cursor"] = cur.clone().into();
                        serde_json::to_writer(&mut out, &item)?;
                        out.write_all(b"\n")?;
                        n += 1;
                        next = Some(cur);
                    }
                }
            }
        }
    }
    out.flush()?;
    // next_cursor is only given when the limit stopped the scan.
    let next = if truncated { next } else { None };
    eprintln!(
        "{}",
        json!({"items": n, "next_cursor": next, "postings_scanned": postings_scanned,
        "blocks_read": s.blocks_read, "bytes_read": s.compressed_read, "seconds": t0.elapsed().as_secs_f64()})
    );
    Ok(())
}

/// Independent check: every source row restored exactly, token index covers
/// every row exactly once, wallet postings and curves recomputed from blocks.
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
    let db = Connection::open(dir.join("index.sqlite"))?;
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

/// Most active mints (indexed rows) and wallets (buy postings), to pick test cases.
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
    for row in
        s.db.prepare("SELECT mint,blocks FROM token_days")?
            .query_map([], |r| Ok((r.get::<_, u32>(0)?, r.get::<_, Vec<u8>>(1)?)))?
    {
        let (m, b) = row?;
        *mints.entry(m).or_default() += parse_entries(&b, 4)?.iter().map(|e| e[3]).sum::<u64>();
    }
    let mut buys: HashMap<u32, u64> = HashMap::new();
    for row in
        s.db.prepare("SELECT wallet,postings FROM wallet_days")?
            .query_map([], |r| Ok((r.get::<_, u32>(0)?, r.get::<_, Vec<u8>>(1)?)))?
    {
        let (w, p) = row?;
        *buys.entry(w).or_default() += parse_postings(&p)?
            .iter()
            .filter(|x| x.2 & ROLE_BUY != 0)
            .count() as u64;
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
        json!({"mints_by_rows": pick(mints)?, "wallets_by_buy_postings": pick(buys)?})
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
    let wallets: HashMap<Vec<u8>, u32> =
        s.db.prepare("SELECT addr,id FROM keys")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?;
    let mut total = 0u64;
    let mut ops_total = 0u64;
    let mut days: BTreeMap<i64, Vec<(i64, String, u64, u32)>> = BTreeMap::new();
    for h in hours {
        days.entry(h.0.div_euclid(24)).or_default().push(h);
    }
    for (day, hs) in days {
        let mut expect_wallets: HashMap<u32, Vec<u8>> = HashMap::new();
        let mut expect_curves: HashMap<u32, Curves> = HashMap::new();
        let mut roles = Vec::new();
        let mut un = Unattributed::default();
        // token index -> rows covered exactly once and pointing at the right mint
        let tok: Vec<(u32, Vec<u8>)> =
            s.db.prepare("SELECT mint,blocks FROM token_days WHERE day=?1")?
                .query_map([day], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<_, _>>()?;
        for (hour, name, rows, nblocks) in &hs {
            let mut cov = vec![0u8; *rows as usize];
            let mut out_hashes = Vec::with_capacity(*rows as usize);
            let mut wmap: HashMap<u32, BTreeMap<u32, u8>> = HashMap::new();
            for b in 0..*nblocks {
                let block = s.block(*hour, b)?.1.to_vec();
                for row in &block {
                    out_hashes.push(row_hash(row)?);
                    wallet_roles(row, &mut roles, &mut un);
                    for (w, role) in roles.drain(..) {
                        let id = *wallets
                            .get(&address_key(&w))
                            .context("wallet missing from dictionary")?;
                        *wmap.entry(id).or_default().entry(b).or_default() |= role;
                    }
                    ops_total += row
                        .get("breakdown")
                        .and_then(Value::as_array)
                        .map_or(0, |v| v.len() as u64);
                }
            }
            let mut ws: Vec<_> = wmap.into_iter().collect();
            ws.sort_unstable_by_key(|x| x.0);
            for (id, bl) in ws {
                let p = expect_wallets.entry(id).or_default();
                for (b, role) in bl {
                    put_uint(p, hour.rem_euclid(24) as u64);
                    put_uint(p, b as u64);
                    p.push(role);
                }
            }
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
        let got: HashMap<u32, Vec<u8>> =
            s.db.prepare("SELECT wallet,postings FROM wallet_days WHERE day=?1")?
                .query_map([day], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<_, _>>()?;
        ensure!(got == expect_wallets, "wallet postings differ on day {day}");
        let got: HashMap<u32, Vec<u8>> =
            s.db.prepare("SELECT mint,curves FROM token_days WHERE day=?1")?
                .query_map([day], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<_, _>>()?;
        for (mid, blob) in got {
            let c = Curves::decode(&blob)?;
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
fn open_rw(dir: &Path) -> Result<(Connection, Dict, usize)> {
    let fresh = !dir.join("index.sqlite").exists();
    fs::create_dir_all(dir.join("hours"))?;
    let db = Connection::open(dir.join("index.sqlite"))?;
    db.busy_timeout(std::time::Duration::from_secs(60))?;
    if fresh {
        db.execute_batch(SCHEMA)?;
    }
    db.execute_batch(LIVE_SCHEMA)?;
    db.execute_batch(TOKEN_DAYS_DAY_INDEX)?;
    db.execute_batch(wallet_trades::SCHEMA)?;
    if !dir.join("report.json").exists() {
        let r = json!({"format": "THP2", "sig_bytes_per_row": SIG, "provider_order_only": true,
            "note": "incremental store; sizes are those of the files on disk"});
        fs::write(dir.join("report.json"), serde_json::to_vec_pretty(&r)?)?;
    }
    let mut map = HashMap::new();
    let mut list: Vec<Vec<u8>>;
    {
        let mut st = db.prepare("SELECT addr,id FROM keys ORDER BY id")?;
        let mut q = st.query([])?;
        // Ids are offsets in addrs.bin. Ids of tokens pruned from the lookup
        // table leave holes; the committed length is the highest id + 1.
        while let Some(r) = q.next()? {
            let (k, id): (Vec<u8>, u32) = (r.get(0)?, r.get(1)?);
            map.insert(k, id);
        }
        let n: Option<u32> = db.query_row("SELECT max(id) FROM keys", [], |r| r.get(0))?;
        let n = n.map_or(0, |m| m as usize + 1);
        let flat = fs::read(dir.join("addrs.bin")).unwrap_or_default();
        ensure!(
            flat.len() >= n * 32,
            "addrs.bin shorter than the dictionary"
        );
        list = flat[..n * 32].chunks(32).map(<[u8]>::to_vec).collect();
        for (k, id) in &map {
            if k.len() != 32 {
                list[*id as usize] = k.clone();
            }
        }
    }
    let n = list.len();
    let f = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .open(dir.join("addrs.bin"))?;
    ensure!(
        f.metadata()?.len() >= n as u64 * 32,
        "addrs.bin shorter than the dictionary"
    );
    f.set_len(n as u64 * 32)?;
    f.sync_all()?;
    Ok((db, Mutex::new((map, list)), n))
}

/// Adds one sealed hour to the store: dictionary, hour, blocks, token and
/// wallet day rows (merged with rows already present for that day).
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
        tokens.push((dict_id(dict, address_key(mint)), e, r.curves.get(mint)));
    }
    let mut wallets = Vec::with_capacity(r.wallets.len());
    for (w, blocks) in &r.wallets {
        let mut p = Vec::new();
        for (b, role) in blocks {
            put_uint(&mut p, hod);
            put_uint(&mut p, *b as u64);
            p.push(*role);
        }
        wallets.push((dict_id(dict, address_key(w)), p));
    }
    tokens.sort_unstable_by_key(|x| x.0);
    wallets.sort_unstable_by_key(|x| x.0);
    // Read existing blocks before taking SQLite's write lock. Cache spilling can
    // make that lock exclusive, including against a second connection here.
    let mut merged_tokens = Vec::with_capacity(tokens.len());
    for (id, mut entries, incoming) in tokens {
        let old: Option<(Vec<u8>, Vec<u8>)> = db
            .query_row(
                "SELECT blocks,curves FROM token_days WHERE mint=?1 AND day=?2",
                params![id, day],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let mut curves = incoming.cloned().unwrap_or_default();
        if let Some((blocks, encoded_curves)) = old {
            curves =
                merge_hour_curves(dir, hour, &blocks, Curves::decode(&encoded_curves)?, curves)?;
            let mut blocks = blocks;
            blocks.extend(entries);
            entries = blocks;
        }
        merged_tokens.push((id, entries, curves.encode()?));
    }
    let trades: Vec<_> = r
        .trades
        .iter()
        .map(|(w, x)| (dict_id(dict, address_key(w)), x))
        .collect();
    let fresh: Vec<Vec<u8>> = dict.lock().unwrap().1[*persisted..].to_vec();
    let mut flat = Vec::with_capacity(fresh.len() * 32);
    for k in &fresh {
        flat.extend_from_slice(if k.len() == 32 { k } else { &[0u8; 32] });
    }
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
            t.execute(
                "INSERT INTO hours VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![
                    hour,
                    r.name,
                    r.rows,
                    r.blocks.len(),
                    r.data_bytes,
                    r.sig_bytes,
                    r.receipt
                ],
            )?;
            let mut st = t.prepare("INSERT INTO blocks VALUES(?1,?2,?3,?4,?5,?6)")?;
            for (id, b) in r.blocks.iter().enumerate() {
                st.execute(params![hour, id, b.offset, b.length, b.rows, b.row_start])?;
            }
            let mut put = t.prepare("INSERT OR REPLACE INTO token_days VALUES(?1,?2,?3,?4)")?;
            for (id, entries, curves) in merged_tokens {
                put.execute(params![id, day, entries, curves])?;
            }
            let mut get =
                t.prepare("SELECT postings FROM wallet_days WHERE wallet=?1 AND day=?2")?;
            let mut put = t.prepare("INSERT OR REPLACE INTO wallet_days VALUES(?1,?2,?3)")?;
            for (id, p) in wallets {
                let mut old: Vec<u8> = get
                    .query_row(params![id, day], |x| x.get(0))
                    .optional()?
                    .unwrap_or_default();
                old.extend(p);
                put.execute(params![id, day, old])?;
            }
            wallet_trades::insert_hour(&t, hour, trades)?;
        }
        t.commit()?;
        Ok(())
    })();
    if let Err(error) = publish {
        // No committed hour references these appended addresses. Keep the in-memory
        // dictionary so the same prepared hour can be retried without downloading.
        f.set_len(*persisted as u64 * 32)?;
        f.sync_all()?;
        return Err(error);
    }
    *persisted += fresh.len();
    Ok(())
}

fn merge_hour_curves(
    dir: &Path,
    hour: i64,
    postings: &[u8],
    mut existing: Curves,
    mut incoming: Curves,
) -> Result<Curves> {
    let mut entries = parse_entries(postings, 4)?;
    entries.sort_unstable();
    let hod = hour.rem_euclid(24) as u64;
    if entries.first().is_none_or(|e| e[0] > hod) {
        incoming.merge(existing);
        return Ok(incoming);
    }
    if entries.last().is_some_and(|e| e[0] < hod) {
        existing.merge(incoming);
        return Ok(existing);
    }
    // Provider order only affects candles sharing a minute in the same series.
    // Filling a hole with disjoint minutes can use the stored aggregates directly.
    let overlaps = incoming.series.iter().any(|(key, series)| {
        existing.series.get(key).is_some_and(|old| {
            series
                .minutes
                .keys()
                .any(|minute| old.minutes.contains_key(minute))
        })
    });
    if !overlaps {
        existing.merge(incoming);
        return Ok(existing);
    }
    // A resumed import can fill a hole between stored hours. Rebuild this mint's
    // curves in provider order so overlapping boundary minutes keep their OHLC.
    let mut store = Store::open(dir)?;
    let mut ordered = BTreeMap::<u64, Curves>::new();
    ordered.insert(hod, incoming);
    for e in entries {
        let rows = &store
            .block(hour.div_euclid(24) * 24 + e[0] as i64, e[1] as u32)?
            .1;
        for row in &rows[e[2] as usize..(e[2] + e[3]) as usize] {
            ordered.entry(e[0]).or_default().add_row(row);
        }
    }
    let mut merged = Curves::default();
    for curves in ordered.into_values() {
        merged.merge(curves);
    }
    Ok(merged)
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
const SEALED_KEEP_MS: i64 = 48 * HOUR_MS;
const ARCHIVE_ORIGIN: &str = "https://replay.pumpapi.io/";

/// Archive projection, identical to the THP1 import: every input line counts
/// for `_archiveLine` (1-based), only pump/pump-amm events are kept.
fn project_archive(line_no: u64, mut row: Value) -> Result<Option<Value>> {
    if !matches!(row["pool"].as_str(), Some("pump" | "pump-amm")) {
        return Ok(None);
    }
    let o = row.as_object_mut().context("event object")?;
    ensure!(!o.contains_key("_archiveLine"), "reserved provenance key");
    for k in token_history::pumpapi::OMIT_V2 {
        o.remove(*k);
    }
    o.insert("_archiveLine".into(), line_no.into());
    Ok(Some(row))
}

fn agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .timeout_global(Some(std::time::Duration::from_secs(1800)))
        .build()
        .into()
}

/// Archive file (key, size) of one hour, from the day manifest; None if not
/// published yet.
fn archive_entry(hour: i64) -> Result<Option<(String, u64)>> {
    let name = hour_name(hour * HOUR_MS);
    let (day, hh) = name.rsplit_once('-').unwrap();
    let prefix = format!("{}/", day.replace('-', "/"));
    let key = format!("{prefix}{hh}.jsonl.zst");
    let m: Value = agent()
        .get(format!("{ARCHIVE_ORIGIN}{prefix}"))
        .call()?
        .body_mut()
        .read_json()?;
    ensure!(m["prefix"] == prefix.as_str(), "unexpected manifest prefix");
    Ok(m["files"]
        .as_array()
        .context("manifest files")?
        .iter()
        .find(|f| f["key"] == key.as_str())
        .and_then(|f| Some((key.clone(), f["size"].as_u64()?))))
}

/// Downloads one archive hour (size and SHA-256 checked), seals it and adds it
/// to the store. The download is deleted afterwards.
/// Downloads `url` to `part`, checking the manifest size; returns its SHA-256.
fn download_archive(part: &Path, url: &str, size: u64) -> Result<String> {
    let mut last = String::new();
    for attempt in 0..4u32 {
        if attempt > 0 {
            std::thread::sleep(std::time::Duration::from_secs(10 << attempt));
        }
        let r = (|| -> Result<String> {
            let mut resp = agent()
                .get(url)
                .header("Accept-Encoding", "identity")
                .call()?;
            let mut input = resp.body_mut().as_reader().take(size + 1);
            let mut f = File::create(part)?;
            let mut digest = Sha256::new();
            let mut buf = vec![0u8; 1 << 17];
            let mut n = 0u64;
            loop {
                let k = input.read(&mut buf)?;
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
            Err(e) => last = format!("{e:#}"),
        }
    }
    bail!("download of {url} failed: {last}")
}

/// Compares a live hour of the store with the provider archive of the same
/// hour, event by event (content without signature and provenance fields).
/// Read-only for the store; the archive is downloaded to WORK and deleted.
fn compare_archive(dir: &Path, name: &str, work: &Path) -> Result<()> {
    let hour = hour_id(name)?;
    let (key, size) = archive_entry(hour)?.context("archive not published yet")?;
    fs::create_dir_all(work)?;
    let part = work.join(format!("{name}.archive"));
    let sha = download_archive(&part, &format!("{ARCHIVE_ORIGIN}{key}"), size)?;
    let mut count: HashMap<[u8; 32], i64> = HashMap::new();
    let (mut archive_rows, mut lines) = (0u64, 0u64);
    let mut d = zstd::stream::read::Decoder::new(File::open(&part)?)?;
    d.window_log_max(31)?;
    for line in BufReader::new(d).split(b'\n') {
        let line = line?;
        lines += 1;
        if line.is_empty() {
            continue;
        }
        if let Some(row) = project_archive(lines, serde_json::from_slice(&line)?)? {
            archive_rows += 1;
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

fn import_archive(
    dir: &Path,
    db: &Connection,
    dict: &Dict,
    persisted: &mut usize,
    hour: i64,
    key: &str,
    size: u64,
    o: &Opts,
) -> Result<()> {
    let t0 = Instant::now();
    let r = fetch_archive_hour(dir, hour, key, size, o, dict)?;
    let (name, rows) = (r.name.clone(), r.rows);
    append_hour(dir, db, dict, persisted, &r)?;
    eprintln!(
        "{}",
        json!({"archive_imported": name, "rows": rows, "seconds": t0.elapsed().as_secs_f64()})
    );
    Ok(())
}

/// Downloads and seals one archive hour (files only; the index is untouched).
/// Safe to run in parallel: the dictionary is shared.
fn fetch_archive_hour(
    dir: &Path,
    hour: i64,
    key: &str,
    size: u64,
    o: &Opts,
    dict: &Dict,
) -> Result<HourResult> {
    let name = hour_name(hour * HOUR_MS);
    let tmp = dir.join("tmp");
    fs::create_dir_all(&tmp)?;
    let part = tmp.join(format!("{name}.archive"));
    let url = format!("{ARCHIVE_ORIGIN}{key}");
    let sha = download_archive(&part, &url, size)?;
    let receipt = json!({"key": key, "url": url, "source_bytes": size, "source_sha256": sha,
        "provider_order_only": true, "projection": "pumpapi-economic-v1"})
    .to_string();
    let mut lines = 0u64;
    let r = seal_hour(dir, &name, receipt, None, o, dict, &mut |emit| {
        let mut d = zstd::stream::read::Decoder::new(File::open(&part)?)?;
        d.window_log_max(31)?;
        for line in BufReader::new(d).split(b'\n') {
            let line = line?;
            lines += 1;
            if line.is_empty() {
                continue;
            }
            let v: Value =
                serde_json::from_slice(&line).with_context(|| format!("archive line {lines}"))?;
            if let Some(row) = project_archive(lines, v)? {
                emit(row)?;
            }
        }
        Ok(())
    })?;
    let rows = r.rows;
    fs::write(
        dir.join("hours").join(&name).join("source-report.json"),
        serde_json::to_vec(
            &json!({"rows": rows, "lines": lines, "source": url, "source_sha256": sha}),
        )?,
    )?;
    fs::remove_file(&part)?;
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
    }
    Ok(Sha256::digest(serde_json::to_vec(&v)?).into())
}

fn hour_present(db: &Connection, hour: i64) -> Result<bool> {
    Ok(
        db.query_row("SELECT count(*) FROM hours WHERE hour=?1", [hour], |r| {
            r.get::<_, i64>(0)
        })? > 0,
    )
}

/// Removes every UTC day strictly before `first_day`: index rows, hours,
/// blocks and data files. The address dictionary is not compacted.
fn prune_days(dir: &Path, db: &Connection, dict: &Dict, first_day: i64) -> Result<()> {
    let old: Vec<(i64, String)> = db
        .prepare("SELECT hour,name FROM hours WHERE hour < ?1 ORDER BY hour")?
        .query_map([first_day * 24], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    if old.is_empty() {
        return Ok(());
    }
    let t = db.unchecked_transaction()?;
    // Tokens leaving the window entirely: their mint and pool addresses leave
    // the lookup table (wallets stay). The 32 bytes in addrs.bin are kept: ids
    // are offsets, and an address seen again simply gets a new id.
    let gone: Vec<(u32, Vec<u8>)> = t
        .prepare("SELECT mint, curves FROM token_days WHERE day < ?1 AND mint NOT IN (SELECT mint FROM token_days WHERE day >= ?1)")?
        .query_map([first_day], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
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
    {
        let mut st = t.prepare("DELETE FROM keys WHERE addr=?1")?;
        let mut g = dict.lock().unwrap();
        for k in &drop_keys {
            st.execute([k])?;
            g.0.remove(k);
        }
    }
    wallet_trades::delete_hours(&t, i64::MIN, first_day * 24)?;
    t.execute("DELETE FROM token_days WHERE day < ?1", [first_day])?;
    t.execute("DELETE FROM wallet_days WHERE day < ?1", [first_day])?;
    t.execute("DELETE FROM blocks WHERE hour < ?1", [first_day * 24])?;
    t.execute("DELETE FROM hours WHERE hour < ?1", [first_day * 24])?;
    t.execute(
        "DELETE FROM gaps WHERE to_ms <= ?1",
        [first_day * 24 * HOUR_MS],
    )?;
    t.commit()?;
    for (_, name) in &old {
        let _ = fs::remove_dir_all(dir.join("hours").join(name));
    }
    eprintln!(
        "{}",
        json!({"pruned_hours": old.len(), "token_keys_removed": drop_keys.len(), "before_day": hour_name(first_day * 24 * HOUR_MS)})
    );
    Ok(())
}

// A complete archive replaces any recorded live gap in this hour. Recording it
// also prevents the later live catch-up from downloading the same archive again.
fn record_archive_coverage(dir: &Path, db: &Connection, h: i64) -> Result<()> {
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
    let requested = fs::read_to_string(dir.join("live/repair_requests"))
        .unwrap_or_default()
        .lines()
        .any(|line| line.trim().parse::<i64>().ok() == Some(h));
    if !requested {
        return Ok(());
    }
    let mut fd = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("live/repaired"))?;
    writeln!(fd, "{h}")?;
    fd.sync_all()?;
    Ok(())
}

/// Materializes one recent journal and one repair, then performs retention.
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
    for h in hours {
        // Time rule, independent of messages: the ingester closes an hour at
        // end + GRACE; it is sealed only 30 s later.
        if open.contains(&h) || now_ms() < (h + 1) * HOUR_MS + GRACE_MS + 30_000 {
            continue;
        }
        if h == b && !hour_present(db, b - 1)? {
            continue;
        }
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
            // A long reader or the wallet_trades migration can hold the write lock
            // past busy_timeout; the prepared hour is retried, never dropped.
            loop {
                match append_hour(dir, db, dict, persisted, &r) {
                    Err(e) if live_archives::is_busy(&e) => {
                        eprintln!("{}", json!({"seal_retry": name, "error": format!("{e:#}")}));
                        std::thread::sleep(std::time::Duration::from_secs(5));
                    }
                    other => break other?,
                }
            }
            eprintln!(
                "{}",
                json!({"sealed": name, "rows": rows, "handoff_window_rows": window,
                "handoff_already_in_archive": dropped, "seconds": t0.elapsed().as_secs_f64()})
            );
        }
        // Kept for the serving consumer (token-api) for SEALED_KEEP_MS, then pruned.
        let sealed = jdir.join("sealed");
        fs::create_dir_all(&sealed)?;
        fs::rename(&path, sealed.join(format!("{name}.jsonl.zst")))?;
        // Yield to archive catch-up between completed live hours.
        break;
    }
    if let Ok(rd) = fs::read_dir(jdir.join("sealed")) {
        for e in rd.flatten() {
            let n = e.file_name().to_string_lossy().into_owned();
            if let Some(h) = n.strip_suffix(".jsonl.zst").and_then(|n| hour_id(n).ok())
                && (h + 1) * HOUR_MS + SEALED_KEEP_MS < now_ms()
            {
                fs::remove_file(e.path())?;
            }
        }
    }
    // Gap repair: hours touched by a live gap are replaced by their archive
    // once sealed and published (requests appended by the ingester).
    let lv = dir.join("live");
    let req: std::collections::BTreeSet<i64> = fs::read_to_string(lv.join("repair_requests"))
        .unwrap_or_default()
        .lines()
        .filter_map(|l| l.trim().parse().ok())
        .collect();
    let done: std::collections::BTreeSet<i64> = fs::read_to_string(lv.join("repaired"))
        .unwrap_or_default()
        .lines()
        .filter_map(|l| l.trim().parse().ok())
        .collect();
    for &h in req.iter().rev().filter(|h| !done.contains(h)) {
        let name = hour_name(h * HOUR_MS);
        if open.contains(&h)
            || lv.join(format!("{name}.jsonl.zst")).exists()
            || now_ms() < (h + 1) * HOUR_MS + 60_000
        {
            continue;
        }
        let Some((key, size)) = archive_entry(h)? else {
            continue;
        };
        if hour_present(db, h)? {
            remove_hours(dir, std::slice::from_ref(&name))?;
        }
        import_archive(dir, db, dict, persisted, h, &key, size, o)?;
        record_archive_coverage(dir, db, h)?;
        eprintln!("{}", json!({"repaired_from_archive": name}));
        break;
    }
    // Rolling retention by whole UTC days.
    let keep_days: i64 = fs::read_to_string(lv.join("retention_days"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(30);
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

fn record_gap(dir: &Path, db: &Connection, from: i64, to: i64, reason: &str) -> Result<()> {
    if to > from {
        // Ask the writer to replace the touched hours by their archives.
        let mut fd = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join("live").join("repair_requests"))?;
        for h in from.div_euclid(HOUR_MS)..=(to - 1).div_euclid(HOUR_MS) {
            writeln!(fd, "{h}")?;
        }
        fd.sync_all()?;
        db.execute(
            "INSERT INTO gaps VALUES(?1,?2,?3)",
            params![from, to, reason],
        )?;
        eprintln!(
            "{}",
            json!({"gap_ms": to - from, "from_ms": from, "to_ms": to, "reason": reason})
        );
    }
    Ok(())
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
        .write(true)
        .open(&lock)?;
    _lock
        .try_lock()
        .map_err(|_| anyhow::anyhow!("another live ingester holds {}", lock.display()))?;
    let (db, dict, persisted) = open_rw(dir)?;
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
    drop((db, dict, persisted));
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
    let gdb = Connection::open(dir.join("index.sqlite"))?;
    gdb.busy_timeout(std::time::Duration::from_secs(60))?;
    let (mut received, mut kept, mut duplicates, mut before_handoff, mut late) =
        (0u64, 0u64, 0u64, 0u64, 0u64);
    let mut recent: HashMap<[u8; 32], i64> = HashMap::new();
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
                last_flush = Instant::now();
                if js.close_expired(now_ms())? {
                    writer.send(&open_list(&js))?;
                }
                if last_log.elapsed().as_secs() >= 60 {
                    last_log = Instant::now();
                    eprintln!(
                        "{}",
                        json!({"received": received, "kept": kept, "duplicates": duplicates,
                        "before_handoff": before_handoff, "late": late, "open_hours": js.open.len()})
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
                    record_gap(dir, &gdb, l, rx, &reason)?;
                }
                first = false;
            }
            last_rx = Some(rx);
            let v: Value = serde_json::from_slice(&data).context("invalid WS JSON")?;
            let events = match v {
                Value::Array(a) => a,
                v => vec![v],
            };
            for mut row in events {
                received += 1;
                if !matches!(row["pool"].as_str(), Some("pump" | "pump-amm")) {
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
                        && !o2.contains_key("_archiveLine"),
                    "reserved provenance key"
                );
                for k in token_history::pumpapi::OMIT_V2 {
                    o2.remove(*k);
                }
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
                if !js.open.contains_key(&hour) {
                    let (j, _) = Journal::open(dir, hour)?;
                    js.open.insert(hour, j);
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
    drop(writer);
    println!(
        "{}",
        json!({"received": received, "kept": kept, "duplicates": duplicates,
        "before_handoff": before_handoff, "late": late, "seconds": started.elapsed().as_secs_f64()})
    );
    Ok(())
}

/// Removes whole hours from a store (index rows, blocks, curve minutes of the
/// hour, data files). Curves are cut by minute: only valid when no event of
/// these hours lies outside them (checked: the hour must hold no row outside).
fn remove_hours(dir: &Path, names: &[String]) -> Result<()> {
    let mut s = Store::open(dir)?;
    for name in names {
        let hour = hour_id(name)?;
        let nblocks: u32 =
            s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
                r.get(0)
            })?;
        for b in 0..nblocks {
            for row in s.block(hour, b)?.1 {
                let t = row["timestamp"].as_i64().context("timestamp")?;
                ensure!(
                    t.div_euclid(HOUR_MS) == hour,
                    "{name} holds an event outside its hour; minute cut would be wrong"
                );
            }
        }
    }
    drop(s);
    let db = Connection::open(dir.join("index.sqlite"))?;
    db.execute_batch(wallet_trades::SCHEMA)?;
    let t = db.unchecked_transaction()?;
    for name in names {
        let hour = hour_id(name)?;
        wallet_trades::delete_hours(&t, hour, hour + 1)?;
        let (day, hod) = (hour.div_euclid(24), hour.rem_euclid(24) as u64);
        let (m0, m1) = ((hour * 60) as u32, (hour * 60 + 60) as u32);
        let toks: Vec<(u32, Vec<u8>, Vec<u8>)> = t
            .prepare("SELECT mint,blocks,curves FROM token_days WHERE day=?1")?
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
            if nb.is_empty() {
                t.execute(
                    "DELETE FROM token_days WHERE mint=?1 AND day=?2",
                    params![mint, day],
                )?;
            } else {
                t.execute(
                    "UPDATE token_days SET blocks=?3, curves=?4 WHERE mint=?1 AND day=?2",
                    params![mint, day, nb, c.encode()?],
                )?;
            }
        }
        let ws: Vec<(u32, Vec<u8>)> = t
            .prepare("SELECT wallet,postings FROM wallet_days WHERE day=?1")?
            .query_map([day], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?;
        for (w, blob) in ws {
            let p = parse_postings(&blob)?;
            if !p.iter().any(|x| x.0 == hod) {
                continue;
            }
            let mut nb = Vec::new();
            for (h, b, role) in p.into_iter().filter(|x| x.0 != hod) {
                put_uint(&mut nb, h);
                put_uint(&mut nb, b as u64);
                nb.push(role);
            }
            if nb.is_empty() {
                t.execute(
                    "DELETE FROM wallet_days WHERE wallet=?1 AND day=?2",
                    params![w, day],
                )?;
            } else {
                t.execute(
                    "UPDATE wallet_days SET postings=?3 WHERE wallet=?1 AND day=?2",
                    params![w, day, nb],
                )?;
            }
        }
        t.execute("DELETE FROM blocks WHERE hour=?1", [hour])?;
        t.execute("DELETE FROM hours WHERE hour=?1", [hour])?;
    }
    t.commit()?;
    for name in names {
        fs::remove_dir_all(dir.join("hours").join(name))?;
    }
    println!("{}", json!({"removed_hours": names}));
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
                max_block_rows: a.num("--max-block-rows", 8192)?,
                level: a.num("--level", 9)?,
                sig_bytes: a.num("--sig-bytes", SIG)?,
                workers: a.num("--workers", 3)?,
                hours: a.num("--hours", usize::MAX)?,
            },
        ),
        Some("token") if v.len() >= 4 => token(Path::new(&v[2]), &v[3], &a),
        Some("curve") if v.len() >= 4 => curve(Path::new(&v[2]), &v[3], &a),
        Some("wallet") if v.len() >= 4 => wallet(Path::new(&v[2]), &v[3], &a),
        Some("verify") if v.len() >= 3 => verify(Path::new(&v[2]), v.get(3).map(Path::new)),
        Some("top") if v.len() >= 3 => top(Path::new(&v[2]), &a),
        Some("drop-sigs") if v.len() >= 3 => drop_sigs(Path::new(&v[2]), &a),
        Some("live") if v.len() >= 3 => live(Path::new(&v[2]), &a),
        Some("materialize") if v.len() >= 3 => live_writer::run(Path::new(&v[2]), &a),
        Some("compare-archive") if v.len() >= 5 => {
            compare_archive(Path::new(&v[2]), &v[3], Path::new(&v[4]))
        }
        Some("remove-hours") if v.len() >= 4 => remove_hours(Path::new(&v[2]), &v[3..]),
        Some("index-wallet-trades") if v.len() >= 3 => {
            let max = a.opt("--max-hours").map(str::parse).transpose()?;
            let report = wallet_trades::migrate(Path::new(&v[2]), max)?;
            println!("{report}");
            Ok(())
        }
        _ => bail!(
            "usage: history2 build THP1_DATASET NEW_OUT [--block-rows N] [--max-block-rows N] [--level L] [--workers W] [--hours N]\n\
             | token OUT MINT [--since-ms T] [--until-ms T] [--limit N]\n\
             | curve OUT MINT [--bucket-secs S] [--since-ms T] [--until-ms T]\n\
             | wallet OUT WALLET [--role buy|sell|signer] [--after CURSOR] [--limit N] [--since-ms T] [--until-ms T]\n\
             | top OUT [--limit N]\n\
             | drop-sigs OUT [--keep-hours 2] [--now-ms T]\n\
             | live OUT [--url WSS] [--max-seconds N] [--archive-workers N]\n\
             | verify OUT [THP1_DATASET]\n\
             | index-wallet-trades OUT [--max-hours N]"
        ),
    }
}

#[cfg(test)]
mod wallet_trades_tests {
    use super::*;
    use token_history::serve::{http::parse_query, query};

    type Row = (u32, i64, i64, i64, Option<i64>, i64, u32, u32);
    fn table(db: &Connection) -> Result<Vec<Row>> {
        Ok(db
            .prepare("SELECT * FROM wallet_trades ORDER BY wallet,hour,line,op")?
            .query_map([], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                ))
            })?
            .collect::<Result<_, _>>()?)
    }
    /// The table must equal a recomputation from the stored blocks.
    fn recomputed(dir: &Path) -> Result<Vec<Row>> {
        let mut s = Store::open(dir)?;
        let mut hours: Vec<i64> = s.hours.keys().copied().collect();
        hours.sort();
        let mut v = Vec::new();
        for h in hours {
            for (w, t) in wallet_trades::hour_trades(&mut s, h)? {
                v.push((w, h, t.line, t.op as i64, t.ts_offset, t.side, t.blk, t.pos));
            }
        }
        v.sort();
        v.dedup_by_key(|x| (x.0, x.1, x.2, x.3));
        Ok(v)
    }
    fn wallet(i: u8) -> String {
        bs58::encode([i; 32]).into_string()
    }
    fn rows(hour: i64, n: u64, variant: u64) -> Vec<Value> {
        (0..n)
            .map(|i| {
                let buy = !(i + variant).is_multiple_of(3);
                let side = if buy { "buy" } else { "sell" };
                json!({"mint":bs58::encode([(10 + i % 7) as u8; 32]).into_string(),"pool":"pump-amm",
                    "quoteMint":token_history::serve::ops::SOL_MINT,"decimals":6,"block":1,
                    "signature":bs58::encode([(i % 200) as u8 + 1; 64]).into_string(),
                    "timestamp":hour*HOUR_MS+(i as i64)*1000,"_archiveLine":i,"action":side,"price":"0.5",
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
    fn add(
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
            let v = if buys {
                query::wallet_buys(&mut s, w, &p)?
            } else {
                query::wallet_operations(&mut s, w, &p)?
            };
            let next = v["nextCursor"].as_str().map(str::to_owned);
            out.push(v);
            match next {
                Some(c) => p.insert("cursor".into(), c),
                None => break,
            };
        }
        Ok(out)
    }

    #[test]
    fn sealing_repair_retention_and_migration_keep_the_table_exact() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let (db, dict, mut persisted) = open_rw(d)?;
        let base = 500_000 * 24; // day start
        for (h, n) in [(base, 23), (base + 1, 17), (base + 24, 9)] {
            add(d, &db, &dict, &mut persisted, h, &rows(h, n, 0))?;
        }
        assert!(wallet_trades::ready(&db)?);
        assert_eq!(table(&db)?, recomputed(d)?);
        // Skipped operations (invalid amount) are kept as markers.
        let skipped: i64 =
            db.query_row("SELECT count(*) FROM wallet_trades WHERE side=2", [], |r| {
                r.get(0)
            })?;
        assert_eq!(skipped, 5 + 4 + 2);

        // Same responses through the table and through the block scan.
        let since = base * HOUR_MS;
        let mut with_table = Vec::new();
        for w in [wallet(1), wallet(2), wallet(3)] {
            for buys in [false, true] {
                for limit in [1, 4, 1000] {
                    with_table.push(all_pages(d, &w, buys, since, limit)?);
                }
            }
        }
        db.execute("DELETE FROM wallet_trades_hours WHERE hour=?1", [base + 1])?;
        assert!(!wallet_trades::ready(&db)?);
        let mut scan = Vec::new();
        for w in [wallet(1), wallet(2), wallet(3)] {
            for buys in [false, true] {
                for limit in [1, 4, 1000] {
                    scan.push(all_pages(d, &w, buys, since, limit)?);
                }
            }
        }
        // Items, cursors and partial match; wallet 3's skip count is per wallet
        // with the table, per scanned block in the scan (documented difference).
        for (a, b) in with_table.iter().zip(&scan) {
            assert_eq!(a.len(), b.len());
            for (x, y) in a.iter().zip(b) {
                for k in ["items", "nextCursor", "partial", "window"] {
                    assert_eq!(x[k], y[k], "{k}");
                }
            }
        }
        // Provider order across hours and pages: (hour, line, op) strictly increasing.
        for pages in &with_table {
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
        assert!(with_table.iter().any(|pages| {
            pages
                .iter()
                .flat_map(|v| v["items"].as_array().unwrap().clone())
                .map(|x| {
                    x["order"]["ord"]
                        .as_str()
                        .unwrap()
                        .split(':')
                        .next()
                        .unwrap()
                        .to_owned()
                })
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                >= 3
        }));
        assert!(
            with_table
                .iter()
                .flatten()
                .any(|v| v["coverage"]["normalizationSkipped"] == 0)
        );

        // Migration: idempotent, resumable.
        db.execute("DELETE FROM wallet_trades", [])?;
        db.execute("DELETE FROM wallet_trades_hours", [])?;
        let r = wallet_trades::migrate(d, Some(1))?;
        assert_eq!(
            (r["hours_indexed"].as_u64(), r["ready"].as_bool()),
            (Some(1), Some(false))
        );
        let r = wallet_trades::migrate(d, None)?;
        assert_eq!(
            (r["hours_indexed"].as_u64(), r["ready"].as_bool()),
            (Some(2), Some(true))
        );
        assert_eq!(wallet_trades::migrate(d, None)?["hours_indexed"], 0);
        assert_eq!(table(&db)?, recomputed(d)?);

        // Hour repair: removal then a different content for the same hour.
        remove_hours(d, &[hour_name((base + 1) * HOUR_MS)])?;
        assert!(table(&db)?.iter().all(|r| r.1 != base + 1));
        assert!(wallet_trades::ready(&db)?);
        add(
            d,
            &db,
            &dict,
            &mut persisted,
            base + 1,
            &rows(base + 1, 11, 1),
        )?;
        assert_eq!(table(&db)?, recomputed(d)?);

        // Retention drops the first day only.
        prune_days(d, &db, &dict, base / 24 + 1)?;
        let t = table(&db)?;
        assert!(!t.is_empty() && t.iter().all(|r| r.1 >= base + 24));
        let marks: i64 =
            db.query_row("SELECT count(*) FROM wallet_trades_hours", [], |r| r.get(0))?;
        assert_eq!(marks, 1);
        assert_eq!(t, recomputed(d)?);
        Ok(())
    }
}
