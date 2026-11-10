//! Chain summaries: the decoded Pump events of a run of finalized blocks,
//! fetched on any machine (`history2 order-fetch`), ingested where the rows
//! are (`history2 order-ingest`). Research prototype.
//!
//! One file per hour of block time, `chain-<hour>.bin.zst` (zstd of the
//! encoding below), with `chain-<hour>.json` beside it: its first and last
//! slots, the parent hash of its first block, the hash of its last one, the
//! block count and the SHA-256 of the `.bin.zst`. Files of a fetch follow
//! each other (first parent = previous last hash), so ingest checks the
//! whole chain as the portal client does.
//!
//! Encoding (little-endian varints `v`): magic `THCHN1`, then per block
//! `v slot, v time+2^40, 32 hash, 32 parent, v txs, (v index, u8 flags,
//! [32 payer], [64 sig])*, v events, (v tx, v ordinal, u8 kind, u8 proto,
//! 32 pool, u8 opt, [32 mint], [32 user], v trades, (u8 side, v n, v*, v n,
//! v*)*)*`. Hashes are base58 in the portal: stored decoded.
use super::*;
use std::io::Read;
use std::path::PathBuf;

const MAGIC: &[u8] = b"THCHN1";

fn put_v(o: &mut Vec<u8>, mut x: u64) {
    while x >= 0x80 {
        o.push(x as u8 | 0x80);
        x >>= 7;
    }
    o.push(x as u8);
}

struct Cur<'a>(&'a [u8]);
impl Cur<'_> {
    fn v(&mut self) -> Result<u64> {
        let mut x = 0u64;
        for s in (0..64).step_by(7) {
            let (&b, rest) = self.0.split_first().context("summary cut")?;
            self.0 = rest;
            x |= u64::from(b & 0x7f) << s;
            if b < 0x80 {
                return Ok(x);
            }
        }
        bail!("bad varint")
    }
    fn b(&mut self) -> Result<u8> {
        let (&b, rest) = self.0.split_first().context("summary cut")?;
        self.0 = rest;
        Ok(b)
    }
    fn arr<const N: usize>(&mut self) -> Result<[u8; N]> {
        ensure!(self.0.len() >= N, "summary cut");
        let (a, rest) = self.0.split_at(N);
        self.0 = rest;
        Ok(a.try_into()?)
    }
}

fn kind_u8(k: Kind) -> u8 {
    match k {
        Kind::Trade => 0,
        Kind::Create => 1,
        Kind::CreatePool => 2,
        Kind::Migrate => 3,
        Kind::Deposit => 4,
        Kind::Withdraw => 5,
        Kind::Fees => 6,
        Kind::CreatorFee => 7,
    }
}
fn u8_kind(k: u8) -> Result<Kind> {
    Ok(match k {
        0 => Kind::Trade,
        1 => Kind::Create,
        2 => Kind::CreatePool,
        3 => Kind::Migrate,
        4 => Kind::Deposit,
        5 => Kind::Withdraw,
        6 => Kind::Fees,
        7 => Kind::CreatorFee,
        _ => bail!("bad kind {k}"),
    })
}

fn hash32(s: &str) -> Result<[u8; 32]> {
    bs58::decode(s)
        .into_vec()?
        .try_into()
        .ok()
        .context("block hash")
}

pub fn encode_block(o: &mut Vec<u8>, b: &ChainBlock) -> Result<()> {
    put_v(o, b.slot);
    put_v(o, (b.time + (1 << 40)) as u64);
    o.extend(hash32(&b.hash)?);
    o.extend(hash32(&b.parent_hash)?);
    put_v(o, b.txs.len() as u64);
    for t in &b.txs {
        put_v(o, t.index.into());
        o.push(u8::from(t.fee_payer.is_some()) | u8::from(t.signature.is_some()) << 1);
        if let Some(k) = &t.fee_payer {
            o.extend(k);
        }
        if let Some(s) = &t.signature {
            o.extend(s);
        }
    }
    put_v(o, b.events.len() as u64);
    for e in &b.events {
        put_v(o, e.tx.into());
        put_v(o, e.ordinal.into());
        o.push(kind_u8(e.kind));
        o.push(e.proto);
        o.extend(e.pool);
        o.push(u8::from(e.mint.is_some()) | u8::from(e.user.is_some()) << 1);
        if let Some(k) = &e.mint {
            o.extend(k);
        }
        if let Some(k) = &e.user {
            o.extend(k);
        }
        put_v(o, e.trades.len() as u64);
        for t in &e.trades {
            o.push(t.side);
            put_v(o, t.tokens.len() as u64);
            t.tokens.iter().for_each(|x| put_v(o, *x));
            put_v(o, t.quotes.len() as u64);
            t.quotes.iter().for_each(|x| put_v(o, *x));
        }
    }
    Ok(())
}

fn decode_block(c: &mut Cur) -> Result<ChainBlock> {
    let slot = c.v()?;
    let time = c.v()? as i64 - (1 << 40);
    let hash = bs58::encode(c.arr::<32>()?).into_string();
    let parent_hash = bs58::encode(c.arr::<32>()?).into_string();
    let n = c.v()?;
    let mut txs = Vec::with_capacity(n as usize);
    for _ in 0..n {
        let index = u32::try_from(c.v()?)?;
        let f = c.b()?;
        let fee_payer = if f & 1 != 0 { Some(c.arr()?) } else { None };
        let signature = if f & 2 != 0 { Some(c.arr()?) } else { None };
        txs.push(ChainTx {
            index,
            signature,
            fee_payer,
        });
    }
    let n = c.v()?;
    let mut events = Vec::with_capacity(n as usize);
    for _ in 0..n {
        let tx = u32::try_from(c.v()?)?;
        let ordinal = u16::try_from(c.v()?)?;
        let kind = u8_kind(c.b()?)?;
        let proto = c.b()?;
        let pool = c.arr()?;
        let f = c.b()?;
        let mint = if f & 1 != 0 { Some(c.arr()?) } else { None };
        let user = if f & 2 != 0 { Some(c.arr()?) } else { None };
        let nt = c.v()?;
        let mut trades = Vec::new();
        for _ in 0..nt {
            let side = c.b()?;
            let tokens = (0..c.v()?).map(|_| c.v()).collect::<Result<_>>()?;
            let quotes = (0..c.v()?).map(|_| c.v()).collect::<Result<_>>()?;
            trades.push(TradeKey {
                side,
                tokens,
                quotes,
            });
        }
        events.push(ChainEvent {
            tx,
            ordinal,
            kind,
            proto,
            pool,
            mint,
            user,
            trades,
        });
    }
    Ok(ChainBlock {
        slot,
        time,
        hash,
        parent_hash,
        txs,
        events,
    })
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct Manifest {
    pub name: String,
    pub first_slot: u64,
    pub last_slot: u64,
    pub first_parent: String,
    pub last_hash: String,
    pub blocks: u64,
    pub sha256: String,
    pub bytes: u64,
}

/// Writes one summary file and its manifest (temporary names, synced,
/// renamed: the manifest last, so a present manifest means a whole file).
pub fn write(dir: &Path, name: &str, blocks: &[ChainBlock]) -> Result<Manifest> {
    ensure!(!blocks.is_empty(), "no blocks for {name}");
    let mut raw = MAGIC.to_vec();
    for b in blocks {
        encode_block(&mut raw, b)?;
    }
    let z = zstd::bulk::compress(&raw, 19)?;
    let m = Manifest {
        name: name.to_owned(),
        first_slot: blocks[0].slot,
        last_slot: blocks[blocks.len() - 1].slot,
        first_parent: blocks[0].parent_hash.clone(),
        last_hash: blocks[blocks.len() - 1].hash.clone(),
        blocks: blocks.len() as u64,
        sha256: hex(&sha2::Sha256::digest(&z)),
        bytes: z.len() as u64,
    };
    let put = |file: PathBuf, data: &[u8]| -> Result<()> {
        let tmp = file.with_extension("tmp");
        let mut f = File::create(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
        std::fs::rename(tmp, file)?;
        Ok(())
    };
    put(dir.join(format!("chain-{name}.bin.zst")), &z)?;
    put(
        dir.join(format!("chain-{name}.json")),
        &serde_json::to_vec_pretty(&m)?,
    )?;
    Ok(m)
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// The manifests of a directory, in slot order.
pub fn manifests(dir: &Path) -> Result<Vec<Manifest>> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir)? {
        let p = e?.path();
        let n = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if n.starts_with("chain-") && n.ends_with(".json") {
            out.push(serde_json::from_slice::<Manifest>(&std::fs::read(&p)?)?);
        }
    }
    out.sort_by_key(|m| m.first_slot);
    Ok(out)
}

/// Reads and checks one file against its manifest: hash, magic, blocks in
/// order and linked, first parent and last hash.
pub fn read(dir: &Path, m: &Manifest) -> Result<Vec<ChainBlock>> {
    let mut z = Vec::new();
    File::open(dir.join(format!("chain-{}.bin.zst", m.name)))?.read_to_end(&mut z)?;
    ensure!(
        hex(&sha2::Sha256::digest(&z)) == m.sha256,
        "chain-{}: hash differs",
        m.name
    );
    let raw = zstd::stream::decode_all(&z[..])?;
    ensure!(raw.starts_with(MAGIC), "chain-{}: not a summary", m.name);
    let mut c = Cur(&raw[MAGIC.len()..]);
    let mut out: Vec<ChainBlock> = Vec::with_capacity(m.blocks as usize);
    let mut parent = m.first_parent.clone();
    while !c.0.is_empty() {
        let b = decode_block(&mut c)?;
        ensure!(
            b.parent_hash == parent,
            "chain-{}: block {} unlinked",
            m.name,
            b.slot
        );
        ensure!(out.last().is_none_or(|l| b.slot > l.slot), "out of order");
        parent = b.hash.clone();
        out.push(b);
    }
    ensure!(
        out.len() as u64 == m.blocks
            && out.first().is_some_and(|b| b.slot == m.first_slot)
            && out
                .last()
                .is_some_and(|b| b.slot == m.last_slot && b.hash == m.last_hash),
        "chain-{}: content differs from its manifest",
        m.name
    );
    Ok(out)
}

/// Linked spans of a directory's files: `(first, last, files)`, each file
/// following the previous one by hash. Within a span every finalized block
/// is present.
pub fn spans(ms: &[Manifest]) -> Vec<(u64, u64, Vec<Manifest>)> {
    let mut out: Vec<(u64, u64, Vec<Manifest>)> = Vec::new();
    for m in ms {
        match out.last_mut() {
            Some(s) if s.2.last().is_some_and(|l| l.last_hash == m.first_parent) => {
                s.1 = m.last_slot;
                s.2.push(m.clone());
            }
            _ => out.push((m.first_slot, m.last_slot, vec![m.clone()])),
        }
    }
    out
}

/// A [`hour::BlockSource`] over summary files: serves a range only when one
/// linked span covers it whole (exact coverage then holds), else fails.
pub struct SummaryBlocks {
    pub dir: PathBuf,
    spans: Vec<(u64, u64, Vec<Manifest>)>,
    cache: Option<(String, std::rc::Rc<Vec<ChainBlock>>)>,
    pub files_read: u64,
}

impl SummaryBlocks {
    pub fn open(dir: &Path) -> Result<Self> {
        Ok(SummaryBlocks {
            dir: dir.to_owned(),
            spans: spans(&manifests(dir)?),
            cache: None,
            files_read: 0,
        })
    }
    pub fn covers(&self, from: u64, to: u64) -> bool {
        self.spans.iter().any(|s| s.0 <= from && to <= s.1)
    }
}

impl hour::BlockSource for SummaryBlocks {
    fn blocks(
        &mut self,
        from: u64,
        to: u64,
        f: &mut dyn FnMut(ChainBlock) -> Result<()>,
    ) -> Result<()> {
        let Some(span) = self.spans.iter().find(|s| s.0 <= from && to <= s.1) else {
            bail!("summaries do not cover slots {from}..={to}");
        };
        let files: Vec<Manifest> = span
            .2
            .iter()
            .filter(|m| m.last_slot >= from && m.first_slot <= to)
            .cloned()
            .collect();
        for m in files {
            let blocks = match &self.cache {
                Some((n, b)) if *n == m.name => b.clone(),
                _ => {
                    let b = std::rc::Rc::new(read(&self.dir, &m)?);
                    self.files_read += 1;
                    self.cache = Some((m.name.clone(), b.clone()));
                    b
                }
            };
            for b in blocks.iter().filter(|b| b.slot >= from && b.slot <= to) {
                f(b.clone())?;
            }
        }
        Ok(())
    }
    fn exact_coverage(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(slot: u64, parent: [u8; 32], me: u8) -> ChainBlock {
        ChainBlock {
            slot,
            time: 1_794_060_000 + slot as i64,
            hash: bs58::encode([me; 32]).into_string(),
            parent_hash: bs58::encode(parent).into_string(),
            txs: vec![ChainTx {
                index: 7,
                signature: None,
                fee_payer: Some([3; 32]),
            }],
            events: vec![ChainEvent {
                tx: 7,
                ordinal: 1,
                kind: Kind::Trade,
                proto: 1,
                pool: [4; 32],
                mint: None,
                user: Some([5; 32]),
                trades: vec![TradeKey {
                    side: 1,
                    tokens: vec![1 << 60, 2],
                    quotes: vec![9],
                }],
            }],
        }
    }

    #[test]
    fn summaries_round_trip_and_refuse_damage_or_gaps() -> Result<()> {
        let d = tempfile::tempdir()?;
        let a = vec![block(10, [0; 32], 1), block(12, [1; 32], 2)];
        let b = vec![block(13, [2; 32], 3)];
        let ma = write(d.path(), "h1", &a)?;
        write(d.path(), "h2", &b)?;
        assert_eq!(read(d.path(), &ma)?, a);
        let mut src = SummaryBlocks::open(d.path())?;
        assert!(src.covers(10, 13));
        let mut got = Vec::new();
        hour::BlockSource::blocks(&mut src, 11, 13, &mut |b| {
            got.push(b.slot);
            Ok(())
        })?;
        assert_eq!(got, [12, 13]);
        // A file that does not follow the previous one starts a new span.
        write(d.path(), "h3", &[block(20, [9; 32], 4)])?;
        let src = SummaryBlocks::open(d.path())?;
        assert!(!src.covers(12, 20));
        // A damaged file is refused.
        let p = d.path().join("chain-h1.bin.zst");
        let mut z = std::fs::read(&p)?;
        z[8] ^= 1;
        std::fs::write(&p, z)?;
        assert!(read(d.path(), &ma).is_err());
        Ok(())
    }
}
