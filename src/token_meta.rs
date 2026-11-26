//! Token names: `name`, `symbol` and `uri` of the provider rows, kept apart
//! from the blocks in one small file per hour, `hours/<hour>/tokens.t2`.
//!
//! The provider repeats them on every row of a token (~90 bytes a row, most
//! of it an IPFS link that does not compress): the blocks never store them
//! ([`crate::pumpapi::OMIT_V2`]). The live journal keeps them (the open hour
//! reads them there); sealing an hour takes them out of its rows and writes,
//! for each token of the hour, the value of its last row and, when the hour
//! holds its `create`, the value of the creation if it differs. Values are
//! verbatim, cut at [`NAME_MAX`], [`SYMBOL_MAX`], [`URI_MAX`] bytes (on a
//! character boundary, `truncated` set).
//!
//! ```text
//! tokens.t2 = chunks | table | footer
//! chunk     : zstd of JSON lines, one entry per mint, mints ascending
//! table     : zstd of JSON [[first mint, offset, length], ...]
//! footer    : table offset u64, table length u32, version u32, magic THPTOK01
//! ```
//!
//! The file depends only on the rows' content, not on how they are cut into
//! blocks: `upgrade-hours` leaves it valid. Resealing an hour rewrites it.
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    os::unix::fs::FileExt,
    path::Path,
};

pub const FILE: &str = "tokens.t2";
/// The fields, as the provider names them.
pub const FIELDS: [&str; 3] = ["name", "symbol", "uri"];
/// Largest kept `name`, in UTF-8 bytes (Metaplex allows 32; Token-2022
/// metadata has no limit).
pub const NAME_MAX: usize = 128;
/// Largest kept `symbol` (Metaplex: 10).
pub const SYMBOL_MAX: usize = 64;
/// Largest kept `uri` (Metaplex: 200).
pub const URI_MAX: usize = 512;
const MAGIC: &[u8; 8] = b"THPTOK01";
const VERSION: u32 = 1;
const CHUNK: usize = 512;
const FOOTER: usize = 8 + 4 + 4 + 8;
/// A decompressed chunk or table larger than this is refused (corrupt file).
const PART_LIMIT: usize = 64 << 20;

/// Names of one row.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Names {
    #[serde(rename = "n", default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(rename = "s", default, skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    #[serde(rename = "u", default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    /// One of the values was longer than its limit and was cut.
    #[serde(rename = "x", default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

impl Names {
    pub fn is_empty(&self) -> bool {
        self.name.is_none() && self.symbol.is_none() && self.uri.is_none()
    }
}

/// `s` cut to at most `max` bytes on a character boundary; `true` if cut.
pub fn cap(s: &str, max: usize) -> (String, bool) {
    if s.len() <= max {
        return (s.to_owned(), false);
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    (s[..end].to_owned(), true)
}

/// Caps the three fields of a provider row in place (projection of the live
/// journal and of the archives), so that no stored copy exceeds the limits.
/// A non-string value is dropped.
pub fn cap_row(row: &mut serde_json::Map<String, Value>) {
    for (k, max) in FIELDS.iter().zip([NAME_MAX, SYMBOL_MAX, URI_MAX]) {
        match row.get(*k) {
            Some(Value::String(s)) if s.len() > max => {
                let (c, _) = cap(s, max);
                row.insert((*k).into(), c.into());
                row.insert("_namesTruncated".into(), true.into());
            }
            Some(Value::String(_)) | None => {}
            Some(_) => {
                row.remove(*k);
            }
        }
    }
}

/// Takes the three fields out of a row (and the truncation mark), capped.
pub fn take(row: &mut serde_json::Map<String, Value>) -> Names {
    let mut n = Names {
        truncated: matches!(row.remove("_namesTruncated"), Some(Value::Bool(true))),
        ..Default::default()
    };
    let slots = [&mut n.name, &mut n.symbol, &mut n.uri];
    for ((k, max), slot) in FIELDS
        .iter()
        .zip([NAME_MAX, SYMBOL_MAX, URI_MAX])
        .zip(slots)
    {
        if let Some(Value::String(s)) = row.remove(*k) {
            let (c, cut) = cap(&s, max);
            n.truncated |= cut;
            *slot = Some(c);
        }
    }
    n
}

/// The names of a token as of one row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seen {
    #[serde(flatten)]
    pub names: Names,
    /// Provider line of the row (`_archiveLine` / `_liveLine`).
    #[serde(rename = "l")]
    pub line: u64,
    /// Provider timestamp (ms) and slot of the row.
    #[serde(rename = "t", default, skip_serializing_if = "Option::is_none")]
    pub time_ms: Option<i64>,
    #[serde(rename = "b", default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<i64>,
}

/// One token of an hour.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    #[serde(rename = "m")]
    pub mint: String,
    /// Its last row of the hour carrying names.
    #[serde(rename = "z")]
    pub latest: Seen,
    /// Its `create` row, when in the hour and named otherwise than `latest`.
    #[serde(rename = "c", default, skip_serializing_if = "Option::is_none")]
    pub creation: Option<Seen>,
}

/// Collects the names of an hour's rows while they are sealed.
#[derive(Default)]
pub struct Builder {
    latest: BTreeMap<String, Seen>,
    creation: BTreeMap<String, Seen>,
}

impl Builder {
    /// Takes the names out of `row` (they are not stored in the blocks).
    pub fn take(&mut self, row: &mut Value, line: u64) {
        let Some(o) = row.as_object_mut() else { return };
        let names = take(o);
        let Some(mint) = o
            .get("mint")
            .and_then(Value::as_str)
            .filter(|m| !m.is_empty())
        else {
            return;
        };
        if names.is_empty() {
            return;
        }
        let seen = Seen {
            names,
            line,
            time_ms: o.get("timestamp").and_then(Value::as_i64),
            slot: o.get("block").and_then(Value::as_i64),
        };
        if o.get("action").and_then(Value::as_str) == Some("create") {
            self.creation.insert(mint.to_owned(), seen.clone());
        }
        match self.latest.get_mut(mint) {
            Some(l) if l.line >= line => {}
            Some(l) => *l = seen,
            None => {
                self.latest.insert(mint.to_owned(), seen);
            }
        }
    }

    pub fn len(&self) -> usize {
        self.latest.len()
    }
    pub fn is_empty(&self) -> bool {
        self.latest.is_empty()
    }

    /// Writes `tokens.t2` into `hdir` (temporary name, synced, renamed);
    /// removes it when the hour has no names. Returns its size.
    pub fn write(self, hdir: &Path) -> Result<u64> {
        let path = hdir.join(FILE);
        if self.latest.is_empty() {
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
            return Ok(0);
        }
        let mut creation = self.creation;
        let entries: Vec<Entry> = self
            .latest
            .into_iter()
            .map(|(mint, latest)| {
                let creation = creation.remove(&mint).filter(|c| c.names != latest.names);
                Entry {
                    mint,
                    latest,
                    creation,
                }
            })
            .collect();
        let mut out = Vec::new();
        let mut table = Vec::new();
        for chunk in entries.chunks(CHUNK) {
            let mut lines = Vec::new();
            for e in chunk {
                serde_json::to_writer(&mut lines, e)?;
                lines.push(b'\n');
            }
            let z = zstd::bulk::compress(&lines, 19)?;
            table.push(serde_json::json!([chunk[0].mint, out.len(), z.len()]));
            out.extend_from_slice(&z);
        }
        let t = zstd::bulk::compress(&serde_json::to_vec(&table)?, 19)?;
        let table_off = out.len() as u64;
        out.extend_from_slice(&t);
        out.extend_from_slice(&table_off.to_le_bytes());
        out.extend_from_slice(&(t.len() as u32).to_le_bytes());
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(MAGIC);
        let tmp = hdir.join(format!("{FILE}.tmp"));
        let mut f = File::create(&tmp)?;
        f.write_all(&out)?;
        f.sync_all()?;
        fs::rename(&tmp, &path)?;
        Ok(out.len() as u64)
    }
}

/// An open `tokens.t2`.
pub struct TokenFile {
    file: File,
    table: Vec<(String, u64, u32)>,
}

impl TokenFile {
    /// `None` when the hour has no file (sealed before names were kept).
    pub fn open(hdir: &Path) -> Result<Option<TokenFile>> {
        let file = match File::open(hdir.join(FILE)) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let len = file.metadata()?.len();
        ensure!(len >= FOOTER as u64, "tokens.t2 too short");
        let mut f = [0u8; FOOTER];
        file.read_exact_at(&mut f, len - FOOTER as u64)?;
        ensure!(&f[16..] == MAGIC, "not a tokens.t2 file");
        let version = u32::from_le_bytes(f[12..16].try_into()?);
        if version != VERSION {
            bail!("tokens.t2 version {version}");
        }
        let off = u64::from_le_bytes(f[..8].try_into()?);
        let tlen = u32::from_le_bytes(f[8..12].try_into()?) as u64;
        ensure!(
            off.checked_add(tlen) == Some(len - FOOTER as u64),
            "tokens.t2 table"
        );
        let mut t = vec![0; tlen as usize];
        file.read_exact_at(&mut t, off)?;
        let raw: Vec<(String, u64, u32)> =
            serde_json::from_slice(&crate::zstd_ctx::decompress(&t, PART_LIMIT)?)?;
        let mut end = 0u64;
        for (i, (m, o, l)) in raw.iter().enumerate() {
            ensure!(*o == end, "tokens.t2 chunk offsets");
            end = o.checked_add(u64::from(*l)).context("tokens.t2 chunk")?;
            ensure!(i == 0 || raw[i - 1].0 < *m, "tokens.t2 chunk order");
        }
        ensure!(end == off, "tokens.t2 chunks");
        Ok(Some(TokenFile { file, table: raw }))
    }

    /// The entry of `mint`, if the hour has names for it.
    pub fn get(&self, mint: &str) -> Result<Option<Entry>> {
        let i = self.table.partition_point(|c| c.0.as_str() <= mint);
        let Some(&(_, off, len)) = i.checked_sub(1).and_then(|i| self.table.get(i)) else {
            return Ok(None);
        };
        let mut c = vec![0; len as usize];
        self.file.read_exact_at(&mut c, off)?;
        let raw = crate::zstd_ctx::decompress(&c, PART_LIMIT)?;
        for line in raw.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
            let e: Entry = serde_json::from_slice(line)?;
            if e.mint == mint {
                return Ok(Some(e));
            }
        }
        Ok(None)
    }

    /// Every entry (tests, audits).
    pub fn all(&self) -> Result<Vec<Entry>> {
        let mut out = Vec::new();
        for &(_, off, len) in &self.table {
            let mut c = vec![0; len as usize];
            self.file.read_exact_at(&mut c, off)?;
            for line in crate::zstd_ctx::decompress(&c, PART_LIMIT)?
                .split(|b| *b == b'\n')
                .filter(|l| !l.is_empty())
            {
                out.push(serde_json::from_slice(line)?);
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn row(mint: &str, action: &str, name: &str, line: u64) -> Value {
        json!({"mint": mint, "action": action, "name": name, "symbol": "S", "uri": "https://x/y",
            "timestamp": 1_000 + line as i64, "block": 7, "price": 1})
    }

    #[test]
    fn a_renamed_token_keeps_its_creation_and_its_latest_name() {
        let dir = tempfile::tempdir().unwrap();
        let mut b = Builder::default();
        let mut rows = [
            row("m1", "create", "First", 1),
            row("m1", "buy", "First", 2),
            row("m1", "buy", "Renamed", 5),
            row("m2", "buy", "Other", 3),
            json!({"mint": "m3", "action": "buy", "price": 1}),
        ];
        for (i, r) in rows.iter_mut().enumerate() {
            b.take(r, [1, 2, 5, 3, 4][i]);
            // Taken out of the row: the blocks never see them.
            assert!(FIELDS.iter().all(|k| r.get(*k).is_none()));
            assert_eq!(r["price"], 1);
        }
        assert!(b.write(dir.path()).unwrap() > 0);
        let f = TokenFile::open(dir.path()).unwrap().unwrap();
        let m1 = f.get("m1").unwrap().unwrap();
        assert_eq!(m1.latest.names.name.as_deref(), Some("Renamed"));
        assert_eq!(m1.latest.line, 5);
        assert_eq!(m1.latest.time_ms, Some(1_005));
        let c = m1.creation.unwrap();
        assert_eq!((c.names.name.as_deref(), c.line), (Some("First"), 1));
        // Not renamed: no separate creation.
        assert!(f.get("m2").unwrap().unwrap().creation.is_none());
        assert!(f.get("m3").unwrap().is_none());
        assert!(f.get("m0").unwrap().is_none());
        assert!(f.get("zz").unwrap().is_none());
    }

    #[test]
    fn long_and_unicode_values_are_cut_on_a_character_boundary() {
        let long = "é".repeat(100); // 200 bytes
        let (c, cut) = cap(&long, NAME_MAX);
        assert!(cut && c.len() == NAME_MAX && c.chars().all(|ch| ch == 'é'));
        let emoji = format!("a{}", "🚀".repeat(40)); // 1 + 160 bytes
        let (c, cut) = cap(&emoji, SYMBOL_MAX);
        assert!(cut && c.len() <= SYMBOL_MAX && c.len() == 61);
        assert_eq!(cap("███", NAME_MAX), ("███".to_owned(), false));
        let mut r =
            json!({"name": "LEMON ", "symbol": emoji, "uri": "u".repeat(2000), "decimals": 6});
        let o = r.as_object_mut().unwrap();
        cap_row(o);
        assert_eq!(o["uri"].as_str().unwrap().len(), URI_MAX);
        let n = take(o);
        assert!(n.truncated);
        assert_eq!(n.name.as_deref(), Some("LEMON "), "kept verbatim");
        assert_eq!(n.symbol.unwrap().len(), 61);
        assert!(!o.contains_key("_namesTruncated"));
        // A non-string value is not a name.
        let mut r = json!({"name": 5, "symbol": null});
        assert!(take(r.as_object_mut().unwrap()).is_empty());
    }

    #[test]
    fn many_tokens_span_chunks_and_an_hour_without_names_has_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut b = Builder::default();
        for i in 0..2000u64 {
            b.take(&mut row(&format!("m{i:05}"), "buy", &format!("n{i}"), i), i);
        }
        b.write(dir.path()).unwrap();
        let f = TokenFile::open(dir.path()).unwrap().unwrap();
        assert_eq!(f.all().unwrap().len(), 2000);
        for i in [0u64, 511, 512, 1999] {
            let e = f.get(&format!("m{i:05}")).unwrap().unwrap();
            assert_eq!(e.latest.names.name, Some(format!("n{i}")));
        }
        Builder::default().write(dir.path()).unwrap();
        assert!(TokenFile::open(dir.path()).unwrap().is_none());
        // Damage: an error, never a wrong name.
        let mut b = Builder::default();
        b.take(&mut row("m1", "buy", "x", 1), 1);
        b.write(dir.path()).unwrap();
        let p = dir.path().join(FILE);
        let mut d = fs::read(&p).unwrap();
        let n = d.len();
        d[n - 20] ^= 0xff;
        fs::write(&p, &d).unwrap();
        assert!(TokenFile::open(dir.path()).is_err());
    }
}
