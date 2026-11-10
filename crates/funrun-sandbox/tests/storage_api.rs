//! `ctx.storage` in guest code, against a map that answers the storage ops
//! like the orchestrator (chunks of at most 4 MiB, base64 data).
mod common;
use std::collections::BTreeMap;

use common::*;
use funrun_proto::b64;
use funrun_proto::ipc::{FailureKind, HostOp, OpError, STORAGE_CHUNK_BYTES};
use funrun_proto::limits::ExecLimits;
use funrun_sandbox::MemoryHistory;
use serde_json::{Value, json};

#[derive(Default)]
struct Map {
    items: BTreeMap<(String, String), (Vec<u8>, u64)>,
    uploads: BTreeMap<String, (String, String, Vec<u8>)>,
    version: u64,
    /// Changes the value between two chunked reads (once).
    change_after_first_read: bool,
}

impl Map {
    fn stat(&self, area: &str, key: &str) -> Value {
        let (data, version) = &self.items[&(area.into(), key.into())];
        json!({"key": key, "size": data.len(), "writtenAt": 1, "expiresAt": 2, "version": version.to_string()})
    }

    fn store(&mut self, area: String, key: String, data: Vec<u8>) -> Value {
        self.version += 1;
        self.items
            .insert((area.clone(), key.clone()), (data, self.version));
        self.stat(&area, &key)
    }

    fn answer(&mut self, op: &HostOp) -> Result<Value, OpError> {
        let chunk = |data: &str| {
            let bytes = b64::decode(data).expect("base64 from the sandbox");
            assert!(bytes.len() as u64 <= STORAGE_CHUNK_BYTES);
            bytes
        };
        Ok(match op {
            HostOp::StoragePut { area, key, data } => {
                let data = chunk(data);
                self.store(area.as_str().into(), key.clone(), data)
            }
            HostOp::StorageUploadStart { area, key } => {
                let id = format!("u{}", self.uploads.len());
                self.uploads
                    .insert(id.clone(), (area.as_str().into(), key.clone(), Vec::new()));
                json!(id)
            }
            HostOp::StorageUploadChunk { upload, data } => {
                let data = chunk(data);
                self.uploads.get_mut(upload).unwrap().2.extend(data);
                Value::Null
            }
            HostOp::StorageUploadCommit { upload } => {
                let (area, key, data) = self.uploads.remove(upload).unwrap();
                self.store(area, key, data)
            }
            HostOp::StorageUploadAbort { upload } => {
                self.uploads.remove(upload);
                Value::Null
            }
            HostOp::StorageGet {
                area,
                key,
                offset,
                length,
            } => {
                let k = (area.as_str().to_string(), key.clone());
                let Some((data, _)) = self.items.get(&k) else {
                    return Ok(Value::Null);
                };
                let start = (*offset as usize).min(data.len());
                let n = length
                    .unwrap_or(STORAGE_CHUNK_BYTES)
                    .min(STORAGE_CHUNK_BYTES) as usize;
                let end = (start + n).min(data.len());
                let mut value = self.stat(area.as_str(), key);
                value["offset"] = json!(start);
                value["data"] = json!(b64::encode(&data[start..end]));
                if self.change_after_first_read {
                    self.change_after_first_read = false;
                    let data = self.items[&k].0.clone();
                    self.store(k.0, k.1, data);
                }
                value
            }
            HostOp::StorageDelete { area, key } => json!(
                self.items
                    .remove(&(area.as_str().into(), key.clone()))
                    .is_some()
            ),
            HostOp::StorageStat { area, key } => {
                if self
                    .items
                    .contains_key(&(area.as_str().into(), key.clone()))
                {
                    self.stat(area.as_str(), key)
                } else {
                    Value::Null
                }
            }
            HostOp::StorageList { area, prefix, .. } => {
                let items: Vec<Value> = self
                    .items
                    .keys()
                    .filter(|(a, k)| a == area.as_str() && k.starts_with(prefix.as_str()))
                    .map(|(a, k)| self.stat(a, k))
                    .collect();
                json!({"items": items, "cursor": null})
            }
            HostOp::StorageUsage { area } => {
                json!({"area": area.as_str(), "bytesUsed": 0, "quotaBytes": 1, "items": 0, "ttlMs": 1, "maxValueBytes": 1})
            }
            HostOp::StateGet { key } if key == "quota" => {
                return Err(OpError {
                    kind: FailureKind::Limit,
                    code: "storage_quota_exceeded".into(),
                    message: "over".into(),
                });
            }
            _ => Value::Null,
        })
    }
}

fn run(fake: &mut Fake, map: &mut Map, function: &str) -> Ran {
    run_with(fake, map, function, json!({}))
}

fn run_with(fake: &mut Fake, map: &mut Map, function: &str, args: Value) -> Ran {
    let request = fake.request("p", function, args, Default::default());
    let exec = fake.start(request);
    fake.finish_with(&exec, |op| Some(map.answer(op)))
}

const FUNCTIONS: &str = r#"
  roundTrip: async (ctx, args) => {
    const s = ctx.storage.short;
    const big = new Uint8Array(args.mb * 1024 * 1024 + 3);
    for (let i = 0; i < big.length; i += 4093) big[i] = i % 251;
    const stat = await s.put("big", big);
    const back = await s.get("big");
    let same = back.length === big.length;
    for (let i = 0; same && i < big.length; i += 4093) same = back[i] === big[i];
    const range = await s.get("big", { offset: 4093, length: 2 });
    await ctx.storage.long.putJSON("cfg", { a: [1, 2], b: "é" });
    await s.put("text", "héllo");
    const buf = new ArrayBuffer(3);
    await s.put("ab", buf);
    const w = await s.writer("streamed");
    await w.write(new Uint8Array([1, 2]));
    await w.write("ab");
    const wstat = await w.close();
    return {
      size: stat.size, same, range: Array.from(range),
      json: await ctx.storage.long.getJSON("cfg"),
      text: await s.getText("text"),
      ab: (await s.get("ab")).length,
      missing: await s.get("nope"),
      streamed: wstat.size,
      listed: (await s.list({ prefix: "b" })).items.map((i) => i.key),
      stat: (await s.stat("text")).size,
      deleted: [await s.delete("text"), await s.delete("text")],
      usage: (await s.usage()).area,
    };
  },
  changed: async (ctx) => {
    await ctx.storage.short.put("v", new Uint8Array(5 * 1024 * 1024));
    try { await ctx.storage.short.get("v"); return "no"; } catch (e) { return e.code; }
  },
  bad: async (ctx) => {
    const codes = [];
    for (const f of [
      () => ctx.storage.short.get(1),
      () => ctx.storage.short.put("k", 42),
      () => ctx.storage.short.get("k", { offset: -1 }),
      () => ctx.storage.short.list({ limit: 0 }),
      () => ctx.storage.long.putJSON("k", 1n),
    ]) { try { await f(); codes.push("none"); } catch (e) { codes.push(e.code); } }
    return codes;
  },
"#;

#[test]
fn values_round_trip_in_chunks_with_helpers() {
    let mut fake = Fake::in_process(MemoryHistory::default(), 1);
    fake.load("p", &program(FUNCTIONS)).unwrap();
    let mut peaks = Vec::new();
    // Near the 64 MiB maximum in release builds (about 0.5 s); debug builds
    // decode base64 too slowly for the 10 s CPU limit at that size.
    let large = if cfg!(debug_assertions) { 24 } else { 63 };
    for mb in [10u64, large] {
        let mut map = Map::default();
        let ran = run_with(&mut fake, &mut map, "roundTrip", json!({ "mb": mb }));
        let size = mb * 1024 * 1024 + 3;
        assert_eq!(
            ran.ok(),
            &json!({
                "size": size, "same": true, "range": [4093 % 251, 0],
                "json": {"a": [1, 2], "b": "é"}, "text": "héllo", "ab": 3, "missing": null,
                "streamed": 4, "listed": ["big"], "stat": 6, "deleted": [true, false], "usage": "short",
            })
        );
        // The big value went as 4 MiB upload chunks (plus 2 for the writer).
        let chunks = ran
            .ops
            .iter()
            .filter(|op| matches!(op, HostOp::StorageUploadChunk { .. }))
            .count() as u64;
        assert_eq!(chunks, size.div_ceil(STORAGE_CHUNK_BYTES) + 2);
        assert_eq!(
            map.items[&("short".into(), "big".into())].0.len() as u64,
            size
        );
        eprintln!(
            "{mb} MiB: cpu {} ms, peak {} B",
            ran.usage.cpu_ms, ran.usage.peak_heap_bytes
        );
        peaks.push(ran.usage.peak_heap_bytes);
    }
    // A large value, written and read back whole (two copies in guest
    // memory), fits the default 256 MiB execution memory.
    assert!(peaks[1] < ExecLimits::default().heap_bytes, "{peaks:?}");
}

#[test]
fn a_value_changed_between_chunks_is_reported_and_bad_arguments_are_catchable() {
    let mut fake = Fake::in_process(MemoryHistory::default(), 1);
    fake.load("p", &program(FUNCTIONS)).unwrap();
    let mut map = Map {
        change_after_first_read: false,
        ..Map::default()
    };
    let request = fake.request("p", "changed", json!({}), Default::default());
    let exec = fake.start(request);
    let ran = fake.finish_with(&exec, |op| {
        if matches!(op, HostOp::StorageGet { .. }) && map.version == 1 {
            map.change_after_first_read = true;
        }
        Some(map.answer(op))
    });
    assert_eq!(ran.ok(), &json!("storage_value_changed"));
    let ran = run(&mut fake, &mut map, "bad");
    assert_eq!(
        ran.ok(),
        &json!([
            "invalid_argument",
            "invalid_argument",
            "invalid_argument",
            "invalid_argument",
            "invalid_argument"
        ])
    );
}
