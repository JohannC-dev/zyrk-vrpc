//! `ctx.storage` in guest code, against a map that answers the storage ops
//! like the orchestrator (chunks of at most 4 MiB, base64 data).
mod common;
use std::collections::BTreeMap;

use common::*;
use funrun_proto::b64;
use funrun_proto::ipc::{HostOp, OpError, STORAGE_CHUNK_BYTES, StoragePutOptions};
use funrun_proto::limits::ExecLimits;
use funrun_sandbox::MemoryHistory;
use serde_json::{Value, json};

struct Object {
    data: Vec<u8>,
    etag: u64,
    options: StoragePutOptions,
}

#[derive(Default)]
struct Map {
    objects: BTreeMap<(String, String), Object>,
    uploads: BTreeMap<String, (String, String, StoragePutOptions, Vec<u8>)>,
    etag: u64,
    /// Replaces the object between two chunked reads (once).
    change_after_first_read: bool,
}

impl Map {
    fn head(&self, area: &str, key: &str) -> Value {
        let o = &self.objects[&(area.into(), key.into())];
        json!({
            "key": key, "size": o.data.len(),
            "contentType": o.options.content_type.clone().unwrap_or("application/octet-stream".into()),
            "metadata": o.options.metadata, "lastModified": "1970-01-01T00:00:00.001Z",
            "writtenAt": 1, "expiresAt": 2, "etag": o.etag.to_string(),
        })
    }

    fn store(
        &mut self,
        area: String,
        key: String,
        data: Vec<u8>,
        options: StoragePutOptions,
    ) -> Value {
        self.etag += 1;
        let etag = self.etag;
        self.objects.insert(
            (area.clone(), key.clone()),
            Object {
                data,
                etag,
                options,
            },
        );
        self.head(&area, &key)
    }

    fn answer(&mut self, op: &HostOp) -> Result<Value, OpError> {
        let chunk = |data: &str| {
            let bytes = b64::decode(data).expect("base64 from the sandbox");
            assert!(bytes.len() as u64 <= STORAGE_CHUNK_BYTES);
            bytes
        };
        Ok(match op {
            HostOp::StoragePut {
                area,
                key,
                data,
                options,
            } => {
                let data = chunk(data);
                self.store(area.as_str().into(), key.clone(), data, options.clone())
            }
            HostOp::StorageUploadStart { area, key, options } => {
                let id = format!("u{}", self.uploads.len());
                self.uploads.insert(
                    id.clone(),
                    (
                        area.as_str().into(),
                        key.clone(),
                        options.clone(),
                        Vec::new(),
                    ),
                );
                json!(id)
            }
            HostOp::StorageUploadChunk { upload, data } => {
                let data = chunk(data);
                self.uploads.get_mut(upload).unwrap().3.extend(data);
                Value::Null
            }
            HostOp::StorageUploadCommit { upload } => {
                let (area, key, options, data) = self.uploads.remove(upload).unwrap();
                self.store(area, key, data, options)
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
                let Some(o) = self.objects.get(&k) else {
                    return Ok(Value::Null);
                };
                let start = (*offset as usize).min(o.data.len());
                let n = length
                    .unwrap_or(STORAGE_CHUNK_BYTES)
                    .min(STORAGE_CHUNK_BYTES) as usize;
                let end = (start + n).min(o.data.len());
                let mut value = self.head(area.as_str(), key);
                value["offset"] = json!(start);
                value["data"] = json!(b64::encode(&o.data[start..end]));
                if self.change_after_first_read {
                    self.change_after_first_read = false;
                    let o = &self.objects[&k];
                    let (data, options) = (o.data.clone(), o.options.clone());
                    self.store(k.0, k.1, data, options);
                }
                value
            }
            HostOp::StorageDelete { area, key, .. } => {
                self.objects.remove(&(area.as_str().into(), key.clone()));
                Value::Null
            }
            HostOp::StorageHead { area, key } => {
                if self
                    .objects
                    .contains_key(&(area.as_str().into(), key.clone()))
                {
                    self.head(area.as_str(), key)
                } else {
                    Value::Null
                }
            }
            HostOp::StorageList {
                area,
                prefix,
                max_objects: Some(1),
                ..
            } => {
                let first = self
                    .objects
                    .keys()
                    .find(|(a, k)| a == area.as_str() && k.starts_with(prefix.as_str()))
                    .map(|(a, k)| self.head(a, k));
                json!({"objects": first.into_iter().collect::<Vec<_>>(), "cursor": "big"})
            }
            HostOp::StorageList { area, prefix, .. } => {
                let objects: Vec<Value> = self
                    .objects
                    .keys()
                    .filter(|(a, k)| a == area.as_str() && k.starts_with(prefix.as_str()))
                    .map(|(a, k)| self.head(a, k))
                    .collect();
                json!({"objects": objects, "cursor": null})
            }
            HostOp::StorageUsage { area } => {
                json!({"area": area.as_str(), "usedBytes": 0, "committedBytes": 0})
            }
            _ => Value::Null,
        })
    }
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
    const put = await s.put("big", big, { contentType: "application/x-backtest", metadata: { run: "7" } });
    const back = await s.get("big");
    let same = back.body.length === big.length;
    for (let i = 0; same && i < big.length; i += 4093) same = back.body[i] === big[i];
    const range = await s.get("big", { offset: 4093, length: 2 });
    await ctx.storage.long.putJSON("cfg", { a: [1, 2], b: "é" });
    const text = await s.put("text", "héllo");
    await s.put("ab", new ArrayBuffer(3));
    const w = await s.writer("streamed", { contentType: "text/csv" });
    await w.write(new Uint8Array([1, 2]));
    await w.write("ab");
    const streamed = await w.close();
    const head = await s.head("text");
    await s.delete("text");
    return {
      size: put.size, same, range: Array.from(range.body), rangeSize: range.size,
      meta: back.metadata, type: back.contentType,
      json: await ctx.storage.long.getJSON("cfg"),
      jsonType: (await ctx.storage.long.head("cfg")).contentType,
      textType: text.contentType,
      ab: (await s.get("ab")).size,
      missing: await s.get("nope"),
      streamed: [streamed.size, streamed.contentType],
      listed: (await s.list("b")).map((o) => o.key),
      page: await s.list("", { maxObjects: 1 }).then((p) => [p.length, p.cursor, p.truncated]),
      whole: await s.list("b").then((p) => [p.cursor, p.truncated]),
      headSize: head.size,
      afterDelete: await s.head("text"),
      usage: (await s.usage()).area,
    };
  },
  changed: async (ctx) => {
    await ctx.storage.short.put("v", new Uint8Array(5 * 1024 * 1024));
    try { await ctx.storage.short.get("v"); return "no"; } catch (e) { return e.code; }
  },
  conditional: async (ctx) => {
    const d = ctx.storage.durable;
    const first = await d.putJSON("positions", { btc: 1 }, { ifAbsent: true });
    await d.put("positions", "{}", { ifMatch: first.etag });
    await d.delete("positions", { ifMatch: "e2" });
    return first.etag;
  },
  bad: async (ctx) => {
    const codes = [];
    for (const f of [
      () => ctx.storage.short.get(1),
      () => ctx.storage.short.put("k", 42),
      () => ctx.storage.short.get("k", { offset: -1 }),
      () => ctx.storage.short.list("", { maxObjects: 0 }),
      () => ctx.storage.long.putJSON("k", 1n),
      () => ctx.storage.long.put("k", "v", { metadata: { a: 1 } }),
      () => ctx.storage.long.put("k", "v", { contentType: 5 }),
      () => ctx.storage.durable.put("k", "v", { ifMatch: 5 }),
      () => ctx.storage.durable.delete("k", { ifMatch: {} }),
    ]) { try { await f(); codes.push("none"); } catch (e) { codes.push(e.code); } }
    return codes;
  },
"#;

#[test]
fn objects_round_trip_in_chunks_with_helpers() {
    let mut fake = Fake::in_process(MemoryHistory::default(), 1);
    fake.load("p", &program(FUNCTIONS)).unwrap();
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
                "size": size, "same": true, "range": [4093 % 251, 0], "rangeSize": size,
                "meta": {"run": "7"}, "type": "application/x-backtest",
                "json": {"a": [1, 2], "b": "é"}, "jsonType": "application/json",
                "textType": "text/plain; charset=utf-8", "ab": 3, "missing": null,
                "streamed": [4, "text/csv"], "listed": ["big"], "page": [1, "big", true],
                "whole": [null, false], "headSize": 6,
                "afterDelete": null, "usage": "short",
            })
        );
        // The big object went as 4 MiB upload chunks (plus 2 for the writer).
        let chunks = ran
            .ops
            .iter()
            .filter(|op| matches!(op, HostOp::StorageUploadChunk { .. }))
            .count() as u64;
        assert_eq!(chunks, size.div_ceil(STORAGE_CHUNK_BYTES) + 2);
        let stored = &map.objects[&("short".into(), "big".into())];
        assert_eq!(stored.data.len() as u64, size);
        assert_eq!(stored.options.metadata["run"], "7");
        // A large object, written and read back whole (two copies in guest
        // memory), fits the default 256 MiB execution memory.
        assert!(
            ran.usage.peak_heap_bytes < ExecLimits::default().heap_bytes,
            "{}",
            ran.usage.peak_heap_bytes
        );
    }
}

#[test]
fn an_object_changed_between_chunks_is_reported_and_bad_arguments_are_catchable() {
    let mut fake = Fake::in_process(MemoryHistory::default(), 1);
    fake.load("p", &program(FUNCTIONS)).unwrap();
    let mut map = Map::default();
    let request = fake.request("p", "changed", json!({}), Default::default());
    let exec = fake.start(request);
    let ran = fake.finish_with(&exec, |op| {
        if matches!(op, HostOp::StorageGet { .. }) && map.etag == 1 {
            map.change_after_first_read = true;
        }
        Some(map.answer(op))
    });
    assert_eq!(ran.ok(), &json!("value_changed"));
    let ran = run_with(&mut fake, &mut map, "bad", json!({}));
    assert_eq!(ran.ok(), &json!(vec!["invalid_request"; 9]));
}

#[test]
fn conditional_writes_and_the_durable_area_reach_the_orchestrator() {
    let mut fake = Fake::in_process(MemoryHistory::default(), 1);
    fake.load("p", &program(FUNCTIONS)).unwrap();
    let mut map = Map::default();
    let ran = run_with(&mut fake, &mut map, "conditional", json!({}));
    assert_eq!(ran.ok(), &json!("1"));
    let ops: Vec<String> = ran
        .ops
        .iter()
        .filter_map(|op| match op {
            HostOp::StoragePut { area, options, .. } => Some(format!(
                "put {} absent={} match={:?}",
                area.as_str(),
                options.if_absent,
                options.if_match
            )),
            HostOp::StorageDelete { area, if_match, .. } => {
                Some(format!("delete {} match={if_match:?}", area.as_str()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        ops,
        [
            "put durable absent=true match=None",
            "put durable absent=false match=Some(\"1\")",
            "delete durable match=Some(\"e2\")",
        ]
    );
}
