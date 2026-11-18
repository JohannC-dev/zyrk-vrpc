//! The guest API surface with batched reads off (`FUNRUN_BATCH_READS`, the
//! default) is the one of the bootstrap before batched reads existed:
//! compared with `tests/fixtures/guest_api_surface.json`, a snapshot taken
//! with the bootstrap of `opt/integration` (names, `length`, `constructor`,
//! source text, property order and descriptors of `ctx` and of what it hands
//! out, error stacks with their bootstrap lines, microtask ticks before each
//! kind of call settles). Retaken when `ctx.compute` was added: one more
//! property of `ctx` (after `storage`) and the bootstrap lines after it.
//!
//! To retake it (only when the surface is meant to change):
//! `FUNRUN_API_SNAPSHOT=write cargo test -p funrun-sandbox --test api_surface`.
mod common;
use common::*;
use funrun_proto::ipc::Outcome;
use funrun_sandbox::memory::sample_batch;
use funrun_sandbox::{MemoryHistory, SandboxConfig};
use serde_json::{Value, json};
use std::sync::Arc;

const WALLET: &str = "Wallet111111111111111111111111111111111111";
const H0: i64 = 498_192;
const SNAPSHOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/guest_api_surface.json"
);

const PROBE: &str = r#"
surface: async (ctx) => {
  const W = { sinceMs: 498192 * 3600000, untilMs: 498195 * 3600000 };
  const tag = (o) => Object.prototype.toString.call(o);
  const protoName = (o) => {
    const p = Object.getPrototypeOf(o);
    if (p === null) return "null";
    if (p === Object.prototype) return "Object.prototype";
    if (p === Function.prototype) return "Function.prototype";
    if (p === Promise.prototype) return "Promise.prototype";
    return tag(p) + ":" + Reflect.ownKeys(p).map(String).join(",");
  };
  const fn = (f) => ({
    name: f.name,
    length: f.length,
    ctor: f.constructor && f.constructor.name,
    proto: protoName(f),
    src: String(f),
    own: Reflect.ownKeys(f).map(String),
  });
  const value = (v) => (typeof v === "function" ? fn(v) : v === null ? "null" : typeof v);
  const props = (o) =>
    Reflect.ownKeys(o).map((k) => {
      const d = Object.getOwnPropertyDescriptor(o, k);
      return [String(k), {
        writable: d.writable ?? "accessor",
        enumerable: d.enumerable,
        configurable: d.configurable,
        value: "value" in d ? value(d.value) : undefined,
        get: d.get ? fn(d.get) : undefined,
        set: d.set ? fn(d.set) : undefined,
      }];
    });
  const obj = (o) => ({
    tag: tag(o),
    frozen: Object.isFrozen(o),
    extensible: Object.isExtensible(o),
    proto: protoName(o),
    props: props(o),
  });
  const promise = (p) => ({
    isPromise: p instanceof Promise,
    sameCtor: p.constructor === Promise,
    tag: tag(p),
    own: Reflect.ownKeys(p).map(String),
  });
  const err = (e) => ({
    name: e.name,
    code: e.code,
    message: e.message,
    ctor: e.constructor && e.constructor.name,
    own: Reflect.ownKeys(e).map(String),
    stack: String(e.stack),
  });
  // Microtask ticks before `p` settles.
  const ticks = async (p) => {
    let settled = false;
    p.then(() => (settled = true), () => (settled = true));
    let n = 0;
    while (!settled && n < 50) {
      await null;
      n++;
    }
    return n;
  };
  const out = {};
  out.ctx = obj(ctx);
  for (const k of ["execution", "data", "state", "jobs", "storage", "subscriptions", "webhook"]) out[k] = obj(ctx[k]);
  out.storageShort = obj(ctx.storage.short);

  const iterable = ctx.data.tokenTrades("MintA", W);
  out.iterable = obj(iterable);
  out.walletIterable = obj(ctx.data.walletTrades("Wallet111111111111111111111111111111111111", W));
  const it = iterable[Symbol.asyncIterator]();
  out.iterator = obj(it);
  out.iteratorSelf = it[Symbol.asyncIterator]() === it;
  const p = it.next();
  out.nextPromise = promise(p);
  const r = await p;
  out.result = { keys: Object.keys(r), proto: protoName(r), frozen: Object.isFrozen(r), done: r.done, valueTag: tag(r.value), valueKeys: Object.keys(r.value) };
  const rp = it.return(5);
  out.returnPromise = promise(rp);
  const rr = await rp;
  out.returnResult = { keys: Object.keys(rr), proto: protoName(rr), value: rr.value, done: rr.done };
  const after = await it.next();
  out.afterReturn = { keys: Object.keys(after), done: after.done, value: after.value === undefined ? "undefined" : after.value };

  const gen = ctx.data.volumeSearch({ q: 1 });
  out.generator = { tag: tag(gen), own: Reflect.ownKeys(gen).map(String), proto: protoName(Object.getPrototypeOf(gen)) };
  const gp = gen.next();
  out.generatorPromise = promise(gp);
  const g1 = await gp;
  out.generatorResult = { keys: Object.keys(g1), done: g1.done };

  const tp = ctx.data.tokenTotals("MintA");
  out.totalsPromise = promise(tp);
  out.totals = await tp;
  const ip = ctx.data.tokenInfo("MintA");
  out.infoPromise = promise(ip);
  out.info = typeof (await ip);

  out.ticks = {
    next: await ticks(ctx.data.tokenTrades("MintA", W)[Symbol.asyncIterator]().next()),
    nextEmpty: await ticks(ctx.data.tokenTrades("Nobody", W)[Symbol.asyncIterator]().next()),
    totals: await ticks(ctx.data.tokenTotals("MintA")),
    info: await ticks(ctx.data.tokenInfo("MintA")),
    volume: await ticks(ctx.data.volumeSearch({ q: 1 }).next()),
    badTotals: await ticks(ctx.data.tokenTotals(5)),
  };

  out.errors = {};
  try { ctx.data.tokenTrades(1, W); } catch (e) { out.errors.tradesKey = err(e); }
  try { ctx.data.tokenTrades("MintA", { sinceMs: "x", untilMs: 1 }); } catch (e) { out.errors.tradesWindow = err(e); }
  try { ctx.data.walletTrades("w", { sinceMs: 0, untilMs: 3600000, side: "up" }); } catch (e) { out.errors.side = err(e); }
  out.errors.totals = await ctx.data.tokenTotals(5).catch(err);
  out.errors.info = await ctx.data.tokenInfo(5).catch(err);
  out.errors.volume = await ctx.data.volumeSearch(5).next().catch(err);
  try {
    for await (const b of ctx.data.tokenTrades("MintA", W)) throw new Error("inside " + b.hour);
  } catch (e) { out.errors.guestInLoop = err(e); }
  try { await (async () => { throw new TypeError("guest"); })(); } catch (e) { out.errors.guest = err(e); }
  return out;
},
"#;

fn reader() -> Arc<MemoryHistory> {
    let mut h = MemoryHistory::default();
    for hour in 0..3 {
        h.add_token("MintA", sample_batch(H0 + hour, 2, WALLET, "MintA"));
    }
    h.totals.insert("MintA".into(), json!({ "trades": 1 }));
    h.volume = Some(json!({ "items": [], "nextCursor": null }));
    Arc::new(h)
}

fn surface(batch: bool) -> Value {
    let mut fake = Fake::with_config(
        reader(),
        SandboxConfig {
            workers: 1,
            batch_reads: batch,
            ..SandboxConfig::default()
        },
    );
    fake.load("p", &program(PROBE)).unwrap();
    match fake.run("p", "surface", json!({})).outcome {
        Outcome::Ok(v) => v,
        Outcome::Failed(f) => panic!("probe failed: {f:?}"),
    }
}

/// `v` without the keys `drop` (at any depth).
fn without(v: &Value, drop: &[&str]) -> Value {
    match v {
        Value::Object(m) => Value::Object(
            m.iter()
                .filter(|(k, _)| !drop.contains(&k.as_str()))
                .map(|(k, x)| (k.clone(), without(x, drop)))
                .collect(),
        ),
        Value::Array(a) => Value::Array(a.iter().map(|x| without(x, drop)).collect()),
        x => x.clone(),
    }
}

/// Paths where `a` and `b` differ.
fn differences(a: &Value, b: &Value, path: &str, out: &mut Vec<String>) {
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            for k in x.keys().chain(y.keys().filter(|k| !x.contains_key(*k))) {
                let (u, w) = (
                    x.get(k).unwrap_or(&Value::Null),
                    y.get(k).unwrap_or(&Value::Null),
                );
                differences(u, w, &format!("{path}.{k}"), out);
            }
        }
        (Value::Array(x), Value::Array(y)) if x.len() == y.len() => {
            for (i, (u, w)) in x.iter().zip(y).enumerate() {
                differences(u, w, &format!("{path}[{i}]"), out);
            }
        }
        _ if a != b => out.push(format!("{path}: {a} -> {b}")),
        _ => {}
    }
}

#[test]
fn switch_off_surface_is_the_one_before_batched_reads() {
    let off = surface(false);
    if std::env::var("FUNRUN_API_SNAPSHOT").as_deref() == Ok("write") {
        let text = serde_json::to_string_pretty(&off).unwrap() + "\n";
        std::fs::write(SNAPSHOT, text).unwrap();
        return;
    }
    let snapshot: Value =
        serde_json::from_str(&std::fs::read_to_string(SNAPSHOT).unwrap()).unwrap();
    let mut diff = Vec::new();
    differences(&snapshot, &off, "", &mut diff);
    assert!(
        diff.is_empty(),
        "switch off, surface changed:\n{}",
        diff.join("\n")
    );
}

/// Switch on: same names, lengths, property order and descriptors, same
/// results and error codes and messages; what differs is listed in
/// docs/READ_PATH.md ("Ce qui change pour le code invité"): `constructor` of
/// the batched functions, their source text, stack lines, microtask ticks.
#[test]
fn switch_on_surface_differs_only_where_documented() {
    let snapshot: Value =
        serde_json::from_str(&std::fs::read_to_string(SNAPSHOT).unwrap()).unwrap();
    let on = surface(true);
    let drop = ["src", "stack", "ticks"];
    let mut diff = Vec::new();
    differences(
        &without(&snapshot, &drop),
        &without(&on, &drop),
        "",
        &mut diff,
    );
    // next/return/tokenTotals/tokenInfo/tokenSnapshots/creatorHistory:
    // plain functions (`constructor`
    // Function and prototype Function.prototype), not async functions.
    let allowed = |d: &String| {
        d.ends_with(".ctor: \"AsyncFunction\" -> \"Function\"")
            || d.ends_with(".proto: \"[object AsyncFunction]:constructor,Symbol(Symbol.toStringTag)\" -> \"Function.prototype\"")
    };
    let unexpected: Vec<&String> = diff.iter().filter(|d| !allowed(d)).collect();
    assert!(unexpected.is_empty(), "switch on:\n{}", diff.join("\n"));
    let mut ctors: Vec<&str> = diff
        .iter()
        .filter(|d| d.contains(".value.ctor"))
        .map(|d| d.split(".value.ctor").next().unwrap())
        .collect();
    ctors.sort();
    assert_eq!(
        ctors,
        [
            ".data.props[2][1]",
            ".data.props[3][1]",
            ".data.props[5][1]",
            ".data.props[6][1]",
            ".iterator.props[0][1]",
            ".iterator.props[1][1]"
        ],
        "{diff:?}"
    );
}
