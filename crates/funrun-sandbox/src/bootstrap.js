// Guest bootstrap of hosted functions (SDK 0.2). Runs first in every fresh context,
// before the program bundle. `N` holds the native functions of the sandbox;
// it is only reachable from this closure, never from the global object.
//
// Returns { start, describe }:
// - start(functionName, argsText, executionText) -> Promise<string> (JSON result)
// - describe() -> string (JSON program description, used by Load)
(function (N) {
  "use strict";
  const g = globalThis;
  const stringify = JSON.stringify.bind(JSON);
  const parse = JSON.parse.bind(JSON);
  const freeze = Object.freeze;
  const keys = Object.keys;
  const entries = Object.entries;
  const hasOwn = Object.prototype.hasOwnProperty;
  const isArray = Array.isArray;
  const ErrorCtor = Error;
  const StringCtor = String;
  const asyncIterator = Symbol.asyncIterator;
  const fail = N.fail; // (code, message) -> tagged Error
  const typeOf = (v) => (v === null ? "null" : typeof v);

  // Globals: ECMAScript built-ins plus the few below. Nothing else.
  for (const name of ["WebAssembly", "SharedArrayBuffer", "FinalizationRegistry"])
    delete g[name];

  const define = (name, value) =>
    Object.defineProperty(g, name, { value, writable: true, configurable: true, enumerable: false });

  // console -> ctx.log, fire and forget (counted as host operations).
  const jsonSafe = (v) => {
    if (v instanceof ErrorCtor) return StringCtor(v.stack ?? v);
    try {
      const text = stringify(v, (_k, x) => (typeof x === "bigint" ? x.toString() : x));
      return text === undefined ? StringCtor(v) : parse(text);
    } catch {
      return StringCtor(v);
    }
  };
  const print = (...args) => {
    const value = args.length === 1 ? jsonSafe(args[0]) : args.map(jsonSafe);
    N.op(stringify({ Log: { value } }), false);
  };
  define(
    "console",
    freeze({ log: print, info: print, warn: print, error: print, debug: print, trace: print }),
  );

  class TextEncoder {
    get encoding() {
      return "utf-8";
    }
    encode(input = "") {
      return N.encode(StringCtor(input));
    }
    encodeInto(input, dest) {
      if (!(dest instanceof Uint8Array)) throw new TypeError("encodeInto expects a Uint8Array");
      const text = StringCtor(input);
      let read = 0;
      let written = 0;
      for (const ch of text) {
        const bytes = N.encode(ch);
        if (written + bytes.length > dest.length) break;
        dest.set(bytes, written);
        written += bytes.length;
        read += ch.length;
      }
      return { read, written };
    }
  }
  class TextDecoder {
    #fatal;
    #ignoreBOM;
    constructor(label = "utf-8", options = {}) {
      const name = StringCtor(label).trim().toLowerCase();
      if (name !== "utf-8" && name !== "utf8" && name !== "unicode-1-1-utf-8")
        throw new RangeError("Only utf-8 is supported");
      this.#fatal = !!(options && options.fatal);
      this.#ignoreBOM = !!(options && options.ignoreBOM);
    }
    get encoding() {
      return "utf-8";
    }
    get fatal() {
      return this.#fatal;
    }
    get ignoreBOM() {
      return this.#ignoreBOM;
    }
    decode(input = new Uint8Array(0), options = {}) {
      if (options && options.stream) throw new TypeError("Streaming decode is not supported");
      let view;
      if (input instanceof ArrayBuffer) view = new Uint8Array(input);
      else if (ArrayBuffer.isView(input))
        view = new Uint8Array(input.buffer, input.byteOffset, input.byteLength);
      else throw new TypeError("decode expects an ArrayBuffer or a view");
      return N.decode(view, this.#fatal, this.#ignoreBOM);
    }
  }
  define("TextEncoder", TextEncoder);
  define("TextDecoder", TextDecoder);

  const cloneError = (message) => {
    const e = new ErrorCtor(message);
    e.name = "DataCloneError";
    return e;
  };
  const TypedArray = Object.getPrototypeOf(Uint8Array);
  const structuredClone = (value) => {
    const seen = new Map();
    const walk = (v) => {
      const t = typeof v;
      if (t === "function" || t === "symbol") throw cloneError(t + " cannot be cloned");
      if (v === null || t !== "object") return v;
      if (seen.has(v)) return seen.get(v);
      let out;
      if (isArray(v)) {
        out = new Array(v.length);
        seen.set(v, out);
        for (const k of keys(v)) out[k] = walk(v[k]);
        return out;
      }
      if (v instanceof Date) out = new Date(v.getTime());
      else if (v instanceof RegExp) out = new RegExp(v.source, v.flags);
      else if (v instanceof ArrayBuffer) out = v.slice(0);
      else if (v instanceof TypedArray) {
        const buffer = walk(v.buffer);
        out = new v.constructor(buffer, v.byteOffset, v.length);
      } else if (v instanceof DataView) out = new DataView(walk(v.buffer), v.byteOffset, v.byteLength);
      else if (v instanceof Boolean) out = new Boolean(v.valueOf());
      else if (v instanceof Number) out = new Number(v.valueOf());
      else if (v instanceof StringCtor) out = new StringCtor(v.valueOf());
      else if (v instanceof Map) {
        out = new Map();
        seen.set(v, out);
        for (const [k, x] of v) out.set(walk(k), walk(x));
        return out;
      } else if (v instanceof Set) {
        out = new Set();
        seen.set(v, out);
        for (const x of v) out.add(walk(x));
        return out;
      } else if (v instanceof ErrorCtor) {
        out = new ErrorCtor(v.message);
        out.name = v.name;
        if (v.stack !== undefined) out.stack = v.stack;
      } else if (v instanceof Promise || v instanceof WeakMap || v instanceof WeakSet || v instanceof WeakRef)
        throw cloneError("This object cannot be cloned");
      else {
        out = {};
        seen.set(v, out);
        for (const k of keys(v)) out[k] = walk(v[k]);
        return out;
      }
      seen.set(v, out);
      return out;
    };
    return walk(value);
  };
  define("structuredClone", structuredClone);

  define(
    "crypto",
    freeze({
      getRandomValues(array) {
        N.random(array);
        return array;
      },
    }),
  );

  // Durable effects: one host operation each, answered by the orchestrator.
  const PromiseCtor = Promise;
  const call = (op) => {
    let text;
    try {
      text = stringify(op);
    } catch (e) {
      return PromiseCtor.reject(fail("invalid_argument", "Not JSON: " + StringCtor(e && e.message)));
    }
    return N.op(text, true);
  };

  // Each field of a guest object is read once, then only the copy is checked
  // and used: a getter may answer differently the second time.
  const checkWindow = (w) => {
    if (typeOf(w) !== "object") throw fail("invalid_argument", "Expected a window { sinceMs, untilMs }");
    const since = w.sinceMs;
    const until = w.untilMs;
    const rawSide = w.side;
    const allowPartial = !!w.allowPartial;
    const withSignatures = !!w.withSignatures;
    const withMarket = !!w.withMarket;
    const withEvents = !!w.withEvents;
    const withOrder = !!w.withOrder;
    const withTx = !!w.withTx, mc = w.marketColumns, marketColumnsListed = mc === "listed"; if (mc !== undefined && mc !== "all" && !marketColumnsListed) throw fail("invalid_argument", 'marketColumns must be "all" or "listed"');
    const rawColumns = w.columns;
    // One string of names (checked by the reader); `null`: every column.
    let columns = null;
    if (rawColumns !== undefined && rawColumns !== null) {
      if (!isArray(rawColumns)) throw fail("invalid_argument", "columns must be an array of column names");
      const n = rawColumns.length;
      let text = "";
      for (let i = 0; i < n; i++) {
        const c = rawColumns[i];
        if (typeof c !== "string") throw fail("invalid_argument", "columns must be an array of column names");
        // Names are joined by "," for the reader: a name that is empty or
        // holds one is not a column (as the local runner says).
        if (c === "" || c.includes(","))
          throw fail(
            "invalid_argument",
            'Unknown column in columns (names of HourBatch columns, e.g. "timeMs", "market.flags")',
          );
        text = i === 0 ? c : text + "," + c;
      }
      columns = text;
    }
    if (typeof since !== "number" || typeof until !== "number")
      throw fail("invalid_argument", "sinceMs and untilMs must be numbers (ms since epoch)");
    const side = rawSide === undefined ? "any" : rawSide;
    if (side !== "any" && side !== "buy" && side !== "sell")
      throw fail("invalid_argument", 'side must be "buy" or "sell"');
    return { since, until, side, allowPartial, withSignatures, withMarket, withEvents, withOrder, withTx, columns, marketColumnsListed };
  };
  const trades = (kind) => (key, w) => {
    if (typeof key !== "string") throw fail("invalid_argument", "Expected an address string");
    const { since, until, side, allowPartial, withSignatures, withMarket, withEvents, withOrder, withTx, columns, marketColumnsListed } =
      checkWindow(w);
    return freeze({
      [asyncIterator]() {
        let after = null;
        let done = false;
        return {
          async next() {
            if (done) return { done: true, value: undefined };
            const batch = N.read(kind, key, since, until, side, allowPartial, withSignatures, after, withMarket, withEvents, withOrder, withTx, columns, marketColumnsListed);
            if (batch === null) {
              done = true;
              return { done: true, value: undefined };
            }
            after = batch.hour;
            return { done: false, value: batch };
          },
          async return(value) {
            done = true;
            return { done: true, value };
          },
          [asyncIterator]() {
            return this;
          },
        };
      },
    });
  };
  const flatParams = (params) => {
    if (typeOf(params) !== "object") throw fail("invalid_argument", "Expected search parameters");
    const out = [];
    for (const [k, v] of entries(params)) if (v !== undefined && v !== null) out.push([k, StringCtor(v)]);
    return stringify(out);
  };
  async function* volumeSearch(params) {
    let p = { ...params };
    for (;;) {
      const page = N.volume(flatParams(p));
      yield page;
      const next = page === null || typeof page !== "object" ? null : page.nextCursor;
      if (next === null || next === undefined) return;
      if (typeof next !== "string" || next === p.cursor)
        throw fail("history_unavailable", "Invalid next cursor");
      const w = page.window;
      if (w && typeof w === "object" && "since" in w) p = { ...p, since: w.since, until: w.until };
      p = { ...p, cursor: next };
    }
  }

  const program = () => {
    const app = g.__app;
    const p = app && app.default;
    if (!p || typeOf(p.functions) !== "object")
      throw fail("invalid_program", "Expected the bundle to export defineProgram({ functions })");
    for (const name of keys(p.functions))
      if (typeof p.functions[name] !== "function")
        throw fail("invalid_program", "Invalid function: " + name);
    return p;
  };

  const describe = () => {
    const p = program();
    const sdk = p.__zyrkSdk;
    return stringify({
      sdk: typeof sdk === "string" ? sdk : "",
      functions: keys(p.functions),
      stateVersion: p.stateVersion ?? 0,
      ...(p.migration ? { migration: p.migration } : {}),
      subscriptions: p.subscriptions ?? {},
    });
  };

  // User storage: put(key, body,
  // { contentType, metadata, ifAbsent }), get, head, delete, list(prefix,
  // { maxObjects }), plus range reads, a chunked writer and text/JSON
  // helpers. Bodies move in 4 MiB chunks (one host op each), so an object
  // never has to fit in one frame.
  const CHUNK = 4 * 1024 * 1024;
  const U8 = Uint8Array;
  const bad = (message) => fail("invalid_request", message);
  const bytesOf = (value) => {
    if (typeof value === "string") return N.encode(value);
    if (value instanceof ArrayBuffer) return new U8(value);
    if (ArrayBuffer.isView(value)) return new U8(value.buffer, value.byteOffset, value.byteLength);
    throw bad("Expected a Uint8Array, an ArrayBuffer, a view or a string");
  };
  const keyOf = (key) => {
    if (typeof key !== "string") throw bad("A storage key is a string");
    return key;
  };
  // Each field is read once (see checkWindow).
  const putOptions = (o, body) => {
    if (o !== undefined && o !== null && typeOf(o) !== "object") throw bad("Options must be an object");
    const rawType = o ? o.contentType : undefined;
    const rawMeta = o ? o.metadata : undefined;
    const ifAbsent = !!(o && o.ifAbsent);
    const rawMatch = o ? o.ifMatch : undefined;
    if (rawMatch !== undefined && rawMatch !== null && typeof rawMatch !== "string")
      throw bad("ifMatch must be an etag string");
    const ifMatch = rawMatch === undefined ? null : rawMatch;
    if (rawType !== undefined && typeof rawType !== "string") throw bad("contentType must be a string");
    const metadata = {};
    if (rawMeta !== undefined && rawMeta !== null) {
      if (typeOf(rawMeta) !== "object") throw bad("metadata must be an object of strings");
      for (const name of Object.keys(rawMeta)) {
        const value = rawMeta[name];
        if (typeof value !== "string") throw bad("metadata values must be strings");
        metadata[name] = value;
      }
    }
    const contentType =
      rawType !== undefined ? rawType : typeof body === "string" ? "text/plain; charset=utf-8" : null;
    return { contentType, metadata, ifAbsent, ifMatch };
  };
  const head = (r) =>
    freeze({
      key: r.key,
      size: r.size,
      contentType: r.contentType,
      metadata: freeze({ ...r.metadata }),
      lastModified: r.lastModified,
      writtenAt: r.writtenAt,
      expiresAt: r.expiresAt,
      etag: r.etag,
    });
  const summary = (r) =>
    freeze({ key: r.key, size: r.size, contentType: r.contentType, lastModified: r.lastModified, expiresAt: r.expiresAt });
  const storageArea = (area) => {
    // `length` bytes from `offset` into one buffer of the final size: every
    // chunk is decoded straight into it.
    const read = async (key, offset, length) => {
      const first = await call({ StorageGet: { area, key, offset, length: length > CHUNK ? CHUNK : length } });
      if (first === null) return null;
      const end = Math.min(first.size, offset + length);
      const total = Math.max(0, end - first.offset);
      const out = new U8(total);
      let at = 0;
      let r = first;
      for (;;) {
        const n = N.b64decodeInto(r.data, out, at);
        if (n < 0) throw fail("unavailable", "Corrupt storage chunk");
        at += n;
        if (at >= total || n === 0) break;
        r = await call({
          StorageGet: { area, key, offset: first.offset + at, length: Math.min(CHUNK, total - at) },
        });
        if (r === null || r.etag !== first.etag)
          throw fail("value_changed", "The object changed while it was read: read it again");
      }
      return { first, body: at === total ? out : out.subarray(0, at) };
    };
    const get = async (key, range) => {
      keyOf(key);
      const offset = range && range.offset !== undefined ? range.offset : 0;
      const length = range && range.length !== undefined ? range.length : Number.MAX_SAFE_INTEGER;
      if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(length) || length < 0)
        throw bad("offset and length must be non-negative integers");
      const r = await read(key, offset, length);
      if (r === null) return null;
      return freeze({ ...head(r.first), body: r.body });
    };
    const openWriter = async (key, o) => {
      const upload = await call({ StorageUploadStart: { area, key, options: o } });
      let done = false;
      const check = () => {
        if (done) throw bad("This storage writer is closed");
      };
      return freeze({
        write: async (value) => {
          check();
          const bytes = bytesOf(value);
          for (let at = 0; at < bytes.length; at += CHUNK) {
            await call({ StorageUploadChunk: { upload, data: N.b64encode(bytes.subarray(at, at + CHUNK)) } });
          }
        },
        close: async () => {
          check();
          done = true;
          return head(await call({ StorageUploadCommit: { upload } }));
        },
        abort: async () => {
          if (done) return;
          done = true;
          await call({ StorageUploadAbort: { upload } });
        },
      });
    };
    const put = async (key, value, options) => {
      keyOf(key);
      const o = putOptions(options, value);
      const bytes = bytesOf(value);
      if (bytes.length <= CHUNK)
        return head(await call({ StoragePut: { area, key, data: N.b64encode(bytes), options: o } }));
      const w = await openWriter(key, o);
      try {
        await w.write(bytes);
      } catch (e) {
        await w.abort().catch(() => {});
        throw e;
      }
      return w.close();
    };
    const writer = async (key, options) => openWriter(keyOf(key), putOptions(options, undefined));
    const textDecoder = new TextDecoder("utf-8", { fatal: true });
    const getText = async (key) => {
      const r = await get(key);
      return r === null ? null : textDecoder.decode(r.body);
    };
    return freeze({
      put,
      get,
      head: async (key) => {
        const r = await call({ StorageHead: { area, key: keyOf(key) } });
        return r === null ? null : head(r);
      },
      delete: async (key, o) => {
        const rawMatch = o ? o.ifMatch : undefined;
        if (rawMatch !== undefined && rawMatch !== null && typeof rawMatch !== "string")
          throw bad("ifMatch must be an etag string");
        await call({ StorageDelete: { area, key: keyOf(key), if_match: rawMatch === undefined ? null : rawMatch } });
      },
      list: async (prefix, o) => {
        const p = prefix === undefined || prefix === null ? "" : prefix;
        if (typeof p !== "string") throw bad("prefix must be a string");
        const max = o && o.maxObjects !== undefined ? o.maxObjects : null;
        const after = o && o.after !== undefined && o.after !== null ? keyOf(o.after) : null;
        if (max !== null && (!Number.isSafeInteger(max) || max < 1))
          throw bad("maxObjects must be a positive integer");
        const r = await call({ StorageList: { area, prefix: p, after, max_objects: max } });
        // An array of summaries, plus where the next page starts (`after: cursor`).
        const page = r.objects.map(summary);
        page.cursor = r.cursor;
        page.truncated = r.cursor !== null;
        return freeze(page);
      },
      usage: async () => freeze(await call({ StorageUsage: { area } })),
      getText,
      getJSON: async (key) => {
        const text = await getText(key);
        return text === null ? null : parse(text);
      },
      putJSON: async (key, value, options) => {
        let text;
        try {
          text = stringify(value);
        } catch (e) {
          throw bad("Not JSON: " + StringCtor(e && e.message));
        }
        if (text === undefined) throw bad("Not JSON");
        return put(key, text, { ...(options || {}), contentType: "application/json" });
      },
      writer,
    });
  };
  const storage = freeze({
    short: storageArea("short"),
    long: storageArea("long"),
    durable: storageArea("durable"),
  });

  // `ctx.compute(plan, { output })`: the plan (or an array of plans, one
  // read of their hours) runs natively; the result comes back as columns,
  // or, with `output`, is written to the account's storage as JSON lines
  // (one object per row) through a storage writer: same quotas, sizes and
  // pacing as `ctx.storage`.
  const computeAreas = ["short", "long", "durable"];
  // One output at a time per execution: its result waits in the sandbox
  // (outside the heap budget) until written. Later calls with an output
  // wait their turn: Promise.all of several runs them one after another.
  let outputTurn = PromiseCtor.resolve();
  const compute = async (plan, options) => {
    if (plan === null || typeof plan !== "object")
      throw fail("invalid_plan", "Expected a plan object (or an array of plans)");
    let output;
    if (options !== undefined && options !== null) {
      if (typeOf(options) !== "object") throw fail("invalid_argument", "Expected options { output }");
      for (const k of keys(options))
        if (k !== "output") throw fail("invalid_argument", "Unknown compute option: " + k);
      output = options.output;
      if (
        output !== undefined &&
        (typeOf(output) !== "object" ||
          !computeAreas.includes(output.area) ||
          typeof output.key !== "string")
      )
        throw fail("invalid_argument", 'output is { area: "short" | "long" | "durable", key }');
    }
    let text;
    try {
      text = stringify(plan);
    } catch {
      throw fail("invalid_plan", "The plan is not JSON (write integers beyond 2^53 as decimal strings)");
    }
    // The execution's share of the account's daily budget, reserved at its
    // first call (not at its start).
    await N.computeAsk(text);
    if (output === undefined) return N.compute(text, false);
    const before = outputTurn;
    let release;
    outputTurn = new PromiseCtor((resolve) => {
      release = resolve;
    });
    try {
      await before;
      return await computeOutput(text, output);
    } finally {
      release();
    }
  };
  const computeOutput = async (text, output) => {
    const r = N.compute(text, true);
    let w;
    try {
      w = await storage[output.area].writer(output.key, { contentType: "application/x-ndjson" });
      let bytes = 0;
      for (;;) {
        const chunk = N.computeChunk(r.handle);
        if (chunk === null) break;
        bytes += chunk.length;
        await w.write(chunk);
      }
      const head = await w.close();
      return freeze({
        ...r.summary,
        output: freeze({ area: output.area, key: output.key, rows: r.summary.length, bytes, etag: head.etag }),
      });
    } catch (e) {
      if (w) await w.abort().catch(() => {});
      throw e;
    } finally {
      N.computeDrop(r.handle);
    }
  };

  const start = (functionName, argsText, executionText) => {
    const p = program();
    let depth = 0;
    const invoke = async (name, args) => {
      if (typeof name !== "string" || !hasOwn.call(p.functions, name))
        throw fail("unknown_function", "Unknown function: " + StringCtor(name));
      if (++depth > N.maxDepth) throw fail("invocation_depth", "Invocation depth exceeded");
      try {
        return await p.functions[name](ctx, args);
      } finally {
        depth--;
      }
    };
    const execution = parse(executionText);
    const ctx = freeze({
      execution: freeze({
        id: execution.id,
        workflow: execution.workflow,
        program: execution.program,
        version: execution.version,
        attempt: execution.attempt,
      }),
      data: batching ? batchedData() : freeze({
        walletTrades: trades("wallet"),
        tokenTrades: trades("token"),
        tokenTotals: async (mint, o) => {
          if (typeof mint !== "string") throw fail("invalid_argument", "Expected a mint address");
          const rawQuote = o ? o.quote : undefined;
          const quote = rawQuote !== undefined ? StringCtor(rawQuote) : null;
          return N.totals(mint, quote);
        },
        tokenInfo: async (mint) => {
          if (typeof mint !== "string") throw fail("invalid_argument", "Expected a mint address");
          return N.info(mint);
        },
        volumeSearch,
        tokenSnapshots: async (q) => N.snapshots(snapshotsQuery(q)),
        creatorHistory: async (wallet, o) => N.snapshots(creatorQuery(wallet, o)), tokenTradesMany: tradesMany,
      }),
      state: freeze({
        get: (key) => call({ StateGet: { key } }),
        set: (key, value) => call({ StateSet: { key, value } }),
        delete: (key) => call({ StateDelete: { key } }),
      }),
      jobs: freeze({
        start: (i) =>
          call({
            JobStart: {
              function: i && i.function,
              args: i && i.args,
              on_complete: (i && i.onComplete) ?? null,
            },
          }),
        wait: (ids, o) =>
          call({
            JobWait: {
              ids: isArray(ids) ? ids : [ids],
              timeout_ms: (o && o.timeoutMs) ?? null,
            },
          }),
        result: (id) => call({ JobResult: { id } }),
        continue: (args) => call({ Continue: { args } }),
      }),
      storage,
      compute,
      subscriptions: freeze({
        set: (name, subscription) => call({ Subscribe: { name, subscription } }),
        remove: (name) => call({ Unsubscribe: { name } }),
        replay: (request) => call({ Replay: { request } }),
      }),
      invoke,
      log: (value) => call({ Log: { value: value === undefined ? null : value } }),
      emit: (value) => call({ Emit: { value: value === undefined ? null : value } }),
      webhook: freeze({
        send: (payload, o) =>
          call({
            WebhookSend: {
              payload: payload === undefined ? null : payload,
              drop_if_full: !!o && o.onFull === "drop",
            },
          }),
      }),
    });
    return (async () => {
      const value = await invoke(functionName, parse(argsText));
      let text;
      try {
        text = stringify(value);
      } catch (e) {
        throw fail("invalid_result", "The result is not JSON: " + StringCtor(e && e.message));
      }
      return text === undefined ? "null" : text;
    })();
  };

  // Batched history reads (`FUNRUN_BATCH_READS`, docs/READ_PATH.md, section 5).
  // Off: nothing below is called; the code above is the code from before batched
  // reads, line for line (`data:` in `start` picks the side): same API
  // surface, same stack lines (tests/api_surface.rs, against a snapshot).
  // On: a history call made while no batch is open is made in the call, as
  // when off, and a `next()` that reads opens a batch that a microtask (the
  // checkpoint, queued by that read) closes. Every history call made while
  // the batch is open (`next`, `return`, `tokenTotals`, `tokenInfo`, a
  // `volumeSearch` page) waits in the batch, in call order: at the
  // checkpoint the reads are handed to the sandbox as a hint, 64 at a time
  // (their disk work overlaps), and the calls are made one by one in call
  // order, each settling its promise before the next starts. A call made
  // while the checkpoint makes them (by guest code a settlement runs, e.g. a
  // `then` getter on Object.prototype) goes to the next batch: a checkpoint
  // only makes the calls it found. "Together" = made in the same synchronous
  // run as the read that opened the batch, or in a microtask queued before
  // that read. Sequential code (each call made after the previous one
  // settled) never waits: its batch holds nothing.
  const batching = N.batchReads === true;
  const BATCH = 64;
  // Checkpoints in a row, each started for calls made during the one before:
  // past this, such calls are made at once, as when off (and recurse as they
  // would there, to the stack limit, instead of queueing microtasks forever).
  const MAX_REENTRY = 1000;
  const reflectApply = Reflect.apply;
  const promiseThen = PromiseCtor.prototype.then;
  // `then` of this promise looks up no guest-reachable species.
  const ready = PromiseCtor.resolve();
  Object.defineProperty(ready, "constructor", { value: undefined });
  let open = false;
  // Calls are made at once (see MAX_REENTRY).
  let direct = false;
  let reentry = 0;
  // Calls waiting in the open batch: a list of { run, hint, next, resolve, reject }.
  let first = null;
  let last = null;
  let epoch = 0;
  const wait = (run, hint) =>
    new PromiseCtor((resolve, reject) => {
      const q = { run, hint, next: null, resolve, reject };
      if (last === null) first = q;
      else last.next = q;
      last = q;
    });
  const checkpoint = () => {
    // The calls found now; later ones wait for the next checkpoint.
    let q = first;
    first = null;
    last = null;
    direct = reentry >= MAX_REENTRY;
    while (q !== null) {
      // Up to BATCH calls: their reads hinted at once, then made in order.
      epoch++;
      let n = 0;
      let hinted = 0;
      for (let r = q; r !== null && n < BATCH; r = r.next) {
        n++;
        if (r.hint !== null && r.hint(epoch)) hinted++;
      }
      if (hinted > 0) N.hint();
      for (; n > 0; n--) {
        const c = q;
        q = c.next;
        let value;
        try {
          value = c.run();
        } catch (e) {
          c.reject(e);
          continue;
        }
        c.resolve(value);
      }
    }
    direct = false;
    if (first === null) {
      reentry = 0;
      open = false;
    } else {
      reentry++;
      reflectApply(promiseThen, ready, [checkpoint]);
    }
  };
  const openBatch = () => {
    open = true;
    reflectApply(promiseThen, ready, [checkpoint]);
  };
  const waiting = () => open && !direct;
  const tradesBatched = (kind) => (key, w) => {
    if (typeof key !== "string") throw fail("invalid_argument", "Expected an address string");
    const { since, until, side, allowPartial, withSignatures, withMarket, withEvents, withOrder, withTx, columns, marketColumnsListed } =
      checkWindow(w);
    return freeze({
      [asyncIterator]() {
        let after = null;
        // `done`: the read ended (made or waiting in the batch); `closed`: `return()` called.
        let done = false;
        let closed = false;
        let mark = 0;
        const end = () => ({ done: true, value: undefined });
        const read = () => {
          if (done) return end();
          const batch = N.read(kind, key, since, until, side, allowPartial, withSignatures, after, withMarket, withEvents, withOrder, withTx, columns, marketColumnsListed);
          if (batch === null) {
            done = true;
            return end();
          }
          after = batch.hour;
          return { done: false, value: batch };
        };
        // One hint per iterator and batch: a later read of it depends on this one.
        const hint = (e) => {
          if (done || mark === e) return false;
          mark = e;
          N.hint(kind, key, since, until, side, allowPartial, withSignatures, after, withMarket, withEvents, withOrder, withTx, columns, marketColumnsListed);
          return true;
        };
        const nextNow = async () => {
          if (done || closed) return end();
          if (!direct) openBatch();
          return read();
        };
        const returnNow = async (value) => {
          closed = true;
          return { done: true, value };
        };
        return {
          next() {
            if (!waiting()) return nextNow();
            if (closed) return wait(end, null);
            return wait(read, hint);
          },
          return(value) {
            if (!waiting()) return returnNow(value);
            closed = true;
            return wait(() => ({ done: true, value }), null);
          },
          [asyncIterator]() {
            return this;
          },
        };
      },
    });
  };
  const totalsNow = async (mint, o) => {
    if (typeof mint !== "string") throw fail("invalid_argument", "Expected a mint address");
    const rawQuote = o ? o.quote : undefined;
    const quote = rawQuote !== undefined ? StringCtor(rawQuote) : null;
    return N.totals(mint, quote);
  };
  // `ctx.data.tokenSnapshots(q)` / `creatorHistory(wallet, o)`: the query
  // as JSON, checked natively (`funrun_proto::snapshots::parse`).
  const snapshotsQuery = (q) => {
    if (q === null || typeOf(q) !== "object")
      throw fail("invalid_argument", "Expected a query { created | mints, ages?, latest?, carry? }");
    if ("creator" in q) throw fail("invalid_argument", "Use ctx.data.creatorHistory(wallet) for a creator");
    return stringify(q);
  };
  const creatorQuery = (wallet, o) => {
    if (typeof wallet !== "string") throw fail("invalid_argument", "Expected a wallet address");
    if (o !== undefined && o !== null && typeOf(o) !== "object")
      throw fail("invalid_argument", "Expected options { sinceMs?, untilMs?, ages?, carry? }");
    const q = { ...(o ?? {}) };
    for (const k of ["created", "mints", "creator", "latest"])
      if (k in q) throw fail("invalid_argument", "Unknown creatorHistory option: " + k);
    q.creator = wallet;
    return stringify(q);
  };
  const infoNow = async (mint) => {
    if (typeof mint !== "string") throw fail("invalid_argument", "Expected a mint address");
    return N.info(mint);
  };
  // `ctx.data` with the switch on: the same properties, names and lengths
  // (each function defined as its property, so it gets its name). While a
  // batch is open, `tokenTotals` and `tokenInfo` check their arguments at
  // the call (a rejection then, as when off) and are made at their turn.
  const batchedData = () =>
    freeze({
      walletTrades: tradesBatched("wallet"),
      tokenTrades: tradesBatched("token"),
      tokenTotals: (mint, o) => {
        if (!waiting()) return totalsNow(mint, o);
        let quote;
        try {
          if (typeof mint !== "string") throw fail("invalid_argument", "Expected a mint address");
          const rawQuote = o ? o.quote : undefined;
          quote = rawQuote !== undefined ? StringCtor(rawQuote) : null;
        } catch (e) {
          return PromiseCtor.reject(e);
        }
        return wait(() => N.totals(mint, quote), null);
      },
      tokenInfo: (mint) => {
        if (!waiting()) return infoNow(mint);
        if (typeof mint !== "string") return PromiseCtor.reject(fail("invalid_argument", "Expected a mint address"));
        return wait(() => N.info(mint), null);
      },
      volumeSearch: async function* (params) {
        let p = { ...params };
        for (;;) {
          let page;
          if (waiting()) {
            const text = flatParams(p);
            page = await wait(() => N.volume(text), null);
          } else page = N.volume(flatParams(p));
          yield page;
          const next = page === null || typeof page !== "object" ? null : page.nextCursor;
          if (next === null || next === undefined) return;
          if (typeof next !== "string" || next === p.cursor)
            throw fail("history_unavailable", "Invalid next cursor");
          const w = page.window;
          if (w && typeof w === "object" && "since" in w) p = { ...p, since: w.since, until: w.until };
          p = { ...p, cursor: next };
        }
      },
      tokenSnapshots: (q) => {
        let text;
        try {
          text = snapshotsQuery(q);
        } catch (e) {
          return PromiseCtor.reject(e);
        }
        if (!waiting()) return PromiseCtor.resolve().then(() => N.snapshots(text));
        return wait(() => N.snapshots(text), null);
      },
      creatorHistory: (wallet, o) => {
        let text;
        try {
          text = creatorQuery(wallet, o);
        } catch (e) {
          return PromiseCtor.reject(e);
        }
        if (!waiting()) return PromiseCtor.resolve().then(() => N.snapshots(text));
        return wait(() => N.snapshots(text), null);
      },
      tokenTradesMany: tradesMany,
    });

  // `ctx.data.tokenTradesMany(q)` (both sides of the switch; defined last so
  // that the lines above keep their numbers in guest stacks): the mints joined by "\n" (as `columns`
  // by ","), their windows in a Float64Array; each field read once.
  const F64 = Float64Array;
  const manyQuery = (q) => {
    if (typeOf(q) !== "object")
      throw fail("invalid_argument", "Expected { tokens | tokenWindows, sinceMs, untilMs, ... }");
    const rawTokens = q.tokens;
    const rawWindows = q.tokenWindows;
    const sinceMs = q.sinceMs;
    const untilMs = q.untilMs; if (q.marketColumns !== undefined && q.marketColumns !== "all") throw fail("invalid_argument", "tokenTradesMany does not take marketColumns: read those tokens with tokenTrades");
    const perToken = rawWindows !== undefined && rawWindows !== null;
    if ((rawTokens !== undefined && rawTokens !== null) === perToken)
      throw fail("invalid_argument", "Give either tokens or tokenWindows");
    // The shared window may be left out with tokenWindows (each entry has its own).
    const o = checkWindow({
      sinceMs: perToken && sinceMs === undefined ? 0 : sinceMs,
      untilMs: perToken && untilMs === undefined ? 0 : untilMs,
      side: q.side,
      allowPartial: q.allowPartial,
      withSignatures: q.withSignatures,
      withMarket: q.withMarket,
      withEvents: q.withEvents,
      withOrder: q.withOrder,
      withTx: q.withTx,
      columns: q.columns,
    });
    const list = perToken ? rawWindows : rawTokens;
    if (!isArray(list))
      throw fail("invalid_argument", perToken ? "tokenWindows must be an array" : "tokens must be an array of mint addresses");
    const n = list.length;
    if (n < 1 || n > 5000) throw fail("invalid_argument", "tokenTradesMany reads 1 to 5000 tokens");
    const windows = new F64(2 * n);
    let mints = "";
    for (let i = 0; i < n; i++) {
      const e = list[i];
      let mint, since, until;
      if (perToken) {
        if (typeOf(e) !== "object")
          throw fail("invalid_argument", "Expected tokenWindows entries { mint, sinceMs?, untilMs? }");
        mint = e.mint;
        const s = e.sinceMs;
        const u = e.untilMs;
        since = s === undefined ? sinceMs : s;
        until = u === undefined ? untilMs : u;
        if (typeof since !== "number" || typeof until !== "number")
          throw fail("invalid_argument", "sinceMs and untilMs must be numbers (ms since epoch)");
      } else {
        mint = e;
        since = o.since;
        until = o.until;
      }
      if (typeof mint !== "string" || mint.includes("\n"))
        throw fail("invalid_argument", "Expected a mint address");
      windows[2 * i] = since;
      windows[2 * i + 1] = until;
      mints = i === 0 ? mint : mints + "\n" + mint;
    }
    return { mints, windows, o };
  };
  // Batches in increasing hour, then in the order of the tokens; each the
  // batch tokenTrades gives for its token and hour, with `token` (the mint)
  // and `tokenIndex`. The read opens at the first next(), closes at its end,
  // on an error or at return(). Not part of the batched reads: made at once.
  const tradesMany = (q) => {
    const { mints, windows, o } = manyQuery(q);
    return freeze({
      [asyncIterator]() {
        let handle = null;
        let done = false;
        const close = () => {
          done = true;
          if (handle !== null) N.readManyDrop(handle);
          handle = null;
        };
        return {
          async next() {
            if (done) return { done: true, value: undefined };
            let batch;
            try {
              if (handle === null)
                handle = N.readMany(mints, windows, o.side, o.allowPartial, o.withSignatures, o.withMarket, o.withEvents, o.withOrder, o.withTx, o.columns);
              // undefined: the reader gave its turn back; call again.
              do batch = N.readManyNext(handle);
              while (batch === undefined);
            } catch (e) {
              close();
              throw e;
            }
            if (batch === null) {
              close();
              return { done: true, value: undefined };
            }
            return { done: false, value: batch };
          },
          async return(value) {
            close();
            return { done: true, value };
          },
          [asyncIterator]() {
            return this;
          },
        };
      },
    });
  };
  return freeze({ start, describe });
});
