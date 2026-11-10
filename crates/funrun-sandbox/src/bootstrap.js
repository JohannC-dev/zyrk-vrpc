// Guest bootstrap of funrun v2 (SDK 0.2). Runs first in every fresh context,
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
    if (typeof since !== "number" || typeof until !== "number")
      throw fail("invalid_argument", "sinceMs and untilMs must be numbers (ms since epoch)");
    const side = rawSide === undefined ? "any" : rawSide;
    if (side !== "any" && side !== "buy" && side !== "sell")
      throw fail("invalid_argument", 'side must be "buy" or "sell"');
    return { since, until, side, allowPartial, withSignatures, withMarket, withEvents, withOrder };
  };
  const trades = (kind) => (key, w) => {
    if (typeof key !== "string") throw fail("invalid_argument", "Expected an address string");
    const { since, until, side, allowPartial, withSignatures, withMarket, withEvents, withOrder } = checkWindow(w);
    return freeze({
      [asyncIterator]() {
        let after = null;
        let done = false;
        return {
          async next() {
            if (done) return { done: true, value: undefined };
            const batch = N.read(kind, key, since, until, side, allowPartial, withSignatures, after, withMarket, withEvents, withOrder);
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
      data: freeze({
        walletTrades: trades("wallet"),
        tokenTrades: trades("token"),
        tokenTotals: async (mint, o) => {
          if (typeof mint !== "string") throw fail("invalid_argument", "Expected a mint address");
          const rawQuote = o ? o.quote : undefined;
          const quote = rawQuote !== undefined ? StringCtor(rawQuote) : null;
          return N.totals(mint, quote);
        },
        volumeSearch,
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
      subscriptions: freeze({
        set: (name, subscription) => call({ Subscribe: { name, subscription } }),
        remove: (name) => call({ Unsubscribe: { name } }),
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

  return freeze({ start, describe });
});
