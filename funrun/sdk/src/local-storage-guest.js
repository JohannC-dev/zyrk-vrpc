// The guest side of `ctx.storage`, copied from the user-storage branch
// (feat/funrun-user-storage, crates/funrun-sandbox/src/bootstrap.js, the
// "User storage" block). `zyrk dev` / `runLocal` use it only while the
// sandbox bootstrap of this build has no `ctx.storage`: once both branches
// are merged, the bootstrap brings it and this file can be deleted (see
// local.ts, `withStorage`). It speaks the same host operations
// (`StorageGet`, `StoragePut`, ...), answered by local-storage.ts.
(function (N) {
  "use strict";
  const freeze = Object.freeze;
  const stringify = JSON.stringify.bind(JSON);
  const parse = JSON.parse.bind(JSON);
  const StringCtor = String;
  const fail = N.fail;
  const typeOf = (v) => (v === null ? "null" : typeof v);
  const call = (op) => {
    let text;
    try {
      text = stringify(op);
    } catch (e) {
      return Promise.reject(
        fail("invalid_argument", "Not JSON: " + StringCtor(e && e.message)),
      );
    }
    return N.op(text, true);
  };

  // User storage, shaped like Lakebed's StorageProvider: put(key, body,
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
    if (ArrayBuffer.isView(value))
      return new U8(value.buffer, value.byteOffset, value.byteLength);
    throw bad("Expected a Uint8Array, an ArrayBuffer, a view or a string");
  };
  const keyOf = (key) => {
    if (typeof key !== "string") throw bad("A storage key is a string");
    return key;
  };
  // Each field is read once (see checkWindow).
  const putOptions = (o, body) => {
    if (o !== undefined && o !== null && typeOf(o) !== "object")
      throw bad("Options must be an object");
    const rawType = o ? o.contentType : undefined;
    const rawMeta = o ? o.metadata : undefined;
    const ifAbsent = !!(o && o.ifAbsent);
    if (rawType !== undefined && typeof rawType !== "string")
      throw bad("contentType must be a string");
    const metadata = {};
    if (rawMeta !== undefined && rawMeta !== null) {
      if (typeOf(rawMeta) !== "object")
        throw bad("metadata must be an object of strings");
      for (const name of Object.keys(rawMeta)) {
        const value = rawMeta[name];
        if (typeof value !== "string")
          throw bad("metadata values must be strings");
        metadata[name] = value;
      }
    }
    const contentType =
      rawType !== undefined
        ? rawType
        : typeof body === "string"
          ? "text/plain; charset=utf-8"
          : null;
    return { contentType, metadata, ifAbsent };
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
    freeze({
      key: r.key,
      size: r.size,
      contentType: r.contentType,
      lastModified: r.lastModified,
      expiresAt: r.expiresAt,
    });
  const storageArea = (area) => {
    // `length` bytes from `offset` into one buffer of the final size: every
    // chunk is decoded straight into it.
    const read = async (key, offset, length) => {
      const first = await call({
        StorageGet: {
          area,
          key,
          offset,
          length: length > CHUNK ? CHUNK : length,
        },
      });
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
          StorageGet: {
            area,
            key,
            offset: first.offset + at,
            length: Math.min(CHUNK, total - at),
          },
        });
        if (r === null || r.etag !== first.etag)
          throw fail(
            "value_changed",
            "The object changed while it was read: read it again",
          );
      }
      return { first, body: at === total ? out : out.subarray(0, at) };
    };
    const get = async (key, range) => {
      keyOf(key);
      const offset = range && range.offset !== undefined ? range.offset : 0;
      const length =
        range && range.length !== undefined
          ? range.length
          : Number.MAX_SAFE_INTEGER;
      if (
        !Number.isSafeInteger(offset) ||
        offset < 0 ||
        !Number.isSafeInteger(length) ||
        length < 0
      )
        throw bad("offset and length must be non-negative integers");
      const r = await read(key, offset, length);
      if (r === null) return null;
      return freeze({ ...head(r.first), body: r.body });
    };
    const openWriter = async (key, o) => {
      const upload = await call({
        StorageUploadStart: { area, key, options: o },
      });
      let done = false;
      const check = () => {
        if (done) throw bad("This storage writer is closed");
      };
      return freeze({
        write: async (value) => {
          check();
          const bytes = bytesOf(value);
          for (let at = 0; at < bytes.length; at += CHUNK) {
            await call({
              StorageUploadChunk: {
                upload,
                data: N.b64encode(bytes.subarray(at, at + CHUNK)),
              },
            });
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
        return head(
          await call({
            StoragePut: { area, key, data: N.b64encode(bytes), options: o },
          }),
        );
      const w = await openWriter(key, o);
      try {
        await w.write(bytes);
      } catch (e) {
        await w.abort().catch(() => {});
        throw e;
      }
      return w.close();
    };
    const writer = async (key, options) =>
      openWriter(keyOf(key), putOptions(options, undefined));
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
      delete: async (key) => {
        await call({ StorageDelete: { area, key: keyOf(key) } });
      },
      list: async (prefix, o) => {
        const p = prefix === undefined || prefix === null ? "" : prefix;
        if (typeof p !== "string") throw bad("prefix must be a string");
        const max = o && o.maxObjects !== undefined ? o.maxObjects : null;
        const after =
          o && o.after !== undefined && o.after !== null
            ? keyOf(o.after)
            : null;
        if (max !== null && (!Number.isSafeInteger(max) || max < 1))
          throw bad("maxObjects must be a positive integer");
        const r = await call({
          StorageList: { area, prefix: p, after, max_objects: max },
        });
        return freeze(r.objects.map(summary));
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
        return put(key, text, {
          ...(options || {}),
          contentType: "application/json",
        });
      },
      writer,
    });
  };
  const storage = freeze({
    short: storageArea("short"),
    long: storageArea("long"),
  });

  return storage;
});
