/**
 * `ctx.storage` for local runs: the host side of the `Storage*` operations
 * of the user storage (crates/funrun/src/storage.rs, docs/FUNCTIONS.md,
 * "Stockage"), in memory or in a folder. Same areas (`short`, `long`,
 * `durable`), keys, quota cost, lifetimes, chunking, `ifAbsent` / `ifMatch`
 * and error codes as the service; the guest side is the sandbox bootstrap's
 * own `ctx.storage`.
 */
import { createHash, randomBytes } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";

const MIB = 1024 * 1024;

/** Defaults of `storageLimits` in the user-storage branch. */
export const localStorageLimits = {
  maxObjectBytes: 64 * MIB,
  chunkBytes: 4 * MIB,
  maxKeyBytes: 512,
  maxMetadataEntries: 16,
  maxMetadataBytes: 4096,
  maxList: 1000,
  maxUploads: 4,
  /** Bytes read plus written by one execution (`io_limit`). */
  ioBytes: 1024 * MIB,
  /** Quota cost floor of one object (`StorageOptions::min_object_bytes`). */
  minObjectBytes: 4096,
  /** Objects per area (`AreaOptions::max_objects`). */
  maxObjects: 100_000,
} as const;

export interface AreaConfig {
  readonly quotaBytes: number;
  /** `null`: objects never expire (`durable`). */
  readonly ttlMs: number | null;
}
/** The service's defaults; add an area here to test another one. */
export const defaultAreas: Readonly<Record<string, AreaConfig>> = {
  short: { quotaBytes: 1024 * MIB, ttlMs: 24 * 3_600_000 },
  long: { quotaBytes: 500 * MIB, ttlMs: 7 * 24 * 3_600_000 },
  durable: { quotaBytes: 50 * MIB, ttlMs: null },
};

/** Quota cost of an object, as `storage::charge` (empty objects are not free). */
const cost = (o: {
  key: string;
  size: number;
  metadata: Record<string, string>;
}) => {
  let overhead = Buffer.byteLength(o.key);
  for (const [k, v] of Object.entries(o.metadata))
    overhead += k.length + v.length;
  return Math.max(o.size, localStorageLimits.minObjectBytes) + overhead;
};

/** `ifMatch`: the object must exist and, unless `"*"`, still have that etag. */
const checkMatch = (
  ifMatch: string | null,
  current: { etag: string } | undefined,
  key: string,
) => {
  if (ifMatch === null) return;
  if (!current || (ifMatch !== "*" && ifMatch !== current.etag))
    throw err("precondition_failed", `${key} changed or does not exist`);
};

export class StorageOpError extends Error {
  constructor(
    readonly kind: "program" | "limit" | "infrastructure",
    readonly code: string,
    message: string,
  ) {
    super(message);
  }
}
const err = (
  code: string,
  message: string,
  kind: "program" | "limit" | "infrastructure" = "program",
) => new StorageOpError(kind, code, message);

interface Stored {
  key: string;
  size: number;
  contentType: string;
  metadata: Record<string, string>;
  writtenAt: number;
  etag: string;
}

interface Upload {
  area: string;
  key: string;
  contentType: string;
  metadata: Record<string, string>;
  ifAbsent: boolean;
  ifMatch: string | null;
  chunks: Uint8Array[];
  size: number;
  owner: string;
}

const BLOCKED_TYPES =
  /^(text\/html|application\/xhtml\+xml|text\/javascript|application\/javascript|application\/ecmascript|application\/x-sh|application\/x-msdownload|application\/x-executable|application\/x-mach-binary|application\/x-elf|image\/svg\+xml)$/;
const BLOCKED_PREFIXES = [
  [0x4d, 0x5a], // MZ (Windows executables)
  [0x7f, 0x45, 0x4c, 0x46], // ELF
  [0xcf, 0xfa, 0xed, 0xfe], // Mach-O
  [0x23, 0x21], // #!
];
const startsWithMarkup = (bytes: Uint8Array) => {
  const head = Buffer.from(bytes.subarray(0, 64))
    .toString("latin1")
    .trimStart()
    .toLowerCase();
  return /^<(!doctype html|html|script|svg)/.test(head);
};

/**
 * The storage areas of one local account. `dir` keeps them between runs
 * (`<dir>/<area>/index.json` and one file per object); without it they live
 * in memory.
 */
export class LocalStorage {
  readonly #objects = new Map<string, Map<string, Stored>>();
  readonly #bodies = new Map<string, Uint8Array>();
  readonly #uploads = new Map<string, Upload>();
  constructor(
    readonly dir?: string,
    readonly areas: Readonly<Record<string, AreaConfig>> = defaultAreas,
    readonly now: () => number = Date.now,
    /**
     * A replay's space: every area counts in one quota (the account's
     * `short`), together with `outside()` bytes the account already uses.
     */
    readonly shared?: { quotaBytes: number; outside: () => number },
  ) {
    for (const area of Object.keys(areas)) {
      const index = new Map<string, Stored>();
      this.#objects.set(area, index);
      if (!dir) continue;
      const folder = join(dir, area);
      // Writes interrupted by a crash leave `*.tmp`: never read, removed.
      if (existsSync(folder))
        for (const name of readdirSync(folder))
          if (name.endsWith(".tmp"))
            rmSync(join(folder, name), { force: true });
      const file = join(folder, "index.json");
      if (!existsSync(file)) continue;
      let objects: Stored[];
      try {
        objects = JSON.parse(readFileSync(file, "utf8")) as Stored[];
      } catch (e) {
        throw new Error(
          `${file} is corrupt (${(e as Error).message}): delete the storage folder to start empty`,
        );
      }
      for (const o of objects) index.set(o.key, o);
      // Contents a crash left behind (written, index not saved yet, or
      // replaced and not deleted yet): never named by the index, removed.
      const named = new Set(objects.map((o) => this.#fileName(o)));
      for (const name of readdirSync(folder))
        if (
          name !== "index.json" &&
          !named.has(name) &&
          !this.#legacy(name, index)
        )
          rmSync(join(folder, name), { force: true });
    }
  }

  /**
   * The content file of an object: its key's hash and its etag, so a write
   * never touches the file the index names until the new index is saved
   * (`<hash>.<etag>`; folders of older versions have `<hash>` alone).
   */
  #fileName = (o: Stored) =>
    `${createHash("sha256").update(o.key).digest("hex")}.${o.etag}`;
  #legacy(name: string, index: Map<string, Stored>) {
    return (
      /^[0-9a-f]{64}$/.test(name) &&
      [...index.values()].some((o) => this.#fileName(o).startsWith(`${name}.`))
    );
  }

  #area(area: unknown): Map<string, Stored> {
    const index =
      typeof area === "string" ? this.#objects.get(area) : undefined;
    if (!index)
      throw err("invalid_request", `Unknown storage area ${String(area)}`);
    this.#expire(area as string, index);
    return index;
  }
  #expire(area: string, index: Map<string, Stored>) {
    const ttl = this.areas[area]!.ttlMs;
    if (ttl === null) return;
    for (const [key, o] of index)
      if (this.now() >= o.writtenAt + ttl) this.#remove(area, index, key);
  }
  #bodyKey = (area: string, o: Stored) => `${area}/${this.#fileName(o)}`;
  #body(area: string, o: Stored): Uint8Array {
    const k = this.#bodyKey(area, o);
    let body = this.#bodies.get(k);
    if (!body && this.dir) {
      const legacy = join(
        this.dir,
        area,
        createHash("sha256").update(o.key).digest("hex"),
      );
      try {
        const file = join(this.dir, k);
        body = new Uint8Array(
          readFileSync(existsSync(file) || !existsSync(legacy) ? file : legacy),
        );
      } catch (e) {
        throw err(
          "unavailable",
          `The body of ${o.key} is missing from the storage folder (${(e as NodeJS.ErrnoException).code ?? "unreadable"})`,
          "infrastructure",
        );
      }
      this.#bodies.set(k, body);
    }
    if (!body) throw err("unavailable", "Object body lost", "infrastructure");
    return body;
  }
  /** Drops an object's content, once the index no longer names it. */
  #drop(area: string, o: Stored) {
    const k = this.#bodyKey(area, o);
    this.#bodies.delete(k);
    if (!this.dir) return;
    rmSync(join(this.dir, k), { force: true });
    rmSync(
      join(this.dir, area, createHash("sha256").update(o.key).digest("hex")),
      {
        force: true,
      },
    );
  }
  #remove(area: string, index: Map<string, Stored>, key: string) {
    const o = index.get(key);
    index.delete(key);
    this.#save(area, index);
    if (o) this.#drop(area, o);
  }
  #save(area: string, index: Map<string, Stored>) {
    if (!this.dir) return;
    mkdirSync(join(this.dir, area), { recursive: true });
    const file = join(this.dir, area, "index.json");
    writeFileSync(`${file}.tmp`, JSON.stringify([...index.values()]));
    renameSync(`${file}.tmp`, file);
  }

  #expiresAt(area: string, o: Stored): number | null {
    const ttl = this.areas[area]!.ttlMs;
    return ttl === null ? null : o.writtenAt + ttl;
  }

  #head(area: string, o: Stored) {
    return {
      key: o.key,
      size: o.size,
      contentType: o.contentType,
      metadata: o.metadata,
      lastModified: new Date(o.writtenAt).toISOString(),
      writtenAt: o.writtenAt,
      expiresAt: this.#expiresAt(area, o),
      etag: o.etag,
    };
  }

  #key(key: unknown): string {
    if (typeof key !== "string")
      throw err("invalid_request", "A storage key is a string");
    const bytes = Buffer.byteLength(key);
    if (bytes < 1 || bytes > localStorageLimits.maxKeyBytes)
      throw err("invalid_request", "A key holds 1 to 512 bytes of UTF-8");
    // eslint-disable-next-line no-control-regex
    if (/[\u0000-\u001f\u007f]/.test(key))
      throw err("invalid_request", "A key has no control character");
    return key;
  }

  #options(o: unknown, bytes: Uint8Array) {
    const options = (o ?? {}) as {
      contentType?: unknown;
      metadata?: unknown;
      ifAbsent?: unknown;
      ifMatch?: unknown;
    };
    if (options.ifMatch !== undefined && options.ifMatch !== null)
      if (typeof options.ifMatch !== "string")
        throw err("invalid_request", "ifMatch must be an etag string");
    let type =
      typeof options.contentType === "string" && options.contentType
        ? options.contentType
        : "application/octet-stream";
    type = type.split(";")[0]!.trim().toLowerCase();
    if (!/^[a-z0-9!#$&^_.+-]+\/[a-z0-9!#$&^_.+-]+$/.test(type))
      throw err("invalid_request", "contentType is type/subtype");
    if (
      BLOCKED_TYPES.test(type) ||
      BLOCKED_PREFIXES.some((p) => p.every((b, i) => bytes[i] === b)) ||
      startsWithMarkup(bytes)
    )
      throw err("blocked_type", "Executables, HTML and scripts are refused");
    const metadata = (options.metadata ?? {}) as Record<string, string>;
    const names = Object.keys(metadata);
    if (names.length > localStorageLimits.maxMetadataEntries)
      throw err("invalid_request", "At most 16 metadata entries");
    let total = 0;
    for (const name of names) {
      const value = metadata[name]!;
      if (
        !/^[a-z0-9-]{1,64}$/.test(name) ||
        !/^[\x20-\x7e]{0,1024}$/.test(value)
      )
        throw err("invalid_request", `Invalid metadata ${name}`);
      total += name.length + value.length;
    }
    if (total > localStorageLimits.maxMetadataBytes)
      throw err("invalid_request", "Metadata over 4 KiB");
    return {
      contentType: type,
      metadata: { ...metadata },
      ifAbsent: !!options.ifAbsent,
      ifMatch: typeof options.ifMatch === "string" ? options.ifMatch : null,
    };
  }

  #used(area: string, index: Map<string, Stored>) {
    let committed = 0;
    for (const o of index.values()) committed += cost(o);
    let reserved = 0;
    for (const u of this.#uploads.values())
      if (u.area === area) reserved += u.size;
    return { committed, reserved };
  }

  /** Committed and reserved bytes of an area (what its quota counts). */
  usedBytes(area: string): number {
    const index = this.#objects.get(area);
    if (!index) return 0;
    const { committed, reserved } = this.#used(area, index);
    return committed + reserved;
  }

  /**
   * The quota a write to `area` counts against and what is used of it: the
   * area's own, or the shared one of a replay's space (every area).
   */
  #quota(area: string, index: Map<string, Stored>) {
    if (!this.shared) {
      const { committed, reserved } = this.#used(area, index);
      return {
        quota: this.areas[area]!.quotaBytes,
        used: committed + reserved,
      };
    }
    let used = this.shared.outside();
    for (const name of this.#objects.keys()) used += this.usedBytes(name);
    return { quota: this.shared.quotaBytes, used };
  }

  /**
   * Copies the live objects of `from` in `source` (a replay's space), or
   * only `keys` (absent ones skipped), to area `to` here, within its quota:
   * refused as a whole (`quota_exceeded`, nothing copied) when they do not fit.
   */
  copyFrom(
    source: LocalStorage,
    from: string,
    to: string,
    keys?: readonly string[],
  ): { objects: number; bytes: number } {
    const src = source.#area(from);
    const index = this.#area(to);
    const selected = (keys ?? [...src.keys()].sort())
      .map((k) => src.get(k))
      .filter((o): o is Stored => o !== undefined);
    let needed = 0;
    let credit = 0;
    let fresh = 0;
    for (const o of selected) {
      needed += cost(o);
      const old = index.get(o.key);
      if (old) credit += cost(old);
      else fresh++;
    }
    const { quota, used } = this.#quota(to, index);
    if (used - credit + needed > quota)
      throw err("quota_exceeded", `The ${to} area is full`, "limit");
    if (index.size + fresh > localStorageLimits.maxObjects)
      throw err(
        "quota_exceeded",
        `The ${to} area holds too many objects`,
        "limit",
      );
    let bytes = 0;
    for (const o of selected) {
      const body = source.#body(from, o);
      this.#write(to, o.key, body, {
        contentType: o.contentType,
        metadata: o.metadata,
        ifAbsent: false,
        ifMatch: null,
      });
      bytes += o.size;
    }
    return { objects: selected.length, bytes };
  }

  #write(
    area: string,
    key: string,
    body: Uint8Array,
    o: {
      contentType: string;
      metadata: Record<string, string>;
      ifAbsent: boolean;
      ifMatch: string | null;
    },
    pending = 0,
  ) {
    const index = this.#area(area);
    if (body.length > localStorageLimits.maxObjectBytes)
      throw err("too_large", "An object holds at most 64 MiB", "limit");
    const previous = index.get(key);
    if (previous && o.ifAbsent) throw err("already_exists", `${key} exists`);
    checkMatch(o.ifMatch, previous, key);
    if (!previous && index.size >= localStorageLimits.maxObjects)
      throw err(
        "quota_exceeded",
        `The ${area} area holds too many objects`,
        "limit",
      );
    const quota = this.#quota(area, index);
    const used = quota.used - pending - (previous ? cost(previous) : 0);
    const needed = cost({ key, size: body.length, metadata: o.metadata });
    if (used + needed > quota.quota)
      throw err("quota_exceeded", `The ${area} area is full`, "limit");
    const stored: Stored = {
      key,
      size: body.length,
      contentType: o.contentType,
      metadata: o.metadata,
      writtenAt: this.now(),
      etag: randomBytes(8).toString("hex"),
    };
    // The new content under its own name first, then the index that names
    // it, then the old content: a crash at any point leaves the old object
    // or the new one, whole.
    const k = this.#bodyKey(area, stored);
    this.#bodies.set(k, body);
    if (this.dir) {
      mkdirSync(join(this.dir, area), { recursive: true });
      writeFileSync(`${join(this.dir, k)}.tmp`, body);
      renameSync(`${join(this.dir, k)}.tmp`, join(this.dir, k));
    }
    index.set(key, stored);
    this.#save(area, index);
    if (previous) this.#drop(area, previous);
    return this.#head(area, stored);
  }

  /** Uploads of an execution that did not commit are dropped when it ends. */
  endExecution(owner: string) {
    for (const [id, u] of this.#uploads)
      if (u.owner === owner) this.#uploads.delete(id);
  }

  /**
   * One `Storage*` host operation of execution `owner`. `io` counts the bytes
   * moved by the execution (`io_limit`).
   */
  op(
    name: string,
    a: Record<string, unknown>,
    owner: string,
    io: { bytes: number },
  ): unknown {
    const charge = (n: number) => {
      io.bytes += n;
      if (io.bytes > localStorageLimits.ioBytes)
        throw err(
          "io_limit",
          "Over 1 GiB of storage read and written",
          "limit",
        );
    };
    const decode = (data: unknown) => {
      if (typeof data !== "string")
        throw err("invalid_request", "data is base64");
      const bytes = new Uint8Array(Buffer.from(data, "base64"));
      if (bytes.length > localStorageLimits.chunkBytes)
        throw err("invalid_request", "A chunk holds at most 4 MiB");
      return bytes;
    };
    switch (name) {
      case "StorageGet": {
        const area = a.area as string;
        const index = this.#area(area);
        const o = index.get(this.#key(a.key));
        if (!o) return null;
        const offset = Number(a.offset ?? 0);
        const length = Math.min(
          Number(a.length ?? localStorageLimits.chunkBytes),
          localStorageLimits.chunkBytes,
        );
        if (!Number.isSafeInteger(offset) || offset < 0 || !(length >= 0))
          throw err("invalid_request", "Invalid range");
        const body = this.#body(area, o);
        const start = Math.min(offset, body.length);
        const chunk = body.subarray(
          start,
          Math.min(body.length, start + length),
        );
        charge(chunk.length);
        return {
          ...this.#head(area, o),
          offset: start,
          data: Buffer.from(chunk).toString("base64"),
        };
      }
      case "StorageHead": {
        const area = a.area as string;
        const o = this.#area(area).get(this.#key(a.key));
        return o ? this.#head(area, o) : null;
      }
      case "StoragePut": {
        const area = a.area as string;
        const key = this.#key(a.key);
        const body = decode(a.data);
        charge(body.length);
        return this.#write(area, key, body, this.#options(a.options, body));
      }
      case "StorageUploadStart": {
        const area = a.area as string;
        this.#area(area);
        const key = this.#key(a.key);
        let open = 0;
        for (const u of this.#uploads.values()) if (u.owner === owner) open++;
        if (open >= localStorageLimits.maxUploads)
          throw err("upload_limit", "At most 4 writer() open", "limit");
        const o = this.#options(a.options, new Uint8Array(0));
        const id = randomBytes(8).toString("hex");
        this.#uploads.set(id, { area, key, ...o, chunks: [], size: 0, owner });
        return id;
      }
      case "StorageUploadChunk": {
        const body = decode(a.data);
        const id = a.upload as string;
        const u = this.#uploads.get(id);
        if (!u) throw err("invalid_request", "Unknown upload");
        // As the service: a refused chunk ends the upload (nothing is kept).
        this.#uploads.delete(id);
        charge(body.length);
        if (u.size + body.length > localStorageLimits.maxObjectBytes)
          throw err("too_large", "An object holds at most 64 MiB", "limit");
        const index = this.#area(u.area);
        const quota = this.#quota(u.area, index);
        const previous = index.get(u.key)?.size ?? 0;
        if (quota.used - previous + body.length > quota.quota)
          throw err("quota_exceeded", `The ${u.area} area is full`, "limit");
        u.chunks.push(body);
        u.size += body.length;
        this.#uploads.set(id, u);
        return null;
      }
      case "StorageUploadCommit": {
        const id = a.upload as string;
        const u = this.#uploads.get(id);
        if (!u) throw err("invalid_request", "Unknown upload");
        const joined = Buffer.concat(u.chunks);
        const body = new Uint8Array(
          joined.buffer,
          joined.byteOffset,
          joined.length,
        );
        // Sniffed on the whole object, now that it is known.
        this.#options({ contentType: u.contentType }, body);
        const head = this.#write(u.area, u.key, body, u, u.size);
        this.#uploads.delete(id);
        return head;
      }
      case "StorageUploadAbort":
        this.#uploads.delete(a.upload as string);
        return null;
      case "StorageDelete": {
        const area = a.area as string;
        const index = this.#area(area);
        const key = this.#key(a.key);
        const ifMatch = a.if_match ?? null;
        if (ifMatch !== null && typeof ifMatch !== "string")
          throw err("invalid_request", "ifMatch must be an etag string");
        checkMatch(ifMatch, index.get(key), key);
        if (index.has(key)) this.#remove(area, index, key);
        return null;
      }
      case "StorageList": {
        const area = a.area as string;
        const index = this.#area(area);
        const prefix = typeof a.prefix === "string" ? a.prefix : "";
        const after = typeof a.after === "string" ? a.after : null;
        const max = Math.min(
          Number(a.max_objects ?? localStorageLimits.maxList),
          localStorageLimits.maxList,
        );
        const keys = [...index.keys()]
          .filter(
            (k) =>
              k.startsWith(prefix) &&
              (after === null ||
                Buffer.compare(Buffer.from(k), Buffer.from(after)) > 0),
          )
          .sort((x, y) => Buffer.compare(Buffer.from(x), Buffer.from(y)));
        const page = keys.slice(0, max);
        return {
          objects: page.map((k) => {
            const o = index.get(k)!;
            const h = this.#head(area, o);
            return {
              key: h.key,
              size: h.size,
              contentType: h.contentType,
              lastModified: h.lastModified,
              expiresAt: h.expiresAt,
            };
          }),
          cursor: keys.length > max ? (page[page.length - 1] ?? null) : null,
        };
      }
      case "StorageUsage": {
        const area = a.area as string;
        const index = this.#area(area);
        const { committed, reserved } = this.#used(area, index);
        return {
          area,
          initialized: true,
          usedBytes: committed + reserved,
          reservedBytes: reserved,
          uncertainBytes: 0,
          committedBytes: committed,
          deletingBytes: 0,
          objects: index.size,
          reservations: [...this.#uploads.values()]
            .filter((u) => u.area === area)
            .map((u) => ({
              key: u.key,
              size: u.size,
              state: "writing",
              updatedAt: new Date(this.now()).toISOString(),
            })),
          // A replay's space counts in the account's short quota.
          quotaBytes: this.shared?.quotaBytes ?? this.areas[area]!.quotaBytes,
          ttlMs: this.areas[area]!.ttlMs,
          maxObjectBytes: localStorageLimits.maxObjectBytes,
        };
      }
      default:
        throw err("invalid_request", `Unknown storage operation ${name}`);
    }
  }
}
