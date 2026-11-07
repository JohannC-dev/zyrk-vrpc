import { Context, Effect, Exit, Layer, Option, Schema } from "effect";
import {
  DataQuery,
  type Decodable,
  Json,
  NonNegativeInt,
  decodeWith,
} from "@johannc-dev/zyrk/contracts";
import { ExecutionFailure, fault, limits } from "./protocol.js";

const PositiveInt = Schema.Number.check(
  Schema.isInt(),
  Schema.isGreaterThan(0),
);
const Digits = Schema.String.check(Schema.isPattern(/^[0-9]+$/));
/** Keeps unknown keys, like zod `.passthrough()`. */
const Rest = [Schema.Record(Schema.String, Json)] as const;

export const MarketEvent = Schema.StructWithRest(
  Schema.Struct({
    publishSeq: NonNegativeInt,
    mint: Schema.String,
    trader: Schema.NullOr(Schema.String),
    quote: Schema.StructWithRest(
      Schema.Struct({ mint: Schema.String, raw: Digits }),
      Rest,
    ),
    cumulativeQuoteRawAfter: Schema.NullOr(Digits),
    signalEligible: Schema.Boolean,
    sinceCreationComplete: Schema.Boolean,
  }),
  Rest,
);
export type MarketEvent = typeof MarketEvent.Type;
export const EventPage = Schema.Struct({
  headSeq: NonNegativeInt,
  oldestSeq: NonNegativeInt,
  items: Schema.Array(MarketEvent),
});
export type EventPage = typeof EventPage.Type;
/** Rust rule shape for `/internal/v1/price-signals/leases`; Rust omits `mint` on global rules. */
export const PriceRule = Schema.Struct({
  scope: Schema.Literals(["global", "token"]),
  mint: Schema.optionalKey(Schema.String),
  mode: Schema.Literals(["rise", "fall", "both"]),
  factor: Schema.Number.check(Schema.isInt()),
  durationMs: Schema.Number.check(Schema.isInt()),
});
export type PriceRule = typeof PriceRule.Type;
const PriceStatus = Schema.StructWithRest(
  Schema.Struct({ ruleId: Schema.String, state: Schema.String }),
  Rest,
);
export const PriceBinding = Schema.StructWithRest(
  Schema.Struct({
    ruleId: Schema.String,
    instance: Schema.String,
    afterSeq: NonNegativeInt,
    status: PriceStatus,
  }),
  Rest,
);
export type PriceBinding = typeof PriceBinding.Type;
export type LeaseResult =
  | { id: string; binding: PriceBinding }
  | { id: string; error: string };
const LeaseResults = Schema.Struct({
  results: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      status: Schema.Number.check(Schema.isInt()),
      body: Schema.Unknown,
    }),
  ),
});
const decodeBinding = Schema.decodeUnknownOption(PriceBinding);
const decodeLeaseError = Schema.decodeUnknownOption(
  Schema.Struct({ error: Schema.String }),
);
const PriceItem = Schema.Union([
  Schema.StructWithRest(
    Schema.Struct({
      type: Schema.Literal("signal"),
      publishSeq: PositiveInt,
      rule: PriceRule,
      invalidated: Schema.optionalKey(Schema.Boolean),
    }),
    Rest,
  ),
  Schema.Struct({
    type: Schema.Literal("coverage_gap"),
    publishSeq: PositiveInt,
    mint: Schema.String,
    coverageSinceMs: Schema.Number,
    reason: Schema.String,
  }),
]);
export const PricePage = Schema.Struct({
  instance: Schema.String,
  headSeq: NonNegativeInt,
  oldestSeq: NonNegativeInt,
  items: Schema.Array(PriceItem),
  rules: Schema.Array(PriceStatus),
});
export type PricePage = typeof PricePage.Type;

/**
 * The Rust history API and the gateway account registry. Every failure is an
 * {@link ExecutionFailure} with a stable code; interrupting a call aborts its
 * HTTP request.
 */
export interface Upstream {
  allowed(account: string): Effect.Effect<boolean, ExecutionFailure>;
  query(query: DataQuery): Effect.Effect<Json, ExecutionFailure>;
  events(
    after: number,
    limit: number,
  ): Effect.Effect<EventPage, ExecutionFailure>;
  /** Renews up to 256 leases; each result carries its own status. */
  renewPriceLeases(
    leases: { id: string; rule: PriceRule }[],
  ): Effect.Effect<LeaseResult[], ExecutionFailure>;
  releasePriceLeases(ids: string[]): Effect.Effect<void, ExecutionFailure>;
  priceEvents(
    after: number,
    limit: number,
  ): Effect.Effect<PricePage, ExecutionFailure>;
}

/**
 * A per-round snapshot of account verdicts (e.g. of {@link Upstream.allowed}):
 * each account is checked once and its outcome, failure included, is kept.
 * The lookup itself never fails, so each call site states what a failed check
 * means. Create one per round.
 */
export function perAccount<A, E>(
  check: (account: string) => Effect.Effect<A, E>,
): (account: string) => Effect.Effect<Exit.Exit<A, E>> {
  const seen = new Map<string, Exit.Exit<A, E>>();
  return (account) =>
    Effect.suspend(() => {
      const cached = seen.get(account);
      if (cached) return Effect.succeed(cached);
      return check(account).pipe(
        Effect.exit,
        Effect.tap((exit) =>
          Effect.sync(() => {
            seen.set(account, exit);
          }),
        ),
      );
    });
}
export class UpstreamService extends Context.Service<
  UpstreamService,
  Upstream
>()("functions-runtime/Upstream") {
  static readonly layer = (config: UpstreamConfig) =>
    Layer.succeed(UpstreamService, upstream(config));
}

/** An upstream answered with a body this runtime does not understand. */
const response = <S extends Decodable>(schema: S, what: string) => {
  const parse = decodeWith(schema, undefined, (message) =>
    fault("infrastructure", "invalid_upstream_response", `${what}: ${message}`),
  );
  return (value: unknown): Effect.Effect<S["Type"], ExecutionFailure> =>
    Effect.suspend(() => Effect.fromResult(parse(value)));
};

const send = (
  url: URL,
  init: { method: string; headers: Record<string, string>; body?: string },
): Effect.Effect<{ status: number; body: Json }, ExecutionFailure> =>
  Effect.tryPromise({
    try: async (signal) => {
      const reply = await fetch(url, { ...init, redirect: "error", signal });
      const reader = reply.body?.getReader();
      if (!reader) throw fault("infrastructure", "empty_upstream_response");
      const parts: Uint8Array[] = [];
      let size = 0;
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        size += value.byteLength;
        if (size > limits.maxPageBytes) {
          await reader.cancel();
          throw fault("limit", "upstream_page_too_large");
        }
        parts.push(value);
      }
      return {
        status: reply.status,
        body: Schema.decodeUnknownSync(Json)(
          JSON.parse(Buffer.concat(parts).toString("utf8")),
        ),
      };
    },
    catch: (error) =>
      error instanceof ExecutionFailure
        ? error
        : fault("infrastructure", "upstream_unavailable"),
  }).pipe(
    Effect.timeoutOrElse({
      duration: "15 seconds",
      orElse: () =>
        Effect.fail(fault("infrastructure", "upstream_unavailable")),
    }),
  );
const get = (url: URL, token: string) =>
  send(url, {
    method: "GET",
    headers: { authorization: `Bearer ${token}`, "x-functions-query": "1" },
  });
const post = (url: URL, token: string, body: Json) =>
  send(url, {
    method: "POST",
    // Lease mutations are supervisor-owned: Rust refuses them under the read-only `x-functions-query` contract.
    headers: {
      authorization: `Bearer ${token}`,
      "content-type": "application/json",
    },
    body: JSON.stringify(body),
  });

const decodeQuery = Schema.decodeUnknownSync(DataQuery);
const decodeEventPage = response(EventPage, "events");
const decodePricePage = response(PricePage, "price events");
const decodeLeaseResults = response(LeaseResults, "price leases");
const decodeAccount = response(
  Schema.Struct({ enabled: Schema.Boolean }),
  "account",
);

export interface UpstreamConfig {
  rustUrl: string;
  rustToken: string;
  gatewayUrl: string;
  serviceToken: string;
}
/**
 * One oversized read, not a cumulative budget: replied to the SDK call so the
 * guest may catch it (the worker keeps the code if it does not).
 */
export const historyWorkLimit = () =>
  fault(
    "program",
    "history_work_limit",
    "The query exceeded its time or block limit; use a smaller time window",
  );
export function upstream(config: UpstreamConfig): Upstream {
  const read = Effect.fnUntraced(function* (
    path: string,
    params: Record<string, string | number | boolean | undefined>,
  ) {
    const url = new URL(path, config.rustUrl);
    for (const [key, value] of Object.entries(params))
      if (value !== undefined) url.searchParams.set(key, String(value));
    const reply = yield* get(url, config.rustToken);
    if (reply.status >= 500)
      return yield* fault("infrastructure", "history_unavailable");
    if (reply.status === 429) return yield* historyWorkLimit();
    if (reply.status !== 200)
      return yield* fault(
        "program",
        "history_request_failed",
        JSON.stringify(reply.body),
      );
    return reply.body;
  });
  const mutate = Effect.fnUntraced(function* (path: string, body: Json) {
    const reply = yield* post(
      new URL(path, config.rustUrl),
      config.rustToken,
      body,
    );
    if (reply.status !== 200)
      return yield* fault("infrastructure", "price_signals_unavailable");
    return reply.body;
  });
  return {
    allowed: Effect.fnUntraced(function* (account) {
      const reply = yield* get(
        new URL(
          `/internal/functions/accounts/${encodeURIComponent(account)}`,
          config.gatewayUrl,
        ),
        config.serviceToken,
      );
      if (reply.status === 503)
        return yield* fault("infrastructure", "authorization_unavailable");
      return reply.status === 200 && (yield* decodeAccount(reply.body)).enabled;
    }),
    query: (raw) => {
      // Re-decoding puts parameters in canonical (schema) order for the Rust URL.
      const q = decodeQuery(raw);
      switch (q.kind) {
        case "tokenOperations":
          return read(`/internal/v1/tokens/${q.mint}/operations`, q.params);
        case "walletOperations":
          return read(`/internal/v1/wallets/${q.wallet}/operations`, q.params);
        case "walletBuys":
          return read(`/internal/v1/wallets/${q.wallet}/buys`, q.params);
        case "tokenTotals":
          return read(`/internal/v1/tokens/${q.mint}/totals`, q.params);
        case "volumeSearch":
          return read("/internal/v1/volume/search", q.params);
      }
    },
    events: (after, limit) =>
      read("/internal/v1/events", { after_seq: after, limit }).pipe(
        Effect.flatMap(decodeEventPage),
      ),
    renewPriceLeases: (leases) =>
      mutate("/internal/v1/price-signals/leases/batch", {
        leases: leases.map(({ id, rule }) => ({ id, rule: { ...rule } })),
      }).pipe(
        Effect.flatMap(decodeLeaseResults),
        Effect.map(({ results }) => results.map(leaseResult)),
      ),
    releasePriceLeases: (ids) =>
      mutate("/internal/v1/price-signals/leases/release", { ids }).pipe(
        Effect.asVoid,
      ),
    priceEvents: (after, limit) =>
      read("/internal/v1/price-signals/events", {
        after_seq: after,
        limit,
      }).pipe(Effect.flatMap(decodePricePage)),
  };
}
function leaseResult(result: {
  id: string;
  status: number;
  body: unknown;
}): LeaseResult {
  if (result.status === 200) {
    const binding = decodeBinding(result.body);
    if (Option.isSome(binding))
      return { id: result.id, binding: binding.value };
  }
  return {
    id: result.id,
    error: Option.match(decodeLeaseError(result.body), {
      onNone: () => "price_lease_failed",
      onSome: (body) => body.error,
    }),
  };
}
