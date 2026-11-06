import { z } from "zod";
import {
  dataQuery,
  json,
  type DataQuery,
  type Json,
} from "@johannc-dev/zyrk/contracts";
import { ExecutionError, fault, limits } from "./protocol.js";

export const eventSchema = z
  .object({
    publishSeq: z.number().int().nonnegative(),
    mint: z.string(),
    trader: z.string().nullable(),
    quote: z
      .object({ mint: z.string(), raw: z.string().regex(/^[0-9]+$/) })
      .passthrough(),
    cumulativeQuoteRawAfter: z
      .string()
      .regex(/^[0-9]+$/)
      .nullable(),
    signalEligible: z.boolean(),
    sinceCreationComplete: z.boolean(),
  })
  .passthrough();
export type MarketEvent = z.infer<typeof eventSchema>;
export const eventPage = z.object({
  headSeq: z.number().int().nonnegative(),
  oldestSeq: z.number().int().nonnegative(),
  items: z.array(eventSchema),
});
/** Rust rule shape for `/internal/v1/price-signals/leases`; Rust omits `mint` on global rules. */
export const priceRuleSchema = z.object({
  scope: z.enum(["global", "token"]),
  mint: z.string().optional(),
  mode: z.enum(["rise", "fall", "both"]),
  factor: z.number().int(),
  durationMs: z.number().int(),
});
export type PriceRule = z.infer<typeof priceRuleSchema>;
const priceStatus = z
  .object({ ruleId: z.string(), state: z.string() })
  .passthrough();
export const priceBinding = z
  .object({
    ruleId: z.string(),
    instance: z.string(),
    afterSeq: z.number().int().nonnegative(),
    status: priceStatus,
  })
  .passthrough();
export type PriceBinding = z.infer<typeof priceBinding>;
const leaseResult = z.union([
  z
    .object({ id: z.string(), status: z.literal(200), body: priceBinding })
    .transform(({ id, body }) => ({ id, binding: body })),
  z
    .object({
      id: z.string(),
      status: z.number().int(),
      body: z
        .object({ error: z.string() })
        .catch({ error: "price_lease_failed" }),
    })
    .transform(({ id, body }) => ({ id, error: body.error })),
]);
export type LeaseResult = z.infer<typeof leaseResult>;
const priceItem = z.discriminatedUnion("type", [
  z
    .object({
      type: z.literal("signal"),
      publishSeq: z.number().int().positive(),
      rule: priceRuleSchema,
      invalidated: z.boolean().optional(),
    })
    .passthrough(),
  z.object({
    type: z.literal("coverage_gap"),
    publishSeq: z.number().int().positive(),
    mint: z.string(),
    coverageSinceMs: z.number(),
    reason: z.string(),
  }),
]);
export const pricePage = z.object({
  instance: z.string(),
  headSeq: z.number().int().nonnegative(),
  oldestSeq: z.number().int().nonnegative(),
  items: z.array(priceItem),
  rules: z.array(priceStatus),
});
export type PricePage = z.infer<typeof pricePage>;
export interface Upstream {
  allowed(account: string): Promise<boolean>;
  query(query: DataQuery, signal?: AbortSignal): Promise<Json>;
  events(after: number, limit: number): Promise<z.infer<typeof eventPage>>;
  /** Renews up to 256 leases; each result carries its own status. */
  renewPriceLeases(
    leases: { id: string; rule: PriceRule }[],
  ): Promise<LeaseResult[]>;
  releasePriceLeases(ids: string[]): Promise<void>;
  priceEvents(after: number, limit: number): Promise<PricePage>;
}
async function send(
  url: URL,
  init: { method: string; headers: Record<string, string>; body?: string },
  signal?: AbortSignal,
): Promise<{ status: number; body: Json }> {
  try {
    const timeout = AbortSignal.timeout(15000);
    const response = await fetch(url, {
      ...init,
      redirect: "error",
      signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
    });
    const reader = response.body?.getReader();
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
      status: response.status,
      body: json.parse(JSON.parse(Buffer.concat(parts).toString("utf8"))),
    };
  } catch (error) {
    if (error instanceof ExecutionError) throw error;
    throw fault("infrastructure", "upstream_unavailable");
  }
}
const get = (url: URL, token: string, signal?: AbortSignal) =>
  send(
    url,
    {
      method: "GET",
      headers: { authorization: `Bearer ${token}`, "x-functions-query": "1" },
    },
    signal,
  );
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
export function upstream(config: {
  rustUrl: string;
  rustToken: string;
  gatewayUrl: string;
  serviceToken: string;
}): Upstream {
  const read = async (
    path: string,
    params: Record<string, string | number | boolean | undefined>,
    signal?: AbortSignal,
  ) => {
    const url = new URL(path, config.rustUrl);
    for (const [key, value] of Object.entries(params))
      if (value !== undefined) url.searchParams.set(key, String(value));
    const response = await get(url, config.rustToken, signal);
    if (response.status >= 500)
      throw fault("infrastructure", "history_unavailable");
    if (response.status === 429)
      throw fault(
        "limit",
        "history_work_limit",
        "The data scan exceeded its work budget; use smaller time windows or indexed token/wallet queries",
      );
    if (response.status !== 200)
      throw fault(
        "program",
        "history_request_failed",
        JSON.stringify(response.body),
      );
    return response.body;
  };
  const mutate = async (path: string, body: Json) => {
    const response = await post(
      new URL(path, config.rustUrl),
      config.rustToken,
      body,
    );
    if (response.status !== 200)
      throw fault("infrastructure", "price_signals_unavailable");
    return response.body;
  };
  return {
    async allowed(account) {
      const response = await get(
        new URL(
          `/internal/functions/accounts/${encodeURIComponent(account)}`,
          config.gatewayUrl,
        ),
        config.serviceToken,
      );
      if (response.status === 503)
        throw fault("infrastructure", "authorization_unavailable");
      return (
        response.status === 200 &&
        z.object({ enabled: z.boolean() }).parse(response.body).enabled
      );
    },
    async query(raw, signal) {
      const q = dataQuery.parse(raw);
      let path: string;
      switch (q.kind) {
        case "tokenOperations":
          path = `/internal/v1/tokens/${q.mint}/operations`;
          break;
        case "walletOperations":
          path = `/internal/v1/wallets/${q.wallet}/operations`;
          break;
        case "walletBuys":
          path = `/internal/v1/wallets/${q.wallet}/buys`;
          break;
        case "tokenTotals":
          path = `/internal/v1/tokens/${q.mint}/totals`;
          break;
        case "volumeSearch":
          path = "/internal/v1/volume/search";
          break;
      }
      return read(path, q.params, signal);
    },
    async events(after, limit) {
      return eventPage.parse(
        await read("/internal/v1/events", { after_seq: after, limit }),
      );
    },
    async renewPriceLeases(leases) {
      const response = await mutate("/internal/v1/price-signals/leases/batch", {
        leases: json.parse(leases),
      });
      return z.object({ results: z.array(leaseResult) }).parse(response)
        .results;
    },
    async releasePriceLeases(ids) {
      await mutate("/internal/v1/price-signals/leases/release", { ids });
    },
    async priceEvents(after, limit) {
      return pricePage.parse(
        await read("/internal/v1/price-signals/events", {
          after_seq: after,
          limit,
        }),
      );
    },
  };
}
