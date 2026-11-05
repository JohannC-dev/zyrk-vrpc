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
export interface Upstream {
  allowed(account: string): Promise<boolean>;
  query(query: DataQuery, signal?: AbortSignal): Promise<Json>;
  events(after: number, limit: number): Promise<z.infer<typeof eventPage>>;
}
async function get(
  url: URL,
  token: string,
  signal?: AbortSignal,
): Promise<{ status: number; body: Json }> {
  try {
    const timeout = AbortSignal.timeout(15000);
    const response = await fetch(url, {
      headers: { authorization: `Bearer ${token}`, "x-functions-query": "1" },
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
  };
}
