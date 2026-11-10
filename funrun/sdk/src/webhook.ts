/**
 * Receiving Zyrk webhooks in your bot (Node, Bun, Deno): signature check
 * and the message shape. Not for program code (no `node:crypto` in the
 * sandbox).
 *
 * ```ts
 * import { verifyWebhook } from "@johannc-dev/zyrk/webhook";
 * const message = verifyWebhook(process.env.ZYRK_WEBHOOK_SECRET!, req.headers, rawBody);
 * ```
 */
import { createHmac, timingSafeEqual } from "node:crypto";

/** What a webhook delivers (the JSON body). */
export interface WebhookMessage {
  /** Unique per message, the same on every delivery attempt: dedup on it. */
  id: string;
  /** Per account, 1, 2, 3… without holes; a hole is a message that failed for good. */
  seq: number;
  /** `send` (`ctx.webhook.send`), `execution.failed`, `execution.limit` or `test`. */
  type: "send" | "execution.failed" | "execution.limit" | "test";
  createdAt: number;
  /** The payload of `ctx.webhook.send`, or `{ error }` for a failure. */
  data: unknown;
  /** Execution that produced it (absent for `test`). */
  executionId?: string;
  /** Attempt of that execution: a retried execution sends again with a higher one. */
  attempt?: number;
  /** Rank of the `send` call in that attempt (0, 1, …). */
  index?: number;
  program?: string;
  function?: string;
  workflow?: string;
}

export interface VerifyOptions {
  /** Maximum age (and clock skew) of the signature, in seconds (default 300). */
  toleranceSec?: number;
  /** Current time in ms (tests). */
  now?: number;
}

export class WebhookVerificationError extends Error {
  readonly code:
    | "missing_signature"
    | "malformed_signature"
    | "timestamp_out_of_tolerance"
    | "invalid_signature"
    | "invalid_body";
  constructor(code: WebhookVerificationError["code"], message: string) {
    super(message);
    this.name = "WebhookVerificationError";
    this.code = code;
  }
}

type HeaderBag =
  | Headers
  | Record<string, string | string[] | undefined>
  | Map<string, string>;

const header = (headers: HeaderBag, name: string): string | undefined => {
  if (typeof (headers as Headers).get === "function") {
    const v = (headers as Headers | Map<string, string>).get(name);
    return v ?? undefined;
  }
  const record = headers as Record<string, string | string[] | undefined>;
  const key = Object.keys(record).find((k) => k.toLowerCase() === name);
  const v = key === undefined ? undefined : record[key];
  return Array.isArray(v) ? v[0] : v;
};

/**
 * Checks `x-zyrk-signature` (`t=<unix>,v1=<hex>[,v1=<hex>]`, HMAC-SHA256 of
 * `t + "." + body` with your secret) and returns the parsed message. Pass
 * the **raw** body, exactly as received. During a secret rotation the
 * header carries one `v1` per valid secret: either of your secrets passes.
 * Pass an array to accept several secrets on your side too.
 *
 * Throws {@link WebhookVerificationError}.
 */
export const verifyWebhook = (
  secret: string | readonly string[],
  headers: HeaderBag,
  body: string | Uint8Array,
  options: VerifyOptions = {},
): WebhookMessage => {
  const text = typeof body === "string" ? body : new TextDecoder().decode(body);
  const raw = header(headers, "x-zyrk-signature");
  if (!raw)
    throw new WebhookVerificationError(
      "missing_signature",
      "No x-zyrk-signature header",
    );
  let timestamp: number | undefined;
  const signatures: string[] = [];
  for (const part of raw.split(",")) {
    const [k, v] = part.trim().split("=", 2);
    if (k === "t" && v !== undefined && /^\d+$/.test(v)) timestamp = Number(v);
    else if (k === "v1" && v !== undefined && /^[0-9a-f]{64}$/.test(v))
      signatures.push(v);
  }
  if (timestamp === undefined || signatures.length === 0)
    throw new WebhookVerificationError(
      "malformed_signature",
      "Expected t=<unix>,v1=<hex>",
    );
  const tolerance = options.toleranceSec ?? 300;
  const now = Math.floor((options.now ?? Date.now()) / 1000);
  if (Math.abs(now - timestamp) > tolerance)
    throw new WebhookVerificationError(
      "timestamp_out_of_tolerance",
      `Signature timestamp is more than ${tolerance} s away from now`,
    );
  const secrets = typeof secret === "string" ? [secret] : secret;
  const signed = `${timestamp}.${text}`;
  const ok = secrets.some((s) => {
    const expected = createHmac("sha256", s).update(signed).digest();
    return signatures.some((candidate) =>
      timingSafeEqual(expected, Buffer.from(candidate, "hex")),
    );
  });
  if (!ok)
    throw new WebhookVerificationError(
      "invalid_signature",
      "No signature matches the secret",
    );
  try {
    return JSON.parse(text) as WebhookMessage;
  } catch {
    throw new WebhookVerificationError("invalid_body", "Body is not JSON");
  }
};
