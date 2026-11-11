// Lecture à la demande de l'état de funrun : Convex -> gateway -> funrun.
// Rien n'est écrit dans la base Convex (coût d'E/S nul quand personne ne regarde).

export type FunrunFailure =
  | "not_configured" // GATEWAY_URL ou FUNRUN_ADMIN_SECRET absent côté Convex
  | "gateway_unreachable" // pas de réponse de la gateway (arrêtée, réseau, délai)
  | "gateway_unauthorized" // secrets différents entre Convex et la gateway
  | "funrun_unreachable" // la gateway répond, funrun non
  | "invalid_snapshot";

export type FunrunResult =
  | { ok: true; fetchedAt: number; snapshot: Record<string, unknown> }
  | { ok: false; fetchedAt: number; error: FunrunFailure; detail?: string };

// Plus long que ce que la gateway attend de funrun (2 s de connexion + 4 s
// de réponse) : une panne de funrun s'affiche comme telle, pas comme un délai
// dépassé de la gateway.
export const FETCH_TIMEOUT_MS = 10_000;

/** Interroge la gateway ; ne lève jamais : toute panne devient un `error` lisible. */
export async function fetchFunrunSnapshot(
  gatewayUrl: string | undefined,
  secret: string | undefined,
  fetchImpl: typeof fetch = fetch,
  now: () => number = Date.now,
): Promise<FunrunResult> {
  if (!gatewayUrl || !secret || secret.length < 32) return { ok: false, fetchedAt: now(), error: "not_configured" };
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS);
  let response: Response;
  try {
    response = await fetchImpl(`${gatewayUrl.replace(/\/$/, "")}/internal/funrun/snapshot`, {
      headers: { authorization: `Bearer ${secret}` },
      signal: controller.signal,
      cache: "no-store",
    });
  } catch (e) {
    return { ok: false, fetchedAt: now(), error: "gateway_unreachable", detail: String(e).slice(0, 120) };
  } finally {
    clearTimeout(timer);
  }
  if (response.status === 401) return { ok: false, fetchedAt: now(), error: "gateway_unauthorized" };
  let body: unknown;
  try { body = await response.json(); } catch { body = null; }
  if (response.status === 503 && isRecord(body) && body.error === "funrun_unreachable") {
    return { ok: false, fetchedAt: now(), error: "funrun_unreachable", detail: String(body.reason ?? "").slice(0, 120) };
  }
  if (!response.ok) return { ok: false, fetchedAt: now(), error: "gateway_unreachable", detail: `HTTP ${response.status}` };
  if (!isRecord(body) || body.schema !== 1 || typeof body.startedAt !== "number") {
    return { ok: false, fetchedAt: now(), error: "invalid_snapshot" };
  }
  return { ok: true, fetchedAt: now(), snapshot: body };
}

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}
