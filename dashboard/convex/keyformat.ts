// Format partagé avec Phoenix (Gateway.Keys) : thk_<keyId hex 16>_<secret hex 64>,
// hash = sha256 hex minuscule de la clé complète.
function hex(b: Uint8Array): string {
  return Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
}

export async function sha256Hex(s: string): Promise<string> {
  return hex(new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(s))));
}

export function keyPreview(keyId: string): string {
  return `thk_${keyId}_…`;
}

export async function generateKey(): Promise<{ key: string; keyId: string; hash: string }> {
  const id = new Uint8Array(8);
  const secret = new Uint8Array(32);
  crypto.getRandomValues(id);
  crypto.getRandomValues(secret);
  const keyId = hex(id);
  const key = `thk_${keyId}_${hex(secret)}`;
  return { key, keyId, hash: await sha256Hex(key) };
}
