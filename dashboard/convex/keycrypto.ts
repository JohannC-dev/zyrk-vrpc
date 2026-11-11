// Copie chiffrée des clés API, pour que leur propriétaire puisse les recopier.
// AES-256-GCM (WebCrypto), nonce aléatoire de 12 octets par clé, keyId en
// données associées : un chiffré ne se déchiffre que sur la ligne de sa clé.
// Secret : variable d'env Convex API_KEY_ENCRYPTION_KEY (32 octets en base64).
// `v` note la version du secret, pour une future rotation.
import { v } from "convex/values";

export const ENCRYPTION_VERSION = 1;

export const encryptedKey = v.object({ v: v.number(), iv: v.string(), ct: v.string() });
export type EncryptedKey = { v: number; iv: string; ct: string };

function toB64(b: Uint8Array): string {
  return btoa(String.fromCharCode(...b));
}

function fromB64(s: string): Uint8Array<ArrayBuffer> | null {
  try {
    return Uint8Array.from(atob(s.trim()), (c) => c.charCodeAt(0));
  } catch {
    return null;
  }
}

/** Vrai si le secret est posé et fait 32 octets (sans WebCrypto : appelable depuis une query). */
export function encryptionConfigured(): boolean {
  const raw = fromB64(process.env.API_KEY_ENCRYPTION_KEY ?? "");
  return raw !== null && raw.length === 32;
}

/** Le secret de la version donnée, ou null s'il manque ou n'a pas 32 octets. */
export async function encryptionSecret(version = ENCRYPTION_VERSION): Promise<CryptoKey | null> {
  if (version !== ENCRYPTION_VERSION) return null;
  const raw = fromB64(process.env.API_KEY_ENCRYPTION_KEY ?? "");
  if (!raw || raw.length !== 32) return null;
  return crypto.subtle.importKey("raw", raw, "AES-GCM", false, ["encrypt", "decrypt"]);
}

export async function encryptKey(secret: CryptoKey, keyId: string, key: string): Promise<EncryptedKey> {
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const ct = await crypto.subtle.encrypt(
    { name: "AES-GCM", iv, additionalData: new TextEncoder().encode(keyId) },
    secret,
    new TextEncoder().encode(key),
  );
  return { v: ENCRYPTION_VERSION, iv: toB64(iv), ct: toB64(new Uint8Array(ct)) };
}

/** La clé en clair, ou null si le secret ne correspond pas (rotation, altération). */
export async function decryptKey(secret: CryptoKey, keyId: string, e: EncryptedKey): Promise<string | null> {
  const iv = fromB64(e.iv);
  const ct = fromB64(e.ct);
  if (!iv || !ct) return null;
  try {
    const pt = await crypto.subtle.decrypt({ name: "AES-GCM", iv, additionalData: new TextEncoder().encode(keyId) }, secret, ct);
    return new TextDecoder().decode(pt);
  } catch {
    return null;
  }
}

/** Chiffre la clé si le secret est configuré ; sinon la clé reste sans copie. */
export async function maybeEncrypt(keyId: string, key: string): Promise<EncryptedKey | undefined> {
  const secret = await encryptionSecret();
  return secret ? encryptKey(secret, keyId, key) : undefined;
}
