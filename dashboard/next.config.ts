import type { NextConfig } from "next";

// Origines Convex que le navigateur contacte : le client (HTTPS + WebSocket)
// et, pour la connexion Google, le site Convex (redirections OAuth).
function convexOrigins(): string[] {
  const out = ["https://*.convex.cloud", "wss://*.convex.cloud", "https://*.convex.site"];
  const url = process.env.NEXT_PUBLIC_CONVEX_URL;
  if (url) {
    try {
      const u = new URL(url);
      out.push(u.origin, `wss://${u.host}`);
    } catch {
      // URL invalide : les jokers suffisent.
    }
  }
  return out;
}

// CSP simple : Next injecte des scripts et styles en ligne (pas de nonce ici),
// d'où 'unsafe-inline' ; 'unsafe-eval' seulement en développement (rechargement
// à chaud). Les avatars Google viennent d'un autre domaine (img-src https:).
export function contentSecurityPolicy(dev = process.env.NODE_ENV !== "production"): string {
  return [
    "default-src 'self'",
    `script-src 'self' 'unsafe-inline'${dev ? " 'unsafe-eval'" : ""}`,
    "style-src 'self' 'unsafe-inline'",
    "img-src 'self' data: blob: https:",
    "font-src 'self' data:",
    `connect-src 'self' ${convexOrigins().join(" ")}${dev ? " ws://localhost:* http://localhost:*" : ""}`,
    "frame-ancestors 'none'",
    "base-uri 'self'",
    "form-action 'self'",
    "object-src 'none'",
  ].join("; ");
}

export const securityHeaders = [
  { key: "Content-Security-Policy", value: contentSecurityPolicy() },
  { key: "X-Frame-Options", value: "DENY" },
  { key: "Strict-Transport-Security", value: "max-age=63072000; includeSubDomains" },
  { key: "X-Content-Type-Options", value: "nosniff" },
  { key: "Referrer-Policy", value: "strict-origin-when-cross-origin" },
];

// images.unoptimized : pas d'optimisation d'images côté serveur, donc pas de sharp/libvips dans l'image.
const config: NextConfig = {
  output: "standalone",
  poweredByHeader: false,
  images: { unoptimized: true },
  async headers() {
    return [{ source: "/:path*", headers: securityHeaders }];
  },
};
export default config;
