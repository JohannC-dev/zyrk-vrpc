// Intégration Next (App Router) de Convex Auth v2 : cookies httpOnly pour le
// refresh token, proxy de sign-in limité aux fonctions listées.
import { setupConvexAuthServer } from "@convex-dev/auth/ssr";
import { setupConvexAuthNextjs } from "@convex-dev/auth/ssr/nextjs";
import { api } from "@/convex/_generated/api";

const convexUrl = process.env.NEXT_PUBLIC_CONVEX_URL ?? "https://placeholder.convex.cloud";
const secure = process.env.NODE_ENV === "production";

export const authServer = setupConvexAuthServer({
  convexUrl,
  refreshSession: api.auth.refreshSession,
  signOut: api.auth.signOut,
  // Google uniquement. Seule la complétion émet une session et passe par le
  // proxy ; le démarrage (URL d'autorisation) est appelé directement sur Convex.
  signIn: [api.auth.completeSignInWithGoogle],
  cookieOptions: { secure },
});

export const { convexAuthNextjsProxy, nextjsProxyRedirect, isAuthenticatedNextjs, ConvexAuthNextjsServerProvider } =
  setupConvexAuthNextjs({
    convexUrl,
    refreshSession: api.auth.refreshSession,
    isAuthenticated: api.auth.isAuthenticated,
  });
