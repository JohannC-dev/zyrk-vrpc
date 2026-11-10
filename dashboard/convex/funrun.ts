// Page admin « Fonctions » : action appelée seulement quand la page est ouverte.
// Une petite lecture (le profil de l'appelant, pour vérifier le rôle admin),
// aucune écriture ; l'état vient de funrun via la gateway (GATEWAY_URL,
// authentifiée par GATEWAY_SYNC_SECRET, le secret déjà partagé avec elle).
import { action, internalQuery } from "./_generated/server";
import { internal } from "./_generated/api";
import { requireAdmin } from "./lib";
import { fetchFunrunSnapshot, type FunrunResult } from "./funrunFetch";

export const assertAdmin = internalQuery({
  args: {},
  handler: async (ctx) => {
    await requireAdmin(ctx);
    return null;
  },
});

export const snapshot = action({
  args: {},
  handler: async (ctx): Promise<FunrunResult> => {
    await ctx.runQuery(internal.funrun.assertAdmin, {});
    return await fetchFunrunSnapshot(process.env.GATEWAY_URL, process.env.GATEWAY_SYNC_SECRET);
  },
});
