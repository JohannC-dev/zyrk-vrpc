// Création des comptes depuis Google. Inscription autonome, activation par un
// admin ; seuls les e-mails Google vérifiés listés dans ADMIN_EMAILS sont
// administrateurs actifs dès la première connexion (amorçage).
import { ConvexError, v } from "convex/values";
import { vGoogleProfile } from "@convex-dev/auth/methods/google/server";
import { internalMutation } from "./_generated/server";
import { adminEmails, bumpAuthVersion, DEFAULT_LIMITS } from "./lib";

const provider = v.object({ name: v.literal("google"), accountId: v.string(), profile: vGoogleProfile });

export const createUserGoogle = internalMutation({
  args: { provider },
  returns: v.id("users"),
  handler: async (ctx, { provider: { accountId, profile } }) => {
    // Un e-mail non vérifié ne sert ni à l'identification admin ni au contact.
    if (!profile.emailVerified || !profile.email) throw new ConvexError("google_email_not_verified");
    const email = profile.email.toLowerCase();
    const admin = adminEmails().has(email);
    const id = await ctx.db.insert("users", {
      googleId: accountId,
      email,
      name: profile.name,
      image: profile.picture,
      role: admin ? "admin" : "user",
      status: admin ? "active" : "pending",
      limits: DEFAULT_LIMITS,
    });
    await bumpAuthVersion(ctx);
    return id;
  },
});

export const onSignInGoogle = internalMutation({
  args: { provider, userId: v.id("users") },
  returns: v.null(),
  handler: async (ctx, { provider: { profile }, userId }) => {
    // Profil resynchronisé ; l'e-mail (identité admin) ne change pas ici.
    await ctx.db.patch(userId, { name: profile.name, image: profile.picture, lastSignInAt: Date.now() });
    return null;
  },
});
