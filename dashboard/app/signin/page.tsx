"use client";
import { useEffect } from "react";
import { useRouter } from "next/navigation";
import { useConvexAuth } from "convex/react";
import { useOauth, useSignInWithGoogle } from "@convex-dev/auth/methods/google/react";
import { api } from "@/convex/_generated/api";

export default function SignIn() {
  const { signIn } = useSignInWithGoogle(api.auth);
  const { flowError } = useOauth();
  const { isAuthenticated } = useConvexAuth();
  const router = useRouter();
  useEffect(() => {
    if (isAuthenticated) router.replace("/dashboard");
  }, [isAuthenticated, router]);
  return (
    <main>
      <h1>Connexion</h1>
      <p>Connexion par compte Google uniquement. Un nouveau compte reste en attente jusqu'à validation par un administrateur.</p>
      <button className="primary" onClick={() => void signIn({ redirectTo: `${window.location.origin}/signin` })}>
        Continuer avec Google
      </button>
      {flowError && <p className="bad">Échec de la connexion Google. Réessayez.</p>}
    </main>
  );
}
