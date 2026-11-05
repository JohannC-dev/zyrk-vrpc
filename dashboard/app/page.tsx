import Link from "next/link";

export default function Home() {
  return (
    <main>
      <h1>Token History API</h1>
      <p>Historique Pump.fun / PumpSwap finalisé, recherche par volume, streaming par token et signaux de seuil.</p>
      <p>
        <Link href="/signin">Se connecter avec Google</Link>. Les comptes sont activés après validation
        par un administrateur.
      </p>
    </main>
  );
}
