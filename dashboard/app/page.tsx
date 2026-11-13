import Link from "next/link";

export default function Home() {
  return (
    <main>
      <h1>Espace développeur</h1>
      <p>Gérez vos clés API, suivez votre consommation et vos limites.</p>
      <p>
        <Link href="/signin">Se connecter avec Google</Link>. Les comptes sont activés après validation
        par un administrateur.
      </p>
    </main>
  );
}
