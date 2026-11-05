# Conception et avancement — API historique Pump.fun / PumpSwap

Document vivant. Dernière mise à jour : 2026-11-05.

## Architecture

```
PumpAPI WS ──> history2 live ──> THP2 (journaux live, heures scellées, index)   [Rust, Contabo]
                                     │ journaux live + live/sealed (48 h)
                                     ▼
RPC finalisé ──getBlock──> token-api : serve.sqlite (WAL, écrivain unique)       [Rust, Contabo]
                             │  finalité, ordre canonique, cumuls, volumes minute
                             │  API privée /internal/v1 (Bearer INTERNAL_TOKEN)
                             ▼
                          gateway (Phoenix) : HTTP + WS publics, clés, quotas     [Elixir, Contabo]
                             │  ▲ instantané des clés (15 s)   │ consommation agrégée (60 s)
                             ▼  │                              ▼
                          Convex : comptes, clés (hash), limites, usage agrégé
                             ▲
                          dashboard (Next.js) : connexion, clés, admin             [Hetzner]
```

* **Rust** : collecte (inchangée), décodage canonique (`src/decode.rs`), vérification
  de finalité, stockage, index, pagination, calculs de volume (`src/serve/`).
* **Phoenix** (`gateway/`) : API publique, WebSockets, abonnements, signaux, clés,
  quotas. Aucun accès aux fichiers THP2 ni à SQLite ; uniquement `/internal/v1`.
* **Convex** (`dashboard/convex/`) : seule autorité des comptes, statuts, rôles,
  clés (hash SHA-256 seulement), limites et consommation agrégée. Aucune donnée de marché.
* **Next** (`dashboard/`) : connexion **Google uniquement** via Convex Auth v2
  (`@convex-dev/auth@2.0.0-beta.0`, composants `auth` + `authGoogle`, cookies
  httpOnly via les routes `/auth/signin|refresh|signout` et `proxy.ts`, Next 16),
  clés, consommation, administration.

## Décisions de conception

| Sujet | Décision | Pourquoi |
| --- | --- | --- |
| Identité d'opération | `sha256("thop1", signature, mint, trader, index breakdown, sens, montants)[..16]` | stable entre ré-imports et réparations d'heures ; le curseur physique THP2 `heure:bloc:ligne:op` ne l'est pas |
| Ordre stable | `ord = slot<<24 \| txIndex<<10 \| eventIndex` attribué à la vérification depuis le décodeur canonique | ordre de chaîne, pas l'ordre fournisseur ; jamais modifié |
| Curseur | opaque, versionné (`v1\|ord`, `v1\|volume\|mint`) | indépendant du stockage physique |
| Finalité | chaque opération fournisseur doit correspondre exactement (signature, mint, sens, montants bruts) à une opération canonique du bloc **finalisé** de son slot | ni « slot < tête finalisée » ni « signature présente » ne suffisent |
| Pools inversés | orientation token/quote normalisée côté canonique (WSOL/USDC en base → mint = token, sens inversé) | constaté sur le bloc réel 456631810 |
| Publication | seulement après vérification ; sans source finalisée, rien n'est publié (`verifier_error` visible en readiness) | suspendre si invérifiable |
| Exhaustivité | distincte de la finalité : trous (`gaps`), opérations rejetées/en attente → `coverage.complete=false` ; réponse partielle seulement avec `allow_partial=true` (sinon 409) | ne pas confondre |
| Volume | somme des `quoteAmount` des opérations buy et sell du breakdown, chaque opération une fois, tous pools du mint ; jamais le net top-level | exemple `multiple_breakdown` : 11,327595567 SOL brut, pas 0,027595567 |
| USD | uniquement `quoteAmount × quotePriceUsd` quand ce champ est fourni, marqué `validated:false` ; jamais un ratio `priceUsd/priceSol`, jamais USDC = 1 USD | sémantique non validée |
| Prix fournisseur | `price`, `priceSol`, `priceUsd`, `quotePriceUsd` conservés tels quels (projection THP2 v2) et exposés comme `provider_reported_unvalidated` | pas un prix d'exécution |
| Cumul depuis création | `token_totals` jamais purgé ; `complete` seulement si la création a été observée et qu'aucun trou, rejet de finalité ou purge d'opération non vérifiée ne l'a touché | sinon les signaux restent en attente |
| Signaux | logique pure `Gateway.Signals` ; global = franchissement strict `prev < seuil ≤ cum` sur opération `signalEligible` (collecte live et publication ≤ 30 s après réception) | pas de signal sur rattrapage, pas de replay |
| Clés | `thk_<keyId>_<secret>`, Convex ne stocke que le hash ; clé brute affichée une fois | pas de clé brute durable |
| Révocation | cache Phoenix synchronisé toutes les 15 s ; refus de tout si cache > 5 min (fail closed) ; WS revérifiées toutes les 30 s | borné, sans appel Convex par requête |
| Écrivain unique | `writer.lock` (verrou exclusif) + transactions par lot ; WAL pour les lecteurs | pas de blue/green sur le même volume |
| Migrations | `PRAGMA user_version`, migrations additives ; un binaire refuse une base d'un schéma plus récent | rollback image ≠ rollback données |

## Avancement

| Étape | État | Vérification |
| --- | --- | --- |
| Normalisation lignes → opérations exactes | fait | `cargo test --lib serve` (4 tests) |
| Base de service, finalité, publication, cumuls, volumes minute | fait | `tests/serve.rs` (5 tests) |
| Rapprochement sur bloc finalisé réel 456631810 | fait, **2/2 opérations vérifiées** | fixture `tests/fixtures/mainnet-456631810-tx889.json` |
| Projection THP2 v2 (prix conservés), journaux scellés gardés 48 h | fait | aller-retour packed2 testé ; heures déjà scellées sans prix |
| API privée Rust, readiness/liveness, SIGTERM | fait | routage testé ; arrêt réel non testé sous charge |
| Phoenix (HTTP, WS, signaux, clés, quotas, usage) | fait | OTP 27.1 / Elixir 1.17.3 : `mix compile --warnings-as-errors`, `mix format`, `mix test` (10 tests) ; release prod testée contre token-api réel et un faux Convex : clé valide/invalide, fail closed, proxy HTTP, WS `trades:`/`signals`, remontée d'usage à l'arrêt, SIGTERM propre |
| Convex + Next | migré vers Convex Auth v2 beta, Google seul | `convex codegen --typecheck enable` (déploiement dev), `tsc` Convex et Next, test du format de clé, `next build` (Next 16) ; connexion Google réelle non testée (client OAuth non configuré) |
| Dockerfiles (Alpine), compose Contabo, CI | images construites et testées localement (Docker 29.8) | Rust musl 35 Mo, Phoenix 60 Mo, dashboard 139 Mo (Alpine + nodejs apk, sans sharp) ; healthchecks `healthy` ; chaîne Rust→Phoenix→clé testée en conteneurs ; `docker stop` : Phoenix 1,1 s exit 0, Rust 2,4 s exit 0 (`shutdown: clean`), dashboard exit 143 (SIGTERM) ; compose et CI non exécutés |
| Mesures de performance | banc synthétique seulement | voir ci-dessous |

## Mesures (banc synthétique, machine de développement, cache chaud)

`cargo run --release --example serve_bench -- 200000 5000 50000` : 200 000
opérations sur 7 jours, dont 50 000 sur un même mint et un même wallet.

| Mesure | Résultat |
| --- | ---: |
| Ingestion | 4,5 s (≈ 44 k op/s) |
| Vérification + publication | 14,0 s (≈ 14 k op/s) |
| Page token 1000 (première / suivante) | 55 ms / 59 ms |
| Page achats wallet 1000 | 57 ms |
| Recherche volume 7 jours, top 100 | 0,33 s |
| Recherche volume 1 h, top 100 | 3 ms |
| Taille base | 147 Mo, **≈ 735 o/opération** |

Ces chiffres **ne prouvent pas** les objectifs (<2 s pages, <10 s recherches,
<2 s de publication) : volume 100 à 1000 fois plus faible que 30 jours réels,
données synthétiques, pas de concurrence, pas de VPS Contabo.

## Limitations et blocages (honnêtes)

1. **Stockage incompatible avec 30 jours à volume réel (bloquant).** Les audits
   mesurent 0,59 à 1,04 M d'opérations par heure. À 735 o/op, 30 jours ≈ 300 à
   550 Go, en plus de THP2. Piste : remplacer la copie complète par un index
   compact (`ord`, identité, mint/trader en identifiants entiers) pointant vers
   les blocs THP2 compressés, ou dictionnaire d'adresses + suppression des
   signatures après vérification. Tant que ce n'est pas fait, régler
   `--retention-days` selon le disque réel.
2. **Coût de vérification.** Un `getBlock` finalisé par slot contenant de
   l'activité (≈ 2,5 slots/s). Le RPC public ne tiendra pas ce débit ; il faut
   un RPC dédié (`TOKEN_HISTORY_RPC`, éventuellement payant : non souscrit).
   Sans lui, **rien n'est publié**.
3. **Vérification empirique minimale.** Un seul bloc réel (2 opérations, pool
   inversé). Le taux de concordance sur une heure entière, les pools non
   inversés réels, les créations avec achat initial et les routeurs restent à
   mesurer. Les montants du décodeur et du fournisseur peuvent diverger
   (frais) dans des cas non encore observés : ces opérations seraient
   rejetées (`mismatch`), pas publiées.
4. **USD.** Aucun échantillon PumpAPI brut avec `quotePriceUsd` n'a été
   examiné ici ; la sémantique (instant, spot) n'est pas validée. La recherche
   en USD signale les opérations non valorisées et exige `allow_partial`.
5. **Phoenix sans test de charge.** Aucun signal réel émis en test d'intégration
   (pas d'opération publiée : il faudrait un RPC finalisé) ; la logique de
   franchissement est couverte par les tests unitaires seulement.
6. **Rattrapage après longue coupure de token-api.** Les journaux scellés sont
   gardés 48 h. Au-delà, les signatures des heures THP2 sont purgées 2 h après
   la fin de l'heure : les opérations ne peuvent plus être vérifiées, donc pas
   publiées. Elles apparaissent comme trou de couverture.
7. **Insertion tardive.** Une opération reçue après que son slot a été dépassé
   par un curseur client apparaît derrière ce curseur ; la fenêtre par défaut
   s'arrête avant la plus ancienne opération en attente pour limiter ce cas.
8. **Coolify.** Capacités exactes (compose multi-services, volumes, grâce
   d'arrêt, webhooks) non vérifiées sur l'instance réelle.
9. **Convex Auth v2 beta.** API susceptible de changer (pas de README, docs
   en préversion). `getAuthUserId` ne revalide pas la session : après
   déconnexion/révocation, un jeton d'accès reste valable jusqu'à son
   expiration (1 min par défaut). Les e-mails Google non vérifiés sont refusés.
   Le statut de compte (Convex) reste l'autorité : un compte suspendu garde sa
   session Google mais ne peut ni lister ni créer de clé, et ses clés sont refusées par Phoenix.
10. **Quotas par nœud.** Un seul nœud Phoenix supposé ; le quota journalier se
    recale sur la consommation remontée à Convex à chaque synchronisation.
