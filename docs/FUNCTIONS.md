# Fonctions hébergées (SDK 0.2)

Vous déployez du TypeScript ou du JavaScript, avec ses dépendances npm. Vos
fonctions lisent l'historique des trades, lancent des calculs en parallèle,
réagissent à des événements en direct et publient leurs résultats.

**On fournit de l'outillage, pas de stratégie.** Le service donne un moteur
rapide, des données légères (des colonnes, heure par heure), des travaux
parallèles et des abonnements. Il ne contient ni tri de wallets, ni backtest,
ni seuil, ni recommandation, et il ne passe aucun ordre. Les aides du SDK
lisent une ligne, construisent un identifiant ou vérifient un code d'erreur ;
aucune ne filtre, ne note ni ne décide. Notre propre code de stratégie est un
client comme un autre.

Ce document décrit le SDK `@johannc-dev/zyrk` **0.2** et le runtime funrun v2
(V8, en Rust). La 0.2 est une coupure nette avec la 0.1 : voir
[Migration depuis 0.1](#migration-depuis-01).

Sommaire : [Démarrer](#démarrer) · [Comment faire…](#comment-faire) ·
[Programme](#programme) ·
[Contexte](#le-contexte-ctx) · [Colonnes](#lhistorique-en-colonnes) ·
[Aides](#aides-de-lecture) · [Travaux parallèles](#travaux-parallèles) ·
[Abonnements](#abonnements) · [État](#état-versions-et-migrations) ·
[Erreurs](#erreurs) · [Limites de l'API HTTP](#limites-de-lapi-http) ·
[Limites des fonctions](#limites-des-fonctions-hébergées) ·
[Client, CLI, flux](#client-cli-et-flux) ·
[Tester en local](#tester-en-local) ·
[Migration](#migration-depuis-01) · [Contrat HTTP](#changements-du-contrat-http) ·
[Isolation](#isolation) · [Vérifications](#vérifications)

**Deux familles de limites, indépendantes.** L'**API HTTP** (les requêtes
envoyées à la passerelle) a une seule limite de débit : 30 requêtes/s par
compte, sans quota journalier (voir [Limites de l'API
HTTP](#limites-de-lapi-http)). Les **fonctions hébergées** ont leurs propres
limites (CPU, durée, mémoire, lectures, `ctx.compute`, stockage, replays :
voir [Limites des fonctions](#limites-des-fonctions-hébergées)). Les limites
des fonctions ne comptent pas les requêtes, et la limite de débit n'arrête
jamais une exécution : exécutions, livraisons et webhooks ne sont pas des
requêtes. Mais une requête qui dépasserait une limite du compte est refusée
par cette limite, avec son propre code : déploiement
(`program_count_limit`, `stored_code_limit`), `POST compute`
(`compute_limit`), écriture de stockage (`quota_exceeded`). Ce ne sont pas
des `rate_limited` : réessayer vite n'y change rien. La doc publique (`gateway/priv/llms.txt`, servie à `/llms.txt`)
suit le même découpage.

## Démarrer

Node 24 minimum sur votre machine. Le package déclare `"type": "module"`.

```sh
npm i @johannc-dev/zyrk
npx zyrk build program.ts
export TH_API_URL=https://api.example.com
export TH_API_KEY=thk_...
npx zyrk deploy my-program program.ts
npx zyrk run my-program summarize '{"wallet":"<adresse>","days":7}'
```

- `zyrk build` vérifie les types, regroupe le code et ses dépendances en un seul
  fichier (esbuild, format IIFE) et l'écrit dans `.functions/program.js`. Il
  n'exécute pas le programme.
- `zyrk deploy` fait le même build puis envoie **uniquement ce fichier**. Le
  serveur n'installe aucun paquet npm et n'exécute aucun script de build.
- Au déploiement, le serveur charge le bundle dans le vrai sandbox et vérifie
  sa forme (fonctions, abonnements, migration) avant de l'activer.

La clé API reste sur votre machine et dans la gateway ; elle n'entre jamais
dans le bundle. Le compte doit avoir l'option « Fonctions hébergées ».

### Ce que le build refuse

| Refus (`BuildError.stage`) | Exemple                                     | Pourquoi                                                     |
| -------------------------- | ------------------------------------------- | ------------------------------------------------------------ |
| `v1_api`                   | `ctx.data.query(…)`, `ctx.data.pages(…)`    | API supprimée en 0.2 ; le message montre la migration        |
| `forbidden_import`         | `import fs from "fs"`, `"node:net"`         | pas de modules Node dans le sandbox, même via une dépendance |
| `forbidden_global`         | `fetch(…)`, `globalThis.fetch`, `WebSocket` | pas de réseau dans le sandbox                                |
| `typecheck`                | erreur TypeScript                           | vérifié avec les types du SDK et des globaux du sandbox      |
| `size`                     | bundle > 1 MiB                              | limite du service ; essayer `--minify`                       |

Détails :

- Un paquet npm qui porte le nom d'un module Node (le polyfill `buffer`, par
  exemple) est accepté s'il est installé.
- `fetch` est refusé **dans votre code**. Une dépendance qui le mentionne
  donne seulement un avertissement : beaucoup de bibliothèques testent sa
  présence sans l'utiliser. Si ce chemin s'exécute, il lève une erreur, car
  `fetch` n'existe pas dans le sandbox.
- Les modules du SDK qui tournent sur votre machine (`/client`, `/stream`,
  `/build`, `/contracts`, `/errors`, `/local`, `/export`, `/hourfile`) sont refusés dans un programme. Seuls
  `@johannc-dev/zyrk` et `@johannc-dev/zyrk/limits` y sont utilisables.
- Ces contrôles sont statiques et donnent un message clair au plus tôt. La
  vraie barrière reste le sandbox, quel que soit le contenu du bundle.

Pour l'éditeur, un `tsconfig.json` proche de ce que vérifie le build :

```json
{
  "compilerOptions": {
    "target": "ES2023",
    "lib": ["ES2023"],
    "types": [],
    "module": "ESNext",
    "moduleResolution": "Bundler",
    "strict": true
  }
}
```

et, dans un fichier du programme, `/// <reference types="@johannc-dev/zyrk/globals" />`.

## Comment faire…

Chaque recette donne la lecture et les paramètres qui font apparaître la
donnée. Une lecture couvre 31 jours au plus : bouclez sur des fenêtres, et ce
qui est avant `coverage.retentionHorizonMs` n'existe plus (voir [Couverture et
rétention](#couverture-et-rétention)).

- **Tokens créés par un wallet.** `walletTrades(wallet, { sinceMs, untilMs,
  withEvents: true })`, **sans `side`** (`side: "buy"` écarte les lignes de
  création ; sans `withEvents` il n'y en a aucune). Chaque création est une
  ligne `side === Side.event`, `market.event === MarketEvent.create`,
  `trader` à `-1` et **`market.signer`** le wallet ; le token est
  `mintOf(batch, i)`. Ne cherchez pas le wallet dans `creation.creator` de
  `tokenTotals`/`tokenInfo` ni dans `market.creatorFeeRecipient` : c'est le
  destinataire des frais créateur (`creatorFeeAddress` du fournisseur),
  souvent une adresse de programme ; `creation.signer` est le wallet qui a
  signé. Détails : [Les créations d'un
  wallet](#état-du-pool-frais-et-événements-withmarket-withevents).
- **Trades d'un wallet.** `walletTrades(wallet, { sinceMs, untilMs })` : les
  trades où il est `trader`, dans toutes les devises (testez `quoteMint`) ;
  `side` pour un seul sens, `withMarket`, `withSignatures`, `withOrder` au
  besoin.
- **Trades d'un token.** `tokenTrades(mint, …)` : les lignes de ce mint
  seulement ; `withEvents` ajoute création, migration, liquidité et frais.
- **Volume d'un token hors SOL.** `tokenTotals(mint)` ne compte que SOL ;
  `{ quote: "auto" }` prend SOL, ou la devise du token s'il n'a jamais
  échangé en SOL ; `{ quote: <mint> }` en nomme une ; `quotes` liste toutes
  ses devises. Sur une fenêtre : `ctx.compute({ range, tokens: [mint], quote:
  "auto", groupBy: ["token"], measures: { volume: { sum: "quoteAmount" } } })`.
- **Tokens classés par volume.** `volumeSearch({ since, until, min?, quote? })`
  (secondes alignées sur la minute) : une seule devise par classement, SOL
  par défaut ou un mint ; `quote: "auto"` est refusé (`invalid_quote`).
- **Tokens cotés dans une devise** (par exemple en USDC) :
  `volumeSearch({ since, until, quote: <mint de la devise> })` ; la lecture
  du mint de la devise ne les rend pas.
- **Premiers acheteurs d'un token.** `ctx.compute({ range: { since,
  until }, tokens: [mint], quote: "auto", where: { side: "buy" },
  groupBy: ["token", "trader"], measures: { firstBuy: { first: "timeMs" } },
  orderBy: ["firstBuy"], limit: 50 })` avec `since = Math.max(createdMs,
  until - 31 * 86_400_000)` (31 jours au plus par plage) et `createdMs` de
  `tokenInfo` : il vaut `null` pour un token créé avant la rétention (ses
  premiers acheteurs ne sont plus gardés), à tester d'abord ; ou
  `tokenTrades(mint, { …, withOrder: true })` et les premiers `trader`
  distincts des achats.
- **Nom, offre, création d'un token** : `tokenInfo(mint)` (quelques ms).
- **Réagir en direct** aux trades d'un wallet ou d'un token : abonnement
  `{ kind: "trade", wallet }` ou `{ kind: "trade", mint }`.

## Programme

```ts
import { defineProgram } from "@johannc-dev/zyrk";

export default defineProgram({
  stateVersion: 0,
  subscriptions: {
    /* voir Abonnements */
  },
  functions: {
    async summarize(ctx, args) {
      // Valider args : n'importe qui avec la clé peut appeler la fonction.
      return { ok: true };
    },
  },
});
```

- `functions` : vos fonctions `(ctx, args) => résultat`. `args` est du JSON ;
  vous pouvez annoter son type, mais validez-le quand même. Le résultat doit
  être du JSON (les propriétés `undefined` sont retirées, comme avec
  `JSON.stringify`).
- `defineProgram` ajoute une marque invisible que le sandbox vérifie : un
  bundle construit avec le SDK 0.1 est refusé au déploiement
  (`sdk_version_unsupported`).
- Le chargement du module ne doit faire aucun appel `ctx` ni travail lourd.

Globaux disponibles dans le sandbox, en plus des objets standard ECMAScript :
`console` (chaque appel devient un `ctx.log`), `TextEncoder`, `TextDecoder`,
`structuredClone` et `crypto.getRandomValues`. Il n'y a **pas** de `fetch` ni
aucune API réseau, pas de timers (`setTimeout`), pas d'API Node, pas de DOM.

## Le contexte `ctx`

| API                                               | Rôle                                                                                       |
| ------------------------------------------------- | ------------------------------------------------------------------------------------------ |
| `ctx.execution`                                   | `{ id, workflow, program, version, attempt }` de l'exécution en cours                      |
| `ctx.data.walletTrades(wallet, q)`                | trades d'un wallet, **une heure par lot** ([`HourBatch`](#lhistorique-en-colonnes))        |
| `ctx.data.tokenTrades(mint, q)`                   | trades d'un token, une heure par lot                                                       |
| `ctx.data.tokenTradesMany(q)`                     | trades de plusieurs tokens, heure par heure ([Plusieurs tokens](#plusieurs-tokens-dun-coup-tokentradesmany)) |
| `ctx.data.tokenTotals(mint, { quote? })`          | même JSON que `/v1/tokens/{mint}/totals`                                                   |
| `ctx.data.tokenInfo(mint)`                        | même JSON que `/v1/tokens/{mint}/info` : métadonnées et création, sans volumes             |
| `ctx.data.volumeSearch(params)`                   | pages JSON de `/v1/volume/search`, parcourues pour vous                                    |
| `ctx.data.tokenSnapshots(q)`                      | état de chaque token à des âges fixes depuis sa création, pré-calculé ([Instantanés](#instantanés-de-tokens-tokensnapshots-creatorhistory)) |
| `ctx.data.creatorHistory(wallet, o?)`             | les tokens créés par un wallet et ce qu'ils sont devenus (mêmes colonnes)                   |
| `ctx.state.get/set/delete(key)`                   | petit état JSON privé du programme, conservé entre exécutions                              |
| `ctx.storage.short` / `.long` / `.durable`        | fichiers du compte (octets, texte ou JSON), voir [Stockage](#stockage)                     |
| `ctx.jobs.start({ function, args, onComplete? })` | lance une fonction du programme en parallèle ; renvoie son id                              |
| `ctx.jobs.wait(ids, { timeoutMs? })`              | attend que les travaux soient finis ; renvoie leurs [`JobResult`](#travaux-parallèles)     |
| `ctx.jobs.result(id)`                             | où en est un travail, sans attendre                                                        |
| `ctx.jobs.continue(args)`                         | termine cette exécution et relance la même fonction avec `args`                            |
| `ctx.subscriptions.set(name, s)` / `remove(name)` | ajoute, remplace ou retire un abonnement                                                   |
| `ctx.invoke(name, args)`                          | appelle une autre fonction **dans la même exécution** (même budget, pas de travail séparé) |
| `ctx.log(value)`                                  | ajoute un diagnostic à l'exécution                                                         |
| `ctx.emit(value)`                                 | publie un événement **provisoire** sur le flux du compte                                   |

Attendez toujours vos appels `ctx` (`await`). Les lectures d'historique se font
dans le sandbox, sans aller-retour réseau ni JSON. Les autres appels (état,
travaux, abonnements, logs, emits) passent par l'orchestrateur, seul à écrire
dans sa base.

Les fenêtres de lecture `q` :

```ts
{
  sinceMs: number;          // inclus
  untilMs: number;          // exclu ; au plus 31 jours après sinceMs
  side?: "buy" | "sell";    // défaut : les deux
  allowPartial?: boolean;   // accepter les heures avec trous (complete: false)
  withSignatures?: boolean; // remplir batch.signatures (88 caractères par trade)
  withMarket?: boolean;     // remplir batch.market : réserves, frais, signataire (75 octets par trade)
  withEvents?: boolean;     // ajouter les événements de pool (side 2), implique withMarket
  withOrder?: boolean;      // ordre réel on-chain : batch.order, lot trié dans cet ordre
  withTx?: boolean;         // transaction de chaque trade : batch.tx (7 octets par trade), ordre du lot inchangé
  columns?: Column[];       // seulement ces colonnes du lot (voir « Ne lire que certaines colonnes »)
  marketColumns?: "all" | "listed"; // "listed" : avec withMarket/withEvents, ne garder que les colonnes market.* listées dans columns
}
```

Sans `allowPartial`, une heure incomplète fait échouer la lecture avec
`partial_coverage`. Les lectures incluent l'heure ouverte (`source: "live"`) :
une fonction déclenchée par un événement voit tout de suite les trades récents.
Un lot `live` peut encore changer une fois l'heure scellée.

`volumeSearch` garde les noms et unités de l'API HTTP : `since` et `until` en
**secondes** (multiples de 60), `min`/`max` en montants décimaux de la quote
(chaînes), `quote`, `currency`, `limit`, `allow_partial`. Pas de `cursor` :
l'itérateur s'en charge.
Une page couvrant une heure coûte environ 35 ms au service, une page de 24 h
environ 0,25 s (mesuré sur une vraie journée ; 0,28 s et 1,3 s avant les
résumés d'heure). `tokenTotals` d'un token créé avant la période conservée
ne relit plus ses blocs pour chercher une création absente (150 ms → 15 ms
sur 24 h de données ; l'écart grandit avec la période conservée).

## L'historique en colonnes

Chaque `next()` de l'itérateur lit **une heure** et renvoie un `HourBatch` :
pas de page de 1 000, pas de curseur. Sortez de la boucle (`break`) pour
arrêter de lire. Les heures sans donnée pour votre lecture sont sautées, sauf
une heure de la fenêtre qui a un **trou de couverture** : avec `allowPartial`,
elle arrive quand même, vide (`length: 0`) et `complete: false`, pour que vous
voyiez ce que la fenêtre ne couvre pas.

`hour` est l'heure du **fichier** où les trades sont rangés. Le fournisseur
range un trade à sa réception : quelques trades d'un lot peuvent porter un
`timeMs` juste en dehors de cette heure (toujours dans votre fenêtre). Les lots
arrivent par `hour` croissante.

Dans un lot, l'entrée `i` de chaque tableau décrit le trade `i`. Les lignes
sont dans l'ordre du fournisseur `(heure, ligne, opération)`. Les tableaux sont
des vues en lecture seule sur la mémoire du serveur (pas de copie) ; ils restent
valides pendant toute l'exécution. Les nombres absents valent `NaN`.

| Champ                                               | Type                         | Sens                                                                       |
| --------------------------------------------------- | ---------------------------- | -------------------------------------------------------------------------- |
| `hour`                                              | `number`                     | heure du fichier : `hour * 3 600 000` est sa première milliseconde         |
| `source`                                            | `"sealed" \| "live"`         | heure scellée (définitive) ou ouverte                                      |
| `complete`                                          | `boolean`                    | ni trou ni opération rejetée dans cette heure pour cette lecture           |
| `skipped`                                           | `number`                     | opérations rejetées (non normalisables), absentes du lot                   |
| `length`                                            | `number`                     | nombre de trades, longueur de chaque colonne                               |
| `addresses`                                         | `string[]`                   | dictionnaire du lot (mints, pools, traders, quotes)                        |
| `line`, `op`                                        | `Uint32Array`, `Uint16Array` | position chez le fournisseur ; id = `"hour:line:op"`                       |
| `slot`                                              | `Float64Array`               | slot Solana                                                                |
| `timeMs`, `receivedMs`                              | `Float64Array`               | horodatage ; réception en direct (`NaN` si inconnue)                       |
| `side`                                              | `Uint8Array`                 | `0` achat, `1` vente (`Side.buy`, `Side.sell`)                             |
| `protocol`                                          | `Uint8Array`                 | `0` pumpfun (courbe), `1` pumpswap (AMM)                                   |
| `mint`, `quoteMint`                                 | `Uint32Array`                | index dans `addresses`                                                     |
| `pool`, `trader`                                    | `Int32Array`                 | index dans `addresses`, `-1` si absent                                     |
| `tokenRaw`, `quoteRaw`                              | `BigUint64Array`             | montants entiers exacts : ce que le trader a **vraiment** payé ou reçu, frais compris (voir « Montants : une seule règle ») |
| `tokenDecimals`, `quoteDecimals`                    | `Uint8Array`                 | décimales                                                                  |
| `tokenAmount`, `quoteAmount`                        | `Float64Array`               | montants avec décimales appliquées (pratiques, arrondis)                   |
| `price`                                             | `Float64Array`               | prix brut du fournisseur (quote par token), souvent le seul présent        |
| `priceSol`, `priceUsd`, `quotePriceUsd`, `usdValue` | `Float64Array`               | prix **fournis par le fournisseur, non validés**, pas des prix d'exécution |
| `signatures?`                                       | `(string \| null)[]`         | seulement avec `withSignatures: true` ; `null` si non conservée            |
| `order?`                                            | `OrderColumns`               | seulement avec `withOrder: true` : ordre réel dans la chaîne (ci-dessous)  |
| `tx?`                                               | `TxColumns`                  | seulement avec `withTx: true` : transaction du trade et rang dans celle-ci (ci-dessous) |
| `signalFlags?`                                      | `Uint8Array`                 | seulement si `columns` nomme `"signalFlags"` : signaux de manipulation (`SignalFlag`, voir « Signaux de manipulation ») |
| `quotePriceSol?`                                    | `Float64Array`               | seulement si `columns` nomme `"quotePriceSol"` : prix fournisseur d'une unité de quote en SOL (jambe SOL d'un multihop `SOL -> quote -> token`, `NaN` si absent) |
| `tokenOwner?`                                       | `Int32Array`                 | seulement si `columns` nomme `"tokenOwner"` : pour un trade passé par un routeur (`trader` = compte du routeur), le wallet qui a vraiment reçu (achat) ou donné (vente) les tokens, index dans `addresses` ; `-1` sinon (voir « Trades via routeur ») |

### Montants : une seule règle

`quoteRaw` (et `quoteAmount`, `usdValue`) est ce que le trader a **vraiment
payé** (achat) ou **reçu** (vente), **frais compris**, sur la courbe pump.fun
comme sur PumpSwap. `tokenRaw` est ce que le trader a reçu (achat) ou donné
(vente) ; sur un pool PumpSwap inversé (`invertedPool`, frais pris en
tokens), un achat donne donc les tokens **nets** des frais. La même règle vaut
partout : HTTP, `ctx.data`, `ctx.compute`, volumes (`volumeSearch`,
`tokenTotals`), instantanés, signaux, exports. Le prix d'exécution
`quoteAmount / tokenAmount` est donc le prix réel payé, frais compris.

**Changé le 2026-11-21.** Depuis le 2026-11-21 14:44:57 UTC, le fournisseur
envoie ces montants réels. Avant, il envoyait sur la courbe le montant entré
dans la courbe (achat, frais en plus) ou sorti (vente, frais pas encore
retirés) ; sur PumpSwap, une vente valait le montant brut avant frais, un
achat le montant avant frais (instruction `buy`, environ 70 % des achats) ou
la dépense réelle (`buy_exact_quote_in`) ; sur un pool inversé, un achat
donnait les tokens avant frais. **Les données plus anciennes sont converties
à la lecture** (les lignes stockées ne changent pas) : frais de la courbe
(protocole 0,95 % et créateur 0,30 %, chacun arrondi au-dessus), frais du
pool PumpSwap (`poolFeeRate`), instruction d'un achat PumpSwap devinée depuis
les réserves de la ligne. **Erreur résiduelle** : courbe exacte pour 99 % des
trades, ±1 unité brute sinon (taux autres que 1,25 %), et 0,30 % sur les
rares trades qui ne paient que les frais protocole (≈ 0,1 % des trades) ;
ventes PumpSwap à ±2 lamports près ; achats PumpSwap : une mauvaise
devinette fait une erreur égale aux frais du pool (mesuré : < 0,5 point de
base pour 90 % des achats, −4 points de base au 1er centile, pools à frais
de 0,05 % ambigus) ; tokens des achats sur pool inversé à ±2 unités brutes.
Le trader « mayhem » de pump.fun ne paie pas de frais : ses montants ne
changent pas. Les pools Meteora envoyaient déjà les montants réels : non
convertis.

### Trades via routeur

Un achat passé par un routeur (par exemple
`proVF4pMXVaYqmy4NjniPh4pqKNfMmsihgd4wdkCX3u`) a pour `trader` le compte du
routeur, tel que le fournisseur le donne, alors que les tokens arrivent chez
un autre wallet (presque toujours le signataire) ; une vente, l'inverse. Le
`trader` ne change pas. La colonne `tokenOwner` (à nommer dans `columns`)
donne ce wallet quand il est connu : déduit, à l'ingestion, des soldes de la
transaction que le fournisseur envoie avec chaque ligne. Règles : le solde du
`trader` dans le token n'a pas bougé du montant du trade, et **un seul** autre
wallet (ni un autre trader de la ligne, ni le pool, ni une autorité de
protocole) a reçu (achat) ou donné (vente) ce montant, à 2 unités brutes près
plus les frais du pool, et ce wallet est le signataire de la transaction. Sinon
`-1` (aussi quand le seul candidat est un autre compte, par exemple le vault
d'un autre pool ou d'un autre DEX) : soldes absents, plusieurs candidats, ou
transaction dont les trades sont sur plusieurs lignes (arbitrages, routes
multi-pools), que la règle ne tranche pas. Mesuré sur deux heures réelles
(2026-11-21 14h, 2026-11-24 05h) : 0,24–0,32 % des lignes de trade, toujours
vers le signataire, routeur `proVF4pM…` dans 80 % des cas.

Seules les heures écrites depuis ce changement ont la colonne (ou une heure
reconstruite depuis l'archive du fournisseur, qui garde les soldes) ; avant,
`-1`.

Les lectures par wallet (`walletTrades`, listes par wallet) indexent par
`trader` et ne voient pas `tokenOwner`. Conseil : un programme qui tient une
position par wallet peut, s'il le veut, attribuer le trade à `tokenOwner`
quand il vaut `>= 0` (à `trader` sinon) ; rien ne le fait pour lui.

### Couverture et rétention

`coverage` (dans chaque réponse de `tokenTotals`, chaque page de
`volumeSearch`, chaque réponse de `ctx.compute`, et dans `read.json` d'un
export) dit ce que la lecture a pu utiliser : `complete`, `gaps`
(`[{fromMs, toMs, reason}]`), `retentionHorizonMs`, `beforeRetention`,
`availableFromMs`, `sealedUntilMs`, `liveUntilMs`, `preparing`.
L'historique est gardé un nombre entier de jours UTC : 30 par défaut
(`live/retention_days`, plafonné à 60, `src/ingestion.rs`) ;
`retentionHorizonMs` est un minuit UTC qui avance d'un jour chaque jour. Une
heure avant l'horizon n'est pas complète : sans `allowPartial`, une fenêtre
qui commence avant échoue en `partial_coverage`. La doc publique dit
« entre 30 et 60 jours selon l'hôte » : lire `retentionHorizonMs`.

### Vérifications de complétude (`coverage.checks`)

`complete` ne connaît que les trous de **notre** collecte (table `gaps`,
heures absentes) ; il redevient vrai quand une heure est remplacée par
l'archive du fournisseur. Or le fournisseur perd parfois des trades sans
rien dire (redémarrages, transactions ré-atterries après un slot sauté,
blocs jamais envoyés). `coverage.checks` les cherche dans les données
elles-mêmes. Il est **optionnel** : `with_checks=true` sur l'API HTTP
(historique d'un token, opérations d'un wallet, `volume/search`, cumul depuis
création) ; sans lui, rien n'est lu ni ajouté, `complete` est inchangé. Il
n'est pas encore exposé à `ctx.data` / `ctx.compute`.

Comment : la réserve en tokens d'un pool après une ligne doit valoir celle
d'après la ligne précédente du pool, plus ou moins les tokens de la ligne
(courbe pump.fun ; côté token des pools PumpSwap ; pools inversés avec la
règle des frais ci-dessous, toutes ses variantes acceptées). Calculé **une
fois par heure scellée** par `thp2-derived fill` (fichier
`derived/<heure>/checks.t2`, des plus anciennes aux plus récentes), puis
additionné heure par heure à la lecture, sans relire de lignes. Une rupture
entre la dernière ligne d'un pool dans une heure antérieure et sa première
ligne de l'heure compte dans l'heure de cette première ligne (l'état du pool
est lu dans le fichier de l'heure précédente, ou de la dernière heure
antérieure du token, toutes les heures entre les deux étant stockées).

Champs (`scope` : `"token"` sur les routes d'un token, qui ne comptent que
ce token ; `"market"` ailleurs) :

| Champ | Sens |
| --- | --- |
| `reserveBreaks` | lignes dont la réserve ne suit pas la ligne précédente du pool, sans explication : un trade manque probablement juste avant |
| `directionFlips` | ruptures expliquées sans trade manquant : la réserve a bougé de −Δ au lieu de +Δ (erreur de sens du fournisseur), ou deux ruptures consécutives d'un pool qui s'annulent en 4 slots au plus (lignes inversées), chacune comptée |
| `repairedFromChain` | lignes reconstruites depuis la chaîne (`"_repairedFrom": "chain"`) |
| `notFinalizedRows` / `droppedSlots` | lignes `notFinalized` d'`order.t2` et leurs slots distincts (somme par heure) ; 0 pour une heure sans `order.t2` (`hoursWithoutOrder`) |
| `unverifiedPools` | pools (comptés une fois par heure) dont la chaîne n'a pas pu être vérifiée ; détail dans `unverified` : `noPrior` (première ligne du pool sans état antérieur connu, hors création : token apparu avant la rétention ou après une heure manquante), `unchecked` (ligne sans réserve, taux de frais inconnu, ligne à plusieurs opérations d'un pool inversé, ou pool qui casse sur au moins 3 liens et plus d'1 sur 5 : sa réserve suit une règle que nous ne connaissons pas), `otherProtocol` (Meteora : pas d'équation de réserve) |
| `unverifiedLinks` | liens non vérifiés d'un pool par ailleurs vérifié : rupture sur une ligne à une seule opération de trade d'un pool inversé (pas comptée dans `reserveBreaks`) ; une inversion de sens ou une paire réordonnée y reste dans `directionFlips` |
| `hours`, `checkedHours`, `unsealedHours`, `hoursWithoutChecks` | heures touchées par la fenêtre ; celles qui ont un fichier courant ; les heures pas encore scellées ; les heures scellées sans fichier courant (pas encore calculé, ou heure rescellée depuis) |
| `verified`, `reasons` | voir ci-dessous |

`verified` est vrai seulement si `complete` est vrai, chaque heure touchée
est scellée et a ses vérifications, `reserveBreaks`, `unverifiedPools` et
`unverifiedLinks` valent 0. Sinon `reasons` dit pourquoi : `incomplete`,
`unsealedHours`, `hoursWithoutChecks`, `reserveBreaks`, `unverifiedPools`,
`unverifiedLinks`.
`directionFlips`, `repairedFromChain` et `notFinalizedRows` n'empêchent pas
`verified` (rien ne manque ; les lignes `notFinalized` sont marquées dans
`order.flags`).

Précisions :
- Granularité : l'heure. Une fenêtre qui coupe une heure compte toute
  l'heure.
- Pools inversés : la réserve publiée ne suit la règle des frais que sur
  la plupart des lignes (voir plus bas). Une rupture isolée sur une ligne à
  une seule opération compte dans `unverifiedLinks` (ce lien seulement, pas
  dans `reserveBreaks`) ; le pool n'est `unchecked` que pour une ligne à
  plusieurs opérations (non jugée) ou des ruptures systématiques (au moins
  3 liens et plus d'1 sur 5, comme tout pool).
- Une heure scellée qui ne peut pas avoir de fichier (pas de `cols.t2`
  courant, erreur) ne bloque pas les suivantes : elles sont calculées sans
  état antérieur des pools (`noPrior`), puis recalculées quand elle a le
  sien.
- Écarts d'arrondi (≤ 8 unités brutes, plus 1 par 2^50 de réserve : réserves
  écrites en flottants, trades d'une unité brute) : pas une rupture.
- Une paire inversée à cheval sur deux heures compte comme expliquée quand
  les deux heures sont dans la fenêtre ; si la fenêtre s'arrête entre les
  deux, la première rupture reste comptée.
- Un fichier est utilisé tant que son heure et l'heure précédente n'ont pas
  été rescellées ; `fill` réécrit aussi les heures suivantes quand l'état de
  fin des pools d'une heure change.
- Validation : sur les heures réelles 2026-11-21 14 h, 2026-11-24 04 h et
  05 h, les ruptures internes à l'heure sont exactement celles du
  recensement des trous (106 + 2 inversions de sens, 14 + 5, 7 + 1), et
  aucune entre 04 h et 05 h, comme lui.
- Coût : ~120–175 Ko par heure (≈ 100 Ko pour la table des pools, 8 octets
  d'empreinte + réserve par pool ; ~20 Ko de compteurs par token), soit
  ~175–250 Mo pour 60 jours ; ~1 s de CPU par heure pour `fill` (lecture de
  `cols.t2` comprise). À la lecture : l'en-tête de chaque heure (348
  octets) pour une fenêtre du marché, plus la section des tokens (~20 Ko
  compressés) pour une fenêtre d'un token.

### Ne lire que certaines colonnes (`columns`)

`columns` liste les colonnes du lot dont votre code a besoin, par leur nom
(`"timeMs"`, `"quoteRaw"`, `"trader"`, `"market.flags"`…). Le lot ne porte
alors que celles-là (les autres valent `undefined`), plus toujours `hour`,
`source`, `complete`, `skipped`, `length` et `addresses`. Sans `columns`,
rien ne change.

- **Mêmes valeurs** qu'une lecture sans `columns`, trade pour trade, dans le
  même ordre, avec le même `skipped` et le même `complete`. Une seule
  différence : `addresses` ne garde que les adresses que vos colonnes
  nomment (dans l'ordre où elles apparaissent, trade après trade : `mint`,
  `pool`, `trader`, `quoteMint`, `market.creatorFeeRecipient`,
  `market.signer`) ; les index changent donc, pas les adresses
  (`addressAt(batch, batch.trader[i])` donne la même adresse). Une liste vide
  (`columns: []`) ne lit que les longueurs.
- **Colonnes rapides.** `line`, `op`, `slot`, `timeMs`, `side`, `protocol`,
  `mint`, `trader`, `quoteMint`, `tokenRaw`, `tokenDecimals`, `quoteRaw`,
  `quoteDecimals`, `tokenAmount`, `quoteAmount`, `market.flags`, ainsi que
  (fichiers pré-décodés v4) `pool`, `market.event`, `market.tokenReserve`,
  `market.quoteReserve`, `market.virtualTokenReserve`,
  `market.virtualQuoteReserve`, `market.virtualTokenReserveSigned`,
  `market.virtualQuoteReserveSigned`, `market.poolFeeBps` et
  `market.routeFeeBps` sont gardées déjà décodées pour chaque heure scellée
  (`signalFlags`, joint à toute lecture, ne change rien à cette règle).
  Une lecture `tokenTrades` qui ne demande **que** celles-là est servie
  depuis elles : mêmes valeurs, beaucoup moins de travail. Les options
  `with*` permises :
  - `withOrder` et `withTx` (joints aux colonnes rapides, trade par trade),
    sans `withMarket` ni `withEvents`. `withTx` n'est servi ainsi qu'avec les
    colonnes rapides de la première liste (pas `pool` ni les autres colonnes
    v4) ; `withOrder` avec `market.flags` ne l'est que par un fichier v4
    (les bits de chaîne suivent alors l'ordre réel et sont recalculés).
  - Sans `marketColumns: "listed"`, `withMarket` et `withEvents` ajoutent
    toutes les colonnes `market.*` (y compris `market.signer`,
    `market.priorityFeeRaw`, etc.), ce qui relit les blocs complets (comportement
    inchangé).
  - Avec **`marketColumns: "listed"`**, `withMarket` et `withEvents` ne
    gardent que les colonnes `market.*` nommées dans `columns`. Une lecture
    `tokenTrades` avec `marketColumns: "listed"`, `withEvents: true` et/ou
    `withOrder: true` (joint via `order.t2`) dont `columns` ne cite que les
    colonnes rapides ci-dessus est servie depuis les fichiers pré-décodés
    (y compris sur des fenêtres qui coupent une heure : les bits de chaîne de
    `market.flags` sont recalculés exactement).

  Les autres colonnes (`price`, `receivedMs`, prix du fournisseur,
  `market.holderRewardsBps`, `market.creatorFeeRecipient`, `market.signer`,
  `market.priorityFeeRaw`), `withSignatures`, et `withTx` avec `withMarket`,
  `withEvents` ou une colonne v4 se lisent depuis les blocs. Le prix
  d'exécution est `quoteAmount[i] / tokenAmount[i]` (exact depuis
  `quoteRaw` et `tokenRaw`) ; `price` est le prix donné par le fournisseur.
- `market.flags` seul (sans `withMarket`) donne `batch.market.flags` et rien
  d'autre de `market`. Sur un ancien fichier pré-décodé v3 en attente de
  reconstruction, une fenêtre qui coupe les trades d'un token dans une heure
  se lit depuis les données complètes (même résultat) ; sur un fichier v4,
  même les heures coupées et `withOrder` sont servis depuis les colonnes
  pré-décodées.
- `walletTrades` accepte `columns` (mêmes règles, lot réduit, moins d'octets
  comptés) mais n'est pas servi depuis les colonnes rapides.
- **Limite de lecture.** Un lot compte les octets de ses colonnes
  seulement (`readBytes`) : 4 colonnes de 8 octets au lieu de 138 octets par
  trade, environ 4 fois plus de trades lus pour la même limite.
- Un nom inconnu, ou `columns` qui n'est pas un tableau de chaînes :
  `invalid_argument`.

Mesuré sur une vraie journée (22 M trades), 500 tokens les plus actifs lus
sur 24 h, 4 fils, `columns: ["timeMs", "side", "trader", "tokenRaw",
"quoteRaw", "quoteMint"]` contre une lecture complète : CPU du service
7,4 s → 2,7 s à chaud (2,5 fois moins), durée 1,9 s → 0,8 s ; à froid
(cache disque vide) CPU 8,2 s → 3,3 s, durée 3,4 s → 1,9 s ; 3,7 fois moins
d'octets comptés.

Exemple : un backtest sur les tokens les plus actifs d'une journée.

```js
const COLS = ["timeMs", "side", "tokenRaw", "quoteRaw", "quoteMint"];
const SOL = "So11111111111111111111111111111111111111112";

export default defineProgram({
  functions: {
    backtest: async (ctx, { sinceMs, untilMs }) => {
      // Les 200 tokens au plus gros volume SOL de la fenêtre.
      const mints = [];
      for await (const page of ctx.data.volumeSearch({
        since: sinceMs / 1000, until: untilMs / 1000, limit: 200,
      })) {
        for (const item of page.items) mints.push(item.mint);
        break;
      }
      const results = [];
      for (const mint of mints) {
        let position = 0n, cost = 0n, pnl = 0n, last = null;
        const trades = ctx.data.tokenTrades(mint, { sinceMs, untilMs, allowPartial: true, columns: COLS });
        for await (const b of trades) {
          const sol = b.addresses.indexOf(SOL);
          for (let i = 0; i < b.length; i++) {
            if (b.quoteMint[i] !== sol) continue;
            // Prix d'exécution : quoteRaw / tokenRaw (montants exacts).
            last = [b.quoteRaw[i], b.tokenRaw[i]];
            if (b.side[i] === 0 && position === 0n) {
              position = b.tokenRaw[i]; cost = b.quoteRaw[i];
            } else if (b.side[i] === 1 && position > 0n) {
              pnl += (position * b.quoteRaw[i]) / b.tokenRaw[i] - cost;
              position = 0n;
            }
          }
        }
        results.push({ mint, pnlLamports: String(pnl), open: position > 0n });
      }
      results.sort((a, b) => (BigInt(b.pnlLamports) > BigInt(a.pnlLamports) ? 1 : -1));
      return results.slice(0, 20);
    },
  },
});
```

### Plusieurs tokens d'un coup (`tokenTradesMany`)

Un backtest sur beaucoup de tokens lit d'habitude token après token
(`for (const mint of mints) for await (const b of tokenTrades(mint, …))`).
L'historique est rangé **par heure** : cette boucle relit les mêmes fichiers
d'heure une fois par token, par petits morceaux dispersés. Quand le disque
est froid, c'est l'attente du disque qui domine. `tokenTradesMany` lit les
mêmes trades **heure par heure** : chaque heure est ouverte une seule fois
pour tous vos tokens, ses morceaux lus ensemble, et l'heure suivante est
déjà demandée au disque pendant que votre code traite celle-ci.

```ts
ctx.data.tokenTradesMany({
  tokens: ["mintA", "mintB", …],      // tous sur la même fenêtre…
  sinceMs, untilMs,
  // …ou une fenêtre par token (sinceMs/untilMs absents : ceux du dessus) :
  // tokenWindows: [{ mint, sinceMs?, untilMs? }, …],
  columns: ["timeMs", "side", "tokenRaw", "quoteRaw", "quoteMint"],
  // et les mêmes options que tokenTrades : side, allowPartial, with*…
})
```

- **Les mêmes lots.** Chaque lot est exactement celui que
  `tokenTrades(token, sa fenêtre)` rend pour cette heure (mêmes colonnes,
  mêmes valeurs, même `complete`, `skipped` et `addresses`), avec en plus
  `token` (le mint) et `tokenIndex` (sa place dans `tokens` ou
  `tokenWindows`). Les lots d'un token, mis bout à bout, sont ceux de sa
  propre lecture. Mêmes octets comptés (`readBytes`).
- **L'ordre.** Par `hour` croissante, puis dans l'ordre de vos tokens. Un
  mint peut apparaître deux fois (deux fenêtres) : deux suites de lots.
- **Rapide avec les colonnes rapides.** Avec seulement des
  [colonnes rapides](#ne-lire-que-certaines-colonnes-columns) de la première
  liste (pas `pool` ni les autres colonnes v4) et sans option `with*` (ni
  `withOrder`, ni `withTx`), la lecture se fait heure par heure comme décrit. Sinon elle reste
  juste (mêmes lots, même ordre) mais lit chaque token comme `tokenTrades`
  (aucun gain), en gardant d'avance au plus 32 Mo de lots (un lot de plus
  est relu quand vient son tour). `marketColumns` n'est pas accepté
  (`invalid_argument`) : lisez ces tokens avec `tokenTrades`.
- **Vérifié d'abord.** La couverture de chaque fenêtre est vérifiée au
  premier `next()` : un trou de couverture (`partial_coverage`) ou
  `history_preparing` arrivent avant le premier lot. Seule exception, comme
  avec `tokenTrades` : sans `allowPartial`, une heure qui contient des
  opérations rejetées donne `partial_coverage` au moment de son lot, donc
  possiblement au milieu de la lecture (les lots d'avant sont déjà livrés).
- **Une photo prise au départ.** La lecture porte sur les heures telles
  qu'elles sont au premier `next()` : une heure scellée ou ouverte après ce
  moment n'est pas lue (relancez une lecture pour la voir). Une heure
  scellée de nouveau entre-temps est lue telle qu'elle est maintenant.
- **Limites.** 1 à 5 000 tokens par lecture ; 8 lectures ouvertes à la fois
  au plus par exécution (sortir de la boucle par `break`, une erreur ou la
  fin de la lecture la ferment). Mêmes limites de lecture
  (`read_limit`, temps de lecture) que `tokenTrades` ; une lecture longue
  s'arrête entre deux morceaux de travail quand le temps de lecture est
  épuisé. La mémoire du service reste bornée, par lecture ouverte : la liste
  des heures où chaque token a des trades, un groupe de tokens d'une heure à
  la fois (260 000 trades au plus) et, hors colonnes rapides, 32 Mo de lots
  lus d'avance au plus.
- **En local**, `zyrk dev` lit chaque token dans son export, comme
  `tokenTrades` : exportez chaque token sur sa fenêtre.

Mesuré à froid (cache disque vidé avant chaque essai) sur une vraie journée
(24 h, environ 1 M de trades par heure), les tokens au plus gros volume SOL
lus avec 6 colonnes rapides, sur un seul fil comme un programme, médiane de
3 à 5 essais sur une machine chargée :

| Tokens | Boucle `tokenTrades` | `tokenTradesMany` | Disque lent simulé (1 ms par lecture absente du cache) |
| ------ | -------------------- | ----------------- | ------------------------------------------------------- |
| 20     | 0,38 s               | 0,29 s            | 0,66 s → 0,34 s                                         |
| 200    | 2,9 s                | 1,8 s             | 6,5 s → 3,1 s                                           |
| 1 000  | 6,5 s                | 4,3 s             | 27,8 s → 5,5 s                                          |

Mêmes octets lus sur le disque dans les deux cas : le gain vient de lectures
groupées et lancées à l'avance au lieu d'attentes une par une. Il grandit
quand le disque est lent et avec le nombre de tokens.

Le backtest ci-dessus, en une lecture :

```js
const results = new Map(); // mint -> { position, cost, pnl }
for await (const b of ctx.data.tokenTradesMany({ tokens: mints, sinceMs, untilMs, allowPartial: true, columns: COLS })) {
  let r = results.get(b.token);
  if (!r) results.set(b.token, (r = { position: 0n, cost: 0n, pnl: 0n }));
  const sol = b.addresses.indexOf(SOL);
  for (let i = 0; i < b.length; i++) {
    if (b.quoteMint[i] !== sol) continue;
    if (b.side[i] === 0 && r.position === 0n) {
      r.position = b.tokenRaw[i]; r.cost = b.quoteRaw[i];
    } else if (b.side[i] === 1 && r.position > 0n) {
      r.pnl += (r.position * b.quoteRaw[i]) / b.tokenRaw[i] - r.cost;
      r.position = 0n;
    }
  }
}
```

### Ordre réel on-chain (`withOrder`)

Le fournisseur ne donne ni l'index de la transaction dans le bloc ni l'ordre
dans la transaction, et son ordre de lignes n'est pas celui de la chaîne :
dans un même slot, une paire de lignes voisines sur quatre est inversée entre
pools différents (mesure du 7 novembre, voir `docs/ORDER.md`). Avec
`withOrder: true`, chaque lot porte `order` et arrive trié par
`(slot, txIndex, eventIndex, line, op)` ; `line`/`op` gardent l'identité
fournisseur.

Ce qui est garanti :

- **l'ordre à l'intérieur d'un token est exact** (celui du fournisseur, 0
  erreur mesurée sur 226 054 paires) ;
- **entre tokens différents d'un même slot, l'ordre est celui du
  fournisseur** : stable et déterministe (même lecture, même ordre), mais pas
  celui de la chaîne ;
- l'ordre complet de la chaîne (`txIndex`, `eventIndex`) est **optionnel** :
  le service ne le calcule que si on l'active (source SQD). Sans lui,
  `txIndex`/`eventIndex` sont inconnus, le lot garde l'ordre ci-dessus, et
  un replay marque ces événements `orderFallback: true`. Les trades
  fantômes (`notFinalized`) sont marqués **dans les deux cas**, environ une
  minute après le scellement de l'heure.

| Champ               | Type           | Sens                                                                                       |
| ------------------- | -------------- | ------------------------------------------------------------------------------------------ |
| `order.txIndex`     | `Uint32Array`  | index de la transaction dans son bloc (votes compris, comme `getBlock`) ; `NO_TX_INDEX` si inconnu |
| `order.eventIndex`  | `Uint16Array`  | rang de l'événement Pump.fun/PumpSwap du trade dans sa transaction, ordre d'exécution ; `NO_EVENT_INDEX` si inconnu |
| `order.blockTimeMs` | `Float64Array` | heure du bloc donnée par la chaîne, en ms (précision 1 s) ; `NaN` si inconnue              |
| `order.flags`       | `Uint8Array`   | `OrderFlag` : `known`, `bySignature`, `ambiguous`, `amountDiffers`, ou la raison d'un ordre inconnu |

- `(slot, txIndex)` désigne une transaction de façon unique : deux trades qui
  l'ont en commun sont dans la même transaction (bundle, routeur).
- `ambiguous` : un trade identique (même slot, pool, trader et montants) est
  dans une autre transaction du slot ; lequel est lequel n'est pas certain.
  Leur contenu est le même, seul leur rang l'un par rapport à l'autre l'est.
- `notFinalized` : la chaîne finalisée n'a **aucun bloc** à ce slot (slot
  sauté, fork abandonné). Le fournisseur a publié un trade qui n'a pas eu
  lieu : écartez-le d'un backtest (74 lignes sur l'heure du 7 novembre 13 h).
  Souvent, la même transaction a atterri pour de bon quelques slots plus
  loin sans que le fournisseur l'envoie : le service la rajoute depuis la
  chaîne (ci-dessous), à son vrai slot. Écarter `notFinalized` ne fait donc
  pas perdre le trade réel.
- **Trades réparés depuis la chaîne.** Quelques trades que le fournisseur n'a
  jamais envoyés (transactions ré-atterries après un slot sauté, premier
  trade de chaque mint froid au redémarrage du fournisseur du 21 novembre
  ~14:44:57 UTC) sont reconstruits depuis la chaîne et ajoutés à leur heure.
  Quand le trade réparé est la version finalisée d'un trade fantôme (même
  signature, même pool, autre slot), le fantôme est retiré de l'heure au
  rescellement : on ne lit plus qu'un trade, au bon slot.
  Ils se lisent comme les autres : mêmes champs, mêmes montants, même ordre
  (`txIndex`/`eventIndex` une fois l'heure ordonnée). Leur ligne brute porte
  `"_repairedFrom": "chain"`. Leur `timestamp` est estimé depuis les autres
  trades du même bloc (quelques dizaines de ms près) et leur `priceUsd` sur le
  cours SOL/USD d'un trade voisin. Quand une heure reçoit de tels trades elle
  est rescellée : un curseur sur elle reçoit `409 cursor_expired`, comme pour
  toute réparation.
- Un trade d'ordre inconnu garde son slot et passe **après** les trades connus
  de son slot. L'heure ouverte (`source: "live"`) et une heure pas encore
  ordonnée ont `unknownNotCovered` : l'ordre arrive quelques minutes après le
  scellement de l'heure.
- Deux lots consécutifs peuvent se chevaucher de quelques slots (le
  fournisseur range un trade à sa réception) : pour un ordre exact à travers
  les heures, triez avec `compareChainOrder(a, i, b, j)`.

### Un seul ordre, toujours le même

Toute lecture (lots, API HTTP, replay du service, replay local, livraisons en
direct) suit un **ordre total** : dans un lot, `(line, op)` (ordre
fournisseur) ; avec `withOrder`, `(slot, txIndex, eventIndex, line, op)`,
`line`/`op` départageant toujours ; entre lots, `hour` croissante (replays :
heure par heure, événement de pool après les trades de sa ligne). Deux
lectures ou replays identiques donnent les mêmes octets, quels que soient les
threads, le processus ou le découpage des blocs (tests
`reads_are_byte_identical_across_threads_readers_and_layouts`,
`identical_replays_match_and_a_new_sidecar_is_not_hidden_by_the_cache`).

**Le seul changement légitime** : une heure qui reçoit plus tard son
`order.t2` (quelques minutes après son scellement) passe de l'ordre
fournisseur à l'ordre de la chaîne. On le voit à `order.flags`
(`unknownNotCovered` = pas encore d'`order.t2`), au champ `ordered` des
heures d'un replay et à `orderFallback: true` sur ses événements. Un replay
déjà préparé n'est **jamais** resservi après ce changement (la préparation
est liée aux fichiers `order.t2`/`tx.t2` de l'heure) ; un curseur pris au
milieu d'une heure dont l'ordre arrive entre deux pages répond
`cursor_expired` (relancer le replay) plutôt que de mélanger les deux
ordres.

### Transactions (`withTx`)

Avec `withTx: true`, chaque lot porte `tx` : les trades **de la même
transaction** (achat routé par deux pools, transaction à plusieurs
opérations) ont le même `tx.id`. Il est gardé après la suppression des
signatures (2 h).

| Champ      | Type          | Sens |
| ---------- | ------------- | ---- |
| `tx.id`    | `Uint32Array` | identifiant de la transaction dans l'heure (la `line` de sa première ligne) ; `NO_TX_ID` si inconnu |
| `tx.index` | `Uint16Array` | rang du trade dans sa transaction (voir `flags`) ; 65535 si inconnu |
| `tx.flags` | `Uint8Array`  | `TxFlag` : `bySignature` 1, `byChain` 2, `chainIndex` 4, `providerIndex` 8, `unknown` 16 |

- `(hour, tx.id)` désigne une transaction : `sameTransaction(a, i, b, j)`.
  Exemple : un achat routé, lignes 120 et 121 de l'heure → les deux trades
  ont `tx.id = 120`, `tx.index` 1 puis 3.
- Regroupement par `(signature, slot)` (au scellement, en direct, depuis
  l'archive), sinon par `(slot, txIndex)` d'un `order.t2` complet ; sans
  l'un ni l'autre, `unknown`. Une ligne rejoint sa transaction dans les
  65 536 lignes qui suivent la première (le fournisseur les envoie
  ensemble). Le slot compte : après un slot sauté, PumpAPI peut envoyer une
  transaction deux fois, la ligne fantôme du slot sauté puis la copie
  ré-atterrie à un autre slot, même signature. Les deux lignes sont gardées,
  chacune avec son propre `tx.id` : la vraie ne prend plus celui du fantôme
  (avant décembre 2026, des secondes plus tôt). Le fantôme est marqué
  `notFinalized` (`order.flags`) une fois l'heure ordonnée : écartez-le d'un
  backtest (voir [ORDER.md](ORDER.md)).
- **Stabilité** : `tx.id` est stable tant que l'heure n'est pas rescellée.
  Un rescellement (réparation, patch `chain-backfill`, nouvel import de
  l'archive) ou un nouveau calcul de `tx.t2` peut le changer (lignes
  retirées ou ajoutées, nouvelle règle de regroupement) : ne le gardez pas
  d'une lecture à l'autre comme identifiant durable, relisez l'heure
  (comme `ord`, `409 cursor_expired` en replay).
- `tx.index` : rang exact on-chain (`chainIndex`, l'`eventIndex`) quand
  l'ordre complet est connu ; sinon **ordre du fournisseur**
  (`providerIndex`), qui range les événements d'une transaction par type
  (transferts, trades, liquidité, frais) : pas exact. Mesuré sur 6 heures
  réelles ordonnées : il suit la chaîne pour 99,94 % des paires de trades
  consécutifs d'une même transaction (239 253 / 239 393), 99,70 % entre pools
  différents (46 681 / 46 821), 99,93 % des transactions entières. L'ordre
  complet étant optionnel, la plupart des heures ont `providerIndex`.
  Comparez des `index` de même bit, sinon `(line, op)`.
- En direct, le même `id` que l'heure scellée (`operation.tx` des
  livraisons : `{id, index, flags}`, noms des bits).
- Heures scellées avant : `history2 upgrade-hours` (ou `tx-hours`) calcule
  `tx.t2` depuis `sigs.bin` s'il existe encore, ou un `order.t2` complet ;
  `history2 names-from-archives` le calcule depuis l'archive PumpAPI, dans
  le même téléchargement que les noms. Sinon `unknown`. Les heures scellées
  avant la règle `(signature, slot)` gardent leur `tx.t2` jusqu'à leur
  prochain rescellement ; `history2 names-from-archives --force --hours
  <heures>` le recalcule sans rescellement (rien n'est rescellé d'office).
- Coût : `tx.t2` ≈ 0,03 octet par ligne (18 à 36 Ko par heure mesurés), soit
  ~18 Mo à 30 jours et ~36 Mo à 60 jours. Lecture : +1 % (`withTx`) à +10 %
  (`withOrder` + `withTx`) sur 50 tokens actifs d'une heure réelle.

### État du pool, frais et événements (`withMarket`, `withEvents`)

Avec `withMarket: true`, chaque lot porte `batch.market`, une colonne par champ
(entrée `i` = trade `i`). Sans l'option, ces champs ne sont ni décodés ni
envoyés : une lecture normale ne coûte rien de plus.

| Champ                                         | Type             | Sens                                                                     |
| --------------------------------------------- | ---------------- | ------------------------------------------------------------------------ |
| `tokenReserve`, `quoteReserve`                | `BigUint64Array` | réserves réelles du pool, entiers bruts, **après la ligne** du trade     |
| `virtualTokenReserve`, `virtualQuoteReserve`  | `BigUint64Array` | pumpfun : réserves virtuelles totales de la courbe (celles du produit constant), après la ligne ; pumpswap : montant **ajouté** à la réserve réelle, valeur **d'avant** le trade, souvent un seul côté (voir la réserve effective plus bas) ; chaque côté vaut 0 si son bit est absent, y compris quand le fournisseur l'envoie **négatif** |
| `poolFeeBps`, `routeFeeBps`, `holderRewardsBps` | `Float64Array` | `poolFeeRate`, `solRouteFeeRate`, `holderRewardsRate` × 10 000           |
| `creatorFeeRecipient`, `signer`               | `Int32Array`     | index dans `addresses` (créateur payé par la courbe, signataire), `-1`   |
| `priorityFeeRaw`                              | `BigUint64Array` | frais de priorité en lamports (`2n**64n-1n` si absent)                   |
| `flags`                                       | `Uint16Array`    | bits `MarketFlag` (ci-dessous)                                           |
| `event`                                       | `Uint8Array`     | `MarketEvent` : `0` pour un trade                                        |
| `virtualTokenReserveSigned`, `virtualQuoteReserveSigned` | `BigInt64Array` | les mêmes réserves virtuelles **avec leur signe**, `0n` si absentes. **Seulement si la lecture les nomme dans `columns`** (`withMarket` seul ne les envoie pas : aucune lecture existante ne coûte plus). Un côté est présent si son bit est posé (même valeur que la colonne sans signe) ou s'il est négatif (la colonne sans signe vaut alors `0n`, bit absent) |

**Réserves virtuelles négatives.** Le fournisseur envoie des réserves
virtuelles négatives : on-chain, PumpSwap « gare » une partie des frais dans
le coffre SOL et baisse d'autant `virtual_quote_reserves`. Sur 24 heures
locales (2026-11-06 16 h → 11-07 15 h, 22,0 millions de trades),
`virtualQuoteInPool` est négatif sur 342 752 trades et `virtualTokensInPool`
sur 4 876 310 (la plupart des trades des pools inversés). Les colonnes sans
signe et leurs bits ne changent pas (valeur absente, comme avant) ; la valeur
se lit dans `market.virtualTokenReserveSigned` / `virtualQuoteReserveSigned` :

```ts
for await (const b of ctx.data.tokenTrades(mint, {
  sinceMs, untilMs, withMarket: true,
  // `columns` limite aussi les colonnes de base : nommez celles qu'il vous faut.
  columns: ["side", "quoteRaw", "market.virtualQuoteReserveSigned"],
})) { /* b.market.virtualQuoteReserveSigned[i] : bigint, peut être < 0n */ }
```

Les opérations (livraisons, `operation.market`) portent
`virtualTokenReserveSignedRaw` / `virtualQuoteReserveSignedRaw` (texte,
négatif possible, `null` si absent ; absents des serveurs plus anciens et des
rejeux locaux d'exports sans les colonnes signées). Les exports locaux les
gardent quand l'export les nomme (`--columns`).

**Ce que valent les champs PumpSwap** (heure 2026-11-07 12 h jointe à la
chaîne, 340 294 trades des pools normaux, `research/pumpswap-chain`) :

- `quoteRaw` : ce que le trader a vraiment payé (achat) ou reçu (vente),
  frais compris (voir « Montants : une seule règle » ; au moment de cette
  mesure, une vente valait encore le montant brut avant frais).
- `quoteReserve` : réserve on-chain **d'avant** le trade + `quoteRaw` (achat)
  ou − `quoteRaw` (vente), 98,3 % : l'état **après** le trade, **frais
  ignorés**. La ligne suivante repart de la vraie réserve : l'écart entre
  deux lignes = les frais du trade précédent.
- `virtualQuoteReserve` (et sa version signée) : valeur **d'avant** le trade
  (égale à l'événement on-chain, 331 603 sur 331 603), peut être négative.
- La répartition des frais (LP / protocole / créateur / buyback, frais
  « garés » ou non) n'est pas fournie : aucune réserve exacte d'après le
  trade ne se calcule depuis la seule ligne.

**Réserve SOL effective (réelle + virtuelle).** C'est elle qui s'enchaîne
on-chain (667 579 paires sur 667 579). Avant un trade :
`quoteReserve − flux + virtualQuoteReserveSigned`, le flux étant ce que le
pool a reçu (achat, +) ou donné (vente, −) **avant frais** (ligne à plusieurs
opérations : tout le flux quote de la ligne). Depuis la règle unique des
montants, `quoteRaw` est le montant réel : une vente a fait sortir du pool
`quoteRaw` plus les frais du pool (`quoteRaw × 10 000 / (10 000 − poolFeeBps)`
à 2 lamports près) ; un achat y a fait entrer `quoteRaw` (instruction
`buy_exact_quote_in`) ou `quoteRaw` moins les frais (instruction `buy`), la
ligne ne dit pas laquelle (mesures ci-dessous faites quand `quoteRaw` d'une
vente était encore le montant brut). Après
le trade : c'est la réserve effective **d'avant** la ligne suivante du même
pool (exacte sur 98,85 % des trades de l'heure 12 h ; inconnue pour le
dernier trade d'un pool tant qu'il n'y en a pas d'autre). L'ancienne formule
`quoteReserve + virtualQuoteReserve` mélange deux instants : elle n'est
juste que sur 1,2 % des trades (erreur ≤ les frais du trade). Le prix du
fournisseur (`price`) est exactement `(quoteReserve + virtualQuoteReserve) /
tokenReserve` (pools normaux), `quoteReserve / (tokenReserve +
virtualTokenReserve)` (inversés), `virtualQuoteReserve / virtualTokenReserve`
(courbe pump.fun), avec les valeurs signées : c'est un prix « fournisseur »
(frais ignorés, virtuelle d'avant), pas le prix du pool après le trade. Ce
service ne publie pas de réserve effective ni de prix du pool calculés :
calculez-les comme ci-dessus.

**Convention unique : les réserves sont l'état du pool après la ligne du
fournisseur.** Mesuré sur une heure réelle (812 567 lignes) en enchaînant les
lignes d'un même pool : la réserve en tokens d'une ligne est celle de la
précédente moins les tokens achetés plus les tokens vendus dans 100 % des
paires sur la courbe pumpfun (126 691 sur 126 692) et sur les pools pumpswap
créés par pump (366 187 sur 366 187). Sur les pools pumpswap « custom »
(créés hors pump), elle ne s'enchaîne que dans 0,4 % des cas. La cause est
connue ([audits/custom-pools](../audits/custom-pools/README.md)) : ces pools
sont inversés on-chain (SOL en base, token en quote), donc PumpSwap prend ses
frais en tokens, et le fournisseur calcule la réserve sans eux. L'écart est
exactement les frais de la ligne précédente (+0,25 % après un achat, −0,05 %
après une vente). Ce ne sont pas des frais de transfert Token-2022. Sur ces
pools, un achat rapportait aussi 0,30 % de tokens de moins que `tokenAmount` ;
depuis la règle unique, `tokenAmount` d'un achat est ce que le trader reçoit
(frais LP et protocole déduits).
Ces lignes portent `invertedPool` (repérées par `virtualTokensInPool` présent
et `virtualQuoteInPool` absent), et la vérification de l'enchaînement ajoute
ces frais : après un achat de X, `ceil(X × 25 / 10 000)` tokens de plus restent
dans le pool ; après une vente de X, `ceil(y × (frais − 25) / 10 000)` en
sortent (y = montant avant frais), à ±2 unités brutes près. Mesuré sur deux
heures réelles : l'enchaînement des pools inversés passe de 0,4 % à 78–80 %
(92–94 % des lignes à une opération ; les lignes à plusieurs opérations de ces
pools ne s'enchaînent toujours pas), et l'ensemble de pumpswap de 57 % à
90–92 %. La réserve publiée reste celle du fournisseur, volontairement : c'est
la réserve du pool avant le dernier trade de la ligne (lue dans l'événement
PumpSwap), plus ou moins le montant de ce trade, sans ses frais. Les frais des
trades précédents de la même transaction y sont déjà. Pour retrouver la vraie
réserve (unités brutes, frais du pool F = 30 points de base : LP 25 +
protocole 5) :

- après un achat, avec G le montant brut sorti du pool (depuis le
  2026-11-21 14:44:57 UTC, `tokenAmount` est le net reçu :
  N = G − ceil(G × 25 / 10 000) − ceil(G × (F − 25) / 10 000)) :
  vraie réserve = `tokenReserve + ceil(G × 25 / 10 000)` (+25 points de base) ;
- après une vente, avec y le montant avant frais et
  P = ceil(y × (F − 25) / 10 000) : vraie réserve = `tokenReserve − P`
  (−5 points de base).
- Pool sans destinataire des frais de protocole : la moitié de ces frais
  (`buyback_fee`) reste dans le pool. L'écart devient +27,5 points de base
  après un achat (`+ floor(ceil(G × (F − 25) / 10 000) / 2)` en plus) et
  −2,5 après une vente (`floor(P / 2)` au lieu de `P`). La ligne ne dit pas
  si le pool a un destinataire ; c'est fixe par pool, à déduire des écarts
  observés.

Tolérance ±2 unités brutes. Vérifié sur la chaîne le 2026-12-01 (solde du
compte de tokens du pool après la transaction) sur 13 208 lignes d'une heure
réelle : +25,08 / +27,58 points de base après un achat, −4,99 / −2,49 après
une vente.

Depuis (`research/pumpswap-chain`, jointure à la chaîne) : la réserve du
fournisseur d'une ligne à plusieurs opérations inclut les frais de toutes ses
opérations **sauf la dernière** ; une vente vaut soit le total payé (`x`,
instruction `buy_exact_quote_in` : les frais protocole sortent), soit le
montant avant frais (instruction `buy` : les frais LP de `x` restent) ; et
quand le pool n'a pas de destinataire des frais protocole, la moitié de ces
frais (le « buyback ») reste dans le pool. Le fournisseur ne dit ni
l'instruction ni le destinataire : `chainBreak` accepte chacune de ces
valeurs (±2 unités par frais), et l'arrondi des réserves au-delà de 2^53 (le
fournisseur les écrit en flottants 64 bits). Sur les 24 heures locales
(21,2 millions de lignes avec réserves) : `chainBreak` passe de 5,21 % à
0,095 % des lignes vérifiées ; pools inversés à une opération 7,25 % → 0,16 %,
à plusieurs opérations 100 % → 1,52 %, pools normaux 0,060 % → 0,001 %,
courbe pump.fun 0,003 % (inchangé).

**`chainBreak` ne contrôle que la réserve en tokens.** La réserve SOL est
vérifiée à part (`quoteChainBreak`) : sur PumpSwap, `quoteReserve` ignore les
frais, donc la réserve SOL réelle « ne s'enchaîne pas » sur 97,9 % des paires
des pools normaux sans que rien ne manque. `quoteChainBreak` contrôle la
réserve effective d'avant chaque ligne (voir plus haut) : elle doit valoir
celle de la ligne précédente du pool plus son flux quote, à ses frais
possibles près. Le pool bouge du montant **avant frais** alors que `quoteRaw`
est le montant réel : chaque trade est lu des deux façons (montant réel, ou
montant avant les frais du pool ; sur la courbe aussi avant les seuls frais
protocole) et la ligne n'est une rupture que si aucune lecture ne tombe juste (`quoteRaw × max(poolFeeBps, routeFeeBps) / 10 000`, arrondi
au-dessus, + 2 ; plus les frais des opérations de la ligne sauf la dernière
pour une ligne à plusieurs opérations ; aucune tolérance de frais sur un pool
inversé, dont le côté SOL ne paie pas de frais : 0 % de sauts sur l'heure
12 h). Sur la courbe pump.fun, `quoteReserve`
doit valoir celle de la ligne précédente plus le flux quote de la ligne, à 2
unités brutes par trade près (arrondis des frais ; 100 % des paires de
l'heure 12 h). Flux quote : achat et liquidité
ajoutée `+quoteRaw`, vente et liquidité retirée `−quoteRaw`. Même portée que
`chainBreak` (lectures de token, tous côtés). Sur les 24 heures :
`quoteChainBreak` sur 0,190 % des lignes des pools normaux à une opération
(au lieu de 97,9 % de réserves SOL « fausses »), 0,27 % à plusieurs
opérations, 0,001 à 0,002 % des pools inversés, 0,011 % de la courbe ; ce
sont les vrais sauts (`SweepPoolFee`, `BoostBuyAndBurn` que le fournisseur ne
transmet pas, lignes manquantes).

**Après le changement du 2026-11-21.** Lus avec les montants du fournisseur,
les contrôles signalaient depuis 14:44:57 UTC une rupture sur 91–93 % des
trades de la courbe (`quoteChainBreak`), 46 % des ventes PumpSwap, 100 % des
achats des pools inversés (`chainBreak`). Avec la règle unique (mesuré sur
167 398 lignes réelles de 14 h 30 à 15 h 10, avant et après le changement) :
au plus 0,01 % sur la courbe et les pools normaux, 0,13 % des achats et
0,57 % des ventes des pools inversés vérifiés, comme avant le changement. Une
ligne à plusieurs opérations d'un pool inversé envoyée depuis le changement
(achat puis vente d'un même bot) a une réserve en tokens qu'aucune lecture
des frais n'explique encore : elle et la ligne suivante du pool sont
`chainUnchecked` (environ 40 % des trades de ces pools depuis le changement ;
leur côté SOL reste contrôlé).

**Tous les indicateurs, les deux colonnes.** Deux colonnes `flags` distinctes :
`market.flags` (`Uint16Array`, `MarketFlag`) et `order.flags` (`Uint8Array`,
`OrderFlag`, mêmes valeurs que `order.t2`). Une valeur n'a de sens que dans sa
colonne ; à l'intérieur d'une colonne, aucun bit n'est partagé.

| Colonne        | Bit                 | Valeur | Sens                                                                                       |
| -------------- | ------------------- | -----: | ------------------------------------------------------------------------------------------ |
| `market.flags` | `reserves`          |      1 | `tokenReserve`/`quoteReserve` présents                                                     |
| `market.flags` | `virtualReserves`   |      2 | les **deux** réserves virtuelles présentes (les fichiers exportés avant les bits 1024/2048 n'ont que celui-ci ; le SDK leur ajoute les deux bits, mais un pool à un seul côté n'y a aucun bit : `zyrk export` télécharge à nouveau ces heures, et un test local qui les lit avertit) |
| `market.flags` | `multiOpRow`        |      4 | ligne à plusieurs opérations (achat + vente…) : réserves après **toute** la ligne          |
| `market.flags` | `chainBreak`        |      8 | lecture de token : la ligne précédente du pool, plus ce trade, ne donne pas cette réserve **en tokens** (la réserve SOL : `quoteChainBreak`) |
| `market.flags` | `chainUnchecked`    |     16 | rien avant dans le lot pour vérifier (premier du pool dans l'heure, lecture de wallet, événement), achat de pool inversé sans `poolFeeRate` ou ligne après lui, ligne de pool inversé à tant d'opérations que ses frais possibles font plus de 256 sommes, ou ligne de pool inversé à plusieurs opérations envoyée depuis le 2026-11-21 14:44:57 UTC et la ligne qui la suit |
| `market.flags` | `creatorInitialBuy` |     32 | achat initial du créateur, fait par la ligne `create` du token                             |
| `market.flags` | `cashback`, `mayhem`| 64, 128 | `cashbackEnabled`, `mayhemMode` de la ligne                                               |
| `market.flags` | `feeWithoutToken`   |    256 | distribution de frais **sans token** (frais créateur du coffre, `mint` vide) ; aucune lecture ne rend ces lignes aujourd'hui : bit réservé à une lecture des destinataires de frais |
| `market.flags` | `invertedPool`      |    512 | pool pumpswap inversé on-chain (token en quote) : frais pris en tokens ; `tokenRaw` d'un achat = tokens reçus, frais déduits |
| `market.flags` | `virtualTokenReserve` |  1024 | `virtualTokenReserve` présent (même sans l'autre côté)                                   |
| `market.flags` | `virtualQuoteReserve` |  2048 | `virtualQuoteReserve` présent (même sans l'autre côté ; pumpswap des pools créés par pump.fun) ; absent quand la valeur est négative |
| `market.flags` | `quoteChainBreak`   |   4096 | lecture de token : la réserve SOL effective ne suit pas la ligne précédente du pool (voir plus haut) |
| `market.flags` | `quoteChainUnchecked` | 8192 | pas de contrôle SOL : toute ligne `chainUnchecked`, réserve virtuelle quote donnée d'un seul côté de la paire, ligne PumpSwap précédente sans taux de frais ; lignes des exports faits avant ce bit |
| `order.flags`  | `known`             |      1 | `txIndex` et `eventIndex` connus                                                           |
| `order.flags`  | `bySignature`       |      2 | joint par la signature (heure récente)                                                     |
| `order.flags`  | `ambiguous`         |      4 | une ligne identique est dans une autre transaction du slot                                 |
| `order.flags`  | `amountDiffers`     |      8 | un montant de la ligne n'est celui d'aucun événement joint                                 |
| `order.flags`  | `unknownNoMatch`    |     16 | bloc lu, aucune transaction ne correspond                                                  |
| `order.flags`  | `unknownNotCovered` |     32 | pas d'ordre de chaîne (heure ouverte, heure pas contrôlée, ou finalité seule)              |
| `order.flags`  | `unknownNoKey`      |     64 | rien à joindre (pas de slot, ni opération ni action avec un événement de chaîne)           |
| `order.flags`  | `notFinalized`      |    128 | aucun bloc finalisé à ce slot : trade fantôme, à écarter                                   |

`order.flags` utilise ses 8 bits : un nouvel indicateur d'ordre demandera une
colonne plus large (nouvelle version d'`order.t2`).

**Frais et `quoteAmount`.** `quoteAmount` est ce que le trader a vraiment
payé ou reçu, **frais compris**, sur la courbe comme sur PumpSwap (voir
« Montants : une seule règle » : changé le 2026-11-21, données plus anciennes
converties). Le montant qui entre dans le pool ou en sort est donc
`quoteAmount` moins les frais (achat) ou plus les frais (vente). Sur la
courbe : frais = protocole `ceil(n × 95 / 10 000)` + créateur
`ceil(n × 30 / 10 000)` du montant `n` entré ou sorti de la courbe, et la
réserve en quote varie exactement de `n`. Le fournisseur ne donne qu'un taux
total (`poolFeeRate`) : la répartition protocole / créateur / LP de PumpSwap
n'est pas stockée.

**Événements (`withEvents: true`).** Les lignes de type `side === Side.event`
(2) sont des événements, avec `op = 65535` et leur nature dans `market.event` :
`migrate` (1, le token quitte sa courbe : `pool` est le nouveau pool pumpswap,
réserves du nouveau pool), `createPool` (2), `add` (3) et `remove` (4)
(liquidité, pools PumpSwap et Meteora DAMM v2 : `trader` le fournisseur de
liquidité (aucun si les opérations de liquidité de la ligne en ont
plusieurs), montants non signés du total de toutes les opérations de
liquidité de la ligne (un « zap » Meteora peut en lister deux ; les trades de
la même ligne n'y comptent pas), réserves après ; un changement d'un seul côté a 0 de l'autre côté.
Depuis novembre 2026 le fournisseur envoie une ligne `changeLiquidity` aux
montants signés, lue `add` ou `remove` selon le signe (côté token si les
signes diffèrent, jamais vu sur ces pools), et jusqu'au 1er décembre 2026
aussi l'ancienne ligne `add`/`remove` de la même transaction : un seul
événement par changement, à la `line` de la première ; un `id` pris dans ces
heures avant cette règle désigne la ligne suivante),
`create` (5, `market.signer` a signé la création, `market.creatorFeeRecipient`
est le créateur nommé par la courbe ; ils diffèrent pour 17 % des créations).
Une lecture de token donne tous les événements du mint ; une lecture de wallet
donne **les tokens que ce wallet a créés**, avec ou sans achat initial.

**Les créations d'un wallet.** Lisez le wallet avec `withEvents: true` et sans
`side` : chaque token qu'il a créé (il a signé la création) est une ligne
`side === Side.event`, `market.event === MarketEvent.create`, `trader` à `-1`
et `market.signer` le wallet. L'achat initial est la ligne d'achat de la même
`line` (bit `creatorInitialBuy`). Sans `withEvents`, seul cet achat est là, et
15 % des tokens sont créés sans achat initial (45 359 créations sur 24 heures
locales, 6 842 sans achat) : ils n'apparaissent alors pas du tout. C'est la
majorité des tokens cotés dans un autre token : 118 de leurs 203 créations de
l'heure 12 h du 7 novembre sont sans achat initial (58 %, contre 25 sur 300
en SOL), toutes signées par le créateur (qui fait aussi l'achat initial
quand il y en a un) ; avec `withEvents`, la lecture du créateur les rend
toutes (150 sur 150 vérifiées scellées, 100 sur 100 dans l'heure ouverte,
index partagé et instantané). Avec
`side: "buy"`, les lignes de création sont écartées. Vérifié sur une copie
locale de 24 heures réelles (index des jours construit) : pour 220 créateurs
(dont ceux qui ont le plus de créations, jusqu'à 717), la lecture de wallet
rend exactement les créations signées présentes dans les blocs, avec et sans
`withOrder`/`withTx`. Le créateur nommé par la courbe
(`market.creatorFeeRecipient`) diffère du signataire dans 10 % des créations
de l'heure 12 h du 7 novembre (127 sur 1 224), mais c'est presque toujours une
adresse de programme (126 sur 127 hors de la courbe ed25519), pas un wallet :
la lecture de ce compte ne rend pas la création.

**Tokens cotés hors SOL.** Un token dont le pool est coté en USDC ou dans un
autre token se lit comme les autres : ses trades portent `quoteMint` et
`quoteDecimals` (celles du fournisseur, présentes sur ces lignes depuis le
29 octobre 2026 à 18 h 15 UTC).
Mesuré sur trois heures locales : 22 à 23 % des tokens échangés dans l'heure
n'ont aucun trade en SOL (1 111 sur 5 053, 1 879 sur 8 318, 1 331 sur 6 433),
et au moins 7,8 % des lignes de trade sur 24 heures (1,65 million sur 21,1
millions, comptées sur les 25 devises les plus actives de chaque heure) sont
cotées hors SOL ; leurs opérations rejetées : 37 sur 1,69 million.

**Heures d'avant le 29 octobre 18 h 15 UTC.** Le fournisseur n'envoyait pas
`quoteDecimals` avant cet instant (archives et direct, aucune ligne cotée
hors SOL/USDC n'en a : 0 sur 39 583 dans l'heure du 18 octobre 15 h ; la
première ligne qui en a est de 1793297731896). Ces lignes sont lues aux
décimales d'une table de 2 156 devises tirée des données du fournisseur
(`quoteDecimals` des lignes récentes et `decimals` des lignes de la devise
elle-même, toutes concordantes ; ZEC `A7bdi…` 8, SPCX et TTWO 6, PUMP 6) :
le résultat est celui des mêmes lignes avec `quoteDecimals`, partout (lectures
hébergées, HTTP, totaux, replays, export local ; un export local fait avant
cette version garde ses trades rejetés tant qu'il n'est pas refait). Une ligne qui porte
`quoteDecimals` garde les siennes. Une devise absente de la table garde ses
trades rejetés (`skipped`, `normalizationSkipped`) ; de nouvelles devises
apparaissent chaque heure, donc il en reste : mesuré sur deux heures
d'archive qui n'ont pas servi à faire la table (12 octobre 18 h, 23 octobre
3 h), 3 021 opérations rejetées sur 118 431 cotées hors SOL/USDC (2,6 %) au
lieu de toutes, dont 2 977 dans une devise absente de la table et 44 ajouts
ou retraits de liquidité (rejetés comme en SOL). Les décimales ne se déduisent ni de la fin du mint (deux mints
`…pump` ont 9 décimales) ni des chiffres écrits dans les montants. Avant
cette version, tous ces trades étaient rejetés : seules les lignes de frais
restaient, et sans `allowPartial` la lecture échouait (`partial_coverage`).

**Lire une devise.** Une lecture de token (`tokenTrades`, totaux, HTTP) rend
les lignes de ce mint seulement : ses propres trades, dans ses propres pools
et dans leur devise, et ses événements (frais versés à ses détenteurs
compris). Les trades des tokens cotés dans ce token n'y sont jamais : ils sont
dans la lecture de chacun de ces tokens (`quoteMint` = cette devise), et
`volumeSearch({since, until, quote: <mint>})` les liste avec leur volume dans
cette devise. Seuls pump.fun et PumpSwap sont collectés : une devise qui ne
s'échange sur aucun des deux (actions tokenisées `Xs…`, la plupart des tokens
créés ailleurs) n'a aucune ligne, sa lecture est vide (ni trade ni frais).
Mesuré sur les 24 heures locales (6–7 novembre) : 614 des 1 516 devises hors
SOL/USDC des 12 premières heures (40 %) et 220 des 960 des 12 dernières (23 %)
sont dans ce cas ; leurs tokens portent la moitié des lignes cotées hors SOL
(227 806 sur 456 980, 12 dernières heures). Pour les autres devises, la
lecture rend leurs trades : comparées aux blocs, les lectures de 6 560
tokens cotés hors SOL (4 heures, index v1 ; 1 200 en index v2) rendent
exactement leurs trades et leurs événements ; les 1 677 371 lignes cotées
hors SOL/USDC des 24 heures portent toutes `quoteDecimals`, et sur les 12
premières heures aucun de leurs trades n'est rejeté (seuls 86 ajouts et
retraits de liquidité le sont, comme en SOL).

**Distributions de frais** (lignes `distributeFees` du fournisseur, 12 500 à
26 000 par heure sur les 24 heures locales) : `feeHolders` (6, frais versés
aux détenteurs du token, jusqu'à 8 destinataires par ligne ; 11 000 à 22 600
par heure), `feeShareholders` (7, frais créateur partagés entre associés ;
640 à 1 430), `feeCreator` (8, frais retirés par le créateur ; 890 à 2 440),
`feeSocial` (9, frais réclamés par un compte social ; 1 à 6), `feeOther`
(10, autre type, aucun vu). Pour ces lignes : `quoteMint` est
le mint payé (`feeMint` : SOL, le token PUMP, un autre token), `quoteRaw` le
total payé par la ligne, à `quoteDecimals` (celles du mint quand elles sont
connues : SOL 9, USDC 6, token pump.fun ou PUMP 6 ; sinon le nombre de
décimales du montant publié, exact mais pas forcément celui du mint),
`tokenRaw` 0, `trader` le destinataire s'il est seul (`-1` s'il y en a
plusieurs : le détail par destinataire n'est pas envoyé), pas de réserves.
Mesuré sur l'heure du 7 novembre 12 h : 13 665 lignes, 100 067 couples
(ligne, destinataire).

- **Frais créateur sans token.** Les frais créateur retirés du coffre du
  créateur (`collect_creator_fee` sur Pump.fun, `collect_coin_creator_fee`
  sur PumpSwap) ne nomment aucun mint, ni chez le fournisseur ni sur la
  chaîne : le coffre est par créateur et réunit les frais de **tous** ses
  tokens. Ces lignes portent `feeWithoutToken` et un `mint` vide ; elles ne
  sont dans aucune lecture de token. Deviner le token n'est pas fait : sur
  l'heure 12 h, le créateur n'est nommé (`creatorFeeAddress`) par les trades
  que d'un seul token dans 64 à 70 % des cas (heures 12 h et 13 h), de 0 ou
  de plusieurs dans les autres, et
  ce token n'est pas forcément celui dont viennent les frais.
- **Lecture de wallet.** Une lecture de wallet avec `withEvents` ne donne
  **pas** les frais que le wallet a reçus : `wallets.t2` indexe les traders
  et les créateurs, pas les destinataires de frais. L'ajouter demanderait
  d'indexer les destinataires (~100 000 entrées par heure en plus, +11 % ;
  les lignes de frais copiées pèsent au plus ~1,7 Mo par heure en zstd 19,
  soit ≤ ~1,2 Go à 30 jours, ~2,4 Go à 60), une version 4 de `wallets.t2` et la
  reconstruction de tous les fichiers (`upgrade-hours`) ; les blocs, eux,
  gardent déjà tout (`type`, `feeMint`, `recipients`) : rien à redécouper.
- Avec `withOrder`, ces lignes sont jointes à leur événement de chaîne :
  `DistributeFeeToHolders`/`DistributeCreatorFees` par le mint, les frais
  créateur sans token par le créateur et le montant (voir
  [ORDER.md](ORDER.md)).

Pensez
à sauter ces lignes (`side[i] === Side.event`) quand vous additionnez des
trades ; `sideOf` refuse une ligne d'événement.

**Devise de `tokenTotals`.** Sans `quote` : SOL, toujours (des montants lus
en SOL ne changent jamais de devise). `quote: "auto"` : SOL, sauf si le token
n'a de trades que dans d'autres devises (alors celle qui a le plus de trades ;
égalité : l'ordre alphabétique de l'adresse). `quoteMint` dit laquelle, `quotes` liste
toutes celles du token (`[{quoteMint, buys, sells}]`, sur les heures retenues
et ouvertes, le plus de trades d'abord) et `quoteDecimals` les décimales de
`cumulativeRaw`, `buyRaw` et `sellRaw` : 9 pour SOL, 6 pour USDC, sinon
`quoteDecimals` de la ligne `create` du token ou de sa dernière ligne quand
elles sont dans cette devise, sinon celles de la table des devises (lignes
d'avant le 29 octobre, voir « Tokens cotés hors SOL »). Sans elles (`null`), les montants restent à 18
décimales et `sinceCreation.complete` est `false`. Avant cette version, une
devise autre que SOL/USDC était toujours à 18 décimales et jamais complète, et
un token coté hors SOL lu sans `quote` rendait 0 trade sans dire dans quelle
devise il s'échange (`quotes` le dit maintenant). Un export local fait avant
(`zyrk export --totals`) garde l'ancienne réponse, sans `quotes` ni
`quoteDecimals` : le refaire.

`tokenTotals` renvoie aussi `creation` : `timeMs`, `slot`, `signature`,
`signer`, `creator`, `pool`, `initialBuyRaw`, et les `name`, `symbol`, `uri`
de la création (lu dans l'heure scellée de la
création ; `null` tant que la création est dans l'heure ouverte : lisez alors
`tokenTrades(mint, { withEvents: true })`), et `metadata` (type
`TokenMetadata` du SDK) : dernières valeurs connues de `name`, `symbol`,
`uri`, `supply`, `decimals`, programme et autorités du token, métadonnées de
la devise, avec `asOfMs`, `slot`, `source` (`open` : heure en cours,
`sealed` : heure stockée), `namesAsOfMs` et `namesTruncated` ; `null` si rien
n'est connu.

**Noms des tokens (`name`, `symbol`, `uri`).** Le fournisseur les répète sur
chaque ligne ; les blocs ne les gardent pas. Le journal de l'heure ouverte les
garde, et le scellement d'une heure les range dans `hours/<heure>/tokens.t2` :
pour chaque token de l'heure, la valeur de sa dernière ligne, et celle de sa
création si elle diffère (token renommé dans l'heure). Valeurs telles quelles
(espaces, unicode), coupées à **128 octets** UTF-8 pour `name`, **64** pour
`symbol`, **512** pour `uri`, sur une limite de caractère (`namesTruncated`).
Le plus long vu sur une heure réelle : 32, 13 et 172 octets. Les heures
scellées avant cette version n'en ont pas, sauf après
`history2 names-from-archives` (voir DEPLOY.md).

### Signaux de manipulation (`signalFlags`)

Le service marque les trades dont le gain n'était **pas atteignable** par un
trader extérieur, pour qu'une stratégie les écarte sans recoder les règles.
Trois règles, calculées par le service pour chaque heure scellée
(`history_columns::signals`). Un trade peut avoir plusieurs bits.

| Bit (`SignalFlag`) | Valeur | Règle |
| --- | ---: | --- |
| `reserveJump` | 1 | la ligne du fournisseur du trade multiplie par **5 ou plus** la réserve SOL (quote) effective de son pool |
| `bundle` | 2 | un achat **dans le slot de création** d'un token dont le lancement est groupé : au moins **3 wallets autres que le créateur** y achètent, ensemble au moins **5 % de l'offre** (10⁹ tokens) ; tous les achats de ce slot sont marqués, celui du créateur compris |
| `wash` | 4 | une jambe d'un **aller-retour** d'un wallet sur le token : un achat et une vente du même wallet à **2 slots** au plus d'écart, quantités de tokens à **5 %** près ; marqué si l'aller-retour est dans **une seule transaction** (même ligne), ou s'il se **répète** (au moins 6 jambes, soit 3 allers-retours, du wallet sur le token à 30 minutes au plus du trade) |
| `unchecked` | 128 | pas de signaux pour l'heure de ce trade (voir plus bas) : les autres bits valent 0 et ne disent rien |

**Règle 1, la réserve « effective ».** C'est celle que le prix suit,
avant et après la ligne du trade (plusieurs opérations dans une ligne : la
ligne entière ; flux = + quote des achats, − quote des ventes) :

- courbe pump.fun : `virtualQuoteReserve` (réserve virtuelle, le SOL réel
  compris : le produit constant de la courbe l'utilise), après la ligne ;
  avant = après − flux. La réserve virtuelle démarre à 30 SOL et la courbe
  s'arrête vers 115 : un ×5 n'y arrive presque jamais (13 trades sur 24 h,
  des courbes à petites réserves virtuelles). La réserve **réelle**
  (`quoteReserve`, 0 au départ) n'a pas de sens ici : le premier achat la
  multiplierait à l'infini ;
- pool PumpSwap inversé (`invertedPool`, SOL en base) : `quoteReserve` après
  la ligne (aucune part virtuelle côté SOL) ; avant = après − flux ;
- autre pool PumpSwap : avant = `quoteReserve` − flux +
  `virtualQuoteReserveSigned` (la part virtuelle, valeur d'avant le trade,
  peut être négative) ; après = avant + flux (frais ignorés : < 1,25 %,
  sans effet sur un seuil ×5).

Réserve inconnue ou nulle avant : pas de marque. Un ×5 de la réserve SOL sur
un produit constant multiplie le prix par 25 : c'est un pool presque vide
(la plupart du temps un pool inversé créé hors pump avec quelques lamports),
ou une ligne aberrante du fournisseur.

**Règle 2.** Le slot de création est celui de la ligne `create`. Seul ce
slot compte : dès le slot suivant, les snipers dominent (sur 24 h, les
tokens avec au moins un acheteur autre que le créateur passent de 15 900 dans
le slot de création à 23 000 sur les 5 premiers slots, surtout des tokens
à un seul acheteur de plus : 2 408 → 7 286). On ne voit que les trades : le financement
commun des wallets n'est pas vérifié.

**Règle 3.** Une vente rapide unique (un sniper qui revend dans la
seconde) n'est pas marquée ; les robots de volume (achat et vente dans la
même transaction, ou en boucle) et les sandwichs répétés le sont.

**Mesuré sur 24 heures réelles** (6–7 novembre, 21 991 879 trades, 45 359
créations) :

| Règle | Trades marqués | Tokens | Part du volume SOL |
| --- | ---: | ---: | ---: |
| `reserveJump` | 2 889 (0,013 %) : 2 716 en pool inversé, 160 PumpSwap, 13 courbe | 1 274 | 1,2 % |
| `bundle` | 31 763 (0,14 %) | 5 390 lancements (11,9 %) | 0,5 % |
| `wash` | 502 902 (2,3 %) | 2 863 | 13,4 % |

Exemples : `DKtofLM6…LTopump` (lancé dans la journée, 268 030 trades) : une
seule transaction achète pour 4 wallets dans le slot de création ;
`24AdYAZA…UWgpump` : 13 wallets, 32,7 % de l'offre dans ce slot ;
`xDhEtPtY…QrPopump` : juste après sa migration, une ligne annonce 19 371 SOL
achetés, la réserve passe d'environ 68 à 19 440 SOL (`reserveJump`).
`ctx.compute` et les lectures `ctx.data` de 6 000 de ces tokens donnent les
mêmes marques, trade pour trade (`examples/signals_check.rs`).

**Lire les signaux.**

```ts
import { SignalFlag } from "@johannc-dev/zyrk";
const SKIP = SignalFlag.reserveJump | SignalFlag.wash;
// ctx.data : une colonne de plus, nommée dans `columns`.
for await (const b of ctx.data.tokenTrades(mint, {
  sinceMs, untilMs, columns: ["timeMs", "side", "quoteAmount", "tokenAmount", "signalFlags"],
})) {
  for (let i = 0; i < b.length; i++) {
    if (b.signalFlags[i] & SKIP) continue;        // gain inatteignable : écarté
    if (b.signalFlags[i] & SignalFlag.unchecked) { /* heure pas encore vérifiée */ }
    // …
  }
}
// ctx.compute : un champ de `where` comme `marketFlags`.
await ctx.compute({ range: { since, until }, groupBy: ["token"], allowPartial: true,
  where: { signalFlags: { hasNone: SKIP } },
  measures: { volume: { sum: "quoteAmount" } }, top: { by: "volume", n: 50 } });
// Écarter les tokens au lancement groupé : une étape par token sur une
// fenêtre qui contient leur création.
await ctx.compute({ range: { since, until }, created: { since, until }, allowPartial: true,
  with: { launch: { measures: { bundled: { count: true, where: { signalFlags: { hasAny: SignalFlag.bundle } } } } } },
  where: { "launch.bundled": { eq: 0 } }, groupBy: ["token"],
  measures: { volume: { sum: "quoteAmount" } } });
```

**Quand les signaux existent.** Les règles d'une heure regardent aussi ses
deux voisines (un lancement à cheval sur deux heures, un aller-retour de
part et d'autre de la frontière) : les marques sont celles de tout
l'historique, quel que soit le découpage en heures (testé). L'heure `H` est
donc calculée quand l'heure `H + 1` est **scellée** aussi, par
`thp2-derived fill` (passe de 60 s) : en pratique 1 à 2 heures après le
trade. Avant, et pour l'heure ouverte, chaque trade a `unchecked` (128) et
rien d'autre, dans `ctx.data` comme dans `ctx.compute`. Un trade
`unchecked` passe `hasNone: SignalFlag.wash` : ajoutez `SignalFlag.unchecked`
au masque pour n'accepter que des heures vérifiées. Le seul changement d'une
réponse : `unchecked` remplacé par les vraies marques quand le fichier
arrive (comme `order.flags` à l'arrivée de `order.t2`).

**Stockage.** Un fichier par heure, `derived/<heure>/signals.t2` : les seuls
trades marqués, `(ligne, opération, bits)` triés, en deltas LEB128 dans un
cadre zstd 19, CRC32. Mesuré : 21 Ko par heure (médiane, 26 Ko au plus),
519 Ko par jour, **≈ 31 Mo à 60 jours**. Construction : ≈ 1,9 s de CPU
pour lire l'heure (chaque heure lue une fois pour elle et ses voisines) et
0,5 s pour les règles. Lié aux heures dont il est calculé : son en-tête
garde la révision et le `content_hash` de l'heure et de ses deux voisines,
et la version des règles (`signals::RULES`). Utilisé seulement si l'heure est
la même, si chaque voisine est la même ou a été supprimée depuis (la
rétention retire la plus ancienne : la suivante garde ses marques), et si une
voisine absente alors l'est toujours ; sinon `unchecked` et `fill` le
réécrit. Effacé avec l'heure (`derived/<heure>/`). `thp2-derived
signals-status DIR` et `signals-build DIR --hours …` pour l'exploitation.

### Métadonnées d'un token

`tokenTotals` et `tokenInfo` renvoient `metadata` : les **dernières valeurs
connues** du token, copiées telles quelles depuis la ligne fournisseur la plus
récente qu'on atteint sans parcours (`null` si aucune) :

```json
{"name":"Example","symbol":"EX","uri":"https://…","supply":995525164.373672,"decimals":6,
 "tokenProgram":"spl-token-2022","mintAuthority":null,"freezeAuthority":null,
 "quoteMint":"So11111111111111111111111111111111111111112","quoteName":null,"quoteSymbol":null,"quoteUri":null,"quoteDecimals":9,
 "asOfMs":1794067199925,"slot":466571584,"signature":"…","source":"sealed"}
```

- Ligne lue : la dernière ligne du token dans l'heure ouverte la plus récente
  (`source: "open"`), sinon dans le dernier bloc de sa dernière heure scellée
  (`"sealed"`) ; à défaut, la ligne `create`. Un champ absent de cette ligne
  vaut `null`. `asOfMs`, `slot`, `signature` sont ceux de cette ligne.
- Les valeurs peuvent changer dans le temps (`supply`, autorités) : c'est la
  dernière connue, pas un historique.
- `name`, `symbol`, `uri` : les blocs ne les gardent pas ; pour une heure
  scellée ils viennent de `tokens.t2` (voir « Noms des tokens » plus haut),
  avec `namesAsOfMs` et `namesTruncated`. `quoteDecimals` : celles de la
  ligne (le fournisseur les donne pour toute devise sauf SOL depuis le 29
  octobre 2026), sinon 9 pour SOL et 6 pour USDC, sinon celles de la table
  des devises, sinon `null`. `quoteName/Symbol/Uri` n'existent
  que pour certaines devises.
- `supply` : valeur du fournisseur en unités du token (peut être décimale).

`tokenInfo(mint)` renvoie `{ mint, known, createdMs, creation, metadata }`.
`creation` (même forme que dans `tokenTotals`) n'est cherchée que dans la
première ligne du token dans les heures retenues : `null` si elle n'y est pas.
Coût : au plus deux lignes décodées (ou une trame du journal), 1 à 16 ms
mesurés ; `metadata` ajoute une ligne et quelques ms à `tokenTotals`.
Préférez `tokenInfo` quand les volumes ne servent pas : `tokenTotals` lit
toutes les heures du token (plusieurs secondes pour un token très actif).

Les index de `addresses` sont propres à **chaque lot** : gardez l'adresse
(`addresses[i]`), pas l'index, d'un lot à l'autre. Pour tester beaucoup de
lignes sans construire de chaînes, cherchez l'index une fois par lot
(`addressIndex(batch, mint)`) et comparez des entiers.

```ts
import { defineProgram, SOL_MINT, addressIndex, Side } from "@johannc-dev/zyrk";

export default defineProgram({
  functions: {
    async solBought(ctx, args) {
      const { wallet, sinceMs, untilMs } = args as {
        wallet: string;
        sinceMs: number;
        untilMs: number;
      };
      let total = 0;
      for await (const batch of ctx.data.walletTrades(wallet, {
        sinceMs,
        untilMs,
        side: "buy",
      })) {
        const sol = addressIndex(batch, SOL_MINT);
        if (sol < 0) continue;
        for (let i = 0; i < batch.length; i++)
          if (batch.quoteMint[i] === sol && batch.side[i] === Side.buy)
            total += batch.quoteAmount[i]!;
      }
      return { total };
    },
  },
});
```

Une seule lecture de 7 jours sur un wallet actif et ses 60 tokens prend
environ **6 ms de décodage** côté programme, contre environ 1 s en 0.1
(JSON et QuickJS). Voir `funrun/bench/` pour la mesure et la façon de la
refaire, y compris à travers le vrai service (`service.mjs`).

## Instantanés de tokens (`tokenSnapshots`, `creatorHistory`)

L'état de **chaque token** figé à des âges fixes depuis sa création :
**1, 2, 5, 10 et 30 min, 1 h, 1 h 30, 2 h, puis toutes les 30 min** jusqu'à
la fin du token (son dernier trade), et son **dernier état connu**. Calculé
une fois par le service pour tout le monde, au lieu que chaque programme le
recalcule en relisant les trades : « tous les tokens créés sur une journée, à
5 min » se lit en ≈ 0,14 s au lieu de ≈ 4,4 s de calcul (`ctx.compute`, sans
les plus gros détenteurs, que `ctx.compute` ne sait pas faire).

```ts
// Tous les tokens créés hier, à 5 min et à 1 h ; pour ceux morts avant,
// leur dernier état (kind: "final").
const r = await ctx.data.tokenSnapshots({
  created: { sinceMs: day, untilMs: day + 86_400_000 },
  ages: [300_000, 3_600_000],
  carry: true,
});
for (let i = 0; i < r.length; i++)
  if (r.columns.ageMs[i] === 300_000 && r.columns.top10Share[i] < 0.3)
    candidates.push(r.columns.token[i]);
// Les tokens d'un créateur : un par ligne, leur dernier état.
const h = await ctx.data.creatorHistory(wallet);
const rugs = computeRows(h).filter((t) => t.creatorSoldShare >= 0.9);
```

**Requête** (`tokenSnapshots`) : **une seule** des deux formes `created:
{sinceMs, untilMs}` (tokens créés dans cette fenêtre, 31 jours au plus) ou
`mints: [...]` (1 000 au plus) ; `ages` : liste d'âges en ms, chacun un des
âges ci-dessus (défaut : tous) ; `latest: true` ajoute le dernier état de
chaque token ; `carry: true` (avec `ages`) donne, à un âge que le token n'a
pas atteint (son dernier trade est avant), son dernier état (`kind:
"final"`), dès que cet âge est à plus d'une heure de la fin des heures
construites. `creatorHistory(wallet, {sinceMs?, untilMs?, ages?, carry?})` :
les tokens dont `wallet` a **signé** la création (pas `creatorFeeRecipient`,
voir « Les créations d'un wallet »), créés dans la fenêtre (31 jours au plus ;
défaut : les 31 jours avant `untilMs`, maintenant par défaut), une ligne par
token (son dernier état), plus les `ages` demandés.

**Réponse** : la forme d'un résultat de `ctx.compute` (`length`, `keys`,
`measures`, `columns`, `coverage`, `complete`, `stats`), une ligne par token
et par âge, triée par création, token, âge (dernier état en dernier) ;
`computeRows(r)` donne des objets. Colonnes :

| Colonne | Sens |
| --- | --- |
| `token`, `createdMs`, `creator` | le mint, l'heure de sa création (sa première ligne `create`), son signataire |
| `kind`, `ageMs` | `"age"` (état à `ageMs`), `"final"` (`carry` : dernier état, le token n'a pas vécu jusque-là), `"latest"` (dernier état connu, `ageMs` NaN) |
| `asOfMs` | `createdMs + ageMs` ; pour `latest`, le temps de son dernier trade |
| `quoteMint`, `quoteDecimals`, `tokenDecimals` | la quote du token (celle de son premier trade) et les décimales des montants |
| `lastTradeMs` | temps de séquence du dernier trade compté (NaN : aucun) |
| `buys`, `sells`, `buyers`, `sellers` | achats, ventes, acheteurs et vendeurs distincts, dans la quote du token |
| `buyQuoteRaw`, `sellQuoteRaw` (`bigint`), `buyVolume`, `sellVolume` | volume acheté et vendu, entier exact et en unités de la quote |
| `lastPrice`, `athPrice`, `athMs` | prix (`quoteAmount / tokenAmount`) du dernier trade et du plus haut (le premier à ce prix), et son temps |
| `holders`, `top1Raw`, `top10Raw` (`bigint`), `top1Share`, `top10Share` | wallets à position positive, la plus grosse position et la somme des 10 plus grosses, en tokens bruts et en part d'un milliard de tokens (l'offre d'un token pump.fun) |
| `creatorBoughtRaw`, `creatorSoldRaw` (`bigint`), `creatorSoldShare`, `creatorFirstSellMs` | tokens achetés et vendus par le créateur, part revendue (vendu / acheté, NaN sans achat), temps de sa première vente |
| `migratedMs`, `curveEndMs` | temps du premier trade pumpswap (migré), et du dernier trade pump.fun avant lui (la fin de la courbe) ; NaN sinon |
| `otherQuoteTrades`, `skipped`, `flags` | trades dans une autre quote (comptés seulement dans les positions et le créateur) ; opérations rejetées du token ; bit 1 : une heure de sa vie manque ou a un trou, bit 2 : une position a dépassé 2^61 (bornée, jamais vu) |

**Définition exacte**, vérifiée contre le même calcul refait sur les
lectures `ctx.data` (`crates/history-columns/tests/token_snap.rs` : ordre
on-chain qui change l'ordre d'un slot, trades classés dans l'heure voisine,
deux quotes, courbe puis AMM, opérations rejetées, heure manquante et trou,
token endormi des heures ; mêmes lignes quand l'état est jeté à chaque
heure, après redémarrages, après une heure rescellée ;
`crates/funrun-sandbox/tests/token_snapshots.rs` : le même calcul écrit en
JavaScript dans le bac à sable). Sur la vraie journée : 6 480 tokens tirés
au hasard (19 681 lignes) et les 40 plus actifs (jusqu'à 268 000 trades)
identiques à la référence. Un token est suivi depuis sa **première ligne `create`** (temps
`C`, heure de fichier `Hc`, créateur = son signataire). Ses trades sont ceux
d'une lecture simple `tokenTrades` (sans `withEvents`) des heures de fichier
`≥ Hc`, dans l'ordre de `tokenTrades(mint, { withOrder: true })`, avec le
**temps de séquence** de `ctx.compute` (le plus grand `timeMs` jusque-là, voir
[Ordre et temps dans un token](#ordre-et-temps-dans-un-token-règle-de-précision)).
L'état à l'âge `a` compte les trades de temps de séquence `< C + a` ; il
existe dès qu'un trade a un temps de séquence `≥ C + a` (le token a vécu
jusque-là). Le dernier état est celui d'après le dernier trade de la
dernière heure construite où le token a tradé.

- **Positions** : par wallet, tokens achetés moins vendus **dans les trades**
  (toutes quotes) ; les pools et la courbe n'en sont pas (ce ne sont jamais
  des traders). Un trade via routeur compte pour son `trader` (le compte du
  routeur), comme le fournisseur le donne ; la colonne `tokenOwner` dit qui a
  reçu les tokens (voir « Trades via routeur »). **Les transferts de tokens hors trades ne sont pas vus** :
  un wallet qui reçoit des tokens par transfert et les vend a une position
  négative (non comptée), celui qui les envoie garde sa position. Les parts
  sont donc celles des acheteurs, pas l'état réel des comptes.
- **Quotes** : volumes, comptes, acheteurs/vendeurs et prix dans la quote du
  **premier trade** du token (fixée dès sa création, au lieu du `quote:
  "auto"` de `ctx.compute` qui dépend de toute la fenêtre) ; les autres
  trades sont dans `otherQuoteTrades`. Filtrez `quoteMint` pour ne garder que
  SOL.
- **Migration** : la ligne `migrate` sans trade n'est pas dans les colonnes
  pré-décodées : `migratedMs` est le premier trade pumpswap, `curveEndMs` le
  dernier trade de courbe avant lui (en pratique celui qui l'a remplie).
- **Tokens créés avant la période conservée** (leur `create` n'est plus
  stocké) : pas d'instantané ; quand la rétention retire l'heure de création
  d'un token, ses heures construites ensuite n'en ont plus (comme après un
  redémarrage du service). Un trade classé dans une heure **avant** celle
  de la création n'est pas compté (jamais vu sur 24 heures réelles).

**Heures couvertes.** Les instantanés sont construits heure scellée par
heure scellée, dans l'ordre, par un service à part (`thp2-snapshots fill
--loop 60`, `deploy/rust.compose.yml`), après `order.t2` de l'heure (au plus
3 h d'attente) et ses colonnes pré-décodées (au plus 20 min). **L'heure
ouverte n'est pas couverte** : un token de l'heure ouverte n'a que ses âges
déjà dans des heures construites ; ses âges suivants apparaissent quand leur
heure l'est (environ une heure après la fin de l'heure, plus si `order.t2`
tarde). `coverage.snapshotsUntilMs` dit jusqu'où (fin de la dernière heure
construite), `hoursPending` combien d'heures scellées attendent ; `complete`
est vrai quand toutes les heures scellées sont construites et que la fenêtre
`created` finit avant `snapshotsUntilMs`. Pour l'heure ouverte, lisez
`tokenTrades`.

**Toujours à jour avec les heures.** Chaque fichier est lié à son heure
(révision, `content_hash`, `order.t2`) **et à toutes les heures d'avant**
(l'état d'un token à 3 h dépend de tout son passé) : une heure rescellée,
retirée ou ajoutée, ou dont `order.t2` change de contenu, rend inutilisables
son fichier et tous les suivants jusqu'à ce qu'ils soient reconstruits (les
lectures s'arrêtent avant : `snapshotsUntilMs` recule, `complete: false`) ;
un `order.t2` réécrit à l'identique ne change rien, une heure retirée par la
rétention (au début) non plus. De même, une lecture qui trouve le fichier
d'une heure absent ou d'une autre construction (reconstruction en cours)
s'arrête à cette heure : `snapshotsUntilMs` est son début, `complete: false`,
et aucune ligne de cette heure ni des suivantes n'est donnée ; relisez plus
tard pour la suite.

**Coût et limites.** Une lecture lit, par heure construite depuis le début de
la fenêtre, une table de quelques Ko et seulement les morceaux qui contiennent
ses tokens et ses âges. Mesuré sur une vraie journée (45 359 créations, 24
heures, cœurs 2-5, pression CPU ≤ 4 %, médiane de 5) : à 5 min, 16 739 lignes
en **0,14 s** de CPU ; 6 âges 96 710 lignes 0,24 s ; derniers états 45 359
lignes 0,19 s ; tous les âges sur 7 heures de créations 83 024 lignes
0,19 s (+ 15 à 20 ms à froid ; tous les âges d'une journée, 176 086 lignes,
dépassent la limite : la couper).
Le même calcul à 5 min par `ctx.compute` (mêmes compteurs sans les
détenteurs) : 4,4 s de CPU de service, 2,3 s de durée. Un appel compte dans
les lectures (`readCalls`, `readMs`) et ses colonnes dans les octets lus
(256 MiB par exécution). Au plus **100 000 lignes** par réponse, comptées
au fil de la lecture ; avec `latest` ou `carry`, chaque token suivi compte
pour une (`snapshot_result_limit` : réduire la fenêtre ou les âges) ; au plus
1 Gio d'instantanés décompressés par appel (≈ 10 s ; une vraie journée en
fait ≈ 14 Mo : `query_work_limit`) ; 256 âges, 1 000 mints ; requête mal
formée : `invalid_argument` ; serveur sans instantanés :
`snapshots_unsupported`. Un appel s'arrête quand l'exécution est arrêtée
(`cancelled`). Les `mints` cherchent leur création dans les fichiers
d'instantanés eux-mêmes, d'abord autour de celle que donne `token_info` (1 à
16 ms l'un), sinon dans toutes les heures (`token_info` n'en donne pas quand
la première ligne du mint n'est pas son `create`) ; `creatorHistory` lit le
wallet (comme `walletTrades` avec `withMarket` et `withEvents` : ces octets
comptent dans les octets lus) puis les fichiers depuis la plus ancienne de
ses créations.

**En local.** `zyrk export --snapshots '<requête>' --out data` enregistre la
réponse du service (`POST /v1/functions/snapshots`) ; `zyrk dev` répond avec
pour la même requête (mêmes clés, dans n'importe quel ordre ; sinon
`local_data_missing` avec la commande). Pour `creatorHistory(wallet, o)`, la
requête est `{"creator": wallet, ...o}`. Une requête sans `untilMs` est celle
du moment de l'export. Le service construit une seule réponse à la fois, dans
l'ordre d'arrivée : au-delà de 5 s d'attente, `429 export_busy` (réessayer).
La lecture du wallet d'une requête `creator` est bornée comme dans une
fonction (256 MiB, `read_limit`) et comptée dans les octets exportés.

**Construction** (exploitation). `thp2-snapshots fill DIR [--loop 60]
[--idle-hours 6] [--order-wait-min 180] [--cols-wait-min 20] [--burns-wait-min 20]`, `thp2-snapshots
status DIR`. Fichier `derived/<heure>/snap.t2` (effacé avec l'heure par les
écrivains, comme `cols.t2`), plus `derived/snap-manifest.t2` (la chaîne des
heures construites). L'état de chaque token (compteurs et une position par
wallet, 12 octets) reste **en mémoire** d'une heure à l'autre ; un token sans
trade depuis 6 h la quitte, et quand il trade de nouveau (ou après un
redémarrage, ou quand une heure d'avant est reconstruite), son état est
refait depuis ses propres lectures (`tokenTrades` de sa création à l'heure
d'avant, lus et appliqués heure par heure) : pas de point de reprise sur
disque. Mesuré sur 24 heures réelles : ≈ 1,6 s de CPU par heure (médiane ;
dont ≈ 1,3 s à refaire des états), 0,2 Go résidents (0,27 Go au plus haut ;
0,5 à 1,3 Go estimés pour 60 jours, docs/DEPLOY.md), ≈ 10,8 Mo par jour pour les tokens créés dans ces 24 heures (≈ 175
octets par token et par heure où il trade) ; à régime, tous les tokens de la
période conservée : ≈ 28 Mo par jour estimés (≈ 1,7 Go pour 60 jours).
Reconstruire 60 jours : ≈ 40 min d'un cœur.

## Calcul natif (`ctx.compute`)

`ctx.compute(plan)` calcule un agrégat sur les trades de **tous les tokens**
(ou d'une liste) d'une fenêtre, décrit en données (un « plan ») et exécuté
par le service à côté de l'historique (`history_columns::compute`) : chaque
heure est lue **une fois pour tous les tokens** et tous les plans de l'appel,
au lieu d'un token après l'autre. Aucun code utilisateur ne tourne en natif :
un plan ne fait que combiner les opérateurs ci-dessous. La réponse est celle
du même calcul écrit en JavaScript sur `ctx.data.tokenTrades` (mêmes trades,
montants, règles de cotation, opérations rejetées, fenêtre `[since, until)`),
heure ouverte comprise ; `crates/history-columns/tests/compute.rs` le vérifie
contre une référence (lectures token par token) sur des plans tirés au hasard,
et `crates/funrun-sandbox/tests/compute.rs` dans le vrai bac à sable, contre
le même calcul en JS.

Format exact et messages d'erreur : `crates/funrun-proto/src/compute.rs`
(types TS : `ComputePlan`, `ComputeResult` du SDK). Résumé :

| Champ | Rôle |
| --- | --- |
| `range` | `{since, until?}` (ms) ou `{last: "15m", until?}` ; `until` = maintenant par défaut ; 31 jours au plus |
| `tokens` | seulement ces mints (≤ 10 000 ; 64 au plus sont lus token par token, comme `ctx.data`) |
| `created` | seulement les tokens créés dans cette fenêtre (leur `create` vu dans ses heures) ; avec `range`, 31 jours au plus |
| `quote` | `"SOL"` (défaut), un mint, `"auto"` (par token, comme `tokenTotals` ; exige `token` dans `groupBy`), `"any"` (montants en quote seulement avec `quoteMint` dans `groupBy`) |
| `where` | filtre des trades : `side`, `protocol`, `token`, `trader`, `quoteMint` (`"SOL"` accepté), `timeMs`, `ageMs`, `quoteRaw`, `tokenRaw` (entiers exacts, texte décimal au-delà de 2^53), `quoteAmount`, `tokenAmount`, `execPrice` (= `quoteAmount / tokenAmount`), `isCreator`, `marketFlags`, `orderFlags`, `signalFlags` (signaux de manipulation, `SignalFlag`) ; opérateurs `eq ne gt gte lt lte in notIn`, `hasAll hasAny hasNone` (bits) ; `and`, `or`, `not` |
| `groupBy` | jusqu'à 4 clés : `token`, `trader`, `quoteMint`, `side`, `protocol`, `{time: "1m"}` (tranches UTC), `{age: "1m"}` (depuis la création) |
| `measures` | 1 à 16, nommées, rendues **dans l'ordre des noms** : `count`, `countDistinct`, `sum`, `min`, `max`, `avg`, `first`, `last`, `ratio`, et avec `anchors` : `anchor`, `asOf`, `window` ; chacune peut avoir son `where` |
| `having`, `top`, `orderBy`, `limit` | filtre des groupes, les `n` plus grands (par partition `per`), tri, limite |
| `allowPartial` | accepte une fenêtre incomplète ou des opérations rejetées (comptées dans `skipped`) ; sinon `partial_coverage` / `history_preparing` comme une lecture |
| `with` | étapes : mesures par token sur toute la fenêtre, lues dans `where` du plan en `"<étape>.<mesure>"` (jointure par token ; une passe de plus) ; ni `anchor`, ni `asOf`, ni `window` dans une étape |
| `anchors` | `{by, where?, pick?}` : fenêtres autour d'un trade (ci-dessous) ; `pick: "first"` seulement (`"last"` est refusé) |

Un **tableau de plans** (8 au plus) se lit en une fois : une grille de
paramètres coûte à peu près un plan. Leurs fenêtres couvrent ensemble 31
jours au plus (`invalid_window`). Noms de mesures sans `.` ni `@` ; chaque
nom de colonne une seule fois (un décalage `asOf` répété est refusé).

**Réponse** : `{length, keys, measures, columns, coverage, complete, skipped,
stats}` ; `columns[nom]` : chaînes (adresses, `side`, `protocol` ; `null` =
trade sans trader), `Float64Array` (nombres, débuts de tranche), `bigint` ou
`null` (entiers exacts : sommes et min/max/first/last de `quoteRaw`,
`tokenRaw` ; `compute_overflow` au-delà de 64 bits). `computeRows(r)` donne
des objets. Les valeurs NaN (`execPrice` sans montants) sont laissées de côté.
Les sommes flottantes ajoutent les trades d'un groupe heure par heure, puis
les heures dans l'ordre : mêmes bits quel que soit le nombre de fils, à
l'arrondi près d'une boucle JS trade par trade.

**Quels trades.** Ceux d'une lecture simple de `ctx.data.tokenTrades` (sans
`withEvents` : une ligne `migrate` qui porte un achat compte comme un trade) ;
les créations, celles d'une lecture `withEvents` (première `create` du token
dans la fenêtre de création ; son créateur est son `signer`). Une opération
rejetée compte si son heure est dans `range` (ou inconnue), pour les tokens
lus.

### Ordre et temps dans un token (règle de précision)

Ce qui doit être exact, c'est l'ordre et le temps **à l'intérieur d'un
token** ; l'ordre entre tokens n'a pas d'importance.

- **Séquence d'un token** : l'ordre que rend `ctx.data.tokenTrades(mint,
  { withOrder: true })` : les heures dans l'ordre, chacune triée par `(slot,
  txIndex, eventIndex, ligne, opération)` — l'ordre on-chain quand il est
  connu (`order.t2`), sinon l'ordre du fournisseur dans son slot (une
  transaction inconnue passe après les connues de son slot). `first`, `last`
  et les ancres suivent cette séquence. Entre tokens, l'ordre est seulement
  fixe et reproductible (heure, slot, …).
- **Temps de séquence** : le `timeMs` de chaque trade (heure du fournisseur,
  en ms), relevé au plus grand `timeMs` avant lui dans la séquence : le temps
  ne recule jamais le long d'un token. Un trade du même slot, après l'ancre
  dans la séquence, mais avec un `timeMs` plus petit, est donc compté **au
  temps de l'ancre** (jamais avant). `order.blockTimeMs` (précision 1 s) n'est
  jamais utilisé pour les décalages.

### Fenêtres autour d'un trade (`anchors`)

Une ligne par **ancre** : le premier trade, dans la séquence de son token,
de chaque groupe de `anchors.by` (qui contient `token`) parmi les trades
gardés par le plan (`quote`, `where`) et `anchors.where`. Avec `t` le temps de
séquence de l'ancre :

- `{anchor: champ}` : un champ du trade ancre (`timeMs` est son `timeMs`).
- `{asOf: champ, offsetMs: n}` (« au plus tard ») : `champ` du **dernier**
  trade du token dont le temps est `≤ t + n` ; pour `n ≥ 0`, parmi les trades
  **à partir de l'ancre** dans la séquence (la réponse n'est jamais un trade
  d'avant l'achat ; sans trade entre les deux, c'est l'ancre elle-même) ; pour
  `n < 0`, parmi ceux d'avant. `direction: "after"` : le **premier** trade de
  temps `≥ t + n`. `withinMs` (défaut et maximum 1 h) borne l'écart avec
  `t + n` ; rien trouvé : `NaN` / `null`. `offsetMs` en tableau : une colonne
  par décalage, `"<nom>@<décalage>"`.
- Mémoire : pour les décalages négatifs, l'historique récent de chaque token
  est gardé, et oublié au fil des heures lues (une heure de marge : un
  fichier horaire peut contenir des trades de l'heure d'avant) ; les ancres
  dont la fenêtre est passée sont réglées au fil des heures aussi. Une
  journée de tous les tokens tient donc, même avec des tokens qui ne
  tradent qu'une fois.
- `{sum | count | … : champ, window: [a, b]}` : sur les trades du token de
  temps dans `[t + a, t + b)` (`a ≥ 0` : à partir de l'ancre), à moins d'une
  heure de l'ancre.
- Les groupes `(trader, token)` avec des mesures ordinaires marchent aussi :
  plusieurs `first` avec le même `where` décrivent **le même trade** (le
  premier achat).

```ts
// Copy trading : premier achat de chaque wallet sur chaque token, prix 3 s et
// 10 s plus tard, volume des 10 s suivantes ; sans trades de blocs abandonnés
// ni tokens mayhem ; en SOL. Gros résultat : écrit dans le stockage.
import { OrderFlag, MarketFlag } from "@johannc-dev/zyrk";
const r = await ctx.compute({
  range: { since, until }, quote: "SOL",
  where: { orderFlags: { hasNone: OrderFlag.notFinalized }, marketFlags: { hasNone: MarketFlag.mayhem } },
  anchors: { by: ["trader", "token"], where: { side: "buy" } },
  measures: {
    buyTime: { anchor: "timeMs" }, buyQuote: { anchor: "quoteAmount" },
    buyTokens: { anchor: "tokenAmount" }, buyPrice: { anchor: "execPrice" },
    price: { asOf: "execPrice", offsetMs: [3000, 10000] },   // "price@3000", "price@10000"
    volume10s: { sum: "quoteAmount", window: [0, 10000] },
  },
}, { output: { area: "short", key: "copy/2026-11-07.jsonl" } });
```

Mesuré sur une vraie journée (22 M trades, colonnes pré-décodées, 100 000
lignes identiques à la référence) : 24 s de temps service, 19 s de durée
murale ; 3,7 s sur 3 heures. L'évaluation des ancres se fait dans un seul
fil (le fil de fusion) : c'est le poste le plus cher de ces plans, et ce qui
borne leur fenêtre en pratique (la durée murale d'un appel est rendue aux
60 s de l'exécution en entier ; le temps service compte dans les 5 min d'une
exécution).

**Drapeaux.** `marketFlags` = `market.flags` d'une lecture (`MarketFlag`),
`chainBreak`, `chainUnchecked`, `quoteChainBreak` et `quoteChainUnchecked` compris, tels qu'une lecture sans
`withOrder` de **l'heure entière** du token les pose (ordre du fournisseur),
quelle que soit la fenêtre du plan : une lecture `ctx.data` dont la fenêtre
commence dans une heure voit le premier trade de chaque pool `chainUnchecked`,
pas `ctx.compute`. `orderFlags` = `order.flags`
(`OrderFlag`), joint à `order.t2` par ligne au moment du calcul ; pour l'heure
ouverte et les heures dont l'ordre on-chain n'est pas encore connu, chaque
trade a `unknownNotCovered` (32) : `hasNone: OrderFlag.notFinalized` les
garde, `hasAny: OrderFlag.known` ne garde que les vérifiés.

### Écrire le résultat dans le stockage

`ctx.compute(plan, { output: { area, key } })` écrit les lignes dans
`ctx.storage[area]` en **JSON lines** (`application/x-ndjson`) : un objet par
ligne, clés puis mesures par nom, entiers exacts en texte décimal, NaN et
infinis en `null`, nombres écrits comme `JSON.stringify`. Par un writer de
stockage : mêmes quotas, tailles d'objet (64 MiB) et rythme que
`ctx.storage` ; un seul objet : 64 MiB de JSON lines au plus (≈ 250 000
lignes du plan de copy trading ci-dessus) et 2 000 000 lignes, vérifiés
**avant** toute écriture (`compute_result_limit` : découper la fenêtre) ;
un seul plan. Réponse : le résumé et `output: {area, key, rows, bytes, etag}`.

### Les cas d'usage, en plans

```ts
const day = 86_400_000, now = Date.now();
// 1. Backtest « départ fort » sur 30 jours : volume des 5 premières minutes contre l'heure suivante.
await ctx.compute({ range: { since: now - 30 * day, until: now }, created: { since: now - 30 * day, until: now - 2 * 3_600_000 },
  groupBy: ["token"], allowPartial: true,
  measures: { early: { sum: "quoteAmount", where: { ageMs: { lt: 300_000 } } },
              next: { sum: "quoteAmount", where: { ageMs: { gte: 300_000, lt: 3_900_000 } } } },
  having: { early: { gt: 0 } } }, { output: { area: "short", key: "strong-start.jsonl" } });
// 2. Tokens chauds en direct : top 20 au volume de 15 min, au moins 30 acheteurs distincts.
await ctx.compute({ range: { last: "15m" }, groupBy: ["token"], allowPartial: true,
  measures: { volume: { sum: "quoteAmount" }, buyers: { countDistinct: "trader", where: { side: "buy" } } },
  having: { buyers: { gte: 30 } }, top: { by: "volume", n: 20 } });
// 3. Snipers : achats dans les 30 s de la création, et combien de ces tokens ont dépassé 100 SOL en 1 h.
await ctx.compute({ range: { since: now - 7 * day, until: now }, created: { since: now - 7 * day, until: now - 3_600_000 },
  with: { outcome: { measures: { vol1h: { sum: "quoteAmount", where: { ageMs: { lt: 3_600_000 } } } } } },
  where: { side: "buy", ageMs: { lt: 30_000 } }, groupBy: ["trader"],
  measures: { sniped: { countDistinct: "token" }, winners: { countDistinct: "token", where: { "outcome.vol1h": { gt: 100 } } } },
  having: { sniped: { gte: 5 } }, orderBy: [{ by: "winners", desc: true }], limit: 1000, allowPartial: true });
// 4. Bougies 1 min d'un token depuis sa création (31 jours au plus ;
// createdMs vaut null pour un token créé avant la rétention). Même plan que
// l'aide `candles(ctx, mint, { interval: "1m", since })` (voir plus bas).
const info = await ctx.data.tokenInfo(mint);
const since = Math.max(info.createdMs ?? now - 31 * day, now - 31 * day);
await ctx.compute({ range: { since, until: now }, tokens: [mint], groupBy: [{ time: "1m" }], allowPartial: true,
  measures: { open: { first: "execPrice" }, high: { max: "execPrice" }, low: { min: "execPrice" },
              close: { last: "execPrice" }, volume: { sum: "quoteAmount" } }, orderBy: ["time"] });
// 5. Rugs : le créateur a revendu 80 % ou plus de ce qu'il a acheté en 10 min.
await ctx.compute({ range: { since: now - day, until: now }, created: { since: now - day, until: now - 600_000 },
  where: { isCreator: true, ageMs: { lt: 600_000 } }, groupBy: ["token"], allowPartial: true,
  measures: { bought: { sum: "tokenRaw", where: { side: "buy" } }, sold: { sum: "tokenRaw", where: { side: "sell" } },
              soldShare: { ratio: ["sold", "bought"] } },
  having: { soldShare: { gte: 0.8 } } });
// 6. Grille de paramètres : une lecture, plusieurs seuils.
await ctx.compute([5, 10, 50].map((t) => ({ range: { since: now - day, until: now }, groupBy: ["token"], allowPartial: true,
  measures: { n: { count: true, where: { quoteAmount: { gte: t } } } }, having: { n: { gte: 1 } } })));
```

### Bougies (`candles`)

`candles(ctx, mint, { interval, since, until?, quote?, where? })` (SDK)
envoie le plan du cas 4 : une bougie par tranche UTC de `interval` qui a au
moins un trade (`{timeMs, open, high, low, close, volume, trades}`, prix
d'exécution en quote par token, volume en quote), dans l'ordre du temps ;
`open` et `close` suivent la séquence du token. `candlesPlan(mint, options)`
donne le plan seul (pour un tableau de plans, `output`, un export local).
Aucune bougie n'est stockée : elles se calculent depuis les trades.
`interval` accepte `"1s"`, `"1m"`, `"5m"`… ; `quote` : `"SOL"` (défaut) ou un
mint ; `where` filtre les trades, par exemple sans manipulation :
`{ signalFlags: { hasNone: SignalFlag.reserveJump | SignalFlag.wash } }`.

```ts
import { candles, SignalFlag } from "@johannc-dev/zyrk";
const c = await candles(ctx, mint, { interval: "1s", since: createdMs, until: createdMs + 86_400_000 });
// c[0] = { timeMs, open, high, low, close, volume, trades }
```

Mesuré sur la vraie journée (lecture token par token, 2 fils, machine
chargée) : bougies **1 s** de toute la vie d'un token lancé ce jour-là
(268 030 trades) : 55 554 bougies, 0,46 s de temps service, 0,55 s de durée ;
**1 min** : 1 011 bougies, 0,42 s ; le token le plus actif du jour (288 124
trades), 1 s avec le filtre de signaux : 68 234 bougies, 0,5 s. Limites :
31 jours par appel et 100 000 bougies (`compute_result_limit`) : pour des
bougies 1 s sur une longue vie, un appel par jour.

### Limites et comptage

Le temps que le service passe à lire et calculer pour `ctx.compute` n'est
**ni** le CPU de l'exécution (`cpuMs`, 10 s) **ni** son temps de lecture
(`readMs`) : c'est la lecture d'historique faite pour vous. Il est compté à
part (`computeMs`, `computeCalls` dans `GET measurements` ; `compute_ms`,
`compute_calls`, `compute_trades` dans l'usage d'une exécution) et borné pour
protéger le service :

| Limite | Défaut | Code |
| --- | --- | --- |
| temps service par exécution (tous les fils) | 5 min (`FUNRUN_EXEC_COMPUTE_MS`) | `compute_limit` |
| trades lus par exécution (toutes passes) | 4 milliards | `compute_limit` |
| temps service par compte et par jour UTC | aucun plafond par défaut (`FUNRUN_COMPUTE_DAILY_S` = 0) ; s'il est réglé : une exécution réserve sa part (au plus 5 min) à son **premier** appel de `ctx.compute`, jusqu'à sa fin ; les suivantes ont le reste | `compute_limit` (voir ci-dessous) |
| lignes d'un résultat | 100 000 (2 000 000 avec `output`), vérifiées avant de construire les lignes | `compute_result_limit` |
| mémoire d'un appel (heures en lecture, groupes, valeurs distinctes, lignes du résultat) | ≈ 768 MiB estimés (`COMPUTE_MEMORY_BYTES`) | `compute_memory_limit` |
| fils d'un appel | 2 (`FUNRUN_COMPUTE_THREADS`), un appel à la fois par processus sandbox du compte | — |

**Budget du jour (seulement si `FUNRUN_COMPUTE_DAILY_S` est réglé ; par
défaut il n'y en a pas, et la doc publique ne le mentionne pas) : utilisé
ou seulement réservé.** Une exécution qui
n'appelle pas `ctx.compute` (un gestionnaire d'abonnement, une exécution
dans `ctx.jobs.wait`) ne réserve rien. Quand un appel ne trouve plus de
temps, l'erreur `compute_limit` dit pourquoi :

- la journée est **utilisée** : message « This account used its daily
  ctx.compute budget: it resumes after 00:00 UTC », `retryAfterMs` = le
  temps jusqu'à minuit UTC ;
- ce qui reste est seulement **réservé** par d'autres exécutions du compte
  en train de calculer : message « What is left of this account's daily
  ctx.compute budget (N s) is reserved by its other executions computing
  now: retry in a few seconds… », `retryAfterMs` = 5000. Réessayer après ce
  délai (la part revient dès qu'une de ces exécutions se termine, même
  annulée ou arrêtée par une panne) ; un appel suivant de la même exécution
  redemande sa part.

Même réponse pour `POST /v1/functions/compute` (HTTP 429, `retryAfterMs`
dans le corps), quand un plafond journalier est réglé.

**Mémoire.** L'estimation compte les tables et vecteurs à leur capacité
réelle (seaux de hashbrown, accumulateurs de 64 octets), avec un facteur de
croissance de 1,25, 160 MiB par fil qui lit une heure scellée depuis ses
blocs (sans fichier pré-décodé), les heures lues en avance et les lignes et
textes du résultat avant de les construire ; un token lu sur toute la
fenêtre (`tokens`) compte ce qu'il a déjà lu après chaque heure, et une heure
ouverte tous les 256 tokens : la limite l'arrête en route. Mesurée sur une vraie journée
(22 M trades, depuis les blocs) : elle reste au-dessus de la mémoire résidente
qu'elle cause (RSS moins ≈ 150 MiB du processus), à 20 % près en général
(`docs/research/compute-memory.md`). Une journée groupée par `[trader,
token]` (4,2 M groupes, ≈ 2,3 GiB réels) est refusée.

**Tour de calcul.** Un appel attend le précédent du même processus sandbox
par pas de 5 ms en regardant si son exécution est arrêtée (durée, annulation) :
elle s'arrête alors aussitôt, sans attendre la fin de l'autre appel. Le temps
service d'un appel est envoyé à l'orchestrateur chaque seconde : il est
compté dans la journée même si le processus meurt pendant l'appel.

**Durée murale.** La durée d'un appel et son attente du tour sont rendues aux
60 s de l'exécution **en entier** (pas plafonnées à 2 min comme un appel de
lecture : `ReadClock::measure_whole`), au plus 14 min en tout avec les
lectures (une exécution dure 15 min au plus). La limite d'un appel est son
temps service (5 min par exécution). Une attente du tour qui épuiserait ces
14 min s'arrête avec `compute_limit`, `retryAfterMs` 5000 et un message qui
le dit (lancer moins de calculs à la fois : un appel groupé par wallet plutôt
qu'une exécution par wallet, ou une exécution après l'autre), au lieu d'un
`wall_limit` trompeur. Constaté le 13/11 en prod : 16 exécutions lancées
ensemble, chacune un `ctx.compute` de 30 jours ; 11 ont fini en
`wall_limit` à 180 s (60 s + 2 min rendues) en attendant leur tour.

**Demandes de temps refusées.** Refusée (budget du jour pris ou réservé par les
autres exécutions du compte), la part n'est pas redemandée avant
`retryAfterMs` : les appels de l'intervalle reçoivent la même erreur, avec le
temps qui reste. Après un refus, chaque nouvelle demande compte comme une
opération de contexte (`op_limit`) ; des appels lancés ensemble avant toute
réponse ne comptent pas.

**Une sortie à la fois.** Une exécution écrit une seule sortie (`output`) à la
fois : avec plusieurs appels en même temps (`Promise.all`), le suivant calcule
quand le précédent est écrit (un résultat attend son écriture hors du tas).

Le résultat compte dans les octets lus (256 MiB) sauf s'il va au stockage.
Un appel s'arrête avec son exécution (durée, annulation, arrêt) entre deux
morceaux de travail. Tous ces codes peuvent être attrapés.

### Colonnes pré-décodées

Chaque heure scellée a son fichier `derived/<heure>/cols.t2`
(`history_columns::derived`) : ses trades déjà décodés (temps, côté,
protocole, quote, montants bruts, décimales, ligne et opération, trader,
`market.flags` — bits de chaîne compris, calculés sur l'heure entière du
token comme une lecture —, ligne dans le bloc, slot), ses opérations
rejetées et ses créations. Le prix n'y est pas : le prix d'exécution se
recalcule exactement depuis les deux montants bruts. `order.flags` non plus :
`order.t2` arrive après le scellement et peut changer ; les plans qui en ont
besoin le joignent à la lecture, par la ligne dans le bloc, s'il est à jour
(sa propre révision).

- **Écrit** par un service à part, `thp2-derived fill --loop 60`
  (`deploy/rust.compose.yml`, comme `thp2-order` : magasin en lecture seule,
  seul `thp2/derived` en écriture, priorité basse, un cœur) : les heures
  scellées sans fichier à jour, les plus récentes d'abord (≈ 1,8 s de CPU par
  heure). Le scellement n'attend rien : tant qu'une heure n'a pas son
  fichier, elle est lue depuis ses blocs (même résultat).
- **Lié à l'heure exacte** : `hours.content_hash` (SHA-256 des lignes telles
  que stockées, calculé par le scellement ; `content_revision` n'en est pas
  une) **et** révision **et** découpage en blocs **et** version des règles
  du lecteur (`RULES`, figée par `tests/derived_rules.rs`). Manquant, périmé
  ou abîmé (CRC) : l'heure est lue depuis ses blocs (testé).
- **Effacé** par les écrivains avec les lignes de l'heure : scellement,
  réparation, `remove-hours`, rétention (comme `order.t2`).
- **Taille** : ≈ 19 octets par trade avec un dictionnaire de traders par
  heure (≈ 420 Mo par jour au rythme d'une vraie journée de 22 M trades :
  ≈ 12,5 Go à 30 jours, ≈ 25 Go à 60 jours ; des numéros globaux de traders
  feraient ≈ 14 o, option pour plus tard).
- `thp2-derived status|verify|build` pour l'exploitation.
- **Lus aussi par `ctx.data`** : une lecture `tokenTrades` avec `columns`
  rapides lit, pour chaque heure scellée, seulement les morceaux des blocs du
  token (et les pages d'adresses qu'ils nomment), chacun vérifié par son CRC
  (version 3 du fichier : un CRC par page de 4 Kio d'adresses, plus ceux de
  la table et des textes). Testé contre la lecture des blocs sur 300 vrais
  tokens (4 050 lectures, 6 044 heures) : aucune différence.
- **Résumé de l'heure** : `derived/<heure>/summary.t2`, écrit en même temps
  (`thp2-derived fill`, `token_history::derived_summary`) : les minutes de
  volume de chaque token de l'heure par quote, et ses opérations rejetées,
  **recopiées des courbes de l'index** (lignes `hod` de l'heure), plus les
  mints qui ont une ligne `create` dans ses blocs. `volumeSearch` le lit à la
  place des lignes de l'heure (une recherche d'une heure lit 3 petits
  fichiers au lieu de milliers de lignes), `tokenTotals` saute les blocs des
  heures où le token n'a pas de création. Mêmes réponses (testé, et sur une
  vraie journée : 755 pages identiques). ≈ 16 Mo par jour (≈ 0,5 Go à
  30 jours, ≈ 1 Go à 60 jours). Mêmes règles que `cols.t2` : lié à la
  révision et au `content_hash` de l'heure, ignoré s'il manque, est périmé
  ou abîmé, effacé avec l'heure. Les lignes « journée entière » (`hod = -1`,
  index version 0) se lisent comme avant.
- `TOKEN_HISTORY_DERIVED_READS=off` : les lectures n'utilisent ni les
  colonnes pré-décodées ni les résumés (comparaisons, secours).
- **Signaux de manipulation** : `derived/<heure>/signals.t2`, écrit par la
  même passe de `thp2-derived fill` une fois l'heure suivante scellée
  (voir « Signaux de manipulation »), ≈ 31 Mo à 60 jours. Ni `cols.t2`, ni
  `summary.t2`, ni aucune lecture qui ne nomme pas `signalFlags` ne
  changent.

### En local

`zyrk export --compute '<plan ou [plans]>' --out data` enregistre la réponse
du service pour ce plan (`POST /v1/functions/compute`, même moteur, dans le
temps d'une requête : découper les longues fenêtres ; les fenêtres relatives
sont résolues à l'export) ; `zyrk dev` répond `ctx.compute` avec (même plan,
même JSON ; sinon `local_data_missing` avec la commande). Elle a les
limites d'un appel de `ctx.compute` (pas de plafond journalier par défaut) et
compte 1 dans la limite de débit de l'API HTTP (plus de budget
d'export journalier) ; une à la fois par
compte (`export_busy`), et une seule à la fois dans tout l'orchestrateur par
défaut (`FUNRUN_EXPORT_COMPUTE_GLOBAL`, 768 MiB estimés chacune) ; à son
échéance : `history_timeout`, le travail fait étant compté quand même.

## Aides de lecture

Toutes dans `@johannc-dev/zyrk`, sans dépendance, regroupées dans votre bundle.

| Aide                                                       | Rôle                                                                  |
| ---------------------------------------------------------- | --------------------------------------------------------------------- |
| `tradeId(batch, i)`                                        | `"hour:line:op"`, identifiant unique et stable du trade               |
| `parseTradeId(id)` / `compareTradeIds(a, b)`               | lire un id ; trier des ids dans l'ordre du fournisseur                |
| `operationTradeId(operation)`                              | id d'un trade reçu par abonnement, au même format                     |
| `addressAt(batch, index)`                                  | adresse d'un index du dictionnaire (`null` pour `-1`)                 |
| `addressIndex(batch, address)`                             | index d'une adresse dans le lot, ou `-1`                              |
| `mintOf`, `traderOf`, `poolOf`, `quoteMintOf` `(batch, i)` | adresse de la ligne `i`                                               |
| `sideOf`, `protocolOf` `(batch, i)`                        | `"buy"`/`"sell"`, `"pumpfun"`/`"pumpswap"`                            |
| `tradeAt(batch, i)`                                        | la ligne en objet `Trade` (`NaN` → `null`) ; pratique, mais plus lent |
| `hourStartMs(hour)`                                        | première milliseconde d'une heure                                     |
| `candles(ctx, mint, options)` / `candlesPlan(mint, options)` | bougies d'un token par `ctx.compute` (voir « Bougies »)             |
| `SignalFlag`                                               | bits de `signalFlags` (signaux de manipulation)                       |
| `Side`, `Protocol`, `NO_ADDRESS`, `HOUR_MS`, `SOL_MINT`    | constantes                                                            |
| `isFinal(result)`                                          | un `JobResult` ne changera plus                                       |
| `isDelivery(args)`, `isCompletion(args)`                   | reconnaître les arguments d'un abonnement ou d'un `onComplete`        |
| `isSdkError(error, code?)`                                 | l'erreur vient d'un appel `ctx` (avec ce code)                        |

## Travaux parallèles

`ctx.jobs.start` lance une fonction du programme dans **sa propre exécution**,
qui démarre tout de suite si le compte a de la place : jusqu'à **8 exécutions
en même temps par compte** (celle qui attend comprise), les autres attendent
dans la file. `ctx.jobs.wait` attend leur fin.

```ts
const ids = [];
for (const cell of cells)
  ids.push(await ctx.jobs.start({ function: "cell", args: cell }));
const results = await ctx.jobs.wait(ids, { timeoutMs: 50_000 });
for (const r of results) {
  if (r.status === "succeeded") use(r.result);
  else if (r.status === "failed") report(r.error.code);
  else if (!isFinal(r)) stillRunning(r.id); // timeoutMs atteint
}
```

Un `JobResult` vaut :

```ts
| { id, status: "queued" | "running" }
| { id, status: "succeeded", result: Json }
| { id, status: "failed", error: { kind, code, message } }
| { id, status: "cancelled" | "expired" | "acknowledged" }
```

- `wait` renvoie les résultats **dans l'ordre des ids**. Il ne lève pas
  d'erreur si un travail échoue : regardez `status`.
- À `timeoutMs`, `wait` rend la main avec les statuts du moment. Attendre ne
  consomme pas de CPU mais compte dans les **60 s de durée** de l'exécution qui
  attend (seule l'attente des lectures d'historique n'y compte pas, voir
  [Limites](#limites-des-fonctions-hébergées)).
- Les reprises (`ctx.jobs.continue`) sont suivies : `id` reste celui que vous
  avez reçu, le statut est celui de la dernière exécution de la chaîne.
- 32 travaux au plus par exécution, profondeur 16. Les travaux partagent le
  **budget du workflow** de leur parent (60 s de CPU, 1 GiB lu, 180 s de
  lecture d'historique, 256 tentatives au total). Chaque exécution réserve en
  démarrant une **part** de ce qui reste du budget : sa limite normale (10 s
  de CPU, 256 MiB, 30 s de lecture) quand ce qui reste le permet, sinon ce qui
  reste divisé entre elle et les autres exécutions du workflow **en cours**,
  jamais moins d'un quart de sa limite normale tant qu'il en reste. Une
  exécution seule a donc toujours sa limite entière (avant le 13/11, le reste
  était toujours divisé par 8 : 128 MiB, 7,5 s et 22,5 s au lieu de 256 MiB,
  10 s et 30 s). Un parent et 7 enfants peuvent tourner en même temps ; leurs
  limites sont alors un peu plus basses. À la fin de chaque exécution, la part non consommée est rendue au
  workflow. Une exécution n'est refusée (`workflow_budget_exhausted`) que
  quand un des budgets est épuisé.
- Un travail **démarre tout de suite**, sans attendre la fin de son parent.
  Son id est **déterministe** : l'id du parent et le rang de l'appel
  (`0`, `1`, `2`… dans l'ordre des `ctx.jobs.start` de l'exécution). Si le
  parent est relancé (nouvelle tentative après une panne), son `n`-ième
  `jobs.start` retrouve le même travail : pas de doublon, et un travail déjà
  fini n'est pas recalculé (`wait` rend son résultat tout de suite). Gardez
  donc le même ordre de lancement d'une tentative à l'autre. Si une nouvelle
  tentative lance au même rang une autre fonction, d'autres `args` ou un autre
  `onComplete`, `jobs.start` lève `child_mismatch` (au lieu de rendre en
  silence l'ancien travail, qui calcule autre chose).
- Un parent qui échoue pour de bon (sans nouvelle tentative) ou qui est annulé
  annule les travaux qu'il a lancés et qui tournent encore. Une nouvelle
  tentative du parent, elle, les garde.
- Au plus 7 exécutions d'un compte attendent dans `wait` en même temps (une
  place reste toujours libre pour les travaux attendus) ; au-delà, `wait`
  lève `job_wait_limit`, rattrapable.
- `onComplete: "nom"` appelle en plus cette fonction à la fin du travail, avec
  `{ kind: "completion", executionId, status }`.
- `ctx.invoke` reste l'outil pour un appel immédiat, dans la même exécution,
  sans parallélisme.

Une grille de paramètres peut aussi s'évaluer **en un seul parcours** : lire
l'historique une fois et faire avancer plusieurs positions à la fois coûte
souvent moins qu'un travail par cellule qui relit les mêmes heures. Les deux
sont possibles ; le choix vous appartient.

Pour un très long calcul, `return ctx.jobs.continue({ ...progress })` termine
l'exécution et en relance une avec un tas mémoire neuf, la même version de code
et le même budget de workflow. Le parcours par heure rend la reprise simple :
gardez la dernière heure traitée et reprenez avec `sinceMs` à l'heure suivante.

## Abonnements

Une analyse active est un ensemble d'abonnements persistants : aucune boucle ne
tourne en permanence. Déclarez-les dans `subscriptions` ou changez-les avec
`ctx.subscriptions.set/remove`.

```ts
subscriptions: {
  crossings: {
    function: "onVolume",
    trigger: { kind: "volume", thresholdRaw: "100000000000", quote: SOL_MINT },
    recovery: "replay",       // "latest" : repartir du présent après une coupure
    maxReplayEvents: 1000,    // 1 à 10 000, plafonné à 1 000 par le runtime
  },
},
```

| `trigger.kind`   | Champs                                                                                       | Quand                                                                    |
| ---------------- | -------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| `trade`          | `mint?`, `wallet?`                                                                           | chaque trade publié (filtré)                                             |
| `volume`         | `thresholdRaw` (entier en unités brutes), `mint?`, `quote?`, `windowMs?` (1 000 à 3 600 000) | volume cumulé depuis la création, ou sur les `windowMs` dernières millisecondes, qui franchit le seuil |
| `priceVariation` | `mode` (`rise`/`fall`/`both`), `factor` (1,01 à 11, 4 décimales au plus), `durationMs` (15 000 à 3 600 000), `mint?` | signal de variation de prix en direct ([signaux](PRICE_SIGNALS_LIVE.md)) |
| `interval`       | `everyMs` (1 000 à 86 400 000)                                                               | appel périodique                                                         |
| `poolEvent`      | `mint?`, `events?` (`migrate`, `createPool`, `add`, `remove`, `create`)                      | événement de pool publié en direct (migration, liquidité, création)      |

La fonction reçoit une **livraison** (`isDelivery(args)`) :

```ts
{ kind: "events", subscription: "crossings", events: [
  { kind: "volume", operation: { id, mint, trader, side, quote, token, time, order, … } },
  { kind: "gap", reason: "retention" | "replay_limit" | "missing_events" | "source_reset" | "window_not_observed" | … },
] }
```

- `trade` et `volume` portent l'opération au format JSON de l'API publique,
  avec `id` = `"hour:line:op"`, **le même identifiant que dans les colonnes**
  (`tradeId(batch, i)`) : un trade reçu en direct et relu plus tard dans
  l'historique se reconnaît. `operationTradeId(op)` le lit.
- `poolEvent` : `{ kind: "poolEvent", event }`, `event` (type `PoolEvent`)
  au format d'une opération : `kind` (`"migrate"`…), `code` (valeur de
  `MarketEvent`, celle de `market.event` dans les colonnes), `mint`, `pool`
  (pour une migration, **le nouveau pool PumpSwap**), `trader` (le
  fournisseur de liquidité d'un `add`/`remove`, `null` s'il y en a plusieurs
  dans la ligne ou pour un autre type), `token`/`quote`
  (total ajouté ou retiré par toutes les opérations de liquidité de la ligne,
  non signé, `"0"` sinon et du côté inchangé
  d'un changement d'un seul côté ; une ligne `changeLiquidity` du
  fournisseur est un `add` ou un `remove`), `market` (réserves brutes
  **après** la ligne, frais, signataire), `time`, `order` et `id` =
  `"hour:line:65535"`, l'identifiant de la ligne d'événement de
  `withEvents`. Mêmes valeurs que l'historique relu plus tard. Sans `mint` :
  les événements de tous les tokens ; sans `events` : tous les types,
  y compris ceux ajoutés plus tard.
  ```ts
  exits: { function: "onExit", recovery: "replay",
    trigger: { kind: "poolEvent", mint, events: ["migrate", "remove"] } },
  ```
  Les événements de pool sont gardés plusieurs heures côté service (20 000
  au plus), contre une trentaine de secondes pour les trades : une livraison
  longue ne les perd pas. `maxReplayEvents` compte les événements de
  l'abonnement (pas les trades).
  Délai : le fournisseur envoie la ligne 7 ms après son horodatage (médiane,
  99 % sous 22 ms) ; le collecteur l'écrit au plus 1 s après réception, puis
  token-api l'indexe (heure ouverte, `withEvents`) et la publie en 100 ms au
  plus, et funrun la lit à son tour suivant (250 ms au plus). Soit environ
  0,6 s en moyenne et 1,4 s au plus de la réception à la mise en file de la
  livraison, hors démarrage de l'exécution (rejeu local :
  `examples/live_latency.rs`).
- Les livraisons d'**un même abonnement** sont traitées **une à la fois, dans
  l'ordre** : la suivante attend que la précédente soit finie, nouvelles
  tentatives et `continue` compris. Des abonnements différents, les travaux
  lancés à la main et les grilles tournent, eux, en parallèle (8 exécutions
  par compte).
- `trade` et `volume` : funrun lit le flux de trades une seule fois par tour
  (toutes les 250 ms environ) pour tous les abonnements, et chacun y prend ses
  propres événements. `maxReplayEvents` compte **les événements de
  l'abonnement** (pas tous les trades du marché) : un abonnement filtré
  (`mint`, `wallet`, un `volume`) suit le marché quel que soit son débit, et
  ne reçoit aucune livraison tant que rien ne correspond. Une livraison porte
  au plus 32 événements de l'abonnement ; s'il en a davantage en attente, la
  suivante reprend juste après. Il ne reçoit `replay_limit` que si plus de
  `maxReplayEvents` de ses événements attendent : les plus anciens sont
  sautés, en un seul `gap`. Les trades sont gardés environ 10 000 publications
  (une trentaine de secondes, moins aux pointes du marché) : un abonnement
  arrêté plus longtemps reçoit un `gap` `retention` pour tout le trou, puis
  au besoin un `replay_limit` si ce qui reste de ses événements dépasse
  `maxReplayEvents`. Avec `recovery: "latest"`, un abonnement neuf part du présent, et
  un abonnement qui n'a pas été servi depuis plus de 5 s (coupure, longue
  livraison) saute au présent avec un seul `gap` `recovery_disabled`.
- `volume` **sans** `windowMs` : le volume cumulé depuis la création du token
  franchit le seuil ; une seule fois par token.
- `volume` **avec** `windowMs` (fenêtre glissante) : l'abonnement se déclenche
  sur le trade qui fait passer le volume du token sur `(t − windowMs, t]`
  (temps du fournisseur, par token et devise) d'**en dessous** du seuil à **au
  moins** le seuil. Il se **réarme** quand le volume de la fenêtre redescend
  sous le seuil (les trades anciens sortent de la fenêtre) : le trade suivant
  qui le refait franchir déclenche de nouveau. Un volume qui reste au-dessus
  ne redéclenche pas. L'événement ajoute `windowMs` et `windowQuoteRaw` (volume
  de la fenêtre après ce trade). Exemple : seuil 10 SOL sur 60 s, trades de
  4 SOL à 0, 20 et 40 s → déclenche à 40 s (12 SOL) ; plus rien jusqu'à ce que
  la fenêtre retombe sous 10 SOL, puis un nouveau franchissement déclenche.
- La fenêtre est tenue en mémoire par funrun, partagée par tous les
  abonnements. Après un redémarrage de funrun, une perte du flux de marché
  (`streamLosses`, trou de séquence) ou une fenêtre agrandie, elle ne
  déclenche qu'une fois une fenêtre entière observée de nouveau, plus 30 s de
  marge pour les horodatages en retard. Les trades de l'abonnement que la
  fenêtre n'a pas pu juger (pendant ce temps, ou parce que l'abonnement a
  plus de la plus grande fenêtre + 10 min de retard sur le flux) ne sont
  jamais sautés en silence : ils donnent un événement
  `{kind: "gap", reason: "window_not_observed", after, resumeAfter, missed}`
  (un au plus par livraison). Un horodatage du fournisseur plus d'une minute
  après sa réception est ramené à la réception + 1 min. Mémoire mesurée :
  environ 29 Mio pour une heure de marché réelle (925 000 trades) avec
  `windowMs` = 1 h ; plafond 4 millions de trades (~130 Mio, une heure plus
  10 min au pic mesuré × 1,4), au-delà la fenêtre repart de zéro et le dit
  par ces mêmes `gap`.
- `priceVariation.factor` : 1,01 à 11, quatre décimales au plus ; les entiers
  2 à 11 gardent le même sens. `rise` : prix final ≥ départ × facteur ;
  `fall` : prix final ≤ départ ÷ facteur. Une baisse de 10 % est donc le
  facteur 1/0,9 ≈ 1,1111 ; `priceFactor(20)` donne 1,2 (+20 %) et
  `priceFactor(-10)` donne 1,1111 (−10 %, arrondi vers le bas pour qu'une
  baisse d'exactement 10 % déclenche). Un petit facteur déclenche beaucoup :
  ×1,01 global se déclenche sur presque tous les tokens actifs.
- Le service de prix partage ses règles entre tous les abonnements
  identiques : au plus **128 règles globales distinctes** et **4 096 règles
  distinctes sur un token**, 16 384 baux ; au-delà, `price_rule_limit`
  (statut `unavailable`).
- `interval` : `{ kind: "interval", scheduledAt }`. Prix : `priceVariation`
  (`signal`), `priceStatus` (`status`) et des `gap` dédiés (`price_coverage`,
  `lease_recovery`…), comme dans les [signaux en direct](PRICE_SIGNALS_LIVE.md).
- Livraisons groupées par 32 événements au plus, une seule en attente par
  abonnement (contre-pression). Un `gap` dit explicitement ce qui a été perdu.
- 64 abonnements par programme, dont 8 abonnements de prix par compte au plus.
- Une erreur non rattrapée met l'abonnement en pause (sauf une panne de notre
  côté, réessayée, et `account_memory_limit`) ; `inspect` l'affiche,
  redéployer ou remplacer l'abonnement le réactive.
- Les baux des abonnements de prix sont enregistrés : après un redémarrage du
  service, un bail encore valide ne produit pas de `gap` `lease_recovery`.

## Stockage

Trois espaces par **compte** (partagés par tous ses programmes), pour ce qui ne
tient pas dans l'état : cache de résultats de backtests, fichiers
intermédiaires, gros jeux de données, résultats à récupérer plus tard par HTTP.

| Espace              | Taille max par compte | Durée de vie d'un objet             |
| ------------------- | --------------------- | ----------------------------------- |
| `ctx.storage.short` | 1 GiB                 | 24 h après sa **dernière écriture** |
| `ctx.storage.long`  | 500 MiB               | 7 jours après sa dernière écriture  |
| `ctx.storage.durable` | 50 MiB              | **jamais** (positions ouvertes, journal d'ordres) |

Lire ne prolonge pas la durée de vie : réécrivez un objet pour le garder.
Dans `durable`, rien n'expire : `expiresAt` vaut `null` et la réponse HTTP n'a
pas d'en-tête `x-expires-at` ; supprimez vous-même ce qui ne sert plus.

L'interface suit celle du stockage de Lakebed (`put`, `get`, `head`, `delete`,
`list`, mêmes codes d'erreur), avec quelques aides en plus :

```ts
const area = ctx.storage.short;

// put(key, body, { contentType, metadata, ifAbsent })
await area.put(`bt/${mint}.csv`, csv, {
  contentType: "text/csv",
  metadata: { strategy: "momentum" },
});
const obj = await area.get(`bt/${mint}.csv`);   // { body, contentType, metadata, size, … } | null
const head = await area.head(`bt/${mint}.csv`); // sans le contenu
const part = await area.get("prices.bin", { offset: 0, length: 4096 }); // une plage
const objects = await area.list("bt/", { maxObjects: 100 }); // [{ key, size, contentType, lastModified, expiresAt }]
await area.delete("old");                     // ne fait rien si absent

// Aides : JSON, texte, écriture morceau par morceau
const hit = await area.getJSON(`cache/${key}`);
await area.putJSON(`cache/${key}`, result);   // contentType application/json
const w = await area.writer("dataset.csv", { contentType: "text/csv" });
for (const part of parts) await w.write(part);
await w.close();                              // visible seulement ici

const u = await area.usage(); // usedBytes, committedBytes, reservedBytes, uncertainBytes, deletingBytes, quotaBytes…
```

- **Clés** : 1 à 512 octets UTF-8, sans caractère de contrôle. `/` n'est qu'un
  caractère (pratique pour les préfixes) : une clé n'est jamais un chemin de
  fichier. `list` rend un tableau avec en plus `cursor` et `truncated` : page
  suivante avec `{ after: page.cursor }` (`cursor` vaut `null` à la fin).
- **Ce qui compte dans le quota** : chaque objet compte au moins 4 KiB, plus
  sa clé et ses métadonnées (un objet vide n'est pas gratuit). Au plus
  100 000 objets par espace ; au-delà, `quota_exceeded`.
- **Contenu** : 64 MiB au plus par objet, envoyé par morceaux de 4 MiB.
  `contentType` vaut `text/plain` pour une chaîne, sinon
  `application/octet-stream`. Les exécutables, le HTML et les scripts sont
  refusés (`blocked_type`), par type déclaré ou par leurs premiers octets.
- **Métadonnées** : 16 entrées au plus ; noms `a-z`, `0-9`, `-` ; valeurs en
  ASCII imprimable (1024 caractères), 4 KiB en tout. Servies par HTTP en
  en-têtes `x-meta-<nom>`.
- **`ifAbsent: true`** : échoue (`already_exists`) si la clé existe déjà.
- **`ifMatch: etag`** (sur `put` et `delete`) : n'écrit ou ne supprime que si
  l'objet a encore cet `etag` (`"*"` : n'importe quel objet existant), sinon
  `precondition_failed`. La vérification se fait dans la même opération que
  l'écriture : de deux exécutions qui ont lu le même `etag`, une seule passe.

  ```ts
  const d = ctx.storage.durable;
  const pos = await d.get("positions");
  const next = update(pos ? JSON.parse(new TextDecoder().decode(pos.body)) : {});
  await d.putJSON("positions", next, pos ? { ifMatch: pos.etag } : { ifAbsent: true });
  ```
- **Immédiat** : une écriture est visible tout de suite par les autres
  exécutions et par HTTP, et n'est **pas** annulée si l'exécution échoue
  ensuite (contrairement à `ctx.state`). Deux écritures de la même clé : la
  dernière gagne.
- **Quotas** : une écriture qui ferait dépasser l'espace échoue avec
  `quota_exceeded`, même quand plusieurs exécutions écrivent en même temps ;
  rien n'est écrit. Remplacer un objet ne compte que la différence. Les
  envois en cours comptent dès leur début (`usage().reservedBytes`,
  `uncertainBytes`), comme dans le registre de Lakebed.
- **Par exécution** : 1 GiB lu + écrit (`io_limit`), 4 `writer()` ouverts
  (`upload_limit`) ; chaque morceau de 4 MiB est un appel `ctx`.
- **Par compte** : 64 MiB/s lus + écrits, fonctions et HTTP ensemble ; au-delà
  les appels attendent leur tour (5 s au plus, sinon `storage_rate_limited`,
  à réessayer). Le temps compté dans `storageMs` est le travail (disque,
  encodage base64), pas cette attente. `get(clé, { length: 0 })` ne lit rien
  (l'en-tête seul).
- **Serveur plein** : le stockage de tous les comptes a un plafond (50 Go par
  défaut). `short` et `long` s'arrêtent 5 Go avant : `durable` (positions,
  journaux) reste écrivable. Plein : `unavailable`. Lire un objet
  entier le met en mémoire (256 MiB par exécution) : lisez les très gros
  objets par plages. Objet réécrit pendant une lecture en plusieurs
  morceaux : `value_changed`, relisez.

### Par HTTP

Les mêmes objets se lisent et s'écrivent avec la clé d'API, sans WebSocket :
une fonction range ses résultats, vous les récupérez quand vous voulez. Mêmes
espaces et même compte que `/v1/functions/*` (il faut les fonctions activées).
Chaque requête compte **1** dans la limite de débit de l'API HTTP (voir
[Limites de l'API HTTP](#limites-de-lapi-http)), quelle que soit sa taille
(le supplément « 1 par Mio » n'existe plus).

| Requête                                                     | Effet                                                      |
| ----------------------------------------------------------- | ---------------------------------------------------------- |
| `GET /v1/functions/storage/{espace}/{clé}`                   | le contenu (`Range`, `If-None-Match` acceptés)              |
| `HEAD /v1/functions/storage/{espace}/{clé}`                  | les en-têtes seuls                                          |
| `PUT /v1/functions/storage/{espace}/{clé}`                   | range le corps (`content-length` obligatoire, ≤ 64 MiB)     |
| `DELETE /v1/functions/storage/{espace}/{clé}`                | supprime (204, même si absent)                              |
| `GET /v1/functions/storage/{espace}?prefix=&cursor=&limit=`  | `{ objects, cursor }` (passez `cursor` pour la suite)       |
| `GET /v1/functions/storage/usage`                           | l'usage des trois espaces                                   |

Au plus 4 requêtes de stockage d'un compte en même temps (429
`storage_busy` au-delà : attendez qu'une finisse). Un envoi ou un
téléchargement plus lent que 64 KiB/s après ses 10 premières secondes est
coupé, comme un client qui ne lit plus pendant 30 s.

```sh
# Résultat rangé par une fonction
curl -H "authorization: Bearer $ZYRK_API_KEY" \
  https://api.example/v1/functions/storage/short/bt/run-42.csv -o run-42.csv

# Un jeu de données pour une fonction
curl -X PUT -H "authorization: Bearer $ZYRK_API_KEY" \
  -H "content-type: text/csv" -H "x-meta-source: export" \
  --data-binary @prices.csv \
  https://api.example/v1/functions/storage/long/in/prices.csv
```

Réponses d'un `GET` : `content-type`, `content-length`, `etag`,
`last-modified`, `x-expires-at` (ISO 8601), `x-meta-*`, `accept-ranges`
(206 et `content-range` avec `Range`, 304 si `If-None-Match` correspond).
`{espace}` : `short`, `long` ou `durable`. Le HTML, le JavaScript et le XML
(SVG compris) sont toujours servis en téléchargement (`content-disposition:
attachment`), jamais affichés. Sur `PUT`, `If-None-Match` n'accepte que `*`
(400 sinon). `PUT` avec `If-None-Match: *` =
`ifAbsent` ; `PUT` ou `DELETE` avec `If-Match: "<etag>"` = `ifMatch` (412
`precondition_failed` si l'objet a changé ou n'existe pas). Erreurs : `{ "error": { kind,
code, message } }` avec le statut du code (table ci-dessous). Une clé dont un
morceau entre `/` est vide, `.` ou `..` ne passe pas dans une URL (refusée en
`400 invalid_request`) : elle reste utilisable depuis les fonctions. Dans le client du SDK :
`new FunctionsClient(config).storage("short").get(key)` (et `head`, `put`,
`delete`, `list`, `usage`).

| Code             | Statut HTTP | Quand                                                     |
| ---------------- | ----------- | --------------------------------------------------------- |
| `quota_exceeded` | 413         | espace `short`/`long` du compte plein                     |
| `too_large`      | 413         | objet > 64 MiB                                            |
| `not_found`      | 404         | aucun objet (HTTP ; en fonction, `get`/`head` rendent `null`) |
| `invalid_request`| 400         | clé, métadonnées, plage ou corps refusés                  |
| `forbidden`      | 403         | fonctions désactivées pour le compte                      |
| `unavailable`    | 503         | stockage indisponible, plein, ou désactivé sur ce serveur |
| `blocked_type`   | 415         | exécutable, HTML ou script                                |
| `already_exists` | 409         | `ifAbsent` et la clé existe                               |
| `value_changed`  | 409         | objet réécrit pendant une lecture en morceaux             |
| `io_limit`       | 429         | plus de 1 GiB lu + écrit par l'exécution                  |
| `upload_limit`   | 429         | plus de 4 `writer()` ouverts                              |
| `precondition_failed` | 412    | `ifMatch` / `If-Match` : l'objet a changé ou n'existe pas |
| `storage_rate_limited` | 429   | plus de 64 MiB/s lus + écrits par le compte (réessayer)   |
| `storage_busy`   | 429         | plus de 4 requêtes HTTP de stockage du compte à la fois  |
## Rejouer l'historique (replay)

Un **replay** envoie à une fonction les événements passés (trades, volumes,
événements de pool, signaux de prix, intervalles), **dans le format exact des
livraisons en direct** : le même code sert aux tests et au direct.

```ts
// Depuis un client (passerelle : POST /v1/functions/programs/{p}/replay)
const r = await client.replay("bot", {
  subscription: { function: "onTrades", trigger: { kind: "trade", mint } },
  sinceMs: Date.parse("2026-11-07T04:00:00Z"),
  untilMs: Date.parse("2026-11-07T06:00:00Z"),
  speed: "max",
  // batchSize: 1000,                       // facultatif : lots plus gros que le direct
  // keepStorage: { to: "long" },           // facultatif : garder ce que le replay a stocké
});
// Les emits et les résultats arrivent en direct : lisez-les pendant le replay.
let after = 0;
for (;;) {
  const items = await client.replayEmits(r.id, after); // libère tout jusqu'à `after`
  for (const item of items) after = item.seq;           // { kind: "emitted" | "execution", … }
  const status = await client.replayStatus(r.id);       // statut, progression, usage
  if (status.status !== "running" && items.length === 0) break;
  await new Promise((ok) => setTimeout(ok, 500));
}
await client.cancelReplay(r.id);

// Depuis une fonction (pas depuis un replay)
await ctx.subscriptions.replay({ subscription, mints: [a, b], sinceMs, untilMs });
```

Routes funrun (préfixe `/v1/functions` côté passerelle) : `POST
programs/{p}/replay` (202, l'enregistrement), `GET programs/{p}/replays`,
`GET replays`, `GET replays/{id}`, `POST replays/{id}/cancel`, `GET
replays/{id}/executions?after=N` (exécutions encore en cours en mode
travaux), `GET replays/{id}/emits?after_seq=N` (le flux direct, ci-dessous).

**Résultats en direct (rien n'est gardé 24 h).** Les `ctx.emit` et le
résultat de chaque livraison ne sont **pas** stockés : ils vous sont envoyés
pendant le replay, comme le flux d'un abonnement en direct, par `GET
replays/{id}/emits?after_seq=N` (200 éléments au plus par appel). Chaque
élément a un `seq` (1, 2, 3…), dans l'ordre où les choses se sont passées :
`{ seq, kind: "emitted", executionId, function, attempt, createdAt, data }`
pour un `ctx.emit`, puis `{ seq, kind: "execution", execution: { id, status,
result, error, logs, usage, … } }` pour le résultat de la livraison. Lire
après `N` **libère** les éléments 1 à N : repassez le dernier `seq` reçu. Ce
qui attend d'être lu est borné (16 Mio par replay, 32 Mio par compte,
`FUNRUN_REPLAY_FEED_*`) : au-delà, le replay **se met en pause** (sa place
d'exécution est rendue) jusqu'à ce que vous lisiez ; sans lecture pendant
2 min, il échoue avec `replay_feed_full`. Un replay fini garde ses éléments
non lus 15 min (moins si un autre replay du compte a besoin de la place).
Seul l'enregistrement du replay (statut, progression, usage, erreur,
`keptStorage`) est gardé, 24 h.

**Durée.** Un replay dure **30 minutes au plus** en temps réel, attentes
comprises (préparation de l'historique, pause du flux) :
`replay_duration_limit` au-delà (`FUNRUN_REPLAY_MAX_DURATION_MS`). Découpez
les longues fenêtres. Une place de replay n'est donc jamais gardée plus
longtemps par un replay inactif.

**Portée.** `subscription` est la même spécification qu'un abonnement
(`recovery` facultatif, ignoré). Un trigger avec `mint` lit ce token ; sans
`mint`, `mints` (1 à 100 tokens) les lit tous **fusionnés dans un seul ordre** ;
sans l'un ni l'autre, **tous les tokens** (fenêtre d'1 h au plus). Un `trade`
avec `wallet` sans `mint` lit tous les tokens puis filtre le trader.
`interval` ne lit rien : il avance sur l'horloge simulée.

**Ordre.** Fichier d'heure par fichier d'heure ; dans une heure, l'ordre réel
on-chain `(slot, txIndex, eventIndex)` de `order.t2` ; les événements de pool
après les trades de leur ligne, comme en direct. Une heure sans `order.t2`
courant, ou une opération sans position connue, reste dans l'ordre du
fournisseur et l'événement porte **`orderFallback: true`** (compté dans
`progress.orderFallbacks`). Mesuré sur une heure réelle ordonnée : 832 535
événements, 0 hors ordre, 1 sans position.

**Livraisons.** Comme en direct : `{ kind: "events", subscription, events }`,
32 événements au plus (`interval` : un tick par livraison, comme en direct
quand il est à l'heure), une livraison à la fois (la suivante attend que la
précédente et ses suites soient finies), `publishSeq` propre au replay
(1, 2, 3…). Seul ajout : `replay: { id, delivery, clockMs, sinceMs, untilMs,
simulated: true }`. Les trous deviennent des `gap` à leur place :
`history_gap` (trou de collecte), `retention` (avant la rétention),
`not_sealed` (heure pas encore scellée), avec `fromMs`/`toMs`. Les
déclencheurs sont **ceux du direct** (même classement, même fenêtre glissante
de `volume`, qui repart après un `gap` comme après une perte en direct ; même
moteur de prix pour `priceVariation`, recréé pour le replay).

**Lots plus gros (`batchSize`, facultatif).** `batchSize: N` (1 à 1 000)
livre jusqu'à N événements par livraison au lieu de 32 : même ordre, mêmes
`gap`, mêmes objets, seulement coupés en lots plus longs (le direct n'envoie
jamais plus de 32 événements). Les limites qui suivent le nombre
d'événements sont multipliées par k = ⌈N / 32⌉ pour ces livraisons :
arguments (128 Kio × k), sortie (résultat, logs, `emit` : 64 Kio × k) et
opérations `ctx` (10 000 × k) ; le CPU, la durée et la mémoire d'une
exécution restent ceux du direct (une fonction lourde doit garder des lots
plus petits). Pas pour `interval` (un tick par livraison). Sans `batchSize`, les lots sont ceux du direct. Le lanceur local
accepte la même option (`runner.replay({ …, batchSize })`).

*Quand l'utiliser.* Pour un replay long ou sur beaucoup de tokens, quand la
vitesse compte, avec une fonction qui traite chaque événement vite et
indépendamment des autres. Gain mesuré : jusqu'à ~2× plus rapide que les lots
par défaut (tous les tokens × 1 h, fonction « copie » : 108 s → 53 s avec
`batchSize: 1000` ; voir *Coût mesuré* plus bas). Le compromis : le CPU
(10 s), la durée (60 s) et la mémoire (256 MiB) **par livraison** restent ceux
du direct, alors qu'une livraison porte k fois plus d'événements ; une
fonction lourde (lectures `ctx.data.*`, calcul par événement) garde donc des
lots plus petits, ou ceux par défaut. Les décisions sont identiques quelle que
soit la taille des lots (mêmes événements, même ordre, même état) : seul le
découpage en livraisons change.

**Exécution.** Le pilote du replay exécute lui-même ses livraisons, une à la
fois, dans une des places de replay du compte (voir les quotas), sans passer
par la file d'attente : chaque livraison reste une exécution ordinaire
(nouveau contexte, mêmes limites, même budget, mêmes nouvelles tentatives
sur une panne d'infrastructure, même échec définitif), mais son état
(`ctx.state` du replay), ses `ctx.emit` et son résultat sont gardés en
mémoire et écrits **par lots**, au plus toutes les secondes (ou toutes les
1 024 livraisons) et à la fin. L'identifiant d'exécution d'une livraison est
dérivé du replay et de son numéro. Si une livraison appelle
`ctx.jobs.start`, `ctx.jobs.wait` ou `ctx.jobs.result`, qui ont besoin
d'exécutions enregistrées, cette tentative s'arrête sans rien valider (ses
`emit` sont retirés), l'état et les livraisons précédentes sont écrits, et
la livraison est **relancée comme travail en file** ; le replay continue
ainsi jusqu'à la fin (plus lentement, une écriture par livraison).

**Ce qui diffère du direct.**

- Horloge simulée : `replay.clockMs` est l'horloge du dernier événement de la
  livraison ; `deliveryNow(delivery)` la donne (et `Date.now()` en direct).
  `Date.now()` reste l'heure réelle dans un replay. L'horloge **ne recule
  jamais** : dans l'ordre on-chain, les horodatages du fournisseur ne sont pas
  toujours croissants, l'horloge d'un événement est donc la plus petite heure
  des événements qui le suivent dans la page (500 événements). Les `gap` sont
  placés sur cette horloge : jamais avant un événement plus ancien qu'eux
  dans la page.
- `ctx.data.*` (`tokenTotals`, `tokenInfo`, `tokenTrades`…) lit l'historique
  **d'aujourd'hui**, pas l'état à l'heure simulée : un total ou une
  métadonnée lus pendant un replay incluent ce qui s'est passé après
  `clockMs`. Pour une lecture « à l'époque », bornez vos lectures avec
  `untilMs: delivery.replay.clockMs` (`tokenTrades`, `walletTrades`).
- `time.receivedMs` est la réception d'origine ; la latence n'a pas de sens
  (livraison aussi vite que possible, `speed: "max"` seul).
- `signalEligible` vaut toujours `true`. `cumulativeQuoteRawAfter` /
  `sinceCreationComplete` (volume depuis la création) ne sont connus que pour
  les tokens **créés dans la fenêtre** (comme le direct ne les connaît que pour
  les tokens créés depuis son démarrage) ; un `gap` les rend incomplets.
- `priceVariation` : le moteur démarre au début de la fenêtre et se « chauffe »
  `durationMs` avant le premier signal ; pas d'événement `priceStatus` ;
  fenêtre de 6 h au plus, **tokens nommés** (`mint` ou `mints`, 100 au plus :
  pas de replay de prix sur tous les tokens). La réception simulée est
  l'horodatage.
- Heures scellées seulement : l'heure ouverte n'est pas rejouée (`not_sealed`).
- Envois groupés : `/emits`, `progress` et `usage` avancent par lots (au plus
  une seconde de retard) ; un redémarrage arrête le replay
  (`service_restarted`), annule ses travaux en file et efface son brouillon.
  Si le dernier lot ne peut pas être enregistré, le replay est `failed` (pas
  `succeeded`) ; les mesures du compte sont enregistrées à part, avant le
  contrôle de `stateVersion`, et ne se perdent pas.
- Une livraison n'occupe pas la file d'attente du compte : `service_capacity`
  (file pleine) ne la retarde pas ; elle attend une place d'exécution.
- Une livraison qui passe en file (premier `ctx.jobs.start`, `wait` ou
  `result`) refait son début : ce qu'elle a écrit dans `ctx.storage` avant cet
  appel est écrit deux fois (dans le brouillon), et son CPU compte deux fois
  dans les mesures du compte, mais pas dans le budget du workflow (la
  tentative abandonnée n'y compte pas). En mode travaux, la livraison garde
  ses limites × ⌈batchSize / 32⌉ ; ses sous-travaux ont celles du direct.
  Les exécutions finies d'une livraison quittent la base pour le flux : un
  `ctx.jobs.result` d'une livraison suivante sur elles répond
  `execution_not_found`.
- Un changement de `stateVersion` du programme arrête le replay
  (`state_version_changed`) au prochain lot d'écritures, pas sur la livraison
  qui suit le déploiement.

**Stockage du replay.** `ctx.storage` (les trois espaces) lit et écrit
pendant un replay dans un **espace brouillon propre au replay** : vide au
départ, jamais les vrais objets du compte (rien n'y est lu ni modifié). Ce
brouillon compte dans le quota `short` du compte (1 Gio, avec les objets
`short` du compte) tant que le replay tourne, puis il est **effacé à la fin**
(et au redémarrage du service). Pour garder ce que le replay a produit :
`keepStorage: { to: "long" | "durable", from?: "short" | "long" | "durable",
keys?: [clés] }` copie, à la fin d'un replay réussi, les objets de l'espace
`from` du brouillon (par défaut le même nom que `to`), ou seulement `keys`
(1 000 au plus), vers l'espace `to` du compte, dans son quota habituel. Si
tout ne tient pas, **rien** n'est copié : l'enregistrement porte
`keptStorage: { copied: false, error: { code: "quota_exceeded", … } }` (sinon
`{ copied: true, objects, bytes }`) ; le replay reste `succeeded`.

**Isolation.** Un replay ne déclenche **aucun webhook** (`ctx.webhook.send`
fait les mêmes vérifications qu'en direct puis répond `{ id: null, seq: null,
dropped: true, replayed: true }` ; pas d'alerte d'échec) et n'écrit **rien sur
le flux du compte** (`/v1/events`) : ses `ctx.emit` et les statuts de ses
exécutions restent dans le replay (son flux `/emits`). `ctx.state` lit et
écrit une **copie isolée qui démarre vide** (état propre au replay, supprimé
24 h après sa fin) : deux replays de la même fenêtre donnent les mêmes
livraisons, et l'état réel n'est jamais lu ni modifié. `ctx.subscriptions.set`,
`remove` et `replay` y échouent (`replay_isolated`). Les sous-travaux
(`ctx.jobs.start`, `continue`, `onComplete`) héritent du replay.

Les sous-travaux d'un replay ne voient que les exécutions de ce replay :
`ctx.jobs.result`/`wait` sur une exécution en direct (ou d'un autre replay)
répond `execution_not_found`, et inversement.

**Annulation.** `cancel` passe le replay à `cancelling` et annule ses
exécutions ; il garde sa place dans les quotas tant que son pilote n'est pas
réellement arrêté (au plus une page d'historique en cours), puis `cancelled`.
L'annulation arrête aussi la livraison en cours. L'annulation et le budget de
lecture sont vérifiés avant chaque page d'historique (la page suivante est lue
pendant les livraisons) et entre ses nouvelles tentatives, le budget CPU et de
lecture avant chaque livraison.

**Erreurs.** Une livraison qui échoue définitivement arrête le replay
(`delivery_failed`, comme le direct met l'abonnement en pause). Un redémarrage
de funrun arrête les replays en cours (`service_restarted`) : les relancer.

**Quotas (réglables, valeurs par défaut).**

| Réglage | Défaut | Variable |
| --- | --- | --- |
| replays en cours par compte | 2 | `FUNRUN_REPLAY_CONCURRENT` |
| replays en cours, tous comptes | 3 | `FUNRUN_REPLAY_GLOBAL` |
| exécutions en parallèle de tous les replays d'un compte (livraisons et sous-travaux) | 2 | `FUNRUN_REPLAY_PARALLEL` |
| attente de préparation de l'historique, par page | 30 min | `FUNRUN_REPLAY_SOURCE_WAIT_MS` |
| fenêtre (token ou liste) | 24 h | `FUNRUN_REPLAY_MAX_WINDOW_MS` |
| fenêtre tous tokens | 1 h | `FUNRUN_REPLAY_ALL_TOKENS_WINDOW_MS` |
| tokens de `mints` | 100 | `FUNRUN_REPLAY_MAX_MINTS` |
| CPU des exécutions d'un replay | 10 min | `FUNRUN_REPLAY_CPU_MS` |
| lectures d'un replay (historique rejoué + lectures des fonctions) | 8 Gio | `FUNRUN_REPLAY_READ_MB` |
| livraisons d'un replay | 250 000 | `FUNRUN_REPLAY_MAX_DELIVERIES` |
| événements livrés par un replay (hors `gap`) | 10 000 000 | `FUNRUN_REPLAY_MAX_EVENTS` |
| durée réelle d'un replay, attentes comprises | 30 min | `FUNRUN_REPLAY_MAX_DURATION_MS` |
| emits et résultats en attente de lecture : par replay, par compte | 16 Mio, 32 Mio | `FUNRUN_REPLAY_FEED_MB`, `FUNRUN_REPLAY_FEED_ACCOUNT_MB` |
| attente d'une lecture avant `replay_feed_full` | 2 min | `FUNRUN_REPLAY_FEED_WAIT_MS` |

Pas de limite par jour : un compte relance autant de replays qu'il veut, au
plus 2 à la fois (3 au total sur le service).

Le CPU et les lectures des exécutions d'un replay comptent dans les mesures du
compte (`/v1/measurements`) comme toute exécution, l'historique rejoué aussi
(`readBytes`). Chaque livraison est une exécution ordinaire (budget par
exécution). Toutes les exécutions des replays d'un compte, sous-travaux
compris, partagent `FUNRUN_REPLAY_PARALLEL` (2) des 8 places du compte : il en
reste toujours au moins 6 au direct. Un replay garde sa place d'une
livraison à la suivante tant que l'historique est prêt, et la rend quand il
attend token-api. Les vraies bornes d'un long replay sont son CPU (10 min) et
ses lectures (8 Gio, soit ~4,5 millions d'événements réels de ~1,9 Ko) ; les
plafonds de livraisons et d'événements bornent le travail fixe par livraison
et par événement (de l'ordre de la minute à la vitesse mesurée ci-dessous).

**Coût mesuré** (heure réelle 2026-11-07 04:00, 812 567 lignes, `order.t2`
calculé ; 12 cœurs). Lecture (token-api, `examples/replay_cost.rs`) :

| Portée | Événements | Durée | Événements/s | Heures simulées/min |
| --- | --- | --- | --- | --- |
| 1 token actif | 21 464 | 2,1 s | 10 240 | 28,6 |
| 100 tokens les plus actifs | 571 007 | 76 s | 7 490 | 0,8 |
| tous les tokens | 832 535 | 241 s | 3 450 | 0,25 |

Livraison (funrun, vrai bac à sable, vraies heures du 2026-11-06/07 lues
d'avance depuis token-api, `crates/funrun/tests/replay_bench.rs` ; fonction
vide, ou « copie » : état par token, une décision `emit` par achat suivi ;
12 cœurs) :

| Portée | Événements | vide, lots de 32 | copie, lots de 32 | vide, `batchSize: 1000` | copie, `batchSize: 1000` |
| --- | --- | --- | --- | --- | --- |
| 1 token actif × 24 h | 53 985 | 3,3 s (16 500/s) | 3,6 s (15 200/s) | 2,3 s (23 400/s) | 2,3 s (23 900/s) |
| 100 tokens × 1 h | 570 907 | 35 s (16 500/s) | 67 s (8 600/s) | 27 s (21 300/s) | 44 s (13 000/s) |
| tous les tokens × 1 h | 830 991 | 57 s (14 500/s) | 108 s (7 700/s) | 38 s (22 100/s) | 53 s (15 800/s) |

Un replay en cours occupe environ 1 cœur du service (lecture JSON des pages,
classement, envoi) et 0,8 cœur du bac à sable du compte. Un événement réel
pèse ~1,9 Ko de JSON : le coût restant est surtout le JSON (pages lues,
arguments envoyés au bac à sable, `JSON.parse` dans la fonction) et, par
livraison, un contexte neuf (~1 ms). Sur une heure jamais préparée, la
lecture côté token-api (tableau précédent, préparation comprise) devient la
limite pour 100 tokens et tous les tokens. Préparer une
heure de tous les tokens lit ~1 400 blocs en ~200 s sur un cœur, écrit
~140 Mo de fichiers temporaires compressés et tient sous ~300 Mo de mémoire.
Une fenêtre lit ses heures et, de chaque côté, l'heure voisine seulement
si elle peut contenir des lignes de la fenêtre (ses bornes de lignes le
disent ; inconnues, elle est lue) : en pratique une fenêtre d'une heure de
tous les tokens prépare une heure au lieu de trois.
Une heure préparée sert à toutes les fenêtres et pages qui la lisent (12
heures gardées par défaut). token-api prépare **à part**, sur ses propres
threads de replay (1 par défaut), jamais sur ceux qui servent les lectures :
une requête de replay n'attend jamais une préparation, elle reçoit « revenez
dans N ms » et funrun réessaie sans occuper token-api (voir `docs/API.md`). Un
replay « tous tokens » occupe donc au plus un cœur de token-api et fait
attendre les préparations des autres replays, pas les lectures en direct.

**Alignement avec le lanceur local (`feat/funrun-local-runner`).** Le lanceur
local doit produire les mêmes livraisons à partir des données exportées :
mêmes objets d'événement (opération JSON de l'API, `id` = `hour:line:op`,
`publishSeq` 1, 2, 3… propre au replay), même ordre (heure par heure, chain
order puis ordre fournisseur, événement de pool en `op` 65535 après les trades
de sa ligne), mêmes lots (32, ou `batchSize`), mêmes `gap` (`history_gap`, `retention`,
`not_sealed`, `fromMs`/`toMs`), même champ `replay` (`clockMs` = heure du
dernier événement) et `orderFallback`, même règle du volume depuis la création
(connu seulement pour les tokens créés dans la fenêtre) et état isolé qui
démarre vide. À la fusion : partager `classify_market` (funrun) ou en
reproduire les règles, et vérifier sur une même heure exportée que les deux
donnent des livraisons identiques (le test `replays_deliver_in_order_batched_and_deterministically`
sert de référence de format).

## État, versions et migrations

- `ctx.state` : JSON privé au programme, partagé entre ses versions. **32 MiB
  par programme, 1 MiB par valeur**. `get` renvoie `null` pour une clé absente.
- Les effets d'une exécution (état, abonnements) sont validés **avec** son
  résultat : si elle échoue, rien n'est appliqué. Les travaux lancés par
  `ctx.jobs.start` démarrent tout de suite ; ils sont gardés si le parent est
  réessayé, et annulés s'il échoue pour de bon. `ctx.emit` est provisoire : il
  peut être reçu avant un échec ou une nouvelle tentative.
- Plusieurs exécutions d'un même programme tournent en parallèle (jusqu'à 8
  par compte : travaux lancés à la main, grilles). Une exécution réussie écrit
  seulement les clés qu'elle a modifiées ; chaque `set` remplace la valeur
  entière de la clé, et si deux exécutions parallèles écrivent la même clé,
  **la dernière validée gagne**. Exemple : deux travaux lisent la clé
  `watchlist` (`["A"]`), l'un ajoute `B`, l'autre `C`, et chacun écrit sa
  liste ; il reste `["A","B"]` ou `["A","C"]`, jamais les deux. Donnez une clé
  par élément (`watch:B`, `watch:C`), ou faites agréger par le parent
  (`ctx.jobs.wait`), ou passez par un abonnement : ses livraisons sont
  traitées une à une, dans l'ordre.
- La version d'un programme est le SHA-256 de son bundle. Une exécution et ses
  travaux gardent la version de leur lancement.
- Changer `stateVersion` exige une fonction `migration` qui reçoit
  `{ from, to, state }` et renvoie le nouvel état, sans accès `ctx`. Une
  migration incompatible attend un programme sans travaux en cours, ou
  `--force` (qui annule les travaux en cours).

### Supprimer un programme

`zyrk delete <program>` (demande confirmation ; `--yes` pour un script, sans
terminal la commande refuse sans `--yes`), `client.delete(program)` ou
`DELETE /v1/functions/programs/{program}`. En une seule fois :

- **supprimés** : toutes les versions du bundle, `ctx.state` (et l'état de
  ses replays), ses abonnements, ses exécutions (terminées, en file ou en
  cours : celles en cours sont annulées et le service attend qu'elles
  s'arrêtent avant de répondre ; rien de ce qu'elles écriraient encore n'est
  gardé), ses workflows et travaux enfants, ses replays (ceux en cours sont
  arrêtés), les `requestId` de ses lancements et ses événements dans le flux
  des exécutions du compte ;
- **gardés** : `ctx.storage` (il appartient au compte, pas au programme), la
  consommation du compte (`zyrk measurements` compte aussi ce qui a tourné
  avant la suppression) et les messages webhook déjà mis en file par
  `ctx.webhook.send` (ils partent normalement, dans l'ordre du compte).

La réponse dit ce qui est parti : `200 { deleted: true, program, removed: {
versions, stateKeys, subscriptions, executions, cancelledExecutions, replays,
cancelledReplays, streamEvents } }`. Un programme absent (ou déjà supprimé,
par exemple si vous relancez la commande) répond `404 program_not_found` :
traitez-le comme « c'est fait ». Pendant la suppression, un déploiement du
même nom répond `400 deployment_in_progress` (réessayez une fois la
suppression finie).

La place est libérée tout de suite (limite de 32 programmes par compte), et
redéployer le même nom repart de zéro : état vide, aucune exécution, les
abonnements partent de maintenant. Il n'existe pas de renommage : déployez le
bundle sous le nouveau nom, puis supprimez l'ancien (son état ne suit pas).

## Erreurs

### Dans un programme

Un appel `ctx` qui échoue lève une `Error` avec un **`code` stable**. Testez le
code, jamais le message (qui peut changer). Codes actuels :

| Code                                                                                               | Quand                                               | Que faire                                     |
| -------------------------------------------------------------------------------------------------- | --------------------------------------------------- | --------------------------------------------- |
| `invalid_window`                                                                                   | fenêtre invalide (vide, > 31 jours, négative)       | corriger `sinceMs`/`untilMs`                  |
| `partial_coverage`                                                                                 | heure incomplète sans `allowPartial`                | `allowPartial: true` et lire `batch.complete` |
| `history_preparing`                                                                                | historique encore en préparation (`retryAfterMs`)   | réessayer plus tard                           |
| `storage_busy`                                                                                     | stockage momentanément occupé (`retryAfterMs`)      | réessayer                                     |
| `history_unavailable`                                                                              | historique indisponible                             | échouer ou réessayer plus tard                |
| `invalid_argument`                                                                                 | argument hors contrat (type, taille d'un appel)     | corriger l'appel                              |
| `invalid_sdk_request`                                                                              | clé, nom ou abonnement refusé par le service        | corriger l'appel                              |
| `unknown_function`                                                                                 | `jobs.start`/`invoke` vers une fonction inexistante | corriger le nom                               |
| `execution_not_found`                                                                              | `jobs.result`/`wait` sur un id inconnu ou expiré    |                                               |
| `state_value_too_large`                                                                            | valeur d'état > 1 MiB                               | découper                                      |
| codes du [stockage](#stockage)                                                                     | voir la table du stockage                           |                                               |
| `state_too_large`                                                                                  | état total > 32 MiB                                 | supprimer des clés                            |
| `child_execution_limit`                                                                            | plus de 32 travaux lancés, ou profondeur 16         | regrouper                                     |
| `child_mismatch`                                                                                   | rang de `jobs.start` réutilisé autrement            | même ordre et mêmes appels                    |
| `job_wait_limit`                                                                                   | plus de 7 exécutions du compte dans `wait`          | attendre autrement, ou moins de niveaux       |
| `continuation_already_requested`                                                                   | deuxième `ctx.jobs.continue` dans une exécution     | un seul par exécution                         |
| `subscription_limit`                                                                               | plus de 64 abonnements                              |                                               |
| `price_subscription_limit`                                                                         | plus de 8 abonnements de prix                       |                                               |
| `output_limit`                                                                                     | résultat + logs + emits > 64 KiB                    | réduire la sortie                             |
| `read_limit`                                                                                       | plus de 256 MiB d'historique lu                     | lire moins, ou `continue`                     |
| `read_time_limit`                                                                                  | plus de 30 s passées à servir les lectures          | lire moins, ou `continue`                     |
| `op_limit` / `rpc_limit`                                                                           | plus de 10 000 appels `ctx`                         | regrouper                                     |
| `query_work_limit`                                                                                 | `volumeSearch`/`tokenTotals` trop coûteux           | fenêtre plus courte                           |
| `invalid_parameter`, `invalid_limit`, `invalid_amount`, `invalid_cursor`, `usd_volume_unavailable`, `invalid_quote` | paramètre refusé par `volumeSearch`                 | corriger les paramètres                       |

```ts
import { isSdkError } from "@johannc-dev/zyrk";
try {
  for await (const batch of ctx.data.tokenTrades(mint, { sinceMs, untilMs })) {
    /* … */
  }
} catch (error) {
  if (isSdkError(error, "storage_busy"))
    return ctx.jobs.continue({ mint, sinceMs, untilMs });
  throw error;
}
```

Non rattrapée, l'erreur fait échouer l'exécution **avec la nature de l'erreur**
(colonne `kind` ci-dessous) : une limite reste une limite (`limit`, pas de
nouvelle tentative), une panne reste une panne (`infrastructure`, réessayée),
même si votre code l'a rattrapée puis relancée. Une erreur que vous créez
vous-même avec un `code` reste une erreur de programme. Les limites globales
(CPU, mémoire, durée, budget du workflow) arrêtent l'exécution et ne se
rattrapent pas.

### Échec d'une exécution

Une exécution échouée porte `error: { kind, code, message }` :

| `kind`           | Sens                                               | Réessayée ?                |
| ---------------- | -------------------------------------------------- | -------------------------- |
| `program`        | erreur levée par votre code, programme invalide    | non                        |
| `limit`          | une limite atteinte (`cpu_limit`, `memory_limit`…) | non, sauf `account_memory_limit` (une fois) |
| `infrastructure` | notre faute (crash, stockage)                      | oui, 3 tentatives au total |
| `permission`     | annulation, compte désactivé, clé révoquée         | non                        |

Une nouvelle tentative recommence la fonction depuis le début (ses travaux déjà
lancés sont retrouvés, voir [Travaux parallèles](#travaux-parallèles)).

Codes posés par le service : `cpu_limit`, `read_time_limit`, `wall_limit`,
`execution_timeout`, `workflow_budget_exhausted`,
`memory_limit`, `account_memory_limit`, `stack_limit`, `input_limit`,
`output_limit` (limit) ;
`program_error`, `invalid_program`, `invalid_manifest`,
`sdk_version_unsupported`, `unknown_function`, `unawaited_operation`,
`program_stalled`, `invalid_result` (program) ; `cancelled` (permission) ;
`sandbox_crashed`, `sandbox_killed`, `sandbox_start_failed`,
`sandbox_capacity`, `sandbox_isolation`, `process_memory_limit`,
`history_unavailable`, `storage_busy`, `history_preparing`, `runtime_failure`,
`safe_mode_limit` (infrastructure).

`safe_mode_limit` : une exécution relancée aussitôt par le service, une fois,
sans compter comme une tentative (le CPU utilisé reste facturé). Comme toute
nouvelle tentative, ses effets déjà faits (écritures, webhooks) peuvent se
refaire.

Deux codes pour la mémoire :

- `memory_limit` : le tas JavaScript de **cette** exécution a atteint
  256 MiB. Elle n'est pas réessayée (elle l'atteindrait encore) : gardez
  moins de données en vie à la fois (traitez l'historique par morceaux).
- `account_memory_limit` : les exécutions du compte, **ensemble**, ont
  presque rempli les 2 GiB de leur processus, et celle-ci tenait le plus de
  mémoire (le message dit combien) ; seule celle-ci est arrêtée, les autres
  continuent. Elle est **réessayée une fois** (si c'était sa première
  tentative), car elle passe souvent quand le compte est plus calme, et elle
  ne met pas son abonnement en pause. Si elle échoue encore, faites tenir
  moins de données à la fois à vos exécutions parallèles.

`process_memory_limit` :
le processus du compte a quand même dépassé 2 GiB de mémoire résidente
(dernier recours, par exemple une seule allocation très grosse et très
rapide) ; il est arrêté et toutes ses exécutions en cours sont réessayées.

#### Mémoire du compte

Les exécutions d'un compte partagent un processus de 2 GiB ; chacune a son
moteur JavaScript (un par place parallèle, 8 au plus), limité à 256 MiB de
tas. Rien ne survit d'une exécution à l'autre, sauf le code compilé de votre
programme. Tant que le processus du compte reste sous la moitié des 2 GiB,
rien d'autre ne se passe. Au-dessus :

- **50 %** : un moteur qui garde plus de 32 MiB après une exécution (ou qui
  en a fait 20 au-dessus de ce seuil) est remplacé par un moteur neuf, après
  l'envoi du résultat. Le moteur neuf est prêt, votre programme déjà
  compilé, avant l'exécution suivante ; ce travail (2 à 8 ms) n'est compté
  ni dans le CPU ni dans la durée d'aucune exécution. L'exécution qui suit
  un remplacement peut coûter un peu plus : mesuré +0,5 ms de CPU sur un
  petit handler (une fois toutes les 20 exécutions au plus), rien de
  mesurable sur un job de 60 ms. Avec 8 places occupées par des exécutions
  gourmandes, la mémoire reste vers 1 Go au lieu de monter à 1,9 Go.
- **75 %** : un moteur qui vient de finir rend sa mémoire au système, lui
  aussi hors du CPU et de la durée de l'exécution. L'exécution suivante sur
  ce moteur repart d'un tas vide : elle peut coûter un peu plus de CPU (le
  tas regrandit, une partie du code est recompilée).
- **90 %** : tous les moteurs font le ménage, y compris pendant une
  exécution. Ce temps n'est pas compté dans le CPU, et la limite de 60 s est
  repoussée d'autant, d'une seconde au plus : l'exécution finit plus tard,
  et une exécution très proche de ses 60 s peut tout de même s'arrêter en
  `wall_limit`.
- **95 %** : seule l'exécution qui tient le plus de mémoire est arrêtée
  (`account_memory_limit`, réessayée une fois, voir plus haut) au lieu du
  processus entier ; une à la fois, et seulement si l'arrêt précédent a
  vraiment rendu de la mémoire.

Rien à changer de votre côté. Une exécution qui garde beaucoup de données en
vie pendant que d'autres tournent est celle qui risque d'être arrêtée.

### Côté client et CLI

`@johannc-dev/zyrk/errors` : `ConfigError` (`TH_API_URL`/`TH_API_KEY`
manquants), `NetworkError`, `ApiError` (`status`, `code` stable, `failure`
éventuel), `DecodeError` (réponse hors contrat), `ExecutionFailed`,
`ExecutionEnded` (annulée, expirée, acquittée), `WaitTimeout` et `BuildError`
(`stage`, voir plus haut). Le CLI affiche une ligne par erreur, par exemple
`error[ApiError 404 program_not_found]: program_not_found`, et sort avec le
code 1.

## Limites de l'API HTTP

Indépendantes des limites des fonctions (section suivante). Valeurs par
défaut, ajustables par un admin pour un compte.

- **Une seule limite de débit : 30 requêtes par seconde par compte**, toutes
  ses clés ensemble (clés révoquées ou régénérées comprises), rafale d'une
  seconde permise ; au-delà `429 rate_limited` avec `Retry-After` en
  secondes.
- **Chaque requête compte 1**, y compris un export (plus de « 1 + 1 par
  Mio »), un transfert de stockage, une attente longue (`waitMs`) ou
  `POST executions/wait`.
- **Aucun quota journalier** : ni de requêtes (`429 daily_quota` n'existe
  plus), ni budget d'export journalier (`export_budget_exhausted` n'existe
  plus).
- Exécutions, livraisons, lectures faites par les fonctions et webhooks ne
  sont pas des requêtes.
- **Limites par requête**, qui restent : export d'une heure au plus par
  réponse, heure de plus de 64 Mio refusée (`413 export_too_large`), 48 heures
  parcourues et environ 8 s de lecture par requête avec curseur
  (`resumeAfterHour`), une lecture d'export à la fois par compte (`429
  export_busy`, aussi pour `totals`, `info`, `volume/search` et `compute`) ;
  `query_work_limit` pour une page ou un appel trop coûteux ; `waitMs` ≤
  10 000 ms et 1 à 100 ids pour `POST executions/wait` ; stockage : objet
  ≤ 64 Mio, 4 requêtes de stockage d'un compte à la fois (`429
  storage_busy`), transfert coupé sous 64 Kio/s après 10 s.
  `POST compute` a les limites d'un appel de `ctx.compute` (limites de
  fonction, sans plafond journalier).
- **WebSocket** : 2 connexions par clé, 50 abonnements par connexion.

## Limites des fonctions hébergées

Mêmes valeurs que `crates/funrun-proto/src/limits.rs`, exportées par
`@johannc-dev/zyrk/limits` (`execLimits`, `accountLimits`, `storageLimits`).

| Ressource                  | Limite                                                |
| -------------------------- | ----------------------------------------------------- |
| CPU d'une exécution        | 10 s de temps CPU réel (pas un compte d'instructions), lectures d'historique non comprises |
| Temps de lecture           | 30 s par exécution, 180 s par workflow (CPU passé par le service à servir `ctx.data.*`) |
| Durée d'une exécution      | 60 s, attentes comprises (`jobs.wait`, appels `ctx`, stockage), **attente des lectures d'historique non comprise** ; 15 min au plus en tout (voir plus bas) |
| Mémoire JavaScript         | 256 MiB                                               |
| Arguments                  | 32 KiB (appel direct, travail) ; 128 KiB par livraison d'événements, direct ou replay (32 vrais trades ≈ 64 Ko ; × ⌈`batchSize`/32⌉ en replay) |
| Résultat + logs + emits    | 64 KiB par exécution                                  |
| Historique lu              | 256 MiB par exécution, 1 GiB par workflow             |
| Appels `ctx` hors lectures | 10 000 par exécution                                  |
| Fenêtre de lecture         | 31 jours                                              |
| Instantanés de tokens      | 100 000 lignes par appel (avec `latest`/`carry`, chaque token suivi compte), 1 Gio décompressé, fenêtre `created` ou `creatorHistory` de 31 jours, 1 000 mints, 256 âges ; colonnes (et lecture du wallet de `creatorHistory`) comptées dans l'historique lu |
| Exécutions en parallèle    | **8 par compte**, dont 7 au plus dans `jobs.wait`     |
| Mémoire du processus       | 2 GiB résidents pour le processus du compte (voir [Mémoire du compte](#mémoire-du-compte)) |
| File                       | 1 000 travaux actifs par compte                       |
| Travaux lancés             | 32 par exécution, profondeur 16                       |
| Budget d'un workflow       | 60 s de CPU, 1 GiB lu, 180 s de lecture, 256 tentatives (chaque exécution en réserve une part, voir [Travaux parallèles](#travaux-parallèles)) |
| État                       | **32 MiB par programme, 1 MiB par valeur**            |
| Stockage                   | `short` 1 GiB (24 h), `long` 500 MiB (7 jours), `durable` 50 MiB (sans expiration) par compte ; 64 MiB par objet ; 1 GiB lu + écrit par exécution |
| Bundle                     | 1 MiB                                                 |
| Programmes                 | 32 par compte, 32 MiB de code stocké                  |
| Abonnements                | 64 par programme, 8 abonnements de prix par compte    |
| Rattrapage d'un abonnement | 1 000 événements, livrés par 32                       |
| Résultats                  | gardés 15 minutes, ou jusqu'à l'acquittement          |
| Nouvelles tentatives       | 3 au total, seulement pour `infrastructure`           |

Ce sont des garde-fous, pas des offres commerciales. `GET /v1/functions/measurements`
(`zyrk measurements`) donne la consommation par jour (`cpuMs`, `readMs`,
`wallMs`, `readBytes`, `outputBytes`, `storageReadBytes`, `storageWrittenBytes`).

**CPU et lectures.** Lire l'historique (`walletTrades`, `tokenTrades`,
`tokenTotals`, `volumeSearch`) coûte surtout au service : décompresser les
blocs d'une heure d'un wallet actif prend environ 60 ms. Ce temps n'est **pas**
compté dans le CPU de l'exécution (`cpuMs`, limite de 10 s) mais à part, dans
`readMs` (limite de 30 s par exécution et 180 s par workflow) : lire 7 jours
d'un wallet actif ne fait plus échouer une fonction dont le code ne prend que
quelques centaines de millisecondes. Au-delà de 30 s, l'exécution s'arrête
avec `read_time_limit` (`limit`) ; une lecture déjà commencée se termine
d'abord.

**Durée et lectures.** Le temps passé à **attendre** l'historique
(`walletTrades`, `tokenTrades`, `tokenTotals`, `tokenInfo`, `volumeSearch` :
décompression, disque, file de lecture du compte) ne compte pas non plus dans
les 60 s de durée : la limite est repoussée d'autant. Une exécution qui lit
pendant 3 minutes et calcule 10 s se termine ; une exécution qui calcule ou
attend autre chose pendant 60 s s'arrête toujours en `wall_limit`. Ce qui
compte toujours dans les 60 s : votre code, `ctx.jobs.wait`, les autres
appels `ctx` (état, emits, webhooks) et **`ctx.storage`** (vos propres objets,
lus et écrits par le service hors de l'historique, avec leur propre budget).
Garde-fous : un seul appel de lecture rend au plus 2 minutes (une lecture
bloquée finit par compter), et 14 minutes d'attente de lecture au plus sont
rendues en tout, donc une exécution dure **15 minutes au plus** ; au-delà
elle s'arrête en `wall_limit`, ou en `execution_timeout` quand le service
l'arrête lui-même (même type `limit`, pas réessayée). Le temps rendu l'est
par pas d'environ 0,2 s. `ctx.jobs.wait` rend la main au plus tard à la
limite connue au moment de l'appel : des lectures faites pendant qu'il
attend ne l'allongent pas, et les travaux pas encore finis sont renvoyés
`queued` ou `running`, comme avec `timeoutMs`. Rien ne change
dans les mesures : `wallMs` reste la durée réelle (lectures comprises),
`readMs` le CPU des lectures. Les limites de lecture (30 s de lecture, 256 MiB
par exécution ; 180 s, 1 GiB par workflow) s'appliquent comme avant.

**Partage entre comptes.** Quand toutes les places du service sont prises et
qu'un autre compte attend, un compte qui occupe la sienne sans pause depuis
2 minutes ne démarre plus de nouvelle exécution : celles en cours finissent
normalement, dans leurs limites (elles ne sont ni arrêtées ni relancées),
puis la place passe au compte qui attend ; ses exécutions suivantes partent
ensuite, dès qu'une place se libère. Une exception : les jobs du même
workflow (ses enfants et leurs `continue`) qu'une de ses exécutions attend
avec `ctx.jobs.wait` démarrent quand même, pour qu'un parent qui attend ses
enfants les reçoive ; cela vaut seulement tant qu'une des exécutions qui
tournaient déjà quand le partage a commencé tourne encore, donc au plus
pendant une limite de durée d'exécution (repoussée par ses attentes de
lecture) ; ensuite plus rien ne démarre jusqu'à ce que la place soit rendue.
Les autres jobs du compte (autres workflows, `onComplete`) attendent. Si
plusieurs comptes attendent, ils sont servis l'un après l'autre ; si le compte
qui attendait a eu une autre place ou n'a plus rien à lancer, le compte qui
occupait la place repart normalement. Une place ainsi libérée est gardée
2 s pour le compte qui attendait : pendant ce temps, un déploiement ou un
devis d'un autre compte peut répondre `sandbox_capacity` (réessayer). Un
replay garde sa durée maximale de
30 minutes en tout : des lectures longues ne l'allongent pas.

## Webhooks

Un programme peut pousser une décision vers votre bot **tout de suite**, sans
que le bot interroge l'API (et hors de la limite de débit de l'API HTTP) :

```ts
async onTrade(ctx, args) {
  if (shouldBuy(args)) await ctx.webhook.send({ action: "buy", mint: args.mint });
}
```

`ctx.webhook.send(payload)` met le message en file **dès l'appel** (pas à la fin
de l'exécution) et répond `{ id, seq }`. Le sandbox reste sans réseau : funrun
écrit le message dans sa base SQLite, et c'est le gateway (hors du réseau
interne) qui fait l'appel HTTP sortant.

### Configurer

```sh
zyrk webhook set https://bot.example.com/zyrk --events failed,limit   # affiche le secret une seule fois
zyrk webhook test          # message de test
zyrk webhook deliveries    # dernières tentatives, en attente, échecs
zyrk webhook rotate        # nouveau secret ; l'ancien reste valable 24 h (refusé pendant ces 24 h sans --force)
zyrk webhook get | delete
```

Ou en HTTP, avec la clé d'API : `PUT /v1/functions/webhook`
`{url, events?, enabled?, format?}`, `GET /v1/functions/webhook`,
`DELETE /v1/functions/webhook`, `POST /v1/functions/webhook/rotate`
`{keepPreviousMs?, force?}`, `POST /v1/functions/webhook/test`,
`GET /v1/functions/webhook/deliveries?limit=50`.

- `url` : `https://` et un nom d'hôte (pas d'adresse IP : un certificat TLS
  nomme un hôte), port 443 (par défaut) ou 8443 seulement (un autre port est
  refusé : `url: only ports 443 (the default) and 8443 are accepted`).
- `enabled: false` met le webhook en pause : `send` répond
  `webhook_not_configured`, les messages déjà en file attendent sans être
  abandonnés ; à la réactivation, leurs 24 h repartent de zéro.
- `DELETE` supprime la configuration et la file ; le journal des tentatives
  (`deliveries`) reste lisible.
- `events` : alertes automatiques, en plus de `ctx.webhook.send` :
  `failed` (tout échec définitif d'une exécution), `limit` (échecs de type
  limite), ou un code précis (`cpu_limit`, `read_time_limit`, …). Message de
  type `execution.failed` ou `execution.limit`, `data = { error }`. Par défaut :
  aucune.
- `format` : `envelope` (par défaut, voir [Recevoir](#recevoir)) ou `raw` :
  le corps envoyé est **`data` seul**, sans enveloppe. Pour Discord ou Telegram
  (voir ci-dessous).

### Discord et Telegram

Un programme n'a pas accès au réseau : pour écrire dans Discord ou Telegram,
mettez leur URL comme webhook du compte, en `format: "raw"`, et envoyez
directement le corps qu'ils attendent.

```sh
# Discord : URL du webhook du salon (Paramètres du salon → Intégrations)
zyrk webhook set https://discord.com/api/webhooks/<id>/<jeton> --raw
# Telegram : chat_id dans l'URL
zyrk webhook set "https://api.telegram.org/bot<jeton>/sendMessage?chat_id=<chat>" --raw
```

```ts
await ctx.webhook.send({ content: "achat ABC" });   // Discord
await ctx.webhook.send({ text: "achat ABC" });      // Telegram
```

- `zyrk webhook test` et les alertes `events` mettent leur texte dans
  `content` **et** `text` : ils passent dans les deux.
- Il n'y a plus d'`id` ni de `seq` dans le corps (ils restent dans les en-têtes
  `x-zyrk-id`, `x-zyrk-seq`). Livraison *au moins une fois* : un message peut
  rarement arriver deux fois.
- Discord limite le débit (`429`) : l'attente demandée est respectée. Un corps
  refusé (`400`, par exemple sans `content`) est un échec immédiat, visible
  dans `deliveries`.
- Un seul webhook par compte : pour Discord **et** Telegram, il faut un
  relais à vous (en `envelope`).

### Recevoir

Chaque message est un `POST` JSON :

```json
{"id":"wh_…","seq":42,"type":"send","createdAt":1794300000000,
 "executionId":"…","attempt":1,"index":0,"program":"bot","function":"onTrade",
 "data":{"action":"buy","mint":"…"}}
```

En-têtes : `x-zyrk-signature: t=<unix>,v1=<hex>` (HMAC-SHA256 du texte
`t + "." + corps` avec votre secret ; deux `v1` pendant une rotation),
`x-zyrk-id`, `x-zyrk-seq`, `x-zyrk-delivery-attempt`.

```ts
import { verifyWebhook } from "@johannc-dev/zyrk/webhook";

app.post("/zyrk", express.raw({ type: "application/json" }), (req, res) => {
  const msg = verifyWebhook(process.env.ZYRK_WEBHOOK_SECRET!, req.headers, req.body, { toleranceSec: 300 });
  if (seen.has(msg.id)) return res.sendStatus(200); // déjà traité
  seen.add(msg.id);
  handle(msg.data);
  res.sendStatus(200);
});
```

Répondez `2xx` vite (moins de 5 s) : c'est l'accusé de réception.

### Garanties

- **Signature** HMAC-SHA256, horodatée (refusez au-delà de 5 minutes).
- **`id` unique** par message, identique à chaque nouvelle tentative de
  livraison : dédupliquez dessus (livraison *au moins une fois*).
- **`seq`** croît de 1 par compte, et continue après un `DELETE` puis un
  nouveau `PUT` (il ne repart jamais à 1). Un trou = un message abandonné
  (visible dans `deliveries`). Un message **non mis en file** (file pleine avec
  `onFull: "drop"`, ou alerte automatique sur file pleine) ne prend pas de
  `seq` : il ne laisse pas de trou, il est compté dans `dropped` (`GET
  .../webhook` et `deliveries`) : surveillez les deux.
- **Ordre par compte** : le message suivant attend que le précédent soit
  acquitté ou abandonné. Un récepteur lent ou en panne retarde donc tous les
  messages du compte (alternative non retenue : ordre par programme, ou sans
  ordre avec `seq` seulement — à demander si la latence devient un problème).
- **Exécution réessayée** : elle renvoie ses messages avec un `attempt` plus
  grand ; `executionId` + `index` les relient.
- **Nouvelles tentatives** sur délai dépassé (5 s), erreur réseau, `408`, `429`
  (`Retry-After` respecté) et `5xx`, avec attente exponentielle (1 s, 2 s, 4 s…,
  1 h au plus, avec aléa) pendant 24 h **à partir du moment où le message est
  en tête de file** (le temps passé à attendre derrière un autre ne compte
  pas), dernière tentative à 24 h pile ; puis il est marqué en échec et le
  suivant part. Les 1 000 derniers
  échecs restent visibles, `failedTotal` les compte tous.
  Une autre réponse (`3xx`, `4xx`) est un échec immédiat. Les redirections ne
  sont pas suivies.
- **Durable** : la file est dans la base de funrun et survit à un redémarrage.

### Limites

| Ressource                    | Limite                                         |
| ---------------------------- | ---------------------------------------------- |
| Taille d'un message          | 16 KiB de JSON, compté dans les 64 KiB de sortie (+256 octets) |
| Envois                       | 32 par exécution (`webhook_limit`)             |
| File                         | 1 000 messages en attente par compte (`webhook_queue_full`, ou abandon avec `onFull: "drop"`) |
| Débit de livraison           | 20 par seconde par compte ; 50 par seconde par hôte de destination, tous comptes confondus |
| URL                          | `https://` seulement, ports 443 (par défaut) et 8443 |
| Journal                      | 100 dernières tentatives, 1 000 échecs gardés (+ `failedTotal`) |

Erreurs de `send` : `webhook_not_configured`, `webhook_payload_too_large`,
`webhook_limit`, `webhook_queue_full` (toutes rattrapables ; non rattrapées,
l'exécution échoue avec ce code).

**File pleine.** Si votre serveur est en panne, la file se remplit (1 000).
Par défaut `send` échoue alors avec `webhook_queue_full`. Pour qu'une panne de
votre récepteur ne fasse pas échouer vos fonctions, passez
`ctx.webhook.send(payload, { onFull: "drop" })` : le message est abandonné,
compté dans `dropped`, et l'appel répond `{ id: null, seq: null, dropped: true }`.

**Rotation.** `rotate` crée un secret ; l'ancien signe encore 24 h (ou
`keepPreviousMs`). Une deuxième rotation pendant ces 24 h mettrait fin tout de
suite à l'ancien secret : elle est refusée (`rotation_in_progress`) sauf avec
`force: true` (`zyrk webhook rotate --force`).

### Sécurité (gateway)

Le gateway résout le nom, refuse toute adresse privée, loopback, link-local
(métadonnées cloud), CGNAT, multicast, réservée ou Docker (IPv4, IPv6, toute
IPv4 encapsulée `::ffff:0:0/96` et `::/96`, NAT64 dont `64:ff9b:1::/48`) et
nos propres adresses publiques, puis se connecte à **l'adresse vérifiée** (pas
de seconde résolution : pas de DNS rebinding). Pas de proxy, pas de
redirection, ports 443 et 8443 seulement, lecture de la réponse plafonnée à
4 KiB, délai total 5 s pour tout (résolution DNS, connexion, envoi, réponse ;
au-delà la livraison est coupée). Plages supplémentaires : variable
`WEBHOOK_BLOCKED_CIDRS` du gateway. Erreurs visibles dans `deliveries` :
`timeout`, `connect_error` (connexion refusée ou coupée, TLS : pas de
détail), `dns_error`, `blocked_address`, `invalid_url`, `redirect`,
`rate_limited`. Le secret est stocké en clair dans la base de funrun
(il faut le connaître pour signer).

Capacité : 256 livraisons en même temps ; les comptes dont le récepteur a
récemment dépassé le délai (« lents », 10 minutes) n'en occupent que 32 au
plus, servis après les autres : quelques récepteurs lents ne ralentissent pas
les comptes sains.

Côté exploitation, `Store::webhook_summary` donne par compte les messages en
attente, en échec et l'âge du plus ancien (point d'accroche pour le snapshot
admin).

## Client, CLI et flux

### CLI

| Commande                                                       | Rôle                                               |
| -------------------------------------------------------------- | -------------------------------------------------- |
| `zyrk build <entry> [--minify] [--no-typecheck]`               | vérifier et écrire `.functions/program.js`         |
| `zyrk deploy <program> <entry> [--force]`                      | build puis déploiement                             |
| `zyrk run <program> <function> [json] [--timeout ms]`          | lancer et attendre le résultat                     |
| `zyrk start <program> <function> [json]`                       | lancer sans attendre (affiche l'id)                |
| `zyrk wait <execution> [--timeout ms]`                         | attendre un résultat                               |
| `zyrk result <execution>`                                      | statut et résultat (`JobResult`, reprises suivies) |
| `zyrk execution <execution>`                                   | fiche complète (logs, mesures)                     |
| `zyrk ack` / `cancel <execution>`                              | acquitter / annuler                                |
| `zyrk programs` / `inspect <program>` / `executions <program>` | lister, détailler                                  |
| `zyrk pause` / `resume <program>`                              | suspendre / reprendre les livraisons               |
| `zyrk delete <program> [--yes]`                                | supprimer ([détails](#supprimer-un-programme))     |
| `zyrk measurements`                                            | consommation du compte                             |
| `zyrk export --token\|--wallet <clé> --since --until [-o dir]` | exporter l'historique pour `zyrk dev`              |
| `zyrk dev <entry> <function> [json] --data dir`                | lancer en local ([Tester en local](#tester-en-local)) |
| `zyrk webhook set <url> [--events …]` / `get` / `test` / `deliveries` / `rotate` / `delete` | webhook du compte ([Webhooks](#webhooks)) |

### Client

`@johannc-dev/zyrk/client` expose `FunctionsClient` (Promise) et `ZyrkClient`
(service [Effect](https://effect.website) 4, mêmes méthodes, erreurs typées) :
`deploy`, `programs`, `inspect`, `pause`, `delete`, `executions`, `start`,
`execution`, `result`, `wait`, `waitAll`, `run`, `acknowledge`, `cancel`, `events`,
`measurements`, `webhook`, `setWebhook`, `deleteWebhook`,
`rotateWebhookSecret`, `testWebhook`, `webhookDeliveries`.

```ts
import { FunctionsClient } from "@johannc-dev/zyrk/client";

const client = new FunctionsClient({
  url: process.env.TH_API_URL!,
  apiKey: process.env.TH_API_KEY!,
});
const id = await client.start("grid", {
  function: "grid",
  args: { mint, sinceMs, untilMs },
  requestId: "grid-2026-11-08",
});
const result = await client.wait(id, { timeoutMs: 120_000 });
await client.acknowledge(id); // après avoir sauvegardé le résultat
```

- `start` accepte un `requestId` : le même id pendant 24 h renvoie la même
  exécution (réessayer un lancement sans créer un deuxième calcul).
- `wait` suit les reprises et lève `ExecutionFailed`, `ExecutionEnded` ou
  `WaitTimeout`. Abandonner l'attente n'annule pas le calcul.
- `waitAll(ids, { timeoutMs })` a le même contrat que `ctx.jobs.wait`.
- Sans `pollMs`, `wait`, `run` et `waitAll` demandent au service de garder
  la requête jusqu'à la fin de l'exécution ([attente longue](#attente-longue-waitms)) :
  le résultat arrive dès que l'exécution se termine, avec moins de requêtes
  (une exécution d'une minute : 6 au lieu de 61). Rien à changer côté code.
  Avec `pollMs`, une vérification toutes les `pollMs` ms, comme avant.
- Chaque méthode accepte un `AbortSignal`.

### Flux des exécutions

`@johannc-dev/zyrk/stream` : `executionEvents({ url, apiKey, afterSeq })`
(Stream Effect) ou `subscribeFunctions({ url, apiKey, afterSeq, onEvent, onGap, onError })`.
Canal Phoenix `functions` sur `/v1/stream`. Chaque événement a un `seq` (pour
dédupliquer et reprendre), l'`attempt` (pour distinguer les émissions
provisoires) et un `kind` (`queued`, `running`, `succeeded`, `failed`…,
`emitted`). Rétention 15 minutes, rattrapage de 1 000 événements ; au-delà, un
`gap` demande de relire les statuts par HTTP. Recevoir un événement ne vaut pas
acquittement.

## Tester en local

Pour itérer vite (un backtest, par exemple), exportez une fois l'historique
dont votre programme a besoin, puis lancez vos fonctions sur votre machine
avec **le même `ctx`** que le service. Rien
n'est envoyé au service pendant les essais.

```sh
export TH_API_URL=https://api.example.com TH_API_KEY=thk_...
# 1. Exporter (une requête par heure ; relancer la même commande reprend là où elle s'est arrêtée)
npx zyrk export --token <mint> --since 2026-11-01 --until 2026-11-08 \
  --with-market --with-events --with-order -o data/
npx zyrk export --totals <mint> -o data/            # pour ctx.data.tokenTotals
# 2. Lancer une fonction sur ces données
npx zyrk dev program.ts backtest '{"mint":"<mint>","sinceMs":1793491200000,"untilMs":1794096000000}' --data data/
# 3. Rejouer un abonnement (ici « crossings ») sur une période
npx zyrk dev program.ts - --data data/ --replay crossings --since 2026-11-01 --until 2026-11-02
```

Dans des tests (vitest, jest, `node:test`) :

```ts
import { runLocal, LocalRunner } from "@johannc-dev/zyrk/local";

test("backtest", async () => {
  const run = await runLocal("program.ts", "backtest", { mint, sinceMs, untilMs }, {
    data: "data/",          // dossier de zyrk export
    state: { seen: [] },    // état de départ en mémoire (ou un dossier)
    storage: "memory",      // ctx.storage en mémoire (ou un dossier)
  });
  expect(run.status).toBe("succeeded");
  expect(run.result).toMatchSnapshot();
  expect(run.emits).toHaveLength(3);
});

// Plusieurs exécutions qui partagent l'état, et un abonnement rejoué
const runner = await LocalRunner.load("program.ts", { data: "data/" });
const replay = await runner.replay({ subscription: "crossings", sinceMs, untilMs });
// replay.runs (une par livraison), replay.state (état isolé), replay.emits, replay.progress
```

`runLocal` accepte le chemin d'un fichier d'entrée (construit comme par
`zyrk deploy`, vérifications comprises), un bundle déjà construit
(`{ code }`) ou l'objet du programme importé dans le test (pratique, mais il
tourne alors avec les globaux de Node). Le résultat donne `status`, `result`,
`resultText` (le JSON exact que le service stockerait), `error`
(`{ kind, code, message }`), `logs`, `emits`, les exécutions de la chaîne
(reprises et travaux) avec leurs mesures, et `warnings`.

### L'export

- `zyrk export --token <mint> | --wallet <adresse> --since --until` avec
  `--side`, `--with-signatures`, `--with-market`, `--with-events`,
  `--with-order` : ce sont les options de la lecture. Le runner sert une
  lecture depuis un export **fait avec les mêmes options** (`side` et les
  `with*`) dont la fenêtre contient celle demandée ; sinon la lecture échoue
  avec `local_data_missing` et le message donne la commande d'export.
- `--columns timeMs,side,quoteRaw` : un export de ces colonnes seulement
  (fichiers plus petits). Il sert les lectures locales de ces colonnes ou
  d'une partie d'entre elles ; un export sans `--columns` sert toutes les
  lectures, avec ou sans `columns` (les colonnes de `market` seulement avec
  `--with-market`, `signalFlags` et les réserves signées seulement depuis
  un export qui les nomme). Une lecture locale avec `columns` rend le même
  lot que le service (mêmes colonnes, même dictionnaire `addresses`) ;
  `signalFlags` y est figé à l'export (une heure exportée `unchecked` le
  reste : refaire l'export).
- Les heures viennent de `GET /v1/functions/history/{token|wallet}/{clé}`
  (fonctions activées sur le compte, même clé d'API) : **une heure au plus
  par requête**, lue côté service par le même lecteur de colonnes que le
  sandbox. La réponse est binaire (`application/vnd.zyrk.hour` :
  `"ZXH1"`, longueur, petit en-tête JSON, puis le fichier de l'heure), passée
  telle quelle par la passerelle. Une requête parcourt au plus 48 heures
  (vides comprises) et s'arrête entre deux heures après 8 s : elle rend alors
  un curseur (`resumeAfterHour`) et le CLI continue de là.
- **Limites.** Une requête d'export compte **1** dans la limite de débit de
  l'API HTTP (30 requêtes/s par compte), quelle que soit sa taille : plus de
  supplément par Mio, plus de quota du jour ni de budget d'export journalier
  (`export_budget_exhausted` n'existe plus). La
  réponse est relayée au fil de l'eau ; si funrun la coupe, la connexion est
  coupée aussi (jamais un fichier tronqué qui aurait l'air complet). Une
  requête qui n'atteint pas funrun (`503 functions_unavailable`) n'est pas
  comptée. Restent des limites par requête : une lecture à
  la fois par compte et quelques-unes pour tout le service (`export_busy`,
  429, le CLI réessaie). Une heure de plus de 64 Mio est refusée
  (`export_too_large`, 413 : exportez sans `--with-signatures`). La
  consommation apparaît dans `zyrk measurements` (`exportRequests`,
  `exportBytes`, `exportReadMs`) et dans l'en-tête `x-zyrk-export-usage`.

  | Réglage (funrun) | Défaut | Variable |
  | --- | --- | --- |
  | lectures d'export en même temps (tous comptes) | 4 | `FUNRUN_EXPORT_GLOBAL` |
  | heures parcourues par requête | 48 | `FUNRUN_EXPORT_MAX_HOURS` |
  | taille d'une heure exportée | 64 Mio | `FUNRUN_EXPORT_MAX_MB` |
  | durée d'une lecture avant curseur | 8 s | `FUNRUN_EXPORT_READ_MS` |

- **Reprises.** Un `429` est attendu (`Retry-After`), un peu plus longtemps à
  chaque `429` de suite (1 s, 2 s, 4 s… 30 s) : au plus 12 essais et
  `maxWaitMs` (5 min) d'attente pour une même requête, puis le CLI s'arrête
  (« The server answered 429 N times in a row… ») ; chaque essai compte une
  requête. `--rpm` limite le rythme. Un `502`/`503`/`504` ou une erreur réseau est réessayé jusqu'à 8
  fois, sauf `history_timeout` (une heure a pris toute une requête : le CLI
  s'arrête au lieu de répéter) ; un autre `5xx` (`500` : erreur du serveur
  pour cette requête, qui se répéterait) une fois seulement. Chaque heure est vérifiée (somme de contrôle
  zstd), écrite, puis notée dans `read.json` avec son SHA-256 : une coupure ne
  perd rien et ne duplique rien ; les fichiers temporaires d'un arrêt brutal
  sont supprimés au lancement suivant.
- **Heures pas encore définitives.** Relancer un export terminé retélécharge
  les heures qui étaient ouvertes (`live`) ou pas encore scellées au moment de
  l'export, avec un avertissement ; `--refresh` retélécharge tout.
- Une fenêtre de plus de 31 jours est découpée en parties d'au plus 30 jours
  qui finissent à minuit UTC : une lecture d'un jour tombe toujours dans une
  seule partie.
- `--totals <mint> [--quote]` et `--volume-search '<params JSON>'` gardent
  les réponses de `tokenTotals`, de `tokenInfo` et de chaque page de
  `volumeSearch` (mêmes paramètres attendus en local). Ces réponses sont
  celles du moment de l'export. Elles viennent de routes des fonctions, pas
  de l'API de données :

  | Route (gateway) | Réponse |
  | --- | --- |
  | `GET /v1/functions/totals/{mint}[?quote=]` | `ctx.data.tokenTotals(mint, { quote })` |
  | `GET /v1/functions/info/{mint}` | `ctx.data.tokenInfo(mint)` |
  | `GET /v1/functions/volume/search?…` | une page de `ctx.data.volumeSearch(params)` (paramètres tels quels, le CLI suit `nextCursor` comme le sandbox) |

  La passerelle transmet la requête telle que le client l'a envoyée
  (`conn.query_string`, comme pour le stockage), sur ces routes comme sur
  `history/…`, les lectures d'exécutions (`waitMs` retiré seul quand la
  lecture n'est pas tenue) et toutes les autres routes des fonctions : jamais
  décodée puis réencodée (Phoenix décode `a[b]=1` en table et `x[]=1` en
  liste, que le client HTTP ne savait pas réencoder : 500, funrun jamais
  appelé, requête comptée). Seuls les octets qu'une URL ne peut pas porter et
  un `%` qui n'ouvre pas d'échappement sont encodés (`%7B`, `%25`).

  funrun (`/v1/totals/…`, `/v1/info/…`, `/v1/volume/search`) appelle le même
  `HistoryReader` que les natives du sandbox, sur le lecteur de l'export
  (même dossier THP2, même index des heures ouvertes), et renvoie son JSON
  tel que le sandbox le donne à V8 ; la passerelle le relaie octet pour octet
  (jamais décodé puis réencodé). Mêmes contrôles (fenêtre, `limit` ≤ 1000,
  curseur, montants : ceux du lecteur), même borne de travail par appel
  (`query_work_limit`), mêmes codes, messages et `retryAfterMs` d'erreur
  (`{ error: { kind, code, message }, retryAfterMs }`, 503 pour
  `history_preparing`/`storage_busy`/`history_unavailable`, 400 sinon,
  `query_work_limit` avec `kind: "limit"`). Accès et limites : ceux des
  autres routes des fonctions (clé avec fonctions activées, sinon 403
  `functions_disabled` ; une requête dans la limite de débit). Côté funrun,
  comme une heure exportée : une lecture à la fois par compte
  (`export_busy`), mesures `exportRequests`/`exportBytes`/`exportReadMs`.
  La mesure est notée par la lecture elle-même, à sa fin : une lecture que la
  requête a abandonnée (`history_timeout`, 15 s) est comptée quand même (avant
  ce correctif, ni elle ni une heure exportée ne l'étaient). Une recherche
  ne lit l'adresse que des mints qui peuvent entrer dans la page (ceux du
  montant du curseur, puis ceux d'un montant au moins égal au `limit + 1`-ième),
  en un lot recouvert : la réponse est la même qu'en les lisant tous. Sans `FUNRUN_LIVE_INDEX_DIR`,
  funrun l'écrit au démarrage : les exports et ces routes n'ont alors pas les
  heures ouvertes que les fonctions lisent.
  Un serveur qui n'a pas encore ces routes répond 404 : le CLI s'arrête avec
  « This server does not export … yet (it answered 404): it must be upgraded
  first », sans essayer d'autre route.
- **Erreurs enregistrées.** Une erreur que le lecteur répond pour les
  arguments de l'appel (400 : `invalid_window`, `invalid_parameter`,
  `invalid_limit`, `invalid_amount`, `invalid_cursor`,
  `usd_volume_unavailable`, `partial_coverage`, `query_work_limit`) est la
  réponse de l'appel à ce moment : elle est enregistrée dans
  `data/errors/totals/…`, `data/errors/info/…` ou `data/errors/volume/<sha>.json`
  (`{ error: { kind, code, message }, retryAfterMs? }`, et `params` pour une
  page ; une page en erreur termine la recherche, comme dans le sandbox). Le
  même appel en local lève alors la même erreur que le sandbox (`Error` avec
  `code`, même message, `retryAfterMs` s'il y en a un ; non rattrapée,
  l'exécution échoue avec ce code et le même `kind`). Le CLI l'écrit
  (`warning: tokenTotals answered query_work_limit: saved as its answer…`)
  et sort avec le code 0 : le dossier contient ce que la fonction déployée
  aurait reçu. `query_work_limit` dépend aussi de la charge du serveur près
  de sa limite : relancer l'export peut donner une réponse. Ne sont jamais
  enregistrés : les pannes (503 `history_preparing`, `storage_busy`,
  `history_unavailable`, `history_timeout`, réessayées ou signalées), les
  limites de l'export (429) et les refus (401, 403, 404, un autre 400 :
  le CLI sort avec le code 1, rien n'est écrit). Une réponse réussie
  remplace l'erreur enregistrée, et inversement. Les fichiers des réponses
  réussies ne changent pas : une version plus ancienne du SDK les lit
  toujours, et ne lit pas `errors/` (pour elle, l'appel n'a pas été
  exporté).
- `data/info/<mint>.json` (écrit par `--totals`) est ce que `tokenInfo` rend
  en local. Un export plus ancien n'a que `data/totals/` : `tokenInfo` échoue
  alors en local (`local_data_missing`, « No exported info for <mint>
  (exports by older versions saved only its totals): zyrk export --totals
  <mint> »). Il n'est pas tiré des totaux : le service calcule `known`,
  `createdMs` et `creation` autrement (sa propre fonction `info`, pas les
  totaux). Avant cette version, ce `tokenInfo`
  local répondait avec `createdMs: null` et un `known` différent du service.
- **Heures ouvertes.** Des totaux ou une page de recherche exportés pendant
  qu'une heure était encore ouverte (`coverage.unsealed`, ou
  `coverage.liveUntilMs`) donnent en local un avertissement, comme les heures
  exportées : le service répond peut-être autrement maintenant.

**Format.** `data/reads/<lecture>/<heure>.zhb` : un fichier par heure, en
colonnes, compressé avec zstd (comme les fichiers THP2). Après un en-tête JSON
(heure, `source`, `complete`, `skipped`, `length`, `addresses`, signatures et
la liste des colonnes avec leur type ; `skippedTimes`, l'heure de chaque
opération rejetée, pour recompter `skipped` sur une fenêtre plus étroite),
chaque colonne est rangée telle quelle,
en petit-boutiste, alignée sur 8 octets : la lecture est une copie dans un
tableau typé du même type que `HourBatch` (`BigUint64Array`, `NaN` compris),
sans conversion. Pourquoi pas Parquet ou Arrow : il faudrait une dépendance de
plusieurs Mo, et rien n'y garantit au bit près les `NaN`, les `u64` et l'ordre
du dictionnaire ; ce format est celui du lecteur du service, écrit côté
serveur (`crates/history-columns/src/export.rs`) et lu par le SDK
(`hourfile.ts`, `decompressHour`, `batchOf`). `read.json` garde les options,
la fenêtre, la couverture du service, l'avancement et le SHA-256 de chaque
heure.

**Fichiers abîmés.** Avant de servir une heure, le runner vérifie son SHA-256,
la somme de contrôle zstd, l'en-tête (types, longueurs, colonnes attendues) et
que chaque index (`mint`, `pool`, `trader`, `quoteMint`, `market.signer`…)
désigne bien une adresse du lot. Un fichier tronqué, modifié ou illisible
donne `local_data_corrupt`, avec la commande d'export à relancer
(`--refresh`).

### Ce qui est identique au service

- Le code qui construit `ctx` : le runner exécute **le fichier d'amorçage du
  sandbox** (`bootstrap.js`, copié dans le paquet), dans un contexte V8 neuf
  par exécution, sans `fetch`, timers ni API Node.
- Les lots : mêmes colonnes, mêmes types, mêmes octets, même ordre, un par
  heure, mêmes heures vides incomplètes, mêmes erreurs (`invalid_window`,
  `partial_coverage`, `read_limit`…), calculées depuis la couverture
  enregistrée.
- État validé avec le résultat (rien si l'exécution échoue), clés et tailles
  (1 MiB, 32 MiB) ; travaux en parallèle (8 au plus, 7 en attente), ids
  stables, `wait`, `result`, `continue`, `onComplete` ; abonnements (64, 8 de
  prix) ; `log`/`emit` et la limite de sortie (64 KiB) ; 10 000 appels `ctx`,
  256 MiB lus, 32 KiB d'arguments ; codes et `kind` des erreurs.
- `ctx.storage` : mêmes opérations, clés, métadonnées, quotas, durées de vie,
  types refusés et codes que le stockage du service (en mémoire ou dans un
  dossier). Dans un dossier, chaque contenu porte son etag dans son nom et
  l'ancien n'est supprimé qu'après l'écriture de `index.json` : un arrêt
  brutal laisse l'ancien objet ou le nouveau, jamais un mélange. Un morceau
  refusé (`writer()`) ferme l'envoi, comme sur le service.
- `ctx.webhook.send` : mêmes vérifications et mêmes codes. Sans webhook
  configuré (par défaut), `webhook_not_configured`, comme un compte qui n'en
  a pas ; avec `{ webhook: { configured: true, enabled?, queueLimit? } }`, les
  messages vont dans une file locale jamais envoyée (1 000 par défaut, puis
  `webhook_queue_full` ou `dropped: true` avec `onFull: "drop"`).

### Ce qui diffère

- **CPU, mémoire, durée.** Mesurés grossièrement (CPU du processus Node
  pendant l'exécution, croissance du tas) : un dépassement donne un
  `warning`, pas un échec. Rien n'est interrompu : une boucle infinie bloque
  `zyrk dev` (Ctrl-C). Une exécution de plus de 60 s échoue (`wall_limit`) à
  sa fin. Le temps de lecture (30 s) est celui du disque local.
- **Fenêtre plus étroite que l'export.** Les heures du bord sont recoupées
  localement : les valeurs et `skipped` sont ceux du service, mais les index
  du dictionnaire `addresses` et `market.flags` (`chainBreak`,
  `chainUnchecked`, `quoteChainBreak`, `quoteChainUnchecked`) d'une heure
  recoupée peuvent différer (un `warning` le signale). Exportez exactement
  la fenêtre lue pour des lots identiques à l'octet.
- **Exports faits avant le contrôle SOL.** Leurs lignes se lisent
  `quoteChainUnchecked` et gardent l'ancien `chainBreak` (faux positifs des
  pools inversés) et aucune réserve virtuelle négative ; refaites l'export
  (`--refresh`) pour les valeurs actuelles.
- **Données figées.** Pas d'heure ouverte : les lots sont ceux du moment de
  l'export (`source` reste celle d'alors) ; une lecture qui touche une heure
  qui pouvait encore changer donne un `warning` (relancez `zyrk export`).
  `tokenTotals` et `volumeSearch` rendent la réponse enregistrée.
- **Pannes et travaux.** **Aucune nouvelle tentative** : une erreur
  `infrastructure` fait échouer l'exécution tout de suite (les données ne
  changent pas), `attempt` vaut toujours 1. Comme dans le service, un parent
  qui échoue annule ses travaux pas encore finis (`cancelled`, rien n'est
  validé) ; des arguments de travail trop gros donnent `input_too_large`.
  Pas de budget de CPU de workflow.
- **Abonnements rejoués** (`--replay`, `runner.replay`), alignés sur les
  replays du service (section « Rejouer l'historique » de la PR #41) : mêmes livraisons
  (`{ kind: "events", subscription, events, replay: { id, delivery, clockMs,
  sinceMs, untilMs, simulated: true } }`), 32 événements au plus, une à la
  fois (la suivante attend la précédente et ses travaux) ; même ordre (heure
  par heure, ordre de la chaîne puis du fournisseur, un événement de pool
  après les trades de sa ligne ; sans position connue, `orderFallback: true`,
  et un avertissement si l'export n'a pas `--with-order`) ; `publishSeq` 1,
  2, 3… ; trous (`retention`, `history_gap`, `not_sealed`) à leur place ;
  mêmes règles de déclenchement (`signalEligible` toujours vrai ; volume
  « depuis la création » seulement pour les tokens créés dans la fenêtre,
  ce qui demande `--with-market` ; fenêtre glissante fiable 30 s après le
  début ou un trou). L'état du replay est **isolé et démarre vide**
  (`replay.state`), son `ctx.storage` est un brouillon vide compté dans le
  quota `short` et effacé à la fin (`keepStorage` pour le garder, comme le
  service, résultat dans `replay.keptStorage`), `ctx.subscriptions` y échoue
  (`replay_isolated`), et le replay s'arrête à la première livraison en
  échec (`delivery_failed`). `onFeed(item)` reçoit les éléments du flux du
  service au fur et à mesure (`{ seq, kind: "emitted", data }` puis `{ seq,
  kind: "execution", execution }`) et rien n'est gardé ; sans `onFeed`, au-delà
  de `feedBytes` (16 Mio) le replay échoue avec `replay_feed_full`.
  `maxDurationMs` (30 min) borne sa durée (`replay_duration_limit`). Avec
  `batchSize`, seules la livraison et ses suites ont les limites × k, pas ses
  sous-travaux.
  Il faut un déclencheur avec `mint` (ou `wallet` pour `trade`) ; pas de
  `priceVariation` (moteur de prix du service). Les opérations rejouées
  n'ont pas les champs que les colonnes ne gardent pas : `prices` (chaînes
  du fournisseur ; lisez `batch.price`…), `usdValue`, `finality`,
  `provenance`, `market` (objet brut du fournisseur). Les règles sont
  reproduites en TypeScript (`local-replay.ts`), pas partagées : à la fusion
  de la PR #41, comparer sur une même heure exportée.
- Un programme passé comme objet (et non comme fichier) tourne avec les
  globaux de Node.

## Migration depuis 0.1

La 0.2 retire l'API de lecture en pages JSON. Un programme 0.1 est refusé au
redéploiement ; ceux qui tournent sont mis en pause au basculement. Rien n'est
migré : nouvelle base, état vide.

1. Mettre à jour : `npm i @johannc-dev/zyrk@0.2`.
2. `zyrk build` liste chaque ligne à changer (`BuildError v1_api`).
3. Remplacer les lectures :

| 0.1                                                                | 0.2                                                         |
| ------------------------------------------------------------------ | ----------------------------------------------------------- |
| `ctx.data.pages({ kind: "walletOperations", wallet, params })`     | `ctx.data.walletTrades(wallet, { sinceMs, untilMs })`       |
| `kind: "walletBuys"`                                               | `ctx.data.walletTrades(wallet, { …, side: "buy" })`         |
| `kind: "tokenOperations"`                                          | `ctx.data.tokenTrades(mint, { sinceMs, untilMs })`          |
| `ctx.data.query({ kind: "tokenTotals", mint, params: { quote } })` | `ctx.data.tokenTotals(mint, { quote })`                     |
| `ctx.data.pages({ kind: "volumeSearch", params })`                 | `ctx.data.volumeSearch(params)` (sans `cursor`)             |
| `params.since_ms`, `until_ms`, `allow_partial`                     | `sinceMs`, `untilMs`, `allowPartial`                        |
| `params.limit`, `cursor`, `page.nextCursor`                        | supprimés : un lot par heure                                |
| `page.items[i]` (objet JSON)                                       | colonne `batch.xxx[i]`, ou `tradeAt(batch, i)`              |
| `item.id` (sha256)                                                 | `tradeId(batch, i)` = `"hour:line:op"` (= `item.order.ord`) |
| `item.side === "buy"`                                              | `batch.side[i] === Side.buy`                                |
| `item.mint`, `item.trader`                                         | `mintOf(batch, i)`, `traderOf(batch, i)`                    |
| `Number(item.token.amount)`, `BigInt(item.quote.raw)`              | `batch.tokenAmount[i]`, `batch.quoteRaw[i]`                 |
| `item.prices.priceSol.value`                                       | `batch.priceSol[i]` (`NaN` si absent)                       |
| `page.coverage.complete`                                           | `batch.complete` (par heure)                                |
| erreur `history_work_limit`                                        | supprimée : plus de plafond de 4 096 blocs par lecture      |

Exemple :

```ts
// 0.1
for await (const page of ctx.data.pages({
  kind: "walletBuys",
  wallet,
  params: { since_ms: sinceMs, until_ms: untilMs },
}))
  for (const item of page.items)
    count.set(item.mint, (count.get(item.mint) ?? 0) + 1);

// 0.2
for await (const batch of ctx.data.walletTrades(wallet, {
  sinceMs,
  untilMs,
  side: "buy",
}))
  for (let i = 0; i < batch.length; i++)
    count.set(mintOf(batch, i), (count.get(mintOf(batch, i)) ?? 0) + 1);
```

4. Les autres changements :

- **`ctx.jobs.wait`** est nouveau : un travail lancé démarre tout de suite et
  peut être attendu par son parent. En 0.1, il ne démarrait qu'après la
  réussite du parent. Son id est déterministe (parent + rang).
- **Parallélisme** : jusqu'à 8 exécutions par compte, y compris d'un même
  programme (en 0.1 : une à la fois par programme). L'état est écrit clé par
  clé à la réussite (voir [État](#état-versions-et-migrations)).
- **`ctx.jobs.result`** renvoie un `JobResult` (`{ id, status, result | error }`),
  plus la fiche complète de l'exécution.
- **`ctx.execution`** gagne `workflow` et `program`.
- **Limites** : état 64 KiB → 32 MiB par programme (1 MiB par valeur) ; 8
  exécutions parallèles par compte au lieu d'une par programme ; mémoire
  64 MiB → 256 MiB ; le temps est du **CPU réel**, plus un temps
  d'interpréteur. Les autres limites ne changent pas.
- **Globaux** : `console`, `TextEncoder/TextDecoder`, `structuredClone`,
  `crypto.getRandomValues` sont disponibles ; toujours pas de réseau ni de
  timers.
- **Types** : `DataQuery` et `DataPage` sont supprimés ; `Json` est ce que vous
  recevez, `JsonInput` ce que vous envoyez (tableaux en lecture seule et
  propriétés `undefined` acceptés).
- **Build** : `BuildError.stage` gagne `v1_api`, `forbidden_import` et
  `forbidden_global` ; `buildProgram` renvoie `{ code, bytes, warnings }`
  au lieu d'une chaîne.
- **Client** : `result`, `waitAll`, `programs`, `executions`, `events`,
  `measurements` et l'option `timeoutMs` (`WaitTimeout`) sont nouveaux.

## Changements du contrat HTTP

Mêmes routes, même authentification qu'en 0.1 (`/v1/functions/…` côté gateway,
`/v1/…` côté service). Les corps changent ainsi :

| Route                          | Changement                                                                                                                                                                                          |
| ------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `PUT /programs/{name}`         | refuse un bundle sans la marque 0.2 : `400 { error: { kind: "program", code: "sdk_version_unsupported", message } }`                                                                                |
| `GET /executions/{id}`         | `usage` devient `{ cpuMs, readMs, wallMs, readBytes, readCalls, hostOps, outputBytes, peakHeapBytes }` (le client accepte des champs absents ; `rpcCalls`, `peakMemoryBytes` et `querySteps` disparaissent) |
| `GET /executions/{id}`         | les champs `account`, `args`, `depth`, `endedAt`, `expiresAt`, `availableAt`, `startedAt` restent permis mais ne sont plus lus par le client                                                        |
| `POST /programs/{name}/invoke` | inchangé : `{ function, args, onComplete?, requestId }` → `202 { id, … }`                                                                                                                           |
| erreurs                        | `{ error: "code" }` ou `{ error: { kind, code, message } }` ; `message` optionnel à côté d'un code texte                                                                                            |
| `GET /programs/{name}`         | ajoute `stateBytes` (taille de l'état)                                                                                                                                                              |
| `GET /health/ready`            | ajouté, sans jeton, comme `/health/live`                                                                                                                                                            |

Mesures (`usage`) : `cpuMs` est le CPU de votre code, lectures d'historique
non comprises ; `readMs` le CPU passé par le service à servir ces lectures ;
`readCalls` compte les heures lues ; `readBytes` les octets
de colonnes lus dans THP2 (et non plus les octets JSON reçus) ; `hostOps` les
appels `ctx` qui passent par l'orchestrateur (les lectures n'en font plus
partie) ; `peakHeapBytes` le pic du tas V8 de l'exécution (et non plus le pic
de mémoire du processus).

Côté gateway rien ne change : mêmes routes, même jeton superviseur
`FUNCTIONS_TOKEN`, même en-tête `x-functions-account`, mêmes statuts HTTP ;
seule `FUNCTIONS_URL` pointe vers le service `funrun`. Le service coupe une
requête au bout de 15 s et accepte 64 connexions à la fois, comme la 0.1,
plus une par lecture retenue (`FUNRUN_WAIT_MAX_HELD`, 80 en tout par
défaut) : les lectures retenues ne prennent rien aux autres appels.
`ctx.jobs.wait` est une opération du sandbox ; côté client, `wait` et
`waitAll` utilisent l'attente longue ci-dessous.

### Attente longue (`waitMs`)

Une lecture d'exécution peut attendre côté service au lieu de répondre tout
de suite. Rien ne change sans le paramètre : même réponse, octet pour octet.

| Route (gateway, `/v1/functions/…`) | Rôle |
| --- | --- |
| `GET executions/{id}?waitMs=N` | répond dès que l'exécution est **réglée** (`succeeded`, `failed`, `cancelled`, `expired`, `acknowledged`, ou `continued` : suivre `nextExecutionId`), sinon au bout de `N` ms (au plus 10 000) avec l'enregistrement courant ; même corps que sans le paramètre |
| `POST executions/wait` `{ids, waitMs}` | 1 à 100 ids ; `{executions: [enregistrement ou {id, error: "execution_not_found"}…], waited}` dans l'ordre des ids, doublons compris ; répond dès qu'une des exécutions encore `queued`/`running` se règle, ou au bout de `waitMs`. Répond tout de suite si l'une est déjà `continued` ou inconnue, ou si aucune ne tourne |

- **Signal** : l'en-tête `x-functions-waited: 1` (et `waited: true` pour la
  route multiple) dit que l'attente a été honorée. Absent, la réponse est
  celle d'avant (service ou gateway plus ancien, plafond atteint, arrêt du
  service). `waitMs=0` ne retient rien : il sert seulement à savoir si le
  service sait attendre. Une valeur qui n'est pas un entier ≥ 0 est ignorée.
- **Limite de débit** : une requête retenue compte pour **une** requête,
  comme toute autre.
- **Plafonds** (au-delà, la requête est traitée comme avant et répond tout
  de suite, jamais d'erreur) : gateway `FUNCTIONS_WAIT_MAX_HELD` (16, aussi
  la taille de son pool de connexions dédié) et
  `FUNCTIONS_WAIT_MAX_HELD_PER_ACCOUNT` (4) ; funrun `FUNRUN_WAIT_MAX_HELD`
  (16, au plus 4096 : au-delà funrun refuse de démarrer) et
  `FUNRUN_WAIT_MAX_HELD_PER_ACCOUNT` (4).
- **Côté funrun** : il n'attend que si la gateway envoie `x-functions-wait: 1`
  (une gateway plus ancienne transmet tous les paramètres sur son pool
  partagé : sans cet en-tête, `waitMs` est ignoré). Une requête retenue ne
  tient ni le verrou de la base ni une transaction. L'écriture qui règle une
  exécution réveille, après son commit, les seules requêtes qui attendent
  cette exécution ; chacune relit ses enregistrements par clé (pas de relecture
  de toute la base, ni pour les autres). Arrêt du service, client parti :
  libérées aussitôt.
- **Côté gateway** : les requêtes retenues passent par leur propre pool
  (16 connexions, délai de réponse 15 s) et ne prennent jamais les connexions
  des autres appels ; si le client se déconnecte, la requête vers funrun est
  coupée dans les 200 ms. Limite : derrière HTTP/2 (un client ou un proxy qui
  parle HTTP/2 à la gateway), la gateway ne voit pas le client partir ; la
  place reste prise jusqu'à la fin de l'attente (10 s au plus). Rien n'est
  perdu que le gain : au-delà du plafond, les autres requêtes répondent tout
  de suite, comme avant. Garder `FUNCTIONS_WAIT_MAX_HELD` (gateway) ≤
  `FUNRUN_WAIT_MAX_HELD` : chaque connexion du pool dédié compte dans la
  place que funrun réserve aux lectures retenues.
- **Délais sur le chemin** : 10 s d'attente au plus, sous le délai de 15 s de
  la gateway pour ces requêtes et sous le délai de 15 s de funrun (qui ne
  borne que la réception du corps) ; le proxy HTTPS de Coolify (Traefik) ne
  coupe pas une réponse avant 60 s par défaut (sa configuration n'est pas
  dans ce dépôt : à vérifier si elle a été changée).
- **Client SDK** (sans `pollMs`) : le client suit le rythme qu'aurait la
  vérification d'avant (la première au départ, puis chacune 1 s après la
  réponse de la précédente, soit toutes les 1 s + un aller-retour, qu'il
  mesure) et n'envoie ses requêtes qu'à ces instants, jamais deux pour le
  même. Chaque requête retenue demande au service d'attendre jusqu'à l'un de
  ces instants (10 s au plus, réponse due avant l'échéance) ; tenue jusqu'au
  bout (au moins 90 % du `waitMs` demandé et au moins 1 s, mesuré côté
  client), la suivante part aussitôt, à cet instant. Réponse sans le signal
  (service ancien, plafond atteint) : la suivante 1 s après, comme avant ; un
  service ancien voit donc exactement les mêmes requêtes, aux mêmes instants.
  Signal mais réponse plus tôt (un service ou un proxy qui ne retient pas) :
  1 s après la réponse, comme avant. Une reprise (`continued`) survenue
  pendant l'attente est lue quand la vérification d'avant l'aurait lue (son
  instant, plus un aller-retour) ; survenue avant, tout de suite (pour
  `waitAll` de plus de 8 ids : tout de suite, le tour d'avant étant estimé).
  Vérifié par simulation (aller-retour constant de 0, 300 ms et 1,5 s ;
  `wait`, `run`, `waitAll` de 2, 8, 20 et 150 ids ; service sans attente,
  avec attente, au plafond dès le départ ou à partir de 0 à 50 s) : face à un
  service honnête, le client ne voit jamais une fin plus tard qu'avant et
  n'envoie jamais plus de requêtes qu'avant dans une minute calendaire,
  quelle que soit l'heure de départ, sauf dans un cas : `waitAll` de plus de
  8 ids dont des chaînes continuent, quand le plafond est atteint en cours
  d'attente (jusqu'à 1,8 s plus tard et 2 requêtes de plus dans une minute
  mesurés : chaque reprise allonge le tour d'avant d'une durée que le client
  ne peut qu'estimer). Un service ou un proxy qui ment (signal, réponse
  anticipée) : jusqu'à 1 requête de plus dans une minute et 0,8 s plus tard
  mesurés. `waitAll` fait un premier tour comme avant
  (chaque id lu, avec `waitMs=0`), puis, si le service sait attendre, une
  seule requête `POST executions/wait` pour tous les ids (ceux déjà finis
  compris : les statuts rendus restent ceux du dernier tour), au tour suivant.
  Au plafond, elle part quand le tour d'avant envoyait ses dernières
  lectures, pour voir ce qu'il voyait. Après une réponse anticipée parce
  qu'une exécution a fini, la suivante part tout de suite, sauf si cela
  faisait plus de requêtes qu'avant depuis le départ (alors au tour
  suivant). Une reprise vue dans la dernière réponse est lue avant de rendre
  les statuts, comme le dernier tour la lisait. Avec un seul id, `waitAll`
  attend comme `wait`.
- **Redémarrage du service** : une requête retenue est ouverte presque tout
  le temps (une vérification par seconde ne l'était que quelques ms). Si elle
  échoue par une erreur réseau ou un 502/503/504, l'attente n'échoue pas
  encore : le client fait une vérification simple (pour `waitAll`, une
  `POST executions/wait` qui ne retient rien : une requête par 100 ids) à la
  place de la vérification d'avant qui atteint le service la première après
  la panne : à son instant, ou tout de suite s'il est déjà passé ; tant que
  l'aller-retour n'est pas connu (ni réponse simple ni attente tenue jusqu'au
  bout), 1 s après l'échec. Si elle échoue aussi alors qu'1 s n'est pas
  passée depuis l'échec, une dernière 1 s après l'échec ; l'attente échoue
  alors, avec cette erreur. Un service vraiment arrêté est donc signalé
  environ 1 s plus un aller-retour après l'échec de la requête retenue (pour
  `waitAll` de plus de 8 ids, plus le temps d'un tour d'avant). Vérifié par
  simulation (pannes de 55 ms à 10 s, toutes les 100 ms d'une attente de
  30 s) : le client n'échoue jamais là où la vérification d'avant aurait
  survécu (il survit par exemple à toutes les pannes de 55 ms). Quand les
  deux survivent, il ne voit jamais la fin plus tard ni n'envoie plus de
  requêtes dans une minute, sauf si la vérification d'avant atteint le
  service dans l'aller-retour qui suit la panne, que le client ne peut pas
  encore connaître : alors il voit la fin au plus un aller-retour plus tard
  (moins la durée de la panne) si elle tombe juste là, et sa dernière
  requête peut tomber dans la minute suivante. Jamais à aller-retour nul.
  Une attente tenue jusqu'au bout remet le compte des pannes à zéro : deux
  redéploiements dans la même attente ne changent rien. Deux échecs de suite
  sans attente réussie entre eux (requêtes retenues qui échouent toujours
  alors que les simples passent, ou un proxy qui coupe toute requête longue)
  : une vérification simple à chaque instant du rythme d'avant jusqu'à la
  fin, comme avant (simulé sur 30 min, aller-retour nul : 1 786 requêtes
  derrière un proxy qui coupe à 8 s, contre 1 801 avant ; 180 sans panne,
  183 avec deux pannes à 1 min d'écart, 186 avec une panne toutes les
  5 min). Un 429 ou une autre erreur 4xx
  n'est jamais retenté, `pollMs` ne change rien, et aucune requête ne part
  après l'échéance de `timeoutMs`.
- **Échéance** : la dernière attente demandée finit avant l'échéance et la
  dernière vérification est simple, à l'échéance, comme avant. Si une
  requête retenue est encore ouverte à l'échéance (aller-retour plus long que
  mesuré), elle est coupée à l'échéance et remplacée par cette vérification
  simple. Jamais de requête après.
- **Ordre de déploiement** : indifférent. funrun seul (gateway ancienne) :
  sans `x-functions-wait` rien n'est retenu, rien ne change. Gateway seule
  (funrun ancien) : funrun ignore `waitMs` et répond tout de suite, sans
  `x-functions-waited` ; le client attend 1 s comme avant. SDK seul :
  aucune réponse ne porte le signal, le client se comporte comme avant
  (`waitAll` n'appelle la route multiple qu'une fois le signal reçu ; le
  signal et la route arrivent ensemble dans funrun).

## Isolation

Votre code tourne dans V8, intégré au service Rust funrun :

- un processus sandbox par compte, avec son propre utilisateur système, sans
  réseau, en lecture seule sur les fichiers d'historique et rien d'autre
  (Landlock, seccomp, limites de ressources) ;
- un **contexte V8 neuf à chaque exécution**, jamais partagé entre comptes ;
- limites en temps CPU (le moteur est interrompu au-delà) et en mémoire ;
- pas de WebAssembly, pas d'API Node, pas de réseau.

Ces protections ne remplacent pas un audit indépendant. Le service est conçu
pour du code non fiable : n'importe quel détenteur de clé peut déployer.

## Vérifications

```sh
cd funrun/sdk
npm ci --ignore-scripts
npm test               # build, typecheck, tests node:test
npm run format:check
```

Les tests couvrent les types du `Context` (programme complet accepté, API 0.1,
`fetch`, timers et `process` refusés), les aides de lecture, le build (modules
Node dans le code et dans une dépendance, polyfill accepté, `fetch` refusé ou
signalé, API 0.1 refusée avec guide, taille), le client contre un faux serveur
(déploiement, `requestId`, reprises suivies, échecs, `waitAll` partiel,
abandon), le CLI de bout en bout et l'exécution des exemples
(`funrun/sdk/examples/`) dans un faux sandbox V8 avec des colonnes en mémoire.

Le benchmark (`funrun/bench/`) refait la mesure de `docs/FUNRUN_V2.md` à partir
de l'API publique.
