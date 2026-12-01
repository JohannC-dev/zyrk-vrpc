# API publique (Phoenix)

Base : `https://<PHX_HOST>`. Authentification : `Authorization: Bearer thk_…` (ou
`x-api-key`). Erreurs JSON `{"error": code}`. `429` et `503` portent `Retry-After` côté gateway.

**Limites de l'API HTTP** (toutes les routes `/v1/…`, données et fonctions,
indépendantes des limites des fonctions hébergées) : une seule limite de
débit, **30 requêtes par seconde par compte** (toutes ses clés), rafale
d'une seconde permise, au-delà `429 rate_limited` avec `Retry-After` en
secondes ; chaque requête compte 1 ; **aucun quota journalier** (plus de
`429 daily_quota`). Restent les limites par requête décrites ci-dessous
(`limit` ≤ 1000, fenêtre ≤ 31 jours, `query_work_limit`…) et celles du
WebSocket (2 connexions par clé, 50 abonnements par connexion). Détails :
[GUIDE.md](GUIDE.md#limites-de-lapi-http).

Les données proviennent de THP2 et de PumpAPI. L'API ne vérifie plus chaque
opération par RPC et ne promet plus un ordre canonique de chaîne. Les archives
PumpAPI sont retenues comme source après leur publication ; les événements
WebSocket live peuvent précéder cette publication. `history2 compare-archive`
reste le contrôle a posteriori.

Les requêtes historiques lisent les **heures scellées**, puis les **heures
ouvertes** (pas encore scellées) depuis le journal live du collecteur. Un trade
live est lisible en historique environ une seconde après sa réception, au lieu
d'attendre le scellement de son heure. Le format, l'`id` et l'`order.ord` d'une
opération restent les mêmes avant et après le scellement.

Chaque liste contient `coverage` : `complete=false` indique un trou de collecte,
une heure absente, une normalisation incomplète rencontrée, une fenêtre
antérieure à la rétention ou une fin au-delà de ce qui est lisible.
`sealedUntilMs` reste la fin de la dernière heure scellée. `liveUntilMs`, s'il
n'est pas `null`, est l'instant de réception jusqu'auquel le journal est indexé :
une fenêtre complète peut aller jusqu'à `max(sealedUntilMs, liveUntilMs)`.
`provisional: true` signale une réponse complète qui lit des heures non
scellées : un événement en retard (horodaté avant la fin de la fenêtre mais reçu
après `liveUntilMs`) peut encore s'y ajouter, et une réparation peut remplacer
l'heure (voir [CONTRACT.md](CONTRACT.md#heures-ouvertes)). Sans
`allow_partial=true`, une couverture incomplète répond `409 partial_coverage`,
ou `503 history_preparing` avec `retryAfterSeconds: 1` quand seule la toute
dernière seconde manque (`until` au plus 2 s après `liveUntilMs`), sinon 30
(par exemple pour un `until_ms` dans le futur).

`with_checks=true` (historique d'un token, achats d'un wallet, recherche par
volume, cumul depuis création ; pour les transferts, voir plus bas) ajoute `coverage.checks` : ruptures de la
chaîne des réserves (`reserveBreaks`, trades probablement perdus par le
fournisseur), ruptures expliquées (`directionFlips`), lignes réparées depuis
la chaîne (`repairedFromChain`), lignes non finalisées (`notFinalizedRows`,
`droppedSlots`), pools non vérifiables (`unverifiedPools`, `unverified`), liens
non vérifiés (`unverifiedLinks`) et
`verified` (avec `reasons`). Pour un token, seuls ses pools comptent. Sans ce
paramètre, la réponse est identique à avant. Définitions :
[FUNCTIONS.md](FUNCTIONS.md#vérifications-de-complétude-coveragechecks).

## Historique d'un token

`GET /v1/tokens/{mint}/operations?since_ms&until_ms&limit&cursor&allow_partial&order`

* Ordre fournisseur par défaut (`order.ord = heure:ligne:indexBreakdown`, composantes numériques) ; `order=chain` : ordre on-chain dans chaque heure (voir [Ordre on-chain](#ordre-on-chain)). `limit` ≤ 1000, défaut 100.
* `until_ms` par défaut : ce qui est lisible maintenant (`liveUntilMs`, ou fin de la dernière heure scellée sans journal live) ; `since_ms` : sept jours avant.
* Fenêtre ≤ 31 jours. Pages successives via `nextCursor`, `null` en fin. Le curseur porte sa fenêtre : `since_ms`/`until_ms` peuvent être omis sur les pages suivantes. Une page sur l'heure ouverte voit les lignes arrivées depuis la page précédente. Un curseur pris sur l'heure ouverte reste valide après son scellement depuis le journal. Après réparation par l'archive, rétention, ou disparition du journal de l'heure du curseur : `409 cursor_expired`, recommencer la pagination. Les anciens curseurs canoniques sont refusés.
* Exemple, après un signal de volume : `GET /v1/tokens/{mint}/operations?since_ms=<création>&until_ms=<création+60000>` renvoie les trades de la première minute dès que `liveUntilMs` dépasse `until_ms`.

## Achats d'un wallet

`GET /v1/wallets/{wallet}/buys?…` — mêmes paramètres ; chaque opération d'achat où
le wallet est `trader`, sans déduplication par token.

Les créations de tokens ne sont pas des opérations : l'API HTTP ne les rend
pas (l'achat initial du créateur, lui, est un achat, et 15 % des tokens n'en
ont pas). Les fonctions les lisent avec `walletTrades(wallet, { withEvents:
true })` **sans `side`** : une ligne `side` 2, `market.event` 5 (`create`),
`market.signer` = le wallet (voir [FUNCTIONS.md](FUNCTIONS.md#comment-faire)).
Dans `creation` de `/totals` et `/info`, `signer` est ce wallet et `creator`
le destinataire des frais créateur (`creatorFeeAddress`), qui peut différer. Les opérations d'un token coté hors SOL (USDC
ou un autre token) sont rendues comme les autres, à `quote.decimals` (pour
les lignes d'avant le 29 octobre 2026 18 h 15 UTC, qui n'ont pas
`quoteDecimals`, celles d'une table de 2 156 devises ; une devise absente
garde ses opérations rejetées, `normalizationSkipped`). Les
opérations d'un token sont celles de ce mint seulement (ses propres pools) :
les trades des tokens cotés dans ce token sont dans leurs propres lectures,
et `GET /v1/volume/search?quote=<mint>` les liste. Une devise qui ne s'échange
ni sur pump.fun, ni sur PumpSwap, ni sur Meteora DBC / DAMM v2 n'a aucune opération.

## Recherche de tokens par volume

`GET /v1/volume/search?since&until&min&max&currency&quote&limit&cursor&allow_partial`

* `since`, `until` : secondes Unix **alignées sur la minute**, `[since, until)`, ≤ 31 jours.
* Volume = achats + ventes, chaque opération une fois, tous pools du mint agrégés.
* Devise : quote native, SOL par défaut ; `quote=<mint>` pour une autre. La
  page la nomme comme `/totals` : `quoteMint` (la devise comptée) et
  `quoteDecimals` (9 pour SOL, 6 pour USDC, sinon `null`, montants alors à 18
  décimales) ; `unit`/`scale` disent la même chose. `quote=auto` répond
  `400 invalid_quote` : un classement compare les tokens dans une seule devise.
  `currency=USD` répond `400 usd_volume_unavailable` : les bougies THP2 ne
  conservent pas les valorisations USD. Les valorisations des opérations
  individuelles restent disponibles quand la source contient `quotePriceUsd`.
* Les montants textuels sont exacts. `volumeRaw` utilise `scale=9` pour SOL,
  `6` pour USDC, `18` pour une devise inconnue. La pagination volume doit être
  recommencée si l'heure source a été réparée entre deux pages.
* `min`, `max` : décimaux dans l'unité choisie. Tri volume décroissant puis mint.
* Champs : `volume`, `buyVolume`, `sellVolume`, `buys`, `sells`.
* Coût : une fenêtre de moins d'un jour lit, dans les jours qu'elle touche,
  les lignes des heures de la fenêtre et de l'heure de chaque côté (plus les
  lignes « journée entière » d'avant l'index version 1) ; une fenêtre d'un jour
  ou plus lit toutes les lignes de ses jours. Les clés viennent de l'index par
  jour, les lignes sont lues par lots de 2048 dans l'ordre des clés, leurs
  pages lues à l'avance en parallèle (un lot pendant que le précédent est
  traité). `429 query_work_limit` au-delà de 5 s de travail du serveur, sans
  compter l'attente de ces lectures anticipées (bornées à 1 Gio par requête),
  ou de 6 s en tout (l'index est en WAL : une lecture longue ne retarde
  plus le commit du collecteur, mais empêche de vider le WAL) : la même fenêtre répond à froid
  comme à chaud. Mesuré
  (disque simulé à 0,7 ms par lecture, données de 2,2 fois la production par
  jour) : 1 h ≈ 1 s, une journée ≈ 3–4 s à froid.

## Cumul depuis création

`GET /v1/tokens/{mint}/totals?quote` renvoie `cumulativeRaw`,
`sinceCreation.complete`, `asOfMs` et `scope` : `retained_sealed_and_open_hours`
quand les heures ouvertes sont lues (`asOfMs` = `liveUntilMs` relu après le
comptage, jamais antérieur à une ligne comptée), sinon
`retained_sealed_hours`. La somme couvre seulement les bougies retenues et les
heures ouvertes indexées. Elle vaut un cumul depuis
création uniquement si la création est encore observable et la couverture
complète. La garantie est retirée après purge de cette création.

Devise : `quote=<mint>`, sinon SOL. `quote=auto` : SOL, sauf pour un token
qui n'a de trades que dans d'autres devises (alors celle qui en a le plus ;
égalité : l'ordre alphabétique de l'adresse). La réponse donne `quoteMint` (la devise comptée), `quoteDecimals`
(décimales des montants bruts : 9 pour SOL, 6 pour USDC, sinon celles de la
ligne `create` ou de la dernière ligne du token dans cette devise, sinon de la
table des devises) et `quotes`
(`[{quoteMint, buys, sells}]`, toutes les devises du token, le plus de trades
d'abord). Sans décimales connues (`quoteDecimals: null`), l'échelle est 18 et
le cumul n'est pas déclaré complet. `metadata.quoteDecimals` : décimales de
la devise de la ligne lue (même règle). Un export local fait avant ces champs
ne les a pas : refaire l'export.

`metadata` : dernières valeurs connues du token (`name`, `symbol`, `uri`,
`supply`, `decimals`, `tokenProgram`, `mintAuthority`, `freezeAuthority`,
`quoteMint`, `quoteName`, `quoteSymbol`, `quoteUri`, `quoteDecimals`, `asOfMs`, `slot`,
`signature`, `source` = `open` ou `sealed`, `namesAsOfMs`, `namesTruncated`),
ou `null`. `creation` porte aussi `name`, `symbol`, `uri` de la création
quand son heure les a. Les noms des heures scellées viennent de `tokens.t2`
(un petit fichier par heure ; coupés à 128, 64 et 512 octets UTF-8).
`totals` renvoie aussi `creation` et `metadata` (ci-dessous).

## Métadonnées d'un token

`GET /v1/tokens/{mint}/info` (privé : `/internal/v1/tokens/{mint}/info`)
renvoie `{"mint","known","createdMs","creation","metadata"}`, sans volumes.
`metadata` (aussi dans `totals`) porte les **dernières valeurs connues** :
`name`, `symbol`, `uri`, `supply`, `decimals`, `tokenProgram`,
`mintAuthority`, `freezeAuthority`, `quoteMint`, `quoteName`, `quoteSymbol`,
`quoteUri` (copiés de la ligne fournisseur, `null` si absents), plus
`asOfMs`, `slot`, `signature` de cette ligne et `source` (`open` : dernière
ligne du token dans l'heure ouverte la plus récente ; `sealed` : dernière
ligne de sa dernière heure scellée, retrouvée par ses postings ; à défaut la
ligne `create`). `null` sans ligne. `name`, `symbol`, `uri` ne sont pas dans
les blocs : pour une heure scellée ils viennent de `tokens.t2` (voir
ci-dessus), avec `namesAsOfMs` et `namesTruncated`. `creation` de `/info`
n'est cherchée que dans la première ligne du token des heures retenues ; ses
noms viennent du `tokens.t2` de son heure.

Coût mesuré (copie locale, 24 h réelles) : `/info` décode au plus deux lignes
(1–16 ms) ; `metadata` ajoute une lecture partielle de bloc à `totals`
(+1–10 ms), dont le coût reste dominé par la recherche de la création.

## Transferts et burns d'un token

`GET /v1/tokens/{mint}/transfers?since_ms&until_ms&limit&with_checks&with_router_hops` (privé : `/internal/v1/tokens/{mint}/transfers`)
renvoie les transferts SPL entre wallets (`kind: "transfer"`) et les burns
SPL / Token-2022 (`kind: "burn"`) de `mint` sur `[since_ms, until_ms)` (défaut :
7 derniers jours, 31 jours au plus ; `limit` 1 à 1000, défaut 100), triés par
`(slot, timeMs, kind)`.

* Réponse : `{mint, decimals, items, truncated, complete, corruptHours, window, transfersCoverage, burnsCoverage}`.
* `complete` est faux si une heure n'est pas couverte ou un fichier est
  endommagé (`corruptHours`).
* `with_checks=true` (optionnel ; sans lui, la réponse est identique à
  avant) : ajoute `gaps` (trous de collecte de la fenêtre, comme
  `coverage.gaps`) et rend `complete` plus strict : faux aussi s'il y a un
  trou, ou une heure ouverte indexée seulement avant la fin de la fenêtre ;
  une heure non scellée ne compte comme couverte que si c'est une heure
  ouverte indexée.
* Chaque item porte `kind`, `mint`, `from`, `to` (`null` pour un burn),
  `amount`, `amountRaw`, `decimals`, `slot`, `timeMs` (plus `signer`/`signature`
  pour un transfert et `txIndex` pour un burn).
* **Trades via routeur** (seulement avec `with_router_hops=true` ; sans
  lui, ces lignes sont absentes et ne comptent pas dans `limit` : la réponse
  par défaut est inchangée) : un transfert avec `"derivedFrom": "routerHop"`
  n'est pas une instruction de transfert mais le mouvement de tokens entre le
  `trader` d'un trade (compte d'un routeur) et le wallet qui a vraiment reçu
  (achat : `from` = routeur, `to` = wallet) ou donné (vente : `from` = wallet,
  `to` = routeur) les tokens, déduit des soldes de la transaction (règles :
  `recipient` / `source` dans « Opération » ci-dessous). Même
  `signature`/`signer` que le trade, montant exact (variation du solde du
  wallet). Ajouter ces transferts aux trades donne le bon solde des deux
  wallets. Absent quand le fournisseur a déjà envoyé ce transfert (même
  signature, token, `from`, `to`). Les autres transferts n'ont pas le champ.
  Heures écrites depuis ce changement, ou reconstruites depuis l'archive du
  fournisseur, seulement.
* `burnsCoverage` compte uniquement les heures scellées (les heures ouvertes
  n'ont pas encore leurs burns finalisés). Au-delà de 5 s de travail serveur :
  `429 query_work_limit`.

## Opération

```json
{"id":"…32 hex…","mint":"…","pool":"…","protocol":"pumpfun|pumpswap|meteora-dbc|meteora-damm-v2","trader":"…","signature":null,
 "recipient":"…"|absent, "source":"…"|absent,
 "side":"buy|sell","token":{"raw":"…","amount":"…","decimals":6},
 "quote":{"mint":"So111…","raw":"…","amount":"…","decimals":9},
 "time":{"ms":…,"precision":"provider_timestamp_ms","receivedMs":…},
 "order":{"slot":…,"ord":"heure:ligne:op","basis":"provider_hour_line_operation",
          "txIndex":12|null,"eventIndex":0|null,"blockTimeMs":…|null,"flags":["known"]},
 "provenance":{"source":"pumpapi","collection":"live|catchup","providerOpIndex":0,"providerOpsInRow":2},
 "finality":{"status":"provider_reported","method":"provider_archive_policy","independentlyVerified":false},
 "prices":{"price":{"value":"…","kind":"provider_reported_unvalidated"}|null,
           "priceSol":…|null, "priceUsd":…|null, "quotePriceUsd":…|null, "quotePriceSol":…|null},
 "usdValue":{"amount":"…","method":"quoteAmount*quotePriceUsd","validated":false}|null}
```

Les prix fournisseur ne sont pas des prix d'exécution. Aucune simulation n'est fournie.

**`recipient` / `source` (trades via routeur).** `trader` est celui du
fournisseur : pour un trade passé par un routeur, le compte du routeur. Quand
les tokens sont arrivés chez (achat : `recipient`) ou partis de (vente :
`source`) un autre wallet, l'opération le nomme ; sinon le champ est absent.
Déduit à l'ingestion des soldes par propriétaire que le fournisseur joint à
chaque transaction : le solde du `trader` dans le token n'a pas varié du
montant du trade, et un seul autre propriétaire (ni un trader de la ligne, ni
le pool, ni une autorité de protocole) a reçu ou donné ce montant, à 2 unités
brutes près plus les frais du pool, et ce propriétaire est le signataire de la
transaction (`txSigner`) ; un autre propriétaire (le vault d'un autre pool ou
d'un autre DEX de la même transaction) : pas de champ ; un trader qui achète et vend dans la même
ligne, des soldes absents ou plusieurs candidats : pas de champ. Une
transaction répartie sur plusieurs lignes (arbitrage, route multi-pools) est
jugée ligne par ligne, donc le plus souvent sans champ. Mesures (2026-11-21
14h, 2026-11-24 05h) : 0,24–0,32 % des lignes de trade, le wallet est toujours
le signataire ; 4 cas vérifiés sur la chaîne, exacts. Le transfert
correspondant est dans `/transfers?with_router_hops=true` (`derivedFrom: "routerHop"`). `id`,
`trader` et les listes par wallet ne changent pas. Heures écrites depuis ce
changement, ou reconstruites depuis l'archive du fournisseur (qui garde les
soldes) ; pas avant.

**Montants : une seule règle.** `quote.raw` / `quote.amount` (et `usdValue`)
sont ce que le trader a **vraiment payé** (achat) ou **reçu** (vente), **frais
compris**, sur tous les pools ; `token` ce qu'il a reçu ou donné (achat sur un
pool PumpSwap inversé : tokens nets des frais en tokens). `quote / token` est
donc le prix d'exécution réel. **Changé le 2026-11-21** : depuis 14:44:57 UTC
le fournisseur envoie ces montants réels ; les données plus anciennes (montants
avant frais sur la courbe pump.fun, ventes PumpSwap brutes, achats PumpSwap
souvent avant frais) sont **converties à la lecture**. Erreur résiduelle :
courbe exacte pour 99 % des trades (±1 unité brute sinon ; 0,30 % sur les
≈ 0,1 % de trades qui ne paient que les frais protocole), ventes PumpSwap à
±2 lamports, achats PumpSwap faux des frais du pool quand l'instruction,
devinée depuis les réserves de la ligne, est fausse (< 0,5 point de base pour
90 % des achats). Les pools Meteora envoyaient déjà les montants réels : non
convertis.

**`market=true`** (listes d'un token, achats et opérations d'un wallet) ajoute
à chaque opération `market` : réserves du pool après la ligne du fournisseur
(entiers bruts en texte), taux de frais en points de base, signataire et frais
de priorité. Absent par défaut (≈ 500 octets par opération) ; `market=false`
ou absent : pas de champ ; toute autre valeur : `400 invalid_parameter`.

`signature` devient `null` lorsque THP2 supprime le sidecar, normalement deux
heures après la fin de l'heure. `id` ne dépend pas de la signature mais peut
changer si une heure live est remplacée par une archive. Dans l'historique,
`publishSeq` et `cumulativeQuoteRawAfter` sont `null`.

## Ordre on-chain

PumpAPI ne donne que le slot : dans un même slot, son ordre est faux entre
pools pour ~25 % des paires voisines ([ORDER.md](ORDER.md)). Quand l'heure
scellée a un `order.t2` **courant** (calculé pour ses lignes actuelles par
`history2 order-hours`, ~5 min après le scellement), chaque opération porte
dans `order` :

* `txIndex` : index de la transaction dans le bloc (votes compris, comme
  `getBlock`) ; `null` si inconnu ;
* `eventIndex` : rang de l'événement de l'opération parmi les événements
  Pump.fun/PumpSwap de la transaction, dans l'ordre d'exécution ; `null` si
  inconnu ;
* `blockTimeMs` : heure du bloc (ms, précision seconde de la chaîne) ; `null`
  quand le slot n'a pas de bloc finalisé ou sans `order.t2` ;
* `flags` : liste parmi `known`, `bySignature`, `ambiguous`, `amountDiffers`,
  `unknownNoMatch`, `unknownNotCovered`, `unknownNoKey`, `notFinalized` (mêmes
  valeurs que `OrderFlag` des fonctions). `notFinalized` : le slot n'a pas de
  bloc finalisé, trade publié par le fournisseur mais jamais exécuté, à écarter.

Les champs sont **toujours présents**. Sans `order.t2` courant (heure ouverte,
heure pas encore ordonnée, heure réparée depuis), `txIndex`, `eventIndex` et
`blockTimeMs` valent `null` et `flags` vaut `["unknownNotCovered"]`. Même
chose pour les événements WebSocket `trade`.

**Tri `order=chain`** (`order=provider` par défaut, toute autre valeur :
`400 invalid_parameter`). Les heures restent dans l'ordre croissant ; à
l'intérieur d'une heure qui a un `order.t2` courant, les opérations sont
triées par `(slot, txIndex, eventIndex)`, les inconnues en dernier dans leur
slot, puis par `(ligne, op)`, comme `withOrder` des fonctions. Une heure sans
`order.t2` courant, dont l'heure ouverte, reste dans l'ordre fournisseur. La
réponse indique `sort: "chain_within_hour"` (sinon
`"provider_hour_line_operation"`).

Pourquoi par heure et pas un tri global : la pagination lit les heures une par
une ; un tri global imposerait de relire toute la fenêtre à chaque page. Deux
heures voisines se chevauchent de quelques slots (le fournisseur range une
ligne à sa réception) : trier les pages concaténées par
`(slot, txIndex, eventIndex)` côté client si ce bord compte.

Pourquoi pas un tri de la seule page : l'ordre dépendrait de `limit` et une
opération pourrait passer d'une page à l'autre. Ici l'ordre complet de l'heure
est fixé, la page en prend la tranche suivante :

* le curseur `order=chain` porte la position `(heure, slot, txIndex,
  eventIndex, ligne, op)` et si l'heure du curseur était triée par la chaîne.
  Une pagination ne saute ni ne répète aucune opération, quel que soit `limit` ;
* une heure ordonnée **entre deux pages** garde l'ordre fournisseur pour le
  reste de cette pagination (les champs d'ordre apparaissent, le tri ne change
  pas) ; les heures suivantes sont triées par la chaîne ;
* si l'`order.t2` de l'heure du curseur n'est plus courant (heure réparée ou
  rescellée) : `409 cursor_expired`, comme pour toute réparation ;
* un curseur fournisseur passé avec `order=chain` (ou l'inverse) :
  `400 invalid_cursor`.

Coût : dans une heure triée par la chaîne, une page lit toutes les lignes du
token ou du wallet de cette heure (les pages fournisseur s'arrêtent dès que la
page est pleine pour les wallets) ; les limites de travail (`429
query_work_limit`) s'appliquent de la même façon.

## Replays des fonctions hébergées (privé)

Réservé à funrun (`docs/FUNCTIONS.md`, *Rejouer l'historique*).

`GET /internal/v1/replay/events?since_ms&until_ms&mints&cursor&limit` : les
opérations **et** les événements de pool des heures scellées, au JSON de la
publication en direct (`publishSeq: null`), de 1 à 100 tokens (`mints=a,b`)
ou de tous les tokens (sans `mints`), fusionnés : heure par heure, ordre
on-chain dans l'heure si son `order.t2` est courant (sinon ordre
fournisseur), événement de pool (`op` 65535) après les trades de sa ligne.
Une ligne `changeLiquidity` du fournisseur (montants signés, depuis
novembre 2026) est un événement `add` ou `remove` selon le signe de la somme
de ses opérations de liquidité, montants le total non signé de ces opérations
(`trader` `null` si elles en ont plusieurs) ; l'ancienne ligne `add`/`remove` de la même transaction, envoyée
en plus jusqu'au 1er décembre 2026, n'en est pas un.
Fenêtre de 7 jours au plus, `limit` ≤ 1000 (500 par défaut). Les trades d'une
ligne `create` portent `replayCreate: true`. Réponse `200` : `items`,
`nextCursor` (lié à la portée et à la fenêtre ; `409 cursor_expired` si
l'heure a été réparée), `hours` (`ordered`, `operations` de tout le fichier
d'heure, `normalizationSkipped`, `preparedBytes`), `coverage` (première
page), `retentionHorizonMs`, `sealedUntilMs`, `workCost` (`hoursPrepared` et
`prepareMs` : préparations servies pour la première fois par cette page).

Une fenêtre lit ses heures et une voisine de chaque côté (une ligne peut être
rangée dans le fichier de l'heure voisine), sauf une voisine dont les bornes
de lignes (`hours.ts_min`, `ts_max`, docs/DESIGN.md) prouvent qu'elle n'a
aucune ligne dans `[since_ms, until_ms)` : ni préparée ni fusionnée. Elle
figure alors dans `hours` sous la forme `{"hour": H, "prepared": false,
"normalizationSkipped": N}` quand N est connu sans la préparer (sinon elle
n'y figure pas, ce qui n'arrive qu'avant la fenêtre). Items, ordre,
curseurs et couverture ne changent pas ; seuls `hours` (moins d'entrées
complètes) et `workCost` (moins d'heures préparées) changent.
`TOKEN_API_REPLAY_HOUR_BOUNDS=0` lit toutes les voisines comme avant.

**Préparation, jamais dans la requête.** Une heure est préparée une fois par
(heure, révision, ensemble de tokens), quelle que soit la fenêtre : toutes
ses lignes, triées, dans des fichiers zstd temporaires
(`$TOKEN_API_REPLAY_DIR`, défaut le répertoire temporaire,
`token-api-replay-<pid>/`) ; la fenêtre `[since_ms, until_ms)` est filtrée à
la fusion sur `time.ms`. Les blocs d'une heure sont localisés en une requête
et lus par groupes de 2 Mo ; l'instantané de l'index est relâché une fois
la lecture planifiée. Préparer une heure de tous les tokens prend des
minutes : cela se fait uniquement sur un pool dédié, hors des threads HTTP.
Une requête n'attend jamais :

- heure prête : `200`, la page (fusion ≈ 50 ms, sur le thread HTTP, 2 à la
  fois au plus) ;
- heure absente : elle est mise en file (une seule fois même si plusieurs
  requêtes la demandent) et la réponse est immédiate :
  `503 {"error":"replay_preparing","detail":{"hour":H,"retryAfterMs":N,"retryAfterSeconds":S}}`
  (en-tête `Retry-After: S` ; N ≈ 2000, plus quand la file est longue). Une
  page qui a déjà des items s'arrête à l'heure non prête (`nextCursor` sur
  elle) ; une page qui a déjà lu des heures sans item (tokens calmes)
  aussi, sans item : son `nextCursor` garde ces heures lues (sinon plus
  d'heures calmes que le cache n'en garde ne finiraient jamais) ;
- file pleine, ou déjà 2 fusions en cours :
  `429 {"error":"replay_busy","detail":{"retryAfterMs":N,"retryAfterSeconds":S}}` ;
- préparation échouée : `502 {"error":"replay_prepare_failed","detail":{"message":...}}`,
  une seule fois (la requête suivante relance la préparation).
- répertoire de replay non inscriptible (réglage de déploiement,
  `TOKEN_API_REPLAY_DIR`, vérifié au démarrage) : chaque requête de replay
  répond aussitôt `503 {"error":"replay_unavailable","detail":{"reason":"replay_dir_unwritable","message":...}}` ;
  réessayer n'y change rien tant que l'opérateur ne l'a pas corrigé
  (voir docs/DEPLOY.md, « Cache des replays de token-api »).

Le client redemande après `retryAfterMs`. Pendant qu'une page est lue,
l'heure suivante est préparée si le pool est libre.

`GET /internal/v1/replay/price-signals?since_ms&until_ms&mints&mode&factor&duration_ms` :
le moteur de signaux de prix, neuf, nourri de ce même flux sur une horloge
simulée : une règle par token listé. `mints` est **obligatoire** (1 à 100,
sinon `400 invalid_parameter` `mints`), fenêtre de 6 h au plus. Même
schéma : la première requête met le calcul en file (clé : tous les
paramètres) et reçoit `503 replay_preparing` (ou `429 replay_busy`) ; la
requête identique suivante reçoit `200` une fois le résultat prêt (`items`,
`truncated`, `rules`, `window`, `simulatedUntilMs`, `coverage`, `workCost`),
puis le résultat est oublié (gardé 10 min au plus, 4 résultats au plus).
Mêmes signaux que `/internal/v1/price-signals/events`, `instance: "replay"`
(déterministe), 10 000 au plus (`truncated`). Le calcul prépare lui-même les
heures qu'il lit (même cache) et s'arrête au-delà de 10 min (`502
replay_prepare_failed`).

Réglages (variables d'environnement de token-api) :

| Variable | Défaut | Rôle |
| --- | --- | --- |
| `TOKEN_API_REPLAY_THREADS` | 1 (max 2) | threads du pool de préparation |
| `TOKEN_API_REPLAY_QUEUE` | 4 | travaux en attente au plus (au-delà : `429`) |
| `TOKEN_API_REPLAY_CACHE_HOURS` | 12 | heures préparées gardées (fichiers supprimés à l'éviction, une fois plus lus) |
| `TOKEN_API_REPLAY_DIR` | répertoire temporaire | fichiers des heures préparées |
| `TOKEN_API_REPLAY_HOUR_BOUNDS` | activé | `0` : lit toutes les voisines d'une fenêtre, sans regarder leurs bornes de lignes |

Les répertoires `token-api-replay-*` de processus terminés sont supprimés au
démarrage de token-api ; les fichiers d'une préparation qui échoue sont
supprimés aussitôt.

Coût et mesures : `examples/replay_cost.rs` ; tenue en charge :
`tests/replay_load.rs`.

## WebSocket

`wss://<PHX_HOST>/v1/stream/websocket?api_key=thk_…&vsn=2.0.0` (Phoenix Channels v2,
clients officiels `phoenix` JS ou équivalents).

* `trades:<mint>` : événements `trade` (format opération, avec `market`) du token demandé.
  Pas de canal de tous les trades du marché.
* `signals` : `subscribe {"scope":"token","mint":"…","threshold":"100"}` ou
  `{"scope":"global","threshold":"500"}` → réponse `{id, state}` :
  `fired` (seuil déjà atteint, signal envoyé immédiatement), `waiting`,
  `pending_incomplete` (cumul depuis création non garanti : aucun signal).
  Événement `signal` : `{subscription, mint, thresholdRaw, cumulativeRaw, basis}`.
  Global : futurs franchissements uniquement, jamais sur collecte de rattrapage.
  Les franchissements live sont garantis seulement pour les créations
  observées sans interruption par le processus Rust courant. Après redémarrage,
  trou ou dépassement de capacité des cumuls, les tokens concernés restent
  incomplets. Les cumuls ne sont pas persistés. Une valeur inconnue vaut `null`,
  jamais zéro prétendu complet.
* `status` : `{upstream: available|unavailable}`.

### Variations de prix en direct

Le même canal `signals` accepte aussi
`subscribe {"metric":"price_variation","scope":"global","mode":"both","factor":11,"durationMs":15000}`.
Les règles de hausse, chute ou combinaison, la préparation après interruption et
les preuves retournées sont décrites dans [PRICE_SIGNALS_LIVE.md](PRICE_SIGNALS_LIVE.md).
Cette version est limitée aux opérations SOL d’au moins 0,001 SOL.

### Heartbeat (obligatoire côté client)

Le serveur ferme une connexion dont il ne reçoit rien pendant **90 s**. Envoyer
au moins toutes les 30 s :

```json
[null, "<n>", "phoenix", "heartbeat", {}]
```

(`vsn=2.0.0` : `[join_ref, ref, topic, event, payload]`). Le client `phoenix` JS
le fait automatiquement (30 s par défaut). Le serveur répond `phx_reply` ; sans
réponse après deux heartbeats, considérer la connexion morte et reconnecter.

### Reconnexion (obligatoire côté client)

Les abonnements vivent avec la connexion. À la déconnexion (déploiement, réseau,
révocation), reconnecter avec backoff exponentiel plafonné (ex. 1 s, 2 s, 4 s … 30 s,
avec gigue), puis **recréer chaque abonnement**. Le tampon interne est limité à 10 000 événements et 32 Mio ; une perte ou un
redémarrage impose une resynchronisation signalée par `status`. Aucun replay : les trades et
signaux émis pendant la coupure ne sont pas renvoyés ; récupérer l'historique
manquant via `/v1/tokens/{mint}/operations` si nécessaire. Un signal ciblé déjà
atteint est renvoyé immédiatement au réabonnement (`fired`).
