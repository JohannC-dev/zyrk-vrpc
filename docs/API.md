# API publique (Phoenix)

Base : `https://<PHX_HOST>`. Authentification : `Authorization: Bearer thk_…` (ou
`x-api-key`). Erreurs JSON `{"error": code}`. `429` et `503` portent `Retry-After` côté gateway.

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

## Historique d'un token

`GET /v1/tokens/{mint}/operations?since_ms&until_ms&limit&cursor&allow_partial`

* Ordre fournisseur (`order.ord = heure:ligne:indexBreakdown`, composantes numériques) ; `limit` ≤ 1000, défaut 100.
* `until_ms` par défaut : ce qui est lisible maintenant (`liveUntilMs`, ou fin de la dernière heure scellée sans journal live) ; `since_ms` : sept jours avant.
* Fenêtre ≤ 31 jours. Pages successives via `nextCursor`, `null` en fin. Le curseur porte sa fenêtre : `since_ms`/`until_ms` peuvent être omis sur les pages suivantes. Une page sur l'heure ouverte voit les lignes arrivées depuis la page précédente. Un curseur pris sur l'heure ouverte reste valide après son scellement depuis le journal. Après réparation par l'archive, rétention, ou disparition du journal de l'heure du curseur : `409 cursor_expired`, recommencer la pagination. Les anciens curseurs canoniques sont refusés.
* Exemple, après un signal de volume : `GET /v1/tokens/{mint}/operations?since_ms=<création>&until_ms=<création+60000>` renvoie les trades de la première minute dès que `liveUntilMs` dépasse `until_ms`.

## Achats d'un wallet

`GET /v1/wallets/{wallet}/buys?…` — mêmes paramètres ; chaque opération d'achat où
le wallet est `trader`, sans déduplication par token.

## Recherche de tokens par volume

`GET /v1/volume/search?since&until&min&max&currency&quote&limit&cursor&allow_partial`

* `since`, `until` : secondes Unix **alignées sur la minute**, `[since, until)`, ≤ 31 jours.
* Volume = achats + ventes, chaque opération une fois, tous pools du mint agrégés.
* Devise : quote native, SOL par défaut ; `quote=<mint>` pour une autre.
  `currency=USD` répond `400 usd_volume_unavailable` : les bougies THP2 ne
  conservent pas les valorisations USD. Les valorisations des opérations
  individuelles restent disponibles quand la source contient `quotePriceUsd`.
* Les montants textuels sont exacts. `volumeRaw` utilise `scale=9` pour SOL,
  `6` pour USDC, `18` pour une devise inconnue. La pagination volume doit être
  recommencée si l'heure source a été réparée entre deux pages.
* `min`, `max` : décimaux dans l'unité choisie. Tri volume décroissant puis mint.
* Champs : `volume`, `buyVolume`, `sellVolume`, `buys`, `sells`.

## Cumul depuis création

`GET /v1/tokens/{mint}/totals?quote` renvoie `cumulativeRaw`,
`sinceCreation.complete`, `asOfMs` et `scope` : `retained_sealed_and_open_hours`
quand les heures ouvertes sont lues (`asOfMs` = `liveUntilMs` relu après le
comptage, jamais antérieur à une ligne comptée), sinon
`retained_sealed_hours`. La somme couvre seulement les bougies retenues et les
heures ouvertes indexées. Elle vaut un cumul depuis
création uniquement si la création est encore observable et la couverture
complète. La garantie est retirée après purge de cette création. Pour une
devise autre que SOL/USDC, l'échelle est 18 et le cumul n'est pas déclaré
complet pour les signaux.

## Opération

```json
{"id":"…32 hex…","mint":"…","pool":"…","protocol":"pumpfun|pumpswap","trader":"…","signature":null,
 "side":"buy|sell","token":{"raw":"…","amount":"…","decimals":6},
 "quote":{"mint":"So111…","raw":"…","amount":"…","decimals":9},
 "time":{"ms":…,"precision":"provider_timestamp_ms","receivedMs":…},
 "order":{"slot":…,"ord":"heure:ligne:op","basis":"provider_hour_line_operation"},
 "provenance":{"source":"pumpapi","collection":"live|catchup","providerOpIndex":0,"providerOpsInRow":2},
 "finality":{"status":"provider_reported","method":"provider_archive_policy","independentlyVerified":false},
 "prices":{"priceSol":{"value":"…","kind":"provider_reported_unvalidated"}|null, "...":"…"},
 "usdValue":{"amount":"…","method":"quoteAmount*quotePriceUsd","validated":false}|null}
```

Les prix fournisseur ne sont pas des prix d'exécution. Aucune simulation n'est fournie.

`signature` devient `null` lorsque THP2 supprime le sidecar, normalement deux
heures après la fin de l'heure. `id` ne dépend pas de la signature mais peut
changer si une heure live est remplacée par une archive. Les champs `txIndex`
et `eventIndex` sont retirés. Dans l'historique, `publishSeq` et
`cumulativeQuoteRawAfter` sont `null`.

## WebSocket

`wss://<PHX_HOST>/v1/stream/websocket?api_key=thk_…&vsn=2.0.0` (Phoenix Channels v2,
clients officiels `phoenix` JS ou équivalents).

* `trades:<mint>` : événements `trade` (format opération) du token demandé.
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
