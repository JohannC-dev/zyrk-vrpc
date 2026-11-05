# API publique (Phoenix)

Base : `https://<PHX_HOST>`. Authentification : `Authorization: Bearer thk_…` (ou
`x-api-key`). Erreurs JSON `{"error": code}`. `429` et `503` portent `Retry-After`.

Toutes les opérations exposées sont **finalisées** (rapprochées d'un bloc finalisé).
Chaque réponse de liste contient `coverage` : `complete=false` signifie que des
opérations peuvent manquer dans la fenêtre (trou de collecte, opération en attente
ou rejetée, fenêtre avant la rétention). Sans `allow_partial=true`, une fenêtre
incomplète répond `409 partial_coverage` avec le détail.

## Historique d'un token

`GET /v1/tokens/{mint}/operations?since_ms&until_ms&limit&cursor&allow_partial`

* Ordre canonique stable (`order.ord`) ; `limit` ≤ 1000 (défaut 100).
* `until_ms` par défaut : juste avant la plus ancienne opération en attente.
* Fenêtre ≤ 31 jours. Pages successives via `nextCursor` (absent en fin).

## Achats d'un wallet

`GET /v1/wallets/{wallet}/buys?…` — mêmes paramètres ; chaque opération d'achat où
le wallet est `trader`, sans déduplication par token.

## Recherche de tokens par volume

`GET /v1/volume/search?since&until&min&max&currency&quote&limit&cursor&allow_partial`

* `since`, `until` : secondes Unix **alignées sur la minute**, `[since, until)`, ≤ 31 jours.
* Volume = achats + ventes, chaque opération une fois, tous pools du mint agrégés.
* Devise : quote native, SOL par défaut ; `quote=<mint>` pour une autre ;
  `currency=USD` : valorisation au moment du trade **seulement** si le fournisseur
  donne `quotePriceUsd` (non validé) ; les opérations non valorisées sont comptées.
* `min`, `max` : décimaux dans l'unité choisie. Tri volume décroissant puis mint.
* Champs : `volume`, `buyVolume`, `sellVolume`, `buys`, `sells`.

## Cumul depuis création

`GET /v1/tokens/{mint}/totals?quote` — `cumulativeRaw`, `sinceCreation.complete`.

## Opération

```json
{"id":"…32 hex…","mint":"…","pool":"…","protocol":"pumpfun|pumpswap","trader":"…","signature":"…",
 "side":"buy|sell","token":{"raw":"…","amount":"…","decimals":6},
 "quote":{"mint":"So111…","raw":"…","amount":"…","decimals":9},
 "time":{"ms":…,"precision":"provider_timestamp_ms","receivedMs":…},
 "order":{"slot":…,"txIndex":…,"eventIndex":…,"ord":"…","basis":"canonical_decoder_finalized_block"},
 "provenance":{"source":"pumpapi","collection":"live|catchup","providerOpIndex":0,"providerOpsInRow":2},
 "finality":{"status":"finalized","method":"matched_canonical_operation"},
 "prices":{"priceSol":{"value":"…","kind":"provider_reported_unvalidated"}|null, "...":"…"},
 "usdValue":{"amount":"…","method":"quoteAmount*quotePriceUsd","validated":false}|null}
```

Les prix fournisseur ne sont pas des prix d'exécution. Aucune simulation n'est fournie.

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
* `status` : `{upstream: available|unavailable}`.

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
avec gigue), puis **recréer chaque abonnement**. Aucun replay : les trades et
signaux émis pendant la coupure ne sont pas renvoyés ; récupérer l'historique
manquant via `/v1/tokens/{mint}/operations` si nécessaire. Un signal ciblé déjà
atteint est renvoyé immédiatement au réabonnement (`fired`).
