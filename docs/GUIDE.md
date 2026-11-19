# Guide d'utilisation : API, WebSocket et fonctions hébergées

Deux façons d'utiliser le service, avec la même clé `thk_…` (créée dans le
dashboard) :

1. **Accès direct** : HTTP + WebSocket, depuis n'importe quel langage, sans rien installer.
2. **SDK `@johannc-dev/zyrk`** (0.2) : fonctions TypeScript exécutées sur nos serveurs, plus un client JS.

Base : `https://<PHX_HOST>` (production : celle affichée dans le dashboard).
Références détaillées : [API.md](API.md) (API de données, formats) et
[FUNCTIONS.md](FUNCTIONS.md) (fonctions hébergées). La doc publique
(`gateway/priv/llms.txt`, servie à `/llms.txt`) ne décrit que les fonctions
hébergées et leur WebSocket ; elle suit le découpage ci-dessous.

**Deux familles de limites, indépendantes.** Les limites de l'**API HTTP**
(§ 1) portent sur les requêtes envoyées à la passerelle. Les limites des
**fonctions hébergées** (§ 2) portent sur le code qui tourne sur le service.
L'une ne dépend pas de l'autre : une exécution, une livraison ou un webhook
n'est pas une requête. Mais une requête qui dépasserait une limite du
compte est refusée par cette limite, avec son propre code (déploiement :
`program_count_limit` ; `POST compute` : `compute_limit` ; stockage :
`quota_exceeded`) : ce n'est pas un `rate_limited`.

---

## 1. Accès direct

### Authentification et erreurs

`Authorization: Bearer thk_…` (ou en-tête `x-api-key`). Sur le WebSocket : paramètre
`api_key`. Un nouveau compte doit être approuvé par un admin avant que ses
clés marchent. Erreurs : JSON `{"error": "code"}` ou
`{"error": {kind, code, message}}` ; tester le code, pas le message.

- `401 invalid_key` (clé inconnue, révoquée, mal formée, ou compte pas encore
  approuvé), `401 key_suspended` ;
- `429 rate_limited` avec `Retry-After` (secondes) : au-delà de la limite de
  débit ;
- `503 auth_unavailable` avec `Retry-After: 15` ;
- `403 functions_disabled` sur `/v1/functions/*` pour un compte sans les
  fonctions hébergées.

### Limites de l'API HTTP

Valeurs par défaut, ajustables par un admin pour un compte :

- **une seule limite de débit : 30 requêtes par seconde par compte**, toutes
  ses clés ensemble (une clé révoquée ou régénérée ne donne pas de marge
  neuve), rafale d'une seconde permise ; au-delà `429 rate_limited` ;
- **chaque requête compte 1**, quelle que soit sa taille (export, transfert
  de stockage, attente longue compris) ;
- **aucun quota journalier** (plus de `429 daily_quota`, plus de budget
  d'export journalier) ;
- des limites **par requête** restent : taille, durée et travail d'une
  requête (par exemple `query_work_limit`, export d'une heure ≤ 64 Mio, un
  export à la fois par compte : `export_busy`), détaillées dans
  [FUNCTIONS.md](FUNCTIONS.md#limites-de-lapi-http) ;
- WebSocket : 2 connexions par clé, 50 abonnements par connexion.

L'usage et les limites se consultent dans le dashboard ; l'usage des
fonctions aussi par `GET /v1/functions/measurements`.

### HTTP

| Route | Rôle |
| --- | --- |
| `GET /v1/tokens/{mint}/operations?since_ms&until_ms&limit&cursor&allow_partial&order` | trades d'un token |
| `GET /v1/wallets/{wallet}/buys?…` (mêmes paramètres) | achats d'un wallet |
| `GET /v1/tokens/{mint}/totals?quote` | cumul de volume depuis la création |
| `GET /v1/tokens/{mint}/info` | métadonnées et création, sans volumes |
| `GET /v1/volume/search?since&until&min&max&quote&limit&cursor&allow_partial` | tokens classés par volume |

Pagination : passer `nextCursor` dans `cursor` jusqu'à `null`. `limit` ≤ 1000.
L'historique lit les heures scellées puis les heures ouvertes (un trade est
lisible environ une seconde après sa réception, voir [API.md](API.md)) ; le
temps réel passe par le WebSocket. Les créations de tokens ne sont pas des
opérations : l'API de données ne les rend pas (voir § 2, « Comment
faire… »).

```sh
curl -H "Authorization: Bearer $KEY" \
  "https://<PHX_HOST>/v1/tokens/<MINT>/operations?limit=100"
```

### WebSocket

```
wss://<PHX_HOST>/v1/stream/websocket?api_key=thk_…&vsn=2.0.0
```

Protocole Phoenix Channels v2 : chaque message est un tableau JSON
`[join_ref, ref, topic, event, payload]`.

| Canal (topic) | Envoyer | Recevoir |
| --- | --- | --- |
| `trades:<mint>` | — | `trade` (une opération, format [API.md](API.md#opération)) |
| `signals` | `subscribe {"scope":"token","mint":"…","threshold":"100"}` ou `{"scope":"global","threshold":"500"}` ; `unsubscribe {"id":"…"}` | réponse `{id, state}` (`fired`, `waiting`, `pending_incomplete`), puis `signal {subscription, mint, thresholdRaw, cumulativeRaw, basis}` |
| `signals` prix | `subscribe {"metric":"price_variation","scope":"global","mode":"both","factor":11,"durationMs":15000}` | `status` de préparation puis `signal` avec les points témoins ; [contrat détaillé](PRICE_SIGNALS_LIVE.md) |
| `functions` | — (option de join `{"after_seq": N}`) | `execution`, `gap {resumeAfter, headSeq}`, `status` (voir § 2) |
| tous | — | `status` (`{upstream: available\|unavailable}`) |

Exemple brut (n'importe quel client WebSocket) :

```text
→ ["1","1","trades:<MINT>","phx_join",{}]
← ["1","1","trades:<MINT>","phx_reply",{"status":"ok","response":{}}]
← [null,null,"trades:<MINT>","trade",{…}]

→ ["2","2","signals","phx_join",{}]
→ ["2","3","signals","subscribe",{"scope":"global","threshold":"500"}]
← ["2","3","signals","phx_reply",{"status":"ok","response":{"id":"…","state":"waiting"}}]
← [null,null,"signals","signal",{…}]

→ [null,"4","phoenix","heartbeat",{}]          toutes les 30 s
```

Python (`pip install websockets`) :

```python
import asyncio, json, websockets

async def main():
    url = "wss://<PHX_HOST>/v1/stream/websocket?api_key=thk_...&vsn=2.0.0"
    async with websockets.connect(url) as ws:
        await ws.send(json.dumps(["1", "1", "trades:<MINT>", "phx_join", {}]))

        async def heartbeat():
            n = 100
            while True:
                await asyncio.sleep(30)
                n += 1
                await ws.send(json.dumps([None, str(n), "phoenix", "heartbeat", {}]))

        asyncio.create_task(heartbeat())
        async for raw in ws:
            _, _, topic, event, payload = json.loads(raw)
            if event == "trade":
                print(payload["side"], payload["token"]["amount"], payload["quote"]["amount"])

asyncio.run(main())
```

JavaScript (`npm i phoenix`, heartbeat automatique) :

```ts
import { Socket } from "phoenix";
const socket = new Socket("wss://<PHX_HOST>/v1/stream", { params: { api_key: "thk_…" } });
socket.connect();
const ch = socket.channel("trades:<MINT>");
ch.on("trade", (op) => console.log(op));
ch.join();
```

**Règles obligatoires côté client**

* **Heartbeat** : au moins toutes les 30 s. Sans message reçu pendant 90 s, le serveur ferme.
* **Reconnexion** : backoff exponentiel (1 s, 2 s, 4 s … 30 s, avec gigue), puis
  **recréer chaque abonnement**. Pas de replay pour `trades` et `signals` :
  récupérer le manquant via `GET /v1/tokens/{mint}/operations`. Le canal
  `functions` reprend sans perte avec `after_seq`.
* Signaux globaux : uniquement les franchissements futurs, et seulement pour les
  tokens créés pendant que le service tourne sans interruption.

**Non disponible** : flux de tout le marché, flux live par wallet (en dehors
d'un abonnement `trade` d'une fonction), informations du compte (limites,
usage) via l'API de données.

---

## 2. Fonctions hébergées (SDK)

Un programme TypeScript tourne sur nos serveurs, dans un sandbox V8 (pas
d'API Node, ni fichiers, ni réseau, ni timers). Il lit l'historique via
`ctx` et réagit à des déclencheurs. Le compte doit avoir l'accès « fonctions
hébergées ». Référence complète : [FUNCTIONS.md](FUNCTIONS.md).

### Installation

```sh
npm i @johannc-dev/zyrk@0.2     # projet "type": "module", Node 24+
```

### Programme

```ts
import { defineProgram } from "@johannc-dev/zyrk";

export default defineProgram({
  stateVersion: 0,
  subscriptions: {
    bigVolume: {
      function: "onEvents",
      trigger: { kind: "volume", thresholdRaw: "100000000000",
                 quote: "So11111111111111111111111111111111111111112" },
      recovery: "replay",       // "latest" : sauter au présent après une coupure
      maxReplayEvents: 1000,    // défaut et maximum 1000
    },
  },
  functions: {
    async onEvents(ctx, args) {
      // args.events : [{ kind: "volume", operation }, { kind: "gap" }, …]
      await ctx.emit({ received: args });
    },
    async hello(ctx, args) {
      await ctx.emit({ message: "Hello", args });
      return { ok: true };
    },
  },
});
```

Déclencheurs :

* `{kind: "trade", mint?, wallet?}` : chaque trade correspondant ;
* `{kind: "volume", thresholdRaw, mint?, quote?, windowMs?}` : franchissement d'un seuil de volume ;
* `{kind: "priceVariation", mode, factor, durationMs, mint?}` : variation de prix ;
* `{kind: "poolEvent", mint?, events?}` : migration, création de pool, liquidité, création ;
* `{kind: "interval", everyMs}` : périodique, de 1 s à 24 h.

Sans `mint`, un déclencheur vaut pour tous les tokens.

### API `ctx`

| Méthode | Rôle |
| --- | --- |
| `ctx.data.walletTrades(wallet, q)` / `tokenTrades(mint, q)` | trades en colonnes, une heure par lot ; `q = {sinceMs, untilMs, side?, allowPartial?, withSignatures?, withMarket?, withEvents?, withOrder?, withTx?}` (31 jours au plus) |
| `ctx.data.tokenTradesMany({ tokens \| tokenWindows, sinceMs, untilMs, … })` | les trades de plusieurs tokens heure par heure : pour chaque heure, le lot de chaque token (celui de `tokenTrades`), avec `token` et `tokenIndex` ; beaucoup plus rapide à froid qu'une boucle de `tokenTrades` (voir FUNCTIONS.md) |
| `ctx.data.tokenTotals(mint, {quote?})` | volume depuis la création (SOL par défaut, `"auto"` ou un mint) |
| `ctx.data.tokenInfo(mint)` | métadonnées et création, sans volumes |
| `ctx.data.volumeSearch(params)` | tokens classés par volume (SOL par défaut ou un mint, jamais `"auto"`) |
| `ctx.compute(plan)` | agrégat sur tous les tokens d'une fenêtre, calculé par le service |
| `ctx.state.get/set/delete(key)` | état JSON persistant du programme |
| `ctx.storage.short/long/durable` | fichiers du compte (1 Gio 24 h, 500 Mio 7 j, 50 Mio sans expiration) |
| `ctx.jobs.start/wait/result/continue` | exécutions en parallèle |
| `ctx.subscriptions.set(name, sub)` / `remove(name)` / `replay(…)` | abonnements à chaud, replays |
| `ctx.invoke(fn, args)` | appel d'une autre fonction dans la même exécution |
| `ctx.emit(value)` | événement `emitted` sur le canal WebSocket `functions` |
| `ctx.webhook.send(payload)` | message vers votre webhook |
| `ctx.log(value)` | journal de l'exécution |

`ctx.data.query` et `ctx.data.pages` (SDK 0.1) n'existent plus : un bundle
0.1 est refusé au déploiement (`sdk_version_unsupported`). Bundle ≤ 1 Mio.
Exemples complets : [`funrun/sdk/examples/`](../funrun/sdk/examples/).

### Comment faire…

- **Tokens créés par un wallet** : `walletTrades(wallet, {sinceMs, untilMs,
  withEvents: true})` **sans `side`** ; chaque création est une ligne
  `side === Side.event` avec `market.event === MarketEvent.create` et
  `market.signer` = le wallet. Pas `creation.creator` (destinataire des
  frais créateur, pas toujours le signataire).
- **Volume d'un token hors SOL** : `tokenTotals(mint, {quote: "auto"})` ou
  `{quote: <mint>}` ; sans `quote`, seul SOL compte.
- **Tokens cotés dans une devise** : `volumeSearch({since, until, quote: <mint>})`.
- Autres recettes (trades d'un wallet, premiers acheteurs…) :
  [FUNCTIONS.md, « Comment faire… »](FUNCTIONS.md#comment-faire).

### Limites des fonctions

Par exécution : 10 s de CPU, 60 s de durée (attente des lectures
d'historique non comprise, 15 min au plus en tout), 256 Mio de mémoire,
256 Mio et 30 s de lectures, 64 Kio de sortie. Par compte : 8 exécutions en
même temps, 1 000 en file, 2 Gio de mémoire, pas de plafond journalier de `ctx.compute`,
32 programmes. Tableau complet : [FUNCTIONS.md](FUNCTIONS.md#limites-des-fonctions-hébergées).
Ces limites ne changent pas avec la limite de débit de l'API HTTP.

### CLI

```sh
export TH_API_URL=https://<PHX_HOST>
export TH_API_KEY=thk_…
npx zyrk build prog.ts                       # types + bundle .functions/program.js
npx zyrk deploy monprog prog.ts [--force]
npx zyrk run monprog hello '{"name":"x"}'    # lance et attend le résultat
npx zyrk start monprog hello '{}'            # lance, renvoie l'id
npx zyrk result|ack|cancel <executionId>
npx zyrk inspect|pause|resume|delete monprog
npx zyrk export … && npx zyrk dev …          # tester en local sur l'historique exporté
```

### HTTP des fonctions (sans SDK)

Base `/v1/functions/`, même authentification, même limite de débit (chaque
requête compte 1) :

| Requête | Rôle |
| --- | --- |
| `PUT programs/{prog}` `{code, force}` | déployer (code = bundle produit par `zyrk build`) |
| `POST programs/{prog}/invoke` `{function, args, onComplete?, requestId}` | lancer → `{id}` |
| `GET executions/{id}` | statut : `queued`, `running`, `continued`, `succeeded`, `failed`, `cancelled`, `expired`, `acknowledged` ; avec `?waitMs=N` (≤ 10 000), répond dès que l'exécution se termine ou continue (voir FUNCTIONS.md, « Attente longue ») |
| `POST executions/wait` `{ids, waitMs}` | jusqu'à 100 exécutions d'un coup, répond dès que l'une se termine |
| `POST executions/{id}/ack` | acquitter un résultat |
| `POST executions/{id}/cancel` | annuler |

`requestId` rend l'appel idempotent (même id = même exécution). Liste
complète des routes (replays, stockage, webhook, export) : `/llms.txt`,
section « HTTP routes ».

### Suivre ses exécutions en direct

Canal WebSocket `functions`, avec reprise sans perte (contrairement à `trades`) :

```ts
import { subscribeFunctions } from "@johannc-dev/zyrk/stream";

const sub = subscribeFunctions({
  url: "https://<PHX_HOST>",
  apiKey: "thk_…",
  afterSeq: lastSeq,                         // reprendre après le dernier événement vu
  onEvent: (e) => console.log(e.kind, e.executionId, e.data),
  onGap: ({ resumeAfter, headSeq }) => {},   // événements expirés : relire via GET executions/{id}
});
// sub.cursor : dernier seq reçu, à mémoriser
```

Sans SDK : `phx_join` sur `functions` avec `{"after_seq": N}`, événements `execution`
(`{seq, executionId, program, function, kind, data, …}`, `kind` = statut ou `emitted`) et `gap`.
