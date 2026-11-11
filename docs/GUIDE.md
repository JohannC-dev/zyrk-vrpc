# Guide d'utilisation : API, WebSocket et fonctions hébergées

Deux façons d'utiliser le service, avec la même clé `thk_…` (créée dans le
dashboard) :

1. **Accès direct** : HTTP + WebSocket, depuis n'importe quel langage, sans rien installer.
2. **SDK `@johannc-dev/zyrk`** : fonctions TypeScript exécutées sur nos serveurs, plus un client JS.

Base : `https://<PHX_HOST>` (production : celle affichée dans le dashboard).
Référence détaillée des formats : [API.md](API.md).

---

## 1. Accès direct

### Authentification

`Authorization: Bearer thk_…` (ou en-tête `x-api-key`). Sur le WebSocket : paramètre
`api_key`. Erreurs : JSON `{"error": "code"}` ; `429`/`503` portent `Retry-After`.

Limites (défaut, ajustables par un admin) : 60 requêtes/min par clé ;
10 000 requêtes/jour **par compte**, toutes ses clés ensemble (une clé
révoquée ou régénérée garde ce qu'elle a consommé dans la journée UTC) ;
2 connexions WebSocket, 50 abonnements par connexion.

### HTTP

| Route | Rôle |
| --- | --- |
| `GET /v1/tokens/{mint}/operations?since_ms&until_ms&limit&cursor&allow_partial` | trades d'un token |
| `GET /v1/wallets/{wallet}/buys?…` (mêmes paramètres) | achats d'un wallet |
| `GET /v1/tokens/{mint}/totals?quote` | cumul de volume depuis la création |
| `GET /v1/volume/search?since&until&min&max&quote&limit&cursor` | tokens classés par volume |

Pagination : passer `nextCursor` dans `cursor` jusqu'à `null`. `limit` ≤ 1000.
L'historique couvre les heures **scellées** (environ 1 h de décalage) ; le temps
réel passe par le WebSocket.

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
| `functions` | — (option de join `{"after_seq": N}`) | `execution`, `gap {resumeAfter, headSeq}` (voir §2) |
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
  récupérer le manquant via `GET /v1/tokens/{mint}/operations`.
* Signaux globaux : uniquement les franchissements futurs, et seulement pour les
  tokens créés pendant que le service tourne sans interruption.

**Non disponible** : flux de tout le marché, flux live par wallet, informations
du compte (limites, usage) via l'API. L'usage et les limites se consultent dans le dashboard.

---

## 2. Fonctions hébergées (SDK)

Un programme TypeScript tourne sur nos serveurs, dans un sandbox (pas d'accès
Node, fichiers ou réseau). Il lit les données via `ctx` et réagit à des
déclencheurs. Le compte doit avoir l'accès « fonctions hébergées ».

### Installation

```sh
npm i @johannc-dev/zyrk     # projet "type": "module", Node 24+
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
      recovery: "replay",       // "latest" : seulement le plus récent après une coupure
      maxReplayEvents: 1000,    // 1 à 10 000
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
* `{kind: "volume", thresholdRaw, mint?, quote?}` : franchissement d'un seuil de volume ;
* `{kind: "interval", everyMs}` : périodique, de 1 s à 24 h.

### API `ctx`

| Méthode | Rôle |
| --- | --- |
| `ctx.data.query(q)` | lecture : `q.kind` = `tokenOperations`, `walletOperations`, `walletBuys`, `tokenTotals`, `volumeSearch`, avec les `params` de l'API HTTP |
| `ctx.data.pages(q)` | itère toutes les pages (`for await`) |
| `ctx.state.get/set/delete(key)` | état JSON persistant du programme |
| `ctx.jobs.start({function, args, onComplete?})` | exécution enfant, renvoie son id |
| `ctx.jobs.result(id)` | résultat d'une exécution |
| `ctx.jobs.continue(args)` | termine et relance avec ces arguments (longues paginations) |
| `ctx.subscriptions.set(name, sub)` / `remove(name)` | gérer les abonnements à chaud |
| `ctx.invoke(fn, args)` | appel synchrone d'une autre fonction du programme |
| `ctx.emit(value)` | publie un événement `emitted` sur le canal WebSocket `functions` |
| `ctx.log(value)` | journal de l'exécution |

Bundle ≤ 1 Mo. Exemples complets : [`funrun/sdk/examples/`](../funrun/sdk/examples/).

### CLI

```sh
export TH_API_URL=https://<PHX_HOST>
export TH_API_KEY=thk_…
npx zyrk build prog.ts                       # types + bundle .functions/program.js
npx zyrk deploy monprog prog.ts [--force]
npx zyrk run monprog hello '{"name":"x"}'    # lance et attend le résultat
npx zyrk start monprog hello '{}'            # lance, renvoie l'id
npx zyrk result|ack|cancel <executionId>
npx zyrk inspect|pause|resume monprog
```

### HTTP des fonctions (sans SDK)

Base `/v1/functions/`, même authentification :

| Requête | Rôle |
| --- | --- |
| `PUT programs/{prog}` `{code, force}` | déployer (code = bundle produit par `zyrk build`) |
| `POST programs/{prog}/invoke` `{function, args, onComplete?, requestId}` | lancer → `{id}` |
| `GET executions/{id}` | statut : `queued`, `running`, `continued`, `succeeded`, `failed`, `cancelled`, `expired`, `acknowledged` ; avec `?waitMs=N` (≤ 10 000), répond dès que l'exécution se termine ou continue (voir FUNCTIONS.md, « Attente longue ») |
| `POST executions/wait` `{ids, waitMs}` | jusqu'à 100 exécutions d'un coup, répond dès que l'une se termine |
| `POST executions/{id}/ack` | acquitter un résultat |
| `POST executions/{id}/cancel` | annuler |

`requestId` rend l'appel idempotent (même id = même exécution).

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
