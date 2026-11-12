# @johannc-dev/zyrk 0.2

SDK et CLI des fonctions hébergées Zyrk (V8). Node.js 24
minimum. Ce package contient les types du programme, quelques aides de
lecture, le compilateur `zyrk build`, le client HTTP et le flux d'événements.
Le moteur, le stockage et le sandbox restent sur le serveur.

On fournit de l'outillage (lecture rapide de l'historique en colonnes, travaux
parallèles, abonnements), jamais une stratégie : aucune aide de ce package ne
filtre, ne note ni ne décide à votre place.

```sh
npm i @johannc-dev/zyrk
```

```ts
import { defineProgram, tradeId, Side } from "@johannc-dev/zyrk";

export default defineProgram({
  functions: {
    async countBuys(ctx, args) {
      const { wallet, sinceMs, untilMs } = args as {
        wallet: string;
        sinceMs: number;
        untilMs: number;
      };
      let buys = 0,
        last: string | null = null;
      for await (const batch of ctx.data.walletTrades(wallet, {
        sinceMs,
        untilMs,
      })) {
        for (let i = 0; i < batch.length; i++)
          if (batch.side[i] === Side.buy) {
            buys++;
            last = tradeId(batch, i);
          }
      }
      return { buys, last };
    },
  },
});
```

```sh
npx zyrk build program.ts        # vérifie et écrit .functions/program.js
export TH_API_URL=https://your-gateway.example.com TH_API_KEY=thk_...
npx zyrk deploy wallet program.ts
npx zyrk run wallet countBuys '{"wallet":"…","sinceMs":0,"untilMs":3600000}'
```

`zyrk build` refuse les modules Node (`fs`, `net`, `node:*`…), `fetch` et les
autres API réseau dans votre code, et l'ancienne API 0.1 (`ctx.data.query`,
`ctx.data.pages`) avec un guide de migration.

Supprimer un programme : `npx zyrk delete wallet` (demande confirmation ;
`--yes` dans un script) ou `client.delete("wallet")`. Partent ses versions,
son état, ses abonnements, ses exécutions (celles en cours sont annulées) et
ses replays ; `ctx.storage` reste (il appartient au compte). La place est
libérée tout de suite et le même nom redéployé repart de zéro. Un programme
absent répond `404 program_not_found`.

Modules :

| Import                        | Contenu                                               |
| ----------------------------- | ----------------------------------------------------- |
| `@johannc-dev/zyrk`           | types du programme, `defineProgram`, aides de lecture |
| `@johannc-dev/zyrk/limits`    | limites du runtime (importable dans un programme)     |
| `@johannc-dev/zyrk/globals`   | types des seuls globaux du sandbox (pour l'éditeur)   |
| `@johannc-dev/zyrk/client`    | `FunctionsClient` (Promise) et `ZyrkClient` (Effect)  |
| `@johannc-dev/zyrk/stream`    | flux WebSocket des exécutions                         |
| `@johannc-dev/zyrk/build`     | `buildProgram`, `writeBundle`                         |
| `@johannc-dev/zyrk/contracts` | schémas des réponses HTTP                             |
| `@johannc-dev/zyrk/errors`    | erreurs du client, du CLI et du build                 |

Chaque fonction et type est documenté dans l'éditeur (autocomplétion).

## Replays

`client.replay(program, request)` sends past events to a function in the
live delivery format. Results are not stored: read them while the replay
runs with `client.replayEmits(id, afterSeq)` (its `ctx.emit` values, then
each delivery's record; reading frees what was read; the replay pauses when
16 MiB wait and fails after 2 minutes unread). A replay runs 30 minutes at
most. Its `ctx.storage` is its own space, deleted at the end unless
`keepStorage: { to: "long" | "durable" }` copies it. Locally,
`runner.replay({ ..., onFeed })` does the same.
