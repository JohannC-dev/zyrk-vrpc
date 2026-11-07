# @johannc-dev/zyrk

SDK et CLI pour les fonctions hébergées Zyrk. Node.js 24 minimum.
Ce package contient les contrats publics, le client HTTP, le client WebSocket
et le compilateur de programmes. Le moteur, le stockage, les workers et le
sandbox restent sur le serveur.

Installation (projet `"type": "module"`) :

```sh
npm i @johannc-dev/zyrk
```

Créer `hello.ts` :

```ts
import { defineProgram } from "@johannc-dev/zyrk";

export default defineProgram({
  functions: {
    async hello(ctx, args) {
      await ctx.emit({ message: "Hello", args });
      return { ok: true };
    },
  },
});
```

```sh
npx zyrk build hello.ts
```

Le CLI vérifie les types et écrit le bundle dans `.functions/program.js`.
Il n'exécute pas le programme. Le serveur valide son initialisation dans le
sandbox au déploiement et refuse un programme invalide avant de l'activer.

Pour déployer, créer une clé API dans le dashboard. Le compte doit avoir accès
aux fonctions hébergées. Configurer l'URL de la gateway et la clé :

```sh
export TH_API_URL=https://your-gateway.example.com
export TH_API_KEY=your-api-key
npx zyrk deploy hello hello.ts
npx zyrk run hello hello '{"name":"world"}'
```

La clé est envoyée à la gateway, qui retrouve le compte et vérifie ses droits.
Elle n'est pas incluse dans le bundle. Les fonctions hébergées n'ont pas accès
aux API Node.js, au système de fichiers ou au réseau directement.

## Client

`@johannc-dev/zyrk/client` expose deux API équivalentes :

- `FunctionsClient` (Promise) : `deploy`, `start`, `execution`, `wait`, `run`,
  `acknowledge`, `cancel`, `pause`, `inspect`. Les promesses sont rejetées avec
  des erreurs typées (classes `Error` avec un `_tag`). Chaque méthode accepte
  un `AbortSignal` : dans l'objet d'options pour `deploy`, `wait` et `run`
  (`{ signal }`), en dernier argument pour les autres. La promesse est alors
  rejetée avec la raison de l'abandon.
- `ZyrkClient` (service [Effect](https://effect.website) 4) : mêmes méthodes,
  qui renvoient des `Effect` avec l'union d'erreurs exacte dans le type.
  `ZyrkClient.layer({ url, apiKey })` ou `ZyrkClient.layerConfig` (lit
  `TH_API_URL` / `TH_API_KEY`).

```ts
import { Effect } from "effect";
import { ZyrkClient } from "@johannc-dev/zyrk/client";

const program = Effect.gen(function* () {
  const client = yield* ZyrkClient;
  return yield* client.run("hello", { function: "hello", args: null });
}).pipe(
  Effect.catchTag("ApiError", (e) => Effect.succeed(`HTTP ${e.status} ${e.code}`)),
  Effect.provide(ZyrkClient.layerConfig),
);
```

Erreurs (`@johannc-dev/zyrk/errors`) :

| `_tag`            | Quand                                                       |
| ----------------- | ----------------------------------------------------------- |
| `ConfigError`     | `TH_API_URL` / `TH_API_KEY` manquants                       |
| `NetworkError`    | gateway injoignable                                         |
| `ApiError`        | statut non 2xx : `status`, `code` (ex. `program_not_found`), `failure` éventuel |
| `DecodeError`     | réponse ou événement hors contrat                           |
| `ExecutionFailed` | l'exécution a échoué (`failure.kind` / `failure.code`)      |
| `ExecutionEnded`  | annulée, expirée ou acquittée sans résultat                 |
| `BuildError`      | `typecheck`, `bundle`, `size` ou `write`                    |

Le CLI affiche une ligne par erreur, par ex.
`error[ApiError 404 program_not_found]: program_not_found`, et sort avec le code 1.

## Flux d'événements

`@johannc-dev/zyrk/stream` expose `executionEvents({ url, apiKey, afterSeq })`,
un `Stream` Effect de messages `{ _tag: "Execution", event }` ou
`{ _tag: "Gap", gap }`, et `subscribeFunctions` (callbacks `onEvent`, `onGap`,
`onError`).

Le programme hébergé (`@johannc-dev/zyrk`) reste en Promise et n'embarque pas
Effect dans le bundle.

## Publication (mainteneur)

```sh
cd functions-runtime
npm ci --ignore-scripts
npm version patch --workspace sdk    # ou minor / major
npm publish --workspace sdk          # prepack reconstruit dist/
```

`publishConfig.access` vaut `public`. Le runtime serveur (`functions-runtime/package.json`)
reste `private` et refuse `npm pack`.
