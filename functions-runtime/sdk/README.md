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

Les imports `@johannc-dev/zyrk/client` et `@johannc-dev/zyrk/stream` exposent
respectivement `FunctionsClient` et `subscribeFunctions`.

## Publication (mainteneur)

```sh
cd functions-runtime
npm ci --ignore-scripts
npm version patch --workspace sdk    # ou minor / major
npm publish --workspace sdk          # prepack reconstruit dist/
```

`publishConfig.access` vaut `public`. Le runtime serveur (`functions-runtime/package.json`)
reste `private` et refuse `npm pack`.
