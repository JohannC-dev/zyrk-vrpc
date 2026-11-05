# @johannc-dev/zyrk

TypeScript SDK and CLI for Zyrk hosted functions. Requires Node.js 24 or later.
Building a program works locally. Deployment and execution require a running
Zyrk gateway and an API key with hosted functions enabled.

## Install

```sh
npm install @johannc-dev/zyrk
```

Set `"type": "module"` in your project's `package.json`. Create `hello.ts`:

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

Build and validate the program in the local QuickJS sandbox:

```sh
npx zyrk build hello.ts
```

The bundle is written to `.functions/program.js`. Dependencies are bundled
locally; the service receives only JavaScript. Hosted functions cannot use
Node.js APIs, native modules, the DOM, timers, or direct network calls.

## Deploy and run

Configure `TH_API_URL` with your gateway URL and `TH_API_KEY` with your API key:

```sh
export TH_API_URL=https://your-gateway.example.com
export TH_API_KEY=your-api-key
npx zyrk deploy hello hello.ts
npx zyrk run hello hello '{"name":"world"}'
npx zyrk --help
```

## Imports

- `@johannc-dev/zyrk`: `defineProgram` and types for function handlers.
- `@johannc-dev/zyrk/client`: `FunctionsClient` for deploying programs and managing executions.
- `@johannc-dev/zyrk/stream`: `subscribeFunctions` for execution events over WebSocket.
