# Quick start

A TypeScript program (SDK **0.2**) runs on the server in a V8 sandbox: no
Node APIs, no filesystem, no network (`fetch` does not exist), no timers. It
reads history through `ctx` and reacts to triggers. Programs built with SDK
0.1 are refused at deploy (`sdk_version_unsupported`): rebuild them.

```sh
npm i @johannc-dev/zyrk@0.2    # "type": "module", Node 24+
export TH_API_URL=https://zss.nathanc.dev TH_API_KEY=thk_…
npx zyrk build prog.ts && npx zyrk deploy myprog prog.ts
npx zyrk run myprog solBought '{"wallet":"<address>","sinceMs":0,"untilMs":3600000}'
```

```ts
import { defineProgram, SOL_MINT, addressIndex, Side } from "@johannc-dev/zyrk";
const MINT = "<mint>"; // a token address (deploy refuses an invalid one)
export default defineProgram({
  stateVersion: 0,
  subscriptions: {
    big: { function: "onEvents", recovery: "replay", maxReplayEvents: 1000,
           trigger: { kind: "volume", thresholdRaw: "100000000000", quote: SOL_MINT } },
    trades: { function: "onEvents", recovery: "latest", trigger: { kind: "trade", mint: MINT } },
  },
  functions: {
    async onEvents(ctx, args) { await ctx.emit(args); },
    async solBought(ctx, args) {
      const { wallet, sinceMs, untilMs } = args as { wallet: string; sinceMs: number; untilMs: number };
      let total = 0;
      for await (const b of ctx.data.walletTrades(wallet, { sinceMs, untilMs, side: "buy" })) {
        const sol = addressIndex(b, SOL_MINT);            // per-batch dictionary index
        if (sol < 0) continue;
        for (let i = 0; i < b.length; i++)
          if (b.quoteMint[i] === sol && b.side[i] === Side.buy) total += b.quoteAmount[i]!;
      }
      return { total };
    },
  },
});
```

`big` watches every token (no `mint`); `trades` follows one token.

CLI: `zyrk build | deploy [--force] | delete | run | start | wait | result |
execution | ack | cancel | programs | inspect | executions | pause | resume |
export | dev | measurements | webhook …` (`zyrk <command> --help`). Client in
code: `FunctionsClient` (Promise) or `ZyrkClient` (Effect) from
`@johannc-dev/zyrk/client`, with the same operations (`deploy`, `start`,
`run`, `wait`, `waitAll`, `result`, `replay`, `replayEmits`, storage, webhook…).
