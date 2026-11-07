import type { Context, DataPage, Program } from "@johannc-dev/zyrk";
import type { DataQuery, Json } from "@johannc-dev/zyrk/contracts";
import type { RpcInput } from "./protocol.js";

declare const __host: (text: string) => Promise<string>;
declare const __app: { default: Program };

export function guestBootstrap(outputBytes: number) {
  const stringify = JSON.stringify.bind(JSON),
    parse = JSON.parse.bind(JSON);
  const own = Object.prototype.hasOwnProperty;
  const call = async <T>(value: RpcInput): Promise<T> => {
    const response: {
      ok: boolean;
      error: string;
      message?: string;
      value: T;
    } = parse(await __host(stringify(value)));
    if (!response.ok) {
      // `code` is the stable identifier; `message` may carry guidance.
      const error = new Error(response.message ?? response.error);
      (error as Error & { code: string }).code = response.error;
      throw error;
    }
    return response.value;
  };
  return async (
    mode: string,
    functionName: string,
    argsText: string,
    executionText: string,
  ) => {
    const program = __app.default;
    if (!program || typeof program.functions !== "object")
      throw new Error("Expected defineProgram({ functions })");
    const names = Object.keys(program.functions);
    for (const name of names)
      if (typeof program.functions[name] !== "function")
        throw new Error("Invalid function: " + name);
    if (mode === "validate")
      return stringify({
        functions: names,
        stateVersion: program.stateVersion ?? 0,
        ...(program.migration ? { migration: program.migration } : {}),
        subscriptions: program.subscriptions ?? {},
      });
    let depth = 0;
    const invoke: Context["invoke"] = async (name, args) => {
      if (!own.call(program.functions, name))
        throw new Error("Unknown function: " + name);
      const handler = program.functions[name];
      if (!handler) throw new Error("Unknown function: " + name);
      if (++depth > 32) throw new Error("Invocation depth exceeded");
      try {
        return await handler(ctx, args);
      } finally {
        depth--;
      }
    };
    const ctx: Context = Object.freeze({
      execution: Object.freeze(parse(executionText)),
      data: Object.freeze({
        query: (query: Parameters<Context["data"]["query"]>[0]) =>
          call<Json>({ op: "data", query }),
        pages: async function* (query: DataQuery) {
          if (query.kind === "tokenTotals")
            throw new Error("This query is not paginated");
          let params = { ...query.params };
          for (;;) {
            const page = await call<DataPage>({
              op: "data",
              query: { ...query, params },
            });
            if (!Array.isArray(page.items))
              throw new Error("Invalid data page");
            yield page;
            if (page.nextCursor === null || page.nextCursor === undefined)
              break;
            if (
              typeof page.nextCursor !== "string" ||
              page.nextCursor === params.cursor
            )
              throw new Error("Invalid next cursor");
            if (page.window) {
              if (query.kind === "volumeSearch") {
                if (!("since" in page.window))
                  throw new Error("Invalid data window");
                params = {
                  ...params,
                  since: page.window.since,
                  until: page.window.until,
                };
              } else {
                if (!("sinceMs" in page.window))
                  throw new Error("Invalid data window");
                params = {
                  ...params,
                  since_ms: page.window.sinceMs,
                  until_ms: page.window.untilMs,
                };
              }
            }
            params = { ...params, cursor: page.nextCursor };
          }
        },
      }),
      state: Object.freeze({
        get: (key: string) => call<Json>({ op: "stateGet", key }),
        set: (key: string, value: Json) =>
          call<void>({ op: "stateSet", key, value }),
        delete: (key: string) => call<void>({ op: "stateDelete", key }),
      }),
      jobs: Object.freeze({
        start: (value: Parameters<Context["jobs"]["start"]>[0]) =>
          call<string>({ op: "start", ...value }),
        result: (id: string) => call<Json>({ op: "result", id }),
        continue: (args: Json) => call<string>({ op: "continue", args }),
      }),
      subscriptions: Object.freeze({
        set: (
          name: string,
          subscription: Parameters<Context["subscriptions"]["set"]>[1],
        ) => call<void>({ op: "subscribe", name, subscription }),
        remove: (name: string) => call<void>({ op: "unsubscribe", name }),
      }),
      invoke,
      log: (value: Json) => call<void>({ op: "log", value }),
      emit: (value: Json) => call<void>({ op: "emit", value }),
    });
    const result = stringify(await invoke(functionName, parse(argsText)));
    if (result === undefined) return "null";
    if (result.length > outputBytes) throw new Error("Result size exceeded");
    return result;
  };
}
