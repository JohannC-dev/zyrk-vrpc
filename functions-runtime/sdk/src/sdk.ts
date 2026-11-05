import type { DataQuery, Json, Subscription } from "./contracts.js";
export type { DataQuery, Json, Subscription } from "./contracts.js";

export interface DataPage {
  items: Json[];
  nextCursor: string | null;
  coverage: Json;
  window?:
    | { since: number; until: number }
    | { sinceMs: number; untilMs: number };
}

export interface Context {
  readonly execution: { id: string; version: string; attempt: number };
  readonly data: {
    query(query: DataQuery): Promise<Json>;
    pages(
      query: Exclude<DataQuery, { kind: "tokenTotals" }>,
    ): AsyncIterable<DataPage>;
  };
  readonly state: {
    get(key: string): Promise<Json>;
    set(key: string, value: Json): Promise<void>;
    delete(key: string): Promise<void>;
  };
  readonly jobs: {
    start(input: {
      function: string;
      args: Json;
      onComplete?: string;
    }): Promise<string>;
    result(id: string): Promise<Json>;
    continue(args: Json): Promise<string>;
  };
  readonly subscriptions: {
    set(name: string, subscription: Subscription): Promise<void>;
    remove(name: string): Promise<void>;
  };
  invoke(functionName: string, args: Json): Promise<Json>;
  log(value: Json): Promise<void>;
  emit(value: Json): Promise<void>;
}
export type Handler = (ctx: Context, args: Json) => Json | Promise<Json>;
export interface Program {
  functions: Record<string, Handler>;
  stateVersion?: number;
  migration?: string;
  subscriptions?: Record<string, Subscription>;
}
export function defineProgram<T extends Program>(program: T): T {
  return program;
}
