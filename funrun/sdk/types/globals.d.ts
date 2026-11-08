/**
 * The only globals of a hosted program besides the ECMAScript built-ins.
 * `zyrk build` type-checks against them; in an editor, add
 * `/// <reference types="@johannc-dev/zyrk/globals" />` with `"types": []`
 * and `"lib": ["ES2023"]` in the program's tsconfig.
 *
 * Absent on purpose: `fetch` and every network API, timers, Node APIs, DOM.
 */
export {};

declare global {
  /** Each call becomes a `ctx.log` entry of the execution. */
  interface Console {
    log(...values: unknown[]): void;
    info(...values: unknown[]): void;
    warn(...values: unknown[]): void;
    error(...values: unknown[]): void;
    debug(...values: unknown[]): void;
  }
  var console: Console;

  interface TextEncoderEncodeIntoResult {
    read: number;
    written: number;
  }
  interface TextEncoder {
    readonly encoding: "utf-8";
    encode(input?: string): Uint8Array;
    encodeInto(
      input: string,
      destination: Uint8Array,
    ): TextEncoderEncodeIntoResult;
  }
  var TextEncoder: { prototype: TextEncoder; new (): TextEncoder };

  interface TextDecoder {
    readonly encoding: string;
    readonly fatal: boolean;
    readonly ignoreBOM: boolean;
    decode(
      input?: ArrayBufferView | ArrayBuffer,
      options?: { stream?: boolean },
    ): string;
  }
  var TextDecoder: {
    prototype: TextDecoder;
    new (
      label?: string,
      options?: { fatal?: boolean; ignoreBOM?: boolean },
    ): TextDecoder;
  };

  function structuredClone<T>(value: T): T;

  interface Crypto {
    getRandomValues<T extends ArrayBufferView | null>(array: T): T;
  }
  var crypto: Crypto;
}
