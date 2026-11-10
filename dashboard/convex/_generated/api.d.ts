/* eslint-disable */
/**
 * Generated `api` utility.
 *
 * THIS CODE IS AUTOMATICALLY GENERATED.
 *
 * To regenerate, run `npx convex dev`.
 * @module
 */

import type * as admin from "../admin.js";
import type * as auth from "../auth.js";
import type * as crons from "../crons.js";
import type * as funrun from "../funrun.js";
import type * as funrunFetch from "../funrunFetch.js";
import type * as gateway from "../gateway.js";
import type * as gatewayAuth from "../gatewayAuth.js";
import type * as http from "../http.js";
import type * as keycrypto from "../keycrypto.js";
import type * as keyformat from "../keyformat.js";
import type * as keys from "../keys.js";
import type * as lib from "../lib.js";
import type * as me from "../me.js";
import type * as usage from "../usage.js";
import type * as usageProtocol from "../usageProtocol.js";
import type * as users from "../users.js";

import type {
  ApiFromModules,
  FilterApi,
  FunctionReference,
} from "convex/server";

declare const fullApi: ApiFromModules<{
  admin: typeof admin;
  auth: typeof auth;
  crons: typeof crons;
  funrun: typeof funrun;
  funrunFetch: typeof funrunFetch;
  gateway: typeof gateway;
  gatewayAuth: typeof gatewayAuth;
  http: typeof http;
  keycrypto: typeof keycrypto;
  keyformat: typeof keyformat;
  keys: typeof keys;
  lib: typeof lib;
  me: typeof me;
  usage: typeof usage;
  usageProtocol: typeof usageProtocol;
  users: typeof users;
}>;

/**
 * A utility for referencing Convex functions in your app's public API.
 *
 * Usage:
 * ```js
 * const myFunctionReference = api.myModule.myFunction;
 * ```
 */
export declare const api: FilterApi<
  typeof fullApi,
  FunctionReference<any, "public">
>;

/**
 * A utility for referencing Convex functions in your app's internal API.
 *
 * Usage:
 * ```js
 * const myFunctionReference = internal.myModule.myFunction;
 * ```
 */
export declare const internal: FilterApi<
  typeof fullApi,
  FunctionReference<any, "internal">
>;

export declare const components: {
  auth: import("@convex-dev/auth/_generated/component.js").ComponentApi<"auth">;
  authGoogle: import("@convex-dev/auth/components/google/_generated/component.js").ComponentApi<"authGoogle">;
};
