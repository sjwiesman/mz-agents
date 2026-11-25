/* eslint-disable */
  /**
   * Generated `api` utility.
   *
   * THIS CODE IS AUTOMATICALLY GENERATED.
   *
   * To regenerate, run `npx convex dev`.
   * @module
   */
  
import type { ApiFromModules, FilterApi, FunctionReference } from "convex/server";
import { anyApi, componentsGeneric } from "convex/server";
import type * as functions from "../functions.js";
import type * as mirror from "../mirror.js";
import type * as s10_gold_perk from "../s10_gold_perk.js";
import type * as s2c_chargeback from "../s2c_chargeback.js";
import type * as s3c_delivery from "../s3c_delivery.js";
import type * as s9_recall_hold from "../s9_recall_hold.js";
import type * as services from "../services.js";
import type * as steps from "../steps.js";

const fullApi: ApiFromModules<{
  "functions": typeof functions,
"mirror": typeof mirror,
"s10_gold_perk": typeof s10_gold_perk,
"s2c_chargeback": typeof s2c_chargeback,
"s3c_delivery": typeof s3c_delivery,
"s9_recall_hold": typeof s9_recall_hold,
"services": typeof services,
"steps": typeof steps,
}> = anyApi as any;

/**
 * A utility for referencing Convex functions in your app's public API.
 *
 * Usage:
 * ```js
 * const myFunctionReference = api.myModule.myFunction;
 * ```
 */
export const api: FilterApi<typeof fullApi, FunctionReference<any, "public">> = anyApi as any;

/**
 * A utility for referencing Convex functions in your app's internal API.
 *
 * Usage:
 * ```js
 * const myFunctionReference = internal.myModule.myFunction;
 * ```
 */
export const internal: FilterApi<typeof fullApi, FunctionReference<any, "internal">> = anyApi as any;

export const components = componentsGeneric() as unknown as {
  workflow: import("@convex-dev/workflow/_generated/component.js").ComponentApi<"workflow">;
};
