// Shared wiring: the workflow manager, the trigger registry and the mutation
// builders that run triggers. A write runs the triggers registered in the
// modules its function has loaded, so `mirror.ts` registers them next to the
// only mutation that writes the mirror tables.
import { WorkflowManager } from "@convex-dev/workflow";
import { customCtx, customMutation } from "convex-helpers/server/customFunctions";
import { Triggers } from "convex-helpers/server/triggers";
import { components } from "./_generated/api";
import type { DataModel } from "./_generated/dataModel";
import { internalMutation as rawInternalMutation, mutation as rawMutation } from "./_generated/server";

export const workflow = new WorkflowManager(components.workflow, {
  workpoolOptions: {
    retryActionsByDefault: true,
    defaultRetryBehavior: { maxAttempts: 10, initialBackoffMs: 1000, base: 2 },
  },
});

export const triggers = new Triggers<DataModel>();
export const mutation = customMutation(rawMutation, customCtx(triggers.wrapDB));
export const internalMutation = customMutation(rawInternalMutation, customCtx(triggers.wrapDB));

export const HOUR = 60 * 60 * 1000;
export const DAY = 24 * HOUR;
