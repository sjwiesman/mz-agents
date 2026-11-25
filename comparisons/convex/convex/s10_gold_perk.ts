/**
 * S10. Expedited shipping for as long as the customer is gold.
 *
 * One workflow per customer, recorded in `perk_trackers`. A trigger on the
 * mirror of `customers` sends it each new tier. The workflow reconciles
 * "granted" with "gold", one grant or revoke per change of standing, until the
 * membership year ends. A workflow's journal is replayed on every step and is
 * capped at 8 MiB, and there is no continue-as-new, so after MAX_CHANGES the
 * workflow hands over to a fresh one.
 */
import type { Trigger } from "convex-helpers/server/triggers";
import { v } from "convex/values";
import { internal } from "./_generated/api";
import type { DataModel } from "./_generated/dataModel";
import { type MutationCtx, internalQuery } from "./_generated/server";
import { DAY, internalMutation, mutation, triggers, workflow } from "./functions";

const MEMBERSHIP_MS = 365 * DAY;
const MAX_CHANGES = 500;
const self = internal.s10_gold_perk;

async function tracker(ctx: MutationCtx, customer_id: string) {
  return await ctx.db.query("perk_trackers").withIndex("customer", (q) => q.eq("customer_id", customer_id)).unique();
}

const onTier: Trigger<MutationCtx, DataModel, "customers"> = async (ctx, change) => {
  if (!change.newDoc || change.newDoc.tier === change.oldDoc?.tier) return;
  const t = await tracker(ctx, change.newDoc.customer_id);
  if (t) await workflow.sendEvent(ctx, { workflowId: t.workflowId, name: "tier", value: change.newDoc.tier });
};
triggers.register("customers", onTier);

export const start = mutation({
  args: { customer_id: v.string() },
  handler: async (ctx, { customer_id }) => {
    if (await tracker(ctx, customer_id)) return;
    const workflowId = await workflow.start(ctx, self.track, { customer_id, granted: false }, { startAsync: true });
    await ctx.db.insert("perk_trackers", { customer_id, workflowId });
    await ctx.scheduler.runAfter(MEMBERSHIP_MS, self.expire, { customer_id });
  },
});

export const expire = internalMutation({
  args: { customer_id: v.string() },
  handler: async (ctx, { customer_id }) => {
    const t = (await tracker(ctx, customer_id))!;
    await ctx.db.delete(t._id);
    await workflow.sendEvent(ctx, { workflowId: t.workflowId, name: "tier", value: null });
  },
});

export const handOver = internalMutation({
  args: { customer_id: v.string(), granted: v.boolean() },
  handler: async (ctx, args) => {
    const t = await tracker(ctx, args.customer_id);
    if (t) await ctx.db.patch(t._id, { workflowId: await workflow.start(ctx, self.track, args, { startAsync: true }) });
  },
});

export const tier = internalQuery({
  args: { customer_id: v.string() },
  handler: async (ctx, { customer_id }) =>
    (await ctx.db.query("customers").withIndex("key", (q) => q.eq("customer_id", customer_id)).unique())?.tier ?? null,
});

export const track = workflow
  .define({ args: { customer_id: v.string(), granted: v.boolean() }, returns: v.boolean() })
  .handler(async (step, { customer_id, granted }): Promise<boolean> => {
    let tier: string | null = await step.runQuery(self.tier, { customer_id });
    for (let n = 0; n < MAX_CHANGES; n++) {
      if ((tier === "gold") !== granted) {
        const key = `${step.workflowId}-${n}`;
        await step.runAction(granted ? internal.steps.revoke : internal.steps.grant, { subject: customer_id, key });
        granted = !granted;
      }
      tier = await step.awaitEvent({ name: "tier", validator: v.union(v.string(), v.null()) });
      if (tier === null) return granted; // The membership year is over.
    }
    await step.runMutation(self.handOver, { customer_id, granted });
    return granted;
  });
