/**
 * S3 with change data capture: a trigger on the mirror of `shipments`.
 *
 * `register` reads the shipment and, if it is not delivered, records the wait
 * and schedules its deadline, in one transaction. The trigger runs in the
 * transaction that writes the mirror row. Transactions are serializable, so a
 * delivery commits either before `register`, which then reads it, or after,
 * and then the trigger finds the wait. Whichever of the trigger and the
 * deadline deletes the wait sends the one event the workflow awaits.
 */
import type { Trigger } from "convex-helpers/server/triggers";
import { type WorkflowId, vWorkflowId } from "@convex-dev/workflow";
import { v } from "convex/values";
import { internal } from "./_generated/api";
import type { DataModel } from "./_generated/dataModel";
import type { MutationCtx } from "./_generated/server";
import { DAY, internalMutation, mutation, triggers, workflow } from "./functions";

const DEADLINE_MS = 7 * DAY;
const self = internal.s3c_delivery;

const onShipment: Trigger<MutationCtx, DataModel, "shipments"> = async (ctx, change) => {
  if (change.newDoc?.status !== "delivered") return;
  const tracking_no = change.newDoc.tracking_no;
  for (const w of await ctx.db.query("waits").withIndex("tracking", (q) => q.eq("tracking_no", tracking_no)).collect()) {
    await ctx.db.delete(w._id);
    await workflow.sendEvent(ctx, { workflowId: w.workflowId, name: "delivery", value: true });
  }
};
triggers.register("shipments", onShipment);

export const register = internalMutation({
  args: { tracking_no: v.string(), workflowId: vWorkflowId },
  handler: async (ctx, { tracking_no, workflowId }): Promise<boolean> => {
    const row = await ctx.db.query("shipments").withIndex("key", (q) => q.eq("tracking_no", tracking_no)).unique();
    if (row?.status === "delivered") return true;
    const wait = await ctx.db.insert("waits", { tracking_no, workflowId });
    await ctx.scheduler.runAfter(DEADLINE_MS, self.expire, { wait });
    return false;
  },
});

export const expire = internalMutation({
  args: { wait: v.id("waits") },
  handler: async (ctx, { wait }) => {
    const w = await ctx.db.get(wait);
    if (!w) return;
    await ctx.db.delete(wait);
    await workflow.sendEvent(ctx, { workflowId: w.workflowId, name: "delivery", value: false });
  },
});

export const followUp = workflow
  .define({ args: { ticket_id: v.string(), order_id: v.string(), customer_id: v.string() }, returns: v.string() })
  .handler(async (step, a): Promise<string> => {
    const tracking_no = await step.runAction(internal.steps.reship, { order_id: a.order_id, key: `reship-${a.ticket_id}` });
    const arrived =
      (await step.runMutation(self.register, { tracking_no, workflowId: step.workflowId })) ||
      (await step.awaitEvent({ name: "delivery", validator: v.boolean() }));
    const [subject, body] = arrived
      ? ["How did we do?", "Your replacement arrived. Tell us how we did."]
      : ["Sorry for the delay", "Your replacement has not arrived yet. We are on it."];
    await step.runAction(internal.steps.sendMail, { customer_id: a.customer_id, subject, body }, { retry: false });
    return arrived ? "survey" : "apology";
  });

export const startReship = mutation({
  args: { ticket_id: v.string(), order_id: v.string(), customer_id: v.string() },
  handler: async (ctx, args): Promise<WorkflowId> => await workflow.start(ctx, self.followUp, args, { startAsync: true }),
});

