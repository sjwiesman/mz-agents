/**
 * S9. Hold every recalled order, for as long as it is recalled.
 *
 * A trigger on the mirror of `recalled_orders` starts one workflow per row
 * insert and records it in `holds`. A delete sends that workflow "lifted" and
 * forgets it, so an order recalled again gets a new workflow, a new hold and a
 * new mail. Events are buffered: a row deleted before its hold is placed is
 * held, then released.
 */
import type { Trigger } from "convex-helpers/server/triggers";
import { v } from "convex/values";
import { internal } from "./_generated/api";
import type { DataModel } from "./_generated/dataModel";
import type { MutationCtx } from "./_generated/server";
import { triggers, workflow } from "./functions";

const onRecall: Trigger<MutationCtx, DataModel, "recalled_orders"> = async (ctx, change) => {
  if (change.operation === "insert") {
    const { order_id, customer_id } = change.newDoc;
    const args = { order_id, customer_id };
    const workflowId = await workflow.start(ctx, internal.s9_recall_hold.holdOrder, args, { startAsync: true });
    await ctx.db.insert("holds", { order_id, workflowId });
  } else if (change.operation === "delete") {
    const order_id = change.oldDoc.order_id;
    for (const h of await ctx.db.query("holds").withIndex("order", (q) => q.eq("order_id", order_id)).collect()) {
      await ctx.db.delete(h._id);
      await workflow.sendEvent(ctx, { workflowId: h.workflowId, name: "lifted" });
    }
  }
};
triggers.register("recalled_orders", onRecall);

export const holdOrder = workflow
  .define({ args: { order_id: v.string(), customer_id: v.string() } })
  .handler(async (step, { order_id, customer_id }): Promise<void> => {
    await step.runAction(internal.steps.hold, { subject: order_id, key: `hold-${step.workflowId}` });
    await step.runAction(
      internal.steps.sendMail,
      { customer_id, subject: "Your order is on hold", body: "A product in your order was recalled." },
      { retry: false },
    );
    await step.awaitEvent({ name: "lifted" });
    await step.runAction(internal.steps.release, { subject: order_id, key: `release-${step.workflowId}` });
  });
