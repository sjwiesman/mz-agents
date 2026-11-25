/**
 * S2 with change data capture: a trigger on the mirror of `payment_state`.
 *
 * Each ticket has a row in `tickets` that says where its workflow is. The
 * trigger runs in the transaction that writes the mirror row:
 * - it copies the flag onto the ticket, so the reviewers' queue (a reactive
 *   query) drops a request while a chargeback is open and shows it again when
 *   it clears, and `decide` refuses an answer meanwhile;
 * - for a ticket whose refund is being sent or was sent, it sends the
 *   workflow a "chargeback" event. Events are buffered, so one sent while the
 *   refund call is in flight is waiting when the workflow asks for it.
 *
 * The workflow decides with mutations that read the flag and move the ticket
 * to its next stage in one transaction (`claimRefund`, `claimReversal`).
 * Convex transactions are serializable, so a chargeback either commits before
 * such a mutation, which then sees it, or after it, and then the trigger sees
 * the new stage.
 */
import type { Trigger } from "convex-helpers/server/triggers";
import { v } from "convex/values";
import { internal } from "./_generated/api";
import type { DataModel } from "./_generated/dataModel";
import { type MutationCtx, query } from "./_generated/server";
import { DAY, HOUR, internalMutation, mutation, triggers, workflow } from "./functions";
import { vTicket } from "./steps";
import type { WorkflowId } from "@convex-dev/workflow";

const APPROVAL_MS = 4 * HOUR;
const WATCH_MS = 120 * DAY; // How long after a refund a chargeback still needs a reversal.
const s = internal.steps;
const self = internal.s2c_chargeback;

async function ticketRow(ctx: MutationCtx, ticket_id: string) {
  const t = await ctx.db.query("tickets").withIndex("ticket", (q) => q.eq("ticket_id", ticket_id)).unique();
  if (!t) throw new Error(`ticket ${ticket_id} not found`);
  return t;
}

async function chargebackOpen(ctx: MutationCtx, order_id: string) {
  const p = await ctx.db.query("payment_state").withIndex("key", (q) => q.eq("order_id", order_id)).unique();
  return p?.open_chargeback ?? false;
}

const onPaymentState: Trigger<MutationCtx, DataModel, "payment_state"> = async (ctx, change) => {
  const open = change.newDoc?.open_chargeback ?? false;
  if (open === (change.oldDoc?.open_chargeback ?? false)) return;
  const order_id = (change.newDoc ?? change.oldDoc)!.order_id;
  for (const t of await ctx.db.query("tickets").withIndex("order", (q) => q.eq("order_id", order_id)).collect()) {
    await ctx.db.patch(t._id, { chargeback: open });
    if (open && (t.stage === "refunding" || t.stage === "refunded")) {
      await workflow.sendEvent(ctx, { workflowId: t.workflowId, name: "chargeback", value: true });
    }
  }
};
triggers.register("payment_state", onPaymentState);

export const submit = mutation({
  args: { ticket: vTicket },
  handler: async (ctx, { ticket }): Promise<WorkflowId> => {
    const workflowId = await workflow.start(ctx, self.handleTicket, { ticket }, { startAsync: true });
    const chargeback = await chargebackOpen(ctx, ticket.order_id);
    await ctx.db.insert("tickets", { ticket_id: ticket.ticket_id, order_id: ticket.order_id, workflowId, stage: "deciding", chargeback });
    return workflowId;
  },
});

/** The reviewers' queue. A client subscribed to it sees requests come and go. */
export const pending = query({
  args: {},
  handler: async (ctx) =>
    await ctx.db
      .query("tickets")
      .withIndex("queue", (q) => q.eq("stage", "awaiting_approval").eq("chargeback", false))
      .collect(),
});

export const decide = mutation({
  args: { ticket_id: v.string(), approved: v.boolean() },
  handler: async (ctx, { ticket_id, approved }) => {
    const t = await ticketRow(ctx, ticket_id);
    if (t.stage !== "awaiting_approval" || t.chargeback) throw new Error("not awaiting a decision");
    await ctx.db.patch(t._id, { stage: "deciding" });
    await workflow.sendEvent(ctx, { workflowId: t.workflowId, name: "approval", value: approved });
  },
});

export const askApproval = internalMutation({
  args: { ticket_id: v.string() },
  handler: async (ctx, { ticket_id }) => {
    await ctx.db.patch((await ticketRow(ctx, ticket_id))._id, { stage: "awaiting_approval" });
    await ctx.scheduler.runAfter(APPROVAL_MS, self.expire, { ticket_id });
  },
});

export const expire = internalMutation({
  args: { ticket_id: v.string() },
  handler: async (ctx, { ticket_id }) => {
    const t = await ticketRow(ctx, ticket_id);
    if (t.stage !== "awaiting_approval") return;
    await ctx.db.patch(t._id, { stage: "deciding" });
    await workflow.sendEvent(ctx, { workflowId: t.workflowId, name: "approval", value: false });
  },
});

export const claimRefund = internalMutation({
  args: { ticket_id: v.string(), approved: v.boolean() },
  handler: async (ctx, { ticket_id, approved }): Promise<"go" | "chargeback" | "declined"> => {
    const t = await ticketRow(ctx, ticket_id);
    const verdict = (await chargebackOpen(ctx, t.order_id)) ? "chargeback" : approved ? "go" : "declined";
    await ctx.db.patch(t._id, { stage: verdict === "go" ? "refunding" : "done" });
    return verdict;
  },
});

export const refunded = internalMutation({
  args: { ticket_id: v.string(), ok: v.boolean() },
  handler: async (ctx, { ticket_id, ok }) => {
    const t = await ticketRow(ctx, ticket_id);
    await ctx.db.patch(t._id, { stage: ok ? "refunded" : "done" });
    // The end of the watch is an event too: awaitEvent has no timeout.
    if (ok) await ctx.scheduler.runAfter(WATCH_MS, self.endWatch, { ticket_id });
  },
});

export const endWatch = internalMutation({
  args: { ticket_id: v.string() },
  handler: async (ctx, { ticket_id }) => {
    const t = await ticketRow(ctx, ticket_id);
    if (t.stage !== "refunded") return;
    await ctx.db.patch(t._id, { stage: "done" });
    await workflow.sendEvent(ctx, { workflowId: t.workflowId, name: "chargeback", value: false });
  },
});

/** Events queue while the workflow is busy, so one may be stale: read again. */
export const claimReversal = internalMutation({
  args: { ticket_id: v.string() },
  handler: async (ctx, { ticket_id }): Promise<boolean> => {
    const t = await ticketRow(ctx, ticket_id);
    if (t.stage !== "refunded" || !(await chargebackOpen(ctx, t.order_id))) return false;
    await ctx.db.patch(t._id, { stage: "done" });
    return true;
  },
});

const TEXT = {
  reply_only: "We looked into your order and have replied to your ticket.",
  chargeback: "A chargeback is in progress for this order, so we cannot refund it.",
  declined: "We could not approve a refund for this order.",
  refused: "Our payment provider declined the refund. An agent will contact you.",
  reversed: "A chargeback was opened, so we reversed our refund to avoid paying twice.",
};

export const handleTicket = workflow
  .define({ args: { ticket: vTicket }, returns: v.string() })
  .handler(async (step, { ticket: t }): Promise<string> => {
    const mail = (body: string) =>
      step.runAction(s.sendMail, { customer_id: t.customer_id, subject: `Ticket ${t.ticket_id}`, body }, { retry: false });
    const { order, payment, limit } = await step.runQuery(s.loadOrder, { order_id: t.order_id });
    const remedy = await step.runAction(s.remedy, { ticket: t, order, payment });
    if (remedy.kind === "reply_only") {
      await mail(TEXT.reply_only);
      return "reply_only";
    }
    let approved = true;
    if (remedy.amount_cents > limit) {
      await step.runMutation(self.askApproval, { ticket_id: t.ticket_id });
      approved = await step.awaitEvent({ name: "approval", validator: v.boolean() });
    }
    const verdict = await step.runMutation(self.claimRefund, { ticket_id: t.ticket_id, approved });
    if (verdict !== "go") {
      await mail(TEXT[verdict]);
      return verdict;
    }
    const args = { order_id: t.order_id, amount_cents: remedy.amount_cents };
    const ok = await step.runAction(s.refund, { ...args, key: `refund-${t.ticket_id}` });
    await step.runMutation(self.refunded, { ticket_id: t.ticket_id, ok });
    if (!ok) {
      await mail(TEXT.refused);
      return "refused";
    }
    await mail(`We refunded ${(remedy.amount_cents / 100).toFixed(2)}.`);
    while (await step.awaitEvent({ name: "chargeback", validator: v.boolean() })) {
      if (await step.runMutation(self.claimReversal, { ticket_id: t.ticket_id })) {
        await step.runAction(s.reverseRefund, { ...args, key: `reverse-${t.ticket_id}` });
        await mail(TEXT.reversed);
        return "reversed";
      }
    }
    return "refunded";
  });
