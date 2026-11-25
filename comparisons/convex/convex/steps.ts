// Steps shared by the scenarios: the reads S2c needs and one action per
// external call. The S1 helpers of the other frameworks, so not counted per
// scenario.
import { v } from "convex/values";
import { internalAction, internalQuery } from "./_generated/server";
import { PermanentFailure, services } from "./services";

export const vTicket = v.object({ ticket_id: v.string(), order_id: v.string(), customer_id: v.string(), body: v.string() });
const vOrder = v.object({
  order_id: v.string(),
  customer_id: v.string(),
  total_cents: v.number(),
  tracking_no: v.union(v.string(), v.null()),
});
const vPayment = v.object({ order_id: v.string(), refunded_cents: v.number(), open_chargeback: v.boolean() });

export const loadOrder = internalQuery({
  args: { order_id: v.string() },
  handler: async (ctx, { order_id }) => {
    const order = await ctx.db.query("orders").withIndex("key", (q) => q.eq("order_id", order_id)).unique();
    const payment = await ctx.db.query("payment_state").withIndex("key", (q) => q.eq("order_id", order_id)).unique();
    const policy = await ctx.db.query("refund_policy").withIndex("key", (q) => q.eq("id", "default")).unique();
    if (!order || !payment || !policy) throw new Error(`order ${order_id} not found`);
    const { _id, _creationTime, ...o } = order;
    const { _id: _p, _creationTime: _c, ...p } = payment;
    return { order: o, payment: p, limit: policy.auto_limit_cents };
  },
});

export const remedy = internalAction({
  args: { ticket: vTicket, order: vOrder, payment: vPayment },
  handler: async (_ctx, a) => await services.llm.remedy(a.ticket, a.order, a.payment),
});

/** False when the provider refuses, which no retry will change. */
export const refund = internalAction({
  args: { order_id: v.string(), amount_cents: v.number(), key: v.string() },
  handler: async (_ctx, a): Promise<boolean> => {
    try {
      await services.payments.refund(a.order_id, a.amount_cents, a.key);
      return true;
    } catch (e) {
      if (e instanceof PermanentFailure) return false;
      throw e;
    }
  },
});

export const reverseRefund = internalAction({
  args: { order_id: v.string(), amount_cents: v.number(), key: v.string() },
  handler: async (_ctx, a) => await services.payments.reverseRefund(a.order_id, a.amount_cents, a.key),
});

/** Not idempotent. Run it with `{ retry: false }`: at most once. */
export const sendMail = internalAction({
  args: { customer_id: v.string(), subject: v.string(), body: v.string() },
  handler: async (_ctx, a) => await services.mail.send(a.customer_id, a.subject, a.body),
});

export const reship = internalAction({
  args: { order_id: v.string(), key: v.string() },
  handler: async (_ctx, a): Promise<string> => await services.carrier.reship(a.order_id, a.key),
});

const keyed = (call: (subject: string, key: string) => Promise<void>) =>
  internalAction({ args: { subject: v.string(), key: v.string() }, handler: async (_ctx, a) => await call(a.subject, a.key) });

export const hold = keyed((s, k) => services.warehouse.hold(s, k));
export const release = keyed((s, k) => services.warehouse.release(s, k));
export const grant = keyed((s, k) => services.perks.grant(s, k));
export const revoke = keyed((s, k) => services.perks.revoke(s, k));
