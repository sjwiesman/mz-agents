// Tables. The first four mirror the Postgres tables other teams own: the CDC
// bridge writes them through `mirror.apply`, and nothing else should. The rest
// belong to this application and correlate rows with workflows.
import { defineSchema, defineTable } from "convex/server";
import { vWorkflowId } from "@convex-dev/workflow";
import { v } from "convex/values";

export default defineSchema({
  orders: defineTable({
    order_id: v.string(),
    customer_id: v.string(),
    total_cents: v.number(),
    tracking_no: v.union(v.string(), v.null()),
  }).index("key", ["order_id"]),
  payment_state: defineTable({
    order_id: v.string(),
    refunded_cents: v.number(),
    open_chargeback: v.boolean(),
  }).index("key", ["order_id"]),
  refund_policy: defineTable({ id: v.string(), auto_limit_cents: v.number() }).index("key", ["id"]),
  shipments: defineTable({ tracking_no: v.string(), status: v.string() }).index("key", ["tracking_no"]),
  recalled_orders: defineTable({ order_id: v.string(), customer_id: v.string() }).index("key", ["order_id"]),
  customers: defineTable({ customer_id: v.string(), tier: v.string() }).index("key", ["customer_id"]),

  // S2c: one row per ticket. `stage` tells the trigger what a chargeback means.
  tickets: defineTable({
    ticket_id: v.string(),
    order_id: v.string(),
    workflowId: vWorkflowId,
    stage: v.union(
      v.literal("deciding"),
      v.literal("awaiting_approval"),
      v.literal("refunding"),
      v.literal("refunded"),
      v.literal("done"),
    ),
    chargeback: v.boolean(),
  })
    .index("ticket", ["ticket_id"])
    .index("order", ["order_id"])
    .index("queue", ["stage", "chargeback"]),
  // S3c: a registered wait for a delivery.
  waits: defineTable({ tracking_no: v.string(), workflowId: vWorkflowId }).index("tracking", ["tracking_no"]),
  // S9: the workflow holding an order, while its recall row exists.
  holds: defineTable({ order_id: v.string(), workflowId: vWorkflowId }).index("order", ["order_id"]),
  // S10: the workflow tracking a customer's perk.
  perk_trackers: defineTable({ customer_id: v.string(), workflowId: vWorkflowId }).index("customer", ["customer_id"]),
});
