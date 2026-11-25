// The end of the route from Postgres: the CDC bridge (`../cdc_bridge.py`)
// calls `apply` once per change event, in the order of the topic partition.
// Each call is one transaction that writes the mirror row and runs the
// scenarios' triggers on it.
import { ConvexError, v } from "convex/values";
import { mutation } from "./functions";
// The triggers run only in functions whose module loaded their registration.
import "./s2c_chargeback";
import "./s3c_delivery";
import "./s9_recall_hold";
import "./s10_gold_perk";

const KEY = {
  orders: "order_id",
  payment_state: "order_id",
  refund_policy: "id",
  shipments: "tracking_no",
  recalled_orders: "order_id",
  customers: "customer_id",
} as const;

export const apply = mutation({
  args: {
    secret: v.string(),
    table: v.union(...Object.keys(KEY).map((t) => v.literal(t as keyof typeof KEY))),
    key: v.string(),
    row: v.union(v.record(v.string(), v.any()), v.null()),
  },
  handler: async (ctx, { secret, table, key, row }) => {
    if (secret !== process.env.CDC_SECRET) throw new ConvexError("forbidden");
    const old = await ctx.db
      .query(table)
      .withIndex("key", (q: any) => q.eq(KEY[table], key))
      .unique();
    if (row === null) {
      if (old) await ctx.db.delete(old._id);
    } else if (old) {
      await ctx.db.replace(old._id, row as any);
    } else {
      await ctx.db.insert(table, row as any);
    }
  },
});
