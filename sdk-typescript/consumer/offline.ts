// Exercise the installed SDK and its testing entry point without a running server.
import assert from "node:assert/strict";
import { action, allocation, application, decision, observable, pool, t, view, workflow } from "@materialize/workflows";
import { WorkerTestKit, on } from "@materialize/workflows/testing";
import { count, returns } from "./examples/returns.js";

const counted = await WorkerTestKit.of(returns()).run(count, { id: "order-1" });
assert.equal(counted.result(), 3);

const Order = t.record({ id: t.text, sku: t.text });
const orders = view("app.orders", { key: "id", row: Order });
const batches = view("app.batches", {
  key: "id",
  row: t.record({ id: t.text, orders: t.list(Order) }),
});
const screen = decision("screen", {
  over: batches,
  output: t.list(t.boolean),
  page: { items: "orders", key: "id", limit: 32 },
});
const onHand = observable("on_hand", {
  input: t.text,
  output: t.integer,
  version: "1",
  ttlMs: 5_000,
  timeoutMs: 1_000,
});
const stock = pool("stock", { sampledBy: onHand });
const ship = action("ship", { target: Order, key: "id", receipt: t.text, timeoutMs: 1_000 });
const reserve = allocation("reserve", { target: Order, appliedBy: ship, limitedBy: [stock] });
const fulfill = workflow("fulfill", { over: orders, output: t.text, reads: [screen], maintains: [reserve] });

// Starting from one workflow collects the decision, the allocation's provider, pool and sampler.
const app = application("fulfillment-1", fulfill)
  .bindings()
  .bind(onHand, { handle: () => 10 })
  .bind(ship, { apply: (_ctx, order) => order.id })
  .bind(reserve, { rules: (order) => [stock.take(order.sku, 1)] })
  .bind(screen, { handle: (_ctx, batch) => ({ result: batch.orders.map((order) => order.sku !== "") }) })
  .bind(fulfill, async (ctx, order) => {
    if (!(await ctx.items(screen).get(order.id))) return "declined";
    return (await ctx.maintain(reserve, order)).sku;
  });

const kit = WorkerTestKit.of(app);
const order = { id: "A", sku: "abc" };
const screened = await kit.run(screen, { id: "batch", orders: [order] });
assert.deepEqual(screened.result().result, [true]);
const approved = kit.answering(on.read(screen, (key) => key === order.id), on.maintain(reserve, (target) => target));
assert.equal((await approved.run(fulfill, order)).result(), "abc");
