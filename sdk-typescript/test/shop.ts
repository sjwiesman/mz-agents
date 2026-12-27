// An application whose rows say how its code behaves. The tests of a worker process serve it in threads, and
// each of those runs this file again.
import { threadId } from "node:worker_threads";
import { application } from "../src/application.js";
import { view, workflow } from "../src/definitions.js";
import { t } from "../src/schema.js";
import { serve } from "../src/worker.js";

const Order = t.record({ id: t.text, does: t.text });
export const orders = view("app.orders", { key: "id", row: Order });
export const ship = workflow("ship", { over: orders, output: t.text });
export const shop = application("shop-1", ship);

export function bindings() {
  return shop.bindings().bind(ship, async (_ctx, { does }) => {
    switch (does) {
      case "nap": {
        // The whole thread sleeps, as in code that computes.
        const end = Date.now() + 300;
        while (Date.now() < end);
        return `${threadId}`;
      }
      case "loop":
        for (;;);
      case "crash":
        setImmediate(() => {
          throw new Error("nobody catches this");
        });
        return new Promise<never>(() => {});
      case "exit":
        return process.exit(3);
      default:
        return `${does.length}`;
    }
  });
}

if (process.env.SHOP_BROKEN) throw new Error("no credentials");
if (process.env.SHOP_ADDRESS) {
  await serve(bindings(), shop.build().artifact, process.env.SHOP_ADDRESS, { workers: Number(process.env.SHOP_WORKERS) });
}
