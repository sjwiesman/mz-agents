// Counts items in a loop, and reverses the pick if the carrier refuses the shipment.
// sdk-java/example/shipping/Returns.java builds the same artifact and takes the same arguments.
//
//     node sdk-typescript/build/examples/returns.js ARTIFACT           write the artifact
//     node sdk-typescript/build/examples/returns.js ARTIFACT WS_URL    serve it
import { Refused, action, application, loop, saga, t, view, workflow } from "../src/index.js";
import { exportOrServe } from "./command.js";

export const Order = t.record({ id: t.text });

export const orders = view("app.orders", { key: "id", row: Order });

/** Adds one in each step, up to the limit in its input. */
export const items = loop("items", { state: t.integer, input: t.integer });

export const count = workflow("count", { over: orders, output: t.integer, loops: [items] });

const reversible = { target: Order, receipt: t.text, key: "id", timeoutMs: 10_000, compensable: true } as const;
export const pick = action("pick", reversible);
export const send = action("send", reversible);

export const pack = saga("pack", { over: orders, output: t.text, commits: [pick, send] });

export const definition = application("returns-1", count, pack);

/** Bind the code. */
export function returns() {
  return definition
    .bindings()
    .bind(items, (_ctx, position, state, limit) => ({ stop: position + 1 === limit, state: state + 1 }))
    .bind(count, (ctx) => ctx.loop(items, 0, 3))
    .bind(pack, async (ctx, order) => {
      await ctx.commit(pick, order);
      return await ctx.commit(send, order);
    })
    .bind(pick, {
      apply: (_ctx, order) => order.id,
      compensate: () => {},
    })
    .bind(send, {
      apply: () => {
        throw new Refused("closed");
      },
      compensate: () => {},
    });
}

if (import.meta.main) await exportOrServe(definition, returns);
