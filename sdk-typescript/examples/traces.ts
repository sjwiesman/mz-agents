// Adds up two calls of one compute, the second of which reuses the result of the first.
//
//     node sdk-typescript/build/examples/traces.js ARTIFACT WS_URL
//
// It serves two artifacts. examples/workflows/pricing/app.py builds the live one, and
// tests/protocol/traces.py builds the recorded one, which also declares a
// workflow that needs a row and one with an action.
import { readFile } from "node:fs/promises";
import { action, application, compute, serve, t, view, workflow } from "../src/index.js";
import { main } from "./cli.js";

// The rows leave out the key columns of their views.
const Order = t.record({ zone: t.text });
const Rate = t.record({ price: t.integer });

const orders = view("app.orders", { key: "id", row: Order });
const rates = view("app.rates", { key: "zone", row: Rate });

const price = compute("price", { input: t.text, output: t.integer, reads: [rates] });
const total = workflow("total", { over: orders, output: t.integer, calls: [price] });

const book = action("book", { target: t.text, receipt: t.text, key: "self", timeoutMs: 10_000 });
const ship = workflow("ship", { over: orders, output: t.text, commits: [book] });

// It looks first and then waits, so that the frames are the same in every language.
const need = workflow("need", { over: orders, output: t.integer, reads: [rates] });

export const live = application("traces", total);
export const recorded = application("traces", total, need, ship);

/** Bind the code that both applications share. */
function bindTotal(definition: typeof live) {
  return definition
    .bindings()
    .bind(price, async (ctx, zone) => {
      const rate = await ctx.rows(rates).get(zone);
      return rate ? rate.price : 0;
    })
    .bind(total, async (ctx, order) => {
      const first = await ctx.call(price, order.zone);
      return first + (await ctx.call(price, order.zone));
    });
}

/** The bound application that builds exactly this artifact. */
export function applicationFor(artifact: Buffer) {
  if (artifact.equals(live.build().artifact)) return bindTotal(live);
  if (artifact.equals(recorded.build().artifact)) {
    return bindTotal(recorded)
      .bind(need, async (ctx, order) => {
        const found = await ctx.rows(rates).get(order.zone);
        return (found ?? (await ctx.rows(rates).getOrWait(order.zone))).price;
      })
      .bind(ship, (ctx, order) => ctx.commit(book, order.zone))
      .bind(book, {
        apply: () => {
          throw new Error("no trace asks for the provider");
        },
      });
  }
  throw new Error("unknown artifact");
}

if (import.meta.main) {
  await main(async (path, address) => {
    if (!path || !address) throw new Error("usage: traces.js ARTIFACT WS_URL");
    const artifact = await readFile(path);
    await serve(applicationFor(artifact), artifact, address);
  });
}
