// A worker for the application of tests/conformance/embedded/reference.py.
//
//     node sdk-core/example-js/traces.mjs ARTIFACT WS_URL
import { readFileSync } from "node:fs";
import { Core } from "./core.mjs";
import { main, serve } from "./worker.mjs";

async function price(ctx, zone) {
  const rate = await ctx.read("app.rates", zone);
  return rate ? rate.price : 0;
}

async function total(ctx, order) {
  const first = await ctx.call("price", order.zone);
  return first + (await ctx.call("price", order.zone));
}

// The recorded artifact also declares a workflow and an action that its trace never runs.
function unused() {
  throw new Error("this worker runs only total and price");
}

export const app = {
  functions: { price, total, ship: unused },
  actions: { book: { apply: unused } },
};

if (import.meta.main) {
  await main(async (path, address) => {
    if (!address) throw new Error("usage: traces.mjs ARTIFACT WS_URL");
    await serve(new Core(), app, readFileSync(path), address);
  });
}
