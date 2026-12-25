// The shipping application of tests/conformance/embedded/async_shipping.py, and a worker for it.
//
//     node sdk-core/example-js/shipping.mjs ARTIFACT              write the artifact
//     node sdk-core/example-js/shipping.mjs ARTIFACT WS_URL LOG   serve it
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { appendFile, readFile } from "node:fs/promises";
import { Core } from "./core.mjs";
import { Refused, Unknown, main, serve } from "./worker.mjs";

const integer = { integer: {} };
const text = { text: {} };
const record = (types) => ({
  record: { fields: Object.entries(types).map(([name, type]) => ({ name, type })) },
});

const order = record({ id: text, zone: text, boxes: integer });
const rate = record({ price: integer });

/** The declarations. They need no log and no connection. */
export const declarations = {
  version: 1,
  build: "shipping-1",
  views: [
    { name: "app.orders", keyColumn: "id", row: { root: order } },
    { name: "app.rates", keyColumn: "zone", row: { root: rate } },
  ],
  // The trucks have room for five boxes in total.
  pools: [{ name: "trucks", fixed: 5 }],
  functions: [
    {
      name: "quote",
      compute: { args: { root: { tuple: { items: [order] } } } },
      result: { root: integer },
      views: ["app.rates"],
    },
    {
      name: "ship",
      workflow: { over: "app.orders" },
      result: { root: text },
      calls: ["quote"],
      commit: ["book"],
    },
  ],
  actions: [
    {
      name: "book",
      target: { root: order },
      identity: { fields: ["id"] },
      provider: {
        receipt: { root: text },
        timeoutMs: 5_000,
        lookupMs: 30_000,
        // A waiting request keeps its room from later ones at once. Without the field it never does.
        rules: { reserveAfterMs: 0 },
      },
    },
  ],
};

/** The callbacks. The carrier is a log with one operation ID for each booking. */
export function shipping(log) {
  async function quote(ctx, order) {
    const rate = await ctx.read("app.rates", order.zone);
    if (!rate) throw new Error("the zone has no rate");
    return rate.price * order.boxes;
  }

  async function ship(ctx, order) {
    const price = await ctx.call("quote", order);
    try {
      const truck = await ctx.commit("book", order);
      return `${truck}/${price}`;
    } catch (error) {
      if (error instanceof Refused) return "declined";
      throw error;
    }
  }

  const book = {
    policy: (order) => [{ take: { pool: "trucks", key: "all", units: { constant: order.boxes } } }],

    async apply(ctx) {
      await appendFile(log, `${ctx.operation}\n`);
      return `truck-${ctx.key}`;
    },

    async lookup(ctx) {
      const lines = existsSync(log) ? (await readFile(log, "utf8")).split("\n") : [];
      if (lines.includes(ctx.operation)) return `truck-${ctx.key}`;
      // A missing booking proves nothing, because the request can still arrive.
      throw new Unknown("not listed yet");
    },
  };

  return { functions: { quote, ship }, actions: { book } };
}

if (import.meta.main) {
  await main(async (path, address, log) => {
    if (!path || (address && !log)) throw new Error("usage: shipping.mjs ARTIFACT [WS_URL LOG]");
    const core = new Core();
    const { artifact, fingerprint } = core.build(declarations);
    const exporting = !address;
    if (exporting && !existsSync(path)) writeFileSync(path, artifact);
    if (!readFileSync(path).equals(artifact)) {
      throw new Error("the artifact is not the one that this application builds");
    }
    if (exporting) console.log(fingerprint);
    else await serve(core, shipping(log), artifact, address);
  });
}
