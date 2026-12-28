// Prices each order and books a truck for it. Workers in Python and Java can share its jobs, because
// examples/workflows/shipping/app.py and sdk-java/example/shipping build the same artifact.
//
//     node sdk-typescript/build/examples/shipping.js ARTIFACT              write or check the artifact
//     node sdk-typescript/build/examples/shipping.js ARTIFACT WS_URL LOG   serve it
import { existsSync } from "node:fs";
import { appendFile, readFile, writeFile } from "node:fs/promises";
import {
  type Infer,
  Refused,
  Unknown,
  action,
  application,
  compute,
  pool,
  serveUntilStopped,
  t,
  view,
  workflow,
} from "../src/index.js";
import { main, readArtifact } from "./cli.js";

export const Order = t.record({ id: t.text, zone: t.text, boxes: t.integer });
export type Order = Infer<typeof Order>;
export const Rate = t.record({ price: t.integer });

export const orders = view("app.orders", { key: "id", row: Order });
export const rates = view("app.rates", { key: "zone", row: Rate });

/** The trucks have room for five boxes in total. */
export const trucks = pool("trucks", { limit: 5 });

/** The price of an order in its zone. */
export const quote = compute("quote", { input: Order, output: t.integer, reads: [rates] });

/** Books a truck. The receipt is its number. */
export const book = action("book", {
  target: Order,
  receipt: t.text,
  key: "id",
  timeoutMs: 5_000,
  lookupMs: 30_000,
  limitedBy: [trucks],
  // A waiting order keeps its room from later ones at once.
  reserveAfterMs: 0,
});

export const ship = workflow("ship", { over: orders, output: t.text, calls: [quote], commits: [book] });

export const definition = application("shipping-1", ship);

/** Bind the code. The carrier is a log with one operation ID for each booking. */
export function shipping(log: string) {
  return definition
    .bindings()
    .bind(quote, async (ctx, order) => {
      // An order in a zone without a rate waits until there is one.
      const rate = await ctx.rows(rates).getOrWait(order.zone);
      return rate.price * order.boxes;
    })
    .bind(ship, async (ctx, order) => {
      const price = await ctx.call(quote, order);
      try {
        const truck = await ctx.commit(book, order);
        return `${truck}/${price}`;
      } catch (error) {
        if (error instanceof Refused) return "declined";
        throw error;
      }
    })
    .bind(book, {
      rules: (order) => [trucks.take("all", order.boxes)],
      async apply(ctx) {
        await appendFile(log, `${ctx.operation}\n`);
        return `truck-${ctx.key}`;
      },
      async lookup(ctx) {
        const operations = existsSync(log) ? (await readFile(log, "utf8")).split("\n") : [];
        if (operations.includes(ctx.operation)) return `truck-${ctx.key}`;
        // A missing booking proves nothing, because the request can still arrive.
        throw new Unknown("not listed yet");
      },
    });
}

if (import.meta.main) {
  await main(async (path, address, log) => {
    if (!path || (address && !log)) throw new Error("usage: shipping.js ARTIFACT [WS_URL LOG]");
    const { artifact, fingerprint } = definition.build();
    if (address && log) {
      await serveUntilStopped(shipping(log), await readArtifact(path, artifact), address);
    } else {
      // An existing file is only compared, so an export never replaces another artifact.
      if (!existsSync(path)) await writeFile(path, artifact);
      await readArtifact(path, artifact);
      console.log(fingerprint);
    }
  });
}
