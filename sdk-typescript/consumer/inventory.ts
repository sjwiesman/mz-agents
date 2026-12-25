// Holds inventory for each row of app.inventory, and changes or releases the hold with the row.
//
//     node build/inventory.js ARTIFACT           write the artifact
//     node build/inventory.js ARTIFACT WS_URL    serve it
import { readFile, writeFile } from "node:fs/promises";
import { action, application, serve, t, view, workflow } from "@materialize/workflows";

export const Order = t.record({ id: t.text, quantity: t.integer });

export const orders = view("app.inventory", { key: "id", row: Order });

export const reserve = action("reserve", {
  target: Order,
  receipt: t.text,
  key: "id",
  timeoutMs: 5_000,
  updatable: true,
  undoable: true,
});

export const ship = workflow("ship", { over: orders, output: t.text, maintains: [reserve] });

export const definition = application("inventory-1", ship);

// The warehouse knows only the latest receipt of each hold. An older one is an error, which leaves the
// outcome of the operation unknown.
const held = new Set<string>();

function take(receipt: string): void {
  if (!held.delete(receipt)) throw new Error(`nothing is held under ${receipt}`);
}

function hold(receipt: string): string {
  held.add(receipt);
  return receipt;
}

const app = definition.bindings();

app.bind(ship, async (ctx, order) => await ctx.maintain(reserve, order));

app.bind(reserve, {
  apply: async (_ctx, target) => hold(`held ${target.id}/${target.quantity}`),
  update: async (_ctx, receipt, target) => {
    take(receipt);
    return hold(`${receipt} > ${target.id}/${target.quantity}`);
  },
  undo: async (_ctx, receipt) => take(receipt),
});

const [path, address] = process.argv.slice(2);
if (!path) throw new Error("usage: inventory.js ARTIFACT [WS_URL]");
if (address) {
  await serve(app, await readFile(path), address);
} else {
  await writeFile(path, definition.build().artifact);
}
