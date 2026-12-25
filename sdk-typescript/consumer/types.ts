// Mistakes that the declarations of the installed package reject. This file is compiled and never run.
//
// An accepted mistake leaves its directive unused, which is an error. inventory.ts has the correct form of
// each statement. A directive covers one line, so each statement stays on one.
import { action, t } from "@materialize/workflows";
import { Order, definition, reserve, ship } from "./inventory.js";

const app = definition.bindings();
const receipt = async () => "held A/3";
const nothing = async () => {};

// @ts-expect-error The action target has no field with this name.
action("badKey", { key: "sku", target: Order, receipt: t.text, timeoutMs: 5000 });

// @ts-expect-error The target needs a quantity.
app.bind(ship, async (ctx, order) => await ctx.maintain(reserve, { id: order.id }));

// @ts-expect-error An undoable action needs an undo handler.
app.bind(reserve, { apply: receipt, update: receipt });

// @ts-expect-error The receipt is text.
app.bind(reserve, { apply: async () => 3, update: receipt, undo: nothing });
