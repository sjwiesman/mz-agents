// What the compiler accepts and refuses. Compiling this file is the test, and nothing runs it.
//
// A line after @ts-expect-error has to be an error, or the compilation fails.
import { application } from "../src/application.js";
import { action, compute, pool, view, workflow } from "../src/definitions.js";
import { type Infer, t } from "../src/schema.js";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;

/** Accepts only true, so `same<Equal<A, B>>(true)` compiles only if the types are equal. */
function same<T extends true>(value: T): T {
  return value;
}

const Order = t.record({ id: t.text, zone: t.text, boxes: t.integer, fragile: t.boolean });
type Order = Infer<typeof Order>;
const Rate = t.record({ price: t.integer });
type Rate = Infer<typeof Rate>;

const orders = view("app.orders", { key: "id", row: Order });
const rates = view("app.rates", { key: "zone", row: Rate });
const archivedRates = view("app.archived_rates", { key: "zone", row: Rate });
const trucks = pool("trucks", { limit: 5 });

const book = action("book", {
  target: Order,
  receipt: t.text,
  key: "id",
  timeoutMs: 5_000,
  lookupMs: 30_000,
  limitedBy: [trucks],
  reserveAfterMs: 0,
});
const reserve = action("reserve", {
  target: Order,
  receipt: t.integer,
  key: "id",
  timeoutMs: 5_000,
  updatable: true,
  undoable: true,
});
const notify = action("notify", { target: t.text, receipt: t.null, key: "self", timeoutMs: 5_000 });

const quote = compute("quote", { input: Order, output: t.integer, reads: [rates] });
const ship = workflow("ship", {
  over: orders,
  output: t.text,
  calls: [quote],
  commits: [book, notify],
  maintains: [reserve],
});

export function values(): void {
  same<
    Equal<
      Order,
      { readonly id: string; readonly zone: string; readonly boxes: number; readonly fragile: boolean }
    >
  >(true);
  const Nested = t.record({ order: Order, note: t.null });
  same<Equal<Infer<typeof Nested>["order"], Order>>(true);
  same<Equal<Infer<typeof Nested>["note"], null>>(true);

  // @ts-expect-error a row is a record
  view("app.names", { key: "id", row: t.text });
}

export function keys(): void {
  const options = { receipt: t.null, timeoutMs: 1 };
  action("integer", { ...options, target: t.integer, key: "self" });
  action("field", { ...options, target: Order, key: "boxes" });

  // @ts-expect-error the target has no such field
  action("missing", { ...options, target: Order, key: "missing" });
  // @ts-expect-error a boolean does not identify anything
  action("boolean-field", { ...options, target: Order, key: "fragile" });
  // @ts-expect-error a record is not its own key
  action("record", { ...options, target: Order, key: "self" });
  // @ts-expect-error a scalar has no fields
  action("scalar", { ...options, target: t.text, key: "id" });
  // @ts-expect-error a boolean does not identify anything
  action("boolean", { ...options, target: t.boolean, key: "self" });
}

export function options(): void {
  const required = { target: Order, receipt: t.text, key: "id", timeoutMs: 1 } as const;
  // @ts-expect-error leave out the flag instead
  action("not-undoable", { ...required, undoable: false });
  // Empty grants allow rules on constants, but still require a rules handler.
  const checked = action("checked", { ...required, limitedBy: [] });
  // @ts-expect-error the handler must supply the declared rules
  application("checks", checked).bindings().bind(checked, { apply: () => "ok" });
  // @ts-expect-error only an undoable action can be maintained
  workflow("hold", { over: orders, output: t.text, maintains: [book] });
  // @ts-expect-error a workflow is not callable
  compute("nested", { input: t.text, output: t.text, calls: [ship] });
}

export function contexts(): void {
  const app = application("types-1", ship).bindings();

  app.bind(quote, async (ctx, order) => {
    same<Equal<typeof order, Order>>(true);
    const rate = await ctx.read(rates, order.zone);
    same<Equal<typeof rate, Rate | undefined>>(true);

    // @ts-expect-error the compute does not list this view
    await ctx.read(orders, order.id);
    // @ts-expect-error a view with the same row is still another view
    await ctx.read(archivedRates, order.zone);
    // @ts-expect-error a key is text
    await ctx.read(rates, order.boxes);
    // @ts-expect-error the compute lists no actions
    await ctx.commit(book, order);
    return (rate?.price ?? 0) * order.boxes;
  });

  app.bind(ship, async (ctx, order) => {
    same<Equal<typeof order, Order>>(true);
    const price = await ctx.call(quote, order);
    same<Equal<typeof price, number>>(true);
    const truck = await ctx.commit(book, order);
    same<Equal<typeof truck, string>>(true);
    const hold = await ctx.maintain(reserve, order);
    same<Equal<typeof hold, number>>(true);
    const sent = await ctx.commit(notify, order.id);
    same<Equal<typeof sent, null>>(true);

    // @ts-expect-error the input is an order
    await ctx.call(quote, { id: order.id });
    // @ts-expect-error the target is an order
    await ctx.commit(book, order.id);
    // @ts-expect-error the workflow does not maintain this action
    await ctx.maintain(book, order);
    // @ts-expect-error the workflow does not commit this action
    await ctx.commit(reserve, order);
    return truck;
  });
}

export function handlers(): void {
  const app = application("types-1", ship).bindings();

  app.bind(book, {
    apply(ctx, target) {
      same<Equal<typeof target, Order>>(true);
      same<Equal<typeof ctx.signal, AbortSignal>>(true);
      return `truck-${ctx.key}`;
    },
    lookup: async (ctx) => ctx.operation,
    rules: (order) => [trucks.take("all", order.boxes)],
  });
  app.bind(reserve, {
    apply: async (_ctx, target) => target.boxes,
    update(_ctx, receipt, target) {
      same<Equal<typeof receipt, number>>(true);
      return receipt + target.boxes;
    },
    async undo(_ctx, receipt) {
      same<Equal<typeof receipt, number>>(true);
    },
  });
  app.bind(notify, { apply: () => null });

  // @ts-expect-error the result is an integer
  app.bind(quote, async () => "12");
  // @ts-expect-error the input is an order
  app.bind(quote, (_ctx, input: string) => input.length);
  // @ts-expect-error a view has no code
  app.bind(rates, () => undefined);
  // @ts-expect-error an action has handlers
  app.bind(notify, () => null);
  // @ts-expect-error the receipt is null
  app.bind(notify, { apply: () => "sent" });
  // @ts-expect-error the target is text
  app.bind(notify, { apply: (_ctx, _target: number) => null });
  // @ts-expect-error lookup and rules are missing
  app.bind(book, { apply: () => "truck" });
  // @ts-expect-error update is missing
  app.bind(reserve, { apply: () => 1, undo: () => undefined });
  // @ts-expect-error the action declares no lookup
  app.bind(notify, { apply: () => null, lookup: () => null });
  // @ts-expect-error rules are synchronous
  app.bind(book, { apply: () => "truck", lookup: () => "truck", rules: async () => [] });
}
