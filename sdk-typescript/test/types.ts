// What the compiler accepts and refuses. Compiling this file is the test, and nothing runs it.
//
// A line after @ts-expect-error has to be an error, or the compilation fails.
import { application } from "../src/application.js";
import {
  action,
  allocation,
  compute,
  decision,
  observable,
  pool,
  view,
  workflow,
} from "../src/definitions.js";
import { type Effect, type Outcome, measured } from "../src/effects.js";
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
  // @ts-expect-error the grant is called commits
  compute("misspelled", { input: t.text, output: t.text, commit: [book] });
}

const Batch = t.record({ id: t.text, orders: t.list(Order) });
const batches = view("app.batches", { key: "id", row: Batch });
const approvals = view("app.approvals", { key: "admission_id", row: t.record({ outcome: t.text }) });
const price = observable("price", { input: t.text, output: t.integer, version: "1", timeoutMs: 1 });
const slot = allocation("slot", { target: Order, key: ["id", "zone"], limitedBy: [trucks] });
const claim = decision("claim", { over: orders, output: t.text, reads: [rates, approvals], limitedBy: [trucks] });
const greet = decision("greet", { over: orders, output: t.text });
const rank = decision("rank", {
  over: batches,
  output: t.list(t.integer),
  page: { items: "orders", key: "id", limit: 10 },
});
const plan = workflow("plan", {
  over: orders,
  output: t.text,
  reads: [claim, rank],
  observes: [price],
  commits: [reserve, book],
  maintains: [reserve, slot],
});

export function allocationsAndDecisions(): void {
  allocation("applied", { target: Order, appliedBy: book, limitedBy: [trucks] });
  // @ts-expect-error an allocation needs a key or an action that applies it
  allocation("keyless", { target: Order, limitedBy: [trucks] });
  // @ts-expect-error a compound key names fields of the target
  allocation("missing", { target: Order, key: ["id", "missing"], limitedBy: [trucks] });
  // @ts-expect-error an allocation has rules
  allocation("unlimited", { target: Order, key: "id" });
  // @ts-expect-error a decision cannot read the result of a workflow
  decision("early", { over: orders, output: t.text, reads: [ship] });
  // @ts-expect-error a page needs a list as its result
  decision("scalar", { over: batches, output: t.text, page: { items: "orders", key: "id", limit: 1 } });
  // @ts-expect-error the items of a page are a list
  decision("items", { over: batches, output: t.list(t.text), page: { items: "id", key: "id", limit: 1 } });
}

export function requests(): void {
  const app = application("types-2", plan).bindings();

  app.bind(plan, async (ctx, order) => {
    const claimed = await ctx.rows(claim).get(order.id);
    same<Equal<typeof claimed, string | undefined>>(true);
    const ranked = await ctx.items(rank).get(order.id);
    same<Equal<typeof ranked, number | undefined>>(true);
    const needed = await ctx.rows(claim).getOrWait(order.id);
    same<Equal<typeof needed, string>>(true);
    const place = await ctx.items(rank).getOrWait(order.id);
    same<Equal<typeof place, number>>(true);
    const cost = await ctx.observe(price, order.zone);
    same<Equal<typeof cost, number>>(true);
    const held = await ctx.maintain(slot, order);
    same<Equal<typeof held, Order>>(true);
    await ctx.maintain(reserve, order, 60_000);

    const truck = await ctx.declare.commit(book, order);
    same<Equal<typeof truck, Effect<string>>>(true);
    const question = await ctx.declare.observe(price, order.zone);
    const both = await ctx.all(truck, question);
    same<Equal<typeof both, [string, number]>>(true);
    const known = await truck.outcome();
    same<Equal<typeof known, Outcome<string> | undefined>>(true);

    // @ts-expect-error a decision with a page has a result for each item
    await ctx.rows(rank).get(order.id);
    // @ts-expect-error a decision without a page has one result
    await ctx.items(claim).get(order.id);
    // @ts-expect-error only an action that the workflow also commits can stay for good
    await ctx.maintain(slot, order, 60_000);
    // @ts-expect-error await each declare before all
    await ctx.all(ctx.declare.commit(book, order));
    // @ts-expect-error a time is a Date
    await ctx.sleepUntil(5_000);
    return both[0];
  });
}

export function providersAndDecisions(): void {
  const app = application("types-3", claim, greet, price, slot).bindings();
  const rules = () => [];

  app.bind(claim, {
    async handle(ctx, order) {
      const rate = await ctx.rows(rates).get(order.zone);
      same<Equal<typeof rate, Rate | undefined>>(true);
      // @ts-expect-error a decision only reads
      void ctx.commit;
      return {
        result: "yes",
        otherwise: "no",
        deadline: new Date(),
        review: { view: approvals, accept: "yes", release: { no: "rejected" } },
      };
    },
    rules: (order) => [trucks.take("all", order.boxes)],
  });
  app.bind(greet, { handle: () => ({ result: "yes" }) });
  app.bind(price, { handle: async (zone) => measured(zone.length, 1) });
  app.bind(slot, { rules });

  // @ts-expect-error the rules can refuse, so the decision needs another result
  app.bind(claim, { handle: () => ({ result: "yes" }), rules });
  // @ts-expect-error nothing can refuse this decision
  app.bind(greet, { handle: () => ({ result: "yes", otherwise: "no" }) });
  // @ts-expect-error the decision has no limitedBy
  app.bind(greet, { handle: () => ({ result: "yes" }), rules });
  // @ts-expect-error the answer is an integer
  app.bind(price, { handle: () => "12" });
  // @ts-expect-error the runtime carries out an allocation itself
  app.bind(slot, { rules, apply: () => ({}) });
}

export function contexts(): void {
  const app = application("types-1", ship).bindings();

  app.bind(quote, async (ctx, order) => {
    same<Equal<typeof order, Order>>(true);
    const rate = await ctx.rows(rates).get(order.zone);
    same<Equal<typeof rate, Rate | undefined>>(true);

    // @ts-expect-error the compute does not list this view
    await ctx.rows(orders).get(order.id);
    // @ts-expect-error a view with the same row is still another view
    await ctx.rows(archivedRates).get(order.zone);
    // @ts-expect-error a key is text
    await ctx.rows(rates).get(order.boxes);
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
