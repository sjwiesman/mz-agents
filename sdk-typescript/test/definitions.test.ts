// Tests of definitions, artifacts and bindings. They need the Wasm module, and no database or network.
import assert from "node:assert/strict";
import { test } from "node:test";
import { type Operations, application, resolveBindings } from "../src/application.js";
import { action, compute, pool, view, workflow } from "../src/definitions.js";
import type { ProviderContext } from "../src/handlers.js";
import { Core } from "../src/internal/core.js";
import { t } from "../src/schema.js";

const Order = t.record({ id: t.text, zone: t.text, boxes: t.integer });
const Rate = t.record({ price: t.integer });

const orders = view("app.orders", { key: "id", row: Order });
// The row does not have to contain the key column.
const rates = view("app.rates", { key: "zone", row: Rate });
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
const quote = compute("quote", { input: Order, output: t.integer, reads: [rates] });
const ship = workflow("ship", { over: orders, output: t.text, calls: [quote], commits: [book] });
const shipping = application("shipping-1", ship);

const hold = action("hold", {
  target: t.text,
  receipt: t.integer,
  key: "self",
  timeoutMs: 1_000,
  updatable: true,
  undoable: true,
});
const keep = workflow("keep", { over: orders, output: t.boolean, maintains: [hold] });
const holding = application("holding-1", keep);

const order = { id: "A", zone: "north", boxes: 3 };
const ctx: ProviderContext = {
  operation: "op-1",
  owner: "ship:A",
  key: "A",
  signal: new AbortController().signal,
};

const text = { root: { text: {} } };
const integer = { root: { integer: {} } };
const orderSchema = {
  root: {
    record: {
      fields: [
        { name: "id", type: { text: {} } },
        { name: "zone", type: { text: {} } },
        { name: "boxes", type: { integer: {} } },
      ],
    },
  },
};

/** Operations that fail, except for those that a test replaces. */
function operations(replaced: Partial<Operations>): Operations {
  const unexpected = async () => assert.fail("unexpected operation");
  return { read: unexpected, call: unexpected, commit: unexpected, maintain: unexpected, ...replaced };
}

function boundShipping() {
  return shipping
    .bindings()
    .bind(quote, async (ctx, order) => {
      const rate = await ctx.read(rates, order.zone);
      if (!rate) throw new Error("the zone has no rate");
      return rate.price * order.boxes;
    })
    .bind(ship, async (ctx, order) => {
      const price = await ctx.call(quote, order);
      return `${await ctx.commit(book, order)}/${price}`;
    })
    .bind(book, {
      apply: (ctx, target) => `truck-${ctx.key}-${target.boxes}`,
      lookup: async (ctx) => `found-${ctx.operation}`,
      rules: (order) => [trucks.take("all", order.boxes)],
    });
}

test("the shipping artifact has the portable declarations", () => {
  const expected = new Core().build({
    version: 1,
    build: "shipping-1",
    views: [
      { name: "app.orders", keyColumn: "id", row: orderSchema },
      {
        name: "app.rates",
        keyColumn: "zone",
        row: { root: { record: { fields: [{ name: "price", type: { integer: {} } }] } } },
      },
    ],
    pools: [{ name: "trucks", fixed: 5 }],
    functions: [
      {
        name: "quote",
        compute: { args: { root: { tuple: { items: [orderSchema.root] } } } },
        result: integer,
        views: ["app.rates"],
      },
      { name: "ship", workflow: { over: "app.orders" }, result: text, calls: ["quote"], commit: ["book"] },
    ],
    actions: [
      {
        name: "book",
        target: orderSchema,
        identity: { fields: ["id"] },
        provider: { receipt: text, timeoutMs: 5_000, lookupMs: 30_000, rules: { reserveAfterMs: 0 } },
      },
    ],
  });
  const built = shipping.build();
  assert.equal(built.fingerprint, expected.fingerprint);
  assert.deepEqual(built.artifact, expected.artifact);
  // Neither the order nor a repeated mention of a definition matters.
  assert.equal(application("shipping-1", trucks, book, ship, quote).build().fingerprint, built.fingerprint);
});

test("a maintained action declares its handlers and can be its own key", () => {
  const expected = new Core().build({
    version: 1,
    build: "holding-1",
    views: [{ name: "app.orders", keyColumn: "id", row: orderSchema }],
    functions: [
      {
        name: "keep",
        workflow: { over: "app.orders" },
        result: { root: { scalar: "BOOLEAN" } },
        maintain: ["hold"],
      },
    ],
    actions: [
      {
        name: "hold",
        target: text,
        identity: { fields: [] },
        provider: { receipt: integer, timeoutMs: 1_000, update: true, undo: true },
      },
    ],
  });
  assert.equal(holding.build().fingerprint, expected.fingerprint);
});

test("different definitions cannot share a name", () => {
  const sameName = view("app.rates", { key: "zone", row: Rate });
  assert.throws(() => application("twice", rates, sameName), /two different definitions .* view app\.rates/);
  // The runtime calls both computes and workflows by name.
  const sameFunction = compute("ship", { input: t.text, output: t.text });
  assert.throws(() => application("twice", ship, sameFunction), /compute ship/);
  // A pool and an action do not get in each other's way.
  application("apart", pool("book", { limit: 1 }), book).build();
});

test("the core checks the declarations as a whole", () => {
  const booking = compute("booking", { input: Order, output: t.text, commits: [book] });
  const caller = workflow("caller", { over: orders, output: t.text, calls: [booking] });
  assert.throws(() => application("invalid", caller).build(), /list the actions of booking/);
  assert.throws(() => application("invalid", view("orders", { key: "id", row: Order })).build(), /schema\.relation/);
});

test("definitions are immutable and need whole numbers", () => {
  const reads = [rates];
  const copied = compute("copied", { input: t.text, output: t.text, reads });
  reads.pop();
  assert.deepEqual(copied.grants.reads, [rates]);
  for (const value of [Order, orders, trucks, book, book.capabilities, copied, copied.grants, copied.grants.reads]) {
    assert.ok(Object.isFrozen(value));
  }

  const required = { target: Order, receipt: t.text, key: "id" } as const;
  assert.throws(() => action("fraction", { ...required, timeoutMs: 0.5 }), RangeError);
  assert.throws(() => action("never", { ...required, timeoutMs: 1, lookupMs: 0 }), RangeError);
  assert.throws(() => action("reserve", { ...required, timeoutMs: 1, reserveAfterMs: 1 }), /needs limitedBy/);
  assert.throws(() => pool("negative", { limit: -1 }), RangeError);
  assert.throws(() => trucks.take("all", 1.5), RangeError);
});

test("every definition gets its code exactly once", () => {
  assert.throws(() => resolveBindings(shipping.bindings()), /workflow ship, compute quote, action book/);
  assert.throws(() => boundShipping().bind(quote, () => 1), /compute quote is already bound/);
  assert.throws(() => shipping.bindings().bind(hold, { apply: () => 1, update: () => 1, undo: () => {} }), /not a defin/);

  const lookalike = compute("quote", { input: Order, output: t.integer, reads: [rates] });
  assert.throws(() => shipping.bindings().bind(lookalike, () => 1), /not a definition of this application/);
  // Each set of bindings is independent.
  assert.throws(() => resolveBindings(shipping.bindings()), /no code is bound/);
  assert.deepEqual([...resolveBindings(boundShipping()).functions.keys()].sort(), ["quote", "ship"]);
});

test("handlers match what the action declares, even without the compiler", () => {
  const apply = () => "truck";
  const rules = () => [];
  // @ts-expect-error lookup is missing
  assert.throws(() => shipping.bindings().bind(book, { apply, rules }), /needs a lookup handler/);
  // @ts-expect-error rules is missing
  assert.throws(() => shipping.bindings().bind(book, { apply, lookup: apply }), /needs a rules handler/);
  // @ts-expect-error undo is not declared
  assert.throws(() => shipping.bindings().bind(book, { apply, lookup: apply, rules, undo: apply }), /not declare its undo/);
  // @ts-expect-error apply is missing
  assert.throws(() => shipping.bindings().bind(book, { lookup: apply, rules }), /needs an apply handler/);
  // @ts-expect-error an action has handlers
  assert.throws(() => shipping.bindings().bind(book, apply), /needs an object/);
  // @ts-expect-error a compute is a function
  assert.throws(() => shipping.bindings().bind(quote, { apply }), /needs a function/);
});

test("a function runs with its input and typed requests", async () => {
  const { application, functions } = resolveBindings(boundShipping());
  assert.equal(application, shipping);
  const quoted = functions.get("quote");
  const shipped = functions.get("ship");
  assert.ok(quoted && shipped);

  const core = new Core();
  // A compute has a list of arguments and a workflow has a row.
  core.validate(JSON.stringify([order]), quoted.args);
  core.validate(JSON.stringify(order), shipped.args);
  core.validate("12", quoted.result);
  assert.throws(() => core.validate(JSON.stringify(order), quoted.args));

  const requests: unknown[] = [];
  const price = await quoted.invoke(
    [order],
    operations({
      async read(view, key) {
        requests.push([view, key]);
        return { price: 4 };
      },
    }),
  );
  assert.equal(price, 12);

  const result = await shipped.invoke(
    order,
    operations({
      async call(compute, args) {
        requests.push([compute, args]);
        return 12;
      },
      async commit(action, target) {
        requests.push([action, target]);
        return "truck-1";
      },
    }),
  );
  assert.equal(result, "truck-1/12");
  const expected = [
    [rates, "north"],
    [quote, [order]],
    [book, order],
  ];
  assert.deepEqual(requests, expected);

  await assert.rejects(quoted.invoke([order], operations({ read: async () => undefined })), /no rate/);
});

test("a function cannot use a definition of another application", async () => {
  // It has the same type as the view that the compute lists, so only its identity differs.
  const lookalike = view("app.rates", { key: "zone", row: Rate });
  const app = application("compute-1", quote)
    .bindings()
    .bind(quote, async (ctx, order) => (await ctx.read(lookalike, order.zone))?.price ?? 0);
  const quoted = resolveBindings(app).functions.get("quote");
  assert.ok(quoted);
  await assert.rejects(quoted.invoke([order], operations({})), /view app\.rates is not a definition/);
});

test("a maintain reaches its own operation", async () => {
  const app = holding
    .bindings()
    .bind(keep, async (ctx, order) => (await ctx.maintain(hold, order.id)) === 7)
    .bind(hold, { apply: () => 7, update: () => 7, undo: () => undefined });
  const kept = resolveBindings(app).functions.get("keep");
  assert.ok(kept);
  const maintain = async (action: unknown, target: unknown) => {
    assert.equal(action, hold);
    assert.equal(target, "A");
    return 7;
  };
  assert.equal(await kept.invoke(order, operations({ maintain })), true);
});

test("each provider job runs its handler", async () => {
  const booked = resolveBindings(boundShipping()).actions.get("book");
  assert.ok(booked);
  assert.equal(await booked.run({ kind: "APPLY", target: order }, ctx), "truck-A-3");
  assert.equal(await booked.run({ kind: "LOOKUP", target: order }, ctx), "found-op-1");
  await assert.rejects(booked.run({ kind: "UNDO", receipt: "truck" }, ctx), /has no undo handler/);

  // Handlers can be methods of an object with state.
  class Desk {
    readonly undone: number[] = [];
    apply = async () => 1;
    update(_ctx: ProviderContext, receipt: number, target: string) {
      return receipt + target.length + this.undone.length;
    }
    async undo(_ctx: ProviderContext, receipt: number) {
      this.undone.push(receipt);
      return "ignored";
    }
  }
  const desk = new Desk();
  const app = holding.bindings().bind(hold, desk).bind(keep, () => true);
  const held = resolveBindings(app).actions.get("hold");
  assert.ok(held);
  assert.equal(await held.run({ kind: "UPDATE", receipt: 1, target: "AB" }, ctx), 3);
  assert.equal(await held.run({ kind: "UNDO", receipt: 3 }, ctx), null);
  assert.deepEqual(desk.undone, [3]);
  assert.throws(() => held.rules("A"), /has no rules handler/);
});

test("rules take only from the pools of the action", () => {
  const booked = resolveBindings(boundShipping()).actions.get("book");
  assert.ok(booked);
  assert.deepEqual(booked.rules(order), {
    rules: [{ take: { pool: "trucks", key: "all", units: { constant: 3 } } }],
  });

  const bind = (rules: () => ReturnType<typeof trucks.take>[]) => {
    const app = application("book-1", book).bindings();
    app.bind(book, { apply: () => "truck", lookup: () => "truck", rules });
    const bound = resolveBindings(app).actions.get("book");
    assert.ok(bound);
    return bound;
  };
  const other = pool("trucks", { limit: 5 });
  assert.throws(() => bind(() => [other.take("all", 1)]).rules(order), /does not list pool trucks/);
  // @ts-expect-error rules are synchronous
  assert.throws(() => bind(async () => []).rules(order), /has to return a list/);
});
