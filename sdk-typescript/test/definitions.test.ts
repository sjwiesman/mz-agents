// Tests of definitions, artifacts and bindings. They need the Wasm module, and no database or network.
import assert from "node:assert/strict";
import { test } from "node:test";
import { type Bindings, application, resolveBindings } from "../src/application.js";
import {
  type Pool,
  action,
  allocation,
  compute,
  counter,
  decision,
  observable,
  pool,
  view,
  workflow,
} from "../src/definitions.js";
import { measured } from "../src/effects.js";
import type { ProviderContext } from "../src/handlers.js";
import { Core } from "../src/internal/core.js";
import { argumentsSchema, schemaOf, t } from "../src/schema.js";
import { ScriptedHost } from "./scripted-host.js";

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

const ORDER = '{"boxes":3,"id":"A","zone":"north"}';
const ctx: ProviderContext = {
  operation: "op-1",
  owner: "ship:A",
  key: "A",
  signal: new AbortController().signal,
};
const core = new Core();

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

function boundShipping(): Bindings {
  return shipping
    .bindings()
    .bind(quote, async (ctx, order) => {
      const rate = await ctx.rows(rates).get(order.zone);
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

function functionOf(app: Bindings, name: string) {
  const found = resolveBindings(app).functions.get(name);
  assert.ok(found, name);
  return found;
}

function actionOf(app: Bindings, name: string) {
  const found = resolveBindings(app).actions.get(name);
  assert.ok(found, name);
  return found;
}

test("the shipping artifact has the portable declarations", () => {
  const expected = core.build({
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
  const expected = core.build({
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

test("allocations, observables, decisions and counters reach the artifact", () => {
  const Slot = t.record({ dock: t.text, load: t.text });
  const Batch = t.record({ id: t.text, orders: t.list(Order) });
  const batches = view("app.batches", { key: "id", row: Batch });
  const docks = pool("docks", { limit: 2 });
  const attempts = counter("attempts", { windowMs: 60_000 });

  const reserve = allocation("reserve", { target: Slot, key: ["dock", "load"], limitedBy: [docks], waitForRoom: true });
  const pay = action("pay", { target: Order, receipt: t.text, key: "id", timeoutMs: 1_000 });
  const allot = allocation("allot", { target: Order, appliedBy: pay, limitedBy: [trucks] });
  const charge = action("charge", { target: Order, receipt: t.text, key: "id", timeoutMs: 1_000, compensable: true });
  const price = observable("price", { input: t.text, output: t.integer, version: "2", ttlMs: 500, timeoutMs: 1_000 });
  const claim = decision("claim", { over: orders, output: t.text, reads: [rates], limitedBy: [trucks, attempts] });
  const rank = decision("rank", {
    over: batches,
    output: t.list(t.integer),
    page: { items: "orders", key: "id", limit: 10 },
  });
  const plan = workflow("plan", {
    over: orders,
    output: t.text,
    reads: [claim, rank],
    commits: [allot, charge],
    maintains: [reserve],
  });
  const ask = compute("ask", { input: t.text, output: t.integer, observes: [price] });

  const slot = schemaOf(Slot);
  const expected = core.build({
    version: 1,
    build: "docks-1",
    views: [
      { name: "app.batches", keyColumn: "id", row: schemaOf(Batch) },
      { name: "app.orders", keyColumn: "id", row: orderSchema },
      { name: "app.rates", keyColumn: "zone", row: schemaOf(Rate) },
    ],
    pools: [
      { name: "docks", fixed: 2 },
      { name: "trucks", fixed: 5 },
    ],
    counters: [{ name: "attempts", windowMs: 60_000 }],
    functions: [
      { name: "ask", compute: { args: argumentsSchema(t.text) }, result: integer, observes: ["price"] },
      { name: "claim", decision: { over: "app.orders", rules: {} }, result: text, views: ["app.rates"] },
      {
        name: "plan",
        workflow: { over: "app.orders" },
        result: text,
        outputs: ["claim", "rank"],
        commit: ["allot", "charge"],
        maintain: ["reserve"],
      },
      {
        name: "rank",
        decision: { over: "app.batches", page: { items: "orders", key: "id", limit: 10 } },
        result: schemaOf(t.list(t.integer)),
      },
    ],
    actions: [
      {
        name: "allot",
        target: orderSchema,
        identity: { fields: ["id"] },
        allocation: { appliedBy: "pay", rules: {} },
      },
      {
        name: "charge",
        target: orderSchema,
        identity: { fields: ["id"] },
        provider: { receipt: text, timeoutMs: 1_000, compensate: true },
      },
      {
        name: "pay",
        target: orderSchema,
        identity: { fields: ["id"] },
        provider: { receipt: text, timeoutMs: 1_000 },
      },
      {
        name: "reserve",
        target: slot,
        identity: { fields: ["dock", "load"] },
        allocation: { rules: { wait: true } },
      },
    ],
    observables: [
      { name: "price", version: "2", args: argumentsSchema(t.text), result: integer, timeoutMs: 1_000, ttlMs: 500 },
    ],
  });
  // The application finds everything else through these.
  assert.equal(application("docks-1", plan, ask).build().fingerprint, expected.fingerprint);
});

test("different definitions cannot share a name", () => {
  const sameName = view("app.rates", { key: "zone", row: Rate });
  assert.throws(() => application("twice", rates, sameName), /two different definitions .* view app\.rates/);
  // The runtime calls every kind of function by name.
  const sameCompute = compute("ship", { input: t.text, output: t.text });
  assert.throws(() => application("twice", ship, sameCompute), /compute ship/);
  const sameDecision = decision("ship", { over: orders, output: t.text });
  assert.throws(() => application("twice", ship, sameDecision), /decision ship/);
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

  const Batch = t.record({ orders: t.list(Order) });
  const paged = (limit: number) =>
    decision("paged", {
      over: view("app.batches", { key: "id", row: Batch }),
      output: t.list(t.text),
      page: { items: "orders", key: "id", limit },
    });
  assert.throws(() => paged(0), RangeError);
  // The messages of the core have 32 bits for it.
  assert.throws(() => paged(2 ** 32), RangeError);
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

test("handlers match what the definition declares, even without the compiler", () => {
  const apply = () => "truck";
  const rules = () => [];
  // @ts-expect-error lookup is missing
  assert.throws(() => shipping.bindings().bind(book, { apply, rules }), /needs the lookup handler/);
  // @ts-expect-error rules is missing
  assert.throws(() => shipping.bindings().bind(book, { apply, lookup: apply }), /needs the rules handler/);
  // @ts-expect-error undo is not declared
  assert.throws(() => shipping.bindings().bind(book, { apply, lookup: apply, rules, undo: apply }), /not declare its undo/);
  // @ts-expect-error apply is missing
  assert.throws(() => shipping.bindings().bind(book, { lookup: apply, rules }), /needs the apply handler/);
  // @ts-expect-error an action has handlers
  assert.throws(() => shipping.bindings().bind(book, apply), /needs an object/);
  // @ts-expect-error a compute is a function
  assert.throws(() => shipping.bindings().bind(quote, { apply }), /needs a function/);

  const reserve = allocation("reserve", { target: t.text, key: "self", limitedBy: [trucks] });
  const claim = decision("claim", { over: orders, output: t.text });
  const claims = application("claims-1", reserve, claim);
  // @ts-expect-error the runtime carries out an allocation itself
  assert.throws(() => claims.bindings().bind(reserve, { apply, rules }), /not declare its apply/);
  // @ts-expect-error the decision has no limitedBy
  assert.throws(() => claims.bindings().bind(claim, { handle: () => ({ result: "" }), rules }), /not declare its rules/);
});

test("a function runs with its input and typed requests", async () => {
  const app = boundShipping();
  assert.equal(resolveBindings(app).application, shipping);

  const quoting = new ScriptedHost({ value: '{"price":4}' });
  const quoted = await functionOf(app, "quote").run(quoting, `[${ORDER}]`);
  assert.deepEqual(quoted(), { complete: { result: "12" } });
  assert.deepEqual(quoting.asked, [{ read: { source: "app.rates", key: "north", required: false } }]);

  const host = new ScriptedHost({ value: "12" }, { handle: "1" }, { results: ['"truck-1"'] });
  const shipped = await functionOf(app, "ship").run(host, ORDER);
  assert.deepEqual(shipped(), { complete: { result: '"truck-1/12"' } });
  assert.deepEqual(host.asked, [
    { call: { fn: "quote", args: `[${ORDER}]`, freeze: false } },
    { declare: { action: "book", target: ORDER } },
    { wait: { handles: ["1"] } },
  ]);

  await assert.rejects(functionOf(app, "quote").run(new ScriptedHost({}), `[${ORDER}]`), /no rate/);
});

test("a function cannot use a definition of another application", async () => {
  // It has the same type as the view that the compute lists, so only its identity differs.
  const lookalike = view("app.rates", { key: "zone", row: Rate });
  const app = application("compute-1", quote)
    .bindings()
    .bind(quote, async (ctx, order) => (await ctx.rows(lookalike).get(order.zone))?.price ?? 0);
  const host = new ScriptedHost();
  await assert.rejects(functionOf(app, "quote").run(host, `[${ORDER}]`), /view app\.rates is not a definition/);
  assert.deepEqual(host.asked, []);
});

test("a decision ends with its proposal as JSON", async () => {
  const approvals = view("app.approvals", { key: "admission_id", row: t.record({ outcome: t.text }) });
  const claim = decision("claim", { over: orders, output: t.text, reads: [approvals], limitedBy: [trucks] });
  const app = application("claims-1", claim)
    .bindings()
    .bind(claim, {
      handle: (_ctx, order) => ({
        result: `for ${order.id}`,
        otherwise: "full",
        deadline: new Date(5_000),
        review: { view: approvals, accept: "yes", release: { no: "rejected", expired: "late" }, timeoutMs: 1_000 },
      }),
      rules: (order) => [trucks.take("all", order.boxes)],
    });
  const claimed = functionOf(app, "claim");
  const finish = await claimed.run(new ScriptedHost(), ORDER);
  assert.deepEqual(finish(), {
    decide: {
      result: '"for A"',
      otherwise: '"full"',
      deadlineMs: 5_000,
      pending: {
        source: "app.approvals",
        accept: "yes",
        release: { no: '"rejected"', expired: '"late"' },
        timeoutMs: 1_000,
      },
    },
  });
  assert.deepEqual(claimed.rules(core, ORDER), {
    rules: [{ take: { pool: "trucks", key: "all", units: { constant: 3 } } }],
  });
});

test("each provider job runs its handler", async () => {
  const booked = actionOf(boundShipping(), "book");
  const applied = await booked.run(core, { kind: "APPLY", target: ORDER }, ctx);
  assert.equal(applied.toJson(), '"truck-A-3"');
  assert.equal(applied.usage, undefined);
  assert.equal((await booked.run(core, { kind: "LOOKUP", target: ORDER }, ctx)).toJson(), '"found-op-1"');
  await assert.rejects(booked.run(core, { kind: "UNDO", receipt: '"truck"' }, ctx), /has no undo handler/);

  // Handlers can be methods of an object with state.
  class Desk {
    readonly undone: number[] = [];
    apply = async () => measured(1, 7);
    update(_ctx: ProviderContext, receipt: number, target: string) {
      return receipt + target.length + this.undone.length;
    }
    async undo(_ctx: ProviderContext, receipt: number) {
      this.undone.push(receipt);
      return "ignored";
    }
  }
  const desk = new Desk();
  const held = actionOf(holding.bindings().bind(hold, desk).bind(keep, () => true), "hold");
  const measuredHold = await held.run(core, { kind: "APPLY", target: '"AB"' }, ctx);
  assert.equal(measuredHold.toJson(), "1");
  assert.equal(measuredHold.usage, 7);
  assert.equal((await held.run(core, { kind: "UPDATE", receipt: "1", target: '"AB"' }, ctx)).toJson(), "3");
  assert.equal((await held.run(core, { kind: "UNDO", receipt: "3" }, ctx)).toJson(), "null");
  assert.deepEqual(desk.undone, [3]);
  assert.throws(() => held.rules(core, '"A"'), /has no rules handler/);
});

test("the reversal of a commit prefers compensate over undo", async () => {
  const calls: string[] = [];
  const options = { target: t.text, receipt: t.text, key: "self", timeoutMs: 1_000, undoable: true } as const;
  const both = action("both", { ...options, compensable: true });
  const only = action("only", options);
  const apply = () => "receipt";
  const app = application("reversals-1", both, only)
    .bindings()
    .bind(both, { apply, undo: () => calls.push("undo"), compensate: () => calls.push("compensate") })
    .bind(only, { apply, undo: () => calls.push("only undo") });
  for (const name of ["both", "only"]) {
    const reversed = await actionOf(app, name).run(core, { kind: "REVERSE", receipt: '"receipt"' }, ctx);
    assert.equal(reversed.toJson(), "null");
  }
  assert.deepEqual(calls, ["compensate", "only undo"]);
});

test("rules use only what limitedBy lists", () => {
  assert.deepEqual(actionOf(boundShipping(), "book").rules(core, ORDER), {
    rules: [{ take: { pool: "trucks", key: "all", units: { constant: 3 } } }],
  });

  const bound = (rules: () => ReturnType<Pool["take"]>[]) => {
    const app = application("book-1", book).bindings();
    app.bind(book, { apply: () => "truck", lookup: () => "truck", rules });
    return actionOf(app, "book");
  };
  const other = pool("trucks", { limit: 5 });
  assert.throws(() => bound(() => [other.take("all", 1)]).rules(core, ORDER), /limitedBy does not list pool trucks/);
  // @ts-expect-error rules are synchronous
  assert.throws(() => bound(async () => []).rules(core, ORDER), /has to return a list/);
});
