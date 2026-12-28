// Tests of the contexts: what each method asks the core, and what it makes of the answer.
//
// They need the Wasm module, which reads and writes the values.
import assert from "node:assert/strict";
import { test } from "node:test";
import { type RequireKnown, createContext, createReadContext } from "../src/context.js";
import { type Grants, action, compute, decision, observable, view, workflow } from "../src/definitions.js";
import { ObservationFailed, Refused, Unknown } from "../src/effects.js";
import type { Context, ReadContext } from "../src/handlers.js";
import type { Resume } from "../src/internal/wire.js";
import { t } from "../src/schema.js";
import { ScriptedHost } from "./scripted-host.js";

const Order = t.record({ id: t.text, boxes: t.integer });
const Batch = t.record({ id: t.text, orders: t.list(Order) });

const orders = view("app.orders", { key: "id", row: Order });
const batches = view("app.batches", { key: "id", row: Batch });
const rates = view("app.rates", { key: "zone", row: t.record({ price: t.integer }) });
const quote = compute("quote", { input: Order, output: t.integer });
const route = compute("route", { input: t.arguments({ from: t.text, to: t.text }), output: t.text });
const price = observable("price", { input: t.text, output: t.integer, version: "1", timeoutMs: 1_000 });
const book = action("book", { target: Order, receipt: t.text, key: "id", timeoutMs: 1_000 });
const hold = action("hold", { target: t.text, receipt: t.integer, key: "self", timeoutMs: 1_000, undoable: true });
const pack = workflow("pack", { over: orders, output: t.text });
const claim = decision("claim", { over: orders, output: t.text, reads: [rates] });
const rank = decision("rank", {
  over: batches,
  output: t.list(t.integer),
  page: { items: "orders", key: "id", limit: 10 },
});
const ship = workflow("ship", {
  over: orders,
  output: t.text,
  reads: [rates, pack, claim, rank],
  calls: [quote, route],
  observes: [price],
  commits: [book, hold],
  maintains: [hold],
});

const order = { id: "A", boxes: 3 };
const ORDER = '{"boxes":3,"id":"A"}';

const anyKnown: RequireKnown = () => {};

/** The context of a function, with the types that its definition gives it. */
function contextOf<G extends Grants>(
  _definition: { readonly grants: G },
  host: ScriptedHost,
  requireKnown = anyKnown,
): Context<G> {
  return createContext(host, requireKnown) as Context<G>;
}

test("a read returns the typed row or result, or undefined", async () => {
  const host = new ScriptedHost({ value: '{"price": 4}' }, {}, { value: '"boxed"' }, { value: '"yes"' }, { value: "7" });
  const ctx = contextOf(ship, host);
  assert.deepEqual(await ctx.rows(rates).get("West"), { price: 4 });
  assert.equal(await ctx.rows(rates).get("East"), undefined);
  assert.equal(await ctx.rows(pack).get("A"), "boxed");
  assert.equal(await ctx.rows(claim).get("A"), "yes");
  assert.equal(await ctx.items(rank).get("A"), 7);
  assert.deepEqual(host.asked, [
    { read: { source: "app.rates", key: "West", required: false } },
    { read: { source: "app.rates", key: "East", required: false } },
    { read: { source: "@pack", key: "A", required: false } },
    { read: { source: "@claim", key: "A", required: false } },
    { read: { source: "@rank", key: "A", required: false } },
  ]);
});

test("a row that a function waits for is a required read", async () => {
  const host = new ScriptedHost({ value: '{"price":4}' }, { value: "7" });
  const ctx = contextOf(ship, host);
  assert.deepEqual(await ctx.rows(rates).getOrWait("West"), { price: 4 });
  assert.equal(await ctx.items(rank).getOrWait("A"), 7);
  assert.deepEqual(host.asked, [
    { read: { source: "app.rates", key: "West", required: true } },
    { read: { source: "@rank", key: "A", required: true } },
  ]);
});

test("a read that cannot work asks nothing", async () => {
  const host = new ScriptedHost();
  const ctx = contextOf(ship, host);
  // The core would replace half of a surrogate pair and read another key.
  await assert.rejects(ctx.rows(rates).get("\ud800"), /valid Unicode/);
  // @ts-expect-error a decision with a page has a result for each item
  assert.throws(() => ctx.rows(rank), /use items/);
  // @ts-expect-error a decision without a page has one result
  assert.throws(() => ctx.items(claim), /use rows/);
  assert.deepEqual(host.asked, []);
});

test("a call passes a list of arguments, and freeze marks it", async () => {
  const host = new ScriptedHost({ value: "12" }, { value: '"I-90"' });
  const ctx = contextOf(ship, host);
  assert.equal(await ctx.call(quote, order), 12);
  assert.equal(await ctx.freeze(route, { from: "Boston", to: "Albany" }), "I-90");
  assert.deepEqual(host.asked, [
    { call: { fn: "quote", args: `[${ORDER}]`, freeze: false } },
    { call: { fn: "route", args: '["Boston","Albany"]', freeze: true } },
  ]);
});

test("a direct request declares and waits", async () => {
  const host = new ScriptedHost(
    { handle: "1" },
    { results: ['"truck-1"'] },
    { handle: "2" },
    { results: ["5"] },
    { handle: "3" },
    { results: ["9"] },
  );
  const ctx = contextOf(ship, host);
  assert.equal(await ctx.commit(book, order), "truck-1");
  assert.equal(await ctx.maintain(hold, "A", 60_000), 5);
  assert.equal(await ctx.observe(price, "West"), 9);
  assert.deepEqual(host.asked, [
    { declare: { action: "book", target: ORDER } },
    { wait: { handles: ["1"] } },
    { declare: { action: "hold", target: '"A"', maintain: true, promoteAfterMs: 60_000 } },
    { wait: { handles: ["2"] } },
    { observe: { name: "price", args: '["West"]' } },
    { wait: { handles: ["3"] } },
  ]);
});

test("declared requests are waited for together, each with its own type", async () => {
  const host = new ScriptedHost(
    { handle: "1" },
    { handle: "2" },
    { handle: "3" },
    { results: ['"truck-1"', "5", "9"] },
    { results: ["5"] },
  );
  const ctx = contextOf(ship, host);
  const truck = await ctx.declare.commit(book, order);
  const held = await ctx.declare.maintain(hold, "A");
  const cost = await ctx.declare.observe(price, "West");
  const [number, space, units] = await ctx.all(truck, held, cost);
  assert.equal(number.toUpperCase(), "TRUCK-1");
  assert.equal(space + units, 14);
  // The core keeps an outcome, so a later wait gets it again.
  assert.equal(await held.wait(), 5);
  assert.deepEqual(host.asked.slice(3), [{ wait: { handles: ["1", "2", "3"] } }, { wait: { handles: ["2"] } }]);

  const idle = new ScriptedHost();
  assert.deepEqual(await contextOf(ship, idle).all(), []);
  assert.deepEqual(idle.asked, []);
});

test("an outcome tells what is known without waiting", async () => {
  const host = new ScriptedHost(
    { handle: "1" },
    {},
    { answer: { terminal: "result", result: '"truck-1"' } },
    { answer: { terminal: "refusal", refusal: "full" } },
    { answer: { terminal: "unknown", unknown: "lost" } },
  );
  const truck = await contextOf(ship, host).declare.commit(book, order);
  assert.equal(await truck.outcome(), undefined);
  assert.deepEqual(await truck.outcome(), { kind: "returned", result: "truck-1" });
  assert.deepEqual(await truck.outcome(), { kind: "refused", reason: "full" });
  assert.deepEqual(await truck.outcome(), { kind: "unknown", reason: "lost" });
  assert.deepEqual(host.asked.slice(1), Array(4).fill({ inspect: { handle: "1" } }));
});

test("each failure of a wait has its own error", async () => {
  const failing = (reply: Partial<Resume>) =>
    contextOf(ship, new ScriptedHost({ handle: "1" }, reply));

  await assert.rejects(failing({ refusal: "full" }).commit(book, order), (error: unknown) => {
    assert.ok(error instanceof Refused && !(error instanceof ObservationFailed));
    assert.equal(error.message, "full");
    return true;
  });
  await assert.rejects(failing({ refusal: "no price", observationFailed: true }).observe(price, "West"), ObservationFailed);
  await assert.rejects(failing({ unknown: "lost" }).commit(book, order), Unknown);
});

test("all takes only the requests of its own run", async () => {
  const other = await contextOf(ship, new ScriptedHost({ handle: "1" })).declare.commit(book, order);
  const host = new ScriptedHost({ handle: "1" });
  const ctx = contextOf(ship, host);
  await assert.rejects(ctx.all(other), /this run of the function/);
  // @ts-expect-error the promise of a handle is not a handle
  await assert.rejects(ctx.all(ctx.declare.commit(book, order)), /Await each declare/);
  assert.equal(host.asked.length, 1);
});

test("the time comes from the core", async () => {
  const host = new ScriptedHost({ readAtMs: "1735689600000" }, {});
  const ctx = contextOf(ship, host);
  const now = await ctx.readAt();
  assert.equal(now.toISOString(), "2025-01-01T00:00:00.000Z");
  await ctx.sleepUntil(new Date(now.getTime() + 1_000));
  await assert.rejects(ctx.sleepUntil(new Date(NaN)), /valid Date/);
  assert.deepEqual(host.asked, [{ clock: {} }, { sleep: { deadlineMs: 1_735_689_601_000 } }]);
});

test("every method refuses a definition that is not known", async () => {
  const host = new ScriptedHost();
  const ctx = contextOf(ship, host, ({ name }) => {
    throw new TypeError(`${name} is foreign`);
  });
  assert.throws(() => ctx.rows(rates), /app\.rates is foreign/);
  assert.throws(() => ctx.items(rank), /rank is foreign/);
  await assert.rejects(ctx.call(quote, order), /quote is foreign/);
  await assert.rejects(ctx.freeze(quote, order), /quote is foreign/);
  await assert.rejects(ctx.commit(book, order), /book is foreign/);
  await assert.rejects(ctx.maintain(hold, "A"), /hold is foreign/);
  await assert.rejects(ctx.observe(price, "West"), /price is foreign/);
  await assert.rejects(ctx.declare.commit(book, order), /book is foreign/);
  assert.deepEqual(host.asked, []);
});

test("a decision can only read, even without the compiler", async () => {
  const host = new ScriptedHost({ value: '{"price":4}' });
  const context = createReadContext(host, anyKnown);
  assert.deepEqual(Object.keys(context).sort(), ["items", "rows"]);
  assert.ok(Object.isFrozen(context));
  const ctx = context as ReadContext<(typeof claim)["grants"]>;
  assert.deepEqual(await ctx.rows(rates).get("West"), { price: 4 });
});
