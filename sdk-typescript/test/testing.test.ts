// Tests of the test kit. They need the Wasm module, and no database or runtime.
import assert from "node:assert/strict";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import {
  type AgentRun,
  type Infer,
  ObservationFailed,
  Refused,
  Retryable,
  type SagaResult,
  Unknown,
  action,
  agent,
  application,
  compute,
  decision,
  loop,
  measured,
  model,
  observable,
  pool,
  saga,
  t,
  view,
  workflow,
} from "../src/index.js";
import { ModelReply, scripted } from "../src/models.js";
import { Reply, type Responder, type TestRequest, type TestRun, WorkerTestKit, on } from "../src/testing.js";

// More than the calls that one job can run.
const MANY = 1_500;

const NOON = new Date("2026-01-01T12:00:00Z");

const Order = t.record({ id: t.text, zone: t.text, boxes: t.integer });
type Order = Infer<typeof Order>;
const Rate = t.record({ price: t.integer });
const Advice = t.record({ text: t.text });

const orders = view("app.orders", { key: "id", row: Order });
const rates = view("app.rates", { key: "zone", row: Rate });
const votes = view("app.votes", { key: "id", row: t.record({ id: t.text, outcome: t.text }) });
const trucks = pool("trucks", { limit: 5 });

const toll = observable("toll", { input: t.text, output: t.integer, version: "1", timeoutMs: 5_000 });
const book = action("book", {
  target: Order,
  receipt: t.text,
  key: "id",
  timeoutMs: 200,
  lookupMs: 1_000,
  updatable: true,
  undoable: true,
  limitedBy: [trucks],
});
const reversible = { target: Order, receipt: t.text, key: "id", timeoutMs: 5_000, compensable: true } as const;
const pick = action("pick", reversible);
const send = action("send", reversible);
const desk = model("desk", { version: "scripted" });

const quote = compute("quote", { input: Order, output: t.integer, reads: [rates] });
const ship = workflow("ship", {
  over: orders,
  output: t.text,
  calls: [quote],
  observes: [toll],
  commits: [book],
});
const agree = workflow("agree", { over: orders, output: t.integer, calls: [quote] });
const need = workflow("need", { over: orders, output: t.text, reads: [rates, votes] });
const remind = workflow("remind", { over: orders, output: t.text, maintains: [book] });
const keep = workflow("keep", { over: orders, output: t.text, maintains: [book], commits: [book] });
const steps = loop("steps", { state: t.integer, input: t.integer });
const count = workflow("count", { over: orders, output: t.integer, loops: [steps] });
const claim = decision("claim", { over: orders, output: t.text, reads: [votes], limitedBy: [trucks] });
const sell = saga("sell", { over: orders, output: t.text, commits: [pick, send] });
const audit = workflow("audit", { over: orders, output: t.text, reads: [sell] });
const advise = agent("advise", {
  over: orders,
  model: desk,
  output: Advice,
  instructions: "Advise.",
  tools: [],
});

const definition = application("kit-1", ship, agree, need, remind, keep, count, claim, sell, audit, advise);

const proposal = {
  result: "won",
  otherwise: "lost",
  deadline: NOON,
  review: {
    view: votes,
    accept: "approved",
    release: { rejected: "no", expired: "late" },
    timeoutMs: 3_600_000,
  },
};

const noRate = new Error("the zone has no rate");

const app = definition
  .bindings()
  .bind(quote, async (ctx, order) => {
    const rate = await ctx.rows(rates).get(order.zone);
    if (!rate) throw noRate;
    return rate.price * order.boxes;
  })
  .bind(ship, async (ctx, order) => {
    const price = await ctx.call(quote, order);
    const truck = await ctx.declare.commit(book, order);
    const cents = await ctx.declare.observe(toll, order.zone);
    try {
      const [number, extra] = await ctx.all(truck, cents);
      return `${number}/${price + extra}`;
    } catch (error) {
      if (error instanceof Refused) return `declined: ${error.message}`;
      throw error;
    }
  })
  .bind(agree, async (ctx, order) => (await ctx.freeze(quote, order)) + 1)
  .bind(need, async (ctx, order) => {
    const known = await ctx.rows(rates).get(order.zone);
    const vote = await ctx.rows(votes).get(order.id);
    // The wait is for the first of two reads.
    const { price } = known ?? (await ctx.rows(rates).getOrWait(order.zone));
    return `${price} ${vote?.outcome ?? "open"}`;
  })
  .bind(remind, async (ctx, order) => {
    await ctx.declare.maintain(book, order);
    await ctx.sleepUntil(NOON);
    return `at ${(await ctx.readAt()).toISOString()}`;
  })
  .bind(keep, (ctx, order) => ctx.maintain(book, order, 60_000))
  .bind(steps, (_ctx, position, state, limit) => ({ stop: position + 1 === limit, state: state + 1 }))
  .bind(count, (ctx, order) => ctx.loop(steps, 0, order.boxes))
  .bind(claim, {
    rules: (order) => [trucks.take("all", order.boxes)],
    handle: () => proposal,
  })
  .bind(sell, async (ctx, order) => {
    await ctx.commit(pick, order);
    return await ctx.commit(send, order);
  })
  .bind(audit, async (ctx, order) => {
    const sold = await ctx.rows(sell).get(order.id);
    return sold?.status === "succeeded" ? sold.value : "open";
  })
  .bind(advise, { prompt: (order) => `Advise on ${order.id}` })
  .bind(desk, {
    adapter: scripted(() => {
      throw new Error("the responder answers for a model");
    }),
  })
  .bind(toll, {
    handle(zone) {
      if (zone === "west") return 3;
      // The compiler accepts a fraction.
      if (zone === "broken") return 0.5;
      throw new ObservationFailed("no toll");
    },
  })
  .bind(book, {
    rules: (order) => [trucks.take("all", order.boxes)],
    async apply(ctx, order) {
      switch (order.zone) {
        case "full":
          throw new Refused("full");
        case "busy":
          throw new Retryable("busy");
        case "broken":
          throw new Error("secret");
        case "slow":
          await delay(60_000, undefined, { signal: ctx.signal });
          return "late";
        case "free":
          return `truck-${ctx.key}`;
        default:
          return measured(`truck-${ctx.key}`, order.boxes);
      }
    },
    update: (ctx, receipt, order) => `${receipt}+${ctx.key}${order.boxes}`,
    lookup(ctx) {
      if (ctx.key === "B") throw new Unknown("not listed");
      return `found ${ctx.key}`;
    },
    undo(ctx, receipt) {
      if (receipt !== `truck-${ctx.key}`) throw new Refused("not booked");
    },
  })
  .bind(pick, {
    apply: () => "",
    compensate(ctx, receipt) {
      if (ctx.key !== "A" || receipt !== "picked") throw new Refused(`${ctx.key} has ${receipt}`);
    },
  })
  .bind(send, { apply: () => "", compensate: () => {} });

const kit = WorkerTestKit.of(app);

const order: Order = { id: "A", zone: "west", boxes: 2 };
const to = (zone: string): Order => ({ ...order, zone });

/** Has the rate and the toll of the zone west, and says this about a booking. */
const booking = (reply: Reply): WorkerTestKit =>
  kit.answering(
    on.read(rates, (zone) => (zone === "west" ? { price: 4 } : undefined)),
    on.observe(toll, () => 3),
    on.commit(book, () => reply),
  );

test("the kit reports each end of an action", async (context) => {
  // The worker logs the error of the broken handler.
  context.mock.method(console, "error", () => {});
  assert.deepEqual(await kit.apply(book, order), { kind: "returned", result: "truck-A", usage: 2 });
  assert.deepEqual(await kit.apply(book, to("free")), { kind: "returned", result: "truck-A" });
  assert.deepEqual(await kit.apply(book, to("full")), { kind: "refused", reason: "full" });
  assert.deepEqual(await kit.apply(book, to("busy")), { kind: "retryable", reason: "busy" });
  // The core words these, and the message of the error stays in the worker.
  assert.deepEqual(await kit.apply(book, to("broken")), { kind: "unknown", reason: "the provider failed" });
  assert.deepEqual(await kit.apply(book, to("slow")), {
    kind: "unknown",
    reason: "no answer within 0.2 seconds",
  });
});

test("the kit calls updates, lookups, undos and compensations", async () => {
  assert.deepEqual(await kit.update(book, order, "old"), { kind: "returned", result: "old+A2" });
  assert.deepEqual(await kit.lookup(book, order), { kind: "returned", result: "found A" });
  assert.deepEqual(await kit.lookup(book, { ...order, id: "B" }), { kind: "unknown", reason: "not listed" });
  assert.deepEqual(await kit.undo(book, order, "truck-A"), { kind: "returned", result: null });
  assert.deepEqual(await kit.undo(book, order, "truck-B"), { kind: "refused", reason: "not booked" });
  assert.deepEqual(await kit.compensate(pick, order, "picked"), { kind: "returned", result: null });
  assert.deepEqual(await kit.compensate(pick, order, "lost"), { kind: "refused", reason: "A has lost" });
  // @ts-expect-error The action declares no lookup.
  await assert.rejects(kit.lookup(pick, order), /no such handler/);
});

test("the kit asks an observable", async () => {
  assert.deepEqual(await kit.observe(toll, "west"), { kind: "returned", result: 3 });
  assert.deepEqual(await kit.observe(toll, "east"), { kind: "refused", reason: "no toll" });
});

test("an invalid observation rejects", async (context) => {
  context.mock.method(console, "error", () => {});
  await assert.rejects(kit.observe(toll, "broken"));
});

test("the kit answers what a function asks for", async () => {
  const run = await booking(Reply.json(' "truck-7" ')).run(ship, order);
  assert.equal(run.result(), "truck-7/11");
  assert.deepEqual(run.requests, [
    { kind: "read", source: rates, key: "west" },
    { kind: "commit", action: book, target: order },
    { kind: "observe", observable: toll, input: "west" },
  ]);
  assert.equal((await booking(Reply.refused("full")).run(ship, order)).result(), "declined: full");
  assert.equal((await booking(Reply.pending()).run(quote, order)).result(), 8);
});

test("the kit says why a function did not finish", async () => {
  const waiting = await kit.run(ship, order);
  assert.deepEqual(waiting.end, { kind: "waiting" });
  assert.deepEqual(waiting.requests, [{ kind: "read", source: rates, key: "west" }]);
  assert.throws(() => waiting.result(), /waiting after read of app\.rates/);
  assert.deepEqual((await booking(Reply.pending()).run(ship, order)).end, { kind: "waiting" });
  const nothing = await kit.answering(() => Reply.absent()).run(need, order);
  assert.deepEqual(nothing.end, { kind: "waiting", missing: { source: rates, key: "west" } });
  assert.throws(() => nothing.result(), /waiting.* for app\.rates west/);
  assert.deepEqual((await booking(Reply.unknown("lost")).run(ship, order)).end, { kind: "paused" });

  // The function asks for the hold although it does not wait for it.
  const asleep = await kit.run(remind, order);
  assert.deepEqual(asleep.end, { kind: "sleeping", until: NOON });
  assert.deepEqual(asleep.requests, [{ kind: "maintain", action: book, target: order }]);
  assert.equal((await kit.at(NOON).run(remind, order)).result(), `at ${NOON.toISOString()}`);
});

test("a hold can become permanent", async () => {
  const seen: unknown[] = [];
  const held = on.maintain(book, (target, promoteAfterMs) => {
    seen.push(target, promoteAfterMs);
    return "truck-7";
  });
  const run = await kit.answering(held).run(keep, order);
  assert.equal(run.result(), "truck-7");
  assert.deepEqual(seen, [order, 60_000]);
});

test("a frozen answer survives the replay, and each request is asked once", async () => {
  const asked: TestRequest[] = [];
  const responder: Responder = (request) => {
    asked.push(request);
    return Reply.value({ price: 4 });
  };
  const run = await kit.answering(responder).run(agree, order);
  assert.equal(run.result(), 9);
  assert.deepEqual(asked, [{ kind: "read", source: rates, key: "west" }]);
  assert.deepEqual(run.requests, asked);
});

test("the kit goes on after the call budget", async () => {
  assert.equal((await kit.run(count, { ...order, boxes: MANY })).result(), MANY);
});

test("the kit returns the proposal of a decision", async () => {
  const run = await kit.run(claim, order);
  assert.deepEqual(run.result(), proposal);
  assert.deepEqual(run.requests, []);
});

test("the kit reverses the steps of a saga", async () => {
  const selling = kit.answering(
    on.commit(pick, () => "picked"),
    on.commit(send, () => Reply.refused("closed")),
  );
  const run = await selling.answering(on.compensate(pick)).run(sell, order);
  assert.deepEqual(run.result(), { status: "compensated", failedAction: "send", reason: "closed" });
  assert.deepEqual(run.requests, [
    { kind: "commit", action: pick, target: order },
    { kind: "commit", action: send, target: order },
    { kind: "compensate", action: pick, target: order },
  ]);

  const blocked = await selling.answering(on.compensate(pick, () => Reply.refused("gone"))).run(sell, order);
  assert.deepEqual(blocked.result(), {
    status: "blocked",
    failedAction: "send",
    compensation: "pick",
    reason: "gone",
  });
});

test("a function reads the result of a saga", async () => {
  const sold = on.read(sell, () => Reply.json('{"status": "succeeded", "value": "receipt-1"}'));
  assert.equal((await kit.answering(sold).run(audit, order)).result(), "receipt-1");
  assert.equal((await kit.answering(on.read(sell, () => undefined)).run(audit, order)).result(), "open");
  const untyped: Responder = () => Reply.value({ status: "succeeded", value: "receipt-1" });
  await assert.rejects(kit.answering(untyped).run(audit, order), /use Reply\.json/);
});

test("a reader of a page gets one item, also of a list with a recursive type", async () => {
  type Nested = readonly Nested[];
  const Nested = t.recursive<Nested>("Nested", (self) => t.list(self));
  const Batch = t.record({ id: t.text, orders: t.list(Order) });
  const batches = view("app.batches", { key: "id", row: Batch });
  const page = { items: "orders", key: "id", limit: 10 } as const;
  const rank = decision("rank", { over: batches, output: Nested, page });
  const count = workflow("count", { over: orders, output: t.integer, reads: [rank] });
  const app = application("pages", rank, count)
    .bindings()
    .bind(rank, { handle: (_ctx, batch) => ({ result: batch.orders.map((): Nested => []) }) })
    .bind(count, async (ctx, order) => (await ctx.items(rank).getOrWait(order.id)).length);
  const run = await WorkerTestKit.of(app).answering(on.read(rank, () => [[], []])).run(count, order);
  assert.equal(run.result(), 2);
});

test("the responder answers for a model", async () => {
  const answered = await kit
    .answering(on.model(desk, (request) => ModelReply.answer({ text: request.prompt })))
    .run(advise, order);
  const run = answered.result();
  assert.ok(run.kind === "answered");
  assert.deepEqual(run.output, { text: "Advise on A" });
  assert.deepEqual(run.proposed(book), []);
  assert.deepEqual(
    answered.requests.map(({ kind }) => kind),
    ["model"],
  );

  const script = scripted(ModelReply.stopped("refused", "not today"));
  const stopped = await kit.answering(on.model(desk, script)).run(advise, order);
  assert.deepEqual(stopped.result(), { kind: "stopped", reason: "refused", detail: "not today" });
  assert.equal(script.requests.length, 1);
});

test("a derived kit asks its own responders first, and the original stays as it is", async () => {
  const base = kit.answering(on.read(rates, () => ({ price: 4 })));
  const derived = base.answering(on.read(rates, () => ({ price: 5 })));
  assert.equal((await derived.run(quote, order)).result(), 10);
  assert.equal((await base.run(quote, order)).result(), 8);
  assert.deepEqual((await kit.run(quote, order)).end, { kind: "waiting" });
});

test("a mistake of the test reaches the test", async () => {
  assert.throws(() => kit.at(new Date(0)), RangeError);
  assert.throws(() => kit.at(new Date(Number.NaN)), RangeError);

  // @ts-expect-error The price is a number.
  const wrong = on.read(rates, () => ({ price: "4" }));
  await assert.rejects(kit.answering(wrong).run(quote, order), /reply to the read of app\.rates is invalid/);
  const refused = on.read(rates, () => Reply.refused("no"));
  await assert.rejects(kit.answering(refused).run(quote, order), /refused does not fit the read of app\.rates/);
  const absent: Responder = ({ kind }) => (kind === "commit" ? Reply.absent() : undefined);
  await assert.rejects(booking(Reply.pending()).answering(absent).run(ship, order), /absent does not fit/);

  // Errors of the application and of a responder arrive unchanged.
  const missing = on.read(rates, () => undefined);
  await assert.rejects(kit.answering(missing).run(quote, order), (error) => error === noRate);
  const gone = new Error("the fixture is gone");
  const failing: Responder = () => {
    throw gone;
  };
  await assert.rejects(kit.answering(failing).run(ship, order), (error) => error === gone);
});

test("a kit needs all code of the application", () => {
  assert.throws(() => WorkerTestKit.of(definition.bindings()), /no code/);
});

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;

function same<T extends true>(value: T): T {
  return value;
}

const adviser = agent("adviser", {
  subject: Order,
  model: desk,
  output: Advice,
  instructions: "Advise.",
  tools: [],
});

/** Compiling this is the test, and nothing runs it. */
export async function types(): Promise<void> {
  const shipped = await kit.run(ship, order);
  same<Equal<typeof shipped, TestRun<string>>>(true);
  const sold = await kit.run(sell, order);
  same<Equal<typeof sold, TestRun<SagaResult<string>>>>(true);
  const advised = await kit.run(advise, order);
  same<Equal<typeof advised, TestRun<AgentRun<Infer<typeof Advice>>>>>(true);

  // @ts-expect-error The target has no zone.
  await kit.apply(book, { id: "A", boxes: 2 });
  // @ts-expect-error The receipt is text.
  await kit.undo(book, order, 7);
  // @ts-expect-error The action is compensable and not undoable.
  await kit.undo(pick, order, "picked");
  // @ts-expect-error The input is text.
  await kit.observe(toll, 7);
  // @ts-expect-error An agent with a subject runs only inside another function.
  await kit.run(adviser, order);

  // @ts-expect-error The receipt is text.
  on.commit(book, () => 7);
  // @ts-expect-error The result of a saga has only the form of JSON.
  on.read(sell, () => "receipt-1");
}

test("the test kit requires the same definitions as the worker", async () => {
  const other = workflow("ship", { over: orders, output: t.text });
  const otherToll = observable("toll", { input: t.text, output: t.integer, version: "1", timeoutMs: 5_000 });
  const otherPick = action("pick", reversible);
  await assert.rejects(kit.run(other, order), /does not belong/);
  await assert.rejects(kit.observe(otherToll, "west"), /does not belong/);
  await assert.rejects(kit.apply(otherPick, order), /does not belong/);
});
