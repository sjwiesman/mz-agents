// Tests of the worker. They need the Wasm module and a local socket, and no database or runtime.
//
// The tests play the runtime, so they read and write the network frames that the worker passes through.
// The schema of these frames is in this repository and is not part of the package. The compiled file has
// to be in sdk-typescript/build/test.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { join, resolve } from "node:path";
import { type TestContext, test } from "node:test";
import protobuf from "protobufjs";
import type { Application, Bindings } from "../src/application.js";
import type { Implementation } from "../src/handlers.js";
import {
  ObservationFailed,
  Refused,
  Retryable,
  Unknown,
  action,
  application,
  compute,
  decision,
  measured,
  observable,
  pool,
  serve,
  t,
  view,
  workflow,
} from "../src/index.js";
import { MessageType, pack, unpack } from "../src/internal/wire.js";
import { type Connection, ConnectionClosed, type WorkerOptions, runWorker } from "../src/worker.js";

// A worker that hangs loses its connection after this time, which fails the test.
const LIMIT_MS = 5_000;

// The applications

const Order = t.record({ id: t.text, zone: t.text, boxes: t.integer });
const orders = view("app.orders", { key: "id", row: Order });
const rates = view("app.rates", { key: "zone", row: t.record({ price: t.integer }) });
const trucks = pool("trucks", { limit: 5 });
const book = action("book", {
  target: Order,
  receipt: t.text,
  key: "id",
  timeoutMs: 5_000,
  lookupMs: 30_000,
  limitedBy: [trucks],
});
const quote = compute("quote", { input: Order, output: t.integer, reads: [rates] });
const ship = workflow("ship", { over: orders, output: t.text, calls: [quote], commits: [book] });
const shipping = application("shipping-1", ship);

interface ShippingCode {
  readonly quote: Implementation<typeof quote>;
  readonly ship: Implementation<typeof ship>;
  readonly book: Implementation<typeof book>;
}

const shippingCode: ShippingCode = {
  async quote(ctx, order) {
    const rate = await ctx.rows(rates).get(order.zone);
    return (rate?.price ?? 0) * order.boxes;
  },
  async ship(ctx, order) {
    const price = await ctx.call(quote, order);
    try {
      return `${await ctx.commit(book, order)}/${price}`;
    } catch (error) {
      if (error instanceof Refused) return "declined";
      throw error;
    }
  },
  book: {
    rules: (order) => [trucks.take("all", order.boxes)],
    apply: (ctx) => `truck-${ctx.key}`,
    lookup: (ctx) => `truck-${ctx.key}`,
  },
};

/** The shipping application with some of its code replaced. */
function shippingWith(replaced: Partial<ShippingCode> = {}): Bindings {
  const code = { ...shippingCode, ...replaced };
  return shipping.bindings().bind(quote, code.quote).bind(ship, code.ship).bind(book, code.book);
}

const reserve = action("reserve", {
  target: t.record({ id: t.text, boxes: t.integer }),
  receipt: t.record({ reservation: t.text, version: t.integer }),
  key: "id",
  timeoutMs: 5_000,
  updatable: true,
  undoable: true,
});
const stock = workflow("stock", { over: orders, output: t.text, maintains: [reserve] });
const inventory = application("inventory-1", stock);

function inventoryWith(handlers: Implementation<typeof reserve>): Bindings {
  return inventory
    .bindings()
    .bind(reserve, handlers)
    .bind(stock, async (ctx, { id, boxes }) => {
      try {
        const { reservation, version } = await ctx.maintain(reserve, { id, boxes });
        return `${reservation}@${version}`;
      } catch (error) {
        if (error instanceof Refused) return "out of stock";
        throw error;
      }
    });
}

const reserving: Implementation<typeof reserve> = {
  apply: (_ctx, target) => ({ reservation: `r-${target.id}`, version: 1 }),
  update: (_ctx, receipt) => ({ ...receipt, version: receipt.version + 1 }),
  undo: () => undefined,
};

const slow = action("slow", { target: Order, receipt: t.text, key: "id", timeoutMs: 20 });
const impatient = application("slow-1", slow);

const price = observable("price", {
  input: t.text,
  output: t.integer,
  version: "1",
  timeoutMs: 5_000,
  limitedBy: [trucks],
});
const notify = action("notify", { target: t.text, receipt: t.null, key: "self", timeoutMs: 5_000 });
const approvals = view("app.approvals", { key: "admission_id", row: t.record({ outcome: t.text }) });
const claim = decision("claim", { over: orders, output: t.text, reads: [rates, approvals], limitedBy: [trucks] });
const ask = workflow("ask", { over: orders, output: t.text, observes: [price], commits: [notify] });
const wake = workflow("wake", { over: orders, output: t.integer });
const trial = workflow("trial", { over: orders, output: t.text, commits: [reserve], maintains: [reserve] });
const desk = application("desk-1", claim, ask, wake, trial);

const pricing: Implementation<typeof price> = {
  handle: (zone) => zone.length,
  rules: (zone) => [trucks.take(zone, 1)],
};

function deskWith(handlers: Implementation<typeof price>): Bindings {
  return desk
    .bindings()
    .bind(price, handlers)
    .bind(reserve, reserving)
    .bind(notify, { apply: () => null })
    .bind(claim, {
      async handle(ctx, order) {
        const rate = await ctx.rows(rates).get(order.zone);
        return {
          result: `at ${rate?.price}`,
          otherwise: "none",
          deadline: new Date(5_000),
          review: { view: approvals, accept: "yes", release: { no: "rejected", expired: "late" }, timeoutMs: 1_000 },
        };
      },
      rules: (order) => [trucks.take("all", order.boxes)],
    })
    .bind(ask, async (ctx, order) => {
      const question = await ctx.declare.observe(price, order.zone);
      const sent = await ctx.declare.commit(notify, order.id);
      try {
        const [cost] = await ctx.all(question, sent);
        return `costs ${cost}`;
      } catch (error) {
        if (error instanceof ObservationFailed) return "no price";
        throw error;
      }
    })
    .bind(wake, async (ctx) => {
      const now = await ctx.readAt();
      await ctx.sleepUntil(new Date(2));
      return now.getTime();
    })
    .bind(trial, async (ctx, { id, boxes }) => (await ctx.maintain(reserve, { id, boxes }, 60_000)).reservation);
}

// The scripted runtime

const PROTO = resolve(import.meta.dirname, "../../../proto");
const network = new protobuf.Root();
network.resolvePath = (_origin, path) => join(PROTO, path);
network.loadSync("mz_workflows_contracts/protocol/runtime.proto");

type Fact =
  | { readonly site: "declare"; readonly declare: Declaration }
  | { readonly site: "fetch"; readonly fetch: Fetch }
  | { readonly site: "lookup"; readonly lookup: { readonly fn: string; readonly args: string } }
  | { readonly site: "end"; readonly end: End };

interface SentRules {
  readonly rules: readonly {
    readonly take?: { readonly pool: string; readonly key: string; readonly units: { readonly constant: string } };
  }[];
}

interface Declaration {
  readonly action: string;
  readonly payload: string;
  readonly kind: string;
  readonly promoteAfterMs?: string;
  readonly rules?: SentRules;
}

interface Fetch {
  readonly source?: string;
  readonly key?: string;
  readonly effects: readonly number[];
  readonly observations: readonly { readonly name: string; readonly args: string; readonly rules?: SentRules }[];
}

interface Final {
  readonly result: string;
  readonly otherwise?: string;
  readonly deadlineMs?: string;
  readonly pending?: object;
  readonly rules?: SentRules;
}

type End =
  | { readonly outcome: "result"; readonly result: string }
  | { readonly outcome: "deadlineMs"; readonly deadlineMs: string }
  | { readonly outcome: "final"; readonly final: Final }
  | { readonly outcome: "failure"; readonly failure: string }
  | { readonly outcome: "suspended" }
  | { readonly outcome: "gap" }
  | { readonly outcome: "paused" };

type Outcome =
  | { readonly status: "result"; readonly result: string; readonly usage?: string }
  | { readonly status: "retryable"; readonly retryable: string }
  | { readonly status: "refusal"; readonly refusal: string }
  | { readonly status: "unknown"; readonly unknown: string };

type SentFrame =
  | { readonly message: "hello"; readonly hello: { readonly manifest: string; readonly language: string; readonly code?: string } }
  | { readonly message: "batch"; readonly batch: { readonly first: string; readonly facts: readonly Fact[] } }
  | { readonly message: "finish" }
  | { readonly message: "failure"; readonly failure: string }
  | { readonly message: "outcome"; readonly outcome: Outcome };

const Frame = new MessageType<SentFrame>(network.lookupType("mz_workflows_contracts.protocol.Frame"));

interface Act {
  readonly owner: string;
  readonly action: string;
  readonly key: string;
  readonly operation: string;
  readonly target?: string;
  readonly previous?: string;
  readonly receipt?: string;
}

type Assignment =
  | { readonly invoke: { readonly owner: string; readonly fn: string; readonly args: string } }
  | { readonly act: Act }
  | { readonly inquire: Act }
  | { readonly observe: { readonly query: { readonly name: string; readonly args: string } } };

type Reply = { readonly found: object } | { readonly values: object };

/** A connection whose other end sends these messages, one for each time that the worker waits. */
class Peer implements Connection {
  readonly #script: (Assignment | Reply | "silence")[];
  readonly #ended = new AbortController();
  readonly closed = this.#ended.signal;
  readonly sent: SentFrame[] = [];
  readonly #bytes: Uint8Array[] = [];
  #epoch = 0;

  constructor(...script: (Assignment | Reply | "silence")[]) {
    this.#script = script;
  }

  send(frame: Uint8Array): void {
    this.#bytes.push(frame);
    this.sent.push(unpack(Frame, frame));
  }

  // After the last message the connection closes normally.
  async receive(): Promise<Uint8Array> {
    this.closed.throwIfAborted();
    const message = this.#script.shift();
    if (message === undefined) {
      this.end();
      throw this.closed.reason;
    }
    if (message === "silence") {
      return new Promise<never>((_resolve, reject) => {
        this.closed.addEventListener("abort", () => reject(this.closed.reason));
      });
    }
    if ("values" in message) {
      // The reply names the fact that asked for it, which is the last one.
      return this.#frame({ values: { ...message.values, readId: this.facts().at(-1)?.ordinal } });
    }
    if (!("found" in message)) this.#epoch++;
    return this.#frame(message);
  }

  end(reason: Error = new ConnectionClosed(1000, "")): void {
    this.#ended.abort(reason);
  }

  /** The facts of all jobs. An ordinal counts from 1 in each job. */
  facts(): (Fact & { readonly ordinal: number })[] {
    return this.sent.flatMap((frame) =>
      frame.message === "batch"
        ? frame.batch.facts.map((fact, offset) => ({ ...fact, ordinal: Number(frame.batch.first) + offset }))
        : [],
    );
  }

  declarations(): Declaration[] {
    return this.facts().flatMap((fact) => (fact.site === "declare" ? [fact.declare] : []));
  }

  fetches(): Fetch[] {
    return this.facts().flatMap((fact) => (fact.site === "fetch" ? [fact.fetch] : []));
  }

  lookups(): { readonly fn: string; readonly args: string }[] {
    return this.facts().flatMap((fact) =>
      fact.site === "lookup" ? [{ fn: fact.lookup.fn, args: fact.lookup.args }] : [],
    );
  }

  finals(): Final[] {
    return this.facts().flatMap((fact) =>
      fact.site === "end" && fact.end.outcome === "final" ? [fact.end.final] : [],
    );
  }

  /** How each call ended: the JSON of its result, or the kind of any other end, such as `suspended`. */
  ends(): string[] {
    return this.facts().flatMap((fact) => {
      if (fact.site !== "end") return [];
      return [fact.end.outcome === "result" ? fact.end.result : fact.end.outcome];
    });
  }

  outcomes(): Outcome[] {
    return this.sent.flatMap((frame) => (frame.message === "outcome" ? [frame.outcome] : []));
  }

  /** Whether this text is anywhere in the bytes that the worker sent. */
  leaked(text: string): boolean {
    return Buffer.concat(this.#bytes).includes(text);
  }

  #frame(message: object): Uint8Array {
    return pack(Frame, { id: "job", assignment: { slot: 1, epoch: this.#epoch }, ...message });
  }
}

/** Run a worker until it ends, and return the error that ended it. */
async function run(definition: Application, app: Bindings, peer: Peer, options?: WorkerOptions): Promise<unknown> {
  // The timer also keeps the process alive, which is what the socket does for a real worker.
  const limit = setTimeout(() => peer.end(new Error("the worker is stuck")), LIMIT_MS);
  try {
    return await runWorker(app, definition.build().artifact, peer, options).then(
      () => assert.fail("the worker ended without an error"),
      (error: unknown) => error,
    );
  } finally {
    clearTimeout(limit);
  }
}

/** Run a worker that has to go on until the connection closes normally. */
async function runToClose(
  definition: Application,
  app: Bindings,
  peer: Peer,
  options?: WorkerOptions,
): Promise<void> {
  const error = await run(definition, app, peer, options);
  assert.ok(error instanceof ConnectionClosed, `unexpected end: ${String(error)}`);
  assert.equal(error, peer.closed.reason);
}

/** Run a worker that has to fail and tell the runtime, and return the error. */
async function runToFailure(
  definition: Application,
  app: Bindings,
  peer: Peer,
  options?: WorkerOptions,
): Promise<unknown> {
  const error = await run(definition, app, peer, options);
  assert.ok(!peer.closed.aborted, "the worker did not fail by itself before the connection closed");
  assert.equal(peer.sent.at(-1)?.message, "failure");
  return error;
}

const order = { id: "A", zone: "West", boxes: 3 };
const TARGET = '{"boxes":3,"id":"A","zone":"West"}';
// Materialize does not write canonical JSON.
const ROW = '{"id": "A", "zone": "West", "boxes": 3}';

const invoke = (fn: string, args = ROW): Assignment => ({ invoke: { owner: `${fn}:A`, fn, args } });
/** The runtime has no result of the compute, so the worker has to run it. */
const missing: Reply = { found: { reference: { position: 1, occurrence: "quote" } } };
const row = (payload: string): Reply => ({ values: { payload } });
const noRow: Reply = { values: {} };
const blocked: Reply = { values: { blocked: true } };
const answer = (fields: object): Reply => ({ values: { answers: [fields] } });

const booking: Act = { owner: "ship:A", action: "book", key: "A", operation: "op-1", target: TARGET };

const HOLD_3 = '{"boxes":3,"id":"A"}';
const HOLD_5 = '{"boxes":5,"id":"A"}';
const RECEIPT_1 = '{"reservation":"r-A","version":1}';
const RECEIPT_2 = '{"reservation":"r-A","version":2}';
const holding = { owner: "stock:A", action: "reserve", key: "A" };
const applyHold: Assignment = { act: { ...holding, operation: "op-1", target: HOLD_3 } };
const updateHold: Assignment = {
  act: { ...holding, operation: "op-2", target: HOLD_5, previous: HOLD_3, receipt: RECEIPT_1 },
};
const undoHold: Assignment = { act: { ...holding, operation: "op-3", previous: HOLD_5, receipt: RECEIPT_2 } };

/** A handler that always fails like this. */
const throwing = (error: Error) => async (): Promise<never> => {
  throw error;
};

/** Handlers report unexpected errors to the log of the worker, which would clutter the test output. */
function silenceLog(t: TestContext): void {
  t.mock.method(console, "error", () => {});
}

test("a workflow runs a nested compute, a read, a policy and a commit", async () => {
  const peer = new Peer(invoke("ship"), missing, row('{"price": 4}'), answer({ result: '"truck-A"' }));
  await runToClose(shipping, shippingWith(), peer);

  const [hello] = peer.sent;
  assert.ok(hello?.message === "hello");
  assert.equal(hello.hello.manifest, shipping.build().fingerprint);

  assert.deepEqual(peer.lookups(), [{ fn: "quote", args: `[${TARGET}]` }]);
  const [rate] = peer.fetches();
  assert.equal(rate?.source, "app.rates");
  assert.equal(rate?.key, "West");

  const [declared, ...others] = peer.declarations();
  assert.deepEqual(others, []);
  assert.equal(declared?.action, "book");
  assert.equal(declared?.kind, "commit");
  assert.equal(declared?.payload, TARGET);
  const take = declared?.rules?.rules[0]?.take;
  assert.equal(take?.pool, "trucks");
  assert.equal(take?.key, "all");
  assert.equal(take?.units.constant, "3");

  assert.deepEqual(peer.ends(), ["12", '"truck-A/12"']);
  assert.equal(peer.sent.at(-1)?.message, "finish");
});

test("a missing row is undefined", async () => {
  const rows: unknown[] = [];
  const app = shippingWith({
    async quote(ctx, order) {
      rows.push(await ctx.rows(rates).get(order.zone));
      return 0;
    },
    ship: async (ctx, order) => `${await ctx.call(quote, order)}`,
  });
  const peer = new Peer(invoke("ship"), missing, noRow);
  await runToClose(shipping, app, peer);
  assert.deepEqual(rows, [undefined]);
  assert.deepEqual(peer.ends(), ["0", '"0"']);
});

test("a refusal reaches the fallback and an unknown outcome pauses the workflow", async () => {
  const refused = new Peer(invoke("ship"), missing, noRow, answer({ refusal: "full" }));
  await runToClose(shipping, shippingWith(), refused);
  assert.deepEqual(refused.ends(), ["0", '"declined"']);

  const unknown = new Peer(invoke("ship"), missing, noRow, answer({ unknown: "lost" }));
  await runToClose(shipping, shippingWith(), unknown);
  assert.deepEqual(unknown.ends(), ["0", "paused"]);
});

test("a caught unwinding still ends the job, and a later job starts from the top", async () => {
  const events: string[] = [];
  const app = shippingWith({
    async quote(ctx, order) {
      events.push("quote");
      try {
        return (await ctx.rows(rates).get(order.zone))?.price ?? 0;
      } catch (error) {
        await assert.rejects(ctx.rows(rates).get("East"));
        events.push("quote cleaned up");
        throw error;
      }
    },
    async ship(ctx, order) {
      events.push("ship");
      try {
        return `price ${await ctx.call(quote, order)}`;
      } catch {
        await assert.rejects(ctx.commit(book, order));
        events.push("ship caught");
        return "wrong";
      }
    },
  });
  const peer = new Peer(invoke("ship"), missing, blocked, invoke("ship"), missing, row('{"price":4}'));
  await runToClose(shipping, app, peer);
  assert.deepEqual(events, ["ship", "quote", "quote cleaned up", "ship caught", "ship", "quote"]);
  assert.deepEqual(peer.ends(), ["suspended", "suspended", "4", '"price 4"']);
  // The requests of the cleanup never left the worker.
  assert.deepEqual(peer.fetches().map(({ key }) => key), ["West", "West"]);
  assert.deepEqual(peer.declarations(), []);
});

test("an error ends its call, and the worker goes on with the next job", async (t) => {
  silenceLog(t);
  const app = shippingWith({ quote: throwing(new TypeError("secret")) });
  const peer = new Peer(invoke("ship"), missing, invoke("ship"), missing);
  await runToClose(shipping, app, peer);
  assert.deepEqual(peer.ends(), ["failure", "suspended", "failure", "suspended"]);
  // The engine learns what and where, and the message stays here.
  const reasons = peer.facts().flatMap((fact) => (fact.site === "end" ? [fact.end] : []));
  const failed = reasons.find((end) => end.outcome === "failure");
  assert.match(failed?.outcome === "failure" ? failed.failure : "", /^TypeError at worker\.test\.js:\d+$/);
  assert.ok(!peer.leaked("secret"));
});

test("a test gets the error itself, and cleanup cannot ask for more", async (t) => {
  silenceLog(t);
  const failure = new Error("secret");
  const late = Promise.withResolvers<unknown>();
  const app = shippingWith({
    quote: throwing(failure),
    async ship(ctx, order) {
      try {
        return `${await ctx.call(quote, order)}`;
      } finally {
        late.resolve(await ctx.commit(book, order).catch((error: unknown) => error));
      }
    },
  });
  const peer = new Peer(invoke("ship"), missing);
  assert.equal(await runToFailure(shipping, app, peer, { rethrow: true }), failure);
  assert.ok((await late.promise) instanceof Error);
  assert.deepEqual(peer.declarations(), []);
  assert.deepEqual(peer.ends(), []);
  assert.ok(!peer.leaked("secret"));
});

test("a policy that fails ends its call before the declaration", async (t) => {
  silenceLog(t);
  const rules = () => {
    throw new Error("secret");
  };
  const peer = new Peer(invoke("ship"), missing, noRow);
  const app = shippingWith({ book: { ...shippingCode.book, rules } });
  await runToClose(shipping, app, peer);
  assert.deepEqual(peer.ends(), ["0", "failure"]);
  assert.deepEqual(peer.declarations(), []);
  assert.ok(!peer.leaked("secret"));
});

test("a value that does not fit its type ends its call", async (t) => {
  silenceLog(t);
  // The compiler accepts all of these.
  const noted = { ...order, note: "fragile" };
  const cases: [string, Bindings, Peer][] = [
    ["a fraction as a result", shippingWith({ quote: () => 0.5 }), new Peer(invoke("ship"), missing)],
    [
      "a target with another field",
      shippingWith({ ship: (ctx) => ctx.commit(book, noted) }),
      new Peer(invoke("ship")),
    ],
    ["a row with text for a number", shippingWith(), new Peer(invoke("ship"), missing, row('{"price":"4"}'))],
  ];
  for (const [what, app, peer] of cases) {
    await runToClose(shipping, app, peer);
    assert.deepEqual(peer.declarations(), [], what);
    assert.equal(peer.ends()[0], "failure", what);
  }
});

test("a function makes one request at a time", async (t) => {
  silenceLog(t);
  const together = shippingWith({
    async ship(ctx, order) {
      const prices = await Promise.all([ctx.call(quote, order), ctx.call(quote, { ...order, zone: "East" })]);
      return prices.join();
    },
  });
  const both = new Peer(invoke("ship"), "silence");
  assert.ok((await runToFailure(shipping, together, both)) instanceof Error);
  assert.deepEqual(both.lookups(), [{ fn: "quote", args: `[${TARGET}]` }]);
  assert.deepEqual(both.ends(), []);

  const abandoned = shippingWith({
    async ship(ctx, order) {
      ctx.call(quote, order).catch(() => {});
      return "early";
    },
  });
  const pending = new Peer(invoke("ship"), "silence");
  assert.ok((await runToFailure(shipping, abandoned, pending)) instanceof Error);
  assert.deepEqual(pending.ends(), []);
});

test("a context works only while its callback runs", async () => {
  const saved: (() => Promise<unknown>)[] = [];
  const nextJob = shippingWith({
    async ship(ctx, order) {
      const [stale] = saved;
      if (stale) {
        await assert.rejects(stale);
        return "second";
      }
      saved.push(() => ctx.call(quote, order));
      return "first";
    },
  });
  const jobs = new Peer(invoke("ship"), invoke("ship"));
  await runToClose(shipping, nextJob, jobs);
  assert.deepEqual(jobs.ends(), ['"first"', '"second"']);
  const [stale] = saved;
  assert.ok(stale);
  const count = jobs.sent.length;
  await assert.rejects(stale);
  assert.equal(jobs.sent.length, count);
  assert.deepEqual(jobs.lookups(), []);

  // A caller cannot use the context of a compute that has returned.
  const reads: (() => Promise<unknown>)[] = [];
  const nested = shippingWith({
    quote(ctx, order) {
      reads.push(() => ctx.rows(rates).get(order.zone));
      return 1;
    },
    async ship(ctx, order) {
      const price = await ctx.call(quote, order);
      const [read] = reads;
      assert.ok(read);
      await assert.rejects(read);
      return `price ${price}`;
    },
  });
  const calls = new Peer(invoke("ship"), missing);
  await runToClose(shipping, nested, calls);
  assert.deepEqual(calls.ends(), ["1", '"price 1"']);
  assert.deepEqual(calls.fetches(), []);
});

test("a workflow maintains a hold and waits for its receipt", async () => {
  const peer = new Peer(
    invoke("stock"),
    // Nobody has made the reservation yet.
    answer({}),
    invoke("stock"),
    answer({ result: RECEIPT_1 }),
    invoke("stock"),
    answer({ refusal: "empty" }),
  );
  await runToClose(inventory, inventoryWith(reserving), peer);
  assert.deepEqual(peer.ends(), ["suspended", '"r-A@1"', '"out of stock"']);

  const facts = peer.facts();
  const holds = facts.flatMap((fact) => (fact.site === "declare" ? [fact] : []));
  assert.equal(holds.length, 3);
  for (const { declare } of holds) {
    assert.equal(declare.action, "reserve");
    assert.equal(declare.kind, "maintain");
    assert.equal(declare.payload, HOLD_3);
    assert.equal(declare.rules, undefined);
  }
  // Each job waits for exactly the hold that it declared.
  assert.deepEqual(
    peer.fetches().map(({ effects }) => effects),
    holds.map(({ ordinal }) => [ordinal]),
  );
});

test("a hold is applied, updated and undone with its latest receipt", async () => {
  const calls: unknown[][] = [];
  const app = inventoryWith({
    apply(ctx, target) {
      calls.push(["apply", ctx.operation, ctx.owner, ctx.key, target]);
      return { reservation: `r-${target.id}`, version: 1 };
    },
    async update(ctx, receipt, target) {
      calls.push(["update", ctx.operation, ctx.owner, ctx.key, receipt, target]);
      return { ...receipt, version: receipt.version + 1 };
    },
    async undo(ctx, receipt) {
      calls.push(["undo", ctx.operation, ctx.owner, ctx.key, receipt]);
      return "ignored";
    },
  });
  const peer = new Peer(applyHold, updateHold, undoHold);
  await runToClose(inventory, app, peer);
  assert.deepEqual(calls, [
    ["apply", "op-1", "stock:A", "A", { id: "A", boxes: 3 }],
    ["update", "op-2", "stock:A", "A", { reservation: "r-A", version: 1 }, { id: "A", boxes: 5 }],
    ["undo", "op-3", "stock:A", "A", { reservation: "r-A", version: 2 }],
  ]);
  assert.deepEqual(peer.outcomes(), [
    { status: "result", result: RECEIPT_1 },
    { status: "result", result: RECEIPT_2 },
    { status: "result", result: "null" },
  ]);
});

test("only an explicit refusal says that a change did not happen", async (t) => {
  silenceLog(t);
  const runAll = async (error: Error) => {
    const fail = throwing(error);
    const peer = new Peer(applyHold, updateHold, undoHold);
    await runToClose(inventory, inventoryWith({ apply: fail, update: fail, undo: fail }), peer);
    assert.equal(peer.outcomes().length, 3);
    return peer;
  };
  for (const outcome of (await runAll(new Refused("full"))).outcomes()) {
    assert.deepEqual(outcome, { status: "refusal", refusal: "full" });
  }
  for (const outcome of (await runAll(new Unknown("lost"))).outcomes()) {
    assert.deepEqual(outcome, { status: "unknown", unknown: "lost" });
  }
  // The message of an unexpected error can hold credentials.
  const failed = await runAll(new Error("secret"));
  assert.ok(failed.outcomes().every(({ status }) => status === "unknown"));
  assert.ok(!failed.leaked("secret"));
});

test("an invalid receipt leaves the outcome unknown", async (t) => {
  silenceLog(t);
  // The compiler accepts both of these.
  const fraction = { reservation: "r-A", version: 1.5 };
  const noted = { reservation: "r-A", version: 1, note: "fragile" };
  for (const receipt of [fraction, noted]) {
    const peer: Peer = new Peer(applyHold, updateHold);
    const app = inventoryWith({ ...reserving, apply: () => receipt, update: async () => receipt });
    await runToClose(inventory, app, peer);
    assert.deepEqual(peer.outcomes().map(({ status }) => status), ["unknown", "unknown"]);
  }
});

test("a lookup finds a booking without making one", async () => {
  const booked: string[] = [];
  const app = shippingWith({
    book: {
      ...shippingCode.book,
      apply(ctx) {
        booked.push(ctx.operation);
        return `truck-${ctx.key}`;
      },
      lookup(ctx, target) {
        assert.deepEqual(target, order);
        if (!booked.includes(ctx.operation)) throw new Unknown("not listed yet");
        return `truck-${ctx.key}`;
      },
    },
  });
  const peer = new Peer({ inquire: booking }, { act: booking }, { inquire: booking });
  await runToClose(shipping, app, peer);
  assert.deepEqual(peer.outcomes(), [
    { status: "unknown", unknown: "not listed yet" },
    { status: "result", result: '"truck-A"' },
    { status: "result", result: '"truck-A"' },
  ]);
  assert.deepEqual(booked, ["op-1"]);
});

test("a timeout stops the handler, and its late answer does not count", async (t) => {
  silenceLog(t);
  const signals: AbortSignal[] = [];
  const app = impatient.bindings().bind(slow, {
    apply({ signal }) {
      signals.push(signal);
      return new Promise<string>((resolve) => signal.addEventListener("abort", () => resolve("late")));
    },
  });
  const peer = new Peer({ act: { ...booking, action: "slow" } });
  await runToClose(impatient, app, peer);
  assert.deepEqual(peer.outcomes().map(({ status }) => status), ["unknown"]);
  assert.deepEqual(signals.map(({ aborted }) => aborted), [true]);
});

test("a lost connection stops a handler and sends nothing", async (t) => {
  silenceLog(t);
  const signals: AbortSignal[] = [];
  const peer = new Peer({ act: booking });
  const app = shippingWith({
    book: {
      ...shippingCode.book,
      apply({ signal }) {
        signals.push(signal);
        peer.end();
        return new Promise<string>(() => {});
      },
    },
  });
  await runToClose(shipping, app, peer);
  assert.deepEqual(signals.map(({ aborted }) => aborted), [true]);
  assert.deepEqual(peer.sent.map(({ message }) => message), ["hello"]);
});

test("a lost connection ends a function that waits, even if it catches the error", async () => {
  const app = shippingWith({
    async ship(ctx, order) {
      try {
        return `${await ctx.call(quote, order)}`;
      } catch {
        return "wrong";
      }
    },
  });
  const peer = new Peer(invoke("ship"));
  await runToClose(shipping, app, peer);
  assert.deepEqual(peer.sent.map(({ message }) => message), ["hello", "batch"]);
  assert.deepEqual(peer.ends(), []);
});

test("a workflow waits for an observation and an action together", async () => {
  const together = (observation: object, notified: object): Reply => ({
    values: { observations: [observation], answers: [notified] },
  });
  const sent = { result: "null" };
  const peer = new Peer(
    invoke("ask"),
    together({ result: "7" }, sent),
    invoke("ask"),
    together({ refusal: "closed" }, sent),
    invoke("ask"),
    // Nobody has sent the notice yet, so the price does not count either.
    together({ result: "7" }, {}),
  );
  await runToClose(desk, deskWith(pricing), peer);
  assert.deepEqual(peer.ends(), ['"costs 7"', '"no price"', "suspended"]);

  const [fetch, ...others] = peer.fetches();
  assert.equal(others.length, 2);
  assert.equal(fetch?.effects.length, 1);
  const query = fetch?.observations[0];
  assert.equal(query?.name, "price");
  assert.equal(query?.args, '["West"]');
  const take = query?.rules?.rules[0]?.take;
  assert.equal(take?.key, "West");
  assert.equal(take?.units.constant, "1");
});

test("a decision sends its proposal with its rules", async () => {
  const peer = new Peer(invoke("claim"), row('{"price": 4}'));
  await runToClose(desk, deskWith(pricing), peer);
  const [final, ...others] = peer.finals();
  assert.ok(final);
  assert.deepEqual(others, []);
  assert.equal(final.result, '"at 4"');
  assert.equal(final.otherwise, '"none"');
  assert.equal(final.deadlineMs, "5000");
  const { pending } = final;
  assert.ok(pending);
  // The decoder also names the optional fields that are set.
  assert.partialDeepStrictEqual(pending, {
    source: "app.approvals",
    accept: "yes",
    release: { no: '"rejected"', expired: '"late"' },
    timeoutMs: "1000",
  });
  const take = final.rules?.rules[0]?.take;
  assert.equal(take?.pool, "trucks");
  assert.equal(take?.units.constant, "3");
});

test("a sleep ends the job, and a job at that time goes on", async () => {
  // The peer counts its jobs from 1, and that number is the time of a job in milliseconds.
  const peer = new Peer(invoke("wake"), invoke("wake"));
  await runToClose(desk, deskWith(pricing), peer);
  assert.deepEqual(peer.ends(), ["deadlineMs", "2"]);
  const [asleep] = peer.facts().flatMap((fact) => (fact.site === "end" ? [fact.end] : []));
  assert.ok(asleep?.outcome === "deadlineMs");
  assert.equal(asleep.deadlineMs, "2");
});

test("a hold can say when it stays for good", async () => {
  const peer = new Peer(invoke("trial"), answer({ result: RECEIPT_1 }));
  await runToClose(desk, deskWith(pricing), peer);
  assert.deepEqual(peer.ends(), ['"r-A"']);
  const [held] = peer.declarations();
  assert.equal(held?.kind, "maintain");
  assert.equal(held?.promoteAfterMs, "60000");
});

test("an observable answers, fails or asks for another attempt", async (t) => {
  silenceLog(t);
  const question: Assignment = { observe: { query: { name: "price", args: '["West"]' } } };
  const outcomeOf = async (handle: Implementation<typeof price>["handle"]) => {
    const peer = new Peer(question);
    await runToClose(desk, deskWith({ ...pricing, handle }), peer);
    return peer.outcomes()[0];
  };
  const plain = await outcomeOf((zone) => zone.length);
  assert.ok(plain?.status === "result");
  assert.equal(plain.result, "4");
  assert.equal(plain.usage, undefined);
  const used = await outcomeOf(() => measured(4, 7));
  assert.ok(used?.status === "result");
  assert.equal(used.result, "4");
  assert.equal(used.usage, "7");
  assert.deepEqual(await outcomeOf(throwing(new ObservationFailed("closed"))), { status: "refusal", refusal: "closed" });
  assert.deepEqual(await outcomeOf(throwing(new Retryable("busy"))), { status: "retryable", retryable: "busy" });
  // Refused is about an action, so here it is an error like any other.
  assert.equal((await outcomeOf(throwing(new Refused("full"))))?.status, "unknown");
});

test("an action reports its usage, and can ask for another attempt", async (t) => {
  silenceLog(t);
  const outcomeOf = async (apply: Implementation<typeof reserve>["apply"]) => {
    const peer = new Peer(applyHold);
    await runToClose(inventory, inventoryWith({ ...reserving, apply }), peer);
    return peer.outcomes()[0];
  };
  const used = await outcomeOf(() => measured({ reservation: "r-A", version: 1 }, 3));
  assert.ok(used?.status === "result");
  assert.equal(used.result, RECEIPT_1);
  assert.equal(used.usage, "3");
  assert.deepEqual(await outcomeOf(throwing(new Retryable("busy"))), { status: "retryable", retryable: "busy" });
  // This does not say what the action did.
  assert.equal((await outcomeOf(throwing(new ObservationFailed("closed"))))?.status, "unknown");
});

test("a start handler finishes before the worker says hello", async () => {
  const peer = new Peer();
  const sent: number[] = [];
  const start = async () => {
    await Promise.resolve();
    sent.push(peer.sent.length);
  };
  await runToClose(desk, deskWith({ ...pricing, start }), peer);
  assert.deepEqual(sent, [0]);
  assert.deepEqual(peer.sent.map(({ message }) => message), ["hello"]);

  const failure = new Error("no client");
  const unused = new Peer();
  assert.equal(await run(desk, deskWith({ ...pricing, start: throwing(failure) }), unused), failure);
  assert.deepEqual(unused.sent, []);
});

test("a call budget limits the nested calls of a job", async () => {
  const peer = new Peer(invoke("ship"), missing);
  await runToClose(shipping, shippingWith(), peer, { callBudget: 0 });
  assert.deepEqual(peer.ends(), ["gap", "suspended"]);

  for (const callBudget of [-1, 0.5, 1_025]) {
    const unused = new Peer();
    assert.ok((await run(shipping, shippingWith(), unused, { callBudget })) instanceof RangeError);
    assert.deepEqual(unused.sent, []);
  }
});

/** A WebSocket server that closes each connection with this code after the first message. */
async function closingServer(t: TestContext, code: number): Promise<{ address: string; connections: number }> {
  const server = createServer();
  const state = { address: "", connections: 0 };
  server.on("upgrade", (request, socket) => {
    state.connections++;
    t.after(() => socket.destroy());
    socket.on("error", () => {});
    const accept = createHash("sha1")
      .update(`${request.headers["sec-websocket-key"]}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
      .digest("base64");
    socket.write(
      "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
        `Sec-WebSocket-Accept: ${accept}\r\nSec-WebSocket-Protocol: mz-workflows.process.1\r\n\r\n`,
    );
    socket.once("data", () => {
      // The client answers a close frame with its own, and then the server ends the connection.
      socket.once("data", () => socket.end());
      socket.write(Buffer.from([0x88, 2, code >> 8, code & 0xff]));
    });
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => server.close());
  const address = server.address();
  assert.ok(typeof address === "object" && address);
  state.address = `ws://127.0.0.1:${address.port}`;
  return state;
}

test("a worker that stops finishes its job and the one on its way", async () => {
  const stop = new AbortController();
  const peer = new Peer(invoke("ship"), invoke("ship"));
  const app = shippingWith({
    ship: async () => {
      // Only the first abort says goodbye.
      stop.abort();
      return "stays";
    },
  });
  await runToClose(shipping, app, peer, { stop: stop.signal });
  const messages = peer.sent.map((frame) => frame.message);
  assert.deepEqual(messages, ["hello", "leave", "batch", "finish", "batch", "finish"]);
});

test("a worker that is stopped before it connects says so after its hello", async () => {
  const peer = new Peer();
  await runToClose(shipping, shippingWith(), peer, { stop: AbortSignal.abort() });
  assert.deepEqual(
    peer.sent.map((frame) => frame.message),
    ["hello", "leave"],
  );
});

test("serve resolves after a normal close and rejects after any other", async (t) => {
  const { artifact } = shipping.build();
  for (const code of [1000, 1001]) {
    const server = await closingServer(t, code);
    await serve(shippingWith(), artifact, new URL(server.address));
    assert.equal(server.connections, 1);
  }
  const { address } = await closingServer(t, 1011);
  await assert.rejects(serve(shippingWith(), artifact, address), (error: unknown) => {
    assert.ok(error instanceof ConnectionClosed);
    assert.equal(error.code, 1011);
    return true;
  });
});

test("serve rejects if nothing listens", async () => {
  const server = createServer().listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert.ok(typeof address === "object" && address);
  server.close();
  await once(server, "close");
  const url = `ws://127.0.0.1:${address.port}`;
  await assert.rejects(serve(shippingWith(), shipping.build().artifact, url), ConnectionClosed);
});

test("serve checks the code and the artifact before it connects", async (t) => {
  const server = await closingServer(t, 1000);
  const { artifact } = shipping.build();

  const incomplete = shipping.bindings().bind(quote, shippingCode.quote).bind(ship, shippingCode.ship);
  await assert.rejects(serve(incomplete, artifact, server.address), /action book/);

  // The first artifact differs in its build name only.
  const others = [application("shipping-2", ship).build().artifact, inventory.build().artifact, Buffer.from("bad")];
  for (const other of others) {
    await assert.rejects(serve(shippingWith(), other, server.address), (error: unknown) => {
      assert.ok(error instanceof Error && !(error instanceof ConnectionClosed));
      return true;
    });
  }
  assert.equal(server.connections, 0);
});

test("a worker names its code, and other code has another name", async () => {
  const code = async (app: Bindings, options?: WorkerOptions): Promise<string> => {
    const peer = new Peer();
    await runToClose(shipping, app, peer, options);
    const [hello] = peer.sent;
    assert.ok(hello?.message === "hello");
    assert.equal(hello.hello.language, "typescript");
    return hello.hello.code ?? "";
  };
  const usual = await code(shippingWith());
  assert.match(usual, /^[0-9a-f]{32}$/);
  assert.equal(await code(shippingWith()), usual);
  assert.notEqual(await code(shippingWith({ quote: async () => 7 })), usual);
  // The methods of an instance are on its class.
  class Booking {
    rules = shippingCode.book.rules;
    lookup = shippingCode.book.lookup;
    apply(): string {
      return "truck";
    }
  }
  const instance = await code(shippingWith({ book: new Booking() }));
  assert.notEqual(instance, usual);
  assert.equal(await code(shippingWith({ book: new Booking() })), instance);
  assert.equal(await code(shippingWith(), { code: "9c2e" }), "9c2e");
  assert.equal(await code(shippingWith(), { code: "" }), "");
});
