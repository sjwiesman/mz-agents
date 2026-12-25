// Tests of the host itself. They need the Wasm module, and no database or network service.
//
// The test plays the runtime, so it reads and writes the network frames that the worker passes through.
import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import protobuf from "protobufjs";
import { Core, decode, pack, unpack } from "./core.mjs";
import { declarations, shipping } from "./shipping.mjs";
import { ConnectionClosed, Refused, Unknown, Worker, checkBindings, serve } from "./worker.mjs";

const PROTO = join(import.meta.dirname, "../../proto");
const network = new protobuf.Root();
network.resolvePath = (_, path) => join(PROTO, path);
network.loadSync("mz_workflows_contracts/protocol/runtime.proto");
const Frame = network.lookupType("mz_workflows_contracts.protocol.Frame");

const core = new Core();
const { artifact } = core.build(declarations);
const ORDER = { id: "A", zone: "West", boxes: 3 };
const TARGET = '{"boxes":3,"id":"A","zone":"West"}';

/** A connection whose other end sends these messages, one for each time the worker waits. */
class Peer {
  #inbox;
  #epoch = 0;
  #ended = new AbortController();
  closed = this.#ended.signal;
  sent = [];

  constructor(...messages) {
    this.#inbox = messages;
  }

  send(frame) {
    this.sent.push(unpack(Frame, frame));
  }

  // After the last message the connection closes normally.
  async receive() {
    if (!this.#inbox.length) this.end();
    this.closed.throwIfAborted();
    const message = this.#inbox.shift();
    if (message.values) {
      // The reply names the last fact, which asked for it.
      const { first, facts } = this.sent.at(-1).batch;
      message.values.readId = first + facts.length - 1;
    } else if (!message.found) {
      this.#epoch++;
    }
    return pack(Frame, { id: "job", assignment: { slot: 1, epoch: this.#epoch }, ...message });
  }

  end() {
    this.#ended.abort(new ConnectionClosed(1000, ""));
  }

  facts() {
    return this.sent.flatMap(({ batch }) => batch?.facts ?? []);
  }

  ends() {
    return this.facts().flatMap(({ end }) => end ?? []);
  }
}

/** Run one session until it ends, and return the error that ended it. */
async function run(app, peer, bytes = artifact) {
  const session = core.open(bytes);
  try {
    return await new Worker(core, session, app, peer).run().then(assert.fail, (error) => error);
  } finally {
    session.close();
  }
}

/** The shipping application with some callbacks replaced. */
function shippingWith({ functions, book }) {
  const app = shipping("/nonexistent/carrier.log");
  return {
    functions: { ...app.functions, ...functions },
    actions: { book: { ...app.actions.book, ...book } },
  };
}

const ship = () => ({ invoke: { owner: "ship:A", fn: "ship", args: JSON.stringify(ORDER) } });
const missing = () => ({ found: { reference: { position: 1, occurrence: "quote" } } });
const rate = () => ({ values: { payload: '{"price": 4}' } });
const blocked = () => ({ values: { blocked: true } });
const answer = (fields) => ({ values: { answers: [fields] } });
const request = { action: "book", key: "A", owner: "ship:A", operation: "op-1", target: TARGET };

test("a workflow runs a nested compute, a read, a policy and a commit", async () => {
  const peer = new Peer(ship(), missing(), rate(), answer({ result: '"truck-A"' }));
  const error = await run(shippingWith({}), peer);
  assert.ok(error instanceof ConnectionClosed, error);
  const [declared] = peer.facts().flatMap(({ declare }) => declare ?? []);
  assert.equal(declared.payload, TARGET);
  assert.equal(declared.rules.rules[0].take.units.constant, 3);
  assert.deepEqual(
    peer.ends().map(({ result }) => result),
    ["12", '"truck-A/12"'],
  );
  assert.ok(peer.sent.at(-1).finish);
});

test("a refusal reaches the fallback and an unknown outcome does not", async () => {
  const refused = new Peer(ship(), missing(), rate(), answer({ refusal: "full" }));
  await run(shippingWith({}), refused);
  assert.equal(refused.ends().at(-1).result, '"declined"');

  const unknown = new Peer(ship(), missing(), rate(), answer({ unknown: "lost" }));
  await run(shippingWith({}), unknown);
  assert.equal(unknown.ends().at(-1).paused, true);
});

test("a blocked row unwinds both callbacks and the session takes the next job", async () => {
  const events = [];
  const app = shippingWith({
    functions: {
      async quote(ctx, order) {
        try {
          return (await ctx.read("app.rates", order.zone)).price;
        } finally {
          await assert.rejects(ctx.read("app.rates", order.zone));
          events.push("cleanup");
        }
      },
      // Catching the unwinding does not turn it into a result.
      async ship(ctx, order) {
        try {
          return `${await ctx.call("quote", order)}`;
        } catch {
          events.push("caught");
          return "wrong";
        }
      },
    },
  });
  const peer = new Peer(ship(), missing(), blocked(), ship());
  const error = await run(app, peer);
  assert.ok(error instanceof ConnectionClosed, error);
  assert.deepEqual(
    peer.ends().map(({ outcome }) => outcome),
    ["suspended", "suspended"],
  );
  // The second job got as far as its first lookup.
  assert.equal(peer.facts().filter(({ lookup }) => lookup).length, 2);
  assert.deepEqual(events, ["cleanup", "caught", "caught"]);
});

test("an error ends the session, and cleanup cannot ask for more", async () => {
  const failure = new Error("secret");
  let late;
  const app = shippingWith({
    functions: {
      async quote() {
        throw failure;
      },
      async ship(ctx, order) {
        try {
          return await ctx.call("quote", order);
        } finally {
          late = await ctx.read("app.rates", "West").catch((error) => error);
        }
      },
    },
  });
  const peer = new Peer(ship(), missing());
  assert.equal(await run(app, peer), failure);
  assert.equal(late, failure);
  assert.ok(peer.sent.at(-1).failure);
  assert.ok(!JSON.stringify(peer.sent).includes("secret"));
});

test("a policy that fails ends the session before the declaration", async () => {
  const failure = new Error("no rules");
  const policy = () => {
    throw failure;
  };
  const peer = new Peer(ship(), missing(), rate());
  assert.equal(await run(shippingWith({ book: { policy } }), peer), failure);
  assert.ok(!peer.facts().some(({ declare }) => declare));
});

test("only an explicit refusal says that an action did not happen", async (t) => {
  t.mock.method(console, "error", () => {});
  const rejects = (error) => async () => {
    throw error;
  };
  const cases = [
    ["result", async () => "truck-A"],
    ["refusal", rejects(new Refused("full"))],
    ["unknown", rejects(new Unknown("lost"))],
    ["unknown", rejects(new Error("secret"))],
    // Neither of these fits the schema of a receipt.
    ["unknown", async () => 7],
    ["unknown", async () => 1.5],
  ];
  for (const [status, apply] of cases) {
    const peer = new Peer({ act: request });
    const error = await run(shippingWith({ book: { apply } }), peer);
    assert.ok(error instanceof ConnectionClosed, error);
    const { outcome } = peer.sent.at(-1);
    assert.equal(outcome.status, status);
    assert.ok(!JSON.stringify(outcome).includes("secret"));
  }
});

test("a timeout stops the handler and leaves the action unknown", async () => {
  const quick = structuredClone(declarations);
  quick.actions[0].provider.timeoutMs = 20;
  let signal;
  const apply = (ctx) => {
    signal = ctx.signal;
    return new Promise(() => {});
  };
  const peer = new Peer({ act: request });
  await run(shippingWith({ book: { apply } }), peer, core.build(quick).artifact);
  assert.equal(peer.sent.at(-1).outcome.status, "unknown");
  assert.ok(signal.aborted);
});

test("a closed connection stops a handler and sends nothing", async () => {
  const peer = new Peer({ act: request });
  const apply = () => {
    peer.end();
    return new Promise(() => {});
  };
  const error = await run(shippingWith({ book: { apply } }), peer);
  assert.ok(error instanceof ConnectionClosed, error);
  assert.equal(peer.sent.length, 1, "only the hello frame");
});

test("a lookup finds a booking without making one", async (t) => {
  const directory = mkdtempSync(join(tmpdir(), "mz-example-js-"));
  t.after(() => rmSync(directory, { recursive: true }));
  const log = join(directory, "carrier.log");
  const peer = new Peer({ inquire: request }, { act: request }, { inquire: request });
  await run(shipping(log), peer);
  assert.deepEqual(
    peer.sent.flatMap(({ outcome }) => outcome?.status ?? []),
    ["unknown", "result", "result"],
  );
  assert.equal(readFileSync(log, "utf8"), "op-1\n");
});

test("serve closes the session if it cannot start", async () => {
  const server = createServer().listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = `ws://127.0.0.1:${server.address().port}`;
  server.close();
  await once(server, "close");

  let session;
  const recording = { open: (bytes) => (session = core.open(bytes)) };
  await assert.rejects(serve(recording, shippingWith({}), artifact, address), ConnectionClosed);
  assert.throws(() => session.step({}), /session is closed/);
  await assert.rejects(serve(recording, { functions: {} }, artifact, address), /no function/);
  assert.throws(() => session.step({}), /session is closed/);
  await assert.rejects(serve(core, shippingWith({}), Buffer.from("bad"), address), /refused the artifact/);
});

test("every handler that the artifact names is required", () => {
  for (const handler of ["apply", "lookup", "policy"]) {
    assert.throws(() => checkBindings(shippingWith({ book: { [handler]: undefined } }), artifact), /book/);
  }
});

test("the order of declarations does not change the artifact", () => {
  const reversed = Object.fromEntries(
    Object.entries(declarations).map(([name, value]) => [name, Array.isArray(value) ? value.toReversed() : value]),
  );
  assert.deepEqual(core.build(reversed).artifact, artifact);
  const [quote, ship] = declarations.functions;
  const invalid = { ...declarations, functions: [quote, { ...ship, calls: ["absent"] }] };
  assert.throws(() => core.build(invalid), /invalid declarations/);
});

test("values are canonical and numbers are never rounded", () => {
  assert.equal(core.encode(ORDER), TARGET);
  assert.equal(core.encode(undefined), "null");
  assert.throws(() => core.encode(2 ** 53), RangeError);
  assert.throws(() => core.encode(0.5), RangeError);
  assert.throws(() => core.encode(() => {}), TypeError);
  // Even a decimal that becomes an integer in JavaScript must keep its wire type.
  for (const number of ["9007199254740993", "1.0", "1e0", "1.00000000000000001", "-0"]) {
    assert.throws(() => decode(number), RangeError);
  }
});

/** A new instance whose exports the test can see or replace. */
function instrumented(replace = () => ({})) {
  const { Instance } = WebAssembly;
  let exports;
  WebAssembly.Instance = function (...args) {
    const original = new Instance(...args).exports;
    exports = { ...original, ...replace(original) };
    return { exports };
  };
  try {
    return { core: new Core(), exports };
  } finally {
    WebAssembly.Instance = Instance;
  }
}

test("calls and sessions release their memory", () => {
  const { core, exports } = instrumented();
  const repeat = (count) => {
    for (let i = 0; i < count; i++) {
      core.build(declarations);
      const session = core.open(artifact);
      assert.equal(session.step({ frame: Buffer.from("bad") }).transfer, "closed");
      session.close();
      session.close();
      assert.throws(() => core.open(Buffer.from("bad")));
    }
    return exports.memory.buffer.byteLength;
  };
  const before = repeat(100);
  assert.equal(repeat(3000), before);
});

test("nothing calls an instance again after a trap", () => {
  const trap = new WebAssembly.RuntimeError("unreachable");
  let calls = 0;
  const { core } = instrumented((original) => ({
    mz_step() {
      calls = 0;
      throw trap;
    },
    mz_dealloc(...args) {
      calls++;
      original.mz_dealloc(...args);
    },
    mz_close() {
      calls++;
    },
  }));
  const session = core.open(artifact);
  assert.throws(() => session.step({}), trap);
  session.close();
  assert.throws(() => core.encode(1), trap);
  assert.equal(calls, 0);
});
