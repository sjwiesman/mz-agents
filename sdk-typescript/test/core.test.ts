// Tests of the boundary to the Rust core. They need the Wasm module, and no database or network.
//
// The tests play the runtime, so they write network frames. Their schema is in this repository and is
// not part of the package. The compiled file has to be in sdk-typescript/build/test.
import assert from "node:assert/strict";
import { join, resolve } from "node:path";
import { test } from "node:test";
import protobuf from "protobufjs";
import { Core, decode, instantiate } from "../src/internal/core.js";
import { Application, Rules, pack, unpack } from "../src/internal/wire.js";

const PROTO = resolve(import.meta.dirname, "../../../proto");
const network = new protobuf.Root();
network.resolvePath = (_origin, path) => join(PROTO, path);
network.loadSync("mz_workflows_contracts/protocol/runtime.proto");
const Frame = network.lookupType("mz_workflows_contracts.protocol.Frame");

const MAX_INT64 = "9223372036854775807";
// The first integer that a JavaScript number cannot hold.
const UNSAFE = "9007199254740993";

const text = { text: {} };
const order = {
  record: {
    fields: [
      { name: "id", type: text },
      { name: "boxes", type: { integer: {} } },
    ],
  },
};
const TARGET = '{"boxes":3,"id":"A"}';

const declarations = {
  version: 1,
  build: "core-test-1",
  views: [{ name: "app.orders", keyColumn: "id", row: { root: order } }],
  functions: [
    { name: "ship", workflow: { over: "app.orders" }, result: { root: text }, maintain: ["book"] },
    { name: "count", compute: { args: { root: { tuple: { items: [order] } } } }, result: { root: { integer: {} } } },
  ],
  actions: [
    {
      name: "book",
      target: { root: order },
      identity: { fields: ["id"] },
      provider: { receipt: { root: text }, timeoutMs: 5_000, lookupMs: 30_000, update: true, undo: true },
    },
  ],
};

const core = new Core();
const { artifact, fingerprint } = core.build(declarations);

function assignment(message: object, epoch = "1"): { frame: Uint8Array } {
  const frame = Frame.fromObject({ id: "job", assignment: { slot: 1, epoch }, ...message });
  return { frame: Frame.encode(frame).finish() };
}

test("the order of declarations does not change the artifact", () => {
  const reversed = { ...declarations, functions: declarations.functions.toReversed() };
  const again = core.build(reversed);
  assert.deepEqual(again.artifact, artifact);
  assert.equal(again.fingerprint, fingerprint);
  assert.throws(() => core.build({ ...declarations, views: [] }), /invalid declarations/);
});

test("an artifact decodes to typed declarations", () => {
  const app = unpack(Application, artifact);
  assert.deepEqual(app.functions.map(({ name, kind }) => [name, kind]), [
    ["count", "compute"],
    ["ship", "workflow"],
  ]);
  assert.deepEqual(app.observables, []);
  const [book] = app.actions;
  assert.ok(book?.kind === "provider");
  assert.equal(book.provider.timeoutMs, "5000");
  assert.equal(book.provider.update, true);
  assert.equal(book.provider.compensate, undefined);
});

test("values are canonical and numbers are never rounded", () => {
  assert.equal(core.encode({ id: "A", boxes: 3 }), TARGET);
  assert.equal(core.encode(undefined), "null");
  for (const number of [2 ** 53, 0.5, -0, NaN, Infinity]) {
    assert.throws(() => core.encode(number), RangeError);
    assert.throws(() => core.encode({ nested: [number] }), RangeError);
  }
  assert.throws(() => core.encode(() => {}), TypeError);
  assert.throws(() => core.encode(Symbol("value")), TypeError);
  assert.throws(() => core.encode(1n), TypeError);

  assert.deepEqual(decode(' {"boxes": 3, "id": "A"}'), { boxes: 3, id: "A" });
  // Even a decimal that becomes an integer in JavaScript must keep its wire type.
  for (const number of [UNSAFE, "1.0", "1e0", "1.00000000000000001", "-0"]) {
    assert.throws(() => decode(number), RangeError);
    assert.throws(() => decode(`{"nested":[${number}]}`), RangeError);
  }
});

test("validate accepts any spelling and returns the canonical text", () => {
  const schema = { root: order };
  assert.equal(core.validate('{ "id": "A", "boxes": 3 }', schema), TARGET);
  // The text never becomes a JavaScript number.
  assert.equal(core.validate(UNSAFE, { root: { integer: {} } }), UNSAFE);
  assert.throws(() => core.validate('{"id":"A"}', schema), /invalid value/);
  assert.throws(() => core.validate("{", schema), /invalid value/);

  // A schema from an artifact works like one that the host wrote.
  const [book] = unpack(Application, artifact).actions;
  assert.ok(book);
  assert.equal(core.validate(TARGET, book.target), TARGET);
});

test("messages keep 64-bit integers and refuse rounded ones", () => {
  const pool = (fixed: unknown) => ({ pools: [{ name: "trucks", fixed }] });
  for (const fixed of [MAX_INT64, BigInt(MAX_INT64)]) {
    const [trucks] = unpack(Application, pack(Application, pool(fixed))).pools;
    assert.deepEqual(trucks, { name: "trucks", supply: "fixed", fixed: MAX_INT64 });
  }
  for (const fixed of [2 ** 53, 0.5, NaN, 2n ** 63n]) {
    assert.throws(() => pack(Application, pool(fixed)), RangeError);
  }
  assert.deepEqual(unpack(Rules, pack(Rules, {})), { rules: [] });
});

test("a session runs a workflow and keeps 64-bit integers", () => {
  const session = core.open(artifact);
  try {
    assert.equal(session.first.transfer, "idle");
    assert.equal(session.first.frames.length, 1);

    const output = session.step(assignment({ invoke: { owner: "ship:A", fn: "ship", args: TARGET } }, UNSAFE));
    assert.ok(output.transfer === "run");
    const { token, fn, args } = output.run;
    assert.equal(typeof token, "string");
    assert.equal(fn, "ship");
    assert.equal(args, TARGET);

    const clock = session.step({ clock: { token } });
    assert.ok(clock.transfer === "resume");
    assert.equal(clock.resume.token, token);
    assert.equal(clock.resume.readAtMs, UNSAFE);
    assert.deepEqual(clock.resume.results, []);
    assert.equal(clock.resume.value, undefined);

    const rejected = session.step({ complete: { token: BigInt(MAX_INT64), result: "null" } });
    assert.ok(rejected.transfer === "rejected");
    assert.equal(rejected.rejected.token, MAX_INT64);
    assert.equal(rejected.rejected.code, "CODE_INACTIVE_TOKEN");
    assert.deepEqual(rejected.frames, []);

    const done = session.step({ complete: { token, result: '"done"' } });
    assert.equal(done.transfer, "idle");
    assert.ok(done.frames.length > 0);
  } finally {
    session.close();
  }
});

test("a session asks for each handler of an action", () => {
  const act = { owner: "ship:A", action: "book", key: "A", operation: "op-1" };
  const receipt = '"truck-A"';
  const session = core.open(artifact);
  const run = (message: object, epoch: string, returned: string) => {
    const output = session.step(assignment(message, epoch));
    assert.ok(output.transfer === "provider");
    const { token } = output.provider;
    assert.equal(session.step({ providerResult: { token, returned } }).transfer, "idle");
    return output.provider;
  };
  try {
    const apply = run({ act: { ...act, target: TARGET } }, "1", receipt);
    assert.ok(apply.kind === "APPLY");
    assert.equal(apply.target, TARGET);
    assert.equal(apply.operation, "op-1");
    assert.equal(apply.timeoutMs, "5000");

    const lookup = run({ inquire: { ...act, target: TARGET } }, "2", receipt);
    assert.ok(lookup.kind === "LOOKUP");
    assert.equal(lookup.target, TARGET);

    const update = run({ act: { ...act, target: TARGET, previous: TARGET, receipt } }, "3", receipt);
    assert.ok(update.kind === "UPDATE");
    assert.equal(update.receipt, receipt);
    assert.equal(update.target, TARGET);

    const undo = run({ act: { ...act, previous: TARGET, receipt } }, "4", "null");
    assert.ok(undo.kind === "UNDO");
    assert.equal(undo.receipt, receipt);
  } finally {
    session.close();
  }
});

test("a closed session takes no input", () => {
  assert.throws(() => core.open(Buffer.from("bad")), /refused the artifact/);
  const session = core.open(artifact);
  const output = session.step({ frame: Buffer.from("bad") });
  assert.ok(output.transfer === "closed");
  assert.equal(output.closed.code, "CODE_PROTOCOL_ERROR");
  session.close();
  session.close();
  assert.throws(() => session.step({}), /session is closed/);
});

test("calls and sessions release their memory", () => {
  const wasm = instantiate();
  const core = new Core(wasm);
  const repeat = (count: number) => {
    for (let i = 0; i < count; i++) {
      core.build(declarations);
      core.validate(TARGET, { root: order });
      const session = core.open(artifact);
      session.step({ frame: Buffer.from("bad") });
      session.close();
      session.close();
      assert.throws(() => core.open(Buffer.from("bad")));
    }
    return wasm.memory.buffer.byteLength;
  };
  const before = repeat(100);
  assert.equal(repeat(3000), before);
});

test("nothing calls an instance again after a trap", () => {
  const trap = new Error("unreachable");
  const wasm = instantiate();
  let trapped = false;
  let calls = 0;
  const count = () => {
    if (trapped) calls++;
  };
  const broken = new Core({
    ...wasm,
    mz_alloc(size) {
      count();
      return wasm.mz_alloc(size);
    },
    mz_dealloc(data, size) {
      count();
      wasm.mz_dealloc(data, size);
    },
    mz_free(output) {
      count();
      wasm.mz_free(output);
    },
    mz_close(session) {
      count();
      wasm.mz_close(session);
    },
    mz_step() {
      trapped = true;
      throw trap;
    },
  });
  const session = broken.open(artifact);
  const other = broken.open(artifact);
  const isTrap = (error: unknown) => error === trap;
  assert.equal(broken.trapped, false);
  assert.throws(() => session.step({}), isTrap);
  assert.equal(broken.trapped, true);
  session.close();
  assert.throws(() => other.step({}), isTrap);
  other.close();
  assert.throws(() => broken.encode(1), isTrap);
  assert.throws(() => broken.open(artifact), isTrap);
  assert.equal(calls, 0);
  // Another instance has memory of its own.
  assert.equal(core.encode(1), "1");
});

test("a core with another ABI version is refused", () => {
  assert.throws(() => new Core({ ...instantiate(), mz_abi_version: () => 2 }), /ABI version 2/);
});
