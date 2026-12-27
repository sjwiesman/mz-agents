// Drives mz_sdk_ffi.wasm for test_parity.py, with nothing but Node's own WebAssembly.
//
// Each line of stdin is a request {op, session, data} and gets one line back. Bytes travel as hex. A
// failed assertion ends the process, and the test reports it.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createInterface } from "node:readline";

const module = new WebAssembly.Module(readFileSync(process.argv[2]));
assert.deepEqual(WebAssembly.Module.imports(module), []);
const core = new WebAssembly.Instance(module, {}).exports;
assert.equal(core.mz_abi_version(), 2);

// Scratch space for a MzSession* and then a MzBuffer, whose pointer and length have 32 bits each.
const SCRATCH = 12;
const BUFFER = 4;

// A call can grow the memory, which detaches older views. Make a new view for each access.
const view = (start, length) => new Uint8Array(core.memory.buffer, start, length);

function alloc(length) {
  const start = core.mz_alloc(length) >>> 0;
  assert.ok(start !== 0 && start % 8 === 0, `mz_alloc returned ${start}`);
  return start;
}

// The last output stays allocated until the next call has returned, and has to survive it.
let held = null;
function release() {
  if (!held) return;
  assert.deepEqual(Buffer.from(view(held.start, held.output.length)), held.output);
  core.mz_free(held.scratch + BUFFER);
  core.mz_dealloc(held.scratch, SCRATCH);
  held = null;
}

function call(invoke, input) {
  const size = Math.max(input.length, 1);
  const data = alloc(size);
  const scratch = alloc(SCRATCH);
  view(data, size).set(input);
  view(scratch, SCRATCH).fill(0);
  assert.equal(invoke(data, input.length, scratch, scratch + BUFFER), 0);
  // The core may not keep a pointer to its input.
  view(data, size).fill(0xff);
  core.mz_dealloc(data, size);
  const [session, start, length] = new Uint32Array(core.memory.buffer, scratch, 3);
  const output = Buffer.from(view(start, length));
  release();
  held = { scratch, start, output };
  return { session, data: output.toString("hex") };
}

const operations = {
  plan: ({ data }) =>
    call((start, length, _, out) => core.mz_plan(start, length, out), Buffer.from(data, "hex")),
  rules: ({ data }) =>
    call((start, length, _, out) => core.mz_rules(start, length, out), Buffer.from(data, "hex")),
  value: ({ data }) =>
    call((start, length, _, out) => core.mz_value(start, length, out), Buffer.from(data, "hex")),
  expand: ({ data }) =>
    call((start, length, _, out) => core.mz_expand(start, length, out), Buffer.from(data, "hex")),
  build: ({ data }) =>
    call((start, length, _, out) => core.mz_build(start, length, out), Buffer.from(data, "hex")),
  open: ({ data }) => call(core.mz_open, Buffer.from(data, "hex")),
  step: ({ session, data }) =>
    call((start, length, _, out) => core.mz_step(session, start, length, out), Buffer.from(data, "hex")),
  close: ({ session }) => {
    core.mz_close(session);
    release();
    return {};
  },
  link: () => {
    const scratch = alloc(SCRATCH);
    assert.equal(core.mz_link_open(scratch), 0);
    const [session] = new Uint32Array(core.memory.buffer, scratch, 1);
    core.mz_dealloc(scratch, SCRATCH);
    assert.notEqual(session, 0);
    return { session };
  },
  link_step: ({ session, data }) =>
    call((start, length, _, out) => core.mz_link_step(session, start, length, out), Buffer.from(data, "hex")),
  link_close: ({ session }) => {
    core.mz_link_close(session);
    release();
    return {};
  },
  memory: () => ({ bytes: core.memory.buffer.byteLength }),
};

for await (const line of createInterface({ input: process.stdin })) {
  const request = JSON.parse(line);
  process.stdout.write(`${JSON.stringify(operations[request.op](request))}\n`);
}
