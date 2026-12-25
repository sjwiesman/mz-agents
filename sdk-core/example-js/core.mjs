// Loads the Wasm module of the worker core and exchanges protobuf messages with it.
import { readFileSync } from "node:fs";
import { isAbsolute, join, resolve } from "node:path";
import protobuf from "protobufjs";

const REPOSITORY = resolve(import.meta.dirname, "../..");
const WASM =
  process.env.MZ_SDK_WASM ??
  join(REPOSITORY, "sdk-core/target/wasm32-unknown-unknown/release/mz_sdk_ffi.wasm");
const ABI_VERSION = 1;

// The scratch memory of a call holds a session pointer and then an MzBuffer, which is a pointer and a
// length. Each takes 4 bytes.
const SCRATCH = 12;
const BUFFER = 4;

const schemas = new protobuf.Root();
schemas.resolvePath = (_, path) => (isAbsolute(path) ? path : join(REPOSITORY, "proto", path));
schemas.loadSync([
  join(REPOSITORY, "sdk-core/proto/host.proto"),
  "mz_workflows_contracts/application.proto",
  "mz_workflows_contracts/rules.proto",
]);

export const Application = schemas.lookupType("mz_workflows_contracts.Application");
export const Rules = schemas.lookupType("mz_workflows_contracts.Rules");
const BuildResult = schemas.lookupType("mz_workflows.host.BuildResult");
const ValueRequest = schemas.lookupType("mz_workflows.host.ValueRequest");
const ValueResult = schemas.lookupType("mz_workflows.host.ValueResult");
const Input = schemas.lookupType("mz_workflows.host.Input");
const Output = schemas.lookupType("mz_workflows.host.Output");

export const pack = (type, fields) => type.encode(type.fromObject(fields)).finish();

// A plain object without the fields that are absent. Each oneof adds a property that names its field.
export const unpack = (type, bytes) =>
  type.toObject(type.decode(bytes), { longs: Number, enums: String, oneofs: true });

// JavaScript numbers cannot hold every 64-bit integer, and they do not keep 1 and 1.0 apart. This
// sample refuses the numbers that it could change.
function exact(value, source) {
  if (typeof value === "number" &&
      (!Number.isSafeInteger(value) || Object.is(value, -0) || (source && /[.eE]/.test(source)))) {
    throw new RangeError("this sample supports only safe integers");
  }
  return value;
}

export const decode = (json) => JSON.parse(json, (_, value, context) => exact(value, context.source));

/** One instance of the module. Its sessions share the memory and end with it after a trap. */
export class Core {
  #wasm;
  #trap;

  constructor(path = WASM) {
    this.#wasm = new WebAssembly.Instance(new WebAssembly.Module(readFileSync(path)), {}).exports;
    const version = this.#invoke("mz_abi_version");
    if (version !== ABI_VERSION) throw new Error(`the core has ABI version ${version}, not ${ABI_VERSION}`);
  }

  /** Build an artifact from structural declarations, which can be in any order. */
  build(application) {
    const { artifact, fingerprint, error } = unpack(
      BuildResult,
      this.#call("mz_build", pack(Application, application)).output,
    );
    if (error) throw new Error(`invalid declarations: ${error}`);
    return { artifact, fingerprint };
  }

  /** The canonical JSON of a value. */
  encode(value) {
    const json = JSON.stringify(value ?? null, (_, item) => exact(item));
    if (json === undefined) throw new TypeError(`a ${typeof value} has no JSON`);
    const request = pack(ValueRequest, { json, canonicalize: {} });
    const result = unpack(ValueResult, this.#call("mz_value", request).output);
    if (result.result !== "value") throw new Error(`invalid value: ${result.error}`);
    return result.value;
  }

  /** Open a session. The caller has to close it. */
  open(artifact) {
    const { session, output } = this.#call("mz_open", artifact);
    const close = () => this.#trap || this.#invoke("mz_close", session);
    try {
      const first = unpack(Output, output);
      if (first.transfer === "closed") throw new Error(`the core refused the artifact: ${first.closed.message}`);
      return new Session((input) => this.#call("mz_step", input, session).output, close, first);
    } catch (error) {
      close();
      throw error;
    }
  }

  // Copy the input into the module and the output out of it, and release both.
  #call(name, input, ...session) {
    const size = Math.max(input.length, 1);
    const data = this.#allocate(size);
    try {
      const scratch = this.#allocate(SCRATCH);
      try {
        this.#view(data, size).set(input);
        const status = this.#invoke(
          name,
          ...session,
          data,
          input.length,
          ...(name === "mz_open" ? [scratch] : []),
          scratch + BUFFER,
        );
        if (status !== 0) throw new Error(`${name} returned status ${status}`);
        const [handle, start, length] = new Uint32Array(this.#wasm.memory.buffer, scratch, 3);
        return { session: handle, output: this.#view(start, length).slice() };
      } finally {
        // The scratch memory starts as zeros, so this is also valid if the call wrote no output.
        this.#invoke("mz_free", scratch + BUFFER);
        this.#invoke("mz_dealloc", scratch, SCRATCH);
      }
    } finally {
      this.#invoke("mz_dealloc", data, size);
    }
  }

  #allocate(size) {
    const start = this.#invoke("mz_alloc", size) >>> 0;
    if (start === 0) throw new Error("the core is out of memory");
    return start;
  }

  // Any call can grow the memory, which detaches older views.
  #view(start, length) {
    return new Uint8Array(this.#wasm.memory.buffer, start, length);
  }

  // A trap leaves the instance in an unknown state, so nothing calls it again.
  #invoke(name, ...args) {
    if (this.#trap) throw this.#trap;
    try {
      return this.#wasm[name](...args);
    } catch (error) {
      this.#trap = error;
      throw error;
    }
  }
}

class Session {
  #step;
  #close;

  constructor(step, close, first) {
    this.#step = step;
    this.#close = close;
    /** The output of opening the session. */
    this.first = first;
  }

  step(input) {
    if (!this.#close) throw new Error("the session is closed");
    return unpack(Output, this.#step(pack(Input, input)));
  }

  close() {
    const close = this.#close;
    this.#close = undefined;
    close?.();
  }
}
