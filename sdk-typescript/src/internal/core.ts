// Loads the Wasm module of the Rust core and exchanges protobuf messages with it.
//
// The module has no imports, so it cannot call the host. sdk-core/ffi/include/mz_sdk_ffi.h defines the
// functions and who owns the memory.
import { readFileSync } from "node:fs";
import {
  Application,
  BuildResult,
  Expansion,
  Identity,
  Input,
  LinkInput,
  LinkOutput,
  Output,
  RuleRequest,
  RuleResult,
  Rules,
  Schema,
  ValueRequest,
  ValueResult,
  pack,
  unpack,
} from "./wire.js";

const ABI_VERSION = 2;

// The scratch memory of a call holds a session pointer and then an MzBuffer, which is a pointer and a
// length. Each takes 4 bytes.
const SCRATCH = 12;
const BUFFER = 4;
const LENGTH = 8;

/** The part of the C ABI that this host uses. Pointers and lengths are 32-bit integers. */
export interface CoreExports {
  readonly memory: { readonly buffer: ArrayBuffer };
  mz_abi_version(): number;
  mz_alloc(size: number): number;
  mz_dealloc(data: number, size: number): void;
  mz_free(output: number): void;
  mz_build(data: number, length: number, output: number): number;
  mz_expand(data: number, length: number, output: number): number;
  mz_plan(data: number, length: number, output: number): number;
  mz_rules(data: number, length: number, output: number): number;
  mz_value(data: number, length: number, output: number): number;
  mz_open(data: number, length: number, session: number, output: number): number;
  mz_step(session: number, data: number, length: number, output: number): number;
  mz_close(session: number): void;
  mz_link_open(link: number): number;
  mz_link_step(link: number, data: number, length: number, output: number): number;
  mz_link_close(link: number): void;
}

// The types of Node do not declare this global, and the library "dom" would add every browser global.
declare const WebAssembly: {
  readonly Module: new (bytes: Uint8Array) => object;
  readonly Instance: new (module: object, imports: object) => { readonly exports: CoreExports };
};

let compiled: object | undefined;

/** A new instance of the module beside this file, with memory of its own. */
export function instantiate(): CoreExports {
  compiled ??= new WebAssembly.Module(readFileSync(new URL("./mz_sdk_ffi.wasm", import.meta.url)));
  return new WebAssembly.Instance(compiled, {}).exports;
}

// JavaScript numbers cannot hold every 64-bit integer, and they do not keep 1 and 1.0 apart. A number
// that could change is an error.
function exact(value: unknown, source?: string): unknown {
  if (
    typeof value === "number" &&
    (!Number.isSafeInteger(value) || Object.is(value, -0) || (source !== undefined && /[.eE]/.test(source)))
  ) {
    throw new RangeError("only safe integers are supported as numbers");
  }
  return value;
}

/** Parse JSON. A number that is not written as a safe integer is a RangeError. */
export function decode(json: string): unknown {
  return JSON.parse(json, (_key, value: unknown, context?: { source?: string }) => exact(value, context?.source));
}

/** One instance of the module. Its sessions share the memory and end with it after a trap. */
export class Core {
  readonly #wasm: CoreExports;
  #trap: { readonly error: unknown } | undefined;

  constructor(wasm: CoreExports = instantiate()) {
    this.#wasm = wasm;
    const version = this.#invoke(() => wasm.mz_abi_version());
    if (version !== ABI_VERSION) throw new Error(`the core has ABI version ${version}, not ${ABI_VERSION}`);
  }

  get trapped(): boolean {
    return this.#trap !== undefined;
  }

  /** Build an artifact from structural declarations, which can be in any order. */
  build(application: object): { artifact: Uint8Array; fingerprint: string } {
    return built(this.#transform("mz_build", pack(Application, application)));
  }

  /** Like `build`, for the fields of an Expansion, which describes models, loops, sagas and agents. */
  expand(expansion: object): { artifact: Uint8Array; fingerprint: string } {
    return built(this.#transform("mz_expand", pack(Expansion, expansion)));
  }

  /**
   * Advance a plan by one event. The request and the response are JSON, and a refused event gives a
   * response with an `error`. The class Plan keeps the state between events.
   */
  plan(json: string): string {
    return new TextDecoder().decode(this.#transform("mz_plan", new TextEncoder().encode(json)));
  }

  /** Check the rules of a policy against an artifact, and serialize them in normalized form. */
  rules(artifact: Uint8Array, rules: object): Uint8Array {
    const request = pack(RuleRequest, { artifact, rules: pack(Rules, rules) });
    const result = unpack(RuleResult, this.#transform("mz_rules", request));
    if (result.result !== "rules") throw new Error(`invalid rules: ${result.error}`);
    return result.rules;
  }

  /** The canonical JSON of a value. Undefined becomes null. */
  encode(value: unknown): string {
    // The declared type of stringify leaves out that a function or symbol has no JSON.
    const json: string | undefined = JSON.stringify(value ?? null, (_key, item: unknown) => exact(item));
    if (json === undefined) throw new TypeError(`a ${typeof value} has no JSON`);
    return this.canonicalize(json);
  }

  /** The canonical text of JSON in any spelling. No number passes through JavaScript. */
  canonicalize(json: string): string {
    return this.#value({ json, canonicalize: {} });
  }

  /** The canonical text of JSON in any spelling, after a check against a schema. */
  validate(json: string, schema: object): string {
    return this.#value({ json: this.canonicalize(json), validate: { schema: pack(Schema, schema) } });
  }

  /** The key of a target, after a check against its schema. Without fields the target is the key. */
  identify(json: string, schema: object, identity: object): string {
    return this.#value({
      json: this.canonicalize(json),
      identify: { schema: pack(Schema, schema), identity: pack(Identity, identity) },
    });
  }

  /** Open a session. The caller has to close it. */
  open(artifact: Uint8Array): Session {
    const { session, output } = this.#call("mz_open", artifact, (data, length, handle, out) =>
      this.#wasm.mz_open(data, length, handle, out),
    );
    // After a trap the session is gone with its instance.
    const close = () => {
      if (!this.#trap) this.#invoke(() => this.#wasm.mz_close(session));
    };
    try {
      const first = unpack(Output, output);
      if (first.transfer === "closed") throw new Error(`the core refused the artifact: ${first.closed.message}`);
      const step = (input: Uint8Array) =>
        this.#call("mz_step", input, (data, length, _session, out) =>
          this.#wasm.mz_step(session, data, length, out),
        ).output;
      return new Session(step, close, first);
    } catch (error) {
      close();
      throw error;
    }
  }

  /** Open the connection that the workers of a process share. The caller has to close it. */
  link(): Link {
    const { session: link } = this.#call("mz_link_open", new Uint8Array(), (_data, _length, handle) =>
      this.#wasm.mz_link_open(handle),
    );
    const close = () => {
      if (!this.#trap) this.#invoke(() => this.#wasm.mz_link_close(link));
    };
    const step = (input: Uint8Array) =>
      this.#call("mz_link_step", input, (data, length, _session, out) =>
        this.#wasm.mz_link_step(link, data, length, out),
      ).output;
    return new Link(step, close);
  }

  #value(request: object): string {
    const result = unpack(ValueResult, this.#transform("mz_value", pack(ValueRequest, request)));
    if (result.result !== "value") throw new Error(`invalid value: ${result.error}`);
    return result.value;
  }

  // Call an operation that needs no session.
  #transform(name: "mz_build" | "mz_expand" | "mz_plan" | "mz_rules" | "mz_value", input: Uint8Array): Uint8Array {
    return this.#call(name, input, (data, length, _session, out) => this.#wasm[name](data, length, out)).output;
  }

  // Copy the input into the module and the output out of it, and release both. The operation gets the
  // input, the place for a session pointer and the place for an MzBuffer.
  #call(
    name: string,
    input: Uint8Array,
    operation: (data: number, length: number, session: number, output: number) => number,
  ): { session: number; output: Uint8Array } {
    const size = Math.max(input.length, 1);
    const data = this.#allocate(size);
    try {
      const scratch = this.#allocate(SCRATCH);
      try {
        new Uint8Array(this.#wasm.memory.buffer, data, size).set(input);
        const status = this.#invoke(() => operation(data, input.length, scratch, scratch + BUFFER));
        if (status !== 0) throw new Error(`${name} returned status ${status}`);
        // Any call can grow the memory, which detaches older views.
        const { buffer } = this.#wasm.memory;
        const result = new DataView(buffer, scratch, SCRATCH);
        const start = result.getUint32(BUFFER, true);
        const length = result.getUint32(LENGTH, true);
        return { session: result.getUint32(0, true), output: new Uint8Array(buffer, start, length).slice() };
      } finally {
        // The scratch memory starts as zeros, so this is also valid if the call wrote no output.
        this.#invoke(() => this.#wasm.mz_free(scratch + BUFFER));
        this.#invoke(() => this.#wasm.mz_dealloc(scratch, SCRATCH));
      }
    } finally {
      this.#invoke(() => this.#wasm.mz_dealloc(data, size));
    }
  }

  #allocate(size: number): number {
    // Wasm returns a signed integer, and a pointer is unsigned.
    const start = this.#invoke(() => this.#wasm.mz_alloc(size)) >>> 0;
    if (start === 0) throw new Error("the core is out of memory");
    return start;
  }

  // A trap leaves the instance in an unknown state, so nothing calls it again.
  #invoke<T>(operation: () => T): T {
    if (this.#trap) throw this.#trap.error;
    try {
      return operation();
    } catch (error) {
      this.#trap = { error };
      throw error;
    }
  }
}

function built(output: Uint8Array): { artifact: Uint8Array; fingerprint: string } {
  const { artifact, fingerprint, error } = unpack(BuildResult, output);
  if (error) throw new Error(`invalid declarations: ${error}`);
  if (!artifact || !fingerprint) throw new Error("the core returned no artifact");
  return { artifact, fingerprint };
}

/** One worker, as the core sees it. */
export class Session {
  /** The output of opening the session, which has the hello. */
  first: Output;
  readonly #step: (input: Uint8Array) => Uint8Array;
  #close: (() => void) | undefined;

  constructor(step: (input: Uint8Array) => Uint8Array, close: () => void, first: Output) {
    this.#step = step;
    this.#close = close;
    this.first = first;
  }

  /** Say in the hello which code this worker runs. An empty text stands for code that nobody can identify. */
  introduce(code: string): void {
    this.first = this.step({ introduce: { language: "typescript", code } });
  }

  /** The frame that asks the runtime for no more jobs. Take it before the first job, and send it at any time. */
  farewell(): Uint8Array {
    const [frame] = this.step({ leave: {} }).frames;
    if (!frame) throw new Error("the core has no farewell");
    return frame;
  }

  /** Apply one operation, such as `{ frame }` or `{ complete: { token, result } }`. */
  step(input: object): Output {
    if (!this.#close) throw new Error("the session is closed");
    return unpack(Output, this.#step(pack(Input, input)));
  }

  /** Release the session. Only the first call has an effect. */
  close(): void {
    const close = this.#close;
    this.#close = undefined;
    close?.();
  }
}

/** The connection that the workers of a process share, without its socket. */
export class Link {
  readonly #step: (input: Uint8Array) => Uint8Array;
  #close: (() => void) | undefined;

  constructor(step: (input: Uint8Array) => Uint8Array, close: () => void) {
    this.#step = step;
    this.#close = close;
  }

  /** Apply one input, such as `{ received }` or `{ next: {} }`. */
  step(input: object): LinkOutput {
    if (!this.#close) throw new Error("the link is closed");
    return unpack(LinkOutput, this.#step(pack(LinkInput, input)));
  }

  /** Release the link. Only the first call has an effect. */
  close(): void {
    const close = this.#close;
    this.#close = undefined;
    close?.();
  }
}
