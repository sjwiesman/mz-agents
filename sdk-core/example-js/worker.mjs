// Runs the callbacks of an application over one connection to the runtime.
//
// An application is an object with
//   functions  a callback (ctx, ...args) for each compute and (ctx, row) for each workflow
//   actions    for each action, `apply` and `lookup` handlers (ctx, target), and a `policy` that
//              returns a list of rules for a target
import { setTimeout as delay } from "node:timers/promises";
import { Application, Rules, decode, pack, unpack } from "./core.mjs";

const NORMAL = [1000, 1001];
const CLOSE_LIMIT_MS = 5000;

/** The action definitely did not happen. A handler throws it, and `ctx.commit` throws it to its caller. */
export class Refused extends Error {}

/** Nobody knows whether the action happened. It is separate from Refused so that no fallback runs. */
export class Unknown extends Error {}

/** Ends a callback that cannot go on in this job. A later job starts the function from the top. */
class Unwind extends Error {}

export class ConnectionClosed extends Error {
  constructor(code, reason) {
    super(`the connection closed with code ${code}${reason && `, ${reason}`}`);
    this.code = code;
  }
}

/** Serve jobs until the runtime closes the connection. Any other end is an error. */
export async function serve(core, app, artifact, address) {
  const session = core.open(artifact);
  let socket;
  try {
    checkBindings(app, artifact);
    socket = new Socket(address);
    await socket.opened;
    await new Worker(core, session, app, socket).run();
  } catch (error) {
    if (!(error instanceof ConnectionClosed && NORMAL.includes(error.code))) throw error;
  } finally {
    session.close();
    await socket?.close();
  }
}

/** Check that the application has everything that the artifact names. */
export function checkBindings(app, artifact) {
  const { functions = [], actions = [], observables = [] } = unpack(Application, artifact);
  const need = (present, what) => {
    if (!present) throw new Error(`the application has no ${what}`);
  };
  const support = (supported, what) => {
    if (!supported) throw new Error(`this sample does not support ${what}`);
  };
  support(!observables.length, "observables");
  for (const { name, kind } of functions) {
    support(kind !== "decision", `the decision ${name}`);
    need(Object.hasOwn(app.functions, name) && typeof app.functions[name] === "function", `function ${name}`);
  }
  for (const { name, kind, provider } of actions) {
    support(kind === "provider", `the ${kind} ${name}`);
    support(!provider.update && !provider.undo && !provider.compensate, `the extra handlers of ${name}`);
    const action = Object.hasOwn(app.actions ?? {}, name) ? app.actions[name] : undefined;
    need(typeof action?.apply === "function", `handler for ${name}`);
    need(!provider.lookupMs || typeof action.lookup === "function", `lookup for ${name}`);
    need(!provider.rules || typeof action.policy === "function", `policy for ${name}`);
  }
}

/** The binary messages of a WebSocket, in order. */
export class Socket {
  #socket;
  #messages = [];
  #wake = () => {};
  #ended = new AbortController();

  constructor(address) {
    const { promise, resolve, reject } = Promise.withResolvers();
    /** Settles when the connection is open or has failed. */
    this.opened = promise;
    /** Aborts with a ConnectionClosed. */
    this.closed = this.#ended.signal;
    this.#socket = new WebSocket(address);
    this.#socket.binaryType = "arraybuffer";
    this.#socket.addEventListener("open", resolve);
    this.#socket.addEventListener("message", ({ data }) => {
      this.#messages.push(data);
      this.#wake();
    });
    // A close also follows each error.
    this.#socket.addEventListener("close", ({ code, reason }) => {
      const error = new ConnectionClosed(code, reason);
      this.#ended.abort(error);
      reject(error);
      this.#wake();
    });
  }

  send(frame) {
    this.#socket.send(frame);
  }

  async receive() {
    while (!this.#messages.length) {
      this.closed.throwIfAborted();
      await new Promise((resolve) => (this.#wake = resolve));
    }
    const data = this.#messages.shift();
    if (typeof data === "string") throw new Error("the runtime sent a text message");
    return new Uint8Array(data);
  }

  async close() {
    if (this.closed.aborted) return;
    const closed = new Promise((resolve) => this.closed.addEventListener("abort", resolve));
    this.#socket.close(1000);
    await Promise.race([closed, delay(CLOSE_LIMIT_MS, undefined, { ref: false })]);
  }
}

/** What a function can ask for. Each request suspends it, so await one before the next. */
class Context {
  #request;
  #encode;

  constructor(request, encode) {
    this.#request = request;
    this.#encode = encode;
  }

  /** The row with this key, or undefined. */
  async read(source, key) {
    const { value } = await this.#request("read", { source, key });
    return value === undefined ? undefined : decode(value);
  }

  /** The result of a compute. */
  async call(fn, ...args) {
    const { value } = await this.#request("call", { fn, args: this.#encode(args) });
    return decode(value);
  }

  /** The receipt of an action, once it has happened. */
  async commit(action, target) {
    const { handle } = await this.#request("declare", { action, target: this.#encode(target) });
    const answer = await this.#request("wait", { handles: [handle] });
    if (answer.refusal !== undefined) throw new Refused(answer.refusal);
    if (answer.unknown !== undefined) throw new Unknown(answer.unknown);
    return decode(answer.results[0]);
  }
}

/** Drives one session. The caller owns the session and the socket, and closes both. */
export class Worker {
  #core;
  #session;
  #app;
  #socket;
  // Why the session is over. Later requests, such as those of cleanup code, get the same error.
  #stopped;

  constructor(core, session, app, socket) {
    this.#core = core;
    this.#session = session;
    this.#app = app;
    this.#socket = socket;
  }

  /** Take jobs until something fails, which includes a normal close of the connection. */
  async run() {
    this.#send(this.#session.first);
    for (;;) {
      const output = await this.#drive(this.#step({ frame: await this.#receive() }));
      if (output.transfer !== "idle") throw this.#fail(new Error(`unexpected transfer ${output.transfer}`));
    }
  }

  // Follow the transfers until one belongs to the code that asked. A nested callback runs here, while
  // its caller stays suspended on the promise of its request.
  async #drive(output) {
    for (;;) {
      switch (output.transfer) {
        case "awaitReply":
          output = this.#step({ frame: await this.#receive() });
          break;
        case "run":
          output = await this.#runFunction(output.run);
          break;
        case "policy":
          output = this.#runPolicy(output.policy);
          break;
        case "provider":
          output = await this.#runProvider(output.provider);
          break;
        default:
          return output;
      }
    }
  }

  async #runFunction({ token, fn, args }) {
    const callback = { unwinding: false };
    const request = async (operation, fields) => {
      const output = await this.#drive(this.#step({ [operation]: { token, ...fields } }));
      if (output.transfer === "resume") return output.resume;
      if (output.transfer === "unwind" || output.rejected?.code === "CODE_STOPPED") {
        callback.unwinding = true;
        throw new Unwind();
      }
      throw new Error(`the core rejected ${operation}: ${output.rejected?.message ?? output.transfer}`);
    };
    let end;
    try {
      const values = decode(args);
      const context = new Context(request, (value) => this.#core.encode(value));
      // A compute gets a list of arguments, and a workflow gets one row, which is never a list.
      const result = await this.#app.functions[fn](context, ...(Array.isArray(values) ? values : [values]));
      if (!callback.unwinding) end = { complete: { token, result: this.#core.encode(result) } };
    } catch (error) {
      if (callback.unwinding) {
        if (!(error instanceof Unwind)) console.error(`cleanup of ${fn} failed`, error);
      } else if (error instanceof Unknown) {
        end = { pause: { token } };
      } else {
        throw this.#fail(error);
      }
    }
    // This also holds if the callback caught the Unwind and returned.
    return this.#finish(callback.unwinding ? { unwound: { token } } : end);
  }

  #runPolicy({ token, name, payload }) {
    let rules;
    try {
      // The policy gets a value of its own, because the caller can change the target that it passed.
      rules = pack(Rules, { rules: this.#app.actions[name].policy(decode(payload)) });
    } catch (error) {
      throw this.#fail(error);
    }
    return this.#finish({ policyResult: { token, rules } });
  }

  async #runProvider(job) {
    const { promise, resolve } = Promise.withResolvers();
    const work = new AbortController();
    const timer = setTimeout(resolve, job.timeoutMs, { timedOut: true });
    this.#socket.closed.addEventListener("abort", () => resolve(), { signal: work.signal });
    this.#handle(job, work.signal).then(resolve);
    let event;
    try {
      event = await promise;
    } finally {
      clearTimeout(timer);
      // This tells a handler that is still running to stop. Its answer no longer counts.
      work.abort();
    }
    if (!event) throw this.#fail(this.#socket.closed.reason);
    return this.#finish({ providerResult: { token: job.token, ...event } });
  }

  // How a handler ended. Only Refused promises that nothing happened.
  async #handle({ kind, name, target, operation, owner, key }, signal) {
    const { apply, lookup } = this.#app.actions[name];
    let receipt;
    try {
      const handler = { APPLY: apply, LOOKUP: lookup }[kind];
      receipt = await handler({ operation, owner, key, signal }, decode(target));
    } catch (error) {
      if (error instanceof Refused) return { refusal: error.message };
      if (error instanceof Unknown) return { unknown: error.message };
      // The details can hold secrets, so they stay in this process.
      if (!signal.aborted) console.error(`${name} failed`, error);
      return { failed: true };
    }
    try {
      return { returned: this.#core.encode(receipt) };
    } catch (error) {
      console.error(`${name} returned an invalid receipt`, error);
      return { invalid: true };
    }
  }

  async #receive() {
    try {
      return await this.#socket.receive();
    } catch (error) {
      throw this.#fail(error);
    }
  }

  // End a callback. Its caller cannot handle a rejection of this, so that ends the session.
  #finish(input) {
    const output = this.#step(input);
    if (output.transfer === "rejected") throw this.#fail(new Error(output.rejected.message));
    return output;
  }

  #step(input) {
    if (this.#stopped) throw this.#stopped;
    const output = this.#session.step(input);
    this.#send(output);
    if (output.transfer === "closed") {
      this.#stopped = new Error(`the core closed the session: ${output.closed.code} ${output.closed.message ?? ""}`);
      throw this.#stopped;
    }
    return output;
  }

  // Abort the session before any callback unwinds, so that cleanup cannot ask for more work. The first
  // error is the one to report.
  #fail(error) {
    if (!this.#stopped) {
      this.#stopped = error;
      const reason = error instanceof ConnectionClosed ? "REASON_CANCELLED" : "REASON_HOST_FAILED";
      this.#send(this.#session.step({ abort: { reason } }));
    }
    return this.#stopped;
  }

  #send({ frames = [] }) {
    for (const frame of frames) this.#socket.send(frame);
  }
}

/** Run a command and exit, even if a handler that timed out is still busy. */
export async function main(command) {
  try {
    await command(...process.argv.slice(2));
    process.exit(0);
  } catch (error) {
    console.error(error);
    process.exit(1);
  }
}
