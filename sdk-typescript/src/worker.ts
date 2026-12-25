// Runs the code of an application over one connection to the runtime.
//
// The core decides what happens next, and this file does it. Each step of the core returns before the
// worker waits or runs a callback. A request of a function drives the session until its answer is there,
// so a nested function runs while its caller is suspended on the promise of its request.
import {
  type ActionJob,
  type Bindings,
  type Operations,
  type ResolvedAction,
  type ResolvedApplication,
  type ResolvedFunction,
  resolveBindings,
} from "./application.js";
import type { AnyAction } from "./definitions.js";
import { read, write } from "./internal/codec.js";
import { Core, type Session } from "./internal/core.js";
import { type Connection, ConnectionClosed, SocketConnection } from "./internal/transport.js";
import { type Output, type Resume, Rules, type Run, type RunPolicy, type RunProvider, pack } from "./internal/wire.js";
import { schemaOf } from "./schema.js";

export { type Connection, ConnectionClosed } from "./internal/transport.js";

// A longer delay overflows the timers of Node, which then fire at once.
const MAX_DELAY_MS = 2 ** 31 - 1;

/**
 * The action definitely did not happen.
 *
 * `commit` and `maintain` reject with it, and a function can catch it to choose a fallback. A handler
 * throws it only if nothing happened and nothing will. The runtime stores the message.
 */
export class Refused extends Error {
  override readonly name = "Refused";
}

/**
 * Nobody knows whether the action happened.
 *
 * If it leaves a function, the function pauses until somebody settles the outcome. A `lookup` handler
 * throws it to be asked again. The runtime stores the message.
 */
export class Unknown extends Error {
  override readonly name = "Unknown";
}

/** Ends a function that cannot go on in this job. A later job starts it from the top. */
class Unwind extends Error {
  override readonly name = "Unwind";

  constructor() {
    super("the run of this function has ended, and a later run starts it from the top");
  }
}

/**
 * Serve an application until the runtime closes the connection. Any other end rejects.
 *
 * The artifact has to be the one that the application builds, and every definition needs its code. Both
 * are checked before the worker connects.
 */
export async function serve(app: Bindings, artifact: Uint8Array, address: string | URL): Promise<void> {
  const host = open(app, artifact);
  let connection: SocketConnection | undefined;
  try {
    connection = await SocketConnection.open(address);
    await new Worker(host, connection).run();
  } catch (error) {
    if (!(error instanceof ConnectionClosed && error.isNormal)) throw error;
  } finally {
    host.session.close();
    await connection?.close();
  }
}

/**
 * Serve an application over a connection that the caller owns. For tests.
 *
 * It never resolves. It rejects with `connection.closed.reason`, or with the first error that ended the
 * session before that.
 */
export async function runWorker(app: Bindings, artifact: Uint8Array, connection: Connection): Promise<void> {
  const host = open(app, artifact);
  try {
    await new Worker(host, connection).run();
  } finally {
    host.session.close();
  }
}

/** What a worker needs besides its connection. The caller closes the session. */
interface Host {
  readonly app: ResolvedApplication;
  readonly core: Core;
  readonly session: Session;
}

function open(bindings: Bindings, artifact: Uint8Array): Host {
  const app = resolveBindings(bindings);
  const expected = app.application.build().artifact;
  const core = new Core();
  const session = core.open(artifact);
  if (Buffer.compare(expected, artifact) !== 0) {
    session.close();
    throw new Error("the artifact is not the one that this application builds");
  }
  return { app, core, session };
}

/** One run of a function. The core knows it by its token. */
interface Callback {
  readonly token: string;
  readonly name: string;
  /** The request that has no answer yet. While there is one, the function does not have control. */
  pending: string | undefined;
  /** Whether the core has told the function to unwind. Its result then does not count. */
  unwinding: boolean;
  ended: boolean;
}

type ActionRun = Exclude<RunProvider, { readonly kind: "OBSERVE" }>;

/** Drives one session. The caller owns the session and the connection, and closes both. */
class Worker {
  readonly #app: ResolvedApplication;
  readonly #core: Core;
  readonly #session: Session;
  readonly #connection: Connection;
  // Why the session is over. The core gets no input after this, and every later request gets this error.
  #stopped: { readonly error: unknown } | undefined;

  constructor({ app, core, session }: Host, connection: Connection) {
    this.#app = app;
    this.#core = core;
    this.#session = session;
    this.#connection = connection;
  }

  /** Take jobs until something fails, which includes a normal close of the connection. */
  async run(): Promise<never> {
    try {
      this.#send(this.#session.first);
      for (;;) {
        const output = await this.#drive(this.#step({ frame: await this.#receive() }));
        if (output.transfer !== "idle") throw new Error(`the core ended a job with ${output.transfer}`);
      }
    } catch (error) {
      throw this.#fail(error);
    }
  }

  /** Follow the transfers until one belongs to the code that asked. */
  async #drive(output: Output): Promise<Output> {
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

  // Functions

  async #runFunction({ token, fn, args }: Run): Promise<Output> {
    const callback: Callback = { token, name: fn, pending: undefined, unwinding: false, ended: false };
    let result: string | undefined;
    let failure: { readonly error: unknown } | undefined;
    try {
      const bound = this.#function(fn);
      const value = await bound.invoke(read(this.#core, args, bound.args), this.#operations(callback));
      callback.ended = true;
      if (callback.pending !== undefined) {
        throw new Error(`${fn} returned before its ${callback.pending} had an answer: await every request`);
      }
      if (!callback.unwinding) result = write(this.#core, value, bound.result);
    } catch (error) {
      callback.ended = true;
      failure = { error };
    }

    // The core cannot take the end of a function that still waits for an answer.
    if (failure && callback.pending !== undefined) throw this.#fail(failure.error);
    if (callback.unwinding) {
      // This also holds if the function caught the Unwind and returned.
      if (failure && !(failure.error instanceof Unwind)) console.error(`cleanup of ${fn} failed`, failure.error);
      return this.#finish({ unwound: { token } });
    }
    if (failure) {
      if (failure.error instanceof Unknown) {
        const output = this.#step({ pause: { token } });
        // The core refuses if it never gave this function an unknown outcome. Then the error stands.
        if (output.transfer !== "rejected") return output;
      }
      throw this.#fail(failure.error);
    }
    return this.#finish({ complete: { token, result } });
  }

  #operations(callback: Callback): Operations {
    const { token } = callback;
    const ask = (input: object) => this.#ask(callback, input);

    const effect = (kind: "commit" | "maintain") => (action: AnyAction, target: unknown) =>
      this.#request(callback, `${kind} of ${action.name}`, async () => {
        const json = write(this.#core, target, schemaOf(action.target));
        const { handle } = await ask({
          declare: { token, action: action.name, target: json, maintain: kind === "maintain" },
        });
        const answer = await ask({ wait: { token, handles: [present(handle, "handle")] } });
        if (answer.refusal !== undefined) throw new Refused(answer.refusal);
        if (answer.unknown !== undefined) throw new Unknown(answer.unknown);
        return read(this.#core, present(answer.results[0], "receipt"), schemaOf(action.receipt));
      });

    return {
      read: (view, key) =>
        this.#request(callback, `read of ${view.name}`, async () => {
          const { value } = await ask({ read: { token, source: view.name, key } });
          return value === undefined ? undefined : read(this.#core, value, schemaOf(view.row));
        }),
      call: (compute, args) =>
        this.#request(callback, `call of ${compute.name}`, async () => {
          const bound = this.#function(compute.name);
          const { value } = await ask({
            call: { token, fn: compute.name, args: write(this.#core, args, bound.args) },
          });
          return read(this.#core, present(value, "result"), bound.result);
        }),
      commit: effect("commit"),
      maintain: effect("maintain"),
    };
  }

  /**
   * Run one request of a function. A request that is not allowed now rejects before the core hears of it.
   *
   * The request is pending before `operation` starts, because encoding a value can run code of the
   * application, such as a getter.
   */
  async #request<T>(callback: Callback, what: string, operation: () => Promise<T>): Promise<T> {
    const { name, pending } = callback;
    if (callback.ended) throw new Error(`${what}: this context of ${name} has ended`);
    if (this.#stopped) throw this.#stopped.error;
    if (pending !== undefined) {
      throw new Error(`${name} started a ${what} during its ${pending}: await one request before the next`);
    }
    if (callback.unwinding) throw new Unwind();
    callback.pending = what;
    try {
      return await operation();
    } finally {
      callback.pending = undefined;
    }
  }

  /** Give the core an operation of a function, and wait until the function has control again. */
  async #ask(callback: Callback, input: object): Promise<Resume> {
    const output = await this.#drive(this.#step(input));
    switch (output.transfer) {
      case "resume":
        return output.resume;
      case "unwind":
        callback.unwinding = true;
        throw new Unwind();
      case "rejected":
        // Nothing changed, so the function can go on.
        throw new Error(`the core rejected a request of ${callback.name}: ${output.rejected.message}`);
      default:
        throw this.#fail(new Error(`the core answered ${callback.name} with ${output.transfer}`));
    }
  }

  #function(name: string): ResolvedFunction {
    const bound = this.#app.functions.get(name);
    if (!bound) throw new Error(`no code is bound to the function ${name}`);
    return bound;
  }

  // Actions

  #action(name: string): ResolvedAction {
    const bound = this.#app.actions.get(name);
    if (!bound) throw new Error(`no code is bound to the action ${name}`);
    return bound;
  }

  #runPolicy({ token, name, payload, observation, decision }: RunPolicy): Output {
    let rules: Uint8Array;
    try {
      if (observation || decision) throw new Error(`the policy of ${name} is not supported`);
      const action = this.#action(name);
      // The policy gets a value of its own, because the caller can change the target that it passed.
      rules = pack(Rules, action.rules(read(this.#core, payload, action.target)));
    } catch (error) {
      throw this.#fail(error);
    }
    return this.#finish({ policyResult: { token, rules } });
  }

  async #runProvider(job: RunProvider): Promise<Output> {
    if (job.kind === "OBSERVE") throw this.#fail(new Error(`the observable ${job.name} is not supported`));
    const { closed } = this.#connection;
    // Nobody would learn the outcome of a handler that starts now.
    if (closed.aborted) throw this.#fail(closed.reason);

    const work = new AbortController();
    const disconnect = () => work.abort(closed.reason);
    closed.addEventListener("abort", disconnect, { once: true });
    const limit = Math.min(Number(job.timeoutMs), MAX_DELAY_MS);
    const timer = setTimeout(() => work.abort(new Error(`${job.name} timed out`)), limit);
    let event: object;
    try {
      event = await unlessAborted(this.#handle(job, work.signal), work.signal);
    } catch {
      // #handle never rejects, so this is an abort.
      if (closed.aborted) throw this.#fail(closed.reason);
      event = { timedOut: true };
    } finally {
      clearTimeout(timer);
      closed.removeEventListener("abort", disconnect);
      work.abort();
    }
    return this.#finish({ providerResult: { token: job.token, ...event } });
  }

  /**
   * Run a handler and say how it ended, in the fields of `ProviderResult`. Only Refused promises that
   * nothing happened. After an abort the answer does not count.
   */
  async #handle(job: ActionRun, signal: AbortSignal): Promise<object> {
    const { name, kind, operation, owner, key } = job;
    let action: ResolvedAction;
    let receipt: unknown;
    try {
      action = this.#action(name);
      const context = Object.freeze({ operation, owner, key, signal });
      receipt = await action.run(this.#decodeJob(job, action), context);
    } catch (error) {
      if (error instanceof Refused) return { refusal: error.message };
      if (error instanceof Unknown) return { unknown: error.message };
      // The details can hold secrets, so they stay in this process.
      if (!signal.aborted) console.error(`the ${kind} handler of ${name} failed`, error);
      return { failed: true };
    }
    // An undo has no receipt, and the core expects null.
    if (kind === "UNDO") return { returned: "null" };
    if (signal.aborted) return { failed: true };
    try {
      return { returned: write(this.#core, receipt, action.receipt) };
    } catch (error) {
      console.error(`the ${kind} handler of ${name} returned an invalid receipt`, error);
      return { invalid: true };
    }
  }

  #decodeJob(job: ActionRun, action: ResolvedAction): ActionJob {
    const target = (json: string) => read(this.#core, json, action.target);
    const receipt = (json: string) => read(this.#core, json, action.receipt);
    switch (job.kind) {
      case "APPLY":
      case "LOOKUP":
        return { kind: job.kind, target: target(job.target) };
      case "UPDATE":
        return { kind: job.kind, receipt: receipt(job.receipt), target: target(job.target) };
      case "UNDO":
        return { kind: job.kind, receipt: receipt(job.receipt) };
    }
  }

  // The session

  async #receive(): Promise<Uint8Array> {
    try {
      return await unlessAborted(this.#connection.receive(), this.#connection.closed);
    } catch (error) {
      throw this.#fail(error);
    }
  }

  /** End a callback. Its caller cannot handle a rejection of this, so that ends the session. */
  #finish(input: object): Output {
    const output = this.#step(input);
    if (output.transfer === "rejected") throw this.#fail(new Error(output.rejected.message));
    return output;
  }

  #step(input: object): Output {
    if (this.#stopped) throw this.#stopped.error;
    let output: Output;
    try {
      output = this.#session.step(input);
      this.#send(output);
    } catch (error) {
      throw this.#fail(error);
    }
    if (output.transfer === "closed") {
      const { code, message } = output.closed;
      this.#stopped = { error: new Error(`the core closed the session: ${code}, ${message}`) };
      throw this.#stopped.error;
    }
    return output;
  }

  /**
   * Abort the session and return the error to throw. This runs before any function unwinds, so that
   * cleanup cannot ask for more work. The first error is the one to report.
   */
  #fail(error: unknown): unknown {
    if (this.#stopped) return this.#stopped.error;
    this.#stopped = { error };
    const reason = this.#connection.closed.aborted ? "REASON_CANCELLED" : "REASON_HOST_FAILED";
    try {
      this.#send(this.#session.step({ abort: { reason } }));
    } catch {
      // The core has trapped or the connection is gone, so nobody is left to tell.
    }
    return error;
  }

  #send({ frames }: Output): void {
    for (const frame of frames) this.#connection.send(frame);
  }
}

/** Wait for a result, or reject with the reason of the signal if that aborts first. */
async function unlessAborted<T>(work: Promise<T>, signal: AbortSignal): Promise<T> {
  const { promise: aborted, reject } = Promise.withResolvers<never>();
  const stop = () => reject(signal.reason);
  signal.addEventListener("abort", stop, { once: true });
  if (signal.aborted) stop();
  try {
    return await Promise.race([aborted, work]);
  } finally {
    signal.removeEventListener("abort", stop);
  }
}

function present<T>(value: T | undefined, what: string): T {
  if (value === undefined) throw new Error(`the core returned no ${what}`);
  return value;
}
