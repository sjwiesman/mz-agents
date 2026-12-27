// Runs the code of an application over one connection to the runtime.
//
// The core decides what happens next, and this file does it. Each step of the core returns before the
// worker waits or runs a callback. A request of a function drives the session until its answer is there,
// so a nested function runs while its caller is suspended on the promise of its request.
import { type Bindings, type ResolvedApplication, resolveBindings } from "./application.js";
import { ObservationFailed, Refused, Retryable, Unknown } from "./effects.js";
import type { ResolvedAdvanced } from "./internal/advanced-bindings.js";
import { Misuse, ToolError } from "./internal/advanced-errors.js";
import { ArtifactReader } from "./internal/advanced-expansion.js";
import type { DeclaredRules, End, Reported, ResolvedAction } from "./internal/code.js";
import { Core, type Session } from "./internal/core.js";
import type { Host } from "./internal/host.js";
import { type Connection, ConnectionClosed, SocketConnection } from "./internal/transport.js";
import {
  type Int64,
  type Output,
  type Resume,
  Rules,
  type Run,
  type RunPolicy,
  type RunProvider,
  pack,
} from "./internal/wire.js";
import { whole } from "./rules.js";

export { Refused, Unknown } from "./effects.js";
export { type Connection, ConnectionClosed } from "./internal/transport.js";

// A longer delay overflows the timers of Node, which then fire at once.
const MAX_DELAY_MS = 2 ** 31 - 1;

const MAX_CALL_BUDGET = 1024;
const STOP_SIGNALS = ["SIGTERM", "SIGINT"] as const;

export interface WorkerOptions {
  /**
   * The number of nested calls without a stored answer that one job can run, from 0 to 1024. The job then
   * ends, and the runtime starts it again with their answers. Without it the core chooses.
   */
  readonly callBudget?: number;
  /**
   * What identifies the code of this worker, such as the hash of its image or commit. The runtime refuses a
   * worker that has the build of another one and other code, because equal builds have to give equal answers.
   * Without it the worker hashes the source of its handlers, which misses a change in a function that they
   * call. An empty string skips the check.
   */
  readonly code?: string;
  /**
   * Abort this to remove the worker without losing work. It finishes the job that it has and gets no other
   * one, and `serve` resolves. If the process ends in the middle of a job instead, the runtime runs the job
   * again on another worker, and nobody knows whether an action has happened.
   */
  readonly stop?: AbortSignal;
  /** Whether `runWorker` runs the `start` handlers, which is the default. `serve` always runs them. */
  readonly startProviders?: boolean;
  /**
   * Whether `runWorker` ends and rejects with the error of a function or its rules, so that a test in this
   * process gets it. Otherwise the engine hears of the failure and the worker goes on.
   */
  readonly rethrow?: boolean;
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
 * are checked before the worker connects. The `start` handlers also run before that.
 */
export async function serve(
  app: Bindings,
  artifact: Uint8Array,
  address: string | URL,
  options: WorkerOptions = {},
): Promise<void> {
  const opened = open(app, artifact, options);
  let connection: SocketConnection | undefined;
  try {
    await start(opened);
    connection = await SocketConnection.open(address);
    await new Worker(opened, connection).run();
  } catch (error) {
    if (!(error instanceof ConnectionClosed && error.isNormal)) throw error;
  } finally {
    opened.session.close();
    await connection?.close();
  }
}

/**
 * Serve an application as the whole work of this process. The first SIGTERM or Ctrl+C lets the current job
 * finish. The next one ends the process as usual.
 */
export async function serveUntilStopped(
  app: Bindings,
  artifact: Uint8Array,
  address: string | URL,
  options: Omit<WorkerOptions, "stop"> = {},
): Promise<void> {
  const stop = new AbortController();
  const release = (): void => {
    for (const signal of STOP_SIGNALS) process.off(signal, ask);
  };
  const ask = (): void => {
    release();
    console.error("Stopping after the current job. Repeat to stop at once.");
    stop.abort();
  };
  for (const signal of STOP_SIGNALS) process.on(signal, ask);
  try {
    await serve(app, artifact, address, { ...options, stop: stop.signal });
  } finally {
    release();
  }
}

/**
 * Serve an application over a connection that the caller owns. For tests.
 *
 * It never resolves. It rejects with `connection.closed.reason`, or with the first error that ended the
 * session before that.
 */
export async function runWorker(
  app: Bindings,
  artifact: Uint8Array,
  connection: Connection,
  options: WorkerOptions = {},
): Promise<void> {
  const opened = open(app, artifact, options);
  try {
    if (options.startProviders ?? true) await start(opened);
    await new Worker(opened, connection).run();
  } finally {
    opened.session.close();
  }
}

/** What a worker needs besides its connection. The caller closes the session. */
interface Opened {
  readonly app: ResolvedApplication;
  readonly advanced: ResolvedAdvanced;
  readonly artifact: ArtifactReader;
  readonly core: Core;
  readonly session: Session;
  readonly callBudget: number | undefined;
  readonly rethrow: boolean;
  readonly stop: AbortSignal | undefined;
}

function open(
  bindings: Bindings,
  artifact: Uint8Array,
  { callBudget, code, rethrow = false, stop }: WorkerOptions,
): Opened {
  // The messages of the core would truncate a budget that does not fit.
  if (callBudget !== undefined && whole("callBudget", callBudget, 0) > MAX_CALL_BUDGET) {
    throw new RangeError(`callBudget is at most ${MAX_CALL_BUDGET}`);
  }
  const app = resolveBindings(bindings);
  const expected = app.application.build().artifact;
  const core = new Core();
  const session = core.open(artifact);
  try {
    if (Buffer.compare(expected, artifact) !== 0) {
      throw new Error("the artifact is not the one that this application builds");
    }
    session.introduce(code ?? app.digest);
    const reader = new ArtifactReader(artifact);
    return { app, advanced: app.advanced(reader), artifact: reader, core, session, callBudget, rethrow, stop };
  } catch (error) {
    session.close();
    throw error;
  }
}

/** Run the start handlers of observables and models, one after the other. */
async function start({ app, advanced }: Opened): Promise<void> {
  for (const provider of [...app.observables.values(), ...advanced.models.values()]) await provider.start();
}

/** What a run of a function needs from its worker. */
interface Driver {
  readonly core: Core;
  /** Why the session is over, if it is. */
  readonly stopped: { readonly error: unknown } | undefined;
  /** Take one step of the core and follow it until a function has control. */
  advance(input: object): Promise<Output>;
  /** End the session and return the error to throw. */
  fail(error: unknown): unknown;
}

/** One run of a function. The core knows it by its token. */
class FunctionRun implements Host {
  readonly core: Core;
  readonly name: string;
  readonly token: Int64;
  readonly #driver: Driver;
  /** The request that has no answer yet. While there is one, the function does not have control. */
  #pending: string | undefined;
  /** Whether the pending request waits for the core. */
  #isAsking = false;
  #isUnwinding = false;
  #hasEnded = false;

  constructor(driver: Driver, { token, fn }: Run) {
    this.#driver = driver;
    this.core = driver.core;
    this.name = fn;
    this.token = token;
  }

  get pending(): string | undefined {
    return this.#pending;
  }

  /** Whether the core has told the function to unwind. Its result then does not count. */
  get isUnwinding(): boolean {
    return this.#isUnwinding;
  }

  /** The function has returned or thrown, so its context no longer works. */
  end(): void {
    this.#hasEnded = true;
  }

  // The request is pending before `run` starts, because encoding a value can run code of the application,
  // such as a getter.
  async request<T>(what: string, run: () => Promise<T>): Promise<T> {
    if (this.#hasEnded) throw new Error(`${what}: this context of ${this.name} has ended`);
    const { stopped } = this.#driver;
    if (stopped) throw stopped.error;
    if (this.#pending !== undefined) {
      throw new Error(`${this.name} started a ${what} during its ${this.#pending}: await one request before the next`);
    }
    if (this.#isUnwinding) throw new Unwind();
    this.#pending = what;
    try {
      return await run();
    } finally {
      this.#pending = undefined;
    }
  }

  async ask(input: object): Promise<Resume> {
    if (this.#pending === undefined || this.#isAsking) {
      throw new Error(`${this.name} can only ask one thing at a time, and only inside a request`);
    }
    this.#isAsking = true;
    try {
      return this.#answer(await this.#driver.advance(withToken(input, this.token)));
    } finally {
      this.#isAsking = false;
    }
  }

  #answer(output: Output): Resume {
    switch (output.transfer) {
      case "resume":
        return output.resume;
      case "unwind":
        this.#isUnwinding = true;
        throw new Unwind();
      case "rejected": {
        // Nothing changed, so the function can go on.
        const { code, message } = output.rejected;
        if (code === "CODE_DECLINED") throw new ToolError(message);
        throw new Misuse(`the core rejected a request of ${this.name}: ${message}`);
      }
      default:
        throw this.#driver.fail(new Error(`the core answered ${this.name} with ${output.transfer}`));
    }
  }
}

/** Add a token to the only operation of an input. */
function withToken(input: object, token: Int64): object {
  return Object.fromEntries(Object.entries(input).map(([operation, fields]) => [operation, { ...fields, token }]));
}

type ActionRun = Exclude<RunProvider, { readonly kind: "OBSERVE" }>;

/** Drives one session. The caller owns the session and the connection, and closes both. */
class Worker implements Driver {
  readonly core: Core;
  readonly #app: ResolvedApplication;
  readonly #advanced: ResolvedAdvanced;
  readonly #artifact: ArtifactReader;
  readonly #session: Session;
  readonly #connection: Connection;
  /** The fields that go with the frame of an assignment. */
  readonly #assignment: object;
  readonly #rethrow: boolean;
  readonly #stop: AbortSignal | undefined;
  // The core gets no input after this is set, and every later request gets its error.
  #stopped: { readonly error: unknown } | undefined;

  constructor({ app, advanced, artifact, core, session, callBudget, rethrow, stop }: Opened, connection: Connection) {
    this.core = core;
    this.#app = app;
    this.#advanced = advanced;
    this.#artifact = artifact;
    this.#session = session;
    this.#connection = connection;
    this.#rethrow = rethrow;
    this.#stop = stop;
    this.#assignment = callBudget === undefined ? {} : { callBudget };
  }

  get stopped(): { readonly error: unknown } | undefined {
    return this.#stopped;
  }

  /** Take jobs until something fails, which includes a normal close of the connection. */
  async run(): Promise<never> {
    let leave = (): void => {};
    try {
      const farewell = this.#session.farewell();
      this.#send(this.#session.first);
      // It can go out in the middle of a job. The runtime closes the connection once the job is done.
      leave = () => this.#connection.send(farewell);
      if (this.#stop?.aborted) leave();
      else this.#stop?.addEventListener("abort", leave, { once: true });
      for (;;) {
        const frame = await this.#receive();
        const output = await this.advance({ frame, ...this.#assignment });
        if (output.transfer !== "idle") throw new Error(`the core ended a job with ${output.transfer}`);
      }
    } catch (error) {
      throw this.fail(error);
    } finally {
      this.#stop?.removeEventListener("abort", leave);
    }
  }

  async advance(input: object): Promise<Output> {
    let output = this.#step(input);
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

  async #runFunction(job: Run): Promise<Output> {
    const { token, fn, args } = job;
    const run = new FunctionRun(this, job);
    let end: End | undefined;
    let failure: { readonly error: unknown } | undefined;
    try {
      const finish = await this.#call(run, args);
      run.end();
      if (run.pending !== undefined) {
        throw new Error(`${fn} returned before its ${run.pending} had an answer: await every request`);
      }
      if (!run.isUnwinding) end = finish();
    } catch (error) {
      run.end();
      failure = { error };
    }

    // The core cannot take the end of a function that still waits for an answer.
    if (failure && run.pending !== undefined) throw this.fail(failure.error);
    if (run.isUnwinding) {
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
      return this.#failed(token, fn, failure.error);
    }
    if (!end) throw this.fail(new Error(`${fn} has no result`));
    const output = this.#step(withToken(end, token));
    // The core refuses a result that does not fit. That is a mistake in the code, like an error.
    if (output.transfer === "rejected") return this.#failed(token, fn, new Error(output.rejected.message));
    return output;
  }

  /**
   * The code raised an error. On the same rows it would do so again, so the engine keeps the failure until one
   * of them changes, and this worker goes on with other jobs.
   */
  #failed(token: Int64, what: string, error: unknown): Output {
    if (this.#rethrow || this.#stopped) throw this.fail(error);
    // The message can hold data, so it stays in this process.
    console.error(`${what} failed`, error);
    return this.#finish({ fail: { token, reason: blame(error) } });
  }

  /** Run the code of a function. One that the core generated already returns canonical JSON. */
  async #call(run: FunctionRun, args: string): Promise<() => End> {
    const generated = this.#advanced.functions.get(run.name);
    if (!generated) return bound(this.#app.functions, run.name, "function").run(run, args);
    const result = await generated(run, args);
    return () => ({ complete: { result } });
  }

  // Rules

  #runPolicy(policy: RunPolicy): Output {
    const { token, name } = policy;
    let rules: Uint8Array;
    try {
      rules = pack(Rules, this.#rulesFor(policy));
    } catch (error) {
      return this.#failed(token, `the rules of ${name}`, error);
    }
    const output = this.#step({ policyResult: { token, rules } });
    if (output.transfer !== "rejected") return output;
    return this.#failed(token, `the rules of ${name}`, new Error(output.rejected.message));
  }

  #rulesFor({ name, payload, observation, decision }: RunPolicy): DeclaredRules {
    if (decision) return bound(this.#app.functions, name, "decision").rules(this.core, payload);
    if (observation) {
      const model = this.#advanced.models.get(name);
      return model?.rules(payload) ?? bound(this.#app.observables, name, "observable").rules(this.core, payload);
    }
    return this.#action(name).rules(this.core, payload);
  }

  #action(name: string): ResolvedAction {
    return bound(this.#app.actions, name, "action");
  }

  // Providers

  async #runProvider(job: RunProvider): Promise<Output> {
    const { closed } = this.#connection;
    // Nobody would learn the outcome of a handler that starts now.
    if (closed.aborted) throw this.fail(closed.reason);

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
      if (closed.aborted) throw this.fail(closed.reason);
      event = { timedOut: true };
    } finally {
      clearTimeout(timer);
      closed.removeEventListener("abort", disconnect);
      work.abort();
    }
    return this.#finish({ providerResult: { token: job.token, ...event } });
  }

  /**
   * Run a handler and say how it ended, in the fields of `ProviderResult`. Only a refusal and a Retryable
   * promise that nothing happened. After an abort the answer does not count.
   */
  async #handle(job: RunProvider, signal: AbortSignal): Promise<object> {
    const { name, kind } = job;
    let reported: Reported;
    try {
      if (job.kind === "OBSERVE") {
        const model = this.#advanced.models.get(name);
        if (model) return await model.answer(job.args, signal);
      }
      reported =
        job.kind === "OBSERVE"
          ? await bound(this.#app.observables, name, "observable").run(this.core, job.args, signal)
          : await this.#act(job, signal);
    } catch (error) {
      if (isRefusal(kind, error)) return { refusal: error.message };
      if (error instanceof Retryable) return { retryable: error.message };
      if (error instanceof Unknown) return { unknown: error.message };
      // The details can hold secrets, so they stay in this process.
      if (!signal.aborted) console.error(`the ${kind} handler of ${name} failed`, error);
      return { failed: true };
    }
    if (signal.aborted) return { failed: true };
    // The usage counts even if the value is invalid.
    const usage = reported.usage === undefined ? {} : { usage: reported.usage };
    try {
      return { ...usage, returned: reported.toJson() };
    } catch (error) {
      console.error(`the ${kind} handler of ${name} returned an invalid result`, error);
      return { ...usage, invalid: true };
    }
  }

  async #act(job: ActionRun, signal: AbortSignal): Promise<Reported> {
    const { name, operation, owner, key } = job;
    const context = (of: string): Parameters<ResolvedAction["run"]>[2] =>
      Object.freeze({ operation, owner, key: of, signal });
    // The core adds an action that reverses a commit of a saga. Its target has the commit.
    const reversal = job.kind === "APPLY" ? this.#artifact.reversal(this.core, name, job.target) : undefined;
    if (!reversal) return this.#action(name).run(this.core, job, context(key));
    const { action, key: original, receipt } = reversal;
    return this.#action(action).run(this.core, { kind: "REVERSE", receipt }, context(original));
  }

  // The session

  async #receive(): Promise<Uint8Array> {
    try {
      return await unlessAborted(this.#connection.receive(), this.#connection.closed);
    } catch (error) {
      throw this.fail(error);
    }
  }

  /** End a callback. Its caller cannot handle a rejection of this, so that ends the session. */
  #finish(input: object): Output {
    const output = this.#step(input);
    if (output.transfer === "rejected") throw this.fail(new Error(output.rejected.message));
    return output;
  }

  #step(input: object): Output {
    if (this.#stopped) throw this.#stopped.error;
    let output: Output;
    try {
      output = this.#session.step(input);
      this.#send(output);
    } catch (error) {
      throw this.fail(error);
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
  fail(error: unknown): unknown {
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

/** The type of an error and the line that threw it, without the message. */
function blame(error: unknown): string {
  if (!(error instanceof Error)) return `a thrown ${typeof error}`;
  // V8 writes one frame for each line, such as "at fulfill (file:///app/shop.js:41:9)".
  const frames = (error.stack ?? "").split("\n").filter((line) => /^\s+at /.test(line));
  const frame = frames.find((line) => !/node:|node_modules/.test(line)) ?? frames[0];
  const place = frame && /([^/\\(\s]+:\d+):\d+\)?$/.exec(frame);
  return place ? `${error.name} at ${place[1]}` : error.name;
}

/** An observable refuses with ObservationFailed, which says nothing about what an action did. */
function isRefusal(kind: RunProvider["kind"], error: unknown): error is Refused {
  return error instanceof Refused && error instanceof ObservationFailed === (kind === "OBSERVE");
}

function bound<T>(code: ReadonlyMap<string, T>, name: string, kind: string): T {
  const found = code.get(name);
  if (found === undefined) throw new Error(`no code is bound to the ${kind} ${name}`);
  return found;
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
