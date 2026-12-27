// Runs the code of an application for the runtime.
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
import { MAX_WORKERS, WorkerProcess, within } from "./internal/process.js";
import { inline, isWorkerThread, occupyThread, threads } from "./internal/seat.js";
import type { Connection, Place } from "./internal/transport.js";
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
/** How long a handler may clean up after the end of its worker. */
const CLEANUP_MS = 1_000;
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
   * Abort this to remove the workers without losing work. Each finishes the job that it has and gets no other
   * one, and then `serve` resolves. If the process ends in the middle of a job instead, the runtime runs the job
   * again on another worker, and nobody knows whether an action has happened.
   */
  readonly stop?: AbortSignal;
  /**
   * How many jobs this process runs at a time, from 1 to 1024. The default is 1. `runWorker` ignores it.
   *
   * With more than one, each worker has a thread of its own, and all of them share one connection. A thread
   * runs the entry file of the program again, up to this call of `serve`. What comes before the call runs in
   * every thread, and what comes after it only in the main one.
   */
  readonly workers?: number;
  /** The file that each thread runs, if it is not the entry file. It has to come to the same call of `serve`. */
  readonly entry?: string | URL;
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
 * Serve an application until the runtime closes the connection between two jobs. Any other end rejects.
 *
 * The artifact has to be the one that the application builds, and every definition needs its code. Both
 * are checked before the process connects. The `start` handlers also run before that, once in each thread.
 *
 * Another worker replaces one that fails. If they keep failing, the others finish their jobs and this rejects.
 */
export async function serve(
  app: Bindings,
  artifact: Uint8Array,
  address: string | URL,
  options: WorkerOptions = {},
): Promise<void> {
  let started = false;
  const work = async (place: Place): Promise<void> => {
    const opened = open(app, artifact, options);
    try {
      if (!started) await start(opened);
      started = true;
    } catch (error) {
      opened.session.close();
      throw error;
    }
    await labor(opened, place);
  };
  if (isWorkerThread()) await occupyThread(work);
  const { workers = 1 } = options;
  if (workers === 1) {
    await new WorkerProcess(address, 1, inline(work), options.stop).run();
  } else {
    checkWorkers(workers);
    // A mistake is easier to read here than from a thread.
    open(app, artifact, options).session.close();
    await serveThreads(address, options);
  }
}

/** Like `serve` with several workers. The code of the application is only in their threads. */
export async function serveThreads(
  address: string | URL,
  { workers = 1, entry = process.argv[1], stop }: Pick<WorkerOptions, "workers" | "entry" | "stop">,
): Promise<void> {
  checkWorkers(workers);
  if (entry === undefined) throw new Error("this program has no entry file: name one with the option entry");
  await new WorkerProcess(address, workers, threads(entry), stop).run();
}

function checkWorkers(workers: number): void {
  if (whole("workers", workers, 1) > MAX_WORKERS) throw new RangeError(`workers is at most ${MAX_WORKERS}`);
}

/**
 * Serve an application as the whole work of this process. The first SIGTERM or Ctrl+C lets the current jobs
 * finish. The next one ends the process as usual.
 */
export async function serveUntilStopped(
  app: Bindings,
  artifact: Uint8Array,
  address: string | URL,
  options: Omit<WorkerOptions, "stop"> = {},
): Promise<void> {
  await untilStopped((stop) => serve(app, artifact, address, { ...options, stop }));
}

/** Pass a signal that aborts on the first SIGTERM or Ctrl+C. A thread gets neither. */
export async function untilStopped(run: (stop: AbortSignal) => Promise<void>): Promise<void> {
  const stop = new AbortController();
  const release = (): void => {
    for (const signal of STOP_SIGNALS) process.off(signal, ask);
  };
  const ask = (): void => {
    release();
    console.error("Stopping after the current jobs. Repeat to stop at once.");
    stop.abort();
  };
  for (const signal of STOP_SIGNALS) process.on(signal, ask);
  try {
    await run(stop.signal);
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
  const place = new Lone(connection, options.stop);
  try {
    if (options.startProviders ?? true) await start(opened);
    await new Worker(opened, place).run();
  } finally {
    place.release();
    opened.session.close();
  }
}

/** The place of a worker that has a connection for itself. */
class Lone implements Place {
  readonly #connection: Connection;
  readonly #stop: AbortSignal | undefined;
  #leave = (): void => {};

  constructor(connection: Connection, stop: AbortSignal | undefined) {
    this.#connection = connection;
    this.#stop = stop;
  }

  get closed(): AbortSignal {
    return this.#connection.closed;
  }

  open(hello: Uint8Array, farewell: Uint8Array): void {
    this.send(hello);
    // It can go out in the middle of a job. The runtime closes the connection once the job is done.
    this.#leave = () => this.send(farewell);
    if (this.#stop?.aborted) this.#leave();
    else this.#stop?.addEventListener("abort", this.#leave, { once: true });
  }

  /** The worker has ended, so it has nothing more to say. */
  release(): void {
    this.#stop?.removeEventListener("abort", this.#leave);
  }

  working(): void {}

  send(frame: Uint8Array): void {
    this.#connection.send(frame);
  }

  receive(): Promise<Uint8Array> {
    return this.#connection.receive();
  }
}

/** Do the jobs of one worker, and release its session. */
async function labor(opened: Opened, place: Place): Promise<void> {
  const worker = new Worker(opened, place);
  try {
    await worker.run();
  } finally {
    opened.session.close();
    // Its signal has aborted. The end of a thread would cut its cleanup short.
    await within(CLEANUP_MS, worker.handling);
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
}

function open(
  bindings: Bindings,
  artifact: Uint8Array,
  { callBudget, code, rethrow = false }: WorkerOptions,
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
    return { app, advanced: app.advanced(reader), artifact: reader, core, session, callBudget, rethrow };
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
  readonly #connection: Place;
  /** The fields that go with the frame of an assignment. */
  readonly #assignment: object;
  readonly #rethrow: boolean;
  // The core gets no input after this is set, and every later request gets its error.
  #stopped: { readonly error: unknown } | undefined;
  /** Settles when the last handler has ended, which can be after its timeout. */
  handling: Promise<unknown> = Promise.resolve();

  constructor({ app, advanced, artifact, core, session, callBudget, rethrow }: Opened, connection: Place) {
    this.core = core;
    this.#app = app;
    this.#advanced = advanced;
    this.#artifact = artifact;
    this.#session = session;
    this.#connection = connection;
    this.#rethrow = rethrow;
    this.#assignment = callBudget === undefined ? {} : { callBudget };
  }

  get stopped(): { readonly error: unknown } | undefined {
    return this.#stopped;
  }

  /** Take jobs until something fails, which includes a normal close of the connection. */
  async run(): Promise<never> {
    try {
      const [hello] = this.#session.first.frames;
      if (!hello) throw new Error("the core has no hello");
      this.#connection.open(hello, this.#session.farewell());
      for (;;) {
        const frame = await this.#receive();
        this.#connection.working(true);
        const output = await this.advance({ frame, ...this.#assignment });
        if (output.transfer !== "idle") throw new Error(`the core ended a job with ${output.transfer}`);
      }
    } catch (error) {
      throw this.fail(error);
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
      const handling = this.#handle(job, work.signal);
      this.handling = handling;
      event = await unlessAborted(handling, work.signal);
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
      // The runtime can close the connection as soon as it has the last frame. If the process heard of the end
      // only after that, it would take the job for an interrupted one.
      if (output.transfer === "idle") this.#connection.working(false);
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
