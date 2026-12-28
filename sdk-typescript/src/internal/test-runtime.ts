// The runtime's side of one job for the test kit, in memory. The worker and the core on the other side are
// the real ones.
import type { Bindings } from "../application.js";
import type { ModelReply } from "../models.js";
import { type Type, argumentsSchema, fromArguments, schemaOf, t } from "../schema.js";
import { itemOf } from "../context.js";
import type { AnyDecision } from "../definitions.js";
import { runWorker } from "../worker.js";
import { read, sharedCore, write } from "./codec.js";
import { readRequest, writeReply } from "./model-wire.js";
import type { Catalog, ReadSource } from "./test-definitions.js";
import { Reply, type Responder, type TestRequest, describe } from "./test-replies.js";
import { readValue } from "./test-results.js";
import {
  type Batch,
  type Declaration,
  type End,
  type Fact,
  type Fetch,
  Frame,
  type Lookup,
  type Outcome,
  type Query,
} from "./test-wire.js";
import { type Connection, ConnectionClosed } from "./transport.js";
import { pack, unpack } from "./wire.js";

/** The most nested calls that one job can run. The core allows no more. */
const CALL_BUDGET = 1024;

export const OPERATION = "test-operation";
export const OWNER = "test-owner";

/** An application and the artifact that it builds. */
export interface Subject {
  readonly app: Bindings;
  readonly artifact: Uint8Array;
}

/**
 * A connection whose other end is a test. An error of the test ends the session as a lost connection does,
 * so no function can handle it.
 */
abstract class Peer implements Connection {
  readonly #epoch: number;
  readonly #ended = new AbortController();
  readonly closed: AbortSignal = this.#ended.signal;

  constructor(epoch: number) {
    this.#epoch = epoch;
  }

  protected abstract take(frame: Frame): void;

  /** The fields of the next message, or undefined if the job is done. */
  protected abstract next(): object | undefined | Promise<object | undefined>;

  send(bytes: Uint8Array): void {
    this.take(unpack(Frame, bytes));
  }

  async receive(): Promise<Uint8Array> {
    const message = await this.next();
    if (!message) {
      this.#ended.abort(new ConnectionClosed(1000, ""));
      throw this.closed.reason;
    }
    return pack(Frame, { id: "test", assignment: { slot: 1, epoch: this.#epoch }, ...message });
  }

  /** Run a worker until the job is done. It rejects with the error of the application or the test. */
  protected async serve({ app, artifact }: Subject): Promise<void> {
    try {
      await runWorker(app, artifact, this, { callBudget: CALL_BUDGET, startProviders: false, rethrow: true });
    } catch (error) {
      if (!this.closed.aborted || error !== this.closed.reason) throw error;
    }
  }
}

/** Assigns one job of a handler and keeps the outcome that the core reports. */
class HandlerJob extends Peer {
  #job: object | undefined;
  #outcome: Outcome | undefined;

  constructor(job: object) {
    super(1);
    this.#job = job;
  }

  async run(subject: Subject): Promise<Outcome> {
    await this.serve(subject);
    if (!this.#outcome) throw new Error("the worker reported no outcome");
    return this.#outcome;
  }

  protected override take(frame: Frame): void {
    if (frame.message === "outcome") this.#outcome = frame.outcome;
  }

  protected override next(): object | undefined {
    const job = this.#job;
    this.#job = undefined;
    return job;
  }
}

/** Run the handler for one job, such as `{ act: {...} }`. */
export function runHandler(subject: Subject, job: object): Promise<Outcome> {
  return new HandlerJob(job).run(subject);
}

/** A row that a function waits for with `getOrWait`, and that does not exist. */
export interface MissingRow {
  readonly source: ReadSource;
  readonly key: string;
}

/** Why a function did not finish. */
export type Stopped =
  | { readonly kind: "waiting"; readonly missing?: MissingRow }
  | { readonly kind: "sleeping"; readonly until: Date }
  | { readonly kind: "paused" };

/**
 * Runs one function and what it calls. If the function freezes an answer or uses up the call budget, the
 * core ends the job there. This then assigns it again, as the runtime does, with the answers so far.
 *
 * Requests and calls have an ID, which is their kind, name and JSON.
 */
export class FunctionJob extends Peer {
  readonly #subject: Subject;
  readonly #catalog: Catalog;
  readonly #responders: readonly Responder[];
  readonly #root: Lookup;
  /** Each distinct request, in the order in which the function first made it. */
  readonly #requests = new Map<string, TestRequest>();
  readonly #replies = new Map<string, Reply>();
  /** The results of finished calls. */
  readonly #answers = new Map<string, string>();
  /** The requests of the declarations of the current job, by ordinal. */
  readonly #declared = new Map<number, string>();
  /** The reads of the current job by their ID, and the latest of them. */
  readonly #reads = new Map<number, MissingRow>();
  #latest: MissingRow | undefined;
  /** The running calls of the current job. */
  readonly #stack: string[] = [];
  /** The fact that waits for a reply. */
  #question: { readonly fact: Extract<Fact, { site: "fetch" | "lookup" }>; readonly ordinal: number } | undefined;
  /** Whether to assign the function, for the first time or again. */
  #assign = true;
  /** How many answers there were when the function was last assigned. */
  #known = -1;
  #stopped: Stopped = { kind: "waiting" };
  #end: End | undefined;

  /** `args` is the JSON of the row, or of the list of arguments of a compute. */
  constructor(
    subject: Subject,
    catalog: Catalog,
    epoch: number,
    responders: readonly Responder[],
    fn: string,
    args: string,
  ) {
    super(epoch);
    this.#subject = subject;
    this.#catalog = catalog;
    this.#responders = responders;
    this.#root = { fn, args };
  }

  /** How the function itself ended in its last job. */
  async run(): Promise<{ readonly end: End; readonly stopped: Stopped; readonly requests: readonly TestRequest[] }> {
    await this.serve(this.#subject);
    if (!this.#end) throw new Error(`the worker did not end ${this.#root.fn}`);
    return { end: this.#end, stopped: this.#stopped, requests: [...this.#requests.values()] };
  }

  protected override take(frame: Frame): void {
    if (frame.message === "batch") this.#takeFacts(frame.batch);
  }

  protected override async next(): Promise<object | undefined> {
    const question = this.#question;
    this.#question = undefined;
    if (question) {
      const { fact, ordinal } = question;
      if (fact.site === "lookup") return { found: this.#found(fact.lookup, ordinal) };
      return { values: { readId: ordinal, ...(await this.#values(fact.fetch, ordinal)) } };
    }
    if (!this.#assign) return undefined;
    const { fn, args } = this.#root;
    // Without a new answer the next job would end at the same place.
    if (this.#known === this.#answers.size) {
      throw new Error(`${fn} nests more than ${CALL_BUDGET} unfinished calls`);
    }
    this.#known = this.#answers.size;
    this.#assign = false;
    this.#declared.clear();
    this.#reads.clear();
    this.#stack.push(idOf(fn, args));
    return { invoke: { owner: OWNER, fn, args } };
  }

  #takeFacts({ first, facts }: Batch): void {
    facts.forEach((fact, offset) => {
      const ordinal = Number(first) + offset;
      switch (fact.site) {
        case "declare":
          this.#declared.set(ordinal, this.#declare(fact.declare));
          break;
        case "compensate":
          this.#declared.set(ordinal, this.#reverse(fact.compensate));
          break;
        case "fetch":
        case "lookup":
          this.#question = { fact, ordinal };
          break;
        case "reread":
          this.#latest = this.#reads.get(fact.reread);
          break;
        case "end":
          this.#finish(fact.end);
          break;
      }
    });
  }

  #declare({ kind, action: name, payload, promoteAfterMs }: Declaration): string {
    const action = this.#catalog.action(name);
    const target = readValue(payload, action.target);
    return this.#add(
      idOf(kind, name, payload),
      kind === "commit"
        ? { kind, action, target }
        : { kind, action, target, ...(promoteAfterMs !== undefined && { promoteAfterMs: Number(promoteAfterMs) }) },
    );
  }

  #reverse(ordinal: number): string {
    const step = present(this.#declared.get(ordinal));
    const request = present(this.#requests.get(step));
    if (request.kind !== "commit") throw new Error("the core reversed something that is not a commit");
    return this.#add(idOf("compensate", step), { ...request, kind: "compensate" });
  }

  /** End the innermost call. A call that stops takes its callers with it. */
  #finish(end: End): void {
    const call = present(this.#stack.pop());
    switch (end.outcome) {
      case "result":
        this.#answers.set(call, end.result);
        break;
      case "deadlineMs":
        this.#stopped = { kind: "sleeping", until: new Date(Number(end.deadlineMs)) };
        break;
      case "missing":
        this.#stopped = { kind: "waiting", missing: present(this.#latest) };
        break;
      case "paused":
        this.#stopped = { kind: "paused" };
        break;
      case "step":
      case "gap":
        this.#assign = true;
        break;
    }
    if (this.#stack.length === 0) this.#end = end;
  }

  /** The answer to a call. Without one the core runs the call next. */
  #found({ fn, args, step }: Lookup, ordinal: number): object {
    const call = idOf(fn, args);
    const result = this.#answers.get(call);
    if (result !== undefined && step) return { result, sealed: true };
    // The core cites the reference if the function repeats the call. Nothing here reads it.
    const reference = { position: ordinal, occurrence: `test-${ordinal}` };
    if (result !== undefined) return { result, reference };
    this.#stack.push(call);
    return { reference };
  }

  async #values({ source, key = "", effects, observations }: Fetch, ordinal: number): Promise<object> {
    if (source !== undefined) {
      const row: MissingRow = { source: this.#catalog.source(source), key };
      this.#latest = row;
      this.#reads.set(ordinal, row);
      const request: TestRequest = { kind: "read", ...row };
      return rowFor(request, await this.#reply(this.#add(idOf("read", source, key), request)));
    }
    const answers: object[] = [];
    for (const ordinal of effects) answers.push(await this.#answer(present(this.#declared.get(ordinal))));
    const observed: object[] = [];
    for (const query of observations) observed.push(await this.#answer(this.#ask(query)));
    return { answers, observations: observed };
  }

  #ask({ name, args }: Query): string {
    const id = idOf("observe", name, args);
    const source = this.#catalog.question(name);
    if (source.kind === "model") {
      return this.#add(id, { kind: "model", model: source, request: readRequest(args) });
    }
    const items = read(sharedCore(), args, argumentsSchema(source.input));
    if (!Array.isArray(items)) throw new TypeError(`the arguments of ${name} are not a list`);
    return this.#add(id, { kind: "observe", observable: source, input: fromArguments(source.input, items) });
  }

  async #answer(id: string): Promise<object> {
    const request = present(this.#requests.get(id));
    const { content } = await this.#reply(id);
    switch (content.kind) {
      case "refused":
        return { refusal: content.reason };
      case "unknown":
        return { unknown: content.reason };
      case "pending":
        return {};
      case "absent":
        throw unfit(request, content.kind);
      default:
        // Only a saga looks at what it acquired. It reverses just those steps.
        return { result: encode(request, content), acquired: request.kind === "commit" };
    }
  }

  #add(id: string, request: TestRequest): string {
    if (!this.#requests.has(id)) this.#requests.set(id, Object.freeze(request));
    return id;
  }

  /** Ask the test once for each distinct request. */
  async #reply(id: string): Promise<Reply> {
    const known = this.#replies.get(id);
    if (known) return known;
    const reply = await this.#respond(present(this.#requests.get(id)));
    this.#replies.set(id, reply);
    return reply;
  }

  async #respond(request: TestRequest): Promise<Reply> {
    for (const responder of this.#responders) {
      const reply: unknown = await responder(request);
      if (reply instanceof Reply) return reply;
      if (reply !== undefined) throw new TypeError(`a responder returned no Reply for the ${describe(request)}`);
    }
    return Reply.pending();
  }
}

function idOf(...parts: readonly string[]): string {
  return JSON.stringify(parts);
}

function rowFor(request: TestRequest, { content }: Reply): object {
  switch (content.kind) {
    case "value":
    case "json":
      return { payload: encode(request, content) };
    case "absent":
      return {};
    case "pending":
      return { blocked: true };
    default:
      throw unfit(request, content.kind);
  }
}

type Given = Extract<Reply["content"], { kind: "value" | "json" }>;

function encode(request: TestRequest, content: Given): string {
  try {
    if (content.kind === "json") return sharedCore().canonicalize(content.json);
    if (request.kind !== "model") return write(sharedCore(), content.value, schemaOf(typeOf(request)));
    if (!isModelReply(content.value)) throw new TypeError("expected a ModelReply");
    return writeReply(content.value);
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    throw new TypeError(`the reply to the ${describe(request)} is invalid: ${reason}`, { cause: error });
  }
}

/** The type of the value that a request asks for. */
function typeOf(request: Exclude<TestRequest, { kind: "model" }>): Type<unknown> {
  switch (request.kind) {
    case "read":
      return rowType(request.source);
    case "observe":
      return request.observable.output;
    case "compensate":
      return t.null;
    default:
      return request.action.receipt;
  }
}

function rowType(source: ReadSource): Type<unknown> {
  switch (source.kind) {
    case "view":
      return source.row;
    case "saga":
    case "agent":
      throw new TypeError("use Reply.json for the result of a saga or an agent");
    default:
      // A page publishes a list, and a reader gets one item of it.
      return "page" in source && source.page !== undefined ? itemOf(source as AnyDecision) : source.output;
  }
}

function isModelReply(value: unknown): value is ModelReply {
  return typeof value === "object" && value !== null && "calls" in value && "stopped" in value;
}

function unfit(request: TestRequest, kind: string): TypeError {
  return new TypeError(`a reply that is ${kind} does not fit the ${describe(request)}`);
}

// The core refers only to facts that it sent before.
function present<T>(value: T | undefined): T {
  if (value === undefined) throw new Error("the worker referred to something that it did not send");
  return value;
}
