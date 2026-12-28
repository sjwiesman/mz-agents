// Tests the code of an application without a runtime, a connection or a database.
//
// The code runs in the real worker on the real core, which checks every value, grant and rule. Only the
// runtime is missing, so nothing is stored and no pool runs out.
import type { Agent, AgentRun, AnyTool, Saga, SagaResult } from "./advanced.js";
import { type Bindings, resolveBindings } from "./application.js";
import type { Action, AnyAction, AnyView, Capabilities } from "./definitions.js";
import { readAgentRun } from "./internal/advanced-agents.js";
import { ArtifactReader } from "./internal/advanced-expansion.js";
import { readSagaResult } from "./internal/advanced-sagas.js";
import { sharedCore, write } from "./internal/codec.js";
import {
  Catalog,
  type InputFunction,
  type Question,
  type RowFunction,
  type Runnable,
} from "./internal/test-definitions.js";
import { type Responder, type TestRequest, describe } from "./internal/test-replies.js";
import { type Proposal, readProposal, readValue } from "./internal/test-results.js";
import { FunctionJob, OPERATION, OWNER, type Stopped, type Subject, runHandler } from "./internal/test-runtime.js";
import type { End } from "./internal/test-wire.js";
import { type Type, argumentsSchema, schemaOf, t, toArguments } from "./schema.js";

export { type Answer, Reply, type Responder, type TestRequest, on } from "./internal/test-replies.js";

/**
 * How a handler ended, as the runtime hears of it. An error that says nothing about the outcome makes it
 * unknown, and so does a timeout. The log has the error.
 */
export type HandlerOutcome<Result> =
  /** `usage` is there if the handler is measured and reported it. */
  | { readonly kind: "returned"; readonly result: Result; readonly usage?: number }
  /** Nothing happened and nothing will, or an observable has no answer. */
  | { readonly kind: "refused"; readonly reason: string }
  /** Nothing happened, but a later attempt can work. */
  | { readonly kind: "retryable"; readonly reason: string }
  /** Nobody knows whether it happened. */
  | { readonly kind: "unknown"; readonly reason: string };

/**
 * How a run ended. Except after `finished`, the runtime would run the function again from the top later.
 *
 * - `waiting`: a reply was pending. If the function waits with `getOrWait` for a row that does not exist,
 *   `missing` names it.
 * - `sleeping`: the function sleeps. Run it again with `kit.at(until)` to see what it does then.
 * - `paused`: an Unknown left the function.
 */
export type TestEnd<Output> = { readonly kind: "finished"; readonly result: Output } | Stopped;

/** One run of a function. */
export class TestRun<Output> {
  readonly end: TestEnd<Output>;
  /**
   * Each distinct request, in the order in which the function first made it. That includes the actions that
   * it did not wait for.
   */
  readonly requests: readonly TestRequest[];

  constructor(end: TestEnd<Output>, requests: readonly TestRequest[]) {
    this.end = Object.freeze(end);
    this.requests = Object.freeze([...requests]);
    Object.freeze(this);
  }

  /** What the function returned. It throws if the function did not finish. */
  result(): Output {
    if (this.end.kind === "finished") return this.end.result;
    const asked = this.requests.map(describe).join(", ") || "no request";
    const missing = this.end.kind === "waiting" ? this.end.missing : undefined;
    const why = missing ? `${this.end.kind} for ${missing.source.name} ${missing.key}` : this.end.kind;
    throw new Error(`the function did not finish: it is ${why} after ${asked}`);
  }
}

type With<Handler extends keyof Capabilities> = Capabilities & { readonly [Name in Handler]: true };

/**
 * Runs one handler or one function of an application.
 *
 * Call a handler with plain values. It has its timeout, and its context has the key of the target and a
 * fixed operation and owner.
 *
 *     const kit = WorkerTestKit.of(shipping(fakeCarrier));
 *     assert.deepEqual(await kit.apply(book, order), { kind: "returned", result: "truck-7" });
 *
 * A function reads rows and waits for receipts. Responders supply them, and a request without an answer
 * stays pending:
 *
 *     const run = await kit
 *       .answering(
 *         on.read(rates, () => ({ price: 4 })),
 *         on.commit(book, () => "truck-7"),
 *       )
 *       .run(ship, order);
 *     assert.equal(run.result(), "truck-7/8");
 *     assert.deepEqual(run.requests.at(-1), { kind: "commit", action: book, target: order });
 *
 * The computes, loops and agents that a function calls run too, with the code that the application binds.
 * The handlers of actions, observables and models do not. The responders answer for them. An error that the
 * application or a responder throws rejects the run unchanged.
 *
 * Pass the definitions that the application declares, and not copies with the same names. A kit is immutable,
 * so tests can share one and derive others from it.
 */
export class WorkerTestKit {
  readonly #subject: Subject & { readonly catalog: Catalog };
  readonly #epoch: number;
  readonly #responders: readonly Responder[];

  private constructor(subject: Subject & { readonly catalog: Catalog }, epoch: number, responders: readonly Responder[]) {
    this.#subject = subject;
    this.#epoch = epoch;
    this.#responders = responders;
  }

  /**
   * Prepare tests of an application. Every definition needs its code. The time is one millisecond after the
   * epoch.
   */
  static of(app: Bindings): WorkerTestKit {
    const { application, definitions } = resolveBindings(app);
    const { artifact } = application.build();
    return new WorkerTestKit({ app, artifact, catalog: new Catalog(definitions) }, 1, []);
  }

  /** Another kit with this time, which a function sees in `readAt` and `sleepUntil`. */
  at(time: Date): WorkerTestKit {
    const epoch = time.getTime();
    if (!(epoch >= 1)) throw new RangeError("the time of a test is a valid date after the epoch");
    return new WorkerTestKit(this.#subject, epoch, this.#responders);
  }

  /**
   * Another kit that answers requests with these responders, in order, and then with those of this kit. A
   * run asks once for each distinct request, when the function waits for it.
   */
  answering(...responders: readonly Responder[]): WorkerTestKit {
    return new WorkerTestKit(this.#subject, this.#epoch, [...responders, ...this.#responders]);
  }

  /** Call the handler that makes the change of an action. */
  async apply<Target, Receipt>(
    action: Action<Target, Receipt>,
    target: NoInfer<Target>,
  ): Promise<HandlerOutcome<Receipt>> {
    const { fields, json } = this.#act(action, target);
    return this.#handle({ act: { ...fields, target: json } }, action.receipt);
  }

  /** Call the handler that changes what is there, named by its latest receipt, to a new target. */
  async update<Target, Receipt>(
    action: Action<Target, Receipt, string, With<"update">>,
    target: NoInfer<Target>,
    receipt: NoInfer<Receipt>,
  ): Promise<HandlerOutcome<Receipt>> {
    const { fields, json } = this.#act(action, target);
    // The presence of `previous` makes this an update. The handler does not get it.
    const change = { ...fields, target: json, previous: json, receipt: writeAs(receipt, action.receipt) };
    return this.#handle({ act: change }, action.receipt);
  }

  /**
   * Call the handler that finds out what became of an unknown request. The outcome is unknown if the runtime
   * would ask again.
   */
  async lookup<Target, Receipt>(
    action: Action<Target, Receipt, string, With<"lookup">>,
    target: NoInfer<Target>,
  ): Promise<HandlerOutcome<Receipt>> {
    const { fields, json } = this.#act(action, target);
    return this.#handle({ inquire: { ...fields, target: json } }, action.receipt);
  }

  /** Call the handler that ends a hold. It gets the key of the target and not the target. */
  async undo<Target, Receipt>(
    action: Action<Target, Receipt, string, With<"undo">>,
    target: NoInfer<Target>,
    receipt: NoInfer<Receipt>,
  ): Promise<HandlerOutcome<null>> {
    const { fields } = this.#act(action, target);
    return this.#handle({ act: { ...fields, receipt: writeAs(receipt, action.receipt) } }, t.null);
  }

  /**
   * Run the reversal of a saga step that succeeded with this receipt. The `undo` handler does it if the
   * action has no `compensate` handler.
   */
  async compensate<Target, Receipt>(
    action: Action<Target, Receipt>,
    target: NoInfer<Target>,
    receipt: NoInfer<Receipt>,
  ): Promise<HandlerOutcome<null>> {
    const { json } = this.#act(action, target);
    const acquired = { operation: OPERATION, receipt: writeAs(receipt, action.receipt), target: json };
    // The core names the reversal like this. It is an operation of its own, and the original one is its key.
    const act = {
      owner: OWNER,
      action: `${action.name}$compensate`,
      key: OPERATION,
      operation: "test-reversal",
      target: sharedCore().encode(acquired),
    };
    return this.#handle({ act }, t.null);
  }

  /**
   * Call the handler of an observable. Its rules do not run. It is refused after an ObservationFailed. An
   * invalid answer rejects, because it stops a worker.
   */
  async observe<Input, Output>(
    observable: Question<Input, Output>,
    input: NoInfer<Input>,
  ): Promise<HandlerOutcome<Output>> {
    this.#subject.catalog.check(observable);
    const query = { name: observable.name, args: writeArguments(input, observable.input) };
    return this.#handle({ observe: { query } }, observable.output);
  }

  /** Run a compute for an input, or a workflow for one row. */
  run<Input, Output>(compute: InputFunction<Input, Output>, input: NoInfer<Input>): Promise<TestRun<Output>>;
  run<Row, Output>(
    workflow: RowFunction<"workflow", Row, Output>,
    row: NoInfer<Row>,
  ): Promise<TestRun<Output>>;
  /**
   * Run a decision for one row. The result is what it proposes, because only the runtime applies the rules
   * and waits for a review.
   */
  run<Row, Output>(
    decision: RowFunction<"decision", Row, Output>,
    row: NoInfer<Row>,
  ): Promise<TestRun<Proposal<Output>>>;
  /** Run a saga for one row. After a refused step it asks to compensate each earlier one. */
  run<Row, Output>(
    saga: Saga<Row, Output>,
    row: NoInfer<Row>,
  ): Promise<TestRun<SagaResult<Output>>>;
  /**
   * Run an agent over a view for one row. Each turn is a `model` request. To test an agent with a subject,
   * run a workflow that uses it.
   */
  run<Row, Output>(
    agent: Agent<Row, Output, string, readonly AnyTool[], AnyView>,
    row: NoInfer<Row>,
  ): Promise<TestRun<AgentRun<Output>>>;
  async run(definition: Runnable, input: unknown): Promise<TestRun<unknown>> {
    const { catalog } = this.#subject;
    catalog.check(definition);
    const args =
      definition.kind === "compute"
        ? writeArguments(input, definition.input)
        : writeAs(input, definition.over.row);
    const job = new FunctionJob(this.#subject, catalog, this.#epoch, this.#responders, definition.name, args);
    const { end, stopped, requests } = await job.run();
    return new TestRun(finished(definition, end, catalog) ?? stopped, requests);
  }

  /** The fields that every request for a target has, and the target as JSON. */
  #act(action: AnyAction, target: unknown): { readonly fields: object; readonly json: string } {
    this.#subject.catalog.check(action);
    const json = writeAs(target, action.target);
    const identity = { fields: new ArtifactReader(this.#subject.artifact).identity(action.name) };
    const key = sharedCore().identify(json, schemaOf(action.target), identity);
    return { fields: { owner: OWNER, action: action.name, key, operation: OPERATION }, json };
  }

  async #handle<Result>(job: object, type: Type<Result>): Promise<HandlerOutcome<Result>> {
    const outcome = await runHandler(this.#subject, job);
    switch (outcome.status) {
      case "result": {
        const { usage } = outcome;
        const result = readValue(outcome.result, type);
        return { kind: "returned", result, ...(usage !== undefined && { usage: Number(usage) }) };
      }
      case "refusal":
        return { kind: "refused", reason: outcome.refusal };
      case "retryable":
        return { kind: "retryable", reason: outcome.retryable };
      case "unknown":
        return { kind: "unknown", reason: outcome.unknown };
    }
  }
}

/** What a function returned, or undefined if it stopped before that. */
function finished(definition: Runnable, end: End, catalog: Catalog): TestEnd<unknown> | undefined {
  if (end.outcome === "final") {
    const proposal = readProposal(end.final, definition.output, (name) => catalog.source(name));
    return { kind: "finished", result: proposal };
  }
  if (end.outcome !== "result") return undefined;
  switch (definition.kind) {
    case "saga":
      return { kind: "finished", result: readSagaResult(sharedCore(), definition, end.result) };
    case "agent":
      return { kind: "finished", result: readAgentRun(sharedCore(), definition, end.result) };
    default:
      return { kind: "finished", result: readValue(end.result, definition.output) };
  }
}

function writeAs(value: unknown, type: Type<unknown>): string {
  return write(sharedCore(), value, schemaOf(type));
}

function writeArguments(input: unknown, type: Type<unknown>): string {
  return write(sharedCore(), toArguments(type, input), argumentsSchema(type));
}
