// Connects the core to the code that an application binds.
//
// Values are `unknown` here, because their types are gone once a map holds different handlers. Reading
// checks the JSON for a handler against the type of its definition, and writing checks what it returns.
import { type RequireKnown, createContext, createReadContext, epochMs } from "../context.js";
import type {
  AnyAction,
  AnyCompute,
  AnyDecision,
  AnyObservable,
  AnyView,
  AnyWorkflow,
  Limits,
} from "../definitions.js";
import { Measured } from "../effects.js";
import type { ProviderContext } from "../handlers.js";
import { type Rule, declareRule, whole } from "../rules.js";
import { type Type, argumentsSchema, fromArguments, schemaOf } from "../schema.js";
import { read, write } from "./codec.js";
import type { Core } from "./core.js";
import type { Host } from "./host.js";

export type AnyFunction = AnyCompute | AnyWorkflow | AnyDecision;

/** A definition that needs code. */
export type Bindable = AnyFunction | AnyAction | AnyObservable;

/** How a function ends, as one operation of the core without its token. */
export type End = { readonly complete: { readonly result: string } } | { readonly decide: object };

/** The fields of `mz_workflows_contracts.Rules`. */
export interface DeclaredRules {
  readonly rules: readonly object[];
}

interface Ruled {
  /** Evaluate the rules for the JSON of a request. Every call reads a value of its own. */
  rules(core: Core, payload: string): DeclaredRules;
}

export interface ResolvedFunction extends Ruled {
  readonly definition: AnyFunction;
  /**
   * Run the function for the JSON of its arguments or its row. Call what it returns to check and write the
   * result, once it is clear that the result counts.
   */
  run(host: Host, args: string): Promise<() => End>;
}

/** What a handler returned. */
export interface Reported {
  readonly usage: number | undefined;
  /** Check the value and write it as JSON. */
  toJson(): string;
}

/** A provider job of the core. Every value is JSON. */
export type ActionJob =
  | { readonly kind: "APPLY" | "LOOKUP"; readonly target: string }
  | { readonly kind: "UPDATE"; readonly receipt: string; readonly target: string }
  /** The end of a hold, or the reversal of a commit of a saga. */
  | { readonly kind: "UNDO" | "REVERSE"; readonly receipt: string };

export interface ResolvedAction extends Ruled {
  readonly definition: AnyAction;
  run(core: Core, job: ActionJob, ctx: ProviderContext): Promise<Reported>;
}

export interface ResolvedObservable extends Ruled {
  readonly definition: AnyObservable;
  /** Prepare to answer. Await it before the worker connects. */
  start(): Promise<void>;
  run(core: Core, args: string, signal: AbortSignal): Promise<Reported>;
}

export function label({ kind, name }: { readonly kind: string; readonly name: string }): string {
  return `${kind} ${name}`;
}

/** The handlers of one definition, which can be methods of an object with state. */
class Code {
  readonly #what: string;
  readonly #handlers: object;

  constructor(definition: Bindable, handlers: object) {
    this.#what = label(definition);
    this.#handlers = handlers;
  }

  has(name: string): boolean {
    return typeof Reflect.get(this.#handlers, name) === "function";
  }

  call(name: string, ...args: readonly unknown[]): unknown {
    const handler: unknown = Reflect.get(this.#handlers, name);
    if (typeof handler !== "function") throw new Error(`${this.#what} has no ${name} handler`);
    return Reflect.apply(handler, this.#handlers, args);
  }

  rules(limits: Limits | undefined, input: unknown): DeclaredRules {
    const rules = this.call("rules", input);
    // JavaScript code can return a promise here in spite of the types.
    if (!Array.isArray(rules)) throw new TypeError(`${this.#what}: rules has to return a list`);
    return { rules: rules.map((rule: Rule) => declareRule(rule, limits?.sources ?? [])) };
  }
}

/** Refuse code that does not fit its definition. JavaScript can pass it in any shape. */
export function checkCode(definition: Bindable, code: unknown): object {
  const what = label(definition);
  if (definition.kind === "compute" || definition.kind === "workflow") {
    if (typeof code !== "function") throw new TypeError(`${what} needs a function`);
    return code;
  }
  if (typeof code !== "object" || code === null) throw new TypeError(`${what} needs an object with handlers`);
  for (const [name, isDeclared] of Object.entries(handlersOf(definition))) {
    const handler: unknown = Reflect.get(code, name);
    if (isDeclared && typeof handler !== "function") throw new TypeError(`${what} needs the ${name} handler`);
    if (!isDeclared && handler !== undefined) throw new TypeError(`${what} does not declare its ${name} handler`);
  }
  const start: unknown = Reflect.get(code, "start");
  if (definition.kind === "observable" && start !== undefined && typeof start !== "function") {
    throw new TypeError(`${what}: start is not a function`);
  }
  return code;
}

/** Whether a definition declares each handler that its kind can have. */
function handlersOf(definition: AnyAction | AnyObservable | AnyDecision): Readonly<Record<string, boolean>> {
  return definition.kind === "action"
    ? { apply: !definition.allocation, ...definition.capabilities }
    : { handle: true, rules: definition.limits !== undefined };
}

/** Connect code that `checkCode` has accepted. */
export function resolveFunction(definition: AnyFunction, code: object, requireKnown: RequireKnown): ResolvedFunction {
  if (definition.kind === "decision") return resolveDecision(definition, code, requireKnown);
  const { output } = definition;
  return {
    definition,
    async run(host, args) {
      const { core } = host;
      const input =
        definition.kind === "compute"
          ? readArguments(core, args, definition.input)
          : readAs(core, args, definition.over.row);
      if (typeof code !== "function") throw new TypeError(`${label(definition)} needs a function`);
      const value: unknown = await Reflect.apply(code, undefined, [createContext(host, requireKnown), input]);
      return () => ({ complete: { result: writeAs(core, value, output) } });
    },
    rules() {
      throw new Error(`${label(definition)} has no rules`);
    },
  };
}

function resolveDecision(definition: AnyDecision, handlers: object, requireKnown: RequireKnown): ResolvedFunction {
  const code = new Code(definition, handlers);
  const { over, limits } = definition;
  return {
    definition,
    async run(host, args) {
      const { core } = host;
      const row = readAs(core, args, over.row);
      const proposal = await code.call("handle", createReadContext(host, requireKnown), row);
      return () => ({ decide: writeProposal(core, definition, proposal, requireKnown) });
    },
    rules: (core, payload) => code.rules(limits, readAs(core, payload, over.row)),
  };
}

/** A Proposal without its static types. */
interface AnyProposal {
  readonly result?: unknown;
  readonly otherwise?: unknown;
  readonly deadline?: unknown;
  readonly review?: {
    readonly view: AnyView;
    readonly accept: string;
    readonly release: Readonly<Record<string, unknown>>;
    readonly timeoutMs?: number | undefined;
  };
}

/** The fields of `Decide`. The core checks that they fit the definition and each other. */
function writeProposal(core: Core, definition: AnyDecision, value: unknown, requireKnown: RequireKnown): object {
  const what = label(definition);
  if (typeof value !== "object" || value === null || !("result" in value)) {
    throw new TypeError(`${what}: handle has to return an object with a result`);
  }
  const { result, otherwise, deadline, review }: AnyProposal = value;
  const json = (item: unknown) => writeAs(core, item, definition.output);
  if (review) requireKnown(review.view);
  return {
    result: json(result),
    // Null is a result, and only undefined means that there is no other one.
    ...(otherwise !== undefined && { otherwise: json(otherwise) }),
    ...(deadline !== undefined && { deadlineMs: epochMs(`${what}: deadline`, deadline) }),
    ...(review && {
      pending: {
        source: review.view.name,
        accept: review.accept,
        release: Object.fromEntries(Object.entries(review.release).map(([outcome, item]) => [outcome, json(item)])),
        ...(review.timeoutMs !== undefined && {
          timeoutMs: whole(`${what}: review.timeoutMs`, review.timeoutMs, 1),
        }),
      },
    }),
  };
}

/** Connect handlers that `checkCode` has accepted. */
export function resolveAction(definition: AnyAction, handlers: object): ResolvedAction {
  const code = new Code(definition, handlers);
  const { target, receipt, limits } = definition;
  return {
    definition,
    async run(core, job, ctx) {
      switch (job.kind) {
        case "APPLY":
          return report(core, await code.call("apply", ctx, readAs(core, job.target, target)), receipt);
        case "LOOKUP":
          return unmeasured(core, await code.call("lookup", ctx, readAs(core, job.target, target)), receipt);
        case "UPDATE": {
          const previous = readAs(core, job.receipt, receipt);
          return report(core, await code.call("update", ctx, previous, readAs(core, job.target, target)), receipt);
        }
        case "UNDO":
        case "REVERSE": {
          const name = job.kind === "REVERSE" && code.has("compensate") ? "compensate" : "undo";
          await code.call(name, ctx, readAs(core, job.receipt, receipt));
          // There is no receipt, and the core expects null.
          return { usage: undefined, toJson: () => "null" };
        }
      }
    },
    rules: (core, payload) => code.rules(limits, readAs(core, payload, target)),
  };
}

/** Connect handlers that `checkCode` has accepted. */
export function resolveObservable(definition: AnyObservable, handlers: object): ResolvedObservable {
  const code = new Code(definition, handlers);
  const { input, output, limits } = definition;
  return {
    definition,
    async start() {
      if (code.has("start")) await code.call("start");
    },
    async run(core, args, signal) {
      return report(core, await code.call("handle", readArguments(core, args, input), signal), output);
    },
    rules: (core, payload) => code.rules(limits, readArguments(core, payload, input)),
  };
}

function report(core: Core, returned: unknown, type: Type<unknown>): Reported {
  if (!(returned instanceof Measured)) return unmeasured(core, returned, type);
  return { usage: returned.usage, toJson: () => writeAs(core, returned.value, type) };
}

function unmeasured(core: Core, value: unknown, type: Type<unknown>): Reported {
  return { usage: undefined, toJson: () => writeAs(core, value, type) };
}

function readAs(core: Core, json: string, type: Type<unknown>): unknown {
  return read(core, json, schemaOf(type));
}

function writeAs(core: Core, value: unknown, type: Type<unknown>): string {
  return write(core, value, schemaOf(type));
}

function readArguments(core: Core, json: string, input: Type<unknown>): unknown {
  const items = read(core, json, argumentsSchema(input));
  if (!Array.isArray(items)) throw new TypeError("the core did not send a list of arguments");
  return fromArguments(input, items);
}
