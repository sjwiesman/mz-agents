// Collects the definitions of an application, builds its artifact and binds code to it.
//
// The worker gets the bound code from `resolveBindings`. Values are `unknown` there, because their
// types are gone once a map holds different handlers. The worker checks every value with Core.validate
// against the schema of its definition, and only then does this module pass it to a handler.
import type {
  AnyAction,
  AnyCompute,
  AnyView,
  AnyWorkflow,
  Definition,
  Grants,
  Rule,
} from "./definitions.js";
import type { Implementation, ProviderContext } from "./handlers.js";
import { Core } from "./internal/core.js";
import { type Schema, schemaOf, tupleSchema } from "./schema.js";

const CONTRACT_VERSION = 1;

type AnyFunction = AnyCompute | AnyWorkflow;

/** An artifact to install, and the ID by which the runtime recognizes it. */
export interface Artifact {
  readonly artifact: Uint8Array;
  readonly fingerprint: string;
}

/**
 * Collect definitions and everything that they refer to. Listing the workflows is usually enough.
 *
 * `build` names this version of the declarations and the code. Change it with every change to either.
 */
export function application(build: string, ...definitions: readonly Definition[]): Application {
  return new Application(build, definitions);
}

/** Everything that an application declares, without code. */
export class Application {
  readonly buildId: string;
  readonly #registry: Registry;

  constructor(build: string, definitions: readonly Definition[]) {
    this.buildId = build;
    this.#registry = new Registry(definitions);
    Object.freeze(this);
  }

  /** Check the declarations and write the artifact. It needs no bindings and no connection. */
  build(): Artifact {
    return new Core().build(this.#registry.declarations(this.buildId));
  }

  /** Start to bind code. Each call returns an independent set, such as one with test doubles. */
  bindings(): Bindings {
    return new Bindings(this, this.#registry);
  }
}

/** The definitions of one application. Computes and workflows share their names. */
class Registry implements Iterable<Definition> {
  readonly #known = new Map<string, Definition>();

  constructor(definitions: readonly Definition[]) {
    for (const definition of definitions) this.#add(definition);
  }

  [Symbol.iterator](): Iterator<Definition> {
    return this.#known.values();
  }

  /** Whether this exact definition is part of the application, and not only its name. */
  contains(definition: Definition): boolean {
    return this.#known.get(idOf(definition)) === definition;
  }

  /** The fields of `mz_workflows_contracts.Application`. The core sorts and checks them. */
  declarations(build: string): object {
    const views: object[] = [];
    const pools: object[] = [];
    const functions: object[] = [];
    const actions: object[] = [];
    for (const definition of this) {
      switch (definition.kind) {
        case "view":
          views.push({
            name: definition.name,
            keyColumn: definition.key,
            row: schemaOf(definition.row),
          });
          break;
        case "pool":
          pools.push({ name: definition.name, fixed: definition.limit });
          break;
        case "action":
          actions.push(declareAction(definition));
          break;
        case "compute":
          functions.push({
            name: definition.name,
            compute: { args: tupleSchema([definition.input]) },
            result: schemaOf(definition.output),
            ...declareGrants(definition.grants),
          });
          break;
        case "workflow":
          functions.push({
            name: definition.name,
            workflow: { over: definition.over.name },
            result: schemaOf(definition.output),
            ...declareGrants(definition.grants),
          });
          break;
      }
    }
    return { version: CONTRACT_VERSION, build, views, pools, functions, actions };
  }

  #add(definition: Definition): void {
    const id = idOf(definition);
    const known = this.#known.get(id);
    if (known === definition) return;
    if (known) throw new TypeError(`two different definitions have the name of ${label(definition)}`);
    this.#known.set(id, definition);
    for (const dependency of dependencies(definition)) this.#add(dependency);
  }
}

function idOf({ kind, name }: Definition): string {
  return `${kind === "compute" || kind === "workflow" ? "function" : kind} ${name}`;
}

function label({ kind, name }: Definition): string {
  return `${kind} ${name}`;
}

function dependencies(definition: Definition): readonly Definition[] {
  switch (definition.kind) {
    case "view":
    case "pool":
      return [];
    case "action":
      return definition.limitedBy ?? [];
    case "compute":
      return granted(definition.grants);
    case "workflow":
      return [definition.over, ...granted(definition.grants)];
  }
}

function granted({ reads, calls, commits, maintains }: Grants): readonly Definition[] {
  return [...reads, ...calls, ...commits, ...maintains];
}

function declareGrants({ reads, calls, commits, maintains }: Grants): object {
  const names = (definitions: readonly Definition[]) => definitions.map(({ name }) => name);
  return { views: names(reads), calls: names(calls), commit: names(commits), maintain: names(maintains) };
}

// A field that is undefined is absent from the message. The canonical encoding also omits false, so an
// unset flag has to be undefined.
function declareAction(action: AnyAction): object {
  const { capabilities, reserveAfterMs } = action;
  return {
    name: action.name,
    target: schemaOf(action.target),
    // No fields means that the target is its own key.
    identity: { fields: action.target.kind === "record" ? [action.key] : [] },
    provider: {
      receipt: schemaOf(action.receipt),
      timeoutMs: action.timeoutMs,
      lookupMs: action.lookupMs,
      update: capabilities.update || undefined,
      undo: capabilities.undo || undefined,
      rules: capabilities.rules ? { reserveAfterMs } : undefined,
    },
  };
}

// Handlers of any type fit these, because nothing is assumed about what they accept.
type AnyFunctionHandler = (ctx: never, input: never) => unknown;

interface AnyActionHandlers {
  readonly apply: (ctx: ProviderContext, target: never) => unknown;
  readonly lookup?: ((ctx: ProviderContext, target: never) => unknown) | undefined;
  readonly update?: ((ctx: ProviderContext, receipt: never, target: never) => unknown) | undefined;
  readonly undo?: ((ctx: ProviderContext, receipt: never) => unknown) | undefined;
  readonly rules?: ((target: never) => readonly Rule[]) | undefined;
}

let resolve: (bindings: Bindings) => ResolvedApplication;

/** The code of one application. `Application.bindings` makes these. */
export class Bindings {
  readonly #application: Application;
  readonly #registry: Registry;
  readonly #functions = new Map<AnyFunction, AnyFunctionHandler>();
  readonly #actions = new Map<AnyAction, AnyActionHandlers>();

  static {
    resolve = (bindings) => bindings.#resolve();
  }

  constructor(application: Application, registry: Registry) {
    this.#application = application;
    this.#registry = registry;
  }

  /**
   * Bind a function to a compute or a workflow, or an object with handlers to an action. Each
   * definition of the application needs its code once.
   */
  bind<D extends AnyAction | AnyFunction>(definition: D, implementation: Implementation<D>): this;
  bind(definition: AnyAction | AnyFunction, implementation: AnyFunctionHandler | AnyActionHandlers): this {
    const what = label(definition);
    requireKnown(this.#registry, definition);
    if (definition.kind === "action") {
      if (this.#actions.has(definition)) throw new Error(`${what} is already bound`);
      if (typeof implementation === "function") throw new TypeError(`${what} needs an object with handlers`);
      checkHandlers(definition, implementation);
      this.#actions.set(definition, implementation);
    } else {
      if (this.#functions.has(definition)) throw new Error(`${what} is already bound`);
      if (typeof implementation !== "function") throw new TypeError(`${what} needs a function`);
      this.#functions.set(definition, implementation);
    }
    return this;
  }

  #resolve(): ResolvedApplication {
    const functions = new Map<string, ResolvedFunction>();
    const actions = new Map<string, ResolvedAction>();
    const missing: string[] = [];
    for (const definition of this.#registry) {
      if (definition.kind === "action") {
        const handlers = this.#actions.get(definition);
        if (handlers) actions.set(definition.name, resolveAction(definition, handlers));
        else missing.push(label(definition));
      } else if (definition.kind === "compute" || definition.kind === "workflow") {
        const handler = this.#functions.get(definition);
        if (handler) functions.set(definition.name, resolveFunction(this.#registry, definition, handler));
        else missing.push(label(definition));
      }
    }
    if (missing.length > 0) throw new Error(`no code is bound to ${missing.join(", ")}`);
    return { application: this.#application, functions, actions };
  }
}

function requireKnown(registry: Registry, definition: Definition): void {
  if (!registry.contains(definition)) {
    throw new TypeError(`${label(definition)} is not a definition of this application`);
  }
}

function checkHandlers(action: AnyAction, handlers: AnyActionHandlers): void {
  const what = label(action);
  if (typeof handlers.apply !== "function") throw new TypeError(`${what} needs an apply handler`);
  for (const name of ["lookup", "update", "undo", "rules"] as const) {
    if (action.capabilities[name]) {
      if (typeof handlers[name] !== "function") throw new TypeError(`${what} needs a ${name} handler`);
    } else if (handlers[name] !== undefined) {
      throw new TypeError(`${what} does not declare its ${name} handler`);
    }
  }
}

// The interface to the worker. The package does not export the rest of this file.

/** An application whose definitions all have code. The maps have the names of the artifact. */
export interface ResolvedApplication {
  readonly application: Application;
  readonly functions: ReadonlyMap<string, ResolvedFunction>;
  readonly actions: ReadonlyMap<string, ResolvedAction>;
}

export interface ResolvedFunction {
  readonly definition: AnyFunction;
  /** A tuple with one item for a compute, and the row for a workflow. */
  readonly args: Schema;
  readonly result: Schema;
  /** Run the function. `args` is a decoded value of the schema `args`. The result is unchecked. */
  invoke(args: unknown, operations: Operations): Promise<unknown>;
}

/**
 * How the worker answers the requests of a function. Each definition is part of the application, so its
 * name is safe to pass to the core, which checks the grants. Answers are decoded and checked values.
 */
export interface Operations {
  read(view: AnyView, key: string): Promise<unknown>;
  /** `args` is the list of positional arguments. */
  call(compute: AnyCompute, args: readonly [unknown]): Promise<unknown>;
  commit(action: AnyAction, target: unknown): Promise<unknown>;
  maintain(action: AnyAction, target: unknown): Promise<unknown>;
}

/** One provider job of the core, with decoded and checked values. */
export type ActionJob =
  | { readonly kind: "APPLY" | "LOOKUP"; readonly target: unknown }
  | { readonly kind: "UPDATE"; readonly receipt: unknown; readonly target: unknown }
  | { readonly kind: "UNDO"; readonly receipt: unknown };

export interface ResolvedAction {
  readonly definition: AnyAction;
  readonly target: Schema;
  readonly receipt: Schema;
  /** Run the handler for a job. It returns an unchecked receipt, or null for an undo. */
  run(job: ActionJob, ctx: ProviderContext): Promise<unknown>;
  /** The fields of `mz_workflows_contracts.Rules` for a decoded and checked target. */
  rules(target: unknown): { readonly rules: readonly object[] };
}

/** Get the code of an application, or throw an error that lists every definition without code. */
export function resolveBindings(bindings: Bindings): ResolvedApplication {
  return resolve(bindings);
}

// The casts to never below are the only place where checked values get their static types back.

function resolveFunction(
  registry: Registry,
  definition: AnyFunction,
  handler: AnyFunctionHandler,
): ResolvedFunction {
  const isCompute = definition.kind === "compute";
  return {
    definition,
    args: definition.kind === "compute" ? tupleSchema([definition.input]) : schemaOf(definition.over.row),
    result: schemaOf(definition.output),
    async invoke(args, operations) {
      const input = isCompute ? (args as readonly [unknown])[0] : args;
      return handler(createContext(registry, operations) as never, input as never);
    },
  };
}

/** The Context of a function without its static types. It refuses definitions of other applications. */
function createContext(registry: Registry, operations: Operations): object {
  return Object.freeze({
    async read(view: AnyView, key: string) {
      requireKnown(registry, view);
      return operations.read(view, key);
    },
    async call(compute: AnyCompute, input: unknown) {
      requireKnown(registry, compute);
      return operations.call(compute, [input]);
    },
    async commit(action: AnyAction, target: unknown) {
      requireKnown(registry, action);
      return operations.commit(action, target);
    },
    async maintain(action: AnyAction, target: unknown) {
      requireKnown(registry, action);
      return operations.maintain(action, target);
    },
  });
}

function resolveAction(definition: AnyAction, handlers: AnyActionHandlers): ResolvedAction {
  const undeclared = (name: string) => new Error(`${label(definition)} has no ${name} handler`);
  // Each handler is called as a method, because it can belong to an object with state.
  return {
    definition,
    target: schemaOf(definition.target),
    receipt: schemaOf(definition.receipt),
    async run(job, ctx) {
      switch (job.kind) {
        case "APPLY":
          return handlers.apply(ctx, job.target as never);
        case "LOOKUP":
          if (!handlers.lookup) throw undeclared("lookup");
          return handlers.lookup(ctx, job.target as never);
        case "UPDATE":
          if (!handlers.update) throw undeclared("update");
          return handlers.update(ctx, job.receipt as never, job.target as never);
        case "UNDO":
          if (!handlers.undo) throw undeclared("undo");
          await handlers.undo(ctx, job.receipt as never);
          return null;
      }
    },
    rules(target) {
      if (!handlers.rules) throw undeclared("rules");
      const rules = handlers.rules(target as never);
      // JavaScript code can return a promise here in spite of the types.
      const isList: boolean = Array.isArray(rules);
      if (!isList) throw new TypeError(`${label(definition)}: rules has to return a list`);
      return { rules: rules.map((rule) => declareRule(definition, rule)) };
    },
  };
}

function declareRule(action: AnyAction, { pool, key, units }: Rule): object {
  if (!action.limitedBy?.includes(pool)) {
    throw new TypeError(`${label(action)} does not list ${label(pool)} in limitedBy`);
  }
  return { take: { pool: pool.name, key, units: { constant: units } } };
}
