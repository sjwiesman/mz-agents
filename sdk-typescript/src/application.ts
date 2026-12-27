// Collects the definitions of an application, builds its artifact and binds code to it.
import type { AdvancedDefinition } from "./advanced.js";
import { type RequireKnown, createContext } from "./context.js";
import type { Definition, Limits } from "./definitions.js";
import type { Implementation } from "./handlers.js";
import {
  type AdvancedBinding,
  type ResolvedAdvanced,
  checkAdvanced,
  resolveAdvanced,
} from "./internal/advanced-bindings.js";
import { type ArtifactReader, advancedDependencies, declareAdvanced } from "./internal/advanced-expansion.js";
import { granted } from "./internal/advanced-grants.js";
import {
  type Bindable,
  type ResolvedAction,
  type ResolvedFunction,
  type ResolvedObservable,
  checkCode,
  label,
  resolveAction,
  resolveFunction,
  resolveObservable,
} from "./internal/code.js";
import { Core } from "./internal/core.js";
import { declareApplication } from "./internal/declare.js";
import { digest } from "./internal/digest.js";
import { type Sampler, poolDependencies } from "./rules.js";

/** An artifact to install, and the ID by which the runtime recognizes it. */
export interface Artifact {
  readonly artifact: Uint8Array;
  readonly fingerprint: string;
}

/**
 * Collect definitions and everything that they refer to. Listing the workflows and decisions is usually
 * enough.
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
    const application = declareApplication(this.buildId, this.#registry);
    return new Core().expand({ application, ...declareAdvanced([...this.#registry].filter(isAdvanced)) });
  }

  /** Start to bind code. Each call returns an independent set, such as one with test doubles. */
  bindings(): Bindings {
    return new Bindings(this, this.#registry);
  }
}

/** What a definition can refer to. A pool names the observable behind it by the few properties that it needs. */
type Dependency = Definition | Sampler;

/** The definitions of one application. */
class Registry implements Iterable<Definition> {
  readonly #known = new Map<string, Definition>();

  constructor(definitions: readonly Definition[]) {
    for (const definition of definitions) this.#add(definition);
  }

  [Symbol.iterator](): Iterator<Definition> {
    return this.#known.values();
  }

  /** Refuse a definition that only has the name of one of the application. */
  readonly requireKnown: RequireKnown = (definition) => {
    if (this.#known.get(idOf(definition)) !== definition) {
      throw new TypeError(`${label(definition)} is not a definition of this application`);
    }
  };

  #add(definition: Dependency): void {
    if (!isDefinition(definition)) throw new TypeError(`an application cannot declare ${label(definition)}`);
    const id = idOf(definition);
    const known = this.#known.get(id);
    if (known === definition) return;
    if (known) throw new TypeError(`two different definitions have the name of ${label(definition)}`);
    this.#known.set(id, definition);
    for (const dependency of dependencies(definition)) this.#add(dependency);
  }
}

/**
 * Identify a definition by what it is in the artifact. The runtime calls every kind of function by its name,
 * so all of them share their names. A model is an observable there.
 */
function idOf({ kind, name }: { readonly kind: string; readonly name: string }): string {
  switch (kind) {
    case "compute":
    case "workflow":
    case "decision":
    case "loop":
    case "saga":
    case "agent":
      return `function ${name}`;
    case "model":
      return `observable ${name}`;
    default:
      return `${kind} ${name}`;
  }
}

function isDefinition(dependency: Dependency): dependency is Definition {
  return dependency.kind !== "observable" || "timeoutMs" in dependency;
}

function isAdvanced(definition: Definition): definition is AdvancedDefinition {
  const { kind } = definition;
  return kind === "loop" || kind === "saga" || kind === "model" || kind === "agent";
}

function dependencies(definition: Definition): readonly Dependency[] {
  if (isAdvanced(definition)) return advancedDependencies(definition);
  switch (definition.kind) {
    case "view":
    case "counter":
      return [];
    case "pool":
      return poolDependencies(definition);
    case "action":
      return [...sources(definition.limits), ...(definition.appliedBy ? [definition.appliedBy] : [])];
    case "observable":
      return sources(definition.limits);
    case "compute":
      return granted(definition.grants);
    case "workflow":
      return [definition.over, ...granted(definition.grants)];
    case "decision":
      return [definition.over, ...granted(definition.grants), ...sources(definition.limits)];
  }
}

function sources(limits: Limits | undefined): readonly Definition[] {
  return limits?.sources ?? [];
}

let resolve: (bindings: Bindings) => ResolvedApplication;

/** The code of one application. `Application.bindings` makes these. */
export class Bindings {
  readonly #application: Application;
  readonly #registry: Registry;
  readonly #code = new Map<Definition, object>();
  readonly #advanced = new Map<Definition, AdvancedBinding>();

  static {
    resolve = (bindings) => bindings.#resolve();
  }

  constructor(application: Application, registry: Registry) {
    this.#application = application;
    this.#registry = registry;
  }

  /**
   * Bind a function to a compute, a workflow, a loop or a saga, or an object with handlers to an action, an
   * observable, a decision, a model or an agent. Each definition of the application needs its code once.
   */
  bind<D extends Bindable | AdvancedDefinition>(definition: D, implementation: Implementation<D>): this;
  bind(definition: Bindable | AdvancedDefinition, implementation: unknown): this {
    this.#registry.requireKnown(definition);
    if (this.#code.has(definition) || this.#advanced.has(definition)) {
      throw new Error(`${label(definition)} is already bound`);
    }
    if (isAdvanced(definition)) this.#advanced.set(definition, checkAdvanced(definition, implementation));
    else this.#code.set(definition, checkCode(definition, implementation));
    return this;
  }

  #resolve(): ResolvedApplication {
    const { requireKnown } = this.#registry;
    const functions = new Map<string, ResolvedFunction>();
    const actions = new Map<string, ResolvedAction>();
    const observables = new Map<string, ResolvedObservable>();
    const missing: string[] = [];
    for (const definition of this.#registry) {
      if (definition.kind === "view" || definition.kind === "pool" || definition.kind === "counter") continue;
      if (isAdvanced(definition)) {
        if (!this.#advanced.has(definition)) missing.push(label(definition));
        continue;
      }
      const { name } = definition;
      const code = this.#code.get(definition);
      if (!code) {
        missing.push(label(definition));
      } else if (definition.kind === "action") {
        actions.set(name, resolveAction(definition, code));
      } else if (definition.kind === "observable") {
        observables.set(name, resolveObservable(definition, code));
      } else {
        functions.set(name, resolveFunction(definition, code, requireKnown));
      }
    }
    if (missing.length > 0) throw new Error(`no code is bound to ${missing.join(", ")}`);
    const code = [...this.#code, ...[...this.#advanced].map(([definition, { code }]) => [definition, code] as const)];
    return {
      application: this.#application,
      digest: digest(code.map(([definition, implementation]) => [idOf(definition), implementation])),
      definitions: this.#registry,
      functions,
      actions,
      observables,
      advanced: (artifact) =>
        resolveAdvanced(this.#advanced.values(), artifact, (host) => createContext(host, requireKnown)),
    };
  }
}

// The interface to the worker. The package does not export the rest of this file.

/**
 * An application whose definitions all have code. The maps have the names of the artifact, without what the
 * core adds for loops, sagas, models and agents.
 */
export interface ResolvedApplication {
  readonly application: Application;
  /** A hash of the source of the handlers. */
  readonly digest: string;
  /** Every definition, including those that others refer to. */
  readonly definitions: Iterable<Definition>;
  readonly functions: ReadonlyMap<string, ResolvedFunction>;
  readonly actions: ReadonlyMap<string, ResolvedAction>;
  readonly observables: ReadonlyMap<string, ResolvedObservable>;
  /** Get the code of the loops, sagas, models and agents, which needs the artifact of this application. */
  advanced(artifact: ArtifactReader): ResolvedAdvanced;
}

/** Get the code of an application, or throw an error that lists every definition without code. */
export function resolveBindings(bindings: Bindings): ResolvedApplication {
  return resolve(bindings);
}
