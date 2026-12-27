// Connects the code of an application to its loops, sagas, models and agents.
import type { AdvancedDefinition, AnyAgent, AnyModel } from "../advanced.js";
import { type ModelAdapter, ModelFailed } from "../models.js";
import { type Rule, declareRule } from "../rules.js";
import { type AnyAgentHandlers, agentFunctions } from "./advanced-agents.js";
import type { ArtifactReader } from "./advanced-expansion.js";
import type { GeneratedFunction } from "./advanced-host.js";
import { type AnyLoopHandler, loopFunctions, stepFunction } from "./advanced-loops.js";
import { type AnySagaHandler, sagaFunction } from "./advanced-sagas.js";
import type { Host } from "./host.js";
import { type ModelTurn, askModel, readTurn } from "./model-wire.js";

/** ModelHandlers without their static types. */
interface AnyModelHandlers {
  readonly adapter: ModelAdapter;
  readonly rules?: ((turn: ModelTurn) => readonly Rule[]) | undefined;
}

/** Code that fits its definition. Only `checkAdvanced` makes these. */
export type AdvancedBinding =
  | { readonly kind: "loop"; readonly definition: Of<"loop">; readonly code: AnyLoopHandler }
  | { readonly kind: "saga"; readonly definition: Of<"saga">; readonly code: AnySagaHandler }
  | { readonly kind: "model"; readonly definition: AnyModel; readonly code: AnyModelHandlers }
  | { readonly kind: "agent"; readonly definition: AnyAgent; readonly code: AnyAgentHandlers };

type Of<Kind extends AdvancedDefinition["kind"]> = Extract<AdvancedDefinition, { readonly kind: Kind }>;

/**
 * Check the code of a definition, which JavaScript can pass in any shape. The casts are safe for what this
 * checks, and `AdvancedImplementation` has the types of the callbacks.
 */
export function checkAdvanced(definition: AdvancedDefinition, implementation: unknown): AdvancedBinding {
  const what = `${definition.kind} ${definition.name}`;
  if (definition.kind === "loop" || definition.kind === "saga") {
    if (typeof implementation !== "function") throw new TypeError(`${what} needs a function`);
    return definition.kind === "loop"
      ? { kind: "loop", definition, code: implementation as AnyLoopHandler }
      : { kind: "saga", definition, code: implementation as AnySagaHandler };
  }
  if (typeof implementation !== "object" || implementation === null) {
    throw new TypeError(`${what} needs an object with its code`);
  }
  if (definition.kind === "model") {
    const code = implementation as AnyModelHandlers;
    checkModel(what, definition, code);
    return { kind: "model", definition, code };
  }
  const code = implementation as AnyAgentHandlers;
  checkAgent(what, definition, code);
  return { kind: "agent", definition, code };
}

function checkModel(what: string, { version, limitedBy }: AnyModel, { adapter, rules }: AnyModelHandlers): void {
  if (typeof adapter?.reply !== "function") throw new TypeError(`${what} needs an adapter`);
  if (adapter.version !== version) {
    throw new TypeError(`${what} has version ${version}, and its adapter has ${adapter.version}`);
  }
  checkCallback(what, "rules", rules, limitedBy !== undefined);
}

function checkAgent(what: string, { over, tools }: AnyAgent, { prompt, account, tools: code = {} }: AnyAgentHandlers): void {
  checkCallback(what, "prompt", prompt, over !== undefined);
  if (account !== undefined) checkCallback(what, "account", account, true);
  for (const { name } of tools) {
    checkCallback(what, `tools.${name}`, Object.hasOwn(code, name) ? code[name] : undefined, true);
  }
  const unknown = Object.keys(code).find((name) => tools.every((tool) => tool.name !== name));
  if (unknown !== undefined) throw new TypeError(`${what} does not list the tool ${unknown}`);
}

function checkCallback(what: string, name: string, callback: unknown, isDeclared: boolean): void {
  if (isDeclared && typeof callback !== "function") throw new TypeError(`${what} needs the function ${name}`);
  if (!isDeclared && callback !== undefined) throw new TypeError(`${what} does not declare ${name}`);
}

/** How a question ended, in the fields of `ProviderResult`. Any other error is one of the worker. */
export type ModelEvent =
  | { readonly returned: string; readonly usage?: number }
  | { readonly refusal: string };

/** The code behind the observable of a model. */
export interface ResolvedModel {
  /** Builds the client. Await it before the worker connects. */
  start(): Promise<void>;
  /** Asks for one turn. `args` is the JSON of the question. */
  answer(args: string, signal: AbortSignal): Promise<ModelEvent>;
  /** The fields of `mz_workflows_contracts.Rules` for a question. */
  rules(args: string): { readonly rules: readonly object[] };
}

export interface ResolvedAdvanced {
  /** By the name of the artifact, such as `buyer`, `buyer$turn` and `buyer$turn$range`. */
  readonly functions: ReadonlyMap<string, GeneratedFunction>;
  readonly models: ReadonlyMap<string, ResolvedModel>;
}

/**
 * Get everything that a worker runs for these bindings.
 *
 * `context` makes the Context of a loop step or a tool. The core limits it to what the definition lists.
 */
export function resolveAdvanced(
  bindings: Iterable<AdvancedBinding>,
  artifact: ArtifactReader,
  context: (host: Host) => object,
): ResolvedAdvanced {
  const functions = new Map<string, GeneratedFunction>();
  const models = new Map<string, ResolvedModel>();
  for (const binding of bindings) {
    const { name } = binding.definition;
    let found: readonly [string, GeneratedFunction][] = [];
    switch (binding.kind) {
      case "loop":
        found = loopFunctions(name, stepFunction(binding.definition, binding.code, context));
        break;
      case "saga":
        found = [[name, sagaFunction(binding.definition, binding.code)]];
        break;
      case "agent":
        found = agentFunctions(binding.definition, binding.code, artifact, context);
        break;
      case "model":
        models.set(name, resolveModel(binding.definition, binding.code));
        break;
    }
    for (const [generated, run] of found) functions.set(generated, run);
  }
  return { functions, models };
}

function resolveModel({ name, limitedBy = [] }: AnyModel, code: AnyModelHandlers): ResolvedModel {
  const { adapter } = code;
  return {
    async start() {
      await adapter.start?.();
    },
    async answer(args, signal) {
      try {
        const { reply, tokens } = await askModel(adapter, args, signal);
        return { returned: reply, ...(tokens !== undefined && { usage: tokens }) };
      } catch (error) {
        // Asking again cannot help, so this is an answer, and the run stops with it.
        if (error instanceof ModelFailed) return { refusal: error.message };
        throw error;
      }
    },
    rules(args) {
      if (!code.rules) throw new Error(`model ${name} has no rules`);
      const rules = code.rules(readTurn(adapter, args));
      // JavaScript code can return a promise here in spite of the types.
      const isList: boolean = Array.isArray(rules);
      if (!isList) throw new TypeError(`model ${name}: rules has to return a list`);
      return { rules: rules.map((rule) => declareRule(rule, limitedBy)) };
    },
  };
}
