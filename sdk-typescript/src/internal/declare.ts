// Writes definitions as the fields of `mz_workflows_contracts.Application`. The core sorts and checks them.
//
// A field that is undefined is absent from the message, and so is a flag that is false.
import type {
  AnyAction,
  AnyCompute,
  AnyDecision,
  AnyObservable,
  AnyWorkflow,
  Definition,
  Limits,
} from "../definitions.js";
import { declareCounter, declarePool, declareView, ruleSettings } from "../rules.js";
import { argumentsSchema, schemaOf } from "../schema.js";
import { declareGrants } from "./advanced-grants.js";

const CONTRACT_VERSION = 1;

export function declareApplication(build: string, definitions: Iterable<Definition>): object {
  const views: object[] = [];
  const pools: object[] = [];
  const counters: object[] = [];
  const functions: object[] = [];
  const actions: object[] = [];
  const observables: object[] = [];
  for (const definition of definitions) {
    switch (definition.kind) {
      case "view":
        views.push(declareView(definition));
        break;
      case "pool":
        pools.push(declarePool(definition));
        break;
      case "counter":
        counters.push(declareCounter(definition));
        break;
      case "action":
        actions.push(declareAction(definition));
        break;
      case "observable":
        observables.push(declareObservable(definition));
        break;
      case "loop":
      case "saga":
      case "model":
      case "agent":
        // The core writes the functions and observables of these when it expands the application.
        break;
      default:
        functions.push(declareFunction(definition));
    }
  }
  return { version: CONTRACT_VERSION, build, views, pools, counters, functions, actions, observables };
}

function declareFunction(definition: AnyCompute | AnyWorkflow | AnyDecision): object {
  const { name, output, grants } = definition;
  return { name, ...kindOf(definition), result: schemaOf(output), ...declareGrants(grants) };
}

function kindOf(definition: AnyCompute | AnyWorkflow | AnyDecision): object {
  switch (definition.kind) {
    case "compute":
      return { compute: { args: argumentsSchema(definition.input) } };
    case "workflow":
      return { workflow: { over: definition.over.name } };
    case "decision": {
      const { name, over, page, limits } = definition;
      return { decision: { over: over.name, page, rules: settingsOf(`decision ${name}`, limits) } };
    }
  }
}

function declareAction(action: AnyAction): object {
  const { name, allocation, target, receipt, key, timeoutMs, lookupMs, idempotent, limits, appliedBy } = action;
  const { update, undo, compensate } = action.capabilities;
  // Without fields the target is its own key. A record can have a field with the name self.
  const fields = key === "self" && target.kind !== "record" ? [] : [key].flat();
  const rules = settingsOf(`action ${name}`, limits);
  return {
    name,
    target: schemaOf(target),
    identity: { fields },
    ...(allocation
      ? { allocation: { appliedBy: appliedBy?.name, rules } }
      : {
          provider: { receipt: schemaOf(receipt), timeoutMs, lookupMs, update, undo, compensate, rules, idempotent },
        }),
  };
}

function declareObservable({ name, version, input, output, timeoutMs, ttlMs, limits }: AnyObservable): object {
  return {
    name,
    version,
    args: argumentsSchema(input),
    result: schemaOf(output),
    timeoutMs,
    ttlMs,
    rules: settingsOf(`observable ${name}`, limits),
  };
}

function settingsOf(what: string, limits: Limits | undefined): object | undefined {
  return limits && ruleSettings(what, limits.settings);
}
