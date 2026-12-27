// Describes loops, sagas, models and agents to the core, and reads back what it made of them.
import type { AdvancedDefinition, AnyAgent, AnyLoop, AnyModel, AnySaga, AnyTool } from "../advanced.js";
import type { AnyAction, AnyView, Grants } from "../definitions.js";
import { type RuleSource, ruleSettings } from "../rules.js";
import { schemaOf } from "../schema.js";
import { declareGrants, granted, names } from "./advanced-grants.js";
import type { Core } from "./core.js";
import { text } from "./model-wire.js";
import { asObject, parse } from "./plan.js";
import { type ActionDeclaration, Application, unpack } from "./wire.js";

/** The fields of an Expansion besides its application. */
export interface ExpansionFields {
  readonly models: readonly object[];
  readonly loops: readonly object[];
  readonly sagas: readonly object[];
  readonly agents: readonly object[];
}

/** Describe definitions for `Core.expand`, which checks them. */
export function declareAdvanced(definitions: Iterable<AdvancedDefinition>): ExpansionFields {
  const models: object[] = [];
  const loops: object[] = [];
  const sagas: object[] = [];
  const agents: object[] = [];
  for (const definition of definitions) {
    switch (definition.kind) {
      case "model":
        models.push(declareModel(definition));
        break;
      case "loop":
        loops.push(declareLoop(definition));
        break;
      case "saga":
        sagas.push(declareSaga(definition));
        break;
      case "agent":
        agents.push(declareAgent(definition));
        break;
    }
  }
  return { models, loops, sagas, agents };
}

function declareModel({ name, version, timeoutMs, limitedBy, placement }: AnyModel): object {
  const rules = limitedBy && { rules: ruleSettings(`model ${name}`, placement) };
  return { name, version, ...(timeoutMs !== undefined && { timeoutMs }), ...rules };
}

function declareLoop({ name, state, input, grants }: AnyLoop): object {
  return { name, state: schemaOf(state), inputs: schemaOf(input), grants: declareGrants(grants) };
}

function declareSaga({ name, over, output, commits }: AnySaga): object {
  return { name, over: over.name, value: schemaOf(output), actions: names(commits) };
}

function declareAgent(agent: AnyAgent): object {
  const { name, over, subject, model, instructions, output, outputSchema, tools, limits, grants } = agent;
  return {
    name,
    ...(over ? { over: over.name } : { case: schemaOf(subject) }),
    model: model.name,
    instructions,
    output: schemaOf(output),
    outputJsonSchema: outputSchema,
    tools: tools.map(declareTool),
    maintain: names(grants.maintains),
    commit: names(grants.commits),
    limits,
  };
}

function declareTool({ name, description, argsSchema, grants, proposes }: AnyTool): object {
  return {
    name,
    description,
    parametersJsonSchema: argsSchema,
    ...(proposes ? { proposes: proposes.name } : { grants: declareGrants(grants) }),
  };
}

type Dependency = Grants[keyof Grants][number] | AnyView | AnyAction | RuleSource | AnyModel;

/** What an application with this definition has to register too. */
export function advancedDependencies(definition: AdvancedDefinition): readonly Dependency[] {
  switch (definition.kind) {
    case "model":
      return definition.limitedBy ?? [];
    case "loop":
      return granted(definition.grants);
    case "saga":
      return [definition.over, ...definition.commits];
    case "agent": {
      const { model, over, grants, tools } = definition;
      const used = tools.flatMap((tool) => [...granted(tool.grants), ...(tool.proposes ? [tool.proposes] : [])]);
      return [model, ...(over ? [over] : []), ...granted(grants), ...used];
    }
  }
}

/** What the core says about the steps of an agent. The host passes it on to the plan. */
export interface AgentSettings {
  /** The tools as the model sees them. */
  readonly tools: unknown;
  /** The JSON Schema of the answer. */
  readonly output: unknown;
  readonly limits: unknown;
}

/** A commit to reverse. */
export interface Reversal {
  /** The name of the original action, whose `compensate` handler runs. */
  readonly action: string;
  /** The key of the original target. */
  readonly key: string;
  /** The JSON of the original receipt. */
  readonly receipt: string;
}

/** What the host needs from an artifact. Reading it here keeps the defaults and texts of the core in one place. */
export class ArtifactReader {
  readonly #functions: ReadonlyMap<string, string>;
  readonly #actions: ReadonlyMap<string, ActionDeclaration>;

  constructor(artifact: Uint8Array) {
    const { functions, actions } = unpack(Application, artifact);
    this.#functions = new Map(functions.map(({ name, settings = "" }) => [name, settings]));
    this.#actions = new Map(actions.map((action) => [action.name, action]));
  }

  agent(name: string): AgentSettings {
    const settings = this.#functions.get(`${name}$turn`);
    if (!settings) throw new Error(`the artifact has no agent ${name}`);
    const { body } = asObject(parse(settings), "the settings of an agent");
    if (!Array.isArray(body)) throw new TypeError(`the artifact has no settings for the agent ${name}`);
    const [, , tools, output, limits]: readonly unknown[] = body;
    return { tools, output, limits };
  }

  /** The fields that make the key of a target. Without any, the target is the key. */
  identity(action: string): readonly string[] {
    return this.#action(action).identity.fields;
  }

  /**
   * Read the target of an action that the core added to reverse another one, such as `charge$compensate`. It
   * is undefined for the name of an ordinary action.
   */
  reversal(core: Core, name: string, target: string): Reversal | undefined {
    const inverse = this.#actions.get(name);
    if (inverse?.kind !== "inverse") return undefined;
    const original = this.#action(inverse.inverse.action);
    const commit = asObject(parse(target), "the target of a reversal");
    return {
      action: original.name,
      key: core.identify(text(commit.target), original.target, original.identity),
      receipt: text(commit.receipt),
    };
  }

  #action(name: string): ActionDeclaration {
    const action = this.#actions.get(name);
    if (!action) throw new Error(`the artifact has no action ${name}`);
    return action;
  }
}
