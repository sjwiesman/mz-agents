// Loops, sagas, models, tools and agents.
//
// Like every definition these are immutable and hold no code. The Rust core writes the functions and the
// observables that they stand for, and decides each step of a run.
//
// A declaration has one type parameter for all its options. The types below take the rows, the names and
// the grants out of it.
import type { AnyAction, AnyView, Grants } from "./definitions.js";
import type { Context } from "./handlers.js";
import { grantsFrom } from "./internal/advanced-grants.js";
import type { ModelTurn } from "./internal/model-wire.js";
import { modelSchema } from "./model-schema.js";
import type { ModelAdapter, ModelStop } from "./models.js";
import type { Placement, Rule, RuleSource } from "./rules.js";
import type { Infer, RecordType, Type } from "./schema.js";

export { ToolError } from "./internal/advanced-errors.js";
export type { ModelTurn } from "./internal/model-wire.js";

// Options

/** Refuses an option that the declaration does not have, such as a misspelled grant. */
type Only<Options, Known> = { readonly [Name in Exclude<keyof Options, keyof Known>]: never };

/** The grants that some options list. A list that is left out is empty. */
export type GrantsOf<Options> = {
  readonly [Kind in keyof Grants]: Options extends { readonly [K in Kind]: infer List extends Grants[Kind] }
    ? List
    : readonly [];
};

type NoGrants = GrantsOf<unknown>;

// Loops

/**
 * Steps that run one after the other, each on the state that the one before returned.
 *
 * Every step keeps its own result. If something that a step read changes, that step runs again, and later
 * ones only if their state differs.
 */
export interface Loop<State, Input, Name extends string = string, G extends Grants = Grants> {
  readonly kind: "loop";
  readonly name: Name;
  readonly state: Type<State>;
  readonly input: Type<Input>;
  readonly grants: G;
}

export type AnyLoop = Loop<unknown, unknown>;

export interface LoopOptions extends Partial<Grants> {
  /** Only what the next step needs. */
  readonly state: Type<unknown>;
  /** The same for every step. */
  readonly input: Type<unknown>;
}

/** Declare a loop, as in `loop("pack", { state: Packed, input: Order, reads: [boxes] })`. */
export function loop<const Name extends string, const O extends LoopOptions>(
  name: Name,
  options: O & Only<O, LoopOptions>,
): Loop<Infer<O["state"]>, Infer<O["input"]>, Name, GrantsOf<O>>;
export function loop(name: string, options: LoopOptions): AnyLoop {
  const { state, input } = options;
  const definition: AnyLoop = { kind: "loop", name, state, input, grants: grantsFrom(options) };
  return Object.freeze(definition);
}

/** What one step of a loop returns. */
export interface LoopStep<State> {
  /** Whether this was the last step. */
  readonly stop: boolean;
  /** What the next step gets, or what the whole loop returns. */
  readonly state: State;
}

/** The code of one step. `position` is the number of the step, from zero. */
export type LoopHandler<D extends AnyLoop> = (
  ctx: Context<D["grants"]>,
  position: number,
  state: Infer<D["state"]>,
  input: Infer<D["input"]>,
) => LoopStep<Infer<D["state"]>> | Promise<LoopStep<Infer<D["state"]>>>;

// Sagas

type Commits = readonly [AnyAction, ...AnyAction[]];

/** A workflow that reverses its earlier steps if a later one is refused. */
export interface Saga<Row, Output, Name extends string = string, Steps extends Commits = Commits> {
  readonly kind: "saga";
  readonly name: Name;
  readonly over: View<Row>;
  readonly output: Type<Output>;
  readonly commits: Steps;
}

// A view of any name. Its own type parameters do not matter to what runs over it.
type View<Row> = AnyView & { readonly row: RecordType<Row> };

export type AnySaga = Saga<unknown, unknown>;

export interface SagaOptions {
  /** The view whose rows start it. */
  readonly over: AnyView;
  /** The result if every step goes through. */
  readonly output: Type<unknown>;
  /** What the code can commit. Each action is compensable, undoable or an allocation without `appliedBy`. */
  readonly commits: Commits;
}

/** Declare a saga, as in `saga("sell", { over: orders, output: t.text, commits: [reserve, charge] })`. */
export function saga<const Name extends string, const O extends SagaOptions>(
  name: Name,
  options: O & Only<O, SagaOptions>,
): Saga<Infer<O["over"]["row"]>, Infer<O["output"]>, Name, O["commits"]>;
export function saga(name: string, { over, output, commits }: SagaOptions): AnySaga {
  const [first, ...others] = commits;
  // The core would build a saga that can do nothing.
  if (first === undefined) throw new TypeError(`saga ${name}: list at least one action in commits`);
  const steps: Commits = [first, ...others];
  const definition: AnySaga = { kind: "saga", name, over, output, commits: Object.freeze(steps) };
  return Object.freeze(definition);
}

/** What the code of a saga can ask for. */
export interface SagaContext<Steps extends readonly AnyAction[] = readonly AnyAction[]> {
  /**
   * Does one step and returns its receipt.
   *
   * If the step is refused, this rejects with a private error and the earlier steps are reversed, the latest
   * first. Code that catches the error cannot go on, and its result does not count. If nobody knows whether
   * the step happened, the saga pauses and reverses nothing.
   *
   * A step that another workflow has already committed gives its receipt too, and this saga never reverses it.
   */
  commit<A extends Steps[number]>(action: A, target: Infer<A["target"]>): Promise<Infer<A["receipt"]>>;
}

/** The code of a saga. It runs again from the top whenever a receipt arrives. */
export type SagaHandler<D extends AnySaga> = (
  ctx: SagaContext<D["commits"]>,
  row: Infer<D["over"]["row"]>,
) => Infer<D["output"]> | Promise<Infer<D["output"]>>;

/** How a saga ended, as another function reads it. */
export type SagaResult<Output> =
  | { readonly status: "succeeded"; readonly value: Output }
  /** A step was refused, and every earlier one is reversed. */
  | { readonly status: "compensated"; readonly failedAction: string; readonly reason: string }
  /**
   * A step was refused, and so was the reversal of an earlier one, which `compensation` names. That step and
   * the ones before it stay in place until somebody finishes the work.
   */
  | {
      readonly status: "blocked";
      readonly failedAction: string;
      readonly compensation: string;
      readonly reason: string;
    };

// Models

type Limits = readonly RuleSource[] | undefined;

/** A language model that agents ask. An equal request asks only once. */
export interface Model<Name extends string = string, Limited extends Limits = Limits> {
  readonly kind: "model";
  readonly name: Name;
  readonly version: string;
  readonly timeoutMs: number | undefined;
  readonly limitedBy: Limited;
  readonly placement: Placement;
}

export type AnyModel = Model;

export interface ModelOptions extends Placement {
  /** That of the adapter. It names every setting that changes answers, and a new one asks everything again. */
  readonly version: string;
  /** How long one turn can take. The default is two minutes. */
  readonly timeoutMs?: number;
  /** What the `rules` handler can use. A turn waits until its rules pass. */
  readonly limitedBy?: readonly RuleSource[];
}

/** Declare a model, as in `model("desk", { version: adapter.version, limitedBy: [tokens] })`. */
export function model<const Name extends string, const O extends ModelOptions>(
  name: Name,
  options: O & Only<O, ModelOptions>,
): Model<Name, O extends { readonly limitedBy: infer L extends readonly RuleSource[] } ? L : undefined>;
export function model(name: string, options: ModelOptions): AnyModel {
  const { version, timeoutMs, limitedBy, deferMs, reserveAfterMs } = options;
  if (limitedBy === undefined && (deferMs !== undefined || reserveAfterMs !== undefined)) {
    throw new TypeError(`model ${name}: deferMs and reserveAfterMs need limitedBy`);
  }
  const definition: AnyModel = {
    kind: "model",
    name,
    version,
    timeoutMs,
    limitedBy: limitedBy && Object.freeze([...limitedBy]),
    placement: Object.freeze({ deferMs, reserveAfterMs }),
  };
  return Object.freeze(definition);
}

/** The code of a model. It has rules exactly if the definition has `limitedBy`. */
export type ModelHandlers<D extends AnyModel> = {
  /** Its version has to be the one of the definition. */
  readonly adapter: ModelAdapter;
} & (D["limitedBy"] extends undefined
  ? { readonly rules?: never }
  : { readonly rules: (turn: ModelTurn) => readonly Rule[] });

// Tools

/** Something that the model of an agent can call. While it runs, it can use only what it lists. */
export interface Tool<
  Args,
  Output,
  Name extends string = string,
  G extends Grants = Grants,
  Proposes extends AnyAction | undefined = AnyAction | undefined,
> {
  readonly kind: "tool";
  readonly name: Name;
  readonly description: string;
  readonly args: RecordType<Args>;
  /** The JSON Schema of the arguments. */
  readonly argsSchema: string;
  readonly output: Type<Output>;
  readonly grants: G;
  readonly proposes: Proposes;
}

export type AnyTool = Tool<unknown, unknown>;

interface ToolBasics {
  /** Tells the model when to use it. */
  readonly description: string;
  /** What the model writes. It can leave out a field with a default. */
  readonly args: RecordType<unknown>;
}

export interface ToolOptions extends ToolBasics, Partial<Grants> {
  readonly output: Type<unknown>;
}

export interface ProposalOptions extends ToolBasics {
  /** The action whose target the handler returns. */
  readonly proposes: AnyAction;
}

/**
 * Declare a tool.
 *
 *     const hold = tool("hold", { description: "Hold a dock.", args: Dock, output: t.text, maintains: [reserve] });
 *     const suggest = tool("suggest", { description: "Suggest a refund.", args: Refund, proposes: refund });
 *
 * A tool with `proposes` changes nothing. Whoever runs the agent takes the targets from its run.
 *
 * One run can commit or hold each key once, and the same request again gets the first answer. If the model
 * can try several targets, put its choice into the key.
 */
export function tool<const Name extends string, const O extends ToolOptions>(
  name: Name,
  options: O & Only<O, ToolOptions>,
): Tool<Infer<O["args"]>, Infer<O["output"]>, Name, GrantsOf<O>, undefined>;
export function tool<const Name extends string, const O extends ProposalOptions>(
  name: Name,
  options: O & Only<O, ProposalOptions>,
): Tool<Infer<O["args"]>, Infer<O["proposes"]["target"]>, Name, NoGrants, O["proposes"]>;
export function tool(name: string, options: ToolOptions | ProposalOptions): AnyTool {
  const { description, args } = options;
  const isProposal = "proposes" in options;
  const definition: AnyTool = {
    kind: "tool",
    name,
    description,
    args,
    argsSchema: modelSchema(args, "parameters"),
    output: isProposal ? options.proposes.target : options.output,
    grants: grantsFrom(isProposal ? {} : options),
    proposes: isProposal ? options.proposes : undefined,
  };
  return Object.freeze(definition);
}

/**
 * The code of a tool in one agent. The model did not write the subject, so check the arguments against it.
 *
 * The model hears the result, the message of a ToolError and the reason of a refusal. Of any other error it
 * learns only the type.
 */
export type ToolHandler<Subject, D extends AnyTool> = (
  ctx: Context<D["grants"]>,
  subject: Subject,
  args: Infer<D["args"]>,
) => Infer<D["output"]> | Promise<Infer<D["output"]>>;

// Agents

/** When a run stops. An absent limit has the default of the core. */
export interface AgentLimits {
  /** How often the model is asked. The default is 12. */
  readonly turns?: number;
  /** The number of tool calls. After that the model is told to answer. The default is 24. */
  readonly calls?: number;
  /** The number of targets that a run can propose. The default is 4. */
  readonly proposals?: number;
  /** The size of one request as canonical JSON, which grows with every turn. The default is 262,144. */
  readonly requestBytes?: number;
}

/**
 * A model that works with tools until it has an answer. Every turn and every tool call keeps its own result.
 *
 * With `over` each row of a view starts a run, and other functions read how it ended. Without it, a function
 * lists the agent and runs it on a subject.
 */
export interface Agent<
  Subject,
  Output,
  Name extends string = string,
  Tools extends readonly AnyTool[] = readonly AnyTool[],
  Over extends AnyView | undefined = AnyView | undefined,
> {
  readonly kind: "agent";
  readonly name: Name;
  readonly over: Over;
  /** The row of the view, or what a caller passes. */
  readonly subject: Type<Subject>;
  readonly model: AnyModel;
  readonly instructions: string;
  readonly output: RecordType<Output>;
  /** The JSON Schema of the output. */
  readonly outputSchema: string;
  readonly tools: Tools;
  readonly limits: AgentLimits;
  /** Empty without a view, because the actions are then those of the caller. */
  readonly grants: Grants;
}

export type AnyAgent = Agent<unknown, unknown>;
/** An agent whose runs other functions read. */
export type AnyViewAgent = Agent<unknown, unknown, string, readonly AnyTool[], AnyView>;
/** An agent that other functions run. */
export type AnyCaseAgent = Agent<unknown, unknown, string, readonly AnyTool[], undefined>;

interface AgentBasics {
  readonly model: AnyModel;
  /** What the model has to do, which is the same in every run. */
  readonly instructions: string;
  /** The final answer, which the model fills in. */
  readonly output: RecordType<unknown>;
  /** In the order in which the model sees them. */
  readonly tools: readonly AnyTool[];
  readonly limits?: AgentLimits;
}

export interface ViewAgentOptions extends AgentBasics, Partial<Pick<Grants, "commits" | "maintains">> {
  /** The view whose rows start it. `commits` and `maintains` list every action of its tools. */
  readonly over: AnyView;
}

export interface CaseAgentOptions extends AgentBasics {
  /** What the tools get. Whatever runs the agent lists the actions of its tools. */
  readonly subject: Type<unknown>;
}

/**
 * Declare an agent.
 *
 *     const advisor = agent("advisor", {
 *       subject: Order, model: desk, output: Advice, instructions: "Advise the desk.", tools: [lookUp, suggest],
 *     });
 */
export function agent<const Name extends string, const O extends ViewAgentOptions>(
  name: Name,
  options: O & Only<O, ViewAgentOptions>,
): Agent<Infer<O["over"]["row"]>, Infer<O["output"]>, Name, O["tools"], O["over"]>;
export function agent<const Name extends string, const O extends CaseAgentOptions>(
  name: Name,
  options: O & Only<O, CaseAgentOptions>,
): Agent<Infer<O["subject"]>, Infer<O["output"]>, Name, O["tools"], undefined>;
export function agent(name: string, options: ViewAgentOptions | CaseAgentOptions): AnyAgent {
  const { model: asked, instructions, output, tools, limits } = options;
  const over = "over" in options ? options.over : undefined;
  const definition: AnyAgent = {
    kind: "agent",
    name,
    over,
    subject: "over" in options ? options.over.row : options.subject,
    model: asked,
    instructions,
    output,
    outputSchema: modelSchema(output, "output"),
    tools: Object.freeze([...tools]),
    limits: Object.freeze({ ...limits }),
    grants: grantsFrom("over" in options ? { commits: options.commits ?? [], maintains: options.maintains ?? [] } : {}),
  };
  return Object.freeze(definition);
}

type ToolHandlers<Subject, Tools extends readonly AnyTool[]> = {
  readonly [D in Tools[number] as D["name"]]: ToolHandler<Subject, D>;
};

/** The code of an agent. Each callback gets a fresh subject, so none sees what another did to its own. */
export type AgentHandlers<D extends AnyAgent> = {
  /** Who pays for the turns, for the rules of the model. The default is the name of the agent. */
  readonly account?: (subject: Infer<D["subject"]>) => string;
} & (D["over"] extends undefined
  ? { readonly prompt?: never }
  : {
      /** What the run of a row is about. */
      readonly prompt: (row: Infer<D["subject"]>) => string;
    }) &
  (D["tools"] extends readonly []
    ? { readonly tools?: Readonly<Record<string, never>> }
    : {
        /** The code of each tool, by its name. */
        readonly tools: ToolHandlers<Infer<D["subject"]>, D["tools"]>;
      });

/** Why a run has no answer. `limit` is a limit of the agent, and `failed` means that the model had no reply. */
export type StopReason = "limit" | "failed" | ModelStop;

/** A run whose model gave its final answer. Only such a run has proposals. */
export interface AnsweredRun<Output> {
  readonly kind: "answered";
  readonly output: Output;
  /**
   * The targets that the model proposed for an action. Check them, and commit the ones to carry out. A later
   * proposal for the same key replaces an earlier one.
   */
  proposed<A extends AnyAction>(action: A): readonly Infer<A["target"]>[];
}

export interface StoppedRun {
  readonly kind: "stopped";
  readonly reason: StopReason;
  /** More about it, for people. It can be empty. */
  readonly detail: string;
}

/** How a run of an agent ended. What its tools committed or held stands either way. */
export type AgentRun<Output> = AnsweredRun<Output> | StoppedRun;

// All of them

/** A definition of this module that an application registers. A tool belongs to its agents. */
export type AdvancedDefinition = AnyLoop | AnySaga | AnyModel | AnyAgent;

/** The code that a definition of this module needs. */
export type AdvancedImplementation<D> = D extends AnyLoop
  ? LoopHandler<D>
  : D extends AnySaga
    ? SagaHandler<D>
    : D extends AnyModel
      ? ModelHandlers<D>
      : D extends AnyAgent
        ? AgentHandlers<D>
        : never;

/** What `ctx.read` returns for a saga or an agent over a view, if there is a result. */
export type AdvancedOutput<D> = D extends AnySaga
  ? SagaResult<Infer<D["output"]>>
  : D extends AnyViewAgent
    ? AgentRun<Infer<D["output"]>>
    : never;
