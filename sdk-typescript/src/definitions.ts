// What an application declares. Definitions are immutable and hold no code, so several applications
// and tests can share them.
//
// The literal names and the grants are part of the types. This is how the compiler knows which views
// a function can read and which handlers an action needs. Each declaring function has one type parameter
// for all its options, and the types below take the rows, the names and the grants out of it.
import type { AdvancedDefinition, AnyCaseAgent, AnyLoop, AnySaga, AnyViewAgent, GrantsOf } from "./advanced.js";
import { grantsFrom } from "./internal/advanced-grants.js";
import {
  type AnyView,
  type Counter,
  type Placement,
  type Pool,
  type RuleSettings,
  type RuleSource,
  type View,
  ruleSettings,
  whole,
} from "./rules.js";
import type { Infer, Type } from "./schema.js";

export {
  type AnyView,
  type Counter,
  type CounterOptions,
  type LiveFieldOf,
  type Placement,
  type Pool,
  type PoolOptions,
  type RuleSource,
  type View,
  type ViewOptions,
  Rule,
  counter,
  pool,
  view,
} from "./rules.js";

// Options

/** Refuses an option that the declaration does not have, such as a misspelled grant. */
type Only<Options, Known> = { readonly [Name in Exclude<keyof Options, keyof Known>]: never };

type Has<Options, Name extends string> = Options extends { readonly [K in Name]: NonNullable<unknown> }
  ? true
  : false;

/** What the rules of a definition can use, and where a request that waits stands in line. */
export interface Limits {
  readonly sources: readonly RuleSource[];
  readonly settings: RuleSettings;
}

type LimitsOf<Options> = Has<Options, "limitedBy"> extends true ? Limits : undefined;

interface LimitOptions extends Placement {
  /**
   * The pools, counters and views that the `rules` handler can use. It makes that handler required. An empty
   * list is for rules that only compare constants.
   */
  readonly limitedBy?: readonly RuleSource[];
}

interface WaitingOptions extends LimitOptions {
  /** Wait in line if a pool is short, instead of being refused. */
  readonly waitForRoom?: true;
}

function limitsOf(what: string, options: WaitingOptions): Limits | undefined {
  const { limitedBy, waitForRoom, deferMs, reserveAfterMs } = options;
  if (limitedBy === undefined) {
    for (const [name, value] of Object.entries({ waitForRoom, deferMs, reserveAfterMs })) {
      if (value !== undefined) throw new TypeError(`${what}: ${name} needs limitedBy`);
    }
    return undefined;
  }
  const settings: RuleSettings = { wait: waitForRoom, deferMs, reserveAfterMs };
  // This reports a bad number here and not in a later build.
  ruleSettings(what, settings);
  return Object.freeze({ sources: Object.freeze([...limitedBy]), settings: Object.freeze(settings) });
}

// Actions

/** The handlers that an action has besides `apply`. */
export interface Capabilities {
  readonly lookup: boolean;
  readonly update: boolean;
  readonly undo: boolean;
  readonly compensate: boolean;
  readonly rules: boolean;
}

/** One field, `"self"`, or several fields that identify a target together. */
export type Key = string | readonly string[];

/** A change to make. The target says what to do and the receipt what was done. */
export interface Action<
  Target,
  Receipt,
  Name extends string = string,
  Can extends Capabilities = Capabilities,
> {
  readonly kind: "action";
  readonly name: Name;
  /** Whether the runtime carries it out itself. */
  readonly allocation: boolean;
  readonly target: Type<Target>;
  readonly receipt: Type<Receipt>;
  readonly key: Key;
  /** Absent for an allocation, which has no `apply` handler. */
  readonly timeoutMs: number | undefined;
  readonly lookupMs: number | undefined;
  /** Whether the service does a request once, however often it arrives. */
  readonly idempotent: boolean;
  readonly limits: Limits | undefined;
  /** The action that uses up what an allocation sets aside. */
  readonly appliedBy: AnyAction | undefined;
  readonly capabilities: Can;
}

export type AnyAction = Action<unknown, unknown>;

/** An action whose definition has `undoable`. */
export type UndoableAction = Action<unknown, unknown, string, Capabilities & { readonly undo: true }>;

/** An action that a function can maintain, because the runtime can reverse it. */
export type MaintainableAction = UndoableAction | AnyAllocation;

type FieldOf<Row> = {
  [Name in keyof Row]-?: [Row[Name]] extends [string | number | bigint] ? Name : never;
}[keyof Row] &
  string;

/**
 * What can identify a target: a text or integer field, a list of them, or `"self"` for a text or integer.
 * The core checks what the types of TypeScript cannot tell apart, such as an integer and a float.
 */
export type KeyOf<Target> = [Target] extends [string | number | bigint]
  ? "self"
  : [Target] extends [readonly unknown[]]
    ? never
    : FieldOf<Target> | readonly [FieldOf<Target>, ...FieldOf<Target>[]];

export interface ActionOptions extends LimitOptions {
  readonly target: Type<unknown>;
  readonly receipt: Type<unknown>;
  /** What identifies the resource that a target changes. */
  readonly key: Key;
  /** How long a handler can run. After that the outcome is unknown. */
  readonly timeoutMs: number;
  /** The wait before each lookup of an unknown outcome. It requires a `lookup` handler. */
  readonly lookupMs?: number;
  /**
   * The service does the work once, however often it gets the same `call.id`, and answers each time with the
   * same receipt. The engine then sends a request again when nobody knows whether it happened, so it needs no
   * `lookup` handler. If the service does not keep that promise, the work happens twice.
   */
  readonly idempotent?: true;
  /** Requires an `update` handler, which changes what is already there to a new target. */
  readonly updatable?: true;
  /** Requires an `undo` handler. Only then can a function maintain the action. */
  readonly undoable?: true;
  /** Requires a `compensate` handler, which reverses a commit of a saga. */
  readonly compensable?: true;
}

type CapabilitiesOf<Options> = {
  readonly lookup: Has<Options, "lookupMs">;
  readonly update: Has<Options, "updatable">;
  readonly undo: Has<Options, "undoable">;
  readonly compensate: Has<Options, "compensable">;
  readonly rules: Has<Options, "limitedBy">;
};

/**
 * Declare an action that a worker carries out.
 *
 *     const book = action("book", {
 *       target: Order, receipt: t.text, key: "id", timeoutMs: 5_000, lookupMs: 30_000, limitedBy: [trucks],
 *     });
 */
export function action<const Name extends string, const O extends ActionOptions>(
  name: Name,
  options: O & Only<O, ActionOptions> & { readonly key: KeyOf<Infer<O["target"]>> },
): Action<Infer<O["target"]>, Infer<O["receipt"]>, Name, CapabilitiesOf<O>>;
export function action(name: string, options: ActionOptions): AnyAction {
  const { target, receipt, key, timeoutMs, lookupMs } = options;
  const what = `action ${name}`;
  if (options.idempotent && lookupMs !== undefined) {
    throw new TypeError(`${what}: an idempotent action is sent again, so it needs no lookup`);
  }
  const definition: AnyAction = {
    kind: "action",
    name,
    allocation: false,
    target,
    receipt,
    key: keyOf(key),
    timeoutMs: whole(`${what}: timeoutMs`, timeoutMs, 1),
    lookupMs: optional(`${what}: lookupMs`, lookupMs),
    idempotent: options.idempotent === true,
    limits: limitsOf(what, options),
    appliedBy: undefined,
    capabilities: Object.freeze({
      lookup: lookupMs !== undefined,
      update: options.updatable === true,
      undo: options.undoable === true,
      compensate: options.compensable === true,
      rules: options.limitedBy !== undefined,
    }),
  };
  return Object.freeze(definition);
}

const ALLOCATED = Object.freeze({ lookup: false, update: false, undo: false, compensate: false, rules: true } as const);

/** Sets something aside. The runtime carries it out itself, and the receipt is the target. */
export interface Allocation<Target, Name extends string = string>
  extends Action<Target, Target, Name, typeof ALLOCATED> {
  readonly allocation: true;
}

export type AnyAllocation = Allocation<unknown>;

export interface AllocationOptions extends WaitingOptions {
  readonly target: Type<unknown>;
  /** What identifies the allocation. With `appliedBy` it is the key of that action. */
  readonly key?: Key;
  /**
   * The action that uses what is set aside. It must have the same target. The allocation inherits its key.
   */
  readonly appliedBy?: AnyAction;
  readonly limitedBy: readonly RuleSource[];
}

type AllocationKey<Options extends AllocationOptions> = Options extends { readonly appliedBy: AnyAction }
  ? { readonly key?: never }
  : { readonly key: KeyOf<Infer<Options["target"]>> };

/**
 * Declare an allocation. Its only handler is `rules`.
 *
 *     const reserve = allocation("reserve", { target: Slot, key: ["load", "dock"], limitedBy: [docks] });
 */
export function allocation<const Name extends string, const O extends AllocationOptions>(
  name: Name,
  options: O & Only<O, AllocationOptions> & AllocationKey<O>,
): Allocation<Infer<O["target"]>, Name>;
export function allocation(name: string, options: AllocationOptions): AnyAllocation {
  const { target, key, appliedBy } = options;
  const what = `allocation ${name}`;
  const limits = limitsOf(what, options);
  if (!limits) throw new TypeError(`${what} needs limitedBy`);
  const identity = appliedBy?.key ?? key;
  if (identity === undefined || (appliedBy && key !== undefined)) {
    throw new TypeError(`${what} needs either key or appliedBy`);
  }
  const definition: AnyAllocation = {
    kind: "action",
    name,
    allocation: true,
    target,
    receipt: target,
    key: keyOf(identity),
    timeoutMs: undefined,
    lookupMs: undefined,
    idempotent: false,
    limits,
    appliedBy,
    capabilities: ALLOCATED,
  };
  return Object.freeze(definition);
}

function keyOf(key: Key): Key {
  return typeof key === "string" ? key : Object.freeze([...key]);
}

// Observables

/** A question to an outside service. Equal inputs share an answer. */
export interface Observable<
  Input,
  Output,
  Name extends string = string,
  Limited extends Limits | undefined = Limits | undefined,
> {
  readonly kind: "observable";
  readonly name: Name;
  readonly input: Type<Input>;
  readonly output: Type<Output>;
  readonly version: string;
  readonly ttlMs: number | undefined;
  readonly timeoutMs: number;
  readonly limits: Limited;
}

export type AnyObservable = Observable<unknown, unknown>;

export interface ObservableOptions extends LimitOptions {
  /** One value, or several with `t.arguments`. */
  readonly input: Type<unknown>;
  readonly output: Type<unknown>;
  /** Part of every question, so a new version asks everything again. */
  readonly version: string;
  /** How long an answer is good. Without it an answer stays. */
  readonly ttlMs?: number;
  readonly timeoutMs: number;
}

/**
 * Declare an observable.
 *
 *     const price = observable("price", { input: t.text, output: t.integer, version: "1", timeoutMs: 5_000 });
 */
export function observable<const Name extends string, const O extends ObservableOptions>(
  name: Name,
  options: O & Only<O, ObservableOptions>,
): Observable<Infer<O["input"]>, Infer<O["output"]>, Name, LimitsOf<O>>;
export function observable(name: string, options: ObservableOptions): AnyObservable {
  const { input, output, version, ttlMs, timeoutMs } = options;
  const what = `observable ${name}`;
  const definition: AnyObservable = {
    kind: "observable",
    name,
    input,
    output,
    version,
    ttlMs: optional(`${what}: ttlMs`, ttlMs),
    timeoutMs: whole(`${what}: timeoutMs`, timeoutMs, 1),
    limits: limitsOf(what, options),
  };
  return Object.freeze(definition);
}

// Functions

/** What a function can read by key: a row of a view, or the result of another function. */
export type Readable = AnyView | AnyWorkflow | AnyDecision | AnySaga | AnyViewAgent;

/**
 * Everything that a function can reach. A function also lists the actions of the computes, loops and
 * agents that it calls.
 */
export interface Grants {
  readonly reads: readonly Readable[];
  readonly calls: readonly AnyCompute[];
  readonly observes: readonly AnyObservable[];
  /** Actions that happen once and stay. */
  readonly commits: readonly AnyAction[];
  /** Actions that last as long as the function asks for them. */
  readonly maintains: readonly MaintainableAction[];
  readonly loops: readonly AnyLoop[];
  readonly agents: readonly AnyCaseAgent[];
}

/** A function of its input that others call. The runtime can reuse a result. */
export interface Compute<Input, Output, Name extends string = string, G extends Grants = Grants> {
  readonly kind: "compute";
  readonly name: Name;
  readonly input: Type<Input>;
  readonly output: Type<Output>;
  readonly grants: G;
}

export type AnyCompute = Compute<unknown, unknown>;

export interface ComputeOptions extends Partial<Grants> {
  /** One value, or several with `t.arguments`. */
  readonly input: Type<unknown>;
  readonly output: Type<unknown>;
}

/** Declare a compute, as in `compute("quote", { input: Order, output: t.integer, reads: [rates] })`. */
export function compute<const Name extends string, const O extends ComputeOptions>(
  name: Name,
  options: O & Only<O, ComputeOptions>,
): Compute<Infer<O["input"]>, Infer<O["output"]>, Name, GrantsOf<O>>;
export function compute(name: string, options: ComputeOptions): AnyCompute {
  const { input, output } = options;
  const definition: AnyCompute = { kind: "compute", name, input, output, grants: grantsFrom(options) };
  return Object.freeze(definition);
}

/** A function that the runtime runs for each row of a view, and again when something that it read changes. */
export interface Workflow<Row, Output, Name extends string = string, G extends Grants = Grants> {
  readonly kind: "workflow";
  readonly name: Name;
  readonly over: View<Row>;
  readonly output: Type<Output>;
  readonly grants: G;
}

export type AnyWorkflow = Workflow<unknown, unknown>;

export interface WorkflowOptions extends Partial<Grants> {
  /** The view whose rows start it. To read other rows of it, list it in `reads` too. */
  readonly over: AnyView;
  readonly output: Type<unknown>;
}

/** Declare a workflow, as in `workflow("ship", { over: orders, output: t.text, commits: [book] })`. */
export function workflow<const Name extends string, const O extends WorkflowOptions>(
  name: Name,
  options: O & Only<O, WorkflowOptions>,
): Workflow<Infer<O["over"]["row"]>, Infer<O["output"]>, Name, GrantsOf<O>>;
export function workflow(name: string, options: WorkflowOptions): AnyWorkflow {
  const { over, output } = options;
  const definition: AnyWorkflow = { kind: "workflow", name, over, output, grants: grantsFrom(options) };
  return Object.freeze(definition);
}

// Decisions

/** A list in the row that a decision settles together. */
export interface Page {
  /** The field with the list of records. */
  readonly items: string;
  /** The text field that identifies a record. */
  readonly key: string;
  /** The most records of one page. */
  readonly limit: number;
}

type PageFor<Row> = {
  [Items in keyof Row & string]: Row[Items] extends readonly (infer Item)[]
    ? { readonly items: Items; readonly key: FieldOf<Item>; readonly limit: number }
    : never;
}[keyof Row & string];

/**
 * Decides each row of a view once. The result never changes, even if the row does or goes away. To decide
 * again, use a new key. Use a workflow if later changes should revise the result.
 */
export interface Decision<
  Row,
  Output,
  Name extends string = string,
  G extends Grants = Grants,
  Limited extends Limits | undefined = Limits | undefined,
  Paged extends Page | undefined = Page | undefined,
> {
  readonly kind: "decision";
  readonly name: Name;
  readonly over: View<Row>;
  readonly output: Type<Output>;
  readonly grants: G;
  readonly limits: Limited;
  readonly page: Paged;
}

export type AnyDecision = Decision<unknown, unknown>;

/** A decision that publishes a list, whose items other functions read by key. */
export type AnyPageDecision = Decision<unknown, unknown, string, Grants, Limits | undefined, Page>;

export interface DecisionOptions extends WaitingOptions {
  /** The view whose rows start it. To read other rows of it, list it in `reads` too. */
  readonly over: AnyView;
  readonly output: Type<unknown>;
  /** A decision cannot read the result of a workflow, because that can still change. */
  readonly reads?: readonly (AnyView | AnyDecision)[];
  /** Settle a list of records together. The output is then a list with one value for each, in order. */
  readonly page?: Page;
}

type PageRules<Options extends DecisionOptions> = Options extends { readonly page: Page }
  ? {
      readonly page: PageFor<Infer<Options["over"]["row"]>>;
      readonly output: Type<readonly unknown[]>;
      readonly limitedBy?: never;
    }
  : unknown;

type PagedOf<Options> = Has<Options, "page"> extends true ? Page : undefined;

/**
 * Declare a decision.
 *
 *     const claim = decision("claim", { over: requests, output: t.text, limitedBy: [seats] });
 *     const rank = decision("rank", {
 *       over: batches, output: t.list(t.integer), page: { items: "orders", key: "id", limit: 100 },
 *     });
 */
export function decision<const Name extends string, const O extends DecisionOptions>(
  name: Name,
  options: O & Only<O, DecisionOptions> & PageRules<O>,
): Decision<Infer<O["over"]["row"]>, Infer<O["output"]>, Name, GrantsOf<O>, LimitsOf<O>, PagedOf<O>>;
export function decision(name: string, options: DecisionOptions): AnyDecision {
  const { over, output, reads = [], page } = options;
  const what = `decision ${name}`;
  const definition: AnyDecision = {
    kind: "decision",
    name,
    over,
    output,
    grants: grantsFrom({ reads }),
    limits: limitsOf(what, options),
    page: page && pageOf(what, page),
  };
  return Object.freeze(definition);
}

// The messages of the core have 32 bits for the limit and would truncate a larger one.
const MAX_PAGE = 2 ** 32 - 1;

function pageOf(what: string, { items, key, limit }: Page): Page {
  if (whole(`${what}: page.limit`, limit, 1) > MAX_PAGE) throw new RangeError(`${what}: page.limit is too large`);
  return Object.freeze({ items, key, limit });
}

/** Everything that an application can declare. */
export type Definition =
  | AnyView
  | Pool
  | Counter
  | AnyAction
  | AnyObservable
  | AnyCompute
  | AnyWorkflow
  | AnyDecision
  | AdvancedDefinition;

function optional(what: string, value: number | undefined): number | undefined {
  return value === undefined ? undefined : whole(what, value, 1);
}
