// What an application declares. Definitions are immutable and hold no code, so several applications
// and tests can share them.
//
// The literal names and the grants are part of the types. This is how the compiler knows which views
// a function can read and which handlers an action needs.
import type { RecordType, Type } from "./schema.js";

/** A relation whose rows the application can read by key. */
export interface View<Row, Name extends string = string> {
  readonly kind: "view";
  readonly name: Name;
  readonly key: string;
  readonly row: RecordType<Row>;
}

export type AnyView = View<unknown>;

/**
 * Declare a view by its `schema.relation` name. `key` is the column that identifies a row. The row type
 * lists the columns to read and can leave out the key.
 */
export function view<Row, Name extends string>(
  name: Name,
  options: { readonly key: string; readonly row: RecordType<Row> },
): View<Row, Name> {
  const definition: View<Row, Name> = { kind: "view", name, key: options.key, row: options.row };
  return Object.freeze(definition);
}

/** A condition of one request. The runtime checks and applies all rules of a request together. */
export interface Rule {
  readonly kind: "take";
  readonly pool: Pool;
  readonly key: string;
  readonly units: number;
}

/** A fixed supply that actions share. Each key has the whole limit. */
export interface Pool {
  readonly kind: "pool";
  readonly name: string;
  readonly limit: number;
  /** Use units of one key. The request waits until they fit. */
  take(key: string, units: number): Rule;
}

export function pool(name: string, options: { readonly limit: number }): Pool {
  const definition: Pool = {
    kind: "pool",
    name,
    limit: whole(`pool ${name}: limit`, options.limit, 0),
    take(key, units) {
      const rule: Rule = { kind: "take", pool: definition, key, units: whole(`pool ${name}: units`, units, 0) };
      return Object.freeze(rule);
    },
  };
  return Object.freeze(definition);
}

/** The handlers that an action needs besides `apply`. */
export interface Capabilities {
  readonly lookup: boolean;
  readonly update: boolean;
  readonly undo: boolean;
  readonly rules: boolean;
}

/** A change that an outside service makes. The target says what to do and the receipt what was done. */
export interface Action<
  Target,
  Receipt,
  Name extends string = string,
  Has extends Capabilities = Capabilities,
> {
  readonly kind: "action";
  readonly name: Name;
  readonly target: Type<Target>;
  readonly receipt: Type<Receipt>;
  /** A field of the target, or `"self"` if the target is a scalar. */
  readonly key: string;
  readonly timeoutMs: number;
  readonly lookupMs: number | undefined;
  readonly limitedBy: readonly Pool[] | undefined;
  readonly reserveAfterMs: number | undefined;
  readonly capabilities: Has;
}

export type AnyAction = Action<unknown, unknown>;

/** An action that a function can maintain, because the runtime can reverse it. */
export type UndoableAction = Action<unknown, unknown, string, Capabilities & { readonly undo: true }>;

/** What can identify a target: a text or integer field, or `"self"` for a text or integer. */
export type KeyOf<Target> = Target extends string | number
  ? "self"
  : Target extends object
    ? { [Name in keyof Target]: Target[Name] extends string | number ? Name : never }[keyof Target] & string
    : never;

type Pools = readonly [Pool, ...Pool[]];
type Given<Option> = Option extends undefined ? false : true;

export interface ActionOptions<
  Target,
  Receipt,
  Lookup extends number | undefined,
  Update extends true | undefined,
  Undo extends true | undefined,
  Limits extends Pools | undefined,
> {
  readonly target: Type<Target>;
  readonly receipt: Type<Receipt>;
  /** What identifies the resource that a target changes. */
  readonly key: NoInfer<KeyOf<Target>>;
  /** How long a handler can run. After that the outcome is unknown. */
  readonly timeoutMs: number;
  /** The wait before each lookup of an unknown outcome. It requires a `lookup` handler. */
  readonly lookupMs?: Lookup;
  /** Requires an `update` handler, which changes what is already there to a new target. */
  readonly updatable?: Update;
  /** Requires an `undo` handler. Only then can a function maintain the action. */
  readonly undoable?: Undo;
  /** The pools that the `rules` handler can take from. */
  readonly limitedBy?: Limits;
  /** How long a request waits before it keeps room from later ones. Without it, it never does. */
  readonly reserveAfterMs?: number;
}

type LooseActionOptions = Omit<
  ActionOptions<unknown, unknown, number | undefined, true | undefined, true | undefined, Pools | undefined>,
  "key"
> & { readonly key: string };

/**
 * Declare an action.
 *
 *     const book = action("book", {
 *       target: Order, receipt: t.text, key: "id", timeoutMs: 5_000, lookupMs: 30_000, limitedBy: [trucks],
 *     });
 */
export function action<
  Target,
  Receipt,
  Name extends string,
  Lookup extends number | undefined = undefined,
  Update extends true | undefined = undefined,
  Undo extends true | undefined = undefined,
  Limits extends Pools | undefined = undefined,
>(
  name: Name,
  options: ActionOptions<Target, Receipt, Lookup, Update, Undo, Limits>,
): Action<
  Target,
  Receipt,
  Name,
  {
    readonly lookup: Given<Lookup>;
    readonly update: Given<Update>;
    readonly undo: Given<Undo>;
    readonly rules: Given<Limits>;
  }
>;
export function action(name: string, options: LooseActionOptions): AnyAction {
  const { target, receipt, key, timeoutMs, lookupMs, updatable, undoable, limitedBy, reserveAfterMs } = options;
  const what = `action ${name}`;
  if (reserveAfterMs !== undefined && limitedBy === undefined) {
    throw new TypeError(`${what}: reserveAfterMs needs limitedBy`);
  }
  const definition: AnyAction = {
    kind: "action",
    name,
    target,
    receipt,
    key,
    timeoutMs: whole(`${what}: timeoutMs`, timeoutMs, 1),
    lookupMs: lookupMs === undefined ? undefined : whole(`${what}: lookupMs`, lookupMs, 1),
    limitedBy: limitedBy && list(limitedBy),
    reserveAfterMs:
      reserveAfterMs === undefined ? undefined : whole(`${what}: reserveAfterMs`, reserveAfterMs, 0),
    capabilities: Object.freeze({
      lookup: lookupMs !== undefined,
      update: updatable === true,
      undo: undoable === true,
      rules: limitedBy !== undefined,
    }),
  };
  return Object.freeze(definition);
}

/**
 * Everything that a function can reach. A function also lists the actions of the computes that it
 * calls.
 */
export interface Grants {
  readonly reads: readonly AnyView[];
  readonly calls: readonly AnyCompute[];
  readonly commits: readonly AnyAction[];
  readonly maintains: readonly UndoableAction[];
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

/** A function that the runtime runs for each row of a view. */
export interface Workflow<Row, Output, Name extends string = string, G extends Grants = Grants> {
  readonly kind: "workflow";
  readonly name: Name;
  readonly over: View<Row>;
  readonly output: Type<Output>;
  readonly grants: G;
}

export type AnyWorkflow = Workflow<unknown, unknown>;

export type Definition = AnyView | Pool | AnyAction | AnyCompute | AnyWorkflow;

interface GrantOptions<Reads, Calls, Commits, Maintains> {
  readonly reads?: Reads;
  readonly calls?: Calls;
  /** Actions that happen once and stay. */
  readonly commits?: Commits;
  /** Actions that last as long as the function asks for them. */
  readonly maintains?: Maintains;
}

// An alias expands in the declaration files of an application that exports its definitions. The name of
// an interface would have to be public there.
type GrantsOf<
  Reads extends Grants["reads"],
  Calls extends Grants["calls"],
  Commits extends Grants["commits"],
  Maintains extends Grants["maintains"],
> = {
  readonly reads: Reads;
  readonly calls: Calls;
  readonly commits: Commits;
  readonly maintains: Maintains;
};

/** Declare a compute, as in `compute("quote", { input: Order, output: t.integer, reads: [rates] })`. */
export function compute<
  Input,
  Output,
  Name extends string,
  Reads extends Grants["reads"] = readonly [],
  Calls extends Grants["calls"] = readonly [],
  Commits extends Grants["commits"] = readonly [],
  Maintains extends Grants["maintains"] = readonly [],
>(
  name: Name,
  options: { readonly input: Type<Input>; readonly output: Type<Output> } & GrantOptions<
    Reads,
    Calls,
    Commits,
    Maintains
  >,
): Compute<Input, Output, Name, GrantsOf<Reads, Calls, Commits, Maintains>>;
export function compute(
  name: string,
  options: { readonly input: Type<unknown>; readonly output: Type<unknown> } & Partial<Grants>,
): AnyCompute {
  const definition: AnyCompute = {
    kind: "compute",
    name,
    input: options.input,
    output: options.output,
    grants: grantsOf(options),
  };
  return Object.freeze(definition);
}

/** Declare a workflow, as in `workflow("ship", { over: orders, output: t.text, commits: [book] })`. */
export function workflow<
  Row,
  Output,
  Name extends string,
  Reads extends Grants["reads"] = readonly [],
  Calls extends Grants["calls"] = readonly [],
  Commits extends Grants["commits"] = readonly [],
  Maintains extends Grants["maintains"] = readonly [],
>(
  name: Name,
  options: { readonly over: View<Row>; readonly output: Type<Output> } & GrantOptions<
    Reads,
    Calls,
    Commits,
    Maintains
  >,
): Workflow<Row, Output, Name, GrantsOf<Reads, Calls, Commits, Maintains>>;
export function workflow(
  name: string,
  options: { readonly over: AnyView; readonly output: Type<unknown> } & Partial<Grants>,
): AnyWorkflow {
  const definition: AnyWorkflow = {
    kind: "workflow",
    name,
    over: options.over,
    output: options.output,
    grants: grantsOf(options),
  };
  return Object.freeze(definition);
}

function grantsOf(options: Partial<Grants>): Grants {
  const grants: Grants = {
    reads: list(options.reads),
    calls: list(options.calls),
    commits: list(options.commits),
    maintains: list(options.maintains),
  };
  return Object.freeze(grants);
}

function list<T>(items: readonly T[] = []): readonly T[] {
  return Object.freeze([...items]);
}

function whole(what: string, value: number, minimum: number): number {
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new RangeError(`${what} needs a whole number of at least ${minimum}`);
  }
  return value;
}
